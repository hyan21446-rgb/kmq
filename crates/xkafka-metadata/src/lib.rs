//! Cluster metadata image and the records replicated by the controller Raft log.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use uuid::Uuid;
use xkafka_protocol::codec::{
    self, write_bool, write_i32, write_string, write_u8, write_uuid, Decoder, Result,
};

pub const CONSUMER_OFFSETS_TOPIC: &str = "__consumer_offsets";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    pub partition: i32,
    pub leader: i32,
    pub leader_epoch: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataRecord {
    RegisterBroker {
        id: i32,
        host: String,
        port: i32,
        rack: Option<String>,
    },
    CreateTopic {
        name: String,
        id: Uuid,
        internal: bool,
        partitions: Vec<PartitionSpec>,
        /// Topic level configs that change behavior; order is preserved.
        configs: Vec<(String, String)>,
    },
    RemoveTopic {
        id: Uuid,
    },
    /// Reassign one partition's leader and in-sync set. `replicas` never changes
    /// here: this record only records who is currently caught up.
    UpdatePartition {
        topic: String,
        partition: i32,
        leader: i32,
        leader_epoch: i32,
        isr: Vec<i32>,
    },
    /// Append partitions to an existing topic (CreatePartitions). Only indexes
    /// the topic does not have yet are applied, so a replayed record is a no-op.
    CreatePartitions {
        topic: String,
        added: Vec<PartitionSpec>,
    },
    /// Upsert topic-level configs (AlterConfigs). Keys absent from the record
    /// keep their current value; a `None`-less model means deletion is not a
    /// thing here — the broker's whitelist never writes tombstones.
    AlterTopicConfigs {
        topic: String,
        configs: Vec<(String, String)>,
    },
    /// Reassign one partition's replica set (AlterReassignPartitions). The
    /// new replicas start draining immediately; a staying leader keeps its
    /// epoch, a departing leader is replaced by the first in-sync survivor
    /// with a bumped epoch. A target set that would hand leadership to a
    /// replica outside the ISR is dropped — the operator moves in two steps
    /// (add, wait for ISR, remove) instead.
    ReassignPartition {
        topic: String,
        partition: i32,
        replicas: Vec<i32>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionImage {
    pub leader: i32,
    pub leader_epoch: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicImage {
    pub name: String,
    pub id: Uuid,
    pub internal: bool,
    pub partitions: BTreeMap<i32, PartitionImage>,
    pub configs: BTreeMap<String, String>,
}

impl TopicImage {
    /// Effective `min.insync.replicas` for this topic: an explicit topic config
    /// wins, otherwise the broker default applies.
    pub fn min_insync_replicas(&self, default: i32) -> i32 {
        self.configs
            .get("min.insync.replicas")
            .and_then(|value| value.trim().parse::<i32>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(default)
    }
}

#[derive(Debug, Clone, Default)]
pub struct MetadataImage {
    pub brokers: BTreeMap<i32, BrokerInfo>,
    pub topics: BTreeMap<Uuid, TopicImage>,
    pub names: BTreeMap<String, Uuid>,
    pub controller_id: i32,
}

impl MetadataRecord {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::RegisterBroker { id, host, port, rack } => {
                write_u8(&mut out, 1);
                write_i32(&mut out, *id);
                write_string(&mut out, host);
                write_i32(&mut out, *port);
                codec::write_nullable_string(&mut out, rack.as_deref());
            }
            Self::CreateTopic {
                name,
                id,
                internal,
                partitions,
                configs,
            } => {
                write_u8(&mut out, 2);
                write_string(&mut out, name);
                write_uuid(&mut out, *id);
                write_bool(&mut out, *internal);
                write_i32(&mut out, partitions.len() as i32);
                for partition in partitions {
                    write_i32(&mut out, partition.partition);
                    write_i32(&mut out, partition.leader);
                    write_i32(&mut out, partition.leader_epoch);
                    write_i32s(&mut out, &partition.replicas);
                    write_i32s(&mut out, &partition.isr);
                }
                write_i32(&mut out, configs.len() as i32);
                for (key, value) in configs {
                    write_string(&mut out, key);
                    write_string(&mut out, value);
                }
            }
            Self::RemoveTopic { id } => {
                write_u8(&mut out, 3);
                write_uuid(&mut out, *id);
            }
            Self::UpdatePartition {
                topic,
                partition,
                leader,
                leader_epoch,
                isr,
            } => {
                write_u8(&mut out, 4);
                write_string(&mut out, topic);
                write_i32(&mut out, *partition);
                write_i32(&mut out, *leader);
                write_i32(&mut out, *leader_epoch);
                write_i32s(&mut out, isr);
            }
            Self::CreatePartitions { topic, added } => {
                write_u8(&mut out, 5);
                write_string(&mut out, topic);
                write_i32(&mut out, added.len() as i32);
                for partition in added {
                    write_i32(&mut out, partition.partition);
                    write_i32(&mut out, partition.leader);
                    write_i32(&mut out, partition.leader_epoch);
                    write_i32s(&mut out, &partition.replicas);
                    write_i32s(&mut out, &partition.isr);
                }
            }
            Self::AlterTopicConfigs { topic, configs } => {
                write_u8(&mut out, 6);
                write_string(&mut out, topic);
                write_i32(&mut out, configs.len() as i32);
                for (key, value) in configs {
                    write_string(&mut out, key);
                    write_string(&mut out, value);
                }
            }
            Self::ReassignPartition {
                topic,
                partition,
                replicas,
            } => {
                write_u8(&mut out, 7);
                write_string(&mut out, topic);
                write_i32(&mut out, *partition);
                write_i32s(&mut out, replicas);
            }
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        let mut dec = Decoder::new(buf);
        let kind = dec.read_u8()?;
        let record = match kind {
            1 => Self::RegisterBroker {
                id: dec.read_i32()?,
                host: dec.read_string()?,
                port: dec.read_i32()?,
                rack: dec.read_nullable_string()?,
            },
            2 => {
                let name = dec.read_string()?;
                let id = dec.read_uuid()?;
                let internal = dec.read_bool()?;
                let n = dec.read_i32()?;
                let mut partitions = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    partitions.push(PartitionSpec {
                        partition: dec.read_i32()?,
                        leader: dec.read_i32()?,
                        leader_epoch: dec.read_i32()?,
                        replicas: read_i32s(&mut dec)?,
                        isr: read_i32s(&mut dec)?,
                    });
                }
                let c = dec.read_i32()?;
                if c < 0 {
                    return Err(codec::ProtocolError("negative config count".into()));
                }
                let mut configs = Vec::with_capacity(c as usize);
                for _ in 0..c {
                    configs.push((dec.read_string()?, dec.read_string()?));
                }
                Self::CreateTopic {
                    name,
                    id,
                    internal,
                    partitions,
                    configs,
                }
            }
            3 => Self::RemoveTopic { id: dec.read_uuid()? },
            4 => Self::UpdatePartition {
                topic: dec.read_string()?,
                partition: dec.read_i32()?,
                leader: dec.read_i32()?,
                leader_epoch: dec.read_i32()?,
                isr: read_i32s(&mut dec)?,
            },
            5 => {
                let topic = dec.read_string()?;
                let n = dec.read_i32()?;
                if n < 0 {
                    return Err(codec::ProtocolError("negative partition count".into()));
                }
                let mut added = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    added.push(PartitionSpec {
                        partition: dec.read_i32()?,
                        leader: dec.read_i32()?,
                        leader_epoch: dec.read_i32()?,
                        replicas: read_i32s(&mut dec)?,
                        isr: read_i32s(&mut dec)?,
                    });
                }
                Self::CreatePartitions { topic, added }
            }
            6 => {
                let topic = dec.read_string()?;
                let c = dec.read_i32()?;
                if c < 0 {
                    return Err(codec::ProtocolError("negative config count".into()));
                }
                let mut configs = Vec::with_capacity(c as usize);
                for _ in 0..c {
                    configs.push((dec.read_string()?, dec.read_string()?));
                }
                Self::AlterTopicConfigs { topic, configs }
            }
            7 => Self::ReassignPartition {
                topic: dec.read_string()?,
                partition: dec.read_i32()?,
                replicas: read_i32s(&mut dec)?,
            },
            other => return Err(codec::ProtocolError(format!("unknown metadata record {other}"))),
        };
        Ok(record)
    }
}

fn write_i32s(out: &mut Vec<u8>, values: &[i32]) {
    write_i32(out, values.len() as i32);
    for value in values {
        write_i32(out, *value);
    }
}

fn read_i32s(dec: &mut Decoder<'_>) -> Result<Vec<i32>> {
    let n = dec.read_i32()?;
    let mut out = Vec::with_capacity(n as usize);
    for _ in 0..n {
        out.push(dec.read_i32()?);
    }
    Ok(out)
}

impl MetadataImage {
    /// Serializes the image so a broker can fold it into a metadata snapshot
    /// and reopen without replaying the whole Raft log. Format is private to
    /// this crate; a mismatched or truncated snapshot is rejected by `decode`
    /// and recovery falls back to replaying `raft.log`.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        write_i32(&mut out, self.controller_id);
        write_i32(&mut out, self.brokers.len() as i32);
        for broker in self.brokers.values() {
            write_i32(&mut out, broker.id);
            write_string(&mut out, &broker.host);
            write_i32(&mut out, broker.port);
            codec::write_nullable_string(&mut out, broker.rack.as_deref());
        }
        write_i32(&mut out, self.topics.len() as i32);
        for topic in self.topics.values() {
            write_string(&mut out, &topic.name);
            write_uuid(&mut out, topic.id);
            write_bool(&mut out, topic.internal);
            write_i32(&mut out, topic.partitions.len() as i32);
            for (index, partition) in &topic.partitions {
                write_i32(&mut out, *index);
                write_i32(&mut out, partition.leader);
                write_i32(&mut out, partition.leader_epoch);
                write_i32s(&mut out, &partition.replicas);
                write_i32s(&mut out, &partition.isr);
            }
            write_i32(&mut out, topic.configs.len() as i32);
            for (key, value) in &topic.configs {
                write_string(&mut out, key);
                write_string(&mut out, value);
            }
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        let mut dec = Decoder::new(buf);
        let controller_id = dec.read_i32()?;
        let broker_count = dec.read_i32()?;
        if broker_count < 0 {
            return Err(codec::ProtocolError("negative broker count".into()));
        }
        let mut brokers = BTreeMap::new();
        for _ in 0..broker_count {
            let id = dec.read_i32()?;
            let host = dec.read_string()?;
            let port = dec.read_i32()?;
            let rack = dec.read_nullable_string()?;
            brokers.insert(id, BrokerInfo { id, host, port, rack });
        }
        let topic_count = dec.read_i32()?;
        if topic_count < 0 {
            return Err(codec::ProtocolError("negative topic count".into()));
        }
        let mut topics = BTreeMap::new();
        let mut names = BTreeMap::new();
        for _ in 0..topic_count {
            let name = dec.read_string()?;
            let id = dec.read_uuid()?;
            let internal = dec.read_bool()?;
            let partition_count = dec.read_i32()?;
            if partition_count < 0 {
                return Err(codec::ProtocolError("negative partition count".into()));
            }
            let mut partitions = BTreeMap::new();
            for _ in 0..partition_count {
                let index = dec.read_i32()?;
                let leader = dec.read_i32()?;
                let leader_epoch = dec.read_i32()?;
                let replicas = read_i32s(&mut dec)?;
                let isr = read_i32s(&mut dec)?;
                partitions.insert(index, PartitionImage { leader, leader_epoch, replicas, isr });
            }
            let config_count = dec.read_i32()?;
            if config_count < 0 {
                return Err(codec::ProtocolError("negative config count".into()));
            }
            let mut configs = BTreeMap::new();
            for _ in 0..config_count {
                let key = dec.read_string()?;
                let value = dec.read_string()?;
                configs.insert(key, value);
            }
            names.insert(name.clone(), id);
            topics.insert(id, TopicImage { name, id, internal, partitions, configs });
        }
        Ok(Self { brokers, topics, names, controller_id })
    }

    pub fn apply(&mut self, record: &MetadataRecord) {
        match record {
            MetadataRecord::RegisterBroker { id, host, port, rack } => {
                self.brokers.insert(
                    *id,
                    BrokerInfo {
                        id: *id,
                        host: host.clone(),
                        port: *port,
                        rack: rack.clone(),
                    },
                );
            }
            MetadataRecord::CreateTopic {
                name,
                id,
                internal,
                partitions,
                configs,
            } => {
                let mut map = BTreeMap::new();
                for partition in partitions {
                    map.insert(
                        partition.partition,
                        PartitionImage {
                            leader: partition.leader,
                            leader_epoch: partition.leader_epoch,
                            replicas: partition.replicas.clone(),
                            isr: partition.isr.clone(),
                        },
                    );
                }
                self.names.insert(name.clone(), *id);
                self.topics.insert(
                    *id,
                    TopicImage {
                        name: name.clone(),
                        id: *id,
                        internal: *internal,
                        partitions: map,
                        configs: configs.iter().cloned().collect(),
                    },
                );
            }
            MetadataRecord::RemoveTopic { id } => {
                if let Some(topic) = self.topics.remove(id) {
                    self.names.remove(&topic.name);
                }
            }
            MetadataRecord::CreatePartitions { topic, added } => {
                // Unknown topics ignore the growth (the record may predate a
                // RemoveTopic in replay); existing indexes are idempotent.
                if let Some(id) = self.names.get(topic).copied() {
                    if let Some(image) = self.topics.get_mut(&id) {
                        for partition in added {
                            image.partitions.entry(partition.partition).or_insert_with(|| {
                                PartitionImage {
                                    leader: partition.leader,
                                    leader_epoch: partition.leader_epoch,
                                    replicas: partition.replicas.clone(),
                                    isr: partition.isr.clone(),
                                }
                            });
                        }
                    }
                }
            }
            MetadataRecord::AlterTopicConfigs { topic, configs } => {
                if let Some(id) = self.names.get(topic).copied() {
                    if let Some(image) = self.topics.get_mut(&id) {
                        for (key, value) in configs {
                            image.configs.insert(key.clone(), value.clone());
                        }
                    }
                }
            }
            MetadataRecord::UpdatePartition {
                topic,
                partition,
                leader,
                leader_epoch,
                isr,
            } => {
                let Some(id) = self.names.get(topic).copied() else {
                    return;
                };
                let Some(image) = self.topics.get_mut(&id) else {
                    return;
                };
                if let Some(spec) = image.partitions.get_mut(partition) {
                    // Epoch fence: a leadership generation never moves backwards.
                    // A stale update (delayed replay, a duplicate record) must
                    // not resurrect a deposed leader or un-fence the current
                    // one, so records with an older epoch are dropped.
                    if *leader_epoch < spec.leader_epoch {
                        return;
                    }
                    spec.leader = *leader;
                    spec.leader_epoch = *leader_epoch;
                    spec.isr = isr.clone();
                }
            }
            MetadataRecord::ReassignPartition {
                topic,
                partition,
                replicas,
            } => {
                let Some(id) = self.names.get(topic).copied() else {
                    return;
                };
                let Some(image) = self.topics.get_mut(&id) else {
                    return;
                };
                let Some(spec) = image.partitions.get_mut(partition) else {
                    return;
                };
                if replicas.is_empty() {
                    return;
                }
                // Only replicas already in sync (or the staying leader) may
                // hold leadership after the swap: a cold newcomer at LEO 0
                // would serve an empty log and every committed offset would
                // vanish. Empty intersection = drop the record; the operator
                // reassigns in two steps instead.
                let survivors: Vec<i32> = spec
                    .isr
                    .iter()
                    .copied()
                    .filter(|id| replicas.contains(id))
                    .collect();
                let leader_stays = replicas.contains(&spec.leader);
                if survivors.is_empty() && !leader_stays {
                    return;
                }
                if !leader_stays {
                    // Promote the first in-sync survivor; the epoch bump
                    // fences the deposed leader's in-flight writes.
                    spec.leader = survivors[0];
                    spec.leader_epoch += 1;
                }
                spec.isr = survivors;
                spec.replicas = replicas.clone();
            }
        }
    }

    pub fn topic_by_name(&self, name: &str) -> Option<&TopicImage> {
        self.names.get(name).and_then(|id| self.topics.get(id))
    }

    pub fn topic_by_id(&self, id: Uuid) -> Option<&TopicImage> {
        self.topics.get(&id)
    }

    pub fn broker_ids(&self) -> Vec<i32> {
        self.brokers.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reassign_moves_replicas_and_keeps_a_caught_up_leader() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(11),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 3,
                replicas: vec![1, 2, 3],
                isr: vec![1, 2, 3],
            }],
            configs: Vec::new(),
        });

        // Broker 4 joins and broker 1 stays: the leader keeps its epoch, the
        // newcomer is drained but not yet in-sync, the departed replica is
        // gone from both lists.
        image.apply(&MetadataRecord::ReassignPartition {
            topic: "orders".into(),
            partition: 0,
            replicas: vec![1, 3, 4],
        });
        let spec = &image.topic_by_name("orders").unwrap().partitions[&0];
        assert_eq!(spec.replicas, vec![1, 3, 4]);
        assert_eq!(spec.leader, 1);
        assert_eq!(spec.leader_epoch, 3, "a staying leader keeps its epoch");
        assert_eq!(spec.isr, vec![1, 3]);

        // Replay of the same target is a no-op.
        image.apply(&MetadataRecord::ReassignPartition {
            topic: "orders".into(),
            partition: 0,
            replicas: vec![1, 3, 4],
        });
        let spec = &image.topic_by_name("orders").unwrap().partitions[&0];
        assert_eq!(spec.replicas, vec![1, 3, 4]);
        assert_eq!(spec.isr, vec![1, 3]);
    }

    #[test]
    fn reassign_promotes_an_isr_member_when_the_leader_leaves() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(12),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2],
                isr: vec![1, 2],
            }],
            configs: Vec::new(),
        });

        // Broker 1 is being decommissioned: broker 2 (already in-sync) takes
        // over with a bumped epoch, and the ISR keeps only the survivors.
        image.apply(&MetadataRecord::ReassignPartition {
            topic: "orders".into(),
            partition: 0,
            replicas: vec![2],
        });
        let spec = &image.topic_by_name("orders").unwrap().partitions[&0];
        assert_eq!(spec.replicas, vec![2]);
        assert_eq!(spec.leader, 2);
        assert_eq!(spec.leader_epoch, 1);
        assert_eq!(spec.isr, vec![2]);
    }

    #[test]
    fn reassign_refuses_to_promote_a_cold_replica() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(13),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1],
                isr: vec![1],
            }],
            configs: Vec::new(),
        });

        // Moving [1] -> [2] in one step would hand leadership to a replica
        // with an empty log: every offset already produced would vanish.
        // The apply drops the record; the reassignment must go in two steps
        // ([1] -> [1,2], wait for ISR, then -> [2]).
        image.apply(&MetadataRecord::ReassignPartition {
            topic: "orders".into(),
            partition: 0,
            replicas: vec![2],
        });
        let spec = &image.topic_by_name("orders").unwrap().partitions[&0];
        assert_eq!(spec.replicas, vec![1], "cold-replica reassignment must not apply");
        assert_eq!(spec.leader, 1);
    }

    #[test]
    fn reassign_record_roundtrips() {
        let record = MetadataRecord::ReassignPartition {
            topic: "orders".into(),
            partition: 0,
            replicas: vec![2, 3, 4],
        };
        let decoded = MetadataRecord::decode(&record.encode()).unwrap();
        assert_eq!(decoded, record);
    }

    #[test]
    fn apply_roundtrip() {
        let record = MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(9),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1],
                isr: vec![1],
            }],
            configs: vec![("min.insync.replicas".into(), "2".into())],
        };
        let decoded = MetadataRecord::decode(&record.encode()).unwrap();
        let mut image = MetadataImage::default();
        image.apply(&decoded);
        let topic = image.topic_by_name("orders").unwrap();
        assert_eq!(topic.partitions[&0].leader, 1);
        assert_eq!(topic.min_insync_replicas(1), 2);
        assert_eq!(topic.configs["min.insync.replicas"], "2");
    }

    #[test]
    fn update_partition_changes_leader_and_isr_only() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(7),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2, 3],
                isr: vec![1, 2, 3],
            }],
            configs: Vec::new(),
        });
        let record = MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 1,
            isr: vec![2, 3],
        };
        let decoded = MetadataRecord::decode(&record.encode()).unwrap();
        assert_eq!(decoded, record);
        image.apply(&decoded);
        let spec = &image.topic_by_name("orders").unwrap().partitions[&0];
        assert_eq!((spec.leader, spec.leader_epoch), (2, 1));
        assert_eq!(spec.isr, vec![2, 3]);
        assert_eq!(spec.replicas, vec![1, 2, 3], "ISR changes never reassign replicas");

        // Unknown topics are ignored instead of creating partial state.
        image.apply(&MetadataRecord::UpdatePartition {
            topic: "missing".into(),
            partition: 0,
            leader: 1,
            leader_epoch: 0,
            isr: vec![1],
        });
        assert!(image.topic_by_name("missing").is_none());
    }

    #[test]
    fn min_insync_falls_back_to_broker_default() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "plain".into(),
            id: Uuid::from_u128(3),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2],
                isr: vec![1, 2],
            }],
            configs: vec![],
        });
        let topic = image.topic_by_name("plain").unwrap();
        assert_eq!(topic.min_insync_replicas(1), 1);
        assert_eq!(topic.min_insync_replicas(2), 2);
    }

    fn spec(partition: i32, replicas: Vec<i32>) -> PartitionSpec {
        PartitionSpec {
            partition,
            leader: replicas.first().copied().unwrap_or(-1),
            leader_epoch: 0,
            replicas: replicas.clone(),
            isr: replicas,
        }
    }

    #[test]
    fn create_partitions_record_roundtrip_and_apply() {
        let record = MetadataRecord::CreatePartitions {
            topic: "orders".into(),
            added: vec![spec(1, vec![2, 3]), spec(2, vec![3, 1])],
        };
        assert_eq!(MetadataRecord::decode(&record.encode()).unwrap(), record);

        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::new_v4(),
            internal: false,
            partitions: vec![spec(0, vec![1, 2])],
            configs: vec![],
        });
        image.apply(&record);
        let topic = image.topic_by_name("orders").unwrap();
        assert_eq!(topic.partitions.len(), 3, "two partitions grew onto the topic");
        // Replaying the same record adds nothing: application is idempotent.
        image.apply(&record);
        assert_eq!(image.topic_by_name("orders").unwrap().partitions.len(), 3);
    }

    #[test]
    fn alter_configs_record_roundtrip_and_apply() {
        let record = MetadataRecord::AlterTopicConfigs {
            topic: "orders".into(),
            configs: vec![("min.insync.replicas".into(), "2".into())],
        };
        assert_eq!(MetadataRecord::decode(&record.encode()).unwrap(), record);

        let mut image = MetadataImage::default();
        let id = Uuid::new_v4();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id,
            internal: false,
            partitions: vec![spec(0, vec![1])],
            configs: vec![("retention.ms".into(), "60000".into())],
        });
        image.apply(&record);
        let topic = image.topic_by_name("orders").unwrap();
        // Upserted key changes; untouched key survives.
        assert_eq!(topic.min_insync_replicas(1), 2);
        assert_eq!(topic.configs.get("retention.ms").map(String::as_str), Some("60000"));
        // The snapshot encoder carries the new config through reopen.
        let reopened = MetadataImage::decode(&image.encode()).unwrap();
        assert_eq!(reopened.topic_by_name("orders").unwrap().min_insync_replicas(1), 2);
    }
}
