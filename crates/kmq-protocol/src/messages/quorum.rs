use super::finish;
use crate::codec::{
    self, write_array_len, write_bool, write_compact_array_len, write_compact_bytes,
    write_compact_string, write_i16, write_i32, write_i64, write_nullable_string, write_string,
    write_tags, write_u8, Decoder, Result,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteRequest {
    pub cluster_id: String,
    pub topics: Vec<VoteTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteTopic {
    pub name: String,
    pub partitions: Vec<VotePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VotePartition {
    pub partition_index: i32,
    pub replica_epoch: i32,
    pub replica_id: i32,
    pub last_offset_epoch: i32,
    pub last_offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteResponse {
    pub error_code: i16,
    pub topics: Vec<VoteResponseTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteResponseTopic {
    pub name: String,
    pub partitions: Vec<VoteResponsePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub vote_granted: bool,
}

pub fn encode_vote_request(req: &VoteRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.cluster_id);
    write_compact_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i32(&mut out, partition.replica_epoch);
            write_i32(&mut out, partition.replica_id);
            write_i32(&mut out, partition.last_offset_epoch);
            write_i64(&mut out, partition.last_offset);
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_vote_request(buf: &[u8]) -> Result<VoteRequest> {
    let mut dec = Decoder::new(buf);
    let cluster_id = dec.read_compact_string()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(VotePartition {
                partition_index: dec.read_i32()?,
                replica_epoch: dec.read_i32()?,
                replica_id: dec.read_i32()?,
                last_offset_epoch: dec.read_i32()?,
                last_offset: dec.read_i64()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(VoteTopic { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(VoteRequest { cluster_id, topics })
}

pub fn encode_vote_response(resp: &VoteResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i16(&mut out, resp.error_code);
    write_compact_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i16(&mut out, partition.error_code);
            write_i32(&mut out, partition.leader_id);
            write_i32(&mut out, partition.leader_epoch);
            write_bool(&mut out, partition.vote_granted);
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_vote_response(buf: &[u8]) -> Result<VoteResponse> {
    let mut dec = Decoder::new(buf);
    let error_code = dec.read_i16()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(VoteResponsePartition {
                partition_index: dec.read_i32()?,
                error_code: dec.read_i16()?,
                leader_id: dec.read_i32()?,
                leader_epoch: dec.read_i32()?,
                vote_granted: dec.read_bool()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(VoteResponseTopic { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(VoteResponse { error_code, topics })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochTopic<P> {
    pub name: String,
    pub partitions: Vec<P>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginEpochPartition {
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndEpochPartition {
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub preferred_successors: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
    pub leader_id: i32,
    pub leader_epoch: i32,
}

pub fn encode_begin_quorum_request(
    cluster_id: Option<&str>,
    topics: &[EpochTopic<BeginEpochPartition>],
) -> Vec<u8> {
    let mut out = Vec::new();
    write_nullable_string(&mut out, cluster_id);
    write_array_len(&mut out, topics.len());
    for topic in topics {
        write_string(&mut out, &topic.name);
        write_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i32(&mut out, partition.leader_id);
            write_i32(&mut out, partition.leader_epoch);
        }
    }
    out
}

pub fn decode_begin_quorum_request(
    buf: &[u8],
) -> Result<(Option<String>, Vec<EpochTopic<BeginEpochPartition>>)> {
    let mut dec = Decoder::new(buf);
    let cluster_id = dec.read_nullable_string()?;
    let n = dec.read_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_string()?;
        let p = dec.read_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(BeginEpochPartition {
                partition_index: dec.read_i32()?,
                leader_id: dec.read_i32()?,
                leader_epoch: dec.read_i32()?,
            });
        }
        topics.push(EpochTopic { name, partitions });
    }
    finish(&dec)?;
    Ok((cluster_id, topics))
}

pub fn encode_end_quorum_request(
    cluster_id: Option<&str>,
    topics: &[EpochTopic<EndEpochPartition>],
) -> Vec<u8> {
    let mut out = Vec::new();
    write_nullable_string(&mut out, cluster_id);
    write_array_len(&mut out, topics.len());
    for topic in topics {
        write_string(&mut out, &topic.name);
        write_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i32(&mut out, partition.leader_id);
            write_i32(&mut out, partition.leader_epoch);
            write_array_len(&mut out, partition.preferred_successors.len());
            for id in &partition.preferred_successors {
                write_i32(&mut out, *id);
            }
        }
    }
    out
}

pub fn decode_end_quorum_request(
    buf: &[u8],
) -> Result<(Option<String>, Vec<EpochTopic<EndEpochPartition>>)> {
    let mut dec = Decoder::new(buf);
    let cluster_id = dec.read_nullable_string()?;
    let n = dec.read_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_string()?;
        let p = dec.read_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            let partition_index = dec.read_i32()?;
            let leader_id = dec.read_i32()?;
            let leader_epoch = dec.read_i32()?;
            let s = dec.read_array_len()?;
            let mut preferred_successors = Vec::with_capacity(s);
            for _ in 0..s {
                preferred_successors.push(dec.read_i32()?);
            }
            partitions.push(EndEpochPartition {
                partition_index,
                leader_id,
                leader_epoch,
                preferred_successors,
            });
        }
        topics.push(EpochTopic { name, partitions });
    }
    finish(&dec)?;
    Ok((cluster_id, topics))
}

pub fn encode_epoch_response(error_code: i16, topics: &[EpochTopic<EpochResponsePartition>]) -> Vec<u8> {
    let mut out = Vec::new();
    write_i16(&mut out, error_code);
    write_array_len(&mut out, topics.len());
    for topic in topics {
        write_string(&mut out, &topic.name);
        write_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i16(&mut out, partition.error_code);
            write_i32(&mut out, partition.leader_id);
            write_i32(&mut out, partition.leader_epoch);
        }
    }
    out
}

pub fn decode_epoch_response(
    buf: &[u8],
) -> Result<(i16, Vec<EpochTopic<EpochResponsePartition>>)> {
    let mut dec = Decoder::new(buf);
    let error_code = dec.read_i16()?;
    let n = dec.read_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_string()?;
        let p = dec.read_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(EpochResponsePartition {
                partition_index: dec.read_i32()?,
                error_code: dec.read_i16()?,
                leader_id: dec.read_i32()?,
                leader_epoch: dec.read_i32()?,
            });
        }
        topics.push(EpochTopic { name, partitions });
    }
    finish(&dec)?;
    Ok((error_code, topics))
}

/// Inter-broker Raft frame carried on API key 102.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftMessage {
    Vote {
        term: i32,
        candidate_id: i32,
        last_log_index: i64,
        last_log_term: i32,
    },
    Append {
        term: i32,
        leader_id: i32,
        prev_log_index: i64,
        prev_log_term: i32,
        entries: Vec<RaftEntry>,
        leader_commit: i64,
    },
    /// Served when a follower needs entries the leader already compacted into
    /// its snapshot. `data` carries the opaque state snapshot; the leader's
    /// transport back-fills it before sending.
    Snapshot {
        term: i32,
        leader_id: i32,
        last_index: i64,
        last_term: i32,
        data: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftEntry {
    pub term: i32,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftResponse {
    Vote {
        term: i32,
        voter_id: i32,
        granted: bool,
    },
    Append {
        term: i32,
        follower_id: i32,
        success: bool,
        match_index: i64,
    },
}

pub fn encode_raft_message(msg: &RaftMessage) -> Vec<u8> {
    let mut out = Vec::new();
    match msg {
        RaftMessage::Vote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            write_u8(&mut out, 1);
            write_i32(&mut out, *term);
            write_i32(&mut out, *candidate_id);
            write_i64(&mut out, *last_log_index);
            write_i32(&mut out, *last_log_term);
        }
        RaftMessage::Append {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } => {
            write_u8(&mut out, 2);
            write_i32(&mut out, *term);
            write_i32(&mut out, *leader_id);
            write_i64(&mut out, *prev_log_index);
            write_i32(&mut out, *prev_log_term);
            write_i64(&mut out, *leader_commit);
            write_compact_array_len(&mut out, entries.len());
            for entry in entries {
                write_i32(&mut out, entry.term);
                write_compact_bytes(&mut out, &entry.data);
                write_tags(&mut out);
            }
        }
        RaftMessage::Snapshot {
            term,
            leader_id,
            last_index,
            last_term,
            data,
        } => {
            write_u8(&mut out, 3);
            write_i32(&mut out, *term);
            write_i32(&mut out, *leader_id);
            write_i64(&mut out, *last_index);
            write_i32(&mut out, *last_term);
            write_compact_bytes(&mut out, data);
        }
    }
    write_tags(&mut out);
    out
}

pub fn decode_raft_message(buf: &[u8]) -> Result<RaftMessage> {
    let mut dec = Decoder::new(buf);
    let kind = dec.read_u8()?;
    let msg = match kind {
        1 => RaftMessage::Vote {
            term: dec.read_i32()?,
            candidate_id: dec.read_i32()?,
            last_log_index: dec.read_i64()?,
            last_log_term: dec.read_i32()?,
        },
        2 => {
            let term = dec.read_i32()?;
            let leader_id = dec.read_i32()?;
            let prev_log_index = dec.read_i64()?;
            let prev_log_term = dec.read_i32()?;
            let leader_commit = dec.read_i64()?;
            let n = dec.read_compact_array_len()?;
            let mut entries = Vec::with_capacity(n);
            for _ in 0..n {
                entries.push(RaftEntry {
                    term: dec.read_i32()?,
                    data: dec.read_compact_bytes()?,
                });
                dec.read_tagged_fields()?;
            }
            RaftMessage::Append {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            }
        }
        3 => {
            let term = dec.read_i32()?;
            let leader_id = dec.read_i32()?;
            let last_index = dec.read_i64()?;
            let last_term = dec.read_i32()?;
            let data = dec.read_compact_bytes()?;
            RaftMessage::Snapshot {
                term,
                leader_id,
                last_index,
                last_term,
                data,
            }
        }
        other => {
            return Err(codec::ProtocolError(format!("unknown raft message {other}")));
        }
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(msg)
}

pub fn encode_raft_response(resp: &RaftResponse) -> Vec<u8> {
    let mut out = Vec::new();
    match resp {
        RaftResponse::Vote {
            term,
            voter_id,
            granted,
        } => {
            write_u8(&mut out, 1);
            write_i32(&mut out, *term);
            write_i32(&mut out, *voter_id);
            write_bool(&mut out, *granted);
        }
        RaftResponse::Append {
            term,
            follower_id,
            success,
            match_index,
        } => {
            write_u8(&mut out, 2);
            write_i32(&mut out, *term);
            write_i32(&mut out, *follower_id);
            write_bool(&mut out, *success);
            write_i64(&mut out, *match_index);
        }
    }
    write_tags(&mut out);
    out
}

pub fn decode_raft_response(buf: &[u8]) -> Result<RaftResponse> {
    let mut dec = Decoder::new(buf);
    let kind = dec.read_u8()?;
    let resp = match kind {
        1 => RaftResponse::Vote {
            term: dec.read_i32()?,
            voter_id: dec.read_i32()?,
            granted: dec.read_bool()?,
        },
        2 => RaftResponse::Append {
            term: dec.read_i32()?,
            follower_id: dec.read_i32()?,
            success: dec.read_bool()?,
            match_index: dec.read_i64()?,
        },
        other => {
            return Err(codec::ProtocolError(format!("unknown raft response {other}")));
        }
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(resp)
}

/// Partition leader report on API key 103: replicas it observed fully caught up
/// (`caught_up`, candidates for re-adding) and replicas whose replication has
/// stalled while still nominally in the ISR (`lagging`, candidates for removal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsrReport {
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub topic: String,
    pub partition: i32,
    pub caught_up: Vec<i32>,
    pub lagging: Vec<i32>,
}

fn write_replicas(out: &mut Vec<u8>, replicas: &[i32]) {
    write_i32(out, replicas.len() as i32);
    for replica in replicas {
        write_i32(out, *replica);
    }
}

fn read_replicas(dec: &mut Decoder<'_>, field: &str) -> Result<Vec<i32>> {
    let n = dec.read_i32()?;
    if n < 0 {
        return Err(codec::ProtocolError(format!("negative {field} count")));
    }
    if n as usize > dec.remaining() / 4 {
        return Err(codec::ProtocolError(format!("{field} count exceeds buffer")));
    }
    let mut replicas = Vec::with_capacity(n as usize);
    for _ in 0..n {
        replicas.push(dec.read_i32()?);
    }
    Ok(replicas)
}

pub fn encode_isr_report(report: &IsrReport) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, report.leader_id);
    write_i32(&mut out, report.leader_epoch);
    write_string(&mut out, &report.topic);
    write_i32(&mut out, report.partition);
    write_replicas(&mut out, &report.caught_up);
    write_replicas(&mut out, &report.lagging);
    out
}

pub fn decode_isr_report(buf: &[u8]) -> Result<IsrReport> {
    let mut dec = Decoder::new(buf);
    let leader_id = dec.read_i32()?;
    let leader_epoch = dec.read_i32()?;
    let topic = dec.read_string()?;
    let partition = dec.read_i32()?;
    let caught_up = read_replicas(&mut dec, "caught_up")?;
    let lagging = read_replicas(&mut dec, "lagging")?;
    finish(&dec)?;
    Ok(IsrReport {
        leader_id,
        leader_epoch,
        topic,
        partition,
        caught_up,
        lagging,
    })
}

pub fn encode_isr_report_response(error_code: i16) -> Vec<u8> {
    let mut out = Vec::new();
    write_i16(&mut out, error_code);
    out
}

pub fn decode_isr_report_response(buf: &[u8]) -> Result<i16> {
    let mut dec = Decoder::new(buf);
    let error_code = dec.read_i16()?;
    finish(&dec)?;
    Ok(error_code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isr_report_roundtrips() {
        let report = IsrReport {
            leader_id: 2,
            leader_epoch: 3,
            topic: "orders".into(),
            partition: 1,
            caught_up: vec![1, 3],
            lagging: vec![4],
        };
        assert_eq!(decode_isr_report(&encode_isr_report(&report)).unwrap(), report);
        let empty = IsrReport { caught_up: Vec::new(), lagging: Vec::new(), ..report.clone() };
        assert_eq!(decode_isr_report(&encode_isr_report(&empty)).unwrap(), empty);
        assert!(decode_isr_report(&encode_isr_report(&report)[..8]).is_err());
        // A truncated lagging list must not decode into a partial report.
        let bytes = encode_isr_report(&report);
        assert!(decode_isr_report(&bytes[..bytes.len() - 2]).is_err());
        assert_eq!(decode_isr_report_response(&encode_isr_report_response(19)).unwrap(), 19);
    }
}
