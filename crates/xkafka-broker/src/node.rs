//! In-memory broker state: metadata Raft log, partition logs, coordinators.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::sync::{Arc, atomic::Ordering};
use crate::routing::{Routes, Route, RouteTable, StopSignal};

use tokio::sync::oneshot;
use uuid::Uuid;
use xkafka_coordinator::{
    CompletedSync, EndPlan, GroupCoordinator, JoinOutcome, PendingOffset, SavedTransaction, SyncOutcome,
    TxnCoordinator, TxnPhase, INVALID_REQUEST, NONE,
};
use xkafka_metadata::{MetadataImage, MetadataRecord, PartitionSpec, CONSUMER_OFFSETS_TOPIC};

/// Upper bound on ISR records proposed in a single tick, so one mass outage
/// cannot flood the metadata log.
const MAX_ISR_UPDATES_PER_TICK: usize = 16;
use xkafka_protocol::codec::{
    write_i16, write_i32, write_i64, write_nullable_string, write_string, write_u8, Decoder,
};
use xkafka_protocol::{
    batch_frame_len, decode_batches, encode_add_partitions_response,
    encode_batch, encode_create_topics_response, encode_delete_topics_response,
    encode_alter_configs_response, encode_create_partitions_response,
    encode_describe_configs_response, encode_describe_groups_response,
    encode_delete_records_response, decode_delete_records_response,
    encode_describe_cluster_response, decode_describe_cluster_response, DescribeClusterResponse,
    DescribeClusterBroker, DESCRIBE_CLUSTER,
    DeleteRecordsRequest, DeleteRecordsResponse, DeleteRecordsResponsePartition,
    DeleteRecordsResponseTopic, DeleteRecordsTopic, DeleteRecordsPartition,
    encode_fetch_response, encode_find_coordinator_response,
    encode_heartbeat_response, encode_init_producer_id_response, encode_join_group_response,
    encode_leave_group_response, encode_list_groups_response, encode_list_offsets_response, encode_metadata_response,
    encode_offset_commit_response, encode_offset_fetch_response, encode_produce_response,
    encode_simple_error, encode_sync_group_response, encode_txn_offset_commit_response, read_batch_last_offset_delta,
    AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, Coordinator,
    CreateTopicsRequest, CreateTopicsResponse, CreatableTopicResult, DeleteTopicsRequest,
    DeleteTopicsResult, DescribedGroup, DescribeConfigsEntry, DescribeConfigsResource,
    CreatePartitionsRequest, CreatePartitionsResult, AlterConfigsRequest, AlterConfigsResult,
    DescribeConfigsResult, DescribeGroupMember, EndTxnRequest, FetchRequest,
    FetchResponse, FetchResponsePartition, FetchResponseTopic, FindCoordinatorRequest, IsrReport,
    FindCoordinatorResponse, HeartbeatRequest, HeartbeatResponse, InitProducerIdRequest,
    InitProducerIdResponse, JoinGroupRequest, JoinGroupResponse, JoinMember, LeaveGroupRequest,
    LeaveGroupResponse, LeaveMemberResult, ListGroup, ListOffsetsRequest, ListOffsetsResponse,
    ListOffsetsResponsePartition, ListOffsetsResponseTopic, MetadataBroker, MetadataPartition,
    MetadataRequest, MetadataResponse, MetadataTopic, OffsetCommitRequest, OffsetCommitResponse,
    OffsetCommitResponsePartition, OffsetCommitResponseTopic, OffsetFetchRequest, OffsetFetchResponse,
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponseTopic, ProduceRequest,
    ProduceResponse, ProduceResponsePartition, ProduceResponseTopic, RaftEntry, RaftMessage,
    RaftResponse, Record, RecordBatch, SimpleErrorResponse, SyncGroupRequest, SyncGroupResponse,
    TxnOffsetCommitRequest, TxnPartitionResult, TxnTopicResult, COORDINATOR_NOT_AVAILABLE,
    EARLIEST_TIMESTAMP, INVALID_CONFIG, INVALID_PARTITIONS, INVALID_REPLICA_ASSIGNMENT,
    INVALID_REPLICATION_FACTOR,
    ISOLATION_READ_COMMITTED, LATEST_TIMESTAMP, NOT_COORDINATOR, NOT_ENOUGH_REPLICAS,
    NOT_LEADER_OR_FOLLOWER, OFFSET_OUT_OF_RANGE, REQUEST_TIMED_OUT, TOPIC_ALREADY_EXISTS,
    UNKNOWN_TOPIC_OR_PARTITION,
    AlterReassignPartitionsRequest, AlterReassignPartitionsResponse,
    AlterReassignResult, encode_alter_reassign_partitions_response,
};
use xkafka_raft::{Config, Envelope, HardState, Raft, Ready};
use xkafka_storage::LogManager;

use crate::{BrokerConfig, BrokerError, Voter};

pub(crate) enum Action {
    Respond(Vec<u8>),
    Silent,
    Close,
    Later(oneshot::Receiver<Vec<u8>>),
    Markers(MarkerJob),
}

/// An offset-commit response held back until replication covers it.
pub(crate) struct CommitWait {
    waits: Vec<(i32, i64)>,
    body: Vec<u8>,
    /// Released on the deadline instead of `body`: a stalled ack must
    /// report a retriable error, never a success it cannot vouch for.
    timeout_body: Vec<u8>,
    tx: oneshot::Sender<Vec<u8>>,
    deadline_ms: u64,
}

pub(crate) struct RemoteMarker {
    pub addr: String,
    pub topic: String,
    pub partition: i32,
    pub records: Vec<u8>,
}

pub(crate) struct MarkerJob {
    pub transactional_id: String,
    pub plan: EndPlan,
    pub targets: Vec<RemoteMarker>,
}

struct DirLock {
    // Keep the inode and its OS lock alive. Never unlink the file: another process
    // could otherwise lock a replacement inode while this one is still owned.
    _file: File,
}

impl DirLock {
    fn acquire(dir: &Path) -> Result<Self, BrokerError> {
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(dir.join("lock"))
            .map_err(|error| BrokerError(format!("cannot open directory lock {}: {error}", dir.display())))?;
        file.try_lock().map_err(|error| {
            BrokerError(format!("data directory {} is in use ({error})", dir.display()))
        })?;
        Ok(Self { _file: file })
    }
}

struct InflightCreate {
    slots: Vec<CreateSlot>,
    tx: oneshot::Sender<Vec<u8>>,
}

enum CreateSlot {
    Ready(CreatableTopicResult),
    Wait(String),
}

#[derive(Clone)]
pub(crate) struct ReplicaFetch {
    pub follower_id: i32,
    pub leader_id: i32,
    pub addr: String,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub leader_epoch: i32,
}

pub(crate) struct Node {
    id: i32,
    cluster_id: String,
    dir: PathBuf,
    configured: Vec<Voter>,
    peers: BTreeMap<i32, (String, i32)>,
    allow_auto: bool,
    allow_unclean_election: bool,
    default_min_isr: i32,
    offsets_topic_partitions: i32,
    snapshot_interval: i64,
    isr_timeout_ticks: u32,
    /// How long an in-sync replica may stay behind the leader's end offset
    /// before the leader reports it as lagging (Kafka's
    /// `replica.lag.time.max.ms`). Independent of the Raft-heartbeat timeout,
    /// which only notices processes that stopped answering altogether.
    replica_lag_timeout_ms: u64,
    /// How many records an in-sync replica may fall behind the leader's end
    /// offset before the leader reports it as lagging regardless of whether it
    /// is still advancing (Kafka's `replica.lag.max.messages`). `u64::MAX`
    /// disables the count and keeps the time-only judgment: a replica that is
    /// slower than the writer but still moving is never shrunk.
    replica_lag_max_records: u64,
    isr_report_last: BTreeMap<(String, i32), u64>,
    raft: Raft,
    image: MetadataImage,
    raft_log: Vec<RaftEntry>,
    /// Highest Raft index folded into `metadata.snapshot`. -1 means no snapshot
    /// has been loaded or written; reopen replays `raft.log` from the start.
    snapshot_at: i64,
    /// Offsets partitions this broker currently leads (coordinator duty for
    /// the groups hashing onto them). A growth in the set replays the local
    /// offsets replicas so a promoted coordinator serves committed offsets.
    offsets_led_partitions: BTreeSet<i32>,
    /// Commit acks parked until the offsets partition's ISR replicas have
    /// fetched the records. Driven by `tick`; bounded by a deadline so a
    /// stalled replica degrades to fire-and-forget instead of hanging.
    commit_waits: Vec<CommitWait>,
    /// Compaction point of the Raft log: entries through this index live only
    /// in `metadata.snapshot`; the physical `raft.log` resumes after it.
    raft_base: (i64, i32),
    logs: LogManager,
    groups: GroupCoordinator,
    txns: TxnCoordinator,
    outbound: Vec<(i32, RaftMessage)>,
    join_waiters: BTreeMap<(String, String), oneshot::Sender<Vec<u8>>>,
    sync_waiters: BTreeMap<(String, String), oneshot::Sender<Vec<u8>>>,
    creates: Vec<InflightCreate>,
    proposed_register: BTreeMap<i32, i32>,
    proposed_offsets_term: Option<i32>,
    dir_lock: Option<DirLock>,
    halted: bool,
    pub(crate) halt_signal: Arc<StopSignal>,
    pub(crate) data_routes: Routes,
    fail_raft_sync: bool,
    fail_marker_partition: Option<(String, i32)>,
    fail_offset_append: bool,
    pub(crate) replication_stopped: BTreeSet<(String, i32)>,
    pending_end_errors: BTreeMap<String, i16>,
}

impl Node {
    pub(crate) fn open(config: &BrokerConfig, port: i32) -> Result<Self, BrokerError> {
        fs::create_dir_all(&config.dir).map_err(|e| BrokerError(e.to_string()))?;
        let dir_lock = DirLock::acquire(&config.dir)?;
        let cluster_id = load_cluster_id(&config.dir, config.cluster_id.clone())?;
        let hard = load_hard(&config.dir);
        let raft_log = load_raft_log(&config.dir)?;
        // A metadata snapshot folds the image through `snapshot.commit_index`;
        // reopen only needs to replay `raft.log` entries past that point. A
        // missing or corrupt snapshot falls back to a full replay, so recovery
        // correctness never depends on it — only recovery speed does.
        let (mut image, snapshot_at) = match load_metadata_snapshot(&config.dir) {
            Some((snap_commit, _, snap_image)) if snap_commit <= hard.commit_index => {
                (snap_image, snap_commit)
            }
            _ => (MetadataImage::default(), -1),
        };
        let apply_from = (snapshot_at + 1).max(0) as usize;
        if hard.commit_index >= 0 {
            for (idx, entry) in raft_log
                .iter()
                .enumerate()
                .take((hard.commit_index + 1) as usize)
            {
                if idx < apply_from {
                    continue;
                }
                if entry.data.is_empty() {
                    continue;
                }
                if let Ok(record) = MetadataRecord::decode(&entry.data) {
                    image.apply(&record);
                }
            }
        }
        let mut configured = if config.voters.is_empty() {
            vec![Voter {
                id: config.node_id,
                host: config.advertised_host.clone(),
                port,
            }]
        } else {
            config.voters.clone()
        };
        for voter in &mut configured {
            if voter.id == config.node_id && voter.port == 0 {
                voter.port = port;
            }
        }
        let voter_ids: Vec<i32> = configured.iter().map(|voter| voter.id).collect();
        let raft_base = load_raft_base(&config.dir);
        let raft = Raft::restore_with_base(
            Config {
                id: config.node_id,
                voters: voter_ids,
                election_timeout: config.election_ticks.max(1),
                heartbeat_timeout: 1,
            },
            hard,
            raft_log.clone(),
            raft_base.0,
            raft_base.1,
        );
        let mut logs = LogManager::open_with_mode(config.dir.join("topics"), config.segment_max_bytes, config.persistence_mode)
            .map_err(|e| BrokerError(e.to_string()))?;
        let mut groups = GroupCoordinator::new(config.node_id, config.rebalance_delay_ms);
        let mut txns = load_txns(&config.dir, config.node_id)?;
        let offsets_partitions = image
            .topic_by_name(CONSUMER_OFFSETS_TOPIC)
            .map(|topic| topic.partitions.len() as i32)
            .unwrap_or(1)
            .max(1);
        replay_offsets(&mut logs, &mut groups, &mut txns, offsets_partitions);
        // Open already replayed the local offsets copies above; this only
        // tracks transitions, so seed it with the current leadership.
        let offsets_led_partitions: BTreeSet<i32> = image
            .topic_by_name(CONSUMER_OFFSETS_TOPIC)
            .map(|topic| {
                topic
                    .partitions
                    .iter()
                    .filter(|(_, spec)| spec.leader == config.node_id)
                    .map(|(index, _)| *index)
                    .collect()
            })
            .unwrap_or_default();
        let mut node = Self {
            id: config.node_id,
            cluster_id,
            dir: config.dir.clone(),
            peers: configured.iter().map(|voter| (voter.id, (voter.host.clone(), voter.port))).collect(),
            configured,
            allow_auto: config.allow_auto_topic_creation,
            allow_unclean_election: config.allow_unclean_election,
            default_min_isr: config.min_insync_replicas.max(1),
            offsets_topic_partitions: config.offsets_topic_partitions.max(1),
            snapshot_interval: config.snapshot_interval,
            isr_timeout_ticks: config.isr_timeout_ticks.max(1),
            replica_lag_timeout_ms: config.replica_lag_timeout_ms.max(1),
            replica_lag_max_records: config.replica_lag_max_records,
            isr_report_last: BTreeMap::new(),
            raft,
            image,
            raft_log,
            snapshot_at,
            offsets_led_partitions,
            commit_waits: Vec::new(),
            raft_base,
            logs,
            groups,
            txns,
            outbound: Vec::new(),
            join_waiters: BTreeMap::new(),
            sync_waiters: BTreeMap::new(),
            creates: Vec::new(),
            proposed_register: BTreeMap::new(),
            proposed_offsets_term: None,
            dir_lock: Some(dir_lock),
            halted: false,
            halt_signal: Arc::new(StopSignal::new(false)),
            data_routes: Arc::new(RouteTable::new(BTreeMap::new())),
            fail_raft_sync: false,
            fail_marker_partition: None,
            fail_offset_append: false,
            replication_stopped: BTreeSet::new(),
            pending_end_errors: BTreeMap::new(),
        };
        node.ensure_topic_dirs();
        if node.configured.len() == 1 {
            for _ in 0..64 {
                if node.raft.is_leader() {
                    break;
                }
                let ready = node.raft.tick();
                node.absorb(ready, None);
            }
            node.ensure_bootstrap();
        }
        Ok(node)
    }

    pub(crate) fn tick(&mut self, now_ms: u64) {
        if self.is_halted() {
            return;
        }
        let ready = self.raft.tick();
        self.absorb(ready, None);
        self.ensure_bootstrap();
        self.reconcile_isr();
        self.enforce_retention();
        self.compact_topics(now_ms);
        for done in self.groups.advance(now_ms) {
            if let Some(tx) = self.join_waiters.remove(&(done.group, done.member_id.clone())) {
                let _ = tx.send(encode_join_outcome(&done.outcome));
            }
        }
        self.resolve_commit_waits(now_ms);
    }

    /// Retention sweep: for every topic carrying `retention.ms` (time) or
    /// `retention.bytes` (size), drop eligible sealed segments on its
    /// partition logs. Runs on each tick; per-partition cost is one stat() on
    /// the active segment plus a cheap check on sealed ones, so frequent
    /// sweeps are harmless. Topics without either config are never swept.
    fn enforce_retention(&mut self) {
        let plans: Vec<(String, Vec<i32>, Option<u64>, Option<u64>)> = self
            .image
            .topics
            .values()
            .filter_map(|topic| {
                let retention_ms = topic.configs.get("retention.ms").and_then(|value| value.parse::<u64>().ok());
                let retention_bytes =
                    topic.configs.get("retention.bytes").and_then(|value| value.parse::<u64>().ok());
                if retention_ms.is_none() && retention_bytes.is_none() {
                    return None;
                }
                Some((
                    topic.name.clone(),
                    topic.partitions.keys().copied().collect(),
                    retention_ms,
                    retention_bytes,
                ))
            })
            .collect();
        for (topic, partitions, retention_ms, retention_bytes) in plans {
            for partition in partitions {
                if let Some(log) = self.logs.get(&topic, partition) {
                    if let Some(retention_ms) = retention_ms {
                        let _ = log.with_log(|log| log.enforce_retention(Duration::from_millis(retention_ms)));
                    }
                    if let Some(retention_bytes) = retention_bytes {
                        let _ = log.with_log(|log| log.enforce_retention_bytes(retention_bytes));
                    }
                }
            }
        }
    }

    /// Compaction sweep: topics carrying `cleanup.policy=compact` get their
    /// sealed prefixes rewritten to the latest record per key. `Log::compact`
    /// throttles itself, so calling every tick is cheap (one clock check per
    /// partition).
    fn compact_topics(&mut self, now_ms: u64) {
        /// Kafka's default delete retention: 24h.
        const DEFAULT_DELETE_RETENTION_MS: u64 = 86_400_000;
        let topics: Vec<(String, Vec<i32>, u64)> = self
            .image
            .topics
            .values()
            .filter(|topic| topic.configs.get("cleanup.policy").map(String::as_str) == Some("compact"))
            .map(|topic| {
                let delete_retention = topic
                    .configs
                    .get("delete.retention.ms")
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(DEFAULT_DELETE_RETENTION_MS);
                (topic.name.clone(), topic.partitions.keys().copied().collect(), delete_retention)
            })
            .collect();
        for (topic, partitions, delete_retention) in topics {
            for partition in partitions {
                if let Some(log) = self.logs.get(&topic, partition) {
                    let _ = log.with_log(|log| log.compact_at(now_ms, delete_retention));
                }
            }
        }
    }

    /// Prometheus text exposition of node state. Gauges only — counters that
    /// need hot-path instrumentation (records in/out) are deliberately out of
    /// scope until the data plane grows them; everything here is derivable
    /// from existing state at scrape time.
    /// The read-only operator dashboard served at `GET /` on the
    /// metrics port: one server-rendered HTML snapshot, no JavaScript,
    /// no external assets (this tree stays fully offline), auto-refresh
    /// via meta tag. Mutations stay on the CLI — the page never holds
    /// write power.
    pub(crate) fn dashboard_html(&mut self, refresh_secs: Option<u64>) -> String {
        let role = match self.raft.role() {
            xkafka_raft::Role::Leader => "leader",
            xkafka_raft::Role::Follower => "follower",
            xkafka_raft::Role::Candidate => "candidate",
        };
        let under_replicated: usize = self
            .image
            .topics
            .values()
            .flat_map(|t| t.partitions.values())
            .filter(|p| p.isr.len() < p.replicas.len())
            .count();
        let leaderless: usize = self
            .image
            .topics
            .values()
            .flat_map(|t| t.partitions.values())
            .filter(|p| p.leader < 0)
            .count();
        let mut html = String::new();
        html.push_str("<!DOCTYPE html>\n<html><head>\n<meta charset=\"utf-8\">\n");
        // Auto-refresh is opt-in (?refresh=N): a full-page reload races
        // the injected scripts of embedded previews (IDE webviews die on
        // it), and plain browsers can open /?refresh=5 for a live view.
        if let Some(secs) = refresh_secs {
            html.push_str(&format!(
                "<meta http-equiv=\"refresh\" content=\"{secs}\">\n"
            ));
        }
        html.push_str("<title>xkafka broker ");
        html.push_str(&self.id.to_string());
        html.push_str("</title>\n<style>\n");
        html.push_str("body{font-family:system-ui,sans-serif;margin:2rem;color:#1a1a2e;background:#fafafa}\n");
        html.push_str("h1{font-size:1.4rem} h2{font-size:1.1rem;margin-top:2rem}\n");
        html.push_str(".cards{display:flex;gap:1rem;flex-wrap:wrap}\n");
        html.push_str(".card{border:1px solid #ddd;border-radius:8px;padding:.8rem 1.2rem;background:#fff;min-width:9rem}\n");
        html.push_str(".card b{display:block;font-size:1.6rem}\n.bad{color:#b00020}.ok{color:#0a7d32}\n");
        html.push_str("table{border-collapse:collapse;margin-top:.6rem;background:#fff}\n");
        html.push_str("td,th{border:1px solid #ddd;padding:.35rem .8rem;font-size:.9rem;text-align:left}\n");
        html.push_str("</style>\n</head><body>\n<h1>xkafka — node ");
        html.push_str(&self.id.to_string());
        html.push_str(" <small>(");
        html.push_str(role);
        html.push_str(", term ");
        html.push_str(&self.raft.term().to_string());
        html.push_str(", commit ");
        html.push_str(&self.raft.commit_index().to_string());
        html.push_str(")</small></h1>\n");
        // SLO cards: the three numbers an operator scans first.
        html.push_str("<div class=\"cards\">\n");
        let card = |html: &mut String, label: &str, value: usize, bad: bool| {
            html.push_str("<div class=\"card\"><span>");
            html.push_str(label);
            html.push_str("</span><b class=\"");
            html.push_str(if bad { "bad" } else { "ok" });
            html.push_str("\">");
            html.push_str(&value.to_string());
            html.push_str("</b></div>\n");
        };
        card(&mut html, "under-replicated", under_replicated, under_replicated > 0);
        card(&mut html, "leaderless", leaderless, leaderless > 0);
        card(&mut html, "quorum ready", usize::from(self.quorum_ready()), !self.quorum_ready());
        card(&mut html, "topics", self.image.topics.len(), false);
        card(&mut html, "brokers", self.image.brokers.len(), false);
        card(&mut html, "groups", self.groups.group_count(), false);
        card(&mut html, "txn active", self.txns.active_count(), false);
        html.push_str("</div>\n");
        // Broker roster.
        html.push_str("<h2>brokers</h2>\n<table><tr><th>id</th><th>address</th><th>rack</th></tr>\n");
        for broker in self.image.brokers.values() {
            html.push_str(&format!(
                "<tr><td>{}</td><td>{}:{}</td><td>{}</td></tr>\n",
                broker.id,
                html_escape(&broker.host),
                broker.port,
                broker.rack.as_deref().map(html_escape).unwrap_or_default()
            ));
        }
        html.push_str("</table>\n");
        // Partitions with health flags — the meat of the page.
        html.push_str("<h2>partitions</h2>\n<table><tr><th>topic</th><th>p</th><th>leader</th><th>epoch</th><th>isr/replicas</th><th>leo</th><th>hw</th><th>state</th></tr>\n");
        for topic in self.image.topics.values() {
            for (partition, spec) in &topic.partitions {
                let (leo, hw) = self
                    .logs
                    .get(&topic.name, *partition)
                    .map(|log| (log.leo(), log.high_watermark()))
                    .unwrap_or((0, 0));
                let state = if spec.leader < 0 {
                    "LEADERLESS"
                } else if spec.isr.len() < spec.replicas.len() {
                    "UNDER-REPLICATED"
                } else {
                    "ok"
                };
                html.push_str(&format!(
                    "<tr><td>{}{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}/{}</td><td>{}</td><td>{}</td><td class=\"{}\">{}</td></tr>\n",
                    html_escape(&topic.name),
                    if topic.internal { " <small>(internal)</small>" } else { "" },
                    *partition,
                    if spec.leader < 0 { "-".to_string() } else { spec.leader.to_string() },
                    spec.leader_epoch,
                    spec.isr.len(),
                    spec.replicas.len(),
                    leo,
                    hw,
                    if state == "ok" { "ok" } else { "bad" },
                    state,
                ));
            }
        }
        html.push_str("</table>\n<p><small>read-only view — mutations go through xkafka-admin; probes: /metrics /healthz /readyz; <a href=\"/?refresh=5\">auto-refresh 5s</a></small></p>\n</body></html>\n");
        html
    }

    /// Readiness: this node knows who leads the metadata quorum (itself
    /// or a peer). A candidate is mid-election and cannot trust its
    /// routes — the load balancer's cue to stop sending traffic.
    pub(crate) fn quorum_ready(&self) -> bool {
        self.raft.role() != xkafka_raft::Role::Candidate
    }

    pub(crate) fn metrics_text(&mut self) -> String {
        let mut out = String::new();
        let help = |out: &mut String, name: &str, text: &str| {
            out.push_str(&format!("# HELP {name} {text}\n# TYPE {name} gauge\n"));
        };
        help(&mut out, "xkafka_raft_term", "Current Raft term");
        out.push_str(&format!("xkafka_raft_term {}\n", self.raft.term()));
        help(&mut out, "xkafka_raft_commit_index", "Raft commit index");
        out.push_str(&format!("xkafka_raft_commit_index {}\n", self.raft.commit_index()));
        help(&mut out, "xkafka_raft_is_leader", "1 when this node leads the metadata quorum");
        out.push_str(&format!("xkafka_raft_is_leader {}\n", i32::from(self.raft.is_leader())));
        help(&mut out, "xkafka_metadata_topics", "Topics in the applied metadata image");
        out.push_str(&format!("xkafka_metadata_topics {}\n", self.image.topics.len()));
        help(&mut out, "xkafka_metadata_brokers", "Registered brokers");
        out.push_str(&format!("xkafka_metadata_brokers {}\n", self.image.brokers.len()));
        help(&mut out, "xkafka_groups", "Consumer groups with tracked offsets");
        out.push_str(&format!("xkafka_groups {}\n", self.groups.group_count()));
        help(&mut out, "xkafka_txn_active", "Transactions not yet complete");
        out.push_str(&format!("xkafka_txn_active {}\n", self.txns.active_count()));
        // SLO gauges an operator alerts on: a partition whose ISR is
        // smaller than its replica set is under-replicated; one with no
        // leader is leaderless (the clean-only failover window). Both
        // count shrunk-but-serving and dead-waiting separately from the
        // per-partition detail above.
        let under_replicated = self
            .image
            .topics
            .values()
            .flat_map(|topic| topic.partitions.values())
            .filter(|spec| spec.isr.len() < spec.replicas.len())
            .count();
        help(&mut out, "xkafka_under_replicated_partitions", "Partitions whose ISR is smaller than the replica set");
        out.push_str(&format!("xkafka_under_replicated_partitions {under_replicated}\n"));
        let leaderless = self
            .image
            .topics
            .values()
            .flat_map(|topic| topic.partitions.values())
            .filter(|spec| spec.leader < 0)
            .count();
        help(&mut out, "xkafka_leaderless_partitions", "Partitions with no elected leader");
        out.push_str(&format!("xkafka_leaderless_partitions {leaderless}\n"));
        help(&mut out, "xkafka_quorum_ready", "1 when this node knows the metadata-quorum leader (itself or a peer)");
        out.push_str(&format!("xkafka_quorum_ready {}\n", i32::from(self.quorum_ready())));
        help(&mut out, "xkafka_log_end_offset", "Log end offset per partition");
        help(&mut out, "xkafka_isr_size", "In-sync replicas per partition");
        for (name, topic) in &self.image.topics {
            for (partition, spec) in &topic.partitions {
                let (leo, hw) = self
                    .logs
                    .get(&topic.name, *partition)
                    .map(|log| (log.leo(), log.high_watermark()))
                    .unwrap_or((0, 0));
                out.push_str(&format!(
                    "xkafka_log_end_offset{{topic=\"{}\",partition=\"{partition}\"}} {leo}\n",
                    topic.name
                ));
                out.push_str(&format!(
                    "xkafka_log_high_watermark{{topic=\"{}\",partition=\"{partition}\"}} {hw}\n",
                    topic.name
                ));
                out.push_str(&format!(
                    "xkafka_isr_size{{topic=\"{name}\",partition=\"{partition}\"}} {}\n",
                    spec.isr.len()
                ));
            }
        }
        out
    }

    pub(crate) fn take_outbound(&mut self) -> Vec<(i32, RaftMessage)> {
        let mut latest: BTreeMap<i32, RaftMessage> = BTreeMap::new();
        for (peer, message) in self.outbound.drain(..) {
            latest.insert(peer, message);
        }
        // Snapshot messages leave Raft without payload (Raft does not own the
        // state machine); back-fill from the on-disk metadata snapshot.
        for message in latest.values_mut() {
            if let RaftMessage::Snapshot { data, .. } = message {
                if data.is_empty() {
                    if let Ok(bytes) = fs::read(self.dir.join("metadata.snapshot")) {
                        *data = bytes;
                    }
                }
            }
        }
        latest.into_iter().collect()
    }

    pub(crate) fn peer(&self, id: i32) -> Option<(String, i32)> {
        self.peers.get(&id).cloned().or_else(|| {
            self.image.brokers.get(&id).map(|broker| (broker.host.clone(), broker.port))
        })
    }

    pub(crate) fn on_raft_request(&mut self, message: RaftMessage) -> RaftResponse {
        if self.is_halted() {
            return RaftResponse::Append {
                term: self.raft.term(),
                follower_id: self.id,
                success: false,
                match_index: -1,
            };
        }
        let from = match &message {
            RaftMessage::Vote { candidate_id, .. } => *candidate_id,
            RaftMessage::Append { leader_id, .. } => *leader_id,
            RaftMessage::Snapshot { leader_id, .. } => *leader_id,
        };
        let ready = self.raft.step(from, Envelope::Request(message));
        self.absorb(ready, Some(from))
            .unwrap_or(RaftResponse::Append {
                term: self.raft.term(),
                follower_id: self.id,
                success: false,
                match_index: -1,
            })
    }

    pub(crate) fn on_raft_response(&mut self, response: RaftResponse) {
        if self.is_halted() {
            return;
        }
        let from = match &response {
            RaftResponse::Vote { voter_id, .. } => *voter_id,
            RaftResponse::Append { follower_id, .. } => *follower_id,
        };
        let ready = self.raft.step(from, Envelope::Response(response));
        self.absorb(ready, None);
        self.ensure_bootstrap();
    }

    pub(crate) fn replica_plan(&mut self) -> Vec<ReplicaFetch> {
        let mut plan = Vec::new();
        let topics: Vec<_> = self
            .image
            .topics
            .values()
            .map(|topic| (topic.name.clone(), topic.partitions.clone()))
            .collect();
        for (topic, partitions) in topics {
            // `__consumer_offsets` is drained like any other topic: it is
            // RF-spanned now, and a promoted coordinator replays its local
            // copy, so the replica must keep receiving offset commits.
            for (partition, spec) in partitions {
                if self.replication_stopped.contains(&(topic.clone(), partition)) {
                    continue;
                }
                if spec.leader == self.id || !spec.replicas.contains(&self.id) {
                    continue;
                }
                let Some((host, port)) = self.peer(spec.leader) else {
                    continue;
                };
                // Fetch from the in-memory end: replica appends are buffered, so the
                // durable offset would re-request the same range. A crash reverts both
                // to the durable prefix and the range is fetched again.
                let offset = self.logs.get(&topic, partition).map(|log| log.leo()).unwrap_or(0);
                plan.push(ReplicaFetch {
                    follower_id: self.id,
                    leader_id: spec.leader,
                    addr: format!("{host}:{port}"),
                    topic: topic.clone(),
                    partition,
                    offset,
                    leader_epoch: spec.leader_epoch,
                });
            }
        }
        plan
    }

    #[cfg(test)]
    pub(crate) fn ingest_replica(&mut self, fetch: &ReplicaFetch, raw: &[u8], leader_hw: i64) {
        let stop = {
            let log = match self.logs.get_or_create(&fetch.topic, fetch.partition) {
                Ok(log) => log,
                Err(_) => return,
            };
            let leo = log.leo();
            match suffix_at(raw, leo) {
                None => {
                    xlog_debug!("replica_wait_hole", "topic", fetch.topic,
                        "partition", fetch.partition, "leo", leo);
                    true
                }
                Some(suffix) => {
                    if !suffix.is_empty() && log.append(&suffix, fetch.leader_epoch).is_err() {
                        xlog_error!("replica_append_failed", "topic", fetch.topic, "partition", fetch.partition);
                        true
                    } else {
                        let leo = log.leo();
                        if log.set_high_watermark(leader_hw.min(leo)).is_err() {
                            xlog_error!("follower_hw_write_failed", "topic", fetch.topic, "partition", fetch.partition);
                        }
                        false
                    }
                }
            }
        };
        if stop {
            self.replication_stopped.insert((fetch.topic.clone(), fetch.partition));
        }
    }

    pub(crate) fn flush(&mut self) {
        let _ = self.logs.flush_all();
        let _ = self.logs.sync_all_mapped();
    }

    /// `Mapped` mode background writeback: msync every dirty mapped segment.
    pub(crate) fn sync_mapped(&mut self) {
        let _ = self.logs.sync_all_mapped();
    }

    pub(crate) fn release_dir_lock(&mut self) {
        self.dir_lock.take();
    }

    pub(crate) fn is_halted(&self) -> bool {
        self.halted || self.halt_signal.load(Ordering::Acquire)
    }

    pub(crate) fn status_line(&self) -> String {
        format!(
            "node {} role {:?} term {} commit {}",
            self.id,
            self.raft.role(),
            self.raft.term(),
            self.raft.commit_index()
        )
    }

    pub(crate) fn finish_end(&mut self, transactional_id: &str, plan: &EndPlan) -> Vec<u8> {
        if self.is_halted() {
            return encode_simple_error(&SimpleErrorResponse { throttle_ms: 0, error_code: INVALID_REQUEST });
        }
        // The request path and the recovery loop may finish the same decision.
        // Only the first pass may append offsets.
        if self.txns.is_complete(transactional_id, plan.producer_id, plan.epoch) {
            return encode_simple_error(&SimpleErrorResponse { throttle_ms: 0, error_code: NONE });
        }
        if plan.commit && self.append_offsets(&plan.offsets).is_err() {
            xlog_error!("end_txn_offset_append_failed", "id", transactional_id);
            return encode_simple_error(&SimpleErrorResponse {
                throttle_ms: 0,
                error_code: INVALID_REQUEST,
            });
        }
        if plan.commit {
            for offset in &plan.offsets {
                self.groups.store_offset(
                    &offset.group,
                    &offset.topic,
                    offset.partition,
                    offset.offset,
                    offset.epoch,
                    &offset.metadata,
                );
            }
        }
        match self.txns.complete(transactional_id, plan.producer_id, plan.epoch, plan.commit) {
            Ok(()) => {
                self.store_txns();
                let error_code = if self.is_halted() { INVALID_REQUEST } else { NONE };
                encode_simple_error(&SimpleErrorResponse { throttle_ms: 0, error_code })
            }
            Err(error) => encode_simple_error(&SimpleErrorResponse { throttle_ms: 0, error_code: error }),
        }
    }

    /// Re-drive transactions whose commit/abort decision is already durable.
    /// Local markers are appended here; remote targets are handed back to the
    /// runtime, which owns network I/O. Called on startup and on every tick.
    /// Abandoned transactions whose timeout elapsed are first driven to an
    /// abort decision (durable before any marker), so a hung producer can no
    /// longer pin the last stable offset forever.
    pub(crate) fn pending_end_jobs(&mut self) -> Vec<MarkerJob> {
        if self.is_halted() {
            return Vec::new();
        }
        let expired = self.txns.expire(now_ms());
        if expired > 0 {
            xlog_warn!("txn_timeout_abort", "count", expired);
            // Persist the abort decisions before markers, same ordering as a
            // client-driven EndTxn: a crash resumes the same outcome.
            self.store_txns();
        }
        if self.is_halted() {
            return Vec::new();
        }
        let mut jobs = Vec::new();
        for plan in self.txns.pending() {
            match self.write_txn_markers(&plan) {
                Ok(targets) if targets.is_empty() => {
                    self.pending_end_errors.remove(&plan.transactional_id);
                    let _ = self.finish_end(&plan.transactional_id, &plan);
                }
                Ok(targets) => {
                    self.pending_end_errors.remove(&plan.transactional_id);
                    jobs.push(MarkerJob {
                        transactional_id: plan.transactional_id.clone(),
                        plan,
                        targets,
                    });
                }
                Err(error) => {
                    // A decision that cannot progress would otherwise log on every tick.
                    if self.pending_end_errors.insert(plan.transactional_id.clone(), error) != Some(error) {
                        xlog_warn!("pending_marker_retry_failed", "id", plan.transactional_id, "error", error);
                    }
                }
            }
        }
        jobs
    }

    /// Follower log is ahead of the leader. Drop the local suffix back to the leader high watermark.
    #[cfg(test)]
    pub(crate) fn truncate_divergent(&mut self, fetch: &ReplicaFetch, leader_hw: i64) {
        let key = (fetch.topic.clone(), fetch.partition);
        if self.replication_stopped.contains(&key) {
            return;
        }
        let failed = {
            let Ok(log) = self.logs.get_or_create(&fetch.topic, fetch.partition) else {
                return;
            };
            if log.leo() <= leader_hw {
                return;
            }
            match log.truncate_to(leader_hw) {
                Ok(()) => false,
                Err(error) => {
                    xlog_error!("replica_truncate_failed", "topic", fetch.topic,
                        "partition", fetch.partition, "error", error);
                    true
                }
            }
        };
        if failed {
            self.replication_stopped.insert(key);
        }
    }

    pub(crate) fn produce(&mut self, req: &ProduceRequest) -> Action {
        let mut topics = Vec::new();
        for topic in &req.topics {
            let mut partitions = Vec::new();
            for partition in &topic.partitions {
                partitions.push(self.produce_partition(
                    req.transactional_id.as_deref(),
                    &topic.name,
                    partition.index,
                    partition.records.as_deref(),
                    req.acks,
                ));
            }
            topics.push(ProduceResponseTopic {
                name: topic.name.clone(),
                partitions,
            });
        }
        if let Some(txn) = req.transactional_id.as_deref() {
            if self.owns(txn) {
                self.store_txns();
            }
        }
        if req.acks == 0 {
            Action::Silent
        } else {
            Action::Respond(encode_produce_response(&ProduceResponse { topics, throttle_ms: 0 }))
        }
    }

    #[cfg_attr(not(test), allow(dead_code))] // Reference path for coordinator/state-machine tests.
    pub(crate) fn fetch(&mut self, req: &FetchRequest) -> (Vec<u8>, bool) {
        let mut topics = Vec::new();
        let mut ready = req.min_bytes <= 0;
        for topic in &req.topics {
            let mut partitions = Vec::new();
            for partition in &topic.partitions {
                let (part, data) = self.fetch_partition(req, &topic.name, partition.partition, partition.fetch_offset, partition.partition_max_bytes);
                if data || part.error_code != NONE {
                    ready = true;
                }
                partitions.push(part);
            }
            topics.push(FetchResponseTopic {
                name: topic.name.clone(),
                partitions,
            });
        }
        let body = encode_fetch_response(&FetchResponse {
            throttle_ms: 0,
            error_code: NONE,
            session_id: req.session_id,
            topics,
        });
        (body, ready)
    }

    pub(crate) fn list_offsets(&mut self, req: &ListOffsetsRequest) -> Vec<u8> {
        let mut topics = Vec::new();
        for topic in &req.topics {
            let mut partitions = Vec::new();
            for partition in &topic.partitions {
                partitions.push(self.list_one(
                    &topic.name,
                    partition.partition_index,
                    partition.timestamp,
                    req.replica_id,
                    req.isolation_level,
                ));
            }
            topics.push(ListOffsetsResponseTopic {
                name: topic.name.clone(),
                partitions,
            });
        }
        encode_list_offsets_response(&ListOffsetsResponse { throttle_ms: 0, topics })
    }

    pub(crate) fn metadata(&mut self, req: &MetadataRequest) -> Vec<u8> {
        if req.allow_auto_topic_creation && self.allow_auto {
            if let Some(topics) = &req.topics {
                for topic in topics {
                    if let Some(name) = &topic.name {
                        if self.image.topic_by_name(name).is_none() && valid_topic(name) && !name.starts_with("__") {
                            let _ = self.create_named(name, 1, 1, Vec::new(), Vec::new(), false, false);
                        }
                    }
                }
            }
        }
        let brokers = self.metadata_brokers();
        let controller_id = self.raft.leader_id().unwrap_or(-1);
        let topics = self.metadata_topics(req);
        encode_metadata_response(&MetadataResponse {
            throttle_ms: 0,
            brokers,
            cluster_id: Some(self.cluster_id.clone()),
            controller_id,
            topics,
        })
    }

    pub(crate) fn create_topics(&mut self, req: &CreateTopicsRequest) -> Action {
        let mut slots = Vec::new();
        for topic in &req.topics {
            match self.create_named(
                &topic.name,
                topic.num_partitions,
                topic.replication_factor,
                topic.assignments.iter().map(|assignment| (assignment.partition_index, assignment.broker_ids.clone())).collect(),
                topic.configs.clone(),
                req.validate_only,
                false,
            ) {
                Ok(result) => slots.push(CreateSlot::Ready(result)),
                Err(CreateWait::Wait(name)) => slots.push(CreateSlot::Wait(name)),
                Err(CreateWait::Done(result)) => slots.push(CreateSlot::Ready(result)),
            }
        }
        if slots.iter().any(|slot| matches!(slot, CreateSlot::Wait(_))) {
            let (tx, rx) = oneshot::channel();
            self.creates.push(InflightCreate { slots, tx });
            Action::Later(rx)
        } else {
            Action::Respond(encode_slots(&slots))
        }
    }

    /// DeleteTopics v0. The removal is a metadata record, so every broker drops
    /// its routes and partition directories; `propose` applies locally before
    /// returning, so the response reflects the deletion.
    pub(crate) fn delete_topics(&mut self, req: &DeleteTopicsRequest) -> Vec<u8> {
        let mut results = Vec::new();
        for name in &req.topics {
            let error = if name == CONSUMER_OFFSETS_TOPIC {
                INVALID_REQUEST
            } else if let Some(topic) = self.image.topic_by_name(name) {
                let record = MetadataRecord::RemoveTopic { id: topic.id };
                if self.propose(&record).is_err() {
                    NOT_LEADER_OR_FOLLOWER
                } else {
                    NONE
                }
            } else {
                UNKNOWN_TOPIC_OR_PARTITION
            };
            results.push(DeleteTopicsResult { name: name.clone(), error_code: error });
        }
        encode_delete_topics_response(&results)
    }

    /// AlterReassignPartitions v0 (xkafka subset). Validation order per
    /// partition: unknown topic/partition; malformed target (empty or
    /// duplicate ids, ids that never registered); a target that would
    /// depose the leader with no in-sync survivor (that move goes in two
    /// steps: add, wait for ISR, remove). A valid record goes through Raft
    /// — every broker swaps replicas, the newcomer starts draining, and
    /// departed replicas drop their local copies on apply.
    pub(crate) fn reassign_partitions(&mut self, req: &AlterReassignPartitionsRequest) -> Vec<u8> {
        let mut results = Vec::new();
        for topic in &req.topics {
            for partition in &topic.partitions {
                let error_code = self.reassign_one(&topic.name, partition.index, &partition.replicas);
                results.push(AlterReassignResult {
                    name: topic.name.clone(),
                    index: partition.index,
                    error_code,
                });
            }
        }
        encode_alter_reassign_partitions_response(
            0,
            &AlterReassignPartitionsResponse { throttle_ms: 0, results },
        )
        .expect("alter reassign v0 encode")
    }

    fn reassign_one(&mut self, topic: &str, partition: i32, replicas: &[i32]) -> i16 {
        let Some(spec) = self
            .image
            .topic_by_name(topic)
            .and_then(|image| image.partitions.get(&partition))
        else {
            return UNKNOWN_TOPIC_OR_PARTITION;
        };
        if replicas.is_empty()
            || replicas.iter().collect::<std::collections::BTreeSet<_>>().len() != replicas.len()
        {
            return INVALID_REPLICA_ASSIGNMENT;
        }
        if replicas.iter().any(|id| !self.image.brokers.contains_key(id)) {
            return INVALID_REPLICA_ASSIGNMENT;
        }
        let survivor_available = replicas.contains(&spec.leader)
            || spec.isr.iter().any(|id| replicas.contains(id));
        if !survivor_available {
            return INVALID_REPLICA_ASSIGNMENT;
        }
        let record = MetadataRecord::ReassignPartition {
            topic: topic.to_string(),
            partition,
            replicas: replicas.to_vec(),
        };
        if self.propose(&record).is_err() {
            NOT_LEADER_OR_FOLLOWER
        } else {
            NONE
        }
    }

    /// DescribeCluster v0: the bootstrap view real clients expect — the
    /// live controller id and every configured broker endpoint. The broker
    /// list is the same source Metadata reports, so the two APIs can never
    /// disagree.
    pub(crate) fn describe_cluster(&self, version: i16) -> Vec<u8> {
        let brokers = self
            .metadata_brokers()
            .into_iter()
            .map(|broker| DescribeClusterBroker {
                broker_id: broker.node_id,
                host: broker.host,
                port: broker.port,
                rack: broker.rack,
            })
            .collect();
        encode_describe_cluster_response(
            version,
            &DescribeClusterResponse {
                throttle_ms: 0,
                error_code: NONE,
                error_message: None,
                endpoint_type: 1,
                cluster_id: self.cluster_id.clone(),
                controller_id: self.raft.leader_id().unwrap_or(-1),
                brokers,
                cluster_authorized_operations: 0,
            },
        )
        .expect("describe cluster v0 encode")
    }

    /// DeleteRecords v0: drop each partition's prefix up to the requested
    /// offset. Per-partition semantics: unknown topic/partition or a
    /// follower role answers with the matching error; an offset past the HW
    /// is refused (acks=all replicas may still need that data); anything
    /// below the log start is an idempotent no-op returning the current
    /// start as the low watermark.
    pub(crate) fn delete_records(&mut self, req: &DeleteRecordsRequest) -> Vec<u8> {
        let mut topics = Vec::with_capacity(req.topics.len());
        for topic_req in &req.topics {
            let mut partitions = Vec::with_capacity(topic_req.partitions.len());
            let leader = self
                .image
                .topic_by_name(&topic_req.name)
                .and_then(|topic| topic.partitions.values().next().map(|partition| partition.leader));
            for partition_req in &topic_req.partitions {
                let (error_code, low_watermark) = match leader {
                    None => (UNKNOWN_TOPIC_OR_PARTITION, -1),
                    Some(leader) if leader != self.id => (NOT_LEADER_OR_FOLLOWER, -1),
                    Some(_) => match self.logs.get(&topic_req.name, partition_req.partition) {
                        None => (UNKNOWN_TOPIC_OR_PARTITION, -1),
                        Some(log) => {
                            let outcome = log.with_log(|log| {
                                if partition_req.offset > log.high_watermark() {
                                    Ok((OFFSET_OUT_OF_RANGE, -1i64))
                                } else {
                                    log.delete_records_before(partition_req.offset)
                                        .map(|reached| (NONE, reached))
                                }
                            });
                            outcome.unwrap_or((UNKNOWN_TOPIC_OR_PARTITION, -1))
                        }
                    }
                };
                partitions.push(DeleteRecordsResponsePartition {
                    partition: partition_req.partition,
                    low_watermark,
                    error_code,
                });
            }
            topics.push(DeleteRecordsResponseTopic {
                name: topic_req.name.clone(),
                partitions,
            });
        }
        encode_delete_records_response(0, &DeleteRecordsResponse { throttle_ms: 0, topics })
            .expect("delete records v0 encode")
    }

    /// DescribeConfigs v0. One resource per request; topic resources report the
    /// topic-level configs recorded at creation, broker resources report the
    /// broker defaults this node actually enforces.
    pub(crate) fn describe_configs(&self, req: &DescribeConfigsResource) -> Vec<u8> {
        let wanted = |name: &str| {
            req.config_names
                .as_ref()
                .is_none_or(|names| names.iter().any(|n| n == name))
        };
        let result = match req.resource_type {
            2 => match self.image.topic_by_name(&req.resource_name) {
                None => DescribeConfigsResult {
                    error_code: UNKNOWN_TOPIC_OR_PARTITION,
                    error_message: Some("unknown topic".into()),
                    resource_type: req.resource_type,
                    resource_name: req.resource_name.clone(),
                    entries: Vec::new(),
                },
                Some(topic) => {
                    let mut entries: Vec<DescribeConfigsEntry> = topic
                        .configs
                        .iter()
                        .filter(|(key, _)| wanted(key))
                        .map(|(key, value)| DescribeConfigsEntry {
                            name: key.clone(),
                            value: Some(value.clone()),
                            read_only: true,
                            is_default: false,
                            is_sensitive: false,
                        })
                        .collect();
                    // Topics without an explicit config still report the broker
                    // default as a defaulted entry, matching what tools expect.
                    let overridden = topic.configs.iter().any(|(key, _)| key == "min.insync.replicas");
                    if !overridden && wanted("min.insync.replicas") {
                        entries.push(DescribeConfigsEntry {
                            name: "min.insync.replicas".into(),
                            value: Some(self.default_min_isr.to_string()),
                            read_only: true,
                            is_default: true,
                            is_sensitive: false,
                        });
                    }
                    DescribeConfigsResult {
                        error_code: NONE,
                        error_message: None,
                        resource_type: req.resource_type,
                        resource_name: req.resource_name.clone(),
                        entries,
                    }
                }
            },
            4 => {
                let entries = [
                    ("min.insync.replicas", self.default_min_isr.to_string()),
                ]
                .into_iter()
                .filter(|(name, _)| wanted(name))
                .map(|(name, value)| DescribeConfigsEntry {
                    name: name.into(),
                    value: Some(value),
                    read_only: true,
                    is_default: true,
                    is_sensitive: false,
                })
                .collect();
                DescribeConfigsResult {
                    error_code: NONE,
                    error_message: None,
                    resource_type: req.resource_type,
                    resource_name: req.resource_name.clone(),
                    entries,
                }
            }
            other => DescribeConfigsResult {
                error_code: INVALID_REQUEST,
                error_message: Some(format!("unsupported resource type {other}")),
                resource_type: other,
                resource_name: req.resource_name.clone(),
                entries: Vec::new(),
            },
        };
        encode_describe_configs_response(&[result])
    }

    /// CreatePartitions v0. The count is the new total: the broker appends
    /// `count - current` partitions, continuing the topic's replication factor
    /// and index sequence. Explicit assignments (when given) must cover every
    /// added index — Kafka validates the same way.
    pub(crate) fn create_partitions(&mut self, req: &CreatePartitionsRequest) -> Vec<u8> {
        let result = |error: i16, message: Option<String>| {
            CreatePartitionsResult { name: req.topic.clone(), error_code: error, error_message: message }
        };
        let denied = |error: i16, message: &str| encode_create_partitions_response(&[result(error, Some(message.into()))]);
        if req.topic == CONSUMER_OFFSETS_TOPIC {
            return denied(INVALID_REQUEST, "cannot resize the offsets topic");
        }
        let Some(topic) = self.image.topic_by_name(&req.topic) else {
            return denied(UNKNOWN_TOPIC_OR_PARTITION, "unknown topic");
        };
        if !self.raft.is_leader() {
            return denied(NOT_LEADER_OR_FOLLOWER, "not the controller");
        }
        let current = topic.partitions.len() as i32;
        let added_count = match req.count.checked_sub(current) {
            Some(delta) if delta > 0 => delta,
            _ => {
                return denied(
                    INVALID_PARTITIONS,
                    &std::format!("topic already has {current} partitions"),
                )
            }
        };
        let replication = topic
            .partitions
            .values()
            .next()
            .map(|partition| partition.replicas.len())
            .unwrap_or(1);
        let mut next = topic.partitions.keys().copied().max().unwrap_or(-1) + 1;
        let specs = if req.assignments.is_empty() {
            let brokers = self.placement_brokers();
            if brokers.len() < replication {
                return denied(INVALID_REPLICATION_FACTOR, "not enough brokers for the replication factor");
            }
            round_robin(&brokers, added_count, replication)
                .into_iter()
                .enumerate()
                .map(|(offset, mut spec)| {
                    spec.partition = next + offset as i32;
                    spec
                })
                .collect::<Vec<_>>()
        } else {
            if req.assignments.len() as i32 != added_count {
                return denied(INVALID_PARTITIONS, "assignment count must equal the added partitions");
            }
            let mut specs = Vec::with_capacity(added_count as usize);
            for assignment in &req.assignments {
                if assignment.is_empty() || assignment.len() != replication {
                    return denied(INVALID_REPLICATION_FACTOR, "assignments must match the topic replication factor");
                }
                specs.push(PartitionSpec {
                    partition: next,
                    leader: assignment[0],
                    leader_epoch: 0,
                    replicas: assignment.clone(),
                    isr: assignment.clone(),
                });
                next += 1;
            }
            specs
        };
        if req.validate_only {
            return encode_create_partitions_response(&[result(NONE, None)]);
        }
        let record = MetadataRecord::CreatePartitions { topic: req.topic.clone(), added: specs };
        if self.propose(&record).is_err() {
            return denied(NOT_LEADER_OR_FOLLOWER, "not the controller");
        }
        encode_create_partitions_response(&[result(NONE, None)])
    }

    /// AlterConfigs v0. Only topic resources reach the Raft log: the broker
    /// validates through the same whitelist as creation, then upserts.
    pub(crate) fn alter_configs(&mut self, req: &AlterConfigsRequest) -> Vec<u8> {
        let result = |error: i16, message: Option<String>| {
            AlterConfigsResult {
                resource_type: req.resource_type,
                resource_name: req.resource_name.clone(),
                error_code: error,
                error_message: message,
            }
        };
        if req.resource_type != 2 {
            return encode_alter_configs_response(&[result(INVALID_CONFIG, Some("only topic configs are alterable".into()))]);
        }
        if !self.raft.is_leader() {
            return encode_alter_configs_response(&[result(NOT_LEADER_OR_FOLLOWER, Some("not the controller".into()))]);
        }
        if self.image.topic_by_name(&req.resource_name).is_none() {
            return encode_alter_configs_response(&[result(UNKNOWN_TOPIC_OR_PARTITION, Some("unknown topic".into()))]);
        }
        let configs = match normalize_topic_configs(&req.configs) {
            Ok(configs) => configs,
            Err(error) => {
                return encode_alter_configs_response(&[result(error, Some("invalid config value".into()))]);
            }
        };
        if configs.is_empty() {
            return encode_alter_configs_response(&[result(INVALID_CONFIG, Some("no supported config in request".into()))]);
        }
        let record = MetadataRecord::AlterTopicConfigs { topic: req.resource_name.clone(), configs };
        if self.propose(&record).is_err() {
            return encode_alter_configs_response(&[result(NOT_LEADER_OR_FOLLOWER, Some("not the controller".into()))]);
        }
        encode_alter_configs_response(&[result(NONE, None)])
    }

    /// ListGroups v0: only groups this node coordinates.
    pub(crate) fn list_groups(&self) -> Vec<u8> {
        let groups: Vec<ListGroup> = self
            .groups
            .group_summaries()
            .into_iter()
            .filter(|(id, _)| self.owns(id))
            .map(|(id, protocol_type)| ListGroup { group_id: id, protocol_type })
            .collect();
        encode_list_groups_response(&groups)
    }

    /// DescribeGroups v0.
    pub(crate) fn describe_groups(&self, groups: &[String]) -> Vec<u8> {
        let described: Vec<DescribedGroup> = groups
            .iter()
            .map(|group_id| {
                if !self.owns(group_id) {
                    return DescribedGroup {
                        error_code: NOT_COORDINATOR,
                        group_id: group_id.clone(),
                        state: String::new(),
                        protocol_type: String::new(),
                        protocol_data: String::new(),
                        members: Vec::new(),
                    };
                }
                match self.groups.describe_group(group_id) {
                    None => DescribedGroup {
                        error_code: NONE,
                        group_id: group_id.clone(),
                        // Kafka reports a nonexistent group as Empty with no members.
                        state: "Empty".into(),
                        protocol_type: "consumer".into(),
                        protocol_data: String::new(),
                        members: Vec::new(),
                    },
                    Some(info) => DescribedGroup {
                        error_code: NONE,
                        group_id: group_id.clone(),
                        state: info.state,
                        protocol_type: info.protocol_type,
                        protocol_data: info.protocol_data,
                        members: info
                            .members
                            .iter()
                            .map(|member| DescribeGroupMember {
                                member_id: member.member_id.clone(),
                                // The wire protocol carries the joining client's
                                // id/host; the coordinator does not retain them.
                                client_id: String::new(),
                                client_host: String::new(),
                                member_metadata: member.metadata.clone(),
                                member_assignment: member.assignment.clone(),
                            })
                            .collect(),
                    },
                }
            })
            .collect();
        encode_describe_groups_response(&described)
    }

    pub(crate) fn find_coordinator(&self, req: &FindCoordinatorRequest) -> Vec<u8> {
        let mut coordinators = Vec::new();
        for key in &req.keys {
            let id = self.coordinator_for(key);
            match self.broker_endpoint(id) {
                Some((host, port)) => coordinators.push(Coordinator {
                    key: key.clone(),
                    node_id: id,
                    host,
                    port,
                    error_code: NONE,
                    error_message: None,
                }),
                None => coordinators.push(Coordinator {
                    key: key.clone(),
                    node_id: id,
                    host: String::new(),
                    port: -1,
                    error_code: COORDINATOR_NOT_AVAILABLE,
                    error_message: None,
                }),
            }
        }
        encode_find_coordinator_response(&FindCoordinatorResponse {
            throttle_ms: 0,
            coordinators,
        })
    }

    pub(crate) fn join(&mut self, req: &JoinGroupRequest, now_ms: u64) -> Action {
        if !self.owns(req.group_id.as_str()) {
            return Action::Respond(encode_join_outcome(&JoinOutcome {
                error: NOT_COORDINATOR,
                generation: -1,
                protocol_name: String::new(),
                leader: String::new(),
                member_id: req.member_id.clone(),
                members: Vec::new(),
                pending: false,
            }));
        }
        let protocols: Vec<(String, Vec<u8>)> = req
            .protocols
            .iter()
            .map(|protocol| (protocol.name.clone(), protocol.metadata.clone()))
            .collect();
        let outcome = self.groups.join(
            &req.group_id,
            &req.member_id,
            req.group_instance_id.as_deref(),
            &protocols,
            req.session_timeout_ms.max(1) as u64,
            now_ms,
        );
        if outcome.pending {
            let (tx, rx) = oneshot::channel();
            self.join_waiters.insert((req.group_id.clone(), outcome.member_id.clone()), tx);
            Action::Later(rx)
        } else {
            Action::Respond(encode_join_outcome(&outcome))
        }
    }

    pub(crate) fn sync(&mut self, req: &SyncGroupRequest, now_ms: u64) -> Action {
        if !self.owns(&req.group_id) {
            return Action::Respond(encode_sync(&SyncOutcome {
                error: NOT_COORDINATOR,
                assignment: Vec::new(),
                pending: false,
            }));
        }
        let assignments: Vec<(String, Vec<u8>)> = req
            .assignments
            .iter()
            .map(|assignment| (assignment.member_id.clone(), assignment.assignment.clone()))
            .collect();
        let (outcome, woken) = self.groups.sync(&req.group_id, &req.member_id, req.generation_id, &assignments, now_ms);
        self.wake_syncs(&req.group_id, &woken);
        if outcome.pending {
            let (tx, rx) = oneshot::channel();
            self.sync_waiters.insert((req.group_id.clone(), req.member_id.clone()), tx);
            Action::Later(rx)
        } else {
            Action::Respond(encode_sync(&outcome))
        }
    }

    pub(crate) fn heartbeat(&mut self, req: &HeartbeatRequest, now_ms: u64) -> Vec<u8> {
        let error = if !self.owns(&req.group_id) {
            NOT_COORDINATOR
        } else {
            self.groups.heartbeat(
                &req.group_id,
                &req.member_id,
                req.group_instance_id.as_deref(),
                req.generation_id,
                now_ms,
            )
        };
        encode_heartbeat_response(&HeartbeatResponse { throttle_ms: 0, error_code: error })
    }

    pub(crate) fn leave(&mut self, req: &LeaveGroupRequest, now_ms: u64) -> Vec<u8> {
        if !self.owns(&req.group_id) {
            return encode_leave_group_response(&LeaveGroupResponse {
                throttle_ms: 0,
                error_code: NOT_COORDINATOR,
                members: Vec::new(),
            });
        }
        let members = req
            .members
            .iter()
            .map(|member| LeaveMemberResult {
                member_id: member.member_id.clone(),
                group_instance_id: member.group_instance_id.clone(),
                error_code: self.groups.leave(
                    &req.group_id,
                    &member.member_id,
                    member.group_instance_id.as_deref(),
                    now_ms,
                ),
            })
            .collect();
        encode_leave_group_response(&LeaveGroupResponse {
            throttle_ms: 0,
            error_code: NONE,
            members,
        })
    }

    pub(crate) fn offset_commit(&mut self, req: &OffsetCommitRequest, now_ms: u64) -> Action {
        let (body, timeout_body, waits) =
            self.finish_offset_commit(&req.group_id, &req.member_id, req.generation_id, &req.topics, true);
        self.defer_commit_ack(body, timeout_body, waits, now_ms)
    }

    /// Parks a commit response until the ISR replicas of each touched offsets
    /// partition have fetched the record — an acknowledged commit must survive
    /// a coordinator failover. RF=1 (or empty) commits answer immediately; the
    /// rest are released by `resolve_commit_waits` on the node tick, or at the
    /// deadline (degrading to fire-and-forget rather than hanging the group).
    fn defer_commit_ack(
        &mut self,
        body: Vec<u8>,
        timeout_body: Vec<u8>,
        waits: Vec<(i32, i64)>,
        now_ms: u64,
    ) -> Action {
        if waits.is_empty() || self.commit_replicated(&waits) {
            return Action::Respond(body);
        }
        let (tx, rx) = oneshot::channel();
        self.commit_waits.push(CommitWait {
            waits,
            body,
            timeout_body,
            tx,
            deadline_ms: now_ms + OFFSET_ACK_TIMEOUT_MS,
        });
        Action::Later(rx)
    }

    /// True when every (partition, offset) is covered: the partition's current
    /// ISR members other than this broker have all fetched past the offset.
    fn commit_replicated(&mut self, waits: &[(i32, i64)]) -> bool {
        let Some(topic) = self.image.topic_by_name(CONSUMER_OFFSETS_TOPIC) else {
            return true;
        };
        for (partition, target) in waits {
            let Some(spec) = topic.partitions.get(partition) else {
                return true;
            };
            let peers: Vec<i32> = spec
                .isr
                .iter()
                .copied()
                .filter(|id| *id != self.id)
                .collect();
            if peers.is_empty() {
                continue; // RF=1: the local append is the whole story
            }
            let Some(log) = self.logs.get(CONSUMER_OFFSETS_TOPIC, *partition) else {
                return false;
            };
            let covered = log.with_log(|log| Ok(peers.iter().all(|id| log.follower_end(*id) >= *target)));
            match covered {
                Ok(true) => continue,
                _ => return false,
            }
        }
        true
    }

    fn resolve_commit_waits(&mut self, now_ms: u64) {
        if self.commit_waits.is_empty() {
            return;
        }
        let mut kept = Vec::new();
        for wait in std::mem::take(&mut self.commit_waits) {
            if self.commit_replicated(&wait.waits) {
                let _ = wait.tx.send(wait.body);
            } else if now_ms >= wait.deadline_ms {
                // Stalled replication: report the retriable error. Sending
                // the success body here could lose the commit across a
                // coordinator failover while the client believes it holds.
                let _ = wait.tx.send(wait.timeout_body);
            } else {
                kept.push(wait);
            }
        }
        self.commit_waits = kept;
    }

    pub(crate) fn offset_fetch(&self, req: &OffsetFetchRequest) -> Vec<u8> {
        let mut groups = Vec::new();
        for group in &req.groups {
            if !self.owns(&group.group_id) {
                groups.push(OffsetFetchResponseGroup {
                    group_id: group.group_id.clone(),
                    topics: Vec::new(),
                    error_code: NOT_COORDINATOR,
                });
                continue;
            }
            let wanted: Vec<(String, Vec<i32>)> = match &group.topics {
                None => {
                    let mut map: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                    for (topic, partition, _) in self.groups.group_offsets(&group.group_id) {
                        map.entry(topic).or_default().push(partition);
                    }
                    map.into_iter().collect()
                }
                Some(topics) => topics
                    .iter()
                    .map(|topic| (topic.name.clone(), topic.partitions.clone()))
                    .collect(),
            };
            let mut topics = Vec::new();
            for (name, partitions) in wanted {
                let mut out = Vec::new();
                for partition in partitions {
                    let (offset, epoch, metadata) = match self.groups.fetch_offset(&group.group_id, &name, partition) {
                        Some(found) => (found.offset, found.epoch, Some(found.metadata.clone())),
                        None => (-1, -1, None),
                    };
                    out.push(OffsetFetchResponsePartition {
                        partition_index: partition,
                        committed_offset: offset,
                        committed_leader_epoch: epoch,
                        metadata,
                        error_code: NONE,
                    });
                }
                topics.push(OffsetFetchResponseTopic { name, partitions: out });
            }
            groups.push(OffsetFetchResponseGroup {
                group_id: group.group_id.clone(),
                topics,
                error_code: NONE,
            });
        }
        encode_offset_fetch_response(&OffsetFetchResponse { throttle_ms: 0, groups })
    }

    pub(crate) fn init_producer(&mut self, req: &InitProducerIdRequest) -> Vec<u8> {
        let key = req.transactional_id.clone().unwrap_or_default();
        if req.transactional_id.is_some() && !self.owns(&key) {
            return encode_init_producer_id_response(&InitProducerIdResponse {
                throttle_ms: 0,
                error_code: NOT_COORDINATOR,
                producer_id: -1,
                producer_epoch: -1,
            });
        }
        let (error, producer_id, epoch) =
            self.txns.init(req.transactional_id.as_deref(), req.transaction_timeout_ms);
        self.store_txns();
        encode_init_producer_id_response(&InitProducerIdResponse {
            throttle_ms: 0,
            error_code: error,
            producer_id,
            producer_epoch: epoch,
        })
    }

    pub(crate) fn add_partitions(&mut self, req: &AddPartitionsToTxnRequest) -> Vec<u8> {
        if !self.owns(&req.transactional_id) {
            return encode_add_partitions_response(&AddPartitionsToTxnResponse {
                throttle_ms: 0,
                topics: req
                    .topics
                    .iter()
                    .map(|topic| TxnTopicResult {
                        name: topic.name.clone(),
                        partitions: topic
                            .partitions
                            .iter()
                            .map(|partition| TxnPartitionResult {
                                partition_index: *partition,
                                error_code: NOT_COORDINATOR,
                            })
                            .collect(),
                    })
                    .collect(),
            });
        }
        let now = now_ms();
        let added = self.txns.add_partitions(
            &req.transactional_id,
            req.producer_id,
            req.producer_epoch,
            &req.topics.iter().map(|topic| (topic.name.clone(), topic.partitions.clone())).collect::<Vec<_>>(),
            now,
        );
        self.store_txns();
        let mut topics: BTreeMap<String, Vec<TxnPartitionResult>> = BTreeMap::new();
        for (topic, partition, error) in added {
            topics.entry(topic).or_default().push(TxnPartitionResult {
                partition_index: partition,
                error_code: error,
            });
        }
        encode_add_partitions_response(&AddPartitionsToTxnResponse {
            throttle_ms: 0,
            topics: topics
                .into_iter()
                .map(|(name, partitions)| TxnTopicResult { name, partitions })
                .collect(),
        })
    }

    pub(crate) fn add_offsets(&mut self, transactional_id: &str, producer_id: i64, epoch: i16, group: &str) -> Vec<u8> {
        let error = if !self.owns(transactional_id) {
            NOT_COORDINATOR
        } else {
            self.txns.add_offsets(transactional_id, producer_id, epoch, group, now_ms())
        };
        if error == NONE {
            self.store_txns();
        }
        encode_simple_error(&SimpleErrorResponse { throttle_ms: 0, error_code: error })
    }

    pub(crate) fn end_txn(&mut self, req: &EndTxnRequest) -> Action {
        if !self.owns(&req.transactional_id) {
            return Action::Respond(encode_simple_error(&SimpleErrorResponse {
                throttle_ms: 0,
                error_code: NOT_COORDINATOR,
            }));
        }
        let plan = match self.txns.end(&req.transactional_id, req.producer_id, req.producer_epoch, req.committed) {
            Ok(plan) => plan,
            Err(error) => {
                return Action::Respond(encode_simple_error(&SimpleErrorResponse { throttle_ms: 0, error_code: error }));
            }
        };
        // Persist the decision before any marker is written. A crash from here on
        // must resume the same outcome instead of leaving the transaction undefined.
        self.store_txns();
        if self.is_halted() {
            return Action::Close;
        }
        let targets = match self.write_txn_markers(&plan) {
            Ok(targets) => targets,
            Err(error) => {
                xlog_warn!("end_txn_marker_failed", "id", req.transactional_id, "error", error);
                return Action::Respond(encode_simple_error(&SimpleErrorResponse { throttle_ms: 0, error_code: error }));
            }
        };
        if targets.is_empty() {
            return Action::Respond(self.finish_end(&req.transactional_id, &plan));
        }
        Action::Markers(MarkerJob {
            transactional_id: req.transactional_id.clone(),
            plan,
            targets,
        })
    }

    pub(crate) fn txn_offset_commit(&mut self, req: &TxnOffsetCommitRequest) -> Vec<u8> {
        if !self.owns(&req.transactional_id) {
            return encode_txn_offset_commit_response(&OffsetCommitResponse {
                throttle_ms: 0,
                topics: req
                    .topics
                    .iter()
                    .map(|topic| OffsetCommitResponseTopic {
                        name: topic.name.clone(),
                        partitions: topic
                            .partitions
                            .iter()
                            .map(|partition| OffsetCommitResponsePartition {
                                partition_index: partition.partition_index,
                                error_code: NOT_COORDINATOR,
                            })
                            .collect(),
                    })
                    .collect(),
            });
        }
        let mut staged = Vec::new();
        let mut topics = Vec::new();
        for topic in &req.topics {
            let mut partitions = Vec::new();
            for partition in &topic.partitions {
                staged.push(PendingOffset {
                    group: req.group_id.clone(),
                    topic: topic.name.clone(),
                    partition: partition.partition_index,
                    offset: partition.committed_offset,
                    epoch: partition.committed_leader_epoch,
                    metadata: partition.metadata.clone().unwrap_or_default(),
                });
                partitions.push(OffsetCommitResponsePartition {
                    partition_index: partition.partition_index,
                    error_code: NONE,
                });
            }
            topics.push(OffsetCommitResponseTopic {
                name: topic.name.clone(),
                partitions,
            });
        }
        let error = self.txns.stage_offsets(
            &req.transactional_id,
            req.producer_id,
            req.producer_epoch,
            staged,
            now_ms(),
        );
        if error != NONE {
            for topic in &mut topics {
                for partition in &mut topic.partitions {
                    partition.error_code = error;
                }
            }
        } else {
            self.store_txns();
        }
        encode_txn_offset_commit_response(&OffsetCommitResponse { throttle_ms: 0, topics })
    }

    fn produce_partition(
        &mut self,
        transactional_id: Option<&str>,
        topic: &str,
        partition: i32,
        records: Option<&[u8]>,
        acks: i16,
    ) -> ProduceResponsePartition {
        let fail = |error| ProduceResponsePartition {
            index: partition,
            error_code: error,
            base_offset: -1,
            log_append_time_ms: -1,
            log_start_offset: 0,
            error_message: None,
        };
        let Some(spec) = self.partition_spec(topic, partition) else {
            return fail(UNKNOWN_TOPIC_OR_PARTITION);
        };
        if spec.leader != self.id {
            return fail(NOT_LEADER_OR_FOLLOWER);
        }
        if acks == -1 {
            let min_insync = self
                .image
                .topic_by_name(topic)
                .map(|image| image.min_insync_replicas(self.default_min_isr))
                .unwrap_or(self.default_min_isr);
            if !spec.isr.contains(&self.id) || (spec.isr.len() as i32) < min_insync {
                return fail(NOT_ENOUGH_REPLICAS);
            }
        }
        let Some(raw) = records.filter(|raw| !raw.is_empty()) else {
            let start = self.logs.get(topic, partition).map(|log| log.log_start()).unwrap_or(0);
            return ProduceResponsePartition {
                index: partition,
                error_code: NONE,
                base_offset: -1,
                log_append_time_ms: -1,
                log_start_offset: start,
                error_message: None,
            };
        };
        let batches = match decode_batches(raw) {
            Ok(batches) => batches,
            Err(_) => return fail(INVALID_REQUEST),
        };
        if let Some(txn) = transactional_id {
            if self.owns(txn) {
                for batch in &batches {
                    let error = self.txns.prepare_produce(
                        txn,
                        batch.producer_id,
                        batch.producer_epoch,
                        topic,
                        partition,
                        now_ms(),
                    );
                    if error != NONE {
                        return fail(error);
                    }
                }
            }
        }
        if batches.len() == 1 {
            if let Some(commit) = batches[0].control_kind() {
                let producer_id = batches[0].producer_id;
                let producer_epoch = batches[0].producer_epoch;
                if self.control_already_applied(topic, partition, producer_id, producer_epoch, commit) {
                    let start = self.logs.get(topic, partition).map(|log| log.log_start()).unwrap_or(0);
                    return ProduceResponsePartition {
                        index: partition,
                        error_code: NONE,
                        base_offset: -1,
                        log_append_time_ms: -1,
                        log_start_offset: start,
                        error_message: None,
                    };
                }
            }
        }
        let epoch = spec.leader_epoch;
        let appended = {
            let log = match self.logs.get_or_create(topic, partition) {
                Ok(log) => log,
                Err(_) => return fail(INVALID_REQUEST),
            };
            match log.with_log(|log| log.append_idempotent_buffered(raw, epoch)) {
                Ok(appended) => appended,
                Err(xkafka_storage::StorageError::Producer(code)) => return fail(code),
                Err(_) => return fail(INVALID_REQUEST),
            }
        };
        if self.refresh_hw(topic, partition).is_err() {
            xlog_error!("high_watermark_write_failed", "topic", topic, "partition", partition);
            return ProduceResponsePartition {
                index: partition,
                error_code: INVALID_REQUEST,
                base_offset: appended.base_offset,
                log_append_time_ms: -1,
                log_start_offset: appended.log_start_offset,
                error_message: None,
            };
        }
        let (hw, start) = self
            .logs
            .get(topic, partition)
            .map(|log| (log.high_watermark(), log.log_start()))
            .unwrap_or((0, 0));
        if acks < 0 && hw < appended.log_end_offset {
            return ProduceResponsePartition {
                index: partition,
                error_code: NOT_ENOUGH_REPLICAS,
                base_offset: appended.base_offset,
                log_append_time_ms: -1,
                log_start_offset: start,
                error_message: None,
            };
        }
        ProduceResponsePartition {
            index: partition,
            error_code: NONE,
            base_offset: appended.base_offset,
            log_append_time_ms: -1,
            log_start_offset: start,
            error_message: None,
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn fetch_partition(
        &mut self,
        req: &FetchRequest,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
        max_bytes: i32,
    ) -> (FetchResponsePartition, bool) {
        let fail = |error| {
            (
                FetchResponsePartition {
                    partition,
                    error_code: error,
                    high_watermark: 0,
                    last_stable_offset: 0,
                    log_start_offset: 0,
                    aborted: Vec::new(),
                    preferred_read_replica: -1,
                    records: None,
                },
                true,
            )
        };
        let Some(spec) = self.partition_spec(topic, partition) else {
            return fail(UNKNOWN_TOPIC_OR_PARTITION);
        };
        if spec.leader != self.id {
            return fail(NOT_LEADER_OR_FOLLOWER);
        }
        if req.replica_id >= 0 {
            if let Some(log) = self.logs.get(topic, partition) {
                log.note_follower(req.replica_id, fetch_offset, now_ms());
            }
            if self.refresh_hw(topic, partition).is_err() {
                xlog_error!("high_watermark_write_failed", "topic", topic, "partition", partition);
            }
        }
        let log = match self.logs.get_or_create(topic, partition) {
            Ok(log) => log,
            Err(_) => return fail(UNKNOWN_TOPIC_OR_PARTITION),
        };
        let hw = log.high_watermark();
        let start = log.log_start();
        let leo = log.leo();
        let until = if req.replica_id >= 0 { leo } else { hw };
        if fetch_offset < start || fetch_offset > leo {
            return (
                FetchResponsePartition {
                    partition,
                    error_code: OFFSET_OUT_OF_RANGE,
                    high_watermark: hw,
                    last_stable_offset: hw,
                    log_start_offset: start,
                    aborted: Vec::new(),
                    preferred_read_replica: -1,
                    records: None,
                },
                true,
            );
        }
        let committed = req.replica_id < 0 && req.isolation_level == ISOLATION_READ_COMMITTED;
        let result = if committed {
            log.read_committed(fetch_offset, max_bytes).map(|got| (got.read.records, got.last_stable_offset, got.aborted))
        } else {
            log.read(fetch_offset, max_bytes, until).map(|got| (got.records, hw, Vec::new()))
        };
        let (records, lso, aborted) = match result {
            Ok(result) => result,
            Err(xkafka_storage::StorageError::OffsetOutOfRange { .. }) => return fail(OFFSET_OUT_OF_RANGE),
            Err(_) => return fail(INVALID_REQUEST),
        };
        let has_data = !records.is_empty();
        (
            FetchResponsePartition {
                partition,
                error_code: NONE,
                high_watermark: hw,
                last_stable_offset: lso,
                log_start_offset: start,
                aborted,
                preferred_read_replica: -1,
                records: if records.is_empty() { None } else { Some(records) },
            },
            has_data,
        )
    }

    fn list_one(&mut self, topic: &str, partition: i32, timestamp: i64, replica_id: i32, isolation: i8) -> ListOffsetsResponsePartition {
        let Some(spec) = self.partition_spec(topic, partition) else {
            return ListOffsetsResponsePartition {
                partition_index: partition,
                error_code: UNKNOWN_TOPIC_OR_PARTITION,
                timestamp: -1,
                offset: -1,
                leader_epoch: -1,
            };
        };
        if spec.leader != self.id {
            return ListOffsetsResponsePartition {
                partition_index: partition,
                error_code: NOT_LEADER_OR_FOLLOWER,
                timestamp: -1,
                offset: -1,
                leader_epoch: spec.leader_epoch,
            };
        }
        let log = match self.logs.get_or_create(topic, partition) {
            Ok(log) => log,
            Err(_) => {
                return ListOffsetsResponsePartition {
                    partition_index: partition,
                    error_code: UNKNOWN_TOPIC_OR_PARTITION,
                    timestamp: -1,
                    offset: -1,
                    leader_epoch: spec.leader_epoch,
                };
            }
        };
        let offset = if timestamp == EARLIEST_TIMESTAMP {
            log.log_start()
        } else if timestamp == LATEST_TIMESTAMP {
            if replica_id >= 0 {
                log.leo()
            } else if isolation == ISOLATION_READ_COMMITTED {
                log.last_stable_offset()
            } else {
                log.high_watermark()
            }
        } else {
            // Timestamp search (batch granularity): Kafka answers with the
            // offset of the first record at or after the timestamp, or -1/-1
            // when nothing matches. Read-committed consumers cannot be pointed
            // past the last stable offset.
            let found = log.with_log(|inner| {
                Ok(inner
                    .offset_for_timestamp(timestamp)
                    .filter(|(offset, _)| {
                        isolation != ISOLATION_READ_COMMITTED
                            || *offset <= inner.last_stable_offset()
                    }))
            });
            return match found {
                Ok(Some((offset, base))) => ListOffsetsResponsePartition {
                    partition_index: partition,
                    error_code: NONE,
                    timestamp: base,
                    offset,
                    leader_epoch: spec.leader_epoch,
                },
                _ => ListOffsetsResponsePartition {
                    partition_index: partition,
                    error_code: NONE,
                    timestamp: -1,
                    offset: -1,
                    leader_epoch: spec.leader_epoch,
                },
            };
        };
        ListOffsetsResponsePartition {
            partition_index: partition,
            error_code: NONE,
            timestamp: -1,
            offset,
            leader_epoch: spec.leader_epoch,
        }
    }

    fn create_named(
        &mut self,
        name: &str,
        mut partitions: i32,
        mut replication: i16,
        assignments: Vec<(i32, Vec<i32>)>,
        configs: Vec<(String, Option<String>)>,
        validate_only: bool,
        internal: bool,
    ) -> Result<CreatableTopicResult, CreateWait> {
        let done = |error, partitions, replication| {
            Err(CreateWait::Done(CreatableTopicResult {
                name: name.to_string(),
                error_code: error,
                error_message: None,
                num_partitions: partitions,
                replication_factor: replication,
            }))
        };
        if !valid_topic(name) {
            return done(INVALID_REQUEST, -1, -1);
        }
        let configs = match normalize_topic_configs(&configs) {
            Ok(configs) => configs,
            Err(error) => return done(error, -1, -1),
        };
        if self.image.topic_by_name(name).is_some() {
            return done(TOPIC_ALREADY_EXISTS, -1, -1);
        }
        if !self.raft.is_leader() {
            return done(NOT_LEADER_OR_FOLLOWER, -1, -1);
        }
        let brokers = self.placement_brokers();
        let specs = if assignments.is_empty() {
            if partitions == -1 {
                partitions = 1;
            }
            if partitions <= 0 {
                return done(INVALID_PARTITIONS, -1, -1);
            }
            if replication <= 0 {
                return done(INVALID_REPLICATION_FACTOR, -1, -1);
            }
            if replication as usize > brokers.len() {
                return done(INVALID_REPLICATION_FACTOR, -1, -1);
            }
            round_robin(&brokers, partitions, replication as usize)
        } else {
            partitions = assignments.len() as i32;
            replication = assignments.first().map(|(_, ids)| ids.len() as i16).unwrap_or(0);
            if replication <= 0 {
                return done(INVALID_REPLICATION_FACTOR, -1, -1);
            }
            assignments
                .into_iter()
                .map(|(partition, replicas)| PartitionSpec {
                    partition,
                    leader: replicas.first().copied().unwrap_or(-1),
                    leader_epoch: 0,
                    isr: replicas.clone(),
                    replicas,
                })
                .collect()
        };
        let result = CreatableTopicResult {
            name: name.to_string(),
            error_code: NONE,
            error_message: None,
            num_partitions: partitions,
            replication_factor: replication,
        };
        if validate_only {
            return Ok(result);
        }
        let record = MetadataRecord::CreateTopic {
            name: name.to_string(),
            id: Uuid::new_v4(),
            internal,
            partitions: specs,
            configs,
        };
        if self.propose(&record).is_err() {
            return done(NOT_LEADER_OR_FOLLOWER, -1, -1);
        }
        if self.image.topic_by_name(name).is_some() {
            Ok(result)
        } else {
            Err(CreateWait::Wait(name.to_string()))
        }
    }

    fn metadata_topics(&self, req: &MetadataRequest) -> Vec<MetadataTopic> {
        let names: Vec<Option<String>> = match &req.topics {
            None => self.image.topics.values().map(|topic| Some(topic.name.clone())).collect(),
            Some(topics) => topics.iter().map(|topic| topic.name.clone()).collect(),
        };
        names
            .into_iter()
            .map(|name| {
                let Some(name) = name else {
                    return empty_topic(None, UNKNOWN_TOPIC_OR_PARTITION);
                };
                match self.image.topic_by_name(&name) {
                    None => empty_topic(Some(name), UNKNOWN_TOPIC_OR_PARTITION),
                    Some(topic) => MetadataTopic {
                        error_code: NONE,
                        name: Some(topic.name.clone()),
                        topic_id: topic.id,
                        is_internal: topic.internal,
                        partitions: topic
                            .partitions
                            .iter()
                            .map(|(index, partition)| MetadataPartition {
                                error_code: NONE,
                                partition_index: *index,
                                leader_id: partition.leader,
                                leader_epoch: partition.leader_epoch,
                                replica_nodes: partition.replicas.clone(),
                                isr_nodes: partition.isr.clone(),
                                offline_replicas: partition
                                    .replicas
                                    .iter()
                                    .copied()
                                    .filter(|id| !partition.isr.contains(id))
                                    .collect(),
                            })
                            .collect(),
                        topic_authorized_operations: i32::MIN,
                    },
                }
            })
            .collect()
    }

    fn metadata_brokers(&self) -> Vec<MetadataBroker> {
        if self.image.brokers.is_empty() {
            let port = self.peers.get(&self.id).map(|(_, port)| *port).unwrap_or(0);
            let host = self.peers.get(&self.id).map(|(host, _)| host.clone()).unwrap_or_default();
            return vec![MetadataBroker {
                node_id: self.id,
                host,
                port,
                rack: None,
            }];
        }
        self.image
            .brokers
            .values()
            .map(|broker| MetadataBroker {
                node_id: broker.id,
                host: broker.host.clone(),
                port: broker.port,
                rack: broker.rack.clone(),
            })
            .collect()
    }

    fn finish_offset_commit(
        &mut self,
        group: &str,
        member: &str,
        generation: i32,
        topics: &[xkafka_protocol::OffsetCommitTopic],
        check_owner: bool,
    ) -> (Vec<u8>, Vec<u8>, Vec<(i32, i64)>) {
        if check_owner && !self.owns(group) {
            let not_leader = encode_offset_commit_response(&OffsetCommitResponse {
                throttle_ms: 0,
                topics: topics
                    .iter()
                    .map(|topic| OffsetCommitResponseTopic {
                        name: topic.name.clone(),
                        partitions: topic
                            .partitions
                            .iter()
                            .map(|partition| OffsetCommitResponsePartition {
                                partition_index: partition.partition_index,
                                error_code: NOT_COORDINATOR,
                            })
                            .collect(),
                    })
                    .collect(),
            });
            return (not_leader.clone(), not_leader, Vec::new());
        }
        let mut response = Vec::new();
        let mut accepted = Vec::new();
        for topic in topics {
            let mut partitions = Vec::new();
            for partition in &topic.partitions {
                let error = self.groups.authorize_commit(group, member, generation);
                if error == NONE {
                    accepted.push(PendingOffset {
                        group: group.to_string(),
                        topic: topic.name.clone(),
                        partition: partition.partition_index,
                        offset: partition.committed_offset,
                        epoch: partition.committed_leader_epoch,
                        metadata: partition.metadata.clone().unwrap_or_default(),
                    });
                }
                partitions.push(OffsetCommitResponsePartition {
                    partition_index: partition.partition_index,
                    error_code: error,
                });
            }
            response.push(OffsetCommitResponseTopic {
                name: topic.name.clone(),
                partitions,
            });
        }
        let mut waits = Vec::new();
        match self.append_offsets(&accepted) {
            Err(()) => {
                xlog_error!("offset_commit_append_failed", "group", group);
                for topic in &mut response {
                    for partition in &mut topic.partitions {
                        if partition.error_code == NONE {
                            partition.error_code = INVALID_REQUEST;
                        }
                    }
                }
            }
            Ok(appended) => {
                waits = appended;
                for offset in &accepted {
                    self.groups.store_offset(
                        &offset.group,
                        &offset.topic,
                        offset.partition,
                        offset.offset,
                        offset.epoch,
                        &offset.metadata,
                    );
                }
            }
        }
        let body = encode_offset_commit_response(&OffsetCommitResponse {
            throttle_ms: 0,
            topics: response.clone(),
        });
        // Deadline body: same shape, every accepted partition flipped to a
        // retriable error, so a stalled ack never fabricates success.
        let timeout_body = encode_offset_commit_response(&OffsetCommitResponse {
            throttle_ms: 0,
            topics: response
                .iter()
                .map(|topic| OffsetCommitResponseTopic {
                    name: topic.name.clone(),
                    partitions: topic
                        .partitions
                        .iter()
                        .map(|partition| OffsetCommitResponsePartition {
                            partition_index: partition.partition_index,
                            error_code: if partition.error_code == NONE {
                                REQUEST_TIMED_OUT
                            } else {
                                partition.error_code
                            },
                        })
                        .collect(),
                })
                .collect(),
        });
        (body, timeout_body, waits)
    }

    /// Appends offset commits and returns the (partition, post-append LEO)
    /// pairs an ack must wait on before it may be released.
    fn append_offsets(&mut self, offsets: &[PendingOffset]) -> Result<Vec<(i32, i64)>, ()> {
        if offsets.is_empty() {
            return Ok(Vec::new());
        }
        if self.fail_offset_append {
            self.fail_offset_append = false;
            xlog_debug!("injected_offset_append_failure");
            return Err(());
        }
        // Bucket per offsets partition (the group's hash): each partition is
        // its own coordinator's log, and a batch's offset deltas restart at
        // zero per partition.
        let mut by_partition: BTreeMap<i32, Vec<&PendingOffset>> = BTreeMap::new();
        for offset in offsets {
            by_partition
                .entry(self.offsets_partition(&offset.group))
                .or_default()
                .push(offset);
        }
        let mut waits = Vec::new();
        for (partition, bucket) in by_partition {
            let records = bucket
                .iter()
                .enumerate()
                .map(|(index, offset)| Record {
                    timestamp_delta: 0,
                    offset_delta: index as i32,
                    key: None,
                    value: Some(encode_offset_value(offset)),
                    headers: Vec::new(),
                })
                .collect();
            let raw = encode_batch(&RecordBatch::new(records)).map_err(|_| ())?;
            let log = self
                .logs
                .get_or_create(CONSUMER_OFFSETS_TOPIC, partition)
                .map_err(|_| ())?;
            let end = log
                .with_log(|log| {
                    log.append(&raw, 0)?;
                    log.set_high_watermark(log.leo())?;
                    Ok::<_, xkafka_storage::StorageError>(log.leo())
                })
                .map_err(|_| ())?;
            waits.push((partition, end));
        }
        Ok(waits)
    }

    fn write_txn_markers(&mut self, plan: &EndPlan) -> Result<Vec<RemoteMarker>, i16> {
        let mut remote = Vec::new();
        for (topic, partition) in &plan.partitions {
            let Some(spec) = self.partition_spec(topic, *partition) else {
                return Err(UNKNOWN_TOPIC_OR_PARTITION);
            };
            if self.control_already_applied(topic, *partition, plan.producer_id, plan.epoch, plan.commit) {
                continue;
            }
            if self
                .fail_marker_partition
                .as_ref()
                .is_some_and(|(name, part)| name == topic && *part == *partition)
            {
                self.fail_marker_partition = None;
                xlog_debug!("injected_marker_failure", "topic", topic, "partition", partition);
                return Err(INVALID_REQUEST);
            }
            let marker = RecordBatch::control_marker(plan.producer_id, plan.epoch, plan.commit);
            let raw = encode_batch(&marker).map_err(|_| INVALID_REQUEST)?;
            if spec.leader == self.id {
                {
                    let log = self.logs.get_or_create(topic, *partition).map_err(|_| INVALID_REQUEST)?;
                    log.append(&raw, spec.leader_epoch).map_err(|_| INVALID_REQUEST)?;
                }
                self.refresh_hw(topic, *partition).map_err(|_| INVALID_REQUEST)?;
            } else {
                let Some((host, port)) = self.broker_endpoint(spec.leader) else {
                    return Err(NOT_LEADER_OR_FOLLOWER);
                };
                remote.push(RemoteMarker {
                    addr: format!("{host}:{port}"),
                    topic: topic.clone(),
                    partition: *partition,
                    records: raw,
                });
            }
        }
        Ok(remote)
    }

    fn control_already_applied(&mut self, topic: &str, partition: i32, producer_id: i64, epoch: i16, commit: bool) -> bool {
        let Ok(log) = self.logs.get_or_create(topic, partition) else {
            return false;
        };
        let start = log.log_start();
        let end = log.leo();
        let Ok(raw) = read_span(log, start, end) else {
            return false;
        };
        let Ok(batches) = decode_batches(&raw) else {
            return false;
        };
        let mut latest = None;
        for batch in batches {
            if batch.producer_id == producer_id && batch.producer_epoch == epoch {
                latest = Some(batch);
            }
        }
        latest.as_ref().and_then(|batch| batch.control_kind()) == Some(commit)
    }

    fn refresh_hw(&mut self, topic: &str, partition: i32) -> Result<(), ()> {
        let isr = self
            .partition_spec(topic, partition)
            .map(|spec| spec.isr.clone())
            .unwrap_or_else(|| vec![self.id]);
        let id = self.id;
        let Some(log) = self.logs.get(topic, partition) else {
            return Ok(());
        };
        log.with_log(|log| {
            let leo = log.leo();
            let checkpoint = log.high_watermark();
            let others: Vec<i32> = isr.into_iter().filter(|replica| *replica != id).collect();
            let target = if others.is_empty() {
                leo
            } else if others.iter().any(|replica| !log.follower_noted(*replica)) {
                checkpoint.min(leo)
            } else {
                others.iter().fold(leo, |hw, replica| hw.min(log.follower_end(*replica)))
            };
            log.set_high_watermark(target)
        }).map_err(|_| ())
    }

    fn partition_spec(&self, topic: &str, partition: i32) -> Option<PartitionSpec> {
        let topic = self.image.topic_by_name(topic)?;
        let found = topic.partitions.get(&partition)?;
        Some(PartitionSpec {
            partition,
            leader: found.leader,
            leader_epoch: found.leader_epoch,
            replicas: found.replicas.clone(),
            isr: found.isr.clone(),
        })
    }

    fn placement_brokers(&self) -> Vec<i32> {
        let mut ids = self.image.broker_ids();
        if ids.is_empty() {
            ids = self.configured.iter().map(|voter| voter.id).collect();
        }
        if !ids.contains(&self.id) {
            ids.push(self.id);
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// The offsets partition a group hashes to. Kafka spreads coordinator duty
    /// across `offsets.topic.num.partitions` partitions; each partition's
    /// leader owns the groups that hash onto it.
    fn offsets_partition(&self, group: &str) -> i32 {
        if let Some(topic) = self.image.topic_by_name(CONSUMER_OFFSETS_TOPIC) {
            if !topic.partitions.is_empty() {
                return (fnv1a(group) as usize % topic.partitions.len()) as i32;
            }
        }
        0
    }

    fn coordinator_for(&self, key: &str) -> i32 {
        // Coordinator duty rides the group's `__consumer_offsets` partition
        // leader (Kafka's rule): groups spread across partitions, an ISR-shrink
        // promotion moves the duty with the partition, the new leader replays
        // its local copy of the offsets log, and the client's find_coordinator
        // self-heals to the new owner. Falls back to self only before the
        // offsets topic exists in the image (fresh bootstrap).
        if let Some(topic) = self.image.topic_by_name(CONSUMER_OFFSETS_TOPIC) {
            if let Some(spec) = topic.partitions.get(&self.offsets_partition(key)) {
                return spec.leader;
            }
        }
        self.id
    }

    fn owns(&self, key: &str) -> bool {
        self.coordinator_for(key) == self.id
    }

    fn broker_endpoint(&self, id: i32) -> Option<(String, i32)> {
        if let Some(broker) = self.image.brokers.get(&id) {
            return Some((broker.host.clone(), broker.port));
        }
        self.peers.get(&id).cloned()
    }

    fn wake_syncs(&mut self, group: &str, woken: &[CompletedSync]) {
        for done in woken {
            if let Some(tx) = self.sync_waiters.remove(&(group.to_string(), done.member_id.clone())) {
                let _ = tx.send(encode_sync(&done.outcome));
            }
        }
    }

    fn ensure_bootstrap(&mut self) {
        if !self.raft.is_leader() {
            return;
        }
        let term = self.raft.term();
        let voters = self.configured.clone();
        let voter_ids: Vec<i32> = voters.iter().map(|voter| voter.id).collect();
        for voter in voters {
            let current = self.image.brokers.get(&voter.id);
            let stale = match current {
                Some(broker) => broker.host != voter.host || broker.port != voter.port,
                None => true,
            };
            if stale && self.proposed_register.get(&voter.id).copied() != Some(term) {
                let record = MetadataRecord::RegisterBroker {
                    id: voter.id,
                    host: voter.host.clone(),
                    port: voter.port,
                    rack: None,
                };
                if self.propose(&record).is_ok() {
                    self.proposed_register.insert(voter.id, term);
                }
            }
        }
        if self.image.topic_by_name(CONSUMER_OFFSETS_TOPIC).is_none() && self.proposed_offsets_term != Some(term) {
            // Replicated (capped at 3 like Kafka) so a coordinator failover
            // finds a local offsets copy on the promoted leader, and spread
            // across `offsets_topic_partitions` round-robin partitions so group
            // duty does not bottleneck on a single coordinator.
            let replication = offsets_replicas(&voter_ids, self.id).len();
            let brokers = if voter_ids.is_empty() { vec![self.id] } else { voter_ids.clone() };
            let partitions = round_robin(
                &brokers,
                self.offsets_topic_partitions,
                replication,
            );
            let record = MetadataRecord::CreateTopic {
                name: CONSUMER_OFFSETS_TOPIC.into(),
                id: Uuid::new_v4(),
                internal: true,
                partitions,
                configs: Vec::new(),
            };
            if self.propose(&record).is_ok() {
                self.proposed_offsets_term = Some(term);
            }
        }
    }

    /// Drop replicas that stopped answering the controller from every ISR and
    /// move leadership off a dead leader. Liveness comes from Raft traffic only,
    /// so this reacts to a lost broker, not to a slow follower.
    fn reconcile_isr(&mut self) {
        if !self.raft.is_leader() {
            return;
        }
        let stale: BTreeSet<i32> = self
            .raft
            .stale_voters(u64::from(self.isr_timeout_ticks))
            .into_iter()
            .collect();
        if stale.is_empty() {
            return;
        }
        let updates = isr_updates(&self.image, &stale, self.allow_unclean_election);
        for record in updates.into_iter().take(MAX_ISR_UPDATES_PER_TICK) {
            if self.propose(&record).is_err() {
                return;
            }
        }
    }

    fn propose(&mut self, record: &MetadataRecord) -> Result<(), ()> {
        if self.is_halted() {
            return Err(());
        }
        let ready = self.raft.propose(record.encode()).map_err(|_| ())?;
        self.absorb(ready, None);
        if self.is_halted() {
            return Err(());
        }
        Ok(())
    }

    fn absorb(&mut self, ready: Ready, reply_to: Option<i32>) -> Option<RaftResponse> {
        if self.is_halted() {
            return None;
        }
        if let Err(error) = self.persist_ready(&ready) {
            self.halted = true;
            self.halt_signal.store(true, Ordering::Release);
            xlog_error!("raft_persist_failed", "status", self.status_line(), "error", error);
            return None;
        }
        let committed = ready.committed;
        // A leader snapshot arrived: persist it as this node's metadata
        // snapshot and swap the image to the folded state before applying any
        // committed tail, so replay resumes from the snapshot point.
        if let Some((last_index, last_term, data)) = ready.installed_snapshot {
            if !data.is_empty() {
                if let Err(error) = atomic_replace(&self.dir, "metadata.snapshot", &data) {
                    xlog_error!("snapshot_install_persist_failed", "error", error);
                } else if let Some((commit, _, image)) = load_metadata_snapshot(&self.dir) {
                    self.image = image;
                    self.snapshot_at = commit;
                }
            }
            self.raft_base = (last_index, last_term);
            self.raft_log.clear();
            if let Err(error) = write_raft_log(&self.dir, &self.raft_log)
                .and_then(|()| write_raft_base(&self.dir, last_index, last_term))
            {
                xlog_error!("snapshot_geometry_persist_failed", "error", error);
            }
            self.ensure_topic_dirs();
        }
        let mut reply = None;
        for (to, envelope) in ready.messages {
            match envelope {
                Envelope::Response(response) if reply.is_none() && (reply_to == Some(to) || reply_to.is_some()) => {
                    reply = Some(response);
                }
                Envelope::Request(message) => self.outbound.push((to, message)),
                Envelope::Response(response) => reply = reply.or(Some(response)),
            }
        }
        self.apply_committed(&committed);
        reply
    }

    fn apply_committed(&mut self, committed: &[(i64, RaftEntry)]) {
        let mut created = Vec::new();
        let mut removed = Vec::new();
        let mut reassigned = false;
        for (_, entry) in committed {
            if entry.data.is_empty() {
                continue;
            }
            let Ok(record) = MetadataRecord::decode(&entry.data) else {
                continue;
            };
            if let MetadataRecord::RegisterBroker { id, host, port, .. } = &record {
                self.peers.insert(*id, (host.clone(), *port));
            }
            if let MetadataRecord::CreateTopic { name, .. } = &record {
                created.push(name.clone());
            }
            if let MetadataRecord::RemoveTopic { id } = &record {
                if let Some(topic) = self.image.topics.get(id) {
                    removed.push(topic.name.clone());
                }
            }
            let moved = matches!(record, MetadataRecord::ReassignPartition { .. });
            self.image.apply(&record);
            if moved {
                reassigned = true;
            }
        }
        if reassigned {
            // Partitions moved off this broker must not leave local copies:
            // a reopened directory would resurrect stale data if the topic
            // or replica ever came back here.
            let hosting: std::collections::BTreeSet<(String, i32)> = self
                .image
                .topics
                .values()
                .flat_map(|topic| {
                    topic
                        .partitions
                        .iter()
                        .filter(|(_, spec)| spec.replicas.contains(&self.id))
                        .map(|(index, _)| (topic.name.clone(), *index))
                })
                .collect();
            for (topic, partition) in self.logs.keys() {
                if !hosting.contains(&(topic.clone(), partition)) {
                    if let Err(error) = self.logs.remove_partition(&topic, partition) {
                        xlog_warn!("reassign_drop_log_failed", "topic", topic, "partition", partition, "error", error);
                    }
                }
            }
        }
        // A deleted topic's directories must not survive: LogManager reopens every
        // partition directory at startup, so leftovers would resurrect the data or
        // attach an old log to a recreated topic of the same name.
        for name in &removed {
            if let Err(error) = self.logs.remove(name) {
                xlog_warn!("topic_dir_remove_failed", "name", name, "error", error);
            }
        }
        self.ensure_topic_dirs();
        for name in created {
            self.resolve_create(&name);
        }
        // Fold the image into a snapshot periodically so reopen replays only
        // the tail of `raft.log` instead of the full history. `raft.log` is
        // kept in full so Raft replication still finds every entry; the
        // snapshot only bounds recovery time.
        let new_commit = self.raft.commit_index();
        if new_commit > self.snapshot_at + self.snapshot_interval.max(1) && new_commit >= 0 {
            if let Some(entry) = self.raft_log.get(new_commit as usize) {
                if let Err(error) = write_metadata_snapshot(&self.dir, new_commit, entry.term, &self.image) {
                    xlog_error!("metadata_snapshot_write_failed", "error", error);
                } else {
                    self.snapshot_at = new_commit;
                    let term = entry.term;
                    // Snapshot taken: compact the Raft log's folded prefix so
                    // `raft.log` stops growing without bound. The physical log
                    // and its base marker are rewritten atomically; followers
                    // that still need the prefix get an InstallSnapshot.
                    if self.raft.compact_to(new_commit).is_some() {
                        let drop = (new_commit - self.raft_base.0).max(0) as usize;
                        if drop <= self.raft_log.len() {
                            self.raft_log.drain(0..drop);
                        }
                        if let Err(error) = write_raft_log(&self.dir, &self.raft_log)
                            .and_then(|()| write_raft_base(&self.dir, new_commit, term))
                        {
                            // The in-memory log is already compacted; failing
                            // to persist the new geometry must halt, exactly
                            // like a failed raft.log sync.
                            self.halted = true;
                            self.halt_signal.store(true, Ordering::Release);
                            xlog_error!("raft_compaction_persist_failed", "error", error);
                            return;
                        }
                        self.raft_base = (new_commit, term);
                    }
                }
            }
        }
    }

    fn ensure_topic_dirs(&mut self) {
        let topics: Vec<(String, Vec<i32>)> = self
            .image
            .topics
            .values()
            .map(|topic| {
                let partitions = topic
                    .partitions
                    .iter()
                    .filter(|(_, partition)| partition.replicas.contains(&self.id))
                    .map(|(index, _)| *index)
                    .collect();
                (topic.name.clone(), partitions)
            })
            .collect();
        for (topic, partitions) in topics {
            for partition in partitions {
                // A silent failure here would leave the partition without a
                // data route forever (no later commit re-runs this), so a
                // failed open must at least be visible in the log.
                if let Err(error) = self.logs.get_or_create(&topic, partition) {
                    xlog_error!("log_open_failed", "topic", topic, "partition", partition, "error", error);
                }
            }
        }
        let mut routes = BTreeMap::new();
        for topic in self.image.topics.values() {
            for (partition, spec) in &topic.partitions {
                if let Some(log) = self.logs.get(&topic.name, *partition) {
                    routes.insert((topic.name.clone(), *partition), Route {
                        log: log.clone(),
                        leader: spec.leader,
                        epoch: spec.leader_epoch,
                        isr: spec.isr.clone(),
                        replicas: spec.replicas.clone(),
                        min_insync: topic.min_insync_replicas(self.default_min_isr),
                    });
                }
            }
        }
        self.data_routes.replace(routes);
        // Coordinator duty rides the offsets partition leaders: when a
        // promotion (ISR shrink after an old coordinator died) adds partitions
        // to this broker's leadership, rebuild group offsets from the local
        // replicas before any group request is answered.
        let led: BTreeSet<i32> = self
            .image
            .topic_by_name(CONSUMER_OFFSETS_TOPIC)
            .map(|topic| {
                topic
                    .partitions
                    .iter()
                    .filter(|(_, spec)| spec.leader == self.id)
                    .map(|(index, _)| *index)
                    .collect()
            })
            .unwrap_or_default();
        if !led.is_subset(&self.offsets_led_partitions) {
            let partitions = self
                .image
                .topic_by_name(CONSUMER_OFFSETS_TOPIC)
                .map(|topic| topic.partitions.len() as i32)
                .unwrap_or(1)
                .max(1);
            replay_offsets(&mut self.logs, &mut self.groups, &mut self.txns, partitions);
        }
        self.offsets_led_partitions = led;
    }

    fn resolve_create(&mut self, name: &str) {
        let mut finished = Vec::new();
        for (index, inflight) in self.creates.iter_mut().enumerate() {
            let mut waiting = false;
            for slot in &mut inflight.slots {
                if let CreateSlot::Wait(pending) = slot {
                    if pending == name {
                        let (partitions, replication) = self
                            .image
                            .topic_by_name(name)
                            .map(|topic| {
                                let replication = topic
                                    .partitions
                                    .values()
                                    .next()
                                    .map(|partition| partition.replicas.len() as i16)
                                    .unwrap_or(1);
                                (topic.partitions.len() as i32, replication)
                            })
                            .unwrap_or((1, 1));
                        *slot = CreateSlot::Ready(CreatableTopicResult {
                            name: name.to_string(),
                            error_code: NONE,
                            error_message: None,
                            num_partitions: partitions,
                            replication_factor: replication,
                        });
                    } else {
                        waiting = true;
                    }
                }
            }
            if !waiting {
                finished.push(index);
            }
        }
        for index in finished.into_iter().rev() {
            let inflight = self.creates.remove(index);
            let _ = inflight.tx.send(encode_slots(&inflight.slots));
        }
    }

    fn persist_ready(&mut self, ready: &Ready) -> std::io::Result<()> {
        if let Some(index) = ready.truncated_from {
            if index >= 0 {
                self.raft_log.truncate(index as usize);
            }
        }
        for (index, entry) in &ready.appended {
            let index = *index as usize;
            if index == self.raft_log.len() {
                self.raft_log.push(entry.clone());
            } else if index < self.raft_log.len() {
                self.raft_log.truncate(index);
                self.raft_log.push(entry.clone());
            }
        }
        let log_dirty = ready.truncated_from.is_some() || !ready.appended.is_empty();
        let hard_dirty = ready.hard_state.is_some();
        if self.fail_raft_sync && (log_dirty || hard_dirty) {
            self.fail_raft_sync = false;
            return Err(std::io::Error::other("injected raft sync failure"));
        }
        if log_dirty {
            write_raft_log(&self.dir, &self.raft_log)?;
        }
        if let Some(hard) = &ready.hard_state {
            write_hard(&self.dir, hard)?;
        }
        Ok(())
    }

    fn store_txns(&mut self) {
        if self.is_halted() {
            return;
        }
        // A failed write leaves in-memory state ahead of durable state. Fence the
        // node until recovery; dispatch must not send the precomputed success.
        let result = atomic_replace(&self.dir, "txn.state", &encode_txn_state(&self.txns))
            .and_then(|()| atomic_replace(&self.dir, "producer.id", &self.txns.next_producer_id().to_be_bytes()));
        // Every state change is also appended to the group's offsets partition
        // (magic 2 records), so a promoted coordinator replays the transaction
        // instead of leaving it dangling. This log is the HA path; the local
        // snapshot above remains this broker's own recovery fast path, so an
        // append failure is logged but does not halt the node.
        let saved = self.txns.snapshot();
        for txn in &saved {
            if let Err(error) = self.append_txn_record(txn) {
                xlog_error!("txn_log_append_failed", "id", txn.transactional_id, "error", error);
            }
        }
        if let Err(error) = result {
            self.halted = true;
            self.halt_signal.store(true, Ordering::Release);
            xlog_error!("txn_persist_failed", "error", error);
        }
    }

    fn append_txn_record(&mut self, txn: &SavedTransaction) -> std::io::Result<()> {
        let value = encode_txn_value(txn);
        let record = Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(value),
            headers: Vec::new(),
        };
        let raw = encode_batch(&RecordBatch::new(vec![record]))
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        let partition = self.offsets_partition(&txn.transactional_id);
        let log = self
            .logs
            .get_or_create(CONSUMER_OFFSETS_TOPIC, partition)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        log.with_log(|log| {
            log.append(&raw, 0)?;
            log.set_high_watermark(log.leo())
        })
        .map_err(|e| std::io::Error::other(e.to_string()))
    }

}

enum CreateWait {
    Wait(String),
    Done(CreatableTopicResult),
}

fn encode_slots(slots: &[CreateSlot]) -> Vec<u8> {
    let topics = slots
        .iter()
        .filter_map(|slot| match slot {
            CreateSlot::Ready(result) => Some(result.clone()),
            CreateSlot::Wait(_) => None,
        })
        .collect();
    encode_create_topics_response(&CreateTopicsResponse { throttle_ms: 0, topics })
}

fn encode_join_outcome(outcome: &JoinOutcome) -> Vec<u8> {
    encode_join_group_response(&JoinGroupResponse {
        throttle_ms: 0,
        error_code: outcome.error,
        generation_id: outcome.generation,
        protocol_name: outcome.protocol_name.clone(),
        leader: outcome.leader.clone(),
        member_id: outcome.member_id.clone(),
        members: outcome
            .members
            .iter()
            .map(|(member_id, metadata)| JoinMember {
                member_id: member_id.clone(),
                group_instance_id: None,
                metadata: metadata.clone(),
            })
            .collect(),
    })
}

fn encode_sync(outcome: &SyncOutcome) -> Vec<u8> {
    encode_sync_group_response(&SyncGroupResponse {
        throttle_ms: 0,
        error_code: outcome.error,
        assignment: outcome.assignment.clone(),
    })
}

fn empty_topic(name: Option<String>, error: i16) -> MetadataTopic {
    MetadataTopic {
        error_code: error,
        name,
        topic_id: Uuid::nil(),
        is_internal: false,
        partitions: Vec::new(),
        topic_authorized_operations: i32::MIN,
    }
}

fn round_robin(brokers: &[i32], partitions: i32, replication: usize) -> Vec<PartitionSpec> {
    let mut specs = Vec::new();
    for partition in 0..partitions {
        let start = partition as usize % brokers.len();
        let replicas = (0..replication).map(|index| brokers[(start + index) % brokers.len()]).collect::<Vec<_>>();
        specs.push(PartitionSpec {
            partition,
            leader: replicas[0],
            leader_epoch: 0,
            isr: replicas.clone(),
            replicas,
        });
    }
    specs
}

fn valid_topic(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name.len() <= 249
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Minimum gap between ISR add-back reports for the same partition, so a report
/// the controller cannot act on is retried instead of spammed.
const ISR_REPORT_INTERVAL_MS: u64 = 1000;

/// Upper bound for a commit ack to wait on offsets replication. Past it the
/// ack degrades to fire-and-forget (today's behaviour) instead of hanging the
/// group on a stalled replica; ISR shrink re-evaluates the wait anyway.
const OFFSET_ACK_TIMEOUT_MS: u64 = 5_000;

impl Node {
    /// Reports this node should send to the controller, one per partition it
    /// leads where a replica outside the ISR has fetched up to the leader's end
    /// offset (`caught_up`), or where an in-sync replica has fallen behind that
    /// offset for longer than `replica_lag_timeout_ms` (`lagging`). The leader's
    /// own fetch path never notes an offset beyond its LEO, so a reported
    /// replica always has the full committed prefix.
    pub(crate) fn isr_reports(&mut self, now_ms: u64) -> Vec<IsrReport> {
        let mut reports = Vec::new();
        if self.is_halted() {
            return reports;
        }
        let topics: Vec<_> = self
            .image
            .topics
            .values()
            .map(|topic| (topic.name.clone(), topic.partitions.clone()))
            .collect();
        for (name, partitions) in topics {
            for (partition, spec) in &partitions {
                if spec.leader != self.id {
                    continue;
                }
                let Some(log) = self.logs.get(&name, *partition) else {
                    continue;
                };
                let leo = log.leo();
                if leo <= 0 {
                    continue;
                }
                let caught_up: Vec<i32> = spec
                    .replicas
                    .iter()
                    .copied()
                    .filter(|id| *id != self.id && !spec.isr.contains(id))
                    .filter(|id| log.follower_noted(*id) && log.follower_end(*id) >= leo)
                    .collect();
                // A replica the leader has never heard from is left to the
                // Raft-heartbeat path. Once it has fetched, its lag clock runs
                // from the last time it moved forward or reached the log end, so
                // a replica that is merely slower than the writer stays in the
                // ISR while a stalled one ages out. `replica_lag_max_records`
                // adds a count ceiling on top: a replica still moving but an
                // arbitrarily large number of records behind is also shrunk.
                let lagging: Vec<i32> = spec
                    .isr
                    .iter()
                    .copied()
                    .filter(|id| *id != self.id)
                    .filter(|id| log.follower_end(*id) < leo)
                    .filter(|id| {
                        let stalled = log.follower_progress_ms(*id).is_some_and(|progress| {
                            now_ms.saturating_sub(progress) >= self.replica_lag_timeout_ms
                        });
                        let too_far = log.follower_noted(*id)
                            && (leo - log.follower_end(*id)) as u64 > self.replica_lag_max_records;
                        stalled || too_far
                    })
                    .collect();
                if caught_up.is_empty() && lagging.is_empty() {
                    continue;
                }
                let key = (name.clone(), *partition);
                if self
                    .isr_report_last
                    .get(&key)
                    .is_some_and(|last| now_ms.saturating_sub(*last) < ISR_REPORT_INTERVAL_MS)
                {
                    continue;
                }
                self.isr_report_last.insert(key, now_ms);
                reports.push(IsrReport {
                    leader_id: self.id,
                    leader_epoch: spec.leader_epoch,
                    topic: name.clone(),
                    partition: *partition,
                    caught_up,
                    lagging,
                });
            }
        }
        reports
    }

    /// Where ISR reports should be delivered: the metadata (Raft) leader.
    pub(crate) fn controller_endpoint(&self) -> Option<String> {
        let (host, port) = self.peer(self.raft.leader_id()?)?;
        Some(format!("{host}:{port}"))
    }

    /// Apply a leader's view of replication progress: add fully caught-up
    /// replicas back into the in-sync set and drop replicas whose replication
    /// stalled. Only the current leader at the current epoch is believed, a
    /// replica the controller cannot hear from over Raft is never added, and
    /// the ISR is never emptied.
    pub(crate) fn on_isr_report(&mut self, report: IsrReport) -> i16 {
        if self.is_halted() {
            return NOT_LEADER_OR_FOLLOWER;
        }
        let Some(spec) = self
            .image
            .topic_by_name(&report.topic)
            .and_then(|topic| topic.partitions.get(&report.partition))
        else {
            return UNKNOWN_TOPIC_OR_PARTITION;
        };
        if spec.leader != report.leader_id || spec.leader_epoch != report.leader_epoch {
            return NOT_LEADER_OR_FOLLOWER;
        }
        if !self.raft.is_leader() {
            return NOT_LEADER_OR_FOLLOWER;
        }
        let stale: BTreeSet<i32> = self
            .raft
            .stale_voters(u64::from(self.isr_timeout_ticks))
            .into_iter()
            .collect();
        let caught: BTreeSet<i32> = report.caught_up.into_iter().collect();
        let lagging: BTreeSet<i32> = report.lagging.into_iter().collect();
        let isr: Vec<i32> = spec
            .replicas
            .iter()
            .copied()
            .filter(|id| {
                (spec.isr.contains(id) && !lagging.contains(id))
                    || (caught.contains(id) && !stale.contains(id))
            })
            .collect();
        // Never leave the partition without an in-sync replica: a stale or
        // malicious report must not make the log unwritable.
        if isr.is_empty() || isr == spec.isr {
            return NONE;
        }
        let record = MetadataRecord::UpdatePartition {
            topic: report.topic,
            partition: report.partition,
            leader: spec.leader,
            leader_epoch: spec.leader_epoch,
            isr,
        };
        match self.propose(&record) {
            Ok(()) => NONE,
            Err(()) => NOT_LEADER_OR_FOLLOWER,
        }
    }
}

/// Metadata changes implied by a set of replicas that stopped answering./// Replica set for `__consumer_offsets`: span the quorum so a coordinator
/// failover finds a local copy, capped at three like Kafka's
/// `offsets.topic.replication.factor`. The proposer always leads the partition,
/// so it must be a replica even when the quorum is large.
fn offsets_replicas(configured: &[i32], self_id: i32) -> Vec<i32> {
    if configured.is_empty() {
        return vec![self_id];
    }
    let mut replicas: Vec<i32> = configured.iter().copied().take(3).collect();
    if !replicas.contains(&self_id) {
        replicas.push(self_id);
        replicas.sort_unstable();
        replicas.dedup();
        replicas.truncate(3);
    }
    replicas
}

/// Metadata changes implied by a set of replicas that stopped answering./// The last in-sync member is never dropped, so a partition keeps one writer,
/// and `replicas` is left untouched: a returning broker can catch up on its own.
fn isr_updates(image: &MetadataImage, stale: &BTreeSet<i32>, allow_unclean: bool) -> Vec<MetadataRecord> {
    let mut updates = Vec::new();
    for topic in image.topics.values() {
        for (partition, spec) in &topic.partitions {
            let mut isr = spec.isr.clone();
            isr.retain(|id| !stale.contains(id));
            let leader_dead = stale.contains(&spec.leader);
            if isr.is_empty() {
                // The whole ISR is down. Clean-only (the default) leaves
                // the partition leaderless and waits for an in-sync
                // replica to return — availability yields to durability.
                // With the switch on, elect the first surviving replica:
                // the new leader's log becomes authoritative and every
                // returning replica truncates to it, so records the dead
                // leader acknowledged but never replicated are LOST.
                // That trade is exactly what the operator asked for.
                if !allow_unclean {
                    continue;
                }
                let survivor = spec.replicas.iter().copied().find(|id| !stale.contains(id));
                let Some(leader) = survivor else { continue };
                updates.push(MetadataRecord::UpdatePartition {
                    topic: topic.name.clone(),
                    partition: *partition,
                    leader,
                    leader_epoch: spec.leader_epoch.saturating_add(1),
                    isr: vec![leader],
                });
                continue;
            }
            if !leader_dead && isr.len() == spec.isr.len() {
                continue;
            }
            let leader = if isr.contains(&spec.leader) { spec.leader } else { isr[0] };
            let leader_epoch = if leader == spec.leader {
                spec.leader_epoch
            } else {
                spec.leader_epoch.saturating_add(1)
            };
            updates.push(MetadataRecord::UpdatePartition {
                topic: topic.name.clone(),
                partition: *partition,
                leader,
                leader_epoch,
                isr,
            });
        }
    }
    updates
}

/// Keep only topic configs this broker acts on. Unknown keys are accepted and
/// dropped so clients can send their usual settings without failing creation.
fn normalize_topic_configs(raw: &[(String, Option<String>)]) -> Result<Vec<(String, String)>, i16> {
    let mut configs = Vec::new();
    for (key, value) in raw {
        match key.as_str() {
            "min.insync.replicas" => {
                match value.as_deref().map(str::trim).and_then(|text| text.parse::<i32>().ok()) {
                    Some(replicas) if replicas >= 1 => configs.push((key.clone(), replicas.to_string())),
                    _ => return Err(INVALID_CONFIG),
                }
            }
            // Time-based retention, milliseconds. A non-positive or unparsable
            // horizon would sweep everything instantly, so reject it outright.
            "retention.ms" => {
                match value.as_deref().map(str::trim).and_then(|text| text.parse::<u64>().ok()) {
                    Some(retention_ms) if retention_ms >= 1000 => {
                        configs.push((key.clone(), retention_ms.to_string()))
                    }
                    _ => return Err(INVALID_CONFIG),
                }
            }
            // Compaction policy: only the two Kafka values are accepted.
            "cleanup.policy" => match value.as_deref().map(str::trim) {
                Some("compact") => configs.push((key.clone(), "compact".into())),
                Some("delete") => configs.push((key.clone(), "delete".into())),
                _ => return Err(INVALID_CONFIG),
            },
            // Size-based retention, bytes per partition. A zero cap would
            // delete the log down to its active segment on every sweep, so
            // require at least one byte.
            "retention.bytes" => {
                match value.as_deref().map(str::trim).and_then(|text| text.parse::<u64>().ok()) {
                    Some(retention_bytes) if retention_bytes >= 1 => {
                        configs.push((key.clone(), retention_bytes.to_string()))
                    }
                    _ => return Err(INVALID_CONFIG),
                }
            }
            // How long a compaction tombstone survives its batch timestamp
            // before being dropped physically. Same 1000ms floor as
            // retention.ms so a misconfigured zero can't shred deletes.
            "delete.retention.ms" => {
                match value.as_deref().map(str::trim).and_then(|text| text.parse::<u64>().ok()) {
                    Some(delete_retention) if delete_retention >= 1_000 => {
                        configs.push((key.clone(), delete_retention.to_string()))
                    }
                    _ => return Err(INVALID_CONFIG),
                }
            }
            _ => continue,
        }
    }
    Ok(configs)
}

fn fnv1a(key: &str) -> u32 {
    let mut hash = 2_166_136_261u32;
    for byte in key.as_bytes() {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(16_777_619);
    }
    hash
}

fn encode_offset_value(offset: &PendingOffset) -> Vec<u8> {
    let mut out = Vec::new();
    write_u8(&mut out, 1);
    write_string(&mut out, &offset.group);
    write_string(&mut out, &offset.topic);
    write_i32(&mut out, offset.partition);
    write_i64(&mut out, offset.offset);
    write_i32(&mut out, offset.epoch);
    write_nullable_string(&mut out, Some(&offset.metadata));
    out
}

fn decode_offset_value(buf: &[u8]) -> Option<PendingOffset> {
    let mut dec = Decoder::new(buf);
    if dec.read_u8().ok()? != 1 {
        return None;
    }
    Some(PendingOffset {
        group: dec.read_string().ok()?,
        topic: dec.read_string().ok()?,
        partition: dec.read_i32().ok()?,
        offset: dec.read_i64().ok()?,
        epoch: dec.read_i32().ok()?,
        metadata: dec.read_nullable_string().ok()?.unwrap_or_default(),
    })
}

/// Magic 2 values in the offsets log carry transaction state (magic 1 is a
/// group offset). Field order matches `SavedTransaction`.
fn encode_txn_value(txn: &SavedTransaction) -> Vec<u8> {
    let mut out = Vec::new();
    write_u8(&mut out, 2);
    write_string(&mut out, &txn.transactional_id);
    write_i64(&mut out, txn.producer_id);
    write_i16(&mut out, txn.epoch);
    write_u8(
        &mut out,
        match txn.phase {
            TxnPhase::Empty => 0,
            TxnPhase::Ongoing => 1,
            TxnPhase::Complete => 2,
            TxnPhase::PreparedAbort => 3,
            TxnPhase::PreparedCommit => 4,
            TxnPhase::CompleteAbort => 5,
            TxnPhase::CompleteCommit => 6,
        },
    );
    write_i32(&mut out, txn.partitions.len() as i32);
    for (topic, partition) in &txn.partitions {
        write_string(&mut out, topic);
        write_i32(&mut out, *partition);
    }
    write_i32(&mut out, txn.pending_offsets.len() as i32);
    for offset in &txn.pending_offsets {
        write_string(&mut out, &offset.group);
        write_string(&mut out, &offset.topic);
        write_i32(&mut out, offset.partition);
        write_i64(&mut out, offset.offset);
        write_i32(&mut out, offset.epoch);
        write_string(&mut out, &offset.metadata);
    }
    out
}

fn decode_txn_value(buf: &[u8]) -> Option<SavedTransaction> {
    let mut dec = Decoder::new(buf);
    if dec.read_u8().ok()? != 2 {
        return None;
    }
    let transactional_id = dec.read_string().ok()?;
    let producer_id = dec.read_i64().ok()?;
    let epoch = dec.read_i16().ok()?;
    let phase = match dec.read_u8().ok()? {
        0 => TxnPhase::Empty,
        1 => TxnPhase::Ongoing,
        2 => TxnPhase::Complete,
        3 => TxnPhase::PreparedAbort,
        4 => TxnPhase::PreparedCommit,
        5 => TxnPhase::CompleteAbort,
        6 => TxnPhase::CompleteCommit,
        _ => return None,
    };
    let partition_count = dec.read_i32().ok()?;
    if partition_count < 0 {
        return None;
    }
    let mut partitions = Vec::with_capacity(partition_count as usize);
    for _ in 0..partition_count {
        let topic = dec.read_string().ok()?;
        let partition = dec.read_i32().ok()?;
        partitions.push((topic, partition));
    }
    let offset_count = dec.read_i32().ok()?;
    if offset_count < 0 {
        return None;
    }
    let mut pending_offsets = Vec::with_capacity(offset_count as usize);
    for _ in 0..offset_count {
        let group = dec.read_string().ok()?;
        let topic = dec.read_string().ok()?;
        let partition = dec.read_i32().ok()?;
        let offset = dec.read_i64().ok()?;
        let epoch = dec.read_i32().ok()?;
        let metadata = dec.read_string().ok()?;
        pending_offsets.push(PendingOffset {
            group,
            topic,
            partition,
            offset,
            epoch,
            metadata,
        });
    }
    Some(SavedTransaction {
        transactional_id,
        producer_id,
        epoch,
        phase,
        partitions,
        pending_offsets,
    })
}

fn replay_offsets(
    logs: &mut LogManager,
    groups: &mut GroupCoordinator,
    txns: &mut TxnCoordinator,
    partitions: i32,
) {
    // Every offsets partition is a separate coordinator log; replay all local
    // copies so a promoted (or restarted) coordinator recovers every group and
    // transaction it now owns. Later records win, matching append order.
    let mut recovered = Vec::new();
    for partition in 0..partitions {
        let Ok(log) = logs.get_or_create(CONSUMER_OFFSETS_TOPIC, partition) else {
            continue;
        };
        let start = log.log_start();
        let end = log.leo();
        let Ok(raw) = read_span(log, start, end) else {
            continue;
        };
        let Ok(batches) = decode_batches(&raw) else {
            continue;
        };
        for batch in batches {
            for record in batch.records {
                let value = match record.value.as_deref() {
                    Some(value) => value,
                    None => continue,
                };
                if let Some(offset) = decode_offset_value(value) {
                    groups.store_offset(&offset.group, &offset.topic, offset.partition, offset.offset, offset.epoch, &offset.metadata);
                } else if let Some(txn) = decode_txn_value(value) {
                    recovered.push(txn);
                }
            }
        }
    }
    if !recovered.is_empty() {
        // Producer ids already handed out must never be re-issued: epoch
        // fencing against an old producer depends on the id being unique.
        let high = recovered.iter().map(|txn| txn.producer_id).max().unwrap_or(0);
        txns.ensure_next_producer_id(high.saturating_add(1));
        txns.restore(recovered, now_ms());
    }
}

fn read_span(log: &mut xkafka_storage::SharedLog, mut offset: i64, until: i64) -> Result<Vec<u8>, xkafka_storage::StorageError> {
    let mut out = Vec::new();
    while offset < until {
        let got = log.read(offset, 1_048_576, until)?;
        if got.records.is_empty() {
            break;
        }
        let mut pos = 0;
        let mut next = offset;
        while pos < got.records.len() {
            let len = batch_frame_len(&got.records[pos..]).map_err(xkafka_storage::StorageError::from)?;
            if pos + len > got.records.len() {
                break;
            }
            let delta = read_batch_last_offset_delta(&got.records[pos..]).map_err(xkafka_storage::StorageError::from)?;
            let base = i64::from_be_bytes(got.records[pos..pos + 8].try_into().unwrap());
            next = base + i64::from(delta) + 1;
            pos += len;
        }
        if next <= offset {
            break;
        }
        out.extend_from_slice(&got.records);
        offset = next;
    }
    Ok(out)
}

#[cfg(test)]
pub(crate) fn suffix_at(raw: &[u8], leo: i64) -> Option<Vec<u8>> {
    if raw.is_empty() {
        return Some(Vec::new());
    }
    let mut pos = 0;
    while pos < raw.len() {
        let len = batch_frame_len(&raw[pos..]).ok()?;
        if pos + len > raw.len() {
            return None;
        }
        let base = i64::from_be_bytes(raw[pos..pos + 8].try_into().ok()?);
        if base == leo {
            return Some(raw[pos..].to_vec());
        }
        if base > leo {
            return None;
        }
        pos += len;
    }
    Some(Vec::new())
}

fn load_cluster_id(dir: &Path, configured: Option<String>) -> Result<String, BrokerError> {
    let path = dir.join("cluster.id");
    if let Ok(text) = fs::read_to_string(&path) {
        let text = text.trim().to_string();
        if !text.is_empty() {
            return Ok(text);
        }
    }
    let id = configured.unwrap_or_else(|| Uuid::new_v4().to_string());
    fs::write(&path, &id).map_err(|e| BrokerError(e.to_string()))?;
    Ok(id)
}

fn load_hard(dir: &Path) -> HardState {
    let mut file = match File::open(dir.join("quorum.state")) {
        Ok(file) => file,
        Err(_) => {
            return HardState {
                term: 0,
                voted_for: None,
                commit_index: -1,
            };
        }
    };
    let mut buf = [0u8; 20];
    if file.read_exact(&mut buf).is_err() || &buf[0..4] != b"XKQ1" {
        return HardState {
            term: 0,
            voted_for: None,
            commit_index: -1,
        };
    }
    let term = i32::from_be_bytes(buf[4..8].try_into().unwrap());
    let voted = i32::from_be_bytes(buf[8..12].try_into().unwrap());
    let commit_index = i64::from_be_bytes(buf[12..20].try_into().unwrap());
    HardState {
        term,
        voted_for: if voted < 0 { None } else { Some(voted) },
        commit_index,
    }
}

fn write_hard(dir: &Path, hard: &HardState) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(20);
    buf.extend_from_slice(b"XKQ1");
    buf.extend_from_slice(&hard.term.to_be_bytes());
    buf.extend_from_slice(&hard.voted_for.unwrap_or(-1).to_be_bytes());
    buf.extend_from_slice(&hard.commit_index.to_be_bytes());
    atomic_replace(dir, "quorum.state", &buf)
}

fn load_raft_log(dir: &Path) -> Result<Vec<RaftEntry>, BrokerError> {
    let bytes = match fs::read(dir.join("raft.log")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(BrokerError(error.to_string())),
    };
    let mut entries = Vec::new();
    let mut pos = 0;
    while pos + 8 <= bytes.len() {
        let term = i32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap());
        let len = u32::from_be_bytes(bytes[pos + 4..pos + 8].try_into().unwrap()) as usize;
        pos += 8;
        if pos + len > bytes.len() {
            break;
        }
        entries.push(RaftEntry {
            term,
            data: bytes[pos..pos + len].to_vec(),
        });
        pos += len;
    }
    Ok(entries)
}

fn write_raft_log(dir: &Path, entries: &[RaftEntry]) -> std::io::Result<()> {
    let mut buf = Vec::new();
    for entry in entries {
        buf.extend_from_slice(&entry.term.to_be_bytes());
        buf.extend_from_slice(&(entry.data.len() as u32).to_be_bytes());
        buf.extend_from_slice(&entry.data);
    }
    atomic_replace(dir, "raft.log", &buf)
}

const SNAPSHOT_MAGIC: u32 = 0x4D53_5350; // "MSSP"

/// Writes a metadata snapshot: the image folded through `commit_index`, plus
/// the term of that entry so reopen can restore Raft state. Atomically renamed
/// so a torn write leaves the previous snapshot intact; a corrupt or stale
/// snapshot is simply ignored on load and recovery falls back to replaying
/// `raft.log` from the start.
fn write_metadata_snapshot(
    dir: &Path,
    commit_index: i64,
    term: i32,
    image: &MetadataImage,
) -> std::io::Result<()> {
    let encoded = image.encode();
    let mut buf = Vec::with_capacity(4 + 8 + 4 + 4 + encoded.len());
    buf.extend_from_slice(&SNAPSHOT_MAGIC.to_be_bytes());
    buf.extend_from_slice(&commit_index.to_be_bytes());
    buf.extend_from_slice(&term.to_be_bytes());
    buf.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    buf.extend_from_slice(&encoded);
    atomic_replace(dir, "metadata.snapshot", &buf)
}

fn load_metadata_snapshot(dir: &Path) -> Option<(i64, i32, MetadataImage)> {
    let bytes = fs::read(dir.join("metadata.snapshot")).ok()?;
    if bytes.len() < 20 {
        return None;
    }
    if u32::from_be_bytes(bytes[0..4].try_into().ok()?) != SNAPSHOT_MAGIC {
        return None;
    }
    let commit_index = i64::from_be_bytes(bytes[4..12].try_into().ok()?);
    let term = i32::from_be_bytes(bytes[12..16].try_into().ok()?);
    let len = u32::from_be_bytes(bytes[16..20].try_into().ok()?) as usize;
    if 20 + len > bytes.len() {
        return None;
    }
    let image = MetadataImage::decode(&bytes[20..20 + len]).ok()?;
    Some((commit_index, term, image))
}

/// The compaction point persisted beside the raft log: (base_index, base_term).
fn write_raft_base(dir: &Path, index: i64, term: i32) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(12);
    buf.extend_from_slice(&index.to_be_bytes());
    buf.extend_from_slice(&term.to_be_bytes());
    atomic_replace(dir, "raft.base", &buf)
}

fn load_raft_base(dir: &Path) -> (i64, i32) {
    match fs::read(dir.join("raft.base")) {
        Ok(bytes) if bytes.len() == 12 => {
            let index = i64::from_be_bytes(bytes[0..8].try_into().unwrap());
            let term = i32::from_be_bytes(bytes[8..12].try_into().unwrap());
            (index, term)
        }
        _ => (-1, 0),
    }
}

fn atomic_replace(dir: &Path, name: &str, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = dir.join(format!(".{name}.tmp"));
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

fn load_txns(dir: &Path, node_id: i32) -> Result<TxnCoordinator, BrokerError> {
    let namespace = (i64::from(node_id.max(0))) << 32;
    let bytes = match fs::read(dir.join("txn.state")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(TxnCoordinator::new(load_producer_id(dir).max(namespace)));
        }
        Err(error) => return Err(BrokerError(error.to_string())),
    };
    // XKT1 files predate durable end decisions and are still readable.
    if bytes.len() < 16 || (&bytes[..4] != b"XKT1" && &bytes[..4] != b"XKT2") {
        return Err(BrokerError("corrupt txn.state".into()));
    }
    let mut dec = Decoder::new(&bytes[4..]);
    let (next, saved) = decode_saved_txns(&mut dec).map_err(|error| BrokerError(format!("corrupt txn.state: {error}")))?;
    if dec.remaining() != 0 {
        return Err(BrokerError("corrupt txn.state".into()));
    }
    let mut txns = TxnCoordinator::new(next.max(load_producer_id(dir)).max(namespace));
    txns.restore(saved, now_ms());
    Ok(txns)
}

fn encode_txn_state(txns: &TxnCoordinator) -> Vec<u8> {
    let saved = txns.snapshot();
    let mut out = Vec::new();
    out.extend_from_slice(b"XKT2");
    write_i64(&mut out, txns.next_producer_id());
    write_i32(&mut out, saved.len() as i32);
    for txn in &saved {
        write_string(&mut out, &txn.transactional_id);
        write_i64(&mut out, txn.producer_id);
        write_i16(&mut out, txn.epoch);
        write_u8(
            &mut out,
            match txn.phase {
                TxnPhase::Empty => 0,
                TxnPhase::Ongoing => 1,
                TxnPhase::Complete => 2,
                TxnPhase::PreparedAbort => 3,
                TxnPhase::PreparedCommit => 4,
                TxnPhase::CompleteAbort => 5,
                TxnPhase::CompleteCommit => 6,
            },
        );
        write_i32(&mut out, txn.partitions.len() as i32);
        for (topic, partition) in &txn.partitions {
            write_string(&mut out, topic);
            write_i32(&mut out, *partition);
        }
        write_i32(&mut out, txn.pending_offsets.len() as i32);
        for offset in &txn.pending_offsets {
            write_string(&mut out, &offset.group);
            write_string(&mut out, &offset.topic);
            write_i32(&mut out, offset.partition);
            write_i64(&mut out, offset.offset);
            write_i32(&mut out, offset.epoch);
            write_string(&mut out, &offset.metadata);
        }
    }
    out
}

fn decode_saved_txns(dec: &mut Decoder<'_>) -> Result<(i64, Vec<SavedTransaction>), String> {
    let next = dec.read_i64().map_err(|error| error.to_string())?;
    let count = dec.read_i32().map_err(|error| error.to_string())?;
    if count < 0 {
        return Err("negative transaction count".into());
    }
    let mut saved = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let transactional_id = dec.read_string().map_err(|error| error.to_string())?;
        let producer_id = dec.read_i64().map_err(|error| error.to_string())?;
        let epoch = dec.read_i16().map_err(|error| error.to_string())?;
        let phase = match dec.read_u8().map_err(|error| error.to_string())? {
            0 => TxnPhase::Empty,
            1 => TxnPhase::Ongoing,
            2 => TxnPhase::Complete,
            3 => TxnPhase::PreparedAbort,
            4 => TxnPhase::PreparedCommit,
            5 => TxnPhase::CompleteAbort,
            6 => TxnPhase::CompleteCommit,
            _ => return Err("unknown transaction phase".into()),
        };
        let partitions_n = dec.read_i32().map_err(|error| error.to_string())?;
        if partitions_n < 0 {
            return Err("negative partition count".into());
        }
        let mut partitions = Vec::with_capacity(partitions_n as usize);
        for _ in 0..partitions_n {
            partitions.push((
                dec.read_string().map_err(|error| error.to_string())?,
                dec.read_i32().map_err(|error| error.to_string())?,
            ));
        }
        let offsets_n = dec.read_i32().map_err(|error| error.to_string())?;
        if offsets_n < 0 {
            return Err("negative offset count".into());
        }
        let mut pending_offsets = Vec::with_capacity(offsets_n as usize);
        for _ in 0..offsets_n {
            pending_offsets.push(PendingOffset {
                group: dec.read_string().map_err(|error| error.to_string())?,
                topic: dec.read_string().map_err(|error| error.to_string())?,
                partition: dec.read_i32().map_err(|error| error.to_string())?,
                offset: dec.read_i64().map_err(|error| error.to_string())?,
                epoch: dec.read_i32().map_err(|error| error.to_string())?,
                metadata: dec.read_string().map_err(|error| error.to_string())?,
            });
        }
        saved.push(SavedTransaction {
            transactional_id,
            producer_id,
            epoch,
            phase,
            partitions,
            pending_offsets,
        });
    }
    Ok((next, saved))
}

fn load_producer_id(dir: &Path) -> i64 {
    let mut file = match File::open(dir.join("producer.id")) {
        Ok(file) => file,
        Err(_) => return 1,
    };
    let mut buf = [0u8; 8];
    if file.read_exact(&mut buf).is_err() {
        return 1;
    }
    i64::from_be_bytes(buf).max(1)
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Minimal HTML escaping for server-rendered strings. Topic names are
/// validated on create, but this page also prints broker hosts and rack
/// strings from the metadata log — never trust a peer's string field
/// to be markup-free.
pub(crate) fn html_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use xkafka_protocol::{
        decode_delete_topics_response, decode_describe_configs_response,
        decode_describe_groups_response, decode_list_groups_response,
    };

    #[test]
    fn raft_fsync_failure_does_not_apply_or_replicate() {
        let dir = std::env::temp_dir().join(format!("xkafka-raft-fail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::BrokerConfig::new(1, &dir);
        let mut node = Node::open(&config, 1).unwrap();
        assert!(node.raft.is_leader());
        let before_log = std::fs::read(dir.join("raft.log")).unwrap_or_default();
        let before_state = std::fs::read(dir.join("quorum.state")).unwrap_or_default();
        node.fail_raft_sync = true;
        let record = MetadataRecord::CreateTopic {
            name: "extra".into(),
            id: Uuid::new_v4(),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1],
                isr: vec![1],
            }],
            configs: Vec::new(),
        };
        assert!(node.propose(&record).is_err());
        assert!(node.image.topic_by_name("extra").is_none());
        assert_eq!(std::fs::read(dir.join("raft.log")).unwrap_or_default(), before_log);
        assert_eq!(std::fs::read(dir.join("quorum.state")).unwrap_or_default(), before_state);
        node.tick(1);
        assert!(node.take_outbound().is_empty());
        assert!(node.halted);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    use xkafka_protocol::{
        decode_create_topics_response, decode_fetch_response, decode_init_producer_id_response,
        decode_produce_response, decode_simple_error, decode_txn_offset_commit_response, CreatableTopic,
        FetchPartition, FetchTopic, OffsetCommitPartition, OffsetCommitTopic, ProducePartition, ProduceTopic,
        AlterReassignPartitionsRequest, AlterReassignTopic, AlterReassignPartition,
        decode_alter_reassign_partitions_response,
    };

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("xkafka-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn open_node(dir: &std::path::Path) -> Node {
        Node::open(&crate::BrokerConfig::new(1, dir), 1).unwrap()
    }

    fn open_node_lag(dir: &std::path::Path, max_records: u64) -> Node {
        let mut cfg = crate::BrokerConfig::new(1, dir);
        cfg.replica_lag_max_records = max_records;
        Node::open(&cfg, 1).unwrap()
    }

    fn respond(action: Action) -> Vec<u8> {
        match action {
            Action::Respond(body) => body,
            Action::Silent => panic!("silent action"),
            Action::Close => panic!("close action"),
            Action::Later(_) => panic!("deferred action"),
            Action::Markers(_) => panic!("remote markers"),
        }
    }

    fn image_with_topic() -> MetadataImage {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::RegisterBroker {
            id: 1,
            host: "127.0.0.1".into(),
            port: 9092,
            rack: None,
        });
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(7),
            internal: false,
            partitions: vec![
                PartitionSpec { partition: 0, leader: 1, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1, 2, 3] },
                PartitionSpec { partition: 1, leader: 2, leader_epoch: 1, replicas: vec![2, 1, 3], isr: vec![1, 2] },
            ],
            configs: vec![("min.insync.replicas".into(), "2".into())],
        });
        image.apply(&MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 1,
            leader_epoch: 2,
            isr: vec![1, 2],
        });
        image
    }

    #[test]
    fn metadata_snapshot_roundtrips_the_image() {
        let dir = scratch("snapshot-roundtrip");
        std::fs::create_dir_all(&dir).unwrap();
        let image = image_with_topic();
        write_metadata_snapshot(&dir, 42, 5, &image).unwrap();
        let (commit, term, loaded) = load_metadata_snapshot(&dir).expect("snapshot loads");
        assert_eq!(commit, 42);
        assert_eq!(term, 5);
        assert_eq!(loaded.encode(), image.encode(), "image survives the round trip");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_metadata_snapshot_is_ignored() {
        let dir = scratch("snapshot-corrupt");
        std::fs::create_dir_all(&dir).unwrap();
        let image = image_with_topic();
        write_metadata_snapshot(&dir, 3, 1, &image).unwrap();
        // Truncate the file mid-image: decode must fail and load return None,
        // so recovery falls back to replaying raft.log from scratch.
        let path = dir.join("metadata.snapshot");
        let full = std::fs::read(&path).unwrap();
        std::fs::write(&path, &full[..full.len() / 2]).unwrap();
        assert!(load_metadata_snapshot(&dir).is_none(), "a torn snapshot is ignored");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Reopen folds the snapshot into the image and only replays raft.log past
    /// the snapshot point. Here the snapshot covers every committed entry, so
    /// reopen applies nothing and still produces the full image.
    #[test]
    fn reopen_uses_snapshot_to_skip_replay() {
        let dir = scratch("snapshot-reopen");
        std::fs::create_dir_all(&dir).unwrap();
        let mut image = MetadataImage::default();
        let raft_log: Vec<RaftEntry> = vec![
            RaftEntry { term: 1, data: MetadataRecord::RegisterBroker { id: 1, host: "h".into(), port: 9, rack: None }.encode() },
            RaftEntry { term: 1, data: MetadataRecord::CreateTopic { name: "t".into(), id: Uuid::from_u128(3), internal: false, partitions: vec![PartitionSpec { partition: 0, leader: 1, leader_epoch: 0, replicas: vec![1], isr: vec![1] }], configs: Vec::new() }.encode() },
            RaftEntry { term: 1, data: Vec::new() },
        ];
        for entry in &raft_log {
            if entry.data.is_empty() {
                continue;
            }
            if let Ok(record) = MetadataRecord::decode(&entry.data) {
                image.apply(&record);
            }
        }
        write_raft_log(&dir, &raft_log).unwrap();
        write_hard(&dir, &HardState { term: 1, voted_for: Some(1), commit_index: 2 }).unwrap();
        write_metadata_snapshot(&dir, 2, 1, &image).unwrap();

        let node = open_node(&dir);
        assert_eq!(node.snapshot_at, 2, "reopen loaded the snapshot instead of replaying");
        // The topic folded into the snapshot must be present in the reopened
        // image without being replayed from raft.log (apply_from skipped it).
        let topic = node
            .image
            .names
            .get("t")
            .and_then(|id| node.image.topics.get(id))
            .expect("snapshot topic survived reopen");
        assert_eq!(topic.partitions[&0].leader, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The group coordinator is the leader of `__consumer_offsets` partition 0,
    /// so a leader promotion moves coordinator duty with it — the same rule
    /// Kafka uses. Ownership must follow the metadata image, not a static hash.
    #[test]
    fn coordinator_ownership_follows_the_offsets_partition_leader() {
        let dir = scratch("coord-own");
        let mut node = open_node(&dir);
        node.image.apply(&MetadataRecord::CreateTopic {
            name: CONSUMER_OFFSETS_TOPIC.into(),
            id: Uuid::from_u128(11),
            internal: true,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 2,
                leader_epoch: 0,
                replicas: vec![1, 2, 3],
                isr: vec![1, 2, 3],
            }],
            configs: Vec::new(),
        });
        assert_eq!(node.coordinator_for("any-group"), 2, "the offsets leader owns every group");
        node.image.apply(&MetadataRecord::UpdatePartition {
            topic: CONSUMER_OFFSETS_TOPIC.into(),
            partition: 0,
            leader: 3,
            leader_epoch: 1,
            isr: vec![2, 3],
        });
        assert_eq!(node.coordinator_for("any-group"), 3, "ownership moves with the leader");
        // With no offsets topic in the image (fresh single node before
        // bootstrap), ownership falls back to self so the group still works.
        node.image.topics.clear();
        node.image.names.clear();
        assert_eq!(node.coordinator_for("any-group"), node.id, "falls back to self before bootstrap");
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `__consumer_offsets` must be replicated (capped at 3 like Kafka's
    /// `offsets.topic.replication.factor`) so a coordinator failover finds a
    /// local copy of the offsets log on the promoted leader.
    #[test]
    fn offsets_replicas_span_the_quorum_but_cap_at_three() {
        assert_eq!(offsets_replicas(&[], 1), vec![1], "single node keeps RF=1");
        assert_eq!(offsets_replicas(&[1, 2, 3], 1), vec![1, 2, 3], "a three-node quorum gets all three");
        assert_eq!(offsets_replicas(&[1, 2, 3, 4, 5], 1), vec![1, 2, 3], "larger clusters cap at three");
        assert_eq!(
            offsets_replicas(&[2, 3, 4, 5], 1),
            vec![1, 2, 3],
            "the proposer is always a replica (it leads the partition)"
        );
    }

    /// With multiple offsets partitions, group ownership hashes by group id:
    /// groups spread over the partition leaders (no single-coordinator
    /// bottleneck), and a group's owner is stable across calls.
    #[test]
    fn coordinator_ownership_spreads_groups_across_offset_partitions() {
        let dir = scratch("coord-spread");
        let mut node = open_node(&dir);
        let partitions: Vec<PartitionSpec> = (0..8)
            .map(|partition| PartitionSpec {
                partition,
                leader: 1 + (partition % 3),
                leader_epoch: 0,
                replicas: vec![1 + (partition % 3)],
                isr: vec![1 + (partition % 3)],
            })
            .collect();
        node.image.apply(&MetadataRecord::CreateTopic {
            name: CONSUMER_OFFSETS_TOPIC.into(),
            id: Uuid::from_u128(31),
            internal: true,
            partitions,
            configs: Vec::new(),
        });
        let owners: std::collections::BTreeSet<i32> =
            (0..24).map(|index| node.coordinator_for(&format!("g{index}"))).collect();
        assert!(
            owners.len() >= 2,
            "groups spread across partition leaders, got {owners:?}"
        );
        assert_eq!(
            node.coordinator_for("stable"),
            node.coordinator_for("stable"),
            "a group's owner is stable"
        );
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Bootstrap creates the configured number of offsets partitions so group
    /// duty can spread; on a single node every partition is local.
    #[test]
    fn bootstrap_creates_the_configured_number_of_offset_partitions() {
        let dir = scratch("offsets-parts");
        let mut node = open_node(&dir);
        node.ensure_bootstrap();
        let topic = node
            .image
            .topic_by_name(CONSUMER_OFFSETS_TOPIC)
            .expect("offsets topic bootstrapped");
        assert_eq!(topic.partitions.len(), 8, "default offsets partition count");
        assert!(
            topic.partitions.values().all(|spec| spec.replicas == vec![node.id]),
            "single node: every partition is local"
        );
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A gzip batch flows through produce untouched (the broker stores the
    /// bytes as received) and reads back through the decompressing decoder.
    #[test]
    fn gzip_batches_flow_through_produce_and_fetch() {
        let dir = scratch("gzip-flow");
        let mut node = open_node(&dir);
        node.propose(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(61),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1],
                isr: vec![1],
            }],
            configs: Vec::new(),
        })
        .unwrap();
        let mut batch = RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(vec![0xCD; 3_000]),
            headers: Vec::new(),
        }]);
        batch.attributes = 1; // gzip
        let raw = encode_batch(&batch).unwrap();
        assert_eq!(produce_raw(&mut node, None, "orders", 0, raw), NONE);
        let log = node.logs.get("orders", 0).unwrap();
        let data = log
            .with_log(|log| log.read(0, 1 << 20, log.high_watermark()))
            .unwrap()
            .records;
        let decoded = decode_batches(&data).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].compression(), 1, "stored bytes stay compressed");
        assert_eq!(
            decoded[0].records[0].value.as_deref(),
            Some(vec![0xCD; 3_000].as_slice()),
            "fetch decodes through gzip"
        );
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Transaction state changes are logged to the group's offsets partition,
    /// so a promoted coordinator replays them and continues an in-flight
    /// transaction (producer id, epoch, enrolled partitions) instead of
    /// leaving it dangling until timeout.
    #[test]
    fn txn_state_replays_from_the_offsets_log() {
        let dir = scratch("txn-replay");
        let mut node = open_node(&dir);
        node.image.apply(&MetadataRecord::CreateTopic {
            name: CONSUMER_OFFSETS_TOPIC.into(),
            id: Uuid::from_u128(71),
            internal: true,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2],
                isr: vec![1, 2],
            }],
            configs: Vec::new(),
        });
        let response = node.init_producer(&InitProducerIdRequest {
            transactional_id: Some("t1".into()),
            transaction_timeout_ms: 10_000,
        });
        // Pull the assigned producer id out of the response to assert against.
        let decoded = decode_init_producer_id_response(&response).expect("init response decodes");
        assert_eq!(decoded.error_code, NONE);
        node.add_partitions(&AddPartitionsToTxnRequest {
            transactional_id: "t1".into(),
            producer_id: decoded.producer_id,
            producer_epoch: decoded.producer_epoch,
            topics: vec![xkafka_protocol::TxnTopic {
                name: "orders".into(),
                partitions: vec![0],
            }],
        });
        // A promoted coordinator starts empty and replays the same log.
        let mut groups = GroupCoordinator::new(2, 40);
        let mut txns = TxnCoordinator::new(2);
        replay_offsets(&mut node.logs, &mut groups, &mut txns, 1);
        let snapshot = txns.snapshot();
        let recovered = snapshot
            .iter()
            .find(|txn| txn.transactional_id == "t1")
            .expect("txn state recovered from the log");
        assert_eq!(recovered.phase, TxnPhase::Ongoing);
        assert_eq!(recovered.partitions, vec![("orders".to_string(), 0)]);
        assert!(
            txns.next_producer_id() > recovered.producer_id,
            "producer id assignment resumes past the recovered ids"
        );
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A commit ack waits until the offsets partition's ISR replicas have
    /// fetched the record, so a coordinator failover can never lose an
    /// acknowledged commit. The ack is released by the node tick once the
    /// followers catch up (or after a bounded timeout, so a stalled replica
    /// degrades to today's fire-and-forget instead of hanging the group).
    #[test]
    fn offset_commit_ack_waits_for_isr_replication() {
        let dir = scratch("commit-wait");
        let mut node = open_node(&dir);
        node.image.apply(&MetadataRecord::CreateTopic {
            name: CONSUMER_OFFSETS_TOPIC.into(),
            id: Uuid::from_u128(51),
            internal: true,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2],
                isr: vec![1, 2],
            }],
            configs: Vec::new(),
        });
        let req = OffsetCommitRequest {
            group_id: "waiters".into(),
            generation_id: -1,
            member_id: String::new(),
            group_instance_id: None,
            topics: vec![xkafka_protocol::OffsetCommitTopic {
                name: "orders".into(),
                partitions: vec![xkafka_protocol::OffsetCommitPartition {
                    partition_index: 0,
                    committed_offset: 5,
                    committed_leader_epoch: -1,
                    metadata: None,
                }],
            }],
        };
        let mut waiter = match node.offset_commit(&req, 900) {
            Action::Later(rx) => rx,
            Action::Respond(_) => panic!("commit must wait for ISR replication"),
            _ => panic!("unexpected action"),
        };
        // Follower 2 has not fetched yet: the tick must hold the ack.
        node.tick(1_000);
        assert!(waiter.try_recv().is_err(), "ack held while the ISR replica lags");
        // The committed offset is visible in memory even before the ack.
        assert_eq!(
            node.groups.fetch_offset("waiters", "orders", 0).map(|found| found.offset),
            Some(5)
        );
        // The follower fetches past the commit record: the next tick releases it.
        node.logs
            .get(CONSUMER_OFFSETS_TOPIC, 0)
            .unwrap()
            .note_follower(2, 1, 1_100);
        node.tick(1_200);
        let body = waiter.try_recv().expect("ack released once the ISR replica fetched");
        assert!(!body.is_empty());
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The deadline path of a stalled commit ack must answer
    /// REQUEST_TIMED_OUT — never a fabricated success: an acknowledged
    /// commit must survive a coordinator failover, and one whose record
    /// may still live only on this broker does not. The client retries,
    /// which is idempotent, and the retry acks clean once replication
    /// resumes.
    #[test]
    fn offset_commit_timeout_answers_retriable_error() {
        let dir = scratch("commit-timeout");
        let mut node = open_node(&dir);
        node.image.apply(&MetadataRecord::CreateTopic {
            name: CONSUMER_OFFSETS_TOPIC.into(),
            id: Uuid::from_u128(52),
            internal: true,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2],
                isr: vec![1, 2],
            }],
            configs: Vec::new(),
        });
        let req = OffsetCommitRequest {
            group_id: "stalled".into(),
            generation_id: -1,
            member_id: String::new(),
            group_instance_id: None,
            topics: vec![xkafka_protocol::OffsetCommitTopic {
                name: "orders".into(),
                partitions: vec![xkafka_protocol::OffsetCommitPartition {
                    partition_index: 0,
                    committed_offset: 7,
                    committed_leader_epoch: -1,
                    metadata: None,
                }],
            }],
        };
        let mut waiter = match node.offset_commit(&req, 900) {
            Action::Later(rx) => rx,
            _ => panic!("commit must wait for ISR replication"),
        };
        node.tick(1_000);
        assert!(waiter.try_recv().is_err(), "ack held while the ISR replica lags");
        // Past the deadline with the follower still stalled: the released
        // ack reports REQUEST_TIMED_OUT, not success.
        node.tick(6_100);
        let body = waiter.try_recv().expect("deadline releases the ack");
        let resp = xkafka_protocol::decode_offset_commit_response(&body).unwrap();
        assert_eq!(resp.topics[0].partitions[0].error_code, REQUEST_TIMED_OUT);
        // The client retries once replication resumed: clean immediate ack.
        node.logs
            .get(CONSUMER_OFFSETS_TOPIC, 0)
            .unwrap()
            .note_follower(2, 10_000, 6_150);
        match node.offset_commit(&req, 6_200) {
            Action::Respond(_) => {}
            _ => panic!("retry after replication resumed must ack immediately"),
        }
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Offset commits are bucketed per group: each group's records land on its
    /// own offsets partition so the owning coordinator replays them locally.
    #[test]
    fn offset_commits_land_on_their_groups_offset_partition() {
        let dir = scratch("offsets-bucket");
        let mut node = open_node(&dir);
        let partitions: Vec<PartitionSpec> = (0..2)
            .map(|partition| PartitionSpec {
                partition,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1],
                isr: vec![1],
            })
            .collect();
        node.image.apply(&MetadataRecord::CreateTopic {
            name: CONSUMER_OFFSETS_TOPIC.into(),
            id: Uuid::from_u128(41),
            internal: true,
            partitions,
            configs: Vec::new(),
        });
        let groups: Vec<String> = (0..16).map(|index| format!("bucket{index}")).collect();
        // Pick two groups that hash to different partitions.
        let first = groups
            .iter()
            .find(|group| node.offsets_partition(group) != node.offsets_partition(&groups[0]))
            .expect("two groups on different partitions")
            .clone();
        let second = groups[0].clone();
        assert_ne!(node.offsets_partition(&first), node.offsets_partition(&second));
        let offsets = [
            PendingOffset { group: first.clone(), topic: "t".into(), partition: 0, offset: 1, epoch: -1, metadata: String::new() },
            PendingOffset { group: second.clone(), topic: "t".into(), partition: 0, offset: 2, epoch: -1, metadata: String::new() },
        ];
        node.append_offsets(&offsets).expect("append");
        let p_first = node.offsets_partition(&first);
        let leo = |node: &mut Node, partition: i32| {
            node.logs
                .get(CONSUMER_OFFSETS_TOPIC, partition)
                .map(|log| log.leo())
                .unwrap_or(0)
        };
        let p_second = node.offsets_partition(&second);
        assert_eq!(leo(&mut node, p_first), 1, "the group's partition received its commit");
        assert_eq!(leo(&mut node, p_second), 1, "the other partition received the other commit");
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }


    #[test]
    fn reassign_swaps_replicas_and_drops_the_departed_local_copy() {
        let dir = scratch("reassign-node");
        let mut node = open_node(&dir);
        node.propose(&MetadataRecord::RegisterBroker {
            id: 2,
            host: "127.0.0.1".into(),
            port: 9092,
            rack: None,
        })
        .unwrap();
        create_topic(&mut node, "orders", 1);
        produce_acks(&mut node, "orders", 0, 1, encode_batch(&RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(b"seed".to_vec()),
            headers: Vec::new(),
        }])).unwrap());

        // Step one: add broker 2. The controller accepts, the newcomer is not
        // yet in-sync, broker 1 keeps the leadership.
        let body = node.reassign_partitions(&AlterReassignPartitionsRequest {
            timeout_ms: 1_000,
            topics: vec![AlterReassignTopic {
                name: "orders".into(),
                partitions: vec![AlterReassignPartition { index: 0, replicas: vec![1, 2] }],
            }],
        });
        let decoded = decode_alter_reassign_partitions_response(0, &body).unwrap();
        assert_eq!(decoded.results[0].error_code, NONE);
        let spec = &node.image.topic_by_name("orders").unwrap().partitions[&0];
        assert_eq!(spec.replicas, vec![1, 2]);
        assert_eq!(spec.leader, 1);
        assert_eq!(spec.isr, vec![1]);

        // Broker 2 catches up (the ISR report path would do this).
        node.propose(&MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 1,
            leader_epoch: 0,
            isr: vec![1, 2],
        })
        .unwrap();

        // Step two: broker 1 is decommissioned. Broker 2, now in-sync, takes
        // over with a bumped epoch, and broker 1's local copy is gone.
        let body = node.reassign_partitions(&AlterReassignPartitionsRequest {
            timeout_ms: 1_000,
            topics: vec![AlterReassignTopic {
                name: "orders".into(),
                partitions: vec![AlterReassignPartition { index: 0, replicas: vec![2] }],
            }],
        });
        let decoded = decode_alter_reassign_partitions_response(0, &body).unwrap();
        assert_eq!(decoded.results[0].error_code, NONE);
        let spec = &node.image.topic_by_name("orders").unwrap().partitions[&0];
        assert_eq!(spec.replicas, vec![2]);
        assert_eq!(spec.leader, 2);
        assert_eq!(spec.leader_epoch, 1);
        assert!(
            node.logs.get("orders", 0).is_none(),
            "the departed replica's local log must be removed"
        );
        assert!(
            !dir.join("data").join("orders-0").exists() && !dir.join("orders-0").exists(),
            "the departed replica's partition directory must be removed"
        );
    }

    #[test]
    fn reassign_refuses_cold_promotion_and_unknown_targets() {
        let dir = scratch("reassign-refuse");
        let mut node = open_node(&dir);
        create_topic(&mut node, "orders", 1);

        // [1] -> [2] in one step hands leadership to an empty log.
        let body = node.reassign_partitions(&AlterReassignPartitionsRequest {
            timeout_ms: 1_000,
            topics: vec![AlterReassignTopic {
                name: "orders".into(),
                partitions: vec![AlterReassignPartition { index: 0, replicas: vec![2] }],
            }],
        });
        let decoded = decode_alter_reassign_partitions_response(0, &body).unwrap();
        assert_eq!(decoded.results[0].error_code, INVALID_REPLICA_ASSIGNMENT);
        assert_eq!(node.image.topic_by_name("orders").unwrap().partitions[&0].replicas, vec![1]);

        // Unknown topic.
        let body = node.reassign_partitions(&AlterReassignPartitionsRequest {
            timeout_ms: 1_000,
            topics: vec![AlterReassignTopic {
                name: "ghost".into(),
                partitions: vec![AlterReassignPartition { index: 0, replicas: vec![1] }],
            }],
        });
        let decoded = decode_alter_reassign_partitions_response(0, &body).unwrap();
        assert_eq!(decoded.results[0].error_code, UNKNOWN_TOPIC_OR_PARTITION);

        // Empty and duplicate replica lists are malformed.
        for replicas in [Vec::new(), vec![1, 1]] {
            let body = node.reassign_partitions(&AlterReassignPartitionsRequest {
                timeout_ms: 1_000,
                topics: vec![AlterReassignTopic {
                    name: "orders".into(),
                    partitions: vec![AlterReassignPartition { index: 0, replicas }],
                }],
            });
            let decoded = decode_alter_reassign_partitions_response(0, &body).unwrap();
            assert_eq!(decoded.results[0].error_code, INVALID_REPLICA_ASSIGNMENT);
        }
    }

    fn create_topic(node: &mut Node, name: &str, partitions: i32) {
        let body = respond(node.create_topics(&CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: name.into(),
                num_partitions: partitions,
                replication_factor: 1,
                assignments: Vec::new(),
                configs: Vec::new(),
            }],
            timeout_ms: 1_000,
            validate_only: false,
        }));
        let decoded = decode_create_topics_response(&body).unwrap();
        assert_eq!(decoded.topics[0].error_code, NONE);
    }

    fn create_topic_with(node: &mut Node, name: &str, configs: &[(&str, &str)]) -> i16 {
        let body = respond(node.create_topics(&CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: name.into(),
                num_partitions: 1,
                replication_factor: 1,
                assignments: Vec::new(),
                configs: configs
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), Some((*value).to_string())))
                    .collect(),
            }],
            timeout_ms: 1_000,
            validate_only: false,
        }));
        decode_create_topics_response(&body).unwrap().topics[0].error_code
    }

    fn produce_acks(node: &mut Node, topic: &str, partition: i32, acks: i16, raw: Vec<u8>) -> i16 {
        let body = respond(node.produce(&ProduceRequest {
            transactional_id: None,
            acks,
            timeout_ms: 1_000,
            topics: vec![ProduceTopic {
                name: topic.into(),
                partitions: vec![ProducePartition { index: partition, records: Some(raw) }],
            }],
        }));
        decode_produce_response(&body).unwrap().topics[0].partitions[0].error_code
    }

    fn init_txn(node: &mut Node, id: &str) -> (i64, i16) {
        let body = node.init_producer(&InitProducerIdRequest {
            transactional_id: Some(id.into()),
            transaction_timeout_ms: 1_000,
        });
        let decoded = decode_init_producer_id_response(&body).unwrap();
        assert_eq!(decoded.error_code, NONE);
        (decoded.producer_id, decoded.producer_epoch)
    }

    fn txn_batch(value: &[u8], producer_id: i64, epoch: i16, sequence: i32) -> Vec<u8> {
        let mut batch = RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(value.to_vec()),
            headers: Vec::new(),
        }]);
        batch.producer_id = producer_id;
        batch.producer_epoch = epoch;
        batch.base_sequence = sequence;
        batch.attributes = 0x10;
        encode_batch(&batch).unwrap()
    }

    #[test]
    fn describe_cluster_reports_the_controller_and_brokers() {
        let dir = scratch("describe-cluster");
        let mut node = Node::open(&crate::BrokerConfig::new(1, &dir), 1).unwrap();
        let body = node.describe_cluster(0);
        let resp = decode_describe_cluster_response(0, &body).unwrap();
        assert_eq!(resp.error_code, NONE);
        assert_eq!(resp.controller_id, 1, "single-node cluster leads itself");
        assert_eq!(resp.brokers.len(), 1);
        assert_eq!(resp.brokers[0].broker_id, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_records_drops_the_prefix_via_the_api() {
        let dir = scratch("delete-records-api");
        let mut cfg = crate::BrokerConfig::new(1, &dir);
        cfg.segment_max_bytes = 60;
        let mut node = Node::open(&cfg, 1).unwrap();
        create_topic(&mut node, "orders", 1);
        for value in [b"v0", b"v1", b"v2", b"v3"] {
            let batch = encode_batch(&RecordBatch::new(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: None,
                value: Some(value.to_vec()),
                headers: Vec::new(),
            }]))
            .unwrap();
            assert_eq!(produce_raw(&mut node, None, "orders", 0, batch), NONE);
        }
        node.refresh_hw("orders", 0).ok();
        node.tick(0);

        let request = |offset: i64| DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "orders".into(),
                partitions: vec![DeleteRecordsPartition { partition: 0, offset }],
            }],
            timeout_ms: 1000,
        };

        // Past the high watermark: refused per partition.
        let body = node.delete_records(&request(99));
        let resp = decode_delete_records_response(0, &body).unwrap();
        assert_eq!(resp.topics[0].partitions[0].error_code, OFFSET_OUT_OF_RANGE);
        assert_eq!(resp.topics[0].partitions[0].low_watermark, -1);

        // Up to offset 2: the two sealed head segments go, low watermark 2.
        let body = node.delete_records(&request(2));
        let resp = decode_delete_records_response(0, &body).unwrap();
        assert_eq!(resp.topics[0].partitions[0].error_code, NONE);
        assert_eq!(resp.topics[0].partitions[0].low_watermark, 2);

        // Unknown topic: flagged per topic, other results unaffected.
        let mut mixed = request(0);
        mixed.topics.push(DeleteRecordsTopic {
            name: "nope".into(),
            partitions: vec![DeleteRecordsPartition { partition: 0, offset: 0 }],
        });
        let body = node.delete_records(&mixed);
        let resp = decode_delete_records_response(0, &body).unwrap();
        assert_eq!(resp.topics[0].partitions[0].error_code, NONE, "log start no-op");
        assert_eq!(resp.topics[0].partitions[0].low_watermark, 2);
        assert_eq!(resp.topics[1].partitions[0].error_code, UNKNOWN_TOPIC_OR_PARTITION);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_retention_ms_reaches_the_log_via_the_tick() {
        let dir = scratch("delete-retention");
        let mut cfg = crate::BrokerConfig::new(1, &dir);
        cfg.segment_max_bytes = 60;
        let mut node = Node::open(&cfg, 1).unwrap();
        // Garbage and sub-second values are rejected.
        assert_eq!(create_topic_with(&mut node, "bad", &[("delete.retention.ms", "soon")]), INVALID_CONFIG);
        assert_eq!(create_topic_with(&mut node, "bad", &[("delete.retention.ms", "0")]), INVALID_CONFIG);
        assert_eq!(
            create_topic_with(
                &mut node,
                "state",
                &[("cleanup.policy", "compact"), ("delete.retention.ms", "1000")]
            ),
            NONE
        );

        let keyed = |key: &[u8], value: Option<&[u8]>| {
            encode_batch(&RecordBatch::new(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(key.to_vec()),
                value: value.map(|value| value.to_vec()),
                headers: Vec::new(),
            }]))
            .unwrap()
        };
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"a", Some(b"v1"))), NONE);
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"a", None)), NONE);
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"b", Some(b"b1"))), NONE);
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"x", Some(b"x1"))), NONE);
        node.refresh_hw("state", 0).ok();
        // Round 1 at a small clock: the fresh tombstone survives.
        node.tick(1_000);
        // Round 2 past retention (and the throttle interval): the tombstone
        // and the value it deleted are both gone physically.
        node.tick(2_000_000_000_000_000);
        let keys: Vec<Vec<u8>> = {
            let log = node.logs.get("state", 0).expect("the partition log");
            let raw = log
                .with_log(|log| {
                    log.set_high_watermark(log.leo())?;
                    let read = log.read(log.log_start(), 4096, log.high_watermark())?;
                    Ok(read.records)
                })
                .unwrap_or_default();
            decode_batches(&raw)
                .unwrap_or_default()
                .into_iter()
                .flat_map(|batch| batch.records)
                .map(|record| record.key.unwrap_or_default())
                .collect()
        };
        assert_eq!(keys, vec![b"b".to_vec(), b"x".to_vec()], "a is physically gone after retention");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compact_policy_topic_is_compacted_by_the_tick() {
        let dir = scratch("compact-policy");
        let mut cfg = crate::BrokerConfig::new(1, &dir);
        cfg.segment_max_bytes = 60;
        let mut node = Node::open(&cfg, 1).unwrap();
        // The policy value is validated: garbage is rejected outright.
        assert_eq!(create_topic_with(&mut node, "bad", &[("cleanup.policy", "both")]), INVALID_CONFIG);
        assert_eq!(create_topic_with(&mut node, "state", &[("cleanup.policy", "compact")]), NONE);

        let keyed = |key: &[u8], value: &[u8]| {
            encode_batch(&RecordBatch::new(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(key.to_vec()),
                value: Some(value.to_vec()),
                headers: Vec::new(),
            }]))
            .unwrap()
        };
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"a", b"v1")), NONE);
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"b", b"w1")), NONE);
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"a", b"v2")), NONE);
        assert_eq!(produce_raw(&mut node, None, "state", 0, keyed(b"c", b"x1")), NONE);
        node.refresh_hw("state", 0).ok();
        node.tick(0);
        // The first tick compacted; a second tick at the same instant is a
        // throttled no-op, which must not disturb the log.
        node.tick(0);

        let sorted: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut pairs = Vec::new();
            if let Some(log) = node.logs.get("state", 0) {
                let _ = log.with_log(|log| {
                    let read = log.read(log.log_start(), 4096, log.high_watermark())?;
                    for batch in decode_batches(&read.records).unwrap_or_default() {
                        for record in batch.records {
                            pairs.push((
                                record.key.clone().unwrap_or_default(),
                                record.value.clone().unwrap_or_default(),
                            ));
                        }
                    }
                    Ok(())
                });
            }
            pairs.sort();
            pairs
        };
        assert_eq!(
            sorted,
            vec![
                (b"a".to_vec(), b"v2".to_vec()),
                (b"b".to_vec(), b"w1".to_vec()),
                (b"c".to_vec(), b"x1".to_vec()),
            ],
            "each key survives with its latest value only"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn size_retention_sweeps_via_the_tick_from_the_topic_config() {
        let dir = scratch("size-retention-tick");
        let mut cfg = crate::BrokerConfig::new(1, &dir);
        cfg.segment_max_bytes = 90;
        let mut node = Node::open(&cfg, 1).unwrap();
        assert_eq!(create_topic_with(&mut node, "orders", &[("retention.bytes", "1")]), NONE);
        // The config rejection path: a zero cap is invalid.
        assert_eq!(create_topic_with(&mut node, "bad", &[("retention.bytes", "0")]), INVALID_CONFIG);

        // Fill the partition so several segments seal, advance the HW past
        // them, and let one tick sweep: with a 1-byte cap every sealed
        // segment under the HW goes.
        for index in 0..5u8 {
            assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(&[index; 40])), NONE);
        }
        node.refresh_hw("orders", 0).ok();
        node.tick(0);
        let start = node.logs.get("orders", 0).map(|log| log.log_start()).expect("the partition log");
        assert!(start > 0, "the tick swept the sealed prefix down to the cap: start={start}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn transactional_produce_retry_returns_the_original_offset() {
        let dir = scratch("txn-retry-dedupe");
        let mut node = open_node(&dir);
        create_topic(&mut node, "orders", 1);
        let response = node.init_producer(&InitProducerIdRequest {
            transactional_id: Some("t".into()),
            transaction_timeout_ms: 10_000,
        });
        let decoded = decode_init_producer_id_response(&response).unwrap();
        assert_eq!(decoded.error_code, NONE);
        node.add_partitions(&AddPartitionsToTxnRequest {
            transactional_id: "t".into(),
            producer_id: decoded.producer_id,
            producer_epoch: decoded.producer_epoch,
            topics: vec![xkafka_protocol::TxnTopic { name: "orders".into(), partitions: vec![0] }],
        });
        let batch = txn_batch(b"pay", decoded.producer_id, decoded.producer_epoch, 0);
        let (first_code, first_offset) =
            produce_raw_with_offset(&mut node, Some("t"), "orders", 0, batch.clone());
        assert_eq!(first_code, NONE);
        let leo = node.logs.get("orders", 0).map(|log| log.leo()).unwrap_or(-1);
        // The ack was lost in flight; the producer retries the identical batch.
        // The broker must recognize the duplicate and hand back the original
        // offset instead of rejecting with INVALID_REQUEST.
        let (retry_code, retry_offset) =
            produce_raw_with_offset(&mut node, Some("t"), "orders", 0, batch);
        assert_eq!(retry_code, NONE, "an identical retry is a duplicate, not an error");
        assert_eq!(retry_offset, first_offset, "the duplicate maps back to the original offset");
        assert_eq!(
            node.logs.get("orders", 0).map(|log| log.leo()).unwrap_or(-1),
            leo,
            "the retry appended nothing"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn idempotent_sequence_survives_broker_restart() {
        let dir = scratch("seq-restart");
        let mut node = open_node(&dir);
        create_topic(&mut node, "orders", 1);
        // An idempotent producer at pid=5 epoch=0 writes seq 0 and 1.
        assert_eq!(produce_raw(&mut node, None, "orders", 0, txn_batch(b"one", 5, 0, 0)), NONE);
        assert_eq!(produce_raw(&mut node, None, "orders", 0, txn_batch(b"two", 5, 0, 1)), NONE);
        drop(node);
        // Restart wipes the in-memory sequence map; the expected sequence for
        // seq=2 must come back from the producer state rebuilt off the log.
        let mut node = open_node(&dir);
        assert_eq!(
            produce_raw(&mut node, None, "orders", 0, txn_batch(b"three", 5, 0, 2)),
            NONE,
            "the expected sequence is rebuilt from the retained log"
        );
        // A stale sequence is still rejected after the restart — the plan
        // recognizes it as a sequence clash (same seq, different CRC) and
        // answers with the precise code instead of a blanket INVALID_REQUEST.
        assert_eq!(
            produce_raw(&mut node, None, "orders", 0, txn_batch(b"stale", 5, 0, 0)),
            xkafka_protocol::OUT_OF_ORDER_SEQUENCE_NUMBER
        );
    }

    fn plain_batch(value: &[u8]) -> Vec<u8> {
        encode_batch(&RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(value.to_vec()),
            headers: Vec::new(),
        }]))
        .unwrap()
    }

    fn produce_raw(node: &mut Node, txn: Option<&str>, topic: &str, partition: i32, raw: Vec<u8>) -> i16 {
        let body = respond(node.produce(&ProduceRequest {
            transactional_id: txn.map(str::to_string),
            acks: 1,
            timeout_ms: 1_000,
            topics: vec![ProduceTopic {
                name: topic.into(),
                partitions: vec![ProducePartition { index: partition, records: Some(raw) }],
            }],
        }));
        let decoded = decode_produce_response(&body).unwrap();
        decoded.topics[0].partitions[0].error_code
    }

    fn produce_raw_with_offset(
        node: &mut Node,
        txn: Option<&str>,
        topic: &str,
        partition: i32,
        raw: Vec<u8>,
    ) -> (i16, i64) {
        let body = respond(node.produce(&ProduceRequest {
            transactional_id: txn.map(str::to_string),
            acks: 1,
            timeout_ms: 1_000,
            topics: vec![ProduceTopic {
                name: topic.into(),
                partitions: vec![ProducePartition { index: partition, records: Some(raw) }],
            }],
        }));
        let decoded = decode_produce_response(&body).unwrap();
        let part = &decoded.topics[0].partitions[0];
        (part.error_code, part.base_offset)
    }

    fn end_code(node: &mut Node, id: &str, producer_id: i64, epoch: i16, commit: bool) -> i16 {
        let body = respond(node.end_txn(&EndTxnRequest {
            transactional_id: id.into(),
            producer_id,
            producer_epoch: epoch,
            committed: commit,
        }));
        decode_simple_error(&body).unwrap().error_code
    }

    fn stage_offset(node: &mut Node, id: &str, producer_id: i64, epoch: i16, offset: i64) {
        let body = node.txn_offset_commit(&TxnOffsetCommitRequest {
            transactional_id: id.into(),
            group_id: "g".into(),
            producer_id,
            producer_epoch: epoch,
            generation_id: -1,
            member_id: String::new(),
            group_instance_id: None,
            topics: vec![OffsetCommitTopic {
                name: "orders".into(),
                partitions: vec![OffsetCommitPartition {
                    partition_index: 0,
                    committed_offset: offset,
                    committed_leader_epoch: -1,
                    metadata: None,
                }],
            }],
        });
        let decoded = decode_txn_offset_commit_response(&body).unwrap();
        assert_eq!(decoded.topics[0].partitions[0].error_code, NONE);
    }

    fn log_batches(node: &mut Node, topic: &str, partition: i32) -> Vec<RecordBatch> {
        let log = node.logs.get(topic, partition).unwrap();
        let raw = read_span(log, log.log_start(), log.leo()).unwrap();
        decode_batches(&raw).unwrap()
    }

    fn control_count(batches: &[RecordBatch], kind: bool) -> usize {
        batches.iter().filter(|batch| batch.control_kind() == Some(kind)).count()
    }

    fn fetch_values(node: &mut Node, topic: &str, partition: i32, isolation: i8) -> Vec<Vec<u8>> {
        let (body, _) = node.fetch(&FetchRequest {
            replica_id: -1,
            max_wait_ms: 0,
            min_bytes: 0,
            max_bytes: 1_048_576,
            isolation_level: isolation,
            session_id: 0,
            session_epoch: -1,
            topics: vec![FetchTopic {
                name: topic.into(),
                partitions: vec![FetchPartition {
                    partition,
                    current_leader_epoch: -1,
                    fetch_offset: 0,
                    last_fetched_epoch: -1,
                    log_start_offset: 0,
                    partition_max_bytes: 1_048_576,
                }],
            }],
            rack_id: String::new(),
        });
        let decoded = decode_fetch_response(&body).unwrap();
        let raw = decoded.topics[0].partitions[0].records.clone().unwrap_or_default();
        if raw.is_empty() {
            return Vec::new();
        }
        decode_batches(&raw)
            .unwrap()
            .into_iter()
            .filter_map(|batch| batch.records.into_iter().next().and_then(|record| record.value))
            .collect()
    }

    fn produce_both(node: &mut Node, producer_id: i64, epoch: i16) {
        assert_eq!(produce_raw(node, Some("t"), "orders", 0, txn_batch(b"p0", producer_id, epoch, 0)), NONE);
        assert_eq!(produce_raw(node, Some("t"), "orders", 1, txn_batch(b"p1", producer_id, epoch, 0)), NONE);
    }

    #[test]
    fn multi_partition_commit_and_abort() {
        let dir = scratch("txn-markers");
        let mut node = open_node(&dir);
        create_topic(&mut node, "orders", 2);
        let (producer_id, epoch) = init_txn(&mut node, "t");
        produce_both(&mut node, producer_id, epoch);
        stage_offset(&mut node, "t", producer_id, epoch, 4);
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), NONE);
        for partition in [0, 1] {
            assert_eq!(control_count(&log_batches(&mut node, "orders", partition), true), 1);
        }
        assert_eq!(node.groups.fetch_offset("g", "orders", 0).map(|found| found.offset), Some(4));
        assert_eq!(fetch_values(&mut node, "orders", 0, ISOLATION_READ_COMMITTED), vec![b"p0".to_vec()]);
        assert_eq!(fetch_values(&mut node, "orders", 1, ISOLATION_READ_COMMITTED), vec![b"p1".to_vec()]);

        let (producer_id, epoch) = init_txn(&mut node, "t");
        assert_eq!(epoch, 1);
        assert_eq!(produce_raw(&mut node, Some("t"), "orders", 0, txn_batch(b"a0", producer_id, epoch, 0)), NONE);
        assert_eq!(produce_raw(&mut node, Some("t"), "orders", 1, txn_batch(b"a1", producer_id, epoch, 0)), NONE);
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, false), NONE);
        for partition in [0, 1] {
            assert_eq!(control_count(&log_batches(&mut node, "orders", partition), false), 1);
        }
        assert_eq!(fetch_values(&mut node, "orders", 0, ISOLATION_READ_COMMITTED), vec![b"p0".to_vec()]);
        assert_eq!(fetch_values(&mut node, "orders", 1, ISOLATION_READ_COMMITTED), vec![b"p1".to_vec()]);
        assert!(fetch_values(&mut node, "orders", 0, 0).iter().any(|value| value == b"a0"));
        assert!(fetch_values(&mut node, "orders", 1, 0).iter().any(|value| value == b"a1"));
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn marker_and_offset_failures_stay_ongoing() {
        let dir = scratch("txn-retry");
        let mut node = open_node(&dir);
        create_topic(&mut node, "orders", 2);
        let (producer_id, epoch) = init_txn(&mut node, "t");
        produce_both(&mut node, producer_id, epoch);
        stage_offset(&mut node, "t", producer_id, epoch, 7);
        node.fail_marker_partition = Some(("orders".into(), 1));
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), INVALID_REQUEST);
        assert!(node.groups.fetch_offset("g", "orders", 0).is_none());
        let plan = node.txns.end("t", producer_id, epoch, true).unwrap();
        assert_eq!(plan.offsets[0].offset, 7);
        assert_eq!(plan.partitions, vec![("orders".into(), 0), ("orders".into(), 1)]);
        assert_eq!(control_count(&log_batches(&mut node, "orders", 0), true), 1);
        assert_eq!(control_count(&log_batches(&mut node, "orders", 1), true), 0);
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), NONE);
        assert_eq!(control_count(&log_batches(&mut node, "orders", 0), true), 1);
        assert_eq!(control_count(&log_batches(&mut node, "orders", 1), true), 1);
        assert_eq!(node.groups.fetch_offset("g", "orders", 0).map(|found| found.offset), Some(7));

        let (producer_id, epoch) = init_txn(&mut node, "t");
        assert_eq!(produce_raw(&mut node, Some("t"), "orders", 0, txn_batch(b"again", producer_id, epoch, 0)), NONE);
        stage_offset(&mut node, "t", producer_id, epoch, 8);
        node.fail_offset_append = true;
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), INVALID_REQUEST);
        assert_eq!(control_count(&log_batches(&mut node, "orders", 0), true), 2);
        assert!(node.groups.fetch_offset("g", "orders", 0).map(|found| found.offset) != Some(8));
        assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(b"other")), NONE);
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), NONE);
        assert_eq!(control_count(&log_batches(&mut node, "orders", 0), true), 2);
        assert_eq!(node.groups.fetch_offset("g", "orders", 0).map(|found| found.offset), Some(8));

        assert_eq!(produce_raw(&mut node, Some("t"), "orders", 0, txn_batch(b"next", producer_id, epoch, 1)), NONE);
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), NONE);
        assert_eq!(control_count(&log_batches(&mut node, "orders", 0), true), 3);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn commit_decision_survives_restart_and_resumes_markers() {
        let dir = scratch("txn-durable-decision");
        let (producer_id, epoch) = {
            let mut node = open_node(&dir);
            create_topic(&mut node, "orders", 2);
            let (producer_id, epoch) = init_txn(&mut node, "t");
            produce_both(&mut node, producer_id, epoch);
            stage_offset(&mut node, "t", producer_id, epoch, 9);
            node.fail_marker_partition = Some(("orders".into(), 1));
            assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), INVALID_REQUEST);
            assert_eq!(control_count(&log_batches(&mut node, "orders", 0), true), 1);
            assert_eq!(control_count(&log_batches(&mut node, "orders", 1), true), 0);
            (producer_id, epoch)
        };
        // The decision reached disk before the marker failure, so a restart finds it.
        let mut node = open_node(&dir);
        let pending = node.txns.pending();
        assert_eq!(pending.len(), 1, "restart must find the durable decision");
        assert!(pending[0].commit);
        assert_eq!(pending[0].offsets[0].offset, 9);
        assert_eq!(
            end_code(&mut node, "t", producer_id, epoch, false),
            xkafka_coordinator::INVALID_TXN_STATE,
            "a durable commit must not become an abort"
        );
        let init = decode_init_producer_id_response(&node.init_producer(&InitProducerIdRequest {
            transactional_id: Some("t".into()),
            transaction_timeout_ms: 1_000,
        }))
        .unwrap();
        assert_eq!(init.error_code, xkafka_coordinator::CONCURRENT_TRANSACTIONS);
        // Recovery appends the missing local marker and the offsets, then completes.
        assert!(node.pending_end_jobs().is_empty());
        assert_eq!(control_count(&log_batches(&mut node, "orders", 1), true), 1);
        assert_eq!(node.groups.fetch_offset("g", "orders", 0).map(|found| found.offset), Some(9));
        assert!(node.txns.pending().is_empty());
        assert_eq!(fetch_values(&mut node, "orders", 0, ISOLATION_READ_COMMITTED), vec![b"p0".to_vec()]);
        assert_eq!(fetch_values(&mut node, "orders", 1, ISOLATION_READ_COMMITTED), vec![b"p1".to_vec()]);
        drop(node);

        // A second restart must not duplicate markers or offsets.
        let mut node = open_node(&dir);
        assert!(node.txns.pending().is_empty());
        assert_eq!(control_count(&log_batches(&mut node, "orders", 1), true), 1);
        assert_eq!(node.groups.fetch_offset("g", "orders", 0).map(|found| found.offset), Some(9));
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn acks_all_rejects_when_isr_below_min_insync_replicas() {
        let dir = scratch("min-isr");
        let mut node = open_node(&dir);
        assert_eq!(create_topic_with(&mut node, "orders", &[("min.insync.replicas", "2")]), NONE);
        assert_eq!(produce_acks(&mut node, "orders", 0, -1, plain_batch(b"a")), NOT_ENOUGH_REPLICAS);
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 0, "rejected acks=all write must not append");
        assert_eq!(produce_acks(&mut node, "orders", 0, 1, plain_batch(b"a")), NONE);
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 1);
        // Invalid values are refused and create nothing.
        assert_eq!(create_topic_with(&mut node, "bad", &[("min.insync.replicas", "0")]), INVALID_CONFIG);
        assert_eq!(create_topic_with(&mut node, "worse", &[("min.insync.replicas", "two")]), INVALID_CONFIG);
        assert!(node.image.topic_by_name("bad").is_none());
        assert!(node.image.topic_by_name("worse").is_none());
        // Keys this broker does not act on are accepted and dropped.
        assert_eq!(create_topic_with(&mut node, "other", &[("retention.ms", "1000")]), NONE);
        // retention.ms is acted on (retention sweep), so it is retained now.
        assert_eq!(
            node.image.topic_by_name("other").unwrap().configs.get("retention.ms").map(String::as_str),
            Some("1000")
        );
        drop(node);

        // Without a topic override the broker default applies.
        let mut config = crate::BrokerConfig::new(1, &dir);
        config.min_insync_replicas = 2;
        let mut node = Node::open(&config, 1).unwrap();
        assert_eq!(produce_acks(&mut node, "other", 0, -1, plain_batch(b"b")), NOT_ENOUGH_REPLICAS);
        assert_eq!(produce_acks(&mut node, "other", 0, 1, plain_batch(b"b")), NONE);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The tick sweep honors a topic's `retention.ms`: sealed segments older
    /// than the horizon are deleted, the active segment keeps receiving writes,
    /// and the surviving log reopens with the advanced log start.
    #[test]
    fn retention_sweep_deletes_expired_segments() {
        let dir = scratch("retention-sweep");
        let mut config = crate::BrokerConfig::new(1, &dir);
        config.segment_max_bytes = 1; // one batch per segment
        let mut node = Node::open(&config, 1).unwrap();
        assert_eq!(create_topic_with(&mut node, "logs", &[("retention.ms", "1000")]), NONE);
        for number in 0..4 {
            assert_eq!(
                produce_acks(&mut node, "logs", 0, 1, plain_batch(format!("r{number}").as_bytes())),
                NONE
            );
        }
        let leo = node.logs.get("logs", 0).unwrap().leo();
        assert_eq!(leo, 4);
        // Sealed segments now carry mtimes ~produce time; let them age past the
        // 1 s horizon. The active segment is guarded by the sweep itself.
        std::thread::sleep(Duration::from_millis(1200));
        node.tick(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64);
        node.logs.get("logs", 0).unwrap().with_log(|log| {
            assert!(log.log_start() > 0, "expired sealed segments must be swept");
            assert_eq!(log.leo(), leo);
            Ok(())
        }).unwrap();
        // Writes keep landing in the surviving active segment.
        assert_eq!(produce_acks(&mut node, "logs", 0, 1, plain_batch(b"after")), NONE);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn mapped_persistence_mode_produces_reads_and_restarts() {
        let dir = scratch("mapped-e2e");
        let mut config = crate::BrokerConfig::new(1, &dir);
        config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
        config.msync_interval_ms = 20;
        let mut node = Node::open(&config, 1).unwrap();
        create_topic(&mut node, "mapped", 1);
        for value in ["a", "b", "c"] {
            assert_eq!(produce_raw(&mut node, None, "mapped", 0, plain_batch(value.as_bytes())), NONE);
        }
        let values = fetch_values(&mut node, "mapped", 0, 0);
        assert_eq!(values, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        drop(node);
        // Background msync may not have fired yet; shutdown-time sync covers it.
        let mut config = crate::BrokerConfig::new(1, &dir);
        config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
        let mut node = Node::open(&config, 1).unwrap();
        assert_eq!(fetch_values(&mut node, "mapped", 0, 0).len(), 3, "restart must recover mapped batches");
        assert_eq!(produce_raw(&mut node, None, "mapped", 0, plain_batch(b"d")), NONE);
        drop(node);
        let mut config = crate::BrokerConfig::new(1, &dir);
        config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
        let mut node = Node::open(&config, 1).unwrap();
        let values = fetch_values(&mut node, "mapped", 0, 0);
        assert_eq!(values.last().unwrap(), b"d".to_vec().as_slice(), "append after restart continues at the right offset");
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn low_latency_mode_produces_reads_and_restarts() {
        let dir = scratch("low-latency-e2e");
        let mut config = crate::BrokerConfig::new(1, &dir);
        config.low_latency = true;
        let mut node = Node::open(&config, 1).unwrap();
        create_topic(&mut node, "low", 1);
        for value in ["a", "b"] {
            assert_eq!(produce_raw(&mut node, None, "low", 0, plain_batch(value.as_bytes())), NONE);
        }
        let values = fetch_values(&mut node, "low", 0, 0);
        assert_eq!(values, vec![b"a".to_vec(), b"b".to_vec()]);
        drop(node);
        let mut config = crate::BrokerConfig::new(1, &dir);
        config.low_latency = true;
        let mut node = Node::open(&config, 1).unwrap();
        assert_eq!(fetch_values(&mut node, "low", 0, 0).len(), 2, "restart must recover low-latency batches");
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_topic_removes_image_routes_and_directories() {
        let dir = scratch("admin-delete");
        let mut node = open_node(&dir);
        create_topic(&mut node, "doomed", 1);
        assert_eq!(produce_raw(&mut node, None, "doomed", 0, plain_batch(b"a")), NONE);
        let partition_dir = dir.join("topics").join("doomed-0");
        assert!(partition_dir.exists());

        let body = node.delete_topics(&DeleteTopicsRequest {
            topics: vec!["doomed".into(), "ghost".into(), CONSUMER_OFFSETS_TOPIC.into()],
            timeout_ms: 1_000,
        });
        let results = decode_delete_topics_response(&body).unwrap();
        assert_eq!(results[0].error_code, NONE);
        assert_eq!(results[1].error_code, UNKNOWN_TOPIC_OR_PARTITION);
        assert_eq!(results[2].error_code, INVALID_REQUEST);

        assert!(node.image.topic_by_name("doomed").is_none());
        assert!(!partition_dir.exists(), "partition directories must not survive deletion");
        // A recreated topic of the same name must start from an empty log.
        create_topic(&mut node, "doomed", 1);
        assert_eq!(produce_raw(&mut node, None, "doomed", 0, plain_batch(b"b")), NONE);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn describe_configs_reports_topic_and_broker_entries() {
        let dir = scratch("admin-configs");
        let mut node = open_node(&dir);
        let body = respond(node.create_topics(&CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "orders".into(),
                num_partitions: 1,
                replication_factor: 1,
                assignments: Vec::new(),
                configs: vec![("min.insync.replicas".to_string(), Some("2".to_string()))],
            }],
            timeout_ms: 1_000,
            validate_only: false,
        }));
        assert_eq!(decode_create_topics_response(&body).unwrap().topics[0].error_code, NONE);

        let topic = decode_describe_configs_response(
            &node.describe_configs(&DescribeConfigsResource {
                resource_type: 2,
                resource_name: "orders".into(),
                config_names: Some(vec!["min.insync.replicas".into()]),
            }),
        )
        .unwrap()
        .remove(0);
        assert_eq!(topic.error_code, NONE);
        assert_eq!(topic.entries.len(), 1);
        assert_eq!(topic.entries[0].value.as_deref(), Some("2"));
        assert!(!topic.entries[0].is_default);

        let missing = decode_describe_configs_response(
            &node.describe_configs(&DescribeConfigsResource {
                resource_type: 2,
                resource_name: "ghost".into(),
                config_names: None,
            }),
        )
        .unwrap()
        .remove(0);
        assert_eq!(missing.error_code, UNKNOWN_TOPIC_OR_PARTITION);

        let broker = decode_describe_configs_response(
            &node.describe_configs(&DescribeConfigsResource {
                resource_type: 4,
                resource_name: "1".into(),
                config_names: None,
            }),
        )
        .unwrap()
        .remove(0);
        assert_eq!(broker.error_code, NONE);
        assert!(broker.entries.iter().any(|entry| entry.name == "min.insync.replicas" && entry.is_default));
        assert_eq!(
            decode_describe_configs_response(
                &node.describe_configs(&DescribeConfigsResource {
                    resource_type: 9,
                    resource_name: "x".into(),
                    config_names: None,
                }),
            )
            .unwrap()[0]
                .error_code,
            INVALID_REQUEST
        );
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn list_and_describe_groups_report_coordinator_state() {
        let dir = scratch("admin-groups");
        let mut node = open_node(&dir);
        let outcome = node.groups.join(
            "app",
            "member-1",
            None,
            &[("range".to_string(), vec![1, 2, 3])],
            6_000,
            1_000,
        );
        assert_eq!(outcome.error, NONE);

        let listed = decode_list_groups_response(&node.list_groups()).unwrap();
        assert_eq!(listed, vec![ListGroup { group_id: "app".into(), protocol_type: "consumer".into() }]);

        let described = decode_describe_groups_response(&node.describe_groups(&["app".into()])).unwrap();
        assert_eq!(described.len(), 1);
        assert_eq!(described[0].error_code, NONE);
        assert_eq!(described[0].group_id, "app");
        assert_eq!(described[0].state, "CompletingRebalance");
        assert_eq!(described[0].protocol_type, "consumer");
        assert_eq!(described[0].members.len(), 1);
        assert_eq!(described[0].members[0].member_id, "member-1");
        assert_eq!(described[0].members[0].member_metadata, vec![1, 2, 3]);

        let missing = decode_describe_groups_response(&node.describe_groups(&["ghost".into()])).unwrap();
        assert_eq!(missing[0].error_code, NONE);
        assert_eq!(missing[0].state, "Empty");
        assert!(missing[0].members.is_empty());
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn isr_report_adds_caught_up_replica_back() {
        let dir = scratch("isr-rejoin");
        let mut node = open_node(&dir);
        let record = MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(21),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2],
                isr: vec![1],
            }],
            configs: Vec::new(),
        };
        assert!(node.propose(&record).is_ok());
        assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(b"a")), NONE);
        node.logs.get("orders", 0).unwrap().note_follower(2, 1, 900);

        let reports = node.isr_reports(1_000);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].caught_up, vec![2]);
        assert!(node.isr_reports(1_500).is_empty(), "reports are throttled per partition");
        assert_eq!(node.isr_reports(2_500).len(), 1, "the leader retries until the controller acts");

        assert_eq!(node.on_isr_report(reports.into_iter().next().unwrap()), NONE);
        assert_eq!(node.image.topic_by_name("orders").unwrap().partitions[&0].isr, vec![1, 2]);
        assert!(node.isr_reports(9_999).is_empty(), "no report once the replica is in the ISR");

        let report = |leader: i32, epoch: i32, topic: &str| IsrReport {
            leader_id: leader,
            leader_epoch: epoch,
            topic: topic.into(),
            partition: 0,
            caught_up: vec![2],
            lagging: Vec::new(),
        };
        assert_eq!(node.on_isr_report(report(2, 0, "orders")), NOT_LEADER_OR_FOLLOWER);
        assert_eq!(node.on_isr_report(report(1, 5, "orders")), NOT_LEADER_OR_FOLLOWER);
        assert_eq!(node.on_isr_report(report(1, 0, "missing")), UNKNOWN_TOPIC_OR_PARTITION);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A replica whose process still answers Raft heartbeats but stopped
    /// advancing its replication must leave the ISR, or `acks=all` keeps waiting
    /// for it forever. The leader only reports it after the lag timeout, never
    /// reports a replica that never fetched, and the controller never empties
    /// the set.
    #[test]
    fn lagging_isr_replica_is_reported_and_removed() {
        let dir = scratch("isr-lagging");
        let mut node = open_node(&dir);
        let record = MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(31),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2, 3],
                isr: vec![1, 2, 3],
            }],
            configs: Vec::new(),
        };
        assert!(node.propose(&record).is_ok());
        for value in [b"a".as_slice(), b"b", b"c"] {
            assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(value)), NONE);
        }
        // Replica 2 catches up at 1s, then stalls at offset 3 while the leader
        // keeps appending; replica 3 keeps up. Neither 2 nor 3 is reported
        // before the lag timeout, and replica 3 has fetched at the log end.
        node.logs.get("orders", 0).unwrap().note_follower(2, 3, 1_000);
        for value in [b"d".as_slice(), b"e"] {
            assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(value)), NONE);
        }
        node.logs.get("orders", 0).unwrap().note_follower(2, 3, 5_000);
        // Replica 3 is behind but still advancing; it must not be reported.
        node.logs.get("orders", 0).unwrap().note_follower(3, 2, 5_000);
        assert!(
            node.isr_reports(10_500).is_empty(),
            "a replica still inside the lag timeout stays in the ISR"
        );
        node.logs.get("orders", 0).unwrap().note_follower(3, 3, 11_000);

        let reports = node.isr_reports(12_000);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].lagging, vec![2], "only the stalled replica is dropped");
        assert!(reports[0].caught_up.is_empty(), "nobody caught up, only one stalled");
        assert_eq!(node.on_isr_report(reports.into_iter().next().unwrap()), NONE);
        assert_eq!(node.image.topic_by_name("orders").unwrap().partitions[&0].isr, vec![1, 3]);
        assert!(
            node.isr_reports(20_000).is_empty(),
            "a replica outside the ISR is not reported again"
        );

        // The controller must never empty the ISR: a report that drops every
        // member leaves the partition unchanged instead of unwritable.
        let drop_all = IsrReport {
            leader_id: 1,
            leader_epoch: 0,
            topic: "orders".into(),
            partition: 0,
            caught_up: Vec::new(),
            lagging: vec![1, 3],
        };
        assert_eq!(node.on_isr_report(drop_all), NONE);
        assert_eq!(node.image.topic_by_name("orders").unwrap().partitions[&0].isr, vec![1, 3]);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `replica_lag_max_records` shrinks a replica that is still advancing but
    /// an arbitrarily large number of records behind. The time-only judgment
    /// (the previous test) leaves such a replica in the ISR forever; the count
    /// ceiling closes that gap. With the default `u64::MAX` this path never
    /// fires, which is exactly what `lagging_isr_replica_is_reported_and_removed`
    /// exercises (replica 3 stays 3 records behind without being dropped).
    #[test]
    fn lagging_isr_replica_is_dropped_by_record_count_even_while_advancing() {
        let dir = scratch("isr-lag-count");
        let mut node = open_node_lag(&dir, 2);
        let record = MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(41),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 0,
                replicas: vec![1, 2, 3],
                isr: vec![1, 2, 3],
            }],
            configs: Vec::new(),
        };
        assert!(node.propose(&record).is_ok());
        for value in [b"a".as_slice(), b"b", b"c", b"d", b"e"] {
            assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(value)), NONE);
        }
        // Replica 2 fetched to offset 2 just now — lag = 3 > 2, still advancing
        // (progress_ms == now), so the time judgment alone would keep it.
        node.logs.get("orders", 0).unwrap().note_follower(2, 2, 1_000);
        node.logs.get("orders", 0).unwrap().note_follower(3, 5, 1_000);
        let reports = node.isr_reports(1_000);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].lagging, vec![2], "the count ceiling drops the lagging replica");
        assert!(reports[0].caught_up.is_empty());
        assert_eq!(node.on_isr_report(reports.into_iter().next().unwrap()), NONE);
        assert_eq!(node.image.topic_by_name("orders").unwrap().partitions[&0].isr, vec![1, 3]);
        // Catching back up to the log end flips the report to `caught_up`, which
        // re-adds the replica (the count ceiling does not strand a replica
        // outside the ISR once it has actually caught up).
        node.logs.get("orders", 0).unwrap().note_follower(2, 5, 2_000);
        let reports = node.isr_reports(3_500);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].caught_up, vec![2]);
        assert!(reports[0].lagging.is_empty());
        assert_eq!(node.on_isr_report(reports.into_iter().next().unwrap()), NONE);
        assert_eq!(node.image.topic_by_name("orders").unwrap().partitions[&0].isr, vec![1, 2, 3]);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Epoch fence, image level: a stale partition update (delayed replay, a
    /// duplicated record) must not regress the leader epoch and thereby
    /// un-fence a deposed leader.
    #[test]
    fn stale_partition_updates_cannot_regress_leader_epoch() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(7),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 1,
                leader_epoch: 5,
                replicas: vec![1, 2, 3],
                isr: vec![1, 2, 3],
            }],
            configs: Vec::new(),
        });
        fn spec(image: &MetadataImage) -> &xkafka_metadata::PartitionImage {
            let topic = image.topic_by_name("orders").unwrap();
            &topic.partitions[&0]
        }
        // Older epoch: dropped outright.
        image.apply(&MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 4,
            isr: vec![2],
        });
        let current = spec(&image);
        assert_eq!((current.leader, current.leader_epoch, current.isr.as_slice()), (1, 5, &[1, 2, 3] as &[i32]));
        // Newer epoch: applied.
        image.apply(&MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 6,
            isr: vec![2, 3],
        });
        let current = spec(&image);
        assert_eq!((current.leader, current.leader_epoch, current.isr.as_slice()), (2, 6, &[2, 3] as &[i32]));
        // Same-epoch ISR shrink from the current leader still applies.
        image.apply(&MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 6,
            isr: vec![2],
        });
        assert_eq!(spec(&image).isr.as_slice(), &[2] as &[i32]);
    }

    /// Epoch fence, broker level: once the image says the leadership moved, the
    /// deposed broker stops appending locally — a produce lands as
    /// NOT_LEADER_OR_FOLLOWER with no offset advance — and a stale metadata
    /// replay cannot put it back in charge.
    #[test]
    fn deposed_leader_rejects_produce_and_stale_metadata() {
        let dir = scratch("fencing-deposed");
        let mut node = open_node(&dir);
        node.image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::new_v4(),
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
        assert_eq!(produce_acks(&mut node, "orders", 0, 1, plain_batch(b"a")), NONE);
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 1);
        // Leadership moves to node 2 with a bumped epoch.
        node.image.apply(&MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 1,
            isr: vec![2, 3],
        });
        assert_eq!(
            produce_acks(&mut node, "orders", 0, 1, plain_batch(b"b")),
            NOT_LEADER_OR_FOLLOWER,
            "the deposed leader must not append"
        );
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 1, "no local append after step-down");
        // A stale replay tries to hand leadership back at the old epoch: the
        // image-level fence must keep the deposed broker fenced.
        node.image.apply(&MetadataRecord::UpdatePartition {
            topic: "orders".into(),
            partition: 0,
            leader: 1,
            leader_epoch: 0,
            isr: vec![1, 2, 3],
        });
        let spec = node.image.topic_by_name("orders").unwrap().partitions[&0].clone();
        assert_eq!((spec.leader, spec.leader_epoch), (2, 1), "stale replay must not resurrect the old leader");
        assert_eq!(produce_acks(&mut node, "orders", 0, 1, plain_batch(b"c")), NOT_LEADER_OR_FOLLOWER);
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 1);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A replica ISR report carrying a leadership generation other than the
    /// current one is rejected: only the live leader's view of the ISR counts.
    #[test]
    fn stale_isr_report_is_rejected() {
        let dir = scratch("fencing-isr-report");
        let mut node = open_node(&dir);
        node.image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::new_v4(),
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
        // Wrong epoch: a report from a generation that no longer exists.
        let stale = IsrReport {
            topic: "orders".into(),
            partition: 0,
            leader_id: 1,
            leader_epoch: 2,
            caught_up: vec![2, 3],
            lagging: Vec::new(),
        };
        assert_eq!(node.on_isr_report(stale), NOT_LEADER_OR_FOLLOWER);
        assert_eq!(node.image.topic_by_name("orders").unwrap().partitions[&0].isr, vec![1, 2, 3]);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dashboard_renders_state_health_and_escapes_topic_names() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(11),
            internal: false,
            partitions: vec![
                PartitionSpec { partition: 0, leader: 1, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1, 2, 3] },
                PartitionSpec { partition: 1, leader: -1, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1] },
                // Led but shrunk: leader alive, ISR below replicas.
                PartitionSpec { partition: 2, leader: 2, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![2] },
            ],
            configs: Vec::new(),
        });
        image.apply(&MetadataRecord::CreateTopic {
            // A hostile name: must arrive in the HTML escaped, not live.
            name: "a<b>&c".into(),
            id: Uuid::from_u128(12),
            internal: false,
            partitions: vec![PartitionSpec { partition: 0, leader: 1, leader_epoch: 0, replicas: vec![1], isr: vec![1] }],
            configs: Vec::new(),
        });
        let mut node = Node::open(&BrokerConfig::new(1, std::env::temp_dir().join("xk-dash-unit")), 0).unwrap();
        node.image = image;
        // Default: no auto-refresh (embedded previews crash when a page
        // reload races their injected scripts) — only an opt-in link.
        let html = node.dashboard_html(None);
        assert!(html.starts_with("<!DOCTYPE html>"), "{html:.120}");
        assert!(html.contains("<title>xkafka"), "{html:.200}");
        assert!(!html.contains("http-equiv=\"refresh\""), "no reload by default: {html:.200}");
        assert!(html.contains("href=\"/?refresh=5\""), "opt-in link offered: {html:.300}");
        // Opt-in: the meta tag returns with the requested cadence.
        let html = node.dashboard_html(Some(5));
        assert!(html.contains("http-equiv=\"refresh\" content=\"5\""), "{html:.200}");
        assert!(html.contains("orders"), "{html:.400}");
        assert!(html.contains("LEADERLESS"), "leaderless partition is flagged: {html:.400}");
        assert!(html.contains("UNDER-REPLICATED"), "shrunk ISR is flagged");
        assert!(html.contains("a&lt;b&gt;&amp;c"), "hostile name escaped: {html:.600}");
        assert!(!html.contains("a<b>"), "no raw markup injection");
        assert!(html.contains("under-replicated"), "SLO label present");
    }

    #[test]
    fn metrics_count_under_replicated_and_leaderless_partitions() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(11),
            internal: false,
            partitions: vec![
                // Healthy: full ISR, live leader.
                PartitionSpec { partition: 0, leader: 1, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1, 2, 3] },
                // ISR shrunk below the replica set: under-replicated.
                PartitionSpec { partition: 1, leader: 1, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1] },
                // No leader at all (clean-only failover waiting).
                PartitionSpec { partition: 2, leader: -1, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1] },
            ],
            configs: Vec::new(),
        });
        let mut node = Node::open(&BrokerConfig::new(1, std::env::temp_dir().join("xk-metrics-unit")), 0).unwrap();
        node.image = image;
        let text = node.metrics_text();
        assert!(text.contains("xkafka_under_replicated_partitions 2"),
            "shrunk ISR and leaderless both count: {text}");
        assert!(text.contains("xkafka_leaderless_partitions 1"), "{text}");
        // A lone node elects itself immediately, so readiness reads 1;
        // the candidate branch is covered by quorum_ready's definition.
        assert!(text.contains("xkafka_quorum_ready 1"), "{text}");
    }

    #[test]
    fn dead_isr_stays_partitioned_without_the_unclean_switch() {
        // Leader 1 was the last in-sync member and died: with the
        // switch off, nothing changes — the partition waits for a
        // former in-sync replica rather than risk data loss.
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(11),
            internal: false,
            partitions: vec![
                PartitionSpec { partition: 0, leader: 1, leader_epoch: 4, replicas: vec![1, 2, 3], isr: vec![1] },
            ],
            configs: Vec::new(),
        });
        assert!(isr_updates(&image, &BTreeSet::from([1]), false).is_empty());
    }

    #[test]
    fn unclean_election_promotes_a_surviving_replica() {
        // Same shape, switch on: the first surviving replica takes over
        // with a fresh epoch and an ISR of itself; replicas 2 and 3 were
        // out of the ISR, so acknowledged-but-unreplicated records are
        // gone by definition — that is what "unclean" buys.
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(11),
            internal: false,
            partitions: vec![
                PartitionSpec { partition: 0, leader: 1, leader_epoch: 4, replicas: vec![1, 2, 3], isr: vec![1] },
                // Everyone down: still no election possible.
                PartitionSpec { partition: 1, leader: 2, leader_epoch: 0, replicas: vec![1, 2], isr: vec![2] },
            ],
            configs: Vec::new(),
        });
        let updates = isr_updates(&image, &BTreeSet::from([1, 2]), true);
        let got: Vec<_> = updates
            .iter()
            .map(|record| match record {
                MetadataRecord::UpdatePartition { partition, leader, leader_epoch, isr, .. } => {
                    (*partition, *leader, *leader_epoch, isr.clone())
                }
                other => panic!("unexpected record {other:?}"),
            })
            .collect();
        assert_eq!(got, vec![(0, 3, 5, vec![3])]);
    }

    #[test]
    fn isr_updates_drop_dead_replicas_and_move_leadership() {
        let mut image = MetadataImage::default();
        image.apply(&MetadataRecord::CreateTopic {
            name: "orders".into(),
            id: Uuid::from_u128(11),
            internal: false,
            partitions: vec![
                PartitionSpec { partition: 0, leader: 1, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1, 2, 3] },
                PartitionSpec { partition: 1, leader: 2, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![1, 2, 3] },
                PartitionSpec { partition: 2, leader: 2, leader_epoch: 0, replicas: vec![1, 2, 3], isr: vec![2] },
            ],
            configs: Vec::new(),
        });
        let updates = isr_updates(&image, &BTreeSet::from([2]), false);
        let got: Vec<_> = updates
            .iter()
            .map(|record| match record {
                MetadataRecord::UpdatePartition { partition, leader, leader_epoch, isr, .. } => {
                    (*partition, *leader, *leader_epoch, isr.clone())
                }
                other => panic!("unexpected record {other:?}"),
            })
            .collect();
        assert_eq!(
            got,
            vec![
                // Live leader, dead follower removed.
                (0, 1, 0, vec![1, 3]),
                // Dead leader replaced by the first live in-sync replica, epoch bumped.
                (1, 1, 1, vec![1, 3]),
            ],
            "the last in-sync replica is never dropped, so partition 2 is skipped"
        );
        assert!(isr_updates(&image, &BTreeSet::new(), false).is_empty());
    }

    #[test]
    fn replica_hole_stops_and_divergence_truncates() {
        let dir = scratch("replica-repair");
        let mut node = open_node(&dir);
        node.image.apply(&MetadataRecord::CreateTopic {
            name: "gap".into(),
            id: Uuid::new_v4(),
            internal: false,
            partitions: vec![PartitionSpec {
                partition: 0,
                leader: 2,
                leader_epoch: 0,
                replicas: vec![2, 1],
                isr: vec![2, 1],
            }],
            configs: Vec::new(),
        });
        node.peers.insert(2, ("127.0.0.1".into(), 9));
        let fetch = ReplicaFetch {
            leader_id: 2,
            follower_id: 1,
            addr: "127.0.0.1:9".into(),
            topic: "gap".into(),
            partition: 0,
            offset: 0,
            leader_epoch: 0,
        };
        node.ingest_replica(&fetch, &[], 0);
        assert!(node.replica_plan().iter().any(|item| item.topic == "gap"));
        assert!(!node.replication_stopped.contains(&("gap".into(), 0)));
        let mut ahead = RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(b"hole".to_vec()),
            headers: Vec::new(),
        }]);
        ahead.base_offset = 5;
        node.ingest_replica(&fetch, &encode_batch(&ahead).unwrap(), 9);
        assert_eq!(node.logs.get("gap", 0).unwrap().leo(), 0);
        assert_eq!(node.logs.get("gap", 0).unwrap().high_watermark(), 0);
        assert!(node.replication_stopped.contains(&("gap".into(), 0)));
        assert!(node.replica_plan().iter().all(|item| item.topic != "gap"));

        create_topic(&mut node, "orders", 1);
        assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(b"a")), NONE);
        assert_eq!(produce_raw(&mut node, None, "orders", 0, plain_batch(b"b")), NONE);
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 2);
        let repair = ReplicaFetch {
            leader_id: 2,
            follower_id: 1,
            addr: "127.0.0.1:9".into(),
            topic: "orders".into(),
            partition: 0,
            offset: 2,
            leader_epoch: 0,
        };
        node.truncate_divergent(&repair, 1);
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 1);
        assert!(!node.replication_stopped.contains(&("orders".into(), 0)));
        let mut follow = RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(b"c".to_vec()),
            headers: Vec::new(),
        }]);
        follow.base_offset = 1;
        node.ingest_replica(&repair, &encode_batch(&follow).unwrap(), 1);
        assert_eq!(node.logs.get("orders", 0).unwrap().leo(), 2);
        drop(node);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn txn_state_reopens_and_rejects_corrupt_file() {
        let dir = scratch("txn-state");
        let (producer_id, epoch) = {
            let mut node = open_node(&dir);
            create_topic(&mut node, "orders", 1);
            let (producer_id, epoch) = init_txn(&mut node, "t");
            assert_eq!(epoch, 0);
            assert_eq!(produce_raw(&mut node, Some("t"), "orders", 0, txn_batch(b"open", producer_id, epoch, 0)), NONE);
            stage_offset(&mut node, "t", producer_id, epoch, 4);
            let plan = node.txns.end("t", producer_id, epoch, true).unwrap();
            assert_eq!(plan.partitions, vec![("orders".into(), 0)]);
            assert_eq!(plan.offsets[0].offset, 4);
            (producer_id, epoch)
        };
        let mut node = open_node(&dir);
        // The earlier decision only reached memory, so the reopened transaction is
        // still Ongoing and the decision is free to make.
        let plan = node.txns.end("t", producer_id, epoch, true).unwrap();
        assert_eq!(plan.partitions, vec![("orders".into(), 0)]);
        assert_eq!(plan.offsets[0].offset, 4);
        assert_eq!(
            end_code(&mut node, "t", producer_id, epoch, false),
            xkafka_coordinator::INVALID_TXN_STATE,
            "a decided transaction must not flip to abort"
        );
        assert_eq!(end_code(&mut node, "t", producer_id, epoch, true), NONE);
        let (same, bumped) = init_txn(&mut node, "t");
        assert_eq!(same, producer_id);
        assert_eq!(bumped, 1);
        let (other, other_epoch) = init_txn(&mut node, "other");
        assert!(other > producer_id);
        assert_eq!(other_epoch, 0);
        let (again, again_epoch) = init_txn(&mut node, "t");
        assert_eq!(again, producer_id);
        assert_eq!(again_epoch, 2);
        let anon = decode_init_producer_id_response(&node.init_producer(&InitProducerIdRequest {
            transactional_id: None,
            transaction_timeout_ms: 1_000,
        }))
        .unwrap();
        assert_eq!(anon.error_code, NONE);
        assert!(anon.producer_id > other);
        assert_ne!(anon.producer_id, producer_id);
        drop(node);

        std::fs::write(dir.join("txn.state"), b"XXXX").unwrap();
        let error = match Node::open(&crate::BrokerConfig::new(1, &dir), 1) {
            Ok(_) => panic!("corrupt txn.state opened"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("corrupt txn.state"), "{error}");
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn txn_persist_failure_never_returns_success_and_fences_requests() {
        for name in ["txn.state", "producer.id"] {
            let dir = scratch(&format!("txn-persist-{name}"));
            let mut node = open_node(&dir);
            // A directory at the destination makes the real rename fail.
            std::fs::create_dir(dir.join(name)).unwrap();
            let body = xkafka_protocol::encode_init_producer_id_request(&InitProducerIdRequest {
                transactional_id: Some("t".into()), transaction_timeout_ms: 1000,
            });
            let action = crate::dispatch(&mut node, &crate::acl::AclTable::allow_all(), "test",
                xkafka_protocol::INIT_PRODUCER_ID, xkafka_protocol::V_INIT_PRODUCER_ID, &body);
            assert!(matches!(action, Action::Close), "{name}: must not acknowledge unpersisted identity");
            assert!(node.halted);
            let versions = crate::dispatch(&mut node, &crate::acl::AclTable::allow_all(), "test",
                xkafka_protocol::API_VERSIONS, 0, &[]);
            assert!(matches!(versions, Action::Close), "failed node must stay fenced");
            let plan = EndPlan { transactional_id: "t".into(), producer_id: 1, epoch: 0, commit: true,
                partitions: vec![], offsets: vec![] };
            assert_ne!(decode_simple_error(&node.finish_end("t", &plan)).unwrap().error_code, NONE);
            drop(node);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

}
