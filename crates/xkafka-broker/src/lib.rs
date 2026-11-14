//! Kafka broker entry point.
//!
//! One TCP listener serves the pinned request versions and API 102 Raft
//! messages. A background tick drives elections, group rebalance, and replica
//! fetch.

#![forbid(unsafe_code)]

#[macro_use]
pub mod log;
mod node;
mod data_plane;
mod routing;
mod scram;
mod acl;

pub use acl::{AclRule, AclTable, Kind, Operation};
pub use scram::{
    base64_encode as scram_base64, credential_for as scram_credential,
    parse_credential_line as scram_parse_credential_line,
};

/// Random salt for --make-scram (16 bytes, base64).
pub fn scram_salt() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16);
    let mut state = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    for _ in 0..16 {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        bytes.push((state >> 33) as u8 ^ scram::fresh_nonce().as_bytes().first().copied().unwrap_or(0));
    }
    bytes
}
use data_plane::DataPlane;

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use xkafka_protocol::{
    broker_api_versions, decode_add_offsets_request, decode_add_partitions_request,
    decode_api_versions_request, decode_create_topics_request, decode_end_txn_request,
    decode_fetch_request, decode_find_coordinator_request, decode_heartbeat_request,
    decode_init_producer_id_request, decode_join_group_request, decode_leave_group_request,
    decode_list_offsets_request, decode_metadata_request, decode_metadata_response,
    encode_metadata_response, decode_list_groups_response, encode_list_groups_response,
    decode_describe_groups_response, encode_describe_groups_response, DescribedGroup,
    decode_offset_commit_request,
    decode_offset_fetch_request, decode_produce_request, decode_raft_message, decode_raft_response,
    decode_isr_report, decode_isr_report_response,
    decode_alter_configs_request, decode_create_partitions_request,
    decode_delete_topics_request, decode_delete_records_request, decode_describe_configs_request,
    decode_describe_groups_request,
    DELETE_RECORDS, V_DELETE_RECORDS, DESCRIBE_CLUSTER, V_DESCRIBE_CLUSTER,
    decode_describe_cluster_request,
    decode_alter_reassign_partitions_request, ALTER_REASSIGN_PARTITIONS, V_ALTER_REASSIGN_PARTITIONS,
    decode_request_header, decode_sync_group_request, decode_txn_offset_commit_request,
    decode_produce_response, encode_api_versions_response, encode_fetch_request, encode_produce_request,
    encode_raft_message, encode_raft_response, encode_isr_report, encode_isr_report_response,
    encode_request_header, encode_response, encode_simple_error,
    TOPIC_AUTHORIZATION_FAILED, GROUP_AUTHORIZATION_FAILED, CLUSTER_AUTHORIZATION_FAILED,
    Decoder,
    FetchResponse, FetchResponseTopic, FetchResponsePartition,
    JoinGroupResponse, SyncGroupResponse, HeartbeatResponse, LeaveGroupResponse,
    OffsetCommitResponse, OffsetFetchResponse, encode_join_group_response,
    encode_sync_group_response, encode_heartbeat_response, encode_leave_group_response,
    encode_offset_commit_response, encode_offset_fetch_response,
    frame, supported_apis, FetchPartition, FetchRequest, FetchTopic, ProducePartition, ProduceRequest,
    ProduceTopic, RaftMessage, RequestHeader, SimpleErrorResponse,
    decode_sasl_authenticate_request,
    decode_sasl_handshake_request, encode_sasl_authenticate_response, encode_sasl_handshake_response,
    SaslAuthenticateResponse, SaslHandshakeResponse, SASL_AUTHENTICATE, SASL_HANDSHAKE,
    SASL_AUTHENTICATION_FAILED, UNKNOWN_SASL_MECHANISM,
    ADD_OFFSETS_TO_TXN,
    ADD_PARTITIONS_TO_TXN, ALTER_CONFIGS, API_VERSIONS, CREATE_PARTITIONS, CREATE_TOPICS, DELETE_TOPICS, DESCRIBE_CONFIGS,
    DESCRIBE_GROUPS, END_TXN, FETCH, FIND_COORDINATOR, HEARTBEAT,
    INIT_PRODUCER_ID, INVALID_REQUEST, ISR_REPORT, JOIN_GROUP, LEAVE_GROUP, LIST_GROUPS, LIST_OFFSETS, METADATA, NONE,
    REBALANCE_IN_PROGRESS,
    OFFSET_COMMIT, OFFSET_FETCH, OFFSET_OUT_OF_RANGE, PRODUCE, RAFT, SYNC_GROUP, TXN_OFFSET_COMMIT,
    V_ADD_OFFSETS_TO_TXN,
    V_ADD_PARTITIONS_TO_TXN, V_ALTER_CONFIGS, V_API_VERSIONS, V_CREATE_PARTITIONS,
    V_CREATE_TOPICS, V_DELETE_TOPICS, V_DESCRIBE_CONFIGS, V_DESCRIBE_GROUPS, V_END_TXN, V_FETCH,
    V_FIND_COORDINATOR, V_HEARTBEAT, V_INIT_PRODUCER_ID,
    V_ISR_REPORT, V_JOIN_GROUP, V_LEAVE_GROUP, V_LIST_GROUPS, V_LIST_OFFSETS, V_METADATA, V_OFFSET_COMMIT,
    V_OFFSET_FETCH, V_PRODUCE, V_RAFT, V_SYNC_GROUP, V_TXN_OFFSET_COMMIT,
    IsrReport,
};

use crate::node::{now_ms, Action, Node, ReplicaFetch};

const MAX_FRAME: i32 = 100 * 1024 * 1024;

/// Buffered replica bytes a follower may hold before syncing, bounding how much
/// acknowledged data a follower can lose if the whole machine dies.
const REPLICA_FLUSH_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug)]
pub struct BrokerError(pub String);

impl std::fmt::Display for BrokerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for BrokerError {}

#[derive(Clone, Debug)]
pub struct Voter {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

/// Default cap on concurrent blocking I/O tasks (fsync, reads, replica drains)
/// in the data plane. Swept in `docs/performance.md`.
pub const DEFAULT_IO_SLOTS: u32 = 16;

pub struct BrokerConfig {
    pub node_id: i32,
    pub advertised_host: String,
    pub bind_host: String,
    pub listen_port: u16,
    pub dir: PathBuf,
    pub voters: Vec<Voter>,
    pub cluster_id: Option<String>,
    pub election_ticks: u32,
    pub tick_ms: u64,
    pub rebalance_delay_ms: u64,
    pub allow_auto_topic_creation: bool,
    /// Broker default for `acks=all`. Topics may override it with the
    /// `min.insync.replicas` topic config.
    pub min_insync_replicas: i32,
    /// Disk headroom the broker refuses to produce below (bytes).
    pub disk_reserve_bytes: u64,
    /// Ticks a voter may stay silent before the controller drops it from every
    /// ISR. Interpreted in the leader's own tick count.
    pub isr_timeout_ticks: u32,
    /// Cap on concurrent blocking I/O tasks (fsync, reads, replica drains)
    /// inside the data plane. More slots let wide topics overlap their fsyncs,
    /// at the cost of deeper disk queues; see `docs/performance.md` for the
    /// sweep that picked the default.
    pub io_slots: u32,
    /// Partition count of `__consumer_offsets`. Group duty spreads across the
    /// partition leaders (Kafka's `offsets.topic.num.partitions`, default 50;
    /// 8 keeps test clusters light while still spreading coordinator load).
    pub offsets_topic_partitions: i32,
    /// Committed Raft entries between metadata snapshots. Each snapshot also
    /// compacts `raft.log`, so this bounds the physical metadata log length;
    /// lagging followers catch up through InstallSnapshot.
    pub snapshot_interval: i64,
    /// Optional HTTP port serving Prometheus text metrics at `/metrics`.
    /// None (the default) keeps the broker protocol-only.
    pub metrics_port: Option<u16>,
    /// SASL/PLAIN user table. Empty (the default) disables authentication:
    /// every connection is accepted as before. Non-empty gates client
    /// connections behind a SASL handshake + authenticate exchange, while
    /// inter-broker traffic (Raft, ISR reports, replica fetches) stays
    /// exempt — same posture as Kafka's PLAINTEXT inter-broker listener.
    pub sasl_plain_users: Vec<(String, String)>,
    /// SCRAM-SHA-256 credential file: `user:iterations:salt_b64:
    /// stored_key_b64:server_key_b64` per line (see --make-scram).
    pub sasl_scram_file: Option<PathBuf>,
    /// Static ACL file (`allow,principal,kind,pattern,operation` lines).
    /// Absent = allow all.
    pub acl_file: Option<PathBuf>,
    /// Unclean leader election: when the whole ISR is down, promote the
    /// first surviving replica instead of waiting — acknowledged-but-
    /// unreplicated records are lost. Off by default.
    pub allow_unclean_election: bool,
    /// Per-connection client byte quota per second (request + response
    /// frames against one budget); 0 disables. Inter-broker traffic is
    /// never throttled.
    pub quota_client_bytes_per_sec: u64,
    /// Shared byte-per-second budget per authenticated principal
    /// across all their connections (0 disables).
    pub quota_principal_bytes_per_sec: u64,
    /// TLS listener material (PEM). Both set = TLS; unset = plaintext.
    pub tls_cert: Option<std::path::PathBuf>,
    pub tls_key: Option<std::path::PathBuf>,
    /// How long an in-sync replica may stay behind the leader's end offset
    /// before the leader reports it as lagging and the controller removes it
    /// from the ISR. This catches replicas whose process is alive (Raft
    /// heartbeats keep arriving) but whose replication is stalled.
    pub replica_lag_timeout_ms: u64,
    /// How many records an in-sync replica may fall behind the leader's end
    /// offset before the leader reports it as lagging regardless of whether it
    /// is still advancing (Kafka's `replica.lag.max.messages`). `u64::MAX`
    /// disables the count and keeps the time-only judgment: a replica that is
    /// slower than the writer but still moving is never shrunk.
    pub replica_lag_max_records: u64,
    pub segment_max_bytes: u64,
    /// `Durable` fsyncs every produce confirmation; `Mapped` confirms from
    /// kernel page cache and msyncs in the background (power loss loses the
    /// window since the last sync).
    pub persistence_mode: xkafka_storage::PersistenceMode,
    /// `Mapped` mode: how often the background task msyncs dirty segments.
    pub msync_interval_ms: u64,
    /// Low-latency path: produce appends inline (no coalescing window or
    /// worker hop) and fetch spins briefly before parking. Implies `Mapped`
    /// persistence; trades batching efficiency for per-request latency.
    pub low_latency: bool,
    pub listener: Option<TcpListener>,
}

impl BrokerConfig {
    pub fn new(node_id: i32, dir: impl Into<PathBuf>) -> Self {
        Self {
            node_id,
            advertised_host: "127.0.0.1".into(),
            bind_host: "127.0.0.1".into(),
            listen_port: 0,
            dir: dir.into(),
            voters: Vec::new(),
            cluster_id: None,
            election_ticks: 10,
            tick_ms: 50,
            rebalance_delay_ms: 40,
            allow_auto_topic_creation: true,
            min_insync_replicas: 1,
        disk_reserve_bytes: 1 << 30,
            isr_timeout_ticks: 40,
            replica_lag_timeout_ms: 10_000,
            replica_lag_max_records: u64::MAX,
            io_slots: DEFAULT_IO_SLOTS,
            offsets_topic_partitions: 8,
            snapshot_interval: 1000,
            metrics_port: None,
            sasl_plain_users: Vec::new(),
            sasl_scram_file: None,
            acl_file: None,
            allow_unclean_election: false,
            quota_client_bytes_per_sec: 0,
            quota_principal_bytes_per_sec: 0,
            tls_cert: None,
            tls_key: None,
            segment_max_bytes: 1024 * 1024 * 1024,
            persistence_mode: xkafka_storage::PersistenceMode::Durable,
            msync_interval_ms: 20,
            low_latency: false,
            listener: None,
        }
    }
}

pub struct Broker {
    port: u16,
    node: Arc<Mutex<Node>>,
    io: Arc<DataPlane>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Broker {
    pub async fn start(mut config: BrokerConfig) -> Result<Self, BrokerError> {
        let listener = match config.listener.take() {
            Some(listener) => listener,
            None => TcpListener::bind((config.bind_host.as_str(), config.listen_port))
                .await
                .map_err(|e| BrokerError(e.to_string()))?,
        };
        let port = listener.local_addr().map_err(|e| BrokerError(e.to_string()))?.port();
        if config.low_latency && config.persistence_mode != xkafka_storage::PersistenceMode::Mapped {
            xlog_info!("low_latency_implies_mapped");
            config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
        }
        let opened = Node::open(&config, i32::from(port))?;
        xlog_info!("broker_started", "status", opened.status_line());
        let disk = crate::data_plane::DiskGate::new(
            config.dir.join("data"),
            config.disk_reserve_bytes,
        );
        let io = DataPlane::new(config.node_id, opened.data_routes.clone(), opened.halt_signal.clone(), config.low_latency, config.io_slots, disk);
        let node = Arc::new(Mutex::new(opened));
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let inflight = Arc::new(Mutex::new(BTreeSet::new()));
        let broker = Self {
            port,
            node: node.clone(),
            io: io.clone(),
            stop: stop.clone(),
            notify: notify.clone(),
            tasks: tasks.clone(),
        };
        let accept_node = node.clone();
        if let Some(metrics_port) = config.metrics_port {
            // A one-file Prometheus endpoint: HTTP/1.1 GET /metrics serving the
            // node's state snapshot. Anything else gets a bare 404.
            let metrics_node = node.clone();
            tasks.lock().await.push(tokio::spawn(async move {
                let listener = match tokio::net::TcpListener::bind(("127.0.0.1", metrics_port)).await {
                    Ok(listener) => listener,
                    Err(error) => {
                        xlog_warn!("metrics_bind_failed", "port", metrics_port, "error", error);
                        return;
                    }
                };
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        continue;
                    };
                    let node = metrics_node.clone();
                    tokio::spawn(async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let mut request = [0u8; 1024];
                        let read = match tokio::time::timeout(
                            std::time::Duration::from_secs(5),
                            stream.read(&mut request),
                        )
                        .await
                        {
                            Ok(Ok(read)) => read,
                            _ => return,
                        };
                        let head = String::from_utf8_lossy(&request[..read]);
                        let first_line = head.lines().next().unwrap_or_default();
                        // Three probes, one loop: /metrics for Prometheus,
                        // /healthz for "the process serves at all" (restart
                        // cue), /readyz for "routes can be trusted" (traffic
                        // cue — a candidate mid-election answers 503).
                        let (status, body, content_type) = if first_line.starts_with("GET /metrics") {
                            let text = node.lock().await.metrics_text();
                            ("200 OK", text, "text/plain; version=0.0.4")
                        } else if first_line.starts_with("GET /?refresh=")
                            || first_line.starts_with("GET / HTTP")
                            || first_line == "GET /"
                        {
                            // The operator dashboard: server-rendered,
                            // read-only, same binding as metrics.
                            // Auto-refresh is opt-in via ?refresh=N
                            // (clamped 1..=3600): full-page reloads race
                            // injected scripts in embedded previews.
                            let refresh = first_line
                                .split("refresh=")
                                .nth(1)
                                .and_then(|rest| rest.split_whitespace().next())
                                .and_then(|n| n.parse::<u64>().ok())
                                .map(|n| n.clamp(1, 3600));
                            let html = node.lock().await.dashboard_html(refresh);
                            ("200 OK", html, "text/html; charset=utf-8")
                        } else if first_line.starts_with("GET /healthz") {
                            ("200 OK", "ok\n".to_string(), "text/plain")
                        } else if first_line.starts_with("GET /readyz") {
                            let node = node.lock().await;
                            if node.quorum_ready() {
                                ("200 OK", "ready\n".to_string(), "text/plain")
                            } else {
                                ("503 Service Unavailable", "not-ready\n".to_string(), "text/plain")
                            }
                        } else {
                            ("404 Not Found", String::new(), "text/plain")
                        };
                        let response = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(response.as_bytes()).await;
                    });
                }
            }));
        }
        let accept_stop = stop.clone();
        let accept_notify = notify.clone();
        let accept_tasks = tasks.clone();
        let accept_inflight = inflight.clone();
        let acl: Arc<crate::acl::AclTable> = Arc::new(match &config.acl_file {
            Some(path) => crate::acl::AclTable::parse(
                &std::fs::read_to_string(path)
                    .map_err(|e| BrokerError(format!("--acl-file {path:?}: {e}")))?,
            )
            .map_err(BrokerError)?,
            None => crate::acl::AclTable::allow_all(),
        });
        let sasl_users: Arc<Vec<(String, String)>> = Arc::new(config.sasl_plain_users.clone());
        let sasl_scram_creds: Arc<std::collections::HashMap<String, crate::scram::ScramCredential>> =
            Arc::new(match &config.sasl_scram_file {
                Some(path) => std::fs::read_to_string(path)
                    .map_err(|e| BrokerError(format!("--sasl-scram-file {path:?}: {e}")))?
                    .lines()
                    .filter(|line| !line.trim().is_empty() && !line.trim_start().starts_with('#'))
                    .map(crate::scram::parse_credential_line)
                    .collect::<Option<_>>()
                    .ok_or_else(|| BrokerError("--sasl-scram-file: malformed line".into()))?,
                None => Default::default(),
            });
        let quota_limit = config.quota_client_bytes_per_sec;
        let principal_ledger = (config.quota_principal_bytes_per_sec > 0)
            .then(|| Arc::new(PrincipalLedger::new(config.quota_principal_bytes_per_sec)));
        let tls: Option<Arc<TlsSuite>> = match (&config.tls_cert, &config.tls_key) {
            (Some(cert), Some(key)) => load_tls_suite(cert, key)
                .map(Arc::new)
                .or_else(|| {
                    xlog_warn!("tls_material_failed");
                    None
                }),
            _ => None,
        };
        let tick_ms = config.tick_ms.max(10);
        let accept_tls = tls.clone();
        tasks.lock().await.push(tokio::spawn(async move {
            accept_loop(listener, accept_node, io, accept_stop, accept_notify, accept_tasks, accept_inflight, sasl_users.clone(), sasl_scram_creds.clone(), acl.clone(), quota_limit, principal_ledger.clone(), accept_tls).await;
        }));
        let replica_node=node.clone();let replica_io=broker.io.clone();let replica_stop=stop.clone();
        let replica_tls = tls.clone();
        let replica_conns=Arc::new(ReplicaConnections::new());
        tasks.lock().await.push(tokio::spawn(async move {
            replication_loop(replica_node,replica_io,replica_stop,replica_conns,tick_ms,replica_tls).await;
        }));
        if config.persistence_mode == xkafka_storage::PersistenceMode::Mapped {
            let msync_node = node.clone();
            let msync_stop = stop.clone();
            let interval = Duration::from_millis(config.msync_interval_ms.max(1));
            tasks.lock().await.push(tokio::spawn(async move {
                while !msync_stop.load(Ordering::SeqCst) {
                    tokio::time::sleep(interval).await;
                    msync_node.lock().await.sync_mapped();
                }
            }));
        }
        let txn_node=node.clone();let txn_stop=stop.clone();
        let txn_tls = tls.clone();
        tasks.lock().await.push(tokio::spawn(async move {txn_recovery_loop(txn_node,txn_stop,tick_ms,txn_tls).await;}));
        let isr_io=broker.io.clone();let isr_stop=stop.clone();
        tasks.lock().await.push(tokio::spawn(async move {isr_watch_loop(isr_io,isr_stop).await;}));
        let report_node=node.clone();let report_stop=stop.clone();
        let report_tls = tls.clone();
        tasks.lock().await.push(tokio::spawn(async move {isr_report_loop(report_node,report_stop,tick_ms,report_tls).await;}));
        let tick_node = node.clone();
        let tick_stop = stop.clone();
        let tick_tls = tls.clone();
        let tick_notify = notify;
        let tick_inflight = inflight;
        tasks.lock().await.push(tokio::spawn(async move {
            tick_loop(tick_node, tick_stop, tick_notify, tick_inflight, tick_ms, tick_tls).await;
        }));
        Ok(broker)
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Test hook: stop this broker's follower replication for a partition while
    /// the process — and its Raft heartbeats — stay alive. This is the "stalled
    /// replica" failure the Raft-heartbeat path cannot see and only the leader's
    /// progress-based ISR shrink reacts to. Pairs with
    /// [`Broker::resume_replication`].
    #[doc(hidden)]
    pub async fn stop_replication(&self, topic: &str, partition: i32) {
        self.node
            .lock()
            .await
            .replication_stopped
            .insert((topic.to_string(), partition));
    }

    /// Test hook: undo [`Broker::stop_replication`]; the follower resumes
    /// draining on its next tick and rejoins the ISR once it catches up.
    #[doc(hidden)]
    pub async fn resume_replication(&self, topic: &str, partition: i32) {
        self.node
            .lock()
            .await
            .replication_stopped
            .remove(&(topic.to_string(), partition));
    }

    pub async fn shutdown(self) {
        self.stop.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
        let handles: Vec<_> = self.tasks.lock().await.drain(..).collect();
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = handle.await;
        }
        self.io.shutdown().await;
        let mut node = self.node.lock().await;
        node.flush();
        node.release_dir_lock();
    }
}

/// Any byte stream the serve loop and outbound dials can talk to — a
/// plain TCP socket or a TLS session over one.
pub(crate) trait AnyStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> AnyStream for T {}
pub(crate) type BoxStream = Box<dyn AnyStream>;

/// TLS material shared by the listener and the outbound dials: the same
/// self-signed pair vouches for both directions.
pub(crate) struct TlsSuite {
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
}

pub(crate) fn load_tls_suite(cert_path: &std::path::Path, key_path: &std::path::Path) -> Option<TlsSuite> {
    use std::io::BufReader;
    let cert_file = std::fs::File::open(cert_path).ok()?;
    let key_file = std::fs::File::open(key_path).ok()?;
    let certs: Vec<rustls::pki_types::CertificateDer> =
        rustls_pemfile::certs(&mut BufReader::new(cert_file)).flatten().collect();
    let key = rustls_pemfile::private_key(&mut BufReader::new(key_file)).ok()??;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server_config = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .ok()?
        .with_no_client_auth()
        .with_single_cert(certs.clone(), key)
        .ok()?;
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(certs);
    let client_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .ok()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Some(TlsSuite {
        acceptor: TlsAcceptor::from(Arc::new(server_config)),
        connector: TlsConnector::from(Arc::new(client_config)),
    })
}

/// Broker-to-peer connection: TLS-wrapped when configured, plain TCP
/// otherwise. Outbound callers (Raft, ISR, markers, replica drains) all
/// route through here so the TLS decision stays in one place.
pub(crate) async fn dial(addr: &str, tls: Option<&TlsConnector>) -> Option<BoxStream> {
    let stream = tokio::time::timeout(Duration::from_millis(400), TcpStream::connect(addr))
        .await
        .ok()?
        .ok()?;
    match tls {
        Some(connector) => {
            let host = addr.rsplit_once(':')?.0;
            let ip: std::net::IpAddr = host.parse().ok()?;
            let name = rustls::pki_types::ServerName::IpAddress(ip.into());
            connector.connect(name, stream).await.ok().map(|stream| Box::new(stream) as BoxStream)
        }
        None => Some(Box::new(stream) as BoxStream),
    }
}

async fn accept_loop(
    listener: TcpListener,
    node: Arc<Mutex<Node>>,
    io: Arc<DataPlane>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    inflight: Arc<Mutex<BTreeSet<i32>>>,
    sasl_users: Arc<Vec<(String, String)>>,
    sasl_scram_creds: Arc<std::collections::HashMap<String, crate::scram::ScramCredential>>,
    acl: Arc<crate::acl::AclTable>,
    quota_limit: u64,
    principal_ledger: Option<Arc<PrincipalLedger>>,
    tls: Option<Arc<TlsSuite>>,
) {
    loop {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        tokio::select! {
            _ = notify.notified() => break,
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { break };
                let node = node.clone();
                let io = io.clone();
                let stop = stop.clone();
                let notify = notify.clone();
                let inflight = inflight.clone();
                let sasl_users = sasl_users.clone();
                let sasl_scram_creds = sasl_scram_creds.clone();
                let acl = acl.clone();
                let principal_ledger = principal_ledger.clone();
                let quota_limit = quota_limit;
                let tls = tls.clone();
                let handle = tokio::spawn(async move {
                    // TLS mode: the handshake runs before anything the
                    // serve loop touches (SASL, quotas, dispatch) — the
                    // gates operate on the decrypted stream.
                    let _ = match tls.as_ref() {
                        Some(suite) => match suite.acceptor.accept(stream).await {
                            Ok(tls_stream) => {
                                serve(tls_stream, node, io, stop, notify, inflight, sasl_users, sasl_scram_creds.clone(), acl.clone(), quota_limit, principal_ledger.clone(), tls.clone()).await
                            }
                            Err(error) => {
                                xlog_warn!("tls_handshake_failed", "error", error);
                                Ok(())
                            }
                        },
                        None => serve(stream, node, io, stop, notify, inflight, sasl_users, sasl_scram_creds.clone(), acl.clone(), quota_limit, principal_ledger.clone(), tls).await,
                    };
                });
                tasks.lock().await.push(handle);
            }
        }
    }
}

async fn tick_loop(
    node: Arc<Mutex<Node>>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    inflight: Arc<Mutex<BTreeSet<i32>>>,
    tick_ms: u64,
    tls: Option<Arc<TlsSuite>>,
) {
    loop {
        tokio::select! {
            _ = notify.notified() => break,
            _ = tokio::time::sleep(Duration::from_millis(tick_ms)) => {}
        }
        if stop.load(Ordering::SeqCst) {
            break;
        }
        {
            let mut guard = node.lock().await;
            guard.tick(now_ms());
        }
        pump(&node, &inflight, tls.as_ref().cloned()).await;
    }
}

/// Replication drain tasks spawned per tick. A busy partition keeps its task
/// in flight, so this cap must rotate across partitions (see the plan
/// rotation in `replication_loop`) or wide topics starve their tail.
const MAX_INFLIGHT_DRAINS: usize = 64;

async fn replication_loop(
    node: Arc<Mutex<Node>>,
    io: Arc<DataPlane>,
    stop: Arc<AtomicBool>,
    conns: Arc<ReplicaConnections>,
    tick_ms: u64,
    tls: Option<Arc<TlsSuite>>,
) {
    let mut jobs=tokio::task::JoinSet::new();
    let mut inflight=BTreeSet::new();
    let mut rotation=0usize;
    let mut tick=tokio::time::interval(Duration::from_millis(tick_ms));
    loop {
        if stop.load(Ordering::Acquire) || io.halted() {break;}
        tokio::select! {
            _=tick.tick()=> {
                let plan=node.lock().await.replica_plan();
                let planned:BTreeSet<(String,i32)>=plan.iter().map(|fetch|(fetch.topic.clone(),fetch.partition)).collect();
                conns.retain(&planned);
                // Fair rotation: the plan comes out in partition order, so a
                // fixed spawn window would starve the tail partitions whenever
                // the first `MAX_INFLIGHT_DRAINS` are busy. Rotate the window
                // every tick so every partition drains at least every
                // `ceil(followers / MAX_INFLIGHT_DRAINS)` ticks.
                let start=rotation % plan.len().max(1);
                let plan:Vec<ReplicaFetch>=plan[start..].iter().chain(plan[..start].iter()).cloned().collect();
                rotation=rotation.wrapping_add(MAX_INFLIGHT_DRAINS);
                for fetch in plan {
                    let key=(fetch.topic.clone(),fetch.partition);
                    if jobs.len()>=MAX_INFLIGHT_DRAINS {break;}
                    if !inflight.insert(key.clone()) {continue;}
                    let io=io.clone();
                    let conns=conns.clone();
                    let tls=tls.clone();
                    jobs.spawn(async move {
                        // Drain: whenever a fetch advanced the log, fetch again right
                        // away. The follow-up both pulls the next batch and reports the
                        // new offset to the leader, so acks=all waits an apply plus a
                        // round trip instead of an apply plus a full tick.
                        let mut fetch=fetch;
                        let mut pending=0usize;
                        let mut retries=0usize;
                        loop {
                            let body=match tokio::time::timeout(Duration::from_secs(1),replica_fetch(&conns,&fetch,tls.as_deref().map(|suite| &suite.connector))).await {
                                Ok(Some(body))=>{retries=0;body}
                                // A failed fetch must not turn into a connect
                                // storm: many partitions failing at once would
                                // exit their tasks and re-plan next tick,
                                // multiplying connection attempts until the
                                // ephemeral port range is gone. Back off inside
                                // the task instead.
                                _=>{
                                    retries+=1;
                                    if retries>25 {io.flush_replica(&fetch.topic,fetch.partition);break;}
                                    tokio::time::sleep(Duration::from_millis(200)).await;
                                    continue;
                                }
                            };
                            match &body {
                                ReplicaBody::Records { raw, .. } => pending += raw.len(),
                                // A divergence truncates: treat it as a flush boundary.
                                ReplicaBody::Diverged { .. } => pending += REPLICA_FLUSH_BYTES,
                            }
                            io.apply_replica(fetch.clone(),body).await;
                            if pending>=REPLICA_FLUSH_BYTES {
                                io.flush_replica(&fetch.topic,fetch.partition);
                                pending=0;
                            }
                            match io.replica_offset(&fetch.topic,fetch.partition) {
                                Some(offset) if offset!=fetch.offset=>fetch.offset=offset,
                                _=>
                                    // Caught up with the leader: sync the buffered prefix
                                    // and go back to tick cadence.
                                    {io.flush_replica(&fetch.topic,fetch.partition);break;}
                            }
                        }
                        key
                    });
                }
            }
            done=jobs.join_next(), if !jobs.is_empty()=> {
                if let Some(Ok(key))=done {inflight.remove(&key);}
            }
        }
    }
    jobs.abort_all();
    while jobs.join_next().await.is_some() {}
}

/// Resume transactions whose commit/abort decision reached disk but whose
/// markers did not. Runs forever; a transaction stays pending until markers and
/// offsets are applied, so a crash or a remote failure is retried, not redone
/// with a different outcome.
async fn txn_recovery_loop(node: Arc<Mutex<Node>>, stop: Arc<AtomicBool>, tick_ms: u64, tls: Option<Arc<TlsSuite>>) {
    // Decisions are rare and only pending after a failure, so this loop is idle
    // in steady state and deliberately slower than the Raft tick.
    let mut tick = tokio::time::interval(Duration::from_millis(tick_ms.max(500)));
    let mut last_log: Option<tokio::time::Instant> = None;
    loop {
        tick.tick().await;
        if stop.load(Ordering::Acquire) {
            break;
        }
        let jobs = {
            let mut guard = node.lock().await;
            if guard.is_halted() {
                break;
            }
            guard.pending_end_jobs()
        };
        for job in jobs {
            let mut failed = false;
            for marker in &job.targets {
                if let Err(error) = send_marker(marker, tls.as_deref().map(|suite| &suite.connector)).await {
                    let due = last_log.is_none_or(|at| at.elapsed() >= Duration::from_secs(5));
                    if due {
                        xlog_warn!("pending_marker_retry_failed", "id", job.transactional_id,
                            "topic", marker.topic, "partition", marker.partition, "addr", marker.addr,
                            "error", error);
                        last_log = Some(tokio::time::Instant::now());
                    }
                    failed = true;
                    break;
                }
            }
            if !failed {
                node.lock().await.finish_end(&job.transactional_id, &job.plan);
            }
        }
    }
}

/// Publishes offsets that become committed when the in-sync set shrinks. Without
/// this, an ISR change would only take effect on the next write.
async fn isr_watch_loop(io: Arc<DataPlane>, stop: Arc<AtomicBool>) {
    let mut changes = io.subscribe_routes();
    while changes.changed().await.is_ok() {
        if stop.load(Ordering::Acquire) || io.halted() {
            break;
        }
        io.refresh_high_watermarks();
    }
}

/// Delivers partition-leader ISR reports to the controller so a replica that
/// caught up can rejoin the in-sync set.
async fn isr_report_loop(node: Arc<Mutex<Node>>, stop: Arc<AtomicBool>, tick_ms: u64, tls: Option<Arc<TlsSuite>>) {
    let mut tick = tokio::time::interval(Duration::from_millis(tick_ms.max(100)));
    let mut last_log: Option<tokio::time::Instant> = None;
    loop {
        if stop.load(Ordering::Acquire) {
            break;
        }
        tick.tick().await;
        let job = {
            let mut guard = node.lock().await;
            if guard.is_halted() {
                break;
            }
            let reports = guard.isr_reports(now_ms());
            if reports.is_empty() {
                None
            } else {
                guard.controller_endpoint().map(|addr| (addr, reports))
            }
        };
        let Some((addr, reports)) = job else {
            continue;
        };
        for report in reports {
            if let Err(error) = send_isr_report(&addr, &report, tls.as_deref().map(|suite| &suite.connector)).await {
                let due = last_log.is_none_or(|at| at.elapsed() >= Duration::from_secs(5));
                if due {
                    xlog_warn!("isr_report_failed", "topic", report.topic,
                        "partition", report.partition, "addr", addr, "error", error);
                    last_log = Some(tokio::time::Instant::now());
                }
            }
        }
    }
}

async fn pump(node: &Arc<Mutex<Node>>, inflight: &Arc<Mutex<BTreeSet<i32>>>, tls: Option<Arc<TlsSuite>>) {
    let outbound = {
        let mut guard = node.lock().await;
        let outbound = guard.take_outbound();
        let mut ready = Vec::new();
        let mut busy = inflight.lock().await;
        for (peer, message) in outbound {
            if busy.contains(&peer) {
                continue;
            }
            let Some((host, port)) = guard.peer(peer) else { continue };
            busy.insert(peer);
            ready.push((peer, format!("{host}:{port}"), message));
        }
        ready
    };
    for (peer, addr, message) in outbound {
        let node = node.clone();
        let inflight = inflight.clone();
        let tls = tls.clone();
        tokio::spawn(async move {
            let result = raft_rpc(&addr, &message, tls.as_deref().map(|suite| &suite.connector)).await;
            inflight.lock().await.remove(&peer);
            match result {
                Ok(response) => {
                    node.lock().await.on_raft_response(response);
                }
                Err(_) => {}
            }
        });
    }
}

/// Connection-level client quota: a 1s rolling byte budget charged by
/// request and response frames. When the budget is spent the connection
/// sleeps out the remainder before the next request is served —
/// Kafka's throttle posture (delay, never drop). A zero limit disables
/// the tracker entirely; inter-broker connections never consult it
/// (fairness must not trade availability for replication).
struct Quota {
    limit: u64,
    window_start: std::time::Instant,
    charged: u64,
}

impl Quota {
    fn new(limit: u64) -> Self {
        Self { limit, window_start: std::time::Instant::now(), charged: 0 }
    }

    fn charge(&mut self, bytes: u64) {
        if self.limit == 0 {
            return;
        }
        let now = std::time::Instant::now();
        if now.duration_since(self.window_start) >= Duration::from_secs(1) {
            self.window_start = now;
            self.charged = 0;
        }
        self.charged += bytes;
    }

    /// How long this connection must wait before the next frame: the
    /// remainder of the window once the budget is spent (zero when the
    /// budget still has room).
    fn overrun(&self) -> Duration {
        if self.limit == 0 {
            return Duration::ZERO;
        }
        let elapsed = std::time::Instant::now().duration_since(self.window_start);
        if elapsed < Duration::from_secs(1) && self.charged >= self.limit {
            Duration::from_secs(1) - elapsed
        } else {
            Duration::ZERO
        }
    }

    /// Sleep out the remainder of the window once the budget is spent,
    /// then start a fresh window.
    async fn throttle(&mut self) {
        if self.limit == 0 {
            return;
        }
        let now = std::time::Instant::now();
        let elapsed = now.duration_since(self.window_start);
        if elapsed < Duration::from_secs(1) && self.charged >= self.limit {
            tokio::time::sleep(Duration::from_secs(1) - elapsed).await;
        }
        self.window_start = std::time::Instant::now();
        self.charged = 0;
    }
}

/// Principal-level quota: one shared 1s byte budget per authenticated
/// user across ALL their connections (a user cannot multiply their
/// budget by opening more connections). ANONYMOUS and unauthenticated
/// traffic stays on the per-connection tracker — anonymous connections
/// must not throttle each other. The lock is held only to charge and
/// compute the overrun; the sleep happens outside it.
pub(crate) struct PrincipalLedger {
    pub limit: u64,
    bins: std::sync::Mutex<std::collections::HashMap<String, Quota>>,
}

impl PrincipalLedger {
    fn new(limit: u64) -> Self {
        Self { limit, bins: std::sync::Mutex::new(Default::default()) }
    }

    async fn charge(&self, principal: &str, bytes: u64) {
        if self.limit == 0 {
            return;
        }
        let overrun = {
            let mut bins = self.bins.lock().expect("principal ledger lock");
            let bin = bins
                .entry(principal.to_string())
                .or_insert_with(|| Quota::new(self.limit));
            bin.charge(bytes);
            bin.overrun()
        };
        if !overrun.is_zero() {
            tokio::time::sleep(overrun).await;
        }
    }
}

/// Charge one frame to the quota source that applies: the shared
/// principal bin for authenticated users (its throttle sleeps inside
/// `charge`), the per-connection tracker otherwise.
async fn bill(
    ledger: Option<&Arc<PrincipalLedger>>,
    principal: Option<&str>,
    quota: &mut Quota,
    bytes: u64,
) {
    if let (Some(ledger), Some(name)) = (ledger, principal) {
        if name != "ANONYMOUS" {
            ledger.charge(name, bytes).await;
            return;
        }
    }
    quota.charge(bytes);
}

async fn serve<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    mut stream: S,
    node: Arc<Mutex<Node>>,
    io: Arc<DataPlane>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    inflight: Arc<Mutex<BTreeSet<i32>>>,
    sasl_users: Arc<Vec<(String, String)>>,
    sasl_scram_creds: Arc<std::collections::HashMap<String, crate::scram::ScramCredential>>,
    acl: Arc<crate::acl::AclTable>,
    quota_limit: u64,
    principal_ledger: Option<Arc<PrincipalLedger>>,
    tls: Option<Arc<TlsSuite>>,
) -> Result<(), BrokerError> {
    // Client quota tracker: charged per request/response frame, throttled
    // before the next request is served. The first frame classifies the
    // connection; inter-broker traffic never touches the tracker.
    let mut quota = Quota::new(quota_limit);
    let mut client_traffic = true;
    // SASL gate: an empty user table disables authentication entirely (the
    // passthrough default every existing test relies on). Non-empty gates
    // client connections; the first frame classifies inter-broker traffic
    // (Raft frames, ISR reports, replica fetches with replica_id >= 0),
    // which is exempt — same trust posture as Kafka's PLAINTEXT
    // inter-broker listener. The table is captured at accept time, so the
    // gate never touches the Node mutex (the data plane must stay
    // independent of it — see ordinary_produce_bypasses_node_mutex).
    let sasl_users = &sasl_users[..];
    let mut authenticated = sasl_users.is_empty() && sasl_scram_creds.is_empty();
    // Set on successful auth; the ACL gate consumes it. ANONYMOUS covers
    // the no-auth passthrough default.
    let mut principal = if authenticated { Some("ANONYMOUS".to_string()) } else { None };
    let mut sasl_mechanism: Option<String> = None;
    let mut scram_session: Option<crate::scram::ScramServer> = None;
    let mut classified = false;
    loop {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        let frame = tokio::select! {
            _ = notify.notified() => break,
            frame = read_frame(&mut stream) => frame,
        };
        let Ok(frame) = frame else { break };
        let Ok((header, consumed)) = decode_request_header(&frame) else {
            xlog_debug!("bad_request_header");
            break;
        };
        let body = &frame[consumed..];
        if !classified && !authenticated {
            classified = true;
            if header.api_key == RAFT || header.api_key == ISR_REPORT {
                authenticated = true;
                client_traffic = false;
            } else if header.api_key == FETCH
                && decode_fetch_request(body).is_ok_and(|req| req.replica_id >= 0)
            {
                authenticated = true;
                client_traffic = false;
            }
        }
        if client_traffic {
            // The throttle happens before the request is served, so a
            // client that spent its budget observes its next exchange
            // taking longer — nothing is dropped. Principal bins sleep
            // inside `charge`; the connection tracker throttles here.
            let shared = matches!(
                (principal_ledger.as_ref(), principal.as_deref()),
                (Some(_), Some(name)) if name != "ANONYMOUS"
            );
            bill(principal_ledger.as_ref(), principal.as_deref(), &mut quota, frame.len() as u64).await;
            if !shared {
                quota.throttle().await;
            }
        }
        if !authenticated {
            match header.api_key {
                API_VERSIONS => { /* served below; discovery stays open */ }
                SASL_HANDSHAKE => {
                    let response = match decode_sasl_handshake_request(header.api_version, body) {
                        Ok(req) => {
                            let mut mechanisms = Vec::new();
                            if !sasl_users.is_empty() {
                                mechanisms.push("PLAIN".to_string());
                            }
                            if !sasl_scram_creds.is_empty() {
                                mechanisms.push("SCRAM-SHA-256".to_string());
                            }
                            let code = if mechanisms.contains(&req.mechanism) { NONE } else { UNKNOWN_SASL_MECHANISM };
                            if code == NONE {
                                sasl_mechanism = Some(req.mechanism);
                            }
                            encode_sasl_handshake_response(
                                header.api_version,
                                &SaslHandshakeResponse { error_code: code, mechanisms },
                            )
                        }
                        Err(_) => break,
                    };
                    match response {
                        Ok(bytes) => {
                            if write_response(&mut stream, header.api_key, header.api_version,
                                header.correlation_id, &bytes).await.is_err() { break; }
                            continue;
                        }
                        Err(_) => break,
                    }
                }
                SASL_AUTHENTICATE => {
                    let response = match decode_sasl_authenticate_request(header.api_version, body) {
                        Ok(req) => {
                            let outcome = match sasl_mechanism.as_deref() {
                                Some("SCRAM-SHA-256") => scram_exchange(
                                    &sasl_scram_creds,
                                    scram_session.take(),
                                    &req.auth_bytes,
                                ),
                                _ => {
                                    // PLAIN and the degenerate no-handshake path
                                    // (clients that skip straight to auth).
                                    match sasl_plain_ok(&sasl_users, &req.auth_bytes) {
                                        Some(user) => SaslOutcome::Done(user),
                                        None => SaslOutcome::Failed,
                                    }
                                }
                            };
                            let (code, message, payload, done) = match outcome {
                                SaslOutcome::Done(user) => {
                                    principal = Some(user);
                                    (NONE, None, Vec::new(), true)
                                }
                                SaslOutcome::Signed(user, payload) => {
                                    principal = Some(user);
                                    (NONE, None, payload, true)
                                }
                                SaslOutcome::Continue(payload, session) => {
                                    scram_session = Some(session);
                                    (NONE, None, payload, false)
                                }
                                SaslOutcome::Failed => {
                                    (SASL_AUTHENTICATION_FAILED, Some("authentication failed".to_string()), Vec::new(), false)
                                }
                            };
                            encode_sasl_authenticate_response(
                                header.api_version,
                                &SaslAuthenticateResponse {
                                    error_code: code,
                                    error_message: message,
                                    auth_bytes: payload,
                                    session_lifetime_ms: 0,
                                },
                            )
                            .map(|bytes| (bytes, done))
                        }
                        Err(_) => break,
                    };
                    match response {
                        Ok((bytes, done)) => {
                            if write_response(&mut stream, header.api_key, header.api_version,
                                header.correlation_id, &bytes).await.is_err() { break; }
                            if done {
                                authenticated = true;
                            }
                            continue;
                        }
                        Err(_) => break,
                    }
                }
                _ => {
                    xlog_debug!("unauthenticated_close", "api", header.api_key);
                    break;
                }
            }
        }
        if !version_ok(header.api_key, header.api_version) && header.api_key != API_VERSIONS {
            xlog_debug!("connection_close", "api", header.api_key, "version", header.api_version);
            break;
        }
        if io.halted() { break; }
        // ACL gate: before any fast path or dispatch. ANONYMOUS covers the
        // no-auth passthrough default; with no file loaded this is a no-op.
        if let Some(denial) = authorize(
            &acl,
            principal.as_deref().unwrap_or("ANONYMOUS"),
            header.api_key,
            body,
        ) {
            if write_response(&mut stream, header.api_key, header.api_version,
                header.correlation_id, &denial).await.is_err() { break; }
            continue;
        }
        if header.api_key == PRODUCE && header.api_version == V_PRODUCE {
            let Ok(req) = decode_produce_request(body) else { break; };
            if DataPlane::handles(&req) {
                let response = io.produce(&req).await;
                if io.halted() { break; }
                if req.acks != 0 {
                    let bytes = xkafka_protocol::encode_produce_response(&response);
                    let ok = write_response(&mut stream, header.api_key, header.api_version,
                        header.correlation_id, &bytes).await.is_ok();
                    if client_traffic {
                        bill(principal_ledger.as_ref(), principal.as_deref(),
                            &mut quota, bytes.len() as u64).await;
                    }
                    if !ok { break; }
                }
                continue;
            }
        }
        if header.api_key == FETCH && header.api_version == V_FETCH {
            let Ok(req) = decode_fetch_request(body) else { break };
            // Session lifecycle: mint, advance, or refuse loudly (70/71)
            // so the client knows to rebuild with a full fetch. The session
            // also carries the cached partition set: incremental requests
            // only carry a diff, so the fetch runs on the merged set.
            let (session_id, session_error, effective_topics) =
                io.sessions.resolve(req.session_id, req.session_epoch, &req.topics);
            if session_error != NONE {
                let denial = xkafka_protocol::encode_fetch_response(&FetchResponse {
                    throttle_ms: 0,
                    error_code: session_error,
                    session_id,
                    topics: Vec::new(),
                });
                if write_response(&mut stream, header.api_key, header.api_version,
                    header.correlation_id, &denial).await.is_err() { break; }
                continue;
            }
            let eff_req = if effective_topics.len() == req.topics.len()
                && effective_topics.iter().zip(&req.topics)
                    .all(|(a, b)| a.name == b.name && a.partitions.len() == b.partitions.len())
            {
                &req
            } else {
                &FetchRequest { topics: effective_topics, ..req.clone() }
            };
            if !write_fetch(&mut stream, &io, &header, eff_req, &stop, &mut quota,
                principal_ledger.as_ref(), principal.as_deref(), session_id,
                client_traffic).await {
                break;
            }
            continue;
        }
        let action = {
            let mut guard = node.lock().await;
            dispatch(
                &mut guard,
                &acl,
                principal.as_deref().unwrap_or("ANONYMOUS"),
                header.api_key,
                header.api_version,
                body,
            )
        };
        pump(&node, &inflight, tls.as_ref().cloned()).await;
        match action {
            Action::Close => {
                xlog_debug!("dispatch_close", "api", header.api_key, "version", header.api_version);
                break;
            }
            Action::Silent => {}
            Action::Respond(bytes) => {
                if client_traffic {
                    bill(principal_ledger.as_ref(), principal.as_deref(),
                        &mut quota, bytes.len() as u64).await;
                }
                if write_response(&mut stream, header.api_key, header.api_version, header.correlation_id, &bytes).await.is_err() {
                    break;
                }
            }
            Action::Later(rx) => {
                // join/sync 的 pending park：rebalance 期间 leader 成员死亡时，幸存成员
                // 要等 session timeout 过期、重新晋升才有结果——硬 10s 断连会把客户端
                // 打进 Disconnect 重连循环，放大成消费停滞。拉长并容忍超时（回空错误而非断连）。
                let body = match tokio::time::timeout(Duration::from_secs(40), rx).await {
                    Ok(Ok(body)) => body,
                    Ok(Err(_)) | Err(_) => {
                        // 唤醒源消失（组被清）：回 REBALANCE_IN_PROGRESS 让客户端重试，不断连接
                        let _ = write_response(&mut stream, header.api_key, header.api_version,
                            header.correlation_id, &encode_pending_timeout(header.api_key)).await;
                        continue;

                    }
                };
                if client_traffic {
                    bill(principal_ledger.as_ref(), principal.as_deref(),
                        &mut quota, body.len() as u64).await;
                }
                if write_response(&mut stream, header.api_key, header.api_version, header.correlation_id, &body).await.is_err() {
                    break;
                }
            }
            Action::Markers(job) => {
                let mut failed = false;
                for marker in &job.targets {
                    if let Err(error) = send_marker(marker, tls.as_deref().map(|suite| &suite.connector)).await {
                        xlog_warn!("remote_marker_failed", "id", job.transactional_id,
                            "topic", marker.topic, "partition", marker.partition, "addr", marker.addr,
                            "error", error);
                        failed = true;
                        break;
                    }
                }
                let body = if failed {
                    encode_simple_error(&SimpleErrorResponse {
                        throttle_ms: 0,
                        error_code: INVALID_REQUEST,
                    })
                } else {
                    node.lock().await.finish_end(&job.transactional_id, &job.plan)
                };
                if client_traffic {
                    quota.charge(body.len() as u64);
                }
                if write_response(&mut stream, header.api_key, header.api_version, header.correlation_id, &body).await.is_err() {
                    break;
                }
            }
        }
    }
    Ok(())
}

async fn write_fetch<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    stream: &mut S,
    io: &Arc<DataPlane>,
    header: &RequestHeader,
    req: &FetchRequest,
    stop: &AtomicBool,
    quota: &mut Quota,
    ledger: Option<&Arc<PrincipalLedger>>,
    principal: Option<&str>,
    session_id: i32,
    client_traffic: bool,
) -> bool {
    if io.halted() || stop.load(Ordering::SeqCst) { return false; }
    let body = io.fetch_wait(req, session_id).await;
    if io.halted() || stop.load(Ordering::SeqCst) { return false; }
    if client_traffic {
        bill(ledger, principal, quota, body.len() as u64).await;
    }
    write_response(stream, header.api_key, header.api_version, header.correlation_id, &body)
        .await
        .is_ok()
}

/// The ACL verdict for one request: None passes; Some(bytes) is a fully
/// formed denial response for that API. Scope: resource-level on the data
/// plane (topic READ/WRITE) and the group plane (group READ), cluster-level
/// (ALTER) on management APIs — they answer with the generic error body,
/// so a rejected admin call surfaces as a parse failure on clients that
/// decode the full response shape. Describe-class and discovery APIs
/// (metadata, find_coordinator, list_groups, configs, describe_groups)
/// pass: names leak, data does not. Inter-broker frames never reach here.
fn authorize(
    acl: &crate::acl::AclTable,
    principal: &str,
    api: i16,
    body: &[u8],
) -> Option<Vec<u8>> {
    use crate::acl::{Kind, Operation};
    if acl.is_allow_all() {
        return None;
    }
    match api {
        PRODUCE => {
            let req = decode_produce_request(body).ok()?;
            let denied = req
                .topics
                .iter()
                .any(|topic| !acl.allows(principal, Kind::Topic, &topic.name, Operation::Write));
            denied.then(|| {
                let response = crate::data_plane::refused_produce(&req, TOPIC_AUTHORIZATION_FAILED);
                xkafka_protocol::encode_produce_response(&response)
            })
        }
        FETCH => {
            let req = decode_fetch_request(body).ok()?;
            let denied = req
                .topics
                .iter()
                .any(|topic| !acl.allows(principal, Kind::Topic, &topic.name, Operation::Read));
            denied.then(|| {
                let response = FetchResponse {
                    throttle_ms: 0,
                    error_code: 0,
                    session_id: 0,
                    topics: req
                        .topics
                        .iter()
                        .map(|topic| FetchResponseTopic {
                            name: topic.name.clone(),
                            partitions: topic
                                .partitions
                                .iter()
                                .map(|partition| FetchResponsePartition {
                                    partition: partition.partition,
                                    error_code: TOPIC_AUTHORIZATION_FAILED,
                                    high_watermark: -1,
                                    last_stable_offset: -1,
                                    log_start_offset: -1,
                                    aborted: Vec::new(),
                                    preferred_read_replica: -1,
                                    records: None,
                                })
                                .collect(),
                        })
                        .collect(),
                };
                xkafka_protocol::encode_fetch_response(&response)
            })
        }
        JOIN_GROUP | HEARTBEAT | LEAVE_GROUP | SYNC_GROUP | OFFSET_COMMIT | OFFSET_FETCH => {
            // group_id is the first compact-string field in every one of
            // these pinned (flexible) versions.
            let group = Decoder::new(body).read_compact_string().ok()?;
            let verdict = acl.allows(principal, Kind::Group, &group, Operation::Read);
            (!verdict).then(|| group_denied(api))
        }
        CREATE_TOPICS | DELETE_TOPICS | CREATE_PARTITIONS | ALTER_CONFIGS | DELETE_RECORDS
        | ALTER_REASSIGN_PARTITIONS | INIT_PRODUCER_ID | ADD_PARTITIONS_TO_TXN
        | ADD_OFFSETS_TO_TXN | END_TXN | TXN_OFFSET_COMMIT => {
            let denied = !acl.allows(principal, Kind::Cluster, "*", Operation::Alter);
            denied.then(|| encode_simple_error(&SimpleErrorResponse {
                throttle_ms: 0,
                error_code: CLUSTER_AUTHORIZATION_FAILED,
            }))
        }
        _ => None,
    }
}

/// Correctly-shaped GROUP_AUTHORIZATION_FAILED (87) bodies per group API.
fn group_denied(api: i16) -> Vec<u8> {
    let body = match api {
        JOIN_GROUP => encode_join_group_response(&JoinGroupResponse {
            throttle_ms: 0,
            error_code: GROUP_AUTHORIZATION_FAILED,
            generation_id: -1,
            protocol_name: String::new(),
            leader: String::new(),
            member_id: String::new(),
            members: Vec::new(),
        }),
        SYNC_GROUP => encode_sync_group_response(&SyncGroupResponse {
            throttle_ms: 0,
            error_code: GROUP_AUTHORIZATION_FAILED,
            assignment: Vec::new(),
        }),
        HEARTBEAT => encode_heartbeat_response(&HeartbeatResponse {
            throttle_ms: 0,
            error_code: GROUP_AUTHORIZATION_FAILED,
        }),
        LEAVE_GROUP => encode_leave_group_response(&LeaveGroupResponse {
            throttle_ms: 0,
            error_code: GROUP_AUTHORIZATION_FAILED,
            members: Vec::new(),
        }),
        OFFSET_COMMIT => encode_offset_commit_response(&OffsetCommitResponse {
            throttle_ms: 0,
            topics: Vec::new(),
        }),
        OFFSET_FETCH => encode_offset_fetch_response(&OffsetFetchResponse {
            throttle_ms: 0,
            groups: Vec::new(),
        }),
        _ => encode_simple_error(&SimpleErrorResponse {
            throttle_ms: 0,
            error_code: GROUP_AUTHORIZATION_FAILED,
        }),
    };
    body
}

fn dispatch(
    node: &mut Node,
    acl: &crate::acl::AclTable,
    principal: &str,
    api: i16,
    version: i16,
    body: &[u8],
) -> Action {
    if node.is_halted() {
        return Action::Close;
    }
    let action = dispatch_running(node, acl, principal, api, version, body);
    if node.is_halted() { Action::Close } else { action }
}

fn dispatch_running(
    node: &mut Node,
    acl: &crate::acl::AclTable,
    principal: &str,
    api: i16,
    version: i16,
    body: &[u8],
) -> Action {
    match api {
        API_VERSIONS => {
            let response_version = if version <= 0 { 0 } else { version.min(V_API_VERSIONS) };
            if decode_api_versions_request(version.min(V_API_VERSIONS).max(0), body).is_err() && version <= V_API_VERSIONS {
                return Action::Close;
            }
            match encode_api_versions_response(response_version, &broker_api_versions()) {
                Ok(bytes) => Action::Respond(bytes),
                Err(_) => Action::Close,
            }
        }
        PRODUCE if version == V_PRODUCE => match decode_produce_request(body) {
            Ok(req) => node.produce(&req),
            Err(error) => {
                xlog_debug!("produce_decode_error", "len", body.len(), "error", error);
                Action::Close
            }
        },
        LIST_OFFSETS if version == V_LIST_OFFSETS => match decode_list_offsets_request(body) {
            Ok(req) => Action::Respond(node.list_offsets(&req)),
            Err(_) => Action::Close,
        },
        METADATA if version == V_METADATA => match decode_metadata_request(body) {
            Ok(mut req) => {
                let gate = !acl.is_allow_all();
                if gate {
                    // Request side first: names this principal may not
                    // describe are dropped before auto-create can fire —
                    // an unauthorized ask must not leave a topic behind.
                    if let Some(topics) = req.topics.as_mut() {
                        topics.retain(|topic| match topic.name.as_deref() {
                            Some(name) => acl.allows(
                                principal,
                                crate::acl::Kind::Topic,
                                name,
                                crate::acl::Operation::Describe,
                            ),
                            None => true,
                        });
                    }
                }
                let mut bytes = node.metadata(&req);
                if gate {
                    // Response side: the full-list form has no request
                    // names to gate on; filter what goes back.
                    if let Ok(mut resp) = decode_metadata_response(&bytes) {
                        resp.topics.retain(|topic| match topic.name.as_deref() {
                            Some(name) => acl.allows(
                                principal,
                                crate::acl::Kind::Topic,
                                name,
                                crate::acl::Operation::Describe,
                            ),
                            None => true,
                        });
                        bytes = encode_metadata_response(&resp);
                    }
                }
                Action::Respond(bytes)
            }
            Err(_) => Action::Close,
        },
        OFFSET_COMMIT if version == V_OFFSET_COMMIT => match decode_offset_commit_request(body) {
            Ok(req) => node.offset_commit(&req, now_ms()),
            Err(_) => Action::Close,
        },
        OFFSET_FETCH if version == V_OFFSET_FETCH => match decode_offset_fetch_request(body) {
            Ok(req) => Action::Respond(node.offset_fetch(&req)),
            Err(_) => Action::Close,
        },
        FIND_COORDINATOR if version == V_FIND_COORDINATOR => match decode_find_coordinator_request(body) {
            Ok(req) => Action::Respond(node.find_coordinator(&req)),
            Err(_) => Action::Close,
        },
        JOIN_GROUP if version == V_JOIN_GROUP => match decode_join_group_request(body) {
            Ok(req) => node.join(&req, now_ms()),
            Err(_) => Action::Close,
        },
        HEARTBEAT if version == V_HEARTBEAT => match decode_heartbeat_request(body) {
            Ok(req) => Action::Respond(node.heartbeat(&req, now_ms())),
            Err(_) => Action::Close,
        },
        LEAVE_GROUP if version == V_LEAVE_GROUP => match decode_leave_group_request(body) {
            Ok(req) => Action::Respond(node.leave(&req, now_ms())),
            Err(_) => Action::Close,
        },
        SYNC_GROUP if version == V_SYNC_GROUP => match decode_sync_group_request(body) {
            Ok(req) => node.sync(&req, now_ms()),
            Err(_) => Action::Close,
        },
        DESCRIBE_GROUPS if version == V_DESCRIBE_GROUPS => match decode_describe_groups_request(body) {
            Ok(groups) => {
                if acl.is_allow_all() {
                    return Action::Respond(node.describe_groups(&groups));
                }
                // Denied groups answer AUTHORIZATION_FAILED instead of
                // their state — same shape the coordinator uses for
                // missing groups, so no roster knowledge leaks.
                let (allowed, denied): (Vec<String>, Vec<String>) = groups
                    .into_iter()
                    .partition(|group| {
                        acl.allows(principal, crate::acl::Kind::Group, group,
                            crate::acl::Operation::Describe)
                    });
                let mut bytes = node.describe_groups(&allowed);
                if !denied.is_empty() {
                    if let Ok(mut described) = decode_describe_groups_response(&bytes) {
                        described.extend(denied.into_iter().map(|group_id| DescribedGroup {
                            error_code: GROUP_AUTHORIZATION_FAILED,
                            group_id,
                            state: String::new(),
                            protocol_type: String::new(),
                            protocol_data: String::new(),
                            members: Vec::new(),
                        }));
                        bytes = encode_describe_groups_response(&described);
                    }
                }
                Action::Respond(bytes)
            }
            Err(_) => Action::Close,
        },
        LIST_GROUPS if version == V_LIST_GROUPS => {
            let bytes = node.list_groups();
            if acl.is_allow_all() {
                return Action::Respond(bytes);
            }
            // The group roster is itself protected data; retain only
            // groups this principal may describe.
            match decode_list_groups_response(&bytes) {
                Ok(mut groups) => {
                    groups.retain(|group| {
                        acl.allows(principal, crate::acl::Kind::Group, &group.group_id,
                            crate::acl::Operation::Describe)
                    });
                    Action::Respond(encode_list_groups_response(&groups))
                }
                Err(_) => Action::Close,
            }
        }
        CREATE_TOPICS if version == V_CREATE_TOPICS => match decode_create_topics_request(body) {
            Ok(req) => node.create_topics(&req),
            Err(_) => Action::Close,
        },
        DELETE_TOPICS if version == V_DELETE_TOPICS => match decode_delete_topics_request(body) {
            Ok(req) => Action::Respond(node.delete_topics(&req)),
            Err(_) => Action::Close,
        },
        DELETE_RECORDS if version == V_DELETE_RECORDS => match decode_delete_records_request(version, body) {
            Ok(req) => Action::Respond(node.delete_records(&req)),
            Err(_) => Action::Close,
        },
        DESCRIBE_CLUSTER if (0..=V_DESCRIBE_CLUSTER).contains(&version) => {
            match decode_describe_cluster_request(version, body) {
                Ok(_) => Action::Respond(node.describe_cluster(version)),
                Err(_) => Action::Close,
            }
        }
        ALTER_REASSIGN_PARTITIONS if version == V_ALTER_REASSIGN_PARTITIONS => {
            match decode_alter_reassign_partitions_request(version, body) {
                Ok(req) => Action::Respond(node.reassign_partitions(&req)),
                Err(_) => Action::Close,
            }
        }
        DESCRIBE_CONFIGS if version == V_DESCRIBE_CONFIGS => {
            match decode_describe_configs_request(body) {
                Ok(resource) => Action::Respond(node.describe_configs(&resource)),
                Err(_) => Action::Close,
            }
        }
        CREATE_PARTITIONS if version == V_CREATE_PARTITIONS => {
            match decode_create_partitions_request(body) {
                Ok(req) => Action::Respond(node.create_partitions(&req)),
                Err(_) => Action::Close,
            }
        }
        ALTER_CONFIGS if version == V_ALTER_CONFIGS => match decode_alter_configs_request(body) {
            Ok(req) => Action::Respond(node.alter_configs(&req)),
            Err(_) => Action::Close,
        },
        INIT_PRODUCER_ID if version == V_INIT_PRODUCER_ID => match decode_init_producer_id_request(body) {
            Ok(req) => Action::Respond(node.init_producer(&req)),
            Err(_) => Action::Close,
        },
        ADD_PARTITIONS_TO_TXN if version == V_ADD_PARTITIONS_TO_TXN => match decode_add_partitions_request(body) {
            Ok(req) => Action::Respond(node.add_partitions(&req)),
            Err(_) => Action::Close,
        },
        ADD_OFFSETS_TO_TXN if version == V_ADD_OFFSETS_TO_TXN => match decode_add_offsets_request(body) {
            Ok(req) => Action::Respond(node.add_offsets(&req.transactional_id, req.producer_id, req.producer_epoch, &req.group_id)),
            Err(_) => Action::Close,
        },
        END_TXN if version == V_END_TXN => match decode_end_txn_request(body) {
            Ok(req) => node.end_txn(&req),
            Err(_) => Action::Close,
        },
        TXN_OFFSET_COMMIT if version == V_TXN_OFFSET_COMMIT => match decode_txn_offset_commit_request(body) {
            Ok(req) => Action::Respond(node.txn_offset_commit(&req)),
            Err(_) => Action::Close,
        },
        RAFT if version == V_RAFT => match decode_raft_message(body) {
            Ok(message) => Action::Respond(encode_raft_response(&node.on_raft_request(message))),
            Err(_) => Action::Close,
        },
        ISR_REPORT if version == V_ISR_REPORT => match decode_isr_report(body) {
            Ok(report) => Action::Respond(encode_isr_report_response(node.on_isr_report(report))),
            Err(_) => Action::Close,
        },
        _ => Action::Close,
    }
}

/// Constant-time byte equality for SASL credential checks.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// PLAIN auth bytes: `authzid \0 authcid \0 passwd [\0]` (authzid ignored).
/// Every table entry is compared (no early exit) to avoid leaking which
/// prefix matched.
enum SaslOutcome {
    Done(String),
    /// Authentication finished; the payload is the SCRAM server-final.
    Signed(String, Vec<u8>),
    Continue(Vec<u8>, crate::scram::ScramServer),
    Failed,
}

/// One SASL_AUTHENTICATE exchange under SCRAM: the first call carries
/// client-first (-> server-first in auth_bytes, session kept for the
/// second round), the second carries client-final (-> server-final).
fn scram_exchange(
    creds: &std::collections::HashMap<String, crate::scram::ScramCredential>,
    session: Option<crate::scram::ScramServer>,
    payload: &[u8],
) -> SaslOutcome {
    use crate::scram::ScramServer;
    match session {
        None => {
            // client-first: `n,,n=user,r=cnonce`. Unknown users get a
            // decoy credential so the first exchange succeeds with a
            // real-shaped server-first — usernames cannot be enumerated
            // from response shapes; the second exchange always fails.
            let text = std::str::from_utf8(payload).ok();
            let username = text.and_then(|text| {
                text.strip_prefix("n,,")
                    .and_then(|bare| bare.split(',').next())
                    .and_then(|attr| attr.strip_prefix("n="))
            });
            let Some(username) = username else { return SaslOutcome::Failed };
            let decoy;
            let credential = match creds.get(username) {
                Some(credential) => credential,
                None => {
                    decoy = crate::scram::decoy_credential(username);
                    &decoy
                }
            };
            let nonce = crate::scram::fresh_nonce();
            match ScramServer::client_first(credential, payload, &nonce) {
                Ok((session, server_first)) => SaslOutcome::Continue(server_first, session),
                Err(_) => SaslOutcome::Failed,
            }
        }
        Some(session) => match session.client_final(payload) {
            Ok((username, server_final)) => SaslOutcome::Done(username).with_signature(server_final),
            Err(_) => SaslOutcome::Failed,
        },
    }
}

impl SaslOutcome {
    /// `Done` still owes the client the server-final (`v=...`) payload.
    fn with_signature(self, signature: Vec<u8>) -> SaslOutcome {
        match self {
            SaslOutcome::Done(user) => SaslOutcome::Signed(user, signature),
            other => other,
        }
    }
}

fn sasl_plain_ok(users: &[(String, String)], auth_bytes: &[u8]) -> Option<String> {
    let mut parts = auth_bytes.splitn(3, |byte| *byte == 0);
    let _authzid = parts.next();
    let (Some(user), Some(pass)) = (parts.next(), parts.next()) else {
        return None;
    };
    let pass = pass.strip_suffix(b"\0").unwrap_or(pass);
    let mut matched: Option<String> = None;
    for (name, secret) in users {
        if ct_eq(name.as_bytes(), user) & ct_eq(secret.as_bytes(), pass) {
            matched = Some(name.clone());
        }
    }
    matched
}

fn version_ok(api: i16, version: i16) -> bool {
    supported_apis().into_iter().any(|(key, min, max)| key == api && version >= min && version <= max)
}

async fn write_response<S: tokio::io::AsyncWrite + Unpin>(stream: &mut S, api: i16, version: i16, correlation: i32, body: &[u8]) -> Result<(), BrokerError> {
    let version = if api == API_VERSIONS { version.min(V_API_VERSIONS).max(0) } else { version };
    let framed = encode_response(api, version, correlation, body);
    stream.write_all(&framed).await.map_err(|e| BrokerError(e.to_string()))
}

async fn read_frame<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> Result<Vec<u8>, BrokerError> {
    let mut size_buf = [0u8; 4];
    stream.read_exact(&mut size_buf).await.map_err(|e| BrokerError(e.to_string()))?;
    let size = i32::from_be_bytes(size_buf);
    if !(0..=MAX_FRAME).contains(&size) {
        return Err(BrokerError(format!("frame {size}")));
    }
    let mut buf = vec![0u8; size as usize];
    stream.read_exact(&mut buf).await.map_err(|e| BrokerError(e.to_string()))?;
    Ok(buf)
}

async fn raft_rpc(
    addr: &str,
    message: &RaftMessage,
    tls: Option<&TlsConnector>,
) -> Result<xkafka_protocol::RaftResponse, BrokerError> {
    let mut stream = dial(addr, tls)
        .await
        .ok_or_else(|| BrokerError("raft connect failed".into()))?;
    let header = encode_request_header(&RequestHeader {
        api_key: RAFT,
        api_version: V_RAFT,
        correlation_id: 1,
        client_id: Some("xkafka-raft".into()),
    });
    let mut payload = header;
    payload.extend_from_slice(&encode_raft_message(message));
    stream.write_all(&frame(&payload)).await.map_err(|e| BrokerError(e.to_string()))?;
    let response = read_frame(&mut stream).await?;
    let (_correlation, body) = xkafka_protocol::decode_response_body(RAFT, V_RAFT, &response).map_err(|e| BrokerError(e.to_string()))?;
    decode_raft_response(body).map_err(|e| BrokerError(e.to_string()))
}

async fn send_isr_report(
    addr: &str,
    report: &IsrReport,
    tls: Option<&TlsConnector>,
) -> Result<(), BrokerError> {
    let mut stream = dial(addr, tls)
        .await
        .ok_or_else(|| BrokerError("isr report connect failed".into()))?;
    let header = encode_request_header(&RequestHeader {
        api_key: ISR_REPORT,
        api_version: V_ISR_REPORT,
        correlation_id: 1,
        client_id: Some("xkafka-isr".into()),
    });
    let mut payload = header;
    payload.extend_from_slice(&encode_isr_report(report));
    stream.write_all(&frame(&payload)).await.map_err(|e| BrokerError(e.to_string()))?;
    let response = read_frame(&mut stream).await?;
    let (_correlation, body) =
        xkafka_protocol::decode_response_body(ISR_REPORT, V_ISR_REPORT, &response).map_err(|e| BrokerError(e.to_string()))?;
    let error = decode_isr_report_response(body).map_err(|e| BrokerError(e.to_string()))?;
    if error == NONE {
        Ok(())
    } else {
        Err(BrokerError(format!("isr report rejected with {error}")))
    }
}

enum ReplicaBody {
    Records { raw: Vec<u8>, leader_hw: i64 },
    Diverged { leader_hw: i64 },
}

/// Replica-fetch connections kept across drain steps, keyed by partition.
///
/// The replication loop admits at most one drain job per `(topic, partition)`
/// (`inflight`), so a cached stream is held by a single job at a time and needs
/// no further coordination. Keying by partition rather than by address makes a
/// leader move visible: the stored address stops matching the planned leader and
/// the stream is dropped instead of being reused against the wrong node.
///
/// Reconnecting per fetch exhausted the ephemeral port range under continuous
/// replication (16K TIME_WAIT on macOS, `connect` failing with `os error 49`).
struct ReplicaConnections {
    idle: std::sync::Mutex<HashMap<(String, i32), (String, BoxStream)>>,
}

impl ReplicaConnections {
    fn new() -> Self {
        Self {
            idle: std::sync::Mutex::new(HashMap::new()),
        }
    }

    fn take(&self, fetch: &ReplicaFetch) -> Option<BoxStream> {
        let mut idle = self.idle.lock().unwrap_or_else(|error| error.into_inner());
        match idle.remove(&(fetch.topic.clone(), fetch.partition)) {
            Some((addr, stream)) if addr == fetch.addr => Some(stream),
            _ => None,
        }
    }

    fn put(&self, fetch: &ReplicaFetch, stream: BoxStream) {
        let mut idle = self.idle.lock().unwrap_or_else(|error| error.into_inner());
        idle.insert(
            (fetch.topic.clone(), fetch.partition),
            (fetch.addr.clone(), stream),
        );
    }

    /// Drops pooled streams for partitions no longer in the drain plan: topics
    /// that were deleted, partitions that moved their leader here, or drains
    /// halted by a divergence. Keeps the pool bounded by the live follower set
    /// instead of growing monotonically.
    fn retain(&self, keep: &BTreeSet<(String, i32)>) {
        let mut idle = self.idle.lock().unwrap_or_else(|error| error.into_inner());
        idle.retain(|key, _| keep.contains(key));
    }
}

async fn replica_fetch(conns: &ReplicaConnections, fetch: &ReplicaFetch, tls: Option<&TlsConnector>) -> Option<ReplicaBody> {
    let (mut stream, mut reused) = match conns.take(fetch) {
        Some(stream) => (stream, true),
        None => (connect_replica(fetch, tls).await?, false),
    };
    loop {
        match fetch_once(&mut stream, fetch).await {
            Ok(body) => {
                conns.put(fetch, stream);
                return Some(body);
            }
            Err(error) => {
                // A pooled stream may have been closed by a restarted leader; one
                // fresh-connect retry costs a single failed round trip instead of
                // a skipped drain step (and a 500ms stall on the dead socket).
                if reused {
                    reused = false;
                    if let Some(fresh) = connect_replica(fetch, tls).await {
                        stream = fresh;
                        continue;
                    }
                    return None;
                }
                xlog_warn!("replica_fetch_failed", "topic", fetch.topic,
                    "partition", fetch.partition, "addr", fetch.addr, "error", error);
                return None;
            }
        }
    }
}

async fn connect_replica(fetch: &ReplicaFetch, tls: Option<&TlsConnector>) -> Option<BoxStream> {
    match dial(&fetch.addr, tls).await {
        Some(stream) => Some(stream),
        None => {
            xlog_warn!("replica_fetch_failed", "topic", fetch.topic,
                "partition", fetch.partition, "addr", fetch.addr);
            None
        }
    }
}

/// One fetch round trip on an established stream. An `Err` means the stream
/// cannot be pooled again; `Ok` (including a divergence) leaves it usable.
async fn fetch_once(stream: &mut BoxStream, fetch: &ReplicaFetch) -> std::result::Result<ReplicaBody, String> {
    let request = FetchRequest {
        replica_id: fetch.follower_id,
        max_wait_ms: 50,
        min_bytes: 1,
        max_bytes: 4 * 1024 * 1024,
        isolation_level: 0,
        session_id: 0,
        session_epoch: -1,
        topics: vec![FetchTopic {
            name: fetch.topic.clone(),
            partitions: vec![FetchPartition {
                partition: fetch.partition,
                current_leader_epoch: fetch.leader_epoch,
                fetch_offset: fetch.offset,
                last_fetched_epoch: -1,
                log_start_offset: 0,
                partition_max_bytes: 4 * 1024 * 1024,
            }],
        }],
        rack_id: String::new(),
    };
    let header = encode_request_header(&RequestHeader {
        api_key: FETCH,
        api_version: V_FETCH,
        correlation_id: 1,
        client_id: Some("xkafka-replica".into()),
    });
    let mut payload = header;
    payload.extend_from_slice(&encode_fetch_request(&request));
    // The timeout must live inside the attempt: the drain loop's outer timeout
    // drops this future without unwinding, and a stream left mid-request cannot
    // be pooled again (writes into a closed peer buffer "succeed"; the read
    // hangs).
    let io_result = tokio::time::timeout(Duration::from_millis(500), async {
        stream
            .write_all(&frame(&payload))
            .await
            .map_err(|error| error.to_string())?;
        read_frame(&mut *stream)
            .await
            .map_err(|error| error.to_string())
    })
    .await;
    let response = match io_result {
        Ok(result) => result?,
        Err(_) => return Err("timeout".into()),
    };
    let (_correlation, body) = xkafka_protocol::decode_response_body(FETCH, V_FETCH, &response)
        .map_err(|_| "bad response".to_string())?;
    let decoded = xkafka_protocol::decode_fetch_response(body)
        .map_err(|_| "bad response".to_string())?;
    let partition = decoded
        .topics
        .first()
        .and_then(|topic| topic.partitions.first())
        .ok_or_else(|| "empty response".to_string())?;
    if partition.error_code == OFFSET_OUT_OF_RANGE {
        return Ok(ReplicaBody::Diverged {
            leader_hw: partition.high_watermark,
        });
    }
    if partition.error_code != 0 {
        return Err(format!("error_code={}", partition.error_code));
    }
    Ok(ReplicaBody::Records {
        raw: partition.records.clone().unwrap_or_default(),
        leader_hw: partition.high_watermark,
    })
}

async fn send_marker(marker: &crate::node::RemoteMarker, tls: Option<&TlsConnector>) -> Result<(), BrokerError> {
    let mut stream = tokio::time::timeout(
        Duration::from_secs(2),
        dial(&marker.addr, tls),
    )
    .await
    .map_err(|_| BrokerError(format!("marker connect timeout {}", marker.addr)))?
    .ok_or_else(|| BrokerError(format!("marker connect failed {}", marker.addr)))?;
    let body = encode_produce_request(&ProduceRequest {
        transactional_id: None,
        acks: 1,
        timeout_ms: 5_000,
        topics: vec![ProduceTopic {
            name: marker.topic.clone(),
            partitions: vec![ProducePartition {
                index: marker.partition,
                records: Some(marker.records.clone()),
            }],
        }],
    });
    let header = encode_request_header(&RequestHeader {
        api_key: PRODUCE,
        api_version: V_PRODUCE,
        correlation_id: 1,
        client_id: Some("xkafka-txn".into()),
    });
    let mut payload = header;
    payload.extend_from_slice(&body);
    stream.write_all(&frame(&payload)).await.map_err(|error| BrokerError(error.to_string()))?;
    let response = read_frame(&mut stream).await?;
    let (_correlation, raw) = xkafka_protocol::decode_response_body(PRODUCE, V_PRODUCE, &response)
        .map_err(|error| BrokerError(error.to_string()))?;
    let decoded = decode_produce_response(raw).map_err(|error| BrokerError(error.to_string()))?;
    let error_code = decoded
        .topics
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|partition| partition.error_code)
        .unwrap_or(INVALID_REQUEST);
    if error_code != NONE {
        return Err(BrokerError(format!("marker produce error {error_code}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use xkafka_protocol::{BEGIN_QUORUM_EPOCH, END_QUORUM_EPOCH, VOTE};

    #[tokio::test]
    async fn unsupported_quorum_apis_close() {
        let dir = std::env::temp_dir().join(format!("xkafka-vote-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("start");
        for api in [VOTE, BEGIN_QUORUM_EPOCH, END_QUORUM_EPOCH] {
            let mut stream = TcpStream::connect(("127.0.0.1", broker.port())).await.expect("connect");
            let header = encode_request_header(&RequestHeader {
                api_key: api,
                api_version: 0,
                correlation_id: 1,
                client_id: Some("x".into()),
            });
            stream.write_all(&frame(&header)).await.expect("write");
            let mut buf = [0u8; 8];
            let read = stream.read(&mut buf).await;
            assert!(
                matches!(read, Ok(0) | Err(_)),
                "api {api} stayed open: {read:?} bytes {buf:?}"
            );
        }
        broker.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ordinary_produce_bypasses_node_mutex() {
        let dir = std::env::temp_dir().join(format!("xkafka-node-independent-{}", uuid::Uuid::new_v4()));
        let broker = Broker::start(BrokerConfig::new(1, &dir)).await.unwrap();
        let mut client = xkafka_client::Client::connect(&format!("127.0.0.1:{}", broker.port())).await.unwrap();
        client.create_topic("topic", 1, 1).await.unwrap();
        let mut stream = TcpStream::connect(("127.0.0.1", broker.port())).await.unwrap();
        let mut payload = encode_request_header(&RequestHeader { api_key: PRODUCE, api_version: V_PRODUCE,
            correlation_id: 1, client_id: Some("isolation-test".into()) });
        let raw = xkafka_protocol::encode_batch(&xkafka_protocol::RecordBatch::new(vec![xkafka_protocol::Record {
            timestamp_delta: 0, offset_delta: 0, key: None, value: Some(b"x".to_vec()), headers: vec![] }])).unwrap();
        payload.extend_from_slice(&encode_produce_request(&ProduceRequest { transactional_id: None, acks: 1, timeout_ms: 1000,
            topics: vec![ProduceTopic { name: "topic".into(), partitions: vec![ProducePartition { index: 0, records: Some(raw) }] }] }));
        let node = broker.node.lock().await;
        stream.write_all(&frame(&payload)).await.unwrap();
        let response = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut stream)).await;
        drop(node);
        let response = response.expect("data request waited for global Node mutex").unwrap();
        let (_, body) = xkafka_protocol::decode_response_body(PRODUCE, V_PRODUCE, &response).unwrap();
        assert_eq!(decode_produce_response(body).unwrap().topics[0].partitions[0].error_code, NONE);
        broker.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn replica_fetch_fixture(topic: &str, partition: i32, addr: &str) -> ReplicaFetch {
        ReplicaFetch {
            follower_id: 2,
            leader_id: 1,
            addr: addr.to_string(),
            topic: topic.to_string(),
            partition,
            offset: 0,
            leader_epoch: 0,
        }
    }

    #[tokio::test]
    async fn replica_fetch_reuses_one_connection_for_consecutive_drains() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = accepted.clone();
        let leader = tokio::spawn(async move {
            // Serve three fetches on a single accepted connection. A client that
            // reconnected would sit in the accept backlog with nobody serving it
            // and time out, so this asserts reuse rather than just responses.
            let (mut stream, _) = listener.accept().await.unwrap();
            counter.fetch_add(1, Ordering::SeqCst);
            for _ in 0..3 {
                let request = read_frame(&mut stream).await.unwrap();
                let (header, _) = xkafka_protocol::decode_request_header(&request).unwrap();
                let body = xkafka_protocol::encode_fetch_response(&xkafka_protocol::FetchResponse {
                    throttle_ms: 0,
                    error_code: 0,
                    session_id: 0,
                    topics: vec![xkafka_protocol::FetchResponseTopic {
                        name: "replica-reuse".into(),
                        partitions: vec![xkafka_protocol::FetchResponsePartition {
                            partition: 0,
                            error_code: 0,
                            high_watermark: 0,
                            last_stable_offset: 0,
                            log_start_offset: 0,
                            aborted: Vec::new(),
                            preferred_read_replica: -1,
                            records: None,
                        }],
                    }],
                });
                // `encode_response` already includes the length prefix.
                let response =
                    xkafka_protocol::encode_response(FETCH, V_FETCH, header.correlation_id, &body);
                stream.write_all(&response).await.unwrap();
            }
        });
        let conns = ReplicaConnections::new();
        let fetch = replica_fetch_fixture("replica-reuse", 0, &addr);
        for round in 0..3 {
            assert!(
                replica_fetch(&conns, &fetch, None).await.is_some(),
                "drain {round} must use the pooled connection"
            );
        }
        leader.await.unwrap();
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "consecutive drains must not open new replica connections"
        );
    }

    #[tokio::test]
    async fn replica_connection_is_dropped_when_the_leader_moves() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let placeholder_addr = listener.local_addr().unwrap().to_string();
        let conns = ReplicaConnections::new();
        let old = replica_fetch_fixture("moved", 3, &placeholder_addr);
        let stream = TcpStream::connect(&placeholder_addr).await.unwrap();
        conns.put(&old, Box::new(stream));
        assert!(
            conns.take(&old).is_some(),
            "the cached stream is handed out for the same leader"
        );
        let stream = TcpStream::connect(&placeholder_addr).await.unwrap();
        conns.put(&old, Box::new(stream));

        let moved = replica_fetch_fixture("moved", 3, "127.0.0.1:1");
        assert!(
            conns.take(&moved).is_none(),
            "a stream opened against the old leader must not serve a new one"
        );
        assert!(
            conns.take(&old).is_none(),
            "the stale stream is dropped instead of being resurrected for the old address"
        );
        drop(listener);
    }

    /// The drain plan is the source of truth for which follower connections are
    /// worth keeping: a deleted topic, a partition whose leader moved here, or
    /// a drain halted by divergence all leave the plan, and their pooled
    /// streams must go with it instead of accumulating forever.
    #[tokio::test]
    async fn replica_pool_is_pruned_to_the_drain_plan() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conns = ReplicaConnections::new();
        let kept = replica_fetch_fixture("live", 0, &addr);
        let pruned = replica_fetch_fixture("deleted", 0, &addr);
        let stream = TcpStream::connect(&addr).await.unwrap();
        conns.put(&kept, Box::new(stream));
        let stream = TcpStream::connect(&addr).await.unwrap();
        conns.put(&pruned, Box::new(stream));

        let mut plan = std::collections::BTreeSet::new();
        plan.insert(("live".to_string(), 0));
        conns.retain(&plan);

        assert!(
            conns.take(&kept).is_some(),
            "a partition still in the plan keeps its pooled stream"
        );
        assert!(
            conns.take(&pruned).is_none(),
            "a partition that left the plan loses its pooled stream"
        );
        drop(listener);
    }
}

/// pending join/sync 的 park 超时兜底：按 API 回 REBALANCE_IN_PROGRESS（不断连接）。
fn encode_pending_timeout(api_key: i16) -> Vec<u8> {
    match api_key {
        JOIN_GROUP => encode_join_group_response(&JoinGroupResponse {
            throttle_ms: 0, error_code: REBALANCE_IN_PROGRESS, generation_id: -1,
            protocol_name: String::new(), leader: String::new(), member_id: String::new(),
            members: Vec::new(),
        }),
        SYNC_GROUP => encode_sync_group_response(&SyncGroupResponse {
            throttle_ms: 0, error_code: REBALANCE_IN_PROGRESS, assignment: Vec::new(),
        }),
        HEARTBEAT => encode_heartbeat_response(&HeartbeatResponse { throttle_ms: 0, error_code: REBALANCE_IN_PROGRESS }),
        _ => Vec::new(), // 其余 API 不会 park
    }
}
