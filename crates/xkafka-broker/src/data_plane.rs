//! Independent partition I/O for nontransactional Produce and Fetch.
use std::collections::BTreeMap;
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex, OwnedSemaphorePermit, RwLock as AsyncRwLock, Semaphore};
use tokio::task::JoinHandle;
use xkafka_protocol::*;
use xkafka_storage::{Log, StorageError};

use crate::routing::{Key, Route, Routes, StopSignal};

struct Write {
    raw: Vec<u8>,
    reply: oneshot::Sender<(ProduceResponsePartition, i64)>,
    _budget: OwnedSemaphorePermit,
}
#[derive(Clone)]
struct Worker {
    tx: mpsc::Sender<Write>,
    epoch: i32,
    gate: Arc<Mutex<()>>,
}

/// Broker-level disk headroom guard for the produce path. Real probes
/// call statvfs on the data root at most once per window and cache the
/// verdict in atomics — the produce path cannot pay a syscall per
/// request. A probe failure reads as "headroom ok": the reserve is
/// protection, not a kill switch.
pub(crate) struct DiskGate {
    root: std::path::PathBuf,
    reserve: u64,
    /// u64::MAX = probe the real filesystem; any other value is a forced
    /// available-byte count (test hook, bypasses the cache).
    probe: std::sync::atomic::AtomicU64,
    ok: std::sync::atomic::AtomicBool,
    checked_ms: std::sync::atomic::AtomicU64,
}

const DISK_PROBE_INTERVAL_MS: u64 = 500;

impl DiskGate {
    pub fn new(root: std::path::PathBuf, reserve: u64) -> Self {
        Self {
            root,
            reserve,
            probe: std::sync::atomic::AtomicU64::new(u64::MAX),
            ok: std::sync::atomic::AtomicBool::new(true),
            checked_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn headroom_ok(&self) -> bool {
        let forced = self.probe.load(Ordering::Relaxed);
        if forced != u64::MAX {
            return forced > self.reserve;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0);
        if now.saturating_sub(self.checked_ms.load(Ordering::Relaxed)) < DISK_PROBE_INTERVAL_MS {
            return self.ok.load(Ordering::Relaxed);
        }
        let ok = match available_bytes(&self.root) {
            Some(bytes) => bytes > self.reserve,
            None => true,
        };
        self.ok.store(ok, Ordering::Relaxed);
        self.checked_ms.store(now, Ordering::Relaxed);
        ok
    }

    /// Force the available-byte count seen by the gate (test hook).
    #[doc(hidden)]
    #[allow(dead_code)]
    pub fn set_probe(&self, bytes: u64) {
        self.probe.store(bytes, Ordering::Relaxed);
    }
}

fn available_bytes(root: &std::path::Path) -> Option<u64> {
    fs4::free_space(root).ok()
}

/// Incremental fetch session lifecycle: sessions are minted, epochs
/// advance, and stale references fail loudly with the protocol's error
/// codes so clients can rebuild.
///
/// Sessions also carry the **cached partition set** (真 Kafka 语义)：
/// a full fetch installs the complete set; an incremental request
/// carries only the *diff* (often an empty topic list), and the broker
/// must serve the merged set — kafka-clients sends exactly that shape,
/// so a session without a cache would answer empty forever.
#[derive(Default)]
pub(crate) struct FetchSessions {
    next_id: std::sync::atomic::AtomicI32,
    entries: std::sync::Mutex<std::collections::HashMap<i32, Session>>,
}

/// One live fetch session: epoch plus the merged per-partition state.
/// The cache stores each partition's last-seen `FetchPartition` (offset,
/// max bytes, …): an incremental request only carries the diff, and the
/// broker serves unchanged partitions from the cache — exactly 真 Kafka.
struct Session {
    epoch: i32,
    partitions: std::collections::BTreeMap<String, std::collections::BTreeMap<i32, xkafka_protocol::FetchPartition>>,
}

/// Rebuild the effective topic set from a session's cached partitions.
fn effective_from(
    partitions: &std::collections::BTreeMap<String, std::collections::BTreeMap<i32, xkafka_protocol::FetchPartition>>,
) -> Vec<xkafka_protocol::FetchTopic> {
    partitions
        .iter()
        .map(|(name, parts)| xkafka_protocol::FetchTopic {
            name: name.clone(),
            partitions: parts.values().cloned().collect(),
        })
        .collect()
}

/// Cap on live sessions; beyond it the table resets wholesale. A fetch
/// session is rebuildable from one full request, so eviction is cheap
/// recovery, not data loss.
const FETCH_SESSION_CAP: usize = 1024;
/// The client asks for a full (session-rebuilding) fetch.
const FULL_FETCH_EPOCH: i32 = -1;

impl FetchSessions {
    /// Resolve one request's (session_id, epoch) against its cached
    /// partition set. `topics` is the request's topic list (full set for
    /// a full fetch, diff for an incremental one). Returns the session
    /// id, an error code (NONE, 70 unknown id, 71 stale epoch), and the
    /// effective topic set to fetch.
    pub(crate) fn resolve(
        &self,
        requested: i32,
        epoch: i32,
        topics: &[xkafka_protocol::FetchTopic],
    ) -> (i32, i16, Vec<xkafka_protocol::FetchTopic>) {
        use std::sync::atomic::Ordering;
        use std::collections::BTreeMap;
        use std::collections::BTreeSet;
        if requested == 0 {
            // The full-fetch form mints a fresh session with the full set.
            let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
            let mut entries = self.entries.lock().expect("fetch sessions lock");
            if entries.len() >= FETCH_SESSION_CAP {
                entries.clear();
            }
            let mut partitions: BTreeMap<String, BTreeMap<i32, xkafka_protocol::FetchPartition>> = BTreeMap::new();
            for topic in topics {
                let set = partitions.entry(topic.name.clone()).or_default();
                for part in &topic.partitions {
                    set.insert(part.partition, part.clone());
                }
            }
            let effective = effective_from(&partitions);
            entries.insert(id, Session { epoch: 0, partitions });
            return (id, NONE, effective);
        }
        let mut entries = self.entries.lock().expect("fetch sessions lock");
        let Some(session) = entries.get_mut(&requested) else {
            return (requested, FETCH_SESSION_ID_NOT_FOUND, Vec::new());
        };
        if epoch == FULL_FETCH_EPOCH {
            // Rebuild: replace the cached set with the request's full set.
            session.epoch = 0;
            session.partitions.clear();
            for topic in topics {
                let set = session.partitions.entry(topic.name.clone()).or_default();
                for part in &topic.partitions {
                    set.insert(part.partition, part.clone());
                }
            }
            let effective = effective_from(&session.partitions);
            return (requested, NONE, effective);
        }
        // kafka-clients（官方 Java/Rust 客户端）在建立会话后的首个增量请求带
        // epoch=1，此后每收到一次成功响应自增。session 铸造时存 0，因此接受
        // current+1（即首增量 1、其后递增），与真 Kafka 的递增语义一致。
        if epoch != session.epoch + 1 {
            return (requested, INVALID_FETCH_SESSION_EPOCH, Vec::new());
        }
        session.epoch = epoch;
        // Incremental: merge the diff. A topic listed with an empty
        // partition list removes its partitions from the session.
        for topic in topics {
            if topic.partitions.is_empty() {
                session.partitions.remove(&topic.name);
                continue;
            }
            let set = session.partitions.entry(topic.name.clone()).or_default();
            for part in &topic.partitions {
                set.insert(part.partition, part.clone());
            }
        }
        let effective = effective_from(&session.partitions);
        (requested, NONE, effective)
    }
}

pub(crate) struct DataPlane {
    id: i32,
    routes: Routes,
    pub(crate) sessions: FetchSessions,
    halted: Arc<StopSignal>,
    stopped: Arc<StopSignal>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    activity: AsyncRwLock<()>,
    workers: Mutex<BTreeMap<Key, Worker>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Low-latency mode: produce appends inline on the connection task (no
    /// coalescing window, no worker hop; pairs with `Mapped` persistence) and
    /// fetch spins briefly before falling back to watch-based parking.
    low_latency: bool,
    /// Cap on concurrent blocking I/O tasks. Kept next to the semaphore so
    /// shutdown can take all permits and the idle check can compare against it.
    io_slots: u32,
    /// Disk headroom gate for the produce path. See `DiskGate`.
    pub(crate) disk: DiskGate,
}

const QUEUED_KIB: usize = 256 * 1024;
const GROUP_LIMIT: usize = 64;
const GROUP_BYTES: usize = 1024 * 1024;
/// How long a low-latency fetch spins before parking on the watch channel.
const FETCH_SPIN: Duration = Duration::from_micros(200);

/// A broker-level refusal answers every partition with the same code and
/// touches nothing: no append, no offset handed out.
pub(crate) fn refused_produce(req: &ProduceRequest, error_code: i16) -> ProduceResponse {
    ProduceResponse {
        throttle_ms: 0,
        topics: req
            .topics
            .iter()
            .map(|topic| ProduceResponseTopic {
                name: topic.name.clone(),
                partitions: topic
                    .partitions
                    .iter()
                    .map(|part| produce_error(part.index, error_code))
                    .collect(),
            })
            .collect(),
    }
}

pub(crate) fn produce_error(index: i32, error_code: i16) -> ProduceResponsePartition {
    ProduceResponsePartition {
        index,
        error_code,
        base_offset: -1,
        log_append_time_ms: -1,
        log_start_offset: 0,
        error_message: None,
    }
}
fn refresh_hw(log: &mut Log, route: &Route, id: i32) -> xkafka_storage::Result<()> {
    let leo = log.leo();
    let others: Vec<_> = route
        .isr
        .iter()
        .copied()
        .filter(|peer| *peer != id)
        .collect();
    let hw = if others.iter().any(|peer| !log.follower_noted(*peer)) {
        log.high_watermark().min(leo)
    } else {
        others
            .iter()
            .fold(leo, |hw, peer| hw.min(log.follower_end(*peer)))
    };
    log.set_high_watermark(hw.max(log.high_watermark()))
}

async fn wait_for_change(
    updates: &mut [tokio::sync::watch::Receiver<()>],
    deadline: tokio::time::Instant,
) {
    use std::future::Future;
    // Poll all subscriptions in this task; no spawned task per partition/waiter.
    let mut changes: Vec<_> = updates
        .iter_mut()
        .map(|receiver| Box::pin(receiver.changed()))
        .collect();
    let changed = std::future::poll_fn(|cx| {
        for change in &mut changes {
            if change.as_mut().poll(cx).is_ready() {
                return std::task::Poll::Ready(());
            }
        }
        std::task::Poll::Pending
    });
    let _ = tokio::time::timeout_at(deadline, changed).await;
}

impl DataPlane {
    pub fn new(
        id: i32,
        routes: Routes,
        halted: Arc<StopSignal>,
        low_latency: bool,
        io_slots: u32,
        disk: DiskGate,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            routes,
            sessions: Default::default(),
            halted,
            disk,
            stopped: Arc::new(StopSignal::new(false)),
            slots: Arc::new(Semaphore::new(io_slots.max(1) as usize)),
            bytes: Arc::new(Semaphore::new(QUEUED_KIB)),
            activity: AsyncRwLock::new(()),
            workers: Mutex::new(BTreeMap::new()),
            tasks: Mutex::new(Vec::new()),
            low_latency,
            io_slots: io_slots.max(1),
        })
    }
    pub fn halted(&self) -> bool {
        self.halted.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire)
    }
    pub fn subscribe_routes(&self) -> tokio::sync::watch::Receiver<()> {
        self.routes.subscribe()
    }
    /// Current end offset of a followed partition. The replication loop chains
    /// its next fetch from this, so applying data and reporting the new offset
    /// to the leader happen back to back instead of a tick apart.
    pub(crate) fn replica_offset(&self, topic: &str, partition: i32) -> Option<i64> {
        let routes = self.routes.read().expect("routes poisoned");
        routes
            .get(&(topic.to_string(), partition))
            .map(|route| route.log.with_log(|log| Ok(log.leo())).ok())
            .flatten()
    }
    /// Flush a followed partition's buffered replica appends to disk.
    pub(crate) fn flush_replica(&self, topic: &str, partition: i32) {
        let routes = self.routes.read().expect("routes poisoned");
        if let Some(route) = routes.get(&(topic.to_string(), partition)) {
            let _ = route.log.with_log(|log| log.flush());
        }
    }
    /// Recompute the high watermark from the current in-sync set. A shrinking ISR
    /// can commit offsets that a missing replica was blocking, so readers must not
    /// wait for the next write to see them.
    pub fn refresh_high_watermarks(&self) {
        let Ok(routes) = self.routes.read() else {
            return;
        };
        let id = self.id;
        for route in routes.values().filter(|route| route.leader == id) {
            let _ = route.log.with_log(|log| refresh_hw(log, route, id));
        }
    }
    pub fn handles(req: &ProduceRequest) -> bool {
        req.transactional_id.is_none()
            && req.topics.iter().all(|topic| {
                topic.partitions.iter().all(|part| {
                    part.records
                        .as_deref()
                        .map(|raw| {
                            decode_batches(raw).is_ok_and(|batches| {
                                batches.iter().all(|batch| {
                                    !batch.is_transactional()
                                        && !batch.is_control()
                                })
                            })
                        })
                        .unwrap_or(true)
                })
            })
    }
    fn route(&self, key: &Key) -> std::result::Result<Route, i16> {
        let routes = self.routes.read().map_err(|_| INVALID_REQUEST)?;
        let route = routes.get(key).ok_or(UNKNOWN_TOPIC_OR_PARTITION)?;
        if route.leader != self.id {
            return Err(NOT_LEADER_OR_FOLLOWER);
        }
        Ok(route.clone())
    }
    async fn worker(&self, key: &Key, route: &Route) -> Worker {
        let mut workers = self.workers.lock().await;
        if let Some(worker) = workers.get(key).filter(|worker|worker.epoch==route.epoch) {
            return worker.clone();
        }
        let (tx, mut rx) = mpsc::channel::<Write>(64);
        let gate = workers.get(key).map(|worker|worker.gate.clone()).unwrap_or_else(||Arc::new(Mutex::new(())));
        let worker = Worker {
            tx,
            epoch: route.epoch,
            gate: gate.clone(),
        };
        let route = route.clone();
        let slots = self.slots.clone();
        let halted = self.halted.clone();
        let id = self.id;
        let partition = key.1;
        let key = key.clone();
        let worker_key = key.clone();
        let routes = self.routes.clone();
        let task = tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
            let mut size = first.raw.len();
            let mut group = vec![first];
            // Nagle-style coalescing: ship as soon as the group is full,
            // wait at most 1ms when it is not, and wake the moment a
            // queued request arrives — never sleep with a full bus.
            while group.len() < GROUP_LIMIT && size < GROUP_BYTES {
                let Ok(next) = rx.try_recv() else {
                    break;
                };
                size += next.raw.len();
                group.push(next);
            }
            if group.len() < GROUP_LIMIT && size < GROUP_BYTES {
                let window = tokio::time::sleep(Duration::from_millis(1));
                tokio::pin!(window);
                loop {
                    tokio::select! {
                        _ = &mut window => break,
                        next = rx.recv() => match next {
                            Some(next) => {
                                size += next.raw.len();
                                group.push(next);
                                if group.len() >= GROUP_LIMIT || size >= GROUP_BYTES {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            }
                let guard = gate.clone().lock_owned().await;
                let permit = slots
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("I/O semaphore open");
                let route = route.clone();
                let halted_task = halted.clone();
                let routes=routes.clone();let key=worker_key.clone();
                let result = tokio::task::spawn_blocking(move || {
                    let (_guard, _permit) = (guard, permit);
                    if halted_task.load(Ordering::Acquire) {
                        return;
                    }
                    let routing=routes.read().expect("routes poisoned");
                    let live=match routing.get(&key) {
                        Some(live) if live.leader==id && live.epoch==route.epoch => live.clone(),
                        _ => {for item in group {let _=item.reply.send((produce_error(partition,NOT_LEADER_OR_FOLLOWER),0));}return;}
                    };
                    let route=live;
                    let result = route.log.with_log(|log| {
                        let mut responses = Vec::with_capacity(group.len());
                        for item in &group {
                            responses.push(match log.append_idempotent_buffered(&item.raw, route.epoch) {
                                Ok(appended) => Ok(appended),
                                Err(StorageError::Producer(code)) => Err(code),
                                Err(StorageError::Protocol(_)) => Err(INVALID_REQUEST),
                                Err(error) => return Err(error),
                            });
                        }
                        log.flush()?;
                        refresh_hw(log, &route, id)?;
                        Ok(responses)
                    });
                    match result {
                        Ok(responses) => {
                            for (item, appended) in group.into_iter().zip(responses) {
                                let appended = match appended { Ok(appended) => appended, Err(code) => {let _=item.reply.send((produce_error(partition,code),0));continue;} };
                                let _ = item.reply.send((ProduceResponsePartition {
                                    index: partition,
                                    error_code: NONE,
                                    base_offset: appended.base_offset,
                                    log_append_time_ms: -1,
                                    log_start_offset: appended.log_start_offset,
                                    error_message: None,
                                }, appended.last_offset+1));
                            }
                        }
                        Err(error) => {
                            halted_task.store(true, Ordering::Release);
                            xlog_error!("partition_write_failed", "error", error);
                        }
                    }
                })
                .await;
                if result.is_err() {
                    halted.store(true, Ordering::Release);
                }
            }
        });
        self.tasks.lock().await.push(task);
        workers.insert(key.clone(), worker.clone());
        worker
    }

    /// Low-latency produce: append on the calling task under the partition
    /// gate and return immediately. No coalescing window, no worker hop, no
    /// blocking pool — with `Mapped` persistence a confirmation is a memcpy.
    async fn produce_inline(
        &self,
        key: &Key,
        route: &Route,
        raw: Vec<u8>,
        budget: OwnedSemaphorePermit,
        index: i32,
        acks: i16,
        deadline: tokio::time::Instant,
    ) -> ProduceResponsePartition {
        let worker = self.worker(key, route).await;
        // The gate must be released before waiting for replication: the fetch
        // path (including follower pulls) takes the same gate, so holding it
        // across `wait_for_replication` would deadlock the replication.
        let outcome = {
            let _gate = worker.gate.lock().await;
            route.log.with_log(|log| {
                let appended = match log.append_idempotent_buffered(&raw, route.epoch) {
                    Ok(appended) => appended,
                    Err(StorageError::Producer(code)) => return Ok((produce_error(index, code), 0)),
                    Err(StorageError::Protocol(_)) => {
                        return Ok((produce_error(index, INVALID_REQUEST), 0))
                    }
                    Err(error) => return Err(error),
                };
                let required = appended.last_offset + 1;
                log.flush()?;
                refresh_hw(log, route, self.id)?;
                Ok((
                    ProduceResponsePartition {
                        index,
                        error_code: NONE,
                        base_offset: appended.base_offset,
                        log_append_time_ms: -1,
                        log_start_offset: appended.log_start_offset,
                        error_message: None,
                    },
                    required,
                ))
            })
        };
        drop(budget);
        match outcome {
            Ok((mut partition, required)) => {
                if partition.error_code == NONE && acks == -1 && required > 0 {
                    partition.error_code = self
                        .wait_for_replication(key, route, required, deadline)
                        .await;
                }
                partition
            }
            Err(error) => {
                self.halted.store(true, Ordering::Release);
                xlog_error!("partition_write_failed", "error", error);
                produce_error(index, INVALID_REQUEST)
            }
        }
    }

    pub async fn produce(&self, req: &ProduceRequest) -> ProduceResponse {
        if !self.disk.headroom_ok() {
            // One line per probe window, not per request.
            xlog_warn!("disk_headroom_refusing_produce");
            return refused_produce(req, KAFKA_STORAGE_ERROR);
        }
        let _activity = self.activity.read().await;
        let deadline=tokio::time::Instant::now()+Duration::from_millis(req.timeout_ms.max(0) as u64);
        let mut topics = Vec::new();
        for topic in &req.topics {
            let mut partitions = Vec::new();
            for part in &topic.partitions {
                let key = (topic.name.clone(), part.index);
                let result = tokio::time::timeout_at(deadline, async { match self.route(&key) {
                    Err(code) => produce_error(part.index, code),
                    Ok(route) => {
                        let units = part
                            .records
                            .as_ref()
                            .map(Vec::len)
                            .unwrap_or(0)
                            .div_ceil(1024)
                            .max(1);
                        if units > QUEUED_KIB || self.halted() || ![-1,0,1].contains(&req.acks) {
                            produce_error(part.index, INVALID_REQUEST)
                        } else if let Some(error) = (req.acks == -1).then(|| route.acks_all_error(self.id)).flatten() {
                            // Reject before appending: a commit without enough in-sync
                            // replicas must not become visible to readers.
                            produce_error(part.index, error)
                        } else {
                            let budget = self
                                .bytes
                                .clone()
                                .acquire_many_owned(units as u32)
                                .await
                                .expect("budget open");
                            let raw = part.records.clone().unwrap_or_default();
                            // Low-latency fast path: inline append for every acks
                            // mode. The gate is released before waiting for
                            // replication so followers can drain; replica fetch
                            // reuses persistent connections, so the faster HW
                            // advance no longer exhausts the ephemeral port
                            // range (a per-fetch connect previously hit 16K
                            // TIME_WAIT in seconds and forced acks=all onto the
                            // worker path).
                            if self.low_latency {
                                self.produce_inline(&key, &route, raw, budget, part.index, req.acks, deadline).await
                            } else {
                            let worker = self.worker(&key, &route).await;
                            let (tx, rx) = oneshot::channel();
                            if worker
                                .tx
                                .send(Write {
                                    raw,
                                    reply: tx,
                                    _budget: budget,
                                })
                                .await
                                .is_err()
                            {
                                produce_error(part.index, INVALID_REQUEST)
                            } else {
                                let (mut result, required)=rx.await.unwrap_or_else(|_|(produce_error(part.index,INVALID_REQUEST),0));
                                if result.error_code==NONE && req.acks==-1 && required>0 {
                                    result.error_code=self.wait_for_replication(&key,&route,required,deadline).await;
                                }
                                result
                            }
                            }
                        }
                    }
                }}).await.unwrap_or_else(|_|produce_error(part.index,REQUEST_TIMED_OUT));
                partitions.push(result);
            }
            topics.push(ProduceResponseTopic {
                name: topic.name.clone(),
                partitions,
            });
        }
        ProduceResponse {
            topics,
            throttle_ms: 0,
        }
    }

    async fn wait_for_replication(&self, key: &Key, route: &Route, required: i64, deadline: tokio::time::Instant) -> i16 {
        let mut changes=vec![route.log.subscribe(),self.routes.subscribe(),self.halted.subscribe(),self.stopped.subscribe()];
        loop {
            if self.halted() {return INVALID_REQUEST;}
            match self.route(key) {Ok(current) if current.epoch==route.epoch => {},_=>return NOT_LEADER_OR_FOLLOWER}
            if route.log.high_watermark()>=required {return NONE;}
            if tokio::time::Instant::now()>=deadline {return REQUEST_TIMED_OUT;}
            wait_for_change(&mut changes,deadline).await;
        }
    }

    pub async fn fetch_wait(&self, req: &FetchRequest, session_id: i32) -> Vec<u8> {
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(req.max_wait_ms.max(0) as u64);
        // Subscribe before the first read: a change during the read remains visible.
        let mut updates = vec![
            self.routes.subscribe(),
            self.halted.subscribe(),
            self.stopped.subscribe(),
        ];
        updates.extend(req.topics.iter().flat_map(|topic| {
            topic.partitions.iter().filter_map(|part| {
                self.route(&(topic.name.clone(), part.partition))
                    .ok()
                    .map(|route| route.log.subscribe())
            })
        }));
        loop {
            let (body, ready) = self.fetch(req, session_id).await;
            if ready || self.halted() || tokio::time::Instant::now() >= deadline {
                return body;
            }
            // The spin is a consumer-latency optimization: replica fetches run
            // their own continuous drain loop and must not hammer the gate
            // they also need for noting offsets and reading.
            if self.low_latency && req.replica_id < 0 {
                // Bounded spin: re-read the log at task-yield cadence so data
                // that just landed is picked up within microseconds, then fall
                // through to the watch-based park instead of burning CPU.
                let spin_until = (tokio::time::Instant::now() + FETCH_SPIN).min(deadline);
                while tokio::time::Instant::now() < spin_until {
                    tokio::task::yield_now().await;
                    let (body, ready) = self.fetch(req, session_id).await;
                    if ready || self.halted() {
                        return body;
                    }
                }
            }
            wait_for_change(&mut updates, deadline).await;
        }
    }

    pub async fn fetch(&self, req: &FetchRequest, session_id: i32) -> (Vec<u8>, bool) {
        let _activity = self.activity.read().await;
        if self.halted() {
            return (Vec::new(), true);
        }
        let mut topics = Vec::new();
        let mut bytes = 0usize;
        let mut has_error = false;
        for topic in &req.topics {
            let mut partitions = Vec::new();
            for part in &topic.partitions {
                let key = (topic.name.clone(), part.partition);
                let failure = |error_code| FetchResponsePartition {
                    partition: part.partition,
                    error_code,
                    high_watermark: 0,
                    last_stable_offset: 0,
                    log_start_offset: 0,
                    aborted: vec![],
                    preferred_read_replica: -1,
                    records: None,
                };
                let response = match self.route(&key) {
                    Err(code) => failure(code),
                    Ok(route) => {
                        let worker = self.worker(&key, &route).await;
                        let guard = worker.gate.lock_owned().await;
                        let permit = self
                            .slots
                            .clone()
                            .acquire_owned()
                            .await
                            .expect("I/O semaphore open");
                        let offset = part.fetch_offset;
                        let max = part.partition_max_bytes.min(
                            req.max_bytes
                                .saturating_sub(bytes.min(i32::MAX as usize) as i32),
                        );
                        let allow_oversized = bytes == 0;
                        let replica = req.replica_id;
                        let request_epoch = part.current_leader_epoch;
                        let tname = topic.name.clone();
                        let committed =
                            replica < 0 && req.isolation_level == ISOLATION_READ_COMMITTED;
                        let id = self.id;
                        let halted = self.halted.clone();
                        let partition = part.partition;
                        match tokio::task::spawn_blocking(move || {
                            let (_guard, _permit) = (guard, permit);
                            if halted.load(Ordering::Acquire) {
                                return Err(StorageError::Corrupt("node halted".into()));
                            }
                            route.log.with_log(|log| {
                                if replica >= 0 {
                                    if !route.replicas.contains(&replica) || replica==id {return Err(StorageError::Producer(NOT_LEADER_OR_FOLLOWER));}
                                    if request_epoch<route.epoch {return Err(StorageError::Producer(FENCED_LEADER_EPOCH));}
                                    if request_epoch>route.epoch {return Err(StorageError::Producer(UNKNOWN_LEADER_EPOCH));}
                                    if offset<log.log_start() || offset>log.leo() {return Err(StorageError::OffsetOutOfRange{offset,start:log.log_start(),end:log.leo()});}
                                    log.note_follower(replica, offset, crate::node::now_ms());
                                    refresh_hw(log, &route, id)?;
                                }
                                let hw = log.high_watermark();
                                let (mut records, lso, aborted) = if committed {
                                    let got = log.read_committed(offset, max)?;
                                    (got.read.records, got.last_stable_offset, got.aborted)
                                } else {
                                    (
                                        log.read(
                                            offset,
                                            max,
                                            if replica >= 0 { log.leo() } else { hw },
                                        )?
                                        .records,
                                        hw,
                                        vec![],
                                    )
                                };
                                if !allow_oversized && records.len() > max.max(0) as usize {
                                    records.clear();
                                }
                                if std::env::var("XKAFKA_FETCH_TRACE").as_deref() == Ok("1") {
                                    eprintln!(
                                        "[fetch-trace] t={} {}-{} off={} hw={} lso={} leo={} n={} committed={}",
                                        crate::node::now_ms(), tname, partition, offset, hw, lso, log.leo(), records.len(), committed
                                    );
                                }
                                Ok(FetchResponsePartition {
                                    partition,
                                    error_code: NONE,
                                    high_watermark: hw,
                                    last_stable_offset: lso,
                                    log_start_offset: log.log_start(),
                                    aborted,
                                    preferred_read_replica: -1,
                                    records: if records.is_empty() {
                                        None
                                    } else {
                                        Some(records)
                                    },
                                })
                            })
                        })
                        .await
                        {
                            Ok(Ok(response)) => response,
                            Ok(Err(StorageError::Producer(code))) => failure(code),
                            Ok(Err(StorageError::OffsetOutOfRange { .. })) => {
                                failure(OFFSET_OUT_OF_RANGE)
                            }
                            _ => failure(INVALID_REQUEST),
                        }
                    }
                };
                bytes += response.records.as_ref().map(Vec::len).unwrap_or(0);
                has_error |= response.error_code != NONE;
                partitions.push(response);
            }
            topics.push(FetchResponseTopic {
                name: topic.name.clone(),
                partitions,
            });
        }
        let ready = has_error || bytes >= req.min_bytes.max(0) as usize;
        (
            encode_fetch_response(&FetchResponse {
                throttle_ms: 0,
                error_code: NONE,
                session_id,
                topics,
            }),
            ready,
        )
    }

    pub async fn apply_replica(&self, fetch: crate::node::ReplicaFetch, body: crate::ReplicaBody) {
        let _activity=self.activity.read().await;
        if self.halted() {return;}
        let key=(fetch.topic.clone(),fetch.partition);
        let route={let routes=self.routes.read().expect("routes poisoned");routes.get(&key).cloned()};
        let Some(route)=route else{return;};
        if route.leader==self.id || route.leader!=fetch.leader_id || route.epoch!=fetch.leader_epoch || fetch.follower_id!=self.id {return;}
        let worker=self.worker(&key,&route).await;
        let guard=worker.gate.lock_owned().await;
        let permit=self.slots.clone().acquire_owned().await.expect("I/O permit");
        let routes=self.routes.clone();let halted=self.halted.clone();
        let result=tokio::task::spawn_blocking(move || {
            let (_guard,_permit)=(guard,permit);
            if halted.load(Ordering::Acquire) {return Ok(());}
            let routing=routes.read().expect("routes poisoned");
            let Some(live)=routing.get(&key) else{return Ok(());};
            if live.leader!=fetch.leader_id || live.epoch!=fetch.leader_epoch {return Ok(());}
            route.log.with_log(|log| {
                if log.leo()!=fetch.offset {return Ok(());}
                match body {
                    crate::ReplicaBody::Records{raw,leader_hw} => {
                        let batches=decode_batches(&raw)?;let mut next=fetch.offset;
                        for batch in &batches {
                            if batch.base_offset!=next || batch.partition_leader_epoch>fetch.leader_epoch {return Err(StorageError::Corrupt("invalid replica batch offset/epoch".into()));}
                            next=batch.next_offset();
                        }
                        // Replica appends land in the page cache without fsync — the
                        // same durability Kafka gives followers. The leader already
                        // synced its own copy, and the replication loop flushes on
                        // drain and every few MB, so the exposure window stays small.
                        if !raw.is_empty() {log.append_buffered(&raw,fetch.leader_epoch)?;}
                        if leader_hw<0 {return Err(StorageError::Corrupt("negative leader HW".into()));}
                        log.set_high_watermark(leader_hw.min(log.visible_end()).max(log.high_watermark()))
                    }
                    crate::ReplicaBody::Diverged{leader_hw} => {
                        if leader_hw<log.high_watermark() {return Err(StorageError::Corrupt("refusing to truncate committed replica prefix".into()));}
                        log.truncate_to(leader_hw)
                    }
                }
            })
        }).await;
        if !matches!(result,Ok(Ok(()))) {self.halted.store(true,Ordering::Release);xlog_error!("replica_io_failed");}
    }

    pub async fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        let _exclusive = self.activity.write().await;
        self.workers.lock().await.clear();
        for task in self.tasks.lock().await.drain(..) {
            let _ = task.await;
        }
        // Cancellation of the network future does not cancel spawn_blocking.
        let _barrier = self
            .slots
            .clone()
            .acquire_many_owned(self.io_slots)
            .await
            .expect("I/O barrier");
    }
}

#[cfg(test)]
mod tests {
    use super::FetchSessions;
    use xkafka_protocol::{NONE, FETCH_SESSION_ID_NOT_FOUND, INVALID_FETCH_SESSION_EPOCH};

    #[test]
    fn fetch_sessions_mint_advance_and_refuse_stale() {
        use xkafka_protocol::{FetchPartition, FetchTopic};
        let part = |p: i32| FetchPartition {
            partition: p,
            current_leader_epoch: -1,
            fetch_offset: 0,
            last_fetched_epoch: -1,
            log_start_offset: -1,
            partition_max_bytes: 1048576,
        };
        let topics = |parts: &[i32]| vec![FetchTopic { name: "t".into(), partitions: parts.iter().map(|p| part(*p)).collect() }];
        let sessions = FetchSessions::default();
        // Full-fetch form mints (session epoch starts at 0).
        let (id, error, effective) = sessions.resolve(0, 0, &topics(&[0, 1]));
        assert!(id != 0 && error == NONE);
        assert_eq!(effective.len(), 1);
        assert_eq!(effective[0].partitions.len(), 2);
        // Incremental with an EMPTY diff serves the cached partition set —
        // this is the kafka-clients steady state after session establishment.
        let (id2, error, effective) = sessions.resolve(id, 1, &[]);
        assert_eq!(id2, id);
        assert_eq!(error, NONE);
        assert_eq!(effective[0].partitions.len(), 2, "空 diff 必须由会话缓存兜底");
        // First incremental from kafka-clients carries epoch 1, then advances.
        let (_, error, _) = sessions.resolve(id, 2, &topics(&[0]));
        assert_eq!(error, NONE);
        // Skipping ahead or repeating is stale — the client rebuilds.
        assert_eq!(sessions.resolve(id, 2, &[]), (id, INVALID_FETCH_SESSION_EPOCH, Vec::new()));
        assert_eq!(sessions.resolve(id, 5, &[]), (id, INVALID_FETCH_SESSION_EPOCH, Vec::new()));
        // The full-fetch epoch rebuilds an existing session.
        let (_, error, effective) = sessions.resolve(id, -1, &topics(&[3]));
        assert_eq!(error, NONE);
        assert_eq!(effective[0].partitions.len(), 1);
        assert_eq!(effective[0].partitions[0].partition, 3);
        // Unknown ids fail with 70.
        assert_eq!(sessions.resolve(424242, 1, &[]), (424242, FETCH_SESSION_ID_NOT_FOUND, Vec::new()));
    }

    use super::*;
    use xkafka_storage::SharedLog;
    fn fixture() -> (std::path::PathBuf, Arc<DataPlane>, Vec<SharedLog>) {
        fixture_with(false)
    }
    fn fixture_with(low_latency: bool) -> (std::path::PathBuf, Arc<DataPlane>, Vec<SharedLog>) {
        let dir = std::env::temp_dir().join(format!("xkafka-io-{}", uuid::Uuid::new_v4()));
        let mode = if low_latency {
            xkafka_storage::PersistenceMode::Mapped
        } else {
            xkafka_storage::PersistenceMode::Durable
        };
        let logs: Vec<_> = (0..2)
            .map(|i| {
                SharedLog::new(Log::open_with_mode(dir.join(i.to_string()), 1_000_000, mode).unwrap())
            })
            .collect();
        let routes = Arc::new(crate::routing::RouteTable::new(
            logs.iter()
                .enumerate()
                .map(|(i, log)| {
                    (
                        ("topic".into(), i as i32),
                        Route {
                            log: log.clone(),
                            leader: 1,
                            epoch: 0,
                            isr: vec![1],
                            replicas: vec![1, 2, 3],
                            min_insync: 1,
                        },
                    )
                })
                .collect(),
        ));
        (
            dir,
            DataPlane::new(
                1,
                routes,
                Arc::new(StopSignal::new(false)),
                low_latency,
                crate::DEFAULT_IO_SLOTS,
                DiskGate::new(std::env::temp_dir(), 1 << 30),
            ),
            logs,
        )
    }
    fn request(partition: i32) -> ProduceRequest {
        ProduceRequest {
            transactional_id: None,
            acks: 1,
            timeout_ms: 1000,
            topics: vec![ProduceTopic {
                name: "topic".into(),
                partitions: vec![ProducePartition {
                    index: partition,
                    records: Some(
                        encode_batch(&RecordBatch::new(vec![Record {
                            timestamp_delta: 0,
                            offset_delta: 0,
                            key: None,
                            value: Some(b"value".to_vec()),
                            headers: vec![],
                        }]))
                        .unwrap(),
                    ),
                }],
            }],
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn low_latency_produce_appends_inline_and_stays_contiguous() {
        let (dir, io, logs) = fixture_with(true);
        let mut expected = 0;
        for _round in 0..10 {
            let result = io.produce(&request(0)).await;
            let partition = &result.topics[0].partitions[0];
            assert_eq!(partition.error_code, NONE);
            assert_eq!(partition.base_offset, expected, "inline appends must keep offsets contiguous");
            expected += 1;
        }
        let read = logs[0].with_log(|log| log.read(0, 1024, log.leo())).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), 10);
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A follower-free partition (RF=1) takes the inline fast path even for
    /// acks=all: the replication wait is a no-op, so latency must stay at the
    /// inline floor instead of paying the worker's merge window.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn low_latency_acks_all_single_replica_stays_inline() {
        let (dir, io, logs) = fixture_with(true);
        let mut acks_all = request(0);
        acks_all.acks = -1;
        let mut expected = 0;
        for _round in 0..10 {
            let result = io.produce(&acks_all).await;
            let partition = &result.topics[0].partitions[0];
            assert_eq!(partition.error_code, NONE);
            assert_eq!(partition.base_offset, expected);
            expected += 1;
        }
        let read = logs[0].with_log(|log| log.read(0, 1024, log.leo())).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), 10);
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_partition_does_not_block_another_partition() {
        let (dir, io, logs) = fixture();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let slow_log = logs[0].clone();
        let blocker = std::thread::spawn(move || {
            slow_log.with_log(|_| {
                entered_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
                Ok(())
            })
        });
        entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let slow_io = io.clone();
        let slow = tokio::spawn(async move { slow_io.produce(&request(0)).await });
        let fast = tokio::time::timeout(Duration::from_secs(1), io.produce(&request(1))).await;
        let _ = release_tx.send(());
        blocker.join().unwrap().unwrap();
        let slow = slow.await.unwrap();
        assert_eq!(
            fast.expect("other partition must finish while first is blocked")
                .topics[0]
                .partitions[0]
                .error_code,
            NONE
        );
        assert_eq!(slow.topics[0].partitions[0].error_code, NONE);
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_requests_share_sync_and_keep_offsets_contiguous() {
        let (dir, io, logs) = fixture();
        let key = ("topic".into(), 0);
        let worker = io.worker(&key, &io.route(&key).unwrap()).await;
        let gate = worker.gate.lock().await;
        let mut tasks = Vec::new();
        for _ in 0..32 {
            let io = io.clone();
            tasks.push(tokio::spawn(async move { io.produce(&request(0)).await }));
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while io.bytes.available_permits() != QUEUED_KIB - 32
            && tokio::time::Instant::now() < deadline
        {
            tokio::task::yield_now().await;
        }
        drop(gate);
        drop(worker);
        let mut offsets = Vec::new();
        for task in tasks {
            let response = task.await.unwrap();
            let part = &response.topics[0].partitions[0];
            assert_eq!(part.error_code, NONE);
            offsets.push(part.base_offset);
        }
        offsets.sort_unstable();
        assert_eq!(offsets, (0..32).collect::<Vec<_>>());
        let (syncs, durable) = logs[0]
            .with_log(|log| Ok((log.sync_count(), log.durable_offset())))
            .unwrap();
        assert!(syncs < 32, "expected batching, got {syncs} data syncs");
        assert_eq!(durable, 32);
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
    fn fetch_request(max_bytes: i32) -> FetchRequest {
        FetchRequest {
            replica_id: -1,
            max_wait_ms: 0,
            min_bytes: 1,
            max_bytes,
            isolation_level: ISOLATION_READ_UNCOMMITTED,
            session_id: 0,
            session_epoch: -1,
            rack_id: String::new(),
            topics: vec![FetchTopic {
                name: "topic".into(),
                partitions: (0..2)
                    .map(|partition| FetchPartition {
                        partition,
                        current_leader_epoch: -1,
                        fetch_offset: 0,
                        last_fetched_epoch: -1,
                        log_start_offset: -1,
                        partition_max_bytes: 1024,
                    })
                    .collect(),
            }],
        }
    }

    #[tokio::test]
    async fn fetch_total_budget_allows_only_first_oversized_batch() {
        let (dir, io, _) = fixture();
        io.produce(&request(0)).await;
        io.produce(&request(1)).await;
        let (raw, ready) = io.fetch(&fetch_request(1), 0).await;
        assert!(ready);
        let response = decode_fetch_response(&raw).unwrap();
        assert!(response.topics[0].partitions[0].records.is_some());
        assert!(response.topics[0].partitions[1].records.is_none());
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_drains_admitted_writes() {
        let (dir, io, logs) = fixture();
        let key = ("topic".into(), 0);
        let worker = io.worker(&key, &io.route(&key).unwrap()).await;
        let gate = worker.gate.lock().await;
        let producer = io.clone();
        let writing = tokio::spawn(async move { producer.produce(&request(0)).await });
        while io.bytes.available_permits() == QUEUED_KIB {
            tokio::task::yield_now().await;
        }
        let closing = io.clone();
        let shutdown = tokio::spawn(async move { closing.shutdown().await });
        while !io.stopped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
        drop(gate);
        drop(worker);
        let response = writing.await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), shutdown)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.topics[0].partitions[0].error_code, NONE);
        assert_eq!(logs[0].with_log(|log| Ok(log.durable_offset())).unwrap(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_waits_for_cancelled_fetch_io() {
        let (dir, io, logs) = fixture();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let log = logs[0].clone();
        let blocker = std::thread::spawn(move || {
            log.with_log(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            })
        });
        entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let reader = io.clone();
        let fetch = tokio::spawn(async move { reader.fetch(&fetch_request(1024), 0).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while io.slots.available_permits() == io.io_slots as usize {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        fetch.abort();
        let _ = fetch.await;
        let closing = io.clone();
        let mut shutdown = tokio::spawn(async move { closing.shutdown().await });
        let early = tokio::time::timeout(Duration::from_millis(50), &mut shutdown).await;
        release_tx.send(()).unwrap();
        blocker.join().unwrap().unwrap();
        assert!(
            early.is_err(),
            "shutdown must wait for detached blocking I/O"
        );
        tokio::time::timeout(Duration::from_secs(2), shutdown)
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[tokio::test]
    async fn change_wait_retains_updates_and_ignores_unrelated_partitions() {
        use std::future::Future;
        let (dir, io, mut logs) = fixture();
        let mut updates = vec![logs[0].subscribe(), logs[1].subscribe()];
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut waiting = Box::pin(wait_for_change(&mut updates, deadline));
        let ready =
            std::future::poll_fn(|cx| std::task::Poll::Ready(waiting.as_mut().poll(cx).is_ready()))
                .await;
        assert!(!ready, "unchanged partitions must wait");
        drop(waiting);
        let raw = request(1).topics[0].partitions[0].records.clone().unwrap();
        logs[1].append(&raw, 0).unwrap();
        // The change occurs before the next wait future is even created.
        let mut waiting = Box::pin(wait_for_change(&mut updates, deadline));
        let ready =
            std::future::poll_fn(|cx| std::task::Poll::Ready(waiting.as_mut().poll(cx).is_ready()))
                .await;
        assert!(
            ready,
            "a retained update on the second partition must wake immediately"
        );
        drop(waiting);
        let mut only_first = vec![logs[0].subscribe()];
        let mut waiting = Box::pin(wait_for_change(&mut only_first, deadline));
        let ready =
            std::future::poll_fn(|cx| std::task::Poll::Ready(waiting.as_mut().poll(cx).is_ready()))
                .await;
        assert!(!ready, "unrelated partition must not wake");
        drop(waiting);
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn change_wait_uses_absolute_deadline() {
        let (tx, rx) = tokio::sync::watch::channel(());
        let mut updates = vec![rx];
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_millis(7);
        tokio::time::advance(Duration::from_millis(4)).await;
        tx.send_replace(());
        wait_for_change(&mut updates, deadline).await;
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_millis(4)
        );
        wait_for_change(&mut updates, deadline).await;
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_millis(7)
        );
        wait_for_change(&mut [], deadline).await;
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_millis(7)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_fetch_waiters_wake_on_control_path_marker() {
        let (dir, io, mut logs) = fixture();
        let raw = request(0).topics[0].partitions[0].records.clone().unwrap();
        let mut batch = decode_batches(&raw).unwrap().remove(0);
        batch.producer_id = 7;
        batch.producer_epoch = 0;
        batch.attributes = 0x10;
        logs[0].append(&encode_batch(&batch).unwrap(), 0).unwrap();
        logs[0].set_high_watermark(1).unwrap();
        let mut req = fetch_request(1024);
        req.topics[0].partitions.truncate(1);
        req.isolation_level = ISOLATION_READ_COMMITTED;
        req.max_wait_ms = 5000;
        let mut waiters = Vec::new();
        for _ in 0..2 {
            let io = io.clone();
            let req = req.clone();
            waiters.push(tokio::spawn(async move { io.fetch_wait(&req, 0).await }));
        }
        for waiter in &mut waiters {
            assert!(
                tokio::time::timeout(Duration::from_millis(30), waiter)
                    .await
                    .is_err(),
                "open transaction must stay invisible"
            );
        }
        // The coordinator's SharedLog path, not DataPlane::produce.
        logs[0]
            .append(
                &encode_batch(&RecordBatch::control_marker(7, 0, true)).unwrap(),
                0,
            )
            .unwrap();
        logs[0].set_high_watermark(2).unwrap();
        for waiter in waiters {
            let raw = tokio::time::timeout(Duration::from_secs(1), waiter)
                .await
                .expect("commit must wake every consumer")
                .unwrap();
            let response = decode_fetch_response(&raw).unwrap();
            let part = &response.topics[0].partitions[0];
            assert_eq!(part.last_stable_offset, 2);
            assert_eq!(
                decode_batches(part.records.as_deref().unwrap())
                    .unwrap()
                    .len(),
                1
            );
        }
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[tokio::test]
    async fn metadata_change_wakes_pending_fetch() {
        let (dir, io, _) = fixture();
        let mut req = fetch_request(1024);
        req.max_wait_ms = 5000;
        let reader = io.clone();
        let mut waiting = tokio::spawn(async move { reader.fetch_wait(&req, 0).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut waiting)
                .await
                .is_err()
        );
        let mut routes = io.routes.read().unwrap().clone();
        routes.get_mut(&("topic".into(), 0)).unwrap().leader = 2;
        io.routes.replace(routes);
        let response = tokio::time::timeout(Duration::from_millis(500), &mut waiting).await;
        waiting.abort();
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
        let response = decode_fetch_response(
            &response
                .expect("leadership change must wake fetch")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            response.topics[0].partitions[0].error_code,
            NOT_LEADER_OR_FOLLOWER
        );
    }

    #[tokio::test]
    async fn node_halt_wakes_pending_fetch() {
        let (dir, io, _) = fixture();
        let mut req = fetch_request(1024);
        req.max_wait_ms = 5000;
        let reader = io.clone();
        let mut waiting = tokio::spawn(async move { reader.fetch_wait(&req, 0).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut waiting)
                .await
                .is_err()
        );
        io.halted.store(true, Ordering::Release);
        let response = tokio::time::timeout(Duration::from_millis(500), &mut waiting).await;
        waiting.abort();
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
        assert!(response
            .expect("node halt must wake fetch")
            .unwrap()
            .is_empty());
    }
    #[tokio::test]
    async fn idempotent_worker_retries_and_isolates_sequence_errors() {
        let (dir,io,logs)=fixture();let mut req=request(0);
        let mut batch=decode_batches(req.topics[0].partitions[0].records.as_ref().unwrap()).unwrap().remove(0);
        batch.producer_id=7;batch.producer_epoch=0;batch.base_sequence=0;
        req.topics[0].partitions[0].records=Some(encode_batch(&batch).unwrap());
        assert!(DataPlane::handles(&req),"idempotent writes must use partition path");
        for _ in 0..2 {let result=io.produce(&req).await;assert_eq!(result.topics[0].partitions[0].error_code,NONE);assert_eq!(result.topics[0].partitions[0].base_offset,0);}
        assert_eq!(logs[0].leo(),1);
        batch.base_sequence=5;req.topics[0].partitions[0].records=Some(encode_batch(&batch).unwrap());
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code,45);
        assert!(!io.halted());batch.base_sequence=1;req.topics[0].partitions[0].records=Some(encode_batch(&batch).unwrap());
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].base_offset,1);
        io.shutdown().await;std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor="multi_thread", worker_threads=2)]
    async fn acks_all_waits_for_both_durable_followers() {
        let (dir,io,logs)=fixture();let mut routes=io.routes.read().unwrap().clone();routes.get_mut(&("topic".into(),0)).unwrap().isr=vec![1,2,3];io.routes.replace(routes);
        let mut req=request(0);req.acks=-1;req.timeout_ms=2000;let writer=io.clone();
        let mut pending=tokio::spawn(async move {writer.produce(&req).await});
        assert!(tokio::time::timeout(Duration::from_millis(40), &mut pending).await.is_err(),"acks all cannot return before replication");
        assert_eq!(logs[0].leo(),1);
        let mut fetch=fetch_request(1024);fetch.topics[0].partitions.truncate(1);fetch.topics[0].partitions[0].fetch_offset=1;fetch.topics[0].partitions[0].current_leader_epoch=0;
        fetch.replica_id=2;io.fetch(&fetch, 0).await;
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut pending).await.is_err());
        fetch.replica_id=3;io.fetch(&fetch, 0).await;
        let response=tokio::time::timeout(Duration::from_secs(1),pending).await.unwrap().unwrap();assert_eq!(response.topics[0].partitions[0].error_code,NONE);
        io.shutdown().await;std::fs::remove_dir_all(dir).unwrap();
    }
    #[tokio::test]
    async fn low_latency_acks_all_waits_for_followers() {
        let (dir,io,_logs)=fixture_with(true);let mut routes=io.routes.read().unwrap().clone();routes.get_mut(&("topic".into(),0)).unwrap().isr=vec![1,2,3];io.routes.replace(routes);
        let mut req=request(0);req.acks=-1;req.timeout_ms=2000;let writer=io.clone();
        let mut pending=tokio::spawn(async move {writer.produce(&req).await});
        assert!(tokio::time::timeout(Duration::from_millis(40), &mut pending).await.is_err(),"acks all cannot return before replication");
        let mut fetch=fetch_request(1024);fetch.topics[0].partitions.truncate(1);fetch.topics[0].partitions[0].fetch_offset=1;fetch.topics[0].partitions[0].current_leader_epoch=0;
        fetch.replica_id=2;io.fetch(&fetch, 0).await;
        fetch.replica_id=3;io.fetch(&fetch, 0).await;
        let response=tokio::time::timeout(Duration::from_secs(1),pending).await.unwrap().unwrap();assert_eq!(response.topics[0].partitions[0].error_code,NONE);
        io.shutdown().await;std::fs::remove_dir_all(dir).unwrap();
    }
    #[tokio::test]
    async fn acks_all_timeout_and_invalid_replica_do_not_commit() {
        let (dir,io,logs)=fixture();let mut routes=io.routes.read().unwrap().clone();routes.get_mut(&("topic".into(),0)).unwrap().isr=vec![1,2];io.routes.replace(routes);
        let mut req=request(0);req.acks=-1;req.timeout_ms=30;
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code,REQUEST_TIMED_OUT);
        let mut fetch=fetch_request(1024);fetch.topics[0].partitions.truncate(1);fetch.topics[0].partitions[0].fetch_offset=1;fetch.replica_id=2;fetch.topics[0].partitions[0].current_leader_epoch=-1;
        let (raw,_)=io.fetch(&fetch, 0).await;assert_eq!(decode_fetch_response(&raw).unwrap().topics[0].partitions[0].error_code,FENCED_LEADER_EPOCH);
        assert_eq!(logs[0].high_watermark(),0);
        io.shutdown().await;std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn isr_shrink_advances_high_watermark_without_a_write() {
        let (dir,io,logs)=fixture();
        let mut routes=io.routes.read().unwrap().clone();
        routes.get_mut(&("topic".into(),0)).unwrap().isr=vec![1,2];
        io.routes.replace(routes);
        let mut req=request(0);req.acks=1;
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code,NONE);
        assert_eq!(logs[0].leo(),1);
        assert_eq!(logs[0].high_watermark(),0,"a silent replica blocks the commit");
        let mut routes=io.routes.read().unwrap().clone();
        routes.get_mut(&("topic".into(),0)).unwrap().isr=vec![1];
        io.routes.replace(routes);
        io.refresh_high_watermarks();
        assert_eq!(logs[0].high_watermark(),1,"the surviving ISR commits it");
        io.shutdown().await;std::fs::remove_dir_all(dir).unwrap();
    }

    /// The user-visible payoff of lagging detection: an `acks=all` write that
    /// is stuck on a stalled replica completes once the controller shrinks the
    /// ISR, without that replica ever fetching again.
    #[tokio::test(flavor="multi_thread", worker_threads=2)]
    async fn acks_all_pending_write_is_released_by_isr_shrink() {
        let (dir,io,logs)=fixture();
        let mut routes=io.routes.read().unwrap().clone();
        routes.get_mut(&("topic".into(),0)).unwrap().isr=vec![1,2];
        io.routes.replace(routes);
        let mut req=request(0);req.acks=-1;req.timeout_ms=5000;let writer=io.clone();
        let mut pending=tokio::spawn(async move {writer.produce(&req).await});
        assert!(tokio::time::timeout(Duration::from_millis(40), &mut pending).await.is_err(),"acks all waits for the stalled replica");
        let mut routes=io.routes.read().unwrap().clone();
        routes.get_mut(&("topic".into(),0)).unwrap().isr=vec![1];
        io.routes.replace(routes);
        io.refresh_high_watermarks();
        let response=tokio::time::timeout(Duration::from_millis(500),pending).await.expect("the ISR shrink must release the waiter").unwrap();
        assert_eq!(response.topics[0].partitions[0].error_code,NONE);
        assert_eq!(logs[0].high_watermark(),1,"the surviving ISR commits the write");
        io.shutdown().await;std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn produce_is_refused_when_disk_headroom_is_exhausted() {
        let (dir, io, logs) = fixture();
        // Zero available bytes: every partition answers STORAGE_ERROR and
        // nothing appends.
        io.disk.set_probe(0);
        let mut req = request(0);
        req.acks = 1;
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code, KAFKA_STORAGE_ERROR);
        assert_eq!(logs[0].leo(), 0, "a refused write must not append");
        // Headroom back: the very next call succeeds (the override bypasses
        // the probe cache by design).
        io.disk.set_probe(8 << 30);
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code, NONE);
        assert_eq!(logs[0].leo(), 1);
        // The default (u64::MAX) probes the real filesystem: the fixture's
        // temp directory has headroom, so this succeeds too.
        io.disk.set_probe(u64::MAX);
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code, NONE);
        assert_eq!(logs[0].leo(), 2);
        io.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn acks_all_requires_min_insync_replicas() {
        let (dir,io,logs)=fixture();
        let mut routes=io.routes.read().unwrap().clone();
        routes.get_mut(&("topic".into(),0)).unwrap().min_insync=2;
        io.routes.replace(routes);
        let mut req=request(0);req.acks=-1;req.timeout_ms=1000;
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code,NOT_ENOUGH_REPLICAS);
        assert_eq!(logs[0].leo(),0,"a rejected acks=all write must not append");
        req.acks=1;
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code,NONE);
        assert_eq!(logs[0].leo(),1);

        // A leader outside the ISR also fails acks=all, regardless of min.insync.
        let mut routes=io.routes.read().unwrap().clone();
        let route=routes.get_mut(&("topic".into(),0)).unwrap();
        route.isr=vec![2];
        route.min_insync=1;
        io.routes.replace(routes);
        let mut req=request(0);req.acks=-1;req.timeout_ms=1000;
        assert_eq!(io.produce(&req).await.topics[0].partitions[0].error_code,NOT_ENOUGH_REPLICAS);
        assert_eq!(logs[0].leo(),1);
        io.shutdown().await;std::fs::remove_dir_all(dir).unwrap();
    }

}
