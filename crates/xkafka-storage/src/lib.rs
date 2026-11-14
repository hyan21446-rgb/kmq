//! Partition logs stored as Kafka record-batch v2 segments.

// The single mmap creation is the one audited `#[allow(unsafe_code)]`
// exception (memmap2 has no safe writable-mapping constructor); everything
// else in the crate remains unsafe-free.

mod txn_index;
mod checkpoint;
mod segment_index;
mod producer;
use segment_index::BatchMeta;
mod shared;
pub use shared::SharedLog;
use txn_index::TxnIndex;

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use xkafka_protocol::{
    assign_batch_offset, batch_frame_len, decode_batches, read_batch_last_offset_delta, ProtocolError,
};

#[derive(Debug)]
pub enum StorageError {
    Io(std::io::Error),
    Protocol(ProtocolError),
    OffsetOutOfRange { offset: i64, start: i64, end: i64 },
    Corrupt(String),
    Producer(i16),
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "{err}"),
            Self::Protocol(err) => write!(f, "{err}"),
            Self::OffsetOutOfRange { offset, start, end } => {
                write!(f, "offset {offset} outside [{start}, {end}]")
            }
            Self::Corrupt(msg) => write!(f, "{msg}"),
            Self::Producer(code) => write!(f, "producer error {code}"),
        }
    }
}

impl std::error::Error for StorageError {}

impl From<std::io::Error> for StorageError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<ProtocolError> for StorageError {
    fn from(value: ProtocolError) -> Self {
        Self::Protocol(value)
    }
}

pub type Result<T> = std::result::Result<T, StorageError>;

/// How produce confirmations relate to physical disk writes.
///
/// - `Durable`: every confirmation fsyncs the segment (and HW checkpoint). A
///   machine power loss loses nothing already acknowledged. Costs ~2-4ms per
///   confirmation on laptop SSDs.
/// - `Mapped`: segments are memory-mapped files; a confirmation means the bytes
///   are in kernel page cache (shared, survives process crashes), and a
///   background task periodically `msync`s. A machine power loss loses the
///   window since the last sync. Microsecond-scale confirms; pair with `acks=all`
///   for machine-level durability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PersistenceMode {
    #[default]
    Durable,
    Mapped,
}

#[derive(Debug, Clone)]
pub struct AppendResult {
    pub base_offset: i64,
    pub last_offset: i64,
    pub log_start_offset: i64,
    pub log_end_offset: i64,
}

#[derive(Debug, Clone)]
pub struct ReadResult {
    pub records: Vec<u8>,
    pub log_start_offset: i64,
    pub high_watermark: i64,
    pub log_end_offset: i64,
}

pub struct CommittedRead {
    pub read: ReadResult,
    pub last_stable_offset: i64,
    pub aborted: Vec<xkafka_protocol::AbortedTransaction>,
}

struct Segment {
    base_offset: i64,
    next_offset: i64,
    path: PathBuf,
    file: File,
    /// Logical data end. In `Mapped` mode the file itself is preallocated to
    /// `capacity` bytes, so this is independent of the file length.
    len: u64,
    index: Vec<BatchMeta>,
    index_saved: bool,
    dirty: bool,
    /// Active-segment mapping in `Mapped` mode. Sealed segments read through
    /// the file; only the tail is appended via memcpy.
    map: Option<memmap2::MmapMut>,
    /// First offset in `map` that has been written since the last msync.
    sync_from: u64,
}

/// Process-wide count of physical syncs (fsync/msync) across every log.
/// Benchmarks read this instead of plumbing per-log counters through the
/// broker API; `Log::sync_count` remains the per-log view.
static GLOBAL_SYNCS: AtomicU64 = AtomicU64::new(0);

/// Total physical syncs performed by this process so far.
pub fn global_sync_count() -> u64 {
    GLOBAL_SYNCS.load(Ordering::Relaxed)
}

/// What a leader knows about one replica's replication progress.
#[derive(Debug, Clone, Copy)]
struct FollowerProgress {
    /// Start offset of the replica's most recent fetch.
    end: i64,
    /// Last time the replica either moved forward or was level with the log
    /// end (monotonic milliseconds as passed by the caller). Refreshing on
    /// progress as well as on catch-up keeps a replica that is slower than the
    /// writer but still draining from being mistaken for a stalled one.
    progress_ms: Option<u64>,
}

pub struct Log {
    dir: PathBuf,
    segments: Vec<Segment>,
    next_offset: i64,
    log_start: i64,
    hw: i64,
    checkpoint: checkpoint::Checkpoint,
    segment_max_bytes: u64,
    followers: BTreeMap<i32, FollowerProgress>,
    txns: TxnIndex,
    producers: producer::Producers,
    durable: i64,
    syncs: u64,
    directory_dirty: bool,
    mode: PersistenceMode,
    /// Append handle for the transaction-event snapshot. `None` until the first
    /// event is written; a log without transactional batches never creates the
    /// file. The snapshot is a recovery hint only — the segment indexes stay
    /// the source of truth, so a stale or torn snapshot can never corrupt
    /// visibility, it just widens the rescan on the next open.
    txn_snapshot: Option<File>,
    /// Number of events already persisted in `txn.snapshot`.
    snapshot_flushed: usize,
    /// Monotonic clock of the last compaction pass; `None` until the first.
    last_compact_ms: Option<u64>,
    /// First offset not yet compacted (-1 = never). In memory only: after a
    /// restart the first pass is simply a full sweep, which is correct and
    /// costs the same order as the recovery scan.
    clean_offset: i64,
}

/// Minimum spacing between compaction passes on the same log — the sweep
/// decodes every sealed batch, so it must not ride every tick.
const COMPACT_INTERVAL_MS: u64 = 10_000;

/// Per-partition append-only snapshot of transaction events. A recovery hint
/// only: the segment indexes remain the source of truth.
const TXN_SNAPSHOT_FILE: &str = "txn.snapshot";
/// payload: base i64 | end i64 | producer i64 | epoch i16 | control i8
const TXN_RECORD_LEN: usize = 27;

fn read_batch(file: &File, position: u64, len: usize) -> Result<Vec<u8>> {
    use std::os::unix::fs::FileExt;
    let mut raw = vec![0u8; len];
    file.read_exact_at(&mut raw, position)?;
    Ok(raw)
}

fn encode_txn_record(buf: &mut Vec<u8>, event: &txn_index::RawEvent) {
    let mut payload = [0u8; TXN_RECORD_LEN];
    payload[0..8].copy_from_slice(&event.base.to_be_bytes());
    payload[8..16].copy_from_slice(&event.end.to_be_bytes());
    payload[16..24].copy_from_slice(&event.producer.to_be_bytes());
    payload[24..26].copy_from_slice(&event.epoch.to_be_bytes());
    payload[26] = match event.control {
        None => 0,
        Some(true) => 1,
        Some(false) => 2,
    };
    buf.extend_from_slice(&crc32c::crc32c(&payload).to_be_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(&payload);
}

/// Reads the checksummed event stream; a torn or corrupt tail is truncated to
/// the last intact record instead of failing the open. Returns the events and
/// how many intact records the file holds — the two differ once the live log
/// has truncated or retained events away.
fn read_txn_snapshot(dir: &Path) -> Result<(Vec<txn_index::RawEvent>, usize)> {
    let raw = match fs::read(dir.join(TXN_SNAPSHOT_FILE)) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(error) => return Err(error.into()),
    };
    let mut events = Vec::new();
    let mut cursor = 0;
    while cursor + 8 <= raw.len() {
        let len = u32::from_be_bytes(raw[cursor + 4..cursor + 8].try_into().unwrap()) as usize;
        let payload = raw.get(cursor + 8..cursor + 8 + len);
        let Some(payload) = payload else { break };
        let stored = u32::from_be_bytes(raw[cursor..cursor + 4].try_into().unwrap());
        if len != TXN_RECORD_LEN || crc32c::crc32c(payload) != stored {
            break;
        }
        let control = match payload[26] {
            0 => None,
            1 => Some(true),
            2 => Some(false),
            _ => break,
        };
        events.push(txn_index::RawEvent {
            base: i64::from_be_bytes(payload[0..8].try_into().unwrap()),
            end: i64::from_be_bytes(payload[8..16].try_into().unwrap()),
            producer: i64::from_be_bytes(payload[16..24].try_into().unwrap()),
            epoch: i16::from_be_bytes(payload[24..26].try_into().unwrap()),
            control,
        });
        cursor += 8 + len;
    }
    let count = events.len();
    Ok((events, count))
}

/// Rewrites the snapshot file from the given events (atomic replace), returning
/// a fresh append handle. An empty event list removes the file.
fn write_txn_snapshot(dir: &Path, events: &[txn_index::RawEvent]) -> Result<Option<File>> {
    let path = dir.join(TXN_SNAPSHOT_FILE);
    if events.is_empty() {
        let _ = fs::remove_file(&path);
        return Ok(None);
    }
    let mut buf = Vec::new();
    for event in events {
        encode_txn_record(&mut buf, event);
    }
    let tmp = dir.join(format!("{TXN_SNAPSHOT_FILE}.tmp"));
    {
        let mut file = OpenOptions::new().create(true).truncate(true).write(true).open(&tmp)?;
        file.write_all(&buf)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    Ok(Some(OpenOptions::new().append(true).open(&path)?))
}

impl Log {
    pub fn open(dir: impl AsRef<Path>, segment_max_bytes: u64) -> Result<Self> {
        Self::open_with_mode(dir, segment_max_bytes, PersistenceMode::Durable)
    }

    pub fn open_with_mode(dir: impl AsRef<Path>, segment_max_bytes: u64, mode: PersistenceMode) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let mut bases = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(stem) = name.strip_suffix(".log") {
                if let Ok(base) = stem.parse::<i64>() {
                    bases.push(base);
                }
            }
        }
        bases.sort_unstable();
        let mut segments = Vec::new();
        let mut producers = producer::Producers::default();
        let mut next_offset = 0;
        let last_base = bases.last().copied();
        // Transaction events come from the snapshot first; only events beyond
        // the snapshot's coverage are re-read from the segment indexes. The
        // snapshot is a hint: everything is re-filtered against the recovered
        // log boundaries, so a stale snapshot can only cost rescan, never
        // correctness.
        let (mut snapshot, snapshot_file_count) = read_txn_snapshot(&dir)?;
        let covered = snapshot.last().map(|event| event.end).unwrap_or(i64::MIN);
        let mut extra: Vec<txn_index::RawEvent> = Vec::new();
        for base in bases {
            // Compaction leaves holes between segments; only an overlap
            // (a segment reaching backwards into the previous one) is corrupt.
            if !segments.is_empty() && base < next_offset {return Err(StorageError::Corrupt("overlapping segments".into()));}
            let segment = Segment::recover(&dir, base, Some(base) != last_base, mode, segment_max_bytes.max(1))?;
            for entry in &segment.index {
                producers.record(entry);
                if entry.end > covered {
                    extra.push(txn_index::RawEvent::from(entry));
                }
            }
            next_offset = segment.next_offset;
            segments.push(segment);
        }
        if segments.is_empty() {
            segments.push(Segment::create(&dir, 0, mode, segment_max_bytes.max(1))?);
        }
        let log_start = segments.first().map(|s| s.base_offset).unwrap_or(0);
        snapshot.extend(extra);
        snapshot.retain(|event| event.end > log_start && event.end <= next_offset);
        let txns = TxnIndex::restore(snapshot);
        // The append cursor must match what the file actually holds. If the
        // file and the live event list diverge (torn tail, truncation,
        // retention), rebuild the file from the live list once so later
        // flushes only append the true delta.
        let (txn_snapshot, snapshot_flushed) = if txns.events_len() == snapshot_file_count {
            let handle = if snapshot_file_count > 0 {
                Some(OpenOptions::new().append(true).open(dir.join(TXN_SNAPSHOT_FILE))?)
            } else {
                None
            };
            (handle, snapshot_file_count)
        } else {
            let events: Vec<txn_index::RawEvent> = (0..txns.events_len())
                .map(|index| txns.raw_event(index))
                .collect();
            match write_txn_snapshot(&dir, &events) {
                Ok(handle) => (handle, events.len()),
                // The snapshot is advisory: on failure start from zero and let
                // the next flush rebuild it from the live list.
                Err(_) => (None, 0),
            }
        };
        let checkpoint = checkpoint::Checkpoint::open(&dir, log_start)?;
        if checkpoint.value > next_offset {return Err(StorageError::Corrupt("HW exceeds recovered log end".into()));}
        let hw = checkpoint.value;
        Ok(Self {
            checkpoint,
            dir,
            segments,
            next_offset,
            log_start,
            hw: hw.min(next_offset),
            segment_max_bytes: segment_max_bytes.max(1),
            followers: BTreeMap::new(),
            txns,
            producers,
            durable: next_offset,
            syncs: 0,
            directory_dirty: true,
            mode,
            txn_snapshot,
            snapshot_flushed,
            last_compact_ms: None,
            clean_offset: -1,
        })
    }

    pub fn leo(&self) -> i64 {
        self.next_offset
    }

    pub fn high_watermark(&self) -> i64 {
        self.hw
    }

    pub fn log_start(&self) -> i64 {
        self.log_start
    }

    /// First offset whose batch could hold a record at or after `ts`:
    /// the base offset of the first batch whose max timestamp reaches `ts`,
    /// paired with that batch's base timestamp. Batch granularity — the time
    /// index Kafka keeps achieves record precision by decoding batches; here
    /// the caller lands at most one batch early, which fetch-based consumers
    /// then scan forward through. Control batches never match.
    pub fn offset_for_timestamp(&self, ts: i64) -> Option<(i64, i64)> {
        use std::os::unix::fs::FileExt;
        // Kafka v2 batch header: firstTimestamp 27..35, maxTimestamp 35..43.
        let mut header = [0u8; 43];
        for segment in &self.segments {
            for meta in &segment.index {
                if meta.control.is_some() {
                    continue;
                }
                if segment.file.read_at(&mut header, meta.position).is_err() {
                    continue;
                }
                let max = i64::from_be_bytes(header[35..43].try_into().ok()?);
                if max >= ts {
                    let base = i64::from_be_bytes(header[27..35].try_into().ok()?);
                    return Some((meta.base, base));
                }
            }
        }
        None
    }

    pub fn set_high_watermark(&mut self, hw: i64) -> Result<()> {
        let hw = hw.clamp(self.log_start, self.next_offset);
        if hw == self.hw {
            return Ok(());
        }
        // In `Mapped` mode the checkpoint is a recovery hint, not a durability
        // barrier: skip the per-update fsync and let the periodic msync cover it.
        self.checkpoint.store(hw, self.mode == PersistenceMode::Durable)?;
        self.hw = hw;
        Ok(())
    }

    /// Records where a replica's next fetch starts. `progress_ms` keeps the last
    /// time the replica either advanced or was level with the log end, so the
    /// leader can tell "stalled" from "slower than the writer" and from "idle
    /// because there is nothing new". The stamp starts at the first fetch the
    /// leader sees, which gives a replica that is behind from the outset the
    /// same timeout to make progress.
    pub fn note_follower(&mut self, replica: i32, end_offset: i64, now_ms: u64) {
        let leo = self.next_offset;
        let progress = self
            .followers
            .entry(replica)
            .or_insert(FollowerProgress { end: end_offset, progress_ms: Some(now_ms) });
        let advanced = end_offset > progress.end;
        progress.end = end_offset;
        if advanced || end_offset >= leo {
            progress.progress_ms = Some(now_ms);
        }
    }

    pub fn follower_noted(&self, replica: i32) -> bool {
        self.followers.contains_key(&replica)
    }

    pub fn follower_end(&self, replica: i32) -> i64 {
        self.followers.get(&replica).map(|progress| progress.end).unwrap_or(0)
    }

    /// When the replica last advanced or reached the log end. `None` means the
    /// leader has not heard from this replica at all.
    pub fn follower_progress_ms(&self, replica: i32) -> Option<u64> {
        self.followers.get(&replica).and_then(|progress| progress.progress_ms)
    }

    pub fn durable_offset(&self) -> i64 { self.durable }
    pub fn sync_count(&self) -> u64 { self.syncs }

    /// Next sequence this producer must send at `epoch`, rebuilt from the
    /// retained log. `None` when the epoch was already fenced by a newer one.
    pub fn expected_sequence(&self, producer: i64, epoch: i16) -> Option<i32> {
        self.producers.expected(producer, epoch)
    }

    pub fn append(&mut self, raw: &[u8], leader_epoch: i32) -> Result<AppendResult> {
        let appended = self.append_buffered(raw, leader_epoch)?;
        self.flush()?;
        Ok(appended)
    }

    /// Caller must flush before acknowledging or exposing the appended prefix.
    pub fn append_buffered(&mut self, raw: &[u8], leader_epoch: i32) -> Result<AppendResult> {
        if raw.is_empty() {
            return Ok(AppendResult {
                base_offset: -1,
                last_offset: -1,
                log_start_offset: self.log_start,
                log_end_offset: self.next_offset,
            });
        }
        let mut decoded = decode_batches(raw)?.into_iter();
        let mut input = raw;
        let mut first = None;
        let mut last = self.next_offset.saturating_sub(1);
        while !input.is_empty() {
            let len = batch_frame_len(input)?;
            if len > input.len() {
                return Err(StorageError::Corrupt("truncated produce batch".into()));
            }
            let mut batch = input[..len].to_vec();
            let delta = read_batch_last_offset_delta(&batch)?;
            let base = self.next_offset;
            assign_batch_offset(&mut batch, base, leader_epoch)?;
            let mut indexed = decoded.next().expect("validated batch");
            indexed.base_offset = base;
            let meta = self.write_batch(&batch, &indexed)?;
            self.txns.record(&meta);
            self.producers.record(&meta);
            last = base + i64::from(delta);
            self.next_offset = last + 1;
            if first.is_none() {
                first = Some(base);
            }
            input = &input[len..];
        }
        Ok(AppendResult {
            base_offset: first.unwrap_or(-1),
            last_offset: last,
            log_start_offset: self.log_start,
            log_end_offset: self.next_offset,
        })
    }

    pub fn append_idempotent_buffered(&mut self, raw: &[u8], epoch: i32) -> Result<AppendResult> {
        if raw.is_empty() {return self.append_buffered(raw,epoch);}
        let batches=decode_batches(raw)?;let mut position=0;let mut entries=Vec::new();
        for batch in &batches {
            if batch.records.is_empty() || batch.last_offset_delta < 0 || batch.last_offset_delta as usize+1 != batch.records.len() || batch.records.iter().enumerate().any(|(i,r)|r.offset_delta!=i as i32) {return Err(StorageError::Producer(xkafka_protocol::OUT_OF_ORDER_SEQUENCE_NUMBER));}
            let len=batch_frame_len(&raw[position..])?;entries.push(BatchMeta::new(batch,position as u64,&raw[position..position+len]));position+=len;
        }
        let plan=self.producers.plan(&entries,self.next_offset).map_err(StorageError::Producer)?;
        let mut first=None;let mut last=-1;let mut dup_count=0usize;
        for (meta,duplicate) in entries.iter().zip(plan) {
            let (base,end)=if let Some(old)=duplicate {dup_count+=1;(old.base,old.end)} else {
                let result=self.append_buffered(&raw[meta.position as usize..(meta.position+meta.len) as usize],epoch)?;
                (result.base_offset,result.last_offset+1)
            };
            first.get_or_insert(base);last=end-1;
        }
        if std::env::var("XKAFKA_APPEND_TRACE").as_deref() == Ok("1") {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
            eprintln!("[append-trace] t={} base={} last={} leo={} dups={}",
                now, first.unwrap_or(-1), last, self.next_offset, dup_count);
        }
        Ok(AppendResult {base_offset:first.unwrap_or(-1),last_offset:last,log_start_offset:self.log_start,log_end_offset:self.next_offset})
    }

    pub fn last_stable_offset(&mut self) -> i64 {
        self.txns.advance(self.hw);
        self.txns.lso(self.hw)
    }

    pub fn read_committed(&mut self, offset: i64, max_bytes: i32) -> Result<CommittedRead> {
        let lso = self.last_stable_offset();
        let read = self.read_inner(offset, max_bytes, lso, true)?;
        let aborted = self.txns.aborted(offset, lso);
        Ok(CommittedRead { read, last_stable_offset: lso, aborted })
    }

    pub fn read(&mut self, offset: i64, max_bytes: i32, until: i64) -> Result<ReadResult> {
        self.read_inner(offset, max_bytes, until, false)
    }

    fn read_inner(&mut self, offset: i64, max_bytes: i32, until: i64, committed: bool) -> Result<ReadResult> {
        if offset < self.log_start || offset > self.next_offset {
            return Err(StorageError::OffsetOutOfRange {
                offset,
                start: self.log_start,
                end: self.next_offset,
            });
        }
        let until = until.min(self.next_offset);
        let mut records = Vec::new();
        if offset < until {
            if let Some(segment_index) = self.segment_index(offset) {
                'segments: for segment in &mut self.segments[segment_index..] {
                    let first = segment.index.partition_point(|entry| entry.base <= offset).saturating_sub(1);
                    for entry in first..segment.index.len() {
                        let meta = &segment.index[entry];
                        let (base, pos) = (meta.base, meta.position);
                        if base >= until {
                            break 'segments;
                        }
                        if committed && self.txns.hidden(base) { continue; }
                        let len = meta.len as usize;
                        if !records.is_empty() && records.len().saturating_add(len) > max_bytes.max(0) as usize {
                            break 'segments;
                        }
                        let mut batch = vec![0u8; len];
                        segment.file.seek(SeekFrom::Start(pos))?;
                        segment.file.read_exact(&mut batch)?;
                        let decoded = decode_batches(&batch)?;
                        let end = decoded[0].next_offset();
                        if decoded[0].base_offset != base || end != meta.end { return Err(StorageError::Corrupt("index/log mismatch".into())); }
                        if end <= offset { continue; }
                        if end > until { break 'segments; }
                        records.extend_from_slice(&batch);
                    }
                }
            }
        }
        Ok(ReadResult {
            records,
            log_start_offset: self.log_start,
            high_watermark: self.hw,
            log_end_offset: self.next_offset,
        })
    }

    /// Truncate only at a complete batch boundary, invalidating derived caches.
    pub fn truncate_to(&mut self, new_end: i64) -> Result<()> {
        if new_end >= self.next_offset { return Ok(()); }
        if new_end < self.log_start || self.segments.iter().flat_map(|s| &s.index).any(|e| e.base < new_end && new_end < e.end) {
            return Err(StorageError::Corrupt("truncate is not a batch boundary".into()));
        }
        if self.hw > new_end { self.set_high_watermark(new_end)?; }
        let mut keep=Vec::new();
        for mut segment in self.segments.drain(..) {
            let _=fs::remove_file(segment.path.with_extension("index"));
            if segment.base_offset >= new_end {
                fs::remove_file(&segment.path)?; continue;
            }
            segment.index.retain(|entry| entry.end <= new_end);
            segment.len=segment.index.last().map(|e|e.position+e.len).unwrap_or(0);
            segment.next_offset=segment.index.last().map(|e|e.end).unwrap_or(segment.base_offset);
            // Mapped segments are preallocated; shrinking the file under a live
            // mapping would SIGBUS on the next append. Stale bytes past the
            // logical end are overwritten by later appends and skipped by
            // recovery (their offsets no longer validate).
            if segment.map.is_none() { segment.file.set_len(segment.len)?; }
            segment.dirty=true;segment.index_saved=false;keep.push(segment);
        }
        if keep.is_empty() { keep.push(Segment::create(&self.dir,new_end,self.mode,self.segment_max_bytes)?); }
        self.segments=keep;self.next_offset=new_end;self.txns.truncate(new_end);self.producers=producer::Producers::default();
        for entry in self.segments.iter().flat_map(|s| &s.index) {self.producers.record(entry);}
        self.durable=self.durable.min(new_end);self.directory_dirty=true;
        self.rewrite_txn_snapshot();
        self.flush()
    }

    /// Time-based retention: drop sealed segments whose log file was last
    /// written before `now - retention` and whose data is fully under the high
    /// watermark. The active segment is never dropped, so writes keep a home.
    /// Returns the new log start offset (unchanged when nothing expired).
    ///
    /// Segment mtime stands in for the record timestamps Kafka uses: it
    /// freezes once a segment is sealed, which is exactly the "last write"
    /// instant retention needs, without threading timestamps through BatchMeta.
    pub fn enforce_retention(&mut self, retention: Duration) -> Result<i64> {
        self.enforce_retention_as_of(retention, SystemTime::now())
    }

    /// `enforce_retention` with an injectable clock, so tests can expire files
    /// by backdating their mtimes instead of sleeping.
    pub fn enforce_retention_as_of(&mut self, retention: Duration, now: SystemTime) -> Result<i64> {
        let cutoff = now.checked_sub(retention).unwrap_or(now);
        while self.segments.len() > 1 {
            // Never delete data that acks=all consumers or replicas may still
            // be waiting on: the segment must sit entirely under the HW.
            let segment = &self.segments[0];
            if segment.next_offset > self.hw { break; }
            let expired = match segment.file.metadata().and_then(|meta| meta.modified()) {
                Ok(modified) => modified < cutoff,
                Err(_) => break,
            };
            if !expired { break; }
            let segment = self.segments.remove(0);
            let log_path = segment.path.clone();
            let index_path = segment.path.with_extension("index");
            drop(segment); // unmap and close before unlinking
            let _ = fs::remove_file(&log_path);
            let _ = fs::remove_file(&index_path);
            self.directory_dirty = true;
        }
        let new_start = self.segments[0].base_offset;
        if new_start != self.log_start {
            self.log_start = new_start;
            self.txns.drop_below(new_start);
            self.rewrite_txn_snapshot();
            self.flush()?;
        }
        Ok(new_start)
    }

    /// Size-based retention: drop sealed segments entirely under the HW,
    /// oldest first, while the retained bytes exceed `max_bytes`. Same safety
    /// rules as the time-based path — the active segment and data at or past
    /// the HW are never touched, so acks=all replicas never lose what they
    /// are still waiting on. Returns the new log start offset.
    pub fn enforce_retention_bytes(&mut self, max_bytes: u64) -> Result<i64> {
        let total = |segments: &[Segment]| -> u64 { segments.iter().map(|segment| segment.len).sum() };
        while self.segments.len() > 1 && total(&self.segments) > max_bytes {
            if self.segments[0].next_offset > self.hw {
                break;
            }
            let segment = self.segments.remove(0);
            let log_path = segment.path.clone();
            let index_path = segment.path.with_extension("index");
            drop(segment); // unmap and close before unlinking
            let _ = fs::remove_file(&log_path);
            let _ = fs::remove_file(&index_path);
            self.directory_dirty = true;
        }
        let new_start = self.segments[0].base_offset;
        if new_start != self.log_start {
            self.log_start = new_start;
            self.txns.drop_below(new_start);
            self.rewrite_txn_snapshot();
            self.flush()?;
        }
        Ok(new_start)
    }

    /// DeleteRecords (api 21): drop the prefix up to `offset` on request.
    /// Same safety shape as the retention sweeps — whole sealed segments
    /// whose `next_offset <= offset` only, the active segment always kept,
    /// and data at or past the HW never touched (callers reject offsets
    /// beyond the HW before reaching here). An offset below the current
    /// log start is an idempotent no-op; one landing mid-segment stops at
    /// the segment boundary. Returns the low watermark actually reached.
    pub fn delete_records_before(&mut self, offset: i64) -> Result<i64> {
        if offset > self.hw {
            return Err(StorageError::OffsetOutOfRange { offset, start: self.log_start, end: self.hw });
        }
        if offset <= self.log_start {
            return Ok(self.log_start);
        }
        while self.segments.len() > 1 && self.segments[0].next_offset <= offset {
            let segment = self.segments.remove(0);
            let log_path = segment.path.clone();
            let index_path = segment.path.with_extension("index");
            drop(segment); // unmap and close before unlinking
            let _ = fs::remove_file(&log_path);
            let _ = fs::remove_file(&index_path);
            self.directory_dirty = true;
        }
        let new_start = self.segments[0].base_offset;
        if new_start != self.log_start {
            self.log_start = new_start;
            self.txns.drop_below(new_start);
            self.rewrite_txn_snapshot();
            self.flush()?;
        }
        Ok(new_start)
    }

    /// Log compaction (Kafka's `cleanup.policy=compact` core): rewrite the
    /// sealed segment prefix keeping only batches that hold each key's latest
    /// record, copied verbatim so offsets survive (the log end and HW never
    /// move). Keyless, transactional and control batches are always kept; the
    /// active segment is untouched, preserving Kafka's retained tail. Tombstone
    /// records (null value) are kept — physical expiry comes later.
    ///
    /// Crash safety: the rewritten file lands as a sibling first and is then
    /// renamed over the first sealed segment's name; at any interruption the
    /// directory still holds either the old uncompacted prefix or the new
    /// compacted one, both valid log prefixes, so a rerun just recompacts.
    /// Throttled internally: at most one pass per `COMPACT_INTERVAL_MS`.
    pub fn compact(&mut self) -> Result<bool> {
        self.compact_at(u64::MAX, 0)
    }

    /// `delete_retention_ms` bounds how long a tombstone (keyed record with
    /// a null value) is kept after its batch timestamp before it is dropped
    /// physically.
    pub fn compact_at(&mut self, now_ms: u64, delete_retention_ms: u64) -> Result<bool> {
        if self.segments.len() < 2 {
            return Ok(false);
        }
        if self.last_compact_ms.is_some_and(|at| now_ms.saturating_sub(at) < COMPACT_INTERVAL_MS) {
            return Ok(false);
        }
        self.last_compact_ms = Some(now_ms);
        let sealed_len = self.segments.len() - 1;
        let horizon = i64::try_from(now_ms.saturating_sub(delete_retention_ms)).unwrap_or(i64::MAX);
        // Generational scope: segments at or past the clean point. The clean
        // prefix is not read at all in a steady pass, so cost tracks the
        // bytes written since the last pass instead of the log size.
        let mut first = self
            .segments
            .iter()
            .position(|segment| segment.base_offset >= self.clean_offset)
            .unwrap_or(sealed_len)
            .min(sealed_len);
        if first > 0 {
            let clean_bytes: u64 = self.segments[..first].iter().map(|segment| segment.len).sum();
            let dirty_bytes: u64 = self.segments[first..sealed_len].iter().map(|segment| segment.len).sum();
            // Space-amplification bound: once the clean prefix dwarfs the
            // dirty suffix, resweep everything to shed superseded records.
            if clean_bytes > 4 * dirty_bytes {
                first = 0;
            } else if self.scope_has_expired_tombstone(first, sealed_len, horizon) {
                // Dropping a tombstone must not resurrect the older values
                // still living in the clean prefix: the same pass has to
                // clear them, so upgrade to a full sweep.
                first = 0;
            }
        }
        let scope_end = self.segments[first..sealed_len]
            .last()
            .map(|segment| segment.next_offset)
            .unwrap_or(self.clean_offset);
        // Pass 1 — record level: the latest offset of every key.
        let mut latest: BTreeMap<Vec<u8>, i64> = BTreeMap::new();
        let mut keyed = false;
        for segment in &self.segments[first..sealed_len] {
            for meta in &segment.index {
                let raw = read_batch(&segment.file, meta.position, meta.len as usize)?;
                if let Ok(batches) = decode_batches(&raw) {
                    for record in &batches[0].records {
                        if let Some(key) = &record.key {
                            keyed = true;
                            latest.insert(key.clone(), meta.base + record.offset_delta as i64);
                        }
                    }
                }
            }
        }
        if !keyed {
            self.clean_offset = scope_end;
            return Ok(false);
        }
        // Pass 2 — batch level: keep a batch when any of its records is the
        // surviving one for its key (batch granularity keeps bytes verbatim).
        // A surviving tombstone past the retention horizon dies physically.
        let mut kept: Vec<(usize, usize, u64)> = Vec::new(); // (segment, entry, new position)
        let mut position = 0u64;
        for (segment_index, segment) in self.segments[first..sealed_len].iter().enumerate() {
            for (entry, meta) in segment.index.iter().enumerate() {
                let raw = read_batch(&segment.file, meta.position, meta.len as usize)?;
                let survives = decode_batches(&raw).is_ok_and(|batches| {
                    let expired_tombstone = batches[0].max_timestamp < horizon;
                    batches[0].records.iter().any(|record| match &record.key {
                        // Keyless records and control/txn batches always stay.
                        None => true,
                        Some(key) => match latest.get(key) {
                            None => false,
                            Some(&at) => {
                                let offset = meta.base + record.offset_delta as i64;
                                at == offset
                                    && !(record.value.is_none() && expired_tombstone)
                            }
                        },
                    })
                });
                if !survives {
                    continue;
                }
                kept.push((segment_index, entry, position));
                position = position.checked_add(meta.len).expect("compaction position overflow");
            }
        }
        let scope_entries: usize = self.segments[first..sealed_len].iter().map(|s| s.index.len()).sum();
        if kept.len() == scope_entries {
            // Nothing superseded this generation — the scope is now clean.
            self.clean_offset = scope_end;
            return Ok(false);
        }
        // Pass 3 — write the survivors to a sibling of the first participating
        // segment, then swap atomically.
        let first_seg_path = self.segments[first].path.clone();
        let tmp_path = first_seg_path.with_extension("log.tmp");
        let mut out = OpenOptions::new().create(true).write(true).truncate(true).open(&tmp_path)?;
        for &(segment_index, entry, _) in &kept {
            let meta = &self.segments[first + segment_index].index[entry];
            let raw = read_batch(&self.segments[first + segment_index].file, meta.position, meta.len as usize)?;
            out.write_all(&raw)?;
        }
        out.sync_data()?;
        drop(out);
        // Drop the stale index caches (they encode the old layout), remove the
        // superseded segments, and rename the rewrite over the first name.
        let replaced: Vec<PathBuf> = self.segments[first..sealed_len].iter().map(|s| s.path.clone()).collect();
        for path in &replaced {
            let _ = fs::remove_file(path.with_extension("index"));
        }
        for path in &replaced[1..] {
            let _ = fs::remove_file(path);
        }
        fs::rename(&tmp_path, &first_seg_path)?;
        self.directory_dirty = true;
        // Rebuild the compacted segment in memory.
        let base_offset = self.segments[first].base_offset;
        let file = OpenOptions::new().read(true).write(true).open(&first_seg_path)?;
        let index: Vec<BatchMeta> = kept
            .iter()
            .map(|&(segment_index, entry, position)| {
                let mut meta = self.segments[first + segment_index].index[entry].clone();
                meta.position = position;
                meta
            })
            .collect();
        let len = index.last().map(|meta| meta.position + meta.len).unwrap_or(0);
        let next_offset = index.last().map(|meta| meta.end).unwrap_or(base_offset);
        let head = Segment {
            base_offset,
            next_offset,
            path: first_seg_path,
            file,
            len,
            index,
            index_saved: false,
            dirty: true,
            map: None,
            sync_from: len,
        };
        self.segments.splice(first..sealed_len, [head]);
        self.clean_offset = scope_end;
        // Derived state is rebuilt from the surviving metadata: txn events,
        // producer epochs/sequences, snapshot.
        self.txns = crate::txn_index::TxnIndex::default();
        self.producers = producer::Producers::default();
        for meta in self.segments.iter().flat_map(|segment| segment.index.iter()) {
            self.txns.record(meta);
            self.producers.record(meta);
        }
        let new_start = self.segments[0].index.first().map(|meta| meta.base).unwrap_or(self.segments[0].base_offset);
        if new_start != self.log_start {
            self.log_start = new_start;
        }
        self.rewrite_txn_snapshot();
        self.flush()?;
        Ok(true)
    }

    /// Whether any tombstone inside the dirty suffix is past the retention
    /// horizon (used only to decide a full-sweep upgrade).
    fn scope_has_expired_tombstone(&self, first: usize, sealed_len: usize, horizon: i64) -> bool {
        for segment in &self.segments[first..sealed_len] {
            for meta in &segment.index {
                let Ok(raw) = read_batch(&segment.file, meta.position, meta.len as usize) else {
                    continue;
                };
                let Ok(batches) = decode_batches(&raw) else {
                    continue;
                };
                if batches[0].max_timestamp >= horizon {
                    continue;
                }
                if batches[0]
                    .records
                    .iter()
                    .any(|record| record.key.is_some() && record.value.is_none())
                {
                    return true;
                }
            }
        }
        false
    }

    /// Appends not-yet-persisted transaction events to the snapshot. The
    /// snapshot is advisory, so write failures are swallowed: the next open
    /// simply rescans the difference from the segment indexes.
    fn append_txn_snapshot(&mut self) {
        if self.snapshot_flushed >= self.txns.events_len() {
            return;
        }
        if self.txn_snapshot.is_none() {
            let opened = OpenOptions::new()
                .append(true)
                .create(true)
                .open(self.dir.join(TXN_SNAPSHOT_FILE));
            match opened {
                Ok(file) => {
                    self.txn_snapshot = Some(file);
                    self.directory_dirty = true;
                }
                Err(_) => return,
            }
        }
        let mut buf = Vec::new();
        for index in self.snapshot_flushed..self.txns.events_len() {
            encode_txn_record(&mut buf, &self.txns.raw_event(index));
        }
        if let Some(file) = self.txn_snapshot.as_mut() {
            if file.write_all(&buf).is_ok() {
                self.snapshot_flushed = self.txns.events_len();
            }
        }
    }

    /// Rewrites the snapshot from scratch after the event list changed shape
    /// (follower truncation, retention). Best effort for the same reason.
    fn rewrite_txn_snapshot(&mut self) {
        drop(self.txn_snapshot.take());
        let events: Vec<txn_index::RawEvent> = (0..self.txns.events_len())
            .map(|index| self.txns.raw_event(index))
            .collect();
        match write_txn_snapshot(&self.dir, &events) {
            Ok(handle) => {
                self.txn_snapshot = handle;
                self.snapshot_flushed = events.len();
                self.directory_dirty = true;
            }
            // Retry the whole rebuild on the next flush.
            Err(_) => self.snapshot_flushed = 0,
        }
    }

    pub fn flush(&mut self) -> Result<()> {
        if self.mode == PersistenceMode::Mapped {
            // A mapped confirmation already means "in kernel page cache"; the
            // periodic `sync_mapped` owns physical writeback. Nothing to do here
            // except keep sealed-segment indexes fresh.
            let active = self.segments.len() - 1;
            for (number, segment) in self.segments.iter_mut().enumerate() {
                if number < active && !segment.index_saved {
                    segment.index_saved = segment_index::save(&segment.path, segment.base_offset, &segment.index).is_ok();
                }
            }
            self.append_txn_snapshot();
            return Ok(());
        }
        let active = self.segments.len() - 1;
        for (number, segment) in self.segments.iter_mut().enumerate() {
            if segment.dirty {
                segment.file.sync_data()?;
                self.syncs += 1;
                GLOBAL_SYNCS.fetch_add(1, Ordering::Relaxed);
                segment.dirty = false;
            }
            if number < active && !segment.index_saved {
                segment.index_saved = segment_index::save(&segment.path, segment.base_offset, &segment.index).is_ok();
            }
        }
        if self.directory_dirty {
            File::open(&self.dir)?.sync_all()?;
            self.directory_dirty = false;
        }
        self.append_txn_snapshot();
        self.durable = self.next_offset;
        Ok(())
    }

    /// `Mapped` mode only: msync every dirty mapped segment and advance the
    /// durable marker. Called periodically by the broker and once at shutdown.
    /// No-op in `Durable` mode (its `flush` already synced everything).
    pub fn sync_mapped(&mut self) -> Result<()> {
        if self.mode != PersistenceMode::Mapped {
            return Ok(());
        }
        let active = self.segments.len() - 1;
        for (number, segment) in self.segments.iter_mut().enumerate() {
            if let Some(map) = segment.map.as_mut() {
                if segment.dirty && segment.len > segment.sync_from {
                    let page = 4096usize;
                    let from = (segment.sync_from as usize / page) * page;
                    let to = segment.len as usize;
                    map.flush_range(from, to - from)?;
                    self.syncs += 1;
                    GLOBAL_SYNCS.fetch_add(1, Ordering::Relaxed);
                    segment.dirty = false;
                }
                segment.sync_from = segment.len;
            } else if segment.dirty {
                segment.file.sync_data()?;
                self.syncs += 1;
                GLOBAL_SYNCS.fetch_add(1, Ordering::Relaxed);
                segment.dirty = false;
            }
            if number < active && !segment.index_saved {
                segment.index_saved = segment_index::save(&segment.path, segment.base_offset, &segment.index).is_ok();
            }
        }
        if self.directory_dirty {
            File::open(&self.dir)?.sync_all()?;
            self.directory_dirty = false;
        }
        self.append_txn_snapshot();
        self.durable = self.next_offset;
        Ok(())
    }

    /// End offset a replica may advertise to consumers. In `Mapped` mode
    /// everything appended is already in kernel page cache (the same guarantee
    /// Kafka followers give), so the visible end tracks LEO instead of the
    /// lagging msync marker.
    pub fn visible_end(&self) -> i64 {
        match self.mode {
            PersistenceMode::Mapped => self.next_offset,
            PersistenceMode::Durable => self.durable,
        }
    }

    fn write_batch(&mut self, batch: &[u8], decoded: &xkafka_protocol::RecordBatch) -> Result<BatchMeta> {
        let active = self.active()?;
        // Durable segments roll once full (a crossing batch extends the file);
        // mapped segments are preallocated, so a batch that would not fit must
        // roll early or the memcpy would run off the end of the mapping.
        let needs_roll = active.len > 0
            && (active.len >= self.segment_max_bytes
                || (active.map.is_some() && active.len + batch.len() as u64 > self.segment_max_bytes));
        if needs_roll {
            let next_base = self.next_offset;
            let created = Segment::create(&self.dir, next_base, self.mode, self.segment_max_bytes)?;
            self.seal_active();
            self.segments.push(created);
            self.directory_dirty = true;
        }
        let delta = read_batch_last_offset_delta(batch)?;
        let segment = self.active_mut()?;
        segment.dirty = true;
        if let Some(map) = segment.map.as_mut() {
            let start = segment.len as usize;
            map[start..start + batch.len()].copy_from_slice(batch);
        } else {
            segment.file.seek(SeekFrom::Start(segment.len))?;
            segment.file.write_all(batch)?;
        }
        let meta = BatchMeta::new(decoded, segment.len, batch);
        segment.index.push(meta.clone());
        segment.len += batch.len() as u64;
        segment.next_offset = decoded.base_offset + i64::from(delta) + 1;
        Ok(meta)
    }

    /// Drop the active mapping before a segment stops being the tail, syncing
    /// what is already there so no acknowledged mapped bytes depend on this
    /// process keeping the map alive.
    fn seal_active(&mut self) {
        if let Some(segment) = self.segments.last_mut() {
            if segment.map.take().is_some() {
                let _ = segment.file.sync_data();
                segment.dirty = false;
            }
        }
    }

    fn active(&self) -> Result<&Segment> {
        self.segments
            .last()
            .ok_or_else(|| StorageError::Corrupt("no segment".into()))
    }

    fn active_mut(&mut self) -> Result<&mut Segment> {
        self.segments
            .last_mut()
            .ok_or_else(|| StorageError::Corrupt("no segment".into()))
    }

    fn segment_index(&self, offset: i64) -> Option<usize> {
        self.segments.partition_point(|segment| segment.base_offset <= offset).checked_sub(1)
    }

}

impl Segment {
    fn create(dir: &Path, base_offset: i64, mode: PersistenceMode, capacity: u64) -> Result<Self> {
        let path = dir.join(format!("{base_offset:020}.log"));
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&path)?;
        let map = match mode {
            PersistenceMode::Durable => None,
            PersistenceMode::Mapped => {
                // Preallocate so the mapping is stable for the segment's life;
                // a sparse file costs nothing until pages are touched.
                file.set_len(capacity)?;
                Some(map_segment(&file)?)
            }
        };
        Ok(Self {
            base_offset,
            next_offset: base_offset,
            path,
            file,
            len: 0,
            index: Vec::new(),
            index_saved: false,
            dirty: true,
            map,
            sync_from: 0,
        })
    }

    fn recover(dir: &Path, base_offset: i64, sealed: bool, mode: PersistenceMode, capacity: u64) -> Result<Self> {
        let path=dir.join(format!("{base_offset:020}.log"));
        let mut file=OpenOptions::new().read(true).write(true).open(&path)?;
        let mut length=file.metadata()?.len();
        if sealed {
            if let Some(index)=segment_index::load(&path,base_offset) {
                let next_offset=index.last().map(|e|e.end).unwrap_or(base_offset);
                // Mapped files are preallocated: the data end comes from the
                // index, not the file length.
                let len=index.last().map(|e|e.position+e.len).unwrap_or(0);
                return Ok(Self {base_offset,next_offset,path,file,len,index,index_saved:true,dirty:false,map:None,sync_from:len});
            }
        }
        let mut position=0u64;let mut next_offset=base_offset;let mut index=Vec::new();
        while position+12<=length {
            file.seek(SeekFrom::Start(position))?;
            let mut header=[0;12];file.read_exact(&mut header)?;
            if header==[0;12] { break; }
            let len=match batch_frame_len(&header) {
                Ok(len) => len,
                // Garbage or partially written header in an unsealed segment:
                // the written prefix ends here.
                Err(_) if !sealed => break,
                Err(error) => return Err(error.into()),
            };
            if len==0 || position+len as u64>length { break; }
            if len>128*1024*1024 {return Err(StorageError::Corrupt("batch exceeds recovery limit".into()));}
            let mut raw=vec![0;len];raw[..12].copy_from_slice(&header);file.read_exact(&mut raw[12..])?;
            let batches=match decode_batches(&raw) {
                Ok(batches) => batches,
                // A torn tail batch (crash before the sync covered it) ends the
                // written prefix; the stale bytes are overwritten by later
                // appends and never validate against future offsets.
                Err(_) if !sealed => break,
                Err(error) => return Err(error.into()),
            };
            let batch=&batches[0];
            // Compacted segments keep original offsets, so holes inside a
            // segment are legal; a base at or before the previous end is not.
            if batch.base_offset<next_offset || batch.next_offset()<=batch.base_offset {
                if !sealed { break; }
                return Err(StorageError::Corrupt("noncontiguous segment offsets".into()));
            }
            index.push(BatchMeta::new(batch,position,&raw));next_offset=batch.next_offset();position+=len as u64;
        }
        if position!=length {
            if sealed{return Err(StorageError::Corrupt("incomplete sealed segment".into()));}
            if mode==PersistenceMode::Durable {
                file.set_len(position)?;file.sync_data()?;
                length=position;
            }
        }
        let index_saved=sealed && segment_index::save(&path,base_offset,&index).is_ok();
        // Map the unsealed tail for appends; recovery position is the logical end.
        let map=match mode {
            PersistenceMode::Mapped => {
                if length<capacity { file.set_len(capacity)?; }
                Some(map_segment(&file)?)
            }
            PersistenceMode::Durable => None,
        };
        Ok(Self {base_offset,next_offset,path,file,len:position,index,index_saved,dirty:false,map,sync_from:position})
    }
}

/// Memory-map a segment file for appended writes. This is the crate's single
/// unsafe allowance: memmap2 exposes no safe writable-mapping constructor.
#[allow(unsafe_code)]
fn map_segment(file: &File) -> Result<memmap2::MmapMut> {
    // SAFETY: the file is opened read+write by us, is regular, and no other
    // mapping of it is created while the segment lives (one active map per
    // partition log).
    Ok(unsafe { memmap2::MmapMut::map_mut(file)? })
}


pub struct LogManager {
    root: PathBuf,
    logs: BTreeMap<(String, i32), SharedLog>,
    segment_max_bytes: u64,
    mode: PersistenceMode,
}

impl LogManager {
    pub fn open(root: impl AsRef<Path>, segment_max_bytes: u64) -> Result<Self> {
        Self::open_with_mode(root, segment_max_bytes, PersistenceMode::Durable)
    }

    pub fn open_with_mode(root: impl AsRef<Path>, segment_max_bytes: u64, mode: PersistenceMode) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        let mut logs = BTreeMap::new();
        if root.exists() {
            for entry in fs::read_dir(&root)? {
                let entry = entry?;
                if !entry.file_type()?.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().to_string();
                if let Some((topic, partition)) = split_partition_dir(&name) {
                    let log = Log::open_with_mode(entry.path(), segment_max_bytes, mode)?;
                    logs.insert((topic, partition), SharedLog::new(log));
                }
            }
        }
        Ok(Self {
            root,
            logs,
            segment_max_bytes,
            mode,
        })
    }

    pub fn get_or_create(&mut self, topic: &str, partition: i32) -> Result<&mut SharedLog> {
        if !self.logs.contains_key(&(topic.to_string(), partition)) {
            let dir = self.root.join(format!("{topic}-{partition}"));
            let log = Log::open_with_mode(dir, self.segment_max_bytes, self.mode)?;
            self.logs.insert((topic.to_string(), partition), SharedLog::new(log));
        }
        Ok(self.logs.get_mut(&(topic.to_string(), partition)).unwrap())
    }

    pub fn get(&mut self, topic: &str, partition: i32) -> Option<&mut SharedLog> {
        self.logs.get_mut(&(topic.to_string(), partition))
    }

    pub fn flush_all(&mut self) -> Result<()> {
        for log in self.logs.values_mut() {
            log.flush()?;
        }
        Ok(())
    }

    /// `Mapped` mode: msync every log's dirty mapped segments (no-op otherwise).
    pub fn sync_all_mapped(&mut self) -> Result<()> {
        for log in self.logs.values_mut() {
            log.sync_mapped()?;
        }
        Ok(())
    }

    /// Drops a deleted topic's logs and removes their partition directories so a
    /// restart cannot reopen them and resurrect the data.
    pub fn remove(&mut self, topic: &str) -> Result<()> {
        let keys: Vec<_> = self
            .logs
            .keys()
            .filter(|(name, _)| name == topic)
            .cloned()
            .collect();
        for key in &keys {
            if let Some(log) = self.logs.remove(key) {
                drop(log);
            }
            let dir = self.root.join(format!("{topic}-{}", key.1));
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
        }
        if !keys.is_empty() {
            std::fs::File::open(&self.root)?.sync_all()?;
        }
        Ok(())
    }

    /// Every partition this manager currently holds a handle for — the
    /// caller diffs this against its hosted set to find reassignment
    /// departures.
    pub fn keys(&self) -> Vec<(String, i32)> {
        self.logs.keys().cloned().collect()
    }

    /// Drop one partition's local copy (reassignment moved it away). Same
    /// durability shape as `remove`: the SharedLog handle is dropped, the
    /// directory goes, and the parent dir is fsync'd so a crash right after
    /// cannot resurrect the deleted files. Absent partitions are a no-op —
    /// Raft replay after a restart re-derives the same removal.
    pub fn remove_partition(&mut self, topic: &str, partition: i32) -> Result<()> {
        let key = (topic.to_string(), partition);
        if self.logs.remove(&key).is_some() {
            let dir = self.root.join(format!("{topic}-{partition}"));
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
            std::fs::File::open(&self.root)?.sync_all()?;
        }
        Ok(())
    }
}

fn split_partition_dir(name: &str) -> Option<(String, i32)> {
    let (topic, partition) = name.rsplit_once('-')?;
    if topic.is_empty() {
        return None;
    }
    Some((topic.to_string(), partition.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use xkafka_protocol::{encode_batch, Record, RecordBatch};

    fn batch(value: &[u8]) -> Vec<u8> {
        encode_batch(&RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(value.to_vec()),
            headers: Vec::new(),
        }]))
        .unwrap()
    }

    fn batch_at(value: &[u8], ts: i64) -> Vec<u8> {
        let mut raw = RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(value.to_vec()),
            headers: Vec::new(),
        }]);
        raw.base_timestamp = ts;
        raw.max_timestamp = ts;
        encode_batch(&raw).unwrap()
    }

    #[test]
    fn offset_for_timestamp_finds_the_first_matching_batch() {
        let dir = std::env::temp_dir().join(format!("xkafka-ts-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1_000_000).unwrap();
        log.append(&batch_at(b"one", 1_000), 0).unwrap();
        log.append(&batch_at(b"two", 2_000), 0).unwrap();
        log.append(&batch_at(b"three", 3_000), 0).unwrap();

        let (offset, base) = log.offset_for_timestamp(2_500).unwrap();
        assert_eq!(offset, 2, "the 2.5s query lands in the 3s batch");
        assert_eq!(base, 3_000);
        assert_eq!(log.offset_for_timestamp(1_000).unwrap().0, 0, "exact hits return the batch base");
        assert_eq!(log.offset_for_timestamp(500).unwrap().0, 0, "before the log still returns the first batch");
        assert!(log.offset_for_timestamp(9_999).is_none(), "past the end matches nothing");
        let _ = fs::remove_dir_all(&dir);
    }

    fn keyed_tombstone(key: &[u8]) -> Vec<u8> {
        encode_batch(&RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: Some(key.to_vec()),
            value: None,
            headers: Vec::new(),
        }]))
        .unwrap()
    }

    fn keyed_batch(key: &[u8], value: &[u8]) -> Vec<u8> {
        encode_batch(&RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: Some(key.to_vec()),
            value: Some(value.to_vec()),
            headers: Vec::new(),
        }]))
        .unwrap()
    }

    fn value_batch(value: &[u8]) -> Vec<u8> {
        keyed_batch(b"k", value)
    }

    #[test]
    fn compaction_only_rescans_the_dirty_segments() {
        let dir = std::env::temp_dir().join(format!("xk-compact-gen-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 60).unwrap();
        log.append(&keyed_batch(b"a", b"a1"), 0).unwrap();
        log.append(&keyed_batch(b"b", b"b1"), 0).unwrap();
        log.append(&keyed_batch(b"a", b"a2"), 0).unwrap();
        log.append(&keyed_batch(b"c", b"c1"), 0).unwrap();
        log.compact_at(0, u64::MAX).unwrap();
        let head_path = log.segments[0].path.clone();
        let head_len = log.segments[0].len;
        // A fresh dirty suffix: c1 superseded by c2, a superseded again by a3.
        log.append(&keyed_batch(b"c", b"c2"), 0).unwrap();
        log.append(&keyed_batch(b"a", b"a3"), 0).unwrap();
        log.append(&keyed_batch(b"d", b"d1"), 0).unwrap();
        log.compact_at(1_000_000, u64::MAX).unwrap();
        assert_eq!(log.segments[0].path, head_path, "the clean head keeps its file");
        assert_eq!(log.segments[0].len, head_len, "the clean head was not rewritten");
        log.set_high_watermark(log.leo()).unwrap();
        let read = log.read(log.log_start(), 4096, log.high_watermark()).unwrap();
        let mut pairs = Vec::new();
        for batch in decode_batches(&read.records).unwrap() {
            for record in batch.records {
                pairs.push((record.key.clone().unwrap_or_default(), record.value.clone()));
            }
        }
        assert_eq!(
            pairs,
            vec![
                (b"b".to_vec(), Some(b"b1".to_vec())),
                (b"a".to_vec(), Some(b"a2".to_vec())), // kept: the head did not participate
                (b"c".to_vec(), Some(b"c2".to_vec())),
                (b"a".to_vec(), Some(b"a3".to_vec())),
                (b"d".to_vec(), Some(b"d1".to_vec())),
            ]
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expired_tombstones_are_physically_dropped() {
        let dir = std::env::temp_dir().join(format!("xk-compact-exp-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 60).unwrap();
        log.append(&keyed_batch(b"a", b"v1"), 0).unwrap();
        log.append(&keyed_tombstone(b"a"), 0).unwrap();
        log.append(&keyed_batch(b"b", b"b1"), 0).unwrap();
        log.append(&keyed_batch(b"x", b"x1"), 0).unwrap();
        // A far-future clock against a 1ms retention: the tombstone is expired.
        log.compact_at(10_000_000_000_000, 1).unwrap();
        log.set_high_watermark(log.leo()).unwrap();
        let read = log.read(log.log_start(), 4096, log.high_watermark()).unwrap();
        let mut keys = Vec::new();
        for batch in decode_batches(&read.records).unwrap() {
            for record in batch.records {
                keys.push(record.key.clone().unwrap_or_default());
            }
        }
        assert_eq!(keys, vec![b"b".to_vec(), b"x".to_vec()], "the tombstone and its value are both gone");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn fresh_tombstones_survive_compaction() {
        let dir = std::env::temp_dir().join(format!("xk-compact-fresh-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 60).unwrap();
        log.append(&keyed_batch(b"a", b"v1"), 0).unwrap();
        log.append(&keyed_tombstone(b"a"), 0).unwrap();
        log.append(&keyed_batch(b"b", b"b1"), 0).unwrap();
        log.append(&keyed_batch(b"x", b"x1"), 0).unwrap();
        log.compact_at(0, u64::MAX).unwrap();
        log.set_high_watermark(log.leo()).unwrap();
        let read = log.read(log.log_start(), 4096, log.high_watermark()).unwrap();
        let mut pairs = Vec::new();
        for batch in decode_batches(&read.records).unwrap() {
            for record in batch.records {
                pairs.push((record.key.clone().unwrap_or_default(), record.value.clone()));
            }
        }
        assert_eq!(
            pairs,
            vec![
                (b"a".to_vec(), None), // the fresh tombstone keeps shading the deleted value
                (b"b".to_vec(), Some(b"b1".to_vec())),
                (b"x".to_vec(), Some(b"x1".to_vec())),
            ]
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn tombstone_expiry_upgrades_to_a_full_sweep() {
        let dir = std::env::temp_dir().join(format!("xk-compact-res-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 60).unwrap();
        log.append(&keyed_batch(b"a", b"v1"), 0).unwrap();
        log.append(&keyed_batch(b"b", b"b1"), 0).unwrap();
        log.append(&keyed_batch(b"x", b"x1"), 0).unwrap();
        log.compact_at(0, u64::MAX).unwrap();
        // Round 2: only the tombstone batch is dirty; deleting it without
        // touching the clean head would resurrect a=v1.
        log.append(&keyed_tombstone(b"a"), 0).unwrap();
        log.append(&keyed_batch(b"y", b"y1"), 0).unwrap();
        log.compact_at(10_000_000_000_000, 1).unwrap();
        log.set_high_watermark(log.leo()).unwrap();
        let read = log.read(log.log_start(), 4096, log.high_watermark()).unwrap();
        let mut keys = Vec::new();
        for batch in decode_batches(&read.records).unwrap() {
            for record in batch.records {
                keys.push(record.key.clone().unwrap_or_default());
            }
        }
        assert_eq!(keys, vec![b"b".to_vec(), b"x".to_vec(), b"y".to_vec()], "a is fully gone — no resurrection");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_records_before_drops_whole_sealed_segments() {
        let dir = std::env::temp_dir().join(format!("xk-delrec-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 60).unwrap();
        // Four one-batch segments: offsets 0..4, the last is the active one.
        for value in [b"v0".as_slice(), b"v1".as_slice(), b"v2".as_slice(), b"v3".as_slice()] {
            log.append(&value_batch(value), 0).unwrap();
        }
        log.set_high_watermark(4).unwrap();
        assert_eq!(log.segments.len(), 4, "one batch per segment");

        // Delete up to offset 2: the two sealed segments under it go away,
        // the active segment (v3) survives, and the log start lands on the
        // first retained segment's base offset.
        let reached = log.delete_records_before(2).unwrap();
        assert_eq!(reached, 2);
        assert_eq!(log.log_start(), 2);
        assert_eq!(log.segments.len(), 2, "only the prefix under the offset goes");
        let read = log.read(log.log_start(), 10, log.high_watermark()).unwrap();
        let values: Vec<Vec<u8>> = decode_batches(&read.records)
            .unwrap_or_default()
            .into_iter()
            .flat_map(|batch| batch.records)
            .map(|record| record.value.unwrap_or_default())
            .collect();
        assert!(values.iter().any(|value| value.as_slice() == b"v2"));
        assert!(values.iter().all(|value| value.as_slice() != b"v0" && value.as_slice() != b"v1"));

        // An offset below the log start is an idempotent no-op.
        assert_eq!(log.delete_records_before(0).unwrap(), 2);

        // Past the high watermark is refused outright.
        assert!(log.delete_records_before(5).is_err());

        // The deletion survives a reopen.
        drop(log);
        let log = Log::open(&dir, 60).unwrap();
        assert_eq!(log.log_start(), 2);
        assert_eq!(log.segments.len(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_dirty_ratio_upgrades_to_a_full_sweep() {
        let dir = std::env::temp_dir().join(format!("xk-compact-ratio-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 60).unwrap();
        // Small-valued a batches plus fat b..g batches. The first pass merges
        // the sealed prefix (a=v0 superseded) into one ~1097-byte head; the
        // dirty suffix that follows is two small segments (h = 70B, a=v2 =
        // 71B) = 141 bytes — 1097 > 4 x 141 forces the full sweep, which
        // sheds a=v1 out of the clean head.
        let fat = [7u8; 100];
        log.append(&keyed_batch(b"a", b"v0"), 0).unwrap();
        log.append(&keyed_batch(b"a", b"v1"), 0).unwrap();
        for key in [b"b", b"c", b"d", b"e", b"f", b"g"] {
            log.append(&keyed_batch(key, &fat), 0).unwrap();
        }
        log.append(&keyed_batch(b"h", b"1"), 0).unwrap(); // stays active after round 1
        log.compact_at(0, u64::MAX).unwrap();
        assert_eq!(log.segments.len(), 2, "head + the active h batch");
        // a=v2 rolls h out and then x rolls a=v2 into the sealed suffix.
        log.append(&keyed_batch(b"a", b"v2"), 0).unwrap();
        log.append(&keyed_batch(b"x", b"1"), 0).unwrap();
        log.compact_at(1_000_000, u64::MAX).unwrap();
        log.set_high_watermark(log.leo()).unwrap();
        let read = log.read(log.log_start(), 8192, log.high_watermark()).unwrap();
        let mut values = Vec::new();
        let mut saw_x = false;
        for batch in decode_batches(&read.records).unwrap() {
            for record in batch.records {
                if let Some(key) = record.key.as_deref() {
                    if key == b"a" {
                        values.push(record.value.clone().unwrap_or_default());
                    }
                    if key == b"x" {
                        saw_x = true;
                    }
                }
            }
        }
        assert_eq!(values, vec![b"v2".to_vec()], "the full sweep dropped a=v1 out of the clean head");
        assert!(saw_x, "the newest batch survived the sweep");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_keeps_the_latest_record_per_key() {
        let dir = std::env::temp_dir().join(format!("xk-compact-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 60).unwrap();
        log.append(&keyed_batch(b"a", b"a1"), 0).unwrap();
        log.append(&keyed_batch(b"b", b"b1"), 0).unwrap();
        log.append(&keyed_batch(b"a", b"a2"), 0).unwrap();
        log.append(&keyed_batch(b"c", b"c1"), 0).unwrap();
        let leo = log.leo();
        log.set_high_watermark(leo).unwrap();

        log.compact().unwrap();
        assert_eq!(log.log_start(), 1, "the superseded head batch is gone");
        // Each key survives with its latest value; the superseded a1 is gone.
        let read = log.read(log.log_start(), 4096, leo).unwrap();
        let mut batches = decode_batches(&read.records).unwrap();
        let mut seen: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for batch in &batches {
            for record in &batch.records {
                seen.push((record.key.clone().unwrap_or_default(), record.value.clone().unwrap_or_default()));
            }
        }
        seen.sort();
        assert_eq!(seen, vec![(b"a".to_vec(), b"a2".to_vec()), (b"b".to_vec(), b"b1".to_vec()), (b"c".to_vec(), b"c1".to_vec())]);
        assert_eq!(log.leo(), leo, "the log end offset never moves");
        assert!(read.records.len() < 4 * 90, "superseded batches were physically dropped");

        // The compacted view survives a reopen.
        drop(log);
        let mut log = Log::open(&dir, 60).unwrap();
        let reread = log.read(log.log_start(), 4096, leo).unwrap();
        assert_eq!(reread.records, read.records);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn size_retention_drops_oldest_sealed_segments_under_the_cap() {
        let dir = std::env::temp_dir().join(format!("xk-size-retention-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        // Tiny segments: every append seals the previous one.
        let mut log = Log::open(&dir, 90).unwrap();
        for index in 0..4u8 {
            log.append(&batch(&[index; 40]), 0).unwrap();
        }
        assert!(log.segments.len() >= 3, "several sealed segments exist");
        log.set_high_watermark(log.leo()).unwrap();
        let before = log.log_start();

        // A cap below the total drops the oldest sealed segments only; the
        // active segment always survives.
        let removed = log.enforce_retention_bytes(90).unwrap();
        assert!(removed > before, "the oldest segments were dropped: {before} -> {removed}");
        assert!(log.segments.len() >= 1, "the active segment survives");
        assert_eq!(log.log_start(), removed);
        let retained: u64 = log.segments.iter().map(|segment| segment.len).sum();
        assert!(retained <= 90 + log.segments.last().unwrap().len,
            "retained bytes are within the cap plus the active segment");

        // Data past the new log start is still readable and the log reopens
        // with the same view.
        let expected = log.log_start();
        drop(log);
        let log = Log::open(&dir, 90).unwrap();
        assert_eq!(log.log_start(), expected);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expected_sequence_is_rebuilt_from_the_retained_log() {
        let dir = std::env::temp_dir().join(format!("xk-seq-rebuild-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 80).unwrap();
        let mut data = decode_batches(&batch(b"one")).unwrap().remove(0);
        data.producer_id = 5;
        data.producer_epoch = 0;
        data.base_sequence = 0;
        log.append(&encode_batch(&data).unwrap(), 0).unwrap();
        drop(log);
        let log = Log::open(&dir, 80).unwrap();
        assert_eq!(log.expected_sequence(5, 0), Some(1), "next sequence survives the reopen");
        assert_eq!(log.expected_sequence(5, 1), Some(0), "a newer epoch starts a fresh generation");
        assert_eq!(log.expected_sequence(6, 0), Some(0), "an unseen producer starts at zero");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn plan_lets_control_batches_through() {
        let dir = std::env::temp_dir().join(format!("xk-ctrl-plan-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 80).unwrap();
        let mut data = |seq: i32| {
            let mut batch = decode_batches(&batch(b"payload")).unwrap().remove(0);
            batch.producer_id = 9;
            batch.producer_epoch = 3;
            batch.base_sequence = seq;
            encode_batch(&batch).unwrap()
        };
        // A marker carries base_sequence 0 and shares the producer with the
        // data batches; it must not consume or collide with that producer's
        // sequence space.
        let marker = encode_batch(&RecordBatch::control_marker(9, 3, true)).unwrap();
        log.append_idempotent_buffered(&data(0), 0).unwrap();
        log.append_idempotent_buffered(&marker, 0)
            .expect("control markers bypass the sequence plan");
        log.append_idempotent_buffered(&data(1), 0)
            .expect("the marker did not consume sequence space");
        assert_eq!(log.leo(), 3);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn append_read_reopen_and_truncate() {
        let dir = std::env::temp_dir().join(format!("xkafka-log-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 80).unwrap();
        let first = log.append(&batch(b"a"), 0).unwrap();
        let second = log.append(&batch(b"b"), 0).unwrap();
        assert_eq!(first.base_offset, 0);
        assert_eq!(second.base_offset, 1);
        log.set_high_watermark(log.leo()).unwrap();
        let read = log.read(0, 1024, log.high_watermark()).unwrap();
        let decoded = decode_batches(&read.records).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[1].records[0].value.as_deref(), Some(b"b".as_slice()));
        log.truncate_to(1).unwrap();
        assert_eq!(log.leo(), 1);
        drop(log);
        let log = Log::open(&dir, 80).unwrap();
        assert_eq!(log.leo(), 1);
        assert_eq!(log.high_watermark(), 1);
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn bounded_read_does_not_touch_later_batches() {
        let dir = std::env::temp_dir().join(format!("xkafka-bounded-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1_000_000).unwrap();
        let raw = batch(b"one");
        log.append(&raw, 0).unwrap();
        log.append(&batch(b"two"), 0).unwrap();
        // The indexed first batch remains readable even if later bytes cannot be read.
        log.segments[0].file.set_len(raw.len() as u64).unwrap();
        let read = log.read(0, raw.len() as i32, 2).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    /// Backdate a segment's log file so `enforce_retention_as_of` sees it as
    /// expired without sleeping.
    fn backdate(path: &Path, age: Duration) {
        let file = OpenOptions::new().append(true).open(path).unwrap();
        file.set_times(
            std::fs::FileTimes::new()
                .set_modified(SystemTime::now().checked_sub(age).unwrap()),
        )
        .unwrap();
    }

    /// Mapped regression: a restart with rolled (sealed) segments must load
    /// their saved indexes instead of failing recovery. Sealed mapped files are
    /// preallocated to capacity, so an index is valid even though the batch
    /// bytes sum to less than the file length.
    #[test]
    fn mapped_reopen_with_sealed_segments_loads_indexes() {
        let dir = std::env::temp_dir().join(format!("xkafka-mapped-sealed-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open_with_mode(&dir, 4096, PersistenceMode::Mapped).unwrap();
        for number in 0..50 {
            let raw = encode_batch(&RecordBatch::new(vec![Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: None,
                value: Some(vec![b'x'; 200]),
                headers: Vec::new(),
            }]))
            .unwrap();
            log.append(&raw, 0).unwrap();
            if number % 10 == 0 {
                log.sync_mapped().unwrap();
            }
        }
        log.set_high_watermark(log.leo()).unwrap();
        log.sync_mapped().unwrap();
        assert!(log.segments.len() >= 2, "small segment cap must have rolled");
        let leo = log.leo();
        drop(log);
        let mut log = Log::open_with_mode(&dir, 4096, PersistenceMode::Mapped).unwrap();
        assert_eq!(log.leo(), leo);
        assert_eq!(log.high_watermark(), leo);
        let read = log.read(0, 1024 * 1024, leo).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), 50);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retention_deletes_expired_segments_and_advances_log_start() {
        let dir = std::env::temp_dir().join(format!("xkafka-retention-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1).unwrap(); // roll a segment per batch
        let total = 6;
        for number in 0..total {
            log.append(&batch(format!("r{number}").as_bytes()), 0).unwrap();
        }
        log.set_high_watermark(log.leo()).unwrap();
        let segment_count = log.segments.len();
        assert!(segment_count >= 3, "small segment cap must roll segments");
        for segment in &log.segments[..segment_count - 1] {
            backdate(&segment.path, Duration::from_secs(2 * 3600));
        }
        let now = SystemTime::now();
        // Nothing deleted while every segment is younger than the horizon.
        let start = log.enforce_retention_as_of(Duration::from_secs(24 * 3600), now).unwrap();
        assert_eq!(start, 0);
        // One-hour horizon: all backdated sealed segments go, active stays.
        let start = log.enforce_retention_as_of(Duration::from_secs(3600), now).unwrap();
        assert_eq!(start, log.segments[0].base_offset);
        assert!(start > 0, "expired sealed segments must be dropped");
        assert_eq!(log.segments.len(), 1, "only the active segment survives");
        assert_eq!(log.leo(), total as i64);
        // Reads below the new start are out of range; the tail stays readable.
        assert!(matches!(
            log.read(0, 1024, log.high_watermark()),
            Err(StorageError::OffsetOutOfRange { .. })
        ));
        let read = log.read(start, 1024, log.high_watermark()).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), (total as i64 - start) as usize);
        // The surviving state reopens consistently: no resurrected segments.
        drop(log);
        let mut log = Log::open(&dir, 1).unwrap();
        assert_eq!(log.leo(), total as i64);
        assert_eq!(log.log_start(), start);
        assert!(matches!(
            log.read(0, 1024, log.high_watermark()),
            Err(StorageError::OffsetOutOfRange { .. })
        ));
        let deleted: Vec<_> = fs::read_dir(&dir).unwrap().filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(deleted.iter().filter(|n| n.ends_with(".log")).count(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retention_stops_at_the_high_watermark() {
        let dir = std::env::temp_dir().join(format!("xkafka-retention-hw-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1).unwrap();
        for number in 0..4 {
            log.append(&batch(format!("r{number}").as_bytes()), 0).unwrap();
        }
        // HW covers only offset 0: the first segment (0..1) is fully under the
        // HW and may go; every later segment holds data acks=all consumers or
        // replicas may still be waiting on and must survive despite old mtimes.
        log.set_high_watermark(1).unwrap();
        for segment in &log.segments[..log.segments.len() - 1] {
            backdate(&segment.path, Duration::from_secs(24 * 3600));
        }
        let start = log
            .enforce_retention_as_of(Duration::from_secs(3600), SystemTime::now())
            .unwrap();
        assert_eq!(start, 1, "only the segment fully under the HW may be dropped");
        assert_eq!(log.segments.len(), 3, "HW-protected segments survive");
        assert_eq!(log.leo(), 4);
        let read = log.read(start, 1024, log.leo()).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), 3);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_budget_stops_across_segments() {
        let dir = std::env::temp_dir().join(format!("xkafka-budget-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1).unwrap();
        let large = batch(&[1; 100]);
        let small = batch(b"x");
        log.append(&large, 0).unwrap();
        log.append(&large, 0).unwrap();
        log.append(&small, 0).unwrap();
        let read = log.read(0, (large.len()+small.len()) as i32, 3).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), 1, "never skip an oversized intervening batch");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn higher_epoch_marker_closes_the_older_epoch_transaction() {
        // A timed-out transaction is aborted by a marker written at the bumped
        // epoch; the marker must still close (and hide) the transaction the
        // producer opened at its previous epoch.
        let dir = std::env::temp_dir().join(format!("xkafka-txn-epoch-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 80).unwrap();
        let mut data = decode_batches(&batch(b"hung")).unwrap().remove(0);
        data.producer_id = 9;
        data.producer_epoch = 0;
        data.attributes = 0x10;
        log.append(&encode_batch(&data).unwrap(), 0).unwrap();
        log.append(&encode_batch(&RecordBatch::control_marker(9, 1, false)).unwrap(), 0).unwrap();
        log.set_high_watermark(2).unwrap();
        let read = log.read_committed(0, 1024).unwrap();
        assert!(read.read.records.is_empty(), "the aborted records stay hidden");
        assert_eq!(read.last_stable_offset, 2, "LSO moves past the closed transaction");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn transaction_index_respects_hw_repeated_epoch_reopen_and_truncate() {
        let dir = std::env::temp_dir().join(format!("xkafka-txn-index-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 80).unwrap();
        let mut data = decode_batches(&batch(b"aborted")).unwrap().remove(0);
        data.producer_id = 7;
        data.producer_epoch = 0;
        data.attributes = 0x10;
        log.append(&encode_batch(&data).unwrap(), 0).unwrap();
        log.append(&encode_batch(&RecordBatch::control_marker(7, 0, false)).unwrap(), 0).unwrap();
        log.set_high_watermark(1).unwrap();
        assert_eq!(log.read_committed(0, 1024).unwrap().last_stable_offset, 0);
        log.set_high_watermark(2).unwrap();
        assert!(log.read_committed(0, 1024).unwrap().read.records.is_empty());
        data.records[0].value = Some(b"committed".to_vec());
        log.append(&encode_batch(&data).unwrap(), 0).unwrap();
        log.append(&encode_batch(&RecordBatch::control_marker(7, 0, true)).unwrap(), 0).unwrap();
        log.set_high_watermark(4).unwrap();
        let read = log.read_committed(0, 1024).unwrap();
        let decoded = decode_batches(&read.read.records).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].base_offset, 2);
        drop(log);
        let mut log = Log::open(&dir, 80).unwrap();
        assert_eq!(log.read_committed(0, 1024).unwrap().read.records, read.read.records);
        log.truncate_to(3).unwrap();
        assert_eq!(log.read_committed(0, 1024).unwrap().last_stable_offset, 2);
        fs::remove_dir_all(dir).unwrap();
    }

    /// The flush-time transaction snapshot must restore identical visibility
    /// after reopen, tolerate a torn tail (truncated to the last intact
    /// record), and fall back to a full segment rescan when the file is gone.
    #[test]
    fn txn_snapshot_survives_reopen_torn_tail_and_removal() {
        let dir = std::env::temp_dir().join(format!("xkafka-txn-snap-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 80).unwrap();
        let mut data = decode_batches(&batch(b"aborted")).unwrap().remove(0);
        data.producer_id = 7;
        data.producer_epoch = 0;
        data.attributes = 0x10;
        log.append(&encode_batch(&data).unwrap(), 0).unwrap();
        log.append(&encode_batch(&RecordBatch::control_marker(7, 0, false)).unwrap(), 0).unwrap();
        data.records[0].value = Some(b"committed".to_vec());
        log.append(&encode_batch(&data).unwrap(), 0).unwrap();
        log.append(&encode_batch(&RecordBatch::control_marker(7, 0, true)).unwrap(), 0).unwrap();
        log.set_high_watermark(4).unwrap();
        log.flush().unwrap();
        assert!(dir.join("txn.snapshot").exists(), "flush persists the event snapshot");
        let committed = log.read_committed(0, 1024).unwrap();
        assert_eq!(committed.aborted.len(), 1);
        drop(log);

        // A torn write at the file tail: the open truncates to the last intact
        // record and rescans the difference from the segment indexes.
        let mut snapshot = OpenOptions::new().append(true).open(dir.join("txn.snapshot")).unwrap();
        snapshot.write_all(&[0xFF; 40]).unwrap();
        drop(snapshot);
        let mut log = Log::open(&dir, 80).unwrap();
        let restored = log.read_committed(0, 1024).unwrap();
        assert_eq!(restored.read.records, committed.read.records);
        assert_eq!(restored.aborted, committed.aborted);
        drop(log);

        // No snapshot at all: the open falls back to scanning every segment.
        fs::remove_file(dir.join("txn.snapshot")).unwrap();
        let mut log = Log::open(&dir, 80).unwrap();
        let rescanned = log.read_committed(0, 1024).unwrap();
        assert_eq!(rescanned.read.records, committed.read.records);
        assert_eq!(rescanned.aborted, committed.aborted);
        fs::remove_dir_all(dir).unwrap();
    }

    /// Truncation reshapes the event list, so the snapshot must be rewritten,
    /// not appended to: a stale prefix would be filtered on open, but a compact
    /// file keeps the next open's rescan window tight.
    #[test]
    fn txn_snapshot_is_rewritten_after_truncate() {
        let dir = std::env::temp_dir().join(format!("xkafka-txn-snap-cut-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 80).unwrap();
        let mut data = decode_batches(&batch(b"txn")).unwrap().remove(0);
        data.producer_id = 7;
        data.producer_epoch = 0;
        data.attributes = 0x10;
        for round in 0..4 {
            log.append(&encode_batch(&data).unwrap(), 0).unwrap();
            log.append(&encode_batch(&RecordBatch::control_marker(7, 0, true)).unwrap(), 0).unwrap();
        }
        log.set_high_watermark(8).unwrap();
        log.flush().unwrap();
        let full = fs::metadata(dir.join("txn.snapshot")).unwrap().len();
        log.truncate_to(4).unwrap();
        let cut = fs::metadata(dir.join("txn.snapshot")).unwrap().len();
        assert!(cut < full, "truncation compacts the snapshot instead of appending");
        drop(log);
        let mut log = Log::open(&dir, 80).unwrap();
        assert_eq!(log.leo(), 4);
        assert_eq!(log.read_committed(0, 1024).unwrap().aborted.len(), 0, "no events survive past the truncation point");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn buffered_append_flushes_all_rolled_segments() {
        let dir = std::env::temp_dir().join(format!("xkafka-group-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1).unwrap();
        for _ in 0..3 { log.append_buffered(&batch(b"group"), 0).unwrap(); }
        assert_eq!(log.leo(), 3);
        assert_eq!(log.durable_offset(), 0);
        log.flush().unwrap();
        assert_eq!(log.durable_offset(), 3);
        assert_eq!(log.sync_count(), 3);
        log.flush().unwrap();
        assert_eq!(log.sync_count(), 3, "clean segments must not be synced again");
        drop(log);
        let mut log = Log::open(&dir, 1).unwrap();
        assert_eq!(decode_batches(&log.read(0, 1024, 3).unwrap().records).unwrap().len(), 3);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn partial_high_watermark_never_exposes_open_transaction_or_batch_suffix() {
        let dir = std::env::temp_dir().join(format!("xkafka-partial-hw-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1_000_000).unwrap();
        let mut data = decode_batches(&batch(b"a")).unwrap().remove(0);
        data.records = (0..3).map(|offset_delta| Record { offset_delta, timestamp_delta: 0,
            key: None, value: Some(b"txn".to_vec()), headers: vec![] }).collect();
        data.last_offset_delta = 2;
        data.producer_id = 7;
        data.producer_epoch = 0;
        data.attributes = 0x10;
        log.append(&encode_batch(&data).unwrap(), 0).unwrap();
        log.set_high_watermark(1).unwrap();
        let got = log.read_committed(0, 1024).unwrap();
        assert_eq!(got.last_stable_offset, 0);
        assert!(got.read.records.is_empty());
        assert!(log.read(0, 1024, 1).unwrap().records.is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn mapped_mode_append_read_restart_and_msync() {
        let dir = std::env::temp_dir().join(format!("xkafka-mapped-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        log.append(&batch(b"a"), 0).unwrap();
        log.append(&batch(b"b"), 0).unwrap();
        log.set_high_watermark(2).unwrap();
        // Confirms are memcpy-only: the periodic sync owns physical writeback,
        // and `flush` in this mode must not pretend the data hit the platter.
        log.flush().unwrap();
        assert_eq!(log.durable_offset(), 0, "mapped flush must not advance durability");
        assert_eq!(log.visible_end(), 2, "mapped reads come from kernel page cache");
        log.sync_mapped().unwrap();
        assert_eq!(log.durable_offset(), 2);
        assert_eq!(log.sync_count(), 1);
        log.sync_mapped().unwrap();
        assert_eq!(log.sync_count(), 1, "clean segments must not be msynced again");
        let read = log.read(0, 1024, 2).unwrap();
        assert_eq!(decode_batches(&read.records).unwrap().len(), 2);
        drop(log);
        // Restart: kernel writeback (or the msync above) left complete batches.
        let mut log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        assert_eq!(log.leo(), 2);
        let read = log.read(0, 1024, 2).unwrap();
        let decoded = decode_batches(&read.records).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[1].records[0].value.as_deref(), Some(b"b".as_slice()));
        // Appends continue at the right offset on the re-created mapping.
        let third = log.append(&batch(b"c"), 0).unwrap();
        assert_eq!(third.base_offset, 2);
        log.sync_mapped().unwrap();
        drop(log);
        let log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        assert_eq!(log.leo(), 3);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn mapped_mode_torn_tail_recovers_to_batch_boundary() {
        let dir = std::env::temp_dir().join(format!("xkafka-mapped-torn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        log.append(&batch(b"first"), 0).unwrap();
        let raw = batch(b"second");
        log.append(&raw, 0).unwrap();
        log.sync_mapped().unwrap();
        // Simulate a power loss that wrote only part of the second batch: the
        // mapping is gone with the process, so smash the tail through the file.
        let file_len = log.segments[0].file.metadata().unwrap().len();
        let mut file = fs::OpenOptions::new().write(true).open(&log.segments[0].path).unwrap();
        file.seek(SeekFrom::Start(raw.len() as u64)).unwrap();
        file.write_all(&[0x99u8; 8]).unwrap();
        drop(file);
        drop(log);
        let mut log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        assert_eq!(log.leo(), 1, "torn tail must truncate to the last complete batch");
        assert_eq!(log.high_watermark().min(1), log.high_watermark());
        // The stale bytes are overwritten by the next append at the same spot.
        log.append(&batch(b"again"), 0).unwrap();
        log.sync_mapped().unwrap();
        drop(log);
        let mut log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        assert_eq!(log.leo(), 2);
        let decoded = decode_batches(&log.read(0, 1024, 2).unwrap().records).unwrap();
        assert_eq!(decoded[1].records[0].value.as_deref(), Some(b"again".as_slice()));
        let _ = file_len;
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn mapped_mode_truncate_keeps_preallocated_file_writable() {
        let dir = std::env::temp_dir().join(format!("xkafka-mapped-trunc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        log.append(&batch(b"one"), 0).unwrap();
        log.append(&batch(b"two"), 0).unwrap();
        log.truncate_to(1).unwrap();
        assert_eq!(log.leo(), 1);
        // Appends after truncation must not SIGBUS: the file stays preallocated.
        log.append(&batch(b"three"), 0).unwrap();
        log.sync_mapped().unwrap();
        drop(log);
        let mut log = Log::open_with_mode(&dir, 1_000_000, PersistenceMode::Mapped).unwrap();
        assert_eq!(log.leo(), 2);
        let decoded = decode_batches(&log.read(0, 1024, 2).unwrap().records).unwrap();
        assert_eq!(decoded[1].records[0].value.as_deref(), Some(b"three".as_slice()));
        fs::remove_dir_all(dir).unwrap();
    }

    /// The progress stamp moves when a replica advances or reaches the log end,
    /// and stays put while it keeps fetching from the same offset behind the
    /// leader. That is what separates "slower than the writer" from "stalled".
    #[test]
    fn follower_progress_time_tracks_advancement_and_catch_up() {
        let dir = std::env::temp_dir().join(format!("xkafka-replica-progress-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut log = Log::open(&dir, 1_000_000).unwrap();
        for value in [b"a".as_slice(), b"b", b"c"] {
            log.append(&batch(value), 0).unwrap();
        }
        assert_eq!(log.leo(), 3);
        assert_eq!(log.follower_progress_ms(2), None, "no fetch yet");

        // First contact while behind: the baseline starts the lag clock.
        log.note_follower(2, 1, 1_000);
        assert_eq!(log.follower_end(2), 1);
        assert_eq!(log.follower_progress_ms(2), Some(1_000));

        // Advancing while still behind counts as progress.
        log.note_follower(2, 2, 2_000);
        assert_eq!(log.follower_progress_ms(2), Some(2_000));

        // Same offset, still behind: no refresh, the stall clock runs.
        log.note_follower(2, 2, 3_000);
        assert_eq!(log.follower_progress_ms(2), Some(2_000));

        // Reaching the log end refreshes even without an advance.
        log.note_follower(2, 3, 4_000);
        assert_eq!(log.follower_progress_ms(2), Some(4_000));

        // An idle replica that stays level keeps refreshing.
        log.note_follower(2, 3, 5_000);
        assert_eq!(log.follower_progress_ms(2), Some(5_000));

        drop(log);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn remove_partition_deletes_only_that_partition() {
        let dir = std::env::temp_dir().join(format!("xkafka-rm-part-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut manager = LogManager::open(&dir, 1 << 20).unwrap();
        for partition in [0i32, 1] {
            let log = manager.get_or_create("orders", partition).unwrap();
            let shared = log.clone();
            drop(log);
            shared.with_log(|log| {
                log.append(&batch(b"payload"), 0)?;
                log.flush()
            })
            .unwrap();
        }
        manager.remove_partition("orders", 0).unwrap();
        assert!(!dir.join("orders-0").exists(), "the reassigned-away partition directory must go");
        assert!(dir.join("orders-1").exists(), "the staying partition must survive");
        assert!(manager.get("orders", 0).is_none());
        assert!(manager.get("orders", 1).is_some());
        // Removing an absent partition is a no-op (replay after a restart).
        manager.remove_partition("orders", 0).unwrap();
        manager.remove_partition("gone", 7).unwrap();
        let _ = fs::remove_dir_all(&dir);
    }
}
