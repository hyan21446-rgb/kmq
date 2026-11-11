use crate::{AppendResult, CommittedRead, Log, ReadResult, Result, StorageError};
use std::sync::{Arc, Mutex, atomic::{AtomicI64, Ordering}};

/// One shared log instance per partition; control and data paths use the same lock.
#[derive(Clone)]
pub struct SharedLog(Arc<Mutex<Log>>, tokio::sync::watch::Sender<()>, Arc<AtomicI64>, Arc<AtomicI64>);
impl SharedLog {
    pub fn new(log: Log) -> Self {
        let hw=Arc::new(AtomicI64::new(log.high_watermark()));
        let durable=Arc::new(AtomicI64::new(log.durable_offset()));
        Self(Arc::new(Mutex::new(log)), tokio::sync::watch::channel(()).0, hw, durable)
    }
    pub fn durable_offset(&self) -> i64 { self.3.load(Ordering::Acquire) }
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<()> {
        self.1.subscribe()
    }
    pub fn with_log<T>(&self, f: impl FnOnce(&mut Log) -> Result<T>) -> Result<T> {
        let mut log = self
            .0
            .lock()
            .map_err(|_| StorageError::Corrupt("partition lock poisoned".into()))?;
        let before = (log.leo(), log.high_watermark(), log.log_start());
        let result = f(&mut log);
        let changed = before != (log.leo(), log.high_watermark(), log.log_start());
        self.2.store(log.high_watermark(), Ordering::Release);
        self.3.store(log.durable_offset(), Ordering::Release);
        drop(log);
        if changed {
            self.1.send_replace(());
        }
        result
    }
    pub fn leo(&self) -> i64 {
        self.0.lock().expect("partition poisoned").leo()
    }
    pub fn high_watermark(&self) -> i64 {
        self.2.load(Ordering::Acquire)
    }
    pub fn log_start(&self) -> i64 {
        self.0.lock().expect("partition poisoned").log_start()
    }
    pub fn follower_noted(&self, id: i32) -> bool {
        self.0
            .lock()
            .expect("partition poisoned")
            .follower_noted(id)
    }
    pub fn follower_end(&self, id: i32) -> i64 {
        self.0.lock().expect("partition poisoned").follower_end(id)
    }
    pub fn follower_progress_ms(&self, id: i32) -> Option<u64> {
        self.0
            .lock()
            .expect("partition poisoned")
            .follower_progress_ms(id)
    }
    pub fn note_follower(&mut self, id: i32, end: i64, now_ms: u64) {
        self.0
            .lock()
            .expect("partition poisoned")
            .note_follower(id, end, now_ms);
    }
    pub fn last_stable_offset(&mut self) -> i64 {
        self.0
            .lock()
            .expect("partition poisoned")
            .last_stable_offset()
    }
    pub fn set_high_watermark(&mut self, hw: i64) -> Result<()> {
        self.with_log(|log| log.set_high_watermark(hw))
    }
    pub fn append(&mut self, raw: &[u8], epoch: i32) -> Result<AppendResult> {
        self.with_log(|log| log.append(raw, epoch))
    }
    pub fn read(&mut self, offset: i64, max: i32, until: i64) -> Result<ReadResult> {
        self.with_log(|log| log.read(offset, max, until))
    }
    pub fn read_committed(&mut self, offset: i64, max: i32) -> Result<CommittedRead> {
        self.with_log(|log| log.read_committed(offset, max))
    }
    pub fn truncate_to(&mut self, end: i64) -> Result<()> {
        self.with_log(|log| log.truncate_to(end))
    }
    pub fn flush(&mut self) -> Result<()> {
        self.with_log(Log::flush)
    }
    pub fn sync_mapped(&mut self) -> Result<()> {
        self.with_log(Log::sync_mapped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xkafka_protocol::{encode_batch, Record, RecordBatch};
    #[test]
    fn partition_changes_broadcast_without_read_or_cross_partition_wakeups() {
        let root = std::env::temp_dir().join(format!(
            "xkafka-watch-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        let mut log = SharedLog::new(Log::open(root.join("a"), 1024).unwrap());
        let other = SharedLog::new(Log::open(root.join("b"), 1024).unwrap());
        let mut first = log.subscribe();
        let mut second = log.subscribe();
        let unrelated = other.subscribe();
        let raw = encode_batch(&RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(vec![1]),
            headers: vec![],
        }]))
        .unwrap();
        log.append(&raw, 0).unwrap();
        assert!(first.has_changed().unwrap(), "append must publish");
        assert!(second.has_changed().unwrap(), "all consumers must wake");
        first.borrow_and_update();
        second.borrow_and_update();
        log.set_high_watermark(1).unwrap();
        assert!(first.has_changed().unwrap(), "HW advance must publish");
        first.borrow_and_update();
        log.read(0, 1024, 1).unwrap();
        log.read_committed(0, 1024).unwrap();
        log.set_high_watermark(1).unwrap();
        assert!(
            !first.has_changed().unwrap(),
            "reads and unchanged HW must stay quiet"
        );
        log.truncate_to(0).unwrap();
        assert!(first.has_changed().unwrap(), "truncate must publish");
        assert!(!unrelated.has_changed().unwrap());
        drop(log);
        drop(other);
        std::fs::remove_dir_all(root).unwrap();
    }
}
