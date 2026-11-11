//! Retained notifications for metadata and node lifecycle changes.
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, LockResult, RwLock, RwLockReadGuard,
};
use tokio::sync::watch;
use xkafka_storage::SharedLog;

pub(crate) type Key = (String, i32);
pub(crate) type Routes = Arc<RouteTable>;
#[derive(Clone)]
pub(crate) struct Route {
    pub log: SharedLog,
    pub leader: i32,
    pub epoch: i32,
    pub isr: Vec<i32>,
    /// Full assignment; a replica outside `isr` may still fetch so it can catch
    /// up and be reported back into the in-sync set.
    pub replicas: Vec<i32>,
    /// Topic level `min.insync.replicas`, already resolved against the broker default.
    pub min_insync: i32,
}

impl Route {
    /// `acks=all` is only satisfiable when this broker is in the ISR and the ISR
    /// still holds at least `min.insync.replicas` members.
    pub fn acks_all_error(&self, self_id: i32) -> Option<i16> {
        if !self.isr.contains(&self_id) || (self.isr.len() as i32) < self.min_insync {
            Some(xkafka_protocol::NOT_ENOUGH_REPLICAS)
        } else {
            None
        }
    }
}

pub(crate) struct RouteTable {
    entries: RwLock<BTreeMap<Key, Route>>,
    changed: watch::Sender<()>,
}
impl RouteTable {
    pub fn new(entries: BTreeMap<Key, Route>) -> Self {
        Self {
            entries: RwLock::new(entries),
            changed: watch::channel(()).0,
        }
    }
    pub fn read(&self) -> LockResult<RwLockReadGuard<'_, BTreeMap<Key, Route>>> {
        self.entries.read()
    }
    pub fn replace(&self, entries: BTreeMap<Key, Route>) {
        *self.entries.write().expect("routes poisoned") = entries;
        self.changed.send_replace(());
    }
    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}

pub(crate) struct StopSignal {
    value: AtomicBool,
    changed: watch::Sender<()>,
}
impl StopSignal {
    pub fn new(value: bool) -> Self {
        Self {
            value: AtomicBool::new(value),
            changed: watch::channel(()).0,
        }
    }
    pub fn load(&self, ordering: Ordering) -> bool {
        self.value.load(ordering)
    }
    pub fn store(&self, value: bool, ordering: Ordering) {
        if self.value.swap(value, ordering) != value {
            self.changed.send_replace(());
        }
    }
    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}
