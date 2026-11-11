//! Derived transaction visibility, advanced only as the high watermark advances.
use std::collections::{BTreeMap, BTreeSet};
use xkafka_protocol::{AbortedTransaction};
use crate::segment_index::BatchMeta;

#[derive(Clone)]
struct Event {
    base: i64,
    end: i64,
    key: (i64, i16),
    control: Option<bool>,
}

/// A transaction event in its on-disk shape, so the index can be snapshotted
/// to disk and restored without re-reading every segment index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawEvent {
    pub base: i64,
    pub end: i64,
    pub producer: i64,
    pub epoch: i16,
    pub control: Option<bool>,
}

impl From<&BatchMeta> for RawEvent {
    fn from(meta: &BatchMeta) -> Self {
        Self {
            base: meta.base,
            end: meta.end,
            producer: meta.producer,
            epoch: meta.epoch,
            control: meta.control,
        }
    }
}

impl From<RawEvent> for Event {
    fn from(raw: RawEvent) -> Self {
        Self { base: raw.base, end: raw.end, key: (raw.producer, raw.epoch), control: raw.control }
    }
}

impl From<Event> for RawEvent {
    fn from(event: Event) -> Self {
        Self { base: event.base, end: event.end, producer: event.key.0, epoch: event.key.1, control: event.control }
    }
}

impl TxnIndex {
    /// Builds the index from a persisted snapshot plus any events recovered
    /// from segments beyond it. The caller has already filtered out events the
    /// live log no longer contains (truncated tail, retained-away head).
    pub(crate) fn restore(events: Vec<RawEvent>) -> Self {
        Self { events: events.into_iter().map(Event::from).collect(), ..Self::default() }
    }

    pub(crate) fn events_len(&self) -> usize {
        self.events.len()
    }

    pub(crate) fn raw_event(&self, index: usize) -> RawEvent {
        RawEvent::from(self.events[index].clone())
    }
}

#[derive(Default)]
pub(crate) struct TxnIndex {
    events: Vec<Event>,
    cursor: usize,
    watermark: i64,
    open: BTreeMap<(i64, i16), Vec<i64>>,
    hidden: BTreeSet<i64>,
    aborted: Vec<(i64, AbortedTransaction)>,
}

impl TxnIndex {
    pub fn record(&mut self, batch: &crate::segment_index::BatchMeta) {
        if batch.attributes & 0x30 != 0 {
            self.events.push(Event { base: batch.base, end: batch.end,
                key: (batch.producer, batch.epoch), control: batch.control });
        }
    }

    pub fn truncate(&mut self, end: i64) {
        self.events.retain(|event| event.end <= end);
        self.reset();
    }

    /// Log-start advance (retention): drop txn events that ended at or below
    /// the new log start; everything at or above it stays queryable. The mirror
    /// of `truncate`, which drops the tail instead of the head.
    pub fn drop_below(&mut self, start: i64) {
        self.events.retain(|event| event.end > start);
        self.reset();
    }

    fn reset(&mut self) {
        self.cursor = 0;
        self.watermark = 0;
        self.open.clear();
        self.hidden.clear();
        self.aborted.clear();
    }

    pub fn advance(&mut self, hw: i64) {
        if hw < self.watermark {
            self.reset();
        }
        while let Some(event) = self.events.get(self.cursor) {
            if event.end > hw {
                break;
            }
            match event.control {
                None => self.open.entry(event.key).or_default().push(event.base),
                Some(commit) => {
                    self.hidden.insert(event.base);
                    // A marker closes every open txn of this producer whose
                    // epoch it has reached. Exact epochs stay the common case;
                    // a timeout abort writes its marker at the bumped epoch
                    // used to fence the writer, which must still close the
                    // transaction the producer opened at the older epoch.
                    let stale: Vec<(i64, i16)> = self
                        .open
                        .range((event.key.0, i16::MIN)..=(event.key.0, event.key.1))
                        .map(|(key, _)| *key)
                        .collect();
                    for key in stale {
                        if let Some(bases) = self.open.remove(&key) {
                            if !commit {
                                self.aborted.push((
                                    event.base,
                                    AbortedTransaction {
                                        producer_id: key.0,
                                        first_offset: bases[0],
                                    },
                                ));
                                self.hidden.extend(bases);
                            }
                        }
                    }
                }
            }
            self.cursor += 1;
        }
        self.watermark = hw;
    }

    pub fn lso(&self, hw: i64) -> i64 {
        let open = self
            .open
            .values()
            .filter_map(|bases| bases.first())
            .copied()
            .min()
            .unwrap_or(hw);
        // A transaction can start in a batch that straddles HW. Its data must
        // remain invisible even though the complete event is not yet applied.
        let partial = self
            .events
            .get(self.cursor)
            .filter(|event| event.control.is_none() && event.base < hw)
            .map(|event| event.base)
            .unwrap_or(hw);
        open.min(partial).min(hw)
    }

    pub fn hidden(&self, base: i64) -> bool {
        self.hidden.contains(&base)
    }

    pub fn aborted(&self, from: i64, until: i64) -> Vec<AbortedTransaction> {
        // Markers are stored in offset order; ignore the historical prefix by binary search.
        let first = self.aborted.partition_point(|(marker, _)| *marker < from);
        self.aborted[first..]
            .iter()
            .filter(|(_, txn)| txn.first_offset < until)
            .map(|(_, txn)| txn.clone())
            .collect()
    }
}
