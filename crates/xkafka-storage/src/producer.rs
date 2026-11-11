//! Per-partition idempotency reconstructed from the retained log.
use std::collections::{BTreeMap, VecDeque};
use crate::segment_index::BatchMeta;
use xkafka_protocol::{INVALID_PRODUCER_EPOCH, OUT_OF_ORDER_SEQUENCE_NUMBER};
#[derive(Clone, Default)]
struct Producer { epoch: i16, next: i32, recent: VecDeque<BatchMeta> }
#[derive(Default)]
pub(crate) struct Producers(BTreeMap<i64,Producer>);
impl Producers {
    /// The sequence this producer must send next at `epoch`. A newer epoch
    /// starts a fresh generation at 0; `None` only when the epoch is stale —
    /// the retained log already carries a newer epoch for this producer.
    pub(crate) fn expected(&self, producer: i64, epoch: i16) -> Option<i32> {
        match self.0.get(&producer) {
            None => Some(0),
            Some(state) if state.epoch == epoch => Some(state.next),
            Some(state) if state.epoch < epoch => Some(0),
            Some(_) => None,
        }
    }

    pub fn record(&mut self, meta: &BatchMeta) {
        if meta.producer<0 || meta.sequence<0 || meta.control.is_some() {return;}
        let state=self.0.entry(meta.producer).or_default();
        if !state.recent.is_empty() && meta.epoch<state.epoch {return;}
        if meta.epoch!=state.epoch {state.recent.clear();}
        state.epoch=meta.epoch;
        state.next=((meta.sequence as i64 + meta.end-meta.base) % (i32::MAX as i64+1)) as i32;
        state.recent.push_back(meta.clone());if state.recent.len()>5 {state.recent.pop_front();}
    }
    /// Preflight the entire request using only states for producers in this request.
    /// None means append; Some is the original metadata of a duplicate batch.
    pub fn plan(&self, entries: &[BatchMeta], mut offset: i64) -> std::result::Result<Vec<Option<BatchMeta>>,i16> {
        let mut shadow=Producers::default();
        for entry in entries {if let Some(state)=self.0.get(&entry.producer){shadow.0.entry(entry.producer).or_insert_with(||state.clone());}}
        let mut out=Vec::with_capacity(entries.len());
        for meta in entries {
            if meta.producer<0 || meta.control.is_some() {offset+=meta.end-meta.base;out.push(None);continue;}
            if meta.epoch<0 || meta.sequence<0 {return Err(OUT_OF_ORDER_SEQUENCE_NUMBER);}
            if let Some(state)=shadow.0.get(&meta.producer) {
                if meta.epoch<state.epoch {return Err(INVALID_PRODUCER_EPOCH);}
                if meta.epoch==state.epoch {
                    if let Some(old)=state.recent.iter().find(|old|old.sequence==meta.sequence) {
                        if old.crc!=meta.crc || old.end-old.base!=meta.end-meta.base {return Err(OUT_OF_ORDER_SEQUENCE_NUMBER);}
                        out.push(Some(old.clone()));continue;
                    }
                    if meta.sequence!=state.next {return Err(OUT_OF_ORDER_SEQUENCE_NUMBER);}
                } else if meta.sequence!=0 {return Err(OUT_OF_ORDER_SEQUENCE_NUMBER);}
            } else if meta.sequence!=0 {return Err(OUT_OF_ORDER_SEQUENCE_NUMBER);}
            let mut assigned=meta.clone();assigned.base=offset;assigned.end=offset+meta.end-meta.base;offset=assigned.end;shadow.record(&assigned);out.push(None);
        }
        Ok(out)
    }
}
