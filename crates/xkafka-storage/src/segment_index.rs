//! Disposable sealed-segment metadata cache; log and HW remain authoritative.
use std::{fs::{self, File}, io::Write, path::Path, time::UNIX_EPOCH};
use xkafka_protocol::RecordBatch;
#[derive(Clone, Debug)]
pub(crate) struct BatchMeta {
    pub base: i64, pub end: i64, pub position: u64, pub len: u64,
    pub producer: i64, pub epoch: i16, pub sequence: i32, pub attributes: i16,
    pub crc: u32, pub control: Option<bool>,
}
impl BatchMeta {
    pub fn new(batch: &RecordBatch, position: u64, raw: &[u8]) -> Self {
        Self { base: batch.base_offset, end: batch.next_offset(), position, len: raw.len() as u64,
            producer: batch.producer_id, epoch: batch.producer_epoch, sequence: batch.base_sequence,
            attributes: batch.attributes, crc: u32::from_be_bytes(raw[17..21].try_into().unwrap()), control: batch.control_kind() }
    }
}
fn identity(path: &Path) -> Option<(u64,u128)> {
    let meta=fs::metadata(path).ok()?;
    Some((meta.len(),meta.modified().ok()?.duration_since(UNIX_EPOCH).ok()?.as_nanos()))
}
pub(crate) fn load(path: &Path, base: i64) -> Option<Vec<BatchMeta>> {
    let (length,modified)=identity(path)?;
    let index_path=path.with_extension("index");
    let size=fs::metadata(&index_path).ok()?.len();
    if size<52 || size>length.saturating_mul(2).saturating_add(52) { return None; }
    let raw=fs::read(index_path).ok()?;
    if &raw[..8]!=b"XKIDX001" || crc32c::crc32c(&raw[..raw.len()-4])!=u32::from_be_bytes(raw[raw.len()-4..].try_into().ok()?) {return None;}
    let u64_at=|p| u64::from_be_bytes(raw[p..p+8].try_into().unwrap());
    if u64_at(8)!=length || u128::from_be_bytes(raw[16..32].try_into().ok()?)!=modified || u64_at(32) as i64 != base {return None;}
    let count=usize::try_from(u64_at(40)).ok()?;
    if count.checked_mul(64)?.checked_add(52)? != raw.len() {return None;}
    let mut out=Vec::with_capacity(count); let mut offset=base; let mut position=0;
    for bytes in raw[48..raw.len()-4].chunks_exact(64) {
        let n=|p| u64::from_be_bytes(bytes[p..p+8].try_into().unwrap());
        let entry=BatchMeta {base:n(0) as i64,end:n(8) as i64,position:n(16),len:n(24),producer:n(32) as i64,
            epoch:i16::from_be_bytes(bytes[40..42].try_into().ok()?),sequence:i32::from_be_bytes(bytes[42..46].try_into().ok()?),
            attributes:i16::from_be_bytes(bytes[46..48].try_into().ok()?),crc:u32::from_be_bytes(bytes[48..52].try_into().ok()?),
            control:match bytes[52] {0=>None,1=>Some(false),2=>Some(true),_=>return None}};
        // Offsets may be sparse: a compacted segment keeps the original
        // offsets of the surviving batches. Structural checks (dense ends,
        // physical position continuity) still stand.
        if entry.end<=entry.base || entry.position!=position || entry.len<61 {return None;}
        if entry.base<offset {return None;}
        offset=entry.end; position=position.checked_add(entry.len)?; out.push(entry);
    }
    // No "index bytes == file length" check here: in `Mapped` mode the file is
    // preallocated to its capacity, so the batch-byte sum is intentionally
    // smaller than the file length. Stale-vs-truncated mismatches are already
    // caught by the identity comparison (file length + mtime) above.
    Some(out)
}
pub(crate) fn save(path: &Path, base: i64, entries: &[BatchMeta]) -> std::io::Result<()> {
    let (length,modified)=identity(path).ok_or_else(|| std::io::Error::other("log identity unavailable"))?;
    let mut out=Vec::with_capacity(52+64*entries.len()); out.extend(b"XKIDX001"); out.extend(length.to_be_bytes()); out.extend(modified.to_be_bytes()); out.extend(base.to_be_bytes()); out.extend((entries.len() as u64).to_be_bytes());
    for e in entries {
        let mut raw=[0u8;64]; raw[0..8].copy_from_slice(&e.base.to_be_bytes());raw[8..16].copy_from_slice(&e.end.to_be_bytes());raw[16..24].copy_from_slice(&e.position.to_be_bytes());raw[24..32].copy_from_slice(&e.len.to_be_bytes());raw[32..40].copy_from_slice(&e.producer.to_be_bytes());raw[40..42].copy_from_slice(&e.epoch.to_be_bytes());raw[42..46].copy_from_slice(&e.sequence.to_be_bytes());raw[46..48].copy_from_slice(&e.attributes.to_be_bytes());raw[48..52].copy_from_slice(&e.crc.to_be_bytes());raw[52]=match e.control{None=>0,Some(false)=>1,Some(true)=>2};out.extend(raw);
    }
    out.extend(crc32c::crc32c(&out).to_be_bytes());
    let temp=path.with_extension("index.tmp"); let mut file=File::create(&temp)?;file.write_all(&out)?;
    // Cache is disposable: avoid adding an fsync to the data acknowledgement path.
    fs::rename(temp,path.with_extension("index"))
}
