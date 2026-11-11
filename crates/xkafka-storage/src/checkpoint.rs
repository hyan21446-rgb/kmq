//! Two alternating checksummed HW slots. A damaged latest slot can only lower HW.
use std::{fs::{self, File, OpenOptions}, io::{Read, Seek, SeekFrom, Write}, path::Path};
use crate::{Result, StorageError};
const MAGIC: &[u8; 8] = b"XKHW0001";
const SLOT: usize = 32;
pub(crate) struct Checkpoint { file: File, generation: u64, pub value: i64 }
fn encode(generation: u64, value: i64) -> [u8; SLOT] {
    let mut bytes = [0; SLOT]; bytes[..8].copy_from_slice(MAGIC);
    bytes[8..16].copy_from_slice(&generation.to_be_bytes());
    bytes[16..24].copy_from_slice(&value.to_be_bytes());
    let crc = crc32c::crc32c(&bytes[..24]); bytes[24..28].copy_from_slice(&crc.to_be_bytes()); bytes
}
fn decode(bytes: &[u8]) -> Option<(u64, i64)> {
    if bytes.len() != SLOT || &bytes[..8] != MAGIC || crc32c::crc32c(&bytes[..24]) != u32::from_be_bytes(bytes[24..28].try_into().ok()?) { return None; }
    let value = i64::from_be_bytes(bytes[16..24].try_into().ok()?);
    if value < 0 { return None; }
    Some((u64::from_be_bytes(bytes[8..16].try_into().ok()?), value))
}
impl Checkpoint {
    pub fn open(dir: &Path, default: i64) -> Result<Self> {
        let path = dir.join("hw.checkpoint");
        let mut file = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let value = match fs::read(dir.join("hw")) {
                    Ok(raw) if raw.len() == 8 => i64::from_be_bytes(raw.try_into().unwrap()),
                    Ok(_) => return Err(StorageError::Corrupt("invalid legacy HW checkpoint".into())),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => default,
                    Err(error) => return Err(error.into()),
                };
                if value < 0 { return Err(StorageError::Corrupt("negative HW checkpoint".into())); }
                let temp = dir.join("hw.checkpoint.tmp");
                let mut file = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&temp)?;
                file.write_all(&encode(0, value))?; file.write_all(&encode(1, value))?; file.sync_all()?;
                fs::rename(temp, &path)?; File::open(dir)?.sync_all()?; file
            }
            Err(error) => return Err(error.into()),
        };
        if file.metadata()?.len() != (2*SLOT) as u64 { return Err(StorageError::Corrupt("invalid HW checkpoint length".into())); }
        let mut bytes = [0; 2*SLOT]; file.seek(SeekFrom::Start(0))?; file.read_exact(&mut bytes)?;
        let (generation, value) = [decode(&bytes[..SLOT]), decode(&bytes[SLOT..])].into_iter().flatten().max_by_key(|v| v.0)
            .ok_or_else(|| StorageError::Corrupt("both HW checkpoint slots invalid".into()))?;
        Ok(Self { file, generation, value })
    }
    /// Persist the new HW. `sync=true` fsyncs (the durability barrier for
    /// `Durable` logs); `sync=false` only writes, for `Mapped` logs where the
    /// checkpoint is a recovery hint covered by the periodic msync.
    pub fn store(&mut self, value: i64, sync: bool) -> Result<()> {
        let generation = self.generation.checked_add(1).ok_or_else(|| StorageError::Corrupt("HW generation exhausted".into()))?;
        self.file.seek(SeekFrom::Start((generation % 2) * SLOT as u64))?;
        self.file.write_all(&encode(generation, value))?;
        if sync {
            self.file.sync_data()?;
        }
        self.generation = generation; self.value = value; Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn torn_new_slot_preserves_previous_checkpoint() {
        let dir = std::env::temp_dir().join(format!("xkafka-torn-hw-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let mut cp = Checkpoint::open(&dir, 0).unwrap(); cp.store(10, true).unwrap(); cp.store(20, true).unwrap();
        cp.file.seek(SeekFrom::Start((cp.generation % 2)*32 + 24)).unwrap(); cp.file.write_all(&[0;4]).unwrap(); drop(cp);
        assert_eq!(Checkpoint::open(&dir, 0).unwrap().value, 10);
        fs::remove_dir_all(dir).unwrap();
    }
}
