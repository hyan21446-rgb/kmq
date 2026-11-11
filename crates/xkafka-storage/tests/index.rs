use xkafka_storage::Log;
use xkafka_protocol::{encode_batch, decode_batches, RecordBatch, Record};
fn dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("xkafka-index-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir); dir
}
fn raw() -> Vec<u8> { encode_batch(&RecordBatch::new(vec![Record { timestamp_delta: 0, offset_delta: 0, key: None, value: Some(vec![1;100]), headers: vec![] }])).unwrap() }
#[test]
fn sealed_index_persists_and_corrupt_cache_rebuilds() {
    let dir=dir("rebuild"); let mut log=Log::open(&dir, 1).unwrap();
    for _ in 0..3 { log.append(&raw(),0).unwrap(); }
    log.set_high_watermark(3).unwrap(); drop(log);
    let index=dir.join(format!("{:020}.index",0)); assert!(index.exists(),"sealed segment needs persistent index");
    std::fs::write(&index,b"broken cache").unwrap();
    let mut log=Log::open(&dir,1).unwrap();
    assert_eq!(decode_batches(&log.read(0,10000,3).unwrap().records).unwrap().len(),3);
    log.truncate_to(1).unwrap(); log.append(&raw(),0).unwrap(); log.set_high_watermark(2).unwrap(); drop(log);
    assert_eq!(Log::open(&dir,1).unwrap().leo(),2);
    std::fs::remove_dir_all(dir).unwrap();
}
#[test]
fn complete_corrupt_batch_is_not_silently_discarded() {
    let dir=dir("crc"); let mut log=Log::open(&dir,1024).unwrap(); log.append(&raw(),0).unwrap(); log.set_high_watermark(1).unwrap(); drop(log);
    let path=dir.join(format!("{:020}.log",0)); let mut bytes=std::fs::read(&path).unwrap(); *bytes.last_mut().unwrap() ^= 1; std::fs::write(path,bytes).unwrap();
    assert!(Log::open(&dir,1024).is_err(),"CRC corruption is not a partial tail");
    std::fs::remove_dir_all(dir).unwrap();
}
