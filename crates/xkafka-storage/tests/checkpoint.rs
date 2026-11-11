use xkafka_storage::Log;
use xkafka_protocol::{encode_batch, Record, RecordBatch};
fn dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("xkafka-checkpoint-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir); dir
}
fn append(log: &mut Log) {
    let batch = RecordBatch::new(vec![Record { timestamp_delta: 0, offset_delta: 0, key: None, value: Some(vec![1]), headers: vec![] }]);
    log.append(&encode_batch(&batch).unwrap(), 0).unwrap();
}
#[test]
fn missing_checkpoint_does_not_commit_unconfirmed_suffix() {
    let dir = dir("missing");
    let mut log = Log::open(&dir, 1024).unwrap(); append(&mut log); drop(log);
    let _ = std::fs::remove_file(dir.join("hw"));
    let _ = std::fs::remove_file(dir.join("hw.checkpoint"));
    let log = Log::open(&dir, 1024).unwrap();
    assert_eq!(log.high_watermark(), 0);
    assert_eq!(log.leo(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}
#[test]
fn corrupt_checkpoint_fails_closed() {
    let dir = dir("corrupt");
    let mut log = Log::open(&dir, 1024).unwrap(); append(&mut log); log.set_high_watermark(1).unwrap(); drop(log);
    std::fs::write(dir.join("hw.checkpoint"), [0u8; 64]).unwrap();
    assert!(Log::open(&dir, 1024).is_err());
    std::fs::remove_dir_all(dir).unwrap();
}
#[test]
fn checkpoint_is_bounded_and_reopens() {
    let dir = dir("bounded");
    let mut log = Log::open(&dir, 1024).unwrap();
    for i in 1..=100 { append(&mut log); log.set_high_watermark(i).unwrap(); }
    drop(log);
    assert_eq!(std::fs::metadata(dir.join("hw.checkpoint")).unwrap().len(), 64);
    assert!(!dir.join("hw.tmp").exists());
    assert_eq!(Log::open(&dir, 1024).unwrap().high_watermark(), 100);
    std::fs::remove_dir_all(dir).unwrap();
}
