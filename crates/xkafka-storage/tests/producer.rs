use xkafka_storage::Log;
use xkafka_protocol::{encode_batch, RecordBatch, Record};
fn batch(seq: i32, epoch: i16, value: u8) -> Vec<u8> {
    let mut b=RecordBatch::new(vec![Record {timestamp_delta:0,offset_delta:0,key:None,value:Some(vec![value]),headers:vec![]}]);
    b.base_timestamp=0;b.max_timestamp=0;b.producer_id=7;b.producer_epoch=epoch;b.base_sequence=seq;encode_batch(&b).unwrap()
}
fn dir(name: &str)->std::path::PathBuf {let d=std::env::temp_dir().join(format!("xkafka-producer-{name}-{}",std::process::id()));let _=std::fs::remove_dir_all(&d);d}
#[test]
fn retry_survives_restart_and_truncate() {
    let dir=dir("retry");let mut log=Log::open(&dir,1).unwrap();
    for seq in 0..3 {assert_eq!(log.append_idempotent_buffered(&batch(seq,0,1),0).unwrap().base_offset,seq as i64);log.flush().unwrap();}
    assert_eq!(log.append_idempotent_buffered(&batch(0,0,1),0).unwrap().base_offset,0);assert_eq!(log.leo(),3);drop(log);
    let mut log=Log::open(&dir,1).unwrap();assert_eq!(log.append_idempotent_buffered(&batch(2,0,1),0).unwrap().base_offset,2);assert_eq!(log.leo(),3);
    log.truncate_to(2).unwrap();assert_eq!(log.append_idempotent_buffered(&batch(2,0,1),0).unwrap().base_offset,2);assert_eq!(log.leo(),3);log.flush().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
#[test]
fn producer_epochs_gaps_and_payload_conflicts_are_rejected_without_append() {
    let dir=dir("fence");let mut log=Log::open(&dir,1024).unwrap();
    log.append_idempotent_buffered(&batch(0,1,1),0).unwrap();log.flush().unwrap();
    for bad in [batch(0,0,1),batch(2,1,1),batch(0,1,2),batch(4,2,1)] {assert!(log.append_idempotent_buffered(&bad,0).is_err());assert_eq!(log.leo(),1);}
    assert_eq!(log.append_idempotent_buffered(&batch(0,2,1),0).unwrap().base_offset,1);log.flush().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
