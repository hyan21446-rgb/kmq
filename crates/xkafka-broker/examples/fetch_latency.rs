//! Local durable-write -> waiting Fetch latency. Not a Kafka throughput benchmark.
use std::time::{Duration, Instant};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use xkafka_broker::{Broker, BrokerConfig};
use xkafka_protocol::*;

#[tokio::main]
async fn main() {
    let count: usize = std::env::args()
        .nth(1)
        .unwrap_or("100".into())
        .parse()
        .expect("sample count");
    assert!(count > 0);
    let dir = std::env::temp_dir().join(format!("xkafka-fetch-bench-{}", uuid::Uuid::new_v4()));
    let mut config = BrokerConfig::new(1, &dir);
    let mapped = std::env::var("XKAFKA_MAPPED").is_ok();
    let low = std::env::var("XKAFKA_LOW").is_ok();
    if mapped || low { config.persistence_mode = xkafka_storage::PersistenceMode::Mapped; }
    config.low_latency = low;
    let broker = Broker::start(config).await.unwrap();
    let addr = format!("127.0.0.1:{}", broker.port());
    let mut producer = xkafka_client::Client::connect(&addr).await.unwrap();
    producer.create_topic("latency", 1, 1).await.unwrap();
    let mut consumer = TcpStream::connect(&addr).await.unwrap();
    consumer.set_nodelay(true).unwrap();
    let mut samples = Vec::with_capacity(count);
    for offset in 0..count + 20 {
        let request = FetchRequest {
            replica_id: -1,
            max_wait_ms: 1000,
            min_bytes: 1,
            max_bytes: 1048576,
            isolation_level: ISOLATION_READ_UNCOMMITTED,
            session_id: 0,
            session_epoch: -1,
            rack_id: String::new(),
            topics: vec![FetchTopic {
                name: "latency".into(),
                partitions: vec![FetchPartition {
                    partition: 0,
                    current_leader_epoch: -1,
                    fetch_offset: offset as i64,
                    last_fetched_epoch: -1,
                    log_start_offset: -1,
                    partition_max_bytes: 1048576,
                }],
            }],
        };
        let mut payload = encode_request_header(&RequestHeader {
            api_key: FETCH,
            api_version: V_FETCH,
            correlation_id: offset as i32,
            client_id: Some("fetch-latency".into()),
        });
        payload.extend(encode_fetch_request(&request));
        consumer.write_all(&frame(&payload)).await.unwrap();
        // Give the broker time to enter its empty-fetch wait, identical for both revisions.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let started = Instant::now();
        let received = async {
            let len = consumer.read_i32().await.unwrap();
            assert!(len > 0 && len < 1048576);
            let mut raw = vec![0; len as usize];
            consumer.read_exact(&mut raw).await.unwrap();
            let elapsed = started.elapsed().as_secs_f64() * 1000.0;
            let (_, body) = decode_response_body(FETCH, V_FETCH, &raw).unwrap();
            let response = decode_fetch_response(body).unwrap();
            let part = &response.topics[0].partitions[0];
            assert_eq!(part.error_code, NONE);
            let batches =
                decode_batches(part.records.as_deref().expect("record returned")).unwrap();
            assert_eq!(batches[0].base_offset, offset as i64);
            elapsed
        };
        let (written, elapsed) =
            tokio::join!(producer.produce("latency", 0, &[b"payload"], 1), received);
        assert_eq!(written.unwrap(), offset as i64);
        if offset >= 20 {
            samples.push(elapsed);
        }
    }
    samples.sort_by(f64::total_cmp);
    let percentile =
        |p: f64| samples[((samples.len() as f64 * p).ceil() as usize).saturating_sub(1)];
    let mode = if low { "low" } else if mapped { "mapped" } else { "durable" };
    println!("samples={count} warmup=20 partitions=1 replicas=1 acks=1 mode={mode} payload_bytes=7 prewrite_wait_ms=5");
    println!(
        "fetch_from_produce_start_ms p50={:.3} p95={:.3} p99={:.3} max={:.3}",
        percentile(0.50),
        percentile(0.95),
        percentile(0.99),
        samples[count - 1]
    );
    broker.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}
