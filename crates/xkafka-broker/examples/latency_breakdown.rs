//! One-off diagnostic: decompose small-produce latency by comparing a metadata
//! round trip (no produce worker, no flush) against a real produce.
use std::time::Instant;

use xkafka_broker::{Broker, BrokerConfig};
use xkafka_client::Client;

fn percentile(samples: &mut [f64], p: f64) -> f64 {
    samples.sort_by(|a, b| a.total_cmp(b));
    let index = (((samples.len() as f64) * p).ceil() as usize)
        .saturating_sub(1)
        .min(samples.len() - 1);
    samples[index]
}

#[tokio::main]
async fn main() {
    let dir = std::env::temp_dir().join(format!("xkafka-breakdown-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.unwrap();
    let addr = format!("127.0.0.1:{}", broker.port());
    let mut client = Client::connect(&addr).await.unwrap();
    client.create_topic("break", 1, 1).await.unwrap();

    let mut meta = Vec::new();
    for _ in 0..200 {
        let started = Instant::now();
        let _ = client.metadata(Some(vec!["break".into()])).await.unwrap();
        meta.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    println!(
        "metadata 往返 (无 produce worker): p50={:.3}ms p99={:.3}ms",
        percentile(&mut meta, 0.50),
        percentile(&mut meta, 0.99)
    );

    for count in [1usize, 100, 1000, 4000] {
        let value = vec![b'x'; 100];
        let mut produce = Vec::new();
        for _ in 0..200 {
            let values: Vec<&[u8]> = (0..count).map(|_| value.as_slice()).collect();
            let started = Instant::now();
            let _ = client.produce_result("break", 0, &values, 1).await.unwrap();
            produce.push(started.elapsed().as_secs_f64() * 1000.0);
        }
        println!(
            "produce acks=1 ({count:>4} 条 × 100B ≈ {:>4}KB): p50={:.3}ms p99={:.3}ms",
            count * 100 / 1024,
            percentile(&mut produce, 0.50),
            percentile(&mut produce, 0.99)
        );
    }

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
