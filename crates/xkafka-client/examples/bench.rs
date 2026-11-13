//! Throughput / latency regression probe against a live broker.
//!
//! Usage: cargo run -p xkafka-client --example bench -- 127.0.0.1:9092 bench-topic
//! Writes its own records; safe to re-run (append-only).

use std::time::{Duration, Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:9092".into());
    let topic = args.next().unwrap_or_else(|| "bench-topic".into());

    let mut c = xkafka_client::Client::connect(&addr).await.expect("connect");
    c.create_topic(&topic, 1, 1).await.ok(); // may already exist

    // 1. single-record produce: latency distribution over 2k records
    let mut lat = Vec::with_capacity(2000);
    for i in 0..2000 {
        let v = format!("bench-{i}");
        let t0 = Instant::now();
        c.produce(&topic, 0, &[v.as_bytes()], 1).await.expect("produce");
        lat.push(t0.elapsed());
    }
    lat.sort();
    let p = |q: usize| lat[q].as_secs_f64() * 1000.0;
    let total: Duration = lat.iter().sum();
    println!(
        "produce single : n=2000  p50={:.2}ms p99={:.2}ms max={:.2}ms  tput={:.0} rec/s",
        p(1000),
        p(1980),
        p(1999),
        2000.0 / total.as_secs_f64()
    );

    // 2. batched produce: 10 calls x 1000 records
    let payload: Vec<Vec<u8>> = (0..1000)
        .map(|i| format!("batch-{}", i).into_bytes())
        .collect();
    let refs: Vec<&[u8]> = payload.iter().map(|v| v.as_slice()).collect();
    let t0 = Instant::now();
    for _ in 0..10 {
        c.produce(&topic, 0, &refs, 1).await.expect("batch produce");
    }
    let el = t0.elapsed();
    println!(
        "produce batch  : 10x1000 in {:.2}s  tput={:.0} rec/s",
        el.as_secs_f64(),
        10_000.0 / el.as_secs_f64()
    );

    // 3. fetch throughput: read back 10k records in 20 sweeps
    let mut rows = 0usize;
    let t0 = Instant::now();
    for _ in 0..20 {
        let (batches, _next) = c
            .fetch_limited(&topic, 0, rows as i64, 0, 1024 * 1024)
            .await
            .expect("fetch");
        let n: usize = batches.iter().map(|b| b.records.len()).sum();
        if n == 0 {
            break;
        }
        rows += n;
    }
    let el = t0.elapsed();
    println!(
        "fetch          : {} records in {:.2}s  tput={:.0} rec/s",
        rows,
        el.as_secs_f64(),
        rows as f64 / el.as_secs_f64()
    );

    // 4. metadata latency
    let mut lat = Vec::with_capacity(200);
    for _ in 0..200 {
        let t0 = Instant::now();
        c.metadata(None).await.expect("metadata");
        lat.push(t0.elapsed());
    }
    lat.sort();
    println!(
        "metadata       : n=200  p50={:.2}ms p99={:.2}ms",
        lat[100].as_secs_f64() * 1000.0,
        lat[198].as_secs_f64() * 1000.0
    );

    std::thread::sleep(Duration::from_millis(10));
}
