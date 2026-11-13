//! Performance matrix: TPS and latency across realistic combinations.
//!
//! Usage: cargo run -p xkafka-client --example bench_matrix -- 127.0.0.1:9092 <prefix>
//! Dimensions (each cell gets its own topic, prewarmed, fixed workload):
//!   message size   64B / 1KB / 16KB / 64KB   (batch 100, acks=1)
//!   batch size     1 / 100 / 1000            (64B records)
//!   concurrency    1 / 4 / 16 connections    (64B, single-record loops)
//!   partitions     1 / 4                     (64B, batch 100 round-robin)
//! Restart the broker with a different --persistence / --low-latency to
//! rescan the matrix under another storage mode.

use std::time::{Duration, Instant};

use xkafka_client::Client;

struct Cell {
    name: &'static str,
    config: String,
}

fn percentile(sorted: &[f64], q: f64) -> f64 {
    let idx = (((sorted.len() as f64) * q).floor() as usize).min(sorted.len() - 1);
    sorted[idx]
}

fn report(cell: &str, config: &str, recs: u64, elapsed: Duration, lat_ms: &mut Vec<f64>) {
    lat_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "{:<18} {:<24} tps={:>10.0}  p50={:>7.2}ms  p99={:>7.2}ms",
        cell,
        config,
        recs as f64 / elapsed.as_secs_f64(),
        percentile(lat_ms, 0.50),
        percentile(lat_ms, 0.99),
    );
}

fn payload(size: usize, tag: usize) -> Vec<u8> {
    let mut v = format!("m{tag:06}-", ).into_bytes();
    v.resize(size, b'x');
    v
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:9092".into());
    let prefix = args.next().unwrap_or_else(|| "matrix".into());
    let topic = |suffix: &str| format!("{prefix}-{suffix}");

    // --- 1. message size sweep (batch 100)
    let mut c = Client::connect(&addr).await.expect("connect");
    let t = topic("sizes");
    c.create_topic(&t, 1, 1).await.ok();
    for (label, size) in [("64B", 64usize), ("1KB", 1024), ("16KB", 16 * 1024), ("64KB", 64 * 1024)] {
        // warmup one batch
        let warm: Vec<Vec<u8>> = (0..100).map(|i| payload(size, i)).collect();
        let refs: Vec<&[u8]> = warm.iter().map(|v| v.as_slice()).collect();
        c.produce(&t, 0, &refs, 1).await.ok();
        let mut lat = Vec::with_capacity(30);
        let t0 = Instant::now();
        let mut recs = 0u64;
        for sweep in 0..30 {
            let batch: Vec<Vec<u8>> = (0..100).map(|i| payload(size, sweep * 100 + i)).collect();
            let refs: Vec<&[u8]> = batch.iter().map(|v| v.as_slice()).collect();
            let bt = Instant::now();
            c.produce(&t, 0, &refs, 1).await.expect("produce");
            lat.push(bt.elapsed().as_secs_f64() * 1000.0);
            recs += 100;
        }
        report(&format!("msg-size {label}"), "batch=100 acks=1", recs, t0.elapsed(), &mut lat);
    }

    // --- 2. batch size sweep (64B records)
    let t = topic("batches");
    c.create_topic(&t, 1, 1).await.ok();
    for (label, batch, sweeps) in [("1", 1usize, 600usize), ("100", 100, 30), ("1000", 1000, 6)] {
        let warm: Vec<Vec<u8>> = (0..batch).map(|i| payload(64, i)).collect();
        let refs: Vec<&[u8]> = warm.iter().map(|v| v.as_slice()).collect();
        c.produce(&t, 0, &refs, 1).await.ok();
        let mut lat = Vec::new();
        let t0 = Instant::now();
        let mut recs = 0u64;
        for sweep in 0..sweeps {
            if batch == 1 {
                let v = payload(64, sweep);
                let bt = Instant::now();
                c.produce(&t, 0, &[&v], 1).await.expect("produce");
                lat.push(bt.elapsed().as_secs_f64() * 1000.0);
                recs += 1;
            } else {
                let b: Vec<Vec<u8>> = (0..batch).map(|i| payload(64, sweep * batch + i)).collect();
                let refs: Vec<&[u8]> = b.iter().map(|v| v.as_slice()).collect();
                let bt = Instant::now();
                c.produce(&t, 0, &refs, 1).await.expect("produce");
                lat.push(bt.elapsed().as_secs_f64() * 1000.0);
                recs += batch as u64;
            }
        }
        report(
            &format!("batch {label}"),
            "64B acks=1",
            recs,
            t0.elapsed(),
            &mut lat,
        );
    }

    // --- 3. concurrency sweep (16 independent connections, single-record)
    let t = topic("conc");
    c.create_topic(&t, 1, 1).await.ok();
    drop(c);
    for workers in [1usize, 4, 16] {
        let per = 400 / workers; // keep total ~400 records per cell
        let mut handles = Vec::new();
        let t0 = Instant::now();
        for w in 0..workers {
            let addr = addr.clone();
            let t = t.clone();
            handles.push(tokio::spawn(async move {
                let mut cc = Client::connect(&addr).await.expect("connect");
                let mut lat = Vec::with_capacity(per);
                for i in 0..per {
                    let v = payload(64, w * 1000 + i);
                    let bt = Instant::now();
                    cc.produce(&t, 0, &[&v], 1).await.expect("produce");
                    lat.push(bt.elapsed().as_secs_f64() * 1000.0);
                }
                lat
            }));
        }
        let mut merged = Vec::new();
        let mut recs = 0u64;
        for h in handles {
            let lat = h.await.expect("worker");
            recs += lat.len() as u64;
            merged.extend(lat);
        }
        report(
            &format!("concurrency {workers}"),
            "64B single acks=1",
            recs,
            t0.elapsed(),
            &mut merged,
        );
    }

    // --- 4. partition sweep (batch 100 round-robin over partitions)
    let mut c = Client::connect(&addr).await.expect("connect");
    for parts in [1usize, 4] {
        let t = topic(&format!("parts{parts}"));
        c.create_topic(&t, parts as i32, 1).await.ok();
        let mut lat = Vec::with_capacity(30);
        let t0 = Instant::now();
        let mut recs = 0u64;
        for sweep in 0..30 {
            let b: Vec<Vec<u8>> = (0..100).map(|i| payload(64, sweep * 100 + i)).collect();
            let refs: Vec<&[u8]> = b.iter().map(|v| v.as_slice()).collect();
            let bt = Instant::now();
            c.produce(&t, (sweep % parts) as i32, &refs, 1)
                .await
                .expect("produce");
            lat.push(bt.elapsed().as_secs_f64() * 1000.0);
            recs += 100;
        }
        report(
            &format!("partitions {parts}"),
            "64B batch=100 acks=1",
            recs,
            t0.elapsed(),
            &mut lat,
        );
    }
    println!("matrix done ({prefix})");
}
