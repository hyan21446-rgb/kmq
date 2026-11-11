//! End-to-end resource baseline: throughput, latency percentiles, CPU, RSS and
//! physical sync counts for a matrix of record sizes and partition counts, plus
//! real-time (tailing, committed consumer groups) and backlog (full-history
//! drain) read paths, and a broker restart recovery timing.
//!
//! Usage: `cargo run --release -p xkafka-broker --example baseline -- [durable|mapped]`
//! (defaults to durable). All phases run against one broker in this process, so
//! the CPU/RSS samples cover broker + clients together.
use std::collections::HashMap;
use std::time::{Duration, Instant};

use xkafka_broker::{Broker, BrokerConfig};
use xkafka_client::Client;
use xkafka_protocol::ISOLATION_READ_UNCOMMITTED;

const SIZES: &[(&str, usize)] = &[("100B", 100), ("1KiB", 1024), ("10KiB", 10240)];
const PARTITIONS: &[i32] = &[1, 16];
const PRODUCERS: usize = 8;
const BATCH: usize = 500;
const PRODUCE_MS: u128 = 2000;
const READ_UNCOMMITTED: i8 = ISOLATION_READ_UNCOMMITTED;

fn value(size: usize) -> Vec<u8> {
    vec![b'x'; size]
}

fn percentile(samples: &mut [f64], fraction: f64) -> f64 {
    samples.sort_by(|a, b| a.total_cmp(b));
    let index = ((samples.len() as f64 * fraction).ceil() as usize).saturating_sub(1);
    samples.get(index).copied().unwrap_or(0.0)
}

/// Wall-clock CPU seconds and peak RSS (KB) of this process, via `ps`.
fn resource_sample() -> (f64, f64) {
    let output = std::process::Command::new("ps")
        .args(["-o", "cputime=,rss=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps available");
    let text = String::from_utf8_lossy(&output.stdout);
    let mut fields = text.split_whitespace();
    let cpu = fields.next().unwrap_or("0:00");
    let rss_kb: f64 = fields.next().and_then(|rss| rss.parse().ok()).unwrap_or(0.0);
    let seconds: f64 = cpu
        .rsplit(':')
        .enumerate()
        .map(|(position, part)| part.parse::<f64>().unwrap_or(0.0) * 60f64.powi(position as i32))
        .sum();
    (seconds, rss_kb)
}

struct PhaseUsage {
    cpu_seconds: f64,
    rss_kb: f64,
    syncs: u64,
}

fn usage_delta(before: (f64, f64), after: (f64, f64), syncs_before: u64) -> PhaseUsage {
    PhaseUsage {
        cpu_seconds: (after.0 - before.0).max(0.0),
        rss_kb: (after.1 - before.1).max(0.0),
        syncs: xkafka_storage::global_sync_count() - syncs_before,
    }
}

/// One group consumer: join + sync once, then tail the assigned partitions,
/// committing its position as it goes. Returns the records it consumed.
async fn group_tailer(
    port: u16,
    topic: String,
    partitions: Vec<i32>,
    group: String,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<u64, String> {
    let mut client = Client::connect(&format!("127.0.0.1:{port}")).await.map_err(|e| e.to_string())?;
    // Kafka's two-phase join: the first join with an empty member id is
    // answered with MEMBER_ID_REQUIRED plus an assigned id; rejoin with it.
    let mut joined = client
        .join_group(&group, "", &[])
        .await
        .map_err(|e| format!("join {group}: {e}"))?;
    if joined.error_code == xkafka_protocol::MEMBER_ID_REQUIRED {
        joined = client
            .join_group(&group, &joined.member_id, &[])
            .await
            .map_err(|e| format!("rejoin {group}: {e}"))?;
    }
    client
        .sync_group(&group, joined.generation_id, &joined.member_id, Vec::new())
        .await
        .map_err(|e| format!("sync {group}: {e}"))?;
    let mut positions: HashMap<i32, i64> = HashMap::new();
    for partition in &partitions {
        let committed = client
            .fetch_offset(&group, &topic, *partition)
            .await
            .unwrap_or(-1);
        positions.insert(*partition, committed.max(0));
    }
    let mut consumed = 0u64;
    while !stop.load(std::sync::atomic::Ordering::Acquire) {
        let mut advanced = false;
        for partition in &partitions {
            let offset = positions[partition];
            let Ok((batches, _)) = client
                .fetch_limited(&topic, *partition, offset, READ_UNCOMMITTED, 1024 * 1024)
                .await
            else {
                continue;
            };
            let count: usize = batches.iter().map(|batch| batch.records.len()).sum();
            if count == 0 {
                continue;
            }
            consumed += count as u64;
            let next = batches
                .last()
                .map(|batch| batch.base_offset + batch.records.len() as i64)
                .unwrap_or(offset);
            positions.insert(*partition, next);
            advanced = true;
            if let Err(error) = client
                .commit(
                    &group,
                    joined.generation_id,
                    &joined.member_id,
                    &[(topic.clone(), *partition, next)],
                )
                .await
            {
                eprintln!("[baseline] commit {group} failed: {error}");
            }
        }
        if !advanced {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    Ok(consumed)
}

/// Drain one partition from `from` to the log end, counting records/bytes.
async fn backlog_drain(port: u16, topic: String, partition: i32, from: i64, stop_at: i64) -> (u64, u64) {
    let mut client = Client::connect(&format!("127.0.0.1:{port}")).await.unwrap();
    let mut offset = from;
    let mut records = 0u64;
    let mut bytes = 0u64;
    while offset < stop_at {
        let Ok(batches) = client.fetch(&topic, partition, offset, READ_UNCOMMITTED).await else {
            break;
        };
        if batches.is_empty() {
            break;
        }
        for batch in &batches {
            records += batch.records.len() as u64;
            bytes += batch.records.iter().map(|record| record.value.as_ref().map(Vec::len).unwrap_or(0) as u64).sum::<u64>();
        }
        offset = batches
            .last()
            .map(|batch| batch.base_offset + batch.records.len() as i64)
            .unwrap_or(offset);
    }
    (records, bytes)
}

async fn run_scenario(port: u16, topic: String, partitions: i32, size: usize, size_label: &str) -> (String, u64) {
    let (cpu_before, rss_before) = resource_sample();
    let syncs_before = xkafka_storage::global_sync_count();

    // Real-time readers: two committed consumer groups tailing the log while
    // producers hammer it. One member per group keeps the coordinator out of
    // rebalance loops (a second join would bump the generation mid-run).
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tailers = Vec::new();
    // Fresh group names per scenario: a reused name would carry the previous
    // scenario's member sessions and trip the rebalance state machine.
    for group in [format!("{topic}-group-a"), format!("{topic}-group-b")] {
        let assigned: Vec<i32> = (0..partitions).collect();
        let topic = topic.clone();
        tailers.push(tokio::spawn(group_tailer(
            port,
            topic,
            assigned,
            group,
            stop.clone(),
        )));
    }

    // Producers: one request = BATCH records, latency sampled per request.
    let started = Instant::now();
    let mut producer_tasks = Vec::new();
    for producer in 0..PRODUCERS {
        let port = port;
        let topic = topic.to_string();
        let partition = (producer as i32) % partitions;
        let payload = value(size);
        producer_tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(&format!("127.0.0.1:{port}")).await.unwrap();
            let mut records = 0u64;
            let mut latencies: Vec<f64> = Vec::new();
            while started.elapsed().as_millis() < PRODUCE_MS {
                let values: Vec<&[u8]> = (0..BATCH).map(|_| payload.as_slice()).collect();
                let request_started = Instant::now();
                let Ok(_) = client.produce(&topic, partition, &values, 1).await else {
                    break;
                };
                latencies.push(request_started.elapsed().as_secs_f64() * 1000.0);
                records += BATCH as u64;
            }
            (records, latencies)
        }));
    }

    let mut total_records = 0u64;
    let mut latencies: Vec<f64> = Vec::new();
    for task in producer_tasks {
        let (records, samples) = task.await.unwrap();
        total_records += records;
        latencies.extend(samples);
    }
    let seconds = started.elapsed().as_secs_f64().max(1e-9);
    stop.store(true, std::sync::atomic::Ordering::Release);
    let mut tailer_records = [0u64; 2];
    for (index, task) in tailers.into_iter().enumerate() {
        match task.await {
            Ok(Ok(consumed)) => tailer_records[index % 2] += consumed / 2,
            Ok(Err(error)) => eprintln!("[baseline] tailer {index} failed: {error}"),
            Err(error) => eprintln!("[baseline] tailer {index} panicked: {error}"),
        }
    }

    // Backlog: drain every partition from zero after the writers stop.
    let backlog_started = Instant::now();
    let mut backlog_handles = Vec::new();
    for partition in 0..partitions {
        backlog_handles.push(tokio::spawn(backlog_drain(port, topic.clone(), partition, 0, i64::MAX)));
    }
    let mut backlog_records = 0u64;
    let mut backlog_bytes = 0u64;
    for handle in backlog_handles {
        let (records, bytes) = handle.await.unwrap();
        backlog_records += records;
        backlog_bytes += bytes;
    }
    let backlog_seconds = backlog_started.elapsed().as_secs_f64().max(1e-9);

    let usage = usage_delta((cpu_before, rss_before), resource_sample(), syncs_before);
    let label = format!(
        "size={} partitions={}: produce {:.0} rec/s {:.0} MB/s p50={:.2}ms p99={:.2}ms p999={:.2}ms | realtime a={:.0} b={:.0} rec/s | backlog {:.0} rec/s {:.0} MB/s | cpu +{:.1}s rss +{:.0}MB syncs +{}",
        size_label,
        partitions,
        total_records as f64 / seconds,
        (total_records * size as u64) as f64 / seconds / (1024.0 * 1024.0),
        percentile(&mut latencies, 0.50),
        percentile(&mut latencies, 0.99),
        percentile(&mut latencies, 0.999),
        tailer_records[0] as f64 / seconds,
        tailer_records[1] as f64 / seconds,
        backlog_records as f64 / backlog_seconds,
        backlog_bytes as f64 / backlog_seconds / (1024.0 * 1024.0),
        usage.cpu_seconds,
        usage.rss_kb / 1024.0,
        usage.syncs,
    );
    (label, total_records)
}

#[tokio::main]
async fn main() {
    let mapped = std::env::args().nth(1).as_deref() == Some("mapped");
    let mode_label = if mapped { "mapped" } else { "durable" };
    let root = std::env::temp_dir().join(format!("xkafka-baseline-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let mut config = BrokerConfig::new(1, &root.join("broker"));
    if mapped {
        config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
    }
    let broker = Broker::start(config).await.unwrap();
    let port = broker.port();
    let mut admin = Client::connect(&format!("127.0.0.1:{port}")).await.unwrap();

    println!("=== baseline [{mode_label}] producers={PRODUCERS} batch={BATCH} acks=1 window={PRODUCE_MS}ms ===");
    let mut total_records = 0u64;
    let mut logical_bytes = 0u64;
    for (size_label, size) in SIZES {
        for partitions in PARTITIONS {
            let topic = format!("base-{size_label}-{partitions}");
            admin
                .create_topic(&topic, *partitions, 1)
                .await
                .unwrap();
            let (line, records) =
                run_scenario(port, topic.clone(), *partitions, *size, size_label).await;
            total_records += records;
            logical_bytes += records * *size as u64;
            println!("[baseline-{mode_label}] {line}");
        }
    }

    // Recovery: full stop, reopen the same data directory, time to metadata.
    drop(admin);
    broker.shutdown().await;
    let mut config = BrokerConfig::new(1, &root.join("broker"));
    if mapped {
        config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
    }
    let started = Instant::now();
    let broker = Broker::start(config).await.unwrap();
    let mut client = Client::connect(&format!("127.0.0.1:{}", broker.port())).await.unwrap();
    client.metadata(None).await.unwrap();
    println!(
        "[baseline-{mode_label}] recovery: reopened {} records ({} MB of values, {} MB of segment files) in {:.2}s",
        total_records,
        logical_bytes / (1024 * 1024),
        total_written_bytes(&root) / (1024 * 1024),
        started.elapsed().as_secs_f64()
    );
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Total size of segment files under the broker directory. In `Mapped` mode
/// segments are preallocated to capacity, so this is an allocation footprint,
/// not the amount of data written.
fn total_written_bytes(root: &std::path::Path) -> u64 {
    fn walk(dir: &std::path::Path, total: &mut u64) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, total);
            } else if path.extension().map(|ext| ext == "log").unwrap_or(false) {
                *total += entry.metadata().map(|meta| meta.len()).unwrap_or(0);
            }
        }
    }
    let mut total = 0;
    walk(root, &mut total);
    total
}
