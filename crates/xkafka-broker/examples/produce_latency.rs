//! Produce latency and throughput, single broker versus a three-replica quorum.
//! Sequential per-request latency plus a small concurrent-throughput check.
//! Not a Kafka comparison benchmark; durable write semantics are unchanged.
use std::sync::Arc;
use std::time::{Duration, Instant};

use xkafka_broker::{Broker, BrokerConfig, Voter};
use xkafka_client::Client;

const VALUE: &[u8] = &[b'x'; 100];

/// Brokers listen on ephemeral ports, the same range the kernel picks client
/// source ports from, so a connect can occasionally collide (source port ==
/// destination port, os error 49). Retry instead of failing the benchmark.
async fn connect(addr: &str) -> Client {
    for attempt in 0..20 {
        match Client::connect(addr).await {
            Ok(client) => return client,
            Err(error) if attempt < 19 => {
                eprintln!("connect retry {attempt}: {error}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => panic!("connect {addr} failed: {error}"),
        }
    }
    unreachable!()
}

fn percentile(samples: &mut [f64], p: f64) -> f64 {
    samples.sort_by(|a, b| a.total_cmp(b));
    let index = (((samples.len() as f64) * p).ceil() as usize)
        .saturating_sub(1)
        .min(samples.len() - 1);
    samples[index]
}

/// Three voters with deterministic election, mirroring the integration tests.
async fn start_quorum(root: &std::path::Path, mapped: bool, low: bool) -> Vec<Broker> {
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for _ in 0..3 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        ports.push(listener.local_addr().unwrap().port());
        listeners.push(listener);
    }
    let voters: Vec<Voter> = (0..3)
        .map(|index| Voter {
            id: index as i32 + 1,
            host: "127.0.0.1".into(),
            port: i32::from(ports[index]),
        })
        .collect();
    let mut brokers = Vec::new();
    for index in 0..3 {
        let mut config = BrokerConfig::new(index as i32 + 1, root.join(format!("n{index}")));
        config.voters = voters.clone();
        config.cluster_id = Some("xk-bench".into());
        config.election_ticks = if index == 0 { 1 } else { 8 };
        config.tick_ms = 30;
        if mapped {
            config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
        }
        config.low_latency = low;
        config.listener = Some(listeners.remove(0));
        brokers.push(Broker::start(config).await.unwrap());
    }
    brokers
}

/// Address of the broker hosting the partition leader once the ISR is complete.
async fn partition_leader(brokers: &[Broker], topic: &str) -> u16 {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await
            else {
                continue;
            };
            let Ok(metadata) = client.metadata(Some(vec![topic.into()])).await else {
                continue;
            };
            let Some(partition) = metadata
                .topics
                .iter()
                .find_map(|topic| topic.partitions.first())
            else {
                continue;
            };
            if partition.error_code == 0
                && partition.isr_nodes.len() == brokers.len()
                && partition.leader_id > 0
            {
                return brokers[(partition.leader_id - 1) as usize].port();
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no complete ISR for {topic}");
}

/// Address of the metadata controller, waited for like the integration tests do.
async fn controller(brokers: &[Broker]) -> u16 {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await
            else {
                continue;
            };
            if let Ok(metadata) = client.metadata(None).await {
                if metadata.controller_id > 0 {
                    return brokers[(metadata.controller_id - 1) as usize].port();
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no controller elected");
}

async fn measure(brokers: &[Broker], acks: i16, label: &str) {
    // One topic per scenario so repeated runs never collide with an existing one.
    let topic = format!("bench-{}-{acks}", brokers.len());
    let mut admin = connect(&format!("127.0.0.1:{}", controller(brokers).await)).await;
    admin
        .create_topic(&topic, 1, brokers.len() as i16)
        .await
        .unwrap();
    let mut client = connect(&format!(
        "127.0.0.1:{}",
        partition_leader(brokers, &topic).await
    ))
    .await;

    let mut offset = 0i64;
    for _ in 0..20 {
        let result = client.produce_result(&topic, 0, &[VALUE], acks).await.unwrap();
        assert_eq!((result.error_code, result.base_offset), (0, offset));
        offset += 1;
    }
    let mut samples = Vec::new();
    for _ in 0..200 {
        let started = Instant::now();
        let result = client.produce_result(&topic, 0, &[VALUE], acks).await.unwrap();
        assert_eq!((result.error_code, result.base_offset), (0, offset));
        offset += 1;
        samples.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    let (p50, p99, max) = (
        percentile(&mut samples, 0.50),
        percentile(&mut samples, 0.99),
        *samples.iter().max_by(|a, b| a.total_cmp(b)).unwrap(),
    );

    // Concurrent throughput: four connections, 200 sequential produces each.
    let writers = 4;
    let per_writer = 200;
    let port = format!("127.0.0.1:{}", partition_leader(brokers, &topic).await);
    let started = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..writers {
        let mut writer = connect(&port).await;
        let topic = topic.to_string();
        tasks.push(tokio::spawn(async move {
            for _ in 0..per_writer {
                let result = writer.produce_result(&topic, 0, &[VALUE], acks).await.unwrap();
                assert_eq!(result.error_code, 0);
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let seconds = started.elapsed().as_secs_f64();
    let total = (writers * per_writer) as f64;
    println!(
        "{label}: acks={acks} n=200 p50={p50:.3}ms p99={p99:.3}ms max={max:.3}ms | throughput {}/s ({} writers x {})",
        (total / seconds).round(),
        writers,
        per_writer
    );
}

/// Latency and throughput in the same run: bulk writers keep the broker busy
/// while a probe client sends single-record requests on a fixed 5 ms cadence
/// (fixed-rate probes avoid coordinated omission), so the percentiles reflect
/// tail latency *under load* rather than the idle-round-trip floor.
async fn measure_under_load(brokers: &[Broker], acks: i16, label: &str) {
    let topic = format!("bench-load-{}-{acks}", brokers.len());
    let mut admin = connect(&format!("127.0.0.1:{}", controller(brokers).await)).await;
    admin
        .create_topic(&topic, 1, brokers.len() as i16)
        .await
        .unwrap();
    let port = format!("127.0.0.1:{}", partition_leader(brokers, &topic).await);

    const LOAD_RECORDS: usize = 50;
    const LOAD_SECONDS: u64 = 3;
    const PROBE_INTERVAL: Duration = Duration::from_millis(5);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let started = Instant::now();
    let mut load = Vec::new();
    for _ in 0..4 {
        let mut writer = connect(&port).await;
        let topic = topic.clone();
        let stop = stop.clone();
        load.push(tokio::spawn(async move {
            let batch = [VALUE; LOAD_RECORDS];
            let mut records = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let result = writer.produce_result(&topic, 0, &batch, acks).await.unwrap();
                assert_eq!(result.error_code, 0);
                records += LOAD_RECORDS as u64;
            }
            records
        }));
    }
    let mut probe = connect(&port).await;
    let mut samples = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(LOAD_SECONDS);
    while Instant::now() < deadline {
        tokio::time::sleep(PROBE_INTERVAL).await;
        let sent = Instant::now();
        let result = probe.produce_result(&topic, 0, &[VALUE], acks).await.unwrap();
        assert_eq!(result.error_code, 0);
        samples.push(sent.elapsed().as_secs_f64() * 1000.0);
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut records = 0u64;
    for task in load {
        records += task.await.unwrap();
    }
    let seconds = started.elapsed().as_secs_f64();
    let (p50, p99, max) = (
        percentile(&mut samples, 0.50),
        percentile(&mut samples, 0.99),
        *samples.iter().max_by(|a, b| a.total_cmp(b)).unwrap(),
    );
    println!(
        "{label}: acks={acks} under-load tps={} records/s | probe(1 rec, 5ms cadence) p50={p50:.3}ms p99={p99:.3}ms max={max:.3}ms",
        (records as f64 / seconds).round(),
    );
}

#[tokio::main]
async fn main() {
    // Optional arg: "mapped" runs the shared-memory persistence mode, "low"
    // adds the inline produce path (implies mapped). Default is durable.
    let mode = std::env::args().nth(1).unwrap_or_default();
    let mapped = mode == "mapped" || mode == "low";
    let low = mode == "low";
    let label_prefix = if low {
        "[low-latency] "
    } else if mapped {
        "[mapped] "
    } else {
        ""
    };
    let root = std::env::temp_dir().join(format!("xkafka-produce-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let mut single_config = BrokerConfig::new(1, &root.join("single"));
    if mapped {
        single_config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
    }
    single_config.low_latency = low;
    let single = vec![Broker::start(single_config).await.unwrap()];
    measure(&single, 1, &format!("{label_prefix}single-broker (RF=1)")).await;
    measure(&single, -1, &format!("{label_prefix}single-broker (RF=1)")).await;
    measure_under_load(&single, 1, &format!("{label_prefix}single-broker (RF=1)")).await;
    measure_under_load(&single, -1, &format!("{label_prefix}single-broker (RF=1)")).await;
    for broker in single {
        broker.shutdown().await;
    }

    let quorum = start_quorum(&root.join("quorum"), mapped, low).await;
    measure(&quorum, 1, &format!("{label_prefix}three-replica (RF=3)")).await;
    measure(&quorum, -1, &format!("{label_prefix}three-replica (RF=3)")).await;
    measure_under_load(&quorum, 1, &format!("{label_prefix}three-replica (RF=3)")).await;
    measure_under_load(&quorum, -1, &format!("{label_prefix}three-replica (RF=3)")).await;
    for broker in quorum {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
