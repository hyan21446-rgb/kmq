//! Partition-scale probe: 128 partitions under a three-replica quorum, plus a
//! multi-member consumer group reading them.
//!
//! Answers two questions the single-partition numbers cannot:
//! 1. Does per-partition serial fsync still cap throughput when writes spread
//!    over 128 partitions (parallel fsync across partitions)?
//! 2. What do rebalances and group consumption cost at 8 members x 128
//!    partitions?
//!
//! Usage: partition_scale [partitions=128] [consumers=8] [acks=-1]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xkafka_broker::{Broker, BrokerConfig, Voter};
use xkafka_client::{Client, Consumer};

const VALUE: &[u8] = &[b'x'; 100];
const BATCH: usize = 4000;
const WRITERS: usize = 32;
const RUN_SECONDS: u64 = 5;

async fn start_quorum(root: &std::path::Path) -> Vec<Broker> {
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
        if std::env::var("XKAFKA_MAPPED").is_ok() {
            config.persistence_mode = xkafka_storage::PersistenceMode::Mapped;
        }
        // Sweep knob for the io_slots experiment (docs/performance.md).
        if let Ok(slots) = std::env::var("XKAFKA_IO_SLOTS") {
            config.io_slots = slots.parse().unwrap_or(config.io_slots);
        }
        config.voters = voters.clone();
        config.cluster_id = Some("xk-scale".into());
        // Election-timeout boundaries, measured while creating 128 partitions
        // (each log open holds the node lock, so heartbeat broadcasts stall):
        // ticks=1 has no jitter room at all — every timeout is exactly one
        // tick and the nodes expire simultaneously forever. ticks=3 (90ms) is
        // shorter than the lock-hold window, so leaders rotate before
        // followers can even attach, and the ISR never fills. 15 (450ms) is
        // the smallest value that clears the lock-hold window and runs the
        // full benchmark reliably; randomized timeouts on top keep a split
        // vote from repeating with the same shape round after round.
        config.election_ticks = 15;
        config.tick_ms = 30;
        config.listener = Some(listeners.remove(0));
        brokers.push(Broker::start(config).await.unwrap());
    }
    brokers
}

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

/// Every partition has a leader with a full ISR. Creating 128 partitions
/// propagates asynchronously; writers hitting a not-yet-routed partition get
/// error 7.
async fn wait_all_leaders(brokers: &[Broker], topic: &str, partitions: i32) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let mut ready = 0;
        let mut per_broker = Vec::new();
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await
            else {
                continue;
            };
            let Ok(metadata) = client.metadata(Some(vec![topic.into()])).await else {
                continue;
            };
            let mut broker_ready = 0;
            let mut detail = String::new();
            for topic_meta in &metadata.topics {
                for partition in &topic_meta.partitions {
                    if partition.error_code == 0
                        && partition.leader_id > 0
                        && partition.isr_nodes.len() == brokers.len()
                    {
                        ready += 1;
                        broker_ready += 1;
                    }
                    if partition.partition_index == 3 {
                        detail = format!(
                            "p3 err={} leader={} isr={:?} epoch={}",
                            partition.error_code,
                            partition.leader_id,
                            partition.isr_nodes,
                            partition.leader_epoch
                        );
                    }
                }
            }
            per_broker.push(format!("{}:{broker_ready}({detail})", broker.port()));
        }
        if ready >= partitions * brokers.len() as i32 {
            return;
        }
        eprintln!("DBG ready={}/{} [{}]", ready, partitions * brokers.len() as i32, per_broker.join(" "));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("not every partition reached a full ISR in time");
}

#[tokio::main]
async fn main() {
    let partitions: i32 = std::env::args().nth(1).unwrap_or("128".into()).parse().unwrap();
    let consumers: usize = std::env::args().nth(2).unwrap_or("8".into()).parse().unwrap();
    let acks: i16 = std::env::args().nth(3).map(|a| a.parse().unwrap()).unwrap_or(-1);

    let root = std::env::temp_dir().join(format!("xkafka-scale-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let brokers = start_quorum(&root).await;
    let mut admin = Client::connect(&format!("127.0.0.1:{}", controller(&brokers).await))
        .await
        .unwrap();
    let topic = "scale";
    // With election_ticks=1 the controller can rotate between discovery and
    // the create call; retry against whichever node leads now.
    for _ in 0..20 {
        match admin.create_topic(topic, partitions, brokers.len() as i16).await {
            Ok(()) => break,
            Err(_) => {
                admin = Client::connect(&format!("127.0.0.1:{}", controller(&brokers).await))
                    .await
                    .unwrap();
            }
        }
    }
    wait_all_leaders(&brokers, topic, partitions).await;

    // --- produce: 32 writers, each owning a rotating slice of the partitions.
    // 128 partitions spread their leaders across the three brokers, so writers
    // address each partition's leader directly and refresh the map on error.
    async fn leader_map(brokers: &[Broker], topic: &str, partitions: i32) -> Vec<String> {
        let mut map = vec![String::new(); partitions as usize];
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await
            else {
                continue;
            };
            let Ok(metadata) = client.metadata(Some(vec![topic.into()])).await else {
                continue;
            };
            for topic_meta in &metadata.topics {
                for partition in &topic_meta.partitions {
                    if partition.error_code == 0 && partition.leader_id > 0 {
                        let index = partition.partition_index as usize;
                        if map.get(index).map(String::is_empty).unwrap_or(false) {
                            map[index] = format!(
                                "127.0.0.1:{}",
                                brokers[(partition.leader_id - 1) as usize].port()
                            );
                        }
                    }
                }
            }
        }
        assert!(map.iter().all(|addr| !addr.is_empty()), "every partition needs a leader");
        map
    }

    let started = Instant::now();
    let writers = WRITERS.min(partitions as usize);
    let mut tasks = Vec::new();
    for writer in 0..writers {
        let addrs = leader_map(&brokers, topic, partitions).await;
        let topic = topic.to_string();
        let ports: Vec<u16> = brokers.iter().map(|broker| broker.port()).collect();
        tasks.push(tokio::spawn(async move {
            let mut clients: Vec<Client> = Vec::new();
            for addr in &addrs {
                clients.push(Client::connect(addr).await.unwrap());
            }
            // Warm-up: one acknowledged write per owned partition before the
            // timed run, so metadata-propagation races and first-touch log
            // opens do not pollute the measurement. A partition that cannot
            // acknowledge even after retries is reported with its state.
            for owned in 0..(partitions as usize / writers) {
                let partition = writer as i32 + (owned as i32) * writers as i32;
                let values: Vec<&[u8]> = (0..BATCH).map(|_| VALUE).collect();
                let mut last_error = -1;
                for _ in 0..10 {
                    let result = clients[partition as usize]
                        .produce_result_with_timeout(&topic, partition, &values, acks, 10_000)
                        .await
                        .unwrap();
                    if result.error_code == 0 {
                        last_error = 0;
                        break;
                    }
                    last_error = result.error_code;
                    tokio::time::sleep(Duration::from_millis(1_000)).await;
                }
                if last_error != 0 {
                    for port in &ports {
                        if let Ok(mut probe) = Client::connect(&format!("127.0.0.1:{port}")).await {
                            if let Ok(metadata) = probe.metadata(Some(vec![topic.clone()])).await {
                                for t in &metadata.topics {
                                    for p in &t.partitions {
                                        if p.partition_index == partition {
                                            eprintln!(
                                                "DBG stuck p{partition} n{port}: err={} leader={} epoch={} isr={:?} replicas={:?}",
                                                p.error_code,
                                                p.leader_id,
                                                p.leader_epoch,
                                                p.isr_nodes,
                                                p.replica_nodes
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                assert_eq!(
                    last_error, 0,
                    "partition {partition} never acknowledged a warm-up write"
                );
            }

            let mut records = 0usize;
            let mut rotation = 0i32;
            // The timed window starts after warm-up so log opens and metadata
            // propagation do not dilute the measurement.
            let started = Instant::now();
            while started.elapsed() < Duration::from_secs(RUN_SECONDS) {
                // Writer w writes partitions w, w+32, ... in rotation so every
                // partition sees a sequential stream.
                let mut partition = writer as i32 + rotation * writers as i32;
                rotation += 1;
                if partition >= partitions {
                    rotation = 0;
                    partition = writer as i32;
                }
                let values: Vec<&[u8]> = (0..BATCH).map(|_| VALUE).collect();
                let result = clients[partition as usize]
                    .produce_result_with_timeout(&topic, partition, &values, acks, 60_000)
                    .await
                    .unwrap();
                assert_eq!(result.error_code, 0, "produce to {partition} failed: {}", result.error_code);
                records += BATCH;
            }
            records
        }));
    }
    let mut total = 0usize;
    for task in tasks {
        total += task.await.unwrap();
    }
    let produce_seconds = started.elapsed().as_secs_f64();
    println!(
        "produce RF=3 partitions={partitions} acks={acks} writers={WRITERS} batch={BATCH} records={total} records/s={}",
        (total as f64 / produce_seconds).round()
    );

    // --- consumer group: N members join one by one (100ms apart), then the
    // group drains everything produced. Members report their own consumed
    // count into a shared counter; rebalance cost is read off the generation
    // each member settles on (N joins -> generation N).
    let progress = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let group_started = Instant::now();
    let mut handles = Vec::new();
    for index in 1..=consumers {
        let progress = progress.clone();
        let stop = stop.clone();
        if index > 1 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let spawned = Instant::now();
        let mut consumer = {
            // Any broker can serve the group protocol.
            let mut consumer = None;
            for broker in &brokers {
                if let Ok(client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await {
                    consumer = Some(Consumer::new(client, "scale", vec![topic.to_string()]));
                    break;
                }
            }
            consumer.expect("no broker reachable for the consumer group")
        };
        handles.push(tokio::spawn(async move {
            let mut consumed = 0u64;
            let mut settled_ms = 0u64;
            let mut errors = 0usize;
            loop {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let batch = match consumer.poll().await {
                    Ok(batch) => batch,
                    Err(error) => {
                        if errors < 3 {
                            eprintln!("DBG poll err member={index}: {error}");
                        }
                        errors += 1;
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                };
                if settled_ms == 0
                    && consumer.generation() == consumers as i32
                    && consumer.assignment().len() == partitions as usize / consumers
                {
                    settled_ms = spawned.elapsed().as_millis() as u64;
                }
                consumed += batch.len() as u64;
                progress.fetch_add(batch.len() as u64, Ordering::Relaxed);
            }
            let _ = consumer.commit().await;
            (settled_ms, consumed)
        }));
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    while progress.load(Ordering::Relaxed) < total as u64 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.store(true, Ordering::Release);
    let mut consumed_total = 0u64;
    let mut settled = Vec::new();
    for handle in handles {
        let (settled_ms, consumed) = handle.await.unwrap();
        settled.push(format!("{settled_ms}ms"));
        consumed_total += consumed;
    }
    let group_seconds = group_started.elapsed().as_secs_f64();
    assert!(
        consumed_total >= total as u64,
        "every produced record must be consumed: {consumed_total} < {total}"
    );
    println!(
        "rebalance members={consumers} settle_ms=[{}] (member k joins at k*100ms; generation {consumers} = full group)",
        settled.join(",")
    );
    println!(
        "consume members={consumers} partitions={partitions} consumed={consumed_total} drain_s={group_seconds:.2} records/s={}",
        (consumed_total as f64 / group_seconds).round()
    );

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
