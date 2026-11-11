//! Produce throughput ceiling probe: writers x batch size, single broker or a
//! three-replica quorum. Produce only, durable fsync unchanged; not an
//! end-to-end benchmark.
//!
//! Usage: tps_probe [partitions] [quorum] [acks]
use std::time::{Duration, Instant};

use xkafka_broker::{Broker, BrokerConfig, Voter};
use xkafka_client::Client;

const VALUE: &[u8] = &[b'x'; 100];
const BATCH: usize = 4000;
const WRITERS: usize = 32;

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
        if std::env::var("XKAFKA_MAPPED").is_ok() { config.persistence_mode = xkafka_storage::PersistenceMode::Mapped; }
        config.voters = voters.clone();
        config.cluster_id = Some("xk-tps".into());
        config.election_ticks = if index == 0 { 1 } else { 8 };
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

/// Address of the partition leader once every replica is in the ISR.
async fn partition_leader(brokers: &[Broker], topic: &str, acks: i16) -> u16 {
    let required = if acks == -1 { brokers.len() } else { 1 };
    let deadline = Instant::now() + Duration::from_secs(20);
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
                && partition.leader_id > 0
                && partition.isr_nodes.len() >= required
            {
                return brokers[(partition.leader_id - 1) as usize].port();
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("partition leader with ISR of {required} not found for {topic}");
}

#[tokio::main]
async fn main() {
    let partitions: i32 = std::env::args().nth(1).unwrap_or("1".into()).parse().unwrap();
    let quorum = std::env::args().nth(2).as_deref() == Some("quorum");
    let acks: i16 = std::env::args()
        .nth(3)
        .map(|acks| acks.parse().unwrap())
        .unwrap_or(1);

    let root = std::env::temp_dir().join(format!("xkafka-tps-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let topic = format!("tps-{quorum}-{acks}");
    let (brokers, produce_addr) = if quorum {
        let brokers = start_quorum(&root.join("quorum")).await;
        let mut admin = Client::connect(&format!("127.0.0.1:{}", controller(&brokers).await))
            .await
            .unwrap();
        admin.create_topic(&topic, partitions, brokers.len() as i16).await.unwrap();
        let addr = partition_leader(&brokers, &topic, acks).await;
        (brokers, addr)
    } else {
        let mut single_config = BrokerConfig::new(1, &root.join("single"));
        if std::env::var("XKAFKA_MAPPED").is_ok() { single_config.persistence_mode = xkafka_storage::PersistenceMode::Mapped; }
        let broker = Broker::start(single_config).await.unwrap();
        let port = broker.port();
        let mut admin = Client::connect(&format!("127.0.0.1:{port}")).await.unwrap();
        admin.create_topic(&topic, partitions, 1).await.unwrap();
        (vec![broker], port)
    };
    let produce_addr = format!("127.0.0.1:{produce_addr}");

    let mut tasks = Vec::new();
    let started = Instant::now();
    for writer in 0..WRITERS {
        let mut client = Client::connect(&produce_addr).await.unwrap();
        // Round-robin partitions across writers.
        let partition = (writer as i32) % partitions.max(1);
        let topic = topic.clone();
        tasks.push(tokio::spawn(async move {
            let mut records = 0usize;
            while started.elapsed() < Duration::from_secs(5) {
                let values: Vec<&[u8]> = (0..BATCH).map(|_| VALUE).collect();
                let result = client.produce_result(&topic, partition, &values, acks).await.unwrap();
                assert_eq!(result.error_code, 0);
                records += BATCH;
            }
            records
        }));
    }
    let mut total = 0usize;
    for task in tasks {
        total += task.await.unwrap();
    }
    let seconds = started.elapsed().as_secs_f64();
    let mode = if quorum { "RF=3" } else { "RF=1" };
    println!(
        "{mode} partitions={partitions} acks={acks} writers={WRITERS} batch={BATCH} records={total} records/s={}",
        (total as f64 / seconds).round()
    );
    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
