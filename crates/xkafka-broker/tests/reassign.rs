//! Reassignment E2E: partitions move between brokers with data intact.
//! Two-step shape (add, wait for ISR, remove) is the supported path — a
//! cold promotion in one step is refused. All three scenarios share one
//! quorum and run sequentially: nine brokers in parallel starves the
//! tick loops on a loaded dev machine and the waits flake.

use std::path::PathBuf;
use std::time::{Duration, Instant};
use xkafka_broker::{Broker, BrokerConfig, Voter};
use xkafka_client::Client;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("xk-reassign-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn start_quorum(name: &str) -> (PathBuf, Vec<Broker>) {
    let root = scratch(name);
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
        config.cluster_id = Some("xk-quorum".into());
        config.election_ticks = if index == 0 { 1 } else { 8 };
        config.tick_ms = 30;
        config.listener = Some(listeners.remove(0));
        brokers.push(Broker::start(config).await.expect("broker"));
    }
    (root, brokers)
}

async fn controller_addr(brokers: &[Broker]) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            if let Ok(metadata) = client.metadata(None).await {
                if metadata.controller_id > 0 {
                    // Brokers are numbered 1..=3 in start order.
                    let index = (metadata.controller_id as usize).saturating_sub(1);
                    if let Some(found) = brokers.get(index) {
                        return format!("127.0.0.1:{}", found.port());
                    }
                }
            }
        }
        assert!(Instant::now() < deadline, "no controller elected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Wait until every broker's metadata shows the partition with the exact
/// shape — a reassignment is only done when the whole cluster agrees.
async fn wait_partition(
    brokers: &[Broker],
    topic: &str,
    expect: impl Fn(&xkafka_protocol::MetadataPartition) -> bool + Copy,
) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut agreed = 0;
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            let Ok(metadata) = client.metadata(None).await else { continue };
            let matches = metadata
                .topics
                .iter()
                .filter(|entry| entry.name.as_deref() == Some(topic))
                .flat_map(|topic| &topic.partitions)
                .any(|part| expect(part));
            if matches {
                agreed += 1;
            }
        }
        if agreed == brokers.len() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{topic} never reached the expected shape"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn read_count(client: &mut Client, topic: &str) -> usize {
    let batches = client.fetch(topic, 0, 0, 0).await.expect("fetch");
    batches.iter().map(|batch| batch.records.len()).sum()
}

#[tokio::test]
async fn reassignment_moves_partitions_with_data_intact() {
    let (root, brokers) = start_quorum("e2e").await;
    let controller = controller_addr(&brokers).await;

    // ---------- Scenario 1: two-step decommissioning ([1] -> [1,2] -> [2])
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("decom", 1, 1).await.unwrap();
    wait_partition(&brokers, "decom", |p| p.replica_nodes.len() == 1).await;
    for i in 0..10 {
        let payload = format!("record-{i}");
        admin.produce("decom", 0, &[payload.as_bytes()], -1).await.expect("baseline");
    }
    assert_eq!(read_count(&mut admin, "decom").await, 10);

    // Step one: broker 2 joins the replica set and drains into the ISR.
    admin
        .alter_reassign_partitions("decom", 0, &[1, 2])
        .await
        .expect("add broker 2");
    wait_partition(&brokers, "decom", |p| p.replica_nodes.len() == 2).await;
    wait_partition(&brokers, "decom", |p| p.isr_nodes.len() == 2).await;
    let mut replica_reader = Client::connect(&format!("127.0.0.1:{}", brokers[1].port())).await.unwrap();
    assert_eq!(read_count(&mut replica_reader, "decom").await, 10);

    // Step two: broker 1 is decommissioned; broker 2 leads and broker 1
    // drops its local copy.
    admin
        .alter_reassign_partitions("decom", 0, &[2])
        .await
        .expect("remove broker 1");
    wait_partition(&brokers, "decom", |p| {
        p.replica_nodes.len() == 1 && p.replica_nodes[0] == 2 && p.leader_id == 2
    })
    .await;
    let mut reader = Client::connect(&format!("127.0.0.1:{}", brokers[1].port())).await.unwrap();
    // The promoted leader's HW lags its LEO for a moment (the old leader
    // reported HW via fetch responses), so poll until the watermark lands.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if read_count(&mut reader, "decom").await >= 10 {
            break;
        }
        assert!(Instant::now() < deadline, "records never surfaced on the promoted leader");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    reader.produce("decom", 0, &[b"tail"], -1).await.expect("write after cutover");
    assert_eq!(read_count(&mut reader, "decom").await, 11);

    let data_dir = root.join("n0").join("data");
    let deadline = Instant::now() + Duration::from_secs(5);
    while data_dir.join("decom-0").exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !data_dir.join("decom-0").exists(),
        "departed replica's directory must be cleaned"
    );

    // ---------- Scenario 2: shrink RF under load ([1,2,3] -> [2,3])
    admin.create_topic("shrink", 1, 3).await.unwrap();
    wait_partition(&brokers, "shrink", |p| p.isr_nodes.len() == 3).await;
    for i in 0..20 {
        let payload = format!("record-{i}");
        admin.produce("shrink", 0, &[payload.as_bytes()], -1).await.expect("produce");
    }
    admin
        .alter_reassign_partitions("shrink", 0, &[2, 3])
        .await
        .expect("shrink");
    wait_partition(&brokers, "shrink", |p| {
        p.replica_nodes.len() == 2 && p.leader_id == 2 && p.isr_nodes.len() == 2
    })
    .await;
    let mut shrunk = Client::connect(&format!("127.0.0.1:{}", brokers[1].port())).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if read_count(&mut shrunk, "shrink").await >= 20 {
            break;
        }
        assert!(Instant::now() < deadline, "shrink lost records");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    shrunk.produce("shrink", 0, &[b"tail"], -1).await.expect("write after shrink");
    assert_eq!(read_count(&mut shrunk, "shrink").await, 21);

    // ---------- Scenario 3: cold promotion is refused
    admin.create_topic("cold", 1, 1).await.unwrap();
    wait_partition(&brokers, "cold", |p| p.replica_nodes.len() == 1).await;
    admin.produce("cold", 0, &[b"seed"], -1).await.unwrap();
    let current = {
        let mut probe = Client::connect(&controller).await.unwrap();
        let metadata = probe.metadata(None).await.unwrap();
        metadata
            .topics
            .iter()
            .filter(|entry| entry.name.as_deref() == Some("cold"))
            .flat_map(|topic| &topic.partitions)
            .find(|part| part.partition_index == 0)
            .unwrap()
            .replica_nodes[0]
    };
    let cold_target = (1..=3i32).find(|id| *id != current).unwrap();
    assert!(
        admin.alter_reassign_partitions("cold", 0, &[cold_target]).await.is_err(),
        "one-shot cold move must be refused"
    );
    wait_partition(&brokers, "cold", |p| p.replica_nodes.len() == 1).await;
    assert_eq!(read_count(&mut admin, "cold").await, 1);

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
