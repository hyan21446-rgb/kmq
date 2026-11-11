//! Rolling restart E2E: one broker at a time goes down and comes back
//! over the same data directory; data and availability survive the full
//! sweep. This is the operational shape a rolling upgrade takes — the
//! version matrix itself is out of scope for a single-binary project.

use std::time::Duration;
use xkafka_broker::{Broker, BrokerConfig, Voter};
use xkafka_client::Client;

#[tokio::test]
async fn rolling_restart_keeps_data_and_availability() {
    let root = std::env::temp_dir().join(format!("xk-rolling-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);

    // Fixed voter ports so a restarted broker re-binds its own address.
    let mut voters = Vec::new();
    for id in 1..=3i32 {
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        voters.push(Voter { id, host: "127.0.0.1".into(), port: port as i32 });
    }
    let config_for = |id: i32| -> BrokerConfig {
        let mut cfg = BrokerConfig::new(id, root.join(format!("n{}", id - 1)));
        cfg.voters = voters.clone();
        cfg.cluster_id = Some("xk-rolling".into());
        cfg.election_ticks = if id == 1 { 1 } else { 8 };
        cfg.tick_ms = 30;
        cfg.bind_host = "127.0.0.1".into();
        // A restarted broker re-binds its own address so the voter set
        // stays valid across the sweep.
        cfg.listen_port = voters[(id - 1) as usize].port as u16;
        cfg
    };

    let mut brokers: Vec<Broker> = Vec::new();
    for id in 1..=3i32 {
        brokers.push(Broker::start(config_for(id)).await.expect("start"));
    }

    // Wait for a controller, create an RF=3 topic, produce a baseline.
    let (controller, addr) = 'found: loop {
        for broker in &brokers {
            let addr = format!("127.0.0.1:{}", broker.port());
            if let Ok(mut client) = Client::connect(&addr).await {
                if let Ok(metadata) = client.metadata(None).await {
                    if metadata.controller_id > 0 {
                        break 'found (metadata.controller_id, addr);
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let mut client = Client::connect(&addr).await.expect("connect");
    client.create_topic("orders", 1, 3).await.expect("create");
    let baseline: Vec<u8> = b"m".repeat(512);
    for _ in 0..10 {
        // acks=all: the baseline must be replicated before any broker goes
        // down, otherwise acks=1 semantics alone decide its fate.
        client.produce("orders", 0, &[&baseline], -1).await.expect("baseline produce");
    }

    // Roll: stop each broker in turn, verify reads from the survivors,
    // restart it over the same directory, and let it settle.
    let mut brokers: Vec<Option<Broker>> = brokers.into_iter().map(Some).collect();
    for id in 1..=3i32 {
        let index = (id - 1) as usize;
        brokers[index].take().expect("broker present").shutdown().await;
        // Reads survive off the remaining brokers. Each probe is a fresh
        // connection: a timed-out fetch_wait leaves the old one mid-flight.
        let survivor = if index == 0 { brokers[1].as_ref().unwrap() } else { brokers[0].as_ref().unwrap() };
        let survivor_addr = format!("127.0.0.1:{}", survivor.port());
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let probe = Client::connect(&survivor_addr).await;
            let fetched = match probe {
                Ok(mut client) => {
                    tokio::time::timeout(Duration::from_millis(500), client.fetch("orders", 0, 0, 0)).await
                }
                Err(_) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Err(e) => panic!("survivor connect failed during broker {id} downtime: {e}"),
            };
            match fetched {
                Ok(Ok(batches))
                    if batches.iter().map(|b| b.records.len()).sum::<usize>() >= 10 =>
                {
                    break
                }
                Ok(_) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
                Ok(_) => panic!("survivors lost data during broker {id} downtime"),
                Err(_) if std::time::Instant::now() < deadline => {
                    // fetch_wait parks until data arrives; probe again.
                }
                Err(_) => panic!("survivors unreadable during broker {id} downtime"),
            }
        }
        brokers[index] = Some(Broker::start(config_for(id)).await.expect("restart"));
    }

    // After the full sweep the data is intact and the cluster accepts
    // new writes again.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut probe = Client::connect(&addr).await;
        if let Ok(client) = &mut probe {
            if client.produce("orders", 0, &[b"tail"], 1).await.is_ok() {
                break;
            }
        }
        assert!(std::time::Instant::now() < deadline, "cluster never accepted writes again");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let fetched = match Client::connect(&addr).await {
            Ok(mut client) => {
                tokio::time::timeout(Duration::from_millis(500), client.fetch("orders", 0, 0, 0)).await
            }
            Err(_) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            Err(e) => panic!("final connect failed: {e}"),
        };
        match fetched {
            Ok(Ok(batches)) if batches.iter().map(|b| b.records.len()).sum::<usize>() >= 10 => break,
            Ok(_) | Err(_) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            _ => panic!("final fetch never reached the baseline 10 records within the deadline"),
        }
    }

    for broker in brokers.into_iter().flatten() {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
