//! Client quota E2E: a per-connection byte budget throttles client
//! traffic (delay, never drop) while inter-broker replication stays
//! exempt — fairness must not trade availability.

use std::time::{Duration, Instant};
use xkafka_broker::BrokerConfig;
use xkafka_client::Client;

#[tokio::test]
async fn quota_throttles_the_client_connection() {
    // Quota 4KB/s: one 8KB produce exchange spends the window and the
    // response waits it out; the same exchange unthrottled is the control.
    let dir_on = std::env::temp_dir().join(format!("xk-quota-on-{}", std::process::id()));
    let dir_off = std::env::temp_dir().join(format!("xk-quota-off-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir_on);
    let _ = std::fs::remove_dir_all(&dir_off);
    let mut cfg = BrokerConfig::new(1, &dir_on);
    cfg.quota_client_bytes_per_sec = 4096;
    let throttled_broker = xkafka_broker::Broker::start(cfg).await.expect("start");
    let control_broker =
        xkafka_broker::Broker::start(BrokerConfig::new(1, &dir_off)).await.expect("start");

    let big: Vec<u8> = b"x".repeat(8 * 1024);
    let mut timings = Vec::new();
    for broker in [&throttled_broker, &control_broker] {
        let addr = format!("127.0.0.1:{}", broker.port());
        let mut client = Client::connect(&addr).await.expect("connect");
        client.create_topic("orders", 1, 1).await.expect("create");
        client.produce("orders", 0, &[b"warm"], 1).await.expect("warm");
        let start = Instant::now();
        client.produce("orders", 0, &[&big], 1).await.expect("produce");
        timings.push(start.elapsed());
    }
    let (throttled, control) = (timings[0], timings[1]);
    assert!(
        throttled >= Duration::from_millis(900),
        "quota 4KB/s must delay the 8KB exchange, took {throttled:?}"
    );
    assert!(
        control < Duration::from_millis(900),
        "unthrottled control must stay fast, took {control:?}"
    );
    throttled_broker.shutdown().await;
    control_broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir_on);
    let _ = std::fs::remove_dir_all(&dir_off);
}

#[tokio::test]
async fn replication_is_exempt_from_the_quota() {
    // Three brokers each capped at 4KB/s: an acks=all produce of 8KB
    // replicates at full speed — the exemption keeps availability
    // independent of the fairness knob.
    let root = std::env::temp_dir().join(format!("xk-quota-repl-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    // Pre-bind the voter listeners so every broker knows the full peer set
    // and answers on exactly that port.
    let mut listeners = Vec::new();
    let mut voters = Vec::new();
    for id in 1..=3i32 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        listeners.push(listener);
        voters.push(xkafka_broker::Voter { id, host: "127.0.0.1".into(), port: port as i32 });
    }
    let mut brokers = Vec::new();
    for index in 0..3 {
        let mut cfg = BrokerConfig::new(index as i32 + 1, root.join(format!("n{index}")));
        cfg.voters = voters.clone();
        cfg.cluster_id = Some("xk-quorum".into());
        cfg.election_ticks = if index == 0 { 1 } else { 8 };
        cfg.tick_ms = 30;
        cfg.quota_client_bytes_per_sec = 4096;
        cfg.listener = Some(listeners.remove(0));
        brokers.push(xkafka_broker::Broker::start(cfg).await.expect("start"));
    }

    let controller = 'found: loop {
        for broker in &brokers {
            let addr = format!("127.0.0.1:{}", broker.port());
            if let Ok(mut client) = Client::connect(&addr).await {
                if let Ok(metadata) = client.metadata(None).await {
                    if metadata.controller_id > 0 {
                        break 'found metadata.controller_id;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let addr = format!("127.0.0.1:{}", brokers[(controller as usize) - 1].port());
    let mut client = Client::connect(&addr).await.expect("connect");
    client.create_topic("orders", 1, 3).await.expect("create");
    let big: Vec<u8> = b"x".repeat(8 * 1024);
    let start = Instant::now();
    client.produce("orders", 0, &[&big], -1).await.expect("acks=all produce");
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "replication must stay exempt from the quota, took {elapsed:?}"
    );
    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Principal-level quota: alice's two connections share one byte
/// budget (the second one waits out the window), while bob's own bin
/// is independent — a user cannot multiply their quota by opening
/// more connections, and different users do not throttle each other.
#[tokio::test]
async fn principal_quota_is_shared_across_connections_but_not_users() {
    let dir = std::env::temp_dir().join(format!("xk-quota-principal-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.sasl_plain_users = vec![
        ("alice".to_string(), "pw".to_string()),
        ("bob".to_string(), "pw".to_string()),
    ];
    // 12KB/s per principal, 8KB payloads: one exchange alone stays
    // under, two on the same principal cross it.
    cfg.quota_principal_bytes_per_sec = 12 * 1024;
    let broker = xkafka_broker::Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    let big: Vec<u8> = b"x".repeat(8 * 1024);

    // Admin as alice to create the topic (cluster ALTER passes with no
    // ACL file; SCRAM table absent so PLAIN is the mechanism).
    let mut admin = Client::connect(&addr).await.expect("connect");
    admin.sasl_plain("alice", "pw").await.expect("auth");
    admin.create_topic("orders", 1, 1).await.expect("create");

    // Alice, connection 1: stays under the shared budget alone.
    let mut a1 = Client::connect(&addr).await.expect("connect");
    a1.sasl_plain("alice", "pw").await.expect("auth");
    let first = Instant::now();
    a1.produce("orders", 0, &[&big], 1).await.expect("produce a1");
    assert!(first.elapsed() < Duration::from_millis(900),
        "a single exchange under the budget must not wait");

    // Alice, connection 2: the shared bin is already spent.
    let mut a2 = Client::connect(&addr).await.expect("connect");
    a2.sasl_plain("alice", "pw").await.expect("auth");
    let shared = Instant::now();
    a2.produce("orders", 0, &[&big], 1).await.expect("produce a2");
    assert!(shared.elapsed() >= Duration::from_millis(900),
        "the second connection of the same principal must wait out the window, took {:?}",
        shared.elapsed());

    // Bob: an independent bin, unaffected by alice's spent window.
    let mut bob = Client::connect(&addr).await.expect("connect");
    bob.sasl_plain("bob", "pw").await.expect("auth");
    let independent = Instant::now();
    bob.produce("orders", 0, &[&big], 1).await.expect("produce bob");
    assert!(independent.elapsed() < Duration::from_millis(900),
        "another principal's budget is independent, took {:?}", independent.elapsed());

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
