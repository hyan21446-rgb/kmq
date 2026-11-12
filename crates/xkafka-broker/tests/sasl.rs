//! SASL/PLAIN end to end: an enabled broker must gate every client
//! connection behind a handshake + authenticate exchange, while
//! inter-broker traffic (Raft, ISR reports, replica fetches) stays
//! exempt so a quorum keeps replicating with authentication on.

use std::path::PathBuf;
use std::time::Duration;

use xkafka_broker::{Broker, BrokerConfig, Voter};
use xkafka_client::{record_values, Client, READ_UNCOMMITTED};

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("xkafka-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[tokio::test]
async fn sasl_plain_gates_client_traffic() {
    let dir = scratch("sasl-gate");
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.sasl_plain_users = vec![("alice".to_string(), "secret".to_string())];
    let broker = Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    // Unauthenticated traffic is not served: the broker closes the
    // connection instead of answering the produce.
    let mut anon = Client::connect(&addr).await.expect("connect");
    assert!(
        anon.produce("orders", 0, &[b"x"], 1).await.is_err(),
        "unauthenticated traffic must not be served"
    );

    // Wrong password answers SASL_AUTHENTICATION_FAILED and the connection
    // stays usable, so the client can retry with the right one.
    let mut wrong = Client::connect(&addr).await.expect("connect");
    assert!(wrong.sasl_plain("alice", "nope").await.is_err());
    wrong.sasl_plain("alice", "secret").await.expect("retry on the same connection succeeds");

    // Correct credentials unlock the full API surface.
    let mut client =
        Client::connect_with_sasl(&addr, "alice", "secret").await.expect("sasl connect");
    client.api_versions().await.expect("versions");
    client.create_topic("orders", 1, 1).await.expect("create");
    assert_eq!(client.produce("orders", 0, &[b"a", b"b"], 1).await.expect("produce"), 0);
    let fetched = client.fetch("orders", 0, 0, READ_UNCOMMITTED).await.expect("fetch");
    assert_eq!(record_values(&fetched), [b"a".to_vec(), b"b".to_vec()]);

    // An unknown user is rejected too.
    let mut intruder = Client::connect(&addr).await.expect("connect");
    assert!(intruder.sasl_plain("mallory", "secret").await.is_err());

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sasl_enabled_quorum_still_replicates() {
    let root = scratch("sasl-quorum");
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
        config.sasl_plain_users = vec![("alice".to_string(), "secret".to_string())];
        config.voters = voters.clone();
        config.cluster_id = Some("xk-sasl".into());
        config.election_ticks = if index == 0 { 1 } else { 8 };
        config.tick_ms = 30;
        config.listener = Some(listeners.remove(0));
        brokers.push(Broker::start(config).await.expect("broker"));
    }

    // Wait for a controller (Raft frames are exempt from SASL).
    let mut controller = 0;
    for _ in 0..50 {
        for (index, broker) in brokers.iter().enumerate() {
            let Ok(mut client) = Client::connect_with_sasl(
                &format!("127.0.0.1:{}", broker.port()),
                "alice",
                "secret",
            )
            .await
            else {
                continue;
            };
            let Ok(metadata) = client.metadata(None).await else { continue };
            if metadata.controller_id == index as i32 + 1 {
                controller = metadata.controller_id;
            }
        }
        if controller > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(controller > 0, "no controller elected with SASL enabled");
    let leader = &brokers[(controller as usize) - 1];
    let mut client = Client::connect_with_sasl(
        &format!("127.0.0.1:{}", leader.port()),
        "alice",
        "secret",
    )
    .await
    .unwrap();

    // acks=all rides the replication drain (exempt replica fetches).
    client.create_topic("orders", 1, 3).await.expect("create");
    assert_eq!(
        client.produce("orders", 0, &[b"a", b"b", b"c"], -1).await.expect("produce acks=all"),
        0
    );

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// SCRAM-SHA-256 end to end: the credential file gates the broker, the
/// two-exchange login succeeds, the full API unlocks, and a wrong
/// password fails cleanly inside SASL_AUTHENTICATE.
#[tokio::test]
async fn scram_sha256_login_end_to_end() {
    let dir = scratch("scram-e2e");
    // Build the credential file the way --make-scram would.
    let credential = xkafka_broker::scram_credential(b"pencil", b"unit-salt", 4096);
    let cred_path = dir.join("scram-creds");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        &cred_path,
        format!(
            "alice:{}:{}:{}:{}\n",
            credential.iterations,
            xkafka_broker::scram_base64(&credential.salt),
            xkafka_broker::scram_base64(&credential.stored_key),
            xkafka_broker::scram_base64(&credential.server_key)
        ),
    )
    .unwrap();
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.sasl_scram_file = Some(cred_path);
    let broker = Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    // Unauthenticated traffic stays gated.
    let mut anon = Client::connect(&addr).await.expect("connect");
    assert!(anon.produce("orders", 0, &[b"x"], 1).await.is_err());

    // Wrong password fails inside the second exchange.
    let mut wrong = Client::connect(&addr).await.expect("connect");
    assert!(wrong.sasl_scram("alice", "penril").await.is_err());

    // Unknown user fails at the first exchange.
    let mut intruder = Client::connect(&addr).await.expect("connect");
    assert!(intruder.sasl_scram("mallory", "pencil").await.is_err());

    // Correct credentials unlock the surface.
    let mut client = Client::connect(&addr).await.expect("connect");
    client.sasl_scram("alice", "pencil").await.expect("scram login");
    client.api_versions().await.expect("versions");
    client.create_topic("orders", 1, 1).await.expect("create");
    assert_eq!(client.produce("orders", 0, &[b"a", b"b"], 1).await.expect("produce"), 0);
    let fetched = client.fetch("orders", 0, 0, READ_UNCOMMITTED).await.expect("fetch");
    assert_eq!(record_values(&fetched), [b"a".to_vec(), b"b".to_vec()]);

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
