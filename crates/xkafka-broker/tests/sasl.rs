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

/// ACL end to end: a file grants alice WRITE+READ on one topic only.
/// The allowed topic produces and fetches; the forbidden topic answers
/// 29; group traffic answers 87; and with no file loaded the same user
/// sees no ACL at all.
#[tokio::test]
async fn acl_file_enforces_topic_group_and_cluster_boundaries() {
    let dir = scratch("acl-e2e");
    std::fs::create_dir_all(&dir).unwrap();
    let acl_path = dir.join("acls");
    std::fs::write(&acl_path, "allow,alice,topic,orders,WRITE\nallow,alice,topic,orders,READ\n").unwrap();
    // Phase one: no ACL — create the topics first (CREATE is cluster-scope
    // ALTER, which alice's file does not grant; topics must pre-exist).
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.sasl_plain_users = vec![("alice".to_string(), "secret".to_string())];
    cfg.listen_port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        port
    };
    let broker = Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());
    let mut admin = Client::connect_with_sasl(&addr, "alice", "secret").await.expect("connect");
    admin.create_topic("orders", 1, 1).await.expect("create orders");
    admin.create_topic("secret", 1, 1).await.expect("create secret");
    broker.shutdown().await;

    // Phase two: same directory, same port, the ACL file attached.
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.sasl_plain_users = vec![("alice".to_string(), "secret".to_string())];
    cfg.acl_file = Some(acl_path);
    cfg.listen_port = addr.parse::<std::net::SocketAddr>().unwrap().port();
    let broker = Broker::start(cfg).await.expect("restart with acls");

    // Allowed topic: produces and fetches.
    let mut alice = Client::connect_with_sasl(&addr, "alice", "secret").await.expect("connect");
    assert_eq!(alice.produce("orders", 0, &[b"v"], 1).await.expect("granted topic produces"), 0);
    let fetched = alice.fetch("orders", 0, 0, READ_UNCOMMITTED).await.expect("granted topic fetches");
    assert_eq!(record_values(&fetched), [b"v".to_vec()]);

    // Forbidden topic: 29 in the produce body (and no auto-create).
    let mut denied = Client::connect_with_sasl(&addr, "alice", "secret").await.expect("connect");
    assert!(
        denied.produce("secret", 0, &[b"x"], 1).await.is_err(),
        "produce on a topic outside alice's grants must answer 29"
    );

    // Discovery: metadata for both topics returns only the granted one;
    // the full-list form hides it too; and an unauthorized name in an
    // auto-create metadata request never creates the topic.
    let visible = alice.metadata(Some(vec!["orders".into(), "secret".into()]))
        .await
        .expect("metadata answers");
    let names: Vec<&str> = visible.topics.iter()
        .filter_map(|topic| topic.name.as_deref())
        .collect();
    assert_eq!(names, ["orders"], "secret must not appear in topic metadata");
    let all = alice.metadata(None).await.expect("full metadata");
    let names: Vec<&str> = all.topics.iter()
        .filter_map(|topic| topic.name.as_deref())
        .collect();
    assert!(!names.contains(&"secret"), "full-list metadata hides secret");
    let _ = alice.metadata(Some(vec!["ghost".into()])).await;
    let all = alice.metadata(None).await.expect("full metadata");
    let names: Vec<&str> = all.topics.iter()
        .filter_map(|topic| topic.name.as_deref())
        .collect();
    assert!(!names.contains(&"ghost"),
        "an unauthorized auto-create ask must not leave a topic behind");

    // Group discovery: describe_groups on ungranted groups answers 87
    // per group (raw call; the client has no typed wrapper).
    {
        use xkafka_protocol::{DESCRIBE_GROUPS, V_DESCRIBE_GROUPS,
            encode_describe_groups_request, decode_describe_groups_response};
        let body = encode_describe_groups_request(&["cg-1".to_string(), "cg-2".to_string()]);
        let raw = alice.call(DESCRIBE_GROUPS, V_DESCRIBE_GROUPS, &body).await.expect("describe groups");
        let groups = decode_describe_groups_response(&raw).expect("decode");
        assert!(groups.iter().all(|group| group.error_code == xkafka_protocol::GROUP_AUTHORIZATION_FAILED),
            "every ungranted group answers 87, got {groups:?}");
    }

    // Group traffic: 87 in the join body.
    assert!(
        matches!(
            denied.join_group("cg", "m1", b"meta").await.map(|resp| resp.error_code),
            Err(_) | Ok(xkafka_protocol::GROUP_AUTHORIZATION_FAILED)
        ),
        "group traffic outside any grant must answer 87"
    );

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);

    // Control: no ACL file loaded, same user, everything passes.
    let dir = scratch("acl-control");
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.sasl_plain_users = vec![("alice".to_string(), "secret".to_string())];
    let broker = Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());
    let mut alice = Client::connect_with_sasl(&addr, "alice", "secret").await.expect("connect");
    alice.create_topic("anything", 1, 1).await.expect("no file: create passes");
    assert!(alice.produce("anything", 0, &[b"x"], 1).await.is_ok(), "no file = allow all");
    assert!(alice.join_group("cg", "m1", b"meta").await.is_ok(), "no file: groups pass");
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
