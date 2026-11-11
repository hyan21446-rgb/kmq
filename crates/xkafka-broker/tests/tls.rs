//! TLS listener E2E: with `--tls-cert/--tls-key` the listener answers
//! only TLS, SASL rides inside it, and plaintext dials are refused.

use xkafka_broker::BrokerConfig;
use xkafka_client::Client;

fn cert() -> Vec<u8> {
    std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls_certs/cert.pem")).unwrap()
}

fn key() -> std::path::PathBuf {
    std::path::PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls_certs/key.pem"))
}

#[tokio::test]
async fn tls_listener_serves_clients_and_refuses_plaintext() {
    let dir = std::env::temp_dir().join(format!("xk-tls-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.tls_cert = Some(std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/tls_certs/cert.pem"
    )));
    cfg.tls_key = Some(key());
    let broker = xkafka_broker::Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    // TLS client: full API surface works over the session.
    let mut client = Client::connect_tls(&addr, &cert()).await.expect("tls connect");
    client.create_topic("orders", 1, 1).await.expect("create");
    client.produce("orders", 0, &[b"a", b"b"], 1).await.expect("produce");
    let fetched = client.fetch("orders", 0, 0, 0).await.expect("fetch");
    let values: Vec<Vec<u8>> = fetched
        .into_iter()
        .flat_map(|batch| batch.records)
        .map(|record| record.value.unwrap_or_default())
        .collect();
    assert_eq!(values.len(), 2);

    // A plaintext dial cannot speak to the TLS listener: the handshake
    // fails (the broker sees garbage, the client sees a reset).
    let mut plain = Client::connect(&addr).await.expect("tcp connect itself works");
    assert!(plain.produce("orders", 0, &[b"x"], 1).await.is_err());

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sasl_rides_inside_tls() {
    let dir = std::env::temp_dir().join(format!("xk-tls-sasl-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.tls_cert = Some(std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/tls_certs/cert.pem"
    )));
    cfg.tls_key = Some(key());
    cfg.sasl_plain_users = vec![("alice".into(), "secret".into())];
    let broker = xkafka_broker::Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    // Handshake + authenticate over the TLS session, then the full API.
    let mut client = Client::connect_tls(&addr, &cert()).await.expect("tls connect");
    client.sasl_plain("alice", "secret").await.expect("sasl inside tls");
    client.create_topic("orders", 1, 1).await.expect("create");
    client.produce("orders", 0, &[b"a"], 1).await.expect("produce");

    // Wrong credentials still fail cleanly inside the tunnel.
    let mut intruder = Client::connect_tls(&addr, &cert()).await.expect("tls connect");
    assert!(intruder.sasl_plain("alice", "wrong").await.is_err());

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
