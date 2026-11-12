//! Admin CLI smoke test against a real in-process broker: every
//! subcommand round-trips once, and the rendered output carries the
//! signals an operator scans for (leaders, health markers, offsets).

use xkafka_admin::{render_cluster, render_groups, render_topics};
use xkafka_client::Client;
use xkafka_broker::{Broker, BrokerConfig};

#[tokio::test]
async fn admin_commands_round_trip_against_a_live_broker() {
    let dir = std::env::temp_dir().join(format!("xk-admin-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("broker");
    let addr = format!("127.0.0.1:{}", broker.port());

    // The CLI's own entry path: run() exercises protocol + rendering end
    // to end; these assertions mirror what the binary prints.
    let mut client = Client::connect(&addr).await.unwrap();

    // cluster
    let (controller, brokers) = client.describe_cluster().await.unwrap();
    let text = render_cluster(controller, &brokers);
    assert!(text.contains("controller 1"), "{text}");
    assert!(text.contains("broker 1 "), "{text}");

    // topic-create + topics + produce + offsets + tail
    client.create_topic("orders", 2, 1).await.unwrap();
    let base = client.produce("orders", 0, &[b"hello", b"world"], 1).await.unwrap();
    assert_eq!(base, 0);
    let meta = client.metadata(None).await.unwrap();
    let text = render_topics(&meta);
    assert!(text.contains("orders"), "{text}");
    assert!(text.contains("leaders=[0,0]") || text.contains("leaders=[1,1]"), "{text}");
    assert!(text.contains("ok"), "{text}");

    let earliest = client
        .list_offsets("orders", 0, xkafka_protocol::EARLIEST_TIMESTAMP as i64)
        .await
        .unwrap();
    let latest = client
        .list_offsets("orders", 0, xkafka_protocol::LATEST_TIMESTAMP as i64)
        .await
        .unwrap();
    assert_eq!((earliest, latest), (0, 2));

    let batches = client.fetch("orders", 0, 0, 0).await.unwrap();
    let values = xkafka_client::record_values(&batches);
    assert_eq!(values, [b"hello".to_vec(), b"world".to_vec()]);

    // groups: a consumer group with a committed offset shows up
    let mut consumer = xkafka_client::Consumer::new(
        Client::connect(&addr).await.unwrap(),
        "smoke-group",
        vec!["orders".into()],
    );
    let _ = consumer.poll().await;
    consumer.commit().await.expect("commit");
    let groups = client.list_groups().await.unwrap();
    let text = render_groups(&groups);
    assert!(text.contains("smoke-group"), "{text}");

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
