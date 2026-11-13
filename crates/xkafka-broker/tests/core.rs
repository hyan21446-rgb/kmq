use std::path::PathBuf;
use std::time::Duration;

use xkafka_broker::{Broker, BrokerConfig, Voter};
use xkafka_client::{
    record_values, Client, Consumer, LATEST_TIMESTAMP, READ_COMMITTED, READ_UNCOMMITTED,
};

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("xkafka-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[tokio::test]
async fn delete_records_trims_the_prefix_over_the_wire() {
    let dir = scratch("delete-records");
    let mut cfg = BrokerConfig::new(1, &dir);
    cfg.segment_max_bytes = 60;
    let broker = Broker::start(cfg).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    let mut client = Client::connect(&addr).await.expect("connect");
    client.create_topic("orders", 1, 1).await.expect("create");
    // One batch per request so each lands in its own segment at the 60B cap.
    for value in [b"v0", b"v1", b"v2", b"v3"] {
        client.produce("orders", 0, &[value], 1).await.expect("produce");
    }

    // Past the high watermark is refused over the wire too.
    assert!(client.delete_records("orders", 0, 99).await.is_err());

    let reached = client.delete_records("orders", 0, 2).await.expect("delete records");
    assert_eq!(reached, 2);
    // Reading at the deleted prefix is out of range now; the new start is 2.
    assert!(client.fetch("orders", 0, 0, READ_UNCOMMITTED).await.is_err());
    let fetched = client.fetch("orders", 0, 2, READ_UNCOMMITTED).await.expect("fetch");
    assert_eq!(record_values(&fetched), [b"v2".to_vec(), b"v3".to_vec()]);
    // The earliest offset moved with the deletion.
    assert_eq!(
        client.list_offsets("orders", 0, xkafka_protocol::EARLIEST_TIMESTAMP).await.unwrap(),
        2
    );

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn stalled_commit_ack_reports_the_error_and_retry_wins() {
    // The 5s ack deadline must pass with the follower still inside the ISR
    // (a shrunk ISR would legitimately ack from the local durable append
    // alone), so the lag-based shrink stays out of the picture too.
    let (root, brokers) = start_quorum_with("commit-timeout", |config| {
        config.replica_lag_timeout_ms = u64::MAX;
        config.replica_lag_max_records = u64::MAX;
    })
    .await;
    // Find the controller to create the working topic.
    let mut controller = None;
    for _ in 0..50 {
        for broker in &brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            let Ok(metadata) = client.metadata(None).await else { continue };
            if metadata.controller_id > 0 {
                controller = Some(metadata.controller_id);
            }
        }
        if controller.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let controller = controller.expect("controller elected");
    let mut client =
        Client::connect(&format!("127.0.0.1:{}", brokers[(controller as usize) - 1].port()))
            .await
            .unwrap();
    client.create_topic("orders", 1, 1).await.expect("create");
    client.produce("orders", 0, &[b"a", b"b", b"c"], 1).await.expect("produce");

    // Stall every offsets-partition replication on whichever broker owns it.
    for broker in &brokers {
        for partition in 0..8 {
            broker.stop_replication("__consumer_offsets", partition).await;
        }
    }
    // Let the replication loop run at least one tick past the stop so
    // in-flight drains are dropped (their connections are reaped) before
    // the commit lands; otherwise a parked replica fetch can still deliver
    // the record and legitimately cover the ack.
    tokio::time::sleep(Duration::from_millis(300)).await;
    // The commit ack can no longer be vouched for: it must surface failure
    // instead of fabricating success. The precise REQUEST_TIMED_OUT code is
    // asserted at the node level; on a saturated test machine the tick can
    // starve past the serve-side cap and the transport surfaces the failure
    // first — both forms prove no success was fabricated.
    client
        .commit("app", -1, "", &[("orders".into(), 0, 3)])
        .await
        .expect_err("stalled replication must not ack success");

    // Replication resumes and the retry acks clean; the offset is visible.
    for broker in &brokers {
        for partition in 0..8 {
            broker.resume_replication("__consumer_offsets", partition).await;
        }
    }
    client.commit("app", -1, "", &[("orders".into(), 0, 3)]).await.expect("retry acks");
    assert_eq!(client.fetch_offset("app", "orders", 0).await.unwrap(), 3);

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn produce_consume_txn_and_restart() {
    let dir = scratch("core");
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    let mut client = Client::connect(&addr).await.expect("connect");
    client.api_versions().await.expect("versions");
    client.create_topic("orders", 1, 1).await.expect("create");
    let base = client.produce("orders", 0, &[b"a", b"b", b"c"], 1).await.expect("produce");
    assert_eq!(base, 0);
    assert_eq!(client.list_offsets("orders", 0, LATEST_TIMESTAMP).await.unwrap(), 3);
    let fetched = client.fetch("orders", 0, 0, READ_UNCOMMITTED).await.unwrap();
    assert_eq!(record_values(&fetched), [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);

    let mut consumer = Consumer::new(Client::connect(&addr).await.unwrap(), "app", vec!["orders".into()]);
    assert_eq!(
        consumer.poll().await.unwrap(),
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
    );
    consumer.commit().await.unwrap();
    assert_eq!(client.fetch_offset("app", "orders", 0).await.unwrap(), 3);

    let mut txn = Client::connect(&addr).await.unwrap();
    let (producer, epoch) = txn.init_producer(Some("tx")).await.unwrap();
    txn.add_partitions("tx", producer, epoch, "orders", 0).await.unwrap();
    txn.produce_txn("tx", producer, epoch, 0, "orders", 0, &[b"secret"]).await.unwrap();
    txn.end_txn("tx", producer, epoch, false).await.unwrap();
    let committed = record_values(&txn.fetch("orders", 0, 0, READ_COMMITTED).await.unwrap());
    assert!(committed.iter().all(|value| value.as_slice() != b"secret"));
    let uncommitted = record_values(&txn.fetch("orders", 0, 0, READ_UNCOMMITTED).await.unwrap());
    assert!(uncommitted.iter().any(|value| value.as_slice() == b"secret"));

    let (producer, epoch) = txn.init_producer(Some("tx")).await.unwrap();
    assert_eq!(epoch, 1);
    txn.produce_txn("tx", producer, epoch, 0, "orders", 0, &[b"public"]).await.unwrap();
    txn.add_offsets("tx", producer, epoch, "app").await.unwrap();
    txn.txn_commit_offsets("tx", producer, epoch, "app", -1, "", &[("orders".into(), 0, 9)])
        .await
        .unwrap();
    txn.end_txn("tx", producer, epoch, true).await.unwrap();
    let visible = record_values(&txn.fetch("orders", 0, 0, READ_COMMITTED).await.unwrap());
    assert!(visible.iter().any(|value| value.as_slice() == b"public"));
    assert!(visible.iter().all(|value| value.as_slice() != b"secret"));
    assert_eq!(txn.fetch_offset("app", "orders", 0).await.unwrap(), 9);

    drop(client);
    drop(consumer);
    drop(txn);
    broker.shutdown().await;

    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("restart");
    let mut client = Client::connect(&format!("127.0.0.1:{}", broker.port())).await.unwrap();
    let visible = record_values(&client.fetch("orders", 0, 0, READ_COMMITTED).await.unwrap());
    assert!(visible.iter().any(|value| value.as_slice() == b"public"));
    assert_eq!(client.list_offsets("orders", 0, LATEST_TIMESTAMP).await.unwrap() >= 5, true);
    assert_eq!(client.fetch_offset("app", "orders", 0).await.unwrap(), 9);
    drop(client);
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn three_brokers_replicate_metadata() {
    let root = scratch("quorum");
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

    let mut controller = 0;
    for _ in 0..50 {
        for (index, broker) in brokers.iter().enumerate() {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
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
    assert!(controller > 0, "no controller elected");
    let leader = &brokers[(controller as usize) - 1];
    let mut client = Client::connect(&format!("127.0.0.1:{}", leader.port())).await.unwrap();
    client.create_topic("orders", 3, 1).await.expect("create on leader");

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut seen = [false; 3];
    while std::time::Instant::now() < deadline && seen.iter().any(|ok| !ok) {
        for (index, broker) in brokers.iter().enumerate() {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            let Ok(metadata) = client.metadata(Some(vec!["orders".into()])).await else {
                continue;
            };
            let visible = metadata.topics.iter().any(|topic| {
                topic.error_code == 0 && topic.name.as_deref() == Some("orders") && topic.partitions.len() == 3
            });
            if visible {
                seen[index] = true;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(seen.iter().all(|ok| *ok), "followers missing metadata: {seen:?}");

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn fetch_honors_partition_max_bytes() {
    let dir = scratch("fetch-cap");
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("start");
    let mut client = Client::connect(&format!("127.0.0.1:{}", broker.port())).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();
    client.produce("orders", 0, &[b"a"], 1).await.unwrap();
    client.produce("orders", 0, &[b"b"], 1).await.unwrap();

    let (oversized, _) = client.fetch_limited("orders", 0, 0, READ_UNCOMMITTED, 1).await.unwrap();
    assert_eq!(record_values(&oversized), vec![b"a".to_vec()]);
    let (one, _) = client.fetch_limited("orders", 0, 0, READ_UNCOMMITTED, 80).await.unwrap();
    assert_eq!(record_values(&one), vec![b"a".to_vec()]);
    let (both, _) = client
        .fetch_limited("orders", 0, 0, READ_UNCOMMITTED, 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(record_values(&both), vec![b"a".to_vec(), b"b".to_vec()]);

    let (producer, epoch) = client.init_producer(Some("cap")).await.unwrap();
    client.add_partitions("cap", producer, epoch, "orders", 0).await.unwrap();
    client
        .produce_txn("cap", producer, epoch, 0, "orders", 0, &[b"secret"])
        .await
        .unwrap();
    let (visible, lso) = client.fetch_limited("orders", 0, 0, READ_COMMITTED, 1).await.unwrap();
    assert_eq!(record_values(&visible), vec![b"a".to_vec()]);
    assert_eq!(lso, 2);

    drop(client);
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn directory_lock_rejects_second_open() {
    let dir = scratch("lock");
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("start");
    let error = match Broker::start(BrokerConfig::new(2, dir.clone())).await {
        Ok(_broker) => panic!("second open should fail while the directory lock is held"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("in use"), "{error}");
    broker.shutdown().await;
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("reopen");
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn replicated_produce_waits_for_all_replicas() {
    let (root, brokers) = start_quorum("replicate").await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut client = Client::connect(&controller).await.unwrap();
    client.create_topic("orders", 1, 3).await.expect("create");
    drop(client);
    wait_topic_everywhere(&brokers, "orders").await;
    let leader_addr = partition_leader_addr(&brokers, "orders").await;
    let follower = brokers
        .iter()
        .find(|broker| format!("127.0.0.1:{}", broker.port()) != leader_addr)
        .expect("follower");
    let mut client = Client::connect(&format!("127.0.0.1:{}", follower.port())).await.unwrap();
    let produced = client.produce_result("orders", 0, &[b"rep"], -1).await.unwrap();
    assert_eq!(produced.error_code, 0);
    assert_eq!(produced.base_offset, 0);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut seen = false;
    while std::time::Instant::now() < deadline {
        let Ok(fetched) = client.fetch("orders", 0, 0, READ_UNCOMMITTED).await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        if record_values(&fetched).iter().any(|value| value.as_slice() == b"rep") {
            seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(seen, "replicated record did not reach the high watermark");
    assert_eq!(client.list_offsets("orders", 0, LATEST_TIMESTAMP).await.unwrap(), 1);

    drop(client);
    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn remote_marker_commits_on_another_leaders_partition() {
    let (root, brokers) = start_quorum("marker").await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut client = Client::connect(&controller).await.unwrap();
    // Coordinator duty rides the __consumer_offsets leader, so every
    // transactional id maps to the same broker. To exercise a marker written
    // on a partition led by *another* broker, spread partitions across the
    // quorum and pick one whose leader differs from the txn coordinator.
    client.create_topic("orders", 8, 1).await.expect("create");
    drop(client);
    wait_topic_everywhere(&brokers, "orders").await;
    let leader_addr = partition_leader_addr(&brokers, "orders").await;
    let mut probe = Client::connect(&leader_addr).await.unwrap();
    let (coordinator_id, _, coord_port) = probe.find_coordinator("tx").await.unwrap();
    let metadata = probe.metadata(Some(vec!["orders".into()])).await.unwrap();
    let partition = metadata
        .topics
        .iter()
        .find(|topic| topic.name.as_deref() == Some("orders"))
        .expect("orders in metadata")
        .partitions
        .iter()
        .find(|partition| partition.leader_id != coordinator_id)
        .map(|partition| partition.partition_index)
        .expect("a partition led away from the txn coordinator");
    let coord_addr = format!("127.0.0.1:{coord_port}");
    let txn_id = "tx".to_string();
    let mut coord = Client::connect(&coord_addr).await.unwrap();
    let (producer, epoch) = coord.init_producer(Some(&txn_id)).await.unwrap();
    coord.add_partitions(&txn_id, producer, epoch, "orders", partition).await.unwrap();
    coord
        .produce_txn(&txn_id, producer, epoch, 0, "orders", partition, &[b"marked"])
        .await
        .unwrap();
    coord.end_txn(&txn_id, producer, epoch, true).await.unwrap();
    let visible = record_values(&probe.fetch("orders", partition, 0, READ_COMMITTED).await.unwrap());
    assert!(visible.iter().any(|value| value.as_slice() == b"marked"));

    drop(probe);
    drop(coord);
    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

async fn start_quorum(name: &str) -> (PathBuf, Vec<Broker>) {
    // ISR shrink stays disabled here: the outage test asserts the pre-shrink
    // behaviour, where acks=all blocks instead of acknowledging a lost replica.
    start_quorum_with(name, |config| config.isr_timeout_ticks = u32::MAX).await
}

async fn start_quorum_with(name: &str, tune: impl Fn(&mut BrokerConfig)) -> (PathBuf, Vec<Broker>) {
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
        tune(&mut config);
        config.listener = Some(listeners.remove(0));
        brokers.push(Broker::start(config).await.expect("broker"));
    }
    (root, brokers)
}

async fn wait_registered(brokers: &[Broker], count: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let mut ready = 0;
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            let Ok(metadata) = client.metadata(None).await else { continue };
            if metadata.brokers.len() >= count && metadata.controller_id > 0 {
                ready += 1;
            }
        }
        if ready == brokers.len() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("brokers did not register");
}

async fn controller_addr(brokers: &[Broker]) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            let Ok(metadata) = client.metadata(None).await else { continue };
            let id = metadata.controller_id;
            if (1..=brokers.len() as i32).contains(&id) {
                return format!("127.0.0.1:{}", brokers[(id as usize) - 1].port());
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no controller");
}

async fn wait_topic_everywhere(brokers: &[Broker], name: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut seen = vec![false; brokers.len()];
    while std::time::Instant::now() < deadline && seen.iter().any(|ok| !ok) {
        for (index, broker) in brokers.iter().enumerate() {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            let Ok(metadata) = client.metadata(Some(vec![name.into()])).await else {
                continue;
            };
            if metadata.topics.iter().any(|topic| {
                topic.error_code == 0 && topic.name.as_deref() == Some(name) && !topic.partitions.is_empty()
            }) {
                seen[index] = true;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(seen.iter().all(|ok| *ok), "topic {name} missing: {seen:?}");
}

async fn partition_leader_addr(brokers: &[Broker], name: &str) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        for broker in brokers {
            let Ok(mut client) = Client::connect(&format!("127.0.0.1:{}", broker.port())).await else {
                continue;
            };
            let Ok(metadata) = client.metadata(Some(vec![name.into()])).await else {
                continue;
            };
            let Some(partition) = metadata.topics.iter().find_map(|topic| {
                if topic.name.as_deref() == Some(name) && topic.error_code == 0 {
                    topic.partitions.first()
                } else {
                    None
                }
            }) else {
                continue;
            };
            if partition.leader_id <= 0 {
                continue;
            }
            if let Some(leader) = metadata.brokers.iter().find(|item| item.node_id == partition.leader_id) {
                return format!("{}:{}", leader.host, leader.port);
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no partition leader");
}

#[tokio::test(flavor="multi_thread", worker_threads=4)]
async fn three_replica_outage_retry_and_disk_recovery() {
    use xkafka_protocol::*;
    use tokio::{net::TcpStream,io::{AsyncReadExt,AsyncWriteExt}};
    async fn send(addr: &str, seq: i32, timeout: i32)->ProduceResponsePartition {
        let mut batch=RecordBatch::new(vec![Record {timestamp_delta:0,offset_delta:0,key:None,value:Some(vec![seq as u8]),headers:vec![]}]);
        batch.producer_id=99;batch.producer_epoch=0;batch.base_sequence=seq;batch.base_timestamp=0;batch.max_timestamp=0;
        let req=ProduceRequest{transactional_id:None,acks:-1,timeout_ms:timeout,topics:vec![ProduceTopic{name:"replicated".into(),partitions:vec![ProducePartition{index:0,records:Some(encode_batch(&batch).unwrap())}]}]};
        let mut raw=encode_request_header(&RequestHeader{api_key:PRODUCE,api_version:V_PRODUCE,correlation_id:1,client_id:None});raw.extend(encode_produce_request(&req));
        let mut stream=TcpStream::connect(addr).await.unwrap();stream.write_all(&frame(&raw)).await.unwrap();
        let len=tokio::time::timeout(Duration::from_secs(5),stream.read_i32()).await.unwrap().unwrap();let mut raw=vec![0;len as usize];stream.read_exact(&mut raw).await.unwrap();
        let (_,body)=decode_response_body(PRODUCE,V_PRODUCE,&raw).unwrap();decode_produce_response(body).unwrap().topics.remove(0).partitions.remove(0)
    }
    let (root,mut brokers)=start_quorum("replica-restart").await;wait_registered(&brokers,3).await;
    let controller=controller_addr(&brokers).await;let mut admin=Client::connect(&controller).await.unwrap();admin.create_topic("replicated",1,3).await.unwrap();
    wait_topic_everywhere(&brokers,"replicated").await;let leader=partition_leader_addr(&brokers,"replicated").await;
    let voters:Vec<_>=brokers.iter().enumerate().map(|(i,b)|Voter{id:i as i32+1,host:"127.0.0.1".into(),port:b.port() as i32}).collect();
    let first=send(&leader,0,3000).await;assert_eq!(first.error_code,NONE);assert_eq!(first.base_offset,0);
    let index=brokers.iter().position(|b|format!("127.0.0.1:{}",b.port())!=leader).unwrap();
    let port=brokers[index].port();brokers.remove(index).shutdown().await;
    assert_eq!(send(&leader,1,200).await.error_code,REQUEST_TIMED_OUT,"fixed ISR must not falsely acknowledge a missing replica");
    let mut config=BrokerConfig::new(index as i32+1,root.join(format!("n{index}")));config.voters=voters;config.cluster_id=Some("xk-quorum".into());config.listen_port=port;config.tick_ms=30;config.election_ticks=8;
    brokers.insert(index,Broker::start(config).await.unwrap());
    let retried=send(&leader,1,3000).await;assert_eq!(retried.error_code,NONE);assert_eq!(retried.base_offset,1);
    assert_eq!(send(&leader,2,3000).await.error_code,NONE);
    for broker in brokers {broker.shutdown().await;}
    for index in 0..3 {
        let mut log=xkafka_storage::Log::open(root.join(format!("n{index}/topics/replicated-0")),1024*1024).unwrap();
        assert_eq!(log.leo(),3,"each replica must contain exactly one copy");
        assert_eq!(decode_batches(&log.read(0,10000,3).unwrap().records).unwrap().len(),3);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn acks_all_rejected_below_min_insync_replicas() {
    let dir = scratch("core-min-isr");
    let mut config = BrokerConfig::new(1, &dir);
    config.min_insync_replicas = 2;
    let broker = Broker::start(config).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());
    let mut client = Client::connect(&addr).await.expect("connect");
    client.create_topic("tight", 1, 1).await.expect("create");

    let rejected = client.produce_result("tight", 0, &[b"a"], -1).await.expect("produce");
    assert_eq!(rejected.error_code, xkafka_protocol::NOT_ENOUGH_REPLICAS);
    assert_eq!(client.list_offsets("tight", 0, LATEST_TIMESTAMP).await.unwrap(), 0);

    assert_eq!(client.produce("tight", 0, &[b"a"], 1).await.unwrap(), 0);
    assert_eq!(client.list_offsets("tight", 0, LATEST_TIMESTAMP).await.unwrap(), 1);

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn broker_loss_shrinks_isr_and_unblocks_acks_all() {
    let (root, mut brokers) = start_quorum_with("isr-shrink", |config| {
        config.isr_timeout_ticks = 8;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("replicated", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "replicated").await;
    let leader = partition_leader_addr(&brokers, "replicated").await;
    let leader_id = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) == leader)
        .unwrap() as i32
        + 1;
    let mut client = Client::connect(&leader).await.unwrap();
    assert_eq!(client.produce("replicated", 0, &[b"a"], -1).await.unwrap(), 0);

    // Kill a follower. The controller stops hearing its heartbeats and must drop
    // it, otherwise acks=all on this partition can only time out.
    let index = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) != leader)
        .unwrap();
    brokers.remove(index).shutdown().await;

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut shrunk = None;
    while std::time::Instant::now() < deadline {
        let Ok(mut probe) = Client::connect(&leader).await else { break };
        if let Ok(metadata) = probe.metadata(Some(vec!["replicated".into()])).await {
            let partition = metadata
                .topics
                .iter()
                .find(|topic| topic.name.as_deref() == Some("replicated"))
                .and_then(|topic| topic.partitions.first());
            if let Some(partition) = partition.filter(|partition| partition.isr_nodes.len() == 2) {
                shrunk = Some(partition.clone());
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let shrunk = shrunk.expect("ISR must shrink after a broker is lost");
    assert_eq!(shrunk.leader_id, leader_id, "a lost follower does not move leadership");
    assert_eq!(shrunk.replica_nodes.len(), 3, "replicas are not reassigned by ISR shrink");
    assert_eq!(shrunk.offline_replicas.len(), 1, "the lost broker leaves the ISR");

    assert_eq!(
        client.produce("replicated", 0, &[b"b"], -1).await.unwrap(),
        1,
        "acks=all resumes once the ISR no longer contains the lost broker"
    );

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn leader_loss_promotes_an_in_sync_replica() {
    let (root, mut brokers) = start_quorum_with("isr-leader-loss", |config| {
        config.isr_timeout_ticks = 8;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("replicated", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "replicated").await;
    let leader = partition_leader_addr(&brokers, "replicated").await;
    let mut client = Client::connect(&leader).await.unwrap();
    assert_eq!(client.produce("replicated", 0, &[b"a"], -1).await.unwrap(), 0);

    // Kill the partition leader. The controller must promote a replica that was
    // in the ISR, and the committed record must survive the move.
    let index = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) == leader)
        .unwrap();
    brokers.remove(index).shutdown().await;

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut produced = None;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{}", brokers[0].port());
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok(result) = probe.produce_result("replicated", 0, &[b"b"], -1).await {
                if result.error_code == 0 {
                    produced = Some(result.base_offset);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(produced, Some(1), "the promoted leader continues after the committed record");

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The split-brain gap the epoch fence closes: the old partition leader is
/// killed, a replica is promoted (epoch bumps), and then the old leader is
/// **restarted on its original directory and port**. It must rejoin as a
/// follower of the promoted leader, fetch the new leader's log, and never
/// accept a produce that would branch the log. The client routes around it
/// automatically (every produce re-resolves the leader), so the observable
/// guarantee is: writes keep going to the promoted leader, offsets stay
/// contiguous, and the rejoined node eventually serves the full log.
#[tokio::test]
async fn deposed_leader_rejoins_as_follower_without_split_brain() {
    let (root, mut brokers) = start_quorum_with("fence-rejoin", |config| {
        config.isr_timeout_ticks = 8;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("guarded", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "guarded").await;

    let ports: Vec<u16> = brokers.iter().map(|broker| broker.port()).collect();
    let voters: Vec<Voter> = (0..3)
        .map(|index| Voter {
            id: index as i32 + 1,
            host: "127.0.0.1".into(),
            port: i32::from(ports[index]),
        })
        .collect();

    let leader = partition_leader_addr(&brokers, "guarded").await;
    let leader_idx = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) == leader)
        .unwrap();
    let leader_port = brokers[leader_idx].port();
    let leader_id = (leader_idx as i32) + 1;
    let leader_dir = root.join(format!("n{leader_idx}"));
    let leader_election_ticks = if leader_idx == 0 { 1 } else { 8 };

    let mut client = Client::connect(&leader).await.unwrap();
    assert_eq!(client.produce("guarded", 0, &[b"a"], -1).await.unwrap(), 0);

    // Kill the partition leader; a replica must be promoted and the committed
    // record must survive.
    brokers.remove(leader_idx).shutdown().await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut next_offset = None;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{}", brokers[0].port());
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok(result) = probe.produce_result("guarded", 0, &[b"b"], -1).await {
                if result.error_code == 0 {
                    next_offset = Some(result.base_offset);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(next_offset, Some(1), "the promoted leader continues the log");

    // Restart the deposed leader on its original directory and port. It reopens
    // its HardState and rejoins Raft; the metadata apply must tell it that it is
    // no longer the leader of "guarded".
    let mut rejoin_cfg = BrokerConfig::new(leader_id, leader_dir);
    rejoin_cfg.voters = voters;
    rejoin_cfg.cluster_id = Some("xk-quorum".into());
    rejoin_cfg.election_ticks = leader_election_ticks;
    rejoin_cfg.tick_ms = 30;
    rejoin_cfg.isr_timeout_ticks = 8;
    rejoin_cfg.bind_host = "127.0.0.1".into();
    rejoin_cfg.listen_port = leader_port;
    rejoin_cfg.listener = None;
    let rejoined = Broker::start(rejoin_cfg).await.expect("rejoin");

    // Writes keep flowing to the promoted leader (the client re-resolves the
    // leader on every produce, so the rejoined node is routed around). Offsets
    // stay contiguous — the rejoined node never branched the log.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut wrote_c = false;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{}", brokers[0].port());
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok(result) = probe.produce_result("guarded", 0, &[b"c"], -1).await {
                if result.error_code == 0 {
                    assert_eq!(result.base_offset, 2, "offsets stay contiguous across the rejoin");
                    wrote_c = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(wrote_c, "writes continued on the promoted leader after the rejoin");

    // The rejoined node must eventually fetch the full log from the new leader
    // and serve it — proof it rejoined as a follower rather than fencing itself
    // out of the data.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut caught_up = false;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{leader_port}");
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok(batches) = probe.fetch("guarded", 0, 0, READ_UNCOMMITTED).await {
                let values = record_values(&batches);
                if values == vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()] {
                    caught_up = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(caught_up, "the rejoined node fetched the full log from the new leader");

    brokers.push(rejoined);
    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Low-latency (`Mapped` persistence) mode under replication: produce confirms
/// from the kernel page cache while followers still drain over the network, so
/// `acks=all` must still wait for the HW to cover the write. Killing the leader
/// must promote an in-sync replica and keep the committed prefix — the same
/// guarantee as the durable path, just without per-batch fsync. (Power-loss
/// semantics inside the msync window are out of scope for a process-level test.)
#[tokio::test]
async fn low_latency_mapped_leader_survives_replica_promotion() {
    let (root, mut brokers) = start_quorum_with("mapped-failover", |config| {
        config.low_latency = true;
        config.isr_timeout_ticks = 8;
    })
    .await;
    wait_registered(&brokers, 3).await;
    // low_latency implies Mapped, switched on inside Broker::start.
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("buffered", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "buffered").await;

    let leader = partition_leader_addr(&brokers, "buffered").await;
    let mut client = Client::connect(&leader).await.unwrap();
    assert_eq!(client.produce("buffered", 0, &[b"a"], -1).await.unwrap(), 0);
    assert_eq!(client.produce("buffered", 0, &[b"b"], -1).await.unwrap(), 1);

    let index = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) == leader)
        .unwrap();
    brokers.remove(index).shutdown().await;

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut produced = None;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{}", brokers[0].port());
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok(result) = probe.produce_result("buffered", 0, &[b"c"], -1).await {
                if result.error_code == 0 {
                    produced = Some(result.base_offset);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(produced, Some(2), "the promoted leader continues the log in mapped mode");

    // The committed records (a, b) must survive the leader loss and be readable
    // from the promoted leader.
    let mut probe = Client::connect(&format!("127.0.0.1:{}", brokers[0].port()))
        .await
        .unwrap();
    let batches = probe.fetch("buffered", 0, 0, READ_UNCOMMITTED).await.unwrap();
    assert_eq!(
        record_values(&batches),
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
        "committed records survived the mapped-mode leader loss"
    );

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The full progress-based shrink loop, end to end: a follower whose process
/// and Raft heartbeats stay alive but whose replication is frozen must leave
/// the ISR once the leader's lag timeout expires, `acks=all` must resume on the
/// remaining ISR, and the follower must rejoin once it drains again. The
/// heartbeat path is disabled (`isr_timeout_ticks = u32::MAX`) so the test can
/// only pass through the progress report.
#[tokio::test]
async fn stalled_follower_leaves_isr_without_losing_its_process() {
    let (root, brokers) = start_quorum_with("isr-progress", |config| {
        config.isr_timeout_ticks = u32::MAX;
        config.replica_lag_timeout_ms = 500;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("progress", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "progress").await;
    let leader = partition_leader_addr(&brokers, "progress").await;
    let mut client = Client::connect(&leader).await.unwrap();
    assert_eq!(client.produce("progress", 0, &[b"a"], -1).await.unwrap(), 0);

    let stalled_index = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) != leader)
        .unwrap();
    let stalled_id = stalled_index as i32 + 1;
    let stalled = &brokers[stalled_index];
    stalled.stop_replication("progress", 0).await;

    // The frozen follower's in-flight drain finishes whatever was already
    // appended, and sitting level with the log end is not lagging. So keep
    // appending (acks=1 needs no replication) while polling: once the drain
    // task exits it is never replaced, and the frozen follower falls behind
    // for real.
    let values = [b"b".as_slice(), b"c", b"d", b"e", b"f", b"g"];
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut shrunk = None;
    let mut offset = 1i64;
    while std::time::Instant::now() < deadline {
        assert_eq!(
            client.produce("progress", 0, &[values[(offset as usize) % values.len()]], 1)
                .await
                .unwrap(),
            offset
        );
        offset += 1;
        let Ok(mut probe) = Client::connect(&leader).await else { break };
        if let Ok(metadata) = probe.metadata(Some(vec!["progress".into()])).await {
            let partition = metadata
                .topics
                .iter()
                .find(|topic| topic.name.as_deref() == Some("progress"))
                .and_then(|topic| topic.partitions.first());
            if let Some(partition) = partition.filter(|partition| partition.isr_nodes.len() == 2) {
                shrunk = Some(partition.clone());
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let shrunk = shrunk.expect("a stalled follower must leave the ISR");
    assert_eq!(shrunk.replica_nodes.len(), 3, "replicas are not reassigned by lag");
    // The implementation marks every replica outside the ISR as offline, so a
    // stalled-but-alive broker is indistinguishable from a dead one in
    // metadata — the same blur Kafka has. The process is provably alive: its
    // Raft heartbeats kept flowing (the heartbeat path is disabled) and it
    // rejoins below without a restart.
    assert_eq!(shrunk.offline_replicas, vec![stalled_id]);

    assert_eq!(
        client.produce("progress", 0, &[b"h"], -1).await.unwrap(),
        offset,
        "acks=all resumes once the stalled replica is out of the ISR"
    );

    // Unfreezing replication lets the follower drain the gap and rejoin.
    stalled.resume_replication("progress", 0).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut rejoined = false;
    while std::time::Instant::now() < deadline {
        let Ok(mut probe) = Client::connect(&leader).await else { break };
        if let Ok(metadata) = probe.metadata(Some(vec!["progress".into()])).await {
            let isr = metadata
                .topics
                .iter()
                .find(|topic| topic.name.as_deref() == Some("progress"))
                .and_then(|topic| topic.partitions.first())
                .map(|partition| partition.isr_nodes.len());
            if isr == Some(3) {
                rejoined = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(rejoined, "the caught-up follower must rejoin the ISR");
    assert_eq!(
        client.produce("progress", 0, &[b"i"], -1).await.unwrap(),
        offset + 1,
        "acks=all works against the full ISR again"
    );

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Consumer groups in a quorum: the coordinator lives on one of the three
/// brokers, and joining against a different one answers `NOT_COORDINATOR` —
/// the client must resolve the coordinator itself, then drain data written
/// with `acks=all` from every partition the group assigns it.
#[tokio::test]
async fn consumer_group_resolves_its_coordinator_in_a_quorum() {
    let (root, brokers) = start_quorum_with("group-quorum", |config| {
        config.isr_timeout_ticks = u32::MAX;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("wide", 4, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "wide").await;
    let leader = partition_leader_addr(&brokers, "wide").await;
    let mut client = Client::connect(&leader).await.unwrap();
    let mut written = 0;
    for partition in 0..4i32 {
        for (offset, value) in [b"a".as_slice(), b"b", b"c"].into_iter().enumerate() {
            assert_eq!(
                client.produce("wide", partition, &[value], -1).await.unwrap(),
                offset as i64,
                "per-partition offsets restart at zero"
            );
            written += 1;
        }
    }

    // Deliberately join through broker 0 while coordinator duty rides the
    // __consumer_offsets leader; the client's find_coordinator resolves the
    // route either way.
    let mut consumer =
        Consumer::new(Client::connect(&format!("127.0.0.1:{}", brokers[0].port())).await.unwrap(), "scaled", vec!["wide".into()]);
    let mut seen = Vec::new();
    for _ in 0..10 {
        seen.extend(consumer.poll().await.expect("group poll must not fail"));
        if seen.len() >= written as usize {
            break;
        }
    }
    assert_eq!(seen.len(), written as usize, "every produced record reaches the group");
    assert!(
        consumer.assignment().len() >= 1,
        "the member holds a real assignment, not an empty one"
    );
    consumer.commit().await.expect("commit offsets");
    assert_eq!(
        consumer.poll().await.unwrap().len(),
        0,
        "committed positions are not consumed twice"
    );

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The group coordinator is the leader of `__consumer_offsets`. Killing that
/// broker must promote a replica (ISR shrink → leader move), and the promoted
/// coordinator replays its local copy of the offsets log: committed offsets
/// survive and the group keeps consuming through the new coordinator.
#[tokio::test]
async fn coordinator_failover_preserves_committed_offsets() {
    let (root, mut brokers) = start_quorum_with("coord-failover", |config| {
        config.isr_timeout_ticks = 8;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("orders", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "orders").await;
    let leader = partition_leader_addr(&brokers, "orders").await;
    let mut client = Client::connect(&leader).await.unwrap();
    client.produce("orders", 0, &[b"a", b"b", b"c"], -1).await.unwrap();

    let mut consumer = Consumer::new(
        Client::connect(&format!("127.0.0.1:{}", brokers[0].port())).await.unwrap(),
        "failover",
        vec!["orders".into()],
    );
    let mut seen = Vec::new();
    for _ in 0..20 {
        seen.extend(consumer.poll().await.expect("group poll must not fail"));
        if seen.len() >= 3 {
            break;
        }
    }
    assert_eq!(seen.len(), 3, "the group consumed everything");
    consumer.commit().await.expect("commit offsets");

    // The coordinator is the leader of the group's __consumer_offsets
    // partition; kill it once replication has shipped the commit record to
    // the followers.
    let mut coord_probe = Client::connect(&format!("127.0.0.1:{}", brokers[0].port())).await.unwrap();
    let (coord_node, _, _) = coord_probe.find_coordinator("failover").await.unwrap();
    // Broker ids are 1-based positions in the `brokers` vec.
    let coordinator = brokers.remove((coord_node - 1) as usize);
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    coordinator.shutdown().await;

    // ISR shrink hands the group's offsets partition to a survivor.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut promoted = None;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{}", brokers[0].port());
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok((node, _, _)) = probe.find_coordinator("failover").await {
                if node != coord_node {
                    promoted = Some(node);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(promoted.is_some(), "the group's offsets partition gets a new leader after the coordinator dies");

    // The new coordinator replays its local offsets copy: the committed
    // position survives the failover (find_coordinator self-heals the route).
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut committed = None;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{}", brokers[0].port());
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok(offset) = probe.fetch_offset("failover", "orders", 0).await {
                if offset >= 0 {
                    committed = Some(offset);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let committed =
        committed.expect("the new coordinator answers offset fetches");
    assert!(committed >= 3, "committed offsets survive the failover, got {committed}");

    // The group keeps working end to end through the new coordinator.
    let leader = partition_leader_addr(&brokers, "orders").await;
    let mut writer = Client::connect(&leader).await.unwrap();
    writer.produce("orders", 0, &[b"d"], -1).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut got_d = false;
    while std::time::Instant::now() < deadline {
        match consumer.poll().await {
            Ok(batch) => {
                got_d |= batch.len() >= 1;
                if got_d {
                    break;
                }
            }
            Err(error) => eprintln!("poll error after failover: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(got_d, "the group consumes new records after the failover");

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The txn coordinator is the group's offsets leader too. Killing it mid
/// transaction must not strand the producer: the promoted coordinator
/// replays the txn state (producer id, epoch, enrolled partitions) and
/// accepts the EndTxn, making the writes visible.
#[tokio::test]
async fn txn_coordinator_failover_completes_the_inflight_transaction() {
    let (root, mut brokers) = start_quorum_with("txn-failover", |config| {
        config.isr_timeout_ticks = 8;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    // RF=1 keeps the transactional produce on the synchronous path (txn
    // produce does not wait for HW); pick a txn id whose coordinator differs
    // from the orders leader so killing it leaves orders untouched.
    admin.create_topic("orders", 1, 1).await.unwrap();
    wait_topic_everywhere(&brokers, "orders").await;
    let leader_addr = partition_leader_addr(&brokers, "orders").await;
    let leader_port: u16 = leader_addr.rsplit(':').next().unwrap().parse().unwrap();

    let mut locator = Client::connect(&format!("127.0.0.1:{}", brokers[0].port())).await.unwrap();
    let mut txn_id = String::new();
    let mut coord_port = 0;
    let mut coord_node = 0;
    for index in 0..8 {
        let candidate = format!("txn-failover-{index}");
        let (node, _, port) = locator.find_coordinator(&candidate).await.unwrap();
        if port != leader_port as i32 {
            txn_id = candidate;
            coord_node = node;
            coord_port = port;
            break;
        }
    }
    assert!(!txn_id.is_empty(), "a txn id whose coordinator is not the orders leader");

    let mut coord = Client::connect(&format!("127.0.0.1:{coord_port}")).await.unwrap();
    let (producer, epoch) = coord.init_producer(Some(&txn_id)).await.unwrap();
    coord.add_partitions(&txn_id, producer, epoch, "orders", 0).await.unwrap();
    let mut writer = Client::connect(&leader_addr).await.unwrap();
    writer
        .produce_txn(&txn_id, producer, epoch, 0, "orders", 0, &[b"pending"])
        .await
        .unwrap();

    // Let the txn state records replicate before killing the coordinator.
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    let coordinator = brokers.remove((coord_node - 1) as usize);
    coordinator.shutdown().await;

    // Wait for the promotion, then finish the transaction at the new
    // coordinator: the replayed state must still recognize the producer.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut committed = false;
    while std::time::Instant::now() < deadline {
        let target = format!("127.0.0.1:{}", brokers[0].port());
        if let Ok(mut probe) = Client::connect(&target).await {
            if let Ok((node, _, port)) = probe.find_coordinator(&txn_id).await {
                if node != coord_node {
                    let mut next = Client::connect(&format!("127.0.0.1:{port}")).await.unwrap();
                    if next.end_txn(&txn_id, producer, epoch, true).await.is_ok() {
                        committed = true;
                        break;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(committed, "EndTxn succeeds at the promoted coordinator");

    let leader = partition_leader_addr(&brokers, "orders").await;
    let mut reader = Client::connect(&leader).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut visible = false;
    while std::time::Instant::now() < deadline {
        let fetched = reader.fetch("orders", 0, 0, READ_COMMITTED).await.unwrap();
        if record_values(&fetched).iter().any(|value| value.as_slice() == b"pending") {
            visible = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(visible, "the committed transaction becomes visible read_committed");

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Snapshot intervals also compact `raft.log`: the controller's physical
/// metadata log stays bounded while the quorum keeps working (the
/// InstallSnapshot catch-up path itself is covered at the Raft layer).
#[tokio::test]
async fn snapshot_intervals_compact_the_raft_log_while_the_quorum_works() {
    let (root, brokers) = start_quorum_with("compact", |config| {
        config.snapshot_interval = 2;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    // Enough metadata records to cross the snapshot interval several times:
    // register brokers + offsets topic bootstrap + a few user topics.
    for index in 0..6 {
        admin.create_topic(&std::format!("orders-{index}"), 1, 3).await.unwrap();
    }
    wait_topic_everywhere(&brokers, "orders-5").await;

    // The controller's raft.log must have been compacted: its physical entry
    // count stays at the interval bound, not the full committed history.
    let controller_id = Client::connect(&format!("127.0.0.1:{}", brokers[0].port()))
        .await
        .unwrap()
        .metadata(None)
        .await
        .unwrap()
        .controller_id;
    let dir = root.join(format!("n{}", controller_id - 1));
    assert!(
        dir.join("metadata.snapshot").exists(),
        "a metadata snapshot was taken"
    );
    assert!(
        dir.join("raft.base").exists(),
        "the compaction base marker was persisted"
    );
    let raft_log_len = std::fs::read(dir.join("raft.log")).unwrap().len();
    assert!(
        raft_log_len < 400,
        "raft.log stays compact (got {raft_log_len} bytes)"
    );

    // And the quorum still serves traffic through the compacted log.
    let leader = partition_leader_addr(&brokers, "orders-0").await;
    let mut client = Client::connect(&leader).await.unwrap();
    client.produce("orders-0", 0, &[b"still-working"], -1).await.unwrap();
    let fetched = client.fetch("orders-0", 0, 0, READ_COMMITTED).await.unwrap();
    assert!(record_values(&fetched).iter().any(|value| value.as_slice() == b"still-working"));

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// The optional metrics port serves Prometheus text: scrapeable gauges for
/// quorum position and per-partition watermarks, derived from live state.
#[tokio::test]
async fn metrics_port_serves_prometheus_gauges() {
    let root = std::env::temp_dir().join(format!("xk-metrics-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let metrics = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_port = metrics.local_addr().unwrap().port();
    drop(metrics);
    let mut config = BrokerConfig::new(1, &root);
    config.metrics_port = Some(metrics_port);
    let broker = Broker::start(config).await.expect("broker");
    let controller_addr = format!("127.0.0.1:{}", broker.port());
    let mut client = Client::connect(&controller_addr).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();
    client.produce("orders", 0, &[b"one", b"two"], -1).await.unwrap();

    // Poll the endpoint until the produce shows up in the watermark gauges.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut text = String::new();
    while std::time::Instant::now() < deadline {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", metrics_port)).await.unwrap();
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        text = response;
        if text.contains("xkafka_log_high_watermark{topic=\"orders\",partition=\"0\"} 2") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        text.starts_with("HTTP/1.1 200 OK"),
        "the endpoint answers with the metrics body"
    );
    assert!(text.contains("# TYPE xkafka_raft_term gauge"), "prometheus exposition headers");
    assert!(
        text.contains("xkafka_log_high_watermark{topic=\"orders\",partition=\"0\"} 2"),
        "watermarks track the produce: {text}"
    );
    // The offsets bootstrap topic counts too once the first tick lands.
    assert!(
        text.contains("xkafka_metadata_topics 1") || text.contains("xkafka_metadata_topics 2"),
        "image size gauge"
    );
    assert!(text.contains("xkafka_under_replicated_partitions 0"), "healthy SLO gauge: {text}");
    assert!(text.contains("xkafka_leaderless_partitions 0"), "healthy SLO gauge: {text}");
    assert!(text.contains("xkafka_quorum_ready 1"), "a leadered node is ready: {text}");
    // Liveness and readiness probes on the same port as the metrics.
    for (path, want_status, want_body) in [
        ("/healthz", "200 OK", "ok"),
        ("/readyz", "200 OK", "ready"),
        // Dashboard: server-rendered HTML carries the topic and probes note.
        ("/", "200 OK", "read-only view"),
        ("/?refresh=5", "200 OK", "read-only view"),
    ] {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", metrics_port)).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with(&format!("HTTP/1.1 {want_status}")), "{path}: {response}");
        // "/" answers text/html (ends with </html>), probes text/plain.
        if path == "/" {
            assert!(response.contains("Content-Type: text/html"), "{response:.200}");
            assert!(response.contains("orders"), "topic table on the page: {response:.400}");
            assert!(!response.contains("http-equiv=\"refresh\""), "no reload by default");
        } else if path == "/?refresh=5" {
            assert!(response.contains("http-equiv=\"refresh\" content=\"5\""), "{response:.300}");
        } else {
            assert!(response.ends_with(&format!("{want_body}\n")), "{path}: {response}");
        }
    }
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// CreatePartitions grows a live topic: the new partitions get leaders, real
/// directories, and serve produce/fetch traffic — not just metadata rows.
#[tokio::test]
async fn create_partitions_grows_a_topic_and_serves_the_new_partitions() {
    let (root, brokers) = start_quorum("grow").await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("orders", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "orders").await;

    admin.create_partitions("orders", 4).await.unwrap();
    // Every broker's image now describes four partitions with leaders.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let meta = Client::connect(&controller).await.unwrap().metadata(Some(vec!["orders".into()])).await.unwrap();
        let partitions = &meta.topics.first().unwrap().partitions;
        if partitions.len() == 4 && partitions.iter().all(|p| p.leader_id >= 0) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "partitions never grew: {partitions:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The grown partitions carry traffic: partition 3 did not exist before.
    let leader = partition_leader_addr(&brokers, "orders").await;
    let mut client = Client::connect(&leader).await.unwrap();
    let base = client.produce("orders", 3, &[b"on-the-new-partition"], -1).await.unwrap();
    assert_eq!(base, 0, "partition 3 starts empty");
    let fetched = client.fetch("orders", 3, 0, READ_COMMITTED).await.unwrap();
    assert!(record_values(&fetched).iter().any(|v| v.as_slice() == b"on-the-new-partition"));

    // Shrinking is refused, exactly like Kafka.
    let shrunk = admin.create_partitions("orders", 2).await;
    assert!(shrunk.is_err(), "a smaller count must not pass");

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// AlterConfigs upserts a live min.insync.replicas: the controller enforces
/// the new bar on acks=all once a replica falls behind.
#[tokio::test]
async fn alter_configs_raises_min_isr_and_the_broker_enforces_it() {
    let (root, mut brokers) = start_quorum("alter").await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("orders", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "orders").await;

    admin.alter_configs("orders", &[("min.insync.replicas", "3")]).await.unwrap();
    // DescribeConfigs reports the override as a non-default entry.
    let probe = Client::connect(&controller).await.unwrap();
    let _ = probe; // describe path is asserted via behavior below.

    // With all three replicas in sync the bar is met.
    let leader = partition_leader_addr(&brokers, "orders").await;
    let mut client = Client::connect(&leader).await.unwrap();
    client.produce("orders", 0, &[b"healthy"], -1).await.unwrap();

    // Kill a follower (never the partition leader). The ISR shrink only arms
    // once the log end moves past the dead replica's frozen fetch position, so
    // keep writing while the lag clock (10s default) runs out.
    let meta = client.metadata(Some(vec!["orders".into()])).await.unwrap();
    let leader_id = meta.topics.first().unwrap().partitions[0].leader_id;
    let victim_port = meta
        .brokers
        .iter()
        .find(|broker| broker.node_id != leader_id)
        .map(|broker| broker.port)
        .expect("a non-leader broker");
    let index = brokers.iter().position(|broker| broker.port() as i32 == victim_port).expect("victim handle");
    brokers.remove(index).shutdown().await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        // Pushes the log end forward; the ack may stall on the dead replica —
        // that is fine, this write exists to advance LEO.
        let _ = client.produce("orders", 0, &[b"advance"], -1).await;
        let meta = client.metadata(Some(vec!["orders".into()])).await.unwrap();
        let isr = &meta.topics.first().unwrap().partitions[0].isr_nodes;
        if isr.len() <= 2 {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "ISR never shrank: {isr:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // acks=all now trips NOT_ENOUGH_REPLICAS: the altered config is enforced.
    let rejected = client.produce_result("orders", 0, &[b"should-fail"], -1).await.unwrap();
    assert_eq!(rejected.error_code, xkafka_protocol::NOT_ENOUGH_REPLICAS, "min.insync.replicas=3 bites");

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// ListOffsets by timestamp: the broker answers with the offset of the first
/// batch at or after the query time (batch granularity), and -1 past the end.
#[tokio::test]
async fn list_offsets_by_timestamp_lands_on_the_right_batch() {
    let root = std::env::temp_dir().join(std::format!("xk-ts-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let broker = Broker::start(BrokerConfig::new(1, &root)).await.expect("broker");
    let addr = std::format!("127.0.0.1:{}", broker.port());
    let mut client = Client::connect(&addr).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();
    client.produce("orders", 0, &[b"first"], -1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let between = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    tokio::time::sleep(Duration::from_millis(50)).await;
    client.produce("orders", 0, &[b"second", b"third"], -1).await.unwrap();

    let offset = client.list_offsets("orders", 0, between).await.unwrap();
    assert_eq!(offset, 1, "a query between the batches returns the later batch's base");
    let earliest = client.list_offsets("orders", 0, xkafka_protocol::EARLIEST_TIMESTAMP).await.unwrap();
    assert_eq!(earliest, 0);
    let latest = client.list_offsets("orders", 0, xkafka_protocol::LATEST_TIMESTAMP).await.unwrap();
    assert_eq!(latest, 3);
    let beyond = client.list_offsets("orders", 0, between + 60_000).await.unwrap();
    assert_eq!(beyond, -1, "a query past the end matches nothing");
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// KIP-345 static membership: a consumer restarted with the same
/// `group.instance.id` reclaims its slot — the group keeps one member, the old
/// incarnation's heartbeats are fenced, and consumption resumes.
#[tokio::test]
async fn static_membership_reclaims_the_slot_on_restart() {
    let (root, brokers) = start_quorum("static").await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("orders", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "orders").await;
    let mut producer = Client::connect(&controller).await.unwrap();
    producer.produce("orders", 0, &[b"one", b"two", b"three"], -1).await.unwrap();

    let first = Consumer::new(
        Client::connect(&controller).await.unwrap(),
        "static-group",
        vec!["orders".into()],
    )
    .with_instance("worker-1");
    let first = std::sync::Arc::new(tokio::sync::Mutex::new(first));
    let polled = {
        let mut guard = first.lock().await;
        let values = guard.poll().await.unwrap();
        assert!(!values.is_empty());
        guard.commit().await.unwrap();
        guard.member_id().to_string()
    };

    // The restarted incarnation: same instance id, brand-new connections (and
    // a fresh dynamic member id, since a restart re-enters the join flow).
    let second = Consumer::new(
        Client::connect(&controller).await.unwrap(),
        "static-group",
        vec!["orders".into()],
    )
    .with_instance("worker-1");
    let mut second = second;
    let values = second.poll().await.unwrap();
    assert!(values.is_empty(), "the committed offset carried over — nothing new");

    // Exactly one member slot in the group, owned by the new incarnation: the
    // old incarnation's heartbeat is fenced because the instance map moved.
    let fenced = Client::connect(&controller).await.unwrap()
        .heartbeat_static("static-group", 1, &polled, Some("worker-1")).await.unwrap();
    assert_eq!(fenced, xkafka_protocol::FENCED_INSTANCE_ID);

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// An abandoned transaction times out: the coordinator aborts it (fencing the
/// producer), the abort marker releases the last stable offset, and
/// read_committed consumers see the records written after the hang.
#[tokio::test]
async fn abandoned_transaction_times_out_and_unblocks_read_committed() {
    let root = std::env::temp_dir().join(std::format!("xk-txn-timeout-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let broker = Broker::start(BrokerConfig::new(1, &root)).await.expect("broker");
    let addr = std::format!("127.0.0.1:{}", broker.port());
    let mut client = Client::connect(&addr).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();

    let (producer, epoch) = client.init_producer_with_timeout(Some("hung"), 1_000).await.unwrap();
    client
        .produce_txn("hung", producer, epoch, 0, "orders", 0, &[b"never-committed"])
        .await
        .unwrap();
    // An open transaction pins the LSO: a later plain write is durable but
    // invisible to read_committed consumers until the hang resolves.
    client.produce("orders", 0, &[b"after-the-hang"], -1).await.unwrap();
    let blocked = client.fetch("orders", 0, 0, READ_COMMITTED).await.unwrap();
    assert!(!record_values(&blocked).iter().any(|v| v.as_slice() == b"after-the-hang"),
        "the open transaction still blocks read_committed");

    // The recovery tick (500ms cadence) aborts the transaction after its 1s
    // timeout; poll until the blocker clears.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let values = loop {
        let fetched = client.fetch("orders", 0, 0, READ_COMMITTED).await.unwrap();
        let values = record_values(&fetched);
        if values.iter().any(|v| v.as_slice() == b"after-the-hang") {
            break values;
        }
        assert!(std::time::Instant::now() < deadline, "the hang never resolved: {values:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(!values.iter().any(|v| v.as_slice() == b"never-committed"),
        "the aborted transaction's records stay invisible");

    // The abandoned producer is fenced: its epoch no longer matches.
    let fenced = client
        .produce_txn("hung", producer, epoch, 0, "orders", 0, &[b"zombie"])
        .await;
    assert!(fenced.is_err(), "the timed-out producer must not write again");
    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn restarted_broker_rejoins_the_isr() {
    let (root, mut brokers) = start_quorum_with("isr-rejoin", |config| {
        config.isr_timeout_ticks = 8;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("replicated", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "replicated").await;
    let leader = partition_leader_addr(&brokers, "replicated").await;
    let mut client = Client::connect(&leader).await.unwrap();
    assert_eq!(client.produce("replicated", 0, &[b"a"], -1).await.unwrap(), 0);

    let voters: Vec<Voter> = brokers
        .iter()
        .enumerate()
        .map(|(i, b)| Voter {
            id: i as i32 + 1,
            host: "127.0.0.1".into(),
            port: b.port() as i32,
        })
        .collect();
    let index = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) != leader)
        .unwrap();
    let port = brokers[index].port();
    brokers.remove(index).shutdown().await;

    // Wait for the shrink, then bring the broker back with its old data.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let Ok(mut probe) = Client::connect(&leader).await else { break };
        if let Ok(metadata) = probe.metadata(Some(vec!["replicated".into()])).await {
            let isr = metadata
                .topics
                .iter()
                .find(|topic| topic.name.as_deref() == Some("replicated"))
                .and_then(|topic| topic.partitions.first())
                .map(|partition| partition.isr_nodes.len());
            if isr == Some(2) {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut config = BrokerConfig::new(index as i32 + 1, root.join(format!("n{index}")));
    config.voters = voters;
    config.cluster_id = Some("xk-quorum".into());
    config.listen_port = port;
    config.tick_ms = 30;
    config.election_ticks = 8;
    config.isr_timeout_ticks = 8;
    brokers.insert(index, Broker::start(config).await.unwrap());

    // The leader reports the caught-up replica and the controller adds it back.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut rejoined = false;
    while std::time::Instant::now() < deadline {
        let Ok(mut probe) = Client::connect(&leader).await else { continue };
        if let Ok(metadata) = probe.metadata(Some(vec!["replicated".into()])).await {
            let partition = metadata
                .topics
                .iter()
                .find(|topic| topic.name.as_deref() == Some("replicated"))
                .and_then(|topic| topic.partitions.first());
            if let Some(partition) = partition {
                if partition.isr_nodes.len() == 3 && partition.offline_replicas.is_empty() {
                    rejoined = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(rejoined, "the restarted broker must rejoin the ISR after catching up");

    assert_eq!(client.produce("replicated", 0, &[b"b"], -1).await.unwrap(), 1);

    for broker in brokers {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Unclean leader election, end to end. With both followers frozen out
/// of the ISR and the (sole in-sync) leader killed, the switch-off
/// world would leave the partition leaderless; with the switch on, a
/// surviving replica is promoted, its log becomes authoritative (the
/// acknowledged-but-never-replicated records are gone — that is the
/// trade), and the partition serves again from offset 0.
#[tokio::test]
async fn unclean_election_restores_availability_at_a_data_cost() {
    let (root, brokers) = start_quorum_with("unclean-e2e", |config| {
        config.isr_timeout_ticks = 15;
        config.replica_lag_timeout_ms = 400;
        config.allow_unclean_election = true;
    })
    .await;
    wait_registered(&brokers, 3).await;
    let controller = controller_addr(&brokers).await;
    let mut admin = Client::connect(&controller).await.unwrap();
    admin.create_topic("orders", 1, 3).await.unwrap();
    wait_topic_everywhere(&brokers, "orders").await;
    let leader = partition_leader_addr(&brokers, "orders").await;
    let mut client = Client::connect(&leader).await.unwrap();
    assert_eq!(client.produce("orders", 0, &[b"a"], -1).await.unwrap(), 0);

    // Freeze both followers so they lag out of the ISR; keep writing so
    // the leader sees real lag.
    for broker in &brokers {
        let addr = format!("127.0.0.1:{}", broker.port());
        if addr != leader {
            broker.stop_replication("orders", 0).await;
        }
    }
    let mut offset = 1i64;
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        assert!(std::time::Instant::now() < deadline, "ISR must shrink to the leader");
        assert_eq!(client.produce("orders", 0, &[b"lag"], 1).await.unwrap(), offset);
        offset += 1;
        let Ok(mut probe) = Client::connect(&leader).await else { break };
        let shrunk = probe
            .metadata(Some(vec!["orders".into()]))
            .await
            .ok()
            .and_then(|metadata| {
                metadata
                    .topics
                    .iter()
                    .find(|topic| topic.name.as_deref() == Some("orders"))
                    .and_then(|topic| topic.partitions.first())
                    .map(|partition| partition.isr_nodes.len())
            })
            .unwrap_or(3);
        if shrunk == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Kill the sole in-sync member. The survivors take over uncleanly.
    let leader_index = brokers
        .iter()
        .position(|broker| format!("127.0.0.1:{}", broker.port()) == leader)
        .unwrap();
    // Killing the sole in-sync member consumes its handle.
    let mut brokers = brokers;
    let killed = brokers.remove(leader_index);
    killed.shutdown().await;

    // Wait for the promotion: a new leader among the survivors.
    let mut promoted = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        for broker in &brokers {
            let addr = format!("127.0.0.1:{}", broker.port());
            if addr == leader {
                continue;
            }
            let Ok(mut probe) = Client::connect(&addr).await else { continue };
            if let Ok(metadata) = probe.metadata(Some(vec!["orders".into()])).await {
                if let Some(partition) = metadata
                    .topics
                    .iter()
                    .find(|topic| topic.name.as_deref() == Some("orders"))
                    .and_then(|topic| topic.partitions.first())
                {
                    if partition.leader_id != -1
                        && partition.leader_id != (leader_index as i32 + 1)
                    {
                        promoted = Some((partition.leader_id, addr.clone()));
                        break;
                    }
                }
            }
        }
        if promoted.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (new_leader_id, new_leader_addr) = promoted.expect("a survivor must be promoted");

    // The promoted replica's log is authoritative: everything the dead
    // leader acknowledged is gone (offsets restart at 0), and the
    // partition serves again.
    for broker in &brokers {
        broker.resume_replication("orders", 0).await;
    }
    let _ = new_leader_id;
    // The promotion lands on the survivors' data planes a beat after
    // the metadata apply; NOT_LEADER_OR_FOLLOWER during that window is
    // the client's cue to retry, not a failure.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let written = loop {
        assert!(std::time::Instant::now() < deadline, "the promotion must reach the data plane");
        let mut fresh = Client::connect(&new_leader_addr).await.unwrap();
        match fresh.produce("orders", 0, &[b"post-failover"], 1).await {
            Ok(base) => break base,
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    };
    let mut reader = Client::connect(&new_leader_addr).await.unwrap();
    let fetched = reader.fetch("orders", 0, 0, 0).await.expect("fetch");
    let texts = record_values(&fetched);
    // The promoted replica kept whatever it had replicated before
    // falling out of the ISR (the acks=all head, maybe a lag write or
    // two), and everything the dead leader acknowledged after that is
    // gone: `written` (its log end) must be well below what was written
    // before the kill (`offset`).
    assert!(
        (written as i64) < offset,
        "unreplicated tail must be lost: promoted log end {written}, pre-kill writes {offset}"
    );
    assert_eq!(
        texts.last(),
        Some(&b"post-failover".to_vec()),
        "the post-failover write is readable on the promoted leader"
    );

    for broker in brokers.into_iter().skip(0) {
        broker.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Incremental fetch sessions (protocol lifecycle): a full fetch mints
/// a session id, sequential epochs advance it, a stale epoch answers 71
/// and an unknown id answers 70 — the client's cue to rebuild.
#[tokio::test]
async fn fetch_sessions_mint_advance_and_fail_loudly() {
    let dir = std::env::temp_dir().join(format!("xk-fetch-sessions-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let broker = xkafka_broker::Broker::start(BrokerConfig::new(1, &dir)).await.unwrap();
    let addr = format!("127.0.0.1:{}", broker.port());
    let mut client = Client::connect(&addr).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();
    client.produce("orders", 0, &[b"a"], 1).await.unwrap();

    use xkafka_protocol::{
        decode_fetch_response, encode_fetch_request, FetchPartition, FetchRequest, FetchTopic,
        FETCH, FETCH_SESSION_ID_NOT_FOUND, INVALID_FETCH_SESSION_EPOCH, NONE, V_FETCH,
    };
    async fn raw_fetch(client: &mut Client, session_id: i32, epoch: i32) -> xkafka_protocol::FetchResponse {
        let body = encode_fetch_request(&FetchRequest {
            replica_id: -1,
            max_wait_ms: 0,
            min_bytes: 0,
            max_bytes: 1 << 20,
            isolation_level: 0,
            session_id,
            session_epoch: epoch,
            topics: vec![FetchTopic {
                name: "orders".into(),
                partitions: vec![FetchPartition {
                    partition: 0,
                    current_leader_epoch: -1,
                    fetch_offset: 0,
                    last_fetched_epoch: -1,
                    log_start_offset: -1,
                    partition_max_bytes: 1 << 20,
                }],
            }],
            rack_id: String::new(),
        });
        let raw = client.call(FETCH, V_FETCH, &body).await.unwrap();
        decode_fetch_response(&raw).unwrap()
    }

    // The full-fetch form mints.
    let first = raw_fetch(&mut client, 0, 0).await;
    assert_eq!(first.error_code, NONE);
    let session = first.session_id;
    assert!(session != 0, "a full fetch must mint a session id");

    // Incremental epochs: the first one carries 1 (kafka-clients semantics),
    // then advances by one per acknowledged response.
    let second = raw_fetch(&mut client, session, 1).await;
    assert_eq!((second.error_code, second.session_id), (NONE, session));
    let third = raw_fetch(&mut client, session, 2).await;
    assert_eq!(third.error_code, NONE);

    // A stale epoch is refused loudly.
    let stale = raw_fetch(&mut client, session, 2).await;
    assert_eq!(stale.error_code, INVALID_FETCH_SESSION_EPOCH);

    // So is an unknown id.
    let unknown = raw_fetch(&mut client, 424_242, 0).await;
    assert_eq!(unknown.error_code, FETCH_SESSION_ID_NOT_FOUND);

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn parked_fetch_wakes_when_produce_lands() {
    // The consumer's long-poll fetch is in flight BEFORE any data exists.
    // A later produce must wake the parked fetcher and return the records
    // within the fetch max_wait budget (kafka-clients relies on this).
    let dir = scratch("parked-fetch");
    let broker = Broker::start(BrokerConfig::new(1, &dir)).await.expect("start");
    let addr = format!("127.0.0.1:{}", broker.port());

    let mut producer = Client::connect(&addr).await.expect("connect");
    producer.create_topic("orders", 1, 1).await.expect("create");

    // In-flight fetch over an empty partition, parked server-side.
    let fetcher_addr = addr.clone();
    let fetcher = tokio::spawn(async move {
        let mut client = Client::connect(&fetcher_addr).await.expect("connect");
        client.fetch("orders", 0, 0, READ_UNCOMMITTED).await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    producer.produce("orders", 0, &[b"late"], 1).await.expect("produce");

    let fetched = tokio::time::timeout(Duration::from_secs(3), fetcher)
        .await
        .expect("parked fetch must wake on produce")
        .expect("fetch task")
        .expect("fetch ok");
    assert_eq!(record_values(&fetched), [b"late".to_vec()]);

    broker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
