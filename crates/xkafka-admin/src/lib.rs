//! xkafka-admin — the operator's Swiss knife: the kafka-topics.sh /
//! kafka-cluster.sh shaped surface for a cluster that speaks the
//! protocol but has no shell-tool ecosystem of its own.
//!
//! Subcommands are thin: parse argv, make one protocol round (via
//! xkafka-client), render. All rendering goes through `render_*`
//! functions that return `String` so tests cover the formatting
//! without a TTY.

use xkafka_client::{record_values, Client};
use xkafka_protocol::{ListGroup, MetadataResponse, EARLIEST_TIMESTAMP, LATEST_TIMESTAMP};


pub type AdminResult = Result<String, String>;

pub async fn run(addr: &str, command: &str, rest: &[String]) -> AdminResult {
    let mut client = Client::connect(addr).await.map_err(|e| e.to_string())?;
    match command {
        "cluster" => {
            let (controller, brokers) = client.describe_cluster().await.map_err(|e| e.to_string())?;
            Ok(render_cluster(controller, &brokers))
        }
        "topics" => {
            let response = client.metadata(None).await.map_err(|e| e.to_string())?;
            Ok(render_topics(&response))
        }
        "topic-create" => {
            let (name, partitions, rf) = match (rest.first(), rest.get(1), rest.get(2)) {
                (Some(n), Some(p), Some(r)) => (
                    n.clone(),
                    p.parse::<i32>().map_err(|_| "partitions must be a number")?,
                    r.parse::<i16>().map_err(|_| "replication factor must be a number")?,
                ),
                _ => return Err("topic-create NAME PARTITIONS REPLICATION".into()),
            };
            client
                .create_topic(&name, partitions, rf)
                .await
                .map_err(|e| e.to_string())?;
            Ok(format!("created {name} ({partitions} partitions, rf {rf})\n"))
        }
        "offsets" => {
            let name = rest.first().ok_or("offsets TOPIC")?;
            let meta = client.metadata(Some(vec![name.clone()])).await.map_err(|e| e.to_string())?;
            let mut lines = Vec::new();
            for topic in &meta.topics {
                for partition in &topic.partitions {
                    let earliest = client
                        .list_offsets(topic.name.as_deref().unwrap_or("?"), partition.partition_index, EARLIEST_TIMESTAMP as i64)
                        .await
                        .map_err(|e| e.to_string())?;
                    let latest = client
                        .list_offsets(topic.name.as_deref().unwrap_or("?"), partition.partition_index, LATEST_TIMESTAMP as i64)
                        .await
                        .map_err(|e| e.to_string())?;
                    lines.push(format!(
                        "{}:{} earliest={} latest={} ({})",
                        topic.name.as_deref().unwrap_or("?"),
                        partition.partition_index,
                        earliest,
                        latest,
                        if partition.isr_nodes.len() < partition.replica_nodes.len() {
                            "UNDER-REPLICATED"
                        } else {
                            "in-sync"
                        },
                    ));
                }
            }
            Ok(lines.join("\n") + "\n")
        }
        "groups" => {
            let groups = client.list_groups().await.map_err(|e| e.to_string())?;
            Ok(render_groups(&groups))
        }
        "produce" => {
            let (name, partition, values) = parse_topic_partition_values(rest, 0)?;
            let refs: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
            let base = client
                .produce(&name, partition, &refs, 1)
                .await
                .map_err(|e| e.to_string())?;
            Ok(format!("{name}:{partition} wrote {} record(s) at offset {base}\n", values.len()))
        }
        "tail" => {
            let (name, partition, values) = parse_topic_partition_values(rest, 1)?;
            let max = values.first().and_then(|v| std::str::from_utf8(v).ok()).and_then(|t| t.parse::<i64>().ok()).unwrap_or(10);
            let latest = client
                .list_offsets(&name, partition, LATEST_TIMESTAMP)
                .await
                .map_err(|e| e.to_string())?;
            let from = (latest - max).max(0);
            let batches = client
                .fetch(&name, partition, from, 0)
                .await
                .map_err(|e| e.to_string())?;
            let values = record_values(&batches);
            let mut lines = Vec::new();
            for (i, value) in values.iter().enumerate() {
                lines.push(format!(
                    "{name}:{partition}:{} {}",
                    from + i as i64,
                    String::from_utf8_lossy(value)
                ));
            }
            if lines.is_empty() {
                return Ok(format!("{name}:{partition} empty from offset {from}\n"));
            }
            Ok(lines.join("\n") + "\n")
        }
        other => Err(format!("unknown command {other:?}")),
    }
}

fn parse_topic_partition_values(
    rest: &[String],
    default_max: i64,
) -> Result<(String, i32, Vec<Vec<u8>>), String> {
    let _ = default_max;
    let name = rest.first().ok_or("expected TOPIC PARTITION VALUE...")?.clone();
    let partition = rest
        .get(1)
        .and_then(|p| p.parse::<i32>().ok())
        .ok_or("partition must be a number")?;
    let values = rest.iter().skip(2).map(|v| v.as_bytes().to_vec()).collect();
    Ok((name, partition, values))
}

/// Cluster overview: who is registered, who holds the controller seat.
/// The client hands back `(controller_id, [(broker_id, host, port)])`.
pub fn render_cluster(controller: i32, brokers: &[(i32, String, i32)]) -> String {
    let mut out = String::new();
    out.push_str(&format!("controller {controller}\n"));
    let mut sorted: Vec<_> = brokers.iter().collect();
    sorted.sort_by_key(|(id, _, _)| *id);
    for (id, host, port) in sorted {
        out.push_str(&format!("broker {id} {host}:{port}\n"));
    }
    out
}

/// Topic table with the health signal an operator scans for: any
/// partition whose ISR dropped below its replica set.
pub fn render_topics(response: &MetadataResponse) -> String {
    let mut out = String::new();
    let mut topics: Vec<_> = response.topics.iter().collect();
    topics.sort_by(|a, b| a.name.cmp(&b.name));
    for topic in topics {
        let under = topic
            .partitions
            .iter()
            .filter(|p| p.isr_nodes.len() < p.replica_nodes.len())
            .count();
        let health = if under == 0 { "ok".to_string() } else { format!("UNDER-REPLICATED({under})") };
        let leaders: Vec<_> = topic
            .partitions
            .iter()
            .map(|p| if p.leader_id < 0 { "-".to_string() } else { p.leader_id.to_string() })
            .collect::<Vec<_>>();
        out.push_str(&format!(
            "{:<24} partitions={:<3} leaders=[{}] {health}\n",
            topic.name.as_deref().unwrap_or("?"),
            topic.partitions.len(),
            leaders.join(","),
        ));
    }
    out
}

/// Group roster. Groups surface only when they have committed offsets,
/// same as the wire behavior — an empty list is a healthy list.
pub fn render_groups(groups: &[ListGroup]) -> String {
    let mut out = String::new();
    let mut sorted: Vec<_> = groups.iter().collect();
    sorted.sort_by(|a, b| a.group_id.cmp(&b.group_id));
    let empty = sorted.is_empty();
    for group in sorted {
        out.push_str(&format!("{:<32} {}\n", group.group_id, group.protocol_type));
    }
    if empty {
        out.push_str("(no groups)\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_renders_sorted_brokers_and_controller() {
        let brokers = vec![(3, "c".to_string(), 9094), (1, "a".to_string(), 9092)];
        let text = render_cluster(2, &brokers);
        assert!(text.contains("controller 2"), "{text}");
        assert!(text.contains("broker 1 a:9092\nbroker 3 c:9094\n"), "sorted by id: {text}");
    }

    #[test]
    fn topics_flag_under_replication_and_leaderless_partitions() {
        let response = MetadataResponse {
            throttle_ms: 0,
            cluster_id: None,
            controller_id: -1,
            brokers: vec![],
            topics: vec![xkafka_protocol::MetadataTopic {
                name: Some("orders".into()),
                error_code: 0,
                topic_id: uuid::Uuid::from_u128(1),
                is_internal: false,
                topic_authorized_operations: 0,
                partitions: vec![
                    xkafka_protocol::MetadataPartition {
                        error_code: 0, partition_index: 0, leader_id: 1, leader_epoch: 0,
                        replica_nodes: vec![1, 2, 3], isr_nodes: vec![1, 2, 3], offline_replicas: vec![],
                    },
                    xkafka_protocol::MetadataPartition {
                        error_code: 0, partition_index: 1, leader_id: -1, leader_epoch: 0,
                        replica_nodes: vec![1, 2, 3], isr_nodes: vec![1], offline_replicas: vec![],
                    },
                ],
            }],
        };
        let text = render_topics(&response);
        assert!(text.contains("orders"), "{text}");
        assert!(text.contains("leaders=[1,-]"), "leaderless partition shows '-': {text}");
        assert!(text.contains("UNDER-REPLICATED(1)"), "{text}");
    }

    #[test]
    fn groups_render_sorted_or_a_healthy_empty_marker() {
        assert!(render_groups(&[]).contains("(no groups)"));
        let full = vec![
            ListGroup { group_id: "beta".into(), protocol_type: "consumer".into() },
            ListGroup { group_id: "alpha".into(), protocol_type: "consumer".into() },
        ];
        let text = render_groups(&full);
        let alpha = text.find("alpha").expect("alpha present");
        let beta = text.find("beta").expect("beta present");
        assert!(alpha < beta, "sorted by group id: {text}");
    }
}
