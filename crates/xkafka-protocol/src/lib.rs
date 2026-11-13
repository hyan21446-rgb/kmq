//! Kafka wire protocol used by xkafka.
//!
//! Request and response bodies follow the Apache Kafka schema for one pinned
//! version of each core API. Record batches are magic v2.

#![forbid(unsafe_code)]

mod api;
pub mod codec;
mod consumer;
pub mod gzip;
mod messages;
mod record;

pub use api::*;
pub use codec::{frame, Decoder, ProtocolError, Result};
pub use consumer::*;
pub use messages::*;
pub use record::*;

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn roundtrip_frame(api_key: i16, version: i16, body: &[u8]) -> Vec<u8> {
        let header = RequestHeader {
            api_key,
            api_version: version,
            correlation_id: 7,
            client_id: Some("xkafka".into()),
        };
        let mut payload = encode_request_header(&header);
        payload.extend_from_slice(body);
        let framed = frame(&payload);
        let size = i32::from_be_bytes(framed[0..4].try_into().unwrap()) as usize;
        assert_eq!(size, framed.len() - 4);
        let (decoded, n) = decode_request_header(&framed[4..]).unwrap();
        assert_eq!(decoded, header);
        framed[4 + n..].to_vec()
    }

    #[test]
    fn describe_cluster_roundtrip() {
        let req = DescribeClusterRequest { include_cluster_authorized_operations: false, endpoint_type: 2 };
        let body = roundtrip_frame(DESCRIBE_CLUSTER, 0, &encode_describe_cluster_request(0, &req).unwrap());
        assert_eq!(decode_describe_cluster_request(0, &body).unwrap(), req);
        let resp = DescribeClusterResponse {
            throttle_ms: 0,
            error_code: NONE,
            error_message: None,
            endpoint_type: 1,
            cluster_id: "demo".into(),
            controller_id: 2,
            brokers: vec![DescribeClusterBroker { broker_id: 2, host: "127.0.0.1".into(), port: 9092, rack: None }],
            cluster_authorized_operations: 0,
        };
        let encoded = encode_describe_cluster_response(0, &resp).unwrap();
        let back = decode_describe_cluster_response(0, &encoded).unwrap();
        // v0 carries no endpoint_type byte (official schema), so it comes
        // back as the broker-endpoint default; everything else survives.
        assert_eq!(back.controller_id, resp.controller_id);
        assert_eq!(back.brokers, resp.brokers);
        assert_eq!(back.cluster_id, resp.cluster_id);
        assert_eq!(back.endpoint_type, 2);
        assert!(broker_api_versions().api_keys.iter().any(|(key, _, _)| *key == DESCRIBE_CLUSTER));
    }

    #[test]
    fn delete_records_roundtrip() {
        let req = DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "orders".into(),
                partitions: vec![DeleteRecordsPartition { partition: 0, offset: 42 }],
            }],
            timeout_ms: 1000,
        };
        let body = roundtrip_frame(DELETE_RECORDS, 0, &encode_delete_records_request(0, &req).unwrap());
        assert_eq!(decode_delete_records_request(0, &body).unwrap(), req);
        let resp = DeleteRecordsResponse {
            throttle_ms: 0,
            topics: vec![DeleteRecordsResponseTopic {
                name: "orders".into(),
                partitions: vec![DeleteRecordsResponsePartition {
                    partition: 0,
                    low_watermark: 42,
                    error_code: NONE,
                }],
            }],
        };
        let encoded = encode_delete_records_response(0, &resp).unwrap();
        assert_eq!(decode_delete_records_response(0, &encoded).unwrap(), resp);
        assert!(broker_api_versions().api_keys.iter().any(|(key, _, _)| *key == DELETE_RECORDS));
    }

    #[test]
    fn sasl_handshake_roundtrip() {
        let req = SaslHandshakeRequest { mechanism: "PLAIN".into() };
        let body = roundtrip_frame(SASL_HANDSHAKE, 1, &encode_sasl_handshake_request(1, &req).unwrap());
        assert_eq!(decode_sasl_handshake_request(1, &body).unwrap(), req);
        let resp = SaslHandshakeResponse { error_code: NONE, mechanisms: vec!["PLAIN".into()] };
        let encoded = encode_sasl_handshake_response(1, &resp).unwrap();
        assert_eq!(decode_sasl_handshake_response(1, &encoded).unwrap(), resp);
        // The API is advertised so real clients can negotiate to it.
        assert!(broker_api_versions().api_keys.iter().any(|(key, _, _)| *key == SASL_HANDSHAKE));
    }

    #[test]
    fn sasl_authenticate_roundtrip() {
        let req = SaslAuthenticateRequest { auth_bytes: b"\0alice\0secret\0".to_vec() };
        let body = roundtrip_frame(SASL_AUTHENTICATE, 1, &encode_sasl_authenticate_request(1, &req).unwrap());
        assert_eq!(decode_sasl_authenticate_request(1, &body).unwrap(), req);
        let resp = SaslAuthenticateResponse {
            error_code: SASL_AUTHENTICATION_FAILED,
            error_message: Some("bad credentials".into()),
            // The server->client SASL payload (SCRAM server-first /
            // server-final). Empty for PLAIN, but the field is on the wire.
            auth_bytes: b"r=abc123,s=AQID,i=4096".to_vec(),
            session_lifetime_ms: 0,
        };
        let encoded = encode_sasl_authenticate_response(1, &resp).unwrap();
        assert_eq!(decode_sasl_authenticate_response(1, &encoded).unwrap(), resp);
        assert!(broker_api_versions().api_keys.iter().any(|(key, _, _)| *key == SASL_AUTHENTICATE));
    }

    #[test]
    fn api_versions_v0_and_v3() {
        let req = ApiVersionsRequest {
            client_software_name: "xkafka".into(),
            client_software_version: "0.1".into(),
        };
        let body = roundtrip_frame(API_VERSIONS, 3, &encode_api_versions_request(3, &req).unwrap());
        assert_eq!(decode_api_versions_request(3, &body).unwrap(), req);
        let resp = broker_api_versions();
        let encoded = encode_api_versions_response(0, &resp).unwrap();
        assert_eq!(decode_api_versions_response(0, &encoded).unwrap().api_keys, resp.api_keys);
        let encoded = encode_api_versions_response(3, &resp).unwrap();
        assert_eq!(decode_api_versions_response(3, &encoded).unwrap(), resp);
        assert!(resp.api_keys.iter().all(|(key, _, _)| *key != VOTE && *key != BEGIN_QUORUM_EPOCH && *key != END_QUORUM_EPOCH));
    }

    #[test]
    fn produce_fetch_metadata_roundtrip() {
        let batch = encode_batch(&RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(b"hello".to_vec()),
            headers: Vec::new(),
        }]))
        .unwrap();
        let produce = ProduceRequest {
            transactional_id: None,
            acks: 1,
            timeout_ms: 1000,
            topics: vec![ProduceTopic {
                name: "orders".into(),
                partitions: vec![ProducePartition {
                    index: 0,
                    records: Some(batch.clone()),
                }],
            }],
        };
        let body = roundtrip_frame(PRODUCE, V_PRODUCE, &encode_produce_request(&produce));
        assert_eq!(decode_produce_request(&body).unwrap(), produce);

        let fetch = FetchResponse {
            throttle_ms: 0,
            error_code: 0,
            session_id: 0,
            topics: vec![FetchResponseTopic {
                name: "orders".into(),
                partitions: vec![FetchResponsePartition {
                    partition: 0,
                    error_code: 0,
                    high_watermark: 1,
                    last_stable_offset: 1,
                    log_start_offset: 0,
                    aborted: Vec::new(),
                    preferred_read_replica: -1,
                    records: Some(batch),
                }],
            }],
        };
        assert_eq!(
            decode_fetch_response(&encode_fetch_response(&fetch)).unwrap(),
            fetch
        );

        let metadata = MetadataResponse {
            throttle_ms: 0,
            brokers: vec![MetadataBroker {
                node_id: 1,
                host: "127.0.0.1".into(),
                port: 9092,
                rack: None,
            }],
            cluster_id: Some("xk".into()),
            controller_id: 1,
            topics: vec![MetadataTopic {
                error_code: 0,
                name: Some("orders".into()),
                topic_id: Uuid::nil(),
                is_internal: false,
                partitions: vec![MetadataPartition {
                    error_code: 0,
                    partition_index: 0,
                    leader_id: 1,
                    leader_epoch: 0,
                    replica_nodes: vec![1],
                    isr_nodes: vec![1],
                    offline_replicas: Vec::new(),
                }],
                topic_authorized_operations: i32::MIN,
            }],
        };
        assert_eq!(
            decode_metadata_response(&encode_metadata_response(&metadata)).unwrap(),
            metadata
        );
    }

    #[test]
    fn vote_and_raft_roundtrip() {
        let vote = VoteRequest {
            cluster_id: "xk".into(),
            topics: vec![VoteTopic {
                name: "__cluster_metadata".into(),
                partitions: vec![VotePartition {
                    partition_index: 0,
                    replica_epoch: 2,
                    replica_id: 1,
                    last_offset_epoch: 1,
                    last_offset: 4,
                }],
            }],
        };
        assert_eq!(decode_vote_request(&encode_vote_request(&vote)).unwrap(), vote);
        let msg = RaftMessage::Append {
            term: 2,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 1,
            entries: vec![RaftEntry {
                term: 2,
                data: b"rec".to_vec(),
            }],
            leader_commit: 1,
        };
        assert_eq!(decode_raft_message(&encode_raft_message(&msg)).unwrap(), msg);
    }

    #[test]
    fn create_partitions_roundtrip() {
        let req = CreatePartitionsRequest {
            topic: "orders".into(),
            count: 6,
            assignments: vec![vec![1, 2, 3], vec![2, 3, 1]],
            timeout_ms: 5000,
            validate_only: false,
        };
        let body = roundtrip_frame(CREATE_PARTITIONS, 0, &encode_create_partitions_request(&req));
        assert_eq!(decode_create_partitions_request(&body).unwrap(), req);
        let empty = CreatePartitionsRequest {
            topic: "orders".into(),
            count: 3,
            assignments: Vec::new(),
            timeout_ms: 5000,
            validate_only: true,
        };
        let body = roundtrip_frame(CREATE_PARTITIONS, 0, &encode_create_partitions_request(&empty));
        assert_eq!(decode_create_partitions_request(&body).unwrap(), empty);

        let results = vec![
            CreatePartitionsResult { name: "orders".into(), error_code: NONE, error_message: None },
            CreatePartitionsResult {
                name: "gone".into(),
                error_code: UNKNOWN_TOPIC_OR_PARTITION,
                error_message: Some("no such topic".into()),
            },
        ];
        assert_eq!(
            decode_create_partitions_response(&encode_create_partitions_response(&results)).unwrap(),
            results
        );
    }

    #[test]
    fn alter_configs_roundtrip() {
        let req = AlterConfigsRequest {
            resource_type: 2,
            resource_name: "orders".into(),
            configs: vec![
                ("min.insync.replicas".into(), Some("2".into())),
                ("retention.ms".into(), Some("3600000".into())),
            ],
        };
        let body = roundtrip_frame(ALTER_CONFIGS, 0, &encode_alter_configs_request(&req));
        assert_eq!(decode_alter_configs_request(&body).unwrap(), req);
        let results = vec![AlterConfigsResult {
            resource_type: 2,
            resource_name: "orders".into(),
            error_code: NONE,
            error_message: None,
        }];
        assert_eq!(
            decode_alter_configs_response(&encode_alter_configs_response(&results)).unwrap(),
            results
        );
    }

    #[test]
    fn alter_reassign_partitions_roundtrip() {
        let req = AlterReassignPartitionsRequest {
            timeout_ms: 10_000,
            topics: vec![AlterReassignTopic {
                name: "orders".into(),
                partitions: vec![AlterReassignPartition { index: 0, replicas: vec![1, 2, 3] }],
            }],
        };
        assert_eq!(
            decode_alter_reassign_partitions_request(0, &encode_alter_reassign_partitions_request(0, &req).unwrap()).unwrap(),
            req
        );
        let resp = AlterReassignPartitionsResponse {
            throttle_ms: 0,
            results: vec![AlterReassignResult {
                name: "orders".into(),
                index: 0,
                error_code: NONE,
            }],
        };
        assert_eq!(
            decode_alter_reassign_partitions_response(0, &encode_alter_reassign_partitions_response(0, &resp).unwrap()).unwrap(),
            resp
        );
    }
}
