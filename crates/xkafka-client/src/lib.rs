//! Kafka client for the pinned xkafka protocol versions.
//!
//! One connection handles one request at a time. The consumer runs the classic
//! range assignor; the broker only forwards member metadata.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use xkafka_protocol::{
    decode_add_partitions_response, decode_api_versions_response, decode_create_topics_response,
    decode_sasl_authenticate_response, decode_sasl_handshake_response,
    encode_sasl_authenticate_request, encode_sasl_handshake_request, SaslAuthenticateRequest,
    SaslHandshakeRequest, SASL_AUTHENTICATE, SASL_HANDSHAKE,
    decode_delete_records_response, encode_delete_records_request,
    DeleteRecordsRequest, DeleteRecordsTopic, DeleteRecordsPartition, DELETE_RECORDS,
    encode_describe_cluster_request, decode_describe_cluster_response,
    DescribeClusterRequest, DESCRIBE_CLUSTER,
    decode_fetch_response, decode_find_coordinator_response,
    decode_heartbeat_response, decode_init_producer_id_response, decode_join_group_response,
    decode_list_offsets_response, decode_metadata_response, decode_offset_commit_response,
    decode_offset_fetch_response, decode_produce_response, decode_response_body,
    decode_simple_error, decode_sync_group_response, decode_txn_offset_commit_response,
    encode_add_offsets_request, encode_add_partitions_request, encode_api_versions_request,
    encode_assignment, encode_create_topics_request, encode_end_txn_request, encode_fetch_request,
    decode_alter_configs_response, decode_create_partitions_response,
    encode_find_coordinator_request, encode_heartbeat_request, encode_init_producer_id_request,
    encode_join_group_request, encode_list_offsets_request, encode_metadata_request,
    encode_offset_commit_request, encode_offset_fetch_request, encode_produce_request,
    encode_request_header, encode_subscription, encode_sync_group_request,
    encode_alter_configs_request, encode_create_partitions_request,
    encode_txn_offset_commit_request, frame, Assignment, AlterConfigsRequest, ApiVersionsRequest,
    CreatePartitionsRequest, CreateTopicsRequest,
    encode_alter_reassign_partitions_request, decode_alter_reassign_partitions_response,
    AlterReassignPartitionsRequest, AlterReassignTopic, AlterReassignPartition,
    ALTER_REASSIGN_PARTITIONS, V_ALTER_REASSIGN_PARTITIONS,
    CreatableTopic, EndTxnRequest, FetchPartition, FetchRequest, FetchTopic, FindCoordinatorRequest,
    HeartbeatRequest, InitProducerIdRequest, JoinGroupRequest, JoinProtocol, ListOffsetsPartition,
    ListOffsetsRequest, ListOffsetsTopic, MetadataRequest, MetadataRequestTopic, OffsetCommitPartition,
    OffsetCommitRequest, OffsetCommitTopic, OffsetFetchGroup, OffsetFetchRequest, OffsetFetchTopic,
    ProducePartition, ProduceRequest, ProduceTopic, Record, RecordBatch, RequestHeader,
    Subscription, SyncAssignment, SyncGroupRequest, TxnOffsetCommitRequest, TxnTopic,
    API_VERSIONS, COORDINATOR_GROUP, EARLIEST_TIMESTAMP, ILLEGAL_GENERATION,
    ISOLATION_READ_UNCOMMITTED, MEMBER_ID_REQUIRED, NONE, REBALANCE_IN_PROGRESS,
    UNKNOWN_MEMBER_ID, FENCED_INSTANCE_ID,
    V_ADD_OFFSETS_TO_TXN, V_ADD_PARTITIONS_TO_TXN, V_ALTER_CONFIGS, V_CREATE_PARTITIONS,
    V_CREATE_TOPICS, V_END_TXN,
    V_FETCH, V_FIND_COORDINATOR, V_HEARTBEAT, V_INIT_PRODUCER_ID, V_JOIN_GROUP, V_LIST_OFFSETS,
    V_METADATA, V_OFFSET_COMMIT, V_OFFSET_FETCH, V_PRODUCE, V_SYNC_GROUP, V_TXN_OFFSET_COMMIT,
    ADD_OFFSETS_TO_TXN, ADD_PARTITIONS_TO_TXN, ALTER_CONFIGS, CREATE_PARTITIONS, CREATE_TOPICS,
    END_TXN, FETCH, FIND_COORDINATOR,
    HEARTBEAT, INIT_PRODUCER_ID, JOIN_GROUP, LIST_OFFSETS, METADATA, OFFSET_COMMIT, OFFSET_FETCH,
    PRODUCE, SYNC_GROUP, TXN_OFFSET_COMMIT,
};

const MAX_FRAME: i32 = 100 * 1024 * 1024;

#[derive(Debug)]
pub struct ClientError(pub String);

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ClientError {}

pub type Result<T> = std::result::Result<T, ClientError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceResult {
    pub error_code: i16,
    pub base_offset: i64,
}


/// RFC 4648 base64 encode/decode (SCRAM payloads).
fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[(triple >> 18) as usize & 63] as char);
        out.push(TABLE[(triple >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { TABLE[(triple >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[triple as usize & 63] as char } else { '=' });
    }
    out
}

fn base64_decode(input: &str) -> Option<Vec<u8>> {
    fn value(byte: u8) -> Option<u32> {
        match byte {
            b'A'..=b'Z' => Some((byte - b'A') as u32),
            b'a'..=b'z' => Some((byte - b'a') as u32 + 26),
            b'0'..=b'9' => Some((byte - b'0') as u32 + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes = input.as_bytes();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let significant = chunk.iter().take_while(|byte| **byte != b'=').count();
        if 4 - significant > 2 || chunk[significant..].iter().any(|byte| *byte != b'=') {
            return None;
        }
        let mut triple = 0u32;
        for byte in &chunk[..significant] {
            triple = (triple << 6) | value(*byte)?;
        }
        triple <<= 6 * (4 - significant);
        out.push((triple >> 16) as u8);
        if significant >= 3 {
            out.push((triple >> 8) as u8);
        }
        if significant >= 4 {
            out.push(triple as u8);
        }
    }
    Some(out)
}
fn err(message: impl Into<String>) -> ClientError {
    ClientError(message.into())
}

/// Any byte stream a Client can ride on — plain TCP or a TLS session.
trait StreamBox: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> StreamBox for T {}

pub struct Client {
    addr: String,
    client_id: String,
    stream: Box<dyn StreamBox>,
    correlation: i32,
}

impl Client {
    pub async fn connect(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr).await.map_err(|e| err(e.to_string()))?;
        Ok(Self {
            addr: addr.to_string(),
            client_id: "xkafka".into(),
            stream: Box::new(stream),
            correlation: 1,
        })
    }

    /// Connect over TLS, trusting `ca_pem` as the root. The target is
    /// addressed by IP (tests dial 127.0.0.1), so the certificate must
    /// carry that SAN.
    pub async fn connect_tls(addr: &str, ca_pem: &[u8]) -> Result<Self> {
        use tokio_rustls::rustls;
        let stream = TcpStream::connect(addr).await.map_err(|e| err(e.to_string()))?;
        let mut roots = rustls::RootCertStore::empty();
        let certs: Vec<_> = rustls_pemfile::certs(&mut std::io::BufReader::new(ca_pem))
            .flatten()
            .collect();
        if certs.is_empty() {
            return Err(err("no CA certificates in pem"));
        }
        roots.add_parsable_certificates(certs);
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| err(e.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
        let ip: std::net::IpAddr = addr
            .rsplit_once(':')
            .ok_or_else(|| err("addr form host:port"))?
            .0
            .parse()
            .map_err(|e| err(format!("addr host not an IP: {e}")))?;
        let name = rustls::pki_types::ServerName::IpAddress(ip.into());
        let tls = connector
            .connect(name, stream)
            .await
            .map_err(|e| err(format!("tls handshake: {e}")))?;
        Ok(Self {
            addr: addr.to_string(),
            client_id: "xkafka".into(),
            stream: Box::new(tls),
            correlation: 1,
        })
    }

    /// Connect and authenticate with SASL/PLAIN; fails fast if the broker
    /// rejects the handshake or the credentials.
    pub async fn connect_with_sasl(addr: &str, username: &str, password: &str) -> Result<Self> {
        let mut client = Self::connect(addr).await?;
        client.sasl_plain(username, password).await?;
        Ok(client)
    }

    /// SASL/PLAIN exchange over an existing connection: handshake, then
    /// authenticate with `\0user\0password` auth bytes.
    pub async fn sasl_plain(&mut self, username: &str, password: &str) -> Result<()> {
        let handshake = encode_sasl_handshake_request(
            1,
            &SaslHandshakeRequest { mechanism: "PLAIN".into() },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(SASL_HANDSHAKE, 1, &handshake).await?;
        let resp = decode_sasl_handshake_response(1, &raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("sasl handshake error {}", resp.error_code)));
        }
        let mut auth_bytes = Vec::new();
        auth_bytes.push(0);
        auth_bytes.extend_from_slice(username.as_bytes());
        auth_bytes.push(0);
        auth_bytes.extend_from_slice(password.as_bytes());
        let auth = encode_sasl_authenticate_request(
            1,
            &SaslAuthenticateRequest { auth_bytes },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(SASL_AUTHENTICATE, 1, &auth).await?;
        let resp = decode_sasl_authenticate_response(1, &raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(resp.error_message.unwrap_or_else(|| format!("sasl error {}", resp.error_code))));
        }
        Ok(())
    }

    /// SCRAM-SHA-256 login (RFC 5802): two SASL_AUTHENTICATE exchanges.
    /// The client verifies the server-final signature too — a wrong server
    /// fails the login instead of quietly continuing.
    pub async fn sasl_scram(&mut self, username: &str, password: &str) -> Result<()> {
        use hmac::{Hmac, Mac};
        use sha2::{Digest, Sha256};
        type HmacSha256 = Hmac<Sha256>;
        fn hmac_bytes(key: &[u8], data: &[u8]) -> [u8; 32] {
            let mut mac = HmacSha256::new_from_slice(key).expect("hmac takes any key");
            mac.update(data);
            mac.finalize().into_bytes().into()
        }
        let handshake = encode_sasl_handshake_request(
            1,
            &SaslHandshakeRequest { mechanism: "SCRAM-SHA-256".into() },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(SASL_HANDSHAKE, 1, &handshake).await?;
        let resp = decode_sasl_handshake_response(1, &raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("sasl handshake error {}", resp.error_code)));
        }
        // client-first: bare part is pinned for the AuthMessage later.
        let cnonce = self.stream_nonce();
        let client_first = format!("n,,n={username},r={cnonce}");
        let auth = encode_sasl_authenticate_request(
            1,
            &SaslAuthenticateRequest { auth_bytes: client_first.clone().into_bytes() },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(SASL_AUTHENTICATE, 1, &auth).await?;
        let resp = decode_sasl_authenticate_response(1, &raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(resp.error_message.unwrap_or_else(|| "sasl error".into())));
        }
        let server_first = String::from_utf8(resp.auth_bytes)
            .map_err(|_| err("scram server-first not utf-8"))?;
        let mut attributes = server_first.split(',');
        let combined_nonce = attributes
            .next()
            .and_then(|attr| attr.strip_prefix("r="))
            .ok_or_else(|| err("scram server-first missing nonce"))?
            .to_string();
        let salt_b64 = attributes
            .next()
            .and_then(|attr| attr.strip_prefix("s="))
            .ok_or_else(|| err("scram server-first missing salt"))?;
        let iterations: u32 = attributes
            .next()
            .and_then(|attr| attr.strip_prefix("i="))
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| err("scram server-first missing iterations"))?;
        if !combined_nonce.starts_with(&cnonce) {
            return Err(err("scram server nonce does not extend the client nonce"));
        }
        // SaltedPassword via PBKDF2-HMAC-SHA256 (32 bytes).
        let salt = base64_decode(salt_b64).ok_or_else(|| err("scram salt not base64"))?;
        let mut salted = [0u8; 32];
        pbkdf2::pbkdf2::<HmacSha256>(password.as_bytes(), &salt, iterations, &mut salted)
            .map_err(|e| err(e.to_string()))?;
        let final_without_proof = format!("c=biws,r={combined_nonce}");
        let auth_message = format!("{},{},{}", &client_first[3..], server_first, final_without_proof);
        let client_key = hmac_bytes(&salted, b"Client Key");
        let client_signature = hmac_bytes(&Sha256::digest(client_key), auth_message.as_bytes());
        let proof: Vec<u8> = client_key.iter().zip(client_signature).map(|(k, s)| k ^ s).collect();
        let client_final = format!("{final_without_proof},p={}", base64_encode(&proof));
        let auth = encode_sasl_authenticate_request(
            1,
            &SaslAuthenticateRequest { auth_bytes: client_final.into_bytes() },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(SASL_AUTHENTICATE, 1, &auth).await?;
        let resp = decode_sasl_authenticate_response(1, &raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(resp.error_message.unwrap_or_else(|| "sasl error".into())));
        }
        // Verify the server signature: v=HMAC(ServerKey, AuthMessage).
        let server_final = String::from_utf8(resp.auth_bytes)
            .map_err(|_| err("scram server-final not utf-8"))?;
        let signature = server_final
            .strip_prefix("v=")
            .ok_or_else(|| err("scram server-final missing signature"))?;
        let server_key = hmac_bytes(&salted, b"Server Key");
        let expected = base64_encode(&hmac_bytes(&server_key, auth_message.as_bytes()));
        if signature != expected {
            return Err(err("scram server signature mismatch"));
        }
        Ok(())
    }

    /// A printable nonce; distinct per call via a process-wide counter.
    fn stream_nonce(&self) -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos() as u64)
            .unwrap_or(0);
        let count = COUNTER.fetch_add(1, Ordering::Relaxed);
        base64_encode(&(nanos ^ count.wrapping_mul(0x9e3779b97f4a7c15)).to_le_bytes())
            .trim_end_matches('=')
            .to_string()
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    pub async fn api_versions(&mut self) -> Result<Vec<(i16, i16, i16)>> {
        let body = encode_api_versions_request(
            0,
            &ApiVersionsRequest {
                client_software_name: "xkafka".into(),
                client_software_version: "0.1".into(),
            },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(API_VERSIONS, 0, &body).await?;
        let resp = decode_api_versions_response(0, &raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("api versions error {}", resp.error_code)));
        }
        Ok(resp.api_keys)
    }

    /// DescribeCluster: the live controller id and every configured broker
    /// endpoint — the bootstrap view.
    pub async fn describe_cluster(
        &mut self,
    ) -> Result<(i32, Vec<(i32, String, i32)>)> {
        let body = encode_describe_cluster_request(
            0,
            &DescribeClusterRequest { include_cluster_authorized_operations: false, endpoint_type: 2 },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(DESCRIBE_CLUSTER, 0, &body).await?;
        let resp = decode_describe_cluster_response(0, &raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("describe cluster error {}", resp.error_code)));
        }
        Ok((
            resp.controller_id,
            resp.brokers
                .into_iter()
                .map(|broker| (broker.broker_id, broker.host, broker.port))
                .collect(),
        ))
    }

    /// DeleteRecords: drop the partition prefix up to `offset`; returns the
    /// low watermark the log actually reached.
    pub async fn delete_records(&mut self, topic: &str, partition: i32, offset: i64) -> Result<i64> {
        let body = encode_delete_records_request(
            0,
            &DeleteRecordsRequest {
                topics: vec![DeleteRecordsTopic {
                    name: topic.into(),
                    partitions: vec![DeleteRecordsPartition { partition, offset }],
                }],
                timeout_ms: 5_000,
            },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self.call(DELETE_RECORDS, 0, &body).await?;
        let resp = decode_delete_records_response(0, &raw).map_err(|e| err(e.to_string()))?;
        let partition = resp.topics.first().and_then(|topic| topic.partitions.first())
            .ok_or_else(|| err("empty delete records response"))?;
        if partition.error_code != NONE {
            return Err(err(format!("delete records failed: {}", partition.error_code)));
        }
        Ok(partition.low_watermark)
    }

    pub async fn create_topic(&mut self, name: &str, partitions: i32, replication: i16) -> Result<()> {
        let body = encode_create_topics_request(&CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: name.into(),
                num_partitions: partitions,
                replication_factor: replication,
                assignments: Vec::new(),
                configs: Vec::new(),
            }],
            timeout_ms: 5_000,
            validate_only: false,
        });
        let raw = self.call(CREATE_TOPICS, V_CREATE_TOPICS, &body).await?;
        let resp = decode_create_topics_response(&raw).map_err(|e| err(e.to_string()))?;
        let topic = resp.topics.first().ok_or_else(|| err("empty create response"))?;
        if topic.error_code != NONE {
            return Err(err(format!("create {} failed: {}", topic.name, topic.error_code)));
        }
        Ok(())
    }

    /// Move a partition's replica set (AlterReassignPartitions v0). Address
    /// the controller: a non-controller broker answers NOT_LEADER. Two-step
    /// shapes (add, wait for ISR, remove) are the caller's job — a single
    /// call that would promote a cold replica fails at the controller.
    pub async fn alter_reassign_partitions(
        &mut self,
        topic: &str,
        partition: i32,
        replicas: &[i32],
    ) -> Result<()> {
        let body = encode_alter_reassign_partitions_request(
            0,
            &AlterReassignPartitionsRequest {
                timeout_ms: 5_000,
                topics: vec![AlterReassignTopic {
                    name: topic.into(),
                    partitions: vec![AlterReassignPartition {
                        index: partition,
                        replicas: replicas.to_vec(),
                    }],
                }],
            },
        )
        .map_err(|e| err(e.to_string()))?;
        let raw = self
            .call(ALTER_REASSIGN_PARTITIONS, V_ALTER_REASSIGN_PARTITIONS, &body)
            .await?;
        let resp = decode_alter_reassign_partitions_response(0, &raw)
            .map_err(|e| err(e.to_string()))?;
        let result = resp.results.first().ok_or_else(|| err("empty reassign response"))?;
        if result.error_code != NONE {
            return Err(err(format!(
                "reassign {}/{} failed: {}",
                result.name, result.index, result.error_code
            )));
        }
        Ok(())
    }

    /// Grow a topic to `count` total partitions (CreatePartitions v0). The
    /// broker places the new replicas; explicit assignments stay unsupported
    /// on the client side.
    pub async fn create_partitions(&mut self, topic: &str, count: i32) -> Result<()> {
        let body = encode_create_partitions_request(&CreatePartitionsRequest {
            topic: topic.into(),
            count,
            assignments: Vec::new(),
            timeout_ms: 5_000,
            validate_only: false,
        });
        let raw = self.call(CREATE_PARTITIONS, V_CREATE_PARTITIONS, &body).await?;
        let resp = decode_create_partitions_response(&raw).map_err(|e| err(e.to_string()))?;
        let result = resp.first().ok_or_else(|| err("empty response"))?;
        if result.error_code != NONE {
            return Err(err(format!("create partitions {topic} failed: {}", result.error_code)));
        }
        Ok(())
    }

    /// Alter topic configs (AlterConfigs v0). Values are upserted through the
    /// broker's whitelist (`min.insync.replicas`, `retention.ms`).
    pub async fn alter_configs(&mut self, topic: &str, configs: &[(&str, &str)]) -> Result<()> {
        let body = encode_alter_configs_request(&AlterConfigsRequest {
            resource_type: 2,
            resource_name: topic.into(),
            configs: configs.iter().map(|(k, v)| ((*k).into(), Some((*v).into()))).collect(),
        });
        let raw = self.call(ALTER_CONFIGS, V_ALTER_CONFIGS, &body).await?;
        let resp = decode_alter_configs_response(&raw).map_err(|e| err(e.to_string()))?;
        let result = resp.first().ok_or_else(|| err("empty response"))?;
        if result.error_code != NONE {
            return Err(err(format!("alter configs {topic} failed: {}", result.error_code)));
        }
        Ok(())
    }

    pub async fn metadata(&mut self, topics: Option<Vec<String>>) -> Result<xkafka_protocol::MetadataResponse> {
        let topics = topics.map(|names| {
            names
                .into_iter()
                .map(|name| MetadataRequestTopic {
                    topic_id: uuid::Uuid::nil(),
                    name: Some(name),
                })
                .collect()
        });
        let body = encode_metadata_request(&MetadataRequest {
            topics,
            allow_auto_topic_creation: false,
            include_topic_authorized_operations: false,
        });
        let raw = self.call(METADATA, V_METADATA, &body).await?;
        decode_metadata_response(&raw).map_err(|e| err(e.to_string()))
    }

    pub async fn produce(&mut self, topic: &str, partition: i32, values: &[&[u8]], acks: i16) -> Result<i64> {
        let result = self.produce_result(topic, partition, values, acks).await?;
        if result.error_code != NONE {
            return Err(err(format!("produce error {}", result.error_code)));
        }
        Ok(result.base_offset)
    }

    /// Produce and keep the partition error code. `acks = -1` on a replicated
    /// partition returns [`NOT_ENOUGH_REPLICAS`](xkafka_protocol::NOT_ENOUGH_REPLICAS)
    /// with `base_offset` set while followers catch up.
    pub async fn produce_result(
        &mut self,
        topic: &str,
        partition: i32,
        values: &[&[u8]],
        acks: i16,
    ) -> Result<ProduceResult> {
        self.produce_batch_result(topic, partition, &batch_for(values, -1, -1, -1, false), acks)
            .await
    }

    /// [`Client::produce_result`] with an explicit replication wait budget.
    /// The default five seconds assumes a handful of partitions; wide topics
    /// queue more replication work per batch and need a larger budget.
    pub async fn produce_result_with_timeout(
        &mut self,
        topic: &str,
        partition: i32,
        values: &[&[u8]],
        acks: i16,
        timeout_ms: i32,
    ) -> Result<ProduceResult> {
        let records = xkafka_protocol::encode_batch(&batch_for(values, -1, -1, -1, false))
            .map_err(|e| err(e.to_string()))?;
        self.produce_on_leader_timeout(topic, partition, None, &records, acks, timeout_ms)
            .await
    }

    pub async fn produce_batch(
        &mut self,
        topic: &str,
        partition: i32,
        batch: &RecordBatch,
        acks: i16,
    ) -> Result<i64> {
        let result = self.produce_batch_result(topic, partition, batch, acks).await?;
        if result.error_code != NONE {
            return Err(err(format!("produce error {}", result.error_code)));
        }
        Ok(result.base_offset)
    }

    pub async fn produce_batch_result(
        &mut self,
        topic: &str,
        partition: i32,
        batch: &RecordBatch,
        acks: i16,
    ) -> Result<ProduceResult> {
        let records = xkafka_protocol::encode_batch(batch).map_err(|e| err(e.to_string()))?;
        self.produce_on_leader_timeout(topic, partition, None, &records, acks, 5_000).await
    }

    pub async fn produce_txn(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        sequence: i32,
        topic: &str,
        partition: i32,
        values: &[&[u8]],
    ) -> Result<i64> {
        let records = xkafka_protocol::encode_batch(&batch_for(values, producer_id, epoch, sequence, true))
            .map_err(|e| err(e.to_string()))?;
        let result = self
            .produce_on_leader_timeout(topic, partition, Some(transactional_id), &records, -1, 5_000)
            .await?;
        if result.error_code != NONE {
            return Err(err(format!("produce error {}", result.error_code)));
        }
        Ok(result.base_offset)
    }

    pub async fn fetch(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        isolation: i8,
    ) -> Result<Vec<RecordBatch>> {
        Ok(self.fetch_limited(topic, partition, offset, isolation, 1024 * 1024).await?.0)
    }

    /// Fetch one partition and return `(batches, last_stable_offset)`.
    /// `partition_max_bytes` caps the response frames. The first batch is
    /// returned even when it is larger than the cap.
    pub async fn fetch_limited(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        isolation: i8,
        partition_max_bytes: i32,
    ) -> Result<(Vec<RecordBatch>, i64)> {
        let leader = self.partition_leader(topic, partition).await?;
        if leader == self.addr {
            self.fetch_here(topic, partition, offset, isolation, partition_max_bytes).await
        } else {
            let mut other = Client::connect(&leader).await?;
            other
                .fetch_here(topic, partition, offset, isolation, partition_max_bytes)
                .await
        }
    }

    pub async fn list_offsets(&mut self, topic: &str, partition: i32, timestamp: i64) -> Result<i64> {
        let leader = self.partition_leader(topic, partition).await?;
        if leader == self.addr {
            self.list_offsets_here(topic, partition, timestamp).await
        } else {
            let mut other = Client::connect(&leader).await?;
            other.list_offsets_here(topic, partition, timestamp).await
        }
    }

    async fn produce_on_leader_timeout(
        &mut self,
        topic: &str,
        partition: i32,
        transactional_id: Option<&str>,
        records: &[u8],
        acks: i16,
        timeout_ms: i32,
    ) -> Result<ProduceResult> {
        let leader = self.partition_leader(topic, partition).await?;
        if leader == self.addr {
            self.produce_here(transactional_id, topic, partition, records, acks, timeout_ms).await
        } else {
            let mut other = Client::connect(&leader).await?;
            other.produce_here(transactional_id, topic, partition, records, acks, timeout_ms).await
        }
    }

    async fn partition_leader(&mut self, topic: &str, partition: i32) -> Result<String> {
        let meta = self.metadata(Some(vec![topic.to_string()])).await?;
        let topic_meta = meta
            .topics
            .iter()
            .find(|item| item.name.as_deref() == Some(topic))
            .ok_or_else(|| err(format!("unknown topic {topic}")))?;
        if topic_meta.error_code != NONE {
            return Err(err(format!("metadata error {}", topic_meta.error_code)));
        }
        let part = topic_meta
            .partitions
            .iter()
            .find(|item| item.partition_index == partition)
            .ok_or_else(|| err(format!("unknown partition {topic}-{partition}")))?;
        if part.error_code != NONE {
            return Err(err(format!("metadata partition error {}", part.error_code)));
        }
        if part.leader_id < 0 {
            return Err(err(format!("no leader for {topic}-{partition}")));
        }
        let broker = meta
            .brokers
            .iter()
            .find(|broker| broker.node_id == part.leader_id)
            .ok_or_else(|| err(format!("missing broker {}", part.leader_id)))?;
        Ok(format!("{}:{}", broker.host, broker.port))
    }

    async fn produce_here(
        &mut self,
        transactional_id: Option<&str>,
        topic: &str,
        partition: i32,
        records: &[u8],
        acks: i16,
        timeout_ms: i32,
    ) -> Result<ProduceResult> {
        let body = encode_produce_request(&ProduceRequest {
            transactional_id: transactional_id.map(str::to_string),
            acks,
            timeout_ms,
            topics: vec![ProduceTopic {
                name: topic.into(),
                partitions: vec![ProducePartition {
                    index: partition,
                    records: Some(records.to_vec()),
                }],
            }],
        });
        if acks == 0 {
            self.send_only(PRODUCE, V_PRODUCE, &body).await?;
            return Ok(ProduceResult {
                error_code: NONE,
                base_offset: -1,
            });
        }
        let raw = self.call(PRODUCE, V_PRODUCE, &body).await?;
        let resp = decode_produce_response(&raw).map_err(|e| err(e.to_string()))?;
        let part = resp
            .topics
            .first()
            .and_then(|topic| topic.partitions.first())
            .ok_or_else(|| err("empty produce response"))?;
        Ok(ProduceResult {
            error_code: part.error_code,
            base_offset: part.base_offset,
        })
    }

    async fn fetch_here(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        isolation: i8,
        partition_max_bytes: i32,
    ) -> Result<(Vec<RecordBatch>, i64)> {
        let body = encode_fetch_request(&FetchRequest {
            replica_id: -1,
            max_wait_ms: 200,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: isolation,
            session_id: 0,
            session_epoch: -1,
            topics: vec![FetchTopic {
                name: topic.into(),
                partitions: vec![FetchPartition {
                    partition,
                    current_leader_epoch: -1,
                    fetch_offset: offset,
                    last_fetched_epoch: -1,
                    log_start_offset: -1,
                    partition_max_bytes,
                }],
            }],
            rack_id: String::new(),
        });
        let raw = self.call(FETCH, V_FETCH, &body).await?;
        let resp = decode_fetch_response(&raw).map_err(|e| err(e.to_string()))?;
        let part = resp
            .topics
            .first()
            .and_then(|topic| topic.partitions.first())
            .ok_or_else(|| err("empty fetch response"))?;
        if part.error_code != NONE {
            return Err(err(format!("fetch error {}", part.error_code)));
        }
        let batches = match &part.records {
            Some(bytes) if !bytes.is_empty() => {
                xkafka_protocol::decode_batches(bytes).map_err(|e| err(e.to_string()))?
            }
            _ => Vec::new(),
        };
        Ok((batches, part.last_stable_offset))
    }

    async fn list_offsets_here(&mut self, topic: &str, partition: i32, timestamp: i64) -> Result<i64> {
        let body = encode_list_offsets_request(&ListOffsetsRequest {
            replica_id: -1,
            isolation_level: ISOLATION_READ_UNCOMMITTED,
            topics: vec![ListOffsetsTopic {
                name: topic.into(),
                partitions: vec![ListOffsetsPartition {
                    partition_index: partition,
                    current_leader_epoch: -1,
                    timestamp,
                }],
            }],
        });
        let raw = self.call(LIST_OFFSETS, V_LIST_OFFSETS, &body).await?;
        let resp = decode_list_offsets_response(&raw).map_err(|e| err(e.to_string()))?;
        let part = resp
            .topics
            .first()
            .and_then(|topic| topic.partitions.first())
            .ok_or_else(|| err("empty list offsets response"))?;
        if part.error_code != NONE {
            return Err(err(format!("list offsets error {}", part.error_code)));
        }
        Ok(part.offset)
    }

    /// List consumer groups known to this broker. Groups surface once
    /// they have state here (a member or a committed offset); the wire
    /// request body is empty at v0.
    pub async fn list_groups(&mut self) -> Result<Vec<xkafka_protocol::ListGroup>> {
        use xkafka_protocol::{
            decode_list_groups_response, LIST_GROUPS, V_LIST_GROUPS,
        };
        let raw = self.call(LIST_GROUPS, V_LIST_GROUPS, &[]).await?;
        decode_list_groups_response(&raw).map_err(|e| ClientError(format!("{e:?}")))
    }

    pub async fn find_coordinator(&mut self, key: &str) -> Result<(i32, String, i32)> {
        let body = encode_find_coordinator_request(&FindCoordinatorRequest {
            key_type: COORDINATOR_GROUP,
            keys: vec![key.into()],
        });
        let raw = self.call(FIND_COORDINATOR, V_FIND_COORDINATOR, &body).await?;
        let resp = decode_find_coordinator_response(&raw).map_err(|e| err(e.to_string()))?;
        let coordinator = resp.coordinators.first().ok_or_else(|| err("no coordinator"))?;
        if coordinator.error_code != NONE {
            return Err(err(format!("find coordinator error {}", coordinator.error_code)));
        }
        Ok((coordinator.node_id, coordinator.host.clone(), coordinator.port))
    }

    /// Routes a group-protocol call to the group's coordinator. Broker group
    /// handlers answer `NOT_COORDINATOR` when addressed directly, so the client
    /// resolves the coordinator itself on every call — the re-resolve also
    /// heals coordinator migration for free.
    async fn group_call(
        &mut self,
        group: &str,
        key: i16,
        version: i16,
        body: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let (_, host, port) = self.find_coordinator(group).await?;
        let addr = format!("{host}:{port}");
        if addr == self.addr {
            self.call(key, version, &body).await
        } else {
            let mut coordinator = Client::connect(&addr).await?;
            coordinator.call(key, version, &body).await
        }
    }

    pub async fn join_group(
        &mut self,
        group: &str,
        member_id: &str,
        metadata: &[u8],
    ) -> Result<xkafka_protocol::JoinGroupResponse> {
        self.join_group_static(group, member_id, None, metadata).await
    }

    /// KIP-345 static membership join: the instance id outlives the dynamic
    /// member id, so a restarted consumer reclaims its slot without growing
    /// the group.
    pub async fn join_group_static(
        &mut self,
        group: &str,
        member_id: &str,
        instance: Option<&str>,
        metadata: &[u8],
    ) -> Result<xkafka_protocol::JoinGroupResponse> {
        let body = encode_join_group_request(&JoinGroupRequest {
            group_id: group.into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: member_id.into(),
            group_instance_id: instance.map(str::to_string),
            protocol_type: "consumer".into(),
            protocols: vec![JoinProtocol {
                name: "range".into(),
                metadata: metadata.to_vec(),
            }],
        });
        let raw = self.group_call(group, JOIN_GROUP, V_JOIN_GROUP, body).await?;
        decode_join_group_response(&raw).map_err(|e| err(e.to_string()))
    }

    pub async fn sync_group(
        &mut self,
        group: &str,
        generation: i32,
        member_id: &str,
        assignments: Vec<(String, Vec<u8>)>,
    ) -> Result<Vec<u8>> {
        let body = encode_sync_group_request(&SyncGroupRequest {
            group_id: group.into(),
            generation_id: generation,
            member_id: member_id.into(),
            group_instance_id: None,
            assignments: assignments
                .into_iter()
                .map(|(member_id, assignment)| SyncAssignment { member_id, assignment })
                .collect(),
        });
        let raw = self.group_call(group, SYNC_GROUP, V_SYNC_GROUP, body).await?;
        let resp = decode_sync_group_response(&raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("sync error {}", resp.error_code)));
        }
        Ok(resp.assignment)
    }

    pub async fn heartbeat(&mut self, group: &str, generation: i32, member_id: &str) -> Result<i16> {
        self.heartbeat_static(group, generation, member_id, None).await
    }

    pub async fn heartbeat_static(
        &mut self,
        group: &str,
        generation: i32,
        member_id: &str,
        instance: Option<&str>,
    ) -> Result<i16> {
        let body = encode_heartbeat_request(&HeartbeatRequest {
            group_id: group.into(),
            generation_id: generation,
            member_id: member_id.into(),
            group_instance_id: instance.map(str::to_string),
        });
        let raw = self.group_call(group, HEARTBEAT, V_HEARTBEAT, body).await?;
        let resp = decode_heartbeat_response(&raw).map_err(|e| err(e.to_string()))?;
        Ok(resp.error_code)
    }

    pub async fn commit(
        &mut self,
        group: &str,
        generation: i32,
        member_id: &str,
        offsets: &[(String, i32, i64)],
    ) -> Result<()> {
        let body = encode_offset_commit_request(&offset_commit(group, generation, member_id, offsets));
        let raw = self.group_call(group, OFFSET_COMMIT, V_OFFSET_COMMIT, body).await?;
        let resp = decode_offset_commit_response(&raw).map_err(|e| err(e.to_string()))?;
        for topic in resp.topics {
            for partition in topic.partitions {
                if partition.error_code != NONE {
                    return Err(err(format!("commit error {}", partition.error_code)));
                }
            }
        }
        Ok(())
    }

    pub async fn fetch_offset(&mut self, group: &str, topic: &str, partition: i32) -> Result<i64> {
        let body = encode_offset_fetch_request(&OffsetFetchRequest {
            groups: vec![OffsetFetchGroup {
                group_id: group.into(),
                topics: Some(vec![OffsetFetchTopic {
                    name: topic.into(),
                    partitions: vec![partition],
                }]),
            }],
            require_stable: false,
        });
        let raw = self.group_call(group, OFFSET_FETCH, V_OFFSET_FETCH, body).await?;
        let resp = decode_offset_fetch_response(&raw).map_err(|e| err(e.to_string()))?;
        let group = resp.groups.first().ok_or_else(|| err("empty offset fetch"))?;
        if group.error_code != NONE {
            return Err(err(format!("offset fetch error {}", group.error_code)));
        }
        Ok(group
            .topics
            .first()
            .and_then(|topic| topic.partitions.first())
            .map(|partition| partition.committed_offset)
            .unwrap_or(-1))
    }

    pub async fn init_producer(&mut self, transactional_id: Option<&str>) -> Result<(i64, i16)> {
        self.init_producer_with_timeout(transactional_id, 10_000).await
    }

    /// InitProducerId with an explicit transaction timeout: the coordinator
    /// aborts an abandoned transaction after this long.
    pub async fn init_producer_with_timeout(
        &mut self,
        transactional_id: Option<&str>,
        timeout_ms: i32,
    ) -> Result<(i64, i16)> {
        let body = encode_init_producer_id_request(&InitProducerIdRequest {
            transactional_id: transactional_id.map(str::to_string),
            transaction_timeout_ms: timeout_ms,
        });
        let raw = self.call(INIT_PRODUCER_ID, V_INIT_PRODUCER_ID, &body).await?;
        let resp = decode_init_producer_id_response(&raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("init producer error {}", resp.error_code)));
        }
        Ok((resp.producer_id, resp.producer_epoch))
    }

    pub async fn add_partitions(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        topic: &str,
        partition: i32,
    ) -> Result<()> {
        let body = encode_add_partitions_request(&xkafka_protocol::AddPartitionsToTxnRequest {
            transactional_id: transactional_id.into(),
            producer_id,
            producer_epoch: epoch,
            topics: vec![TxnTopic {
                name: topic.into(),
                partitions: vec![partition],
            }],
        });
        let raw = self.call(ADD_PARTITIONS_TO_TXN, V_ADD_PARTITIONS_TO_TXN, &body).await?;
        let resp = decode_add_partitions_response(&raw).map_err(|e| err(e.to_string()))?;
        for topic in resp.topics {
            for partition in topic.partitions {
                if partition.error_code != NONE {
                    return Err(err(format!("add partitions error {}", partition.error_code)));
                }
            }
        }
        Ok(())
    }

    pub async fn add_offsets(&mut self, transactional_id: &str, producer_id: i64, epoch: i16, group: &str) -> Result<()> {
        let body = encode_add_offsets_request(&xkafka_protocol::AddOffsetsToTxnRequest {
            transactional_id: transactional_id.into(),
            producer_id,
            producer_epoch: epoch,
            group_id: group.into(),
        });
        let raw = self.call(ADD_OFFSETS_TO_TXN, V_ADD_OFFSETS_TO_TXN, &body).await?;
        let resp = decode_simple_error(&raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("add offsets error {}", resp.error_code)));
        }
        Ok(())
    }

    pub async fn end_txn(&mut self, transactional_id: &str, producer_id: i64, epoch: i16, commit: bool) -> Result<()> {
        let body = encode_end_txn_request(&EndTxnRequest {
            transactional_id: transactional_id.into(),
            producer_id,
            producer_epoch: epoch,
            committed: commit,
        });
        let raw = self.call(END_TXN, V_END_TXN, &body).await?;
        let resp = decode_simple_error(&raw).map_err(|e| err(e.to_string()))?;
        if resp.error_code != NONE {
            return Err(err(format!("end txn error {}", resp.error_code)));
        }
        Ok(())
    }

    pub async fn txn_commit_offsets(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        group: &str,
        generation: i32,
        member_id: &str,
        offsets: &[(String, i32, i64)],
    ) -> Result<()> {
        let commit = offset_commit(group, generation, member_id, offsets);
        let body = encode_txn_offset_commit_request(&TxnOffsetCommitRequest {
            transactional_id: transactional_id.into(),
            group_id: commit.group_id,
            producer_id,
            producer_epoch: epoch,
            generation_id: commit.generation_id,
            member_id: commit.member_id,
            group_instance_id: None,
            topics: commit.topics,
        });
        let raw = self.call(TXN_OFFSET_COMMIT, V_TXN_OFFSET_COMMIT, &body).await?;
        let resp = decode_txn_offset_commit_response(&raw).map_err(|e| err(e.to_string()))?;
        for topic in resp.topics {
            for partition in topic.partitions {
                if partition.error_code != NONE {
                    return Err(err(format!("txn offset commit error {}", partition.error_code)));
                }
            }
        }
        Ok(())
    }

    /// One request/response exchange on this connection (raw form;
    /// typed wrappers and tests use it).
    pub async fn call(&mut self, api: i16, version: i16, body: &[u8]) -> Result<Vec<u8>> {
        let correlation = self.correlation;
        self.correlation = self.correlation.wrapping_add(1);
        let header = encode_request_header(&RequestHeader {
            api_key: api,
            api_version: version,
            correlation_id: correlation,
            client_id: Some(self.client_id.clone()),
        });
        let mut payload = header;
        payload.extend_from_slice(body);
        let framed = frame(&payload);
        if let Err(first) = self.stream.write_all(&framed).await {
            // The bootstrap broker can die under us (failover tests kill it).
            // A failed write means the request never reached the server, so
            // reconnecting and retrying once cannot duplicate it.
            let stream = TcpStream::connect(&self.addr).await;
            match stream {
                Ok(stream) => {
                    self.stream = Box::new(stream);
                    self.stream
                        .write_all(&framed)
                        .await
                        .map_err(|e| err(format!("retry after {first}: {e}")))?;
                }
                Err(reconnect) => {
                    return Err(err(format!("{first}; reconnect: {reconnect}")));
                }
            }
        }
        let response = read_frame(&mut self.stream).await?;
        let (got, body) = decode_response_body(api, version, &response).map_err(|e| err(e.to_string()))?;
        if got != correlation {
            return Err(err(format!("correlation {got} != {correlation}")));
        }
        Ok(body.to_vec())
    }

    async fn send_only(&mut self, api: i16, version: i16, body: &[u8]) -> Result<()> {
        let correlation = self.correlation;
        self.correlation = self.correlation.wrapping_add(1);
        let header = encode_request_header(&RequestHeader {
            api_key: api,
            api_version: version,
            correlation_id: correlation,
            client_id: Some(self.client_id.clone()),
        });
        let mut payload = header;
        payload.extend_from_slice(body);
        self.stream
            .write_all(&frame(&payload))
            .await
            .map_err(|e| err(e.to_string()))
    }
}

fn offset_commit(group: &str, generation: i32, member_id: &str, offsets: &[(String, i32, i64)]) -> OffsetCommitRequest {
    let mut topics: BTreeMap<String, Vec<OffsetCommitPartition>> = BTreeMap::new();
    for (topic, partition, offset) in offsets {
        topics.entry(topic.clone()).or_default().push(OffsetCommitPartition {
            partition_index: *partition,
            committed_offset: *offset,
            committed_leader_epoch: -1,
            metadata: None,
        });
    }
    OffsetCommitRequest {
        group_id: group.into(),
        generation_id: generation,
        member_id: member_id.into(),
        group_instance_id: None,
        topics: topics
            .into_iter()
            .map(|(name, partitions)| OffsetCommitTopic { name, partitions })
            .collect(),
    }
}

fn batch_for(values: &[&[u8]], producer_id: i64, epoch: i16, sequence: i32, transactional: bool) -> RecordBatch {
    let records = values
        .iter()
        .enumerate()
        .map(|(index, value)| Record {
            timestamp_delta: 0,
            offset_delta: index as i32,
            key: None,
            value: Some(value.to_vec()),
            headers: Vec::new(),
        })
        .collect();
    let mut batch = RecordBatch::new(records);
    batch.producer_id = producer_id;
    batch.producer_epoch = epoch;
    batch.base_sequence = sequence;
    if transactional {
        batch.attributes |= 0x10;
    }
    batch
}

async fn read_frame<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> Result<Vec<u8>> {
    let mut size_buf = [0u8; 4];
    stream.read_exact(&mut size_buf).await.map_err(|e| err(e.to_string()))?;
    let size = i32::from_be_bytes(size_buf);
    if size < 0 || size > MAX_FRAME {
        return Err(err(format!("response size {size}")));
    }
    let mut buf = vec![0u8; size as usize];
    stream.read_exact(&mut buf).await.map_err(|e| err(e.to_string()))?;
    Ok(buf)
}

pub fn record_values(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for batch in batches {
        if batch.is_control() {
            continue;
        }
        for record in &batch.records {
            if let Some(value) = &record.value {
                out.push(value.clone());
            }
        }
    }
    out
}

pub struct Consumer {
    client: Client,
    group: String,
    topics: Vec<String>,
    member_id: String,
    /// KIP-345 static identity. When set, joins carry the instance id and a
    /// restart reclaims the previous slot instead of adding a member.
    instance: Option<String>,
    generation: i32,
    joined: bool,
    assignment: Vec<(String, i32)>,
    positions: BTreeMap<(String, i32), i64>,
    /// Bootstrap address plus every broker seen in a metadata response. When
    /// the current connection's broker dies (coordinator failover kills it in
    /// tests), `ensure` rotates to another endpoint from this list.
    endpoints: Vec<String>,
}

impl Consumer {
    pub fn new(client: Client, group: impl Into<String>, topics: Vec<String>) -> Self {
        let endpoints = vec![client.addr().to_string()];
        Self {
            client,
            group: group.into(),
            topics,
            member_id: String::new(),
            instance: None,
            generation: -1,
            joined: false,
            assignment: Vec::new(),
            positions: BTreeMap::new(),
            endpoints,
        }
    }

    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    /// Adopt a static identity (KIP-345 `group.instance.id`).
    pub fn with_instance(mut self, instance: impl Into<String>) -> Self {
        self.instance = Some(instance.into());
        self
    }

    pub fn generation(&self) -> i32 {
        self.generation
    }

    pub fn assignment(&self) -> &[(String, i32)] {
        &self.assignment
    }

    /// Fetch every assigned partition concurrently and return the record
    /// values. One metadata call resolves all leaders; each partition then
    /// fetches on its own short-lived connection (`Client` multiplexes one
    /// request at a time, so sharing the consumer's connection would serialize
    /// the round again). Start offsets come from the local cache, with cache
    /// misses resolved in parallel. If any partition errors, the whole poll
    /// fails and no position advances, so a half-consumed round can never be
    /// committed.
    pub async fn poll(&mut self) -> Result<Vec<Vec<u8>>> {
        self.ensure().await?;
        let assignment = self.assignment.clone();
        if assignment.is_empty() {
            return Ok(Vec::new());
        }
        let topics: Vec<String> = assignment.iter().map(|(topic, _)| topic.clone()).collect();
        let meta = self.client.metadata(Some(topics)).await?;
        // Track every live endpoint the cluster advertises so a later poll can
        // rotate off a broker that dies mid-session.
        for broker in &meta.brokers {
            let endpoint = format!("{}:{}", broker.host, broker.port);
            if !self.endpoints.contains(&endpoint) {
                self.endpoints.push(endpoint);
            }
        }
        let mut leaders: BTreeMap<(String, i32), String> = BTreeMap::new();
        for topic in &meta.topics {
            if topic.error_code != NONE {
                return Err(err(format!("metadata error {}", topic.error_code)));
            }
            let name = topic.name.clone().ok_or_else(|| err("metadata topic without name"))?;
            for part in &topic.partitions {
                if part.error_code != NONE {
                    return Err(err(format!("metadata partition error {}", part.error_code)));
                }
                let broker = meta
                    .brokers
                    .iter()
                    .find(|broker| broker.node_id == part.leader_id)
                    .ok_or_else(|| err(format!("missing broker {}", part.leader_id)))?;
                leaders.insert(
                    (name.clone(), part.partition_index),
                    format!("{}:{}", broker.host, broker.port),
                );
            }
        }

        let mut starts: Vec<((String, i32), i64)> = Vec::new();
        let mut missing: Vec<(String, i32)> = Vec::new();
        for key in &assignment {
            match self.positions.get(key) {
                Some(offset) => starts.push((key.clone(), *offset)),
                None => missing.push(key.clone()),
            }
        }
        if !missing.is_empty() {
            let group = self.group.clone();
            let bootstrap = self.client.addr.clone();
            let mut set = tokio::task::JoinSet::new();
            for key in missing {
                let group = group.clone();
                let bootstrap = bootstrap.clone();
                set.spawn(async move {
                    let mut client = Client::connect(&bootstrap).await?;
                    let committed = client.fetch_offset(&group, &key.0, key.1).await?;
                    let offset = if committed >= 0 {
                        committed
                    } else {
                        client.list_offsets(&key.0, key.1, EARLIEST_TIMESTAMP).await?
                    };
                    Ok::<_, ClientError>((key, offset))
                });
            }
            while let Some(joined) = set.join_next().await {
                let (key, offset) = joined.map_err(|e| err(e.to_string()))??;
                self.positions.insert(key.clone(), offset);
                starts.push((key, offset));
            }
        }

        let mut set = tokio::task::JoinSet::new();
        for ((topic, partition), offset) in starts {
            let leader = leaders
                .get(&(topic.clone(), partition))
                .cloned()
                .ok_or_else(|| err(format!("no leader for {topic}-{partition}")))?;
            set.spawn(async move {
                let mut client = Client::connect(&leader).await?;
                let (batches, _) = client
                    .fetch_here(&topic, partition, offset, ISOLATION_READ_UNCOMMITTED, 1024 * 1024)
                    .await?;
                let mut values = Vec::new();
                let mut next = offset;
                for batch in &batches {
                    if batch.is_control() {
                        next = next.max(batch.next_offset());
                        continue;
                    }
                    for record in &batch.records {
                        let record_offset = batch.base_offset + i64::from(record.offset_delta);
                        if record_offset < offset {
                            continue;
                        }
                        if let Some(value) = &record.value {
                            values.push(value.clone());
                        }
                        next = next.max(record_offset + 1);
                    }
                }
                Ok::<_, ClientError>(((topic, partition), values, next))
            });
        }
        let mut out = Vec::new();
        let mut updates: Vec<((String, i32), i64)> = Vec::new();
        while let Some(joined) = set.join_next().await {
            let (key, values, next) = joined.map_err(|e| err(e.to_string()))??;
            out.extend(values);
            updates.push((key, next));
        }
        for ((topic, partition), next) in updates {
            self.positions.insert((topic, partition), next);
        }
        Ok(out)
    }

    pub async fn commit(&mut self) -> Result<()> {
        let offsets: Vec<(String, i32, i64)> = self
            .positions
            .iter()
            .map(|((topic, partition), offset)| (topic.clone(), *partition, *offset))
            .collect();
        if offsets.is_empty() {
            return Ok(());
        }
        self.client
            .commit(&self.group, self.generation, &self.member_id, &offsets)
            .await
    }

    async fn ensure(&mut self) -> Result<()> {
        if let Err(error) = self.ensure_inner().await {
            // The connection's broker may have died (a failover test kills the
            // bootstrap broker outright). Rotate to another known endpoint and
            // retry once; if that also fails the original error is the more
            // truthful one to surface.
            let original = error.to_string();
            self.rotate_endpoint().await;
            self.ensure_inner().await.map_err(|rotated| err(format!("{original} (after endpoint rotation: {rotated})")))
        } else {
            Ok(())
        }
    }

    async fn rotate_endpoint(&mut self) {
        for endpoint in self.endpoints.clone() {
            if endpoint == self.client.addr() {
                continue;
            }
            if let Ok(client) = Client::connect(&endpoint).await {
                self.client = client;
                return;
            }
        }
    }

    async fn ensure_inner(&mut self) -> Result<()> {
        if self.joined {
            let error = self
                .client
                .heartbeat_static(
                    &self.group,
                    self.generation,
                    &self.member_id,
                    self.instance.as_deref(),
                )
                .await?;
            if error == NONE {
                return Ok(());
            }
            if error != REBALANCE_IN_PROGRESS
                && error != ILLEGAL_GENERATION
                && error != UNKNOWN_MEMBER_ID
                && error != FENCED_INSTANCE_ID
            {
                return Err(err(format!("heartbeat error {error}")));
            }
            if error == UNKNOWN_MEMBER_ID {
                // The coordinator forgot us (it was promoted and rebuilt its
                // groups from the offsets log): rejoin with a fresh member id.
                self.member_id.clear();
            }
            self.joined = false;
            self.assignment.clear();
        }
        let subscription = encode_subscription(&Subscription {
            topics: self.topics.clone(),
            generation_id: self.generation.max(0),
            owned: Vec::new(),
        });
        for _ in 0..10 {
            let joined = self
                .client
                .join_group_static(&self.group, &self.member_id, self.instance.as_deref(), &subscription)
                .await?;
            if joined.error_code == MEMBER_ID_REQUIRED {
                self.member_id = joined.member_id;
                continue;
            }
            if joined.error_code == REBALANCE_IN_PROGRESS {
                tokio::time::sleep(Duration::from_millis(30)).await;
                continue;
            }
            if joined.error_code != NONE {
                return Err(err(format!("join error {}", joined.error_code)));
            }
            self.member_id = joined.member_id.clone();
            self.generation = joined.generation_id;
            let assignments = if joined.leader == self.member_id {
                self.plan_assignments(&joined).await?
            } else {
                Vec::new()
            };
            let raw = self
                .client
                .sync_group(&self.group, self.generation, &self.member_id, assignments)
                .await?;
            let assignment = xkafka_protocol::decode_assignment(&raw).map_err(|e| err(e.to_string()))?;
            self.assignment = assignment
                .partitions
                .into_iter()
                .flat_map(|(topic, partitions)| partitions.into_iter().map(move |partition| (topic.clone(), partition)))
                .collect();
            self.joined = true;
            return Ok(());
        }
        Err(err("join did not settle"))
    }

    async fn plan_assignments(
        &mut self,
        joined: &xkafka_protocol::JoinGroupResponse,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let meta = self.client.metadata(Some(self.topics.clone())).await?;
        let mut counts: BTreeMap<String, Vec<i32>> = BTreeMap::new();
        for topic in meta.topics {
            let Some(name) = topic.name else { continue };
            if topic.error_code != NONE {
                continue;
            }
            let mut partitions: Vec<i32> = topic.partitions.iter().map(|partition| partition.partition_index).collect();
            partitions.sort_unstable();
            counts.insert(name, partitions);
        }
        let mut subs = Vec::new();
        for member in &joined.members {
            let sub = xkafka_protocol::decode_subscription(&member.metadata).map_err(|e| err(e.to_string()))?;
            subs.push((member.member_id.clone(), sub.topics));
        }
        subs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut per_member: BTreeMap<String, Vec<(String, Vec<i32>)>> = BTreeMap::new();
        for (topic, partitions) in counts {
            let mut interested: Vec<String> = subs
                .iter()
                .filter(|(_, topics)| topics.iter().any(|name| name == &topic))
                .map(|(id, _)| id.clone())
                .collect();
            interested.sort();
            if interested.is_empty() || partitions.is_empty() {
                continue;
            }
            let base = partitions.len() / interested.len();
            let extra = partitions.len() % interested.len();
            let mut at = 0;
            for (index, member) in interested.iter().enumerate() {
                let count = base + usize::from(index < extra);
                let slice = partitions[at..at + count].to_vec();
                at += count;
                if !slice.is_empty() {
                    per_member.entry(member.clone()).or_default().push((topic.clone(), slice));
                }
            }
        }
        let mut out = Vec::new();
        for member in &joined.members {
            let partitions = per_member.remove(&member.member_id).unwrap_or_default();
            out.push((
                member.member_id.clone(),
                encode_assignment(&Assignment { partitions }),
            ));
        }
        Ok(out)
    }
}

pub use xkafka_protocol::{
    ISOLATION_READ_COMMITTED as READ_COMMITTED, ISOLATION_READ_UNCOMMITTED as READ_UNCOMMITTED,
    LATEST_TIMESTAMP, NOT_ENOUGH_REPLICAS,
};
