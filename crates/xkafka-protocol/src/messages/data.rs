use uuid::Uuid;

use super::{finish, read_compact_i32s, unsupported, write_compact_i32s};
use crate::api::{self, supported_apis};
use crate::codec::{
    self, write_array_len, write_bool, write_compact_array_len, write_compact_nullable_string,
    write_compact_string, write_i16, write_i32, write_i64, write_i8, write_compact_nullable_bytes,
    write_bytes,
    write_nullable_string, write_string, write_tags, write_uuid, Decoder, Result,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiVersionsRequest {
    pub client_software_name: String,
    pub client_software_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiVersionsResponse {
    pub error_code: i16,
    pub api_keys: Vec<(i16, i16, i16)>,
    pub throttle_ms: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslHandshakeRequest {
    pub mechanism: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslHandshakeResponse {
    pub error_code: i16,
    pub mechanisms: Vec<String>,
}

/// SASL/PLAIN handshake (api 17, v1 — not flexible).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsPartition {
    pub partition: i32,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsTopic {
    pub name: String,
    pub partitions: Vec<DeleteRecordsPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsRequest {
    pub topics: Vec<DeleteRecordsTopic>,
    pub timeout_ms: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsResponsePartition {
    pub partition: i32,
    pub low_watermark: i64,
    pub error_code: i16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsResponseTopic {
    pub name: String,
    pub partitions: Vec<DeleteRecordsResponsePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsResponse {
    pub throttle_ms: i32,
    pub topics: Vec<DeleteRecordsResponseTopic>,
}

/// DeleteRecords (api 21, v0 — not flexible).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeClusterRequest {
    pub include_cluster_authorized_operations: bool,
    pub endpoint_type: i8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeClusterBroker {
    pub broker_id: i32,
    pub host: String,
    pub port: i32,    pub rack: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeClusterResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub endpoint_type: i8,
    pub controller_id: i32,
    pub brokers: Vec<DescribeClusterBroker>,
    pub cluster_authorized_operations: i32,
    pub cluster_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReassignPartition {
    pub index: i32,
    pub replicas: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReassignTopic {
    pub name: String,
    pub partitions: Vec<AlterReassignPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReassignPartitionsRequest {
    pub timeout_ms: i32,
    pub topics: Vec<AlterReassignTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReassignResult {
    pub name: String,
    pub index: i32,
    pub error_code: i16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReassignPartitionsResponse {
    pub throttle_ms: i32,
    pub results: Vec<AlterReassignResult>,
}

/// AlterReassignPartitions (api 45, v0 — xkafka subset: target replica
/// lists per partition; no directory-move fields).
pub fn encode_alter_reassign_partitions_request(
    version: i16,
    req: &AlterReassignPartitionsRequest,
) -> Result<Vec<u8>> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_i32(&mut out, req.timeout_ms);
    write_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_string(&mut out, &topic.name);
        write_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.index);
            write_array_len(&mut out, partition.replicas.len());
            for replica in &partition.replicas {
                write_i32(&mut out, *replica);
            }
        }
    }
    Ok(out)
}

pub fn decode_alter_reassign_partitions_request(
    version: i16,
    buf: &[u8],
) -> Result<AlterReassignPartitionsRequest> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let timeout_ms = dec.read_i32()?;
    let topic_count = dec.read_array_len()?;
    let mut topics = Vec::new();
    for _ in 0..topic_count {
        let name = dec.read_string()?;
        let partition_count = dec.read_array_len()?;
        let mut partitions = Vec::new();
        for _ in 0..partition_count {
            let index = dec.read_i32()?;
            let replica_count = dec.read_array_len()?;
            let mut replicas = Vec::with_capacity(replica_count);
            for _ in 0..replica_count {
                replicas.push(dec.read_i32()?);
            }
            partitions.push(AlterReassignPartition { index, replicas });
        }
        topics.push(AlterReassignTopic { name, partitions });
    }
    finish(&dec)?;
    Ok(AlterReassignPartitionsRequest { timeout_ms, topics })
}

pub fn encode_alter_reassign_partitions_response(
    version: i16,
    resp: &AlterReassignPartitionsResponse,
) -> Result<Vec<u8>> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_array_len(&mut out, resp.results.len());
    for result in &resp.results {
        write_string(&mut out, &result.name);
        write_i32(&mut out, result.index);
        write_i16(&mut out, result.error_code);
    }
    Ok(out)
}

pub fn decode_alter_reassign_partitions_response(
    version: i16,
    buf: &[u8],
) -> Result<AlterReassignPartitionsResponse> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let count = dec.read_array_len()?;
    let mut results = Vec::with_capacity(count);
    for _ in 0..count {
        let name = dec.read_string()?;
        let index = dec.read_i32()?;
        let error_code = dec.read_i16()?;
        results.push(AlterReassignResult { name, index, error_code });
    }
    finish(&dec)?;
    Ok(AlterReassignPartitionsResponse { throttle_ms, results })
}

/// DescribeCluster (api 60, v0 — not flexible).
pub fn encode_describe_cluster_request(version: i16, req: &DescribeClusterRequest) -> Result<Vec<u8>> {
    if !(0..=4).contains(&version) {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_bool(&mut out, req.include_cluster_authorized_operations);
    if version >= 1 {
        write_i8(&mut out, req.endpoint_type);
    }
    write_tags(&mut out);
    Ok(out)
}

#[cfg(test)]
mod describe_cluster_v3_v4_wire_tests {
    use super::*;

    fn v4_request_body() -> Vec<u8> {
        // Official flexible body: int8 include=false, int8 endpoint_type=2
        // (broker), empty tagged section.
        vec![0x00, 0x02, 0x00]
    }

    #[test]
    fn v4_flexible_request_decodes() {
        let req = decode_describe_cluster_request(4, &v4_request_body())
            .expect("v4 flexible body decodes");
        assert!(!req.include_cluster_authorized_operations);
        assert_eq!(req.endpoint_type, 2);
    }

    #[test]
    fn v3_flexible_request_decodes() {
        let req = decode_describe_cluster_request(3, &v4_request_body())
            .expect("v3 flexible body decodes");
        assert_eq!(req.endpoint_type, 2);
    }

    #[test]
    fn v4_response_encodes_flexible() {
        let resp = DescribeClusterResponse {
            throttle_ms: 0,
            error_code: 0,
            error_message: None,
            endpoint_type: 2,
            cluster_id: "demo".into(),
            controller_id: 1,
            brokers: vec![DescribeClusterBroker {
                broker_id: 1,
                host: "127.0.0.1".into(),
                port: 9092,
                rack: None,
            }],
            cluster_authorized_operations: -1,
        };
        let bytes = encode_describe_cluster_response(4, &resp).expect("v4 encodes");
        // Flexible body: trailing tag byte, compact array count (1 => 0x02),
        // and cluster_id always present.
        assert_eq!(*bytes.last().unwrap(), 0x00, "trailing tags: {bytes:02x?}");
        assert!(bytes.contains(&0x02), "compact array count: {bytes:02x?}");
        // v0 shares the flexible body; only the header differs.
        let v0 = encode_describe_cluster_response(0, &resp).expect("v0 encodes");
        assert_eq!(*v0.last().unwrap(), 0x00, "v0 also ends in tags: {v0:02x?}");
        // and v0 carries no endpoint byte: same cluster_id position shifts.
        assert_ne!(v0.len(), bytes.len(), "v0 drops the endpoint byte");
    }
}

mod describe_cluster_v0_wire_tests {
    use super::*;

    #[test]
    fn v0_empty_body_is_the_standard_form() {
        // Real Kafka's DescribeCluster v0 request has NO fields; the
        // official clients send an empty body. This must decode.
        let req = decode_describe_cluster_request(0, &[]).expect("empty v0 body decodes");
        assert!(!req.include_cluster_authorized_operations);
    }

    #[test]
    fn v0_with_legacy_bool_still_decodes() {
        // xkafka's own client historically sent the v1 flag byte inside
        // v0; keep accepting it so old binaries stay connected.
        let req = decode_describe_cluster_request(0, &[1]).expect("legacy 1-byte body decodes");
        assert!(req.include_cluster_authorized_operations);
    }
}

pub fn decode_describe_cluster_request(version: i16, buf: &[u8]) -> Result<DescribeClusterRequest> {
    if !(0..=4).contains(&version) {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let include_cluster_authorized_operations = if dec.remaining() >= 1 {
        dec.read_bool()?
    } else {
        false
    };
    let endpoint_type = if version >= 1 && dec.remaining() >= 1 {
        dec.read_i8()?
    } else {
        2 // broker endpoints (KIP-919), xkafka serves both on one port
    };
    if dec.remaining() > 0 {
        dec.read_tagged_fields()?;
    }
    finish(&dec)?;
    Ok(DescribeClusterRequest {
        include_cluster_authorized_operations,
        endpoint_type,
    })
}

pub fn encode_describe_cluster_response(version: i16, resp: &DescribeClusterResponse) -> Result<Vec<u8>> {
    if !(0..=4).contains(&version) {
        return Err(unsupported(version));
    }
    // The body schema is flexible at every version (KIP-482 style message
    // born flexible); only the header turns flexible at v3.
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_compact_nullable_string(&mut out, resp.error_message.as_deref());
    if version >= 1 {
        write_i8(&mut out, resp.endpoint_type);
    }
    write_compact_string(&mut out, &resp.cluster_id);
    write_i32(&mut out, resp.controller_id);
    write_compact_array_len(&mut out, resp.brokers.len());
    for broker in &resp.brokers {
        write_i32(&mut out, broker.broker_id);
        write_compact_string(&mut out, &broker.host);
        write_i32(&mut out, broker.port);
        write_compact_nullable_string(&mut out, broker.rack.as_deref());
        // Every element of a compact array carries its own tagged section.
        write_tags(&mut out);
    }
    write_i32(&mut out, resp.cluster_authorized_operations);
    write_tags(&mut out);
    Ok(out)
}

pub fn decode_describe_cluster_response(version: i16, buf: &[u8]) -> Result<DescribeClusterResponse> {
    if !(0..=4).contains(&version) {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let error_code = dec.read_i16()?;
    let error_message = dec.read_compact_nullable_string()?;
    let endpoint_type = if version >= 1 {
        dec.read_i8()?
    } else {
        2
    };
    let cluster_id = dec.read_compact_string()?;
    let controller_id = dec.read_i32()?;
    let len = dec.read_compact_array_len()?;
    let mut brokers = Vec::with_capacity(len);
    for _ in 0..len {
        let broker_id = dec.read_i32()?;
        let host = dec.read_compact_string()?;
        let port = dec.read_i32()?;
        let rack = dec.read_compact_nullable_string()?;
        dec.read_tagged_fields()?;
        brokers.push(DescribeClusterBroker { broker_id, host, port, rack });
    }
    let cluster_authorized_operations = dec.read_i32()?;
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(DescribeClusterResponse {
        throttle_ms,
        error_code,
        error_message,
        endpoint_type,
        cluster_id,
        controller_id,
        brokers,
        cluster_authorized_operations,
    })
}

pub fn encode_delete_records_request(version: i16, req: &DeleteRecordsRequest) -> Result<Vec<u8>> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_string(&mut out, &topic.name);
        write_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition);
            write_i64(&mut out, partition.offset);
        }
    }
    write_i32(&mut out, req.timeout_ms);
    Ok(out)
}

pub fn decode_delete_records_request(version: i16, buf: &[u8]) -> Result<DeleteRecordsRequest> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let topic_len = dec.read_array_len()?;
    let mut topics = Vec::with_capacity(topic_len);
    for _ in 0..topic_len {
        let name = dec.read_string()?;
        let partition_len = dec.read_array_len()?;
        let mut partitions = Vec::with_capacity(partition_len);
        for _ in 0..partition_len {
            let partition = dec.read_i32()?;
            let offset = dec.read_i64()?;
            partitions.push(DeleteRecordsPartition { partition, offset });
        }
        topics.push(DeleteRecordsTopic { name, partitions });
    }
    let timeout_ms = dec.read_i32()?;
    finish(&dec)?;
    Ok(DeleteRecordsRequest { topics, timeout_ms })
}

pub fn encode_delete_records_response(version: i16, resp: &DeleteRecordsResponse) -> Result<Vec<u8>> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_string(&mut out, &topic.name);
        write_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition);
            write_i64(&mut out, partition.low_watermark);
            write_i16(&mut out, partition.error_code);
        }
    }
    Ok(out)
}

pub fn decode_delete_records_response(version: i16, buf: &[u8]) -> Result<DeleteRecordsResponse> {
    if version != 0 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let topic_len = dec.read_array_len()?;
    let mut topics = Vec::with_capacity(topic_len);
    for _ in 0..topic_len {
        let name = dec.read_string()?;
        let partition_len = dec.read_array_len()?;
        let mut partitions = Vec::with_capacity(partition_len);
        for _ in 0..partition_len {
            let partition = dec.read_i32()?;
            let low_watermark = dec.read_i64()?;
            let error_code = dec.read_i16()?;
            partitions.push(DeleteRecordsResponsePartition { partition, low_watermark, error_code });
        }
        topics.push(DeleteRecordsResponseTopic { name, partitions });
    }
    finish(&dec)?;
    Ok(DeleteRecordsResponse { throttle_ms, topics })
}

pub fn encode_sasl_handshake_request(version: i16, req: &SaslHandshakeRequest) -> Result<Vec<u8>> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_string(&mut out, &req.mechanism);
    Ok(out)
}

pub fn decode_sasl_handshake_request(version: i16, buf: &[u8]) -> Result<SaslHandshakeRequest> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let mechanism = dec.read_string()?;
    finish(&dec)?;
    Ok(SaslHandshakeRequest { mechanism })
}

pub fn encode_sasl_handshake_response(version: i16, resp: &SaslHandshakeResponse) -> Result<Vec<u8>> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_i16(&mut out, resp.error_code);
    write_array_len(&mut out, resp.mechanisms.len());
    for mechanism in &resp.mechanisms {
        write_string(&mut out, mechanism);
    }
    Ok(out)
}

pub fn decode_sasl_handshake_response(version: i16, buf: &[u8]) -> Result<SaslHandshakeResponse> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let error_code = dec.read_i16()?;
    let len = dec.read_array_len()?;
    let mut mechanisms = Vec::with_capacity(len);
    for _ in 0..len {
        mechanisms.push(dec.read_string()?);
    }
    finish(&dec)?;
    Ok(SaslHandshakeResponse { error_code, mechanisms })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslAuthenticateRequest {
    pub auth_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslAuthenticateResponse {
    pub error_code: i16,
    pub error_message: Option<String>,
    /// Server-to-client SASL payload (SCRAM server-first / server-final).
    /// Empty for PLAIN.
    pub auth_bytes: Vec<u8>,
    pub session_lifetime_ms: i64,
}

/// SASL token exchange (api 36, v1 — not flexible; v0 lacks error_message).
pub fn encode_sasl_authenticate_request(version: i16, req: &SaslAuthenticateRequest) -> Result<Vec<u8>> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    codec::write_bytes(&mut out, &req.auth_bytes);
    Ok(out)
}

pub fn decode_sasl_authenticate_request(version: i16, buf: &[u8]) -> Result<SaslAuthenticateRequest> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let auth_bytes = dec.read_bytes()?;
    finish(&dec)?;
    Ok(SaslAuthenticateRequest { auth_bytes })
}

pub fn encode_sasl_authenticate_response(version: i16, resp: &SaslAuthenticateResponse) -> Result<Vec<u8>> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_i16(&mut out, resp.error_code);
    write_nullable_string(&mut out, resp.error_message.as_deref());
    write_bytes(&mut out, &resp.auth_bytes);
    write_i64(&mut out, resp.session_lifetime_ms);
    Ok(out)
}

pub fn decode_sasl_authenticate_response(version: i16, buf: &[u8]) -> Result<SaslAuthenticateResponse> {
    if version != 1 {
        return Err(unsupported(version));
    }
    let mut dec = Decoder::new(buf);
    let error_code = dec.read_i16()?;
    let error_message = dec.read_nullable_string()?;
    let auth_bytes = dec.read_bytes()?;
    let session_lifetime_ms = dec.read_i64()?;
    finish(&dec)?;
    Ok(SaslAuthenticateResponse { error_code, error_message, auth_bytes, session_lifetime_ms })
}

pub fn encode_api_versions_request(version: i16, req: &ApiVersionsRequest) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    if version >= 3 {
        write_compact_string(&mut out, &req.client_software_name);
        write_compact_string(&mut out, &req.client_software_version);
        write_tags(&mut out);
    } else if !(0..=2).contains(&version) {
        return Err(unsupported(version));
    }
    Ok(out)
}

pub fn decode_api_versions_request(version: i16, buf: &[u8]) -> Result<ApiVersionsRequest> {
    let mut dec = Decoder::new(buf);
    let (name, software) = if version >= 3 {
        if version > 3 {
            return Err(unsupported(version));
        }
        let name = dec.read_compact_string()?;
        let software = dec.read_compact_string()?;
        dec.read_tagged_fields()?;
        (name, software)
    } else if (0..=2).contains(&version) {
        (String::new(), String::new())
    } else {
        return Err(unsupported(version));
    };
    finish(&dec)?;
    Ok(ApiVersionsRequest {
        client_software_name: name,
        client_software_version: software,
    })
}

pub fn encode_api_versions_response(version: i16, resp: &ApiVersionsResponse) -> Result<Vec<u8>> {
    if !(0..=3).contains(&version) {
        return Err(unsupported(version));
    }
    let mut out = Vec::new();
    write_i16(&mut out, resp.error_code);
    if version >= 3 {
        write_compact_array_len(&mut out, resp.api_keys.len());
        for (key, min, max) in &resp.api_keys {
            write_i16(&mut out, *key);
            write_i16(&mut out, *min);
            write_i16(&mut out, *max);
            write_tags(&mut out);
        }
        write_i32(&mut out, resp.throttle_ms);
        write_tags(&mut out);
    } else {
        codec::write_array_len(&mut out, resp.api_keys.len());
        for (key, min, max) in &resp.api_keys {
            write_i16(&mut out, *key);
            write_i16(&mut out, *min);
            write_i16(&mut out, *max);
        }
        if version >= 1 {
            write_i32(&mut out, resp.throttle_ms);
        }
    }
    Ok(out)
}

pub fn decode_api_versions_response(version: i16, buf: &[u8]) -> Result<ApiVersionsResponse> {
    let mut dec = Decoder::new(buf);
    let error_code = dec.read_i16()?;
    let api_keys = if version >= 3 {
        let n = dec.read_compact_array_len()?;
        let mut keys = Vec::with_capacity(n);
        for _ in 0..n {
            let key = dec.read_i16()?;
            let min = dec.read_i16()?;
            let max = dec.read_i16()?;
            dec.read_tagged_fields()?;
            keys.push((key, min, max));
        }
        keys
    } else {
        let n = dec.read_array_len()?;
        let mut keys = Vec::with_capacity(n);
        for _ in 0..n {
            keys.push((dec.read_i16()?, dec.read_i16()?, dec.read_i16()?));
        }
        keys
    };
    let throttle_ms = if version >= 1 { dec.read_i32()? } else { 0 };
    if version >= 3 {
        dec.read_tagged_fields()?;
    }
    finish(&dec)?;
    Ok(ApiVersionsResponse {
        error_code,
        api_keys,
        throttle_ms,
    })
}

pub fn broker_api_versions() -> ApiVersionsResponse {
    ApiVersionsResponse {
        error_code: api::NONE,
        api_keys: supported_apis(),
        throttle_ms: 0,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRequest {
    pub transactional_id: Option<String>,
    pub acks: i16,
    pub timeout_ms: i32,
    pub topics: Vec<ProduceTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceTopic {
    pub name: String,
    pub partitions: Vec<ProducePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducePartition {
    pub index: i32,
    pub records: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResponse {
    pub topics: Vec<ProduceResponseTopic>,
    pub throttle_ms: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResponseTopic {
    pub name: String,
    pub partitions: Vec<ProduceResponsePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResponsePartition {
    pub index: i32,
    pub error_code: i16,
    pub base_offset: i64,
    pub log_append_time_ms: i64,
    pub log_start_offset: i64,
    pub error_message: Option<String>,
}

pub fn encode_produce_request(req: &ProduceRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_nullable_string(&mut out, req.transactional_id.as_deref());
    write_i16(&mut out, req.acks);
    write_i32(&mut out, req.timeout_ms);
    write_compact_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.index);
            write_compact_nullable_bytes(&mut out, partition.records.as_deref());
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_produce_request(buf: &[u8]) -> Result<ProduceRequest> {
    let mut dec = Decoder::new(buf);
    let transactional_id = dec.read_compact_nullable_string()?;
    let acks = dec.read_i16()?;
    let timeout_ms = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            let index = dec.read_i32()?;
            let records = dec.read_compact_nullable_bytes()?;
            dec.read_tagged_fields()?;
            partitions.push(ProducePartition { index, records });
        }
        dec.read_tagged_fields()?;
        topics.push(ProduceTopic { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(ProduceRequest {
        transactional_id,
        acks,
        timeout_ms,
        topics,
    })
}

pub fn encode_produce_response(resp: &ProduceResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.index);
            write_i16(&mut out, partition.error_code);
            write_i64(&mut out, partition.base_offset);
            write_i64(&mut out, partition.log_append_time_ms);
            write_i64(&mut out, partition.log_start_offset);
            write_compact_array_len(&mut out, 0);
            write_compact_nullable_string(&mut out, partition.error_message.as_deref());
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_i32(&mut out, resp.throttle_ms);
    write_tags(&mut out);
    out
}

pub fn decode_produce_response(buf: &[u8]) -> Result<ProduceResponse> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            let index = dec.read_i32()?;
            let error_code = dec.read_i16()?;
            let base_offset = dec.read_i64()?;
            let log_append_time_ms = dec.read_i64()?;
            let log_start_offset = dec.read_i64()?;
            let errors = dec.read_compact_array_len()?;
            for _ in 0..errors {
                let _batch = dec.read_i32()?;
                let _msg = dec.read_compact_nullable_string()?;
                dec.read_tagged_fields()?;
            }
            let error_message = dec.read_compact_nullable_string()?;
            dec.read_tagged_fields()?;
            partitions.push(ProduceResponsePartition {
                index,
                error_code,
                base_offset,
                log_append_time_ms,
                log_start_offset,
                error_message,
            });
        }
        dec.read_tagged_fields()?;
        topics.push(ProduceResponseTopic { name, partitions });
    }
    let throttle_ms = dec.read_i32()?;
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(ProduceResponse { topics, throttle_ms })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest {
    pub replica_id: i32,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
    pub session_id: i32,
    pub session_epoch: i32,
    pub topics: Vec<FetchTopic>,
    pub rack_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchTopic {
    pub name: String,
    pub partitions: Vec<FetchPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchPartition {
    pub partition: i32,
    pub current_leader_epoch: i32,
    pub fetch_offset: i64,
    pub last_fetched_epoch: i32,
    pub log_start_offset: i64,
    pub partition_max_bytes: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
    pub session_id: i32,
    pub topics: Vec<FetchResponseTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponseTopic {
    pub name: String,
    pub partitions: Vec<FetchResponsePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbortedTransaction {
    pub producer_id: i64,
    pub first_offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponsePartition {
    pub partition: i32,
    pub error_code: i16,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
    pub aborted: Vec<AbortedTransaction>,
    pub preferred_read_replica: i32,
    pub records: Option<Vec<u8>>,
}

pub fn encode_fetch_request(req: &FetchRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, req.replica_id);
    write_i32(&mut out, req.max_wait_ms);
    write_i32(&mut out, req.min_bytes);
    write_i32(&mut out, req.max_bytes);
    write_i8(&mut out, req.isolation_level);
    write_i32(&mut out, req.session_id);
    write_i32(&mut out, req.session_epoch);
    write_compact_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition);
            write_i32(&mut out, partition.current_leader_epoch);
            write_i64(&mut out, partition.fetch_offset);
            write_i32(&mut out, partition.last_fetched_epoch);
            write_i64(&mut out, partition.log_start_offset);
            write_i32(&mut out, partition.partition_max_bytes);
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_compact_array_len(&mut out, 0);
    write_compact_string(&mut out, &req.rack_id);
    write_tags(&mut out);
    out
}

pub fn decode_fetch_request(buf: &[u8]) -> Result<FetchRequest> {
    let mut dec = Decoder::new(buf);
    let replica_id = dec.read_i32()?;
    let max_wait_ms = dec.read_i32()?;
    let min_bytes = dec.read_i32()?;
    let max_bytes = dec.read_i32()?;
    let isolation_level = dec.read_i8()?;
    let session_id = dec.read_i32()?;
    let session_epoch = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(FetchPartition {
                partition: dec.read_i32()?,
                current_leader_epoch: dec.read_i32()?,
                fetch_offset: dec.read_i64()?,
                last_fetched_epoch: dec.read_i32()?,
                log_start_offset: dec.read_i64()?,
                partition_max_bytes: dec.read_i32()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(FetchTopic { name, partitions });
    }
    let forgotten = dec.read_compact_array_len()?;
    for _ in 0..forgotten {
        let _topic = dec.read_compact_string()?;
        let _parts = read_compact_i32s(&mut dec)?;
        dec.read_tagged_fields()?;
    }
    let rack_id = dec.read_compact_string()?;
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(FetchRequest {
        replica_id,
        max_wait_ms,
        min_bytes,
        max_bytes,
        isolation_level,
        session_id,
        session_epoch,
        topics,
        rack_id,
    })
}

pub fn encode_fetch_response(resp: &FetchResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_i32(&mut out, resp.session_id);
    write_compact_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition);
            write_i16(&mut out, partition.error_code);
            write_i64(&mut out, partition.high_watermark);
            write_i64(&mut out, partition.last_stable_offset);
            write_i64(&mut out, partition.log_start_offset);
            write_compact_array_len(&mut out, partition.aborted.len());
            for aborted in &partition.aborted {
                write_i64(&mut out, aborted.producer_id);
                write_i64(&mut out, aborted.first_offset);
                write_tags(&mut out);
            }
            write_i32(&mut out, partition.preferred_read_replica);
            write_compact_nullable_bytes(&mut out, partition.records.as_deref());
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_fetch_response(buf: &[u8]) -> Result<FetchResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let error_code = dec.read_i16()?;
    let session_id = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            let partition = dec.read_i32()?;
            let error_code = dec.read_i16()?;
            let high_watermark = dec.read_i64()?;
            let last_stable_offset = dec.read_i64()?;
            let log_start_offset = dec.read_i64()?;
            let a = dec.read_compact_nullable_array_len()?;
            let mut aborted = Vec::new();
            if let Some(a) = a {
                for _ in 0..a {
                    aborted.push(AbortedTransaction {
                        producer_id: dec.read_i64()?,
                        first_offset: dec.read_i64()?,
                    });
                    dec.read_tagged_fields()?;
                }
            }
            let preferred_read_replica = dec.read_i32()?;
            let records = dec.read_compact_nullable_bytes()?;
            dec.read_tagged_fields()?;
            partitions.push(FetchResponsePartition {
                partition,
                error_code,
                high_watermark,
                last_stable_offset,
                log_start_offset,
                aborted,
                preferred_read_replica,
                records,
            });
        }
        dec.read_tagged_fields()?;
        topics.push(FetchResponseTopic { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(FetchResponse {
        throttle_ms,
        error_code,
        session_id,
        topics,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataRequest {
    pub topics: Option<Vec<MetadataRequestTopic>>,
    pub allow_auto_topic_creation: bool,
    pub include_topic_authorized_operations: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataRequestTopic {
    pub topic_id: Uuid,
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataResponse {
    pub throttle_ms: i32,
    pub brokers: Vec<MetadataBroker>,
    pub cluster_id: Option<String>,
    pub controller_id: i32,
    pub topics: Vec<MetadataTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataBroker {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataTopic {
    pub error_code: i16,
    pub name: Option<String>,
    pub topic_id: Uuid,
    pub is_internal: bool,
    pub partitions: Vec<MetadataPartition>,
    pub topic_authorized_operations: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataPartition {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
    pub offline_replicas: Vec<i32>,
}

pub fn encode_metadata_request(req: &MetadataRequest) -> Vec<u8> {
    let mut out = Vec::new();
    match &req.topics {
        None => codec::write_unsigned_varint(&mut out, 0),
        Some(topics) => {
            write_compact_array_len(&mut out, topics.len());
            for topic in topics {
                write_uuid(&mut out, topic.topic_id);
                write_compact_nullable_string(&mut out, topic.name.as_deref());
                write_tags(&mut out);
            }
        }
    }
    write_bool(&mut out, req.allow_auto_topic_creation);
    write_bool(&mut out, req.include_topic_authorized_operations);
    write_tags(&mut out);
    out
}

pub fn decode_metadata_request(buf: &[u8]) -> Result<MetadataRequest> {
    let mut dec = Decoder::new(buf);
    let topics = match dec.read_compact_nullable_array_len()? {
        None => None,
        Some(n) => {
            let mut topics = Vec::with_capacity(n);
            for _ in 0..n {
                let topic_id = dec.read_uuid()?;
                let name = dec.read_compact_nullable_string()?;
                dec.read_tagged_fields()?;
                topics.push(MetadataRequestTopic { topic_id, name });
            }
            Some(topics)
        }
    };
    let allow_auto_topic_creation = dec.read_bool()?;
    let include_topic_authorized_operations = dec.read_bool()?;
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(MetadataRequest {
        topics,
        allow_auto_topic_creation,
        include_topic_authorized_operations,
    })
}

pub fn encode_metadata_response(resp: &MetadataResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_compact_array_len(&mut out, resp.brokers.len());
    for broker in &resp.brokers {
        write_i32(&mut out, broker.node_id);
        write_compact_string(&mut out, &broker.host);
        write_i32(&mut out, broker.port);
        write_compact_nullable_string(&mut out, broker.rack.as_deref());
        write_tags(&mut out);
    }
    write_compact_nullable_string(&mut out, resp.cluster_id.as_deref());
    write_i32(&mut out, resp.controller_id);
    write_compact_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_i16(&mut out, topic.error_code);
        write_compact_nullable_string(&mut out, topic.name.as_deref());
        write_uuid(&mut out, topic.topic_id);
        write_bool(&mut out, topic.is_internal);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i16(&mut out, partition.error_code);
            write_i32(&mut out, partition.partition_index);
            write_i32(&mut out, partition.leader_id);
            write_i32(&mut out, partition.leader_epoch);
            write_compact_i32s(&mut out, &partition.replica_nodes);
            write_compact_i32s(&mut out, &partition.isr_nodes);
            write_compact_i32s(&mut out, &partition.offline_replicas);
            write_tags(&mut out);
        }
        write_i32(&mut out, topic.topic_authorized_operations);
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_metadata_response(buf: &[u8]) -> Result<MetadataResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let b = dec.read_compact_array_len()?;
    let mut brokers = Vec::with_capacity(b);
    for _ in 0..b {
        brokers.push(MetadataBroker {
            node_id: dec.read_i32()?,
            host: dec.read_compact_string()?,
            port: dec.read_i32()?,
            rack: dec.read_compact_nullable_string()?,
        });
        dec.read_tagged_fields()?;
    }
    let cluster_id = dec.read_compact_nullable_string()?;
    let controller_id = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = dec.read_i16()?;
        let name = dec.read_compact_nullable_string()?;
        let topic_id = dec.read_uuid()?;
        let is_internal = dec.read_bool()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(MetadataPartition {
                error_code: dec.read_i16()?,
                partition_index: dec.read_i32()?,
                leader_id: dec.read_i32()?,
                leader_epoch: dec.read_i32()?,
                replica_nodes: read_compact_i32s(&mut dec)?,
                isr_nodes: read_compact_i32s(&mut dec)?,
                offline_replicas: read_compact_i32s(&mut dec)?,
            });
            dec.read_tagged_fields()?;
        }
        let topic_authorized_operations = dec.read_i32()?;
        dec.read_tagged_fields()?;
        topics.push(MetadataTopic {
            error_code,
            name,
            topic_id,
            is_internal,
            partitions,
            topic_authorized_operations,
        });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(MetadataResponse {
        throttle_ms,
        brokers,
        cluster_id,
        controller_id,
        topics,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsRequest {
    pub replica_id: i32,
    pub isolation_level: i8,
    pub topics: Vec<ListOffsetsTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsTopic {
    pub name: String,
    pub partitions: Vec<ListOffsetsPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsPartition {
    pub partition_index: i32,
    pub current_leader_epoch: i32,
    pub timestamp: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResponse {
    pub throttle_ms: i32,
    pub topics: Vec<ListOffsetsResponseTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResponseTopic {
    pub name: String,
    pub partitions: Vec<ListOffsetsResponsePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
    pub timestamp: i64,
    pub offset: i64,
    pub leader_epoch: i32,
}

pub fn encode_list_offsets_request(req: &ListOffsetsRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, req.replica_id);
    write_i8(&mut out, req.isolation_level);
    write_compact_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i32(&mut out, partition.current_leader_epoch);
            write_i64(&mut out, partition.timestamp);
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_list_offsets_request(buf: &[u8]) -> Result<ListOffsetsRequest> {
    let mut dec = Decoder::new(buf);
    let replica_id = dec.read_i32()?;
    let isolation_level = dec.read_i8()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(ListOffsetsPartition {
                partition_index: dec.read_i32()?,
                current_leader_epoch: dec.read_i32()?,
                timestamp: dec.read_i64()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(ListOffsetsTopic { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(ListOffsetsRequest {
        replica_id,
        isolation_level,
        topics,
    })
}

pub fn encode_list_offsets_response(resp: &ListOffsetsResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_compact_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i16(&mut out, partition.error_code);
            write_i64(&mut out, partition.timestamp);
            write_i64(&mut out, partition.offset);
            write_i32(&mut out, partition.leader_epoch);
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_list_offsets_response(buf: &[u8]) -> Result<ListOffsetsResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(ListOffsetsResponsePartition {
                partition_index: dec.read_i32()?,
                error_code: dec.read_i16()?,
                timestamp: dec.read_i64()?,
                offset: dec.read_i64()?,
                leader_epoch: dec.read_i32()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(ListOffsetsResponseTopic { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(ListOffsetsResponse { throttle_ms, topics })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTopicsRequest {
    pub topics: Vec<CreatableTopic>,
    pub timeout_ms: i32,
    pub validate_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatableTopic {
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub assignments: Vec<ReplicaAssignment>,
    pub configs: Vec<(String, Option<String>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaAssignment {
    pub partition_index: i32,
    pub broker_ids: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTopicsResponse {
    pub throttle_ms: i32,
    pub topics: Vec<CreatableTopicResult>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatableTopicResult {
    pub name: String,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub num_partitions: i32,
    pub replication_factor: i16,
}

pub fn encode_create_topics_request(req: &CreateTopicsRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_compact_string(&mut out, &topic.name);
        write_i32(&mut out, topic.num_partitions);
        write_i16(&mut out, topic.replication_factor);
        write_compact_array_len(&mut out, topic.assignments.len());
        for assignment in &topic.assignments {
            write_i32(&mut out, assignment.partition_index);
            write_compact_i32s(&mut out, &assignment.broker_ids);
            write_tags(&mut out);
        }
        write_compact_array_len(&mut out, topic.configs.len());
        for (name, value) in &topic.configs {
            write_compact_string(&mut out, name);
            write_compact_nullable_string(&mut out, value.as_deref());
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_i32(&mut out, req.timeout_ms);
    write_bool(&mut out, req.validate_only);
    write_tags(&mut out);
    out
}

pub fn decode_create_topics_request(buf: &[u8]) -> Result<CreateTopicsRequest> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let num_partitions = dec.read_i32()?;
        let replication_factor = dec.read_i16()?;
        let a = dec.read_compact_array_len()?;
        let mut assignments = Vec::with_capacity(a);
        for _ in 0..a {
            assignments.push(ReplicaAssignment {
                partition_index: dec.read_i32()?,
                broker_ids: read_compact_i32s(&mut dec)?,
            });
            dec.read_tagged_fields()?;
        }
        let c = dec.read_compact_array_len()?;
        let mut configs = Vec::with_capacity(c);
        for _ in 0..c {
            let key = dec.read_compact_string()?;
            let value = dec.read_compact_nullable_string()?;
            dec.read_tagged_fields()?;
            configs.push((key, value));
        }
        dec.read_tagged_fields()?;
        topics.push(CreatableTopic {
            name,
            num_partitions,
            replication_factor,
            assignments,
            configs,
        });
    }
    let timeout_ms = dec.read_i32()?;
    let validate_only = dec.read_bool()?;
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(CreateTopicsRequest {
        topics,
        timeout_ms,
        validate_only,
    })
}

pub fn encode_create_topics_response(resp: &CreateTopicsResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_compact_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_compact_string(&mut out, &topic.name);
        write_i16(&mut out, topic.error_code);
        write_compact_nullable_string(&mut out, topic.error_message.as_deref());
        write_i32(&mut out, topic.num_partitions);
        write_i16(&mut out, topic.replication_factor);
        // Empty list, not null. kafka-clients 3.9.1 NPEs when v5 returns partition counts and a null config array.
        write_compact_array_len(&mut out, 0);
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_create_topics_response(buf: &[u8]) -> Result<CreateTopicsResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let error_code = dec.read_i16()?;
        let error_message = dec.read_compact_nullable_string()?;
        let num_partitions = dec.read_i32()?;
        let replication_factor = dec.read_i16()?;
        if let Some(configs) = dec.read_compact_nullable_array_len()? {
            for _ in 0..configs {
                let _name = dec.read_compact_string()?;
                let _value = dec.read_compact_nullable_string()?;
                let _read_only = dec.read_bool()?;
                let _source = dec.read_i8()?;
                let _sensitive = dec.read_bool()?;
                dec.read_tagged_fields()?;
            }
        }
        dec.read_tagged_fields()?;
        topics.push(CreatableTopicResult {
            name,
            error_code,
            error_message,
            num_partitions,
            replication_factor,
        });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(CreateTopicsResponse { throttle_ms, topics })
}

/// DeleteTopics v0 — non-flexible framing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTopicsRequest {
    pub topics: Vec<String>,
    pub timeout_ms: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTopicsResult {
    pub name: String,
    pub error_code: i16,
}

pub fn encode_delete_topics_request(req: &DeleteTopicsRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_string(&mut out, topic);
    }
    write_i32(&mut out, req.timeout_ms);
    out
}

pub fn decode_delete_topics_request(buf: &[u8]) -> Result<DeleteTopicsRequest> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        topics.push(dec.read_string()?);
    }
    let timeout_ms = dec.read_i32()?;
    finish(&dec)?;
    Ok(DeleteTopicsRequest { topics, timeout_ms })
}

pub fn encode_delete_topics_response(results: &[DeleteTopicsResult]) -> Vec<u8> {
    let mut out = Vec::new();
    // DeleteTopics v0 has no throttle_time_ms; it appears in v1.
    write_array_len(&mut out, results.len());
    for result in results {
        write_string(&mut out, &result.name);
        write_i16(&mut out, result.error_code);
    }
    out
}

pub fn decode_delete_topics_response(buf: &[u8]) -> Result<Vec<DeleteTopicsResult>> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_array_len()?;
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        results.push(DeleteTopicsResult {
            name: dec.read_string()?,
            error_code: dec.read_i16()?,
        });
    }
    finish(&dec)?;
    Ok(results)
}

/// CreatePartitions v0 — non-flexible framing. `count` is the *new total*
/// partition count (not the delta), matching Kafka semantics. The wire layout
/// carries a batch of topics; xkafka serves them in order in one response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePartitionsRequest {
    pub topic: String,
    pub count: i32,
    /// Optional explicit assignments for the added partitions; empty lets the
    /// broker place replicas with the topic's existing replication factor.
    pub assignments: Vec<Vec<i32>>,
    pub timeout_ms: i32,
    pub validate_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePartitionsResult {
    pub name: String,
    pub error_code: i16,
    pub error_message: Option<String>,
}

pub fn encode_create_partitions_request(req: &CreatePartitionsRequest) -> Vec<u8> {
    let mut out = Vec::new();
    // One topic per request on the wire; the array framing still applies.
    write_array_len(&mut out, 1);
    write_string(&mut out, &req.topic);
    write_i32(&mut out, req.count);
    write_array_len(&mut out, req.assignments.len());
    for assignment in &req.assignments {
        write_array_len(&mut out, assignment.len());
        for broker in assignment {
            write_i32(&mut out, *broker);
        }
    }
    write_i32(&mut out, req.timeout_ms);
    write_bool(&mut out, req.validate_only);
    out
}

pub fn decode_create_partitions_request(buf: &[u8]) -> Result<CreatePartitionsRequest> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_array_len()?;
    if n != 1 {
        return Err(codec::ProtocolError(format!(
            "xkafka grows one topic per request, got {n}"
        )));
    }
    let topic = dec.read_string()?;
    let count = dec.read_i32()?;
    let a = dec.read_array_len()?;
    let mut assignments = Vec::with_capacity(a);
    for _ in 0..a {
        let m = dec.read_array_len()?;
        let mut brokers = Vec::with_capacity(m);
        for _ in 0..m {
            brokers.push(dec.read_i32()?);
        }
        assignments.push(brokers);
    }
    let timeout_ms = dec.read_i32()?;
    let validate_only = dec.read_bool()?;
    finish(&dec)?;
    Ok(CreatePartitionsRequest { topic, count, assignments, timeout_ms, validate_only })
}

pub fn encode_create_partitions_response(results: &[CreatePartitionsResult]) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, 0); // throttle_time_ms
    write_array_len(&mut out, results.len());
    for result in results {
        write_string(&mut out, &result.name);
        write_i16(&mut out, result.error_code);
        write_nullable_string(&mut out, result.error_message.as_deref());
    }
    out
}

pub fn decode_create_partitions_response(buf: &[u8]) -> Result<Vec<CreatePartitionsResult>> {
    let mut dec = Decoder::new(buf);
    let _throttle_ms = dec.read_i32()?;
    let n = dec.read_array_len()?;
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        results.push(CreatePartitionsResult {
            name: dec.read_string()?,
            error_code: dec.read_i16()?,
            error_message: dec.read_nullable_string()?,
        });
    }
    finish(&dec)?;
    Ok(results)
}

/// AlterConfigs v0 — non-flexible framing. One resource per request here;
/// config semantics follow Kafka: provided entries are upserted, absent keys
/// keep their current value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConfigsRequest {
    pub resource_type: i8,
    pub resource_name: String,
    pub configs: Vec<(String, Option<String>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConfigsResult {
    pub resource_type: i8,
    pub resource_name: String,
    pub error_code: i16,
    pub error_message: Option<String>,
}

pub fn encode_alter_configs_request(req: &AlterConfigsRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_array_len(&mut out, 1);
    write_i8(&mut out, req.resource_type);
    write_string(&mut out, &req.resource_name);
    write_array_len(&mut out, req.configs.len());
    for (name, value) in &req.configs {
        write_string(&mut out, name);
        write_nullable_string(&mut out, value.as_deref());
    }
    out
}

pub fn decode_alter_configs_request(buf: &[u8]) -> Result<AlterConfigsRequest> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_array_len()?;
    if n != 1 {
        return Err(codec::ProtocolError(format!(
            "xkafka alters one resource per request, got {n}"
        )));
    }
    let resource_type = dec.read_i8()?;
    let resource_name = dec.read_string()?;
    let c = dec.read_array_len()?;
    let mut configs = Vec::with_capacity(c);
    for _ in 0..c {
        let name = dec.read_string()?;
        let value = dec.read_nullable_string()?;
        configs.push((name, value));
    }
    finish(&dec)?;
    Ok(AlterConfigsRequest { resource_type, resource_name, configs })
}

pub fn encode_alter_configs_response(results: &[AlterConfigsResult]) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, 0); // throttle_time_ms
    write_array_len(&mut out, results.len());
    for result in results {
        write_i8(&mut out, result.resource_type);
        write_string(&mut out, &result.resource_name);
        write_i16(&mut out, result.error_code);
        write_nullable_string(&mut out, result.error_message.as_deref());
    }
    out
}

pub fn decode_alter_configs_response(buf: &[u8]) -> Result<Vec<AlterConfigsResult>> {
    let mut dec = Decoder::new(buf);
    let _throttle_ms = dec.read_i32()?;
    let n = dec.read_array_len()?;
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        results.push(AlterConfigsResult {
            resource_type: dec.read_i8()?,
            resource_name: dec.read_string()?,
            error_code: dec.read_i16()?,
            error_message: dec.read_nullable_string()?,
        });
    }
    finish(&dec)?;
    Ok(results)
}

/// DescribeConfigs v0 — non-flexible framing. Kafka resource types: 2 = topic,
/// 4 = broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeConfigsResource {
    pub resource_type: i8,
    pub resource_name: String,
    /// `None` selects every config the broker knows for the resource.
    pub config_names: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeConfigsEntry {
    pub name: String,
    pub value: Option<String>,
    pub read_only: bool,
    pub is_default: bool,
    pub is_sensitive: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeConfigsResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resource_type: i8,
    pub resource_name: String,
    pub entries: Vec<DescribeConfigsEntry>,
}

pub fn encode_describe_configs_request(req: &DescribeConfigsResource) -> Vec<u8> {
    let mut out = Vec::new();
    write_array_len(&mut out, 1);
    write_i8(&mut out, req.resource_type);
    write_string(&mut out, &req.resource_name);
    match &req.config_names {
        None => write_i32(&mut out, -1),
        Some(names) => {
            write_array_len(&mut out, names.len());
            for name in names {
                write_string(&mut out, name);
            }
        }
    }
    out
}

pub fn decode_describe_configs_request(buf: &[u8]) -> Result<DescribeConfigsResource> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_array_len()?;
    if n != 1 {
        return Err(codec::ProtocolError(format!(
            "xkafka describes one resource per request, got {n}"
        )));
    }
    let resource_type = dec.read_i8()?;
    let resource_name = dec.read_string()?;
    let names_len = dec.read_i32()?;
    let config_names = if names_len < 0 { None } else {
        let mut names = Vec::with_capacity(names_len as usize);
        for _ in 0..names_len {
            names.push(dec.read_string()?);
        }
        Some(names)
    };
    finish(&dec)?;
    Ok(DescribeConfigsResource { resource_type, resource_name, config_names })
}

pub fn encode_describe_configs_response(results: &[DescribeConfigsResult]) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, 0); // throttle_time_ms, present since v0
    write_array_len(&mut out, results.len());
    for result in results {
        write_i16(&mut out, result.error_code);
        write_nullable_string(&mut out, result.error_message.as_deref());
        write_i8(&mut out, result.resource_type);
        write_string(&mut out, &result.resource_name);
        write_array_len(&mut out, result.entries.len());
        for entry in &result.entries {
            write_string(&mut out, &entry.name);
            write_nullable_string(&mut out, entry.value.as_deref());
            write_bool(&mut out, entry.read_only);
            write_bool(&mut out, entry.is_default);
            write_bool(&mut out, entry.is_sensitive);
        }
    }
    out
}

pub fn decode_describe_configs_response(buf: &[u8]) -> Result<Vec<DescribeConfigsResult>> {
    let mut dec = Decoder::new(buf);
    let _throttle = dec.read_i32()?;
    let n = dec.read_array_len()?;
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = dec.read_i16()?;
        let error_message = dec.read_nullable_string()?;
        let resource_type = dec.read_i8()?;
        let resource_name = dec.read_string()?;
        let m = dec.read_array_len()?;
        let mut entries = Vec::with_capacity(m);
        for _ in 0..m {
            entries.push(DescribeConfigsEntry {
                name: dec.read_string()?,
                value: dec.read_nullable_string()?,
                read_only: dec.read_bool()?,
                is_default: dec.read_bool()?,
                is_sensitive: dec.read_bool()?,
            });
        }
        results.push(DescribeConfigsResult {
            error_code,
            error_message,
            resource_type,
            resource_name,
            entries,
        });
    }
    finish(&dec)?;
    Ok(results)
}

#[cfg(test)]
mod admin_api_tests {
    use super::*;

    #[test]
    fn delete_topics_roundtrips() {
        let req = DeleteTopicsRequest { topics: vec!["a".into(), "b".into()], timeout_ms: 5_000 };
        assert_eq!(decode_delete_topics_request(&encode_delete_topics_request(&req)).unwrap(), req);
        let results = vec![
            DeleteTopicsResult { name: "a".into(), error_code: 0 },
            DeleteTopicsResult { name: "b".into(), error_code: 3 },
        ];
        assert_eq!(decode_delete_topics_response(&encode_delete_topics_response(&results)).unwrap(), results);
        assert!(decode_delete_topics_request(&encode_delete_topics_request(&req)[..3]).is_err());
    }

    #[test]
    fn describe_configs_roundtrips() {
        let req = DescribeConfigsResource {
            resource_type: 2,
            resource_name: "t".into(),
            config_names: Some(vec!["min.insync.replicas".into()]),
        };
        assert_eq!(decode_describe_configs_request(&encode_describe_configs_request(&req)).unwrap(), req);
        let all = DescribeConfigsResource { resource_type: 4, resource_name: "1".into(), config_names: None };
        assert_eq!(decode_describe_configs_request(&encode_describe_configs_request(&all)).unwrap().config_names, None);
        let results = vec![DescribeConfigsResult {
            error_code: 0,
            error_message: None,
            resource_type: 2,
            resource_name: "t".into(),
            entries: vec![DescribeConfigsEntry {
                name: "min.insync.replicas".into(),
                value: Some("2".into()),
                read_only: false,
                is_default: false,
                is_sensitive: false,
            }],
        }];
        assert_eq!(decode_describe_configs_response(&encode_describe_configs_response(&results)).unwrap(), results);
        assert!(decode_describe_configs_response(&encode_describe_configs_response(&results)[..2]).is_err());
    }
}
