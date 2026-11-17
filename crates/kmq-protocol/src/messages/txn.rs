use super::finish;
use crate::codec::{
    write_bool, write_compact_array_len, write_compact_nullable_string, write_compact_string,
    write_i16, write_i32, write_i64, write_tags, Decoder, Result,
};
use crate::messages::group::{
    decode_offset_commit_request, encode_offset_commit_response, OffsetCommitRequest,
    OffsetCommitResponse, OffsetCommitTopic,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitProducerIdRequest {
    pub transactional_id: Option<String>,
    pub transaction_timeout_ms: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitProducerIdResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
    pub producer_id: i64,
    pub producer_epoch: i16,
}

pub fn encode_init_producer_id_request(req: &InitProducerIdRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_nullable_string(&mut out, req.transactional_id.as_deref());
    write_i32(&mut out, req.transaction_timeout_ms);
    write_tags(&mut out);
    out
}

pub fn decode_init_producer_id_request(buf: &[u8]) -> Result<InitProducerIdRequest> {
    let mut dec = Decoder::new(buf);
    let req = InitProducerIdRequest {
        transactional_id: dec.read_compact_nullable_string()?,
        transaction_timeout_ms: dec.read_i32()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(req)
}

pub fn encode_init_producer_id_response(resp: &InitProducerIdResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_i64(&mut out, resp.producer_id);
    write_i16(&mut out, resp.producer_epoch);
    write_tags(&mut out);
    out
}

pub fn decode_init_producer_id_response(buf: &[u8]) -> Result<InitProducerIdResponse> {
    let mut dec = Decoder::new(buf);
    let resp = InitProducerIdResponse {
        throttle_ms: dec.read_i32()?,
        error_code: dec.read_i16()?,
        producer_id: dec.read_i64()?,
        producer_epoch: dec.read_i16()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(resp)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnTopic {
    pub name: String,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPartitionsToTxnRequest {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub topics: Vec<TxnTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnPartitionResult {
    pub partition_index: i32,
    pub error_code: i16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnTopicResult {
    pub name: String,
    pub partitions: Vec<TxnPartitionResult>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPartitionsToTxnResponse {
    pub throttle_ms: i32,
    pub topics: Vec<TxnTopicResult>,
}

pub fn encode_add_partitions_request(req: &AddPartitionsToTxnRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.transactional_id);
    write_i64(&mut out, req.producer_id);
    write_i16(&mut out, req.producer_epoch);
    write_txn_topics(&mut out, &req.topics);
    write_tags(&mut out);
    out
}

pub fn decode_add_partitions_request(buf: &[u8]) -> Result<AddPartitionsToTxnRequest> {
    let mut dec = Decoder::new(buf);
    let req = AddPartitionsToTxnRequest {
        transactional_id: dec.read_compact_string()?,
        producer_id: dec.read_i64()?,
        producer_epoch: dec.read_i16()?,
        topics: read_txn_topics(&mut dec)?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(req)
}

fn write_txn_topics(out: &mut Vec<u8>, topics: &[TxnTopic]) {
    write_compact_array_len(out, topics.len());
    for topic in topics {
        write_compact_string(out, &topic.name);
        super::write_compact_i32s(out, &topic.partitions);
        write_tags(out);
    }
}

fn read_txn_topics(dec: &mut Decoder<'_>) -> Result<Vec<TxnTopic>> {
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        topics.push(TxnTopic {
            name: dec.read_compact_string()?,
            partitions: super::read_compact_i32s(dec)?,
        });
        dec.read_tagged_fields()?;
    }
    Ok(topics)
}

pub fn encode_add_partitions_response(resp: &AddPartitionsToTxnResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_compact_array_len(&mut out, resp.topics.len());
    for topic in &resp.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i16(&mut out, partition.error_code);
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_add_partitions_response(buf: &[u8]) -> Result<AddPartitionsToTxnResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(TxnPartitionResult {
                partition_index: dec.read_i32()?,
                error_code: dec.read_i16()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(TxnTopicResult { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(AddPartitionsToTxnResponse { throttle_ms, topics })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddOffsetsToTxnRequest {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub group_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimpleErrorResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
}

pub fn encode_add_offsets_request(req: &AddOffsetsToTxnRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.transactional_id);
    write_i64(&mut out, req.producer_id);
    write_i16(&mut out, req.producer_epoch);
    write_compact_string(&mut out, &req.group_id);
    write_tags(&mut out);
    out
}

pub fn decode_add_offsets_request(buf: &[u8]) -> Result<AddOffsetsToTxnRequest> {
    let mut dec = Decoder::new(buf);
    let req = AddOffsetsToTxnRequest {
        transactional_id: dec.read_compact_string()?,
        producer_id: dec.read_i64()?,
        producer_epoch: dec.read_i16()?,
        group_id: dec.read_compact_string()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(req)
}

pub fn encode_simple_error(resp: &SimpleErrorResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_tags(&mut out);
    out
}

pub fn decode_simple_error(buf: &[u8]) -> Result<SimpleErrorResponse> {
    let mut dec = Decoder::new(buf);
    let resp = SimpleErrorResponse {
        throttle_ms: dec.read_i32()?,
        error_code: dec.read_i16()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(resp)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndTxnRequest {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub committed: bool,
}

pub fn encode_end_txn_request(req: &EndTxnRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.transactional_id);
    write_i64(&mut out, req.producer_id);
    write_i16(&mut out, req.producer_epoch);
    write_bool(&mut out, req.committed);
    write_tags(&mut out);
    out
}

pub fn decode_end_txn_request(buf: &[u8]) -> Result<EndTxnRequest> {
    let mut dec = Decoder::new(buf);
    let req = EndTxnRequest {
        transactional_id: dec.read_compact_string()?,
        producer_id: dec.read_i64()?,
        producer_epoch: dec.read_i16()?,
        committed: dec.read_bool()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(req)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnOffsetCommitRequest {
    pub transactional_id: String,
    pub group_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub topics: Vec<OffsetCommitTopic>,
}

pub fn encode_txn_offset_commit_request(req: &TxnOffsetCommitRequest) -> Vec<u8> {
    let plain = OffsetCommitRequest {
        group_id: req.group_id.clone(),
        generation_id: req.generation_id,
        member_id: req.member_id.clone(),
        group_instance_id: req.group_instance_id.clone(),
        topics: req.topics.clone(),
    };
    let encoded = {
        let mut out = Vec::new();
        write_compact_string(&mut out, &req.transactional_id);
        write_compact_string(&mut out, &req.group_id);
        write_i64(&mut out, req.producer_id);
        write_i16(&mut out, req.producer_epoch);
        write_i32(&mut out, req.generation_id);
        write_compact_string(&mut out, &req.member_id);
        write_compact_nullable_string(&mut out, req.group_instance_id.as_deref());
        let body = encode_offset_commit_topics_only(&plain);
        out.extend_from_slice(&body);
        write_tags(&mut out);
        out
    };
    let _ = encoded.len();
    encoded
}

fn encode_offset_commit_topics_only(req: &OffsetCommitRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_array_len(&mut out, req.topics.len());
    for topic in &req.topics {
        write_compact_string(&mut out, &topic.name);
        write_compact_array_len(&mut out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(&mut out, partition.partition_index);
            write_i64(&mut out, partition.committed_offset);
            write_i32(&mut out, partition.committed_leader_epoch);
            write_compact_nullable_string(&mut out, partition.metadata.as_deref());
            write_tags(&mut out);
        }
        write_tags(&mut out);
    }
    out
}

pub fn decode_txn_offset_commit_request(buf: &[u8]) -> Result<TxnOffsetCommitRequest> {
    let mut dec = Decoder::new(buf);
    let transactional_id = dec.read_compact_string()?;
    let group_id = dec.read_compact_string()?;
    let producer_id = dec.read_i64()?;
    let producer_epoch = dec.read_i16()?;
    let generation_id = dec.read_i32()?;
    let member_id = dec.read_compact_string()?;
    let group_instance_id = dec.read_compact_nullable_string()?;
    let rest = dec.rest().to_vec();
    let mut wrapped = Vec::new();
    write_compact_string(&mut wrapped, &group_id);
    write_i32(&mut wrapped, generation_id);
    write_compact_string(&mut wrapped, &member_id);
    write_compact_nullable_string(&mut wrapped, group_instance_id.as_deref());
    wrapped.extend_from_slice(&rest);
    let parsed = decode_offset_commit_request(&wrapped)?;
    Ok(TxnOffsetCommitRequest {
        transactional_id,
        group_id,
        producer_id,
        producer_epoch,
        generation_id,
        member_id,
        group_instance_id,
        topics: parsed.topics,
    })
}

pub fn encode_txn_offset_commit_response(resp: &OffsetCommitResponse) -> Vec<u8> {
    encode_offset_commit_response(resp)
}

pub fn decode_txn_offset_commit_response(buf: &[u8]) -> Result<OffsetCommitResponse> {
    crate::messages::group::decode_offset_commit_response(buf)
}
