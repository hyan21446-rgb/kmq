use super::{finish, read_compact_i32s, write_compact_i32s};
use crate::codec::{
    write_array_len, write_bool, write_bytes, write_compact_array_len, write_compact_bytes,
    write_compact_nullable_string, write_compact_string, write_i16, write_i32, write_i64, write_i8,
    write_string, write_tags, Decoder, Result,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FindCoordinatorRequest {
    pub key_type: i8,
    pub keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Coordinator {
    pub key: String,
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FindCoordinatorResponse {
    pub throttle_ms: i32,
    pub coordinators: Vec<Coordinator>,
}

pub fn encode_find_coordinator_request(req: &FindCoordinatorRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_i8(&mut out, req.key_type);
    write_compact_array_len(&mut out, req.keys.len());
    for key in &req.keys {
        write_compact_string(&mut out, key);
    }
    write_tags(&mut out);
    out
}

pub fn decode_find_coordinator_request(buf: &[u8]) -> Result<FindCoordinatorRequest> {
    let mut dec = Decoder::new(buf);
    let key_type = dec.read_i8()?;
    let n = dec.read_compact_array_len()?;
    let mut keys = Vec::with_capacity(n);
    for _ in 0..n {
        keys.push(dec.read_compact_string()?);
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(FindCoordinatorRequest { key_type, keys })
}

pub fn encode_find_coordinator_response(resp: &FindCoordinatorResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_compact_array_len(&mut out, resp.coordinators.len());
    for coordinator in &resp.coordinators {
        write_compact_string(&mut out, &coordinator.key);
        write_i32(&mut out, coordinator.node_id);
        write_compact_string(&mut out, &coordinator.host);
        write_i32(&mut out, coordinator.port);
        write_i16(&mut out, coordinator.error_code);
        write_compact_nullable_string(&mut out, coordinator.error_message.as_deref());
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_find_coordinator_response(buf: &[u8]) -> Result<FindCoordinatorResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut coordinators = Vec::with_capacity(n);
    for _ in 0..n {
        coordinators.push(Coordinator {
            key: dec.read_compact_string()?,
            node_id: dec.read_i32()?,
            host: dec.read_compact_string()?,
            port: dec.read_i32()?,
            error_code: dec.read_i16()?,
            error_message: dec.read_compact_nullable_string()?,
        });
        dec.read_tagged_fields()?;
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(FindCoordinatorResponse {
        throttle_ms,
        coordinators,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinGroupRequest {
    pub group_id: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub protocol_type: String,
    pub protocols: Vec<JoinProtocol>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinProtocol {
    pub name: String,
    pub metadata: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinGroupResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
    pub generation_id: i32,
    pub protocol_name: String,
    pub leader: String,
    pub member_id: String,
    pub members: Vec<JoinMember>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub metadata: Vec<u8>,
}

pub fn encode_join_group_request(req: &JoinGroupRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.group_id);
    write_i32(&mut out, req.session_timeout_ms);
    write_i32(&mut out, req.rebalance_timeout_ms);
    write_compact_string(&mut out, &req.member_id);
    write_compact_nullable_string(&mut out, req.group_instance_id.as_deref());
    write_compact_string(&mut out, &req.protocol_type);
    write_compact_array_len(&mut out, req.protocols.len());
    for protocol in &req.protocols {
        write_compact_string(&mut out, &protocol.name);
        write_compact_bytes(&mut out, &protocol.metadata);
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_join_group_request(buf: &[u8]) -> Result<JoinGroupRequest> {
    let mut dec = Decoder::new(buf);
    let group_id = dec.read_compact_string()?;
    let session_timeout_ms = dec.read_i32()?;
    let rebalance_timeout_ms = dec.read_i32()?;
    let member_id = dec.read_compact_string()?;
    let group_instance_id = dec.read_compact_nullable_string()?;
    let protocol_type = dec.read_compact_string()?;
    let n = dec.read_compact_array_len()?;
    let mut protocols = Vec::with_capacity(n);
    for _ in 0..n {
        protocols.push(JoinProtocol {
            name: dec.read_compact_string()?,
            metadata: dec.read_compact_bytes()?,
        });
        dec.read_tagged_fields()?;
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(JoinGroupRequest {
        group_id,
        session_timeout_ms,
        rebalance_timeout_ms,
        member_id,
        group_instance_id,
        protocol_type,
        protocols,
    })
}

pub fn encode_join_group_response(resp: &JoinGroupResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_i32(&mut out, resp.generation_id);
    write_compact_string(&mut out, &resp.protocol_name);
    write_compact_string(&mut out, &resp.leader);
    write_compact_string(&mut out, &resp.member_id);
    write_compact_array_len(&mut out, resp.members.len());
    for member in &resp.members {
        write_compact_string(&mut out, &member.member_id);
        write_compact_nullable_string(&mut out, member.group_instance_id.as_deref());
        write_compact_bytes(&mut out, &member.metadata);
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_join_group_response(buf: &[u8]) -> Result<JoinGroupResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let error_code = dec.read_i16()?;
    let generation_id = dec.read_i32()?;
    let protocol_name = dec.read_compact_string()?;
    let leader = dec.read_compact_string()?;
    let member_id = dec.read_compact_string()?;
    let n = dec.read_compact_array_len()?;
    let mut members = Vec::with_capacity(n);
    for _ in 0..n {
        members.push(JoinMember {
            member_id: dec.read_compact_string()?,
            group_instance_id: dec.read_compact_nullable_string()?,
            metadata: dec.read_compact_bytes()?,
        });
        dec.read_tagged_fields()?;
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(JoinGroupResponse {
        throttle_ms,
        error_code,
        generation_id,
        protocol_name,
        leader,
        member_id,
        members,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncGroupRequest {
    pub group_id: String,
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub assignments: Vec<SyncAssignment>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncAssignment {
    pub member_id: String,
    pub assignment: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncGroupResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
    pub assignment: Vec<u8>,
}

pub fn encode_sync_group_request(req: &SyncGroupRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.group_id);
    write_i32(&mut out, req.generation_id);
    write_compact_string(&mut out, &req.member_id);
    write_compact_nullable_string(&mut out, req.group_instance_id.as_deref());
    write_compact_array_len(&mut out, req.assignments.len());
    for assignment in &req.assignments {
        write_compact_string(&mut out, &assignment.member_id);
        write_compact_bytes(&mut out, &assignment.assignment);
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_sync_group_request(buf: &[u8]) -> Result<SyncGroupRequest> {
    let mut dec = Decoder::new(buf);
    let req = SyncGroupRequest {
        group_id: dec.read_compact_string()?,
        generation_id: dec.read_i32()?,
        member_id: dec.read_compact_string()?,
        group_instance_id: dec.read_compact_nullable_string()?,
        assignments: {
            let n = dec.read_compact_array_len()?;
            let mut assignments = Vec::with_capacity(n);
            for _ in 0..n {
                assignments.push(SyncAssignment {
                    member_id: dec.read_compact_string()?,
                    assignment: dec.read_compact_bytes()?,
                });
                dec.read_tagged_fields()?;
            }
            assignments
        },
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(req)
}

pub fn encode_sync_group_response(resp: &SyncGroupResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_compact_bytes(&mut out, &resp.assignment);
    write_tags(&mut out);
    out
}

pub fn decode_sync_group_response(buf: &[u8]) -> Result<SyncGroupResponse> {
    let mut dec = Decoder::new(buf);
    let resp = SyncGroupResponse {
        throttle_ms: dec.read_i32()?,
        error_code: dec.read_i16()?,
        assignment: dec.read_compact_bytes()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(resp)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatRequest {
    pub group_id: String,
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
}

pub fn encode_heartbeat_request(req: &HeartbeatRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.group_id);
    write_i32(&mut out, req.generation_id);
    write_compact_string(&mut out, &req.member_id);
    write_compact_nullable_string(&mut out, req.group_instance_id.as_deref());
    write_tags(&mut out);
    out
}

pub fn decode_heartbeat_request(buf: &[u8]) -> Result<HeartbeatRequest> {
    let mut dec = Decoder::new(buf);
    let req = HeartbeatRequest {
        group_id: dec.read_compact_string()?,
        generation_id: dec.read_i32()?,
        member_id: dec.read_compact_string()?,
        group_instance_id: dec.read_compact_nullable_string()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(req)
}

pub fn encode_heartbeat_response(resp: &HeartbeatResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_tags(&mut out);
    out
}

pub fn decode_heartbeat_response(buf: &[u8]) -> Result<HeartbeatResponse> {
    let mut dec = Decoder::new(buf);
    let resp = HeartbeatResponse {
        throttle_ms: dec.read_i32()?,
        error_code: dec.read_i16()?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(resp)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaveGroupRequest {
    pub group_id: String,
    pub members: Vec<LeaveMember>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaveMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaveGroupResponse {
    pub throttle_ms: i32,
    pub error_code: i16,
    pub members: Vec<LeaveMemberResult>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaveMemberResult {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub error_code: i16,
}

pub fn encode_leave_group_request(req: &LeaveGroupRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.group_id);
    write_compact_array_len(&mut out, req.members.len());
    for member in &req.members {
        write_compact_string(&mut out, &member.member_id);
        write_compact_nullable_string(&mut out, member.group_instance_id.as_deref());
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_leave_group_request(buf: &[u8]) -> Result<LeaveGroupRequest> {
    let mut dec = Decoder::new(buf);
    let group_id = dec.read_compact_string()?;
    let n = dec.read_compact_array_len()?;
    let mut members = Vec::with_capacity(n);
    for _ in 0..n {
        members.push(LeaveMember {
            member_id: dec.read_compact_string()?,
            group_instance_id: dec.read_compact_nullable_string()?,
        });
        dec.read_tagged_fields()?;
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(LeaveGroupRequest { group_id, members })
}

pub fn encode_leave_group_response(resp: &LeaveGroupResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_i16(&mut out, resp.error_code);
    write_compact_array_len(&mut out, resp.members.len());
    for member in &resp.members {
        write_compact_string(&mut out, &member.member_id);
        write_compact_nullable_string(&mut out, member.group_instance_id.as_deref());
        write_i16(&mut out, member.error_code);
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_leave_group_response(buf: &[u8]) -> Result<LeaveGroupResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let error_code = dec.read_i16()?;
    let n = dec.read_compact_array_len()?;
    let mut members = Vec::with_capacity(n);
    for _ in 0..n {
        members.push(LeaveMemberResult {
            member_id: dec.read_compact_string()?,
            group_instance_id: dec.read_compact_nullable_string()?,
            error_code: dec.read_i16()?,
        });
        dec.read_tagged_fields()?;
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(LeaveGroupResponse {
        throttle_ms,
        error_code,
        members,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitRequest {
    pub group_id: String,
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub topics: Vec<OffsetCommitTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitTopic {
    pub name: String,
    pub partitions: Vec<OffsetCommitPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitPartition {
    pub partition_index: i32,
    pub committed_offset: i64,
    pub committed_leader_epoch: i32,
    pub metadata: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitResponse {
    pub throttle_ms: i32,
    pub topics: Vec<OffsetCommitResponseTopic>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitResponseTopic {
    pub name: String,
    pub partitions: Vec<OffsetCommitResponsePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
}

pub fn encode_offset_commit_request(req: &OffsetCommitRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_string(&mut out, &req.group_id);
    write_i32(&mut out, req.generation_id);
    write_compact_string(&mut out, &req.member_id);
    write_compact_nullable_string(&mut out, req.group_instance_id.as_deref());
    write_offset_commit_topics(&mut out, &req.topics);
    write_tags(&mut out);
    out
}

pub fn decode_offset_commit_request(buf: &[u8]) -> Result<OffsetCommitRequest> {
    let mut dec = Decoder::new(buf);
    let req = OffsetCommitRequest {
        group_id: dec.read_compact_string()?,
        generation_id: dec.read_i32()?,
        member_id: dec.read_compact_string()?,
        group_instance_id: dec.read_compact_nullable_string()?,
        topics: read_offset_commit_topics(&mut dec)?,
    };
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(req)
}

fn write_offset_commit_topics(out: &mut Vec<u8>, topics: &[OffsetCommitTopic]) {
    write_compact_array_len(out, topics.len());
    for topic in topics {
        write_compact_string(out, &topic.name);
        write_compact_array_len(out, topic.partitions.len());
        for partition in &topic.partitions {
            write_i32(out, partition.partition_index);
            write_i64(out, partition.committed_offset);
            write_i32(out, partition.committed_leader_epoch);
            write_compact_nullable_string(out, partition.metadata.as_deref());
            write_tags(out);
        }
        write_tags(out);
    }
}

fn read_offset_commit_topics(dec: &mut Decoder<'_>) -> Result<Vec<OffsetCommitTopic>> {
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(OffsetCommitPartition {
                partition_index: dec.read_i32()?,
                committed_offset: dec.read_i64()?,
                committed_leader_epoch: dec.read_i32()?,
                metadata: dec.read_compact_nullable_string()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(OffsetCommitTopic { name, partitions });
    }
    Ok(topics)
}

pub fn encode_offset_commit_response(resp: &OffsetCommitResponse) -> Vec<u8> {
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

pub fn decode_offset_commit_response(buf: &[u8]) -> Result<OffsetCommitResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = dec.read_compact_string()?;
        let p = dec.read_compact_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(OffsetCommitResponsePartition {
                partition_index: dec.read_i32()?,
                error_code: dec.read_i16()?,
            });
            dec.read_tagged_fields()?;
        }
        dec.read_tagged_fields()?;
        topics.push(OffsetCommitResponseTopic { name, partitions });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(OffsetCommitResponse { throttle_ms, topics })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchRequest {
    pub groups: Vec<OffsetFetchGroup>,
    pub require_stable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchGroup {
    pub group_id: String,
    pub topics: Option<Vec<OffsetFetchTopic>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchTopic {
    pub name: String,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchResponse {
    pub throttle_ms: i32,
    pub groups: Vec<OffsetFetchResponseGroup>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchResponseGroup {
    pub group_id: String,
    pub topics: Vec<OffsetFetchResponseTopic>,
    pub error_code: i16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchResponseTopic {
    pub name: String,
    pub partitions: Vec<OffsetFetchResponsePartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchResponsePartition {
    pub partition_index: i32,
    pub committed_offset: i64,
    pub committed_leader_epoch: i32,
    pub metadata: Option<String>,
    pub error_code: i16,
}

pub fn encode_offset_fetch_request(req: &OffsetFetchRequest) -> Vec<u8> {
    let mut out = Vec::new();
    write_compact_array_len(&mut out, req.groups.len());
    for group in &req.groups {
        write_compact_string(&mut out, &group.group_id);
        match &group.topics {
            None => crate::codec::write_unsigned_varint(&mut out, 0),
            Some(topics) => {
                write_compact_array_len(&mut out, topics.len());
                for topic in topics {
                    write_compact_string(&mut out, &topic.name);
                    write_compact_i32s(&mut out, &topic.partitions);
                    write_tags(&mut out);
                }
            }
        }
        write_tags(&mut out);
    }
    write_bool(&mut out, req.require_stable);
    write_tags(&mut out);
    out
}

pub fn decode_offset_fetch_request(buf: &[u8]) -> Result<OffsetFetchRequest> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_compact_array_len()?;
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let group_id = dec.read_compact_string()?;
        let topics = match dec.read_compact_nullable_array_len()? {
            None => None,
            Some(t) => {
                let mut topics = Vec::with_capacity(t);
                for _ in 0..t {
                    topics.push(OffsetFetchTopic {
                        name: dec.read_compact_string()?,
                        partitions: read_compact_i32s(&mut dec)?,
                    });
                    dec.read_tagged_fields()?;
                }
                Some(topics)
            }
        };
        dec.read_tagged_fields()?;
        groups.push(OffsetFetchGroup { group_id, topics });
    }
    let require_stable = dec.read_bool()?;
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(OffsetFetchRequest {
        groups,
        require_stable,
    })
}

pub fn encode_offset_fetch_response(resp: &OffsetFetchResponse) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, resp.throttle_ms);
    write_compact_array_len(&mut out, resp.groups.len());
    for group in &resp.groups {
        write_compact_string(&mut out, &group.group_id);
        write_compact_array_len(&mut out, group.topics.len());
        for topic in &group.topics {
            write_compact_string(&mut out, &topic.name);
            write_compact_array_len(&mut out, topic.partitions.len());
            for partition in &topic.partitions {
                write_i32(&mut out, partition.partition_index);
                write_i64(&mut out, partition.committed_offset);
                write_i32(&mut out, partition.committed_leader_epoch);
                write_compact_nullable_string(&mut out, partition.metadata.as_deref());
                write_i16(&mut out, partition.error_code);
                write_tags(&mut out);
            }
            write_tags(&mut out);
        }
        write_i16(&mut out, group.error_code);
        write_tags(&mut out);
    }
    write_tags(&mut out);
    out
}

pub fn decode_offset_fetch_response(buf: &[u8]) -> Result<OffsetFetchResponse> {
    let mut dec = Decoder::new(buf);
    let throttle_ms = dec.read_i32()?;
    let n = dec.read_compact_array_len()?;
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let group_id = dec.read_compact_string()?;
        let t = dec.read_compact_array_len()?;
        let mut topics = Vec::with_capacity(t);
        for _ in 0..t {
            let name = dec.read_compact_string()?;
            let p = dec.read_compact_array_len()?;
            let mut partitions = Vec::with_capacity(p);
            for _ in 0..p {
                partitions.push(OffsetFetchResponsePartition {
                    partition_index: dec.read_i32()?,
                    committed_offset: dec.read_i64()?,
                    committed_leader_epoch: dec.read_i32()?,
                    metadata: dec.read_compact_nullable_string()?,
                    error_code: dec.read_i16()?,
                });
                dec.read_tagged_fields()?;
            }
            dec.read_tagged_fields()?;
            topics.push(OffsetFetchResponseTopic { name, partitions });
        }
        let error_code = dec.read_i16()?;
        dec.read_tagged_fields()?;
        groups.push(OffsetFetchResponseGroup {
            group_id,
            topics,
            error_code,
        });
    }
    dec.read_tagged_fields()?;
    finish(&dec)?;
    Ok(OffsetFetchResponse { throttle_ms, groups })
}

/// ListGroups v0 — non-flexible framing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListGroup {
    pub group_id: String,
    pub protocol_type: String,
}

pub fn encode_list_groups_response(groups: &[ListGroup]) -> Vec<u8> {
    let mut out = Vec::new();
    // ListGroups v0: {error_code, groups}; throttle_time_ms only appears in v1+.
    write_i16(&mut out, 0);
    write_array_len(&mut out, groups.len());
    for group in groups {
        write_string(&mut out, &group.group_id);
        write_string(&mut out, &group.protocol_type);
    }
    out
}

pub fn decode_list_groups_response(buf: &[u8]) -> Result<Vec<ListGroup>> {
    let mut dec = Decoder::new(buf);
    let error_code = dec.read_i16()?;
    if error_code != 0 {
        return Err(crate::codec::ProtocolError(format!("list groups error {error_code}")));
    }
    let n = dec.read_array_len()?;
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        groups.push(ListGroup {
            group_id: dec.read_string()?,
            protocol_type: dec.read_string()?,
        });
    }
    finish(&dec)?;
    Ok(groups)
}

/// DescribeGroups v0 — non-flexible framing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeGroupMember {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub member_metadata: Vec<u8>,
    pub member_assignment: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedGroup {
    pub error_code: i16,
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    pub protocol_data: String,
    pub members: Vec<DescribeGroupMember>,
}

pub fn encode_describe_groups_request(groups: &[String]) -> Vec<u8> {
    let mut out = Vec::new();
    write_array_len(&mut out, groups.len());
    for group in groups {
        write_string(&mut out, group);
    }
    out
}

pub fn decode_describe_groups_request(buf: &[u8]) -> Result<Vec<String>> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_array_len()?;
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        groups.push(dec.read_string()?);
    }
    finish(&dec)?;
    Ok(groups)
}

pub fn encode_describe_groups_response(groups: &[DescribedGroup]) -> Vec<u8> {
    let mut out = Vec::new();
    // DescribeGroups v0 has no throttle_time_ms; it appears in v1.
    write_array_len(&mut out, groups.len());
    for group in groups {
        write_i16(&mut out, group.error_code);
        write_string(&mut out, &group.group_id);
        write_string(&mut out, &group.state);
        write_string(&mut out, &group.protocol_type);
        write_string(&mut out, &group.protocol_data);
        write_array_len(&mut out, group.members.len());
        for member in &group.members {
            write_string(&mut out, &member.member_id);
            write_string(&mut out, &member.client_id);
            write_string(&mut out, &member.client_host);
            write_bytes(&mut out, &member.member_metadata);
            write_bytes(&mut out, &member.member_assignment);
        }
    }
    out
}

pub fn decode_describe_groups_response(buf: &[u8]) -> Result<Vec<DescribedGroup>> {
    let mut dec = Decoder::new(buf);
    let n = dec.read_array_len()?;
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = dec.read_i16()?;
        let group_id = dec.read_string()?;
        let state = dec.read_string()?;
        let protocol_type = dec.read_string()?;
        let protocol_data = dec.read_string()?;
        let m = dec.read_array_len()?;
        let mut members = Vec::with_capacity(m);
        for _ in 0..m {
            members.push(DescribeGroupMember {
                member_id: dec.read_string()?,
                client_id: dec.read_string()?,
                client_host: dec.read_string()?,
                member_metadata: dec.read_bytes()?,
                member_assignment: dec.read_bytes()?,
            });
        }
        groups.push(DescribedGroup {
            error_code,
            group_id,
            state,
            protocol_type,
            protocol_data,
            members,
        });
    }
    finish(&dec)?;
    Ok(groups)
}

#[cfg(test)]
mod list_describe_tests {
    use super::*;

    #[test]
    fn list_groups_roundtrips() {
        let groups = vec![
            ListGroup { group_id: "g1".into(), protocol_type: "consumer".into() },
            ListGroup { group_id: "g2".into(), protocol_type: String::new() },
        ];
        assert_eq!(decode_list_groups_response(&encode_list_groups_response(&groups)).unwrap(), groups);
        assert!(decode_list_groups_response(&encode_list_groups_response(&groups)[..4]).is_err());
    }

    #[test]
    fn describe_groups_roundtrips() {
        let groups = vec![DescribedGroup {
            error_code: 16,
            group_id: "g".into(),
            state: "Stable".into(),
            protocol_type: "consumer".into(),
            protocol_data: "range".into(),
            members: vec![DescribeGroupMember {
                member_id: "m-1".into(),
                client_id: String::new(),
                client_host: String::new(),
                member_metadata: vec![1, 2, 3],
                member_assignment: Vec::new(),
            }],
        }];
        assert_eq!(
            decode_describe_groups_response(&encode_describe_groups_response(&groups)).unwrap(),
            groups
        );
        assert!(decode_describe_groups_response(&[0, 0, 0, 1, 0]).is_err());
        assert_eq!(decode_describe_groups_request(&encode_describe_groups_request(&["a".into()])).unwrap(), vec!["a".to_string()]);
    }
}
