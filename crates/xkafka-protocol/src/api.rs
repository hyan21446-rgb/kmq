pub const PRODUCE: i16 = 0;
pub const FETCH: i16 = 1;
pub const LIST_OFFSETS: i16 = 2;
pub const METADATA: i16 = 3;
pub const OFFSET_COMMIT: i16 = 8;
pub const OFFSET_FETCH: i16 = 9;
pub const FIND_COORDINATOR: i16 = 10;
pub const JOIN_GROUP: i16 = 11;
pub const HEARTBEAT: i16 = 12;
pub const LEAVE_GROUP: i16 = 13;
pub const SYNC_GROUP: i16 = 14;
pub const DESCRIBE_GROUPS: i16 = 15;
pub const LIST_GROUPS: i16 = 16;
pub const API_VERSIONS: i16 = 18;
pub const SASL_HANDSHAKE: i16 = 17;
pub const SASL_AUTHENTICATE: i16 = 36;
pub const CREATE_TOPICS: i16 = 19;
pub const DELETE_TOPICS: i16 = 20;
pub const DELETE_RECORDS: i16 = 21;
pub const CREATE_PARTITIONS: i16 = 37;
pub const ALTER_CONFIGS: i16 = 33;
pub const DESCRIBE_CONFIGS: i16 = 32;
pub const INIT_PRODUCER_ID: i16 = 22;
pub const ADD_PARTITIONS_TO_TXN: i16 = 24;
pub const ADD_OFFSETS_TO_TXN: i16 = 25;
pub const END_TXN: i16 = 26;
pub const TXN_OFFSET_COMMIT: i16 = 28;
pub const VOTE: i16 = 52;
pub const BEGIN_QUORUM_EPOCH: i16 = 53;
pub const END_QUORUM_EPOCH: i16 = 54;
/// xkafka inter-broker Raft frames. Not a Kafka client API.
pub const RAFT: i16 = 102;
/// xkafka partition-leader ISR report. Not a Kafka client API.
pub const ISR_REPORT: i16 = 103;
pub const DESCRIBE_CLUSTER: i16 = 60;
pub const ALTER_REASSIGN_PARTITIONS: i16 = 45;

pub const V_PRODUCE: i16 = 9;
pub const V_FETCH: i16 = 12;
pub const V_LIST_OFFSETS: i16 = 6;
pub const V_METADATA: i16 = 12;
pub const V_OFFSET_COMMIT: i16 = 8;
pub const V_OFFSET_FETCH: i16 = 8;
pub const V_FIND_COORDINATOR: i16 = 4;
pub const V_JOIN_GROUP: i16 = 6;
pub const V_HEARTBEAT: i16 = 4;
pub const V_LEAVE_GROUP: i16 = 4;
pub const V_SYNC_GROUP: i16 = 4;
pub const V_DESCRIBE_GROUPS: i16 = 0;
pub const V_LIST_GROUPS: i16 = 0;
pub const V_API_VERSIONS: i16 = 3;
pub const V_SASL_HANDSHAKE: i16 = 1;
pub const V_SASL_AUTHENTICATE: i16 = 1;
pub const V_CREATE_TOPICS: i16 = 5;
pub const V_DELETE_TOPICS: i16 = 0;
pub const V_DELETE_RECORDS: i16 = 0;
pub const V_CREATE_PARTITIONS: i16 = 0;
pub const V_ALTER_CONFIGS: i16 = 0;
pub const V_DESCRIBE_CONFIGS: i16 = 0;
pub const V_INIT_PRODUCER_ID: i16 = 2;
pub const V_ADD_PARTITIONS_TO_TXN: i16 = 3;
pub const V_ADD_OFFSETS_TO_TXN: i16 = 3;
pub const V_END_TXN: i16 = 3;
pub const V_TXN_OFFSET_COMMIT: i16 = 3;
pub const V_VOTE: i16 = 0;
pub const V_BEGIN_QUORUM_EPOCH: i16 = 0;
pub const V_END_QUORUM_EPOCH: i16 = 0;
pub const V_RAFT: i16 = 0;
pub const V_ISR_REPORT: i16 = 0;
pub const V_DESCRIBE_CLUSTER: i16 = 4;
pub const V_ALTER_REASSIGN_PARTITIONS: i16 = 0;

pub const NONE: i16 = 0;
pub const UNKNOWN_SASL_MECHANISM: i16 = 33;
pub const SASL_AUTHENTICATION_FAILED: i16 = 58;
pub const OFFSET_OUT_OF_RANGE: i16 = 1;
pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const NOT_LEADER_OR_FOLLOWER: i16 = 6;
pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
pub const NOT_COORDINATOR: i16 = 16;
pub const NOT_ENOUGH_REPLICAS: i16 = 19;
pub const ILLEGAL_GENERATION: i16 = 22;
pub const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
pub const UNKNOWN_MEMBER_ID: i16 = 25;
pub const REBALANCE_IN_PROGRESS: i16 = 27;
pub const UNSUPPORTED_VERSION: i16 = 35;
pub const TOPIC_ALREADY_EXISTS: i16 = 36;
pub const INVALID_PARTITIONS: i16 = 37;
pub const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
pub const INVALID_REPLICATION_FACTOR: i16 = 38;
pub const INVALID_CONFIG: i16 = 40;
pub const INVALID_REQUEST: i16 = 42;
pub const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
pub const REQUEST_TIMED_OUT: i16 = 7;
pub const KAFKA_STORAGE_ERROR: i16 = 56;
pub const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
/// The fetch session a client referenced does not exist (evicted or
/// never minted) — the client must fall back to a full fetch.
pub const FETCH_SESSION_ID_NOT_FOUND: i16 = 70;
/// The session exists but the epoch is stale — the client must rebuild.
pub const INVALID_FETCH_SESSION_EPOCH: i16 = 71;
pub const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
pub const GROUP_AUTHORIZATION_FAILED: i16 = 87;
pub const FENCED_LEADER_EPOCH: i16 = 74;
pub const UNKNOWN_LEADER_EPOCH: i16 = 75;
pub const INVALID_PRODUCER_EPOCH: i16 = 47;
pub const INVALID_TXN_STATE: i16 = 48;
pub const UNKNOWN_PRODUCER_ID: i16 = 59;
pub const MEMBER_ID_REQUIRED: i16 = 79;
pub const FENCED_INSTANCE_ID: i16 = 82;

pub const COORDINATOR_GROUP: i8 = 0;
pub const COORDINATOR_TRANSACTION: i8 = 1;

pub const EARLIEST_TIMESTAMP: i64 = -2;
pub const LATEST_TIMESTAMP: i64 = -1;

pub const ISOLATION_READ_UNCOMMITTED: i8 = 0;
pub const ISOLATION_READ_COMMITTED: i8 = 1;

/// `(api_key, min_version, max_version)` advertised by the broker.
pub fn supported_apis() -> Vec<(i16, i16, i16)> {
    vec![
        (PRODUCE, V_PRODUCE, V_PRODUCE),
        (FETCH, V_FETCH, V_FETCH),
        (LIST_OFFSETS, V_LIST_OFFSETS, V_LIST_OFFSETS),
        (METADATA, V_METADATA, V_METADATA),
        (OFFSET_COMMIT, V_OFFSET_COMMIT, V_OFFSET_COMMIT),
        (OFFSET_FETCH, V_OFFSET_FETCH, V_OFFSET_FETCH),
        (FIND_COORDINATOR, V_FIND_COORDINATOR, V_FIND_COORDINATOR),
        (JOIN_GROUP, V_JOIN_GROUP, V_JOIN_GROUP),
        (HEARTBEAT, V_HEARTBEAT, V_HEARTBEAT),
        (LEAVE_GROUP, V_LEAVE_GROUP, V_LEAVE_GROUP),
        (SYNC_GROUP, V_SYNC_GROUP, V_SYNC_GROUP),
        (DESCRIBE_GROUPS, V_DESCRIBE_GROUPS, V_DESCRIBE_GROUPS),
        (LIST_GROUPS, V_LIST_GROUPS, V_LIST_GROUPS),
        (API_VERSIONS, 0, V_API_VERSIONS),
        (SASL_HANDSHAKE, V_SASL_HANDSHAKE, V_SASL_HANDSHAKE),
        (SASL_AUTHENTICATE, V_SASL_AUTHENTICATE, V_SASL_AUTHENTICATE),
        (CREATE_TOPICS, V_CREATE_TOPICS, V_CREATE_TOPICS),
        (DELETE_TOPICS, V_DELETE_TOPICS, V_DELETE_TOPICS),
        (DELETE_RECORDS, V_DELETE_RECORDS, V_DELETE_RECORDS),
        (CREATE_PARTITIONS, V_CREATE_PARTITIONS, V_CREATE_PARTITIONS),
        (ALTER_CONFIGS, V_ALTER_CONFIGS, V_ALTER_CONFIGS),
        (DESCRIBE_CONFIGS, V_DESCRIBE_CONFIGS, V_DESCRIBE_CONFIGS),
        (INIT_PRODUCER_ID, V_INIT_PRODUCER_ID, V_INIT_PRODUCER_ID),
        (ADD_PARTITIONS_TO_TXN, V_ADD_PARTITIONS_TO_TXN, V_ADD_PARTITIONS_TO_TXN),
        (ADD_OFFSETS_TO_TXN, V_ADD_OFFSETS_TO_TXN, V_ADD_OFFSETS_TO_TXN),
        (END_TXN, V_END_TXN, V_END_TXN),
        (TXN_OFFSET_COMMIT, V_TXN_OFFSET_COMMIT, V_TXN_OFFSET_COMMIT),
        (RAFT, V_RAFT, V_RAFT),
        (ISR_REPORT, V_ISR_REPORT, V_ISR_REPORT),
        (DESCRIBE_CLUSTER, 0, V_DESCRIBE_CLUSTER),
        (ALTER_REASSIGN_PARTITIONS, V_ALTER_REASSIGN_PARTITIONS, V_ALTER_REASSIGN_PARTITIONS),
    ]
}

pub fn request_header_flexible(api_key: i16, version: i16) -> bool {
    match api_key {
        // ApiVersions pins its header to v2 from v3 on (i16 client_id plus
        // a one-byte tag section) while v0-2 stay classic.
        API_VERSIONS => version >= 3,
        // DescribeCluster was born flexible (KIP-919): every version
        // carries a v2 header (tag byte) and a flexible body.
        DESCRIBE_CLUSTER => true,
        PRODUCE => version >= 9,
        FETCH => version >= 12,
        LIST_OFFSETS => version >= 6,
        METADATA => version >= 9,
        OFFSET_COMMIT => version >= 8,
        OFFSET_FETCH => version >= 6,
        FIND_COORDINATOR => version >= 3,
        JOIN_GROUP => version >= 6,
        HEARTBEAT => version >= 4,
        LEAVE_GROUP => version >= 4,
        SYNC_GROUP => version >= 4,
        CREATE_TOPICS => version >= 5,
        INIT_PRODUCER_ID => version >= 2,
        ADD_PARTITIONS_TO_TXN => version >= 3,
        ADD_OFFSETS_TO_TXN => version >= 3,
        END_TXN => version >= 3,
        TXN_OFFSET_COMMIT => version >= 3,
        VOTE | RAFT => true,
        BEGIN_QUORUM_EPOCH | END_QUORUM_EPOCH => version >= 1,
        _ => false,
    }
}

pub fn response_header_flexible(api_key: i16, version: i16) -> bool {
    if api_key == API_VERSIONS {
        return false;
    }
    if api_key == BEGIN_QUORUM_EPOCH || api_key == END_QUORUM_EPOCH {
        return version >= 1;
    }
    request_header_flexible(api_key, version)
}
