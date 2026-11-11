# 当前协议能力与验证清单

日期：2026-11-08。版本单一来源为 [`supported_apis()`](../crates/xkafka-protocol/src/api.rs)；此表补充验证级别。声明支持表示有实现，不代表所有配置和故障语义已通过外部认证。

| API key | API | 版本 | 当前证据 |
| --- | --- | --- | --- |
| 0 | Produce | 9 | Java 3.9.1 acks=1/非幂等 smoke；Java records golden；Rust core |
| 1 | Fetch | 12 | Java smoke；Java response records golden；Rust core |
| 2 | ListOffsets | 6 | Java smoke/Rust core；仅 earliest/latest |
| 3 | Metadata | 12 | Java smoke/Rust core |
| 8 | OffsetCommit | 8 | Java classic/range commit；Rust core |
| 9 | OffsetFetch | 8 | Java 重启后读取 committed offset；Rust core |
| 10 | FindCoordinator | 4 | Java classic/range smoke；Rust core |
| 11 | JoinGroup | 6 | Java classic/range smoke；Rust core |
| 12 | Heartbeat | 4 | Rust consumer 路径；短 Java smoke 不作为稳定心跳/超时证据 |
| 13 | LeaveGroup | 4 | Java close 流程/现有 Rust 路径；未独立验证全部错误分支 |
| 14 | SyncGroup | 4 | Java classic/range smoke；Rust core |
| 15 | DescribeGroups | 0 | Java AdminClient describeConsumerGroups smoke；Rust core |
| 16 | ListGroups | 0 | Java AdminClient listConsumerGroups smoke；Rust core |
| 18 | ApiVersions | 0–3 | Rust v0/v3 单测；Java 高版本探测路径 |
| 19 | CreateTopics | 5 | Java 创建 topic；Rust 三节点 metadata 测试 |
| 20 | DeleteTopics | 0 | Java AdminClient deleteTopics + describeTopics 复验；Rust 目录清除测试 |
| 32 | DescribeConfigs | 0 | Java AdminClient describeConfigs smoke；Rust topic/broker 资源测试 |
| 22 | InitProducerId | 2 | Rust 事务路径；真实写失败停服测试；无 Java 事务验证 |
| 24 | AddPartitionsToTxn | 3 | Rust 事务路径；无 Java 事务验证 |
| 25 | AddOffsetsToTxn | 3 | Rust 事务路径；无 Java 事务验证 |
| 26 | EndTxn | 3 | Rust 多分区/远端 marker；非完整故障事务认证 |
| 28 | TxnOffsetCommit | 3 | Rust 事务 offsets 路径；无 Java 事务验证 |
| 102 | 私有 Raft | 0 | Rust 三节点；当前仍与客户端同 listener，仅限原型内部使用 |

Vote/BeginQuorumEpoch/EndQuorumEpoch 不在 broker 支持列表。新增的 DescribeGroups/ListGroups/DeleteTopics/DescribeConfigs 仅声明 v0（v0 为非 flexible 帧；注意 ListGroups v0 响应含顶层 error_code 且无 throttle，DescribeConfigs v0 含 throttle，与 v1+ 不一致），Java 客户端经 ApiVersions 协商回落到 v0。未来需要拆分公共/内部能力清单，目前不伪称已实现认证或 listener 隔离。

Produce v9 与 Fetch v12 的 records 使用 unsigned varint(length + 1)，0 代表 null，1 代表空；此前 int32 编码已修复。这属于线协议纠错，旧自研客户端必须同步更新，不能与旧错误编码版本混用。

协议清单的后续扩展必须同时更新 codec、dispatch、对应外部字节或客户端测试。未知版本目前仍多以关闭连接处理；精确协议错误与更宽版本兼容属于 M1 后续。
