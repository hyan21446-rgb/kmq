> 历史草稿：保留原文供追溯，包含已过时的实现状态及计划，不能作为当前能力或实施依据。请从 [文档入口](../README.md) 阅读新版。原文相对链接以归档前 docs/ 目录为基准。

# xkafka 架构设计（as-built）

| 项 | 值 |
| --- | --- |
| 标题 | xkafka：Apache Kafka broker 核心的 Rust 实现 |
| 作者 | xkafka |
| 日期 | 2026-11-08 |
| 状态 | Draft |
| 代码根 | `/Users/hongzhi/workspace/xdms/xkafka` |
| 上游对照 | `kafka/` @ `ef6a6c1edb449b41e7804ca67793f638674c87ea`（2026-11-06，trunk，晚于 Kafka 4.4.0） |
| 性质 | 已落地架构说明，外加剩余增量计划。不描述尚未写的代码当成已实现。 |

本文只记录仓库里已经能编译、且在 2026-11-08 跑过的测试所覆盖的行为。任务说明与代码冲突时，以代码为准；差异集中在文末「与任务说明的差异」。

## 概述

xkafka 是一套独立的 Rust workspace，用 Kafka 线协议的一组钉死版本，实现 broker 核心路径：生产、拉取、位点、经典消费组、事务、以及控制器元数据的 quorum。它不是把 `kafka/` 里的 Java/Scala 逐行翻译过来。七个 crate 已经存在，`cargo test --offline --tests --bins` 在 2026-11-08 的记录结果是：protocol 6、storage 1、metadata 1、raft 2、coordinator 2、broker 端到端 2。

元数据不走 ZooKeeper，也不走 Kafka 4.x 的 pull KRaft（对 `__cluster_metadata` 做 Fetch）。活着的控制器 quorum 是自写的 push Raft，走私有 inter-broker API `Raft = 102`。用户分区日志是 magic v2 record batch，按 Kafka 的段文件布局落在 `dir/topics`。`__cluster_metadata` 不是用户 topic；Raft 日志是 `dir/raft.log`。`__consumer_offsets` 是可见的内部 topic，但当前实现把它固定成 1 分区、RF=1，并且只写在 group coordinator 本机。

已经能工作的闭环是：一个 Rust 客户端对单节点做 produce、consume、offset commit、事务提交/中止、进程重启后读回；三个 broker 能选出 controller，并把 `CreateTopics` 复制到所有节点的 metadata image。数据面 RF>1、Kafka 官方客户端互操作、SASL/ACL、snapshot、KIP-848 都不在已落地范围内。

## 背景与动机

Kafka 4.x 只有 KRaft，没有 ZooKeeper。对照树 `kafka/` 是只读上游，本仓库的实现目标不是替换那棵树，而是用更小的依赖面把「客户端能说 Kafka 帧、broker 能把核心状态安全地落盘并在重启后读回」这条路径做实。

当前痛点不是缺一个功能清单，而是边界已经形成、但几处正确性缺口还被 RF=1 的端到端测试挡住：

- `EndTxn` 先把内存事务标成 `Complete`，再写 control marker。分区 leader 不是本节点时，状态已经结束，marker 却没写上。单节点 e2e 看不出来。
- 三节点测试 `three_brokers_replicate_metadata` 只断言 metadata 里出现了 topic，不断言用户数据复制，也不断言 HW 推进。
- Fetch 的 `partition_max_bytes` 被收下后丢弃（参数名 `_max_bytes`）。
- 同一监听端口上的 API 102 没有认证。`ApiVersions` 还宣布了 `Vote` / `BeginQuorumEpoch` / `EndQuorumEpoch`，但 `dispatch` 不处理它们，连接会被直接关掉。

因此本文是 as-built 说明。后续编码必须先经过本文「PR Plan」，并在计划被批准之后才改代码。本文不修改任何源文件、`Cargo.toml` 或 `kafka/`。

## 目标与非目标

### 目标

- 线协议与钉死版本的 Kafka schema 对齐，使 `xkafka-client` 与 `xkafka-broker` 能互相说话。
- 单节点上完成：建 topic、produce、fetch、list offsets、经典消费组 join/sync/heartbeat/commit、事务 produce + `READ_COMMITTED` / `READ_UNCOMMITTED`、进程重启后用户日志仍在。已追加进 `__consumer_offsets` 的 offset 记录能回放。只写进协调者内存、但 `append_offsets` 失败仍被应答成成功的提交，重启后不在。见「失败与持久化顺序」。
- 多节点上完成：voter 集合选举、metadata 记录经 Raft 提交后每个节点的 `MetadataImage` 一致。
- 持久化顺序对 metadata 是：内存 propose，再把 `raft.log` 和 `quorum.state` 写成临时文件、`sync_all`、`rename` 盖住具名文件，再应用到 image，然后才应答。今天的代码还不是这个顺序：`File::create` 先截断具名文件，fsync 失败仍会 apply。用户日志 append 后 `sync_data`。
- 保持现有工程约束：edition 2021、Apache-2.0、`publish = false`、workspace resolver 2，不用 serde、bytes、thiserror、clap。每个库 crate 的 `lib.rs` 有 `#![forbid(unsafe_code)]`。二进制入口 `crates/xkafka-broker/src/main.rs` 是另一个 crate root，没有这个属性。

### 非目标

- Kafka Streams、Kafka Connect、MirrorMaker。
- SASL、ACL、TLS、授权位（响应里 `topic_authorized_operations` 固定为 `i32::MIN`）。
- Snapshot、日志压缩、tiered storage、时间索引、事务索引。
- KIP-848 消费组。只做 classic group，协议名只认 `range`。
- 与 Kafka 兼容的 KRaft Fetch pull。API 102 是私有协议。
- 完整协议面。未钉死的 api key / version 直接关连接。
- Java 客户端或 librdkafka 互操作测试。当前没有。
- 把 `kafka/` 当运行时依赖或生成代码来源。

## 已落地范围与验证

Workspace 成员（根 `Cargo.toml`）：

| Crate | 职责 | 直接依赖 |
| --- | --- | --- |
| `crates/xkafka-protocol` | 帧、钉死版本的请求/响应、record batch | `crc32c`、`uuid` |
| `crates/xkafka-storage` | 分区段文件、HW、torn tail | `xkafka-protocol` |
| `crates/xkafka-metadata` | 私有 metadata 记录和 image | `xkafka-protocol`、`uuid` |
| `crates/xkafka-raft` | 同步 push Raft，`step -> Ready` | `xkafka-protocol` |
| `crates/xkafka-coordinator` | 消费组与事务状态机，无 I/O、无 tokio | 无 |
| `crates/xkafka-client` | 单请求连接、range assignor、consumer | `xkafka-protocol`、tokio、`uuid` |
| `crates/xkafka-broker` | TCP、dispatch、`Node`、二进制 | 上述除 client 外的全部，加 tokio、`uuid` |

`xkafka-broker` 的 dev-dependency 才引用 `xkafka-client`。`xkafka-coordinator` 自己复制了一份错误码常量，故意不依赖 protocol，这样状态机可以脱离编解码测试。

2026-11-08 记录的通过测试：

- protocol：`api_versions_v0_and_v3`、`produce_fetch_metadata_roundtrip`、`vote_and_raft_roundtrip`、`batch_roundtrip_and_offset_patch`、`control_marker_kind`、`subscription_and_assignment_roundtrip`（共 6）。
- storage：`append_read_reopen_and_truncate`。
- metadata：`apply_roundtrip`。
- raft：`three_nodes_elect_and_commit`、`sole_voter_commits_locally`。
- coordinator：`first_member_joins_and_second_waits_for_rebalance`、`transactional_epoch_and_staged_offsets`。
- broker e2e：`produce_consume_txn_and_restart`、`three_brokers_replicate_metadata`。

`vote_and_raft_roundtrip` 只覆盖 `VoteRequest` 和 `RaftMessage`。`BeginQuorumEpoch` / `EndQuorumEpoch` 的编解码函数存在，但没有单测，broker 也不分发它们。

二进制入口是 `crates/xkafka-broker/src/main.rs`，手工解析 argv，没有 clap。标志：`--id`、`--port`、`--dir`、`--cluster-id`、`--voter id@host:port`、`--election-ticks`。

## 提案设计

### Crate 边界

```mermaid
flowchart LR
  protocol["xkafka-protocol"]
  storage["xkafka-storage"]
  metadata["xkafka-metadata"]
  raft["xkafka-raft"]
  coordinator["xkafka-coordinator"]
  client["xkafka-client"]
  broker["xkafka-broker"]
  storage --> protocol
  metadata --> protocol
  raft --> protocol
  client --> protocol
  broker --> protocol
  broker --> storage
  broker --> metadata
  broker --> raft
  broker --> coordinator
```

依赖方向是单向的。protocol 不知道 broker。raft 只借用 protocol 里的 `RaftMessage` / `RaftResponse` / `RaftEntry`，选举逻辑不读用户日志。coordinator 返回 `JoinOutcome`、`SyncOutcome`、`EndPlan` 这类纯值；谁把它们编成 Kafka 响应、谁把 offset 追加进 `__consumer_offsets`，都在 `Node`。

运行时只有 broker 和 client 使用 tokio。`GroupCoordinator::advance` 由 broker 的 tick 用 `now_ms()` 推进。Join/Sync/CreateTopics 如果不能马上完成，`Node` 把 `oneshot::Sender` 放进 map，`Broker::serve` 对 `Action::Later` 最多等 10 秒。超时走 `match _ => break`，关掉连接，不回 Kafka 错误码。

`Broker`（`crates/xkafka-broker/src/lib.rs`）持有 `Arc<Mutex<Node>>`、`AtomicBool` 停止位和 `Notify`。`Node::open` 在 `accept` 之前执行。单 voter 时，`open` 最多 tick 64 次。`election_limit` 落在 `[base, 2*base)`。默认 `election_ticks = 10` 时上限是 19，64 次之内会成为 leader，然后 `ensure_bootstrap` propose `RegisterBroker` 和 `CreateTopic("__consumer_offsets")`。若 `--election-ticks` 使 `election_limit > 64`，这 64 次结束时还不是 leader，`ensure_bootstrap` 立即返回；选举和 bootstrap 要等已经启动的 `tick_loop`。多 voter 不在 `open` 里选举，交给后台 tick。

后台两条循环：

- `accept_loop`：接受连接，每条连接一个 `serve` 任务。
- `tick_loop`：每 `tick_ms`（默认 50，下限 10）调用 `Node::tick`，然后 `pump` 把 Raft 出站发出去。每 4 个 tick 做一次 replica fetch。默认 50 ms 时，复制周期是 200 ms。

`serve` 对一个连接串行读帧。帧长不在 `0..=100 MiB`（`MAX_FRAME = 100 * 1024 * 1024`）则断开。未知 api key，或版本不在 `supported_apis()` 的闭区间内，也断开。唯一例外是 `ApiVersions`：版本大于 3 仍处理，响应版本夹到 `0..=3`，响应头永远按 v0（不加 tagged fields）。

### 请求路径

```mermaid
sequenceDiagram
  participant C as TCP client
  participant S as serve
  participant D as dispatch
  participant N as Node
  participant P as protocol codec
  C->>S: int32 length + payload
  S->>P: decode_request_header
  alt Fetch v12
    S->>N: fetch，按 max_wait_ms 每 20 ms 重试
  else 其他已钉死 API
    S->>D: api_key + version + body
    D->>N: produce / metadata / join / raft / ...
  else 未知或版本不对
    S->>C: 关闭连接
  end
  alt Action::Respond
    S->>C: encode_response 帧
  else Action::Silent
    Note over S: acks=0，不写响应
  else Action::Later
    S->>C: 等待 oneshot，最多 10 s，超时则关连接，不回错误码
  else Action::Close
    S->>C: 关闭连接
  end
```

请求头布局（`encode_request_header`）：`api_key i16`、`version i16`、`correlation i32`、`client_id` 永远是 legacy nullable string（`int16` 长度，即使 flexible 版本也如此），flexible 时再加一个空的 tagged fields。响应头是 `correlation i32`，flexible 时加 tagged fields。`ApiVersions` 的响应头函数 `response_header_flexible` 恒为 false。Records 字段永远是 `int32` 长度（nullable 用 -1），不是 compact bytes。见 produce/fetch 的 `write_nullable_bytes`。

`dispatch` 只匹配钉死版本。解码失败返回 `Action::Close`。Raft 102 的请求体是 `RaftMessage`，响应体是 `RaftResponse`，不是再发一个请求。

`Fetch` 不走 `dispatch`。`write_fetch` 在 `min_bytes <= 0`、已经有数据或分区错误、或者超过 `max_wait_ms` 时返回。等待间隔 20 ms。`min_bytes > 0` 且暂时没数据时不立即应答。

出站 Raft：`Node::take_outbound` 对每个 peer 只保留最后一条 `RaftMessage`。`pump` 里每个 peer 的 inflight 集合大小为 1；忙则丢掉这条，下一个 tick 再生成。连接超时 400 ms。replica fetch 也是 400 ms 连接超时，用 `Fetch` v12、`replica_id = 本节点 id`。

关闭：`Broker::shutdown` 把 `AtomicBool` 置位，`notify_waiters`，`abort` 全部 `JoinHandle`，然后 `Node::flush`（对各分区 `sync_data`）。测试在重新打开同一目录之前必须 shutdown。目录上没有 `flock`。两个进程打开同一 `dir` 会同时写 `raft.log` 和段文件。

### 元数据提交路径

活路径是 push Raft，不是 Kafka 的 `Vote` / `BeginQuorumEpoch` / `EndQuorumEpoch` / `Fetch`。

```mermaid
sequenceDiagram
  participant API as CreateTopics 或 ensure_bootstrap
  participant N as Node
  participant R as Raft
  participant Disk as raft.log + quorum.state
  participant Peer as 其他 voter
  API->>R: propose(record.encode())
  R->>R: 内存追加，当前 term 达到多数则 commit
  N->>Disk: persist_ready：整份内容写入临时文件，sync_all 后 rename
  N->>N: apply_committed 更新 MetadataImage
  alt 单 voter，已提交
    API-->>API: 立即成功响应
  else 多 voter，尚未提交
    N->>Peer: API 102 Append 请求
    Peer->>Peer: step、fsync、apply
    Peer-->>N: RaftResponse 作为 RPC 响应
    N->>R: step(Response)
    N->>Disk: 新的 commit_index fsync
    N->>N: apply，唤醒 CreateTopics oneshot
  end
```

今天的 `write_raft_log` 和 `write_hard`（`node.rs`）对具名路径做 `File::create`，先截断，再 `write_all`，再 `sync_all`。`create` 失败可以留下旧文件；`write_all` 失败留下截断或半截文件；`sync_all` 失败时新字节可能已经在具名文件里。图上的替换是 PR-2 的做法：临时文件 `sync_all` 之后再 `rename` 盖住 `raft.log` 和 `quorum.state`。两次 rename 都还没成功时，恢复源是原来的具名文件。只成功了一次时的规则见失败表和 PR-2。

Raft 要点（`crates/xkafka-raft/src/lib.rs`）：

- 日志下标从 0 开始。`commit_index == -1` 表示还没有提交。空日志的 `last_index()` 是 -1。
- 只有当前 term 的条目可以成为新的 commit（`maybe_commit` 检查 `term_at(candidate) == Some(self.term)`）。
- 当选后立刻追加一条空 data 的 no-op，再广播、再尝试提交。`apply_committed` 跳过空 data，不把它当成 metadata 记录。
- 唯一 voter：`start_election` 发现 `voters.len() == 1` 时直接 `become_leader`，多数是 1，本地提交。只有 `election_limit <= 64` 时，`Node::open` 才保证在 `accept` 之前做完。更大的 `--election-ticks` 见上一节。
- 选举超时抖动：`election_limit = base + (mixed % base)`，落在 `[base, 2*base)`。`base` 是 `election_ticks`，默认 10。`heartbeat_timeout` 在 `Node::open` 里写死为 1，所以 leader 每个 tick 都 `broadcast`。`send_append` 读的是已经在内存里的 `Raft::log`。默认 tick 50 ms 时，选举窗口大约是 10 到 19 个 tick，也就是 500 ms 到 950 ms。这个数只是默认参数乘出来的，不是 SLO。
- `Ready` 带 `messages`、`hard_state`、`appended`、`truncated_from`、`committed`。`take_ready` 在返回 `Ready` 之前就把 `applied_cursor` 推到 `commit_index`。这发生在 `persist_ready` 之前。broker 在每个节点上应用 `committed`，包括 follower。`Raft::restore` 把 commit 设成 `hard.commit_index.min(log.len() as i64 - 1)`（空日志则是 -1），`applied_cursor` 等于这个夹住后的值。已经落在该 commit 以内的条目不会再交出来。新的 `raft.log` 配旧的 `quorum.state` 时，多出来的后缀在 commit 之上，下一次当前 term 的提交会重新交出。`Node::open` 按文件里的 `hard.commit_index` 对 `load_raft_log` 的结果做 `take`，日志比这个下标短时，image 只含还在的那些条目。跳过 `apply_committed` 不会让下一次 tick 把已经越过 `applied_cursor` 的条目再放进 `Ready.committed`。
- 公共类型是 `Envelope::{Request, Response}` 和 `Raft::step -> Ready`。broker 不把 Raft 状态机藏进异步运行时。

Metadata 记录是 legacy、非 flexible 的私有字节（`MetadataRecord::encode`），一条 Raft entry 一次原子变更：

| type 字节 | 变体 | 内容 |
| --- | --- | --- |
| 1 | `RegisterBroker` | id、host、port、nullable rack |
| 2 | `CreateTopic` | 整个 topic：name、uuid、internal、全部分区 |
| 3 | `RemoveTopic` | topic uuid |

没有分区级增量、没有 ISR 变更记录、没有特征级别记录。`MetadataImage::apply` 不写 `controller_id`。该字段由 `Default` 得到 0，之后一直是 0。`Node::metadata` 对外报告 `raft.leader_id().unwrap_or(-1)`。

`CreateTopics`（`Node::create_named`）：

- 名字必须通过 `valid_topic`：非空、不是 `.` / `..`、长度不超过 249、只含 ASCII 字母数字和 `.` `_` `-`。
- 已存在返回 `TOPIC_ALREADY_EXISTS`。
- 不是 Raft leader 返回 `NOT_LEADER_OR_FOLLOWER`（不是 Kafka 的 `NOT_CONTROLLER`）。
- `num_partitions == -1` 当成 1。分区数或副本数非法返回对应错误码。副本数不能大于 `placement_brokers()`。
- 无显式 assignment 时按 broker id 轮转放置。leader 是副本列表的第一个，`leader_epoch = 0`，ISR 初始等于副本集。之后没有 ISR 收缩或扩张。
- `validate_only` 不 propose。
- propose 之后如果 image 里已经有这个名字（单 voter 会立刻提交），立即响应。否则 `Action::Later`，等 `apply_committed` 里 `resolve_create`。
- 自动创建只在 `Metadata` 请求带 `allow_auto_topic_creation`、broker 配置允许（默认 true）、本节点是 Raft leader、名字不以 `__` 开头且合法时发生。`create_named` 的 `Wait` 被 `let _ =` 丢掉，所以自动创建不会等 quorum；只有 propose 后 image 已经看得到，当次 `Metadata` 响应才会带上它。

`__consumer_offsets` 由 leader 的 `ensure_bootstrap` 创建：1 分区，副本和 ISR 只有当时的 leader 自己，`internal = true`。topic id 是 `Uuid::new_v4()`。用户 topic 也是随机 uuid。

### Produce、Fetch 与 HW

```mermaid
sequenceDiagram
  participant C as Producer
  participant N as Node::produce_partition
  participant T as TxnCoordinator
  participant L as Log
  C->>N: Produce v9，acks
  N->>N: image 中必须是 leader，否则 NOT_LEADER_OR_FOLLOWER
  opt 带 transactional_id
    N->>T: prepare_produce，分区加入事务，状态 Ongoing
  end
  N->>N: check_sequences
  N->>L: append：校验 batch、assign_batch_offset、写段、sync_data
  N->>N: commit_sequences，refresh_hw
  alt acks = 0
    N-->>C: Silent，连错误也不回
  else acks = 1
    N-->>C: base_offset，不等副本
  else acks = -1 且 HW 已到 LEO
    N-->>C: NONE
  else acks = -1 且 HW 落后
    N-->>C: NOT_ENOUGH_REPLICAS，不阻塞
  end
```

`Log::append`（`crates/xkafka-storage/src/lib.rs`）先 `decode_batches`。压缩属性非 0 会在 protocol 层失败。每个 batch 用 `assign_batch_offset` 改写 `baseOffset` 和 `partitionLeaderEpoch`。这两项在 CRC 覆盖范围之外。CRC32C 从 attributes 起算，起点就是帧内偏移 21。`assign_batch_offset` 和 `read_batch_last_offset_delta` 都按这个偏移。改这两项不用重算 CRC。随后 `sync_data`。空 records 不写盘，`base_offset = -1`。

`Log::read` 是 `&mut self`，因为它要 `seek` 段文件。语义：

- `offset == LEO`：空成功。
- `offset` 不在 `[log_start, LEO]`：`OffsetOutOfRange`，broker 把它变成 `OFFSET_OUT_OF_RANGE`。
- 消费者的上界是 HW。`HW <= offset <= LEO` 时返回空记录，不是错误。
- `replica_id >= 0` 的上界是 LEO，返回原始 batch，包含 control record。隔离级别不参与这个上界。

HW 文件是分区目录里的 `hw`，8 字节大端 `i64`。今天的 `set_high_watermark` 先把内存里的 `self.hw` 改掉，再 `write_hw`。`write_hw` 用 `truncate(true)` 打开具名文件，所以打开成功之后、`write_all` 或 `sync_data` 失败时，旧的 8 字节已经不在。失败之后 `read_hw` 读不到 8 字节就返回 `None`，下次 `Log::open` 会把 HW 取成当时的 LEO。`refresh_hw` 用 `let _` 丢掉这个 `Result`，内存 HW 可以停在磁盘上已经没有的值。`Log::open` 在能读出 8 字节时用 `read_hw().min(LEO)`，不会把偏低的检查点抬到 LEO。没有完整 `hw` 文件时，HW 取打开当时的 LEO。`open` 本身不看 ISR，也不重算 HW。torn tail：`Segment::recover` 遇到截断帧或 CRC 失败就停，并把文件 `set_len` 到最后一个好 batch。Raft 日志装载同样在半条记录处停下，不把半条放进内存。

今天的 `refresh_hw`：HW 从 LEO 起，对 ISR 里除自己以外的每个副本取 `min(follower_end)`。`follower_end` 对从未 `note_follower` 的副本 `unwrap_or(0)`，和「已经记下 0」无法区分。RF=1 时 ISR 只有自己，循环跳过自己，HW 等于 LEO。这发生在下一次 `refresh_hw`，不是 `Log::open`。RF>1 重启后 `followers` 是空 map，今天的下一次 `refresh_hw` 会把 HW 压到 0。这是当前代码。无编号的 HW 检查点修复替换它，不把「缺席就不参加 min、起点仍是 LEO」当成修复：那样第一次 produce 会把 HW 抬到新 LEO，`acks=-1` 会返回 `NONE`。替换后的数是：任一其他 ISR 成员还没有 `note_follower` 记录时，HW 停在 `open` 时装入的检查点，再夹到当前 LEO。它不降到 0，也不升到这次 append 之后的新 LEO。文件里真正记下的 `follower_end == 0` 参加 `min`。每个其他 ISR 成员都有记录之后，HW = `min(LEO, 这些 end)`。`note_follower` 仍记下 follower 已经拥有的 `fetch_offset`，所以追上之后仍有一轮滞后。RF=1、ISR 只有本节点时，知道 image 之后仍把 HW 抬到 LEO 并写出 `hw`。因此 PR-6 里第一次 RF>1 的 `acks=-1` produce 仍然立刻是 `NOT_ENOUGH_REPLICAS`。

副本拉取是尽力而为。`replica_plan` 跳过 `__consumer_offsets`，只为「本节点在副本集里、且不是 leader」的分区向 metadata 里的 leader 发 Fetch。leader 在 `fetch_partition` 里用请求里的 `fetch_offset` 调用 `note_follower`，这个值是 follower 已经拥有的数据的终点，不是本次响应即将给出的新 LEO。所以 leader 的 HW 至少落后一轮 fetch。三节点测试没有覆盖这条路径。

follower 的 `ingest_replica` 用 `suffix_at` 找 `base == 本地 LEO` 的后缀再 `append`。`append` 会再次分配 offset。对齐时 base 不变。若 `base > leo`（空洞，不是多余的后缀），`suffix_at` 返回 `None`，复制停住。`Log::truncate_to` 只能丢掉 `base >= new_end` 的本地 batch，填不上空洞。分区 leader 和 ISR 自 `CreateTopic` 之后不再变，没有分区级选举。

leader 的 HW 在「送出字节的那一次 Fetch」里并不前进到新 LEO。`note_follower` 记下的是请求里的 `fetch_offset`，也就是 follower 已经拥有的终点。leader HW 要等下一轮 Fetch 才看到这次送出的数据。follower 再把本地 HW 设成 `leader_hw.min(leo)`，所以 follower 看到这个新 HW 还要再晚一轮。

幂等序列键是 `(producer_id, epoch, topic, partition) -> next`。期望值从 0 开始，成功后加上 `last_offset_delta + 1`。`commit_sequences` 在 `refresh_hw` 和 acks 判断之前执行。因此 `acks=-1` 得到 `NOT_ENOUGH_REPLICAS` 时，batch 已经在日志里，序列也已经前进，响应里仍带 `base_offset`。用同一 `(producer_id, epoch, sequence)` 重试会得到 `INVALID_REQUEST`（42），不是再追加一次，也不是成功。`producer_id < 0`、`base_sequence < 0`、或 control batch 跳过检查。不匹配一律是 `INVALID_REQUEST`，不是 Kafka 的 `OUT_OF_ORDER_SEQUENCE_NUMBER`（45）。序列表只在内存，重启即失。

`Produce` 的 `timeout_ms` 不用于等待副本。`acks=-1` 要么当次 HW 已经跟上，要么立刻 `NOT_ENOUGH_REPLICAS`。这条不改成阻塞等待。PR-6 的测试按这个返回值写。

### 消费组状态机

经典组，不是 KIP-848。`GroupCoordinator` 只接受协议名 `range`，否则 `INCONSISTENT_GROUP_PROTOCOL`。请求里的 `protocol_type` 没有被检查，尽管客户端发送 `"consumer"`。`group_instance_id` 不参与状态。

leader 是 `BTreeMap` 的最小 member id。Range assignor 在客户端 `Consumer::plan_assignments`，不在服务端。服务端只保存 leader 在 `SyncGroup` 里交来的 assignment 字节。

空 member id：`MEMBER_ID_REQUIRED`，并生成 `m-{node_id}-{n}`。broker 默认 `rebalance_delay_ms = 40`。coordinator 单测用的是 100 ms，那不是 broker 默认值。`JoinGroupRequest.rebalance_timeout_ms` 在 `messages/group.rs` 里解码，`xkafka-client` 发送 10_000，但 `Node::join` 不读它。`GroupCoordinator::advance` 只等 `preparing_since + rebalance_delay_ms`。session timeout 来自请求，再平衡超时不来自请求。`session_timeout_ms.max(1)` 只用于过期判断。Kafka classic 客户端的 rebalance timeout 常常是分钟级；这里的 Preparing 定时器是 40 ms。不要在别的 PR 里顺手改成遵守客户端的这个字段。

session timeout 到来时，`Node::tick` 调用 `advance`，`expire` 删掉成员；若组不空且不在 Preparing，则进入 Preparing。`commit_offset` 在 `generation >= 0` 为假时跳过成员检查。不限于 `generation == -1`：任何负的 generation 都跳过。事务路径和「尚未入组就提交」用的是 -1。

```mermaid
stateDiagram-v2
  [*] --> Empty
  Empty --> Completing: 第一个成员 join，generation 定为 1
  Completing --> Stable: leader 的 SyncGroup 写入 assignment
  Stable --> Preparing: 新成员、metadata 变化、leave 或 session 超时
  Completing --> Preparing: Completing 期间成员关系再变
  Preparing --> Completing: 已满 rebalance_delay，generation 加 1
  Stable --> Empty: 最后一个成员离开
  Preparing --> Empty: 最后一个成员离开
  Completing --> Empty: 最后一个成员离开
```

代码里的状态名是 `Empty`、`Stable`、`Preparing`、`Completing`，不是 Kafka 的 `PreparingRebalance` / `CompletingRebalance`。行为对应关系：

- 空组的第一个成员：`become_stable(1)` 之后立刻把状态改成 `Completing`，`pending = false`，Join 马上返回。组要等 leader 的 `SyncGroup` 才到 `Stable`。
- 已在组内且 metadata 相同：`Stable` 或 `Completing` 都直接返回当前 generation，不重新平衡。
- 其他 Join：`begin_prepare`，`pending = true`，broker 把 oneshot 放进 `join_waiters`。`advance` 到时后 generation 做 `saturating_add(1).max(1)`，状态回到 `Completing`，只唤醒 `pending_join` 里的成员。
- `SyncGroup` 在 `Preparing` 返回 `REBALANCE_IN_PROGRESS`。generation 不符返回 `ILLEGAL_GENERATION`。未知成员返回 `UNKNOWN_MEMBER_ID`。leader 在 `Completing` 时清掉旧 assignment、写入新的，并把其他成员的 waiter 唤醒。非 leader 若 assignment 还没到，`pending = true`。

Offset 存在 coordinator 内存，同时追加到本地 `__consumer_offsets` 分区 0。记录格式是私有的：type 字节 1、group、topic、partition、offset、epoch、metadata。重启时 `replay_offsets` 从 log start 读到 LEO，后写覆盖先写。组成员、generation、assignment 不落盘。重启后 offset 还在，组是空的，客户端必须重新 Join。

`FindCoordinator`：对排序后的 broker id 做 FNV-1a 32 位（offset basis `2166136261`，prime `16777619`），`ids[hash % len]`。任何 broker 都回答，不要求自己是 coordinator。Group、offset、以及带 transactional id 的 txn RPC，若 `owns(key)` 为假，返回 `NOT_COORDINATOR`。`InitProducerId` 只有 `transactional_id` 是 `Some` 时才做这个检查。`transactional_id` 为空时，任意节点分配 id，epoch 0，不插入 `by_id`。broker 列表为空时退回本节点 id。`RegisterBroker` 还没提交时，`placement_brokers` 使用配置里的 voter id。

`__consumer_offsets` 的 metadata leader 是创建它的那个 Raft leader，但真正追加 offset 记录的是 group coordinator 进程。`replica_plan` 不复制这个 topic。协调者挂了没有转移。客户端走 `OffsetFetch` RPC，不读这个 topic 的 leader，所以单协调者重启能读回；别的 broker 的磁盘上没有这些 offset。

### 事务与 READ_COMMITTED

`TxnCoordinator` 也是纯内存。`dir/producer.id` 只持久化下一个 producer id（大端 `i64`，`sync_all`），不持久化 transactional id、epoch、分区集合或 staged offset。`InitProducerId` 的 `transaction_timeout_ms` 被解码后忽略，没有事务超时。

- 没有 transactional id：任意节点分配 id，epoch 0，不插入 `by_id`。不返回 `NOT_COORDINATOR`。
- 新的 transactional id：分配 id，epoch 0，状态 `Empty`。
- 已有 transactional id：`epoch = epoch.saturating_add(1)`，清空分区和 staged offset，状态回到 `Empty`。
- `AddPartitionsToTxn`、带 transactional id 的 Produce（`prepare_produce`）、`AddOffsetsToTxn`、`TxnOffsetCommit` 都会把状态变成 `Ongoing`。Produce 会自动把分区加进事务，不要求事先 `AddPartitionsToTxn`。`prepare_produce` 在状态已经是 `Complete` 时也把它改回 `Ongoing`，不增加 epoch。epoch 只在已有 transactional id 的 `init` 里用 `saturating_add` 增加。同一 epoch 因此可以有下一笔事务。
- `AddOffsetsToTxn` 的 group id 不使用，也不把 `__consumer_offsets` 加进事务分区。
- `TxnOffsetCommit` 只 `stage_offsets`。今天 `EndTxn(commit=true)` 在 `Complete` 之后才调用 `apply_pending_offsets`，而那个函数先 `store_offset` 再 `append_offsets`。`commit=false` 丢掉 staged offset。PR-1 把这个顺序倒过来：进入 `Complete` 之前先追加（中止则丢弃）；追加失败则保持 `Ongoing`。
- `EndTxn` 只接受 `Ongoing`，否则 `INVALID_TXN_STATE`。producer id 不符是 `UNKNOWN_PRODUCER_ID`，epoch 不符是 `INVALID_PRODUCER_EPOCH`。

`end` 在返回 `EndPlan` 之前就把状态设为 `Complete`，清空 `partitions`，并在提交时 `mem::take` 走 `pending_offsets`（中止则 `clear`）。`Node::end_txn` 的顺序是先 `txns.end()`，再 `write_txn_markers`。marker 是 `RecordBatch::control_marker`：attributes `0x20 | 0x10`，key 里 version 0 加 kind（0 提交，1 中止）。`write_txn_markers` 按分区追加并 `refresh_hw`，第一个 `NOT_LEADER_OR_FOLLOWER` 或 append 错误就返回。前面的分区留下 control batch。此时 staged offset 已经不在事务里，`apply_pending_offsets` 也不会跑，所以它们也不在组日志里。重试会得到 `INVALID_TXN_STATE`。RF=1 的 `produce_consume_txn_and_restart` 隐藏了这一点。

`filter_committed` 对第二个 abort marker 走 `open.remove(...).unwrap_or(batch.base_offset)`，再 push 一条 `AbortedTransaction`。重复的 commit marker 大多只是对已经删掉的 key 做一次 `remove`。同一轮 `EndTxn` 的重试不该再写一条 marker。跳过只看该分区里这个 `producer_id` 和 epoch 的最后一条 batch：它已经是同 kind 的 control batch 才跳过。同一 epoch 里新的非 control 事务 batch 是下一笔事务，要自己的 marker。marker 后面的非事务 batch 不算新事务。`control_marker` 的 key 没有事务代号。进入 `Complete` 之前先追加 staged offset，或在中止时丢掉它们。

`READ_COMMITTED` 的 LSO 是一个数：未完成事务的最小首 offset，没有未完成事务则是 HW，再与 HW 取 min（`stable_offset`）。`filter_committed` 两遍：先按 `(producer_id, epoch)` 把 abort 分出来，再吐出 `base_offset < LSO` 且不是 control、且不在 abort 集合里的 batch。跨过 LSO 的 batch 会按记录裁剪后重新编码。响应里的 `AbortedTransaction` 只有 `producer_id` 和 `first_offset`，epoch 留在内部集合里。

`READ_UNCOMMITTED` 返回 HW 以下的原始 batch，包含 control record。客户端 `record_values` 会跳过 control batch。`Consumer::poll` 固定使用 `READ_UNCOMMITTED`。

### 磁盘布局

```text
{dir}/
  cluster.id          文本，首次启动写入；已存在则忽略新的 --cluster-id
  quorum.state        20 字节：魔数 XKQ1，term i32，voted_for i32（-1 表示 None），commit_index i64
  raft.log            重复的 (term i32, len u32, data)。不是用户 topic。今天整文件 `File::create` 重写；PR-2 改为临时文件 rename
  producer.id         下一个 producer id，i64 大端
  topics/
    {topic}-{partition}/     只按最后一个 '-' 切开
      {baseOffset:020}.log   magic v2 batch
      hw                     HW，i64 大端
```

默认 `segment_max_bytes` 是 1 GiB（`1024 * 1024 * 1024`）。活动段长度已经不小于该值、且长度大于 0 时，下一次写入才滚动。`append_read_reopen_and_truncate` 把上限设成 80。一条一字节 value 的 magic v2 batch 是 69 字节（61 字节前缀加 8 字节 record）。第一条写入后段长 69，仍小于 80，第二条仍进同一个段，不会出现第二个 `{base:020}.log`。该测试断言的是重启和 `truncate_to`，不是多段。滚动条件本身如上，和 1 GiB 默认值一起是契约；多段文件不是这个测试覆盖的。

`__cluster_metadata` 不出现在 `topics/`。Vote 编解码测试里用这个名字只是为了凑一条 Kafka Vote 帧。

磁盘上没有 `.index` / `.timeindex`。`Segment` 在内存里保留 `(base_offset, file_pos)`，`recover` 时重建。没有 leader-epoch checkpoint，没有 cleaner offset，没有 lock 文件。

### 失败与持久化顺序

Metadata 的目标顺序，单 voter 上确实是同一把 `Node` 锁里做完的：

1. `Raft::propose`、`step` 或 `tick` 先改内存日志、term、commit。`take_ready` 把 `applied_cursor` 设成 `commit_index`，然后才把 `Ready` 交给 `absorb`。
2. `Node::absorb` 调用 `persist_ready`。今天：有截断或追加时 `File::create` 截断 `raft.log`，再 `write_all` 和 `sync_all`；hard state 脏了就同样截断并重写 `quorum.state`。两个文件各自写，一个 `Ok` 一个 `Err` 是正常结果。`Node::raft_log` 在这次写入之前更新。`Raft::log` 在第 1 步就已经更新，不在 `absorb` 里改。PR-2 把具名文件的出现改成临时文件、`sync_all`、再 `rename`。
3. 今天的代码接着把 `Ready.messages` 放进 `outbound`，再 `apply_committed`。fsync 失败时这两步仍然发生。
4. 函数返回后，RPC 层才写响应或完成 oneshot。

崩溃窗口：

| 窗口 | 结果 |
| --- | --- |
| propose 之后、两次 rename 都还没成功时进程消失 | 客户端还没看到成功。内存里的 `applied_cursor` 随进程消失。PR-2 要求先写临时文件并 `sync_all`，再 `rename`。这一窗口的恢复源是原来的 `raft.log` 和 `quorum.state`。今天的 `File::create` 不满足这一点：具名文件可能已经是截断或半截内容。 |
| 只成功了一次 rename | 新的 `raft.log` 配旧的 `quorum.state`：重启会装入这段尚未提交的后缀，下一次当前 term 的提交把它重新交出来。新的 `quorum.state` 配一条更短或已被截断的 `raft.log`：`Raft::restore` 用 `hard.commit_index.min(log.len() as i64 - 1)` 夹住，`Node::open` 只重放还在的条目。这不是 propose 之前的那份日志。 |
| 两次 rename 都成功、响应之前进程消失 | 重启按新文件重放 image。客户端重试 `CreateTopics` 得到 `TOPIC_ALREADY_EXISTS`。可接受。 |
| `write_raft_log` / `write_hard` 返回错误 | 今天 `let _ =` 把错误吃掉，然后照样 `apply`、入队 outbound，并可能应答成功。`applied_cursor` 已经越过这些条目，下一次 `tick` 不会把它们再放进 `Ready.committed`，但 `send_append` 仍会从内存日志把未落盘的后缀发出去。对端可以 fsync 并提交。本节点重启后磁盘和 quorum 分叉。只拒绝以后的 `propose` 不够，`tick_loop` 还在。不可接受。PR-2 停掉 tick，同时拒绝 `step` 和 `propose`，并且不把这份 `Ready` 的消息入队。磁盘恢复按上面两行，而不是「具名文件一定还是旧字节」。 |
| 用户段 `sync_data` 失败 | `produce_partition` 把存储错误映射成 `INVALID_REQUEST`。可接受。这不覆盖后面的 `hw` 文件。 |
| 段已经 `sync_data`，`hw` 还没 durable | 今天 `set_high_watermark` 先改内存 `hw`，`write_hw` 用 `truncate(true)`，失败被 `refresh_hw` 丢掉，produce 仍可能返回成功。截断式写入失败不等于旧检查点还在。HW 修复改成临时文件、`sync_data` 或 `sync_all`、再 `rename`。rename 还没成功时，内存 HW 回到仍在具名文件里的值（没有完整文件则回到 `open` 时装入的值），不回到这次想写的新 HW。batch 不回滚，序列已经前进。`write_hw` 失败必须让 produce 失败。RF=1：本节点是唯一 ISR 成员时，打开并知道 image 之后把 HW 抬到 LEO 并写出 `hw`。RF>1 不在 `open` 里重算。今天的空 `followers` map 会在下一次 `refresh_hw` 把 HW 压到 0；修复替换这个公式，见 Produce 一节的数。已记下的 0 仍参加 `min`。 |
| `OffsetCommit` 或提交事务的 offset 追加失败 | 今天 `finish_offset_commit` 先 `commit_offset`（内存，错误码 `NONE`），再 `append_offsets`。`append_offsets` 忽略 `get_or_create` / `append` 失败，响应不变。`apply_pending_offsets` 同样先 `store_offset` 再追加，失败仍吞掉。客户端可以拿到成功，重启后记录不在。这不是「重启总能恢复已应答的 offset」。PR-1：先做成员和 generation 检查，只把通过的分区放进 `append_offsets`。检查失败不写日志。`append_offsets` 成功之后才 `store_offset`；失败则不返回 `NONE`，也不改内存。`EndTxn` 在进入 `Complete` 之前做这次追加；失败则保持 `Ongoing`，留下 `pending_offsets` 和 `partitions`，并返回错误。 |
| `EndTxn` 已 `Complete`、marker 未写完，staged offset 已取走 | 见上文。分区上可能已有 control batch，offset 两边都不在。不可接受。PR-1 在全部本地 marker 成功之前不取走 `pending_offsets`、不清 `partitions`。marker 已经写上之后、offset 追加失败时也不进入 `Complete`。 |
| `Action::Later` 等满 10 秒 | `serve` 关连接，没有 Kafka 错误码。调用方只能看见断开。 |
| 两个 broker 共用一个 `dir` | 没有文件锁。`File::create` 会截断 `raft.log`。不可接受，但是否加锁仍是开放问题 3，对应 PR-5，不是本表其他行的前提。 |

用户日志没有 group commit，也没有 linger。每个 append 都 `sync_data`。Raft 日志不是追加写，而是每次变更重写整个文件。metadata 体量小的时候这能工作；它不是用户数据路径。

关闭时只再刷一次分区日志，不再额外写 Raft。Raft 在每次 `absorb` 时已经尝试 sync。`abort` JoinHandle 可能打断正在写响应的连接，但不会把已 fsync 的 metadata 回滚。

副本和事务状态的恢复边界：重启能恢复已经通过 rename 成为具名文件的 Raft 日志所对应的 image、用户段、完整 `hw` 文件里的检查点（不是内存里超前的那个值，也不是被 `truncate(true)` 写坏的短文件）、已经写进 `__consumer_offsets` 的 offset 记录、下一个 producer id。不能恢复：组成员、未完成事务、只存在于内存的 offset 或 staged offset、幂等序列。`followers` 这个 map 是空的。`Log::open` 不因此重算 HW。今天的下一次 `refresh_hw` 才会用空 map，RF>1 时把 HW 压到 0，RF=1 也要等那次 `refresh_hw` 才再变成 LEO。这是当前代码。HW 检查点修复替换 RF>1 的这一步：没有 `note_follower` 记录的其他 ISR 成员不把 HW 打成 0，也不让它升到新 LEO；HW 停在打开时的检查点（夹到 LEO）。RF=1 仍在知道 image 之后抬到 LEO。

### 客户端

`Client` 一条 TCP 连接同时只有一个请求。`correlation` 递增，对不上就报错。`produce` 每次调用编一个 batch。`acks=0` 用 `send_only`，不等响应。

`Consumer`：`ensure` 里空 member id 则 Join 直到拿到 `MEMBER_ID_REQUIRED` 给出的 id，再 Join、由 leader 做 range 分配、Sync、Fetch、Commit。没有已提交 offset 时 `list_offsets(..., EARLIEST_TIMESTAMP)`，也就是 `auto.offset.reset = earliest`。不解析 partition leader，`NOT_LEADER_OR_FOLLOWER` 直接当错误返回。这和单节点 e2e 匹配，和 RF>1 不匹配。

没有 pipeline，没有元数据缓存刷新后的重路由，没有隔离级别开关（poll 固定 `READ_UNCOMMITTED`）。

### 与任务说明的差异

下列条目以代码为准：

- `BeginQuorumEpoch` v0 和 `EndQuorumEpoch` v0 的编解码是非 flexible 的，函数也在 `messages/quorum.rs`。它们没有单测。broker `dispatch` 没有对应分支，尽管 `supported_apis()` 宣布了这三个 quorum key。客户端发它们会把连接关掉。Vote 请求有 roundtrip 单测，同样不会进入活选举。
- `MetadataImage.controller_id` 从未赋值，默认 0，不是 -1。对外的 controller id 只来自 `Raft::leader_id()`。
- 组状态标识符是 `Preparing` / `Completing`，不是 Kafka 枚举名。
- 序列错误码是 `INVALID_REQUEST`，不是 `OUT_OF_ORDER_SEQUENCE_NUMBER`。
- 非 leader 的 `CreateTopics` 返回 `NOT_LEADER_OR_FOLLOWER`。
- `transaction_timeout_ms` 未执行。`protocol_type` 未检查。`JoinGroupRequest.rebalance_timeout_ms` 也未执行。Preparing 的唯一计时器是 `BrokerConfig.rebalance_delay_ms`，默认 40。`session_timeout_ms.max(1)` 只用于成员过期。
- `AddOffsetsToTxn` 不把 offset topic 放进事务分区，marker 只写用户分区。
- broker 默认再平衡延迟是 40 ms，不是 coordinator 单测里的 100 ms，也不是客户端送来的 10_000。
- `raft.log` 是整文件重写，而且 `File::create` 先截断具名文件。fsync 失败被忽略，`applied_cursor` 在写入之前已经前进。PR-2 改成临时文件再 rename，不改 `XKQ1` 的 20 字节布局。
- Fetch 的 `partition_max_bytes` 确实被忽略。`read_span` 循环调用 `Log::read(offset, 1_048_576, until)` 再拼起来。非提交路径是 `read_span(log, fetch_offset, until)`。`READ_COMMITTED` 的 Fetch 和 latest `ListOffsets` 另走 `read_span(log, start, hw)`，再交给 `filter_committed` 或 `stable_offset`。`Log::read` 自己的 `max_bytes` 允许第一个 batch 超过上限（`records` 仍为空时不截断）。只把 `partition_max_bytes` 传进一次 `read`、不停响应侧的拼接，响应仍是整段。请求级 `max_bytes` 同样不限制用户 Fetch 的拼装结果。PR-3 只截断放进 Fetch 响应的字节，不给这条从 log start 扫到 HW 的扫描加帽。

## API 与接口

钉死版本。除注明外，请求头在该版本是 flexible 的。响应头与请求头一致，但 `ApiVersions` 的响应头永远不是 flexible。

| API | key | 版本 | 头 |
| --- | --- | --- | --- |
| Produce | 0 | 9 | flexible |
| Fetch | 1 | 12 | flexible |
| ListOffsets | 2 | 6 | flexible |
| Metadata | 3 | 12 | flexible（实现里 Metadata 从 v9 起 flexible） |
| OffsetCommit | 8 | 8 | flexible |
| OffsetFetch | 9 | 8 | flexible（实现里 OffsetFetch 从 v6 起 flexible） |
| FindCoordinator | 10 | 4 | flexible |
| JoinGroup | 11 | 6 | flexible |
| Heartbeat | 12 | 4 | flexible |
| LeaveGroup | 13 | 4 | flexible |
| SyncGroup | 14 | 4 | flexible |
| ApiVersions | 18 | 0–3 | 请求在 v3 起 flexible；响应头恒为 v0 |
| CreateTopics | 19 | 5 | flexible |
| InitProducerId | 22 | 2 | flexible |
| AddPartitionsToTxn | 24 | 3 | flexible。字段是 V3AndBelow：`transactional_id`、`producer_id`、`producer_epoch`、topics。不是 v4 的 transactions 数组 |
| AddOffsetsToTxn | 25 | 3 | flexible |
| EndTxn | 26 | 3 | flexible |
| TxnOffsetCommit | 28 | 3 | flexible |
| Vote | 52 | 0 | flexible。只编解码，不服务 |
| BeginQuorumEpoch | 53 | 0 | 非 flexible。只编解码，不服务 |
| EndQuorumEpoch | 54 | 0 | 非 flexible。只编解码，不服务 |
| Raft | 102 | 0 | flexible。私有，不是 Kafka 标准 key |

`CreateTopics` v5 响应在每个 topic 的 `replication_factor` 之后写 unsigned varint `0`，也就是 configs 的 compact null。解码器若看到非空 config 数组，返回 `"create topics config echo is not decoded"`。请求侧的 configs 可以解码，broker 不保存它们。

`AddPartitionsToTxn` v3 的结构体就是 `AddPartitionsToTxnRequest { transactional_id, producer_id, producer_epoch, topics }`。没有 v4 的 `Transactions` 数组。

Raft 102 消息：type 1 是 Vote（term、candidate、last index、last term），type 2 是 Append（term、leader、prev index、prev term、leader commit、compact entries）。响应 type 1 / 2 对应 `RaftResponse::Vote` 和 `Append`。条目 data 是 compact bytes。这与 Kafka record batch 无关。

错误码以 `xkafka-protocol/src/api.rs` 为准。broker 实际会返回的包括：`OFFSET_OUT_OF_RANGE` 1、`UNKNOWN_TOPIC_OR_PARTITION` 3、`NOT_LEADER_OR_FOLLOWER` 6、`COORDINATOR_NOT_AVAILABLE` 15、`NOT_COORDINATOR` 16、`NOT_ENOUGH_REPLICAS` 19、`ILLEGAL_GENERATION` 22、`INCONSISTENT_GROUP_PROTOCOL` 23、`UNKNOWN_MEMBER_ID` 25、`REBALANCE_IN_PROGRESS` 27、`TOPIC_ALREADY_EXISTS` 36、`INVALID_PARTITIONS` 37、`INVALID_REPLICATION_FACTOR` 38、`INVALID_REQUEST` 42、`INVALID_PRODUCER_EPOCH` 47、`INVALID_TXN_STATE` 48、`UNKNOWN_PRODUCER_ID` 59、`MEMBER_ID_REQUIRED` 79。`throttle_ms` 恒为 0。`preferred_read_replica` 恒为 -1。

Record batch：magic `2`。不支持压缩。control marker 的 attributes 是 `0x20 | 0x10`。`assign_batch_offset` 只改前 8 字节和字节 12..16。

客户端公共入口在 `xkafka-client`：`Client::connect`、`produce` / `produce_txn`、`fetch`、`Consumer::poll` / `commit`。没有异步 trait，没有 mock 接口。broker 库的稳定入口是 `BrokerConfig`、`Broker::start`、`Broker::shutdown`、`Voter`。

## 数据模型

内存：

- `MetadataImage`：`brokers`、`topics`（按 uuid）、`names`（名字到 uuid）。`controller_id` 无效。
- `Raft` 自己的 `log: Vec<RaftEntry>`，以及 `Node::raft_log` 的另一份拷贝。持久化写的是 `Node` 这份。`Raft::log` 在 `propose` / `step` / `append_local` 里增长，早于 `absorb`。`Node::raft_log` 在 `persist_ready` 开头更新，然后文件写入的错误被忽略。fsync 失败时两份内存都超前于磁盘，但 `absorb` 里面只动 `Node` 那份。
- `LogManager`：`(topic, partition) -> Log`。`Log` 含段、`next_offset`、`log_start`、`hw`、`followers`。
- `GroupCoordinator`：组、成员、assignment、offset map。
- `TxnCoordinator`：`transactional_id -> {producer_id, epoch, state, partitions, pending_offsets}`。
- `Node::sequences`：幂等期望序列。
- waiter：`join_waiters`、`sync_waiters`、`creates`。

没有独立的迁移器。旧目录用「能读多少算多少」：

- `quorum.state` 魔数不是 `XKQ1` 或长度不够：`load_hard` 返回 term 0、未投票、`commit_index = -1`。`Node::open` 因此得到空 image。`load_raft_log` 仍保留字节，`Raft::restore` 也保留它们，且 `applied_cursor == -1`。下一次当前 term 的提交（leader 当选时的空 no-op 算）会让 `take_ready` 把整段前缀再次交出来。日志不是被永久忽略。这不是支持的降级路径。没有版本升级器。
- `raft.log` 半条记录：停在最后一条完整记录。
- 段文件 torn tail：截断到最后一条 CRC 正确的 batch。
- 不认识的 metadata type 字节：`apply_committed` 跳过该条，前面的条目仍然生效。

`RemoveTopic` 能从 image 删名字，但没有任何 RPC 调用它，也不会删 `topics/` 下的目录。它是已编码、未接线的记录类型。

offset 记录和 metadata 记录都不是 Kafka 的 metadata log schema，也不能和上游 broker 共用数据目录。

## 已拒绝的替代方案

下面三节是已经关上的选择。pull KRaft 不在这里，见下一节。

### ZooKeeper 对比 KRaft 式元数据

Kafka 4.x 没有 ZooKeeper。再做一个 ZK 客户端会引入第二套一致性系统，而且和钉死的 4.x 线协议时代不符。现在的做法是 metadata 只进 Raft 日志。代价是没有 ZK 时代的 `/brokers` 树，也没有把 Kafka 的 `MetadataRecord` JSON schema 原样搬过来。私有 type 1/2/3 足够支撑当前 image，也因此不能和上游 controller 互操作。这是有意的，不重新打开。

### 服务端 range assignor 对比客户端 range assignor

Kafka 的 classic 组由 consumer leader 跑 `RangeAssignor`，broker 只转发 member metadata 和 leader 交回的 assignment。服务端再算一遍会和客户端协议字节（subscription v2、assignment v2，`consumer.rs`）分叉，也会让 `SyncGroup` 的 assignment 失去「leader 说了算」的语义。

现在的划分：`GroupCoordinator` 选出最小 member id，`Consumer::plan_assignments` 按 topic 把有序分区均分给有序的感兴趣成员，余数给前面的成员。服务端不解析 subscription。代价是恶意 leader 可以写入任意 assignment，broker 不检查。在没有 ACL 的前提下，这和「任何客户端都能写任何 topic」是同一信任级别。

### 现在就做完整 Kafka 对等，对比先做一条测过的核心路径

完整对等意味着协议生成器、KRaft 日志、副本状态机、事务 marker 通道、SASL、压缩、KIP-848。当前仓库把范围收在七个 crate 和两个 e2e 上。已验证的是单节点数据路径加三节点 metadata quorum。未验证的是数据复制、外部客户端、以及 `EndTxn` 在远程 leader 上的行为。

先做核心路径的代价是下文风险清单。收益是协议、存储、raft、协调者可以分开测，broker 只做编排。后续 PR 应继续按这个切法，而不是把缺口一次补成「兼容 Kafka 4.4」。完整对等不重新打开。

## 当前选择、尚未永久否决

### Pull KRaft 对比现在的 push Raft

上游用 `Fetch` 复制 `__cluster_metadata`，选举走 `Vote`、`BeginQuorumEpoch`、`EndQuorumEpoch`，leader 不推日志。我们实现了这些帧的一部分编解码，但活路径是 API 102 的 push Append，以及本地 `Raft::tick`。

推模型的好处：状态机是同步的 `step -> Ready`，broker 用一个 inflight 槽转发，单测可以在内存里把三个节点的 `Ready.messages` 递送完（`three_nodes_elect_and_commit`）。不需要实现 KRaft 的 fetch session、leader epoch 检查点和 snapshot。

代价：不是 Kafka 集群的一员；API 102 没有标准文档；`take_outbound` 会合并同一 peer 的消息，忙时直接丢，正确性依赖下一拍心跳把 Append 再生出来。当前代码选择的是 push。这不是永久否决。开放问题 2 仍可以改回标准 KRaft RPC，但本计划里没有这项 PR。要换必须另写计划。Key Decision 7 记录的是正在跑的代码。

## 安全与隐私

没有认证、没有授权、没有传输加密。能连上监听端口的一方可以建 topic、写任何分区、读 HW 以下的数据、加入任何组、对 Raft 102 发 Append 或 Vote。API 102 和客户端 API 走同一个 `TcpListener`。这是当前最大的攻击面：伪造 leader 的 Append 能截断 follower 日志（`accept_append` 在 term 冲突时 `truncate_from`），并在多数派上提交攻击者的 metadata 记录。

帧上限 100 MiB 只挡住更大的单帧，挡不住每连接反复分配这么大的 `Vec`。`serve` 在持有 `Node` 锁之外读帧，但 `dispatch` 在锁内做同步磁盘 fsync。一个慢磁盘上的 Produce 或 Raft Append 会挡住所有其他 RPC，包括选举 tick 之后的 `Node::tick`（tick 也要这把锁）。这是可用性威胁，不是权限模型。

`cluster.id` 是目录里的一个字符串，不参与 MAC。voter 列表来自命令行，不签名。`FindCoordinator` 和 metadata 把 host:port 回给客户端，客户端今天不跟随，但以后若做重路由，metadata 投毒会把客户端指到攻击者地址。

数据落在本地文件系统，权限就是目录的 UNIX 权限。日志里没有密钥字段，因为根本没有密钥。offset metadata 和 record value 原样落盘。

在开放问题决定「API 102 是否继续私有」之前，不在本文里设计 SASL。近期能做的、且不假装已经做了的缓解只有：不要把 broker 暴露到不可信网络；一个数据目录只跑一个进程。文件锁能防误启动，防不了主动攻击。

## 可观测性

没有 `log`、`tracing` 或 metrics crate。全仓库的进程输出只有 `main` 里的用法字符串和一行 `xkafka-broker listening on {port}`。请求错误变成 Kafka error code 或关连接。Raft 丢消息、replica fetch 失败、fsync 失败都是静默的（`let _`、`ok()?`、`continue`）。

因此今天的「告警」就是测试失败。两个 e2e 不覆盖：HW 落后一轮、远程 marker、fsync 失败、错误版本关连接。

后续若加观测，最小集合应当是标准错误输出或一个不引入 serde 的日志宏：监听端口、Raft role/term/commit、每次 `persist_ready` 的 IO 错误、`EndTxn` marker 失败、replica fetch 错误、关连接时的 api key 和 version。不要在补观测的 PR 里同时改协议。现在没有这些计数器，本文不编造 QPS 或延迟目标。

## 发布与回滚

没有 feature flag。发布单位是一个 `xkafka-broker` 进程加一个独占数据目录。

建议的过程级阶段，仍然是操作顺序，不是已实现的开关：

1. 单节点、空目录、`--id` 与默认 sole voter。用现有 e2e 的路径验收：produce、组、事务、重启。
2. 三个空目录、显式 `--voter`、较短的 `--election-ticks` 放在希望先竞选的节点上。验收 metadata 在三个 `Metadata` 响应里一致。不要在这一阶段承诺 `acks=-1` 的多副本数据。
3. 回滚就是停进程。数据目录不能挂给上游 Kafka：`raft.log` 魔数布局、`XKQ1`、type 1/2/3 记录都不是 KRaft 日志。不要把 `kafka/` 的 `meta.properties` 和这个目录混用。
4. 代码回滚是回到当前 crate 的已落地行为。没有线上迁移器。不认识 `XKQ1` 的代码会把 `commit_index` 当成 -1，启动时 image 为空，但 Raft 日志还在。下一次当前 term 的提交会把前缀重新交出来，而不是把日志丢掉。这仍然不是支持的降级。将来改 hard state 布局必须换魔数，并在同一 PR 里写双向读取。当前魔数不要动。PR-2 也不要动它。

测试约束保持不变：同一目录重新 `Broker::start` 之前调用 `shutdown`。不要用两个 broker 打开一个目录来「做复制」。

## 风险

| 严重度 | 风险 | 现状 | 缓解 |
| --- | --- | --- | --- |
| 高 | `EndTxn` 先 `Complete`、取走 staged offset，再写 marker | `TxnCoordinator::end` 然后 `write_txn_markers` | PR-1。marker 未全部成功时不取 offset、不清分区。offset 追加或中止丢弃发生在 `Complete` 之前；追加失败保持 `Ongoing`。重试只在该 producer epoch 的最后一条已是同 kind control batch 时跳过。同一 epoch 的下一笔事务仍写 marker。远程 marker 不在 PR-1 |
| 高 | 已应答的 offset 只在内存里 | `finish_offset_commit`、`apply_pending_offsets`、`append_offsets` 吞掉 IO 错误 | PR-1。成员检查在追加之前；被拒绝的提交不进 `__consumer_offsets`，否则 `replay_offsets` 会把它变成已提交。`store_offset` 只在追加成功之后。`EndTxn` 追加失败不进入 `Complete` |
| 高 | Raft fsync 失败后脏后缀仍会被下一拍心跳复制，且 `File::create` 已截断具名文件 | `persist_ready` 忽略 IO 错误；`applied_cursor` 已在 `take_ready` 里前进；`heartbeat_timeout = 1` | PR-2。临时文件 `sync_all` 后 rename。停 tick，拒绝 `step` 和 `propose`，不入队这份 `Ready` 的消息。一次 rename 的恢复规则见失败表 |
| 高 | 段已 fsync、`hw` 未 durable，或 `write_hw` 失败仍返回成功；今天的 `refresh_hw` 在 RF>1 上把 HW 打到 0 | `set_high_watermark` 先改内存；`write_hw` 先 `truncate(true)`；`refresh_hw` 丢掉 `Result`，缺席副本按 0 取 min | 可与 PR-1–PR-4 并行。检查点改为临时文件再 rename。失败则 produce 失败，内存 HW 回到仍 durable 的值，batch 不回滚。RF=1 抬到 LEO。RF>1：没有 note 的其他成员使 HW 停在打开时的检查点（夹到 LEO），记下的 0 仍参加 min。不是把 HW 抬到新 LEO。PR-6 的第一次 `acks=-1` 仍是 `NOT_ENOUGH_REPLICAS` |
| 高 | API 102 无认证，且与客户端同端口 | `dispatch` 的 `RAFT` 分支 | 网络隔离。是否替换协议是开放问题 2，本计划没有对应 PR |
| 中 | 数据复制尽力而为，空洞即停，HW 落后不止一轮 | `note_follower` 记下的是已拥有的 offset；follower HW 是 `leader_hw.min(leo)` | 三节点测试只看 metadata。是否做实是开放问题 1。PR-6 不把 `acks=-1` 改成阻塞 |
| 中 | 事务 epoch、未完成事务、幂等序列重启丢失 | 只有 `producer.id` | 持久化方案未选（开放问题 4），不开工实现 |
| 中 | 同目录双开 | 无文件锁 | 开放问题 3，只挡住 PR-5 |
| 中 | `Fetch` 忽略 `partition_max_bytes` | `fetch_partition` 的 `_max_bytes`；响应路径和 LSO 扫描共用 `read_span` | PR-3 只截断放进响应的字节：非提交的 `read_span(log, fetch_offset, until)`，以及 `filter_committed` 将要返回的帧。`read_span(log, start, hw)` 保持不封顶。`Log::read` 仍允许第一个 batch 超过 `max_bytes` |
| 低 | `ApiVersions` 宣布了不服务的 52/53/54 | `supported_apis` | PR-4 |
| 低 | Raft 日志整文件重写 | `write_raft_log` 今天 `File::create` 具名文件 | PR-2 仍重写整份内容，但先写临时文件。metadata 小则可以接受。snapshot 明确不做 |
| 低 | 组状态重启丢失 | 只回放 offset | classic 客户端会重新 Join。不单独立项，除非产品要求静态成员 |

`READ_COMMITTED` 还有一个正确性边界：`filter_committed` 只看本次从 `log_start` 读到的字节。abort 集合是 `(producer_id, epoch)`。若日志被截断到事务中间（现在没有 retention，所以还不会），LSO 会算错。在引入删除段之前，不要加 log start 推进。

## 开放问题

这些都还没在代码里做决定。PR Plan 不替它们做选择。

1. 下一个里程碑是数据面 RF>1，还是先做 Kafka / librdkafka 互操作冒烟？选数据面才开工 PR-6 和 PR-9。选互操作才开工 PR-8。两边的验收不同。`acks=-1` 在两条路上都保持立即返回，不在这个问题里改成阻塞。`xkafka-client` 的 leader 路由是 PR-7，没有这个问题的答案也可以做，但它自己不是多副本客户端测试。官方客户端自己会找 leader，所以互操作不依赖 PR-7。互操作还会看到：`rebalance_timeout_ms` 被忽略（40 ms）、CreateTopics 的 configs 是 compact null、`transaction_timeout_ms` 不生效。`partition_max_bytes` 和 quorum key 52/53/54 分别由 PR-3、PR-4 先处理，不靠这个问题来决定。
2. API 102 继续作为私有 push Raft，还是改成上游的 pull KRaft（`__cluster_metadata` 的 Fetch，加上真正处理 Vote / Begin / End）？改 pull 会替换 `xkafka-raft` 的出站模型和 `three_brokers_replicate_metadata` 的传输方式，不是在 102 旁边再加一套。本计划没有对应 PR。回答「继续 push」不会解锁或阻塞 PR-1 到 PR-11 里的任何一项。要替换必须另写计划。
3. 是否给数据目录加文件锁，让第二个 `Node::open` 失败？锁能防误用，不能防 root 删锁，也不能代替「测试必须 shutdown」。只有这个问题挡住 PR-5。
4. 事务协调者状态如果要过重启，写在本机日志，还是写进 Raft metadata？本机日志在协调者不变时够用；协调者是 FNV 到 broker id 的，broker 集合一变，协调者就变，本机日志跟不过去。代码今天哪一种都没做。只有这个问题挡住 PR-10。

不在开放问题里、已经由代码定下的：无 ZK、range assignor 在客户端、classic group、records 用 int32 长度、`controller_id` 取 `leader_id`、`acks=-1` 不阻塞。单 voter 在 `accept` 之前提交 bootstrap 只在 `election_limit <= 64` 时成立，默认 `election_ticks = 10` 满足；这不是开放问题，只是参数边界。

## 参考文献

- 本仓库 crate：`crates/xkafka-protocol`、`xkafka-storage`、`xkafka-metadata`、`xkafka-raft`、`xkafka-coordinator`、`xkafka-client`、`xkafka-broker`。
- 端到端：`crates/xkafka-broker/tests/core.rs` 的 `produce_consume_txn_and_restart` 与 `three_brokers_replicate_metadata`。
- 上游只读检出：`/Users/hongzhi/workspace/xdms/xkafka/kafka`，`ef6a6c1edb449b41e7804ca67793f638674c87ea`，提交说明 `MINOR: Avoid a double map lookup in TopologyMetadata (#24045)`，时间 2026-11-06。任务给定 Kafka 4.4.0 发布日为 2026-10-22；该提交晚于这个日期。本文没有改上游。
- 上游对照概念，不是本实现的调用路径：KIP-500（去掉 ZooKeeper）、KRaft 的 Vote / BeginQuorumEpoch / EndQuorumEpoch / Fetch 复制、classic consumer 的客户端 RangeAssignor、KIP-848（明确不做）、KIP-98 事务 marker 的产品语义（本实现只做了本机 control batch）。

## Key Decisions

1. **独立 Rust，不翻译 Java。** 手写 codec 和状态机。每个库 `lib.rs` 有 `forbid(unsafe_code)`；`main.rs` 没有这条属性。不用 serde / bytes / thiserror / clap。错误类型是各 crate 自己的 `struct` 或 `enum`。理由：依赖面和审计面保持在现在这七个 crate。
2. **只钉死一组 API 版本。** 见上表。版本不对就关连接，而不是回 `UNSUPPORTED_VERSION`。例外是 `ApiVersions` 夹版本，且响应头永远 v0。理由：客户端和 broker 只需要一条能测的帧格式。
3. **Records 永远是 int32 长度。** 即使 Produce 9 / Fetch 12 的其他字段是 compact。理由：与 Kafka 对这些版本的 schema 一致，避免 compact records 这种不存在的布局。
4. **AddPartitionsToTxn 只实现 v3 的 V3AndBelow 字段。** 不实现 v4 transactions 数组。理由：钉死版本是 v3，e2e 也走 v3。
5. **Metadata 是私有 legacy 记录，一条 Raft entry 一个原子变更。** type 1 注册 broker，type 2 整 topic 创建，type 3 按 uuid 删除。`__cluster_metadata` 不是磁盘上的 topic。理由：image 只有这三种变化，不值得引入 KRaft 的 record 生成器。
6. **控制器 id 不放进 image。** `apply` 不写 `controller_id`。响应用 `raft.leader_id()`，没有 leader 时用 -1。理由：leader 是 Raft 角色，不是复制日志里的事实；复制它会在选举期间产生旧值。
7. **活 quorum 是 push Raft，API 102。** 下标从 0 开始，`commit_index = -1` 表示空。只提交当前 term。当选写空 no-op。默认 `election_ticks` 下，单 voter 在 `accept` 之前成为 leader 并提交 `RegisterBroker` 与 `__consumer_offsets`；`election_limit > 64` 时 bootstrap 落到后台 tick。Vote / Begin / End 的 codec 不是活路径。理由：同步 `Ready` 好测。这记录的是正在运行的代码。开放问题 2 可以换成 pull KRaft，但只能另写计划，本计划里没有这项 PR。持久化的目标顺序是内存 propose、临时文件 `sync_all`、`rename` 盖住 `raft.log` 和 `quorum.state`、apply、再响应。`XKQ1` 的 20 字节布局不变。`take_ready` 在落盘之前已经推进 `applied_cursor`。今天 `File::create` 会先截断具名文件，失败仍会复制脏后缀。收口见 PR-2：停 tick，拒绝 `step` 和 `propose`，不入队这份 `Ready` 的消息。两次 rename 都未成功时，恢复源是原来的具名文件；只成功一次时按失败表，不是无条件的「旧日志还在」。
8. **同一 peer inflight 为 1，出站只留最后一条。** 忙则丢弃，下一 tick 再生。理由：元数据心跳很小，不在 broker 里做 Raft 发送队列。丢了的 Append 由 `heartbeat_timeout = 1` 的广播补上。
9. **用户日志是 magic v2 段文件，HW 单独落盘。** 分区目录按最后一个 `-` 分割。段名 `{base:020}.log`。今天的 `refresh_hw` 从 LEO 起，对没有 `note_follower` 的其他 ISR 成员按 0 取 min，所以 RF>1 重启后第一次刷新把 HW 压到 0，RF=1 则得到 LEO。`Log::open` 不会主动把旧 `hw` 文件抬到 LEO。HW 检查点修复替换 RF>1 的这个 min：任一其他 ISR 成员还没有记录时，HW 停在打开时的检查点并夹到 LEO，不降到 0，也不升到新 LEO；记下的 0 参加 min；全部都有记录之后 HW = `min(LEO, 这些 end)`。RF=1 仍抬到 LEO。`hw` 用临时文件、sync、rename，不用 `truncate(true)` 盖住旧检查点。`write_hw` 失败则 produce 失败，内存 HW 回到仍 durable 的值，已追加的 batch 不回滚，序列已经消耗。`acks=0` 不响应；`acks=1` 本地 append 后响应；`acks=-1` 若 `hw < log_end_offset` 则立刻 `NOT_ENOUGH_REPLICAS`，响应里仍有 `base_offset`，且 `commit_sequences` 已经执行。不使用 `timeout_ms` 阻塞。第一次 RF>1 produce 在副本还没有 note 时仍走这条错误，PR-6 不得把它改成等待，也不得靠「缺席副本不参加 min」让它变成 `NONE`。torn tail 截断。`Log::read` 需要 `&mut self`。Fetch 在 offset 位于 HW 与 LEO 之间时返回空成功。理由：这是能重启的最小 Kafka 日志，而不是完整的 `UnifiedLog`。
10. **复制是 follower 周期 Fetch，leader 记下对方已经拥有的 fetch offset。** HW 因此落后至少一轮。`__consumer_offsets` 不参与复制。理由：三节点测试只证明 metadata。数据面还不是承诺。
11. **经典消费组，assignor 在客户端。** 空 member id 返回 `MEMBER_ID_REQUIRED`。第一名成员 generation 1，组停在 `Completing` 直到 leader Sync。之后的成员进入 `Preparing`。唯一的再平衡计时器是 `rebalance_delay_ms`，默认 40 ms，然后 generation 加一。请求里的 `rebalance_timeout_ms` 忽略。leader 是最小 member id。session 超时踢人。`generation < 0` 的 commit 不检查成员，不限于 -1。offset 追加进 `__consumer_offsets`，回放时后写赢。今天 `commit_offset` 先检查再 `store_offset`，然后 `append_offsets` 吞掉 IO 错误，应答仍是 `NONE`。PR-1 保留检查在写入之前，只追加通过的分区；追加失败不返回 `NONE`，也不 `store_offset`。`generation < 0` 仍跳过成员检查。理由：与 Kafka classic 组的职责划分一致，coordinator crate 保持无 I/O。
12. **FindCoordinator 是排序 broker id 上的 FNV-1a。** 任意节点可回答。找错节点的组、offset、事务 RPC 返回 `NOT_COORDINATOR`。理由：不需要把协调者映射写进 Raft。broker 集合变化会改变映射，这一点还没有迁移策略。
13. **事务状态机在协调者内存里。** 无 transactional id 只分配 id。已有 id 用 `saturating_add` 抬 epoch 并清空分区。`prepare_produce` 把 `Complete` 改回 `Ongoing`，不增加 epoch。只有 `Ongoing` 可以 `EndTxn`。同一 epoch 的下一笔事务要自己的 marker。提交才落地 staged offset，中止丢掉。`READ_COMMITTED` 用单一 LSO。`filter_committed` 先按 `(producer_id, epoch)` 分类 abort。`READ_UNCOMMITTED` 把 HW 以下的 batch 连 control 一起返回。副本 Fetch 读到 LEO 的原始数据。幂等序列不匹配是 `INVALID_REQUEST`，`sequence = -1`、负 producer id、control batch 跳过。理由：单节点 e2e 需要这条路径；持久化和远程 marker 还没做。
14. **客户端一次一个请求，不跟随 leader。** 理由：单节点测试够用。pipeline 和重路由都还没写。
15. **关闭用 `AtomicBool` + `Notify`，abort 任务后再 flush 日志。** 理由：测试要在重启前把段刷完。这不是优雅的逐连接 drain。

## PR Plan

下面的 PR 是审查切片。仓库根目录现在不是 git 仓库，本文不创建它。PR-0 已经在树里。不要把「未做」写成「核心还没写」。不要把「PR-5 以后一律等开放问题」当成门闩。依赖是下面这张图：

- PR-1、PR-2、PR-3、PR-4 不需要开放问题的答案。PR-1 和 PR-2 没有共同的 `absorb` 编辑面。PR-1 动的是 `TxnCoordinator::end`、`end_txn`、`write_txn_markers`，以及 `finish_offset_commit` / `append_offsets` 的失败响应。
- HW 检查点修复也不需要开放问题的答案，可与 PR-1 到 PR-4 并行。RF=1 把 HW 抬到 LEO。RF>1 在还有 ISR 成员没有 `note_follower` 时，HW 停在打开时的检查点（夹到 LEO），不降到 0，也不升到新 LEO。用 Fetch 把已经记下的副本推进到 LEO 仍属于 PR-6。
- PR-11 不需要开放问题的答案，但排在 PR-2 之后，这样日志记的是 fsync 失败，而不是再写一条把错误吃掉的路径。
- PR-7 不需要开放问题的答案。它不能单独充当多副本客户端验收。官方客户端自己路由，PR-8 不依赖 PR-7。
- PR-5 只等开放问题 3。
- PR-6 和 PR-9 只等开放问题 1 选择数据面。PR-9 还依赖 PR-1 和 PR-6。
- PR-8 只等开放问题 1 选择互操作，并依赖 PR-3 和 PR-4。
- PR-10 只等开放问题 4，并依赖 PR-1。
- 开放问题 2 在本计划里没有 PR。回答「继续用 push Raft」不会解锁或阻塞上面任何一项。换成 pull KRaft 必须另写计划。

### PR-0 — Land the tested core baseline

- 状态：已经实现。
- 依赖：无。
- 影响：`Cargo.toml`；`crates/xkafka-protocol`；`crates/xkafka-storage`；`crates/xkafka-metadata`；`crates/xkafka-raft`；`crates/xkafka-coordinator`；`crates/xkafka-client`；`crates/xkafka-broker`（`src/lib.rs`、`src/node.rs`、`src/main.rs`、`tests/core.rs`）。
- 内容：钉死版本的 codec 和 magic v2 batch；段文件与 HW；metadata image；push Raft 和 API 102；经典组与事务状态机；单请求客户端和 range assignor；broker 的 TCP、单 voter bootstrap、三 voter metadata 复制、produce / fetch / 事务 / 重启。验收就是 2026-11-08 那组测试。不在这个切片里返工缺口。

### PR-1 — Fix EndTxn so Complete cannot precede markers

- 状态：未做。
- 依赖：PR-0。
- 影响：`crates/xkafka-coordinator/src/lib.rs` 的 `TxnCoordinator::end`；`crates/xkafka-broker/src/node.rs` 的 `end_txn`、`write_txn_markers`、`finish_offset_commit`、`apply_pending_offsets`、`append_offsets`；`crates/xkafka-broker/tests/core.rs`；必要时加 coordinator 单测。
- 内容：本地失败协议如下。在每一个本机 marker append 成功之前，不把状态改成 `Complete`，不 `mem::take` / `clear` `pending_offsets`，也不清空 `partitions`。任一本地 marker 失败则保持 `Ongoing`，`EndTxn` 可以重试，不能返回 `INVALID_TXN_STATE`。重试时只看该分区里 `producer_id` 与 epoch 都相同的 batch，取时间上的最后一条。仅当它已是同 kind 的 control batch 时才跳过追加。`control_marker` 的 key 只有 version 和 kind，没有事务代号，不能因为更早处已经有过一条就跳过。`prepare_produce` 会在同一 epoch 上把 `Complete` 改回 `Ongoing`；那之后的非 control 事务 batch 是新事务，必须再写 marker。不属于这个 producer epoch 的 batch，包括 marker 之后的非事务 batch，不改变这个判断，重试仍然跳过。同一轮重试再写一条 abort 会让 `filter_committed` 多一条 `AbortedTransaction`；这只禁止重复这一轮。
  marker 全部成功之后、进入 `Complete` 之前处理 staged offset。提交：先 `append_offsets`。失败则保持 `Ongoing`，`pending_offsets` 和 `partitions` 都还在，返回错误，不调用 `store_offset`。成功之后才 `store_offset`，然后才 `Complete` 并清空这两份状态。不要调用今天的 `apply_pending_offsets`：它先改组内存再吞掉追加错误，而且若放在 `Complete` 之后，重试会得到 `INVALID_TXN_STATE`，offset 既不在事务里也不在 `__consumer_offsets`。中止：丢掉 staged offset，不追加，然后才 `Complete`。`OffsetCommit` 先做成员和 generation 检查，再追加。`generation >= 0` 时检查就是今天 `commit_offset` 里的 `check_member`：`UNKNOWN_MEMBER_ID`、`ILLEGAL_GENERATION`、`REBALANCE_IN_PROGRESS`。`generation < 0` 仍跳过检查。检查失败的分区不进入 accepted，不写入 `__consumer_offsets`。只对 accepted 调用 `append_offsets`。成功之后才 `store_offset`，响应才是 `NONE`。追加失败则这些分区不返回 `NONE`，也不改 offset map。不要调用今天的 `commit_offset` 来做检查：它在返回 `NONE` 之前已经 `store_offset`。也不要先追加再检查：`replay_offsets` 读到 LEO 就会把被拒绝的提交放进内存。
  不要在这个 PR 里实现跨 broker 的 marker RPC，也不要在这里改成遵守 `rebalance_timeout_ms`。分区 leader 不是本节点时，保持失败且不进入 `Complete`、不取走 offset；远程写入留给开放问题 1 选择数据面之后的 PR-9。测试：本机多分区的提交和中止；第二个分区 append 失败后事务仍可重试，且 staged offset 还在；marker 已经写上、`append_offsets` 失败时状态仍是 `Ongoing`，重试不会再写 control batch，补写成功后才 `Complete`；marker 之后又有一条非事务 batch 时，重试仍然跳过；同一 epoch 里再 `produce_txn` 然后第二次 `EndTxn`，必须写出第二条 marker。现有单分区 e2e 行为保持不变。`produce_consume_txn_and_restart` 的第二笔事务走的是再次 `init` 之后的新 epoch，盖不住这条。

### PR-2 — Fail the metadata RPC when raft fsync fails

- 状态：未做。
- 依赖：PR-0。与 PR-1 无代码依赖，可并行审查。两者不改同一段函数：PR-1 不改 `absorb`。
- 影响：`Node::persist_ready`、`write_raft_log`、`write_hard`、`absorb`、`propose`、`on_raft_request` / `on_raft_response` 所用的 `step`、`tick`、`tick_loop`、`create_topics`、`ensure_bootstrap`。Raft 算法（选举、当前 term 才能提交）不改。不改 `XKQ1` 的 20 字节布局。
- 内容：具名文件必须这样出现：把新的 `raft.log` 和 `quorum.state` 写到临时文件，`sync_all`，再 `rename` 盖住原路径。禁止对这两个具名路径使用 `File::create`。今天的 `create` 在写入新正文之前就截断，所以「进程消失就从旧日志恢复」对当前函数不成立。两次 rename 都还没成功时，恢复源是原来的具名文件。先 rename `raft.log`，再 rename `quorum.state`。只成功了一次时：新的 `raft.log` 配旧的 `quorum.state` 是一段已经 durable 的未提交后缀，重启会装入它，下一次当前 term 的提交会重新交出；新的 `quorum.state` 配一条更短或已被截断的 `raft.log` 由 `Raft::restore` 夹成 `hard.commit_index.min(log.len() as i64 - 1)`，`Node::open` 只重放还在的条目，这不是 propose 之前的日志。rename 协议本身不把具名 `raft.log` 截成半截；半截只会出现在仍使用 `File::create` 的写法里，那种写法本 PR 去掉。
  `take_ready` 在 `persist_ready` 之前已经把 `applied_cursor` 推到 `commit_index`，所以「跳过 `apply_committed`」不会让以后的 tick 再把这些条目放进 `Ready.committed`。只拒绝 `propose` 也不够：`Raft::log` 里已经有未落盘的后缀，`heartbeat_timeout` 写死为 1，下一拍 `send_append` 仍会把它发出去。写入失败时，无论 rename 走到哪一步，进程内都必须同时满足：
  1. 不对这份 `Ready` 调用 `apply_committed`，image 不得前进。
  2. 不把这份 `Ready.messages` 放进 `outbound`。已经在飞的上一拍不在本 PR 的回滚范围内，但这一拍不能再入队。
  3. 不把 `CreateTopics` oneshot 完成成成功。`ensure_bootstrap` 里的 `propose` 同样不得在落盘失败时返回成功。
  4. 停掉 `tick_loop`，并且 `step` 与 `propose` 都拒绝，直到进程重启。进程直接退出是等价实现。不能只拒绝 `propose`。
  `applied_cursor` 已经移动，image 没有应用。磁盘是不是旧字节，只取决于上面的 rename 规则，两次 rename 都未发生时具名文件仍是上一版；有一次已经成功时磁盘是上面的混合状态。不在本 PR 里把 Raft 对象回滚到 `Ready` 之前。
  测试是完成定义的一部分，没有退路：注入 `io::Error`，断言 image 没有前进，并且之后的 `tick` 不再发出未落盘的条目。只有注入点发生在新正文成为具名文件之前，才断言具名文件仍是失败前的字节。rename 已经成功之后，具名文件就是新字节，测试不得再要求旧字节。错误仍然被 `let _ =` 吃掉就不算做完。不改魔数。

### PR-3 — Honor Fetch partition_max_bytes

- 状态：未做。
- 依赖：PR-0。
- 影响：`Node::fetch_partition` 放进响应的那段；`Log::read` 的现有截断语义保持不变。`read_span(log, start, hw)` 的调用点不改预算。测试在 `crates/xkafka-broker/tests/core.rs`。
- 内容：截断的是放进 Fetch 响应的字节，不是共用的扫描函数本身。今天 `read_span` 反复 `log.read(offset, 1_048_576, until)` 并拼接。非提交路径（含 `replica_id >= 0`）是 `read_span(log, fetch_offset, until)`，这条的产出按 `partition_max_bytes` 封顶。`ISOLATION_READ_COMMITTED` 的 Fetch 先 `read_span(log, start, hw)` 再 `filter_committed`；latest offset 的 `list_one` 用同一次扫描交给 `stable_offset`。这两次 `read_span(log, start, hw)` 保持不封顶，否则 `stable_offset` 会在 log start 到 HW 的字节超过上限时算错。封顶加在 `filter_committed` 将要放进响应的那些帧上。不要把 `partition_max_bytes` 写进 `read_span` 的唯一实现里然后让 LSO 扫描也走它。
  `Log::read` 已经实现「第一个 batch 可以超过 `max_bytes`」：`records` 还空时不因长度停。响应侧保留这个例外，不要改成连第一个 batch 都丢掉。请求级 `max_bytes` 仍是可选项；若做，要写明是跨分区累加。不要改 `READ_COMMITTED` 的 LSO 定义。测试：两个 batch，`partition_max_bytes` 只够第一个，非提交响应里只有第一个；offset 前进到第一个 batch 的 next offset。第一个 batch 本身大于 `partition_max_bytes` 时仍返回这一条。另有一条 `READ_COMMITTED`：从 log start 到 HW 的字节超过 `partition_max_bytes`，`last_stable_offset` 仍按完整扫描计算，响应里的记录帧被封顶。本 PR 不要求把 LSO 扫描改成索引。

### PR-4 — Stop advertising quorum APIs the broker does not serve

- 状态：未做。
- 依赖：PR-0。
- 影响：`supported_apis`（`crates/xkafka-protocol/src/api.rs`）；`api_versions_v0_and_v3`；broker 的 `version_ok` / `serve`。
- 内容：从 `supported_apis()` 去掉 key 52、53、54，直到有另写的计划真正分发它们。`broker_api_versions` 调用 `supported_apis`，现有的 `api_versions_v0_and_v3` 只比较解码结果和这份列表，key 还在时测试仍然是绿的。所以要另加断言：52、53、54 不在 `supported_apis()` 里。再断言带这些 key 的帧在 `serve` 里因 `version_ok` 失败而关连接，不是只靠 `dispatch` 的 `_ => Close`。codec 和 `vote_and_raft_roundtrip` 保留。Begin/End 仍然没有单测，本 PR 不补它们的 roundtrip。API 102 继续宣布。这不是开放问题 2 的答案。开放问题 2 没有 PR；若以后另写计划改 pull KRaft，再把标准 key 加回去并接上 `dispatch`。

### HW 检查点（无新编号，可与 PR-1 到 PR-4 并行）

- 状态：未做。不等开放问题。
- 依赖：PR-0。不要塞进 PR-2，也不要改 `acks=-1` 的立即返回。
- 影响：`Log::set_high_watermark`、`Node::refresh_hw`、`Node::produce_partition`、`Node::open` 在 image 加载之后的 HW 修正。
- 内容：`write_hw` 失败时 produce 不得返回 `NONE`。`set_high_watermark` 在写入失败后不得把内存 `hw` 留在新值上。RF=1，即 ISR 只有本节点：打开并知道 image 之后把 HW 抬到 LEO，并写 `hw`。这补上 `Log::open` 不抬高旧检查点的窗口。RF>1：`open` 不重算。从未 `note_follower` 的副本不得按缺席的 0 参加 `min`，公式见下句：任一其他 ISR 成员没有 note 时 HW 停在打开时的检查点并夹到 LEO。已记录的 0 和「还没有 fetch」必须区分开：记下的 0 参加 min；全部有记录后 HW 等于 min(LEO, 这些 end)。检查点用临时文件 sync 后再 rename 落盘，不用 truncate 打开具名文件。rename 未成功则内存回到仍 durable 的值，batch 不回滚，序列已消耗。第一次 acks=-1 仍是 NOT_ENOUGH_REPLICAS。Fetch 推进属于 PR-6。不在这里做分区选举。

### PR-5 — Directory lock，仅当开放问题 3 的答案是加锁

- 状态：未做。只等开放问题 3。答案是不加锁则本 PR 不做。
- 依赖：PR-0。与 PR-1–4 和开放问题 1、2 无关。
- 影响：`Node::open`；可能是 `dir/lock` 或 `flock` 在目录 fd 上。关闭时释放。
- 内容：第二个打开者得到明确错误，而不是两个进程一起写 `raft.log`。测试：第一个 broker 不 shutdown，第二个 `start` 失败；shutdown 之后可以再打开。若开放问题 3 的答案是不加锁，把本 PR 标成不做，并在启动日志里保留「无锁」这个事实（那要等观测 PR）。

### PR-6 — Data replication for RF>1，仅当开放问题 1 选择数据面

- 状态：未做。只等开放问题 1 选择数据面。
- 依赖：PR-0。建议在 PR-2 和上面的 HW 检查点修复之后，避免复制测试被静默 fsync 失败干扰，也避免和今天「空 map 把 HW 压到 0」的代码缠在一起。HW 修复之后，第一次 produce 仍是 `NOT_ENOUGH_REPLICAS`，因为没有 note 时 HW 停在打开时的检查点，而不是新 LEO。不依赖 PR-1 的远程 marker。不改变 Key Decision 9。
- 影响：`replica_plan`、`ingest_replica`、`suffix_at`、`refresh_hw`、`note_follower`；若修分叉后缀，调用已有的 `Log::truncate_to`。`tests/core.rs` 新测试。不改 Raft metadata 记录类型，除非测试证明必须增加 ISR 变更记录。不改 `ProduceRequest.timeout_ms` 的忽略行为。
- 内容：保持 `acks=-1` 立即返回。测试不要把第一次 `acks=-1` 写成最终成功，也不要把「缺席副本不参加 min」写成 HW 已经等于 LEO。三 broker、RF=2 或 RF=3 时，向 leader produce `acks=-1` 必须立刻得到 `NOT_ENOUGH_REPLICAS`，且 `base_offset` 是已分配的值，batch 已在 leader 日志里。这条断言依赖 HW 检查点那条公式：其他 ISR 成员还没有 `note_follower` 时，HW 停在打开时的检查点（夹到 LEO），所以 `hw < log_end_offset`。`commit_sequences` 在这个错误之前已经执行，同一 `(producer_id, epoch, sequence)` 的重试今天是 `INVALID_REQUEST`，本 PR 的复制测试不得依赖这次重试变成成功。若要让幂等客户端能重试，必须另加「序列已写入则返回原来的 `base_offset`、不再追加第二条」的断言；不在本 PR 里把 ack 改成阻塞。数据可见性用之后的 Fetch 断言，不用再一次 `acks=-1`。
  HW 的轮次要写明，不能写成含糊的「下一轮」。leader 在送出字节的那次 Fetch 里只记下 follower 已经拥有的 `fetch_offset`，HW 要再一次 Fetch 才前进。follower 的 `ingest_replica` 把本地 HW 设成 `leader_hw.min(leo)`，因此 follower 看到新 HW 还要再晚一次 Fetch。测试按这个轮次断言，并用和 `three_brokers_replicate_metadata` 同一量级的墙钟上界（该测试是 5 秒），不要把默认 200 ms 的复制周期当成截止时间。200 ms 只是 4 个默认 tick，不是 SLO。
  空洞（leader batch 的 `base >` follower LEO）不是 `Log::truncate_to` 能补上的。`truncate_to` 只丢掉本地 `base >= new_end` 的 batch。分叉的本地后缀若要截到共同前缀，调用它，不要再写一个截断器。空洞本身定义为失败并停止该分区复制，或者在 PR 正文里单独证明有一种不发明新日志格式的对齐办法。不能无限 `suffix_at == None` 还假装在追。`__consumer_offsets` 仍不复制。不要做分区 leader 故障转移。不要把 `acks=-1` 改成在 `timeout_ms` 内等待。

### PR-7 — Route the client to the partition leader

- 状态：未做。不需要开放问题的答案。它本身不是多副本验收。
- 依赖：PR-0。不依赖 PR-6 或 PR-8。若以后做了 PR-6，多副本的 `xkafka-client` 验收还要再写，不能用本 PR 代替。
- 影响：`crates/xkafka-client/src/lib.rs` 的 `produce`、`fetch`、`list_offsets`。broker 的 `NOT_LEADER_OR_FOLLOWER` 语义不变。
- 内容：用已有的 `metadata` 响应选择 `leader_id`，对不上当前连接时另开一条连接。找不到 leader 时返回错误，不自动创建。仍然一次一个请求。pipeline 不在本 PR。`Consumer` 的 poll 使用路由后的 fetch。单节点 e2e 仍然只连一个地址。

### PR-8 — External client interop smoke，仅当开放问题 1 选择互操作

- 状态：未做。只等开放问题 1 选择互操作。
- 依赖：PR-3、PR-4。不依赖 PR-6，也不依赖 PR-7。
- 影响：测试工具或 `crates/xkafka-broker/tests` 旁的脚本。不改协议，除非冒烟证明钉死版本与该客户端发出的版本不一致；那种改动要停下来改计划，而不是在冒烟 PR 里放宽全部版本。不要在这个 PR 里开始遵守 `rebalance_timeout_ms`。
- 内容：对一个单节点 broker，用一个选定的外部客户端做 ApiVersions、CreateTopics、Produce、Fetch、消费组提交、重启后再读。已知语义差异，失败时不要就地改组状态机：`rebalance_timeout_ms` 仍被忽略，Preparing 只有默认 40 ms 的 `rebalance_delay_ms`。CreateTopics 响应的 configs 仍是 compact null。`transaction_timeout_ms` 仍不生效。`partition_max_bytes` 和 key 52/53/54 应该已经由 PR-3、PR-4 处理；若冒烟仍失败在这两处，回去修那两个 PR 的回归，不要在这里改 JoinGroup。事务如果客户端发出 v4 `AddPartitionsToTxn`，记录为失败并停，不要在这个 PR 里升到 v4。本文不指定客户端二进制版本；实施时写明实际使用的 librdkafka 或 Java 客户端版本。

### PR-9 — Remote transaction markers，仅当 PR-6 已经落地

- 状态：未做。依赖开放问题 1 先选择数据面。
- 依赖：PR-1 和 PR-6。
- 影响：`end_txn`、follower append 路径、新的内部请求或复用 Produce 写 marker。coordinator 的 `EndPlan.partitions` 已经带有分区列表。
- 内容：协调者不是分区 leader 时，把 control batch 交给那个 leader。沿用 PR-1：staged offset 追加成功或中止丢弃之后才 `Complete`；失败保持 `Ongoing` 并留下 `pending_offsets` 和 `partitions`。重试沿用 PR-1：只在该分区里这个 producer epoch 的最后一条已是同 kind control batch 时跳过；同一 epoch 的下一笔事务仍写 marker。`READ_COMMITTED` 在 follower 被提升之前不是本 PR 的目标，因为没有分区选举。测试至少两个 broker，事务写入非协调者持有的分区。

### PR-10 — Persist transaction coordinator state，阻塞于开放问题 4

- 状态：未做。存储位置未选，不要先写。
- 依赖：PR-1。若选 Raft，还依赖 metadata 记录新 type，这会碰到 PR-2 的 fsync 语义。
- 影响：由开放问题 4 决定是 `Node` 本地文件还是 `MetadataRecord` 新类型。`producer.id` 的「下一个 id」语义要保留，避免重启后重复发放 id。
- 内容：重启后同一个 transactional id 看到的 epoch 不小于崩溃前，并且能继续抬 epoch。未完成事务要么恢复为可中止，要么文档化成「重启即丢失，生产者必须用新 epoch」。实施 PR 必须二选一并写测试。组成员持久化不包含在内。

### PR-11 — Minimal operational logging

- 状态：未做。不需要开放问题的答案，包括开放问题 2。
- 依赖：PR-2。必须在 PR-2 之后，这样日志打印的是 fsync 失败后的停机，而不是再引入一条把错误吃掉的路径。
- 影响：`main.rs`、`lib.rs` 的 `serve` / `pump` / `tick_loop`、`node.rs` 的 marker 与 persist 失败路径。
- 内容：进程内可见的失败记录：api key 与 version 导致的关连接、Raft IO 错误、replica fetch 失败、EndTxn marker 错误、当前 role 和 commit index。不上 metrics 库，不增加 Prometheus 端点，除非另有批准的计划。保持 `forbid(unsafe_code)` 和现有的「不用 serde / clap」约束。

### 明确不排期

snapshot、段压缩、tiered storage、SASL/ACL/TLS、Streams、Connect、KIP-848。把 API 102 换成 pull KRaft 也不在本计划里：开放问题 2 没有对应 PR，PR-4 去掉 52/53/54 的广告不是这条替换的第一步。无论开放问题 2 回答继续 push 还是改 pull，都不会自动开工一个 KRaft PR。改 pull 必须另写计划。
