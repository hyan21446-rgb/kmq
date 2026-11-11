# xkafka 技术架构设计

日期：2026-11-08。状态：总体设计草案。范围依据：[功能范围](xkafka-functional-scope.md)。实现事实依据：[现状基线](xkafka-current-state.md)。

**本文件除“现有实现”说明外均为目标设计，不能作为已实现声明。** 原有草稿已归档，新设计保留当前七个 crate 的基础，按 M0–M3 演进。它需要拆成多个专项实施计划，不适合一次性重写。

## 1. 核心决策

| 决策 | 选择与理由 | 代价/边界 |
| --- | --- | --- |
| 产品兼容面 | 对外兼容选定 Kafka 客户端和核心语义 | 不承诺 Java broker 混合集群、磁盘目录兼容 |
| 控制面 | 保留独立元数据 Raft 接口，M2 固定 3 voter quorum | 自写 Raft 必须经过恢复/网络分区验证；内部不是 Kafka KRaft |
| 数据复制 | 分区 leader/follower + ISR + HW，follower pull | 不把所有用户数据放入全局 Raft，不将每个分区改造成独立 Raft 组 |
| 并发模型 | 分区执行器/分片串行状态机，有界消息队列；异步网络、独立阻塞 I/O 池 | 需要显式维护顺序、取消和资源预算 |
| 协调器 | 基于内部 topic 分区归属，状态随复制日志恢复 | 本机 txn.state 仅作为迁移来源，不是集群权威状态 |
| 协议实现 | 固定 schema + 生成/表驱动 codec + 跨实现测试 | 初期先修手写 codec；不把生成器引入变成 M0 阻塞项 |
| 存储 | 顺序段日志、page cache、可重建索引、显式持久化边界 | 优先正确性；零拷贝、io_uring 不作为首轮前提 |
| 初期刷盘 | M1/M2 保守 durable append；批量 group commit 可合并同步 | 先不追求 Kafka 默认刷盘策略的性能，比较时说明差异 |

替代方案：全局锁最简单，可保留作 M0 对照；随着 M1 完成再分拆。全分区 Raft 可统一共识模型，但会改变当前 ISR/acks 设计并增加状态和任务成本，暂不选。完整 Kafka KRaft 对齐仅在混合集群成为明确要求时重新设计。

## 2. 总体结构

```mermaid
flowchart TB
    C[Kafka Producer / Consumer / Admin] --> CL[Client Listener]
    CL --> P[Protocol Codec + Version Gate]
    P --> A[Authentication / ACL / Quota]
    A --> R[Request Router + Deadline]
    R --> PS[Partition Executors]
    R --> GC[Group Coordinator Shards]
    R --> TC[Transaction Coordinator Shards]
    R --> CT[Controller Service]
    GC --> IT[Replicated Internal Topics]
    TC --> IT
    IT --> PS
    PS --> LS[Log Store + Index + Producer State]
    PS --> RM[Replica Manager]
    RM <--> IL[Authenticated Internal Listener]
    TC --> IL
    CT --> RA[Metadata Raft]
    RA --> MW[Metadata WAL + Snapshot]
    CT --> MI[Versioned Metadata Image]
    MI --> R
    MI --> PS
    MI --> GC
    MI --> TC
    RA <--> IL
    LS --> IO[Bounded Storage Workers]
    IO --> DISK[Local Filesystem]
    OBS[Metrics / Lifecycle / Config] -.-> CT
    OBS -.-> PS
    OBS -.-> GC
    OBS -.-> TC
```

客户端请求按 topic/partition、group ID、transactional ID 路由。元数据 image 是只读版本快照；只有 controller 经共识提交后改变权威元数据。数据分区、协调器使用 epoch 拒绝过期操作。

## 3. 模块边界与演进

先在现有 crate 内拆模块，稳定接口后再决定是否新增 crate，避免仅为了目录结构搬迁。

| 模块 | 职责 | 主要接口概念 | 不应承担 |
| --- | --- | --- | --- |
| protocol | 帧、版本、schema、record batch、错误码 | decode/encode、ApiCapabilities、RecordBatchView | 业务状态和磁盘操作 |
| storage | append/read/flush/truncate/recover、索引、checkpoint、retention/compaction | AppendResult、DurabilityToken、ReadSlice、RecoveryReport | 决定 leader、ISR、事务决议 |
| metadata | 记录定义、版本化 image、校验 | apply(record)、image_version、lookup | 网络和选举 |
| raft | 元数据共识、Ready、snapshot 接口 | step/tick/propose、persisted/advance | 直接操作用户分区 |
| coordinator | group/txn 状态机和命令结果 | Command → Effects；完成持久化后推进 | TCP、直接写本地文件 |
| broker/network | listener、连接、认证、限额、响应、deadline | RequestContext、ResponseFuture | 在全局锁下刷盘 |
| broker/controller | broker lease、fencing、分区放置、ISR/election、配置 | MetadataCommand、CommittedImage | 消息数据落盘 |
| broker/partition | 分区串行执行、producer state、HW/LSO、待确认请求 | Append/Fetch/ReplicaProgress/ApplyMetadata | 修改全局 metadata |
| broker/replication | follower Fetch、epoch 对齐、重试和限流 | FetchPlan、ReplicaProgress | 绕过 epoch/认证修改进度 |
| broker/coordinator_runtime | 内部 topic 路由、状态加载、持久化效果、marker 重试 | Load/AppendCommitted/Activate/Fence | 用本机缓存代替复制日志 |
| client | 开发工具、测试客户端、示例 | Produce/Fetch/Admin helpers | 充当唯一兼容性证据 |

`node.rs` 逐步退化为装配/路由入口。核心状态机保留同步纯逻辑；I/O 层把完成事件送回所属执行器。

## 4. 并发、背压与请求生命周期

- 每个分区在任一时刻只有一个逻辑写入者；多个分区可分配到有限数量 shard，不要求每分区独占线程。
- 网络任务只做收发和路由。磁盘操作进入有界工作池；同分区 append、flush、truncate 保持先后顺序，完成回调携带 leader epoch/operation ID。
- 控制面及 heartbeat 独立于大消息/积压读取队列，防止慢盘拖垮选举。
- 队列按字节和请求数双重限制；入队前预留预算，连接关闭/超时/完成时释放。读取、复制、解压也需预算。
- 同连接响应按协议需要保持顺序，correlation ID 正确关联；跨分区可并行，聚合时返回分区级错误。
- 超时取消等待者，不假装撤销已经追加或已提交的操作。写超时可能已经生效，幂等重试负责消除重复。
- Produce/Fetch/Join/Sync 使用事件驱动等待和统一 deadline，替代固定轮询及超时直接断连。
- 明确区分输入非法、业务错误、暂时不可用、磁盘错误、程序故障；合法帧尽可能返回该 API 定义的错误，而不是统一 INVALID_REQUEST。

## 5. 协议与兼容层

现有大部分 API 钉死一个版本，Java Produce v9 互操作失败已在 M0 修复（records compact 长度编码），有官方字节夹具和端到端 smoke 验证。先逐字段对照本地 Kafka schema、官方客户端帧和生成器规则，确认 header、compact/nullable records、tagged fields、长度边界；本设计不把尚未完成的根因验证写成已证实修复。

目标能力清单与 codec、dispatch、feature gate 共用单一事实源。未实现处理器不得进入 ApiVersions；内部 Raft API 不出现在公共 listener 的能力清单。新功能仅在协议、语义、外部测试均通过后开启。

输入校验覆盖帧长、数组长、varint 溢出、嵌套数、batch 长度、CRC、记录数、解压上界。对畸形请求做 fuzz/property 测试，不能由不可信长度直接触发大内存分配。

压缩以 batch 为单位，支持后仍保留原始压缩批次以便存储/复制，只有必要校验和消费语义处理才解压。不自动假设所有 API 的 bytes/records 编码规则相同。

## 6. 元数据控制面

### 6.1 数据模型

扩展现有 RegisterBroker/CreateTopic/RemoveTopic：

| 记录 | 关键字段/含义 |
| --- | --- |
| BrokerRegistration / BrokerFence | broker ID、incarnation/epoch、endpoints、rack、fenced 状态 |
| Topic / TopicDeletion | topic ID、名称、删除状态、配置引用 |
| Partition / PartitionChange | topic ID、partition、replicas、ISR、leader、leader epoch、partition epoch、重分配状态 |
| Config / Feature | 资源配置、最小读取版本/写入 feature gate |
| ProducerIdAllocation | 全集群唯一 ID 区间分配 |

所有状态改变经元数据 quorum；broker heartbeat/lease 决定是否可以成为 leader。controller term 用于控制面 fencing，partition leader epoch 用于数据面 fencing，二者不能混用。

### 6.2 共识与持久化

流程：命令校验 → Raft propose → 持久化 term/vote/log → 发送共识消息 → 多数提交 → apply image → 应答及发布 image 版本。

Ready 的推进需有持久化确认接口；失败后不得继续发成功响应或应用状态。当前 `take_ready` 提前推进游标的模式必须配套不可继续服务的失败状态，目标改为显式 `persisted/advance`。

metadata WAL 带记录长度、版本、checksum；snapshot 包含 last included index/term、image、版本。snapshot 与 WAL 切换使用原子 manifest，文件同步、rename、父目录同步，恢复只读取一致世代。不得依赖两个独立文件 rename 恰好同时生效。

M2 固定 3 voter；M3 支持角色分离与 snapshot，动态 voter 集合后续专项设计。内部 Raft 仅用于 xkafka 控制面，不能宣称是 Kafka KRaft 协议实现。

### 6.3 控制面失联

不能提交新元数据时，拒绝新建/配置变更/选主/ISR 变更。既有数据服务只在授权 leader epoch 与有限有效期 lease 内继续；lease 到期后停止写入及相关确认，避免无限存活的旧 leader。lease 使用单调时钟，重启必须重新取得授权。恢复后先刷新 epoch/归属再恢复服务。

## 7. 日志存储与恢复

### 7.1 Offset 模型

| 名称 | 定义 |
| --- | --- |
| log start offset | 最早仍可读取的位置 |
| LEO | 下一条追加位置 |
| HW | 已复制提交的上界，读取采用半开区间 `[start, HW)` |
| LSO | READ_COMMITTED 可读取的上界：`min(HW, 最早开放事务首 offset)`；无开放事务时为 HW |
| durable offset | 本地已满足刷盘要求的上界，独立于复制提交边界 |

正常可服务分区满足 `log_start <= LSO <= HW <= LEO`。durable offset 表示持久化进度，不可直接替代 HW。M1/M2 采取保守刷盘：对外成功确认前满足对应本地及复制持久化条件。

### 7.2 目标磁盘布局

以下是拟议格式，不是当前目录格式，不与 Java Kafka 目录互换：

```text
data/
  meta.properties                 # cluster/node identity + format version
  node.lock                       # OS advisory lock，进程退出自动释放
  metadata/
    manifest
    wal/<segment>.wal
    snapshots/<index>-<term>.snapshot
  topics/<topic-id>/<partition>/
    <base-offset>.log
    <base-offset>.index
    <base-offset>.timeindex
    <base-offset>.txnindex
    leader-epoch.checkpoint
    recovery.checkpoint
    producer-state.snapshot
```

topic ID 避免同名重建复用旧数据。索引是可重建派生数据；日志和已提交元数据是权威源。checkpoint 带版本、checksum、世代；坏 checkpoint 不默认为全部提交。

### 7.3 写入和恢复约束

1. 校验完整批次、epoch、sequence、配额后追加；禁止一半合法一半非法的输入悄悄成功。
2. append 错误可能已部分写入；停止该分区后续追加，恢复扫描/截断后再开放，不能只返回错误然后沿用不确定 LEO。
3. 单分区批量刷盘可以合并多个请求；请求只有在它依赖的 durability token 完成后才能确认。跨段追加覆盖所有受影响文件及新文件目录项。
4. 恢复区分合法尾部半写和已提交范围损坏：前者按恢复协议截断，后者隔离分区并从可信副本修复；禁止无声丢弃已确认数据。
5. producer state 从快照加日志回放恢复；leader epoch checkpoint 用于分歧判定；HW 由有效 checkpoint 和复制状态保守恢复。
6. retention 仅删除不破坏复制、开放事务、producer 恢复所需数据的段。compaction 保留原 offset，明确 tombstone 生存期；通过写新段、同步、原子 manifest 切换完成。

读取基于稀疏索引定位，按 batch 流式填充预算，不先把整个段或完整保留日志读到内存。READ_COMMITTED 使用事务索引和开放事务状态；未压缩路径后续再评估零拷贝。

## 8. Produce、复制与确认

```mermaid
sequenceDiagram
    participant C as Producer
    participant P as Partition Executor
    participant D as Log Store
    participant F as Follower
    C->>P: Produce(epoch, sequence, acks, deadline)
    P->>P: 校验 leader / ISR / 幂等状态
    P->>D: append + durability barrier
    D-->>P: appended + durable offset
    alt acks=1
        P-->>C: 本地成功
    else acks=all
        P->>P: 注册待确认 offset
        F->>P: Fetch
        P-->>F: batches + epoch + HW
        F->>F: 追加并满足持久化要求
        F->>P: 下一次 Fetch/进度报告
        P->>P: 校验进度，推进 HW，检查 minISR
        P-->>C: 成功或截止时间错误
    end
```

- `acks=0` 不返回 Produce 响应；仍校验和处理，不提供客户端确认保证。
- `acks=1` 保证当前策略下 leader 本地成功，不承诺 leader 永久丢失后仍保留。
- `acks=all` 追加前检查 ISR：本节点不在 ISR 或 ISR 成员数小于 `min.insync.replicas` 时返回 `NOT_ENOUGH_REPLICAS` 且不追加；通过检查后等待目标 offset 被当前有效 ISR 提交，超时返回 `REQUEST_TIMED_OUT`。追加后 ISR 收缩的 `NOT_ENOUGH_REPLICAS_AFTER_APPEND` 依赖动态 ISR，尚未实现，不能把超时当作复制完成。
- 最初 M2 follower 只在满足持久化条件后上报可用于确认的进度。若后续放宽为 page-cache 复制，必须显式调整故障模型和性能口径。
- producer state 按 producer ID/epoch/partition 管理最近合法批次范围及结果。重复返回原 offset；旧 epoch fencing；乱序返回相应错误。范围有限的去重窗口遵循选定协议语义，不承诺永久去重。

### 8.1 ISR 与 leader 切换

controller 依据 Raft 心跳判断 voter 存活：连续 `isr_timeout_ticks`（默认 40 个 tick）没有任何消息，就从所有分区 ISR 中移除该副本并提交 `UpdatePartition` 记录，每个 tick 最多 16 条，且不会把 ISR 清空。移除的是分区 leader 时，从剩余 ISR 中取第一个提升为新 leader，`leader_epoch` 加 1。ISR 变更后 leader 立即按剩余 ISR 重算 HW，已落盘但被缺失副本阻塞的记录对 `read_committed` 读者立即可见。

leader 故障后只从合法 ISR 中选择新 leader，提交新 leader epoch；不启用 unclean election。follower 通过 epoch 历史找到共同前缀并截断未提交后缀，不能仅凭“谁的 LEO 更大”判断权威。

回加由 leader 驱动：分区 leader 观察到 ISR 之外的副本拉取到自身 LEO 后，通过私有 API 103 上报 controller（每分区限频）；controller 校验上报方为当前 leader、当前 epoch，且该副本 Raft 心跳未失联，才把它按 `replicas` 顺序加回 ISR。leader 的 fetch 路径不会记录超过自身 LEO 的 offset，上报的副本必然拥有全部已提交前缀；分歧后缀由既有截断协议处理。

心跳之外还有一条按复制进度的收缩：leader 记录每个 ISR 副本“最近一次前进或追平 LEO”的时间，超过 `replica_lag_timeout_ms`（默认 10s）仍未追平就通过同一条 API 103 上报 `lagging`，controller 将其移出 ISR（不会清空）。停顿的副本因此不会让 `acks=all` 一直等到超时；慢于写入但仍在推进的副本不受影响。

复制是 follower 拉模型上的持续排水：每个被跟随分区一个 worker，应用完一批立即续拉（单次上限 4MB），不依赖 controller tick；续拉把新 offset 带给 leader，HW 因此在一个往返内推进，追平后回落到 tick 节奏。follower 的 append 写页缓存、不逐批 fsync，在追平、累计 8MB、leader 变更与关停时刷盘；leader 的 produce 确认持久化策略由 `persistence_mode` 决定：`Durable` 每条确认 FULLFSYNC（掉电不丢，P50 ~10ms），`Mapped` 把段文件预分配 mmap、确认 = memcpy、后台按 `msync_interval_ms` 定期 msync（进程崩溃不丢、整机掉电丢窗口，P50 ~2.5ms、吞吐 3 倍以上）。`Mapped` 下 `acks=all` 的强度 = "双端页缓存 + 跨机副本"，与 Kafka 相同：只有整集群同时掉电才丢已确认数据。

限制必须明说：收缩依据心跳而非复制落后，进程存活但复制卡住的慢副本不会被移出；`replicas` 不重排；回加不校验日志 epoch 链；没有 fencing，被判定失联但仍在服务的旧 leader 可能以旧 epoch 确认 `acks=1` 写入，随后被新 leader 截断。

RF=3/minISR=2 测试要区分 controller 可用、分区可用、读可用和写可用；三节点都存在不代表分区有两个有效副本。

## 9. Fetch 与消费组

### 9.1 Fetch

消费者读取到 HW；READ_COMMITTED 进一步受 LSO 约束并提供 aborted transaction 信息。副本读取可以到 LEO，但仅对认证且属于 replica set 的节点开放。

共同遵守 request max_bytes、partition_max_bytes、min_bytes、max_wait_ms；保留首个完整超大 batch 防止消费者无法前进的协议例外，仍受系统 batch 最大值限制。长轮询由新增数据、HW/LSO 变化、分区错误或 deadline 唤醒。错误不能伪装为空成功。

### 9.2 Group Coordinator

`group ID → 稳定哈希 → __consumer_offsets 分区 → 当前 leader`。内部 topic 分区数在初版固定，避免简单扩分区导致重映射；变更需要迁移设计。

组成员、generation、订阅、assignment、committed offsets 通过内部复制日志恢复。状态转换为 Empty/PreparingRebalance/CompletingRebalance/Stable/Dead；只在状态记录提交后对外确认关键转移。M1 可以单副本；M2 使用 RF=3/minISR=2。

经典协议中 assignment 由客户端 leader 计算、SyncGroup 提交，broker 负责协议与成员校验，不擅自替代客户端分配策略。第一版本仅保证 range；其他策略/静态成员后续按兼容矩阵扩展。

coordinator 迁移时先 Loading，再回放至已提交边界，最后 Active；旧 coordinator epoch 被 fencing。session timer 使用单调时钟，重启时按恢复规则让客户端重新加入，不能依靠恢复墙上时间证明成员仍活跃。

## 10. 事务架构

### 10.1 权威状态与身份

`transactional ID → __transaction_state 分区 → leader`。事务状态和 producer ID/epoch 通过复制日志持久化；producer ID 由元数据控制面分配不重叠区间，防止多 broker 本地计数冲突。

当前本机 `txn.state` 和 `producer.id` 的快照路径迁移至内部 topic；当前 `store_txns` 写失败已改为节点停服并阻断成功响应；目标仍需精确错误传播与协调器恢复。各业务分区仍独立维护 producer epoch/sequence 和开放事务边界。

### 10.2 状态机与决议

```mermaid
stateDiagram-v2
    [*] --> Empty
    Empty --> Ongoing: 加入分区/事务写入
    Ongoing --> PrepareCommit: 提交并持久化决议
    Ongoing --> PrepareAbort: 中止/超时并持久化决议
    PrepareCommit --> CompleteCommit: 所有参与分区 marker 提交
    PrepareAbort --> CompleteAbort: 所有参与分区 marker 提交
    CompleteCommit --> Empty: 下一事务
    CompleteAbort --> Empty: 下一事务
```

PrepareCommit/PrepareAbort 是不可反转的持久化决议。恢复后只继续该决议；不能出现某分区已 commit 后另一个失败，再允许整个事务 abort。

EndTxn 路径：校验身份与 coordinator epoch → 把决议复制提交 → 发送内部认证 marker → 各分区追加/复制 marker → 持久化 Complete。第一版选择完成上述流程后回复成功；若响应超时，后台仍完成既定决议，重复请求返回一致结果。该选择偏保守，会增加延迟，但不降低语义。

marker 调用携带 producer ID/epoch、coordinator epoch 和可区分事务轮次的内部标识，必须幂等。普通客户端不能通过 Produce 注入 control batch。跨节点重试更新 metadata，并对旧 leader 错误重新路由。

### 10.3 事务性 offsets 与恢复

TxnOffsetCommit 写入 `__consumer_offsets` 的事务性记录，在 Commit marker 生效前不可作为已提交位点返回。offsets 内部分区也属于事务参与者。禁止“先让数据 commit 可见，再单独普通提交 offsets”作为原子事务实现。

`READ_COMMITTED` 不暴露 aborted 数据；LSO 不能越过未决事务。事务超时由 coordinator 持久化 Abort 决议释放阻塞；若已有 Commit 决议，只重试 Commit。新 producer epoch 的 fencing 与旧事务清理顺序需要专项测试。

这里只保证 Kafka 日志和消费 offsets 范围内的事务条件；不同分区不提供同一时刻的读快照，外部数据库/HTTP 副作用不在保证范围内。

## 11. 安全与运维

### 11.1 Listener 和权限

client listener、inter-broker/controller listener、运维 endpoint 分离。M2 内部身份认证、cluster ID 和 broker incarnation 校验是安全复制与 fencing 的组成部分；客户端不能伪造 follower Fetch、Raft 或 marker。

M3 支持 TLS/mTLS、SASL/SCRAM 和 topic/group/transactional ID/cluster ACL。密码和密钥不进日志，敏感配置与普通动态配置分离。授权在业务操作前完成，配额在分配大内存或执行磁盘任务前生效。

### 11.2 配置与管理

配置包括 node/cluster ID、角色、listeners/advertised endpoints、data dirs、voters、存储/请求限额、RF/minISR、保留策略、安全与观测参数。启动时交叉校验；只对显式列入动态清单的配置支持在线修改。

管理 API 复用 Kafka 客户端语义。扩容采用受控副本迁移：先加入并追平新副本，再提交 replica/ISR 切换，最后删除旧副本。不能改配置后直接移动目录。

### 11.3 可观测性

指标覆盖请求量/错误/超时/延迟、队列字节、连接数、追加与刷盘耗时、LEO/HW/LSO/lag、ISR、offline partition、controller term/commit、rebalance、事务决议重试、磁盘水位和恢复进度。避免 group/transactional ID 等高基数标签无限增长。

liveness 反映进程运行；readiness 反映恢复完成、角色授权及必要依赖就绪，不能只检查 TCP 可连接。日志携带 node/topic/partition/epoch/request correlation，默认不打印消息内容。

## 12. 故障处理矩阵

| 故障 | 目标行为 | 验证方法 |
| --- | --- | --- |
| 追加/刷盘失败 | 不确认成功；分区停止写入直到恢复；上报明确存储错误 | 错误注入、磁盘满、短写 |
| metadata 持久化失败 | 不投票成功、不广播未持久化结果、不 apply；退出服务或进入不可写状态 | Ready 各阶段故障注入 |
| 单 leader 崩溃 | 合法 ISR 接管，旧 epoch fencing；已确认前缀保留 | RF=3 kill/restart，历史比对 |
| controller 少数分区 | 少数不能选主/提交；数据写入授权过期后停止 | 网络隔离、延迟与恢复 |
| follower 日志分歧 | 按 epoch 找共同前缀，仅截断允许丢弃的后缀 | 构造分歧与陈旧 RPC |
| 事务部分 marker 成功 | 继续已持久化决议，不能切换 commit/abort | 每个 marker/决议落盘点强杀 |
| coordinator 迁移 | 从内部 topic 恢复；旧 coordinator 拒绝写 | group/txn leader 切换 |
| checkpoint 损坏 | 从可信日志/副本恢复或隔离，不默认 HW=LEO | 校验破坏、截断文件 |
| SIGKILL/掉电 | 释放 OS 锁；恢复一致 manifest，验证目录同步边界 | 子进程强杀；独立掉电模拟 |
| 客户端超时/断开 | 已提交操作不回滚；释放等待者，幂等重试 | 丢响应、断连、重试 |

进程强杀测试不等于真实掉电测试；测试报告必须区分两种故障模型。RF=3 的容错承诺也不覆盖全部副本介质同时永久损坏。

## 13. 启停、升级与迁移

启动顺序：校验 identity/格式 → 获取 OS 锁 → 恢复 metadata → 恢复分区日志/索引/producer state → 注册并取得角色授权 → 加载所属 coordinator → 开放 readiness。请求在相关分区未恢复时返回可重试错误。

关闭顺序：撤销 readiness → 停止接收新工作 → 完成或明确终止等待请求 → flush/checkpoint → 关闭后台复制和网络 → 释放锁。强制超时退出后仍必须支持崩溃恢复。

当前磁盘格式到新格式采用停机离线导入：备份原目录、校验格式、按 topic ID 建新目录、导入可确认日志和位点、生成版本 manifest、完整校验后切换。存在未决事务时先在旧系统完成/中止；无法证明结果则阻止导入，不能猜测。原型无安全滚动升级承诺。

M3 再实现读旧写新、feature gate、混版本集群测试；启用不可逆格式/特性前设置回滚边界。新格式启用后不能简单替换旧二进制回滚，必须按兼容矩阵或离线备份流程恢复。

## 14. 验证与实施顺序

| 阶段 | 主要变更 | 证据/退出条件 |
| --- | --- | --- |
| M0 | 修协议互操作、固定依赖、建立能力清单 | Java smoke 和现有测试全过；golden frames |
| M1 | 持久化错误传播、崩溃恢复、producer state、背压、基础执行器拆分 | 单节点故障/幂等/消费组测试；性能基线 |
| M2-a | metadata 记录、broker fencing、leader epoch、ISR、acks 等待、内部认证 | RF=3 故障切换及已确认历史不丢 |
| M2-b | 内部 topic、coordinator 迁移、producer ID 分配、事务决议/marker | 事务和位点在全部关键崩溃点恢复 |
| M3 | retention/compaction 完善、压缩、管理 API、安全、指标、升级、性能 | 完整范围验收及受控生产候选报告 |

测试分层：纯状态机性质测试；跨实现协议测试；存储 crash harness；多进程集群故障测试；Java/librdkafka 端到端；固定负载性能回归。保留 Rust client 测试，但不能替代外部客户端和真实多进程故障。

发布门槛与需求编号对应：F01/F02→A01；F04/F05/F09→A02/A03/A09/A10；F12/F13→A04/A05；F15/F16→A06；F17/F18→A07/A08；F10/F11→A11；F19–F21→A12 及安全/运维专项验收。

## 15. 设计假设与后续专项

本稿假设本地文件系统、单地域集群、M2 固定 3 controller voters、可独立部署的 broker。优先验证 Linux 部署语义，macOS 用于开发；OS 锁和目录同步需分别测试。

尚未由需求给出负载/硬件、恢复时间目标、容量上限和必须兼容的更多客户端版本，因此这些不写成已经承诺的数值。开始相应实施前分别确定：codec 支持版本矩阵、Raft 实现继续加固或替换评估、epoch/ISR/lease 状态机、存储恢复格式、事务持久化协议、安全凭证生命周期、性能基线参数。

这组文档已确定范围和模块方向；上述专项用于细化算法及契约，不改变“先正确性、再高可用、再生产准入”的阶段顺序。

## 16. 参考与溯源

- [Rust 现状与测试](xkafka-current-state.md)、[目标功能与验收](xkafka-functional-scope.md)。
- [Kafka 本地设计](../kafka/docs/design/design.md)：复制、日志、交付语义、compaction；本地参考 commit 见文档入口。
- [Kafka 协议 schema](../kafka/clients/src/main/resources/common/message/)及[ProduceRequest](../kafka/clients/src/main/resources/common/message/ProduceRequest.json)：版本、字段、acks。
- [Kafka ReplicationControlManager](../kafka/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java)：分区控制面参考。
- [Kafka ReplicaManager](../kafka/core/src/main/scala/kafka/server/ReplicaManager.scala)：数据复制/请求处理参考。
- [Kafka 事务协议说明](../kafka/docs/operations/transaction-protocol.md)：区分经典与新事务协议，不能将本项目当前版本外推为新协议支持。
- [Kafka 官方设计概览（4.1）](https://kafka.apache.org/41/design/design/)：补充背景参考，不是 xkafka 兼容认证。
