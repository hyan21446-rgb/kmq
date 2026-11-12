# xkafka 现状基线

日期：2026-11-08。依据：当前工作区代码、同一会话中的实际测试。本文只描述现状，不承诺目标功能。目标见[功能范围](xkafka-functional-scope.md)，设计见[技术架构](xkafka-architecture.md)。

## 1. 当前定位

七个 Rust crate 构成一个可运行的 Kafka 风格 broker 原型：实现有限版本的 Kafka 客户端协议、magic v2 record batch、本地日志、私有元数据 Raft、经典消费组和基础事务。具备三节点复制路径，但尚不能宣称 Kafka 完整兼容、数据分区高可用或 exactly-once 完整保障。

## 2. 模块与实现证据

| 模块 | 当前职责 | 主要代码 |
| --- | --- | --- |
| protocol | 手写帧、消息编解码、record batch/CRC、消费订阅格式；大部分 API 钉死一个版本 | [api.rs](../crates/xkafka-protocol/src/api.rs)、[messages](../crates/xkafka-protocol/src/messages/)、[record.rs](../crates/xkafka-protocol/src/record.rs) |
| storage | 段日志追加、内存索引、扫描恢复、截断、HW checkpoint | [storage](../crates/xkafka-storage/src/lib.rs) |
| metadata | RegisterBroker/CreateTopic/RemoveTopic 记录及 MetadataImage | [metadata](../crates/xkafka-metadata/src/lib.rs) |
| raft | 同步状态机，选举、Append、Ready；元数据使用私有 push 协议 | [raft](../crates/xkafka-raft/src/lib.rs) |
| coordinator | 经典消费组和事务内存状态机、事务快照数据结构；不依赖 tokio | [coordinator](../crates/xkafka-coordinator/src/lib.rs) |
| broker | TCP、请求路由、复制、落盘、协调器集成、生命周期 | [lib.rs](../crates/xkafka-broker/src/lib.rs)、[node.rs](../crates/xkafka-broker/src/node.rs) |
| client | 测试/示例用客户端，路由、生产消费、range 分配和事务调用 | [client](../crates/xkafka-client/src/lib.rs) |

工程使用 Rust 2021，库 crate 禁止 unsafe；网络基于 Tokio。依赖较少不等于已经具备可靠性和性能优势。

## 3. 当前调用与持久化模型

```mermaid
flowchart LR
    C[客户端] --> TCP[TCP listener / serve]
    TCP --> IO[普通 Produce / Fetch 分区执行器]
    IO --> D[分区段文件 + hw]
    TCP --> LOCK[协调器与控制面 Mutex Node]
    TICK[后台 tick] --> LOCK
    LOCK --> M[MetadataImage + 私有 Raft]
    LOCK --> G[Group / Txn Coordinator]
    LOCK --> L[LogManager]
    M --> MF[raft.log / quorum.state]
    G --> TF[txn.state / producer.id]
    G --> O[本机 __consumer_offsets]
    L --> D[分区段文件 + hw]
    LOCK --> RPC[Raft RPC / follower Fetch / 远端 marker]
```

每条连接串行处理请求。普通非事务、非幂等 Produce 和 Fetch 已绕开 Node 全局锁，按分区执行，有界阻塞 I/O 池处理磁盘操作。普通写入合并刷盘后响应；事务/幂等写入和协调器仍走 Node 串行路径。Fetch 由分区数据、高水位、元数据或节点状态变更唤醒，等待使用绝对截止时间。见[分区 I/O](partition-io.md)和[性能记录](performance.md)。

`acks=all` 在追加前检查分区 ISR：本节点不在 ISR，或 ISR 成员数小于该 topic 的 `min.insync.replicas` 时直接返回 `NOT_ENOUGH_REPLICAS` 且不写日志；通过检查后仍等待 ISR 全部复制推进 HW，超时返回 `REQUEST_TIMED_OUT`。`min.insync.replicas` 从 CreateTopics 的 configs 解析，未配置时取 broker 默认（默认 1），非法值返回 `INVALID_CONFIG`，本 broker 不处理的 key 接受但丢弃。

ISR 由 controller 按 Raft 心跳存活维护：某个 voter 连续 `isr_timeout_ticks`（默认 40 个 tick）没有任何 Raft 消息，controller 就 propose `UpdatePartition` 记录，把它从所有分区 ISR 移除；若移除的是分区 leader，则从剩余 ISR 中选第一个提升为新 leader 并把 `leader_epoch` 加 1。每次 tick 最多提交 16 条此类记录，且不会把 ISR 清空。`replicas` 不变，副本集合仍由建主题时决定；ISR 变更后立即按剩余 ISR 重算 leader 的 HW，已在盘上但被缺失副本阻塞的记录对 `read_committed` 读者立即可见。

回加走 leader 上报：分区 leader 观察到某个不在 ISR 的副本已拉取到自身 LEO（leader 的 fetch 路径不会记录超过自身 LEO 的 offset），就通过私有 API 103 `IsrReport`（每分区限频 1 秒）把该副本上报给 controller；controller 校验上报来自当前 leader、当前 epoch，且该副本的 Raft 心跳未失联，然后 propose `UpdatePartition` 把它按 `replicas` 顺序加回 ISR。被收缩移出的副本重启后按此路径自动回加，无需重建主题。

按进度收缩也走同一条上报：leader 为每个 ISR 副本记录最近一次“前进或追平 LEO”的时间，超过 `replica_lag_timeout_ms`（默认 10s）仍未追平即把该副本放进 `lagging` 上报，controller 从 ISR 移除（永不把 ISR 清空）。判据是进度而非严格追平，慢于写入但仍在排水的副本不会被误踢；滞后的量级本身不触发收缩。

复制拉取是持续排水式的：follower 每拉到一批并应用后立即续拉，不等到下一个 tick，单次拉取上限 4MB，因此 leader 在毫秒级就能看到 follower 的新进度并推进 HW；追平后回到每 tick 一次的节奏。follower 的 append 只写页缓存、不 fsync（与 Kafka follower 相同），在追平、累计 8MB、leader 切换（拉取失败退出）和关停时刷盘；leader 自身的 produce 确认仍然每条 fsync。因此 `acks=all` 的持久化强度是"leader 已落盘 + follower 页缓存"，不低于 Kafka（后者 leader 与 follower 均不 fsync）。复制起点用内存 LEO 而不是 durable offset，崩溃后两者一起回退到已刷盘前缀并重新拉取。

元数据 `Ready` 先持久化，成功后发送消息和 apply；失败设置 `halted`。`raft.log`、`quorum.state` 使用临时文件、文件 fsync、rename，`atomic_replace` 现已在 rename 后同步父目录。Raft 日志更新仍重写完整文件，没有 snapshot。

事务有本地 `txn.state` 快照和 `producer.id`；`store_txns` 任一持久化步骤失败会设置 halted；请求分发阻止发送成功结果并关闭连接，Fetch 也拒绝继续服务。远端 marker 完成回调会检查 halted。正常重启恢复已测，不能据此推断所有崩溃点均安全。

`EndTxn` 先把 Commit/Abort 决议写入 `txn.state`（格式 `XKT2`，兼容读取 `XKT1`），成功落盘后才写分区 marker：本地 marker 直接 append，远端 marker 仍经普通 Produce 发往分区 leader。决议单调不可翻转，重复同一决议返回幂等成功，相反决议返回 `INVALID_TXN_STATE`；决议未完成期间 `InitProducerId` 返回 `CONCURRENT_TRANSACTIONS`，不会推进 epoch 把已提交事务丢弃。未完成的决议由独立恢复任务按固定周期（不低于 500ms）重放：本地 marker 与 offsets 在 Node 内完成，远端 marker 由运行时发送并限频记录失败。已完成的事务在重启后不重复写 marker，`finish_end` 也不会重复追加 offsets。

目录锁现使用 `File::try_lock`，文件句柄持有期间排他，进程退出自动释放。lock 文件保留且不 unlink；真实强杀重启测试已通过。broker 要求 Rust >=1.89。

## 4. 协议面：声明支持不等于互操作通过

| API | 当前声明版本 |
| --- | --- |
| ApiVersions | 0–3 |
| Produce / Fetch / ListOffsets / Metadata | 9 / 12 / 6 / 12 |
| OffsetCommit / OffsetFetch / FindCoordinator | 8 / 8 / 4 |
| JoinGroup / SyncGroup / Heartbeat / LeaveGroup | 6 / 4 / 4 / 4 |
| CreateTopics | 5 |
| InitProducerId | 2 |
| AddPartitionsToTxn / AddOffsetsToTxn / EndTxn / TxnOffsetCommit | 3 / 3 / 3 / 3 |
| 私有 Raft | API 102，v0；同一 listener 暴露 |

Vote/BeginQuorumEpoch/EndQuorumEpoch 有部分编解码定义，但不在 broker 支持列表，不构成 KRaft 兼容。未知版本/请求多以断开连接处理。

Record batch 只支持未压缩数据。ListOffsets 实现 earliest/latest，不支持按任意时间戳查询。当前没有 DeleteTopics、CreatePartitions、配置管理、消费组查询/删除等完整管理面。

## 5. 已有能力与关键限制

| 领域 | 已有实现/覆盖 | 未闭环部分 |
| --- | --- | --- |
| 元数据 | 三节点选举、建 topic 复制、持久化失败阻断 apply、分区 leader/ISR 更新记录、epoch fencing（旧 leader 重启回归后不分支日志已端到端验证）、metadata snapshot（`snapshot_interval`（默认 1000）条提交折叠 image 并**压缩 raft.log**（`raft.base` 记录几何），重开只重放尾部；损坏回退全量重放；落后 follower 经 InstallSnapshot（Snapshot 消息 + 磁盘快照回填）恢复） | broker fencing、动态成员、广泛网络分区测试、跨进程 InstallSnapshot E2E（端口保持重启设施未建） |
| 数据复制 | follower 持续排水拉取（4MB/次）、HW、空洞停止、分歧截断、`min.insync.replicas` 前置校验、心跳驱动的 ISR 收缩与 leader 提升、按复制进度收缩停滞副本（`replica_lag_timeout_ms`）、按滞后量收缩慢副本（`replica_lag_max_records`，默认 `u64::MAX` 即仅时间判据）、追平后自动回加、拉取连接按分区复用（leader 迁移即丢弃，避免临时端口耗尽）、排水计划每 tick 轮转窗口（宽 topic 不因名额上限饥饿尾部分区）、选举超时带熵随机化（每次重置/term 提升重采样，分票不会按同一形状重复） | epoch 对齐协议、复制调度、连接级健康探测 |
| 持久化 | 双模式：`Durable`（确认前 FULLFSYNC，默认）/ `Mapped`（预分配 mmap 段、确认 = memcpy、后台 msync，掉电丢窗口；HW checkpoint 同步降级为写）；恢复对零头/撕裂尾/无效批次逻辑截断；按时间 retention（`retention.ms` ≥1000ms）与**按字节 retention（`retention.bytes` ≥1）**在 tick 中删除完全低于 HW 的密封段；**compaction**（`cleanup.policy=compact`：每 key 最新记录原样字节保留、offset 稀疏、10s 节流；**分代**——常规轮只重扫 clean point 之后的 dirty 段（成本随写入速率而非日志大小），tombstone 过期或 clean 字节 >4×dirty 时升级全量；**tombstone 物理过期**——`delete.retention.ms`（≥1000 校验，默认 24h）之后连同其遮蔽值一并物理删除，升级全量防止 clean 段旧值复活；clean point 不持久化，重启首轮全量=恢复扫描同量级） | mapped 模式的三副本集成测试覆盖、msync 间隔的自适应、段滚动后旧映射的读路径仍是文件读、clean 段中未参与轮的旧 tombstone 延迟到该段参与时过期 |
| 低时延路径 | `low_latency` 开关：produce 内联旁路（无合并窗口/任务跳数，RF=1 P50 约 0.1ms、RF=3 acks=all 0.14ms）、fetch 自旋 200µs 后回落 watch；自动启用 Mapped；三副本故障切换（杀 leader → ISR 副本提升 → 已提交记录保留 → 继续写）已端到端验证 | 追加路径的解码/分配瘦身、msync 间隔的自适应、段滚动后旧映射的读路径仍是文件读、掉电模拟（进程级重启测不了 msync 窗口内的丢数据） |
| Produce | append、acks 分支（acks=all 等待 ISR 复制）、`min.insync.replicas` 校验、sequence 检查（**两条路径统一走 storage `Producers::plan` 单一事实来源**：重复批识别 seq+CRC 后**返回原 offset**（含事务批重试）、旧 epoch `INVALID_PRODUCER_EPOCH`、乱序 `OUT_OF_ORDER_SEQUENCE_NUMBER`、更高 epoch 从 0 新世代；control 批不占 sequence 空间；重启后状态从段索引重建） | 无 `NOT_ENOUGH_REPLICAS_AFTER_APPEND`；去重窗口 5 批（滑出窗口的重试报 OUT_OF_ORDER） |
| Fetch | offset/HW 边界、请求与分区字节预算、增量事务索引、事件驱动长轮询 | 完整兼容矩阵、入口及响应内存总预算、分区迁移语义 |
| 消费组 | join/sync/heartbeat/leave、range、generation 校验、客户端 coordinator 路由（find_coordinator + 转发，迁移自愈）、`Consumer::poll` 并行拉取（一次 metadata + 每分区独立连接并发 fetch，任一分区失败则整轮失败且 position 不推进）、quorum 下多成员消费已由 128 分区基准与集成测试覆盖、协调器故障接管（绑 `__consumer_offsets` leader：ISR 收缩提升新 leader → 重放本地副本恢复 offsets → 客户端 `UNKNOWN_MEMBER_ID` 触发 rejoin，bootstrap 连接死亡时端点轮换重建，端到端已验证） | 完整成员状态持久化（成员/generation 故障后靠 rejoin 重建，offsets 保留）、静态成员和新消费组协议、per-leader 连接池 |
| Offset | 成功 append 后更新内存；**分区 reassignment**（api 45 AlterReassignPartitions v0 子集：目标副本集一次经 Raft 提交（ReassignPartition 记录）——新副本进 replicas 即由既有 replica_plan 自动追平、caught_up 进 ISR；leader 留任则 epoch 不变，被移除则 ISR∩新集第一个接管且 epoch+1 fence 老 leader；**换血保护**：ISR 交集空且 leader 被移除的记录在 apply 端丢弃（[1]→[2] 必须两步 [1]→[1,2]→[2]，防止 LEO=0 副本当 leader 抹掉已提交 offset）；被移出副本在 apply 时 `LogManager::remove_partition` 清理本地目录；重放幂等、按序重放保终态；E2E：两步换盘+目录清理、RF=3→2 负载下缩容数据不丢、冷迁移拒绝）；**滚动重启**（E2E：逐 broker 停-验-起三轮，acks=all 基线数据全程可读不丢、sweep 后可写；重启 broker 经 `listen_port` 重绑原址回归 quorum）；本机重启回放；`__consumer_offsets` RF=min(3, quorum)、8 分区（`offsets_topic_partitions`）按组 hash 分散 coordinator，副本正常 drain，提升的新 leader 重放本地副本；**commit ack 等 ISR 副本拉取**（`OFFSET_ACK_TIMEOUT_MS=5s` 超时回 `REQUEST_TIMED_OUT` 让 client 重试——重试幂等，failover 后已确认 commit 必不丢；ISR 已收缩至单副本时本地 Durable append 即承诺、立即回成功） | 停滞 follower 被收缩出 ISR 的临界时序下"立即成功"仍先于错误返回（ISR 收缩语义如此，与 min.insync.replicas 配合） |
| 管理 API | CreateTopics、DeleteTopics（元数据删除 + 分区目录清除）、DescribeConfigs（topic/broker 资源）、ListGroups、DescribeGroups、**DescribeCluster（api 60 v0：controller id + 全部 broker endpoint，与 Metadata 同源）、DeleteRecords（api 21 v0：按分区前缀删除——整 sealed 段 next_offset≤offset 才删、active 段保留、offset>HW 报 OFFSET_OUT_OF_RANGE、低于 log_start 幂等 no-op 回报当前起点、落段中间停在段边界；与 retention 同安全形状）** | AdminClient 其余方法（reassignment 等）、v0 之外的管理 API 版本、组元数据持久化（重启后组内存态清空，仅 offsets 保留） |
| 事务 | 多分区提交/中止、远端 marker、本地快照恢复、持久化 Commit/Abort 决议、决议不可翻转、重启续写 marker、幂等 EndTxn、**超时 abort**（transaction_timeout_ms，epoch fence + marker 路径复用，LSO 不再被挂起事务永久钉死） | 恢复重放的远端失败未单独测、事务 offsets 的原子可见性 |
| 运维 | 命令行参数（含 XKAFKA_ARGS 环境变量注入与 --version 构建戳）、正常关闭、**结构化 JSON 行式日志**（42 处 eprintln 全部收敛为 {ts_ms,level,event,fields} 单行 JSON；XKAFKA_LOG=error|warn|info|debug 阈值默认 info，未知值退回默认不静默；连接关闭噪音与测试注入降 debug 默认不出）、Prometheus metrics（/metrics 端口可选）、**SASL/PLAIN 认证**（api 17/36 v1；`--sasl-plain-users user:pass,...` 或 `BrokerConfig.sasl_plain_users`，空表=禁用全放行；启用后 client 连接须 handshake+authenticate，常数时间比较全表不提前退出；Raft/ISR/副本 fetch（replica_id≥0）豁免——与 Kafka PLAINTEXT inter-broker 同构；错误凭证报 58 连接保持可重试）、**客户端配额**（`--quota-client-bytes N`/`BrokerConfig.quota_client_bytes_per_sec`，每连接 1s 滚动字节预算、请求+响应帧同额度，超限 sleep 出窗口剩余——延迟不丢弃；0=禁用默认；broker 间流量（Raft/ISR/副本 fetch）豁免，限速不伤可用性；首帧分类与 SASL 共享一套"client 流量"判定）、**TLS**（`--tls-cert/--tls-key` PEM 对启用即全链路：accept 握手先于 SASL/配额/dispatch（网关在解密流上）；broker 间出向（Raft/ISR/marker/副本 drain 及其连接池）统一 `dial()` 包装，同一自签证书双向背书；client `connect_tls(addr, ca_pem)`；SASL rides inside TLS）、**SASL/SCRAM-SHA-256**（RFC 5802 两轮交换；凭证文件只存 salt/stored_key/server_key 不存口令；`--sasl-scram-file` + `--make-scram` 生成器；SASL_AUTHENTICATE v1 响应补上 schema 遗漏的 auth_bytes 字段——多轮 SASL 的载体；client `sasl_scram()` 含服务端签名互验；未知用户以进程内确定性 decoy 凭证走完第一轮（响应形状与真实用户一致，不可枚举用户名），第二轮必败）、**静态 ACL**（`--acl-file`：`allow,principal,kind,pattern,operation` 行式规则，topic/group/cluster × READ/WRITE/CREATE/ALTER/DESCRIBE/ALL，`*`/前缀/精确匹配；无文件=全放行，有文件=默认全拒含 ANONYMOUS；数据面资源级（produce/fetch 每分区 29）、组面（六 API 正确形状 87）、管理/事务面集群级 ALTER 31（simple error 体，完整形状客户端会显 parse error）；metadata 双侧过滤（请求侧拦在 auto-create 之前、响应侧全量名单隐藏未授权 topic）、LIST_GROUPS 按组 DESCRIBE 保留、DESCRIBE_GROUPS 对未授权组逐组回 87（与不存在组同形）；**READ/WRITE/CREATE/ALTER 隐含 DESCRIBE**（比 Kafka 宽松——独立 DESCRIBE 缺权会切断 leader 发现，惊讶大于保护）；find_coordinator 仍放行；broker 间帧不经闸门、**fetch session 生命周期**（v9 的 session_id/session_epoch 此前恒回 0——现在全量 fetch 铸会话、顺序 epoch 推进、-1 重置、错 epoch 回 71、未知 id 回 70；上限 1024 整体逐出；**响应仍全量回 topic 集**——响应增量优化留给 Consumer 串行 fetch 改池化管道时一并落地）、**principal 级配额**（--quota-principal-bytes：认证用户全连接共享 1s 字节预算，开多连接不再放大限额；ANONYMOUS 维持按连接；锁只护记账不跨 sleep）、**unclean leader election**（--allow-unclean-election：ISR 全灭时默认无主等待同步副本回归（durability 优先），开关打开则提升首个存活副本——新 epoch、ISR=[自身]、其日志成为权威、回归副本截断对齐——已确认未复制的尾部**必然丢失**，）、**工程化四件套**（版本戳 build.rs 注入 git describe，--version 可查；/healthz /readyz 与 /metrics 同端口三探针 + **`GET /` 只读运维仪表盘**（服务端渲染 HTML 快照：quorum 头、SLO 卡（under-replicated/leaderless/ready 红绿）、broker 名册、分区表（leader "-" 标记/ISR/leo/hw/状态徽章），零 JS 零外部资源 meta-refresh 5s，字符串全过 html_escape，页面无写权——变更走 xkafka-admin）——candidate 期 readyz 503 是 LB 摘流量信号；xkafka_under_replicated_partitions / xkafka_leaderless_partitions / xkafka_quorum_ready 三个 SLO 指标 + deploy/prometheus/xkafka-rules.yaml 六条告警；deploy/systemd 模板 unit（StateDirectory/LimitNOFILE=65536/OOMPolicy=stop，env 文件放 XKAFKA_ARGS 改配置不动 unit）+ distroless Dockerfile（离线形态：宿主构建 COPY，非容器内 cargo）+ compose 三节点 quorum；scripts/release.sh 产 git-describe 命名 tarball，布局为传统 xkafka/{bin,lib,config,tools,admin}——bin/start.sh 启动器（环境 XKAFKA_ARGS 优先于 config/broker.env，$XKAFKA_ENV 可指替代路径）、lib/ 运行时、admin/ 管理 CLI、config/ 配置+systemd/docker/prometheus 部署样例、tools/ make-scram.sh 与运维脚本；构建前 touch build.rs 保证二进制 --version 戳与 tarball 名一致（修过增量构建 stamp 滞后 bug）；三入口已从解包产物冒烟验证 + sha256；**xkafka-admin CLI**（cluster/topics/topic-create/offsets/groups/produce/tail 七命令，topics 带 leaderless "-" 与 UNDER-REPLICATED(n) 健康标记，lib+薄壳架构测试直驱真 broker） | 伪造 replica_id 可绕过（自签内网形态） |

协调器绑定 `__consumer_offsets` 分区 0 的 leader（Kafka 同款规则）：ISR 收缩提升分区 leader 时协调器职责随之移动，新 leader 重放本地 offsets 副本后开始服务，客户端 `find_coordinator` 自愈到新节点。offsets topic RF=min(3, quorum 大小)，副本随普通数据面 drain。成员/generation 状态不持久化——协调器故障后消费组重新 rebalance，属预期行为（与真实 Kafka 一致）。

ISR 收缩有两条路径：broker 失联走 Raft 心跳（`isr_timeout_ticks`）；进程还活着但复制卡住走 leader 的进度上报（`replica_lag_timeout_ms`，默认 10s）——leader 记录每个副本的拉取 offset 与“上次前进或追平 LEO”的时间，超过阈值仍未追平就上报 controller 移出 ISR，`acks=all` 随即按剩余 ISR 提交。判据是**进度**而不是严格追平，所以比写入慢但仍在推进的副本不会被误踢。`replicas` 不会因 broker 丢失或落后而重排。回加依据 leader 的“已拉取到 LEO”上报，只保证前缀追上，不校验日志 epoch 链；分歧后缀由 fetch 路径自检兜底——follower 每次 fetch 带 `offset = follower.leo`，若其本地 leo 超过 leader leo（带分歧后缀），`suffix_at` 找不到对应数据即停止并触发 `truncate_divergent` 截断到 HW，截断后重新对齐追平，故分歧副本不可能带着不一致前缀留在 ISR 里还被认为 caught_up。`replica_hole_stops_and_divergence_truncates` 守护此路径。

leader 提升只看 ISR 成员是否存活。epoch 校验已完成的部分：元数据层丢弃 epoch 回退的 `UpdatePartition`、被下线的 leader 拒绝 produce 并回报过期元数据、非当前 epoch 的 ISR 上报被丢弃；端到端覆盖了老 leader 重启回归——它在原目录/原端口重启后作为 follower 重新拉取新 leader 的完整日志、不分支日志、offset 连续。剩余未覆盖的是纯网络分区下的双 leader 脑裂（需要 TCP 层单向分区注入），但在 Raft 安全模型下分区少数派 leader 会自行 step down、且客户端每次 produce 都重新解析 leader 并转发，双向保证下不会产生 double-write，故不引入写入租约。RF=3/`min.insync.replicas=2` 时收缩到 1 个副本会直接拒绝 `acks=all`，但默认 minISR=1 时可以在单副本上确认。

`Log::open` 在 HW 文件缺失/不可读时用 LEO 作为默认值；持久化损坏的恢复语义需要收紧。`read_committed` 已使用增量事务索引，不再逐次扫描全部历史；索引仍在内存，启动扫描重建，尚无持久化索引快照。段稀疏索引已落盘并可重开加载，retention 只删除完全低于 HW 的密封段，避免删掉未复制或未提交的数据。

## 6. 实测记录

高优先级正确性四项（2026-11-11 第四轮）：**事务超时 abort**（InitProducerId 的 transaction_timeout_ms（clamp ≥1s）驱动：recovery tick 把超时 Ongoing 事务转 Prepared(abort) 并 bump epoch fence 老 producer，决议先持久化再走既有 marker 路径；storage 事务索引放宽为同 producer 高 epoch marker 关闭低 epoch open 事务——abort 后 LSO 阻塞解除，E2E 覆盖）；**幂等序列号重启恢复**（broker 内存序列表重启即丢导致恢复窗口 INVALID_REQUEST——check_sequences 对未知键回退 Log::expected_sequence（storage 开盘即从段索引重建；更高 epoch 从 0 重新开始，更老 epoch 拒绝））；**retention.bytes**（按分区字节上限，Log::enforce_retention_bytes 删最老密封段至限额内，安全规则与时间 retention 相同，topic config 驱动 tick）；**Log compaction**（cleanup.policy=compact：sealed 前缀重写为每 key 最新记录批次的原样字节拷贝——offset 稀疏保留、LEO/HW/事务视图不动、active 段即保留尾巴、崩溃窗口内新旧前缀均合法；段索引/recover/open 三处接受 offset 洞、拒绝重叠，CRC 仍是完整性保证；内部 10s 节流）。实施后：cargo test --offline --workspace 全量 154 个测试通过（0 失败）。管理面 API 已补齐（2026-11-11 第三轮）：CreatePartitions v0（新总数语义、默认沿 topic RF 轮转、显式 assignments 校验、拒绝收缩与 offsets topic）、AlterConfigs v0（topic 级 upsert，走 create 同一白名单校验）、ListOffsets 按时间戳（storage `offset_for_timestamp` 批粒度扫描 batch header 的 maxTimestamp，READ_COMMITTED 不越 LSO，无匹配返回 -1/-1）、静态成员 KIP-345（`group.instance.id`：同 instance rejoin 无缝接管槽位——订阅不变时不触发 rebalance、assignment 平移；旧 incarnation 心跳 FENCED_INSTANCE_ID fencing；session 超时/leave/expire 保持 instance 映射一致）。实施后：`cargo test --offline --workspace` 全量 144 个测试通过（0 失败）。2026-11-10 第二轮六项：offsets 多分区（8 分区按组 hash 分散 coordinator）、commit ack 等 ISR 复制（消除已确认 commit 的 failover 丢失）、gzip codec（自包含 inflate/stored-deflate，真实客户端压缩 batch 可读写，broker 按原样存储零改动）、事务协调器 HA（txn 状态写 offsets 日志 magic-2 记录，新 coordinator 重放恢复含 producer id 不重发）、Raft 日志压缩 + InstallSnapshot（snapshot_interval 提为配置，截断后落后 follower 经快照安装恢复——消息级已由 Raft 单元覆盖，跨进程 E2E 未覆盖）、指标端点（`metrics_port` 起 Prometheus 文本 /metrics：raft/元数据/组/事务/per-partition 水位与 ISR）。ISR 收缩判据从纯时间（`replica_lag_timeout_ms`，停滞才踢）扩展为时间 + 滞后量（`replica_lag_max_records`，默认 `u64::MAX` 保持“慢而不停不踢”的旧行为，配小值后仍在推进但落后超阈值的副本也会被收缩，追平后自动回加路径不变）。脑裂 fencing 经端到端验证：老 leader 重启回归后作为 follower 拉取新 leader 完整日志、offset 连续、不分支日志——epoch fencing 充分，不引入写入租约。分歧后缀回加由 fetch-offset 自检测 + 截断协议覆盖，回加安全，无需 IsrReport 加 epoch 字段。低时延（Mapped）三副本故障切换已端到端验证。元数据 snapshot 已实现（`MetadataImage::encode/decode` + `metadata.snapshot` 原子写 + 重开跳过已折叠前缀），恢复时间不再随 Raft 日志线性增长。协调器故障接管已实现：coordinator 绑 `__consumer_offsets` leader（RF=min(3, quorum)，副本正常 drain），ISR 收缩提升新 leader 后重放本地副本恢复 offsets，客户端对 `UNKNOWN_MEMBER_ID` rejoin、bootstrap 死亡时端点轮换，杀 coordinator 的端到端 failover 已验证。IO 并发上限（`io_slots`，默认 16）已提为配置并经 128 分区扫档验证：加宽不提升宽 topic 吞吐（瓶颈在写入侧 RTT 形态），默认保留（见[性能记录](performance.md)）。六个 Java 夹具在前一轮重新生成并逐字节复核一致。端到端吞吐/资源基线见[性能记录](performance.md)，新增测试覆盖与口径见[测试说明](testing.md)。

### 实施前记录（保留故障证据）

以下两次命令来自本次评估会话，未修改源代码：

| 命令 | 结果 | 能证明什么 |
| --- | --- | --- |
| `cargo test --offline --workspace --lib` | 19 个通过：broker 6、coordinator 3、metadata 1、protocol 6、raft 2、storage 1；client 0 | 当前库单测通过 |
| `cargo test --offline --workspace --tests --bins` | broker 6 个单测、core 6 个集成测试通过；interop 1 个失败；命令退出 101 | 完整测试集未通过，不能宣称 workspace 全绿 |

核心集成测试包括生产消费/事务/重启、三节点元数据复制、Fetch 分区大小、重复打开目录拒绝、RF=3 后续追平、跨 leader 事务 marker。

Java 互操作测试 [interop.rs](../crates/xkafka-broker/tests/interop.rs) 使用 `kafka-clients 3.9.1`，原 JAR 路径硬编码在 `/tmp/xkafka-interop`，现改为可校验准备的 `target/interop`，可用环境变量覆盖。修复前环境已具备 JAR/JDK，失败不是依赖缺失：ApiVersions、Metadata、CreateTopics 之后，Produce v9 解码报 `truncated`，随后 Java 收到 `NetworkException: Disconnected from node 1`。

该 Java 测试使用 `acks=1`、关闭幂等、重试为 0；现在通过也只证明这个最小配置，不代表默认生产者、事务生产者和不同语言客户端兼容。

## 7. 相对早期文档的修正

已实现：Raft 持久化失败阻断后续推进、HW 先写后更新内存、Fetch 分区结果限额、目录排他打开、RF>1 复制路径、远端 marker、本地事务恢复、移除未分发 quorum API 的支持声明、Java 测试代码。

仍需区分：文件及目录同步不等于完整掉电恢复协议；强杀恢复不等于掉电测试；持久化决议只覆盖单协调器重启，不等于协调器迁移后仍可恢复；Java smoke 通过不等于所有客户端配置均兼容。
