# xkafka 功能范围设计

日期：2026-11-08。状态：建议方案，待评审。当前实现见[现状基线](xkafka-current-state.md)；本文的目标不是已实现声明。

## 1. 产品目标与选择

面向已有 Kafka Producer/Consumer 应用，提供独立部署的 Rust 消息 broker，优先满足有序分区日志、可靠生产消费、可恢复的副本复制、消费位点与事务语义。应用通过经过验收的 Kafka 客户端访问，不要求换成自研 SDK。

| 方案 | 优点 | 成本/限制 | 本设计选择 |
| --- | --- | --- | --- |
| 仅做学习/嵌入式单节点 | 简单，容易形成闭环 | 无法满足集群容错目标 | 作为早期阶段，不作为最终边界 |
| Kafka 客户端兼容的独立 broker | 保留现有 crate 结构，兼容价值明确，可分阶段验证 | 必须严格处理协议与故障语义 | 推荐 |
| 完整 Kafka 替代及混合集群 | 最大生态覆盖 | 需对齐内部协议、元数据格式、运维生态和版本演进，范围远超现状 | 本轮不承诺 |

三项边界：客户端线协议兼容不等于 broker 内部协议兼容；record batch 格式接近不等于磁盘目录兼容；事务 API 存在不等于 exactly-once 已成立。

## 2. 阶段定义

| 阶段 | 交付定位 | 依赖 |
| --- | --- | --- |
| M0 | 可重复验证的现状与协议基线 | 当前代码 |
| M1 | 可靠单节点核心兼容：生产、消费、经典消费组、幂等、正常及异常重启 | M0 |
| M2 | 集群核心：副本复制、分区故障接管、内部 topic、协调器恢复、事务闭环 | M1 |
| M3 | 受控生产候选：安全、运维、容量、管理、升级、性能验证 | M2 |
| 后续 | 扩展生态与高级功能 | 专项需求及评审 |

M1 可保留事务实验能力，但不以当前事务实现作可靠性承诺。M2 是目标语义版本，M3 才讨论生产准入。

## 3. 功能范围矩阵

“部分”表示已有实现但语义、故障恢复或外部验证不足。所有完成判断均以验收条件为准。

| 编号 | Kafka 功能域 | 当前 | 目标范围 | 阶段 |
| --- | --- | --- | --- | --- |
| F01 | 协议协商 | 部分 | ApiVersions、header/tagged fields、nullable/compact 编码、明确错误码；仅声明实际支持版本 | M0–M1 |
| F02 | 客户端兼容 | Java 最小 smoke 通过 | Java 3.9.1 核心场景；随后加入固定版本 librdkafka；发布兼容矩阵 | M0–M3 |
| F03 | Topic/Partition | 创建、查询 | 创建/删除/描述 topic、增加分区、显式配置；禁止缩减分区 | M1–M3 |
| F04 | Produce | 基础路径 | acks=0/1/all、超时、批量、多分区独立结果、key/value/header、大小校验 | M1–M2 |
| F05 | 幂等生产 | sequence 检查 | producer ID/epoch fencing、重复批次返回原结果、乱序错误、恢复 producer 状态 | M1–M2 |
| F06 | Fetch | 基础路径 | offset seek、长轮询、请求/分区限额、空返回、HW/LSO、事务隔离 | M1–M2 |
| F07 | Offset 查询 | earliest/latest | 增加时间戳查询，结果与隔离级别一致 | M3 |
| F08 | Record 压缩 | 无 | 无压缩为 M1 基线；gzip/snappy/lz4/zstd 编解码及大小防护 | M3 |
| F09 | 分区存储 | 分段/扫描恢复 | 顺序追加、offset/time/txn 索引、CRC、崩溃恢复、磁盘错误隔离 | M1–M3 |
| F10 | 日志保留 | 无完整治理 | 时间/容量 retention、安全删除、log start offset、磁盘水位 | M3 |
| F11 | Log compaction | 无 | 内部 topic 按 key 压缩；随后用户 compact/delete 组合、tombstone 语义 | M2–M3 |
| F12 | 元数据控制面 | 私有 Raft | 固定 quorum、broker 注册/租约/fencing、topic/partition/ISR/config 记录、快照 | M2–M3 |
| F13 | 数据复制 | 部分（min.insync.replicas、心跳驱动 ISR 收缩与 leader 提升、按复制进度收缩停滞副本、追平后自动回加已实现） | leader/follower、epoch、ISR、HW、min.insync.replicas、clean election、追赶与截断 | M2 |
| F14 | 集群管理 | 基础静态放置 | broker-only 加入、受控副本重分配、leader 均衡、维护和滚动重启 | M3 |
| F15 | 经典消费组 | range 基础流程 | join/sync/heartbeat/leave、generation、session timeout、rebalance、成员及位点恢复 | M1–M2 |
| F16 | 消费组运维 | 无 | list/describe/delete group、查询/调整 offsets，约束活跃组修改 | M3 |
| F17 | 事务 | 本地恢复及 marker | 可恢复决议、超时 abort、远端 marker 重试、事务性 offsets、协调器 fencing | M2 |
| F18 | 交付语义 | 尚未完整验证 | 普通至少一次；幂等生产；Kafka→Kafka 事务处理可验证的 exactly-once 条件 | M2 |
| F19 | 安全 | 无 | 客户端/内部 listener 分离、内部认证、TLS/mTLS、SASL/SCRAM、资源 ACL | M2–M3 |
| F20 | 配置与配额 | 少量参数 | 配置文件/校验、声明可动态变更项、连接/请求/带宽配额、背压 | M1–M3 |
| F21 | 可观测性 | stderr | 结构化日志、指标、健康/就绪检查、慢请求与恢复进度 | M1–M3 |
| F22 | 版本运维 | 无完整设计 | 数据格式版本、兼容 feature gate、离线校验、升级/回滚边界 | M3 |

Kafka 同时包含客户端、Streams、Connect、跨集群复制等能力；本项目首轮范围是 broker 核心。功能分类参考[本地 Kafka 设计](../kafka/docs/design/design.md)及[官方设计概览](https://kafka.apache.org/41/design/design/)，具体协议以固定源码 schema 与实际客户端验证为依据。

## 4. 兼容性契约

### 4.1 第一条客户端基线

固定 Java `kafka-clients 3.9.1`，M0 已修通现有 create→produce→subscribe→commit→restart→reread；M1 加入默认幂等生产、批量/多分区、重试、range rebalance 和错误路径；M2 加入事务及故障切换。

M1 消费组明确使用 classic + range。M3 的 librdkafka 版本必须由测试依赖锁文件确定，未选定版本不出兼容声明。Kafka 4.x 客户端作为后续独立矩阵项，不能从 Java 3.9.1 通过外推。

### 4.2 API 范围

- M1：现有数据/消费组 API；补齐基线客户端必需的编码和错误行为。暂不因 API 编号存在而声明事务可靠。
- M2：事务 API 对齐经典事务协议；内部增加副本 epoch 查询、ISR 更新、认证 marker 调用。内部实现可以私有化，但与客户端 listener 隔离。
- M3：DeleteTopics、CreatePartitions、DescribeConfigs、IncrementalAlterConfigs、ListGroups、DescribeGroups、DeleteGroups、DeleteRecords、OffsetDelete、AlterPartitionReassignments/ListPartitionReassignments、DescribeCluster 等管理能力按场景验收。
- 本版本不声明 KIP-848 新消费组协议、Share Groups、新事务协议版本、完整 KRaft wire compatibility。

API 范围必须形成机器可读清单：api key、min/max version、feature gate、编码测试、外部互操作测试、已知限制。目标版本区间须经专项实现确认，不预先虚构支持。

### 4.3 明确不承诺

- Java Kafka 与 xkafka broker/controller 混合集群；直接挂载 Java Kafka 数据目录。
- Kafka Streams/Connect/MirrorMaker 本体的 Rust 重写；已有生态工具也须另行互操作测试。
- 跨地域强同步、tiered storage、动态 controller voter 变更、多租户计费、Share Groups。
- 分区之间的全局顺序；普通 consumer 对多个分区的一次性快照读取。
- 对数据库、HTTP 服务等外部副作用自动提供 exactly-once。

## 5. 关键语义验收

| 编号 | 必须成立的验收条件 |
| --- | --- |
| A01 | 官方客户端写入的协议帧正确解码；broker 响应可被官方客户端解析；不只做自编码/自解码 |
| A02 | 同分区 offset 单调；已确认数据在约定故障模型下不丢；失败/超时允许结果不确定，但重试行为明确 |
| A03 | 相同 producer ID/epoch/sequence 的合法重试不重复追加，返回原始 offset；重启/接管后仍成立 |
| A04 | RF=3、minISR=2、acks=all 下允许单节点失败；若 ISR 不足则拒绝确认，禁止不干净选主 |
| A05 | 旧 leader 被 fencing；故障恢复不覆盖已提交前缀，消费者不读取 HW 之外的数据 |
| A06 | group coordinator 迁移后位点可恢复，旧 generation 提交被拒绝；重平衡后按组分配保持一致 |
| A07 | 持久化 Commit 决议后不可改为 Abort；各分区 marker 和事务 offsets 在重启后继续完成 |
| A08 | READ_COMMITTED 不返回 aborted 数据，不能越过 LSO；开放事务超时能最终释放阻塞 |
| A09 | 磁盘写入/fsync/rename 失败不会仍应答“持久化成功”；坏 checkpoint 不默认升级为已提交 |
| A10 | SIGKILL 后可重启，目录仍排他；坏日志、尾部半写、恢复重复执行均有定义 |
| A11 | retention/compaction 不删除未完成事务所需状态，不改变保留记录的 offset；索引可重建 |
| A12 | 慢客户端、慢盘、超大请求有界；压力不会无限扩张内存或饿死 controller/heartbeat |

事务原子性指持久化提交/中止决议及最终一致的事务结果，不承诺不同分区响应在同一瞬间同时可见。消费处理外部副作用仍由应用承担协调责任。

## 6. 里程碑退出标准

### M0：证据可信

修通 Java 3.9.1 smoke；依赖下载/校验/版本固定可复现；所有已有测试通过；保存跨实现 golden frames；清单中的每个 API 均有明确支持状态。不能以跳过失败用例取得通过。

### M1：单节点可靠

完成 A01/A02/A03/A09/A10 的单节点场景；正常关机与 SIGKILL 重启、尾部半写、磁盘满、重复请求、消费组 rebalance 均通过。保持保守刷盘策略，先给出正确性基线。事务仍单独标记实验状态。

### M2：集群语义闭环

RF=3、3 controller voters；覆盖 leader kill、controller kill、网络分区/恢复、慢 follower、协调器迁移、事务决议各崩溃点。完成 A04–A08；内部 listener 认证与权限检查就绪。内部 topic 使用复制日志，不能只把状态留在本机快照。

### M3：受控生产候选

全部验收条件通过；安全/管理/保留/压缩/配额/可观测性具备；持续压力及混沌测试、滚动升级测试通过；发布兼容矩阵、配置说明、容量和恢复操作手册。至少 24 小时稳态/故障混合运行作为候选门槛，时长本身不替代正确性验证。

## 7. 非功能目标与测量方法

目前没有性能基线，不写“百万 TPS”或“快于 Kafka”等结论。M1 建立基线，M3 在相同硬件、消息大小、压缩、acks、RF、刷盘条件下对比。

负载矩阵覆盖小消息/大消息、单分区/多分区、单生产者/多生产者、追尾消费/积压读取、事务/非事务。报告吞吐、p50/p95/p99、CPU、RSS、磁盘读写/同步次数、复制 lag、恢复耗时与故障期间不可用窗口。

资源边界必须可配置：单请求/record batch 最大字节、连接数、并发请求、队列字节、最大解压大小、每分区待确认请求、磁盘高水位。具体默认值由 M1 基线测量确定；在确定前属于未发布配置，不能宣称具备容量 SLO。

## 8. 依赖与范围管理

协议互操作 → 单节点存储/幂等恢复 → 分区复制与 fencing → 内部 topic 与协调器恢复 → 分布式事务 → 运维与性能准入。

M3 中不依赖集群语义的指标、配置校验可前移；不得为了吞吐跳过 durable decision、fencing 或故障测试。后续若选择完整 KRaft 或混合集群，应作为单独产品范围变更，重新评估格式、协议及升级契约。
