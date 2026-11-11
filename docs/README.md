# xkafka 功能与架构设计

更新日期：2026-11-08。状态：设计草案，可评审；不表示目标能力已实现或已获生产验证。

## 阅读顺序

1. [现状基线](xkafka-current-state.md)：代码真实具备什么、测试证明了什么、有哪些缺口。
2. [功能范围](xkafka-functional-scope.md)：对照 Kafka 功能体系定义目标、边界、阶段和验收条件。
3. [技术架构](xkafka-architecture.md)：模块职责、关键路径、一致性、恢复、部署与演进设计。

默认产品定位：**兼容选定 Kafka 客户端版本和核心语义的独立 Rust broker**。先实现可验证的核心消息系统，再扩展管理与运维能力。Java Kafka 混合集群、直接复用 Kafka 数据目录、Streams/Connect/MirrorMaker 的完整生态兼容，不属于首个目标版本的承诺。

已实施：协议字节修复、Java golden fixtures、OS 目录锁、真实强杀恢复、持久化失败停服，以及普通数据路径分区并行、合并刷盘、增量事务索引和 Fetch 事件通知。全量 47 个测试通过，详见[测试说明](testing.md)、[分区 I/O](partition-io.md)、[性能记录](performance.md)和[协议能力清单](protocol-capabilities.md)。M0 基线完成，M1 部分完成，M2/M3 尚未完成。工作区根目录不是 Git 仓库，因此没有创建提交。早期架构说明已[归档](archive/2026-11-08-xkafka-architecture-early-draft.md)，以本组文档为准。

## 依据与使用规则

- 当前工作区 `crates/` 源码；无法用根仓库 commit 标识快照，基线日期及测试记录见现状文档。
- 本地 Apache Kafka 对照源码 `kafka/`，commit `ef6a6c1edb449b41e7804ca67793f638674c87ea`；它是实现参考，不是兼容版本声明。
- 官方 Java `kafka-clients 3.9.1` 是第一条互操作验收基线，最小 smoke 现已通过；默认幂等和事务客户端尚未验收。
- “当前”描述可见实现；“目标/必须”描述设计要求；“验收”描述完成判据。不得把三者互换。
- 本文是总体设计，后续按阶段拆分协议、复制、存储、协调器等专项设计及实施任务，不作为一次性大改的执行清单。
