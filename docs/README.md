# 文档

怎么编译、怎么启动、对过哪些客户端，看仓库根目录的 [README](../README.md)。这里是设计和验收记录。

1. [现状基线](kmq-current-state.md) 只写代码里已经有的行为和测过的结果。
2. [功能范围](kmq-functional-scope.md) 对照 Kafka 的功能划边界和阶段。里面的“目标”还没做完。
3. [技术架构](kmq-architecture.md) 写模块、复制、恢复和部署。

每条 API 声明了哪个版本、测到哪一级，在 [协议能力清单](protocol-capabilities.md)。测试口径在 [测试说明](testing.md)，性能数字在 [性能记录](performance.md)。

本地 `kafka/` 是对照源码，commit `ef6a6c1edb449b41e7804ca67793f638674c87ea`。互操作基线是 `kafka-clients` 3.9.1，不是这份 Kafka 源码的版本号。
