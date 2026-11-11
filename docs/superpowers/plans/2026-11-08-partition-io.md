# 分区 I/O 实施计划

Spec: docs/superpowers/specs/2026-11-08-partition-io-design.md
执行：本会话按测试驱动实施；根目录无 Git，直接保留变更和验证记录。

- [x] storage：批次描述符/二分定位，有界读取；增量事务索引及恢复/截断测试。
- [x] broker：使用有界读取替代 read_span/filter_committed 热路径。
- [x] shared storage：同一日志实例的共享句柄和分区互斥；保留协调器串行语义。
- [x] runtime：只读路由、普通 Produce/Fetch 脱离 Node 锁；有界阻塞执行。
- [x] group commit：同分区队列批量刷盘，关闭排空、故障处理及并发隔离测试。
- [x] 全量测试、独立复核、更新文档和实际限制。

不把暂未迁移的事务/幂等协调器路径宣称已分区并行。保留成功确认前刷盘；性能收益需单独测量。

Verification: cargo test --offline --workspace: 41 passed, 0 failed. See ../../partition-io.md for scope and limitations.
