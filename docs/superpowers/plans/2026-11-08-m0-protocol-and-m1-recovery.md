# M0 协议互操作及 M1 恢复实施计划

> 执行方式：本会话逐项执行，采用 executing-plans、systematic-debugging、test-driven-development 和 verification-before-completion。用户已授权继续实施；不再次请求方案确认。

**Goal:** 修通官方 Java 客户端互操作，建立可重复协议证据，再推进单节点崩溃恢复。
**Architecture:** 保留七个 crate，先修正 flexible records 编解码；测试依赖与 golden fixtures 固定版本；可靠性变更使用独立故障回归测试。
**Tech Stack:** Rust 2021 / Cargo / Tokio / Java kafka-clients 3.9.1 / Python 3 测试依赖准备工具。
**Spec:** docs/xkafka-functional-scope.md、docs/xkafka-architecture.md。

## Global Constraints

- 不修改上游 kafka/，不跳过失败的互操作测试。
- 当前根目录没有 Git 元数据；不创建伪造提交或工作树，保留计划和测试记录。
- 不把本轮的局部正确性修复宣称为 M1–M3 全部完成。

## Review Focus

- records 为 null、空、跨 varint 边界时编码一致。
- 双端共同错误不能被 roundtrip 测试掩盖。
- JAR 缺失/损坏必须可诊断，依赖来源及校验固定。
- 真正进程强杀后目录锁释放，不只测正常 shutdown。
- 持久化失败不得产生成功响应，正常恢复仍可用。

## Task 1：Flexible records 协议

Files: protocol/src/messages/data.rs；protocol/tests/kafka_golden.rs 和 fixtures；broker/tests/java/ProtocolFixtures.java。
- [x] 用 Java 3.9.1 MessageUtil 生成 Produce v9/Fetch v12 的独立字节夹具，覆盖 null/empty/130 bytes。
- [x] Rust 解码字段断言及编码与夹具逐字节比较；观察失败。
- [x] 使用现有 compact nullable bytes codec 修正四个入口。
- [x] 运行 protocol 测试及 Java broker interop，继续诊断真实暴露的协议问题。

## Task 2：可复现测试与能力基线

Files: scripts/prepare-interop.py；broker/tests/interop.rs；docs/testing.md；docs/protocol-capabilities.md。
- [x] JAR 下载到工作区 target/interop 或 XKAFKA_INTEROP_DIR，固定版本及 SHA-256，原子落盘。
- [x] Java 夹具生成器随源码保存，生成结果可复核；无 JDK 的 Rust 夹具测试仍可运行。
- [x] 测试失败提供准备命令，不自动跳过；清理消息 payload 调试输出。
- [x] 记录实际 API 版本与验证级别；完整 cargo test --offline --workspace。

## Task 3：单节点恢复首批

Files: broker/src/node.rs；broker/Cargo.toml；broker/tests/recovery.rs。
- [x] 子进程测试：二次打开拒绝，SIGKILL 后同目录重启成功。
- [x] 把 sentinel 文件替换为 OS 持有期锁，保持库 forbid unsafe。
- [x] 验证持久化 helper 的错误传播与父目录同步，按测试证据推进。
- [x] 全量测试，更新现状及阶段完成情况；列出剩余 M0/M1 项。

## Execution ledger

- 初始复现：cargo test --offline -p xkafka-broker --test interop 失败，Produce v9 decode truncated。
- 根因证据：官方 3.9.1 ProduceRequestData 在 v9+、FetchResponseData 在 v12+ 对 records 使用 unsigned varint(length+1)；当前 Rust 使用 int32 长度。

- Task 1 complete: 两个 Java golden 测试 RED→GREEN；Java smoke 原 Produce truncated RED→GREEN。
- Task 2 complete: 固定依赖从 Maven Central 下载并验证；再次运行命中校验缓存；六个 Java fixtures 重生成逐字节一致。
- Task 3 complete: SIGKILL 后目录遗留 RED→GREEN；txn.state/producer.id 的真实 rename 失败先错误成功应答，修复后 fail-closed RED→GREEN；metadata/txn atomic_replace 增加父目录同步。
- Verification: cargo test --offline --workspace → 30 passed, 0 failed；文档测试无失败。
- Final review: 独立 agent 只读复核，无 Critical/Important，无延期 Minor。
- Execution adaptation: 根目录非 Git，未运行依赖 git 的 worktree/commit/ledger 脚本；以本文件保留步骤及验证记录，未修改上游 kafka/。
- Decision: 首批持久化故障采取整节点 fail-closed，阻断成功响应；精确 API 错误及分区级隔离后续实现。代价是单个事务存储错误影响节点可用性，但不会继续确认不确定状态。
- Decision: 使用标准库 OS 锁，broker 最低 Rust 1.89；旧版本进程必须停止后再升级，避免混用两套锁协议。
- Remaining: M1 的完整幂等恢复/重复请求、更多崩溃点、背压和性能基线；M2/M3 未完成。
