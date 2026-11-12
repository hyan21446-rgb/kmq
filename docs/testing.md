# 开发与测试

## 环境

- Rust 1.89 或更高版本（broker 使用标准库 `File::try_lock`）；本次验证使用 1.99.1。
- JDK 11+，`java`/`javac` 在 PATH。Java 客户端固定 3.9.1；仅验证本文描述的配置。
- Python 3.8+，用于准备有 SHA-256 校验的 Java 测试依赖。
- macOS/Linux 本地文件系统。当前真实强杀测试在 macOS 执行，不代表已经验证掉电或网络文件系统。

## 完整测试

在仓库根目录运行：

```sh
python3 scripts/prepare-interop.py
cargo test --offline --workspace
```

首次 Cargo 依赖尚未缓存时，先执行 `cargo fetch --locked`。Java 下载工具从 Maven Central 获取 `kafka-clients-3.9.1.jar` 和 `slf4j-api-1.7.36.jar`，校验写在脚本中的 SHA-256 后原子替换。默认缓存 `target/interop`；用 `XKAFKA_INTEROP_DIR` 同时覆盖准备工具与测试缓存路径。离线机器可复制已经校验的缓存。

测试不会隐式下载，也不会在缺少 JDK/JAR 时跳过。SLF4J 的无绑定提示不影响测试结果；不需要为它额外引入日志实现。

## 独立协议字节夹具

`crates/xkafka-protocol/tests/fixtures/*.bin` 由官方 Java serializer 生成，不是 Rust 自编码输出。覆盖 Produce v9 和 Fetch v12 的 null、空 records、141 字节 records（跨 varint 单字节边界）。这些 records 仅测试字段 framing，不作为合法 record batch。

```sh
cargo test --offline -p xkafka-protocol --test kafka_golden
mkdir -p target/interop-classes target/interop-fixtures
javac --release 11 -cp target/interop/kafka-clients-3.9.1.jar -d target/interop-classes crates/xkafka-broker/tests/java/ProtocolFixtures.java
java -cp target/interop-classes:target/interop/kafka-clients-3.9.1.jar:target/interop/slf4j-api-1.7.36.jar ProtocolFixtures target/interop-fixtures
```

生成后与提交目录的六个二进制逐字节比较。Java smoke 另行验证真实 record batch 的 create→produce→subscribe→commit→restart→reread。它使用 acks=1、关闭幂等、classic/range，不能代表默认幂等或事务生产者兼容。smoke 还包含一个 `admin` 模式：用官方 AdminClient 验证 `listConsumerGroups`、`describeConsumerGroups`（活跃组 1 成员）、`describeConfigs`（topic 资源非空）与 `createTopics→deleteTopics→describeTopics 报 UnknownTopic` 的删除闭环。管理 API 仅实现 v0（非 flexible 帧），Java 客户端经 ApiVersions 协商回落；ListGroups v0 响应含顶层 error_code 且无 throttle，DescribeGroups/DeleteTopics v0 无 throttle，DescribeConfigs v0 有 throttle——这些 v0 差异已用官方 serializer 逐字节验证。

## 恢复与失败测试

```sh
cargo test --offline -p xkafka-broker --test recovery
cargo test --offline -p xkafka-broker --lib txn_persist_failure
```

恢复测试启动真实 broker 子进程，写入并确认消息，验证第二进程不能打开同目录，然后强杀并重启；检查旧记录和新追加 offset。不是调用 `shutdown` 模拟崩溃。

目录中的 `lock` 现在是持久存在的 OS 锁文件，存在本身不代表锁被占用。不要手动删除运行中节点的 lock 文件，否则会破坏 inode 排他性。升级时先停掉旧版本进程；不要新旧锁实现混用同一数据目录。

事务持久化测试通过目录占据 `txn.state`/`producer.id` 路径制造真实 rename 失败。节点随后关闭请求连接并停止服务，重启前需修复存储故障。当前选择保守停服，尚未细分到分区级故障隔离和各 API 的精确存储错误码。

## 升级注意

CreateTopic 元数据记录新增 `configs` 字段（用于 `min.insync.replicas`），没有版本号或兼容解码。旧版本写入的 `raft.log` 在新版本无法完整解码，对应 topic 不会出现在元数据镜像中。升级需要新建数据目录，不要直接复用旧目录。同时新增 `UpdatePartition`（记录类型 4）承载 ISR/leader 变更；旧版本读到未知类型会跳过该条记录。ISR 上报（API 103）的 body 末尾增加了 `lagging` 列表，没有版本号：新旧版本混跑时旧节点解不出该字段并丢弃整条上报（表现为回加/收缩都不生效），升级请整集群同时替换。

## 当前结果与范围

2026-11-12（第二十轮，只读仪表盘）：`cargo test --offline --workspace` 共 223 个测试通过，0 失败（两轮落盘验证）。新增：dashboard 渲染单测（健康/leaderless/led-but-shrunk 三种分区状态 + 敌意 topic 名到达时已转义且无原生标记注入）；metrics E2E 扩 `GET /` 断言（text/html、含 topic 表与 read-only 脚注）。第十九轮（工程化）：222 个测试通过，0 失败新增：XKAFKA_ARGS 分词 3 单测（空白/空段/引号保空格）；SLO 指标单测（缩 ISR 与无 leader 分区计数、quorum_ready）+ metrics E2E 扩 healthz/readyz 200 与健康零值；xkafka-admin 3 单测（broker 排序、leaderless "-"/UNDER-REPLICATED 标记、组排序/空标记）+ 七命令真 broker 冒烟 E2E（含组 commit 后 roster 可见）。release.sh 实跑验证 tarball 产物（1.9M，目录树完整）。第十八轮（P1/P2 收尾）：214 个测试通过，0 失败新增：SCRAM decoy 3 单测（形状一致、任选口令第二轮必败、salt 稳定且用户互异）；metadata 双侧过滤 E2E（未授权名不出现于定向/全量名单、auto-create 不留尸、describe_groups 逐组 87）+ DESCRIBE 隐含矩阵单测；结构化日志 4 单测（行形状、JSON 转义、阈值解析、发射序）+ recovery 握手改扫 JSON listening 事件；principal 配额 E2E（同 principal 第二连接让出窗口、异 principal 独立、单次交换不等待）；unclean election 2 单测（开关关 ISR 全灭不动、开则提升存活副本且全灭不动）+ E2E（双 follower 冻结出 ISR、唯一同步者被杀——存活者晋升、未复制尾部丢失（晋升端 LEO 远低于生前写入）、分区恢复服务；晋升到达数据面期间的 NOT_LEADER_OR_FOLLOWER 窗口重试不判败）；fetch session 单测（铸造/推进/-1 重置/错 71/未知 70）+ E2E 走真实 fetch。**cooperative rebalance 显式未做**：两阶段增量协议需 coordinator 状态机与 Consumer 双侧改造（协议名协商、增量 assignment、revoke 回调语义），周级工作量，独立排期——宁可不做也不交付半成品状态机。第十五~十七轮：200 个测试通过，0 失败（多轮落盘验证；流式管道汇总会截断，判定以落盘日志为准）。磁盘水位 1 例（probe=0 全分区 56 零 append、恢复即写、真实 statvfs 放行）；SCRAM 5 单测（自洽往返、翻位 proof、错口令、错 nonce、凭证行、base64 RFC 向量）+ E2E 1 例；ACL 4 单测（精确/前缀/通配、未列 principal 拒、畸形行拒启动）+ E2E 1 例（两阶段：无 ACL 建 topic → 挂 ACL 重启，授权 topic 产/读通、越权 29、组 87、对照组无文件全通）。调试实录三则：① 授权闸门初版插在 produce fast-path 之后被整体绕过——闸门必须贴 io.halted 检查之后；② 组 API 六个 pinned 版本全 flexible，group_id 是首个 compact string，用 string16 读失败会**静默放行**（`.ok()?` 把 Err 变 None）——权限路径上解析失败必须显式失败；③ client join_group_static 有意吞 error code（MEMBER_ID_REQUIRED 握手依赖返回体），给它加错误检查炸了 4 个既有测试——拒绝断言改为检查响应体而非 Result。第十四轮（reassignment）见下。2026-11-12（第十四轮）：`cargo test --offline --workspace` 共 188 个测试通过，0 失败。reassignment 分层：metadata 4 例（apply 语义：留任 epoch 不变/被移除 ISR 接管 epoch+1/换血拒绝/重放幂等；编解码往返）、storage 1 例（remove_partition 只删目标分区目录、幂等）、node 2 例（controller 校验顺序与本地清理、非法形状错误码）、E2E 1 例三场景共享单 quorum 顺序执行（两步换盘 [1]→[1,2]→[2]：追平进 ISR、broker2 接管数据完整、broker1 目录清理；[1,2,3]→[2,3] 负载下缩容不丢；冷迁移拒绝且分区不动）。调试实录：① promote 后新 leader 的 HW 滞后 LEO 是瞬态（老 leader 经 fetch 响应同步 HW），读断言需轮询等待水位；② 三个 quorum（9 broker）并行测试在饱和机器上把 15s 传播窗口饿穿——合并为单 quorum 顺序三场景即稳定（既有教训的又一例证：多进程 E2E 的等待窗口必须按并行度预留）。2026-11-11（第十三轮）：`cargo test --offline --workspace` 共 179 个测试通过，0 失败（两轮稳定）。滚动重启 E2E 1 例（三 broker RF=3、acks=all 基线 10 条；逐 broker shutdown→幸存者可读→同目录同端口重启，三轮 sweep 后数据完整可写）。调试实录三则：① fetch_wait 无数据时 park，轮询循环里裸 fetch 永久挂起——探测须包 timeout 且取消后换新连接（旧连接 mid-flight 状态错位）；② 重启要经 `listen_port` 重绑原址（预绑 listener 方式无法跨 shutdown 存活，参照 fence-rejoin 测试）；③ baseline/tail 的 acks=1 是本地语义，副本未 drain 就杀 broker 丢数据是语义正确而非 bug——前置改 acks=all。reassignment 设计留档押后（动复制核心，自主深夜执行不冒此险）。2026-11-11（第十二轮）：`cargo test --offline --workspace` 共 178 个测试通过，0 失败（两轮稳定）。TLS：E2E 2 例（TLS listener 上 create/produce/fetch 全通 + 明文 dial 被拒；SASL over TLS：正确凭证全通、错误凭证隧道内干净失败）。过程记录：rustls 默认 aws-lc-rs 拉取失败 → 切 ring provider；rcgen 传递依赖下载失败 → openssl 预生成测试证书入库（tests/tls_certs/，SAN 127.0.0.1）；泛型化 serve 家族的机械坑（签名插入错位、CRLF 与 python universal-newlines 差异致 replace 静默失败、测试 conns.put 需装箱）全部当场修复。明文路径零回归（既有 176 即回归）。2026-11-11（第十一轮）：`cargo test --offline --workspace` 共 176 个测试通过，0 失败。客户端配额：E2E 2 例（quota 4KB/s 下 8KB produce 交换 ≥900ms vs 对照 <900ms；三 broker 全员 4KB/s 下 acks=all 复制 8KB <2s——豁免端到端验证）。实现要点：记账/限速全在连接任务内（零 Node 锁接触，SASL 死锁教训的前置规避）；throttle 在读帧后处理前 sleep（客户端感知为下一交换变慢，Kafka 延迟不丢弃姿态）。调试实录：quorum 测试首版漏了把预绑 listener 交给 `config.listener`（Raft 互指无人监听的端口，选主死循环卡住测试）——对照 core.rs 的 start_quorum_with 补齐 listener/cluster_id/election_ticks 后 2.17s 全过。2026-11-11（第十轮）：`cargo test --offline --workspace` 共 174 个测试通过，0 失败（workspace 并行两轮稳定）。offset commit 超时语义修正：node 1 例（停滞复制假时钟过 deadline → 回 REQUEST_TIMED_OUT 而非成功；复制恢复后重试立即 ack）、E2E 1 例（三 broker stop_replication → commit 失败不谎报成功 → resume → 重试成功且 offset 可见）。E2E 调试实录：并行饱和下两度失败——先排除 ISR 收缩（双 MAX 禁），最终实证根因是 stop 后 in-flight drain 的挂起 fetch 仍可交付记录（commit 前 sleep 300ms 让 retain 清连接后稳定）；另发现饱和机器上 tick 可能饿过 serve 层 10s 上限，传输层先报错——两种形态都证明"未谎报成功"，精确错误码由 node 级断言持有。2026-11-11（第九轮）：`cargo test --offline --workspace` 共 172 个测试通过，0 失败（另有一次全量并行跑出 1 例偶发失败，复跑两轮均未复现）。DescribeCluster：protocol 往返 1 例（api 60 v0 + supported_apis 注册）、node 1 例（单节点集群 controller=自身、broker 列表完整；broker 列表与 Metadata 同源 `metadata_brokers`，两 API 不可能不一致）。2026-11-11（第八轮）：`cargo test --offline --workspace` 共 170 个测试通过，0 失败。DeleteRecords：protocol 往返 1 例（api 21 v0 + supported_apis 注册）、storage 1 例（整 sealed 段删除、active 保留、段中间停边界、低于起点幂等、超 HW 拒绝、重开保持）、node 1 例（超 HW OFFSET_OUT_OF_RANGE、删至低水位 2、unknown topic 优先于 leader 判定——首版顺序颠倒把 unknown 误报为 NOT_LEADER）、E2E 1 例（client 全链路：删除后旧起点 fetch 报错、earliest 前移；首版把 4 条记录打成单批导致无段可删，改逐条 produce 各成一段）。2026-11-11（第七轮）：`cargo test --offline --workspace` 共 166 个测试通过，0 失败。SASL/PLAIN：protocol 往返 2 例（handshake/authenticate + supported_apis 注册）、broker 集成 2 例（未认证 produce 被断连、错误密码报 58 连接保持可重试、正确凭证全 API 可用、未知用户拒绝；三 broker 全员 SASL 下 Raft 选主与 acks=all 复制照常——豁免规则）。回归逮住一个死锁：serve 开头锁 Node 取用户表会破坏"数据面不碰 Node 锁"的隔离承诺（ordinary_produce_bypasses_node_mutex 失败），改为 accept 时捕获表传递。2026-11-11（第六轮）：`cargo test --offline --workspace` 共 162 个测试通过，0 失败。分代 compaction + tombstone 过期：storage 5 例（分代只重扫 dirty 且 clean 段文件不动、过期 tombstone 物理删除、未过期 tombstone 保留遮蔽、tombstone 过期升级全量防复活、dirty-ratio>4 升级全量）、broker 1 例（`delete.retention.ms` 白名单校验 + 假时钟 tick 驱动物理删除）。2026-11-11（第五轮）：`cargo test --offline --workspace` 共 156 个测试通过，0 失败。幂等去重统一到 storage `Producers::plan`：storage `plan_lets_control_batches_through`（marker 不占 sequence 空间）、broker `transactional_produce_retry_returns_the_original_offset`（事务批重试返回原 offset、LEO 不动）；`idempotent_sequence_survives_broker_restart` 断言更新为精确错误码 OUT_OF_ORDER_SEQUENCE_NUMBER。2026-11-11（第四轮）：`cargo test --offline --workspace` 共 154 个测试通过，0 失败。新增：事务超时单元 2 例（超时转 abort+epoch fence+幂等重放、Complete/Empty 不过期）、storage 高 epoch marker 关闭低 epoch 事务 1 例、事务超时 E2E 1 例（挂起事务阻塞 read_committed → 超时后 LSO 推进、abort 记录不可见、老 producer 被 fence）；幂等序列重启恢复 node 级 1 例 + storage 重建 1 例（含更高 epoch 从 0、未见 producer 从 0）；retention.bytes storage 1 例 + tick 驱动 node 级 1 例（含 0 值 config 拒绝）；compaction storage 1 例（每 key 最新、LEO 不动、重开一致、稀疏 log_start）+ tick 驱动 node 级 1 例（含非法 policy 值拒绝、节流 no-op 不扰动）。2026-11-11（第三轮）：`cargo test --offline --workspace` 共 144 个测试通过，0 失败。第三轮四项：CreatePartitions/AlterConfigs 协议 round-trip 2 例、metadata 记录 apply 幂等/快照携带 2 例、create_partitions E2E 1 例（新分区真实可写可读、收缩被拒）、alter_configs E2E 1 例（min.isr=3 杀 follower 后 acks=all 被 NOT_ENOUGH_REPLICAS 拒——注意 ISR 收缩要求 LEO 越过死亡副本的冻结位点，测试用持续写推进）、storage offset_for_timestamp 1 例、ListOffsets 时间戳 E2E 1 例、静态成员单元 1 例（接管不膨胀/无缝无 rebalance/fencing）+ E2E 1 例（重启接管槽位、committed 延续、旧 incarnation 被 fence）。2026-11-10：`cargo test --offline --workspace` 共 134 个测试通过，0 失败；文档测试无失败；六个 Java 夹具此前已逐字节验证。上一轮的 74 例之后新增 retention 3 例、epoch fencing 3 例、单副本 acks=all 内联 1 例、`Mapped` 密封段重开回归 1 例、副本连接复用与池清理 3 例、副本进度与 ISR 收缩 4 例、事务索引快照 2 例、quorum 消费组 1 例、选举超时随机化 3 例、按滞后量收缩 1 例、老 leader 重启回归 fencing 1 例、低时延 Mapped 三副本故障切换 1 例、元数据 snapshot 3 例、协调器故障接管 3 例；第二轮六项：offsets 多分区 3 例（归属分散/创建轮转/按组落桶）、commit ack 等复制 1 例、gzip 6 例（模块 4 + batch 往返/拒绝 2 + broker 链路 1）、txn 重放 2 例（单元 + 杀 coordinator E2E）、Raft 压缩 2 例（Raft 消息级快照服务 + broker E2E 压缩持续工作）、metrics 端点 1 例。

第二轮覆盖说明（2026-11-10）：offsets 多分区的 failover E2E 复用既有 `coordinator_failover_preserves_committed_offsets`（改为杀组 coordinator 而非分区 0 leader）；Raft 压缩的 InstallSnapshot 跨进程 E2E 未覆盖（需要重启后保持端口的测试设施），消息级路径由 `compacted_leader_serves_a_snapshot_to_a_lagging_follower` 覆盖（选举 no-op 条目计入期望 index）；gzip 解压含真实系统 gzip 向量（fixed/dynamic Huffman）；事务 HA 的 EndTxn 响应不等决议日志复制（决议可重试幂等，窗口已记录）。

`acks=all` 校验测试覆盖：topic 配置 `min.insync.replicas=2` 而 ISR 只有 1 个副本时返回 `NOT_ENOUGH_REPLICAS` 且不写日志；`acks=1` 不受影响；本节点不在 ISR 时同样拒绝；非法配置值返回 `INVALID_CONFIG` 且不建 topic；未知 key 接受但丢弃；未配置时回退到 broker 默认值。端到端测试通过真实 broker 与客户端验证上述拒绝路径，并检查 LEO 未推进。

复制拉取改为持续排水、follower 缓冲写之后的行为变化（2026-11-09）：没有为"排水循环的时序"添加专门的自动化测试，只依赖既有端到端覆盖——RF=3 追平、杀掉 follower 后重启追平、杀掉 leader 后由 ISR 成员接管并保留已提交记录、三副本 outage 重试与磁盘恢复，这些测试同时验证了缓冲写在追平/leader 变更/关停时确实刷盘（重启后能读回数据）。未覆盖：进程被强杀（非优雅关停）时未刷盘后缀的丢失与重新拉取收敛、8MB 刷盘阈值的边界、排水循环在持续写入下的长时间稳定性。

`Mapped` 持久化模式测试覆盖（2026-11-10）：存储层三例——mmap 追加/读取/重启续写与 `sync_mapped` 推进 durable（且 mapped `flush` 不虚报持久）、撕裂尾（写坏部分批次字节后重启恢复到最后完整批边界、后续追加原位覆盖陈旧字节）、truncate 后继续追加不 SIGBUS（预分配文件不收缩）；broker 级端到端一例——mapped 模式 produce 3 条、读回、重启后再读再写、再次重启验证追加 offset 连续。未覆盖：mapped 模式的三副本集成测试（follower 复制路径在 mapped leader 下未跑故障切换）、掉电模拟（测试只能覆盖进程级重启，整机掉电语义靠 msync 间隔声明）、`msync_interval_ms` 边界。

低时延模式测试覆盖（2026-11-10）：data_plane 两例——内联 produce 十连写 offset 连续且可读回、`low_latency_acks_all_waits_for_followers`（复现并守住"gate 必须在等复制前释放，否则 follower 拉取死锁"的回归）；node 级一例——low_latency 端到端 produce/读回/重启恢复；端到端一例——`low_latency_mapped_leader_survives_replica_promotion`（三节点 Mapped 模式 acks=all 写入、杀 leader 后 ISR 副本提升、已提交记录保留并继续写下一 offset，证明低时延路径下故障切换与 durable 路径同等）。未覆盖：低时延三副本下的网络分区脑裂（与 durable 同，靠 Raft 安全性 + epoch fencing 保证）、`low_latency` 与事务 produce 的组合、掉电模拟（进程级重启测不了 msync 窗口内的丢数据，语义靠 msync 间隔声明）。

retention 测试覆盖（2026-11-10）：存储层两例——过期密封段被删除且 `log_start` 前进（`retention_deletes_expired_segments_and_advances_log_start`）、高水位之上的段永不删除且删除后仍按 LEO 读回未提交尾部（`retention_stops_at_the_high_watermark`）；broker 级一例——`retention.ms` 从 topic 配置到 tick 扫描再到段删除的端到端链路（`retention_sweep_deletes_expired_segments`，`segment_max_bytes=1` 强制每批滚段，等待过期后 `tick` 触发清理并断言 `log_start` 前进）。配置白名单同步收紧：`retention.ms` 小于 1000ms 返回 `INVALID_CONFIG`，未知 key 仍接受但丢弃。未覆盖：活动段（未密封）不删的时序、retention 与副本拉取/截断的交互、按字节大小的 retention。

epoch fencing 测试覆盖（2026-11-10）：元数据层丢弃过期 `UpdatePartition`（`stale_partition_updates_cannot_regress_leader_epoch`）；被下线的 leader 拒绝 produce 并回报过期元数据（`deposed_leader_rejects_produce_and_stale_metadata`）；非当前 epoch 的 ISR 上报被丢弃（`stale_isr_report_is_rejected`）；端到端一例——`deposed_leader_rejoins_as_follower_without_split_brain`（老 leader 被杀后副本提升、写入继续；老 leader 在原目录/原端口重启后作为 follower 重新拉取新 leader 完整日志，offset 连续不断裂、客户端经其 produce 自动路由到新 leader，证明回归不脑裂）。未覆盖：纯网络分区下的双 leader 脑裂（需要 TCP 层单向分区注入），但在 Raft 安全模型下分区少数派 leader 会自行 step down、且客户端每次 produce 都重新解析 leader，双向保证下不会产生 double-write，故不引入写入租约。

单副本 `acks=all` 内联测试覆盖（2026-11-10）：`low_latency_acks_all_single_replica_stays_inline` 十连写 offset 连续且可读回，守住"RF=1 的 acks=all 走内联"的路由分支。RF>1 的 acks=all 在副本持久连接落地后同样走内联，因果链与实测见[性能记录](performance.md)。

副本连接复用测试覆盖（2026-11-10）：`replica_fetch_reuses_one_connection_for_consecutive_drains`——mock leader 只 accept 一次并连续服务三次拉取，客户端若重连会停在 accept backlog 里等到 500ms 超时，因此该测试断言的是复用而不只是响应正确；`replica_connection_is_dropped_when_the_leader_moves`——缓存流的地址与新 leader 不一致时既不复用也不复活。未覆盖：连接半死（对端静默消失）时靠 fetch 超时丢弃的行为、池条目在 topic 删除后的清理、长时间高负载下 `TIME_WAIT` 的稳定性（只在基准里观察过：同场景从 +16K 降到 +约 350）。

`Mapped` 密封段重开回归（2026-11-10）：`mapped_reopen_with_sealed_segments_loads_indexes`——50 批写入触发多段后重开，断言 LEO 与数据可读。它复现并修复了一个真实 bug：索引 `load()` 原先要求"批次字节和 == 文件长度"，而 `Mapped` 段按容量预分配，字节和必然小于文件长度，重开时报 `Corrupt("incomplete sealed segment")`。截断检测已由索引 identity（文件长度 + mtime）覆盖，该比较被删除。教训：`Mapped` 模式下任何"文件长度等于已写字节数"的假设都不成立；恢复逻辑要按批次自身校验，而不是靠文件长度。

资源基线示例（2026-11-10）：`cargo run --offline --release -p xkafka-broker --example baseline -- [durable|mapped]` 输出吞吐、请求延迟分位、实时组与积压读取速率、CPU/RSS、物理同步次数和重启恢复时间，不参与 `cargo test`；数据与口径见[性能记录](performance.md)。

时延-吞吐同步测试（2026-11-10，`produce_latency` 的 `measure_under_load`）：固定速率探针 + 后台批量写手同窗口测量，用于发现"空载时延测不出的问题"。它挖出并修复：内联路径持 gate 等复制的死锁（回归测试钉死）、fetch 自旋误伤副本拉取、acks=all 内联路径负载崩溃（当时改走 worker，后被副本持久连接解决）。首版连接池因 drain 任务交互挂死回退——回退后 core 集成套件 11 例全过；教训：副本拉取改动必须跑全量 core 套件（单测试会漏掉并行 broker 间的状态交互），且负载型基准要盯 TIME_WAIT（`netstat -an -p tcp | grep -c TIME_WAIT`）。

按复制进度收缩 ISR 测试覆盖（2026-11-10）：存储层一例——`follower_progress_time_tracks_advancement_and_catch_up`（首次拉取建立基线；推进刷新、原地不动不刷新、追平刷新、空闲但追平持续刷新）；节点层两例——`lagging_isr_replica_is_reported_and_removed`（卡住的副本在 `replica_lag_timeout_ms` 之后被上报 `lagging` 并移出 ISR，落后但仍在推进的副本不上报，移出后不再重复上报，controller 拒绝把 ISR 清空）、`lagging_isr_replica_is_dropped_by_record_count_even_while_advancing`（`replica_lag_max_records` 配小值后，仍在推进但落后超阈值的副本也被上报 `lagging`，追平后翻转为 `caught_up` 并回加；默认 `u64::MAX` 下此路径不触发，由前一例的"落后但不停滞不踢"覆盖）；数据面一例——`acks_all_pending_write_is_released_by_isr_shrink`（等待复制的 `acks=all` 请求在 ISR 收缩并重算 HW 后返回成功，无需停滞副本再次拉取）；端到端一例——`stalled_follower_leaves_isr_without_losing_its_process`（三节点真实集群，`Broker::stop_replication` 测试钩子冻结一个 follower 的排水而进程与 Raft 心跳保持存活、心跳收缩路径用 `isr_timeout_ticks = u32::MAX` 关闭：冻结后持续 acks=1 写入使副本真正落后，观察到 ISR 从 3 变 2、`offline_replicas` 含该 broker、`acks=all` 恢复，随后 `resume_replication` 解冻、副本追平自动回加、`acks=all` 在完整 ISR 上继续工作）。判据用"进度"而非严格追平，避免把比写入慢但仍排水的副本误踢。两个实现事实在端到端中确认：排水任务是"启动后持续拉到追平才退出"，冻结只阻止新任务，所以注入必须在冻结后继续写入才构成落后；metadata 的 `offline_replicas` 覆盖所有不在 ISR 的副本，停滞与掉线不可区分（与 Kafka 相同）。滞后量（落后很多但一直有进展）不触发收缩——仅在 `replica_lag_max_records` 配为有限值时才触发，默认保持时间-only。

分歧后缀回加覆盖说明（2026-11-10）：未新增测试——机制已由既有路径完整覆盖。follower 每次 fetch 带 `offset = follower.leo`，若本地 leo 超过 leader leo（带分歧后缀），`suffix_at` 检测不到对应数据即停止并触发 `truncate_divergent` 截断到 HW，截断后重新对齐追平。`replica_hole_stops_and_divergence_truncates`（node 层）守护分歧→截断，回加路径（`caught_up` 上报）由 `lagging_isr_replica_is_reported_and_removed` 与 `lagging_isr_replica_is_dropped_by_record_count_even_while_advancing` 末尾的回加断言覆盖。结论：分歧副本不可能带着不一致前缀留在 ISR 里还被认为 caught_up，回加安全，无需在 IsrReport 上加 epoch 校验字段。

ISR 自动回加测试覆盖：上报编解码往返与截断拒收；leader 只在 ISR 之外的副本拉取到自身 LEO 时生成上报，同一分区限频 1 秒、controller 未处理前重试、回加后不再上报；controller 只接受当前 leader、当前 epoch 的上报，未知 topic 拒绝，不在 `replicas` 内的副本被忽略；端到端测试杀掉 follower 等待 ISR 收缩到 2 后重启该 broker，观察到它追平并被自动加回（ISR 恢复为 3、`offline_replicas` 清空），随后 `acks=all` 继续写下一 offset。未覆盖：分歧后缀回加（依赖截断协议，无独立注入测试）、回加与 leader 切换竞争。

ISR 动态收缩测试覆盖：Raft 心跳沉默超过阈值后该 voter 被判为失联、只剩一个 ISR 成员时不收缩、移除 leader 时提升第一个存活 ISR 成员并递增 epoch、每 tick 最多提交 16 条变更且稳定后不再重复提交；端到端测试在真实三节点集群杀掉一个 follower 后观察到 ISR 从 3 变 2、`offline_replicas` 出现该 broker、`acks=all` 从超时转为成功；杀掉分区 leader 后由 ISR 内成员接管，已提交记录保留并继续写下一个 offset。未覆盖：掉线 broker 自动加回 ISR、旧 leader 网络隔离时的 fencing（复制落后但心跳正常的收缩已由上一段端到端覆盖）。

quorum 消费组测试覆盖（2026-11-10）：`consumer_group_resolves_its_coordinator_in_a_quorum`——三节点集群、4 分区 RF=3、故意通过非 coordinator 的 broker 加入组：客户端必须自己解析 coordinator（此前直接发 join 会收到 NOT_COORDINATOR 且消费量为 0，128 分区基准暴露后由 `Client::group_call` 修复），断言全部 12 条记录被消费、成员持有真实 assignment、提交位点后不重复消费。未覆盖：多成员同时加入的分配正确性（由 `partition_scale` 基准的 8 成员覆盖，非测试断言）、coordinator 迁移中途的重平衡。

选举超时随机化测试覆盖（2026-11-10）：`election_jitter_redraws_on_every_reset`——同一 `(id, term)` 连续 32 次重采样必须产生 ≥4 个不同的超时点且始终落在 `[base, 2*base)` 区间（旧实现是 `(id, term)` 的确定性哈希，32 次只会得到同一个值，分票可以按同样形状无限重复）；`term_promotion_redraws_the_election_timeout`——term 提升时重采样、同 term 心跳重置保持已抽的点；`simultaneous_split_vote_converges_in_bounded_rounds`——两个投票者被强制到同一超时点（教科书式分票）后，带熵重采样必须在 80 tick 内打破对称选出唯一 leader。未覆盖：真实集群下"锁占用导致心跳延迟"的选举压力时序（由 `partition_scale` 基准在 `election_ticks=15` 下观察），以及抖动分布的统计均匀性（只断言多样性，不断言均匀）。

消费端并行 fetch 覆盖说明（2026-11-10）：`Consumer::poll` 的并行路径没有新增测试——正确性由既有 `consumer_group_resolves_its_coordinator_in_a_quorum`（4 分区并发拉取、offset 从 0 递增不重复）与 `partition_scale` 基准（128 分区 × 8 成员，消费计数对账 produce 总量）覆盖；"任一分区失败则整轮失败且 position 不推进"的失败语义没有专门的故障注入测试（需要让单分区 fetch 独立失败而组保持健康）。吞吐提升数据见[性能记录](performance.md)。

元数据 snapshot 测试覆盖（2026-11-10）：`metadata_snapshot_roundtrips_the_image`（`MetadataImage::encode` → 写 `metadata.snapshot` → 读回 `decode`，image 字节一致，含 broker/topic/partition/configs 各字段）；`corrupt_metadata_snapshot_is_ignored`（文件撕裂时 `load_metadata_snapshot` 返回 None，恢复回退全量重放 `raft.log`）；`reopen_uses_snapshot_to_skip_replay`（写 raft.log + hard state + snapshot(commit_index=2) 后重开，`snapshot_at==2` 且被折叠的 topic 从 snapshot 恢复而非重放）。未覆盖：自动写入触发（`SNAPSHOT_INTERVAL=1000`，需要 propose 1000 条 metadata 记录，现有测试日志规模都不触发——写入逻辑简单：commit_index 超阈值即写，由单测覆盖加载侧）、日志压缩与 InstallSnapshot（`raft.log` 仍全量保留，磁盘增长是独立待办）。

协调器故障接管测试覆盖（2026-11-10）：`coordinator_ownership_follows_the_offsets_partition_leader`（归属绑 `__consumer_offsets` leader，UpdatePartition 提升后归属跟随；无 offsets topic 时回退 self）；`offsets_replicas_span_the_quorum_but_cap_at_three`（RF=min(3, quorum)、提出者必在副本内、上限 3）；`coordinator_failover_preserves_committed_offsets`（端到端：3 节点组 commit → 杀 coordinator（= offsets leader = controller）→ ISR 收缩提升新 leader → `fetch_offset` 返回已提交值 → 组经 rejoin 继续消费新记录）。修复过程中暴露并覆盖的客户端恢复路径：`UNKNOWN_MEMBER_ID` 触发 rejoin（清 member_id）、bootstrap 连接死亡时 `Consumer` 端点轮换（metadata 见过的 broker 列表）、`Client::call` 写失败重连同地址一次。未覆盖：offset commit 响应不等复制的丢 commit 窗口（failover 发生在复制延迟窗口内会丢最后数条 commit，语义已记录在文档）、txn coordinator 故障接管的事务状态恢复（txn 快照只在本地，与组 offsets 不同源）。

事务决议测试覆盖：决议不落盘不应答成功、决议落盘后 marker 失败仍可重启续写、重复同一决议幂等、相反决议被拒绝、`Complete` 决议跨快照与重启保留、已完成事务在第二次重启后不重复写 marker 或 offsets。恢复任务的远端 marker 分支复用 `send_marker`，由跨 leader 事务 marker 集成测试覆盖网络路径，未做单独的故障注入。

Fetch 事件通知测试覆盖：多订阅者广播、无关分区隔离、读后等待之间保留通知、绝对截止时间、事务提交唤醒、领导权变化和节点故障退出。延迟对照运行 `python3 scripts/compare-fetch-latency.py --samples 300 --rounds 3`，方法与限制见[性能记录](performance.md)。

这证明 M0 最小互操作基线、M1 首批恢复修复和单节点事务决议恢复，不代表完整 Kafka 兼容、协调器故障接管、事务超时 abort、自动 leader 切换或性能优势。后续工作见[功能范围](xkafka-functional-scope.md)。
