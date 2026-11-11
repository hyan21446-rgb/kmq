# 性能优化与测量

## 2026-11-11（第九轮后）：SASL/配额/TLS/滚动重启的被动开销验证

第九轮落地 SASL/PLAIN、DeleteRecords、DescribeCluster、commit 超时语义、客户端配额、TLS listener（serve 家族泛型化 + 出向 dial 统一）、滚动重启 E2E。被动开销面：SASL 首帧分类与 quota charge 在 serve 每帧路径上（quota=0/SASL 空表时短路）、TLS 泛型静态分发、副本 drain 连接池改 BoxStream（每次 fetch 一次虚调用）、dispatch 两个新分支、commit 预编码超时体。

夜间本机状态使绝对值与历史不可直接比（见下），故用**同机新旧对照**（worktree checkout c5a4ff8 编译同跑）隔离代码因素：

| 场景 | 历史（当时机器） | 本轮 OLD（同机） | 本轮 NEW（同机） | 判定 |
| --- | ---: | ---: | ---: | --- |
| tps_probe RF=3 acks=all 单分区 durable | 863,918/s | 802,814–806,744/s | 805,487–818,330/s | **零回归（NEW 略好）** |
| tps_probe RF=3 acks=1 单分区 durable | 853,554/s | — | 800,672–842,489/s | 噪声内 |
| tps_probe RF=3 acks=all 单分区 mapped | ~289 万稳定 | — | 2,951,605–3,289,275/s | +2~14% 持平偏好 |
| tps_probe RF=3 acks=1 单分区 mapped | 289 万 | — | 3,212,173–3,288,626/s | +11~14% 持平偏好 |
| partition_scale 128 分区 produce acks=all | 282,601/s | 224,887–226,248/s | 212,812–229,521/s | **零回归**（历史值差为本机状态） |
| partition_scale 组消费（8×128） | 4,194,193/s | — | 4,530,228/s（drain 0.94s） | +8% 持平偏好 |
| produce_latency RF=3 acks=all p50/p99 | — | — | 10.96ms / 12.16ms | 形态正常 |
| fetch_latency（RF=1 durable, 7B）p50 | — | — | 10.43ms | 形态正常 |

方法论备注：首轮发现 128 分区 produce 较历史低 ~20%，mapped 单分区反而更快——矛盾信号指向机器状态而非代码。worktree 同机对照证实（OLD=NEW）。**教训已记：夜间长会话后的绝对吞吐不可与历史直接比，回归判定必须同机对照。**


## 2026-11-11（第四轮后）：高优先级四项改动的回归验证

第四轮落地了事务超时 abort、幂等序列号重启恢复、`retention.bytes` 与 log compaction。这些改动各有被动开销面，基准 topic 不携带任何新配置，测的正是"新代码在不激活时是否拖累既有路径"：

- compaction 放宽了三处 offset 密度断言（段索引 load、恢复扫描、`Log::open` 跨段衔接）——读路径与开盘路径；
- `check_sequences` 增加了未知键时对 `Log::expected_sequence` 的回退——produce 热路径在内存表命中时零额外查询，但函数体加长了；
- tick 新增 `compact_topics` 扫描与 `enforce_retention` 的 bytes 分支——对未配置 topic 应为一次 map 查找的开销；
- 事务索引的 marker 匹配从精确 key remove 改为 range 收集；
- 事务超时检查进入 recovery tick。

同机同负载复跑（durable，100B value）：

| 场景 | 历史基线 | 本次 | 变化 |
| --- | ---: | ---: | ---: |
| tps_probe RF=3 acks=all 单分区（32×4000） | 85.3 万/s | **863,918/s** | +1.3%，噪声内 |
| tps_probe RF=3 acks=1 单分区 | 84.0 万/s | **853,554/s** | +1.6%，噪声内 |
| partition_scale 128 分区 produce（acks=all） | 24.3–26.2 万/s | **282,601/s** | +8–16%，偏好侧噪声 |
| partition_scale 组消费（8 成员 × 128 分区） | 437–445 万/s | **4,194,193/s**（drain 1.01s） | −4~6%，噪声内 |
| rebalance settle（8 成员逐个加入） | 每次扩容 <1ms | 0–86ms（首成员建组 949ms，含 join 窗口，形态同历史） | 持平 |

结论：**无回归**。新代码的被动开销可忽略——密度校验放宽只移除断言（不进读写热路径的字节处理），tick 扩展按 image 的 config 过滤短路，`check_sequences` 回退仅在内存表未命中（新 producer 或重启后首批）时发生。compaction/retention.bytes **激活时**的行为未在吞吐维度测量（compaction 的全量重扫 sealed 前缀对大日志是已知待优化项，见 current-state 文档）；事务超时 abort 的 tick 扫描量级为 O(open txns)，基准中为 0。

Mapped 模式补测（`XKAFKA_MAPPED=1 tps_probe`，历史锚点来自 2026-11-10 的批量对照）：

| 场景 | 历史基线 | 本次（多轮） | 判定 |
| --- | ---: | ---: | --- |
| Mapped RF=3 acks=1 单分区 | 289 万/s | **2,944,548/s** | +2%，持平 |
| Mapped RF=3 acks=all 单分区 | 307 万/s | 2,670k / 2,905k / 2,876k（首轮为冷启动离群，稳定值 ~289 万） | 见下方对照实验 |

**−6% 的归因（对照实验）**：把第四轮之前的代码（`8d2ef8b`，第三轮改动不进 produce 热路径）checkout 到独立 worktree，同机同日复跑同负载三轮：**286.2 万 / 294.7 万 / 301.6 万（均值 ~294 万）**。两组对比说明：历史 307 万是 11-10 的高侧单次样本，老代码今天也只有 286–302 万——**主体是测量环境漂移（约 −4~−7%）**；新老代码同日均值差 ~1.5–2%，落在两侧运行方差（±3%）的重叠区内，**无法可靠归因为代码开销**（若有，上界约 2%，量级与 tick 扫描扩展及 `check_sequences` 函数体加长吻合，均不进每字节路径）。

Mapped 补测动机：本轮放宽的 `Segment::recover` 密度断言同时覆盖 Mapped 预分配段的重开路径（全零头部仍提前终止扫描，稀疏 offset 通过）；另核实 compact 重建的 head 段 `map: None` 并非缺陷——sealed 段在 `seal_active` 时本就解除映射，active 段不参与 compaction，Mapped 的 memcpy 追加路径不受影响。

## 2026-11-10（晚）：端到端吞吐与资源基线（`baseline` 示例）

`cargo run --offline --release -p xkafka-broker --example baseline -- [durable|mapped]`。单 broker（三者进程内：broker + 客户端），100B/1KiB/10KiB × 1/16 分区，8 个生产者各发 500 条/批、acks=1、持续 2 秒；同时挂 2 个**提交消费组**（每组单成员，避免 rebalance 风暴）实时追赶；写停后每分区一个连接从 0 全量重读（积压）。每场景记录 produce 速率与请求延迟分位、实时组速率、积压速率、CPU/RSS 增量（`ps -o cputime=,rss=`，含客户端本进程）与物理同步次数（`global_sync_count()`，FULLFSYNC + msync）。两个模式跑同一矩阵，最后关停重开测恢复时间。

`Durable`（每条确认前 FULLFSYNC）：

| value | 分区 | produce | MB/s | p50 | p99 | p999 | 实时组 | 积压 | CPU | RSS | syncs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100B | 1 | 163,964/s | 16 | 24.0ms | 33.1ms | 54.8ms | 8.2 万/s | 134 万/s（128 MB/s） | +0.6s | +19MB | +249 |
| 100B | 16 | 133,974/s | 13 | 28.1ms | 59.0ms | 69.9ms | 2.3 万/s | 123 万/s（117 MB/s） | +0.6s | +25MB | +571 |
| 1KiB | 1 | 72,166/s | 70 | 55.9ms | 76.9ms | 78.0ms | 1.9 万/s | 48 万/s（467 MB/s） | +0.8s | +54MB | +257 |
| 1KiB | 16 | 108,871/s | 106 | 35.0ms | 61.0ms | 70.0ms | 3.7 千/s | 80 万/s（780 MB/s） | +1.3s | +6MB | +473 |
| 10KiB | 1 | 25,732/s | 251 | 152.0ms | 190.8ms | 197.6ms | 6.7 千/s | 9.1 万/s（892 MB/s） | +2.5s | +390MB | +227 |
| 10KiB | 16 | 68,806/s | 672 | 57.1ms | 95.4ms | 102.1ms | 973/s | 22 万/s（2150 MB/s） | +6.8s | +0MB | +299 |

`Mapped`（确认 = memcpy，后台每 20ms msync）：

| value | 分区 | produce | MB/s | p50 | p99 | p999 | 实时组 | 积压 | CPU | RSS | syncs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100B | 1 | 1,318,007/s | 126 | 2.86ms | 4.86ms | 5.29ms | 65.9 万/s | 508 万/s（485 MB/s） | +3.5s | +296MB | +182 |
| 100B | 16 | 1,375,230/s | 131 | 2.91ms | 4.42ms | 5.96ms | 2.0 万/s | 846 万/s（807 MB/s） | +3.3s | +327MB | +731 |
| 1KiB | 1 | 604,079/s | 590 | 6.43ms | 10.9ms | 30.7ms | 30.2 万/s | 119 万/s（1167 MB/s） | +5.2s | +199MB | +168 |
| 1KiB | 16 | 890,664/s | 870 | 3.73ms | 12.1ms | 18.9ms | 3.6 千/s | 253 万/s（2474 MB/s） | +7.5s | +1765MB | +596 |
| 10KiB | 1 | 70,387/s | 687 | 54.9ms | 79.8ms | 86.2ms | 2.4 万/s | 12 万/s（1139 MB/s） | +7.8s | +757MB | +151 |
| 10KiB | 16 | 110,475/s | 1079 | 36.5ms | 61.9ms | 68.3ms | 1.9 千/s | 22 万/s（2145 MB/s） | +13.4s | +2140MB | +406 |

恢复（同一数据目录关停后重开，计到首个 metadata 响应）：

| 模式 | 记录数 | value 容量 | 段文件占用 | 恢复耗时 |
| --- | ---: | ---: | ---: | ---: |
| Durable | 1,166,500 | 2341MB | 2352MB | 0.40s |
| Mapped | 8,759,500 | 7066MB | 55296MB | 0.97s |

Mapped 的段文件占用是**预分配容量总和**（mmap 按 capacity 分配，APFS 上为稀疏文件），不是写入量；实际数据 7066MB。恢复扫描只读有效前缀，因此 1 秒内完成，不随预分配量增长。

结论与边界：

- **Mapped 全面拉开一个量级上界**：同负载 produce 8–12 倍（100B 单分区 13.2 万 → 131.8 万/s），小请求 p50 24ms → 2.9ms；代价是 CPU 约 3–6 倍（memcpy 与更高并发度不再被 fsync 挡住）和 RSS 上升（预分配映射 + 页缓存）。这是"每批一次 FULLFSYNC"与"每 20ms 一次 msync"的语义差异，不是实现优化。
- **Durable 的 p50 由"每分区串行 fsync"决定，而不是总磁盘带宽**：10KiB 单分区 8 个写手排队，p50 152ms、吞吐 251MB/s；同样负载散到 16 分区后 p50 57ms、吞吐 672MB/s。syncs 计数（+227 vs +299）说明同步次数相近，变的是排队长度——多分区是 durable 模式的真实杠杆，也是"多分区小批量 tps_probe 结果反而更差"的反面证据（那里每批只有 10KB，fsync 次数随分区线性增长）。
- **实时组速率反映的是消费端形态，不是 broker 上限**：单成员串行拉 16 个分区，每轮每分区一次 1MB fetch，100B 时一次能取上万条（65.9 万/s），1KiB 以上就迅速掉到千级；积压阶段每分区独立连接后可到 119–846 万/s。消费组并行度（每分区一个消费者）是下一个待测维度。
- 未覆盖：128 分区、三节点副本（本表全是 RF=1）、压缩、真实 Kafka 同机对照、长稳定性（每场景仅 2 秒）、消费组 rebalance 过程中的吞吐。

## 2026-11-09（晚）：复制拉取事件化 + follower 缓冲写

上一节测出 acks=all 在三副本下只有 26 万 records/s、小请求 P50 约 40ms，瓶颈定位为 follower 固定 30ms tick 拉取、每次仅 1MB，且每次 apply 都 fsync。本轮改三处：

1. **持续排水拉取**：worker 每应用一批就立即续拉，不再等下一个 tick。续拉同时把新 offset 上报给 leader，所以 HW 推进不再受 tick 周期限制；追平后回落到每 tick 一次的节奏。
2. **follower 缓冲 append**：副本 append 只写页缓存（与 Kafka follower 相同），在追平、累计 8MB、leader 切换和关停时刷盘。leader 自身的 produce 确认仍然每条 fsync，所以 `acks=all` 的强度仍是"leader 已落盘 + follower 页缓存"，不低于 Kafka（后者两处都不 fsync）。
3. **单次拉取上限 1MB → 4MB**：减少往返次数。

同机同负载前后对照（32 连接 × 4000 条/批，100B value，单分区）：

| 场景 | 优化前 | 优化后 | 变化 |
| --- | ---: | ---: | ---: |
| RF=1 acks=1（基线） | 105 万/s | 100.6 万/s | 持平 |
| RF=3 acks=1 | 84.4 万/s | 82.3 万/s | 持平 |
| RF=3 acks=all | 26.1 万/s | **82.7 万/s** | 3.2× |

小请求延迟与吞吐（n=200 顺序请求，4 连接 × 200 顺序写）：

| 场景 | 优化前 P50 / P99 / 吞吐 | 优化后 P50 / P99 / 吞吐 |
| --- | --- | --- |
| RF=3 acks=1 | 15.9 / 25.9 ms，251/s | 8.1 / 9.9 ms，465/s |
| RF=3 acks=all | 40.0 / 57.0 ms，97/s | 10.2 / 13.0 ms，374/s |

结论：acks=all 与 acks=1 的差距基本消失（批量吞吐 82.7 万 vs 82.3 万，小请求 P50 10.2ms vs 8.1ms），剩下的 ~2ms 是 follower 应用与进度回传的一次往返。中间过程的失败记录：只做排水、未改缓冲写时，follower 持续满速 fsync 抢占磁盘，acks=1 反而从 84 万掉到 51 万；把 follower 改为页缓存写入后恢复。这说明该机器的 fsync 成本（APFS）是此前 acks=all 的主要约束。

### 双持久化模式（2026-11-10）：`Durable` / `Mapped`

`BrokerConfig` 新增 `persistence_mode` 与 `msync_interval_ms`（默认 `Durable`，行为不变）：

- **`Durable`**（现状）：每条确认前 FULLFSYNC 段文件与 HW checkpoint。同机实测小请求 P50 ~10ms、单 broker 批量 ~105 万 records/s。
- **`Mapped`**（新）：段文件按容量预分配并 mmap，确认 = memcpy 进映射区（无系统调用）；后台任务每 `msync_interval_ms`（默认 20ms）对脏区间 `msync`，HW checkpoint 也降为写而不刷。确认语义 = "已进内核页缓存（进程崩溃不丢）+ 副本已复制"；**整机掉电丢最后一次 msync 之后的窗口**。

同机同负载对照（100B value）：

| 场景 | Durable | Mapped | 变化 |
| --- | ---: | ---: | ---: |
| 小请求 RF=1 acks=1 P50（n=200 顺序） | 10.0ms | **2.5ms** | 4× |
| 小请求 RF=3 acks=all P50 | 10.0ms | **2.9ms** | 3.5× |
| 单 broker 批量吞吐（32×4000） | 105 万/s | **342 万/s** | 3.2× |
| RF=3 acks=1 批量 | 84 万/s | **289 万/s** | 3.4× |
| RF=3 acks=all 批量 | 83 万/s | **307 万/s** | 3.7× |
| 端到端消费延迟（produce→可读，p50） | 10.3ms | **2.8ms** | 3.7× |

`Mapped` 下 `acks=all` 与 `acks=1` 的差距消失（307 万 vs 289 万），持久强度 = "leader 页缓存 + follower 页缓存 + 跨机副本"，与 Kafka 相同；整集群同时掉电才丢已确认数据。剩余 ~2.5ms P50 的主体是 worker 固定 1ms 合并窗口与每请求任务跳数（见上一节分解），group commit 流水线是下一个优化项。

### 低时延模式（2026-11-10）：`low_latency`

`BrokerConfig.low_latency`（默认 false，开启即自动启用 `Mapped` 持久化）。produce 走**内联旁路**：连接任务直接 lock gate → append（mapped = memcpy）→ 回复，无 1ms 合并窗口、无 mpsc/spawn_blocking/oneshot 跳数；fetch 在自旋 200µs 后回落到 watch 停车（防空闲烧 CPU）。吞吐模式行为零变化——攒批路径原样保留，批量场景仍应使用默认模式。

同机对照（100B value，小请求 n=200）：

| 场景 | Durable P50 | Mapped P50 | low_latency P50 | P99 | max |
| --- | ---: | ---: | ---: | ---: | ---: |
| 单 broker RF=1 acks=1 | 10.8ms | 2.4ms | **75µs** | 105µs | 245µs |
| 三副本 RF=3 acks=1 | 8.1ms | 2.7ms | **99µs** | 221µs | 285µs |
| 三副本 RF=3 acks=all | 10.1ms | 2.9ms | **143µs** | 330µs | 419µs |
| 端到端消费（produce→可读）p50 | 10.3ms | 2.8ms | **300µs** | 452µs | 791µs |

acks=all 只比 acks=1 多 ~70–90µs（一轮复制往返），确认强度 = 双端页缓存 + 跨机副本。剩余成本：TCP 往返 ~80µs + 追加路径中未摊销的解码/分配部分（内联单请求无法摊销，是下一刀）。

实现要点与坑：**fetch 路径与 produce worker 共用每分区 gate**——内联路径必须在等待复制前释放 gate，否则 follower 拉取被卡死直到超时（有专门回归测试 `low_latency_acks_all_waits_for_followers`）。复制等待复用 `wait_for_replication`（watch 唤醒），acks=all 语义不变。内联快路径覆盖 acks=0/1 与 RF=1 的 acks=all（复制等待退化为即时返回，p50 与 acks=1 持平；回归测试 `low_latency_acks_all_single_replica_stays_inline`），**RF>1 的 acks=all 自副本持久连接落地后也走内联**（见下节）。另一个坑：fetch 自旋只对消费者生效（副本拉取自带连续排水，自旋只会锤 gate）。

### 128 分区 + 多成员消费组（2026-11-10）

基准命令：`cargo run --release -p xkafka-broker --example partition_scale -- 128 8 -1`（3 节点 quorum、durable RF=3 acks=all、128 分区、32 writers×4000-record batch×5s、8 成员消费组逐个加入后全量排水；计量前有每分区一条的 warm-up，隔离元数据传播与首次建 log 的开销）。

| 维度 | 结果 |
| --- | --- |
| produce（128 分区，acks=all durable） | **约 25 万 records/s**（两次运行 24.3 万 / 26.2 万） |
| 消费组 formation | 8 成员逐个加入（间隔 100ms），每次扩容全部成员 settle **<1ms** |
| 组消费（8 成员 × 128 分区） | **约 25-28 万 records/s**，无重叠消费、提交位点不重复消费 |
| 对照：单分区 acks=all durable | 85 万 records/s（tps_probe，同硬件同模式） |

**128 分区 produce 为什么是单分区的 1/3.4**——分解后瓶颈不在 fsync：

1. **写入侧 RTT**：32 个 writer 各顺序写自己名下的 4 个分区，每轮一个 produce RTT（约 4ms）。32 writers × ~250 轮/s × 4000 records ≈ 32 万，与实测吻合。单分区基准里 32 个 writer 写同一分区、batch 在队列里聚合，喂满了 fsync；128 分区分散后每轮只有 400KB 落在一个分区上。
2. **IO_SLOTS=16**：所有分区的 fsync 与复制 drain 共享 16 个 blocking 并发，128 分区的并行 fsync 被截断在 16。**“每分区串行 fsync”的结论本身成立**（每分区内部仍顺序），但“多分区并行 fsync 提升总吞吐”在本实现里被 slots 上限挡住——想让 128 分区超过单分区，需要同时加宽 writer 数与 IO_SLOTS，属于配置调优而非语义问题。
3. drain 任务上限 `MAX_INFLIGHT_DRAINS=64`/tick（见下文修复），配合每 tick 轮转窗口，128 分区的复制不再有尾部饥饿。

**消费吞吐的形态约束**：`Consumer::poll` 对 assignment 内的分区逐个串行 fetch（每分区一次 RTT）。8 成员 × 16 分区/成员的串行 RTT 是 27 万/s 的主因（2 分区单成员可达 268 万/s）。并行 fetch 是客户端 API 的后续工作，不是 broker 侧问题。

**基准过程发现并修复的三个真 bug**：

1. **选举风暴（活锁）**：初版把节点 0 的 `election_ticks` 设为 1（30ms 选举超时）。128 分区创建期间 node 锁被建 log 长期占用、心跳广播延迟，触发反复换 leader：term 冲到 15、未提交条目被新 leader 覆盖、一个 follower 的 commit 永久卡住。**根因有两层**。其一，选举超时的"随机抖动"原本是 `(id, term)` 的确定性哈希——同一 term 下每个节点的超时点是定死的，哈希值接近的节点可以在连续 term 上重复同样的分票形状；已修复为每次重置时混入运行时熵（递增计数 + 时钟纳秒）重采样，term 提升时也重采样（`election_jitter_redraws_on_every_reset`、`term_promotion_redraws_the_election_timeout`、`simultaneous_split_vote_converges_in_bounded_rounds` 三个 raft 测试守护）。其二，**超时必须大于锁占用窗口**——实测配置边界：`election_ticks=1` 无抖动空间（`limit` 退化为恒 1，所有节点每 tick 同时超时，任何算法都救不活）；`election_ticks=3`（90ms）小于建 128 个 log 的锁占用时长，leader 在 follower 挂上之前就被轮换，ISR 永远填不满；`election_ticks=15`（450ms）是最小的可用值。基准据此固定在 15 并留有边界注释。
2. **复制尾部饥饿**：`replica_plan` 按分区号排序、每 tick 最多 spawn 64 个 drain 任务。活跃的头部分区持续占满名额，128 分区的尾部 16 个几乎不被 spawn，复制停滞、`acks=all` 永久卡死（warm-up 10 次 × 10s 超时可复现）。修复：每 tick 轮转 spawn 窗口（`MAX_INFLIGHT_DRAINS` 常量化 + 旋转起点），任何分区最多隔 `ceil(分区数/64)` 个 tick 被排水。
3. **客户端组协议缺 coordinator 路由**：`join_group`/`heartbeat`/`sync_group`/`commit`/`fetch_offset` 直接发给当前连接的 broker；quorum 下该 broker 多半不是 coordinator，一律 `NOT_COORDINATOR`（错误 16），消费量为 0。单节点测试从未暴露（coordinator 就是连接节点）。修复：`Client::group_call` 每次先 `find_coordinator` 再转发（顺带自愈 coordinator 迁移），五个组方法全部切换；新增 quorum 消费组集成测试 `consumer_group_resolves_its_coordinator_in_a_quorum` 守护。

另有一个 API 扩展：`Client::produce_result_with_timeout`——宽 topic 的复制等待超过默认 5s（128 分区下 IO 排队），调用方需要显式预算。

### 消费端并行 fetch（2026-11-10）

`Consumer::poll` 原本对 assignment 串行逐分区 fetch，每分区一次 RTT（fetch 内部还要先问一次 metadata），8 成员 × 16 分区/成员把组消费压在 28 万 records/s。并行化后（一次 metadata 解析全部 leader + `tokio::task::JoinSet` 每分区独立连接并发 fetch + 并发解析 position 缓存 miss）：

| 指标 | 串行（改前） | 并行（改后） |
| --- | ---: | ---: |
| 组消费吞吐 | 28.4 万 records/s | **437-445 万 records/s（~15.5 倍）** |
| 8 成员 drain 400 万条 | 11.18s | 0.91s |
| rebalance settle | <1ms | <1ms（不变） |

语义决定：某分区 fetch 失败则整个 poll 报错、**所有 position 不推进**——半消费的一轮绝不可能被提交，避免并行化引入丢数据窗口；分区之间无顺序保证（与 Kafka 消费语义一致）。已知成本：每个分区每轮 poll 建一条短连接（`Client` 单连接单请求，无法多路复用），本地基准下建连开销远低于串行总时延；生产化需要 per-leader 连接池，列入待办。并行后组消费是 produce 侧的 ~17 倍——消费不再是端到端瓶颈，下一层瓶颈回到写入侧 RTT 形态。

### IO_SLOTS 扫档验证（2026-11-10）

数据面的并发 blocking 任务上限（fsync、读、复制 drain 共享一个信号量）从常量提为 `BrokerConfig::io_slots`（默认 16，`DEFAULT_IO_SLOTS`）。用 128 分区基准（durable RF=3 acks=all，32 writers×4000，`XKAFKA_IO_SLOTS` 注入）扫了三档：

| io_slots | produce 吞吐（128 分区） |
| ---: | ---: |
| 16（默认） | 24.5 万 records/s |
| 32 | 25.7 万 records/s |
| 64 | 23.7 万 records/s |

三档差异在运行间噪声（±5%）之内：**加宽 IO 并发不提升宽 topic 吞吐**，也无回落迹象带来的风险。这以实验证实了此前的分解结论——128 分区 produce 的瓶颈是写入侧形态（32 个 writer 顺序写各自分区、每轮一个 produce RTT，喂不满 fsync），不是 IO 并发上限；“多分区并行 fsync 提升总吞吐”在本实现的写入形态下不成立，默认 16 保留。要让宽 topic 吞吐上升，需要的是消费/写入客户端的批量与并行改造（见“消费端并行 fetch”待办），不是磁盘并发。未验证：slots 加宽对 `produce_latency` p99 的影响（队列更深可能变差）——默认不变故无回归风险，扫档仅在吞吐维度。

### 副本持久连接（2026-11-10）：解锁 RF>1 的 acks=all 内联

此前 `replica_fetch` 每次拉取新建 TCP 连接，持续排水下以每秒数千个的速度积累 TIME_WAIT，实测 3 秒打满 macOS 16K 临时端口段（`connect` 报 os error 49），复制与控制器选举一起瘫——这也是 acks=all 被迫留在 worker 路径（1ms 合并窗口顺带把排水限流在端口天花板之下）的唯一原因。

现在 `ReplicaConnections` 按 `(topic, partition)` 复用连接：replication loop 用 `inflight` 保证同一分区同时只有一个 drain 任务，因此缓存流天然被独占，无需额外锁；键里的 addr 与计划的 leader 地址不一致时（leader 迁移）直接丢弃旧流，不会对着错误节点复用。drain 任务结束把流放回池。连接上的错误（超时、坏响应、EOF）会丢弃该流，并在**复用的流**上失败时用一条新连接重试一次——leader 重启只损失一个往返，而不是卡 500ms。

效果（100B value，同机同负载）：

| 场景 | 改前（worker 路径） | 改后（内联 + 池化） |
| --- | ---: | ---: |
| RF=3 acks=all 空载 p50 / p99 / max | 2730 / 3300 / 8600 µs | **143 / 330 / 419 µs** |
| RF=3 acks=all 负载中探针 p50 / p99 | 2.73ms / 3.3ms | **0.29ms / 0.53ms** |
| RF=3 acks=all 负载吞吐 | —（走 worker，未测） | **69.5 万 records/s** |
| durable RF=3 acks=all 峰值（tps_probe 32×4000） | 82.7 万/s | **85.3 万/s** |
| 单次基准后 TIME_WAIT 增量 | +16K（打满） | +约 350（客户端连接，稳定） |

回归测试：`replica_fetch_reuses_one_connection_for_consecutive_drains`（mock leader 只 accept 一次并服务三次拉取，重连会超时失败）、`replica_connection_is_dropped_when_the_leader_moves`（addr 不匹配即丢弃，不复活旧流）。

遗留：连接上没有连接级心跳，靠 fetch 的 500ms 超时发现半死连接。池条目已由排水计划收敛（每 tick 用 `retain` 清掉不在计划里的键，topic 删除、leader 迁移、复制停止都会连带清理），不再需要手动清理钩子。


### 负载下时延（2026-11-10，`produce_latency` 同步测试）

> 注意：本表与峰值吞吐基准（tps_probe，32 写手 × 4000 条/批）不可直接对比——负载测试写手只有 4 个、每批 50 条（~5.5KB），小批量每批摊一次完整确认循环（合并窗口 + fsync + 复制往返），天然只有 ~2 万/s；它只负责"压住系统测探针时延"，不测吞吐天花板（durable RF=3 acks=all 峰值仍是 84 万/s 级）。

后台 4 个写手压批量吞吐（50 条/批），探针客户端以固定 5ms 间隔发单条请求测 RTT（固定速率采样避免 coordinated omission），同一窗口同时输出 TPS 与时延分位：

| 场景 | 负载 TPS | 探针 p50 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| low-latency 单副本 acks=1 | **168 万/s** | **0.14ms** | 0.99ms | 3.7ms |
| low-latency 单副本 acks=all（RF=1 走内联） | 159 万/s | 0.15ms | 1.3ms | 4.6ms |
| low-latency 三副本 acks=1 | **112 万/s** | **0.19ms** | 2.2ms | 5.9ms |
| low-latency 三副本 acks=all（内联 + 持久连接） | **69.5 万/s** | **0.29ms** | 0.53ms | 23.2ms |
| durable 单副本 acks=1 | 1.9 万/s | 14.8ms | 16.6ms | 17.1ms |
| durable 三副本 acks=1 | 2.4 万/s | 10.4ms | 16.5ms | 28.2ms |
| durable 三副本 acks=all | 1.3 万/s | 11.0ms | 29.4ms | 50.8ms |

结论：低时延模式在**满负载下**探针 p50 仍保持 0.12–0.29ms（空载 0.05–0.14ms），而 durable 模式负载下时延比空载（10ms）恶化 1.5–5 倍（fsync 队列排队）。acks=all 的三副本 p50 已从 worker 路径的 2.73ms 降到 0.29ms，代价是吞吐约为 acks=1 的一半（69.5 万 vs 130 万 records/s，每批都要等一轮复制往返）。这是"时延-吞吐联合测试"第一次同窗口出数，也是发现上述几个坑的测试。

**RF>1 acks=all 曾被内联排除的原因（已解决）**：第一次尝试内联时，满负载下 HW 高速前进 → follower 连续排水 → 每次排水新建连接 → **数秒内 16K TIME_WAIT 打满临时端口** → 复制与控制器选举全瘫（os error 49），于是回退到 worker（其 1ms 合并窗口顺带把排水压在端口天花板之下）。副本持久连接落地后该约束消失：同一场景 p50 从 2.73ms 降到 0.29ms、吞吐 69.5 万/s，TIME_WAIT 不再增长。

实现要点与坑：mmap 段按容量预分配（稀疏文件），恢复扫描把全零头部/撕裂尾部/无效批次都视为"写到此为止"并逻辑截断（未密封段），陈旧字节被后续追加原位覆盖、其 offset 不再通过校验；`truncate_to` 在 mapped 段上不收缩文件（避免 SIGBUS）；滚动条件改为"装不下即提前滚动"；副本可见末端在 mapped 模式跟随 LEO 而不是滞后的 msync 标记（`visible_end`）。全程只有一处 `#[allow(unsafe_code)]`（memmap2 无安全可写映射构造器）。

### 小请求延迟分解（2026-11-10，`latency_breakdown` 示例）

对"小请求 P50 8–10ms"做了逐段测量，修正此前的粗粒度归因：

| 环节 | P50 | 说明 |
| --- | ---: | --- |
| metadata 往返（同一 broker，不走 produce 路径） | 0.04ms | 网络、分发、响应路径本身极快 |
| produce acks=1 端到端（1 条 100B） | 10.0ms | 几乎不随批量增长（4000 条仅 15ms），存在固定成本 |
| └ worker 合并窗口 | 1ms | 每请求固定 `sleep(1ms)` 攒批 |
| └ `append_idempotent_buffered`（解码+序列号校验） | ~1.3ms | 与批量的线性项很小 |
| └ `flush()`（`sync_data`） | ~2.5–4ms | **主要固定成本** |
| └ refresh_hw + 响应回传 | ~0.2ms + 调度 | |

关键澄清：macOS 上 Rust 的 `File::sync_data` 走 `fcntl(F_FULLFSYNC)`，会真正强制磁盘刷写（约 2.5–4ms/次）；而 Python 的 `os.fsync` 走弱语义的 `fsync(2)`（实测 ~0.01ms，基本不落盘）。此前用 Python 微基准测 fsync 得出"fsync 便宜"是测量方法错误——leader 每条确认前的真实落盘成本就是 2–4ms，这是小请求 P50 的主体，也是与 Kafka（默认完全不 fsync，P50 1–3ms）延迟差距的根本来源。它是持久化语义的刻意选择，不是实现缺陷；若要降低，可行方向是自适应合并窗口（把一次 FULLFSYNC 摊到多条确认上，例如窗口从固定 1ms 改为"首个请求到达后等满 min(1ms, 距上次 flush)"并在超量时提前触发）或提供 Kafka 式页缓存模式开关（牺牲单机持久性）。

限制：仍只测 produce 单向；未测副本故障切换过程中的吞吐；`min.insync.replicas` 默认 1；follower 页缓存窗口意味着"全部副本同时掉电"可能丢失已确认数据（与 Kafka 相同的暴露窗口，但 leader 已 fsync，窗口更小）；无 Kafka 实测对照。

## 2026-11-09：min.insync.replicas 与动态 ISR 后的性能快照

B 方向三层（minISR 校验、心跳收缩/leader 提升、追平回加）落地后的本轮测量。既有 `fetch_latency` 基准复跑确认无回归，并新增 `produce_latency` 示例（`cargo run --offline --release -p xkafka-broker --example produce_latency`）覆盖复制场景：单 broker RF=1 acks=1、三节点 RF=3 acks=1、三节点 RF=3 acks=all（默认 minISR=1），100B value，先 20 条预热再顺序测 200 条延迟，随后 4 连接各顺序写 200 条测吞吐。

Fetch 延迟（Produce 发起到等待中的 Fetch 返回，3 轮 × 100 样本，7B value），单位 ms：

| 轮次 | P50 | P99 |
| --- | ---: | ---: |
| 1 | 10.329 | 11.223 |
| 2 | 10.301 | 11.438 |
| 3 | 10.431 | 11.511 |

与 2026-11-08 基线（P50 11.6–11.8）同条件对照略好或持平，元数据与 ISR 路径的新增检查没有进入 Fetch 等待链路。

Produce 延迟与吞吐（两轮，n=200 顺序请求，吞吐为 4 连接 × 200 顺序写）：

| 场景 | P50 | P99 | 吞吐 |
| --- | ---: | ---: | ---: |
| 单 broker RF=1 acks=1 | 10.0–10.1 ms | 11.1–14.9 ms | 383–390/s |
| 三节点 RF=3 acks=1 | 9.1–10.8 ms | 20.1–30.2 ms | 327–360/s |
| 三节点 RF=3 acks=all | 39.0–40.0 ms | 53.0–57.0 ms | 97–101/s |

acks=1 的复制是异步的，RF=3 相对 RF=1 没有稳定的中位数差异，P99 变宽来自 follower 拉取与 ISR 后台记录的竞争。acks=all 的 ~40ms P50 由 follower 的复制节奏决定：follower 每 tick（测试配置 30ms）拉取一次，HW 推进平均等约 1.5 个 tick，而不是刷盘开销；把该场景的 tick_ms 调小可直接降低该延迟，属配置而非实现瓶颈。

限制：样本少、机器未隔离、`min.insync.replicas` 默认为 1（acks=all 在 ISR 收缩后按剩余 ISR 提交）、无 Kafka 对照，不构成吞吐结论。

### 百万 TPS 探针（2026-11-09）

`cargo run --offline --release -p xkafka-broker --example tps_probe -- <partitions>`：N 个连接各循环发送固定大小批次（每请求一个 RecordBatch），持续 5 秒，统计 records/s。单 broker、acks=1、刷盘语义不变，100B value。

| 写连接 × 批大小 | 分区 | records/s |
| --- | --- | ---: |
| 8 × 100（约 10KB/请求） | 1 | 71,600 |
| 16 × 1000（约 100KB/请求） | 1 | 838,900 |
| 32 × 1000 | 1 | 782,728 |
| 32 × 2000 | 1 | 850,646 |
| 32 × 4000（约 400KB/请求） | 1 | **1,050,466** |
| 16 × 1000 | 8 | 351,263 |
| 8 × 100 | 16 | 23,171 |

结论与边界：单 broker 单分区在 100B 消息、400KB 批量下实测约 105 万 records/s（约 105MB/s），批量是最主要的杠杆——刷盘与协议开销摊到每批后，瓶颈转向客户端顺序请求的带宽。但“百万 TPS 消息交换”作为系统能力还不成立：只测了 produce 单向，没有消费者；1M 需要约 32 条并发连接各保持 33k/s；多分区扩展是负向的（16 分区小批量只有 2.3 万/s，8 分区 35 万/s），每分区独立刷盘、HW checkpoint 与合并窗口是明确的瓶颈；副本（acks=all）、Raft 元数据全文件重写、长稳定性均未在该负载下验证。

### 三副本吞吐（2026-11-09）

`tps_probe <partitions> quorum <acks>`：三节点 RF=3、单分区、默认 minISR=1，写连接全部打到分区 leader，其余同上（32 连接 × 4000 条/批，100B value）。

| 场景 | records/s | 相对单 broker |
| --- | ---: | ---: |
| RF=1 acks=1（基线） | 1,050,466 | 100% |
| RF=3 acks=1（异步复制） | 839,712–843,140 | ~80% |
| RF=3 acks=all（等 ISR 全部推进） | 260,797 | ~25% |

acks=1 的约 20% 开销来自 follower 拉取读、本地 append 与刷盘对磁盘和 CPU 的竞争，复制本身不阻塞写入。acks=all 掉到约 26 万 records/s，上限由 follower 的复制节奏决定：`replica_fetch` 每 tick（30ms）拉一次、每次分区上限 1MB，折算单 follower 拉取约 33MB/s，再加上 follower 侧刷盘和 HW 回传，成为整条链路的瓶颈；这也解释了小请求场景 acks=all P50≈40ms（平均等约 1.5 个 tick）。

提高 acks=all 吞吐的明确杠杆（均未实施）：follower 在收到 leader 的 LEO 变化通知后立即拉取（复用 Fetch watch 机制）替代固定 tick；replica fetch 拉满直到无新数据再等待；以及分区级组提交（同时是多分区扩展的瓶颈）。该轮未测副本故障切换下的吞吐，未测 minISR=2。

## 2026-11-08：Fetch 事件通知

普通数据路径已经分区并行，本轮移除空 Fetch 的固定 20ms 轮询。SharedLog 在 LEO、HW 或日志起点变化后发布 watch 通知；读取不发通知。消费者先订阅再读取，保留读与等待之间的更新，多消费者均可收到通知。事务 marker 和复制高水位路径共用通知机制。

元数据路由变化、节点故障和停止也会通知等待者。等待采用单一绝对截止时间，变化不会重置 max_wait_ms；截止时间限制等待，不保证磁盘排队或网络写响应能在截止前完成。每次等待不额外创建任务。

47 个测试通过。独立复核发现的领导权变化及故障停服未唤醒问题，均先用长等待请求复现，再修复通过。原有刷盘确认策略未放宽。

## 可重复对照

```sh
python3 scripts/compare-fetch-latency.py --samples 100 --rounds 3
```

脚本复制 crates 到临时目录，仅把 write_fetch 恢复为旧的 20ms 轮询循环；分别离线编译 release，并交替运行旧轮询与新通知版本。不修改工作区源码，不启动外部 Kafka。临时副本共用当前存储和刷盘实现，因此比较的是等待策略的差异。

单独运行当前版本：

```sh
cargo run --offline --release -p xkafka-broker --example fetch_latency -- 300
```

环境：Apple M5，macOS 26.6.2 arm64，Rust 1.99.1。单 broker、单分区、单副本、acks=1、成功确认前刷盘，7 字节 value。每轮预热 20 条、测量 100 条。先发送 Fetch，再等 5ms 发起 Produce，记录从发起 Produce 到收到 Fetch 响应的时间；它包含网络、排队、写入和同步等开销，不能单独归因于磁盘。

实际交替三轮结果，单位 ms：

| 轮次 | 旧轮询 P50 | 新通知 P50 | 旧轮询 P99 | 新通知 P99 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 14.419 | 11.620 | 17.534 | 13.469 |
| 2 | 14.377 | 11.818 | 17.486 | 14.360 |
| 3 | 14.725 | 11.647 | 17.708 | 18.645 |

该负载 P50 降低约 18%–21%；P99 有一轮变差，不能宣称稳定改善尾延迟。原始输出保存在 docs/benchmarks/2026-11-08-fetch-comparison.json。

限制：5ms 仅提高 Fetch 已进入等待的概率，不是等待状态的严格同步；固定间隔也不代表随机到达负载。样本少、机器未隔离。另一次与全量测试同时进行的 300 样本运行 P99 达到 23.116ms，不用作同条件对照。当前没有吞吐、CPU、RSS、积压追赶或真实 Kafka 的对照数据。

## 下一阶段的顺序与验收

进度（2026-11-10）：第 1 项已用 `baseline` 示例覆盖 100B/1KiB/10KiB × 1/16 分区、实时与积压读取、CPU/RSS/syncs/恢复时间，双持久化模式各一组；仍缺 128 分区、多成员消费组并行度、Kafka 同机对照与三节点形态。第 3 项已完成稀疏索引与 retention 的删除链路，事务索引仍是全量快照、无增量快照；第 5 项已完成 epoch fencing 与 ISR 上报校验，未做网络分区下的真实脑裂注入。

1. 先补端到端吞吐与资源基线：消息 100B/1KiB/10KiB，1/16/128 分区，多生产者、多个消费组、实时与积压读取；记录吞吐、P50/P99/P999、CPU、RSS、磁盘同步次数和恢复时间。对比 Kafka 时固定硬件、副本数、压缩和持久化语义。
2. 分解写入关键路径：单独量化合并窗口、数据同步与 HW checkpoint 成本，再决定自适应合并和 checkpoint 改造。任何减少同步的方案都必须先验证恢复边界。
3. 完善持久化稀疏索引、事务索引快照和 retention，验证数据量增长时的启动时间、读取延迟与内存上界。
4. 迁移幂等生产者状态到分区执行器，同时实现重复请求返回原 offset、重启恢复 sequence；可靠性测试通过后才比较默认 Kafka 客户端负载。
5. 闭环 `min.insync.replicas` 校验与心跳驱动 ISR 收缩/leader 提升/追平回加之后的 epoch fencing 和事务恢复，再进行三节点故障与性能对照。

目标是找到可验证的优势负载；本轮不构成“已超过 Kafka”或“可生产替换”的结论。
