# kmq

kmq 是一个用 Rust 写的消息 broker。应用继续用 Kafka 客户端收发消息，不用换 SDK。

单节点对过官方 `kafka-clients` 3.9.1：建主题、生产、消费、提交位点，以及列出消费组、描述消费组、描述配置、删除主题。生产覆盖了 `acks=1` 的非幂等生产者，和 `acks=all` 的幂等生产者。消费用 classic 协议，分配策略里要有 range。压缩只有不压缩和 gzip。

副本、Java 事务客户端、Kafka 4.x、和 Kafka broker 混部、直接打开 Kafka 的数据目录，都不在这次验收里。

## 架构

进程按这几个 crate 拼起来。`kmq-client` 只给测试和示例用，对外还是 Kafka 客户端。

```mermaid
flowchart TB
    App[Kafka 客户端 / kmq-admin / console] --> Broker[kmq-broker]
    Broker --> Protocol[kmq-protocol]
    Broker --> Storage[kmq-storage]
    Broker --> Meta[kmq-metadata]
    Broker --> Raft[kmq-raft]
    Broker --> Coord[kmq-coordinator]
    Tool[kmq-client] --> Protocol
```

`kmq-protocol` 编解码。`kmq-storage` 管分区段日志。`kmq-metadata` 和 `kmq-raft` 管集群元数据，Raft 是私有协议，不是 Kafka KRaft。`kmq-coordinator` 管经典消费组和事务状态机。后面的目标拆分写在 [docs/kmq-architecture.md](docs/kmq-architecture.md)，那是设计，不是这张图。

## 调用与持久化

```mermaid
flowchart TB
    Client[客户端] --> TCP[TCP]
    TCP --> Data[普通 Produce / Fetch]
    TCP --> Node[控制面 Node 锁]
    Tick[后台 tick] --> Node
    Data --> Seg[分区段文件 + hw]
    Node --> Meta[MetadataImage + 私有 Raft]
    Node --> Group[消费组 / 事务协调器]
    Node --> Logs[LogManager]
    Meta --> RaftFiles[raft.log / quorum.state]
    Group --> TxnFiles[txn.state / producer.id]
    Group --> Offsets[本机 __consumer_offsets]
    Logs --> Seg
    Node --> Replica[Raft RPC / follower Fetch / 远端 marker]
```

每条连接串行处理请求。普通的非事务、非幂等 Produce 和 Fetch 不进 Node 那把锁，按分区执行，磁盘走有界的阻塞 I/O 池，合并刷盘之后再响应。事务、幂等写入和协调器仍走这把锁。Fetch 一直等到分区有新数据、高水位变了、元数据或节点状态变了，或者请求到了截止时间。

`acks=all` 在追加前看 ISR。本节点不在 ISR，或者 ISR 人数小于 `min.insync.replicas`，返回 `NOT_ENOUGH_REPLICAS`，不写日志。检查通过之后，要等 ISR 都复制并推进高水位，超时返回 `REQUEST_TIMED_OUT`。

默认 `--persistence durable`，确认前把记录 fsync 到盘。`--persistence mapped` 写到预分配的 mmap 里，后台再 msync；进程崩溃还在，整机掉电会丢掉还没 msync 的那段。`--low-latency` 会切到 mapped。

细节和限制在 [docs/kmq-current-state.md](docs/kmq-current-state.md)。

## 跑起来

需要 Rust 1.89。

```bash
cargo build --release -p kmq-broker -p kmq-admin
./target/release/kmq-broker --id 1 --port 9092 --dir ./data --cluster-id dev
./target/release/kmq-admin --addr 127.0.0.1:9092 topic-create orders 1 1
```

`kmq-admin` 的其它命令是 `cluster`、`topics`、`offsets`、`groups`、`produce`、`tail`。Broker 的参数也可以写进环境变量 `KMQ_ARGS`，按空格拆开后加到命令行前面。

## 仓库里有什么

- `crates/`：协议、存储、元数据 Raft、消费组、broker、`kmq-admin`
- `console/`：管理台
- `deploy/`：systemd、Docker、Prometheus 样例
- `docs/`：现状、范围、架构、协议清单
- `kafka/`：对照用的 Kafka 源码，不是 kmq 的运行时

`dist/` 里留着一次旧的 xkafka 打包结果，目录和二进制还是旧名字。

代码已经做到哪一步，以 [docs/kmq-current-state.md](docs/kmq-current-state.md) 为准。文档索引在 [docs/README.md](docs/README.md)。
