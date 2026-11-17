# kmq

kmq 是一个用 Rust 写的消息 broker。应用继续用 Kafka 客户端收发消息，不用换 SDK。

单节点对过官方 `kafka-clients` 3.9.1：建主题、生产、消费、提交位点，以及列出消费组、描述消费组、描述配置、删除主题。生产覆盖了 `acks=1` 的非幂等生产者，和 `acks=all` 的幂等生产者。消费用 classic 协议，分配策略里要有 range。压缩只有不压缩和 gzip。

副本、Java 事务客户端、Kafka 4.x、和 Kafka broker 混部、直接打开 Kafka 的数据目录，都不在这次验收里。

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
