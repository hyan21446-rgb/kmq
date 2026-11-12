# CODEBUDDY.md
This file provides guidance to CodeBuddy when working with code in this repository.

## What this is

xkafka — a Kafka-style distributed broker prototype in Rust (workspace of 7 crates): Kafka wire protocol subset, magic-v2 record batches, local segment logs, private metadata Raft, classic consumer groups, basic transactions, three-node replication with ISR. Not Kafka-complete; capability boundaries are tracked in `docs/xkafka-current-state.md` and `docs/xkafka-functional-scope.md`.

## Commands

All offline (`--offline`); deps are vendored in `Cargo.lock`, no network needed.

```bash
cargo build --offline --workspace                      # build everything
cargo test --offline --workspace                       # full suite (~106 tests, expect 0 failures)
cargo test --offline -p xkafka-broker --test core <name-substring>   # single integration test
cargo test --offline -p xkafka-broker --lib <name-substring>         # single unit test
cargo test --offline -p xkafka-storage --lib
cargo test --offline -p xkafka-protocol
cargo run --offline --release -p xkafka-broker --example tps_probe -- 1 quorum -1
cargo run --offline --release -p xkafka-broker --example partition_scale -- 128 8 -1
```

- `tps_probe <partitions> quorum <acks>`: single-partition throughput baseline (reference: ~85万 records/s durable RF=3 acks=all on dev hardware).
- `partition_scale <partitions> <consumers> <acks>`: wide-topic + consumer-group benchmark (see `docs/performance.md`). Run outputs are grep-able lines: `produce RF=…`, `rebalance members=…`, `consume members=…`.
- Java interop fixtures: `crates/xkafka-broker/tests/java/` (prepared via `scripts/prepare-interop.py`); they byte-verify against real Kafka clients.
- Doctests must stay passing (`cargo test --offline --doc`).

## Architecture

### Crate layering (strict, no upward deps)

```
xkafka-protocol   wire format: request/response codecs, record batch (magic v2), API key constants
xkafka-storage    local log engine: segments, fsync'd appends, HW tracking, txn index, retention
xkafka-raft       private metadata Raft (tick-driven, no tokio), term/commit/replicate
xkafka-metadata   metadata image + records (CreateTopic/UpdatePartition/...), applied to an in-memory image
xkafka-coordinator  group coordinator + txn coordinator state machines (pure, no tokio)
xkafka-client     Client (produce/fetch with leader routing) + Consumer (join/sync/heartbeat/commit via group_call)
xkafka-broker     ties everything: node loop, data plane, replication, tests & examples
```

`xkafka-protocol` / `xkafka-raft` / `xkafka-coordinator` / `xkafka-metadata` are tokio-free; async lives in client + broker.

### How a produce works

`DataPlane::produce` (data_plane.rs) → route lookup (`routes: RwLock<BTreeMap<Key, Route>>`, rebuilt on every committed metadata apply) → inline fast path or worker path → `Log::append` → if acks=all, `wait_for_replication` watches follower progress until HW covers the write, gated on the ISR snapshot at append time. ISR change ⇒ route replaced ⇒ pending waiters re-evaluated (`acks_all_pending_write_is_released_by_isr_shrink`).

### Metadata control plane

All metadata (topics, partitions, ISR, leaders) flows through the metadata Raft log: broker proposes a `MetadataRecord`, waits for commit, applies to `MetadataImage`, then `ensure_topic_dirs` rebuilds data-plane routes. Reads (metadata API) serve from the applied image. Never mutate the image directly outside the apply path.

### ISR maintenance (two shrink paths)

1. Heartbeat path: a voter silent for `isr_timeout_ticks` is dropped by the controller.
2. Progress path: partition leaders record per-replica "last advanced or reached LEO" (`Log::note_follower(replica, end, now_ms)` in xkafka-storage); beyond `replica_lag_timeout_ms` without progress, the leader reports `lagging` via private API 103 (`IsrReport`, interval-limited 1/s per partition); the controller applies shrink/rejoin in one `UpdatePartition`, never emptying the ISR. The criterion is *progress*, not strict catch-up (a replica slower than the writer stays in). Rejoin: leader reports `caught_up` when a non-ISR replica fetches to the leader's LEO.

Follower replication: `replication_loop` (broker/src/lib.rs) each tick builds a plan (`Node::replica_plan`), rotates the spawn window by `MAX_INFLIGHT_DRAINS` (fairness across partitions — a fixed window starves the tail of wide topics), and drains via pooled connections (`ReplicaConnections`, per `(topic, partition)`; dropped on leader change).

### Consumer groups

Client-side coordinator routing: every group call goes through `Client::group_call` — `find_coordinator` first, then forward (self-heals coordinator migration). Broker group handlers answer `NOT_COORDINATOR` when addressed directly; they never proxy. Consumer assignment is range-based; `Consumer::poll` fetches assigned partitions serially (known throughput limit).

### Key invariants worth knowing before editing

- Offsets are per-partition and dense; produce responses return base offsets.
- `offline_replicas` in metadata = every replica outside the ISR (stalled vs. dead is indistinguishable — same as Kafka).
- `Broker::stop_replication` / `resume_replication` are `#[doc(hidden)]` test hooks that freeze follower draining while keeping Raft heartbeats alive.
- Election timeouts are randomized on every reset (term bump, election, message from a leader): the mix includes a per-reset counter and wall-clock nanos, so a split vote cannot repeat the same near-simultaneous timeouts round after round. Still don't set `election_ticks = 1` in tests — the jitter window scales with the base.
- API 103 `IsrReport` gained a `lagging` list without a version field: mixed-version clusters drop such reports; upgrade all brokers together.

## Documentation map

- `docs/xkafka-current-state.md` — source of truth for what works / what's missing; **read before planning any work**, update after shipping.
- `docs/xkafka-architecture.md` — component deep-dives.
- `docs/performance.md` — benchmark methodology + measured baselines; new benchmarks go here with numbers and failure analysis.
- `docs/testing.md` — per-area test coverage and explicit gaps; update counts when adding tests.
- `docs/protocol-capabilities.md` — implemented Kafka API surface and deviations.
- `docs/partition-io.md` — the partition IO slots design.

## Conventions

- Tests are named as behavior sentences (`stalled_follower_leaves_isr_without_losing_its_process`); follow that style.
- Every bug fixed by a benchmark gets: a regression test at the layer where the logic lives + an integration test if it needs a real cluster, plus a `docs/performance.md` note on the mechanism.
- Comments explain *why* a criterion was chosen (e.g., progress vs. strict catch-up) — keep that when touching related code.
- Storage `Log` methods take `now_ms` from the caller (broker's `now_ms()`); monotonic milliseconds, no wall-clock reads inside storage.
- Run `cargo test --offline --workspace` after any cross-crate change; benchmark examples must stay warning-free (`cargo build --offline --release -p xkafka-broker --examples`).
