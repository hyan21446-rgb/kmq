# Fetch Wakeup Implementation Plan

> Execute inline using superpowers:executing-plans, with one final independent review.

Goal: eliminate polling-induced Fetch delay and measure the result.

Architecture: SharedLog watch versions, subscribe-before-read, any-partition wait with an absolute deadline.

Tech Stack: Rust, Tokio sync/time, existing protocol.

Spec: ../specs/2026-11-08-fetch-wakeup-design.md

## Constraints and review focus

Preserve durable acknowledgements and read_committed. No wake on reads; all waiting consumers wake on changes; no lost wake between read and wait; unrelated partitions remain isolated; timeout does not restart after changes. No runtime requirement in storage. No new task per waiter. Root is not a Git repository: keep files and test logs, do not commit reference Kafka checkout.

## Tasks

- [x] Add SharedLog::subscribe -> watch::Receiver<()> and change publication; tests for actual append/HW/truncate/read, multiple subscribers and independent logs. Observe RED, implement, verify storage suite.
- [x] Add broker fetch_wait and multi-channel waiting, update write_fetch; test waiting on later partition, retained updates, multiple waiters and deadline. Observe RED using polling behavior, implement, run broker tests.
- [x] Add release-mode repeatable Fetch wake latency example, run polling/event measurements with identical durable writes, report limits and machine parameters.
- [x] Full workspace tests, fresh reviewer, fix material findings, update docs.

Pre-flight: broker subscribes through SharedLog before fetch; all Node mutations already use SharedLog::with_log or wrappers, verified during implementation.

Final review: two important findings (metadata/halt wakeup) reproduced in wakes_pending_fetch tests, RED then GREEN. RouteTable and StopSignal now publish retained notifications. Full suite: 47 passed.
Benchmark: three alternating 100-sample runs; median improves, tail not consistently improved. See ../../performance.md and ../../benchmarks/2026-11-08-fetch-comparison.json.
