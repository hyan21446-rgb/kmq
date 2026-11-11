# Durable Data Path Implementation Plan

Execute inline with executing-plans and test-driven-development; final independent review.

Spec: ../specs/2026-11-08-durable-data-path-design.md

Interfaces: storage Log owns checkpoint/index/producer state; SharedLog remains synchronization boundary; DataPlane waits on existing retained notifications; Node validates follower response against current metadata.

Review focus: crash between alternating checkpoint writes; corrupt/stale index; duplicate after restart; sequence/epoch changes inside grouped writes; fake/stale follower progress; cancelled requests; controller starvation during follower timeout.

- [ ] Checkpoint module and failure/recovery tests, storage integration, same-durability benchmark.
- [ ] Batch metadata and persistent sealed indexes; bounded recovery, cache fallback, CRC/corruption/truncation tests.
- [ ] Producer state recovery and idempotent worker path; retry, fencing, gaps, mixed groups, concurrency and Java interop tests.
- [ ] Deadline-based acks=all, follower validation and independent bounded replication loop; RF=3 outage/restart tests.
- [ ] Full suite, independent review/fix, measurements, documentation and remaining limitations.

Pre-flight: checkpoint truth is independent of disposable indexes; producer state is replayed before accepting requests; replica progress is reported only after data sync. No Git commits possible at workspace root.
