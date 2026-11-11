# Fetch event wakeup

Continue the approved partition I/O architecture. Replace the 20ms Fetch polling interval with per-partition change subscriptions; preserve durability, HW and transaction isolation.

SharedLog owns a Tokio watch channel (sync feature only, no runtime requirement). A mutation of (LEO, HW, log start) publishes after releasing the log lock, including partial mutations on failure. Reads do not publish. Subscriptions precede the initial read, so writes between read and wait are retained. Multiple consumers receive the same change; unrelated partitions do not wake them.

Broker waits for any requested partition, route replacement, node halt/stop, or the absolute max_wait_ms deadline, then reads again. No per-wait spawned task. Errors remain immediate. Deadline caps waiting, not disk scheduling or response I/O. Ordinary, transactional and replica paths share SharedLog, therefore share notification semantics.

Validation: storage change/read/isolation/broadcast tests; broker pending-fetch wakeup and deterministic deadline tests; repeatable release-mode local Fetch latency example with an isolated polling-source comparison; full workspace suite and independent review. This is not a Kafka benchmark or a claim of end-to-end superiority.
