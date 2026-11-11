# Durable data path

Continue the approved performance/reliability architecture in four dependent slices.

1. HW checkpoint: checksummed alternating fixed-size slots, monotonic generation, sync before publishing HW. One-time legacy migration. Missing HW never implies LEO committed. A torn slot falls back conservatively; both invalid fail closed. No per-update rename or unbounded journal.
2. Persistent segment indexes: derived metadata cache for immutable sealed segments, checksummed/versioned and bound to log length/mtime. Invalid/missing cache rebuilds from record CRC validation. Active segment always recovered from records with bounded batch reads. Selected Fetch records validate CRC. Cache failure cannot change durability/commit truth. Truncation invalidates caches. Producer/transaction state rebuilt from indexed batch metadata.
3. Idempotent Produce: partition-owned producer epoch/sequence and five recent batch results, recovered from logs. Same identity/content retry returns original offsets without append. Old epochs fenced, gaps rejected. Nontransactional idempotent requests use existing bounded partition workers; transaction coordination stays serialized.
4. RF=3 fixed ISR: acks=all waits for durable follower progress until request deadline, without holding partition/global locks. Timeout does not assert success. Validate follower identity/epoch/offset and reject stale replies. Keep committed HW monotonic. Bounded parallel follower RPCs separate from controller ticks. Test follower outage/restart and retained acknowledged data. Automatic partition leader election/dynamic ISR/coordinator failover remain separate protocols, not claimed by this slice.

Measure checkpoint and Fetch/write latency with identical durability; include regressions and limits. No Kafka superiority claim without a matched benchmark. Root has no Git; do not modify the reference Kafka checkout.
