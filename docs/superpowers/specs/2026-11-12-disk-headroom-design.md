# Disk headroom gate — design

Date: 2026-11-12. Status: implementing.

## Problem

A full disk currently surfaces as `StorageError::Io` propagating out of
`Log::append` — an undefined produce outcome (transport-level failure)
and, worse, a possible half-written segment. Production clusters fill
disks (misconfigured retention, traffic spikes); the broker must refuse
writes cleanly and recover on its own.

## Shape

- `BrokerConfig.disk_reserve_bytes: u64` (default 1 GiB) — the headroom
  the broker refuses to write below. CLI `--disk-reserve-bytes N`.
- `DiskGate { root, reserve, probe, ok, checked_ms }` on the DataPlane:
  - `headroom_ok()` gates the top of `DataPlane::produce`; a refused
    request answers every partition with `KAFKA_STORAGE_ERROR` (56) and
    nothing appends.
  - Real probes call `statvfs(root)` at most once per 500 ms (the
    produce path runs at ~800k ops/s; one syscall per request is not
    payable). The verdict is cached in an `AtomicBool`.
  - `probe: AtomicU64` doubles as the test hook: `u64::MAX` (default)
    means "probe the filesystem"; any other value is a forced available
    byte count that bypasses the cache and takes effect on the very
    next call. `#[doc(hidden)]` on the setters.
  - A failing statvfs reads as "headroom ok" — a broken probe must not
    take the broker down; the reserve is protection, not a kill switch.
- Fetch, commits, and metadata are untouched: they need no space. The
  gate is produce-only.
- Recovery is automatic: free space (retention or operator), the next
  probe window flips the verdict back.

## Why not per-partition or per-topic quotas

Disk pressure is a broker-level condition. Kafka's answer at this layer
is also broker-level (log retention + replication size caps live
elsewhere). Scope discipline: this is the availability guard, not the
capacity planner.

## Tests

- data_plane unit: probe=0 → every partition answers 56, LEO unmoved;
  probe restored → produce succeeds on the next call; probe=u64::MAX
  (real statvfs on the fixture's temp dir) → succeeds.
- No E2E: the hook bypasses everything a real cluster would add; the
  unit test is the whole behavior.
