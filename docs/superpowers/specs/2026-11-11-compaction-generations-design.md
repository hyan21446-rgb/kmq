# Compaction generations + tombstone expiry — design

Date: 2026-11-11. Status: approved (generational plan + dirty-ratio full sweep).

## Problem

Round-4 compaction rewrites the entire sealed prefix every pass
(throttled to 10s): decode cost grows linearly with total log size, and
tombstones (keyed, null value) never expire physically.

## Design

Storage (`Log`):

- New in-memory `clean_offset: i64` (-1 = never compacted; **not
  persisted** — after a restart the first pass is simply full, which is
  correct and the same order as the recovery scan).
- `compact_at(now_ms, delete_retention_ms)`; the bare `compact()` test
  entry maps to `(u64::MAX, 0)` so every tombstone is expired and every
  pass is full — existing tests keep their semantics.
- Participation scope: sealed segments with `base_offset >=
  clean_offset` (the dirty suffix). Clean-prefix segments are not read
  at all in a steady pass.
- Full-sweep upgrades (scope reset to segment 0):
  1. an expired tombstone is found in the dirty suffix — deleting a
     tombstone while older values survive in clean segments would
     resurrect them, so the same pass must also clear those;
  2. clean bytes > 4 x dirty bytes (space-amplification bound, the
     `min.cleanable.dirty.ratio` equivalent).
- Tombstone expiry: keyed record with null value whose batch
  `max_timestamp < now_ms - delete_retention_ms` does not survive (and
  being the latest for its key, older values in the participating
  scope are already superseded). Stale tombstones (not the latest) are
  dropped by the normal latest-wins rule.
- No-op passes still advance `clean_offset`.
- The rewritten segment lands on the first **participating** segment's
  file name (sibling + atomic rename, unchanged crash story); derived
  state rebuild already scans all segments and stays as is.

Broker:

- `delete.retention.ms` joins the CreateTopics/AlterConfigs whitelist,
  integer >= 1000, default 86400000 (24h).
- `compact_topics` reads the config and passes it through with the
  tick's `now_ms`.

## Performance claim

Steady-state amortized cost is O(bytes written per interval)
independent of log size — same as the Kafka retained-key checkpoint
design, without its persistent checkpoint complexity or resident
key-map memory. Full sweeps are bounded to tombstone-expiry events and
the 4x space-amplification threshold.

## Tests

storage: `compaction_only_rescans_the_dirty_segments` (clean segment's
file untouched, a=v0 stays visible in a generational pass);
`expired_tombstones_are_physically_dropped`;
`fresh_tombstones_survive_compaction`;
`tombstone_expiry_upgrades_to_a_full_sweep` (no resurrection);
`the_dirty_ratio_upgrades_to_a_full_sweep`. broker:
`delete_retention_ms_reaches_the_log_via_the_tick` (config whitelist +
fake-clock tick + physical drop).
