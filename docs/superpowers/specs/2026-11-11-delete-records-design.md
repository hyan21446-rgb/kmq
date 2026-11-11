# DeleteRecords — design

Date: 2026-11-11. Status: approved (default path item 2 of 3).

## Problem

Disk governance has only the passive face (retention by time/bytes,
compaction). DeleteRecords (api 21, v0) adds the active face: a client
asks to drop the prefix of a partition up to a chosen offset.

## Semantics (Kafka-aligned)

- Request `start_offset` per partition; the response reports the
  `low_watermark` the log actually reached.
- `start_offset > high_watermark` → `OFFSET_OUT_OF_RANGE` (never delete
  what acks=all replicas may still be waiting on).
- `start_offset <= log_start` → success, no-op, current log start.
- Otherwise: drop whole sealed segments whose `next_offset <=
  start_offset` (never a partial segment, never the active segment);
  the new log start is the first retained segment's base offset, so an
  offset landing mid-segment stops at the segment boundary. This is the
  same safety shape as `enforce_retention`.

## Layering

- storage: `Log::delete_records_before(offset) -> Result<i64>` — the
  segment drop loop mirrors `enforce_retention_bytes`; on log start
  advance it does `txns.drop_below` + `rewrite_txn_snapshot` + `flush`
  so a restart keeps the new start.
- protocol: api 21 v0 codecs (not flexible), request
  `{topics: [{name, partitions: [{partition_index, start_offset}]}],
  timeout_ms}`, response `{throttle_ms, topics: [{name, partitions:
  [{partition_index, low_watermark, error_code}]}]}`.
- broker: `Node::delete_records` on the serial path — per partition:
  unknown topic → `UNKNOWN_TOPIC_OR_PARTITION`, offset past the HW →
  `OFFSET_OUT_OF_RANGE`, otherwise the storage call and the reached
  low watermark.
- client: `delete_records(topic, partition, offset) -> Result<i64>`.

## Tests

storage: prefix segments dropped, active retained, mid-segment offset
stops at the boundary, log reopens at the new start. broker: api-level
success with the reported low watermark, out-of-range rejection, fetch
afterwards starts at the new log start.
