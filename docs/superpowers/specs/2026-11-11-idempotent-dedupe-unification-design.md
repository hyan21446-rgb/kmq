# Idempotent produce dedupe unification — design

Date: 2026-11-11. Status: approved (plan A).

## Problem

Produce dedupe lives in two places with divergent behavior:

- Data plane (non-transactional batches, including plain idempotent
  PID/seq batches) calls `Log::append_idempotent_buffered`, whose
  `Producers::plan` recognizes duplicate batches (same seq + CRC) and
  returns the original offset.
- The Node serial path (transactional batches and control markers)
  uses a bare `Log::append` guarded by `Node.sequences` +
  `check_sequences`/`commit_sequences`. A retried transactional batch
  (response lost in flight) is rejected with `INVALID_REQUEST`, so a
  transaction can never continue after a lost ack. The in-memory mirror
  is also the reason restart recovery needed a fallback (round 4).

## Change

1. `Producers::plan`: control batches (`meta.control.is_some()`) pass
   through without sequence bookkeeping, same as `producer_id < 0`.
   Rationale: markers carry `base_sequence = 0` and would collide with
   the transactional data-batch sequence space; Kafka semantics keep
   control batches outside the producer sequence space. Without this,
   every commit/abort marker would be rejected once the append goes
   through `plan`.
2. `Node::produce_partition`: replace `log.append(raw, epoch)` with
   `log.append_idempotent_buffered(raw, epoch)`; map
   `StorageError::Producer(code)` to that error code (fencing,
   out-of-order) instead of a blanket `INVALID_REQUEST`.
3. Delete `Node.sequences`, `check_sequences`, `commit_sequences`
   (~60 lines). Storage `Producers` (rebuilt from the segment index on
   open) becomes the single source of truth; the round-4
   `expected_sequence` fallback becomes unreachable from the broker and
   its test moves to asserting the storage path directly.

## Semantics after

- Retried transactional batch (same seq, same CRC) → `NONE` with the
  original base offset, LEO unchanged, transaction continues.
- Retried batch with same seq but different CRC →
  `OUT_OF_ORDER_SEQUENCE_NUMBER` (bumped `recent` window check).
- Older epoch → `INVALID_PRODUCER_EPOCH`; newer epoch at seq 0 → new
  generation; out-of-order → `OUT_OF_ORDER_SEQUENCE_NUMBER`. Same as
  the data plane, now on both paths.
- Control markers: still guarded by `control_already_applied` for
  recovery replays; pass through `plan` untouched.

## Tests

- storage: `plan_lets_control_batches_through` — data seq 0, marker,
  data seq 1 all appended; marker does not consume sequence space.
- broker (node-level): `transactional_produce_retry_returns_the_original_offset`
  — txn batch, identical resend → same offset, `NONE`, LEO unchanged.
- regression: round-4 restart test still green via the storage path;
  full workspace suite.

## Risks

- `plan`'s `recent` duplicate window is 5 batches; retries older than
  5 batches get `OUT_OF_ORDER_SEQUENCE_NUMBER` (same as the data plane
  and pre-change Kafka-default broker behavior — documented, accepted).
- Error-code shape on the serial path changes from blanket
  `INVALID_REQUEST` to precise codes; no known client depends on the
  blanket code (our client surfaces the code verbatim).
