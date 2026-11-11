# Offset commit ack timeout — design

Date: 2026-11-11. Status: approved.

## Problem

An offset commit parks its ack until the offsets partition's ISR has
fetched the record (so an acknowledged commit survives a coordinator
failover). When that replication stalls, the deadline path degrades to
fire-and-forget: it releases the **success** body after 5s even though
the record may exist only on this broker. Sequence: commit → timeout →
"success" → coordinator dies → the new coordinator (a former ISR member
that never got the record) loses the commit → the client was told it
held. Duplicate consumption follows.

## Fix

Timeout releases a `REQUEST_TIMED_OUT` body instead of the success
body, mirroring Kafka's own stance: when the durability of an ack is
uncertain, say so and let the client retry. Retry is idempotent — a
re-commit appends another record for the same (group, topic, partition)
and recovery takes the latest — and once replication resumes the retry
acks immediately.

Net semantics after the fix: **success is only ever returned once every
current ISR peer has the record** (or RF=1/empty ISR, where the local
Durable append is the whole story); everything else reports a retriable
error.

## Changes

- `finish_offset_commit` also encodes a timeout body: same structure,
  every `NONE` partition flipped to `REQUEST_TIMED_OUT`.
- `CommitWait` carries it; `defer_commit_ack` threads it through;
  `resolve_commit_waits` sends it on the deadline.

## Tests

node: a stalled-replication commit parked via the API, driven past the
deadline with the fake clock, answers REQUEST_TIMED_OUT (not NONE), and
the same commit re-driven after replication resumes answers NONE. E2E
(three brokers): stop replication of `__consumer_offsets`, commit times
out with the error, resume, retry acks, offset visible.
