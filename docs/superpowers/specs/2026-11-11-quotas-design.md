# Client quotas — design

Date: 2026-11-11. Status: self-approved (user authorized autonomous
execution).

## Problem

SASL gave users identities; nothing yet stops one client from starving
the others — a runaway producer or a full-history scan consumes disk
and network with no bound.

## Mechanism (Kafka-shaped, connection-granularity)

- Config: `BrokerConfig.quota_client_bytes_per_sec: u64` (0 = disabled,
  the default — the whole existing suite is the passthrough regression).
  Bin: `--quota-client-bytes N`. Applied per **client connection**,
  inbound and outbound frames both counted against the same budget
  (produce request bodies land via inbound, fetch response bodies via
  outbound — a single knob covers both directions).
- Accounting: a 1s rolling window per connection in the serve loop —
  request frame length after read, response frame length after write.
  If the window's budget is spent, the loop sleeps out the remainder
  **after** the response is written, so the client observes its next
  request simply taking longer (Kafka's throttle posture: delay, never
  drop).
- Exemptions: connections classified as inter-broker (Raft frames, ISR
  reports, replica fetches with replica_id >= 0) are never throttled —
  limiting replication would trade availability for fairness. The
  classification reuses the SASL first-frame gate's category, so both
  features share one notion of "client traffic".
- No Node-lock contact: the tracker lives in the connection task only.

## Out of scope (documented)

Per-user / per-client-id overrides (needs dynamic config plumbing);
request-rate quotas; `throttle_time_ms` signaling (the delay is
observable by the client as latency; xkafka responses already carry a
zero throttle_ms field that stays zero).

## Tests

E2E (single broker, quota 4KB/s): an 8KB produce round-trip is visibly
delayed (>= 800ms) while the same workload unthrottled stays fast; a
second broker with quota 0 serves the same 8KB quickly (control). Three
broker quorum with tight quotas: produce with acks=all replicates fast
(replication exempt), proving the exemption end to end.
