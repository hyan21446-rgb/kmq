# SCRAM-SHA-256 + ACL — design

Date: 2026-11-12. Status: implementing.

## Part A: SASL_AUTHENTICATE schema fix (prerequisite)

The current v1 response encode omits `auth_bytes` (real Kafka schema:
error_code, error_message, auth_bytes, session_lifetime_ms). PLAIN never
needed it; SCRAM cannot live without it — server-first (`r,s,i`) and
server-final (`v=`) ride in that field. Both encode and decode gain the
field (PLAIN answers carry empty bytes).

## Part B: SCRAM-SHA-256 (RFC 5802)

- New module `broker/src/scram.rs`, pure logic:
  - `ScramCredential { iterations, salt, stored_key, server_key }` —
    what the server stores; never the password nor SaltedPassword.
  - `ScramServer` state machine: `client_first(payload) ->
    server_first bytes`, `client_final(payload) -> server_final bytes`;
    AuthMessage accumulates bare-first + server-first +
    final-without-proof; proof check recovers ClientKey and compares
    H(ClientKey) == stored_key; server_final carries v=HMAC(server_key,
    AuthMessage).
  - Hi = PBKDF2-HMAC-SHA256 (sha2 + hmac, both already vendored).
  - Verification vector: a self-consistent roundtrip plus a flipped
    proof bit must fail — RFC test vectors assume specific nonce/salt
    encodings; self-consistency plus tamper is the honest check here.
- Credential file `--sasl-scram-file PATH`, one line per user:
  `user:iterations:salt_b64:stored_key_b64:server_key_b64`.
  A generator: `--make-scram user` prints the line for a password read
  from stdin (operators must not hand-build base64 HMACs).
- Serving: handshake advertises PLAIN and/or SCRAM-SHA-256 by what is
  configured; AUTHENTICATE dispatches per mechanism, SCRAM state lives
  in a per-connection local. Unknown users fail immediately (no
  fake-salt anti-enumeration; noted as a gap).
- On success the connection records `principal = username` — Part C
  consumes it.
- Client: `sasl_scram(user, password)` implementing the client side
  (nonce, proof), for E2E.

## Part C: authorization (ACL)

- `--acl-file PATH`, one rule per line:
  `allow,principal,kind,pattern,operation` with kind = topic|group|
  cluster; operation = READ|WRITE|CREATE|ALTER|DESCRIBE|ALL; pattern
  supports `*` (any), `name*` (prefix), exact. Principal `*` = anyone.
- No file loaded = allow all (backward compatible: existing clusters
  and tests unchanged). With a file, everything not explicitly allowed
  is denied — including ANONYMOUS (unauthenticated connections).
- Enforcement sits in dispatch after the auth gate, before handlers.
  API → (operation, kind) mapping, resource pulled per request (produce
  → each topic's WRITE; fetch → READ per topic; group APIs → READ on
  the group; topic/group DDL, configs, reassignment, DeleteRecords →
  ALTER cluster (coarse on purpose, documented); metadata and other
  describe-class → DESCRIBE cluster, response bodies are NOT filtered
  in this round (fetch still blocks the data plane, so discovery leaks
  names only).
- Errors: TOPIC_AUTHORIZATION_FAILED (29) per topic partition where the
  response shape allows, CLUSTER_AUTHORIZATION_FAILED (31) as a simple
  error body otherwise, GROUP_AUTHORIZATION_FAILED (87) for group APIs.
- Inter-broker frames (Raft 102, IsrReport 103) bypass ACLs — the
  replica-spoofing gap is tracked separately.

## Tests

- scram unit: self-consistent roundtrip; flipped proof fails; altered
  server-final v detected by client-side check (client verifies too).
- sasl E2E additions: SCRAM ok-credentials full pass (create/produce/
  fetch); wrong password fails cleanly inside SASL_AUTHENTICATE.
- acl E2E: with a file granting alice WRITE topic-a only: alice produce
  topic-a ok, topic-b answers 29; bob (no rules) refused; anonymous
  refused; PLAIN user unaffected when no file loaded.
