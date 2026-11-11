# SASL/PLAIN — design

Date: 2026-11-11. Status: approved.

## Problem

Any client that can reach the port reads and writes everything. SASL/PLAIN
closes the deployment-blocking gap; TLS is explicitly deferred (PLAIN over
cleartext is for trusted networks, same posture as Kafka's
SASL_PLAINTEXT listener).

## Protocol

- `SASL_HANDSHAKE = 17` (v1): request `{mechanism: string}`, response
  `{error_code: i16, mechanisms: [string]}` — not flexible.
- `SASL_AUTHENTICATE = 36` (v1): request `{auth_bytes: bytes}`, response
  `{error_code: i16, error_message: nullable string,
  session_lifetime_ms: i64}` — not flexible. Both versions exist in real
  Kafka, so a real client can negotiate to them.
- Errors: `UNKNOWN_SASL_MECHANISM = 33`, `SASL_AUTHENTICATION_FAILED = 58`.
- PLAIN auth bytes: `authzid \0 authcid \0 passwd \0` (authzid ignored).
- Both APIs join `supported_apis()`.

## Broker state machine (per connection, in `serve`)

- `BrokerConfig.sasl_plain_users: Vec<(String, String)>` — empty (the
  default) means SASL is off and every connection is accepted as today;
  the existing suite is the regression for the passthrough.
- Enabled: the **first frame** classifies the connection.
  - `RAFT (102)` / `ISR_REPORT (103)` → exempt (inter-broker control).
  - `FETCH` with `replica_id >= 0` → exempt (replica replication drain;
    the field already distinguishes replicas from consumers on the data
    path).
  - anything else → client connection: only `ApiVersions`,
    `SaslHandshake`, `SaslAuthenticate` are served until authenticated;
    any other API closes the connection (Kafka behavior for
    illegal SASL state).
- `SaslHandshake` with `PLAIN` → 0 + `[PLAIN]`; other mechanisms → 33
  (connection stays open, client may retry).
- `SaslAuthenticate` → split on NUL, constant-time compare against the
  user table; success flips the connection to authenticated, failure
  returns 58 and keeps the connection open for retry.
- Known boundary (documented): a forged `replica_id >= 0` bypasses SASL —
  identical to Kafka's PLAINTEXT inter-broker listener posture.

Wiring: `xkafka-broker` bin parses `XKAFKA_SASL_PLAIN_USERS="u:p,u2:p2"`.

## Client

`Client::connect_with_sasl(addr, user, pass)`: connect, handshake,
authenticate (fail fast on non-zero codes), then the existing request
flow. `Client::connect` keeps anonymous semantics.

## Tests

protocol round-trips (both APIs); broker integration on a SASL-enabled
single broker: unauthenticated produce closes the connection, correct
credentials let produce/fetch through, wrong password returns 58 with the
connection still usable for a retry, handshake with an unknown mechanism
returns 33; a three-process quorum with SASL enabled keeps replication
and Raft working (the exemption rules); the full suite doubles as the
passthrough regression.
