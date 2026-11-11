# TLS listener — design

Date: 2026-11-11. Status: self-approved.

## Scope

`--tls-cert PATH --tls-key PATH` turns the listener into TLS
(tokio-rustls, ring provider). Unset paths keep plaintext — the whole
existing suite is the regression. One listener covers client and
inter-broker traffic alike (Kafka's single-listener ssl posture), so
SASL rides inside TLS naturally and the accept-side SASL/quota gates
are untouched.

## Pieces

- `TlsSuite { acceptor, connector }` built in `Broker::start` from the
  PEM pair; the connector's root store trusts the same self-signed
  cert, so brokers dial each other with the same material.
- accept_loop: `acceptor.accept(stream)` before `serve`.
- The serve family (`serve`, `write_fetch`, `write_response`,
  `read_frame`) is generic over `AsyncRead + AsyncWrite + Unpin`.
- Outbound dials (raft_rpc, send_isr_report, send_marker,
  connect_replica, the replica connection pool) route through one
  `dial(addr, tls)` helper returning a boxed stream — TLS-wrapped when
  configured, plain otherwise.
- Client: `connect_tls(addr, ca_pem)` with the CA in the root store and
  `ServerName::IpAddress` for 127.0.0.1 targets.

## Tests

tests/tls.rs with rcgen-generated self-signed material (SAN includes
127.0.0.1): TLS broker serves create/produce/fetch over `connect_tls`;
a plaintext client is refused; SASL works inside TLS. Dev-dependency:
rcgen.
