#!/usr/bin/env bash
# Build the release binaries and assemble the distribution tarball.
# Layout inside the tarball (one top-level xkafka/ dir, unpacked to
# /opt/xkafka or anywhere else):
#
#   xkafka/bin/start.sh        launcher: sources config, execs the broker
#   xkafka/lib/xkafka-broker   the runtime
#   xkafka/admin/xkafka-admin  operator CLI
#   xkafka/config/             broker.env.example + deploy references
#   xkafka/tools/              make-scram.sh + operational helpers
#
#   scripts/release.sh                 # host target
#   scripts/release.sh aarch64-unknown-linux-gnu   # cross target
set -euo pipefail
cd "$(dirname "$0")/.."

# Flattened: substitution inside "${...:-...}" is fragile on older bash.
VERSION="$(git describe --always --dirty --tags 2>/dev/null || echo dev)"
HOST_TARGET="$(rustc -vV | sed -n 's/host: //p')"
TARGET="${1:-$HOST_TARGET}"
STAGE="dist/xkafka-${VERSION}-${TARGET}"
PKG="${STAGE}/xkafka"

echo "==> release ${VERSION} for ${TARGET}"
# build.rs only re-runs when its own inputs change, so a plain rebuild
# keeps a stale XKAFKA_BUILD_VERSION from an earlier commit. Touch it to
# guarantee the binary's --version matches the tarball's git stamp.
touch crates/xkafka-broker/build.rs
cargo build --offline --release --workspace --bins --target "${TARGET}"

rm -rf "${STAGE}"
mkdir -p "${PKG}"/{bin,lib,admin,config,tools}

install -m 0755 deploy/packaging/bin/start.sh "${PKG}/bin/start.sh"
install -m 0755 "target/${TARGET}/release/xkafka-broker" "${PKG}/lib/xkafka-broker"
if [ -f "target/${TARGET}/release/xkafka-admin" ]; then
    install -m 0755 "target/${TARGET}/release/xkafka-admin" "${PKG}/admin/xkafka-admin"
fi
install -m 0644 deploy/packaging/config/broker.env.example "${PKG}/config/broker.env.example"
install -m 0755 deploy/packaging/tools/make-scram.sh "${PKG}/tools/make-scram.sh"
# Operational python helpers ship alongside; they only need python3.
for helper in scripts/*.py; do
    if [ -f "$helper" ]; then install -m 0644 "$helper" "${PKG}/tools/"; fi
done

# Deploy references (systemd unit, docker, alert rules) live under
# config/ — they are "edit per environment" material like broker.env.
mkdir -p "${PKG}/config/systemd" "${PKG}/config/prometheus" "${PKG}/config/docker"
install -m 0644 deploy/systemd/*.service "${PKG}/config/systemd/"
for f in deploy/systemd/*.example; do
    if [ -f "$f" ]; then install -m 0644 "$f" "${PKG}/config/systemd/"; fi
done
install -m 0644 deploy/prometheus/*.yaml "${PKG}/config/prometheus/"
install -m 0644 deploy/docker/Dockerfile deploy/docker/docker-compose.yml "${PKG}/config/docker/"

cat > "${STAGE}/xkafka/README" <<EOF
xkafka ${VERSION} (${TARGET})

Layout:
  bin/start.sh       launcher (sources config/broker.env, execs lib/)
  lib/xkafka-broker  the runtime
  admin/xkafka-admin operator CLI (topics/cluster/groups/offsets/...)
  config/            broker.env.example + systemd/docker/prometheus refs
  tools/             make-scram.sh, interop/latency helpers

Quick start (single node, smoke):
  cd xkafka && ./bin/start.sh --id 1 --port 9092 --cluster-id smoke
  ./admin/xkafka-admin --addr 127.0.0.1:9092 topic-create orders 1 1

Quick start (systemd):
  sudo cp -R xkafka /opt/
  sudo cp /opt/xkafka/config/systemd/xkafka@.service /etc/systemd/system/
  sudo mkdir -p /etc/xkafka
  sudo cp /opt/xkafka/config/broker.env.example /etc/xkafka/broker-1.env
  sudo systemctl enable --now xkafka@1

Probes: :9091/metrics /healthz /readyz   Alerts: config/prometheus/
Build stamp: bin/start.sh --version
EOF

tar -C "${STAGE}" -czf "${STAGE}.tar.gz" xkafka
if command -v shasum >/dev/null; then shasum -a 256 "${STAGE}.tar.gz"; fi
echo "==> ${STAGE}.tar.gz"
