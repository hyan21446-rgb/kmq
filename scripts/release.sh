#!/usr/bin/env bash
# Build the release binaries and assemble a self-contained tarball:
# binaries + deploy tree + README. Deterministic name from git describe.
#
#   scripts/release.sh                 # host target
#   scripts/release.sh aarch64-unknown-linux-gnu   # cross target (needs cargo-zigbuild or similar)
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION="$(git describe --always --dirty --tags 2>/dev/null || echo dev)"
# Flattened: substitution inside "${...:-...}" is fragile on older bash.
HOST_TARGET="$(rustc -vV | sed -n 's/host: //p')"
TARGET="${1:-$HOST_TARGET}"
DIST="dist/xkafka-${VERSION}-${TARGET}"

echo "==> release ${VERSION} for ${TARGET}"
cargo build --offline --release --workspace --bins --target "${TARGET}"

rm -rf "${DIST}"
mkdir -p "${DIST}/bin" "${DIST}/deploy"
cp "target/${TARGET}/release/xkafka-broker" "${DIST}/bin/"
if [ -f "target/${TARGET}/release/xkafka-admin" ]; then cp "target/${TARGET}/release/xkafka-admin" "${DIST}/bin/"; fi
cp -R deploy/systemd deploy/docker deploy/prometheus "${DIST}/deploy/"

cat > "${DIST}/README" <<EOF
xkafka ${VERSION} (${TARGET})

Quick start (systemd):
  sudo cp deploy/systemd/xkafka@.service /etc/systemd/system/
  sudo mkdir -p /opt/xkafka /etc/xkafka
  sudo cp bin/* /opt/xkafka/bin/ 2>/dev/null || sudo install -D bin/xkafka-broker /opt/xkafka/bin/xkafka-broker
  sudo cp deploy/systemd/broker-1.env.example /etc/xkafka/broker-1.env  # edit voters!
  sudo systemctl enable --now xkafka@1

Quick start (docker):
  see deploy/docker/docker-compose.yml

Admin CLI:       bin/xkafka-admin --help
Metrics/alerts:  deploy/prometheus/xkafka-rules.yaml
Build stamp:     bin/xkafka-broker --version
EOF

tar -C dist -czf "${DIST}.tar.gz" "$(basename "${DIST}")"
if command -v shasum >/dev/null; then shasum -a 256 "${DIST}.tar.gz"; fi
echo "==> ${DIST}.tar.gz"
