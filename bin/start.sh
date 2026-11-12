#!/usr/bin/env bash
# xkafka broker launcher.
#
# Layout contract (this script finds everything relative to itself):
#   xkafka/bin/start.sh     <- you are here
#   xkafka/lib/xkafka-broker
#   xkafka/config/broker.env
#
# broker.env declares XKAFKA_ARGS (word-split by the binary, prepended
# to argv), so flags live in config and this script never changes.
# Precedence: an XKAFKA_ARGS already in the environment wins — systemd's
# EnvironmentFile or a container env can override the file — then
# $XKAFKA_ENV points at an alternate env file, else the default config.
#
# Usage:
#   bin/start.sh                    run the broker (config/broker.env)
#   XKAFKA_ENV=/etc/xkafka/broker-2.env bin/start.sh
#   bin/start.sh --version          anything else passes through
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BROKER="$ROOT/lib/xkafka-broker"

if [ ! -x "$BROKER" ]; then
    echo "start.sh: broker binary missing at $BROKER" >&2
    exit 1
fi

if [ -z "${XKAFKA_ARGS:-}" ]; then
    ENV_FILE="${XKAFKA_ENV:-$ROOT/config/broker.env}"
    if [ -f "$ENV_FILE" ]; then
        # shellcheck disable=SC1090  # operator-provided path is the point
        . "$ENV_FILE"
    fi
fi

exec "$BROKER" "$@"
