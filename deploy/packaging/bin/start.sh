#!/usr/bin/env bash
# kmq broker launcher.
#
# Layout contract (this script finds everything relative to itself):
#   kmq/bin/start.sh     <- you are here
#   kmq/lib/kmq-broker
#   kmq/config/broker.env
#
# broker.env declares KMQ_ARGS (word-split by the binary, prepended
# to argv), so flags live in config and this script never changes.
# Precedence: an KMQ_ARGS already in the environment wins — systemd's
# EnvironmentFile or a container env can override the file — then
# $KMQ_ENV points at an alternate env file, else the default config.
#
# Usage:
#   bin/start.sh                    run the broker (config/broker.env)
#   KMQ_ENV=/etc/kmq/broker-2.env bin/start.sh
#   bin/start.sh --version          anything else passes through
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BROKER="$ROOT/lib/kmq-broker"

if [ ! -x "$BROKER" ]; then
    echo "start.sh: broker binary missing at $BROKER" >&2
    exit 1
fi

if [ -z "${KMQ_ARGS:-}" ]; then
    ENV_FILE="${KMQ_ENV:-$ROOT/config/broker.env}"
    if [ -f "$ENV_FILE" ]; then
        # shellcheck disable=SC1090  # operator-provided path is the point
        . "$ENV_FILE"
    fi
fi

exec "$BROKER" "$@"
