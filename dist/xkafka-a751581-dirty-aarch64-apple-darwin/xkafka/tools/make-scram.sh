#!/usr/bin/env bash
# Generate a SCRAM-SHA-256 credential line for --sasl-scram-file.
#
#   tools/make-scram.sh alice < password.txt          # append >> scram.txt
#   printf 'secret' | tools/make-scram.sh alice
#
# The password is read from stdin (never an argv) so it stays out of
# shell history and process listings; the broker does the hashing.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BROKER="$ROOT/lib/xkafka-broker"
[ -x "$BROKER" ] || { echo "make-scram.sh: $BROKER missing" >&2; exit 1; }
[ $# -ge 1 ] || { echo "usage: make-scram.sh USER < password" >&2; exit 1; }
exec "$BROKER" --make-scram "$1"
