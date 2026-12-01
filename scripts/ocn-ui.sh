#!/usr/bin/env bash
set -euo pipefail

# Starts the OCN coordinator with the browser console.
#   ./ocn-ui.sh [queue] [identity-dir] [bind]
QUEUE="${1:-$HOME/.local/share/ocn/queue.json}"
IDENTITY="${2:-$HOME/.local/share/ocn/identity}"
BIND="${3:-127.0.0.1:9090}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN="${OCN_BIN:-$SCRIPT_DIR/ocn-compute}"
if [[ ! -x "$BIN" ]]; then
    BIN="$(command -v ocn-compute || true)"
fi
if [[ -z "$BIN" || ! -x "$BIN" ]]; then
    echo "ocn-compute not found; install it or set OCN_BIN" >&2
    exit 1
fi

mkdir -p "$(dirname "$QUEUE")" "$IDENTITY"
if [[ -z "${OCN_PAIRING_TOKEN:-}" ]]; then
    echo "set OCN_PAIRING_TOKEN to the fabric pairing token" >&2
    exit 1
fi
echo "Starting OCN console at http://$BIND/"
"$BIN" coordinator --queue "$QUEUE" --identity-dir "$IDENTITY" --api-bind "$BIND" --interval-secs 3 &
sleep 2
if command -v xdg-open >/dev/null 2>&1; then
    xdg-open "http://$BIND/" >/dev/null 2>&1 || true
fi
echo "Coordinator PID $!"
wait
