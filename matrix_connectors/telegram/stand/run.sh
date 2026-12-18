#!/usr/bin/env bash
# Run the pinned mautrix-telegram bridge against the local se-memory sink.
# Requires `stand/prepare.sh` to have succeeded. Logs: tmp/telegram-stand/logs/.
# Foreground: Ctrl-C stops both the bridge and the sink.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
STAND_DIR="${STAND_DIR:-$ROOT/tmp/telegram-stand}"
SINK_BIN="${SINK_BIN:-$ROOT/target/release/se-memory}"
[[ -x "$SINK_BIN" ]] || SINK_BIN="$ROOT/target/debug/se-memory"
if [[ ! -x "$SINK_BIN" ]]; then
    echo "se-memory binary not found (build: cargo build --release) — or set SINK_BIN" >&2
    exit 1
fi
if [[ ! -f "$STAND_DIR/bridge/config.yaml" || ! -f "$STAND_DIR/sink/config.yaml" ]]; then
    echo "stand not prepared: run matrix_connectors/telegram/stand/prepare.sh first" >&2
    exit 1
fi

export CHATSINK_MCP_TOKEN="${CHATSINK_MCP_TOKEN:-stand-local-token}"

SINK_PID=""
cleanup() {
    if [[ -n "$SINK_PID" ]] && kill -0 "$SINK_PID" 2>/dev/null; then
        kill -INT "$SINK_PID" 2>/dev/null || true
        wait "$SINK_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

cd "$ROOT"
"$SINK_BIN" serve --config "$STAND_DIR/sink/config.yaml" >>"$STAND_DIR/logs/sink.log" 2>&1 &
SINK_PID=$!

# Wait until the appservice port accepts connections.
for _ in $(seq 1 100); do
    if python3 - <<'PY'
import socket, sys
s = socket.socket()
s.settimeout(0.2)
try:
    s.connect(("127.0.0.1", 8080))
except OSError:
    sys.exit(1)
finally:
    s.close()
PY
    then
        break
    fi
    if ! kill -0 "$SINK_PID" 2>/dev/null; then
        echo "sink exited early; see $STAND_DIR/logs/sink.log" >&2
        exit 1
    fi
    sleep 0.2
done

echo "sink pid=$SINK_PID (127.0.0.1:8080), starting bridge..."
"$STAND_DIR/bin/mautrix-telegram" -c "$STAND_DIR/bridge/config.yaml" 2>&1 | tee -a "$STAND_DIR/logs/bridge.log"
