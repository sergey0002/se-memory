#!/usr/bin/env bash
# Prepare the pinned mautrix-telegram stand (task 07) in tmp/telegram-stand/.
#
# - downloads mautrix-telegram v0.2612.0 (Go bridgev2) and verifies sha256
# - renders the bridge config from stand/config.bridge.yaml using credentials
#   from tmp/telegram-stand.env (TG_API_ID, TG_API_HASH; never committed)
# - generates registration.yaml via `mautrix-telegram -g` (dirs 0700, files 0600)
# - writes a stand-local sink config (connectors_dir/files/db/logs in tmp/)
#
# Usage: matrix_connectors/telegram/stand/prepare.sh [--force]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
STAND_DIR="${STAND_DIR:-$ROOT/tmp/telegram-stand}"
ENV_FILE="${ENV_FILE:-$ROOT/tmp/telegram-stand.env}"
BRIDGE_VERSION="v0.2612.0"
BRIDGE_SHA256="e531139934eecac58e7286f5534d99e52864d7a5e987660e4177500972b97c2b"
BRIDGE_URL="https://github.com/mautrix/telegram/releases/download/$BRIDGE_VERSION/mautrix-telegram-amd64"
FORCE=0
[[ "${1:-}" == "--force" ]] && FORCE=1

umask 077

if [[ ! -f "$ENV_FILE" ]]; then
    echo "missing $ENV_FILE (expected TG_API_ID/TG_API_HASH/TG_PHONE)" >&2
    exit 1
fi
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

if [[ -z "${TG_API_ID:-}" || ! "${TG_API_ID}" =~ ^[0-9]+$ || "${TG_API_ID}" == "0" ]]; then
    echo "TG_API_ID is missing or placeholder in $ENV_FILE" >&2
    exit 1
fi
if [[ -z "${TG_API_HASH:-}" || ! "${TG_API_HASH}" =~ ^[0-9a-fA-F]{32}$ ]]; then
    echo "TG_API_HASH is missing or placeholder in $ENV_FILE" >&2
    exit 1
fi

mkdir -p "$STAND_DIR"/{bin,bridge,logs,connectors/telegram,sink}
chmod 700 "$STAND_DIR" "$STAND_DIR"/{bin,bridge,logs,connectors,connectors/telegram,sink}

BIN="$STAND_DIR/bin/mautrix-telegram"
need_download=0
if [[ ! -x "$BIN" ]]; then
    need_download=1
elif [[ "$(sha256sum "$BIN" | awk '{print $1}')" != "$BRIDGE_SHA256" ]]; then
    need_download=1
fi
if [[ "$need_download" == 1 ]]; then
    echo "downloading mautrix-telegram $BRIDGE_VERSION..."
    tmp_bin="$BIN.download"
    curl -fsSL -m 300 -o "$tmp_bin" "$BRIDGE_URL"
    got="$(sha256sum "$tmp_bin" | awk '{print $1}')"
    if [[ "$got" != "$BRIDGE_SHA256" ]]; then
        rm -f "$tmp_bin"
        echo "sha256 mismatch: got $got, expected $BRIDGE_SHA256" >&2
        exit 1
    fi
    chmod 700 "$tmp_bin"
    mv -f "$tmp_bin" "$BIN"
fi
echo "bridge binary: $("$BIN" --version)"

BRIDGE_CONFIG="$STAND_DIR/bridge/config.yaml"
BRIDGE_REG="$STAND_DIR/bridge/registration.yaml"
if [[ "$FORCE" == 1 || ! -f "$BRIDGE_CONFIG" || ! -f "$BRIDGE_REG" ]]; then
    python3 - "$ROOT/matrix_connectors/telegram/stand/config.bridge.yaml" "$BRIDGE_CONFIG" "$STAND_DIR" "$TG_API_ID" "$TG_API_HASH" <<'PY'
import sys
src, dst, stand, api_id, api_hash = sys.argv[1:6]
text = open(src, encoding="utf-8").read()
text = text.replace("__API_ID__", api_id).replace("__API_HASH__", api_hash)
text = text.replace("__STAND_DIR__", stand)
open(dst, "w", encoding="utf-8").write(text)
PY
    chmod 600 "$BRIDGE_CONFIG"
    # -g expands the minimal template with defaults, generates tokens and
    # writes them into both the config copy and the registration file.
    "$BIN" -g -c "$BRIDGE_CONFIG" -r "$BRIDGE_REG"
    chmod 600 "$BRIDGE_CONFIG" "$BRIDGE_REG"
    echo "generated bridge config + registration (tokens local only)"
else
    echo "bridge config already present (use --force to regenerate)"
fi

install -m 600 "$BRIDGE_REG" "$STAND_DIR/connectors/telegram/registration.yaml"
install -m 600 "$ROOT/matrix_connectors/telegram/manifest.yaml" "$STAND_DIR/connectors/telegram/manifest.yaml"

SINK_CONFIG="$STAND_DIR/sink/config.yaml"
python3 - "$ROOT/config.yaml" "$SINK_CONFIG" "$STAND_DIR" <<'PY'
import sys
src, dst, stand = sys.argv[1:4]
text = open(src, encoding="utf-8").read()
def rep(old, new):
    global text
    if old not in text:
        raise SystemExit(f"config.yaml: expected line not found: {old!r}")
    text = text.replace(old, new, 1)
rep("  api_port: 8085\n", "  api_port: 18085\n")
rep("  mcp_port: 8090\n", "  mcp_port: 18090\n")
rep("  sqlite: {path: data/chatsink.db, wal: true, pool: 3}\n",
    f"  sqlite: {{path: {stand}/sink/chatsink.db, wal: true, pool: 3}}\n")
rep("ai:\n  enabled: true\n", "ai:\n  enabled: false\n")
rep("  mcp: true\n", "  mcp: false\n")
rep("  file: logs/app.log\n", f"  file: {stand}/logs/sink.log\n")
rep("connectors_dir: matrix_connectors\n", f"connectors_dir: {stand}/connectors\n")
rep("files_dir: data/files\n", f"files_dir: {stand}/sink/files\n")
rep("tailer:\n  enabled: true\n", "tailer:\n  enabled: false\n")
open(dst, "w", encoding="utf-8").write(text)
PY
chmod 600 "$SINK_CONFIG"

echo "stand ready in $STAND_DIR"
echo "run: matrix_connectors/telegram/stand/run.sh"
