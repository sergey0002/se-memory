#!/usr/bin/env bash
# Restore SQLite database + CAS files from a backup produced by scripts/backup.sh
# into a CLEAN target configured by [config.yaml]: target DB must not exist and
# target files_dir must be absent or empty. Restore validates manifest v2 (fixed
# db/files names, safe relative paths, per-file size+sha256, DB digest), stages
# and verifies DB+CAS before publishing both atomically (rollback on failure).
# Existing data is never overwritten; restore into a fresh directory/config,
# verify it, then switch your config/env over to it.
#
# Usage:
#   scripts/restore.sh [config.yaml] <backup_dir>
# Environment:
#   SE_MEMORY_BIN  path to a built se-memory binary (default: target/release or
#                  target/debug, resolved from the repository root)
#
# Other backends (documented, no live stand in this repo):
#   PostgreSQL: pg_restore --clean --if-exists --dbname="$PG_URL" <backup_dir>/db.dump
#   MySQL:      mysql "$MY_URL" < <backup_dir>/db.sql
#   CAS files:  rsync -a <backup_dir>/files/ <files_dir>/
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 [config.yaml] <backup_dir>" >&2
  exit 2
fi
ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [[ $# -eq 2 ]]; then
  CONFIG=$1
  FROM_DIR=$2
else
  CONFIG="config.yaml"
  FROM_DIR=$1
fi

if [[ -n "${SE_MEMORY_BIN:-}" ]]; then
  BIN="$SE_MEMORY_BIN"
elif [[ -x "$ROOT_DIR/target/release/se-memory" ]]; then
  BIN="$ROOT_DIR/target/release/se-memory"
elif [[ -x "$ROOT_DIR/target/debug/se-memory" ]]; then
  BIN="$ROOT_DIR/target/debug/se-memory"
else
  echo "error: build the binary first (cargo build --release) or set SE_MEMORY_BIN" >&2
  exit 1
fi

"$BIN" restore --config "$CONFIG" --from "$FROM_DIR"
