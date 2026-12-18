#!/usr/bin/env bash
# Backup SQLite database + CAS files via the se-memory binary (`backup`
# subcommand, SQLite `VACUUM INTO` + integrity/checksum verification).
# Everything is built in a sibling staging directory and published atomically;
# out_dir must be absent or empty (a non-empty directory is rejected so stale
# CAS files never mix with a new manifest). Manifest format v2 lists every CAS
# file with relative path, size and sha256; directories are 0700, files 0600.
# Logs are never included; secrets live only in env and are not written to the
# backup directory or manifest.
#
# Usage:
#   scripts/backup.sh [config.yaml] [out_dir]
# Environment:
#   SE_MEMORY_BIN  path to a built se-memory binary (default: target/release or
#                  target/debug, resolved from the repository root)
#
# Other backends (documented, no live stand in this repo):
#   PostgreSQL: pg_dump --format=custom --file=<out_dir>/db.dump "$PG_URL"
#   MySQL:      mysqldump --single-transaction --routines --triggers "$MY_URL" > <out_dir>/db.sql
#   CAS files:  rsync -a --delete <files_dir>/ <out_dir>/files/
#               (or `rclone copy <files_dir> <remote>:<path> --exclude logs/**`)
# Never back up logs/ as data; config.yaml only holds *_env names.
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
CONFIG=${1:-config.yaml}
OUT_DIR=${2:-"$ROOT_DIR/backups/backup-$(date -u +%Y%m%dT%H%M%SZ)"}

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

"$BIN" backup --config "$CONFIG" --out "$OUT_DIR"
