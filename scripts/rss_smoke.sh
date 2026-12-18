#!/usr/bin/env bash
# Reproducible RSS smoke for task 28 (NFR-1):
#   1) idle SQLite `serve` RSS (median of 25 `ps -o rss=` samples after warm-up)
#   2) peak RSS while receiving 2000 synthetic Matrix CS messages over the real
#      HTTP sink (8 workers) + 10 duplicate txnId retries.
# Uses /proc/<pid>/status VmHWM and wait4 ru_maxrss because /usr/bin/time is not
# installed in this environment. The binary should be a release build:
#   cargo build --release --offline --locked
#   scripts/rss_smoke.sh [path/to/se-memory]
# or set SE_MEMORY_BIN. Temporary files are created under <repo>/tmp and removed.
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [[ $# -ge 1 ]]; then
  BIN="$1"
elif [[ -n "${SE_MEMORY_BIN:-}" ]]; then
  BIN="$SE_MEMORY_BIN"
elif [[ -x "$ROOT_DIR/target/release/se-memory" ]]; then
  BIN="$ROOT_DIR/target/release/se-memory"
elif [[ -x "$ROOT_DIR/target/debug/se-memory" ]]; then
  BIN="$ROOT_DIR/target/debug/se-memory"
else
  echo "error: build the binary first (cargo build --release) or pass BIN" >&2
  exit 1
fi
if [[ ! -x "$BIN" ]]; then
  echo "error: binary is not executable: $BIN" >&2
  exit 1
fi

mkdir -p "$ROOT_DIR/tmp"
WORK=$(mktemp -d "$ROOT_DIR/tmp/rss-smoke.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

BIN="$BIN" WORK="$WORK" python3 - <<'PY'
import concurrent.futures
import json
import os
import pathlib
import signal
import socket
import sqlite3
import subprocess
import time
import urllib.request
from statistics import median

bin_path = os.environ["BIN"]
work = pathlib.Path(os.environ["WORK"])
(work / "plugins").mkdir()
(work / "connectors").mkdir()
(work / "files").mkdir()

sockets = [socket.socket() for _ in range(3)]
for sock in sockets:
    sock.bind(("127.0.0.1", 0))
ports = [sock.getsockname()[1] for sock in sockets]
for sock in sockets:
    sock.close()

config = work / "config.yaml"
config.write_text(f"""server:
  bind: 127.0.0.1
  server_name: localhost
  appservice_port: {ports[0]}
  api_port: {ports[1]}
  mcp_port: {ports[2]}
  mcp_bearer_env: CHATSINK_MEASURE_TOKEN
db:
  driver: sqlite
  sqlite:
    path: {work / 'chatsink.db'}
    wal: true
    pool: 3
ai:
  enabled: false
modules:
  mcp: true
  kv: false
  vectorizer: false
  semantic: false
  graph: false
  media: false
tailer:
  enabled: false
plugins_dir: {work / 'plugins'}
connectors_dir: {work / 'connectors'}
files_dir: {work / 'files'}
logging:
  file: {work / 'logs/app.log'}
  level: info
  rotate_mb: 50
  keep_files: 7
""")
log = work / "logs/app.log"
env = os.environ.copy()
env["CHATSINK_MEASURE_TOKEN"] = "measure-token-do-not-log"

def start_server():
    if log.exists():
        log.unlink()
    child = subprocess.Popen(
        [bin_path, "serve", "--config", str(config)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env=env,
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        if log.exists() and "starting" in log.read_text(errors="ignore"):
            return child
        if child.poll() is not None:
            raise RuntimeError(f"serve died: {child.returncode} {child.stderr.read().decode()}")
        time.sleep(0.05)
    child.kill()
    raise RuntimeError("serve did not become ready")

def stop_server(child):
    child.send_signal(signal.SIGINT)
    pid, status, rusage = os.wait4(child.pid, 0)
    child.returncode = os.waitstatus_to_exitcode(status)
    return child.returncode, rusage

def proc_status_kb(pid, key):
    for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith(key + ":"):
            return int(line.split()[1])
    return 0

# Phase 1: idle SQLite server with all three HTTP listeners (sink/API/MCP).
child = start_server()
time.sleep(2.0)
samples = []
for _ in range(25):
    out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(child.pid)]).decode().strip()
    samples.append(int(out))
    time.sleep(0.1)
idle_median = int(median(samples))
rc, _ = stop_server(child)
assert rc == 0, f"idle serve exit code {rc}"
print(
    f"IDLE_RSS samples_kb={samples} median_kb={idle_median} "
    f"median_mb={idle_median / 1024:.2f} exit={rc}"
)
if idle_median > 30 * 1024:
    raise SystemExit(f"NFR-1 idle RSS exceeded 30 MB: {idle_median / 1024:.2f} MB")

# Phase 2: real CS HTTP sink batch (2000 messages + duplicate txn retries).
registration = work / "connectors/telegram/registration.yaml"
registration.parent.mkdir()
registration.write_text(
    "id: telegram-as\n"
    "as_token: measure-as-token\n"
    "hs_token: measure-hs-token\n"
    "sender_localpart: bridge\n"
    "namespaces:\n"
    "  users:\n"
    "    - exclusive: false\n"
    "      regex: \"@alice:localhost\"\n"
    "  aliases: []\n"
    "  rooms: []\n"
)
os.chmod(registration, 0o600)

child = start_server()
time.sleep(1.0)
baseline_hwm = proc_status_kb(child.pid, "VmHWM")
port = ports[0]

def send(index):
    txn = f"txn-{index}"
    url = (
        f"http://127.0.0.1:{port}/_matrix/client/v3/rooms/!measure:localhost/"
        f"send/m.room.message/{txn}?user_id=@alice:localhost"
    )
    body = json.dumps(
        {"msgtype": "m.text", "body": f"measure batch message {index} project alpha budget decision"}
    ).encode()
    request = urllib.request.Request(
        url,
        data=body,
        method="PUT",
        headers={"Authorization": "Bearer measure-as-token", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=25) as response:
        return response.status

started = time.time()
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
    statuses = list(pool.map(send, range(2000)))
elapsed = time.time() - started
assert all(status == 200 for status in statuses), "CS send failed"
after_rss = proc_status_kb(child.pid, "VmRSS")
after_hwm = proc_status_kb(child.pid, "VmHWM")
for index in range(10):
    assert send(index) == 200, "duplicate txn retry failed"
time.sleep(0.5)
peak_hwm = proc_status_kb(child.pid, "VmHWM")
rc, rusage = stop_server(child)
assert rc == 0, f"batch serve exit code {rc}"

con = sqlite3.connect(work / "chatsink.db")
events = con.execute("SELECT COUNT(*) FROM events").fetchone()[0]
messages = con.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
con.close()
assert events == 2000 and messages == 2000, f"duplicate txns created rows: {events}/{messages}"
log_text = log.read_text(errors="ignore")
tokens_in_log = "measure-token-do-not-log" in log_text or "measure-as-token" in log_text
assert not tokens_in_log, "token leaked into log"
print(
    f"BATCH events={events} messages={messages} elapsed_s={elapsed:.2f} "
    f"http_msg_s={2000 / elapsed:.1f} baseline_hwm_kb={baseline_hwm} "
    f"after_batch_rss_kb={after_rss} after_batch_hwm_kb={after_hwm} "
    f"peak_vmhwm_kb={peak_hwm} ru_maxrss_kb={rusage.ru_maxrss} "
    f"ru_maxrss_mb={rusage.ru_maxrss / 1024:.2f} duplicate_retries_noop=true "
    f"tokens_in_log={tokens_in_log} exit={rc}"
)
if rusage.ru_maxrss > 30 * 1024:
    raise SystemExit(f"NFR-1 batch peak RSS exceeded 30 MB: {rusage.ru_maxrss / 1024:.2f} MB")
PY
