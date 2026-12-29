#!/usr/bin/env bash
# Live HeliosDB-Nano two-shard slot-range handover soak harness.
#
# Starts two disposable HeliosDB-Nano containers over --network host on free
# loopback ports, runs <proxy-binary> with durable handover state persistence
# and [switchover] max_hold_ms = 200, executes MOVES slot-range handovers
# (prepare_handover -> begin_handover -> concurrent moving + disjoint writers
# -> periodic SIGKILL mid-Holding + restart from the same handover_state_path
# -> complete_move / abort_handover mix), and verifies:
#   - hold persists across SIGKILL/restart and past max_hold_ms (no fallback)
#   - disjoint-slot writes proceed unblocked during holds
#   - writers recover cleanly after complete_move / abort_handover
#   - zero lost acknowledged writes and zero duplicate write IDs across s0 + s1
#   - reference table broadcast writes land on both shards (auto_1pc_nano)
#   - /api/sharding/status and /metrics/prometheus report expected metrics
#
# Usage:
#   scripts/regress/sharding-nano-handover-soak.sh <proxy-binary>
#
# Environment variables:
#   HELIOS_NANO_IMAGE   Nano image (default: ghcr.io/heliosdatabase/heliosdb-nano:5.5.0)
#   HELIOS_NANO_USER    Backend user (default: postgres)
#   HELIOS_NANO_PASSWORD Backend password (default: random per-run secret)
#   HELIOS_NANO_DB      Backend database (default: postgres)
#   MOVES               Number of handover moves to run (default: 100)
#   KILL_EVERY          SIGKILL proxy mid-Holding every Nth move; 0 disables (default: 10)
#   OUT_DIR             Directory for summary.json and logs (default: new private mktemp dir)
#   SLOT_START          Start of migrating slot range (default: 0)
#   SLOT_END            End of migrating slot range (default: 1023)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/temp.sh
. "$HERE/../lib/temp.sh"

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <proxy-binary>" >&2
  exit 2
fi

BIN="$1"
if [ ! -x "$BIN" ]; then
  echo "error: proxy binary is not executable: $BIN" >&2
  exit 2
fi
BIN="$(cd "$(dirname "$BIN")" && pwd)/$(basename "$BIN")"

for cmd in docker python3; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "error: required tool not found: $cmd" >&2
    exit 2
  fi
done

NANO_IMAGE="${HELIOS_NANO_IMAGE:-ghcr.io/heliosdatabase/heliosdb-nano:5.5.0}"
NANO_USER="${HELIOS_NANO_USER:-postgres}"
NANO_DB="${HELIOS_NANO_DB:-postgres}"
NANO_PASSWORD="${HELIOS_NANO_PASSWORD:-$(python3 -c 'import secrets; print(secrets.token_hex(12))')}"
MOVES="${MOVES:-100}"
KILL_EVERY="${KILL_EVERY:-10}"
SLOT_START="${SLOT_START:-0}"
SLOT_END="${SLOT_END:-1023}"

case "$MOVES" in ''|*[!0-9]*|0) echo "error: MOVES must be a positive integer" >&2; exit 2 ;; esac
case "$KILL_EVERY" in ''|*[!0-9]*) echo "error: KILL_EVERY must be a non-negative integer" >&2; exit 2 ;; esac
case "$SLOT_START" in ''|*[!0-9]*) echo "error: SLOT_START must be an integer in 0..8191" >&2; exit 2 ;; esac
case "$SLOT_END" in ''|*[!0-9]*) echo "error: SLOT_END must be an integer in 0..8191" >&2; exit 2 ;; esac
if [ "$SLOT_START" -gt "$SLOT_END" ] || [ "$SLOT_END" -gt 8191 ]; then
  echo "error: migrating slot range must satisfy 0 <= SLOT_START <= SLOT_END <= 8191" >&2
  exit 2
fi

WORK_DIR="$(hdb_mktemp_dir "nano-soak-work-")"
if [ -n "${OUT_DIR:-}" ]; then
  hdb_ensure_private_dir "$OUT_DIR"
else
  OUT_DIR="$(mktemp -d "${HDB_PRIV_TMP}/nano-handover-soak.XXXXXX")"
  chmod 700 "$OUT_DIR"
fi

RUN_ID="$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
C_S0="hdb-soak-s0-${RUN_ID}"
C_S1="hdb-soak-s1-${RUN_ID}"
PROXY_PID_FILE="$WORK_DIR/proxy.pid"

read -r S0_PG_PORT S0_HTTP_PORT S0_REPL_PORT S1_PG_PORT S1_HTTP_PORT S1_REPL_PORT PROXY_PORT ADMIN_PORT < <(
  python3 - <<'PY'
import socket

socks = []
ports = []
try:
    while len(ports) < 8:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        p = s.getsockname()[1]
        if p in ports:
            s.close()
            continue
        socks.append(s)
        ports.append(p)
finally:
    for s in socks:
        s.close()
print(" ".join(str(p) for p in ports))
PY
)

cleanup() {
  local rc=$?
  set +e
  if [ -f "$PROXY_PID_FILE" ]; then
    local pid
    pid="$(cat "$PROXY_PID_FILE" 2>/dev/null || true)"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      for _ in $(seq 1 20); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
      done
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  fi
  if docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$C_S0"; then
    docker logs "$C_S0" >"$OUT_DIR/nano-s0.log" 2>&1 || true
    docker rm -f "$C_S0" >/dev/null 2>&1 || true
  fi
  if docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$C_S1"; then
    docker logs "$C_S1" >"$OUT_DIR/nano-s1.log" 2>&1 || true
    docker rm -f "$C_S1" >/dev/null 2>&1 || true
  fi
  hdb_cleanup_tmp
  exit "$rc"
}
trap cleanup EXIT INT TERM

echo "== starting disposable HeliosDB-Nano shards ($NANO_IMAGE) =="
docker run -d --network host --name "$C_S0" \
  -e "HELIOSDB_PASSWORD=$NANO_PASSWORD" \
  --entrypoint /usr/local/bin/heliosdb-nano \
  "$NANO_IMAGE" \
  start --memory --listen 127.0.0.1 --port "$S0_PG_PORT" --http-port 0 \
  --auth scram-sha-256 --physical-replication=false --archive=false >"$OUT_DIR/nano-s0.cid"

docker run -d --network host --name "$C_S1" \
  -e "HELIOSDB_PASSWORD=$NANO_PASSWORD" \
  --entrypoint /usr/local/bin/heliosdb-nano \
  "$NANO_IMAGE" \
  start --memory --listen 127.0.0.1 --port "$S1_PG_PORT" --http-port 0 \
  --auth scram-sha-256 --physical-replication=false --archive=false >"$OUT_DIR/nano-s1.cid"

CONFIG_PATH="$WORK_DIR/proxy-nano-soak.toml"
STATE_PATH="$WORK_DIR/handover_state.json"

python3 - "$CONFIG_PATH" "$STATE_PATH" "$PROXY_PORT" "$ADMIN_PORT" \
  "$S0_PG_PORT" "$S1_PG_PORT" "$NANO_USER" "$NANO_PASSWORD" "$NANO_DB" <<'PY'
import json
import sys

cfg_path, state_path, proxy_port, admin_port, s0_port, s1_port, user, pw, db = sys.argv[1:]
q = json.dumps
cfg = f"""listen_address = {q(f"127.0.0.1:{proxy_port}")}
admin_address = {q(f"127.0.0.1:{admin_port}")}
strict_config = true
tr_enabled = false
tr_mode = "none"
write_timeout_secs = 10

[pool]
acquire_timeout_secs = 5
test_on_acquire = true

[load_balancer]
read_strategy = "round_robin"
read_write_split = false

[health]
check_interval_secs = 2
check_timeout_secs = 2
failure_threshold = 3
success_threshold = 1
check_query = "SELECT 1"
user = {q(user)}
password = {q(pw)}
database = {q(db)}

[switchover]
max_hold_ms = 200
release_jitter_ms = 0

[sharding]
enabled = true
default_function = "hdb_slot_v1"
keyless_write = "refuse"
two_phase_commit = true
two_phase_commit_mode = "auto"
handover_state_path = {q(state_path)}
reference_broadcast_guc = true

[[sharding.shards]]
id = "s0"
primary = {q(f"127.0.0.1:{s0_port}")}
slot_ranges = [[0, 8191]]

[[sharding.shards]]
id = "s1"
primary = {q(f"127.0.0.1:{s1_port}")}
slot_ranges = [[8192, 16383]]

[[sharding.tables]]
name = "soak_items"
class = "sharded"
key_columns = [{{ name = "id", family = "integer" }}]

[[sharding.tables]]
name = "soak_ref"
class = "reference"

[[nodes]]
host = "127.0.0.1"
port = {int(s0_port)}
role = "primary"
weight = 100
enabled = true
name = "s0"

[[nodes]]
host = "127.0.0.1"
port = {int(s1_port)}
role = "primary"
weight = 100
enabled = true
name = "s1"
"""
with open(cfg_path, "w", encoding="utf-8") as fh:
    fh.write(cfg)
PY
chmod 600 "$CONFIG_PATH"

echo "== running handover soak (MOVES=$MOVES KILL_EVERY=$KILL_EVERY OUT_DIR=$OUT_DIR) =="
export BIN CONFIG_PATH STATE_PATH PROXY_PID_FILE OUT_DIR
export S0_PG_PORT S1_PG_PORT PROXY_PORT ADMIN_PORT
export NANO_USER NANO_PASSWORD NANO_DB
export MOVES KILL_EVERY SLOT_START SLOT_END

python3 - <<'PY' 2>&1 | tee "$OUT_DIR/soak.log"
import base64
import collections
import hashlib
import hmac
import json
import os
import pathlib
import secrets
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from typing import Optional
import urllib.error
import urllib.request

BIN = os.environ["BIN"]
CONFIG_PATH = os.environ["CONFIG_PATH"]
STATE_PATH = os.environ["STATE_PATH"]
PROXY_PID_FILE = pathlib.Path(os.environ["PROXY_PID_FILE"])
OUT_DIR = pathlib.Path(os.environ["OUT_DIR"])
S0_PORT = int(os.environ["S0_PG_PORT"])
S1_PORT = int(os.environ["S1_PG_PORT"])
PROXY_PORT = int(os.environ["PROXY_PORT"])
ADMIN_PORT = int(os.environ["ADMIN_PORT"])
DB_USER = os.environ["NANO_USER"]
DB_PASS = os.environ["NANO_PASSWORD"]
DB_NAME = os.environ["NANO_DB"]
MOVES = int(os.environ["MOVES"])
KILL_EVERY = int(os.environ["KILL_EVERY"])
SLOT_START = int(os.environ["SLOT_START"])
SLOT_END = int(os.environ["SLOT_END"])
MAX_HOLD_MS = 200
HOLD_VERIFY_SLEEP_S = 0.32

# ---------------------------------------------------------------- hdb_slot_v1
P1 = 0x9E3779B185EBCA87
P2 = 0xC2B2AE3D27D4EB4F
P3 = 0x165667B19E3779F9
P4 = 0x85EBCA77C2B2AE63
P5 = 0x27D4EB2F165667C5
M64 = 0xFFFFFFFFFFFFFFFF


def _rotl(x: int, r: int) -> int:
    return ((x << r) | (x >> (64 - r))) & M64


def _xxh64_round(acc: int, inp: int) -> int:
    return (_rotl((acc + (inp * P2)) & M64, 31) * P1) & M64


def _xxh64_merge(acc: int, val: int) -> int:
    return (((acc ^ _xxh64_round(0, val)) * P1) + P4) & M64


def xxh64(data: bytes, seed: int = 0) -> int:
    n = len(data)
    pos = 0
    if n >= 32:
        v1 = (seed + P1 + P2) & M64
        v2 = (seed + P2) & M64
        v3 = seed & M64
        v4 = (seed - P1) & M64
        while pos + 32 <= n:
            v1 = _xxh64_round(v1, struct.unpack_from("<Q", data, pos)[0])
            v2 = _xxh64_round(v2, struct.unpack_from("<Q", data, pos + 8)[0])
            v3 = _xxh64_round(v3, struct.unpack_from("<Q", data, pos + 16)[0])
            v4 = _xxh64_round(v4, struct.unpack_from("<Q", data, pos + 24)[0])
            pos += 32
        h = (_rotl(v1, 1) + _rotl(v2, 7) + _rotl(v3, 12) + _rotl(v4, 18)) & M64
        h = _xxh64_merge(h, v1)
        h = _xxh64_merge(h, v2)
        h = _xxh64_merge(h, v3)
        h = _xxh64_merge(h, v4)
    else:
        h = (seed + P5) & M64
    h = (h + n) & M64
    while pos + 8 <= n:
        h ^= _xxh64_round(0, struct.unpack_from("<Q", data, pos)[0])
        h = ((_rotl(h, 27) * P1) + P4) & M64
        pos += 8
    if pos + 4 <= n:
        h ^= (struct.unpack_from("<I", data, pos)[0] * P1) & M64
        h = ((_rotl(h, 23) * P2) + P3) & M64
        pos += 4
    while pos < n:
        h ^= (data[pos] * P5) & M64
        h = (_rotl(h, 11) * P1) & M64
        pos += 1
    h ^= h >> 33
    h = (h * P2) & M64
    h ^= h >> 29
    h = (h * P3) & M64
    h ^= h >> 32
    return h


def slot_for_int(v: int) -> int:
    return xxh64(b"\x02" + struct.pack(">q", v)) % 16384


def find_int_in_range(lo: int, hi: int, start: int = 1) -> tuple[int, int]:
    v = start
    while True:
        slot = slot_for_int(v)
        if lo <= slot <= hi:
            return v, slot
        v += 1


# ---------------------------------------------------------------- PG-wire client
def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("backend closed connection")
        buf.extend(chunk)
    return bytes(buf)


def recv_msg(sock: socket.socket) -> tuple[bytes, bytes]:
    tag = recv_exact(sock, 1)
    length = struct.unpack("!I", recv_exact(sock, 4))[0]
    return tag, recv_exact(sock, length - 4)


def parse_error(body: bytes) -> dict[str, str]:
    out: dict[str, str] = {}
    for part in body.split(b"\0"):
        if part:
            out[chr(part[0])] = part[1:].decode("utf-8", errors="replace")
    return out


class PgClient:
    """Minimal stdlib PG-wire v3 client supporting trust, cleartext, MD5, and SCRAM-SHA-256."""

    def __init__(self, port: int, timeout: float = 15.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)
        try:
            self._startup()
        except Exception:
            self.sock.close()
            raise

    def _send_password(self, payload: bytes) -> None:
        self.sock.sendall(b"p" + struct.pack("!I", len(payload) + 4) + payload)

    def _scram_sha256(self) -> None:
        c_nonce = base64.b64encode(os.urandom(18)).decode("ascii")
        client_first_bare = f"n=,r={c_nonce}"
        client_first = f"n,,{client_first_bare}".encode("utf-8")
        mech = b"SCRAM-SHA-256\0"
        body = mech + struct.pack("!i", len(client_first)) + client_first
        self._send_password(body)

        tag, rbody = recv_msg(self.sock)
        if tag == b"E":
            raise RuntimeError(f"SCRAM init failed: {parse_error(rbody)}")
        if tag != b"R" or struct.unpack("!I", rbody[:4])[0] != 11:
            raise RuntimeError(f"unexpected SCRAM continue message: {tag!r}")
        server_first = rbody[4:].decode("utf-8")
        kv = dict(item.split("=", 1) for item in server_first.split(","))
        s_nonce = kv["r"]
        if not s_nonce.startswith(c_nonce):
            raise RuntimeError("SCRAM server nonce mismatch")
        salt = base64.b64decode(kv["s"])
        iters = int(kv["i"])

        salted = hashlib.pbkdf2_hmac("sha256", DB_PASS.encode("utf-8"), salt, iters)
        client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
        stored_key = hashlib.sha256(client_key).digest()
        gs2_b64 = base64.b64encode(b"n,,").decode("ascii")
        client_final_wo_proof = f"c={gs2_b64},r={s_nonce}"
        auth_msg = f"{client_first_bare},{server_first},{client_final_wo_proof}".encode("utf-8")
        client_sig = hmac.new(stored_key, auth_msg, hashlib.sha256).digest()
        proof = bytes(a ^ b for a, b in zip(client_key, client_sig))
        proof_b64 = base64.b64encode(proof).decode("ascii")
        self._send_password(f"{client_final_wo_proof},p={proof_b64}".encode("utf-8"))

        tag, fbody = recv_msg(self.sock)
        if tag == b"E":
            raise RuntimeError(f"SCRAM final failed: {parse_error(fbody)}")
        if tag != b"R" or struct.unpack("!I", fbody[:4])[0] != 12:
            raise RuntimeError(f"unexpected SCRAM final message: {tag!r}")
        server_final = fbody[4:].decode("utf-8")
        fkv = dict(item.split("=", 1) for item in server_final.split(","))
        server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
        expected_sig = base64.b64encode(hmac.new(server_key, auth_msg, hashlib.sha256).digest()).decode("ascii")
        if fkv.get("v") != expected_sig:
            raise RuntimeError("SCRAM server signature mismatch")

    def _startup(self) -> None:
        params = (
            struct.pack("!I", 196608)
            + f"user\0{DB_USER}\0database\0{DB_NAME}\0\0".encode("utf-8")
        )
        self.sock.sendall(struct.pack("!I", len(params) + 4) + params)
        while True:
            tag, body = recv_msg(self.sock)
            if tag == b"R":
                auth = struct.unpack("!I", body[:4])[0]
                if auth == 0:
                    continue
                if auth == 3:
                    self._send_password(DB_PASS.encode("utf-8") + b"\0")
                elif auth == 5:
                    salt = body[4:8]
                    inner = hashlib.md5((DB_PASS + DB_USER).encode("utf-8")).hexdigest().encode("ascii")
                    outer = "md5" + hashlib.md5(inner + salt).hexdigest()
                    self._send_password(outer.encode("ascii") + b"\0")
                elif auth == 10:
                    mechs = [m.decode("ascii", errors="replace") for m in body[4:].split(b"\0") if m]
                    if "SCRAM-SHA-256" not in mechs:
                        raise RuntimeError(f"unsupported SASL mechanisms: {mechs}")
                    self._scram_sha256()
                else:
                    raise RuntimeError(f"unsupported auth code: {auth}")
            elif tag == b"E":
                raise RuntimeError(f"startup error: {parse_error(body)}")
            elif tag == b"Z":
                return

    def query(self, sql: str) -> dict:
        payload = sql.encode("utf-8") + b"\0"
        self.sock.sendall(b"Q" + struct.pack("!I", len(payload) + 4) + payload)
        rows: list[list[Optional[str]]] = []
        errors: list[dict[str, str]] = []
        tags: list[str] = []
        while True:
            tag, body = recv_msg(self.sock)
            if tag == b"D":
                ncols = struct.unpack("!H", body[:2])[0]
                at = 2
                row: list[Optional[str]] = []
                for _ in range(ncols):
                    size = struct.unpack("!i", body[at:at + 4])[0]
                    at += 4
                    if size < 0:
                        row.append(None)
                    else:
                        row.append(body[at:at + size].decode("utf-8", errors="replace"))
                        at += size
                rows.append(row)
            elif tag == b"C":
                tags.append(body.rstrip(b"\0").decode("utf-8", errors="replace"))
            elif tag == b"E":
                errors.append(parse_error(body))
            elif tag == b"Z":
                break
        return {
            "rows": rows,
            "errors": errors,
            "tags": tags,
            "sqlstate": errors[0].get("C") if errors else None,
        }

    def close(self) -> None:
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def run_sql(port: int, sql: str, timeout: float = 15.0) -> dict:
    cli = None
    try:
        cli = PgClient(port, timeout=timeout)
        return cli.query(sql)
    except (OSError, ConnectionError, RuntimeError, TimeoutError) as exc:
        return {"rows": [], "errors": [{"M": str(exc)}], "tags": [], "sqlstate": "connection"}
    finally:
        if cli is not None:
            cli.close()


# ---------------------------------------------------------------- Admin HTTP
def admin_get(path: str) -> tuple[int, str]:
    with urllib.request.urlopen(f"http://127.0.0.1:{ADMIN_PORT}{path}", timeout=5) as resp:
        return resp.status, resp.read().decode("utf-8", errors="replace")


def admin_get_json(path: str) -> dict:
    _, raw = admin_get(path)
    return json.loads(raw)


def admin_post(path: str, payload: dict) -> tuple[int, dict]:
    req = urllib.request.Request(
        f"http://127.0.0.1:{ADMIN_PORT}{path}",
        method="POST",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, json.loads(raw or "null")
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        return err.code, json.loads(raw or "null")


def wait_until(pred, timeout_s: float, desc: str, step_s: float = 0.2):
    deadline = time.monotonic() + timeout_s
    last_err = None
    while time.monotonic() < deadline:
        try:
            val = pred()
            if val:
                return val
        except Exception as exc:  # noqa: BLE001
            last_err = exc
        time.sleep(step_s)
    raise RuntimeError(f"timed out waiting for {desc} (last={last_err!r})")


def start_proxy(log_file) -> subprocess.Popen:
    proc = subprocess.Popen(
        [BIN, "--config", CONFIG_PATH],
        stdout=log_file,
        stderr=log_file,
    )
    PROXY_PID_FILE.write_text(str(proc.pid), encoding="utf-8")

    def _ready() -> bool:
        if proc.poll() is not None:
            raise RuntimeError(f"proxy exited early with code {proc.returncode}")
        code, _ = admin_get("/health")
        return code == 200

    wait_until(_ready, 30.0, "proxy /health")
    wait_until(lambda: admin_get_json("/api/sharding/status").get("enabled") is True, 10.0, "sharding enabled")
    return proc


def stop_proxy(proc: subprocess.Popen, sig: int = signal.SIGTERM) -> None:
    if proc.poll() is not None:
        return
    os.kill(proc.pid, sig)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def fetch_prometheus() -> str:
    _, raw = admin_get("/metrics/prometheus")
    if raw.lstrip().startswith("{"):
        parsed = json.loads(raw)
        return parsed.get("text", raw)
    return raw


def parse_prom_metric(text: str, name: str) -> Optional[float]:
    for line in text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    return None


def main() -> int:
    moving_id, moving_slot = find_int_in_range(SLOT_START, SLOT_END, start=1)
    disjoint_id, disjoint_slot = find_int_in_range(8192, 16383, start=1)
    print(f"keys: moving_id={moving_id} (slot={moving_slot}), disjoint_id={disjoint_id} (slot={disjoint_slot})")

    print("waiting for HeliosDB-Nano shards...")
    wait_until(lambda: not run_sql(S0_PORT, "SELECT 1", timeout=3.0)["errors"], 60.0, "nano s0 SELECT 1")
    wait_until(lambda: not run_sql(S1_PORT, "SELECT 1", timeout=3.0)["errors"], 60.0, "nano s1 SELECT 1")

    for name, port in (("s0", S0_PORT), ("s1", S1_PORT)):
        r1 = run_sql(port, "CREATE TABLE IF NOT EXISTS soak_items (id INT NOT NULL, write_id BIGINT PRIMARY KEY, shard_label TEXT NOT NULL)")
        if r1["errors"]:
            raise RuntimeError(f"create soak_items on {name} failed: {r1['errors']}")
        r2 = run_sql(port, "CREATE TABLE IF NOT EXISTS soak_ref (code TEXT PRIMARY KEY, note TEXT NOT NULL)")
        if r2["errors"]:
            raise RuntimeError(f"create soak_ref on {name} failed: {r2['errors']}")

    proxy_log = (OUT_DIR / "proxy.log").open("a+", encoding="utf-8")
    summary: dict = {
        "moves_requested": MOVES,
        "kill_every": KILL_EVERY,
        "slot_range": [SLOT_START, SLOT_END],
        "moving_id": moving_id,
        "moving_slot": moving_slot,
        "disjoint_id": disjoint_id,
        "disjoint_slot": disjoint_slot,
        "finalized_moves": 0,
        "aborted_moves": 0,
        "kills": 0,
        "post_kill_hold_persisted": 0,
        "post_kill_no_fallback": 0,
        "disjoint_writes_ok": 0,
        "moving_writes_acked": 0,
        "recovery_writes_ok": 0,
        "failures": [],
    }
    failures: list[str] = summary["failures"]
    acked_ids: set[int] = set()
    acked_lock = threading.Lock()
    next_wid = 0

    def alloc_wid() -> int:
        nonlocal next_wid
        next_wid += 1
        return next_wid

    def record_ack(wid: int) -> None:
        with acked_lock:
            acked_ids.add(wid)

    def spawn_writer(key_id: int, wid: int, label: str, timeout_s: float = 15.0) -> tuple[threading.Thread, dict]:
        box: dict = {"wid": wid, "res": None, "elapsed_ms": None}

        def _work() -> None:
            t0 = time.monotonic()
            res = run_sql(
                PROXY_PORT,
                f"INSERT INTO soak_items (id, write_id, shard_label) VALUES ({key_id}, {wid}, '{label}')",
                timeout=timeout_s,
            )
            box["elapsed_ms"] = round((time.monotonic() - t0) * 1000, 1)
            box["res"] = res
            if not res["errors"] and res["tags"]:
                record_ack(wid)

        th = threading.Thread(target=_work, daemon=True)
        th.start()
        return th, box

    proc = start_proxy(proxy_log)
    try:
        cfg_info = admin_get_json("/config")
        ignored = cfg_info.get("ignored_config_keys", [])
        if ignored:
            failures.append(f"ignored_config_keys non-empty: {ignored}")

        init_status = admin_get_json("/api/sharding/status")
        summary["backend_engine"] = init_status.get("backend_engine")
        summary["two_phase_commit_mode"] = init_status.get("two_phase_commit_mode")
        if init_status.get("backend_engine") != "heliosdb-nano":
            failures.append(f"expected backend_engine=heliosdb-nano, got {init_status.get('backend_engine')!r}")
        if init_status.get("two_phase_commit_mode") != "auto_1pc_nano":
            failures.append(f"expected two_phase_commit_mode=auto_1pc_nano, got {init_status.get('two_phase_commit_mode')!r}")

        # Exercise reference table broadcast write (HD003-safe path on Nano).
        ref_res = run_sql(PROXY_PORT, "INSERT INTO soak_ref (code, note) VALUES ('init', 'ok') ON CONFLICT (code) DO NOTHING")
        if ref_res["errors"]:
            failures.append(f"reference broadcast insert failed: {ref_res['errors']}")
        else:
            s0_ref = run_sql(S0_PORT, "SELECT count(*) FROM soak_ref WHERE code = 'init'")
            s1_ref = run_sql(S1_PORT, "SELECT count(*) FROM soak_ref WHERE code = 'init'")
            if s0_ref["rows"] != [["1"]] or s1_ref["rows"] != [["1"]]:
                failures.append(f"reference row missing on shard: s0={s0_ref} s1={s1_ref}")

        cur_owner = "s0"
        prev_gen = 0
        prev_ver = int(init_status.get("version", 1))

        for m in range(1, MOVES + 1):
            next_owner = "s1" if cur_owner == "s0" else "s0"
            should_kill = KILL_EVERY > 0 and (m % KILL_EVERY == 0)
            should_abort = (m % 5 == 4) or (should_kill and ((m // KILL_EVERY) % 2 == 0))

            sc, prep = admin_post(
                "/api/sharding/map",
                {
                    "action": "prepare_handover",
                    "from_shard": cur_owner,
                    "to_shard": next_owner,
                    "start_slot": SLOT_START,
                    "end_slot": SLOT_END,
                    "reason": f"soak-move-{m}",
                },
            )
            if sc != 200 or not prep.get("ok"):
                failures.append(f"move {m}: prepare_handover failed ({sc}): {prep}")
                break

            sc, held = admin_post(
                "/api/sharding/map",
                {
                    "action": "begin_handover",
                    "shard_id": cur_owner,
                    "start_slot": SLOT_START,
                    "end_slot": SLOT_END,
                },
            )
            gen = held.get("generation") if isinstance(held, dict) else None
            if sc != 200 or not held.get("ok") or not isinstance(gen, int) or gen <= prev_gen:
                failures.append(f"move {m}: begin_handover failed ({sc}): {held} (prev_gen={prev_gen})")
                break
            prev_gen = gen

            # Concurrent writers: one targeting the moving slot, one targeting a disjoint slot.
            moving_wid = alloc_wid()
            disjoint_wid = alloc_wid()
            m_th, m_box = spawn_writer(moving_id, moving_wid, f"m{m}")
            d_th, d_box = spawn_writer(disjoint_id, disjoint_wid, f"d{m}")

            d_th.join(timeout=8.0)
            if d_th.is_alive() or not d_box["res"] or d_box["res"]["errors"]:
                failures.append(f"move {m}: disjoint write blocked or failed: {d_box}")
            else:
                summary["disjoint_writes_ok"] += 1

            # Wait past switchover.max_hold_ms to verify hold does not fall back.
            time.sleep(HOLD_VERIFY_SLEEP_S)
            if not m_th.is_alive():
                failures.append(f"move {m}: moving write finished prematurely before completion/abort: {m_box}")

            if should_kill:
                summary["kills"] += 1
                stop_proxy(proc, signal.SIGKILL)
                m_th.join(timeout=5.0)
                proxy_log.write(f"\n--- soak restart after SIGKILL on move {m} (gen={gen}) ---\n")
                proxy_log.flush()
                proc = start_proxy(proxy_log)

                st_after = admin_get_json("/api/sharding/status")
                hs = st_after.get("handover_state", {})
                active = hs.get("active", []) if isinstance(hs, dict) else []
                matching = [
                    r for r in active
                    if r.get("phase") == "holding"
                    and r.get("generation", 0) >= gen
                    and (
                        r.get("range", {}).get("start") == SLOT_START
                        and r.get("range", {}).get("end") == SLOT_END
                    )
                ]
                if hs.get("active_count", 0) >= 1 and matching:
                    summary["post_kill_hold_persisted"] += 1
                else:
                    failures.append(f"move {m}: hold did not persist after SIGKILL+restart: {hs}")

                pk_wid = alloc_wid()
                m_th, m_box = spawn_writer(moving_id, pk_wid, f"pk{m}")
                time.sleep(HOLD_VERIFY_SLEEP_S)
                if m_th.is_alive():
                    summary["post_kill_no_fallback"] += 1
                else:
                    failures.append(f"move {m}: post-restart write fell back past max_hold_ms: {m_box}")

            if should_abort:
                sc, fin = admin_post(
                    "/api/sharding/map",
                    {
                        "action": "abort_handover",
                        "start_slot": SLOT_START,
                        "end_slot": SLOT_END,
                        "generation": gen,
                        "reason": f"soak-abort-{m}",
                    },
                )
                if sc != 200 or not fin.get("ok"):
                    failures.append(f"move {m}: abort_handover failed ({sc}): {fin}")
                    break
                summary["aborted_moves"] += 1
            else:
                sc, fin = admin_post(
                    "/api/sharding/map",
                    {
                        "action": "complete_move",
                        "from_shard": cur_owner,
                        "to_shard": next_owner,
                        "start_slot": SLOT_START,
                        "end_slot": SLOT_END,
                    },
                )
                new_ver = fin.get("version") if isinstance(fin, dict) else None
                if sc != 200 or not fin.get("ok") or not isinstance(new_ver, int) or new_ver <= prev_ver:
                    failures.append(f"move {m}: complete_move failed ({sc}): {fin} (prev_ver={prev_ver})")
                    break
                prev_ver = new_ver
                cur_owner = next_owner
                summary["finalized_moves"] += 1

            m_th.join(timeout=12.0)
            if m_th.is_alive():
                failures.append(f"move {m}: held write hung after {'abort' if should_abort else 'complete'}")
            elif m_box["res"] and not m_box["res"]["errors"]:
                summary["moving_writes_acked"] += 1
            else:
                failures.append(f"move {m}: held write failed after {'abort' if should_abort else 'complete'}: {m_box}")

            # Verify fresh writer recovery after move resolution.
            rec_wid = alloc_wid()
            rec_res = run_sql(
                PROXY_PORT,
                f"INSERT INTO soak_items (id, write_id, shard_label) VALUES ({moving_id}, {rec_wid}, 'r{m}')",
                timeout=10.0,
            )
            if rec_res["errors"]:
                failures.append(f"move {m}: recovery write failed: {rec_res['errors']}")
            else:
                record_ack(rec_wid)
                summary["recovery_writes_ok"] += 1

            if m % 10 == 0 or m == MOVES:
                print(
                    f"  progress {m}/{MOVES}: finalized={summary['finalized_moves']} "
                    f"aborted={summary['aborted_moves']} kills={summary['kills']} "
                    f"acked={len(acked_ids)} failures={len(failures)}"
                )

        # Direct durability / uniqueness audit across both Nano shards.
        seen_counts: collections.Counter[int] = collections.Counter()
        for label, port in (("s0", S0_PORT), ("s1", S1_PORT)):
            res = run_sql(port, "SELECT write_id FROM soak_items", timeout=30.0)
            if res["errors"]:
                failures.append(f"audit query on {label} failed: {res['errors']}")
                continue
            for row in res["rows"]:
                seen_counts[int(row[0])] += 1

        lost = sorted(wid for wid in acked_ids if seen_counts[wid] == 0)
        dups = sorted(wid for wid in acked_ids if seen_counts[wid] > 1)
        summary["acked_total"] = len(acked_ids)
        summary["rows_on_shards_total"] = sum(seen_counts.values())
        summary["lost_acked_writes"] = len(lost)
        summary["duplicate_acked_writes"] = len(dups)
        if lost:
            failures.append(f"lost acknowledged writes: {lost[:10]} (total={len(lost)})")
        if dups:
            failures.append(f"duplicate acknowledged writes: {dups[:10]} (total={len(dups)})")

        # Capture /api/sharding/status and /metrics/prometheus.
        final_status = admin_get_json("/api/sharding/status")
        (OUT_DIR / "status.json").write_text(json.dumps(final_status, indent=2) + "\n", encoding="utf-8")
        hs = final_status.get("handover_state", {})
        if hs.get("active_count", -1) != 0:
            failures.append(f"expected 0 active handovers at end, got {hs.get('active_count')}")
        if hs.get("durable") is not True:
            failures.append(f"expected handover_state.durable=true, got {hs.get('durable')!r}")

        prom_text = fetch_prometheus()
        (OUT_DIR / "metrics.prom").write_text(prom_text, encoding="utf-8")
        required_metrics = [
            "helios_shard_handover_holds_total",
            "helios_shard_handover_finalized_total",
            "helios_shard_handover_aborts_total",
            "helios_shard_handover_generation",
            'helios_shard_retries_total{code="HD001"}',
            'helios_shard_retries_total{code="HD002"}',
            'helios_shard_retries_total{code="HD003"}',
        ]
        present_metrics = {}
        for metric in required_metrics:
            val = parse_prom_metric(prom_text, metric)
            present_metrics[metric] = val
            if val is None:
                failures.append(f"missing prometheus metric: {metric}")
        summary["metrics"] = present_metrics
    finally:
        stop_proxy(proc, signal.SIGTERM)
        proxy_log.close()

    summary["passed"] = len(failures) == 0
    (OUT_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    if failures:
        print(f"FAIL ({len(failures)} issues):")
        for f in failures:
            print(f"  - {f}")
        print(f"OUT_DIR={OUT_DIR}")
        return 1
    print(
        f"PASS: moves={MOVES} finalized={summary['finalized_moves']} "
        f"aborted={summary['aborted_moves']} kills={summary['kills']} "
        f"acked={summary['acked_total']} lost=0 duplicates=0 OUT_DIR={OUT_DIR}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
PY
