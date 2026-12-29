#!/usr/bin/env bash
# Live multi-driver sharding verification harness (zero host package installs).
#
# Starts two disposable PostgreSQL 18.4 containers over --network host on free
# loopback ports (or connects to HELIOS_SHARD_PG_URLS), starts <proxy-binary>
# with sharding + strict 2PC + durable 2PC journal + [http_gateway] enabled,
# creates (items, people, kinds, autos), and runs containerized driver suites:
#   - python (python:3.12-slim): psycopg 3 + asyncpg (+ raw OID-0 binary text param)
#   - go     (golang:1.23):      pgx/v5
#   - node   (node:22-slim):     @neondatabase/serverless via [http_gateway] POST /sql
#   - java   (eclipse-temurin:21): pgjdbc (Statement, PreparedStatement, CopyManager)
#
# Usage:
#   scripts/regress/sharding-real-drivers.sh <proxy-binary>
#
# Environment variables:
#   HELIOS_PG_IMAGE      PostgreSQL image (default: postgres:18.4-bookworm)
#   HELIOS_SHARD_PG_URLS Optional comma-separated pair of PG URLs:
#                        postgres://user[:pass]@host:port[/db],postgres://user[:pass]@host:port[/db]
#   DRIVERS              Comma-separated subset of python,go,node,java (default: python,go,node,java)
#   PYTHON_IMAGE         Python driver container image (default: python:3.12-slim)
#   GO_IMAGE             Go driver container image (default: golang:1.23)
#   NODE_IMAGE           Node driver container image (default: node:22-slim)
#   JAVA_IMAGE           Java driver container image (default: eclipse-temurin:21)
#   PGJDBC_VERSION       org.postgresql:postgresql version (default: 42.7.5)
#   OUT_DIR              Directory for summary.json and per-driver logs (default: new private mktemp dir)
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

PG_IMAGE="${HELIOS_PG_IMAGE:-postgres:18.4-bookworm}"
PYTHON_IMAGE="${PYTHON_IMAGE:-python:3.12-slim}"
GO_IMAGE="${GO_IMAGE:-golang:1.23}"
NODE_IMAGE="${NODE_IMAGE:-node:22-slim}"
JAVA_IMAGE="${JAVA_IMAGE:-eclipse-temurin:21}"
PGJDBC_VERSION="${PGJDBC_VERSION:-42.7.5}"
DRIVERS="${DRIVERS:-python,go,node,java}"

WORK_DIR="$(hdb_mktemp_dir "real-drivers-work-")"
if [ -n "${OUT_DIR:-}" ]; then
  hdb_ensure_private_dir "$OUT_DIR"
else
  OUT_DIR="$(mktemp -d "${HDB_PRIV_TMP}/real-drivers.XXXXXX")"
  chmod 700 "$OUT_DIR"
fi

JOURNAL_DIR="$WORK_DIR/2pc_journal"
mkdir -p -m 700 "$JOURNAL_DIR"
chmod 700 "$JOURNAL_DIR"

RUN_ID="$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
GW_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
C_S0="hdb-drv-s0-${RUN_ID}"
C_S1="hdb-drv-s1-${RUN_ID}"
STARTED_PG=0
PROXY_PID=""

cleanup() {
  local rc=$?
  set +e
  if [ -n "$PROXY_PID" ] && kill -0 "$PROXY_PID" 2>/dev/null; then
    kill -TERM "$PROXY_PID" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "$PROXY_PID" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
  fi
  if [ "$STARTED_PG" = "1" ]; then
    if docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$C_S0"; then
      docker logs "$C_S0" >"$OUT_DIR/pg-s0.log" 2>&1 || true
      docker rm -f "$C_S0" >/dev/null 2>&1 || true
    fi
    if docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$C_S1"; then
      docker logs "$C_S1" >"$OUT_DIR/pg-s1.log" 2>&1 || true
      docker rm -f "$C_S1" >/dev/null 2>&1 || true
    fi
  fi
  hdb_cleanup_tmp
  exit "$rc"
}
trap cleanup EXIT INT TERM

read -r FREE_S0 FREE_S1 PROXY_PORT ADMIN_PORT GW_PORT < <(
  python3 - <<'PY'
import socket

socks = []
ports = []
try:
    while len(ports) < 5:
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

if [ -n "${HELIOS_SHARD_PG_URLS:-}" ]; then
  mapfile -t _PG_PARTS < <(
    python3 - "$HELIOS_SHARD_PG_URLS" <<'PY'
import sys
import urllib.parse

raw = sys.argv[1].strip()
parts = [p.strip() for p in raw.split(",") if p.strip()]
if len(parts) != 2:
    raise SystemExit("HELIOS_SHARD_PG_URLS must contain exactly 2 comma-separated postgres URLs")
u0, u1 = (urllib.parse.urlparse(p) for p in parts)
for idx, u in enumerate((u0, u1)):
    if u.scheme not in ("postgres", "postgresql"):
        raise SystemExit(f"invalid URL scheme in shard {idx}: {u.scheme!r}")
    if not u.hostname or not u.port:
        raise SystemExit(f"shard {idx} URL must include host and port")
user = urllib.parse.unquote(u0.username or "postgres")
pw = urllib.parse.unquote(u0.password or "")
db = (u0.path.lstrip("/") or "postgres")
for val in (u0.hostname, str(u0.port), u1.hostname, str(u1.port), user, pw, db):
    print(val)
PY
  )
  if [ "${#_PG_PARTS[@]}" -ne 7 ]; then
    echo "error: failed to parse HELIOS_SHARD_PG_URLS" >&2
    exit 2
  fi
  S0_HOST="${_PG_PARTS[0]}"
  S0_PORT="${_PG_PARTS[1]}"
  S1_HOST="${_PG_PARTS[2]}"
  S1_PORT="${_PG_PARTS[3]}"
  PG_USER="${_PG_PARTS[4]}"
  PG_PASS="${_PG_PARTS[5]}"
  PG_DB="${_PG_PARTS[6]}"
  echo "== using external PostgreSQL shards: ${S0_HOST}:${S0_PORT}, ${S1_HOST}:${S1_PORT} =="
else
  STARTED_PG=1
  S0_HOST="127.0.0.1"
  S1_HOST="127.0.0.1"
  S0_PORT="$FREE_S0"
  S1_PORT="$FREE_S1"
  PG_USER="postgres"
  PG_PASS=""
  PG_DB="postgres"
  echo "== starting disposable PostgreSQL shards ($PG_IMAGE) =="
  docker run -d --network host --name "$C_S0" \
    -e "POSTGRES_USER=$PG_USER" \
    -e "POSTGRES_DB=$PG_DB" \
    -e "POSTGRES_HOST_AUTH_METHOD=trust" \
    -e "POSTGRES_INITDB_ARGS=--auth-host=trust --auth-local=trust" \
    "$PG_IMAGE" \
    -p "$S0_PORT" -c listen_addresses=127.0.0.1 -c unix_socket_directories= \
    -c max_prepared_transactions=64 -c max_connections=100 \
    -c fsync=off -c full_page_writes=off >"$OUT_DIR/pg-s0.cid"

  docker run -d --network host --name "$C_S1" \
    -e "POSTGRES_USER=$PG_USER" \
    -e "POSTGRES_DB=$PG_DB" \
    -e "POSTGRES_HOST_AUTH_METHOD=trust" \
    -e "POSTGRES_INITDB_ARGS=--auth-host=trust --auth-local=trust" \
    "$PG_IMAGE" \
    -p "$S1_PORT" -c listen_addresses=127.0.0.1 -c unix_socket_directories= \
    -c max_prepared_transactions=64 -c max_connections=100 \
    -c fsync=off -c full_page_writes=off >"$OUT_DIR/pg-s1.cid"
fi

# Deterministic slot keys computed with hdb_slot_v1 (XXH64 seed=0 mod 16384).
read -r S0_ID S0_ID_2 S1_ID S1_ID_2 S0_TEXT S1_TEXT S0_UUID S1_UUID < <(
  python3 - <<'PY'
import struct
import uuid

P1 = 0x9E3779B185EBCA87
P2 = 0xC2B2AE3D27D4EB4F
P3 = 0x165667B19E3779F9
P4 = 0x85EBCA77C2B2AE63
P5 = 0x27D4EB2F165667C5
M64 = 0xFFFFFFFFFFFFFFFF


def _rotl(x: int, r: int) -> int:
    return ((x << r) | (x >> (64 - r))) & M64


def _round(acc: int, inp: int) -> int:
    return (_rotl((acc + (inp * P2)) & M64, 31) * P1) & M64


def _merge(acc: int, val: int) -> int:
    return (((acc ^ _round(0, val)) * P1) + P4) & M64


def xxh64(data: bytes, seed: int = 0) -> int:
    n = len(data)
    pos = 0
    if n >= 32:
        v1 = (seed + P1 + P2) & M64
        v2 = (seed + P2) & M64
        v3 = seed & M64
        v4 = (seed - P1) & M64
        while pos + 32 <= n:
            v1 = _round(v1, struct.unpack_from("<Q", data, pos)[0])
            v2 = _round(v2, struct.unpack_from("<Q", data, pos + 8)[0])
            v3 = _round(v3, struct.unpack_from("<Q", data, pos + 16)[0])
            v4 = _round(v4, struct.unpack_from("<Q", data, pos + 24)[0])
            pos += 32
        h = (_rotl(v1, 1) + _rotl(v2, 7) + _rotl(v3, 12) + _rotl(v4, 18)) & M64
        h = _merge(h, v1)
        h = _merge(h, v2)
        h = _merge(h, v3)
        h = _merge(h, v4)
    else:
        h = (seed + P5) & M64
    h = (h + n) & M64
    while pos + 8 <= n:
        h ^= _round(0, struct.unpack_from("<Q", data, pos)[0])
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


def slot_int(v: int) -> int:
    return xxh64(b"\x02" + struct.pack(">q", v)) % 16384


def slot_text(s: str) -> int:
    b = s.encode("utf-8")
    return xxh64(b"\x05" + struct.pack(">I", len(b)) + b) % 16384


def slot_uuid(u: str) -> int:
    return xxh64(b"\x0a" + uuid.UUID(u).bytes) % 16384


s0_ints = []
s1_ints = []
i = 1
while len(s0_ints) < 2 or len(s1_ints) < 2:
    sl = slot_int(i)
    if sl < 8192 and len(s0_ints) < 2:
        s0_ints.append(i)
    elif sl >= 8192 and len(s1_ints) < 2:
        s1_ints.append(i)
    i += 1

s0_text = next(f"t{k}" for k in range(1, 5000) if slot_text(f"t{k}") < 8192)
s1_text = next(f"t{k}" for k in range(1, 5000) if slot_text(f"t{k}") >= 8192)

s0_uuid = None
s1_uuid = None
for k in range(1, 5000):
    u = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"hdb-auto-{k}"))
    sl = slot_uuid(u)
    if sl < 8192 and s0_uuid is None:
        s0_uuid = u
    elif sl >= 8192 and s1_uuid is None:
        s1_uuid = u
    if s0_uuid and s1_uuid:
        break

print(s0_ints[0], s0_ints[1], s1_ints[0], s1_ints[1], s0_text, s1_text, s0_uuid, s1_uuid)
PY
)

CONFIG_PATH="$WORK_DIR/proxy-real-drivers.toml"
python3 - "$CONFIG_PATH" "$JOURNAL_DIR" "$PROXY_PORT" "$ADMIN_PORT" "$GW_PORT" "$GW_TOKEN" \
  "$S0_HOST" "$S0_PORT" "$S1_HOST" "$S1_PORT" "$PG_USER" "$PG_PASS" "$PG_DB" <<'PY'
import json
import sys

(
    cfg_path, journal_dir, proxy_port, admin_port, gw_port, gw_token,
    s0_host, s0_port, s1_host, s1_port, user, pw, db,
) = sys.argv[1:]
q = json.dumps
pw_line_health = f"password = {q(pw)}\n" if pw else ""
pw_line_gw = f"backend_password = {q(pw)}\n" if pw else ""

cfg = f"""listen_address = {q(f"127.0.0.1:{proxy_port}")}
admin_address = {q(f"127.0.0.1:{admin_port}")}
strict_config = true
tr_enabled = false
tr_mode = "none"
write_timeout_secs = 10

[http_gateway]
enabled = true
listen_address = {q(f"127.0.0.1:{gw_port}")}
backend_host = "127.0.0.1"
backend_port = {int(proxy_port)}
backend_user = {q(user)}
{pw_line_gw}backend_database = {q(db)}
auth_token = {q(gw_token)}

[pool]
acquire_timeout_secs = 5
test_on_acquire = true

[load_balancer]
read_strategy = "round_robin"
read_write_split = false

[health]
check_interval_secs = 5
check_timeout_secs = 3
failure_threshold = 3
success_threshold = 2
check_query = "SELECT 1"
user = {q(user)}
{pw_line_health}database = {q(db)}

[sharding]
enabled = true
default_function = "hdb_slot_v1"
keyless_write = "refuse"
two_phase_commit = true
two_phase_commit_mode = "on"
two_phase_journal_dir = {q(journal_dir)}
reference_broadcast_guc = true

[[sharding.shards]]
id = "s0"
primary = {q(f"{s0_host}:{s0_port}")}
slot_ranges = [[0, 8191]]

[[sharding.shards]]
id = "s1"
primary = {q(f"{s1_host}:{s1_port}")}
slot_ranges = [[8192, 16383]]

[[sharding.tables]]
name = "items"
class = "sharded"
key_columns = [{{ name = "id", family = "integer" }}]

[[sharding.tables]]
name = "people"
class = "sharded"
key_columns = [{{ name = "k", family = "text" }}]

[[sharding.tables]]
name = "autos"
class = "sharded"
key_columns = [{{ name = "id", family = "auto" }}]

[[sharding.tables]]
name = "kinds"
class = "reference"

[[nodes]]
host = {q(s0_host)}
port = {int(s0_port)}
role = "primary"
weight = 100
enabled = true
name = "s0"

[[nodes]]
host = {q(s1_host)}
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

echo "== waiting for PostgreSQL shards and initializing schema =="
python3 - "$S0_HOST" "$S0_PORT" "$S1_HOST" "$S1_PORT" "$PG_USER" "$PG_PASS" "$PG_DB" <<'PY'
import base64
import hashlib
import hmac
import os
import socket
import struct
import sys
import time

s0_host, s0_port, s1_host, s1_port, user, pw, db = sys.argv[1:]
s0_port = int(s0_port)
s1_port = int(s1_port)


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        c = sock.recv(n - len(buf))
        if not c:
            raise ConnectionError("eof")
        buf.extend(c)
    return bytes(buf)


def recv_msg(sock):
    tag = recv_exact(sock, 1)
    ln = struct.unpack("!I", recv_exact(sock, 4))[0]
    return tag, recv_exact(sock, ln - 4)


def exec_sql(host, port, sql):
    with socket.create_connection((host, port), timeout=5) as sock:
        params = struct.pack("!I", 196608) + f"user\0{user}\0database\0{db}\0\0".encode()
        sock.sendall(struct.pack("!I", len(params) + 4) + params)
        while True:
            tag, body = recv_msg(sock)
            if tag == b"R":
                code = struct.unpack("!I", body[:4])[0]
                if code == 0:
                    continue
                if code == 3:
                    p = pw.encode() + b"\0"
                    sock.sendall(b"p" + struct.pack("!I", len(p) + 4) + p)
                elif code == 5:
                    salt = body[4:8]
                    inner = hashlib.md5((pw + user).encode()).hexdigest().encode()
                    outer = ("md5" + hashlib.md5(inner + salt).hexdigest()).encode() + b"\0"
                    sock.sendall(b"p" + struct.pack("!I", len(outer) + 4) + outer)
                elif code == 10:
                    cn = base64.b64encode(os.urandom(18)).decode()
                    cfb = f"n=,r={cn}"
                    cf = f"n,,{cfb}".encode()
                    b = b"SCRAM-SHA-256\0" + struct.pack("!i", len(cf)) + cf
                    sock.sendall(b"p" + struct.pack("!I", len(b) + 4) + b)
                    t2, b2 = recv_msg(sock)
                    if t2 != b"R" or struct.unpack("!I", b2[:4])[0] != 11:
                        raise RuntimeError(f"SCRAM continue failed: {t2!r}")
                    sf = b2[4:].decode()
                    kv = dict(i.split("=", 1) for i in sf.split(","))
                    sp = hashlib.pbkdf2_hmac("sha256", pw.encode(), base64.b64decode(kv["s"]), int(kv["i"]))
                    ck = hmac.new(sp, b"Client Key", hashlib.sha256).digest()
                    sk = hashlib.sha256(ck).digest()
                    cfw = f"c={base64.b64encode(b'n,,').decode()},r={kv['r']}"
                    am = f"{cfb},{sf},{cfw}".encode()
                    cs = hmac.new(sk, am, hashlib.sha256).digest()
                    pf = base64.b64encode(bytes(a ^ b_ for a, b_ in zip(ck, cs))).decode()
                    fin = f"{cfw},p={pf}".encode()
                    sock.sendall(b"p" + struct.pack("!I", len(fin) + 4) + fin)
                else:
                    raise RuntimeError(f"unsupported auth code {code}")
            elif tag == b"E":
                raise RuntimeError(f"startup error: {body!r}")
            elif tag == b"Z":
                break
        q = sql.encode() + b"\0"
        sock.sendall(b"Q" + struct.pack("!I", len(q) + 4) + q)
        errs = []
        while True:
            tag, body = recv_msg(sock)
            if tag == b"E":
                errs.append(body.decode(errors="replace"))
            elif tag == b"Z":
                break
        sock.sendall(b"X" + struct.pack("!I", 4))
        if errs:
            raise RuntimeError(f"SQL failed on {host}:{port}: {errs}")


ddl = """
DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS people;
DROP TABLE IF EXISTS kinds;
DROP TABLE IF EXISTS autos;
CREATE TABLE items (id int PRIMARY KEY, grp int, amt int, note text);
CREATE TABLE people (k text PRIMARY KEY, n int, note text);
CREATE TABLE kinds (id int PRIMARY KEY, label text);
CREATE TABLE autos (id uuid PRIMARY KEY, v int);
"""

for label, host, port in (("s0", s0_host, s0_port), ("s1", s1_host, s1_port)):
    deadline = time.monotonic() + 60
    last = None
    while time.monotonic() < deadline:
        try:
            exec_sql(host, port, "SELECT 1")
            break
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(0.3)
    else:
        raise RuntimeError(f"shard {label} never became ready: {last!r}")
    exec_sql(host, port, ddl)
    print(f"  initialized schema on {label} ({host}:{port})")
PY

echo "== starting proxy ($BIN) =="
"$BIN" --config "$CONFIG_PATH" >"$OUT_DIR/proxy.log" 2>&1 &
PROXY_PID=$!

python3 - "$ADMIN_PORT" "$GW_PORT" "$PROXY_PID" <<'PY'
import json
import os
import sys
import time
import urllib.request

admin_port, gw_port, pid = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
deadline = time.monotonic() + 30
while time.monotonic() < deadline:
    try:
        os.kill(pid, 0)
    except OSError as exc:
        raise RuntimeError(f"proxy died during startup: {exc}") from exc
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{admin_port}/health", timeout=2) as r1:
            if r1.status != 200:
                time.sleep(0.2)
                continue
        with urllib.request.urlopen(f"http://127.0.0.1:{admin_port}/api/sharding/status", timeout=2) as r2:
            st = json.loads(r2.read())
            if st.get("enabled") is not True:
                time.sleep(0.2)
                continue
        with urllib.request.urlopen(f"http://127.0.0.1:{gw_port}/health", timeout=2) as r3:
            if r3.status == 200:
                break
    except Exception:  # noqa: BLE001
        time.sleep(0.2)
else:
    raise RuntimeError("proxy/http_gateway never became ready")

with urllib.request.urlopen(f"http://127.0.0.1:{admin_port}/config", timeout=2) as r:
    ignored = json.loads(r.read()).get("ignored_config_keys", [])
if ignored:
    raise RuntimeError(f"proxy reported ignored_config_keys: {ignored}")
print("  proxy + http_gateway ready (ignored_config_keys=[])")
PY

# Reset tables between driver suites so every driver starts from a clean slate.
reset_tables() {
  python3 - "$S0_HOST" "$S0_PORT" "$S1_HOST" "$S1_PORT" "$PG_USER" "$PG_PASS" "$PG_DB" <<'PY'
import base64, hashlib, hmac, os, socket, struct, sys

s0_host, s0_port, s1_host, s1_port, user, pw, db = sys.argv[1:]

def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        c = sock.recv(n - len(buf))
        if not c:
            raise ConnectionError("eof")
        buf.extend(c)
    return bytes(buf)

def recv_msg(sock):
    tag = recv_exact(sock, 1)
    ln = struct.unpack("!I", recv_exact(sock, 4))[0]
    return tag, recv_exact(sock, ln - 4)

def trunc(host, port):
    with socket.create_connection((host, int(port)), timeout=5) as sock:
        params = struct.pack("!I", 196608) + f"user\0{user}\0database\0{db}\0\0".encode()
        sock.sendall(struct.pack("!I", len(params) + 4) + params)
        while True:
            tag, body = recv_msg(sock)
            if tag == b"R":
                code = struct.unpack("!I", body[:4])[0]
                if code == 0:
                    continue
                if code == 3:
                    p = pw.encode() + b"\0"
                    sock.sendall(b"p" + struct.pack("!I", len(p) + 4) + p)
                elif code == 5:
                    salt = body[4:8]
                    inner = hashlib.md5((pw + user).encode()).hexdigest().encode()
                    outer = ("md5" + hashlib.md5(inner + salt).hexdigest()).encode() + b"\0"
                    sock.sendall(b"p" + struct.pack("!I", len(outer) + 4) + outer)
                elif code == 10:
                    cn = base64.b64encode(os.urandom(18)).decode()
                    cfb = f"n=,r={cn}"
                    cf = f"n,,{cfb}".encode()
                    b = b"SCRAM-SHA-256\0" + struct.pack("!i", len(cf)) + cf
                    sock.sendall(b"p" + struct.pack("!I", len(b) + 4) + b)
                    t2, b2 = recv_msg(sock)
                    if t2 != b"R" or struct.unpack("!I", b2[:4])[0] != 11:
                        raise RuntimeError(f"SCRAM continue failed: {t2!r}")
                    sf = b2[4:].decode()
                    kv = dict(i.split("=", 1) for i in sf.split(","))
                    sp = hashlib.pbkdf2_hmac("sha256", pw.encode(), base64.b64decode(kv["s"]), int(kv["i"]))
                    ck = hmac.new(sp, b"Client Key", hashlib.sha256).digest()
                    sk = hashlib.sha256(ck).digest()
                    cfw = f"c={base64.b64encode(b'n,,').decode()},r={kv['r']}"
                    am = f"{cfb},{sf},{cfw}".encode()
                    cs = hmac.new(sk, am, hashlib.sha256).digest()
                    pf = base64.b64encode(bytes(a ^ b_ for a, b_ in zip(ck, cs))).decode()
                    fin = f"{cfw},p={pf}".encode()
                    sock.sendall(b"p" + struct.pack("!I", len(fin) + 4) + fin)
                else:
                    raise RuntimeError(f"unsupported auth code {code}")
            elif tag == b"E":
                raise RuntimeError(f"startup error: {body!r}")
            elif tag == b"Z":
                break
        q = b"TRUNCATE items, people, kinds, autos;\0"
        sock.sendall(b"Q" + struct.pack("!I", len(q) + 4) + q)
        while True:
            tag, body = recv_msg(sock)
            if tag == b"E":
                raise RuntimeError(f"TRUNCATE failed on {host}:{port}: {body!r}")
            if tag == b"Z":
                break
        sock.sendall(b"X" + struct.pack("!I", 4))

trunc(s0_host, s0_port)
trunc(s1_host, s1_port)
PY
}

# Build PG URI for containerized drivers (always targeting proxy on 127.0.0.1).
PROXY_URL="$(python3 - "$PG_USER" "$PG_PASS" "$PROXY_PORT" "$PG_DB" <<'PY'
import sys, urllib.parse
u, p, port, db = sys.argv[1:]
auth = urllib.parse.quote(u, safe="")
if p:
    auth += ":" + urllib.parse.quote(p, safe="")
print(f"postgres://{auth}@127.0.0.1:{port}/{urllib.parse.quote(db, safe='')}")
PY
)"

# ---------------------------------------------------------------- Driver sources
mkdir -p -m 700 "$WORK_DIR/py-driver" "$WORK_DIR/go-driver" "$WORK_DIR/node-driver" "$WORK_DIR/java-driver"

cat >"$WORK_DIR/py-driver/run_drivers.py" <<'PY'
import asyncio
import base64
import hashlib
import hmac
import io
import json
import os
import socket
import struct
import sys

import asyncpg
import psycopg

PROXY_URL = os.environ["PROXY_URL"]
PG_HOST = "127.0.0.1"
PG_PORT = int(os.environ["PROXY_PORT"])
PG_USER = os.environ["PG_USER"]
PG_PASS = os.environ["PG_PASS"]
PG_DB = os.environ["PG_DB"]
S0_ID = int(os.environ["S0_ID"])
S0_ID_2 = int(os.environ["S0_ID_2"])
S1_ID = int(os.environ["S1_ID"])
S1_ID_2 = int(os.environ["S1_ID_2"])
S0_TEXT = os.environ["S0_TEXT"]
S1_TEXT = os.environ["S1_TEXT"]
S0_UUID = os.environ["S0_UUID"]
S1_UUID = os.environ["S1_UUID"]

REFUSALS = [
    ("count_distinct", "SELECT COUNT(DISTINCT grp) FROM items"),
    ("window", "SELECT id, row_number() OVER (ORDER BY id) FROM items"),
    ("union", "SELECT grp FROM items UNION SELECT grp FROM items"),
    ("copy_to_stdout", "COPY (SELECT id FROM items) TO STDOUT"),
    ("ref_left_join_sharded", "SELECT k.label, i.note FROM kinds k LEFT JOIN items i ON i.grp = k.id"),
]


def check_undeclared_binary_text_param():
    """Send raw PG-wire Parse(OID=0) + Bind(format=binary) for a text shard key."""
    def recv_exact(sock, n):
        buf = bytearray()
        while len(buf) < n:
            c = sock.recv(n - len(buf))
            if not c:
                raise ConnectionError("eof")
            buf.extend(c)
        return bytes(buf)

    def recv_msg(sock):
        tag = recv_exact(sock, 1)
        ln = struct.unpack("!I", recv_exact(sock, 4))[0]
        return tag, recv_exact(sock, ln - 4)

    def send_msg(sock, tag: bytes, body: bytes):
        sock.sendall(tag + struct.pack("!I", len(body) + 4) + body)

    with socket.create_connection((PG_HOST, PG_PORT), timeout=10) as sock:
        params = struct.pack("!I", 196608) + f"user\0{PG_USER}\0database\0{PG_DB}\0\0".encode()
        sock.sendall(struct.pack("!I", len(params) + 4) + params)
        while True:
            tag, body = recv_msg(sock)
            if tag == b"R":
                code = struct.unpack("!I", body[:4])[0]
                if code == 0:
                    continue
                if code == 3:
                    send_msg(sock, b"p", PG_PASS.encode() + b"\0")
                elif code == 5:
                    salt = body[4:8]
                    inner = hashlib.md5((PG_PASS + PG_USER).encode()).hexdigest().encode()
                    outer = ("md5" + hashlib.md5(inner + salt).hexdigest()).encode() + b"\0"
                    send_msg(sock, b"p", outer)
                elif code == 10:
                    cn = base64.b64encode(os.urandom(18)).decode()
                    cfb = f"n=,r={cn}"
                    cf = f"n,,{cfb}".encode()
                    send_msg(sock, b"p", b"SCRAM-SHA-256\0" + struct.pack("!i", len(cf)) + cf)
                    _, b2 = recv_msg(sock)
                    sf = b2[4:].decode()
                    kv = dict(i.split("=", 1) for i in sf.split(","))
                    sp = hashlib.pbkdf2_hmac("sha256", PG_PASS.encode(), base64.b64decode(kv["s"]), int(kv["i"]))
                    ck = hmac.new(sp, b"Client Key", hashlib.sha256).digest()
                    sk = hashlib.sha256(ck).digest()
                    cfw = f"c={base64.b64encode(b'n,,').decode()},r={kv['r']}"
                    am = f"{cfb},{sf},{cfw}".encode()
                    cs = hmac.new(sk, am, hashlib.sha256).digest()
                    pf = base64.b64encode(bytes(a ^ b_ for a, b_ in zip(ck, cs))).decode()
                    send_msg(sock, b"p", f"{cfw},p={pf}".encode())
            elif tag == b"E":
                raise RuntimeError(f"auth failed: {body!r}")
            elif tag == b"Z":
                break

        val = S0_TEXT.encode("utf-8")
        # Parse with 1 undeclared param (OID = 0).
        parse_body = b"\0" + b"SELECT k, note FROM people WHERE k = $1\0" + struct.pack("!HI", 1, 0)
        # Bind with param format = 1 (binary), result format = 0 (text).
        bind_body = (
            b"\0\0"
            + struct.pack("!HH", 1, 1)
            + struct.pack("!Hi", 1, len(val)) + val
            + struct.pack("!H", 0)
        )
        send_msg(sock, b"P", parse_body)
        send_msg(sock, b"B", bind_body)
        send_msg(sock, b"E", b"\0" + struct.pack("!I", 0))
        send_msg(sock, b"S", b"")

        rows = []
        errs = []
        while True:
            tag, body = recv_msg(sock)
            if tag == b"D":
                ncols = struct.unpack("!H", body[:2])[0]
                at = 2
                row = []
                for _ in range(ncols):
                    sz = struct.unpack("!i", body[at:at + 4])[0]
                    at += 4
                    row.append(None if sz < 0 else body[at:at + sz].decode("utf-8"))
                    if sz > 0:
                        at += sz
                rows.append(row)
            elif tag == b"E":
                errs.append(body.decode(errors="replace"))
            elif tag == b"Z":
                break
        send_msg(sock, b"X", b"")
        if errs:
            raise RuntimeError(f"undeclared binary text param error: {errs}")
        assert rows == [[S0_TEXT, "py_bin_text"]], f"unexpected rows: {rows}"


def run_psycopg():
    results = {}
    with psycopg.connect(PROXY_URL, autocommit=True) as conn:
        # Simple protocol query.
        with psycopg.ClientCursor(conn) as cur:
            cur.execute(
                f"INSERT INTO items (id, grp, amt, note) VALUES ({S0_ID}, 1, 10, 's0'), ({S1_ID}, 1, 20, 's1') RETURNING id"
            )
            ret = sorted(r[0] for r in cur.fetchall())
            assert ret == sorted([S0_ID, S1_ID]), f"multi-row returning mismatch: {ret}"
            results["simple_multirow_returning"] = "ok"

            cur.execute(
                f"INSERT INTO items (id, grp, amt, note) VALUES ({S0_ID}, 1, 99, 'dup'), ({S1_ID_2}, 2, 30, 'new') ON CONFLICT (id) DO NOTHING"
            )
            results["multirow_on_conflict"] = "ok"

        # Extended + prepared statements + binary params.
        with conn.cursor(binary=True) as cur:
            cur.execute("INSERT INTO people (k, n, note) VALUES (%s, %s, %s)", (S0_TEXT, 1, "py_bin_text"), prepare=True)
            cur.execute("INSERT INTO people (k, n, note) VALUES (%s, %s, %s)", (S1_TEXT, 2, "py_bin_text_s1"), prepare=True)
            cur.execute("SELECT k, n, note FROM people WHERE k = %s", (S0_TEXT,), prepare=True)
            assert cur.fetchone() == (S0_TEXT, 1, "py_bin_text")
            cur.execute("SELECT k, n, note FROM people WHERE k = %s", (S1_TEXT,), prepare=True)
            assert cur.fetchone() == (S1_TEXT, 2, "py_bin_text_s1")
            results["prepared_binary"] = "ok"

        # Raw undeclared binary text param (OID 0).
        check_undeclared_binary_text_param()
        results["undeclared_binary_text_param"] = "ok"

        # autos table (family = auto, UUID key).
        with conn.cursor() as cur:
            cur.execute("INSERT INTO autos (id, v) VALUES (%s, %s)", (S0_UUID, 7))
            cur.execute("INSERT INTO autos (id, v) VALUES (%s, %s)", (S1_UUID, 8))
            cur.execute("SELECT v FROM autos WHERE id = %s", (S0_UUID,))
            assert cur.fetchone()[0] == 7
            results["autos_uuid"] = "ok"

        # Reference table write count + RETURNING.
        with conn.cursor() as cur:
            cur.execute("INSERT INTO kinds (id, label) VALUES (1, 'alpha') RETURNING id, label")
            assert cur.rowcount == 1
            assert cur.fetchone() == (1, "alpha")
            results["reference_write_returning"] = "ok"

        # COPY FROM STDIN (sharded).
        with conn.cursor() as cur:
            with cur.copy("COPY items (id, grp, amt, note) FROM STDIN") as cp:
                cp.write_row((S0_ID_2, 2, 40, "copy_s0"))
            cur.execute("SELECT amt FROM items WHERE id = %s", (S0_ID_2,))
            assert cur.fetchone()[0] == 40
            results["copy_sharded"] = "ok"

        # COPY FROM STDIN (reference): verify either broadcast ok or documented 0A000 refusal.
        try:
            with conn.cursor() as cur:
                with cur.copy("COPY kinds (id, label) FROM STDIN") as cp:
                    cp.write_row((2, "beta"))
            results["copy_reference"] = "ok (accepted)"
        except psycopg.Error as exc:
            if exc.sqlstate == "0A000":
                results["copy_reference"] = "ok (refused 0A000)"
            else:
                raise

        # Scatter ORDER BY / GROUP BY / FETCH FIRST.
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM items ORDER BY id ASC")
            ids = [r[0] for r in cur.fetchall()]
            assert ids == sorted([S0_ID, S0_ID_2, S1_ID, S1_ID_2]), f"scatter order mismatch: {ids}"

            cur.execute("SELECT grp, SUM(amt) FROM items GROUP BY grp ORDER BY grp ASC")
            grp_rows = [(r[0], int(r[1])) for r in cur.fetchall()]
            assert grp_rows == [(1, 30), (2, 70)], f"scatter group mismatch: {grp_rows}"

            cur.execute("SELECT id FROM items ORDER BY id ASC FETCH FIRST 2 ROWS ONLY")
            assert len(cur.fetchall()) == 2
            results["scatter_order_group_fetch"] = "ok"

        # Explicit tx with SET LOCAL + cross-shard 2PC commit.
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("SET LOCAL statement_timeout = '5s'")
                cur.execute("UPDATE items SET amt = amt + 5 WHERE id = %s", (S0_ID,))
                cur.execute("UPDATE items SET amt = amt + 5 WHERE id = %s", (S1_ID,))
        with conn.cursor() as cur:
            cur.execute("SELECT amt FROM items WHERE id = %s", (S0_ID,))
            assert cur.fetchone()[0] == 15
            cur.execute("SELECT amt FROM items WHERE id = %s", (S1_ID,))
            assert cur.fetchone()[0] == 25
            results["explicit_tx_set_local_2pc"] = "ok"

        # SET LOCAL helios.shard.
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("SET LOCAL helios.shard = 's0'")
                cur.execute("SELECT count(*) FROM items")
                s0_cnt = cur.fetchone()[0]
                assert s0_cnt == 2, f"expected 2 rows on s0, got {s0_cnt}"
                cur.execute("RESET helios.shard")
            results["set_local_helios_shard"] = "ok"

        # Documented 0A000 refusals.
        for name, sql in REFUSALS:
            try:
                with conn.cursor() as cur:
                    cur.execute(sql)
                    cur.fetchall()
                raise AssertionError(f"expected 0A000 refusal for {name}: {sql}")
            except psycopg.Error as exc:
                assert exc.sqlstate == "0A000", f"{name}: expected 0A000, got {exc.sqlstate}: {exc}"
                results[f"refusal_{name}"] = "ok (0A000)"

        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute("DECLARE c CURSOR FOR SELECT id FROM items")
            raise AssertionError("expected 0A000 refusal for declare_cursor")
        except psycopg.Error as exc:
            assert exc.sqlstate == "0A000", f"declare_cursor: expected 0A000, got {exc.sqlstate}: {exc}"
            results["refusal_declare_cursor"] = "ok (0A000)"

    return results


async def run_asyncpg():
    results = {}
    conn = await asyncpg.connect(PROXY_URL)
    try:
        # Clean state for asyncpg portion using single-key deletes.
        for item_id in (S0_ID, S0_ID_2, S1_ID, S1_ID_2):
            await conn.execute("DELETE FROM items WHERE id = $1", item_id)
        for pk in (S0_TEXT, S1_TEXT):
            await conn.execute("DELETE FROM people WHERE k = $1", pk)
        for kind_id in (1, 2):
            await conn.execute("DELETE FROM kinds WHERE id = $1", kind_id)

        # Simple + multi-row insert + RETURNING.
        rows = await conn.fetch(
            f"INSERT INTO items (id, grp, amt, note) VALUES ({S0_ID}, 1, 10, 'a0'), ({S1_ID}, 1, 20, 'a1') RETURNING id"
        )
        assert sorted(r["id"] for r in rows) == sorted([S0_ID, S1_ID])
        await conn.execute(
            f"INSERT INTO items (id, grp, amt, note) VALUES ({S0_ID}, 1, 99, 'dup'), ({S1_ID_2}, 2, 30, 'a2') ON CONFLICT (id) DO NOTHING"
        )
        results["multirow_returning_on_conflict"] = "ok"

        # Prepared + binary params (asyncpg uses binary extended protocol by default).
        stmt_ins = await conn.prepare("INSERT INTO people (k, n, note) VALUES ($1, $2, $3)")
        await stmt_ins.fetch(S0_TEXT, 1, "apg_s0")
        await stmt_ins.fetch(S1_TEXT, 2, "apg_s1")
        stmt_sel = await conn.prepare("SELECT k, note FROM people WHERE k = $1")
        r = await stmt_sel.fetchrow(S0_TEXT)
        assert r["k"] == S0_TEXT and r["note"] == "apg_s0"
        results["prepared_binary"] = "ok"

        # Reference write RETURNING.
        kr = await conn.fetchrow("INSERT INTO kinds (id, label) VALUES (1, 'alpha') RETURNING id, label")
        assert kr["id"] == 1 and kr["label"] == "alpha"
        results["reference_write_returning"] = "ok"

        # COPY FROM STDIN (sharded).
        await conn.copy_records_to_table("items", records=[(S0_ID_2, 2, 40, "apg_cp")], columns=["id", "grp", "amt", "note"])
        assert await conn.fetchval("SELECT amt FROM items WHERE id = $1", S0_ID_2) == 40
        results["copy_sharded"] = "ok"

        # COPY FROM STDIN (reference).
        try:
            await conn.copy_records_to_table("kinds", records=[(2, "beta")], columns=["id", "label"])
            results["copy_reference"] = "ok (accepted)"
        except asyncpg.PostgresError as exc:
            if exc.sqlstate == "0A000":
                results["copy_reference"] = "ok (refused 0A000)"
            else:
                raise

        # Scatter ORDER BY / GROUP BY / FETCH FIRST.
        ids = [r["id"] for r in await conn.fetch("SELECT id FROM items ORDER BY id ASC")]
        assert ids == sorted([S0_ID, S0_ID_2, S1_ID, S1_ID_2])
        grps = [(r["grp"], int(r["s"])) for r in await conn.fetch("SELECT grp, SUM(amt) AS s FROM items GROUP BY grp ORDER BY grp ASC")]
        assert grps == [(1, 30), (2, 70)]
        assert len(await conn.fetch("SELECT id FROM items ORDER BY id ASC FETCH FIRST 2 ROWS ONLY")) == 2
        results["scatter_order_group_fetch"] = "ok"

        # Explicit tx with SET LOCAL + SET LOCAL helios.shard.
        async with conn.transaction():
            await conn.execute("SET LOCAL statement_timeout = '5s'")
            await conn.execute("UPDATE items SET amt = amt + 1 WHERE id = $1", S0_ID)
            await conn.execute("UPDATE items SET amt = amt + 1 WHERE id = $1", S1_ID)
        async with conn.transaction():
            await conn.execute("SET LOCAL helios.shard = 's0'")
            assert await conn.fetchval("SELECT count(*) FROM items") == 2
            await conn.execute("RESET helios.shard")
        results["tx_set_local_helios_shard"] = "ok"

        # Documented 0A000 refusals.
        for name, sql in REFUSALS:
            try:
                await conn.fetch(sql)
                raise AssertionError(f"expected 0A000 refusal for {name}: {sql}")
            except asyncpg.PostgresError as exc:
                assert exc.sqlstate == "0A000", f"{name}: expected 0A000, got {exc.sqlstate}: {exc}"
                results[f"refusal_{name}"] = "ok (0A000)"

        try:
            async with conn.transaction():
                await conn.execute("DECLARE c CURSOR FOR SELECT id FROM items")
            raise AssertionError("expected 0A000 refusal for declare_cursor")
        except asyncpg.PostgresError as exc:
            assert exc.sqlstate == "0A000", f"declare_cursor: expected 0A000, got {exc.sqlstate}: {exc}"
            results["refusal_declare_cursor"] = "ok (0A000)"
    finally:
        await conn.close()
    return results


def main():
    report = {
        "psycopg": run_psycopg(),
        "asyncpg": asyncio.run(run_asyncpg()),
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
PY

cat >"$WORK_DIR/go-driver/go.mod" <<'GOMOD'
module hdb-sharding-driver-test

go 1.23
GOMOD

cat >"$WORK_DIR/go-driver/main.go" <<'GO'
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func mustEnv(k string) string {
	v := os.Getenv(k)
	if v == "" {
		panic("missing env " + k)
	}
	return v
}

func mustInt(k string) int32 {
	v, err := strconv.Atoi(mustEnv(k))
	if err != nil {
		panic(err)
	}
	return int32(v)
}

func assertEq[T comparable](label string, got, want T) {
	if got != want {
		panic(fmt.Sprintf("%s: got %v, want %v", label, got, want))
	}
}

func checkRefusal(ctx context.Context, conn *pgx.Conn, name, sql string) string {
	_, err := conn.Exec(ctx, sql)
	if err == nil {
		panic(fmt.Sprintf("refusal %s: expected 0A000 error, got nil", name))
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "0A000" {
		panic(fmt.Sprintf("refusal %s: expected SQLSTATE 0A000, got %v", name, err))
	}
	return "ok (0A000)"
}

func main() {
	ctx := context.Background()
	url := mustEnv("PROXY_URL")
	s0ID := mustInt("S0_ID")
	s0ID2 := mustInt("S0_ID_2")
	s1ID := mustInt("S1_ID")
	s1ID2 := mustInt("S1_ID_2")
	s0Text := mustEnv("S0_TEXT")
	s1Text := mustEnv("S1_TEXT")

	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		panic(err)
	}
	defer conn.Close(ctx)

	results := map[string]string{}

	// Simple protocol multi-row insert with RETURNING + ON CONFLICT.
	rows, err := conn.Query(
		ctx,
		fmt.Sprintf("INSERT INTO items (id, grp, amt, note) VALUES (%d, 1, 10, 'g0'), (%d, 1, 20, 'g1') RETURNING id", s0ID, s1ID),
		pgx.QueryExecModeSimpleProtocol,
	)
	if err != nil {
		panic(err)
	}
	var gotIDs []int
	for rows.Next() {
		var id int32
		if err := rows.Scan(&id); err != nil {
			panic(err)
		}
		gotIDs = append(gotIDs, int(id))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		panic(err)
	}
	wantIDs := []int{int(s0ID), int(s1ID)}
	sort.Ints(gotIDs)
	sort.Ints(wantIDs)
	assertEq("simple_multirow_returning_len", len(gotIDs), 2)
	assertEq("simple_multirow_returning_0", gotIDs[0], wantIDs[0])
	assertEq("simple_multirow_returning_1", gotIDs[1], wantIDs[1])

	if _, err := conn.Exec(
		ctx,
		fmt.Sprintf("INSERT INTO items (id, grp, amt, note) VALUES (%d, 1, 99, 'dup'), (%d, 2, 30, 'g2') ON CONFLICT (id) DO NOTHING", s0ID, s1ID2),
		pgx.QueryExecModeSimpleProtocol,
	); err != nil {
		panic(err)
	}
	results["simple_multirow_returning_on_conflict"] = "ok"

	// Prepared / extended + binary params & binary result format.
	if _, err := conn.Exec(ctx, "INSERT INTO people (k, n, note) VALUES ($1, $2, $3)", s0Text, int32(1), "go_bin"); err != nil {
		panic(err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO people (k, n, note) VALUES ($1, $2, $3)", s1Text, int32(2), "go_bin_s1"); err != nil {
		panic(err)
	}
	var kGot, noteGot string
	var nGot int32
	if err := conn.QueryRow(
		ctx,
		"SELECT k, n, note FROM people WHERE k = $1",
		pgx.QueryResultFormats{pgx.BinaryFormatCode},
		s0Text,
	).Scan(&kGot, &nGot, &noteGot); err != nil {
		panic(err)
	}
	assertEq("binary_k", kGot, s0Text)
	assertEq("binary_n", nGot, int32(1))
	assertEq("binary_note", noteGot, "go_bin")
	results["prepared_binary"] = "ok"

	// Single-shard pgx.Batch.
	b := &pgx.Batch{}
	b.Queue("SELECT note FROM people WHERE k = $1", s0Text)
	b.Queue("SELECT n FROM people WHERE k = $1", s0Text)
	br := conn.SendBatch(ctx, b)
	var bNote string
	var bN int32
	if err := br.QueryRow().Scan(&bNote); err != nil {
		panic(err)
	}
	if err := br.QueryRow().Scan(&bN); err != nil {
		panic(err)
	}
	if err := br.Close(); err != nil {
		panic(err)
	}
	assertEq("batch_note", bNote, "go_bin")
	assertEq("batch_n", bN, int32(1))
	results["batch"] = "ok"

	// Reference write with RETURNING.
	var kindID int32
	var kindLabel string
	if err := conn.QueryRow(ctx, "INSERT INTO kinds (id, label) VALUES (1, 'alpha') RETURNING id, label").Scan(&kindID, &kindLabel); err != nil {
		panic(err)
	}
	assertEq("ref_id", kindID, int32(1))
	assertEq("ref_label", kindLabel, "alpha")
	results["reference_write_returning"] = "ok"

	// CopyFrom (sharded).
	_, err = conn.CopyFrom(
		ctx,
		pgx.Identifier{"items"},
		[]string{"id", "grp", "amt", "note"},
		pgx.CopyFromRows([][]any{{s0ID2, int32(2), int32(40), "go_cp"}}),
	)
	if err != nil {
		panic(err)
	}
	var cpAmt int32
	if err := conn.QueryRow(ctx, "SELECT amt FROM items WHERE id = $1", s0ID2).Scan(&cpAmt); err != nil {
		panic(err)
	}
	assertEq("copy_amt", cpAmt, int32(40))
	results["copy_sharded"] = "ok"

	// CopyFrom (reference).
	_, err = conn.CopyFrom(
		ctx,
		pgx.Identifier{"kinds"},
		[]string{"id", "label"},
		pgx.CopyFromRows([][]any{{int32(2), "beta"}}),
	)
	if err == nil {
		results["copy_reference"] = "ok (accepted)"
	} else {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "0A000" {
			results["copy_reference"] = "ok (refused 0A000)"
		} else {
			panic(err)
		}
	}

	// Scatter ORDER BY / GROUP BY / FETCH FIRST.
	var sSum int64
	if err := conn.QueryRow(ctx, "SELECT SUM(amt) FROM items WHERE grp = 2").Scan(&sSum); err != nil {
		panic(err)
	}
	assertEq("scatter_sum", sSum, int64(70))
	fRows, err := conn.Query(ctx, "SELECT id FROM items ORDER BY id ASC FETCH FIRST 2 ROWS ONLY")
	if err != nil {
		panic(err)
	}
	fCount := 0
	for fRows.Next() {
		fCount++
	}
	fRows.Close()
	assertEq("scatter_fetch_first", fCount, 2)
	results["scatter_order_group_fetch"] = "ok"

	// Explicit tx with SET LOCAL + cross-shard 2PC commit & rollback.
	tx, err := conn.Begin(ctx)
	if err != nil {
		panic(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '5s'"); err != nil {
		panic(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE items SET amt = amt + 3 WHERE id = $1", s0ID); err != nil {
		panic(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE items SET amt = amt + 3 WHERE id = $1", s1ID); err != nil {
		panic(err)
	}
	if err := tx.Commit(ctx); err != nil {
		panic(err)
	}
	var a0, a1 int32
	if err := conn.QueryRow(ctx, "SELECT amt FROM items WHERE id = $1", s0ID).Scan(&a0); err != nil {
		panic(err)
	}
	if err := conn.QueryRow(ctx, "SELECT amt FROM items WHERE id = $1", s1ID).Scan(&a1); err != nil {
		panic(err)
	}
	assertEq("2pc_s0", a0, int32(13))
	assertEq("2pc_s1", a1, int32(23))
	results["explicit_tx_2pc"] = "ok"

	tx2, err := conn.Begin(ctx)
	if err != nil {
		panic(err)
	}
	if _, err := tx2.Exec(ctx, "SET LOCAL helios.shard = 's0'"); err != nil {
		panic(err)
	}
	var s0Cnt int64
	if err := tx2.QueryRow(ctx, "SELECT count(*) FROM items").Scan(&s0Cnt); err != nil {
		panic(err)
	}
	assertEq("set_local_helios_shard", s0Cnt, int64(2))
	if err := tx2.Rollback(ctx); err != nil {
		panic(err)
	}
	results["set_local_helios_shard"] = "ok"

	// Documented 0A000 refusals.
	results["refusal_count_distinct"] = checkRefusal(ctx, conn, "count_distinct", "SELECT COUNT(DISTINCT grp) FROM items")
	results["refusal_window"] = checkRefusal(ctx, conn, "window", "SELECT id, row_number() OVER (ORDER BY id) FROM items")
	results["refusal_union"] = checkRefusal(ctx, conn, "union", "SELECT grp FROM items UNION SELECT grp FROM items")
	results["refusal_copy_to_stdout"] = checkRefusal(ctx, conn, "copy_to_stdout", "COPY (SELECT id FROM items) TO STDOUT")
	results["refusal_ref_left_join_sharded"] = checkRefusal(ctx, conn, "ref_left_join_sharded", "SELECT k.label, i.note FROM kinds k LEFT JOIN items i ON i.grp = k.id")

	tx3, err := conn.Begin(ctx)
	if err != nil {
		panic(err)
	}
	_, cErr := tx3.Exec(ctx, "DECLARE c CURSOR FOR SELECT id FROM items")
	_ = tx3.Rollback(ctx)
	var pgErr *pgconn.PgError
	if !errors.As(cErr, &pgErr) || pgErr.Code != "0A000" {
		panic(fmt.Sprintf("refusal declare_cursor: expected 0A000, got %v", cErr))
	}
	results["refusal_declare_cursor"] = "ok (0A000)"

	enc, _ := json.MarshalIndent(results, "", "  ")
	fmt.Println(string(enc))
}
GO

cat >"$WORK_DIR/node-driver/test_neon.mjs" <<'JS'
import { neon, neonConfig } from "@neondatabase/serverless";

const gwUrl = process.env.GW_URL;
const gwToken = process.env.GW_TOKEN;
const proxyUrl = process.env.PROXY_URL;
const s0ID = Number(process.env.S0_ID);
const s1ID = Number(process.env.S1_ID);
const s1ID2 = Number(process.env.S1_ID_2);

neonConfig.fetchEndpoint = gwUrl;
neonConfig.fetchFunction = (_url, init = {}) => {
  const headers = new Headers(init.headers || {});
  headers.set("Authorization", `Bearer ${gwToken}`);
  return fetch(gwUrl, { ...init, headers });
};

const sql = neon(proxyUrl);
const results = {};

// Point write & point read (parameterized).
await sql.query("INSERT INTO items (id, grp, amt, note) VALUES ($1, $2, $3, $4)", [s0ID, 1, 10, "n0"]);
await sql.query("INSERT INTO items (id, grp, amt, note) VALUES ($1, $2, $3, $4)", [s1ID, 1, 20, "n1"]);
const pRead = await sql.query("SELECT id, amt, note FROM items WHERE id = $1", [s0ID]);
if (pRead.length !== 1 || Number(pRead[0].amt) !== 10 || pRead[0].note !== "n0") {
  throw new Error(`point read mismatch: ${JSON.stringify(pRead)}`);
}
results.point_read_write = "ok";

// Multi-row insert across s0 + s1.
await sql.query(
  `INSERT INTO items (id, grp, amt, note) VALUES (${s0ID}, 1, 99, 'dup'), (${s1ID2}, 2, 30, 'n2') ON CONFLICT (id) DO NOTHING`,
);
results.multirow_insert = "ok";

// Scatter read (ORDER BY / GROUP BY).
const sRead = await sql.query("SELECT id FROM items ORDER BY id ASC");
const gotIds = sRead.map((r) => Number(r.id));
const wantIds = [s0ID, s1ID, s1ID2].sort((a, b) => a - b);
if (JSON.stringify(gotIds) !== JSON.stringify(wantIds)) {
  throw new Error(`scatter order mismatch: got=${JSON.stringify(gotIds)} want=${JSON.stringify(wantIds)}`);
}
results.scatter_read = "ok";

// Reference table write.
const refRows = await sql.query("INSERT INTO kinds (id, label) VALUES (1, 'alpha') RETURNING id, label");
if (refRows.length !== 1 || Number(refRows[0].id) !== 1 || refRows[0].label !== "alpha") {
  throw new Error(`reference write mismatch: ${JSON.stringify(refRows)}`);
}
results.reference_write = "ok";

// Documented 0A000 refusals surfaced through HTTP gateway.
const refusals = [
  ["count_distinct", "SELECT COUNT(DISTINCT grp) FROM items"],
  ["window", "SELECT id, row_number() OVER (ORDER BY id) FROM items"],
  ["union", "SELECT grp FROM items UNION SELECT grp FROM items"],
  ["ref_left_join_sharded", "SELECT k.label, i.note FROM kinds k LEFT JOIN items i ON i.grp = k.id"],
];
for (const [name, q] of refusals) {
  let gotCode = null;
  try {
    await sql.query(q);
  } catch (err) {
    gotCode = err && err.code ? String(err.code) : String(err);
  }
  if (gotCode !== "0A000") {
    throw new Error(`refusal ${name}: expected 0A000, got ${gotCode}`);
  }
  results[`refusal_${name}`] = "ok (0A000)";
}

console.log(JSON.stringify(results, null, 2));
JS

cat >"$WORK_DIR/java-driver/ShardingDriverTest.java" <<'JAVA'
import java.io.StringReader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyManager;

public class ShardingDriverTest {
    private static String env(String k) {
        String v = System.getenv(k);
        if (v == null || v.isEmpty()) {
            throw new IllegalStateException("missing env " + k);
        }
        return v;
    }

    private static void checkEq(String label, Object got, Object want) {
        if (!String.valueOf(got).equals(String.valueOf(want))) {
            throw new AssertionError(label + ": got=" + got + " want=" + want);
        }
    }

    private static String checkRefusal(Connection conn, String name, String sql) {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
            throw new AssertionError("expected 0A000 for " + name);
        } catch (SQLException ex) {
            if (!"0A000".equals(ex.getSQLState())) {
                throw new AssertionError(
                    "expected 0A000 for " + name + ", got " + ex.getSQLState() + ": " + ex.getMessage(), ex);
            }
            return "ok (0A000)";
        }
    }

    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        String port = env("PROXY_PORT");
        String user = env("PG_USER");
        String pass = System.getenv().getOrDefault("PG_PASS", "");
        String db = env("PG_DB");
        int s0Id = Integer.parseInt(env("S0_ID"));
        int s0Id2 = Integer.parseInt(env("S0_ID_2"));
        int s1Id = Integer.parseInt(env("S1_ID"));
        int s1Id2 = Integer.parseInt(env("S1_ID_2"));
        String s0Text = env("S0_TEXT");
        String s1Text = env("S1_TEXT");

        String jdbcUrl = "jdbc:postgresql://" + host + ":" + port + "/" + db;
        Map<String, String> results = new LinkedHashMap<>();

        // Simple protocol Statement.
        Properties simpleProps = new Properties();
        simpleProps.setProperty("user", user);
        if (!pass.isEmpty()) {
            simpleProps.setProperty("password", pass);
        }
        simpleProps.setProperty("preferQueryMode", "simple");
        try (Connection sc = DriverManager.getConnection(jdbcUrl, simpleProps);
             Statement st = sc.createStatement()) {
            try (ResultSet rs = st.executeQuery(
                    "INSERT INTO items (id, grp, amt, note) VALUES (" + s0Id + ", 1, 10, 'j0'), ("
                    + s1Id + ", 1, 20, 'j1') RETURNING id")) {
                List<Integer> ids = new ArrayList<>();
                while (rs.next()) {
                    ids.add(rs.getInt(1));
                }
                Collections.sort(ids);
                List<Integer> want = Arrays.asList(s0Id, s1Id);
                Collections.sort(want);
                checkEq("simple_multirow_returning", ids, want);
            }
            st.executeUpdate(
                "INSERT INTO items (id, grp, amt, note) VALUES (" + s0Id + ", 1, 99, 'dup'), ("
                + s1Id2 + ", 2, 30, 'j2') ON CONFLICT (id) DO NOTHING");
            results.put("simple_multirow_returning_on_conflict", "ok");
        }

        // Extended / PreparedStatement with binaryTransfer + prepareThreshold=1.
        Properties props = new Properties();
        props.setProperty("user", user);
        if (!pass.isEmpty()) {
            props.setProperty("password", pass);
        }
        props.setProperty("binaryTransfer", "true");
        props.setProperty("prepareThreshold", "1");
        try (Connection conn = DriverManager.getConnection(jdbcUrl, props)) {
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO people (k, n, note) VALUES (?, ?, ?)")) {
                ps.setString(1, s0Text);
                ps.setInt(2, 1);
                ps.setString(3, "java_bin");
                ps.executeUpdate();
                ps.setString(1, s1Text);
                ps.setInt(2, 2);
                ps.setString(3, "java_bin_s1");
                ps.executeUpdate();
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT k, n, note FROM people WHERE k = ?")) {
                for (int i = 0; i < 2; i++) {
                    ps.setString(1, s0Text);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) {
                            throw new AssertionError("missing row for s0Text");
                        }
                        checkEq("prepared_k", rs.getString(1), s0Text);
                        checkEq("prepared_n", rs.getInt(2), 1);
                        checkEq("prepared_note", rs.getString(3), "java_bin");
                    }
                }
            }
            results.put("prepared_binary", "ok");

            // Reference write with RETURNING.
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                     "INSERT INTO kinds (id, label) VALUES (1, 'alpha') RETURNING id, label")) {
                if (!rs.next()) {
                    throw new AssertionError("reference RETURNING returned no row");
                }
                checkEq("ref_id", rs.getInt(1), 1);
                checkEq("ref_label", rs.getString(2), "alpha");
            }
            results.put("reference_write_returning", "ok");

            // CopyManager (sharded + reference).
            CopyManager cm = conn.unwrap(PGConnection.class).getCopyAPI();
            cm.copyIn("COPY items (id, grp, amt, note) FROM STDIN",
                new StringReader(s0Id2 + "\t2\t40\tjava_cp\n"));
            try (PreparedStatement ps = conn.prepareStatement("SELECT amt FROM items WHERE id = ?")) {
                ps.setInt(1, s0Id2);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        throw new AssertionError("missing copied row");
                    }
                    checkEq("copy_amt", rs.getInt(1), 40);
                }
            }
            results.put("copy_sharded", "ok");

            try {
                cm.copyIn("COPY kinds (id, label) FROM STDIN", new StringReader("2\tbeta\n"));
                results.put("copy_reference", "ok (accepted)");
            } catch (SQLException ex) {
                if ("0A000".equals(ex.getSQLState())) {
                    results.put("copy_reference", "ok (refused 0A000)");
                } else {
                    throw ex;
                }
            }

            // Scatter ORDER BY / GROUP BY / FETCH FIRST.
            try (Statement st = conn.createStatement()) {
                try (ResultSet rs = st.executeQuery("SELECT SUM(amt) FROM items WHERE grp = 2")) {
                    rs.next();
                    checkEq("scatter_sum", rs.getLong(1), 70L);
                }
                try (ResultSet rs = st.executeQuery(
                        "SELECT id FROM items ORDER BY id ASC FETCH FIRST 2 ROWS ONLY")) {
                    int n = 0;
                    while (rs.next()) {
                        n++;
                    }
                    checkEq("scatter_fetch_first", n, 2);
                }
            }
            results.put("scatter_order_group_fetch", "ok");

            // Explicit tx with SET LOCAL + cross-shard 2PC commit.
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("SET LOCAL statement_timeout = '5s'");
            }
            try (PreparedStatement ps = conn.prepareStatement("UPDATE items SET amt = amt + 4 WHERE id = ?")) {
                ps.setInt(1, s0Id);
                ps.executeUpdate();
                ps.setInt(1, s1Id);
                ps.executeUpdate();
            }
            conn.commit();
            try (Statement st = conn.createStatement()) {
                st.execute("SET LOCAL helios.shard = 's0'");
                try (ResultSet rs = st.executeQuery("SELECT count(*) FROM items")) {
                    rs.next();
                    checkEq("set_local_helios_shard", rs.getLong(1), 2L);
                }
            }
            conn.rollback();
            conn.setAutoCommit(true);
            try (PreparedStatement ps = conn.prepareStatement("SELECT amt FROM items WHERE id = ?")) {
                ps.setInt(1, s0Id);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    checkEq("2pc_s0", rs.getInt(1), 14);
                }
            }
            results.put("explicit_tx_2pc_set_local", "ok");

            // Documented 0A000 refusals.
            results.put("refusal_count_distinct",
                checkRefusal(conn, "count_distinct", "SELECT COUNT(DISTINCT grp) FROM items"));
            results.put("refusal_window",
                checkRefusal(conn, "window", "SELECT id, row_number() OVER (ORDER BY id) FROM items"));
            results.put("refusal_union",
                checkRefusal(conn, "union", "SELECT grp FROM items UNION SELECT grp FROM items"));
            results.put("refusal_copy_to_stdout",
                checkRefusal(conn, "copy_to_stdout", "COPY (SELECT id FROM items) TO STDOUT"));
            results.put("refusal_ref_left_join_sharded",
                checkRefusal(conn, "ref_left_join_sharded",
                    "SELECT k.label, i.note FROM kinds k LEFT JOIN items i ON i.grp = k.id"));

            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("DECLARE c CURSOR FOR SELECT id FROM items");
                throw new AssertionError("expected 0A000 for declare_cursor");
            } catch (SQLException ex) {
                if (!"0A000".equals(ex.getSQLState())) {
                    throw new AssertionError("expected 0A000 for declare_cursor, got " + ex.getSQLState(), ex);
                }
                results.put("refusal_declare_cursor", "ok (0A000)");
            } finally {
                conn.rollback();
                conn.setAutoCommit(true);
            }
        }

        StringBuilder json = new StringBuilder("{\n");
        int idx = 0;
        for (Map.Entry<String, String> e : results.entrySet()) {
            if (idx++ > 0) {
                json.append(",\n");
            }
            json.append("  \"").append(e.getKey()).append("\": \"").append(e.getValue()).append("\"");
        }
        json.append("\n}");
        System.out.println(json);
    }
}
JAVA

# ---------------------------------------------------------------- Execute selected drivers
SUMMARY_JSON="$OUT_DIR/summary.json"
python3 - "$SUMMARY_JSON" <<'PY'
import json, sys
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump({"drivers": {}, "failed": []}, fh, indent=2)
PY

record_driver() {
  local drv="$1" status="$2" log_path="$3"
  python3 - "$SUMMARY_JSON" "$drv" "$status" "$log_path" <<'PY'
import json, sys
path, drv, status, log_path = sys.argv[1:]
with open(path, "r", encoding="utf-8") as fh:
    data = json.load(fh)
data["drivers"][drv] = {"status": status, "log": log_path}
if status == "FAIL":
    data["failed"].append(drv)
with open(path, "w", encoding="utf-8") as fh:
    json.dump(data, fh, indent=2)
    fh.write("\n")
PY
}

OVERALL_FAIL=0
IFS=',' read -ra DRIVER_LIST <<<"$DRIVERS"
for raw_drv in "${DRIVER_LIST[@]}"; do
  drv="${raw_drv//[[:space:]]/}"
  [ -z "$drv" ] && continue
  echo "== driver: $drv =="
  reset_tables
  LOG_FILE="$OUT_DIR/${drv}.log"
  case "$drv" in
    python)
      if docker run --rm --network host \
        -v "$WORK_DIR/py-driver:/work:ro" \
        -e "PROXY_URL=$PROXY_URL" \
        -e "PROXY_PORT=$PROXY_PORT" \
        -e "PG_USER=$PG_USER" \
        -e "PG_PASS=$PG_PASS" \
        -e "PG_DB=$PG_DB" \
        -e "S0_ID=$S0_ID" -e "S0_ID_2=$S0_ID_2" \
        -e "S1_ID=$S1_ID" -e "S1_ID_2=$S1_ID_2" \
        -e "S0_TEXT=$S0_TEXT" -e "S1_TEXT=$S1_TEXT" \
        -e "S0_UUID=$S0_UUID" -e "S1_UUID=$S1_UUID" \
        "$PYTHON_IMAGE" \
        sh -ec "pip install --quiet --no-cache-dir 'psycopg[binary]' asyncpg && python3 /work/run_drivers.py" \
        >"$LOG_FILE" 2>&1; then
        echo "  PASS python"
        record_driver "python" "PASS" "$LOG_FILE"
      else
        echo "  FAIL python (see $LOG_FILE)"
        tail -n 20 "$LOG_FILE" || true
        record_driver "python" "FAIL" "$LOG_FILE"
        OVERALL_FAIL=$((OVERALL_FAIL + 1))
      fi
      ;;
    go)
      if docker run --rm --network host \
        -v "$WORK_DIR/go-driver:/work" \
        -w /work \
        -e "PROXY_URL=$PROXY_URL" \
        -e "S0_ID=$S0_ID" -e "S0_ID_2=$S0_ID_2" \
        -e "S1_ID=$S1_ID" -e "S1_ID_2=$S1_ID_2" \
        -e "S0_TEXT=$S0_TEXT" -e "S1_TEXT=$S1_TEXT" \
        "$GO_IMAGE" \
        sh -ec "go get github.com/jackc/pgx/v5@latest && go run ." \
        >"$LOG_FILE" 2>&1; then
        echo "  PASS go"
        record_driver "go" "PASS" "$LOG_FILE"
      else
        echo "  FAIL go (see $LOG_FILE)"
        tail -n 20 "$LOG_FILE" || true
        record_driver "go" "FAIL" "$LOG_FILE"
        OVERALL_FAIL=$((OVERALL_FAIL + 1))
      fi
      ;;
    node)
      if docker run --rm --network host \
        -v "$WORK_DIR/node-driver:/work" \
        -w /work \
        -e "GW_URL=http://127.0.0.1:${GW_PORT}/sql" \
        -e "GW_TOKEN=$GW_TOKEN" \
        -e "PROXY_URL=$PROXY_URL" \
        -e "S0_ID=$S0_ID" -e "S1_ID=$S1_ID" -e "S1_ID_2=$S1_ID_2" \
        "$NODE_IMAGE" \
        sh -ec "npm install --silent --no-audit --no-fund @neondatabase/serverless && node /work/test_neon.mjs" \
        >"$LOG_FILE" 2>&1; then
        echo "  PASS node"
        record_driver "node" "PASS" "$LOG_FILE"
      else
        echo "  FAIL node (see $LOG_FILE)"
        tail -n 20 "$LOG_FILE" || true
        record_driver "node" "FAIL" "$LOG_FILE"
        OVERALL_FAIL=$((OVERALL_FAIL + 1))
      fi
      ;;
    java)
      if docker run --rm --network host \
        -v "$WORK_DIR/java-driver:/work" \
        -e "PROXY_PORT=$PROXY_PORT" \
        -e "PG_USER=$PG_USER" \
        -e "PG_PASS=$PG_PASS" \
        -e "PG_DB=$PG_DB" \
        -e "S0_ID=$S0_ID" -e "S0_ID_2=$S0_ID_2" \
        -e "S1_ID=$S1_ID" -e "S1_ID_2=$S1_ID_2" \
        -e "S0_TEXT=$S0_TEXT" -e "S1_TEXT=$S1_TEXT" \
        "$JAVA_IMAGE" \
        sh -ec "curl -fsSL https://repo1.maven.org/maven2/org/postgresql/postgresql/${PGJDBC_VERSION}/postgresql-${PGJDBC_VERSION}.jar -o /work/pgjdbc.jar && javac -cp /work/pgjdbc.jar -d /work /work/ShardingDriverTest.java && java -cp /work:/work/pgjdbc.jar ShardingDriverTest" \
        >"$LOG_FILE" 2>&1; then
        echo "  PASS java"
        record_driver "java" "PASS" "$LOG_FILE"
      else
        echo "  FAIL java (see $LOG_FILE)"
        tail -n 20 "$LOG_FILE" || true
        record_driver "java" "FAIL" "$LOG_FILE"
        OVERALL_FAIL=$((OVERALL_FAIL + 1))
      fi
      ;;
    *)
      echo "error: unknown driver '$drv' (expected python, go, node, or java)" >&2
      record_driver "$drv" "FAIL" ""
      OVERALL_FAIL=$((OVERALL_FAIL + 1))
      ;;
  esac
done

echo "== summary written to $SUMMARY_JSON (OUT_DIR=$OUT_DIR) =="
exit "$OVERALL_FAIL"
