#!/usr/bin/env bash
# Head-to-head user-path benchmark: HeliosProxy vs PgBouncer vs Direct PG 18.4 (`PX-H01`).
#
# Prerequisites:
#   - Live PostgreSQL 18.4 backend at 127.0.0.1:25433 with pgbench tables
#     (`bench`/`benchpass`/`benchdb`)
#   - Docker wrapper in PATH (uses postgres:18.4-bookworm & edoburu/pgbouncer:latest)
#   - Release binary of heliosdb-proxy (arg 1 or target/release/heliosdb-proxy)
#
# Usage: scripts/regress/bench-competitors.sh [proxy-binary] [out-md]

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck source=../lib/temp.sh
. "$HERE/../lib/temp.sh"

BIN="${1:-$ROOT/target/release/heliosdb-proxy}"
OUT_MD="${2:-/home/admin/HDB/sprint/baselines/proxy/rel-3.3.0-dev-admin-20261203/COMPETITOR-BENCH-H01.md}"
IMG_PG="postgres:18.4-bookworm"
IMG_PGB="${PGBOUNCER_IMAGE:-edoburu/pgbouncer:latest}"

PGHOST=127.0.0.1
PGPORT=25433
BUSER=bench
BPASS=benchpass
BDB=benchdb

PROXY_PORT=16433
PROXY_ADMIN=127.0.0.1:19099
PGB_PORT=16432
PGB_NAME="hdb33-disp-pgbouncer"

CLIENTS="${CLIENTS:-1 16 64}"
DUR="${DUR:-10}"
WARMUP_SECS="${WARMUP_SECS:-4}"
POOL_SIZE="${POOL_SIZE:-64}"

[ -x "$BIN" ] || { echo "FATAL: proxy binary not executable at $BIN" >&2; exit 2; }

WORK="$(hdb_mktemp_dir comp-)"
PROXY_PID=""

cleanup() {
  if [ -n "$PROXY_PID" ]; then
    kill "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
    PROXY_PID=""
  fi
  docker rm -f "$PGB_NAME" >/dev/null 2>&1 || true
  hdb_cleanup_tmp
}
trap cleanup EXIT INT TERM

pg_cli() {
  docker run --rm --network host -e PGPASSWORD="$BPASS" "$IMG_PG" "$@"
}

wait_pg_port() {
  local port="$1"
  local tries=40
  while [ "$tries" -gt 0 ]; do
    if pg_cli psql -h 127.0.0.1 -p "$port" -U "$BUSER" -d "$BDB" -qAtc "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
    tries=$((tries - 1))
  done
  echo "FATAL: SQL endpoint on port $port did not become ready" >&2
  return 1
}

start_helios_proxy() {
  local mode="$1"
  local cache_enabled="${2:-false}"
  if [ -n "$PROXY_PID" ]; then
    kill "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
    PROXY_PID=""
  fi
  local cfg="$WORK/proxy-${mode}-${cache_enabled}.toml"
  cat > "$cfg" <<EOF
listen_address = "127.0.0.1:$PROXY_PORT"
admin_address = "$PROXY_ADMIN"
tr_enabled = false

[pool]
min_connections = 4
max_connections = 256
acquire_timeout_secs = 5

[pool_mode]
mode = "$mode"
max_pool_size = $POOL_SIZE
prepared_statement_mode = "track"

[load_balancer]
read_strategy = "round_robin"
read_write_split = false

[health]
check_interval_secs = 5
check_timeout_secs = 2
failure_threshold = 3
success_threshold = 1
user = "$BUSER"
password = "$BPASS"
database = "$BDB"

[cache]
enabled = $cache_enabled
trust_backend_read_effects = true
ttl_secs = 30

[[nodes]]
name = "pg-primary"
host = "$PGHOST"
port = $PGPORT
role = "primary"
weight = 100
enabled = true
EOF
  "$BIN" --config "$cfg" > "$WORK/proxy-${mode}.log" 2>&1 &
  PROXY_PID=$!
  wait_pg_port "$PROXY_PORT"
}

stop_helios_proxy() {
  if [ -n "$PROXY_PID" ]; then
    kill "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
    PROXY_PID=""
  fi
}

start_pgbouncer() {
  local mode="$1"
  docker rm -f "$PGB_NAME" >/dev/null 2>&1 || true
  docker run -d --name "$PGB_NAME" --network host \
    -e "DATABASE_URL=postgres://${BUSER}:${BPASS}@${PGHOST}:${PGPORT}/${BDB}" \
    -e "POOL_MODE=${mode}" \
    -e "LISTEN_PORT=${PGB_PORT}" \
    -e "AUTH_TYPE=scram-sha-256" \
    -e "MAX_CLIENT_CONN=256" \
    -e "DEFAULT_POOL_SIZE=${POOL_SIZE}" \
    -e "IGNORE_STARTUP_PARAMETERS=extra_float_digits" \
    "$IMG_PGB" >/dev/null
  wait_pg_port "$PGB_PORT"
}

stop_pgbouncer() {
  docker rm -f "$PGB_NAME" >/dev/null 2>&1 || true
}

run_cell() {
  local target="$1"
  local port="$2"
  local proto="$3"
  local c="$4"
  local j="$c"
  [ "$j" -gt 16 ] && j=16

  # Brief warmup
  pg_cli pgbench -h 127.0.0.1 -p "$port" -U "$BUSER" -d "$BDB" \
    -S -c "$c" -j "$j" -T "$WARMUP_SECS" -M "$proto" >/dev/null 2>&1 || true
  sleep 0.3

  local out rc=0
  out="$(pg_cli pgbench -h 127.0.0.1 -p "$port" -U "$BUSER" -d "$BDB" \
    -S -c "$c" -j "$j" -T "$DUR" -M "$proto" 2>&1)" || rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: pgbench failed ($target proto=$proto c=$c rc=$rc):" >&2
    printf '%s\n' "$out" >&2
    if [ -n "$PROXY_PID" ] && [ -f "$WORK/proxy-${target#HeliosProxy-}.log" ]; then
      tail -n 30 "$WORK/proxy-"*.log >&2 || true
    fi
    return "$rc"
  fi
  printf '%s\n' "$out" > "$WORK/pgb-${target}-${proto}-c${c}.log"

  local tps lat
  tps="$(printf '%s\n' "$out" | awk -F'= ' '/tps = /{print $2}' | awk '{print $1}' | head -n1)"
  lat="$(printf '%s\n' "$out" | awk -F'= ' '/latency average = /{print $2}' | awk '{print $1}' | head -n1)"
  tps="${tps:-0}"
  lat="${lat:-0}"
  printf '%s|%s|%s|%s|%s\n' "$target" "$proto" "$c" "$tps" "$lat" >> "$WORK/results.tsv"
  echo "  [$target | proto=$proto | c=$c] tps=$tps avg_lat=${lat}ms"
}

: > "$WORK/results.tsv"
echo "Running competitor benchmark vs $IMG_PGB against $PGHOST:$PGPORT (CLIENTS='$CLIENTS', DUR=${DUR}s)..."

for proto in simple extended; do
  echo "=== Protocol: $proto ==="
  for c in $CLIENTS; do
    run_cell "Direct-PG18" "$PGPORT" "$proto" "$c"
  done

  start_pgbouncer "session"
  for c in $CLIENTS; do
    run_cell "PgBouncer-session" "$PGB_PORT" "$proto" "$c"
  done
  stop_pgbouncer

  start_pgbouncer "transaction"
  for c in $CLIENTS; do
    run_cell "PgBouncer-tx" "$PGB_PORT" "$proto" "$c"
  done
  stop_pgbouncer

  start_helios_proxy "session" "false"
  for c in $CLIENTS; do
    run_cell "HeliosProxy-session" "$PROXY_PORT" "$proto" "$c"
  done
  stop_helios_proxy

  start_helios_proxy "transaction" "false"
  for c in $CLIENTS; do
    run_cell "HeliosProxy-tx" "$PROXY_PORT" "$proto" "$c"
  done
  stop_helios_proxy

  if [ "$proto" = "simple" ]; then
    start_helios_proxy "transaction" "true"
    for c in $CLIENTS; do
      run_cell "HeliosProxy-tx-cache" "$PROXY_PORT" "$proto" "$c"
    done
    stop_helios_proxy
  fi
done

mkdir -p "$(dirname "$OUT_MD")"
python3 - "$WORK/results.tsv" "$OUT_MD" "$BIN" "$IMG_PGB" "$PGHOST:$PGPORT" "$DUR" "$POOL_SIZE" <<'PY'
import os, sys, datetime

tsv, out_md, bin_path, pgb_img, pg_target, dur, pool_sz = sys.argv[1:]
rows = []
with open(tsv) as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        target, proto, c, tps, lat = line.split("|")
        rows.append((proto, int(c), target, float(tps), float(lat)))

with open(out_md, "w") as out:
    out.write("# Competitor Benchmark: HeliosProxy v3.3.0-dev vs PgBouncer (`PX-H01`)\n\n")
    out.write(f"- **Timestamp (UTC)**: {datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}\n")
    out.write(f"- **Proxy binary**: `{bin_path}` (`all-features`, `tr_enabled = false`, `max_connections = {pool_sz}`)\n")
    out.write(f"- **Competitor image**: `{pgb_img}` (`AUTH_TYPE=scram-sha-256`, `DEFAULT_POOL_SIZE={pool_sz}`)\n")
    out.write(f"- **Backend**: PostgreSQL 18.4 (`{pg_target}`, `pgbench_accounts` scale 10)\n")
    out.write(f"- **Workload**: `pgbench -S` (`DUR={dur}s` per cell)\n\n")
    out.write("| Protocol | Clients | Target | TPS | Avg Latency (ms) |\n")
    out.write("|---|---:|---|---:|---:|\n")
    for proto, c, target, tps, lat in sorted(rows, key=lambda r: (r[0], r[1], r[2])):
        out.write(f"| `{proto}` | {c} | {target} | {tps:,.1f} | {lat:.3f} |\n")
    out.write("\n## Notes\n")
    out.write("- `HeliosProxy-session` / `HeliosProxy-tx` run uncached (`[cache] enabled = false`) for direct apples-to-apples comparison against PgBouncer (`session` / `transaction`).\n")
    out.write("- `HeliosProxy-tx-cache` (`simple`) demonstrates in-proxy L1/L2 query caching enabled.\n")

os.chmod(out_md, 0o600)
print(f"Wrote {out_md}")
PY
