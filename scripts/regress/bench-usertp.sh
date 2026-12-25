#!/usr/bin/env bash
# User-path benchmark — committed TPS, latency tails, first-row latency,
# client error/unknown rates and proxy RSS/CPU against a live backend.
#
# It measures the user path, not a mean of nanosecond microbenchmarks, and it
# writes a machine-readable result file so a baseline/candidate pair can be
# compared in the same window.
#
# Prerequisites:
#   - a backend that is already running, with the pgbench tables initialized
#     (`pgbench -i`): PostgreSQL 18.4 at 127.0.0.1:25433, user bench/benchpass,
#     db benchdb, unless BK, PG_BACKEND_*, NANO_BACKEND_* or REGRESS_BACKEND
#     name another one (see usertp-backend.sh)
#   - Docker (used only to run the psql/pgbench client image)
#   - the proxy binary under test
#
# Usage:  ./bench-usertp.sh /path/to/heliosdb-proxy [label]
# Env:    CLIENTS="1 16 64"  DUR=10  MODES="direct session transaction"
#         OUT=<dir>  CKPT_BEFORE_WRITE=1  WARMUP_SECS=8
#         BK=pg|nano (default pg) and the backend variables of usertp-backend.sh.
#         HeliosDB-Nano ignores synchronous_commit in PGOPTIONS: start the server
#         with the durability to be measured, the record shows it.
#         PROXY_PORT=6432  PROXY_ADMIN_PORT=9099   ports of the proxy under test on
#             127.0.0.1; the script ends when one of them is already in use
#         PROXY_STOP_SECS=75   a proxy that has not ended this long after SIGTERM is
#             killed (above shutdown_drain_timeout_secs, 60 by default)
#         PGBENCH_PROTOCOL=simple|extended|prepared (pgbench -M for the measured
#         cells; unset = pgbench default, simple)
#         TR_MODE=session (the proxy's tr_mode; `transaction` exercises the
#         in-session replay recording, e.g. [multi_tenancy] replay budgets)
#         EXTRA_TOML=$'[cache]\nenabled = true'   appended verbatim to the generated
#             proxy config (after [[nodes]]: start it with a [section] header)
#         READ_SCRIPT=/path/read.sql   a pgbench script for the read cells instead of
#             the built-in select-only (-S); copied into $OUT and run as -f /w/<name>
#             with -s <scale>, the scale read once from the backend's pgbench_branches
#             (pgbench detects it only for its built-in scripts: a custom one would see
#             :scale = 1 and read a tenth of the accounts -S reads at scale 10).
#             E.g. a hinted point read for the semantic cache tier, the same key space
#             as -S:
#               \set aid random(1, 100000 * :scale)
#               SELECT abalance FROM pgbench_accounts WHERE aid = :aid /*helios:cache=semantic*/;
#             (The query cache serves the simple protocol. Prepared and unnamed
#             extended reads it serves when the statement carries
#             /*helios:cache=on*/, or all of them with
#             `[cache] extended_protocol = "on"`.)
#         PLANT_PCT=0   hold the proxy process still for this share of the time (in
#             percent, under 100) while a cell runs, to test whether a comparison
#             sees the loss (see slow-process.py). 0 = off
#         PLANT_WORKLOADS="read committed_write"   the cells PLANT_PCT applies to
#         PLANT_STOPS=4   stops per cell. Fewer stops are longer ones; use 2 when
#             transactions wait more than 50 ms on the backend
#
# Files per run, all in $OUT: $LABEL-results.json (one row per cell),
# $LABEL-run.json (the record: binary, proxy configurations, threads, variables,
# CPUs, load average, backend; see usertp-record.py), each cell's pgbench output
# as $LABEL-<mode>-<read|write>-<clients>.pgbench.txt, and each proxy mode's
# GET /metrics JSON at the end of its cells as $LABEL-<mode>-metrics.json (e.g.
# to check `tenant_budgets`).
#
# A cell whose pgbench fails does not end the run: its row carries the exit code
# ("pgbench_exit"), and the comparison decides.
#
# The script starts its own proxy per mode (Session / Transaction pool configs
# are generated next to this script's conventions). It does NOT start the
# backend and does not touch any other service.
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/temp.sh
. "$HERE/../lib/temp.sh"
# shellcheck source=usertp-backend.sh
. "$HERE/usertp-backend.sh"
BIN="${1:?usage: bench-usertp.sh <proxy-binary> [label]}"
LABEL="${2:-$(basename "$(dirname "$(dirname "$BIN")")")}"

usertp_backend || exit 2
PXHOST=127.0.0.1; PXPORT="${PROXY_PORT:-6432}"
ADMINPORT="${PROXY_ADMIN_PORT:-9099}"; ADMIN="127.0.0.1:$ADMINPORT"

CLIENTS="${CLIENTS:-1 16 64}"
DUR="${DUR:-10}"
MODES="${MODES:-direct session transaction}"
if [ -n "${OUT:-}" ]; then
  hdb_ensure_private_dir "$OUT"
else
  OUT="$(hdb_mktemp_dir)"
fi
[ -n "${PGOPTIONS:-}" ] && echo "PGOPTIONS=$PGOPTIONS"
# TR_ENABLED=false / EXTRA_TOML=$'[journal]\nmax_committed_transactions = 1' isolate one subsystem's cost.
[ -n "${TR_ENABLED:-}${EXTRA_TOML:-}" ] && echo "TR_ENABLED=${TR_ENABLED:-true} EXTRA_TOML=${EXTRA_TOML:-}"
[ -n "${TR_MODE:-}" ] && echo "TR_MODE=$TR_MODE"
# PGBENCH_PROTOCOL=extended|prepared runs the measured cells over the extended
# query protocol (Parse/Bind/Execute/Sync; prepared parses each statement once
# per connection), so they go through the proxy's extended-protocol relay. The
# warm-up pgbench and the psql probes stay simple.
case "${PGBENCH_PROTOCOL:-}" in ""|simple|extended|prepared) ;; *) echo "FATAL: PGBENCH_PROTOCOL must be simple, extended or prepared" >&2; exit 2;; esac
[ -n "${PGBENCH_PROTOCOL:-}" ] && echo "PGBENCH_PROTOCOL=$PGBENCH_PROTOCOL"
PROXY_STOP_SECS="${PROXY_STOP_SECS:-75}"
READY_CLIENT_SECS=10   # for one probe of a proxy that may accept and not answer
[[ "$PROXY_STOP_SECS" =~ ^[1-9][0-9]*$ ]] || { echo "FATAL: PROXY_STOP_SECS must be a whole number of seconds, 1 or more" >&2; exit 2; }
PLANT_PCT="${PLANT_PCT:-0}"
PLANT_WORKLOADS="${PLANT_WORKLOADS:-read committed_write}"
PLANT_STOPS="${PLANT_STOPS:-4}"
[[ "$DUR" =~ ^[1-9][0-9]*$ ]] || { echo "FATAL: DUR must be a whole number of seconds, 1 or more" >&2; exit 2; }
[[ "$PLANT_PCT" =~ ^[0-9]{1,2}([.][0-9]+)?$ ]] || { echo "FATAL: PLANT_PCT must be a number from 0 to under 100" >&2; exit 2; }
[[ "$PLANT_STOPS" =~ ^[1-9][0-9]*$ ]] || { echo "FATAL: PLANT_STOPS must be a whole number, 1 or more" >&2; exit 2; }
for w in $PLANT_WORKLOADS; do
  case "$w" in read|committed_write) ;; *) echo "FATAL: PLANT_WORKLOADS knows read and committed_write, not $w" >&2; exit 2;; esac
done
RUNS_JSON="$OUT/$LABEL-results.json"
RUN_JSON="$OUT/$LABEL-run.json"
PLANT_JSON="$OUT/$LABEL-plant.json"
PROXYPID=""
PLANTPID=""
PLANTED=0

usertp_check_backend || exit 2
echo "backend: BK=$BK $PGHOST:$PGPORT, $BACKEND_VERSION, durability $BACKEND_DURABILITY"

# Read cells run the built-in select-only script unless READ_SCRIPT names one.
# A custom script gets the scale the built-in one detects (pgbench sets :scale
# from pgbench_branches for its built-in scripts only, 1 otherwise), so both
# arms of a comparison read the same key space.
READ_ARGS=(-S)
if [ -n "${READ_SCRIPT:-}" ]; then
  [ -r "$READ_SCRIPT" ] || { echo "READ_SCRIPT=$READ_SCRIPT is not readable" >&2; exit 2; }
  SCALE=$(pg psql -h "$PGHOST" -p "$PGPORT" -U "$BUSER" -d "$BDB" -qAtc \
    "select count(*) from pgbench_branches" 2>/dev/null | tr -d '[:space:]')
  case "$SCALE" in
    ''|*[!0-9]*|0) echo "READ_SCRIPT: could not read the scale from pgbench_branches (got '$SCALE')" >&2; exit 2 ;;
  esac
  cp "$READ_SCRIPT" "$OUT/$(basename "$READ_SCRIPT")"
  READ_ARGS=(-s "$SCALE" -f "/w/$(basename "$READ_SCRIPT")")
  echo "READ_SCRIPT=$READ_SCRIPT scale=$SCALE"
fi

# pgbench runs in a container: mount $OUT so its -l log lands on the host.
# PGOPTIONS (e.g. "-c synchronous_commit=off") is passed through to pgbench so the
# write path can be measured CPU-bound instead of fsync-bound when the backend's
# commit latency would otherwise swamp the proxy's share.
# pgv SECONDS COMMAND...: SECONDS is what the command takes by itself.
pgv(){
  local limit=$(( $1 + CLIENT_TIMEOUT_SECS )); shift
  PGPASSWORD="$BPASS" PGOPTIONS="${PGOPTIONS:-}" \
    docker run --rm --network host -v "$OUT":/w -e PGPASSWORD -e PGOPTIONS "$IMG" \
      timeout -k "$CLIENT_KILL_SECS" "$limit" "$@"
}
cleanup(){
  local deadline
  if [ -n "$PLANTPID" ]; then
    kill "$PLANTPID" 2>/dev/null; wait "$PLANTPID" 2>/dev/null
    PLANTPID=""
  fi
  if [ -n "$PROXYPID" ]; then
    # a proxy that is held still could not act on the signal that ends it
    kill -CONT "$PROXYPID" 2>/dev/null
    kill "$PROXYPID" 2>/dev/null
    deadline=$((SECONDS + PROXY_STOP_SECS))
    while kill -0 "$PROXYPID" 2>/dev/null; do
      if [ "$SECONDS" -ge "$deadline" ]; then
        echo "warning: the proxy did not end within ${PROXY_STOP_SECS}s of SIGTERM, killed" >&2
        kill -KILL "$PROXYPID" 2>/dev/null
        break
      fi
      sleep 0.1
    done
    wait "$PROXYPID" 2>/dev/null
  fi
}

# PostgreSQL checkpoints are backend noise the proxy cannot influence. After a
# checkpoint starts, the first write to each page logs a full-page image, and
# the WAL burst stalls every client for 100-300 ms at a time for seconds. On
# 2026-09-24 timed checkpoints (checkpoint_timeout = 5 min) landed in one base
# and two candidate write cells at random and read as a -16% "regression".
# Before each write cell the harness therefore takes a checkpoint itself, which
# also restarts the 5-minute timer. It then runs WARMUP_SECS of unmeasured
# writes directly against the backend, so the full-page-image burst is spent
# before measurement starts. CKPT_BEFORE_WRITE=0 turns both off.
# Every record carries the number of checkpoints the backend started during its
# cell ("checkpoints"). A non-zero count means that cell measured the backend,
# not the proxy. HeliosDB-Nano has no such counter: its cells carry -1.
CKPT_BEFORE_WRITE="${CKPT_BEFORE_WRITE:-1}"
WARMUP_SECS="${WARMUP_SECS:-8}"
PGBENCH_JOBS=4   # pgbench -j; fixed, results with another value do not compare
checkpoints_started(){
  [ "$BK" = pg ] || return 0
  pg psql -h "$PGHOST" -p "$PGPORT" -U "$BUSER" -d "$BDB" -qAtc \
    "select num_timed + num_requested from pg_stat_checkpointer" 2>/dev/null | tr -d '[:space:]'
}
settle_backend(){
  [ "$CKPT_BEFORE_WRITE" = "1" ] || return 0
  pg psql -h "$PGHOST" -p "$PGPORT" -U "$BUSER" -d "$BDB" -qAtc "CHECKPOINT" >/dev/null 2>&1 \
    || echo "warning: CHECKPOINT before the write cell failed" >&2
  if [ "$WARMUP_SECS" -gt 0 ]; then
    pgv "$WARMUP_SECS" pgbench -h "$PGHOST" -p "$PGPORT" -U "$BUSER" -d "$BDB" -n -c 16 -j "$PGBENCH_JOBS" \
      -T "$WARMUP_SECS" -b simple-update >/dev/null 2>&1 \
      || echo "warning: backend write warm-up failed" >&2
  fi
}
# checkpoints the backend started between two checkpoints_started samples
ckpt_delta(){
  if [ -n "$1" ] && [ -n "$2" ]; then echo $(( $2 - $1 )); else echo -1; fi
}
on_exit(){ cleanup; hdb_cleanup_tmp; }
trap on_exit EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

run_record(){ python3 "$HERE/usertp-record.py" "$@"; }

# The planted slowdown of one cell: PLANT_STOPS stops, spread evenly over DUR.
# It has to run before pgbench starts, or the cell could miss its first stop.
plant_begin(){
  local workload=$1
  PLANTED=0
  [[ "$PLANT_PCT" =~ [1-9] ]] && [ -n "$PROXYPID" ] || return 0
  case " $PLANT_WORKLOADS " in *" $workload "*) ;; *) return 0 ;; esac
  : > "$PLANT_JSON"
  python3 "$HERE/slow-process.py" "$PROXYPID" "$PLANT_PCT" "$((DUR * 1000 / PLANT_STOPS))" > "$PLANT_JSON" &
  PLANTPID=$!
  until [ -s "$PLANT_JSON" ]; do
    kill -0 "$PLANTPID" 2>/dev/null || break
    sleep 0.05
  done
}
# Ends it and sets PLANTED to the share it reached (-1 = unknown).
plant_end(){
  [ -n "$PLANTPID" ] || return 0
  kill "$PLANTPID" 2>/dev/null; wait "$PLANTPID" 2>/dev/null
  PLANTPID=""
  PLANTED=$(python3 - "$PLANT_JSON" <<'PY'
import json, sys
try:
    print(float(json.loads(open(sys.argv[1]).read().splitlines()[-1])["actual_pct"]))
except (OSError, ValueError, LookupError, TypeError):
    print(-1)
PY
)
}

write_proxy_config(){
  local mode=$1 path=$2
  cat > "$path" <<EOF
listen_address = "127.0.0.1:$PXPORT"
admin_address  = "$ADMIN"
tr_enabled     = ${TR_ENABLED:-true}
tr_mode        = "${TR_MODE:-session}"
write_timeout_secs = 30

[pool]
acquire_timeout_secs = 5

[pool_mode]
mode = "$mode"
max_pool_size = 32

[load_balancer]
read_strategy = "round_robin"
read_write_split = true

[health]
check_interval_secs = 5
check_timeout_secs = 3
failure_threshold = 3
success_threshold = 2
check_query = "SELECT 1"

[[nodes]]
host = "$PGHOST"
port = $PGPORT
role = "primary"
weight = 100
enabled = true
${EXTRA_TOML:-}
EOF
}

start_proxy(){
  local mode=$1 port
  local cfg="$OUT/$LABEL-$mode.toml" log="$OUT/$LABEL-$mode.log"
  # The proxy binds with SO_REUSEPORT: one left over from another run would
  # silently serve a part of the connections of the one under test.
  for port in "$PXPORT" "$ADMINPORT"; do
    if (exec 3<>"/dev/tcp/$PXHOST/$port") 2>/dev/null; then
      echo "FATAL: something already listens on $PXHOST:$port (another proxy? set PROXY_PORT / PROXY_ADMIN_PORT)" >&2
      exit 1
    fi
  done
  write_proxy_config "$mode" "$cfg"
  NO_COLOR=1 RUST_LOG="heliosdb_proxy=warn" "$BIN" --config "$cfg" >"$log" 2>&1 &
  PROXYPID=$!
  local ready=0
  for _ in $(seq 1 40); do
    if CLIENT_TIMEOUT_SECS=$READY_CLIENT_SECS pg psql -h "$PXHOST" -p "$PXPORT" -U "$BUSER" -d "$BDB" -tAc "select 1" >/dev/null 2>&1; then
      ready=1; break
    fi
    kill -0 "$PROXYPID" 2>/dev/null || { echo "proxy died (mode $mode):" >&2; tail -20 "$log" >&2; exit 1; }
    sleep 0.5
  done
  [ "$ready" = 1 ] || { echo "proxy never became ready (mode $mode, log $log)" >&2; exit 1; }
  run_record proxy "$RUN_JSON" "$mode" "$PROXYPID" "$cfg" "$ADMIN" \
    || { echo "FATAL: could not record the proxy of mode $mode" >&2; exit 1; }
  echo "$log"
}

sample_proxy(){
  # rss_kb cpu_percent of the running proxy (empty for direct mode)
  if [ -n "$PROXYPID" ] && kill -0 "$PROXYPID" 2>/dev/null; then
    ps -o rss= -o pcpu= -p "$PROXYPID" | awk '{printf "%s %s", $1, $2}'
  else
    echo "0 0"
  fi
}

# pgbench -> "tps failed_txns exit_code"; writes the per-transaction latency log,
# and pgbench's own output beside it (not as <log>.*, which percentiles() reads).
run_pgbench(){
  local host=$1 port=$2 clients=$3 dur=$4 log=$5; shift 5
  local out rc
  out=$(pgv "$dur" pgbench -h "$host" -p "$port" -U "$BUSER" -d "$BDB" -n \
        -c "$clients" -j "$PGBENCH_JOBS" -T "$dur" -l --log-prefix="/w/$(basename "$log")" \
        ${PGBENCH_PROTOCOL:+-M "$PGBENCH_PROTOCOL"} "$@" 2>&1)
  rc=$?
  printf '%s\n' "$out" > "${log%.log}.pgbench.txt"
  [ "$rc" = 0 ] || echo "ERROR: pgbench ended with exit code $rc ($(basename "${log%.log}")): $(printf '%s\n' "$out" | tail -1)" >&2
  local tps failed
  tps=$(printf '%s' "$out" | grep -oE 'tps = [0-9.]+' | head -1 | grep -oE '[0-9.]+')
  failed=$(printf '%s' "$out" | grep -oE 'number of failed transactions: [0-9]+' | grep -oE '[0-9]+$')
  echo "${tps:-0} ${failed:-0} $rc"
}

# Percentiles of the pgbench per-transaction latency log. pgbench logs
# microseconds; we report milliseconds, comma-separated (they go into a JSON array).
percentiles(){
  local log=$1
  python3 - "$log" <<'PY'
import glob, sys, statistics
vals = []
for path in glob.glob(sys.argv[1] + ".*"):
    with open(path) as fh:
        for line in fh:
            parts = line.split()
            if len(parts) >= 3:
                try:
                    vals.append(float(parts[2]))
                except ValueError:
                    pass
if not vals:
    print("0,0,0,0,0")
else:
    vals.sort()
    def p(q): return vals[min(len(vals) - 1, int(q * len(vals)))]
    print(",".join(f"{v/1000:.3f}" for v in (statistics.mean(vals), p(.50), p(.95), p(.99), p(.999))))
PY
}

# First-row latency proxy: N round-trips of a one-row SELECT through the target.
first_row_ms(){
  local host=$1 port=$2
  # One container, 20 psql round-trips timed inside it: a container start per
  # round-trip (~60 ms) would otherwise swamp a sub-millisecond first-row latency.
  pg bash -c "s=\$(date +%s%N); for _ in \$(seq 1 20); do psql -h $host -p $port -U $BUSER -d $BDB -tAc 'select aid from pgbench_accounts limit 1' >/dev/null 2>&1; done; e=\$(date +%s%N); echo \$(( (e - s) / 20000 ))" \
    | python3 -c "import sys; print(f'{int(sys.stdin.read().strip() or 0)/1000:.2f}')"
}

run_record begin "$RUN_JSON" "binary.path=$BIN" \
  "backend.engine=$BK" "backend.address=$PGHOST:$PGPORT" "backend.user=$BUSER" "backend.database=$BDB" \
  "backend.version=$BACKEND_VERSION" "backend.durability=$BACKEND_DURABILITY" \
  "settings.clients=$CLIENTS" "settings.modes=$MODES" "settings.dur=$DUR" \
  "settings.protocol=${PGBENCH_PROTOCOL:-simple}" "settings.pgoptions=${PGOPTIONS:-}" \
  "settings.read_script=${READ_SCRIPT:-}" "settings.pgbench_jobs=$PGBENCH_JOBS" \
  "settings.ckpt_before_write=$CKPT_BEFORE_WRITE" "settings.warmup_secs=$WARMUP_SECS" \
  "settings.client_image=$IMG" \
  "plant.pct=$PLANT_PCT" "plant.workloads=$PLANT_WORKLOADS" "plant.stops=$PLANT_STOPS" \
  || { echo "FATAL: could not write the run record $RUN_JSON" >&2; exit 1; }
echo "[]" > "$RUNS_JSON"   # results are written below by python3
RESULTS=()

record(){
  local mode=$1 clients=$2 kind=$3 tps=$4 failed=$5 p=$6 rss=$7 cpu=$8 frow=$9 ckpts=${10} rc=${11} planted=${12}
  RESULTS+=("{\"mode\":\"$mode\",\"clients\":$clients,\"workload\":\"$kind\",\"protocol\":\"${PGBENCH_PROTOCOL:-simple}\",\"tps\":$tps,\"failed_txns\":$failed,\"latency_ms\":[$p],\"rss_kb\":${rss:-0},\"cpu_percent\":${cpu:-0},\"first_row_ms\":${frow:-0},\"checkpoints\":${ckpts:--1},\"pgbench_exit\":${rc:--1},\"planted_pct\":${planted:--1}}")
}

for mode in $MODES; do
  case "$mode" in
    direct)          host=$PGHOST; port=$PGPORT; pcfg="pool_mode=mode n/a" ;;
    session)         host=$PXHOST; port=$PXPORT; start_proxy "session" >/dev/null ;;
    transaction)     host=$PXHOST; port=$PXPORT; start_proxy "transaction" >/dev/null ;;
    *) echo "unknown mode $mode" >&2; exit 2 ;;
  esac

  frow=$(first_row_ms "$host" "$port")
  for clients in $CLIENTS; do
    # Read path (select-only): the relay without the backend's commit in the way,
    # so a slower proxy shows here first, in the TPS as much as in the tails.
    readlog="$OUT/$LABEL-$mode-read-$clients.log"
    c0=$(checkpoints_started)
    plant_begin read
    read -r read_tps read_failed read_rc <<<"$(run_pgbench "$host" "$port" "$clients" "$DUR" "$readlog" "${READ_ARGS[@]}")"
    plant_end; read_planted=$PLANTED
    read_ckpts=$(ckpt_delta "$c0" "$(checkpoints_started)")
    read_p=$(percentiles "$readlog")
    sample=$(sample_proxy); rss=${sample%% *}; cpu=${sample##* }
    record "$mode" "$clients" "read" "$read_tps" "$read_failed" "$read_p" "$rss" "$cpu" "$frow" "$read_ckpts" "$read_rc" "$read_planted"

    # Write path (simple-update) — this is the committed TPS number.
    writelog="$OUT/$LABEL-$mode-write-$clients.log"
    settle_backend
    c0=$(checkpoints_started)
    plant_begin committed_write
    read -r write_tps write_failed write_rc <<<"$(run_pgbench "$host" "$port" "$clients" "$DUR" "$writelog" -b simple-update)"
    plant_end; write_planted=$PLANTED
    write_ckpts=$(ckpt_delta "$c0" "$(checkpoints_started)")
    write_p=$(percentiles "$writelog")
    record "$mode" "$clients" "committed_write" "$write_tps" "$write_failed" "$write_p" "$rss" "$cpu" "$frow" "$write_ckpts" "$write_rc" "$write_planted"
    echo "mode=$mode clients=$clients read_tps=$read_tps committed_tps=$write_tps failed=$read_failed/$write_failed checkpoints=$read_ckpts/$write_ckpts planted=$read_planted/$write_planted"
  done

  # Unknown-outcome signals (direct mode has none): the proxy's own counter of
  # SQLSTATE 08007 errors returned, read from the admin API while it still runs.
  if [ "$mode" != "direct" ]; then
    log="$OUT/$LABEL-$mode.log"
    # a second look at the threads, now that the load is over; a proxy that died
    # under load has no threads left, and its cells show that
    run_record proxy "$RUN_JSON" "$mode" "$PROXYPID" "$OUT/$LABEL-$mode.toml" "$ADMIN" 2>/dev/null \
      || echo "warning: the proxy of mode $mode could not be read again after its cells" >&2
    unknown=$(curl -sS --max-time 3 "http://$ADMIN/metrics" 2>/dev/null \
      | tee "$OUT/$LABEL-$mode-metrics.json" \
      | python3 -c 'import json,sys
try:
    m=json.load(sys.stdin); print(m.get("tr_unknown_outcome_errors_total", m.get("tr",{}).get("unknown_outcome_errors",0)))
except Exception: print("n/a")')
    echo "mode=$mode unknown_outcome_events=${unknown:-n/a} log=$log"
  fi

  cleanup
  PROXYPID=""
done

python3 - "$RUNS_JSON" "${RESULTS[@]}" <<'PY'
import json, sys
path, *rows = sys.argv[1:]
data = [json.loads(r) for r in rows]
with open(path, "w") as fh:
    json.dump(data, fh, indent=1)
print(f"wrote {path} ({len(data)} rows)")
PY
results_rc=$?
run_record end "$RUN_JSON" || { echo "FATAL: could not complete the run record $RUN_JSON" >&2; exit 1; }
exit "$results_rc"
