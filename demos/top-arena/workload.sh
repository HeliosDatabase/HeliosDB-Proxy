#!/usr/bin/env bash
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${HERE}/docker-compose.yml"
PROJECT_NAME="helios-top-arena"
STAGE_DIR="${HELIOS_TOP_ARENA_STAGE:-${HOME}/.cache/helios-builds/top-arena-stage}"
TOKEN="arena-demo-token"
STATE_DIR="/root/.arena-load"

run_docker() {
  if docker info >/dev/null 2>&1; then
    docker "$@"
  else
    local cmd
    printf -v cmd 'docker %q' "$1"
    shift
    for arg in "$@"; do
      printf -v cmd '%s %q' "${cmd}" "${arg}"
    done
    sg docker -c "${cmd}"
  fi
}

dc() {
  run_docker compose -p "${PROJECT_NAME}" -f "${COMPOSE_FILE}" "$@"
}

ensure_stack_up() {
  local wr
  wr="$(dc ps -q workload-runner 2>/dev/null || true)"
  if [ -z "${wr}" ]; then
    echo "error: arena stack is not running; run '${HERE}/demo.sh up' first." >&2
    return 1
  fi
}

resolve_clusters() {
  case "${1:-all}" in
    all) echo "nano pg citus" ;;
    nano|pg|citus) echo "$1" ;;
    *)
      echo "unknown --target '$1' (expected all|nano|pg|citus)" >&2
      return 2
      ;;
  esac
}

validate_nano_profile() {
  case "${1:-default}" in
    default|safe|balanced|fast|fast_ingest|agent|parity) printf '%s\n' "${1:-default}" ;;
    *)
      echo "unknown Nano profile '${1}' (expected default|safe|balanced|fast|fast_ingest|agent|parity)" >&2
      return 2
      ;;
  esac
}

validate_pg_sync() {
  case "${1:-on}" in
    on|off) printf '%s\n' "${1:-on}" ;;
    *)
      echo "unknown PG/Citus synchronous_commit setting '${1}' (expected on|off)" >&2
      return 2
      ;;
  esac
}

pg_nodes_sync_list() {
  printf '%s\n' pg-primary citus-coord citus-worker-1 citus-worker-2
}

current_pg_sync() {
  local val first=""
  for svc in $(pg_nodes_sync_list); do
    val="$(dc exec -T "${svc}" psql -U app -d arenadb -tAc "SHOW synchronous_commit;" 2>/dev/null | tr -d '[:space:]' || true)"
    [ -z "${val}" ] && { echo "unknown"; return 0; }
    if [ -z "${first}" ]; then
      first="${val}"
    elif [ "${first}" != "${val}" ]; then
      echo "mixed"
      return 0
    fi
  done
  printf '%s\n' "${first:-unknown}"
}

wait_pg_sql() {
  local host="$1" max_tries="${2:-30}"
  local out=""
  for _ in $(seq 1 "${max_tries}"); do
    out="$(dc exec -T workload-runner env PGPASSWORD=app_demo_pw psql -h "${host}" -p 5432 -U app -d arenadb -tAc "SELECT 1" 2>/dev/null | tr -d '[:space:]' || true)"
    if [ "${out}" = "1" ]; then
      return 0
    fi
    sleep 0.5
  done
  echo "error: timed out waiting for ${host}:5432 to answer SELECT 1" >&2
  return 1
}

ensure_pg_sync() {
  local want_sync cur_sync alter_sql
  want_sync="$(validate_pg_sync "${1:-on}")"
  cur_sync="$(current_pg_sync)"
  if [ "${cur_sync}" = "${want_sync}" ]; then
    return 0
  fi

  echo "[pg-sync] Switching PG & Citus synchronous_commit: ${cur_sync}->${want_sync}..."
  stop_workers_internal
  if [ "${want_sync}" = "on" ]; then
    alter_sql="ALTER SYSTEM RESET synchronous_commit"
  else
    alter_sql="ALTER SYSTEM SET synchronous_commit = off"
  fi
  for svc in $(pg_nodes_sync_list); do
    dc exec -T "${svc}" psql -U app -d arenadb -tA -c "${alter_sql}" -c "SELECT pg_reload_conf()" >/dev/null
  done
  dc restart pg-proxy citus-proxy >/dev/null
  wait_pg_sql pg-proxy 30
  wait_pg_sql citus-proxy 30
  echo "[pg-sync] PG & Citus ready (synchronous_commit=$(current_pg_sync))."
}

validate_nano_offload() {
  case "${1:-default}" in
    default|"") printf '%s\n' "" ;;
    on|off) printf '%s\n' "$1" ;;
    *)
      echo "unknown Nano offload mode '${1}' (expected default|on|off)" >&2
      return 2
      ;;
  esac
}

nano_env_value() {
  local key="$1"
  run_docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' arena-nano-shard-0 2>/dev/null \
    | sed -n "s/^${key}=//p" | head -n 1 || true
}

current_nano_profile() {
  local val
  val="$(nano_env_value NANO_PROFILE)"
  printf '%s\n' "${val:-default}"
}

current_nano_offload() {
  nano_env_value NANO_STATEMENT_OFFLOAD
}

wait_nano_sql() {
  local host="$1" max_tries="${2:-90}"
  local out=""
  for _ in $(seq 1 "${max_tries}"); do
    out="$(dc exec -T workload-runner psql -h "${host}" -p 5432 -U postgres -d postgres -tAc "SELECT 1" 2>/dev/null | tr -d '[:space:]' || true)"
    if [ "${out}" = "1" ]; then
      return 0
    fi
    sleep 1
  done
  echo "error: timed out waiting for ${host}:5432 to answer SELECT 1" >&2
  return 1
}

ensure_nano_profile() {
  local want_prof want_off cur_prof cur_off
  want_prof="$(validate_nano_profile "${1:-default}")"
  want_off="$(validate_nano_offload "${2:-default}")"
  cur_prof="$(current_nano_profile)"
  cur_off="$(current_nano_offload)"

  if [ "${cur_prof}" = "${want_prof}" ] && [ "${cur_off}" = "${want_off}" ]; then
    return 0
  fi

  echo "[nano] Switching Nano shards: profile=${cur_prof}->${want_prof}, statement_offload=${cur_off:-default}->${want_off:-default}..."
  stop_workers_internal
  NANO_PROFILE="${want_prof}" NANO_STATEMENT_OFFLOAD="${want_off}" \
    dc up -d --no-deps nano-shard-0 nano-shard-1 nano-shard-2 >/dev/null
  for s in nano-shard-0 nano-shard-1 nano-shard-2; do
    wait_nano_sql "${s}" 90
  done
  dc restart nano-proxy >/dev/null
  wait_nano_sql nano-proxy 30
  echo "[nano] Shards ready (profile=${want_prof}, statement_offload=${want_off:-default})."
}

cluster_conn_args() {
  case "$1" in
    nano)  printf '%s\n' "-h" "nano-proxy"  "-p" "5432" "-U" "postgres" "-d" "postgres" ;;
    pg)    printf '%s\n' "-h" "pg-proxy"    "-p" "5432" "-U" "app"      "-d" "arenadb" ;;
    citus) printf '%s\n' "-h" "citus-proxy" "-p" "5432" "-U" "app"      "-d" "arenadb" ;;
  esac
}

is_load_running() {
  local cnt
  cnt="$(dc exec -T workload-runner bash -lc '
    n=0
    for p in /proc/[0-9]*; do
      [ -r "$p/comm" ] || continue
      if [ "$(cat "$p/comm" 2>/dev/null)" = "pgbench" ]; then
        n=$((n + 1))
      fi
    done
    echo "$n"
  ' 2>/dev/null || echo 0)"
  [ "${cnt}" -gt 0 ]
}

stop_workers_internal() {
  dc exec -T workload-runner bash -lc "
    mkdir -p '${STATE_DIR}' && chmod 0700 '${STATE_DIR}'
    touch '${STATE_DIR}/stop'
    for f in '${STATE_DIR}'/*.sup.pid; do
      [ -f \"\$f\" ] || continue
      pid=\$(cat \"\$f\" 2>/dev/null || true)
      [ -n \"\${pid}\" ] && kill -TERM \"\${pid}\" 2>/dev/null || true
    done
    kill_pgb() {
      local sig=\"\$1\" any=0
      for p in /proc/[0-9]*; do
        [ -r \"\$p/comm\" ] || continue
        if [ \"\$(cat \"\$p/comm\" 2>/dev/null)\" = 'pgbench' ]; then
          kill \"-\${sig}\" \"\${p#/proc/}\" 2>/dev/null || true
          any=1
        fi
      done
      return \$((1 - any))
    }
    kill_pgb TERM || true
    for _ in 1 2 3 4 5 6; do
      found=0
      for p in /proc/[0-9]*; do
        [ -r \"\$p/comm\" ] && [ \"\$(cat \"\$p/comm\" 2>/dev/null)\" = 'pgbench' ] && found=1 && break
      done
      [ \"\${found}\" -eq 0 ] && break
      sleep 0.5
    done
    kill_pgb KILL || true
    rm -f '${STATE_DIR}'/*.pid
  " >/dev/null
}

start_one_supervisor() {
  local cluster="$1" clients="$2" rate="$3"
  local jobs="${clients}"
  if [ "${jobs}" -gt 4 ]; then
    jobs=4
  fi
  local host user db rate_flag=""
  case "${cluster}" in
    nano)  host="nano-proxy";  user="postgres"; db="postgres" ;;
    pg)    host="pg-proxy";    user="app";      db="arenadb" ;;
    citus) host="citus-proxy"; user="app";      db="arenadb" ;;
  esac
  if [ "${rate}" -gt 0 ]; then
    rate_flag="-R ${rate}"
  fi

  dc exec -d workload-runner bash -lc "
    set -u
    mkdir -p '${STATE_DIR}' && chmod 0700 '${STATE_DIR}'
    rm -f '${STATE_DIR}/stop'
    echo \$\$ > '${STATE_DIR}/${cluster}.sup.pid'
    child_pid=''
    cleanup() {
      if [ -n \"\${child_pid}\" ]; then
        kill -TERM \"\${child_pid}\" 2>/dev/null || true
        wait \"\${child_pid}\" 2>/dev/null || true
      fi
      exit 0
    }
    trap cleanup TERM INT
    export PGPASSWORD=app_demo_pw
    : > '${STATE_DIR}/${cluster}.log'
    while [ ! -f '${STATE_DIR}/stop' ]; do
      pgbench -h '${host}' -p 5432 -U '${user}' -d '${db}' \
        -c '${clients}' -j '${jobs}' -T 3600 -n -M simple ${rate_flag} -P 30 \
        -f /arena/workload.sql >>'${STATE_DIR}/${cluster}.log' 2>&1 &
      child_pid=\$!
      wait \"\${child_pid}\" || true
      child_pid=''
      [ -f '${STATE_DIR}/stop' ] && break
      sleep 1
    done
  "
}

cmd_start() {
  ensure_stack_up
  local clients=8 rate=0 target="all" do_reset=0
  local prof_set=0 off_set=0 pg_sync_set=0 want_prof="" want_off="" want_pg_sync=""
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --clients|-c) clients="${2:?missing value for $1}"; shift 2 ;;
      --rate|-R)    rate="${2:?missing value for $1}"; shift 2 ;;
      --target|-t)  target="${2:?missing value for $1}"; shift 2 ;;
      --reset)      do_reset=1; shift ;;
      --nano-fast)  want_prof="fast"; prof_set=1; shift ;;
      --option-a)
        want_prof="parity"; prof_set=1
        want_pg_sync="on"; pg_sync_set=1
        shift
        ;;
      --option-b)
        want_prof="fast"; prof_set=1
        want_pg_sync="off"; pg_sync_set=1
        shift
        ;;
      --nano-profile)
        want_prof="$(validate_nano_profile "${2:?missing value for $1}")"
        prof_set=1
        shift 2
        ;;
      --nano-offload)
        want_off="$(validate_nano_offload "${2:?missing value for $1}")"
        off_set=1
        shift 2
        ;;
      --pg-sync)
        want_pg_sync="$(validate_pg_sync "${2:?missing value for $1}")"
        pg_sync_set=1
        shift 2
        ;;
      *) echo "unknown option for start: $1" >&2; return 2 ;;
    esac
  done

  if ! [[ "${clients}" =~ ^[1-9][0-9]*$ ]]; then
    echo "error: --clients must be a positive integer (got '${clients}')" >&2
    return 2
  fi
  if ! [[ "${rate}" =~ ^[0-9]+$ ]]; then
    echo "error: --rate must be >= 0 integer (got '${rate}')" >&2
    return 2
  fi
  local clusters
  clusters="$(resolve_clusters "${target}")"

  if [ "${do_reset}" -eq 1 ]; then
    local reset_args=()
    [ "${prof_set}" -eq 1 ] && reset_args+=(--nano-profile "${want_prof}")
    [ "${off_set}" -eq 1 ] && reset_args+=(--nano-offload "${want_off:-default}")
    [ "${pg_sync_set}" -eq 1 ] && reset_args+=(--pg-sync "${want_pg_sync}")
    cmd_reset "${reset_args[@]}"
  else
    if [ "${prof_set}" -eq 1 ] || [ "${off_set}" -eq 1 ]; then
      [ "${prof_set}" -eq 0 ] && want_prof="$(current_nano_profile)"
      [ "${off_set}" -eq 0 ] && want_off="$(current_nano_offload)"
      ensure_nano_profile "${want_prof}" "${want_off:-default}"
    fi
    if [ "${pg_sync_set}" -eq 1 ]; then
      ensure_pg_sync "${want_pg_sync}"
    fi
    stop_workers_internal
  fi

  local active_prof active_pg_sync
  active_prof="$(current_nano_profile)"
  active_pg_sync="$(current_pg_sync)"

  dc exec -T workload-runner bash -lc "
    mkdir -p '${STATE_DIR}' && chmod 0700 '${STATE_DIR}'
    rm -f '${STATE_DIR}/stop'
    cat > '${STATE_DIR}/meta.env' <<EOF
CLIENTS=${clients}
RATE=${rate}
TARGET=${target}
NANO_PROFILE=${active_prof}
STARTED_AT=\$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF
  "

  for c in ${clusters}; do
    start_one_supervisor "${c}" "${clients}" "${rate}"
  done

  sleep 1
  if ! is_load_running; then
    echo "warning: pgbench workers exited quickly; inspect logs inside workload-runner:${STATE_DIR}" >&2
    return 1
  fi

  local rate_desc="unthrottled"
  [ "${rate}" -gt 0 ] && rate_desc="${rate} TPS/cluster cap"
  echo "[workload] Continuous load RUNNING (targets=${target}, clients=${clients}, rate=${rate_desc}, nano_profile=${active_prof}, pg_sync=${active_pg_sync})."
  echo "[workload] Watch live in another terminal: ${HERE}/demo.sh top all"
}

cmd_stop() {
  ensure_stack_up
  stop_workers_internal
  echo "[workload] Continuous load STOPPED."
}

cmd_nano_profile() {
  ensure_stack_up
  if [ "$#" -eq 0 ] || [ "${1:-}" = "status" ] || [ "${1:-}" = "show" ]; then
    local cur_off
    cur_off="$(current_nano_offload)"
    echo "[nano] Active shard profile: $(current_nano_profile) (statement_offload=${cur_off:-default})"
    return 0
  fi

  local want_prof="" want_off="" prof_set=0 off_set=0
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --nano-fast|fast)
        want_prof="fast"
        prof_set=1
        shift
        ;;
      --nano-offload)
        want_off="$(validate_nano_offload "${2:?missing value for $1}")"
        off_set=1
        shift 2
        ;;
      default|safe|balanced|fast_ingest|agent|parity)
        want_prof="$(validate_nano_profile "$1")"
        prof_set=1
        shift
        ;;
      --nano-profile)
        want_prof="$(validate_nano_profile "${2:?missing value for $1}")"
        prof_set=1
        shift 2
        ;;
      *)
        echo "unknown nano-profile argument: $1 (expected default|safe|balanced|fast|fast_ingest|agent|parity [--nano-offload default|on|off])" >&2
        return 2
        ;;
    esac
  done
  [ "${prof_set}" -eq 0 ] && want_prof="$(current_nano_profile)"
  [ "${off_set}" -eq 0 ] && want_off="$(current_nano_offload)"
  ensure_nano_profile "${want_prof}" "${want_off:-default}"
}

cmd_pg_sync() {
  ensure_stack_up
  if [ "$#" -eq 0 ] || [ "${1:-}" = "status" ] || [ "${1:-}" = "show" ]; then
    echo "[pg-sync] Active PG & Citus synchronous_commit: $(current_pg_sync)"
    return 0
  fi
  case "$1" in
    on|off) ensure_pg_sync "$1" ;;
    *)
      echo "unknown pg-sync argument: $1 (expected on|off|status)" >&2
      return 2
      ;;
  esac
}

cmd_reset() {
  ensure_stack_up
  local resume=0 hard=0 clients_override=""
  local want_prof="default" want_off="" want_pg_sync="on"
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --resume)       resume=1; shift ;;
      --hard)         hard=1; shift ;;
      --clients|-c)   clients_override="${2:?missing value for $1}"; shift 2 ;;
      --nano-fast)    want_prof="fast"; shift ;;
      --option-a)     want_prof="parity"; want_pg_sync="on"; shift ;;
      --option-b)     want_prof="fast"; want_pg_sync="off"; shift ;;
      --nano-profile) want_prof="$(validate_nano_profile "${2:?missing value for $1}")"; shift 2 ;;
      --nano-offload) want_off="$(validate_nano_offload "${2:?missing value for $1}")"; shift 2 ;;
      --pg-sync)      want_pg_sync="$(validate_pg_sync "${2:?missing value for $1}")"; shift 2 ;;
      *) echo "unknown option for reset: $1" >&2; return 2 ;;
    esac
  done

  if [ -n "${clients_override}" ] && ! [[ "${clients_override}" =~ ^[1-9][0-9]*$ ]]; then
    echo "error: --clients must be a positive integer (got '${clients_override}')" >&2
    return 2
  fi

  local prev_clients=8 prev_rate=0 prev_target="all"
  eval "$(dc exec -T workload-runner bash -lc "[ -f '${STATE_DIR}/meta.env' ] && grep -E '^(CLIENTS|RATE|TARGET)=' '${STATE_DIR}/meta.env' || true" 2>/dev/null || true)"
  prev_clients="${clients_override:-${CLIENTS:-8}}"
  prev_rate="${RATE:-0}"
  prev_target="${TARGET:-all}"

  echo "[reset] Stopping any active workload drivers..."
  stop_workers_internal

  if [ "${hard}" -eq 1 ]; then
    echo "[reset] Performing hard container + volume rebuild (nano_profile=${want_prof}, pg_sync=${want_pg_sync})..."
    "${HERE}/demo.sh" down
    NANO_PROFILE="${want_prof}" NANO_STATEMENT_OFFLOAD="${want_off}" \
      "${HERE}/demo.sh" up --nano-profile "${want_prof}" --nano-offload "${want_off:-default}"
    ensure_pg_sync "${want_pg_sync}"
  else
    ensure_nano_profile "${want_prof}" "${want_off:-default}"
    ensure_pg_sync "${want_pg_sync}"
    echo "[reset] Restarting nano-proxy, pg-proxy, citus-proxy (clears RAM metrics & restores clean proxy.toml)..."
    dc restart nano-proxy pg-proxy citus-proxy >/dev/null
    wait_nano_sql nano-proxy 30
    wait_pg_sql pg-proxy 30
    wait_pg_sql citus-proxy 30
    echo "[reset] Resetting cluster databases & pg_stat counters..."
    dc exec -T workload-runner /bin/bash /arena/reset-clusters.sh
    rm -rf "${STAGE_DIR}/snapshots/"* 2>/dev/null || true
  fi

  if [ "${resume}" -eq 1 ]; then
    echo "[reset] Resuming continuous workload (targets=${prev_target}, clients=${prev_clients}, rate=${prev_rate}, nano_profile=$(current_nano_profile), pg_sync=$(current_pg_sync))..."
    cmd_start --clients "${prev_clients}" --rate "${prev_rate}" --target "${prev_target}"
  else
    echo "[reset] Done. Clusters and proxies are back at clean seeded baseline (nano_profile=$(current_nano_profile), pg_sync=$(current_pg_sync))."
  fi
}

cmd_status() {
  ensure_stack_up
  local state="STOPPED"
  if is_load_running; then
    state="RUNNING"
  fi
  local CLIENTS="" RATE="" TARGET="" STARTED_AT="" NANO_PROFILE=""
  eval "$(dc exec -T workload-runner bash -lc "[ -f '${STATE_DIR}/meta.env' ] && cat '${STATE_DIR}/meta.env' || true" 2>/dev/null || true)"
  local active_nano_prof active_pg_sync
  active_nano_prof="$(current_nano_profile)"
  active_pg_sync="$(current_pg_sync)"
  echo "[workload] State: ${state} | clients=${CLIENTS:-"-"} | rate=${RATE:-"-"} | target=${TARGET:-"-"} | nano_profile=${active_nano_prof} | pg_sync=${active_pg_sync} | last_started=${STARTED_AT:-"-"}"

  dc exec -T workload-runner bash -lc '
    export PGPASSWORD=app_demo_pw
    for row in \
      "nano nano-proxy postgres postgres" \
      "pg pg-proxy app arenadb" \
      "citus citus-proxy app arenadb"; do
      set -- $row
      c=$1 h=$2 u=$3 d=$4
      acc="$(psql -h "$h" -p 5432 -U "$u" -d "$d" -tAc "SELECT COUNT(*) FROM accounts" 2>/dev/null | tr -d "[:space:]" || echo "?")"
      upd="$(psql -h "$h" -p 5432 -U "$u" -d "$d" -tAc "SELECT MAX(updated_at) FROM accounts" 2>/dev/null | tr -d "[:space:]" || echo "?")"
      [ -z "$upd" ] && upd="0"
      led="$(psql -h "$h" -p 5432 -U "$u" -d "$d" -tAc "SELECT COUNT(*) FROM ledger_entries" 2>/dev/null | tr -d "[:space:]" || echo "?")"
      printf "  %-6s | accounts=%-5s | max_updated_at=%-8s | ledger_entries=%s\n" "$c" "${acc:-?}" "${upd:-?}" "${led:-?}"
    done
    for c in nano pg citus; do
      err_line="$(grep -E "pgbench: error:|ERROR:" "'"${STATE_DIR}"'/${c}.log" 2>/dev/null | tail -n 1 || true)"
      if [ -n "${err_line}" ]; then
        printf "  warning (%s log): %s\n" "$c" "${err_line}"
      fi
    done
  '

  echo "[workload] Sampling live telemetry (1.2s delta)..."
  local snap_json
  snap_json="$(dc exec -T top-console heliosdb-proxy top \
    --endpoints http://nano-proxy:9090,http://pg-proxy:9090,http://citus-proxy:9090 \
    --token "${TOKEN}" \
    --db-url 'postgres://app:app_demo_pw@citus-worker-1:5432/arenadb?sslmode=disable' \
    --db-url 'postgres://app:app_demo_pw@citus-worker-2:5432/arenadb?sslmode=disable' \
    --once --json 2>/dev/null || true)"
  if [ -n "${snap_json}" ]; then
    SNAP_JSON="${snap_json}" python3 - <<'PY'
import json, os
doc = json.loads(os.environ["SNAP_JSON"])
print(f"  Fleet  | total_qps={doc['proxy_aggregate']['total_qps']:.1f}/s | db_commit_tps={doc['db_cluster']['commit_tps']:.1f}/s | cache_hit={doc['proxy_aggregate']['cache_hit_ratio']*100:.1f}%")
for p in doc["proxies"]:
    print(f"  {p['node_id']:<12} | up={p['reachable']} | qps={p['total_qps']:>7.1f}/s | active_sess={p['sessions_active']} | lb={p['load_balancer']}")
PY
  fi
}

cmd_run() {
  cmd_start "$@"
  trap 'echo ""; echo "[workload] Caught interrupt — stopping workload..."; stop_workers_internal; exit 0' INT TERM

  local paused=0
  local saved_args=("$@")
  echo "[workload] Interactive mode: [r] reset+resume  [p] pause/resume  [q] stop & quit  (or Ctrl+C)"
  while true; do
    local line
    line="$(dc exec -T workload-runner bash -lc '
      export PGPASSWORD=app_demo_pw
      running=0
      for p in /proc/[0-9]*; do
        [ -r "$p/comm" ] && [ "$(cat "$p/comm" 2>/dev/null)" = "pgbench" ] && running=$((running + 1))
      done
      n=$(psql -h nano-proxy -p 5432 -U postgres -d postgres -tAc "SELECT COUNT(*) FROM ledger_entries" 2>/dev/null || echo ?)
      p=$(psql -h pg-proxy -p 5432 -U app -d arenadb -tAc "SELECT COUNT(*) FROM ledger_entries" 2>/dev/null || echo ?)
      c=$(psql -h citus-proxy -p 5432 -U app -d arenadb -tAc "SELECT COUNT(*) FROM ledger_entries" 2>/dev/null || echo ?)
      printf "workers=%s ledger_rows(nano=%s, pg=%s, citus=%s)" "$running" "$n" "$p" "$c"
    ' 2>/dev/null || echo "status_unavailable")"
    printf '[%s] %s | %s\n' "$(date -u +%H:%M:%S)" "$([ "${paused}" -eq 1 ] && echo PAUSED || echo ACTIVE)" "${line}"

    if [ -t 0 ]; then
      local key=""
      read -rsn1 -t 2 key || true
      case "${key}" in
        r|R)
          echo "[workload] Triggering live data + proxy reset..."
          cmd_reset --resume
          paused=0
          ;;
        p|P|s|S)
          if [ "${paused}" -eq 0 ]; then
            cmd_stop
            paused=1
          else
            cmd_start "${saved_args[@]}"
            paused=0
          fi
          ;;
        q|Q)
          cmd_stop
          exit 0
          ;;
      esac
    else
      sleep 2
    fi
  done
}

case "${1:-help}" in
  start)        shift; cmd_start "$@" ;;
  stop)         shift; cmd_stop "$@" ;;
  status)       shift; cmd_status "$@" ;;
  reset)        shift; cmd_reset "$@" ;;
  run)          shift; cmd_run "$@" ;;
  nano-profile) shift; cmd_nano_profile "$@" ;;
  pg-sync)      shift; cmd_pg_sync "$@" ;;
  *)
    cat <<USAGE
Usage: $(basename "$0") <command> [options]

Commands:
  start  [--clients N] [--rate TPS] [--target all|nano|pg|citus] [--reset]
         [--option-a | --option-b]
         [--nano-fast | --nano-profile MODE] [--nano-offload default|on|off]
         [--pg-sync on|off]
      Start continuous parallel pgbench traffic in background across target cluster(s).
  run    [--clients N] [--rate TPS] [--target all|nano|pg|citus] [--reset]
         [--option-a | --option-b]
         [--nano-fast | --nano-profile MODE] [--nano-offload default|on|off]
         [--pg-sync on|off]
      Foreground controller with live [r] reset+resume, [p] pause/resume, [q] stop & quit.
  status
      Show worker state, active Nano profile, PG/Citus sync mode, row growth, and live QPS / DB TPS.
  reset  [--resume] [--hard] [--clients N]
         [--option-a | --option-b]
         [--nano-fast | --nano-profile MODE] [--nano-offload default|on|off]
         [--pg-sync on|off]
      Stop load, restore default Nano profile & PG synchronous_commit=on (unless flagged),
      restart proxies, truncate & reseed all 3 clusters + pg_stat counters.
  nano-profile [default|safe|balanced|fast|fast_ingest|agent|parity|--nano-fast|status]
               [--nano-offload default|on|off]
      Optional exercise control: inspect or switch Nano shard profile without changing default mode.
  pg-sync [on|off|status]
      Inspect or switch PostgreSQL HA & Citus synchronous_commit (on|off) for parity runs.
  stop
      Stop all background pgbench workers cleanly.
USAGE
    ;;
esac
