#!/usr/bin/env bash
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${HERE}/../.." && pwd)"
COMPOSE_FILE="${HERE}/docker-compose.yml"
PROJECT_NAME="helios-top-arena"
STAGE_DIR="${HELIOS_TOP_ARENA_STAGE:-${HOME}/.cache/helios-builds/top-arena-stage}"
TOKEN="arena-demo-token"

export PATH="${HOME}/.cargo/bin:${PATH}"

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

find_proxy_bin() {
  if [ -n "${PROXY_BIN:-}" ] && [ -x "${PROXY_BIN}" ]; then
    printf '%s\n' "${PROXY_BIN}"
    return 0
  fi
  if [ -x "${REPO_ROOT}/target/release/heliosdb-proxy" ]; then
    printf '%s\n' "${REPO_ROOT}/target/release/heliosdb-proxy"
    return 0
  fi
  echo "[arena] Building heliosdb-proxy release binary..." >&2
  (
    cd "${REPO_ROOT}"
    if [ -n "${BUILDSLOT:-}" ] && [ -x "${BUILDSLOT}" ]; then
      "${BUILDSLOT}" cargo build --release --features all-features,postgres-topology
    elif command -v buildslot >/dev/null 2>&1; then
      buildslot cargo build --release --features all-features,postgres-topology
    else
      cargo build --release --features all-features,postgres-topology
    fi
  )
  printf '%s\n' "${REPO_ROOT}/target/release/heliosdb-proxy"
}

find_nano_bin() {
  if [ -n "${NANO_BIN:-}" ] && [ -x "${NANO_BIN}" ]; then
    printf '%s\n' "${NANO_BIN}"
    return 0
  fi
  for cand in \
    "${HOME}/.cache/helios-builds/nano-5/src-target/release/heliosdb-nano" \
    "$(command -v heliosdb-nano 2>/dev/null || true)"; do
    if [ -n "${cand}" ] && [ -x "${cand}" ]; then
      printf '%s\n' "${cand}"
      return 0
    fi
  done
  echo "error: heliosdb-nano binary not found; set NANO_BIN=/path/to/heliosdb-nano" >&2
  return 1
}

stage_and_build_image() {
  local proxy_bin nano_bin
  proxy_bin="$(find_proxy_bin)"
  nano_bin="$(find_nano_bin)"

  mkdir -p "${STAGE_DIR}/bin" "${STAGE_DIR}/snapshots"
  chmod 0700 "${STAGE_DIR}" "${STAGE_DIR}/snapshots"
  cp -f "${proxy_bin}" "${STAGE_DIR}/bin/heliosdb-proxy"
  cp -f "${nano_bin}" "${STAGE_DIR}/bin/heliosdb-nano"
  chmod 0755 "${STAGE_DIR}/bin/heliosdb-proxy" "${STAGE_DIR}/bin/heliosdb-nano"
  cp -f "${HERE}/Dockerfile.runtime" "${STAGE_DIR}/Dockerfile.runtime"

  echo "[arena] Validating proxy configs with check --strict..."
  for cfg in nano-proxy.toml pg-proxy.toml citus-proxy.toml; do
    "${STAGE_DIR}/bin/heliosdb-proxy" check --strict -c "${HERE}/configs/${cfg}" >/dev/null
  done

  echo "[arena] Building local runtime image helios-top-arena-runtime:local..."
  run_docker build --pull=false -t helios-top-arena-runtime:local \
    -f "${STAGE_DIR}/Dockerfile.runtime" "${STAGE_DIR}"
}

top_args_for() {
  local target="$1"
  case "${target}" in
    nano)
      printf '%s\n' --admin http://nano-proxy:9090 --token "${TOKEN}"
      ;;
    pg)
      printf '%s\n' --admin http://pg-proxy:9090 --token "${TOKEN}"
      ;;
    citus)
      printf '%s\n' --admin http://citus-proxy:9090 --token "${TOKEN}" \
        --db-url 'postgres://app:app_demo_pw@citus-worker-1:5432/arenadb?sslmode=disable' \
        --db-url 'postgres://app:app_demo_pw@citus-worker-2:5432/arenadb?sslmode=disable'
      ;;
    all)
      printf '%s\n' --endpoints http://nano-proxy:9090,http://pg-proxy:9090,http://citus-proxy:9090 \
        --token "${TOKEN}" \
        --db-url 'postgres://app:app_demo_pw@citus-worker-1:5432/arenadb?sslmode=disable' \
        --db-url 'postgres://app:app_demo_pw@citus-worker-2:5432/arenadb?sslmode=disable'
      ;;
    *)
      echo "unknown cluster target: ${target} (use nano|pg|citus|all)" >&2
      return 2
      ;;
  esac
}

run_top() {
  local target="${1:-all}"
  shift || true
  local args=()
  while IFS= read -r line; do
    args+=("${line}")
  done < <(top_args_for "${target}")

  local exec_flags=(-T)
  if [ -t 0 ] && [ -t 1 ]; then
    exec_flags=()
  fi
  dc exec "${exec_flags[@]}" top-console heliosdb-proxy top "${args[@]}" "$@"
}

cmd_up() {
  local want_prof="${NANO_PROFILE:-default}" want_off="${NANO_STATEMENT_OFFLOAD:-}"
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --nano-fast)    want_prof="fast"; shift ;;
      --nano-profile) want_prof="${2:?missing value for $1}"; shift 2 ;;
      --nano-offload)
        want_off="${2:?missing value for $1}"
        [ "${want_off}" = "default" ] && want_off=""
        shift 2
        ;;
      *) echo "unknown option for up: $1" >&2; return 2 ;;
    esac
  done
  stage_and_build_image
  echo "[arena] Starting 3-cluster Docker Compose stack (${PROJECT_NAME}, nano_profile=${want_prof})..."
  NANO_PROFILE="${want_prof}" NANO_STATEMENT_OFFLOAD="${want_off}" dc up -d --remove-orphans
  echo "[arena] Bootstrapping identical schema and seed rows..."
  dc exec -T workload-runner /bin/bash /arena/bootstrap-clusters.sh
  echo "[arena] Ready. Launch live top with:"
  echo "  $0 top nano"
  echo "  $0 top pg"
  echo "  $0 top citus"
  echo "  $0 top all"
}

cmd_workload() {
  local duration="" clients=""
  local want_prof="" want_off="" want_pg_sync="" prof_set=0 off_set=0 pg_sync_set=0
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --nano-fast)
        want_prof="fast"
        prof_set=1
        shift
        ;;
      --option-a)
        want_prof="parity"
        prof_set=1
        want_pg_sync="on"
        pg_sync_set=1
        shift
        ;;
      --option-b)
        want_prof="fast"
        prof_set=1
        want_pg_sync="off"
        pg_sync_set=1
        shift
        ;;
      --nano-profile)
        want_prof="${2:?missing value for $1}"
        prof_set=1
        shift 2
        ;;
      --nano-offload)
        want_off="${2:?missing value for $1}"
        off_set=1
        shift 2
        ;;
      --pg-sync)
        want_pg_sync="${2:?missing value for $1}"
        pg_sync_set=1
        shift 2
        ;;
      *)
        if [ -z "${duration}" ]; then
          duration="$1"
        elif [ -z "${clients}" ]; then
          clients="$1"
        else
          echo "unknown argument for workload: $1" >&2
          return 2
        fi
        shift
        ;;
    esac
  done
  duration="${duration:-25}"
  clients="${clients:-8}"

  if [ "${prof_set}" -eq 1 ] || [ "${off_set}" -eq 1 ]; then
    local prof_args=()
    [ "${prof_set}" -eq 1 ] && prof_args+=("${want_prof}")
    [ "${off_set}" -eq 1 ] && prof_args+=(--nano-offload "${want_off}")
    "${HERE}/workload.sh" nano-profile "${prof_args[@]}"
  fi
  if [ "${pg_sync_set}" -eq 1 ]; then
    "${HERE}/workload.sh" pg-sync "${want_pg_sync}"
  fi

  local warmup=4
  if [ "${duration}" -lt 10 ]; then
    warmup=2
  fi

  mkdir -p "${STAGE_DIR}/snapshots"
  chmod 0700 "${STAGE_DIR}" "${STAGE_DIR}/snapshots"
  rm -f "${STAGE_DIR}"/snapshots/*

  echo "[arena] Starting identical parallel pgbench workloads (${clients} clients, ${duration}s) across all 3 clusters..."
  dc exec -T workload-runner pgbench \
    -h nano-proxy -p 5432 -U postgres -d postgres \
    -c "${clients}" -j 4 -T "${duration}" -n -M simple -f /arena/workload.sql \
    >"${STAGE_DIR}/snapshots/pgbench-nano.log" 2>&1 &
  local pid_nano=$!

  dc exec -T workload-runner pgbench \
    -h pg-proxy -p 5432 -U app -d arenadb \
    -c "${clients}" -j 4 -T "${duration}" -n -M simple -f /arena/workload.sql \
    >"${STAGE_DIR}/snapshots/pgbench-pg.log" 2>&1 &
  local pid_pg=$!

  dc exec -T workload-runner pgbench \
    -h citus-proxy -p 5432 -U app -d arenadb \
    -c "${clients}" -j 4 -T "${duration}" -n -M simple -f /arena/workload.sql \
    >"${STAGE_DIR}/snapshots/pgbench-citus.log" 2>&1 &
  local pid_citus=$!

  sleep "${warmup}"
  echo "[arena] Capturing mid-workload live 'top' views concurrently (Topology, Shards, Sessions, SlowSQL, Cache)..."

  local cap_pids=()
  for cluster in nano pg citus all; do
    run_top "${cluster}" --tab topology --once --ascii --width 128 --height 34 \
      >"${STAGE_DIR}/snapshots/top-${cluster}-topology.txt" &
    cap_pids+=($!)
    run_top "${cluster}" --once --json \
      >"${STAGE_DIR}/snapshots/top-${cluster}.json" &
    cap_pids+=($!)
  done
  for p in "${cap_pids[@]}"; do
    wait "${p}"
  done

  cap_pids=()
  for cluster in nano pg citus all; do
    run_top "${cluster}" --tab shards --once --ascii --width 128 --height 28 \
      >"${STAGE_DIR}/snapshots/top-${cluster}-shards.txt" &
    cap_pids+=($!)
  done
  for tab in sessions slow cache pools; do
    run_top all --tab "${tab}" --once --ascii --width 128 --height 28 \
      >"${STAGE_DIR}/snapshots/top-all-${tab}.txt" &
    cap_pids+=($!)
  done
  for p in "${cap_pids[@]}"; do
    wait "${p}"
  done

  wait "${pid_nano}"
  wait "${pid_pg}"
  wait "${pid_citus}"

  echo ""
  echo "=== IDENTICAL WORKLOAD SUMMARY (${clients} clients, ${duration}s each) ==="
  python3 - "${STAGE_DIR}/snapshots" <<'PY'
import json, pathlib, re, sys

snap_dir = pathlib.Path(sys.argv[1])
print(f"{'Cluster':<10} {'pgbench TPS':>12} {'Avg Lat(ms)':>12} {'Failed':>8} {'Proxy QPS':>11} {'DB TPS':>10} {'CacheHit%':>10} {'Offload/s':>11} {'DBNodesUp':>10}")
print("-" * 102)
for name in ["nano", "pg", "citus"]:
    pb = (snap_dir / f"pgbench-{name}.log").read_text()
    tps_m = re.search(r"tps = ([0-9.]+)", pb)
    lat_m = re.search(r"latency average = ([0-9.]+) ms", pb)
    fail_m = re.search(r"number of failed transactions: (\d+)", pb)
    tps = float(tps_m.group(1)) if tps_m else 0.0
    lat = float(lat_m.group(1)) if lat_m else 0.0
    failed = int(fail_m.group(1)) if fail_m else 0
    doc = json.loads((snap_dir / f"top-{name}.json").read_text())
    pa = doc["proxy_aggregate"]
    dc = doc["db_cluster"]
    print(
        f"{name:<10} {tps:>12.1f} {lat:>12.3f} {failed:>8d} "
        f"{pa['total_qps']:>11.1f} {dc['commit_tps']:>10.1f} "
        f"{pa['cache_hit_ratio']*100.0:>9.1f}% {pa['offload_qps']:>11.1f} "
        f"{dc['nodes_reachable']}/{dc['nodes_total']:>8}"
    )
PY

  echo ""
  echo "Snapshots saved under ${STAGE_DIR}/snapshots/"
  for view in top-nano-topology.txt top-pg-topology.txt top-citus-topology.txt top-all-shards.txt top-all-sessions.txt top-all-slow.txt top-all-cache.txt; do
    echo ""
    echo "===== ${view} ====="
    cat "${STAGE_DIR}/snapshots/${view}"
  done
}

cmd_status() {
  dc ps --format "table {{.Name}}\t{{.State}}\t{{.Status}}\t{{.Ports}}"
  echo ""
  for cluster in nano pg citus; do
    echo "--- ${cluster} (--once --ascii) ---"
    run_top "${cluster}" --tab topology --once --ascii --width 122 --height 26 || true
  done
}

cmd_down() {
  echo "[arena] Stopping and removing ${PROJECT_NAME} containers, network, and volumes..."
  dc down -v --remove-orphans
  rm -rf "${STAGE_DIR}"
}

case "${1:-help}" in
  up)           shift; cmd_up "$@" ;;
  top)          shift; run_top "$@" ;;
  workload)     shift; cmd_workload "$@" ;;
  continuous|load) shift; exec "${HERE}/workload.sh" "$@" ;;
  stop-load)    shift; exec "${HERE}/workload.sh" stop "$@" ;;
  reset)        shift; exec "${HERE}/workload.sh" reset "$@" ;;
  nano-profile) shift; exec "${HERE}/workload.sh" nano-profile "$@" ;;
  pg-sync)      shift; exec "${HERE}/workload.sh" pg-sync "$@" ;;
  status)       shift; cmd_status "$@" ;;
  down)         shift; cmd_down "$@" ;;
  *)
    cat <<USAGE
Usage: $(basename "$0") <command> [args]

Commands:
  up [--nano-fast] [--nano-profile MODE] [--nano-offload default|on|off]
                              Stage binaries, validate --strict configs, boot 3 clusters & seed identical data
  top <nano|pg|citus|all>     Attach live interactive 'heliosdb-proxy top' inside isolated top-console
  workload [secs] [clients] [--option-a | --option-b]
           [--nano-fast | --nano-profile MODE] [--nano-offload default|on|off] [--pg-sync on|off]
                              Run timed identical pgbench benchmark on all 3 clusters & snapshot top views
  continuous <subcmd> [opts]  Continuous workload controller (start|run|status|reset|nano-profile|pg-sync|stop; wraps workload.sh)
  reset [--resume] [--hard] [--clients N] [--option-a | --option-b]
        [--nano-fast | --nano-profile MODE] [--pg-sync on|off]
                              Reset all 3 DBs to seeded baseline + proxies (restores defaults unless flagged)
  nano-profile [MODE|--nano-fast|status] [--nano-offload default|on|off]
                              Optional exercise control: switch or inspect Nano shard profile
  pg-sync [on|off|status]     Inspect or switch PG HA & Citus synchronous_commit (on|off) for parity runs
  stop-load                   Stop continuous workload drivers cleanly
  status                      Show container states and one-frame top health per cluster
  down                        Tear down all top-arena containers, network, and volumes
USAGE
    ;;
esac
