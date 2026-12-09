#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
ARENA_DIR="${REPO_ROOT}/demos/top-arena"
PROJECT_NAME="${TOP_ARENA_PROJECT:-helios-top-arena}"
STAGE_DIR="${XDG_CACHE_HOME:-${HOME}/.cache}/helios-builds/top-arena-stage"
ORIG_ARGS=("$@")

SUITE="all"
MODE="all"
TARGET_CLUSTER="all"
DUR_SIM=20
DUR_ISO=15
CLIENTS_STOCK=8
CLIENTS_PARITY="8,24"
CLIENTS_OPTA_DEFAULT="8,24,64"
CLIENTS_ISO=8
HARD_RESET=0
KEEP_LOGS=0
RESTORE_DEFAULT=1
OUT_DIR=""
JSON_OUT=""

run_docker() {
  if docker info >/dev/null 2>&1; then
    docker "$@"
  else
    local cmd="docker" arg
    for arg in "$@"; do
      cmd="${cmd} $(printf '%q' "${arg}")"
    done
    sg docker -c "${cmd}"
  fi
}

dc() {
  run_docker compose -p "${PROJECT_NAME}" -f "${ARENA_DIR}/docker-compose.yml" "$@"
}

usage() {
  cat <<USAGE
Usage: $(basename "$0") [options]

Reproduce the Stock Defaults, Option A (strict sync durability), and Option B (async/group-commit)
benchmarks on the 3-cluster HeliosProxy + Nano 5.0 / PG 18.4 HA / Citus 13 arena, including
simultaneous 3-cluster runs and isolated single-cluster runs.

Options:
  --suite <all|stock|option-a|option-a-c64|option-b>
      Which benchmark suite(s) to run (default: all; option-a includes c=8,24,64).
  --mode <all|simultaneous|isolated>
      Whether to run simultaneous 3-cluster workloads, isolated single-cluster runs, or both (default: all).
  --cluster <all|nano|pg|citus>
      Cluster filter for isolated mode (default: all).
  --duration-sim <secs>
      Duration in seconds for simultaneous 3-cluster runs (default: 20).
  --duration-iso <secs>
      Duration in seconds for isolated single-cluster runs (default: 15).
  --clients-stock <N>
      Client count for simultaneous Stock Defaults run (default: 8).
  --clients-parity <csv>
      Comma-separated client counts for simultaneous Option A/B runs (default: 8,24).
  --clients-iso <N>
      Client count for isolated single-cluster runs (default: 8).
  --hard-reset
      Tear down volumes and rebuild clean containers before starting.
  --output-dir <dir>
      Directory for raw benchmark logs (default: \$XDG_CACHE_HOME/helios-builds/top-arena-parity-results/<timestamp>).
  --json-out <file>
      Write parsed JSON summary to <file>.
  --keep-logs
      Retain raw pgbench and top snapshot files in --output-dir after parsing.
  --no-restore
      Leave the arena in the last benchmarked mode instead of restoring Stock Defaults at the end.
  -h, --help
      Show this help message.

Environment:
  NANO_BIN=/path/to/heliosdb-nano    Override Nano binary used on --hard-reset / up
  PROXY_BIN=/path/to/heliosdb-proxy  Override Proxy binary used on --hard-reset / up
  USE_SYSTEMD_RUN=1|0                Wrap benchmark steps in systemd-run 24G scope when available (default: 1)
USAGE
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --suite)          SUITE="${2:?missing value for $1}"; shift 2 ;;
    --mode)           MODE="${2:?missing value for $1}"; shift 2 ;;
    --cluster)        TARGET_CLUSTER="${2:?missing value for $1}"; shift 2 ;;
    --duration-sim)   DUR_SIM="${2:?missing value for $1}"; shift 2 ;;
    --duration-iso)   DUR_ISO="${2:?missing value for $1}"; shift 2 ;;
    --clients-stock)  CLIENTS_STOCK="${2:?missing value for $1}"; shift 2 ;;
    --clients-parity) CLIENTS_PARITY="${2:?missing value for $1}"; shift 2 ;;
    --clients-iso)    CLIENTS_ISO="${2:?missing value for $1}"; shift 2 ;;
    --hard-reset)     HARD_RESET=1; shift ;;
    --output-dir)     OUT_DIR="${2:?missing value for $1}"; shift 2 ;;
    --json-out)       JSON_OUT="${2:?missing value for $1}"; shift 2 ;;
    --keep-logs)      KEEP_LOGS=1; shift ;;
    --no-restore)     RESTORE_DEFAULT=0; shift ;;
    -h|--help)        usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

case "${SUITE}" in
  all|stock|option-a|option-a-c64|option-b) ;;
  *) echo "invalid --suite: ${SUITE}" >&2; exit 2 ;;
esac
case "${MODE}" in
  all|simultaneous|isolated) ;;
  *) echo "invalid --mode: ${MODE}" >&2; exit 2 ;;
esac
case "${TARGET_CLUSTER}" in
  all|nano|pg|citus) ;;
  *) echo "invalid --cluster: ${TARGET_CLUSTER}" >&2; exit 2 ;;
esac

if [ -z "${OUT_DIR}" ]; then
  OUT_DIR="${XDG_CACHE_HOME:-${HOME}/.cache}/helios-builds/top-arena-parity-results/$(date -u +%Y%m%dT%H%M%SZ)"
fi
mkdir -p "${OUT_DIR}"
chmod 0700 "${OUT_DIR}"

run_isolated_cluster() {
  local suite_key="$1" cl="$2" outdir="$3"
  local host user db warmup=4
  case "${cl}" in
    nano)  host="nano-proxy";  user="postgres"; db="postgres" ;;
    pg)    host="pg-proxy";    user="app";      db="arenadb" ;;
    citus) host="citus-proxy"; user="app";      db="arenadb" ;;
  esac
  [ "${DUR_ISO}" -lt 10 ] && warmup=2

  "${SCRIPT_DIR}/setup-environment.sh" switch "${suite_key}"
  echo "[bench] Running isolated ${cl} (${suite_key}, c=${CLIENTS_ISO}, ${DUR_ISO}s)..."
  dc exec -T workload-runner pgbench \
    -h "${host}" -p 5432 -U "${user}" -d "${db}" \
    -c "${CLIENTS_ISO}" -j 4 -T "${DUR_ISO}" -n -M simple -f /arena/workload.sql \
    >"${outdir}/pgbench-${cl}.log" 2>&1 &
  local pid=$!

  sleep "${warmup}"
  "${ARENA_DIR}/demo.sh" top "${cl}" --once --json >"${outdir}/top-${cl}.json" || true
  wait "${pid}"
  grep -E "transactions actually processed:|failed transactions:|latency average|tps =" "${outdir}/pgbench-${cl}.log" || true
}

run_suite() {
  local suite_key="$1" prefix="$2" extra_flag="$3" sim_clients_csv="$4"
  local cl c outdir

  echo ""
  echo "========================================================================"
  echo "Suite: ${suite_key} (simultaneous=${MODE}, clients=${sim_clients_csv}, isolated=${CLIENTS_ISO})"
  echo "========================================================================"

  if [ "${MODE}" = "all" ] || [ "${MODE}" = "simultaneous" ]; then
    local IFS=','
    for c in ${sim_clients_csv}; do
      outdir="${OUT_DIR}/${prefix}_par_c${c}"
      mkdir -p "${outdir}"
      chmod 0700 "${outdir}"
      "${SCRIPT_DIR}/setup-environment.sh" switch "${suite_key}"
      "${SCRIPT_DIR}/setup-environment.sh" verify
      echo "[bench] Running simultaneous ${suite_key} (c=${c}, ${DUR_SIM}s)..."
      if [ -n "${extra_flag}" ]; then
        "${ARENA_DIR}/demo.sh" workload "${DUR_SIM}" "${c}" "${extra_flag}"
      else
        "${ARENA_DIR}/demo.sh" workload "${DUR_SIM}" "${c}"
      fi
      cp -a "${STAGE_DIR}/snapshots/." "${outdir}/"
    done
  fi

  if [ "${MODE}" = "all" ] || [ "${MODE}" = "isolated" ]; then
    outdir="${OUT_DIR}/${prefix}_iso_c${CLIENTS_ISO}"
    mkdir -p "${outdir}"
    chmod 0700 "${outdir}"
    for cl in nano pg citus; do
      if [ "${TARGET_CLUSTER}" != "all" ] && [ "${TARGET_CLUSTER}" != "${cl}" ]; then
        continue
      fi
      run_isolated_cluster "${suite_key}" "${cl}" "${outdir}"
    done
  fi
}

run_main() {
  if [ "${HARD_RESET}" -eq 1 ]; then
    "${SCRIPT_DIR}/setup-environment.sh" switch stock --hard
  fi

  if [ "${SUITE}" = "all" ] || [ "${SUITE}" = "stock" ]; then
    run_suite "stock" "stock" "" "${CLIENTS_STOCK}"
  fi
  if [ "${SUITE}" = "all" ] || [ "${SUITE}" = "option-a" ]; then
    local opta_clients="${CLIENTS_OPTA_DEFAULT}"
    for arg in "${ORIG_ARGS[@]}"; do
      if [ "${arg}" = "--clients-parity" ]; then
        opta_clients="${CLIENTS_PARITY}"
        break
      fi
    done
    run_suite "option-a" "optA" "--option-a" "${opta_clients}"
  fi
  if [ "${SUITE}" = "option-a-c64" ]; then
    MODE="simultaneous"
    run_suite "option-a" "optA" "--option-a" "64"
  fi
  if [ "${SUITE}" = "all" ] || [ "${SUITE}" = "option-b" ]; then
    run_suite "option-b" "optB" "--option-b" "${CLIENTS_PARITY}"
  fi

  local parse_args=("${OUT_DIR}")
  [ -n "${JSON_OUT}" ] && parse_args+=(--json-out "${JSON_OUT}")
  "${SCRIPT_DIR}/parse-parity-results.py" "${parse_args[@]}"

  rm -rf "${STAGE_DIR}/snapshots/"* 2>/dev/null || true
  if [ "${KEEP_LOGS}" -eq 0 ]; then
    rm -rf "${OUT_DIR}"
  else
    echo "[bench] Raw logs preserved under ${OUT_DIR}"
  fi

  if [ "${RESTORE_DEFAULT}" -eq 1 ]; then
    "${ARENA_DIR}/workload.sh" reset
  fi
}

if [ "${SYSTEMD_WRAPPED:-0}" -ne 1 ] && [ "${USE_SYSTEMD_RUN:-1}" -eq 1 ] \
  && command -v systemd-run >/dev/null 2>&1 \
  && systemd-run --user --scope -p MemoryMax=24G -p MemorySwapMax=0 true >/dev/null 2>&1; then
  exec systemd-run --user --scope -p MemoryMax=24G -p MemorySwapMax=0 \
    env SYSTEMD_WRAPPED=1 "${SCRIPT_DIR}/$(basename "$0")" "${ORIG_ARGS[@]}"
else
  run_main
fi
