#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
ARENA_DIR="${REPO_ROOT}/demos/top-arena"
PROJECT_NAME="${TOP_ARENA_PROJECT:-helios-top-arena}"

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

usage() {
  cat <<USAGE
Usage: $(basename "$0") <command> [options]

Manage and inspect the 3-cluster HeliosProxy + Nano 5.0 / PG 18.4 HA / Citus 13 arena
used for the Stock Defaults, Option A (strict sync durability), and Option B (async/group-commit)
benchmarks.

Commands:
  up [--nano-profile MODE] [--pg-sync on|off] [--nano-offload default|on|off]
      Boot fresh arena containers (honors NANO_BIN and PROXY_BIN env overrides) and apply modes.

  switch <stock|option-a|option-b|custom> [--nano-profile MODE] [--pg-sync on|off]
         [--nano-offload default|on|off] [--hard]
      Reset databases cleanly and switch all 3 clusters to the chosen parity configuration:
        stock     -> Nano default + PG/Citus synchronous_commit=on
        option-a  -> Nano parity (wal_sync_mode="sync", durable_commit=true, time_travel=false)
                     + PG/Citus synchronous_commit=on
        option-b  -> Nano fast (group_commit, durable_commit=false, time_travel=false)
                     + PG/Citus synchronous_commit=off
        custom    -> Explicit --nano-profile / --pg-sync / --nano-offload values

  verify
      Inspect running versions, Nano heliosdb.toml, redo ring / nano-lgwr thread state,
      and PostgreSQL / Citus fsync + synchronous_commit settings across all containers.

  down
      Tear down all arena containers, network, and persistent volumes.
USAGE
}

cmd_up() {
  local nano_prof="default" pg_sync="on" nano_offload="default"
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --nano-profile) nano_prof="${2:?missing value for $1}"; shift 2 ;;
      --pg-sync)      pg_sync="${2:?missing value for $1}"; shift 2 ;;
      --nano-offload) nano_offload="${2:?missing value for $1}"; shift 2 ;;
      -h|--help)      usage; return 0 ;;
      *) echo "unknown option for up: $1" >&2; return 2 ;;
    esac
  done

  "${ARENA_DIR}/demo.sh" up --nano-profile "${nano_prof}" --nano-offload "${nano_offload}"
  if [ "${pg_sync}" != "on" ]; then
    "${ARENA_DIR}/workload.sh" pg-sync "${pg_sync}"
  fi
  "${ARENA_DIR}/workload.sh" status
}

cmd_switch() {
  local mode="${1:?missing mode (stock|option-a|option-b|custom)}"
  shift
  local hard=0 nano_prof="" pg_sync="" nano_offload=""
  local extra_args=()

  while [ "$#" -gt 0 ]; do
    case "$1" in
      --hard)         hard=1; shift ;;
      --nano-profile) nano_prof="${2:?missing value for $1}"; shift 2 ;;
      --pg-sync)      pg_sync="${2:?missing value for $1}"; shift 2 ;;
      --nano-offload) nano_offload="${2:?missing value for $1}"; shift 2 ;;
      -h|--help)      usage; return 0 ;;
      *) echo "unknown option for switch: $1" >&2; return 2 ;;
    esac
  done

  [ "${hard}" -eq 1 ] && extra_args+=(--hard)
  [ -n "${nano_offload}" ] && extra_args+=(--nano-offload "${nano_offload}")

  case "${mode}" in
    stock|default)
      "${ARENA_DIR}/workload.sh" reset "${extra_args[@]}"
      ;;
    option-a|opt-a|a)
      "${ARENA_DIR}/workload.sh" reset --option-a "${extra_args[@]}"
      ;;
    option-b|opt-b|b)
      "${ARENA_DIR}/workload.sh" reset --option-b "${extra_args[@]}"
      ;;
    custom)
      [ -n "${nano_prof}" ] && extra_args+=(--nano-profile "${nano_prof}")
      [ -n "${pg_sync}" ] && extra_args+=(--pg-sync "${pg_sync}")
      "${ARENA_DIR}/workload.sh" reset "${extra_args[@]}"
      ;;
    *)
      echo "unknown switch mode: ${mode} (expected stock|option-a|option-b|custom)" >&2
      return 2
      ;;
  esac
}

cmd_verify() {
  "${ARENA_DIR}/workload.sh" status
  echo ""
  echo "=== Nano Shard Verification ==="
  for c in arena-nano-shard-0 arena-nano-shard-1 arena-nano-shard-2; do
    echo "--- ${c} ---"
    run_docker exec "${c}" heliosdb-nano --version || true
    run_docker exec "${c}" cat /var/lib/helios/data/heliosdb.toml || true
    run_docker logs --tail 100 "${c}" 2>&1 \
      | grep -E "Loading configuration|durability:|profile:|lgwr|redo" \
      | tail -n 5 || true
  done
  echo "--- arena-nano-shard-0 redo ring & worker threads ---"
  run_docker exec arena-nano-shard-0 ls -lh /var/lib/helios/data/redo/ 2>/dev/null || echo "  (no redo directory / Option A inactive)"
  run_docker exec arena-nano-shard-0 bash -lc \
    "grep -H . /proc/*/task/*/comm 2>/dev/null | grep -E 'nano|lgwr|wal' | head -n 20 || true"

  echo ""
  echo "=== PostgreSQL 18.4 HA & Citus 13 Settings ==="
  for c in arena-pg-primary arena-citus-coord arena-citus-worker-1 arena-citus-worker-2; do
    run_docker exec "${c}" psql -U app -d arenadb -tAc \
      "SELECT '${c}', current_setting('fsync'), current_setting('synchronous_commit'), current_setting('synchronous_standby_names');"
  done
}

cmd_down() {
  "${ARENA_DIR}/demo.sh" down
}

case "${1:-help}" in
  up)     shift; cmd_up "$@" ;;
  switch) shift; cmd_switch "$@" ;;
  verify) shift; cmd_verify "$@" ;;
  down)   shift; cmd_down "$@" ;;
  -h|--help|help|"") usage ;;
  *)
    echo "unknown command: $1" >&2
    usage >&2
    exit 2
    ;;
esac
