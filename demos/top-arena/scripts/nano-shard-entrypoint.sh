#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="/var/lib/helios/data"
TOKEN_FILE="/var/lib/helios/move.token"
CFG_FILE="${DATA_DIR}/heliosdb.toml"
INIT_PID="/var/lib/helios/init.pid"

CLUSTER_ID="${CLUSTER_ID:?CLUSTER_ID env required}"
SHARD_ID="${SHARD_ID:?SHARD_ID env required}"
OWNED_RANGE="${OWNED_RANGE:?OWNED_RANGE env required}"
NANO_PROFILE="${NANO_PROFILE:-default}"
NANO_STATEMENT_OFFLOAD="${NANO_STATEMENT_OFFLOAD:-}"

case "${NANO_PROFILE}" in
  ""|default|safe|balanced|fast|fast_ingest|agent|parity) ;;
  *)
    echo "invalid NANO_PROFILE '${NANO_PROFILE}' (expected default|safe|balanced|fast|fast_ingest|agent|parity)" >&2
    exit 2
    ;;
esac

case "${NANO_STATEMENT_OFFLOAD}" in
  ""|default|on|off) ;;
  *)
    echo "invalid NANO_STATEMENT_OFFLOAD '${NANO_STATEMENT_OFFLOAD}' (expected default|on|off)" >&2
    exit 2
    ;;
esac

write_shard_config() {
  if [ -z "${NANO_PROFILE}" ] || [ "${NANO_PROFILE}" = "default" ]; then
    cat > "${CFG_FILE}" <<EOF
[shard]
move_listen = "0.0.0.0:9110"
move_token_file = "${TOKEN_FILE}"
EOF
  elif [ "${NANO_PROFILE}" = "parity" ]; then
    cat > "${CFG_FILE}" <<EOF
[storage]
wal_sync_mode = "sync"
durable_commit = true
time_travel_enabled = false

[shard]
move_listen = "0.0.0.0:9110"
move_token_file = "${TOKEN_FILE}"
EOF
  else
    cat > "${CFG_FILE}" <<EOF
profile = "${NANO_PROFILE}"

[shard]
move_listen = "0.0.0.0:9110"
move_token_file = "${TOKEN_FILE}"
EOF
  fi
}

if [ ! -f "${DATA_DIR}/NANO-NODE.json" ]; then
  heliosdb-nano init "${DATA_DIR}" --cluster-id "${CLUSTER_ID}" --shard-id "${SHARD_ID}"
  printf '7a9d31c8e2045b6f1c8390a4d7e62b55f0913e28c4b67a08d5e19234b6c7d8e9\n' > "${TOKEN_FILE}"
  chmod 0600 "${TOKEN_FILE}"
  write_shard_config

  heliosdb-nano start \
    --daemon \
    --pid-file "${INIT_PID}" \
    --data-dir "${DATA_DIR}" \
    --config "${CFG_FILE}" \
    --listen 127.0.0.1 \
    --port 15432 \
    --http-port 0 \
    --auth trust

  ready=0
  for _ in $(seq 1 60); do
    if [ -S "${DATA_DIR}/.s.hdb.admin" ]; then
      if heliosdb-nano shard identity --data-dir "${DATA_DIR}" >/dev/null 2>&1; then
        ready=1
        break
      fi
    fi
    sleep 0.25
  done
  if [ "${ready}" -ne 1 ]; then
    echo "shard ${SHARD_ID} did not become ready on admin socket during init" >&2
    exit 1
  fi

  heliosdb-nano shard set-map --data-dir "${DATA_DIR}" --yes 1 "${OWNED_RANGE}"
  heliosdb-nano stop --pid-file "${INIT_PID}" --data-dir "${DATA_DIR}" --timeout 20
fi

write_shard_config
if [ "${NANO_STATEMENT_OFFLOAD}" = "on" ] || [ "${NANO_STATEMENT_OFFLOAD}" = "off" ]; then
  export HELIOSDB_NANO_STATEMENT_OFFLOAD="${NANO_STATEMENT_OFFLOAD}"
else
  unset HELIOSDB_NANO_STATEMENT_OFFLOAD
fi
echo "[nano-shard] Starting ${SHARD_ID} (profile=${NANO_PROFILE:-default}, statement_offload=${NANO_STATEMENT_OFFLOAD:-default})"

exec heliosdb-nano start \
  --data-dir "${DATA_DIR}" \
  --config "${CFG_FILE}" \
  --listen 0.0.0.0 \
  --port 5432 \
  --http-port 0 \
  --auth trust \
  --allow-insecure-trust \
  --max-connections 256
