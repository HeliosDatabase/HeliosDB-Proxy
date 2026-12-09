#!/usr/bin/env bash
set -euo pipefail

PGDATA_DIR="${PGDATA:-/var/lib/postgresql/18/docker}"
if ! grep -q "host replication all" "${PGDATA_DIR}/pg_hba.conf"; then
  echo "host replication all 0.0.0.0/0 trust" >> "${PGDATA_DIR}/pg_hba.conf"
fi
if ! grep -q "host all all 0.0.0.0/0" "${PGDATA_DIR}/pg_hba.conf"; then
  echo "host all all 0.0.0.0/0 trust" >> "${PGDATA_DIR}/pg_hba.conf"
fi
