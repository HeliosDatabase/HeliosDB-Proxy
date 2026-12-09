#!/usr/bin/env bash
set -euo pipefail

REPLICA_NAME="${REPLICA_NAME:?REPLICA_NAME env required}"
TARGET_PGDATA="${PGDATA:-/var/lib/postgresql/18/docker}"
export PGPASSWORD="${PGPASSWORD:-app_demo_pw}"

until pg_isready -h pg-primary -p 5432 -U app -d arenadb >/dev/null 2>&1; do
  sleep 1
done

mkdir -p "${TARGET_PGDATA}"
if [ ! -f "${TARGET_PGDATA}/PG_VERSION" ]; then
  rm -rf "${TARGET_PGDATA:?}/"*
  pg_basebackup -h pg-primary -p 5432 -U app -D "${TARGET_PGDATA}" -Fp -Xs -P -R
  echo "primary_conninfo = 'host=pg-primary port=5432 user=app password=${PGPASSWORD} application_name=${REPLICA_NAME}'" >> "${TARGET_PGDATA}/postgresql.auto.conf"
fi

chmod 0700 "${TARGET_PGDATA}"
exec postgres \
  -D "${TARGET_PGDATA}" \
  -c hot_standby=on \
  -c max_connections=256 \
  -c listen_addresses='*'
