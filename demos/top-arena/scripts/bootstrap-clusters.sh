#!/usr/bin/env bash
set -euo pipefail

export PGPASSWORD="${PGPASSWORD:-app_demo_pw}"

wait_pg() {
  local host="$1" user="$2" db="$3"
  for _ in $(seq 1 90); do
    if psql -h "${host}" -p 5432 -U "${user}" -d "${db}" -tAc "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "timed out waiting for PostgreSQL endpoint ${host}:5432 (${db})" >&2
  return 1
}

wait_proxy_admin() {
  local host="$1"
  for _ in $(seq 1 60); do
    if (echo > "/dev/tcp/${host}/9090") >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "timed out waiting for proxy admin API http://${host}:9090" >&2
  return 1
}

echo "[bootstrap] Waiting for backend nodes and proxies..."
for h in nano-shard-0 nano-shard-1 nano-shard-2; do
  wait_pg "${h}" postgres postgres
done
wait_pg pg-primary app arenadb
wait_pg pg-replica-1 app arenadb
wait_pg pg-replica-2 app arenadb
wait_pg citus-worker-1 app arenadb
wait_pg citus-worker-2 app arenadb
wait_pg citus-coord app arenadb

for p in nano-proxy pg-proxy citus-proxy; do
  wait_proxy_admin "${p}"
done

# -----------------------------------------------------------------------------
# Cluster 1: Sharded HeliosDB-Nano 5.0 (16,384 hash slots across 3 shard nodes)
# -----------------------------------------------------------------------------
echo "[bootstrap] Initializing Nano 5.0 sharded schema and seed rows..."
NANO_DDL="
CREATE TABLE IF NOT EXISTS currencies (
  code TEXT PRIMARY KEY,
  rate_usd NUMERIC NOT NULL
) SHARD REFERENCE;

CREATE TABLE IF NOT EXISTS accounts (
  tenant_id BIGINT NOT NULL,
  account_id BIGINT NOT NULL,
  currency TEXT NOT NULL,
  balance BIGINT NOT NULL,
  updated_at BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, account_id)
) SHARD KEY (tenant_id);

CREATE TABLE IF NOT EXISTS ledger_entries (
  tenant_id BIGINT NOT NULL,
  entry_id BIGINT NOT NULL,
  account_id BIGINT NOT NULL,
  amount_cents BIGINT NOT NULL,
  kind TEXT NOT NULL,
  PRIMARY KEY (tenant_id, entry_id)
) SHARD KEY (tenant_id);
"
for s in nano-shard-0 nano-shard-1 nano-shard-2; do
  psql -h "${s}" -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 -c "${NANO_DDL}" >/dev/null
  cnt="$(psql -h "${s}" -p 5432 -U postgres -d postgres -tAc "SELECT COUNT(*) FROM currencies" | tr -d '[:space:]')"
  if [ "${cnt}" = "0" ]; then
    psql -h "${s}" -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
BEGIN;
SET LOCAL hdb.reference_broadcast = on;
INSERT INTO currencies (code, rate_usd) VALUES
  ('USD', 1.00),
  ('EUR', 1.08),
  ('GBP', 1.27),
  ('JPY', 0.0067),
  ('CAD', 0.74),
  ('CHF', 1.13);
COMMIT;
SQL
  fi
done

nano_accounts="$(psql -h nano-proxy -p 5432 -U postgres -d postgres -tAc "SELECT COUNT(*) FROM accounts" | tr -d '[:space:]')"
if [ "${nano_accounts}" = "0" ]; then
  sql=""
  for t in $(seq 1 24); do
    vals=""
    for a in $(seq 1 10); do
      if [ -n "${vals}" ]; then
        vals="${vals}, "
      fi
      vals="${vals}(${t}, ${a}, 'USD', 10000, 0)"
    done
    sql="${sql}INSERT INTO accounts (tenant_id, account_id, currency, balance, updated_at) VALUES ${vals};"$'\n'
  done
  printf '%s' "${sql}" | psql -h nano-proxy -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 >/dev/null
fi

# -----------------------------------------------------------------------------
# Cluster 2: Regular PostgreSQL 18.4 HA Cluster (Primary + 2 Replicas)
# -----------------------------------------------------------------------------
echo "[bootstrap] Initializing PostgreSQL 18.4 HA schema and seed rows..."
psql -h pg-primary -p 5432 -U app -d arenadb -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE TABLE IF NOT EXISTS currencies (
  code TEXT PRIMARY KEY,
  rate_usd NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
  tenant_id BIGINT NOT NULL,
  account_id BIGINT NOT NULL,
  currency TEXT NOT NULL,
  balance BIGINT NOT NULL,
  updated_at BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, account_id)
);

CREATE TABLE IF NOT EXISTS ledger_entries (
  tenant_id BIGINT NOT NULL,
  entry_id BIGINT NOT NULL,
  account_id BIGINT NOT NULL,
  amount_cents BIGINT NOT NULL,
  kind TEXT NOT NULL,
  PRIMARY KEY (tenant_id, entry_id)
);

INSERT INTO currencies (code, rate_usd) VALUES
  ('USD', 1.00),
  ('EUR', 1.08),
  ('GBP', 1.27),
  ('JPY', 0.0067),
  ('CAD', 0.74),
  ('CHF', 1.13)
ON CONFLICT (code) DO NOTHING;

INSERT INTO accounts (tenant_id, account_id, currency, balance, updated_at)
SELECT t, a, 'USD', 10000, 0
FROM generate_series(1, 24) AS t, generate_series(1, 10) AS a
ON CONFLICT (tenant_id, account_id) DO NOTHING;
SQL

# -----------------------------------------------------------------------------
# Cluster 3: Citus 13 Distributed Cluster (Coordinator + 2 Workers)
# -----------------------------------------------------------------------------
echo "[bootstrap] Initializing Citus 13 workers, distributed schema, and seed rows..."
psql -h citus-coord -p 5432 -U app -d arenadb -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
SELECT citus_set_coordinator_host('citus-coord', 5432);
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename = 'citus-worker-1' AND nodeport = 5432) THEN
    PERFORM citus_add_node('citus-worker-1', 5432);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename = 'citus-worker-2' AND nodeport = 5432) THEN
    PERFORM citus_add_node('citus-worker-2', 5432);
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS currencies (
  code TEXT PRIMARY KEY,
  rate_usd NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
  tenant_id BIGINT NOT NULL,
  account_id BIGINT NOT NULL,
  currency TEXT NOT NULL,
  balance BIGINT NOT NULL,
  updated_at BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, account_id)
);

CREATE TABLE IF NOT EXISTS ledger_entries (
  tenant_id BIGINT NOT NULL,
  entry_id BIGINT NOT NULL,
  account_id BIGINT NOT NULL,
  amount_cents BIGINT NOT NULL,
  kind TEXT NOT NULL,
  PRIMARY KEY (tenant_id, entry_id)
);

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'currencies'::regclass) THEN
    PERFORM create_reference_table('currencies');
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'accounts'::regclass) THEN
    PERFORM create_distributed_table('accounts', 'tenant_id');
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'ledger_entries'::regclass) THEN
    PERFORM create_distributed_table('ledger_entries', 'tenant_id', colocate_with => 'accounts');
  END IF;
END $$;

INSERT INTO currencies (code, rate_usd) VALUES
  ('USD', 1.00),
  ('EUR', 1.08),
  ('GBP', 1.27),
  ('JPY', 0.0067),
  ('CAD', 0.74),
  ('CHF', 1.13)
ON CONFLICT (code) DO NOTHING;

INSERT INTO accounts (tenant_id, account_id, currency, balance, updated_at)
SELECT t, a, 'USD', 10000, 0
FROM generate_series(1, 24) AS t, generate_series(1, 10) AS a
ON CONFLICT (tenant_id, account_id) DO NOTHING;
SQL

echo "[bootstrap] Verifying seed parity across all 3 clusters:"
printf "  %-10s | accounts=%s | currencies=%s\n" "nano" \
  "$(psql -h nano-proxy -p 5432 -U postgres -d postgres -tAc 'SELECT COUNT(*) FROM accounts' | tr -d '[:space:]')" \
  "$(psql -h nano-proxy -p 5432 -U postgres -d postgres -tAc 'SELECT COUNT(*) FROM currencies' | tr -d '[:space:]')"
printf "  %-10s | accounts=%s | currencies=%s\n" "pg" \
  "$(psql -h pg-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM accounts' | tr -d '[:space:]')" \
  "$(psql -h pg-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM currencies' | tr -d '[:space:]')"
printf "  %-10s | accounts=%s | currencies=%s\n" "citus" \
  "$(psql -h citus-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM accounts' | tr -d '[:space:]')" \
  "$(psql -h citus-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM currencies' | tr -d '[:space:]')"
