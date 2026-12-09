#!/usr/bin/env bash
set -euo pipefail

export PGPASSWORD="${PGPASSWORD:-app_demo_pw}"

wait_pg() {
  local host="$1" user="$2" db="$3"
  for _ in $(seq 1 60); do
    if psql -h "${host}" -p 5432 -U "${user}" -d "${db}" -tAc "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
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
    sleep 0.5
  done
  echo "timed out waiting for proxy admin API http://${host}:9090" >&2
  return 1
}

seed_nano_accounts_fast() {
  local sql=""
  for t in $(seq 1 24); do
    local vals=""
    for a in $(seq 1 10); do
      if [ -n "${vals}" ]; then
        vals="${vals}, "
      fi
      vals="${vals}(${t}, ${a}, 'USD', 10000, 0)"
    done
    sql="${sql}INSERT INTO accounts (tenant_id, account_id, currency, balance, updated_at) VALUES ${vals};"$'\n'
  done
  printf '%s' "${sql}" | psql -h nano-proxy -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 >/dev/null
}

echo "[reset] Ensuring backend nodes and proxies are reachable..."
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
wait_pg nano-proxy postgres postgres
wait_pg pg-proxy app arenadb
wait_pg citus-proxy app arenadb

# -----------------------------------------------------------------------------
# Cluster 1: Sharded HeliosDB-Nano 5.0
# -----------------------------------------------------------------------------
echo "[reset] Resetting HeliosDB-Nano 5.0 shards and seeding 240 accounts..."
for s in nano-shard-0 nano-shard-1 nano-shard-2; do
  psql -h "${s}" -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
TRUNCATE TABLE ledger_entries;
TRUNCATE TABLE accounts;
SQL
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
seed_nano_accounts_fast

# -----------------------------------------------------------------------------
# Cluster 2: Regular PostgreSQL 18.4 HA Cluster (Primary + 2 Replicas)
# -----------------------------------------------------------------------------
echo "[reset] Resetting PostgreSQL 18.4 HA data and pg_stat counters..."
psql -h pg-primary -p 5432 -U app -d arenadb -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
TRUNCATE TABLE ledger_entries, accounts;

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
FROM generate_series(1, 24) AS t, generate_series(1, 10) AS a;

SELECT pg_stat_reset();
SQL

# -----------------------------------------------------------------------------
# Cluster 3: Citus 13 Distributed Cluster (Coordinator + 2 Workers)
# -----------------------------------------------------------------------------
echo "[reset] Resetting Citus 13 distributed data and pg_stat counters..."
psql -h citus-coord -p 5432 -U app -d arenadb -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
TRUNCATE TABLE ledger_entries, accounts;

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
FROM generate_series(1, 24) AS t, generate_series(1, 10) AS a;

SELECT pg_stat_reset();
SQL
for w in citus-worker-1 citus-worker-2; do
  psql -h "${w}" -p 5432 -U app -d arenadb -v ON_ERROR_STOP=1 -c "SELECT pg_stat_reset();" >/dev/null
done

echo "[reset] Verified clean baseline state across all 3 clusters:"
printf "  %-10s | accounts=%s | currencies=%s | ledger_entries=%s\n" "nano" \
  "$(psql -h nano-proxy -p 5432 -U postgres -d postgres -tAc 'SELECT COUNT(*) FROM accounts' | tr -d '[:space:]')" \
  "$(psql -h nano-proxy -p 5432 -U postgres -d postgres -tAc 'SELECT COUNT(*) FROM currencies' | tr -d '[:space:]')" \
  "$(psql -h nano-proxy -p 5432 -U postgres -d postgres -tAc 'SELECT COUNT(*) FROM ledger_entries' | tr -d '[:space:]')"
printf "  %-10s | accounts=%s | currencies=%s | ledger_entries=%s\n" "pg" \
  "$(psql -h pg-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM accounts' | tr -d '[:space:]')" \
  "$(psql -h pg-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM currencies' | tr -d '[:space:]')" \
  "$(psql -h pg-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM ledger_entries' | tr -d '[:space:]')"
printf "  %-10s | accounts=%s | currencies=%s | ledger_entries=%s\n" "citus" \
  "$(psql -h citus-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM accounts' | tr -d '[:space:]')" \
  "$(psql -h citus-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM currencies' | tr -d '[:space:]')" \
  "$(psql -h citus-proxy -p 5432 -U app -d arenadb -tAc 'SELECT COUNT(*) FROM ledger_entries' | tr -d '[:space:]')"
