#!/usr/bin/env bash
# Containerized 6-driver & ORM end-to-end verification matrix (zero host installs).
#
# Starts a disposable PostgreSQL 18.4 container over --network host on a free
# loopback port, starts <proxy-binary> with:
#   - [pool_mode] mode = "transaction" (fail-closed defaults: reset_on_owner_change = false,
#     skip_clean_reset = false)
#   - [[pool_mode.overrides]] opt-in reset_on_owner_change = true for user = "fast_app"
#   - [commit_outcome] enabled = true (Row 37 commit-outcome token)
# and verifies all 6 targets inside containers:
#   1. psycopg3 (python:3.12-slim)   — psycopg 3 simple, prepared, tx, strict & fast_app
#   2. asyncpg  (python:3.12-slim)   — asyncpg prepared cache, tx, concurrency, strict & fast_app
#   3. pgx      (golang:1.23)        — pgx/v5 pgxpool prepared + simple + concurrent tx
#   4. pgjdbc   (eclipse-temurin:21) — pgjdbc Statement, PreparedStatement, tx, strict & fast_app
#   5. prisma   (node:22-slim)       — Prisma Client CRUD + $transaction on strict & fast_app
#   6. drizzle  (node:22-slim)       — Drizzle ORM over both node-postgres (pg) and postgres.js
#
# Usage:
#   scripts/regress/drivers-orm-matrix.sh <proxy-binary>
#
# Environment variables:
#   HELIOS_PG_IMAGE   PostgreSQL image (default: postgres:18.4-bookworm)
#   TARGETS           Comma-separated subset of psycopg3,asyncpg,pgx,pgjdbc,prisma,drizzle
#                     (default: psycopg3,asyncpg,pgx,pgjdbc,prisma,drizzle)
#   PYTHON_IMAGE      default: python:3.12-slim
#   GO_IMAGE          default: golang:1.23
#   NODE_IMAGE        default: node:22-slim
#   JAVA_IMAGE        default: eclipse-temurin:21
#   PGJDBC_VERSION    default: 42.7.5
#   PRISMA_VERSION    default: 5.22.0
#   OUT_DIR           Output directory for summary.json and per-target logs
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/temp.sh
. "$HERE/../lib/temp.sh"

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <proxy-binary>" >&2
  exit 2
fi

BIN="$1"
if [ ! -x "$BIN" ]; then
  echo "error: proxy binary is not executable: $BIN" >&2
  exit 2
fi
BIN="$(cd "$(dirname "$BIN")" && pwd)/$(basename "$BIN")"

for cmd in docker python3; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "error: required tool not found: $cmd" >&2
    exit 2
  fi
done

PG_IMAGE="${HELIOS_PG_IMAGE:-postgres:18.4-bookworm}"
PYTHON_IMAGE="${PYTHON_IMAGE:-python:3.12-slim}"
GO_IMAGE="${GO_IMAGE:-golang:1.23}"
NODE_IMAGE="${NODE_IMAGE:-node:22-slim}"
JAVA_IMAGE="${JAVA_IMAGE:-eclipse-temurin:21}"
PGJDBC_VERSION="${PGJDBC_VERSION:-42.7.5}"
PRISMA_VERSION="${PRISMA_VERSION:-5.22.0}"
TARGETS="${TARGETS:-psycopg3,asyncpg,pgx,pgjdbc,prisma,drizzle}"

WORK_DIR="$(hdb_mktemp_dir "drivers-orm-work-")"
if [ -n "${OUT_DIR:-}" ]; then
  hdb_ensure_private_dir "$OUT_DIR"
else
  OUT_DIR="$(mktemp -d "${HDB_PRIV_TMP}/drivers-orm.XXXXXX")"
  chmod 700 "$OUT_DIR"
fi

RUN_ID="$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
PG_CONT="hdb-orm-pg-${RUN_ID}"
PROXY_PID=""

cleanup() {
  local rc=$?
  set +e
  if [ -n "$PROXY_PID" ] && kill -0 "$PROXY_PID" 2>/dev/null; then
    kill -TERM "$PROXY_PID" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "$PROXY_PID" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
  fi
  if docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$PG_CONT"; then
    docker logs "$PG_CONT" >"$OUT_DIR/pg.log" 2>&1 || true
    docker rm -f "$PG_CONT" >/dev/null 2>&1 || true
  fi
  rm -rf "$WORK_DIR" 2>/dev/null || true
  exit "$rc"
}
trap cleanup EXIT

read -r PG_PORT PROXY_PORT ADMIN_PORT < <(
  python3 - <<'PY'
import socket
socks = []
ports = []
for _ in range(3):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    ports.append(str(s.getsockname()[1]))
    socks.append(s)
for s in socks:
    s.close()
print(" ".join(ports))
PY
)

echo "== starting PG ($PG_IMAGE) on 127.0.0.1:$PG_PORT =="
docker run -d --name "$PG_CONT" --network host \
  -e POSTGRES_HOST_AUTH_METHOD=trust \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_DB=postgres \
  "$PG_IMAGE" -p "$PG_PORT" -c listen_addresses=127.0.0.1 \
  -c max_connections=200 -c shared_buffers=256MB >/dev/null

ok=0
for _ in $(seq 1 90); do
  if docker run --rm --network host "$PG_IMAGE" \
    psql -h 127.0.0.1 -p "$PG_PORT" -U postgres -d postgres -qtAc "SELECT 1" \
    </dev/null 2>/dev/null | grep -q 1; then
    ok=1
    break
  fi
  sleep 0.5
done
[ "$ok" = 1 ] || { echo "error: PG on $PG_PORT never became ready" >&2; exit 2; }

docker run --rm -i --network host "$PG_IMAGE" \
  psql -h 127.0.0.1 -p "$PG_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 <<'SQL' >/dev/null
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fast_app') THEN
    CREATE ROLE fast_app LOGIN SUPERUSER;
  END IF;
END $$;
CREATE TABLE IF NOT EXISTS driver_items (
  id INTEGER PRIMARY KEY,
  driver TEXT NOT NULL,
  label TEXT NOT NULL,
  amount INTEGER NOT NULL
);
SQL

CFG="$WORK_DIR/proxy.toml"
cat >"$CFG" <<EOF
listen_address = "127.0.0.1:${PROXY_PORT}"
admin_address  = "127.0.0.1:${ADMIN_PORT}"
tr_enabled = true

[runtime]
mode = "thread_per_core"
workers = 2

[pool]
max_connections = 64
test_on_acquire = false

[pool_mode]
mode = "transaction"
max_pool_size = 16
reset_on_owner_change = false
skip_clean_reset = false

[[pool_mode.overrides]]
name = "fast-trusted-app"
database = "postgres"
user = "fast_app"
reset_on_owner_change = true

[commit_outcome]
enabled = true

[[nodes]]
host = "127.0.0.1"
port = ${PG_PORT}
role = "primary"
enabled = true
EOF

echo "== starting HeliosProxy on 127.0.0.1:$PROXY_PORT (admin :$ADMIN_PORT) =="
"$BIN" --config "$CFG" --log-level warn >"$OUT_DIR/proxy.log" 2>&1 &
PROXY_PID=$!

ok=0
for _ in $(seq 1 90); do
  if python3 -c "import socket; s=socket.create_connection(('127.0.0.1', ${PROXY_PORT}), 0.5); s.close()" 2>/dev/null; then
    ok=1
    break
  fi
  sleep 0.2
done
[ "$ok" = 1 ] || { echo "error: proxy never opened $PROXY_PORT" >&2; tail -n 40 "$OUT_DIR/proxy.log" >&2 || true; exit 2; }

reset_table() {
  docker run --rm --network host "$PG_IMAGE" \
    psql -h 127.0.0.1 -p "$PG_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 \
    -c "TRUNCATE TABLE driver_items;" >/dev/null
}

read_resets_skipped() {
  python3 - "$ADMIN_PORT" <<'PY'
import sys, urllib.request
body = urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/metrics/prometheus", timeout=5).read().decode()
for line in body.splitlines():
    if line.startswith("heliosdb_proxy_pool_resets_skipped_total "):
        print(int(line.split()[1]))
        sys.exit(0)
print(0)
PY
}

# ---------------------------------------------------------------- Target scripts
mkdir -p "$WORK_DIR/py" "$WORK_DIR/go" "$WORK_DIR/java" "$WORK_DIR/prisma" "$WORK_DIR/drizzle"

cat >"$WORK_DIR/py/test_psycopg3.py" <<'PY'
import os, psycopg

port = os.environ["PROXY_PORT"]

for user, base_id in [("postgres", 100), ("fast_app", 200)]:
    dsn = f"host=127.0.0.1 port={port} user={user} dbname=postgres"
    with psycopg.connect(dsn, autocommit=True) as conn:
        # Simple protocol query.
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)

    # Explicit transaction + prepared statements reused across pool checkouts.
    with psycopg.connect(dsn) as c1, psycopg.connect(dsn) as c2:
        for i in range(10):
            row_id = base_id + i
            with c1.transaction():
                c1.execute(
                    "INSERT INTO driver_items (id, driver, label, amount) VALUES (%s, %s, %s, %s)",
                    (row_id, "psycopg3", f"{user}-{i}", i * 10),
                    prepare=True,
                )
            with c2.transaction():
                c2.execute(
                    "UPDATE driver_items SET amount = amount + 5 WHERE id = %s",
                    (row_id,),
                    prepare=True,
                )
                row = c2.execute(
                    "SELECT label, amount FROM driver_items WHERE id = %s",
                    (row_id,),
                    prepare=True,
                ).fetchone()
                assert row == (f"{user}-{i}", i * 10 + 5), f"unexpected {row}"

        # Rollback verification.
        try:
            with c1.transaction():
                c1.execute(
                    "INSERT INTO driver_items (id, driver, label, amount) VALUES (%s, %s, %s, %s)",
                    (base_id + 99, "psycopg3", "rollback", 1),
                )
                raise RuntimeError("intentional rollback")
        except RuntimeError:
            pass
        assert c2.execute(
            "SELECT count(*) FROM driver_items WHERE id = %s", (base_id + 99,)
        ).fetchone() == (0,)

print("PASS psycopg3 (strict + fast_app prepared + tx + rollback)")
PY

cat >"$WORK_DIR/py/test_asyncpg.py" <<'PY'
import asyncio, os, asyncpg

port = int(os.environ["PROXY_PORT"])

async def exercise(user: str, base_id: int):
    pool = await asyncpg.create_pool(
        host="127.0.0.1", port=port, user=user, database="postgres",
        min_size=2, max_size=6, statement_cache_size=64,
    )
    try:
        async def worker(i: int):
            row_id = base_id + i
            async with pool.acquire() as conn:
                async with conn.transaction():
                    stmt = await conn.prepare(
                        "INSERT INTO driver_items (id, driver, label, amount) VALUES ($1, $2, $3, $4)"
                    )
                    await stmt.fetch(row_id, "asyncpg", f"{user}-{i}", i * 3)
            async with pool.acquire() as conn:
                val = await conn.fetchval(
                    "SELECT amount FROM driver_items WHERE id = $1", row_id
                )
                assert val == i * 3, f"expected {i * 3}, got {val}"
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE driver_items SET amount = amount + 7 WHERE id = $1", row_id
                    )
            async with pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT label, amount FROM driver_items WHERE id = $1", row_id
                )
                assert row["label"] == f"{user}-{i}" and row["amount"] == i * 3 + 7

        await asyncio.gather(*(worker(i) for i in range(16)))
    finally:
        await pool.close()

async def main():
    await exercise("postgres", 300)
    await exercise("fast_app", 400)
    print("PASS asyncpg (strict + fast_app prepared cache + concurrent tx)")

asyncio.run(main())
PY

cat >"$WORK_DIR/go/go.mod" <<'GOMOD'
module drivers_orm_pgx

go 1.23

require github.com/jackc/pgx/v5 v5.7.2
GOMOD

cat >"$WORK_DIR/go/main.go" <<'GO'
package main

import (
	"context"
	"fmt"
	"os"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func runUser(ctx context.Context, port, user string, baseID int) error {
	dsn := fmt.Sprintf("postgres://%s@127.0.0.1:%s/postgres?sslmode=disable", user, port)
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return err
	}
	cfg.MaxConns = 8
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()

	// Simple protocol check.
	var one int
	if err := pool.QueryRow(ctx, "SELECT 1", pgx.QueryExecModeSimpleProtocol).Scan(&one); err != nil || one != 1 {
		return fmt.Errorf("simple query failed: %v (one=%d)", err, one)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				id := baseID + g*10 + j
				tx, err := pool.Begin(ctx)
				if err != nil {
					errCh <- err
					return
				}
				if _, err := tx.Exec(ctx,
					"INSERT INTO driver_items (id, driver, label, amount) VALUES ($1, $2, $3, $4)",
					id, "pgx", fmt.Sprintf("%s-%d", user, id), id*2); err != nil {
					_ = tx.Rollback(ctx)
					errCh <- err
					return
				}
				if _, err := tx.Exec(ctx,
					"UPDATE driver_items SET amount = amount + 1 WHERE id = $1", id); err != nil {
					_ = tx.Rollback(ctx)
					errCh <- err
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- err
					return
				}
				var got int
				if err := pool.QueryRow(ctx, "SELECT amount FROM driver_items WHERE id = $1", id).Scan(&got); err != nil {
					errCh <- err
					return
				}
				if got != id*2+1 {
					errCh <- fmt.Errorf("id=%d expected %d got %d", id, id*2+1, got)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		return e
	}
	return nil
}

func main() {
	ctx := context.Background()
	port := os.Getenv("PROXY_PORT")
	if err := runUser(ctx, port, "postgres", 500); err != nil {
		fmt.Fprintf(os.Stderr, "pgx postgres failed: %v\n", err)
		os.Exit(1)
	}
	if err := runUser(ctx, port, "fast_app", 700); err != nil {
		fmt.Fprintf(os.Stderr, "pgx fast_app failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("PASS pgx/v5 (strict + fast_app prepared + simple + concurrent pool)")
}
GO

cat >"$WORK_DIR/java/DriversOrmPgjdbc.java" <<'JAVA'
import java.sql.*;
import java.util.Properties;

public class DriversOrmPgjdbc {
    static void runUser(String port, String user, int baseId) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + port + "/postgres";
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("prepareThreshold", "1");

        try (Connection c1 = DriverManager.getConnection(url, props);
             Connection c2 = DriverManager.getConnection(url, props)) {
            try (Statement st = c1.createStatement();
                 ResultSet rs = st.executeQuery("SELECT 1")) {
                if (!rs.next() || rs.getInt(1) != 1) {
                    throw new AssertionError("SELECT 1 mismatch");
                }
            }
            c1.setAutoCommit(false);
            c2.setAutoCommit(false);
            try (PreparedStatement ins = c1.prepareStatement(
                     "INSERT INTO driver_items (id, driver, label, amount) VALUES (?, ?, ?, ?)");
                 PreparedStatement upd = c2.prepareStatement(
                     "UPDATE driver_items SET amount = amount + 9 WHERE id = ?");
                 PreparedStatement sel = c2.prepareStatement(
                     "SELECT label, amount FROM driver_items WHERE id = ?")) {
                for (int i = 0; i < 10; i++) {
                    int id = baseId + i;
                    ins.setInt(1, id);
                    ins.setString(2, "pgjdbc");
                    ins.setString(3, user + "-" + i);
                    ins.setInt(4, i * 4);
                    ins.executeUpdate();
                    c1.commit();

                    upd.setInt(1, id);
                    upd.executeUpdate();
                    sel.setInt(1, id);
                    try (ResultSet rs = sel.executeQuery()) {
                        if (!rs.next()) {
                            throw new AssertionError("missing row " + id);
                        }
                        if (!(user + "-" + i).equals(rs.getString(1)) || rs.getInt(2) != i * 4 + 9) {
                            throw new AssertionError("mismatch for row " + id);
                        }
                    }
                    c2.commit();
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        String port = System.getenv("PROXY_PORT");
        runUser(port, "postgres", 900);
        runUser(port, "fast_app", 1000);
        System.out.println("PASS pgjdbc (strict + fast_app prepareThreshold=1 + tx)");
    }
}
JAVA

mkdir -p "$WORK_DIR/prisma/prisma"
cat >"$WORK_DIR/prisma/package.json" <<JSON
{
  "name": "drivers-orm-prisma",
  "private": true,
  "dependencies": {
    "@prisma/client": "${PRISMA_VERSION}",
    "prisma": "${PRISMA_VERSION}"
  }
}
JSON

cat >"$WORK_DIR/prisma/prisma/schema.prisma" <<'PRISMA'
datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

generator client {
  provider = "prisma-client-js"
}

model DriverItem {
  id     Int    @id
  driver String
  label  String
  amount Int

  @@map("driver_items")
}
PRISMA

cat >"$WORK_DIR/prisma/test.mjs" <<'MJS'
import { PrismaClient } from "@prisma/client";

const port = process.env.PROXY_PORT;

async function exercise(user, suffix, baseId) {
  const url = `postgresql://${user}@127.0.0.1:${port}/postgres${suffix}`;
  const prisma = new PrismaClient({ datasources: { db: { url } } });
  try {
    for (let i = 0; i < 6; i++) {
      const id = baseId + i;
      const created = await prisma.driverItem.create({
        data: { id, driver: "prisma", label: `${user}-${i}`, amount: i * 10 },
      });
      if (created.id !== id) throw new Error(`bad create ${id}`);
    }
    await prisma.$transaction(async (tx) => {
      await tx.driverItem.update({
        where: { id: baseId },
        data: { amount: { increment: 42 } },
      });
      const row = await tx.driverItem.findUnique({ where: { id: baseId } });
      if (!row || row.amount !== 42) throw new Error(`bad tx row: ${JSON.stringify(row)}`);
    });
    const count = await prisma.driverItem.count({
      where: { id: { gte: baseId, lt: baseId + 6 } },
    });
    if (count !== 6) throw new Error(`expected 6 rows, got ${count}`);
  } finally {
    await prisma.$disconnect();
  }
}

await exercise("postgres", "", 1100);
await exercise("fast_app", "", 1200);
await exercise("postgres", "?pgbouncer=true", 1300);
console.log("PASS prisma (default prepared + fast_app rooc + pgbouncer=true + $transaction)");
MJS

cat >"$WORK_DIR/drizzle/package.json" <<'JSON'
{
  "name": "drivers-orm-drizzle",
  "private": true,
  "type": "module",
  "dependencies": {
    "drizzle-orm": "^0.38.3",
    "pg": "^8.13.1",
    "postgres": "^3.4.5"
  }
}
JSON

cat >"$WORK_DIR/drizzle/test.mjs" <<'MJS'
import { eq } from "drizzle-orm";
import { integer, pgTable, text } from "drizzle-orm/pg-core";
import { drizzle as drizzlePg } from "drizzle-orm/node-postgres";
import { drizzle as drizzleJs } from "drizzle-orm/postgres-js";
import pg from "pg";
import postgres from "postgres";

const driverItems = pgTable("driver_items", {
  id: integer("id").primaryKey(),
  driver: text("driver").notNull(),
  label: text("label").notNull(),
  amount: integer("amount").notNull(),
});

const port = Number(process.env.PROXY_PORT);

async function testNodePg(user, baseId) {
  const pool = new pg.Pool({ host: "127.0.0.1", port, user, database: "postgres", max: 4 });
  const db = drizzlePg(pool);
  try {
    for (let i = 0; i < 6; i++) {
      const id = baseId + i;
      await db.insert(driverItems).values({
        id, driver: "drizzle-pg", label: `${user}-${i}`, amount: i * 5,
      });
    }
    await db.transaction(async (tx) => {
      await tx.update(driverItems).set({ amount: 99 }).where(eq(driverItems.id, baseId));
      const rows = await tx.select().from(driverItems).where(eq(driverItems.id, baseId));
      if (rows.length !== 1 || rows[0].amount !== 99) {
        throw new Error(`drizzle-pg mismatch: ${JSON.stringify(rows)}`);
      }
    });
  } finally {
    await pool.end();
  }
}

async function testPostgresJs(user, baseId) {
  // Exercise postgres.js WITH prepare: true (named prepared statements under transaction pooling!).
  const sql = postgres({ host: "127.0.0.1", port, username: user, database: "postgres", max: 4, prepare: true });
  const db = drizzleJs(sql);
  try {
    for (let i = 0; i < 6; i++) {
      const id = baseId + i;
      await db.insert(driverItems).values({
        id, driver: "drizzle-pjs", label: `${user}-${i}`, amount: i * 6,
      });
    }
    await db.transaction(async (tx) => {
      await tx.update(driverItems).set({ amount: 77 }).where(eq(driverItems.id, baseId));
      const rows = await tx.select().from(driverItems).where(eq(driverItems.id, baseId));
      if (rows.length !== 1 || rows[0].amount !== 77) {
        throw new Error(`drizzle-pjs mismatch: ${JSON.stringify(rows)}`);
      }
    });
  } finally {
    await sql.end();
  }
}

await testNodePg("postgres", 1400);
await testNodePg("fast_app", 1500);
await testPostgresJs("postgres", 1600);
await testPostgresJs("fast_app", 1700);
console.log("PASS drizzle (node-postgres + postgres.js prepare:true on strict + fast_app)");
MJS

# ---------------------------------------------------------------- Execute matrix
SUMMARY_JSON="$OUT_DIR/summary.json"
python3 - "$SUMMARY_JSON" <<'PY'
import json, sys
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump({"targets": {}, "failed": []}, fh, indent=2)
PY

record_target() {
  local name="$1" status="$2" log_path="$3" skipped_delta="$4"
  python3 - "$SUMMARY_JSON" "$name" "$status" "$log_path" "$skipped_delta" <<'PY'
import json, sys
path, name, status, log_path, skipped = sys.argv[1:]
with open(path, "r", encoding="utf-8") as fh:
    data = json.load(fh)
data["targets"][name] = {"status": status, "log": log_path, "resets_skipped_delta": int(skipped)}
if status == "FAIL":
    data["failed"].append(name)
with open(path, "w", encoding="utf-8") as fh:
    json.dump(data, fh, indent=2)
    fh.write("\n")
PY
}

OVERALL_FAIL=0
IFS=',' read -ra TARGET_LIST <<<"$TARGETS"
for raw_t in "${TARGET_LIST[@]}"; do
  t="${raw_t//[[:space:]]/}"
  [ -z "$t" ] && continue
  echo "== target: $t =="
  reset_table
  BEFORE_SKIP="$(read_resets_skipped)"
  LOG_FILE="$OUT_DIR/${t}.log"
  ok=0
  case "$t" in
    psycopg3)
      if docker run --rm --network host -v "$WORK_DIR/py:/work:ro" \
        -e "PROXY_PORT=$PROXY_PORT" "$PYTHON_IMAGE" \
        sh -ec "pip install --quiet --no-cache-dir 'psycopg[binary]' && python3 /work/test_psycopg3.py" \
        >"$LOG_FILE" 2>&1; then ok=1; fi
      ;;
    asyncpg)
      if docker run --rm --network host -v "$WORK_DIR/py:/work:ro" \
        -e "PROXY_PORT=$PROXY_PORT" "$PYTHON_IMAGE" \
        sh -ec "pip install --quiet --no-cache-dir asyncpg && python3 /work/test_asyncpg.py" \
        >"$LOG_FILE" 2>&1; then ok=1; fi
      ;;
    pgx)
      if docker run --rm --network host -v "$WORK_DIR/go:/work" -w /work \
        -e "PROXY_PORT=$PROXY_PORT" "$GO_IMAGE" \
        sh -ec "go mod tidy && go run ." \
        >"$LOG_FILE" 2>&1; then ok=1; fi
      ;;
    pgjdbc)
      if docker run --rm --network host -v "$WORK_DIR/java:/work" \
        -e "PROXY_PORT=$PROXY_PORT" "$JAVA_IMAGE" \
        sh -ec "curl -fsSL https://repo1.maven.org/maven2/org/postgresql/postgresql/${PGJDBC_VERSION}/postgresql-${PGJDBC_VERSION}.jar -o /work/pgjdbc.jar && javac -cp /work/pgjdbc.jar -d /work /work/DriversOrmPgjdbc.java && java -cp /work:/work/pgjdbc.jar DriversOrmPgjdbc" \
        >"$LOG_FILE" 2>&1; then ok=1; fi
      ;;
    prisma)
      if docker run --rm --network host -v "$WORK_DIR/prisma:/work" -w /work \
        -e "PROXY_PORT=$PROXY_PORT" \
        -e "DATABASE_URL=postgresql://postgres@127.0.0.1:${PROXY_PORT}/postgres" \
        "$NODE_IMAGE" \
        sh -ec "apt-get update -qq && apt-get install -y -qq openssl ca-certificates >/dev/null && npm install --no-audit --no-fund --silent && npx prisma generate && node test.mjs" \
        >"$LOG_FILE" 2>&1; then ok=1; fi
      ;;
    drizzle)
      if docker run --rm --network host -v "$WORK_DIR/drizzle:/work" -w /work \
        -e "PROXY_PORT=$PROXY_PORT" "$NODE_IMAGE" \
        sh -ec "npm install --no-audit --no-fund --silent && node test.mjs" \
        >"$LOG_FILE" 2>&1; then ok=1; fi
      ;;
    *)
      echo "error: unknown target '$t'" >&2
      ;;
  esac
  AFTER_SKIP="$(read_resets_skipped)"
  DELTA=$((AFTER_SKIP - BEFORE_SKIP))
  if [ "$ok" = 1 ]; then
    echo "  PASS $t (resets_skipped_delta=$DELTA)"
    record_target "$t" "PASS" "$LOG_FILE" "$DELTA"
  else
    echo "  FAIL $t (see $LOG_FILE)"
    tail -n 25 "$LOG_FILE" || true
    record_target "$t" "FAIL" "$LOG_FILE" "$DELTA"
    OVERALL_FAIL=$((OVERALL_FAIL + 1))
  fi
done

echo "== summary written to $SUMMARY_JSON (OUT_DIR=$OUT_DIR) =="
cat "$SUMMARY_JSON"
exit "$OVERALL_FAIL"
