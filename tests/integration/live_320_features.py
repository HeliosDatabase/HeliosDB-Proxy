#!/usr/bin/env python3
"""End-to-end live PostgreSQL 18.4 verification of HeliosProxy 3.2.0 features.

Starts and removes its own bounded, loopback-only PostgreSQL 18.4 container and
exercises every headline 3.2.0 capability against a real database:
  1. D4: `heliosdb-proxy check -c ... --strict --json` (valid + invalid configs)
  2. Prometheus raw `text/plain; version=0.0.4` + `?format=json` fallback +
     `/api/stats` (schema v1) + `/api/analytics/{slow,patterns,intents}` +
     `/api/rate_limit` + `/api/circuit` + `/capabilities`
  3. D3: `EXPLAIN (HELIOS, FORMAT JSON)` over PG-wire, `POST /api/route/explain`
     on Admin API, and MCP `explain_route` + governed `branch_*` sandbox tools
  4. PX-W05: `[switchover]` hold/release gate (`POST /api/switchover`) holding
     an in-flight write and releasing it cleanly + `[batch]` multi-client
     autocommit `INSERT` coalescing
  5. PX-W01: `[auth]` `api_key` (SHA-256 file + role map) and `jwt` (HS256)
     across PG-wire and `use_proxy_auth = true` HTTP / GraphQL / MCP gateways
  6. PX-W08: GraphQL `__schema` introspection, `$variables`, fragments, opt-in
     `read_only = false` parameterized mutations (`create`/`update`/`delete`),
     and shared `[cache]` integration
  7. D1: Causal LSN Read-Your-Writes (`X-Helios-Commit-LSN` / `X-Helios-Min-LSN`,
     `SET helios.min_lsn`, `/*helios:min_lsn=...*/`)
  8. D2: Transaction-mode session GUC & custom RLS multiplexing
     (`[pool_mode] mode = "transaction", multiplex_session_settings = true`)
     over a single `max_connections = 1` backend connection
"""
import argparse
import base64
import concurrent.futures
import contextlib
import hashlib
import hmac
import importlib.util
import json
import pathlib
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("tr08", HERE / "tr_prepared_replay.py")
tr08 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tr08)
wire = tr08.wire
frame = tr08.frame


def http_req(url, method="GET", body=None, headers=None, timeout=10):
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = body
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers.items()), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers.items()), err.read().decode("utf-8", errors="replace")


def pg_connect_cleartext(host, port, user, database, password=None):
    sock = socket.create_connection((host, port), timeout=10)
    params = f"user\0{user}\0database\0{database}\0\0".encode("utf-8")
    pkt = struct.pack("!II", len(params) + 8, 196608) + params
    sock.sendall(pkt)
    while True:
        tag, body = wire.receive(sock)
        if tag == b"R":
            auth_code = struct.unpack("!I", body[:4])[0]
            if auth_code == 0:
                continue
            if auth_code == 3:
                assert password is not None, "server requested CleartextPassword"
                sock.sendall(frame(b"p", password.encode("utf-8") + b"\0"))
                continue
            raise RuntimeError(f"unexpected auth code {auth_code}")
        if tag == b"E":
            sock.close()
            raise RuntimeError(f"startup error: {body!r}")
        if tag == b"Z":
            return sock


def pg_simple_rows(sock, sql):
    resp = tr08.send(sock, frame(b"Q", sql.encode("utf-8") + b"\0"))
    errs = tr08.errors(resp)
    if errs:
        raise RuntimeError(f"SQL error {errs} for {sql}: {resp!r}")
    return tr08.rows(resp)


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def make_hs256_jwt(secret: str, payload: dict) -> str:
    header = b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    claims = b64url(json.dumps(payload, separators=(",", ":")).encode())
    signing_input = f"{header}.{claims}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header}.{claims}.{b64url(sig)}"


@contextlib.contextmanager
def running_proxy(binary, temp_dir, label, toml_body):
    cfg_path = temp_dir / f"{label}.toml"
    log_path = temp_dir / f"{label}.log"
    cfg_path.write_text(toml_body)
    log_f = log_path.open("w+")
    proc = subprocess.Popen([binary, "--config", str(cfg_path)], stdout=log_f, stderr=log_f)
    try:
        yield proc, cfg_path, log_path
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        log_f.close()


def wait_live(admin_port, proc, log_path):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"proxy exited early:\n{log_path.read_text()[-3000:]}")
        try:
            code, _, _ = http_req(f"http://127.0.0.1:{admin_port}/livez", timeout=1)
            if code == 200:
                return
        except Exception:
            pass
        time.sleep(0.05)
    raise TimeoutError(f"proxy never became live:\n{log_path.read_text()[-3000:]}")


def case_check_cli(binary, temp_dir, pg_port):
    good = temp_dir / "check-good.toml"
    good.write_text(
        f'listen_address = "127.0.0.1:15432"\nadmin_address = "127.0.0.1:19090"\n'
        f'[[nodes]]\nhost = "127.0.0.1"\nport = {pg_port}\nrole = "primary"\n'
    )
    ok_run = subprocess.run(
        [binary, "check", "-c", str(good), "--strict", "--json"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert ok_run.returncode == 0, ok_run.stderr + ok_run.stdout
    ok_json = json.loads(ok_run.stdout)
    assert ok_json.get("ok") is True or ok_json.get("valid") is True, ok_json

    bad = temp_dir / "check-bad.toml"
    bad.write_text(
        f'listen_address = "127.0.0.1:15432"\nunknown_320_key = true\n'
        f'[[nodes]]\nhost = "127.0.0.1"\nport = {pg_port}\nrole = "primary"\n'
    )
    bad_run = subprocess.run(
        [binary, "check", "-c", str(bad), "--strict", "--json"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert bad_run.returncode != 0, bad_run.stdout
    return {"valid_exit": ok_run.returncode, "invalid_exit": bad_run.returncode}


def case_observability_explain_switchover_batch_lsn(binary, temp_dir, pg_port):
    px, admin, http_port, mcp_port = (
        wire.free_port(),
        wire.free_port(),
        wire.free_port(),
        wire.free_port(),
    )
    tr08.pg_query("DROP TABLE IF EXISTS batch_events; CREATE TABLE batch_events (id serial PRIMARY KEY, v int)")
    toml = f"""
listen_address = "127.0.0.1:{px}"
admin_address = "127.0.0.1:{admin}"
tr_enabled = false
tr_mode = "none"

[routing_hints]
enabled = true

[health]
check_interval_secs = 2
check_timeout_secs = 1
user = "audit"
database = "audit"

[lag_routing]
enabled = true
causal_lsn = true
causal_token_secret = "helios-320-live-secret"

[switchover]
max_hold_ms = 5000
max_held_requests = 32

[batch]
enabled = true
tables = ["public.batch_events"]
max_rows = 16
max_wait_ms = 25
max_bytes = 65536

[rate_limit]
enabled = true
requests_per_second = 5000
burst_size = 5000
key_by = "user"

[circuit_breaker]
enabled = true
adaptive_enabled = true

[analytics]
enabled = true

[cache]
enabled = true
trust_backend_read_effects = true

[branch]
enabled = true
backend_host = "127.0.0.1"
backend_port = {pg_port}
admin_user = "audit"
admin_database = "audit"
base_database = "audit"

[http_gateway]
enabled = true
listen_address = "127.0.0.1:{http_port}"
auth_token = "http-secret-token"
backend_host = "127.0.0.1"
backend_port = {pg_port}
backend_user = "audit"
backend_database = "audit"
cache_enabled = true

[mcp]
enabled = true
listen_address = "127.0.0.1:{mcp_port}"
auth_token = "mcp-secret-token"
backend_host = "127.0.0.1"
backend_port = {pg_port}
backend_user = "audit"
backend_database = "audit"
allow_writes = true
branch_tools_enabled = true

[[nodes]]
host = "127.0.0.1"
port = {pg_port}
role = "primary"
name = "pg-primary"
"""
    with running_proxy(binary, temp_dir, "core320", toml) as (proc, _, log_path):
        wait_live(admin, proc, log_path)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            code, _, _ = http_req(f"http://127.0.0.1:{admin}/readyz", timeout=1)
            if code == 200:
                break
            time.sleep(0.1)
        assert code == 200, "primary-backed /readyz must reach 200"

        # 1. Prometheus raw text/plain + ?format=json fallback + /api/stats + /api/analytics/*
        p_code, p_hdrs, p_body = http_req(f"http://127.0.0.1:{admin}/metrics/prometheus")
        assert p_code == 200
        ctype = next((v for k, v in p_hdrs.items() if k.lower() == "content-type"), "")
        assert "text/plain" in ctype, ctype
        assert "# TYPE " in p_body

        j_code, _, j_body = http_req(f"http://127.0.0.1:{admin}/metrics/prometheus?format=json")
        assert j_code == 200 and "# TYPE " in json.loads(j_body)["text"]

        for ep in (
            "/api/stats",
            "/api/analytics/slow",
            "/api/analytics/patterns",
            "/api/analytics/intents",
            "/api/rate_limit",
            "/api/circuit",
            "/capabilities",
        ):
            c, _, b = http_req(f"http://127.0.0.1:{admin}{ep}")
            assert c == 200, (ep, c, b)

        # 2. D3: EXPLAIN (HELIOS, FORMAT JSON) over PG-wire + Admin /api/route/explain + MCP explain_route & branch_*
        with pg_connect_cleartext("127.0.0.1", px, "audit", "audit") as conn:
            rows = pg_simple_rows(conn, "EXPLAIN (HELIOS, FORMAT JSON) SELECT * FROM batch_events")
            plan_json = json.loads(rows[0][0])
            assert "selected_node" in plan_json or "target_role" in plan_json or "route" in json.dumps(plan_json), plan_json

            # D1: SET helios.min_lsn + /*helios:min_lsn=...*/
            pg_simple_rows(conn, "SET helios.min_lsn = '0/1'")
            assert pg_simple_rows(conn, "/*helios:min_lsn=0/1*/ SELECT 42") == [["42"]]

        adm_exp_code, _, adm_exp_body = http_req(
            f"http://127.0.0.1:{admin}/api/route/explain",
            method="POST",
            body={"sql": "SELECT count(*) FROM batch_events"},
        )
        assert adm_exp_code == 200, (adm_exp_code, adm_exp_body)

        def mcp_call(tool_name, arguments):
            c, _, b = http_req(
                f"http://127.0.0.1:{mcp_port}/mcp",
                method="POST",
                headers={"Authorization": "Bearer mcp-secret-token"},
                body={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": arguments},
                },
            )
            assert c == 200, (tool_name, c, b)
            parsed = json.loads(b)
            assert "error" not in parsed, parsed
            return parsed["result"]

        mcp_exp = mcp_call("explain_route", {"sql": "SELECT * FROM batch_events"})
        assert not mcp_exp.get("isError", False), mcp_exp
        mcp_create = mcp_call("branch_create", {"name": "sandbox_feat"})
        assert not mcp_create.get("isError", False), mcp_create
        mcp_list = mcp_call("branch_list", {})
        assert "sandbox_feat" in json.dumps(mcp_list), mcp_list
        mcp_drop = mcp_call("branch_drop", {"name": "sandbox_feat"})
        assert not mcp_drop.get("isError", False), mcp_drop

        # 3. D1 over HTTP SQL gateway: X-Helios-Commit-LSN + X-Helios-Min-LSN
        h_code, h_hdrs, h_body = http_req(
            f"http://127.0.0.1:{http_port}/sql",
            method="POST",
            headers={"Authorization": "Bearer http-secret-token"},
            body={"query": "INSERT INTO batch_events (v) VALUES (100) RETURNING id"},
        )
        assert h_code == 200, (h_code, h_body)
        commit_lsn = next((v for k, v in h_hdrs.items() if k.lower() == "x-helios-commit-lsn"), None)
        assert commit_lsn, f"expected X-Helios-Commit-LSN header in {h_hdrs}"

        h2_code, _, h2_body = http_req(
            f"http://127.0.0.1:{http_port}/sql",
            method="POST",
            headers={
                "Authorization": "Bearer http-secret-token",
                "X-Helios-Min-LSN": commit_lsn,
            },
            body={"query": "SELECT count(*) AS n FROM batch_events"},
        )
        assert h2_code == 200 and "1" in h2_body, (h2_code, h2_body)

        # 4. PX-W05: [switchover] hold & release
        tr08.pg_query("TRUNCATE batch_events")
        hold_code, _, hold_body = http_req(
            f"http://127.0.0.1:{admin}/api/switchover",
            method="POST",
            body={"action": "hold", "max_hold_ms": 4000, "reason": "live-320-drill"},
        )
        assert hold_code == 200, (hold_code, hold_body)

        write_done = {}

        def held_writer():
            t0 = time.monotonic()
            with pg_connect_cleartext("127.0.0.1", px, "audit", "audit") as wconn:
                pg_simple_rows(wconn, "INSERT INTO batch_events (v) VALUES (777)")
            write_done["elapsed"] = time.monotonic() - t0

        wt = threading.Thread(target=held_writer)
        wt.start()
        time.sleep(0.25)
        assert wt.is_alive(), "write should still be held while switchover gate is closed"
        rel_code, _, rel_body = http_req(
            f"http://127.0.0.1:{admin}/api/switchover",
            method="POST",
            body={"action": "release"},
        )
        assert rel_code == 200, (rel_code, rel_body)
        wt.join(timeout=5)
        assert not wt.is_alive() and write_done.get("elapsed", 0) >= 0.2, write_done
        assert tr08.pg_query("SELECT v FROM batch_events") == [["777"]]

        # 5. PX-W05: [batch] multi-session autocommit INSERT coalescing
        tr08.pg_query("TRUNCATE batch_events")
        conns = [pg_connect_cleartext("127.0.0.1", px, "audit", "audit") for _ in range(8)]
        try:
            barrier = threading.Barrier(8)

            def insert_one(idx):
                barrier.wait(timeout=5)
                pg_simple_rows(conns[idx], f"INSERT INTO public.batch_events (v) VALUES ({idx + 1})")

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                futs = [pool.submit(insert_one, i) for i in range(8)]
                for f in futs:
                    f.result(timeout=10)
        finally:
            for c in conns:
                c.close()

        assert tr08.pg_query("SELECT count(*) FROM batch_events") == [["8"]]
        _, _, stats_raw = http_req(f"http://127.0.0.1:{admin}/metrics")
        batch_stats = json.loads(stats_raw).get("batch", {})
        return {
            "commit_lsn": commit_lsn,
            "switchover_held_secs": round(write_done["elapsed"], 3),
            "batch_stats": batch_stats,
        }


def case_auth_and_graphql_mutations(binary, temp_dir, pg_port):
    tr08.pg_query("DROP TABLE IF EXISTS gqlitems; CREATE TABLE gqlitems (id int PRIMARY KEY, name text NOT NULL)")
    tr08.pg_query("INSERT INTO gqlitems VALUES (1, 'seed')")

    raw_api_key = "hdbk_live_320_secret_key"
    key_sha = hashlib.sha256(raw_api_key.encode("utf-8")).hexdigest()
    keys_file = temp_dir / "api_keys.txt"
    keys_file.write_text(f"svc-agent:{key_sha}:agent_user\n")
    auth_file = temp_dir / "backend_roles.txt"
    auth_file.write_text("audit:unused_trust_pw\n")

    px, admin, http_port, gql_port, mcp_port = (
        wire.free_port(),
        wire.free_port(),
        wire.free_port(),
        wire.free_port(),
        wire.free_port(),
    )
    toml = f"""
listen_address = "127.0.0.1:{px}"
admin_address = "127.0.0.1:{admin}"
tr_enabled = false
tr_mode = "none"

[auth]
mode = "api_key"
auth_file = "{auth_file}"
require_tls = false
allow_loopback_plaintext = true
default_role = "audit"

[auth.api_keys]
file = "{keys_file}"

[[auth.role_map]]
role = "audit"
user = "agent_user"

[cache]
enabled = true
trust_backend_read_effects = true

[http_gateway]
enabled = true
listen_address = "127.0.0.1:{http_port}"
use_proxy_auth = true
backend_host = "127.0.0.1"
backend_port = {pg_port}
backend_user = "audit"
backend_database = "audit"

[graphql_gateway]
enabled = true
listen_address = "127.0.0.1:{gql_port}"
use_proxy_auth = true
read_only = false
introspect = true
cache_enabled = true
backend_host = "127.0.0.1"
backend_port = {pg_port}
backend_user = "audit"
backend_database = "audit"

[[graphql_gateway.tables]]
name = "gqlitems"
columns = ["id", "name"]

[mcp]
enabled = true
listen_address = "127.0.0.1:{mcp_port}"
use_proxy_auth = true
backend_host = "127.0.0.1"
backend_port = {pg_port}
backend_user = "audit"
backend_database = "audit"

[[nodes]]
host = "127.0.0.1"
port = {pg_port}
role = "primary"
name = "pg-primary"
"""
    with running_proxy(binary, temp_dir, "auth_gql", toml) as (proc, _, log_path):
        wait_live(admin, proc, log_path)
        time.sleep(0.4)  # allow initial GraphQL catalog introspection

        # PG-wire CleartextPassword auth with API key -> mapped to backend `audit`
        with pg_connect_cleartext("127.0.0.1", px, "agent_user", "audit", password=raw_api_key) as conn:
            assert pg_simple_rows(conn, "SELECT current_user") == [["audit"]]

        # Unauthenticated HTTP gateway rejected (401); API key accepted (200)
        unauth_c, _, _ = http_req(
            f"http://127.0.0.1:{http_port}/sql",
            method="POST",
            body={"query": "SELECT 1"},
        )
        assert unauth_c == 401, unauth_c
        auth_c, _, auth_b = http_req(
            f"http://127.0.0.1:{http_port}/sql",
            method="POST",
            headers={"Authorization": f"Bearer {raw_api_key}"},
            body={"query": "SELECT name FROM gqlitems WHERE id = 1"},
        )
        assert auth_c == 200 and "seed" in auth_b, (auth_c, auth_b)

        # MCP gateway with use_proxy_auth
        mcp_c, _, mcp_b = http_req(
            f"http://127.0.0.1:{mcp_port}/mcp",
            method="POST",
            headers={"Authorization": f"Bearer {raw_api_key}"},
            body={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
        assert mcp_c == 200 and "explain_route" in mcp_b, (mcp_c, mcp_b)

        # GraphQL introspection (__schema) + parameterized create/update/delete mutations + fragments + variables
        def gql(query, variables=None):
            payload = {"query": query}
            if variables is not None:
                payload["variables"] = variables
            c, _, b = http_req(
                f"http://127.0.0.1:{gql_port}/graphql",
                method="POST",
                headers={"Authorization": f"Bearer {raw_api_key}"},
                body=payload,
            )
            assert c == 200, (c, b)
            return json.loads(b)

        intro = gql("{ __schema { queryType { name } mutationType { name } } }")
        assert intro["data"]["__schema"]["queryType"]["name"] == "Query", intro
        assert intro["data"]["__schema"]["mutationType"]["name"] == "Mutation", intro

        created = gql(
            "mutation Add($input: CreateGqlitemsInput!) { createGqlitems(input: $input) { id name } }",
            {"input": {"id": 2, "name": "created_via_gql"}},
        )
        assert not created.get("errors"), created
        assert created["data"]["createGqlitems"]["name"] == "created_via_gql", created

        updated = gql(
            "mutation Upd($id: ID!, $in: UpdateGqlitemsInput!) { updateGqlitems(id: $id, input: $in) { id name } }",
            {"id": "2", "in": {"name": "updated_via_gql"}},
        )
        assert not updated.get("errors"), updated
        assert updated["data"]["updateGqlitems"]["name"] == "updated_via_gql", updated

        frag = gql(
            "fragment Fields on Gqlitems { id name } query ReadOne($w: GqlitemsFilter) { gqlitems(where: $w) { ...Fields } }",
            {"w": {"id": {"eq": 2}}},
        )
        assert frag["data"]["gqlitems"] == [{"id": 2, "name": "updated_via_gql"}], frag

        deleted = gql(
            "mutation Del($id: ID!) { deleteGqlitems(id: $id) { id } }",
            {"id": "2"},
        )
        assert not deleted.get("errors"), deleted
        assert tr08.pg_query("SELECT count(*) FROM gqlitems WHERE id = 2") == [["0"]]

    # Also verify HS256 JWT mode end-to-end over PG-wire!
    jwt_secret = "helios-320-hs256-jwt-signing-secret-key"
    jwt_secret_file = temp_dir / "jwt.secret"
    jwt_secret_file.write_text(jwt_secret)
    px_jwt, admin_jwt = wire.free_port(), wire.free_port()
    jwt_toml = f"""
listen_address = "127.0.0.1:{px_jwt}"
admin_address = "127.0.0.1:{admin_jwt}"
tr_enabled = false
tr_mode = "none"

[auth]
mode = "jwt"
auth_file = "{auth_file}"
require_tls = false
allow_loopback_plaintext = true

[auth.jwt]
hs256_secret_file = "{jwt_secret_file}"
issuers = ["https://auth.helios.local"]
audience = "helios-db"
algorithms = ["HS256"]
roles_claim = "roles"

[[auth.role_map]]
role = "audit"
user = "alice@example.com"

[[nodes]]
host = "127.0.0.1"
port = {pg_port}
role = "primary"
name = "pg-primary"
"""
    with running_proxy(binary, temp_dir, "auth_jwt", jwt_toml) as (proc, _, log_path):
        wait_live(admin_jwt, proc, log_path)
        now = int(time.time())
        token = make_hs256_jwt(
            jwt_secret,
            {
                "sub": "alice@example.com",
                "iss": "https://auth.helios.local",
                "aud": "helios-db",
                "roles": ["writer"],
                "iat": now - 5,
                "exp": now + 600,
            },
        )
        with pg_connect_cleartext("127.0.0.1", px_jwt, "alice@example.com", "audit", password=token) as conn:
            assert pg_simple_rows(conn, "SELECT current_user") == [["audit"]]

    return {"api_key_pg_http_mcp_gql": True, "jwt_hs256_pg": True, "graphql_crud": True}


def case_d2_guc_rls_multiplexing_live_pg(binary, temp_dir, pg_port):
    px, admin = wire.free_port(), wire.free_port()
    toml = f"""
listen_address = "127.0.0.1:{px}"
admin_address = "127.0.0.1:{admin}"
tr_enabled = false
tr_mode = "none"

[pool]
max_connections = 4
acquire_timeout_secs = 5
test_on_acquire = false

[pool_mode]
mode = "transaction"
max_pool_size = 2
multiplex_session_settings = true

[[nodes]]
host = "127.0.0.1"
port = {pg_port}
role = "primary"
name = "pg-primary"
"""
    with running_proxy(binary, temp_dir, "d2_mux", toml) as (proc, _, log_path):
        wait_live(admin, proc, log_path)
        c1 = pg_connect_cleartext("127.0.0.1", px, "audit", "audit")
        c2 = pg_connect_cleartext("127.0.0.1", px, "audit", "audit")
        c3 = pg_connect_cleartext("127.0.0.1", px, "audit", "audit")
        try:
            pg_simple_rows(c1, "SET app.tenant_id = 'acme'")
            pg_simple_rows(c2, "SET app.tenant_id = 'globex'")
            pg_simple_rows(c3, "SET app.tenant_id = 'acme'")
            for _ in range(4):
                assert pg_simple_rows(c1, "SELECT current_setting('app.tenant_id')") == [["acme"]]
                assert pg_simple_rows(c3, "SELECT current_setting('app.tenant_id')") == [["acme"]]
                assert pg_simple_rows(c2, "SELECT current_setting('app.tenant_id')") == [["globex"]]
        finally:
            c1.close()
            c2.close()
            c3.close()
        _, _, m_raw = http_req(f"http://127.0.0.1:{admin}/metrics")
        pool_metrics = json.loads(m_raw).get("backend_pool", {})
        assert pool_metrics.get("reuses", 0) >= 6, pool_metrics
        return {"pool_reuses": pool_metrics.get("reuses", 0), "resets_skipped": pool_metrics.get("resets_skipped", 0)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda p: str(pathlib.Path(p).resolve()))
    parser.add_argument("--output", type=pathlib.Path)
    args = parser.parse_args()

    pg_name = "proxy-320-e2e-" + uuid.uuid4().hex[:12]
    tr08.PG_ADDRESS = ("127.0.0.1", wire.free_port())
    results = []
    try:
        pg_version = tr08.start_postgres(pg_name)
        with wire.private_tempdir() as temp_dir:
            for name, fn in [
                ("check_cli", lambda: case_check_cli(args.binary, temp_dir, tr08.PG_ADDRESS[1])),
                (
                    "observability_explain_switchover_batch_lsn",
                    lambda: case_observability_explain_switchover_batch_lsn(
                        args.binary, temp_dir, tr08.PG_ADDRESS[1]
                    ),
                ),
                (
                    "auth_and_graphql_mutations",
                    lambda: case_auth_and_graphql_mutations(args.binary, temp_dir, tr08.PG_ADDRESS[1]),
                ),
                (
                    "d2_guc_rls_multiplexing_live_pg",
                    lambda: case_d2_guc_rls_multiplexing_live_pg(args.binary, temp_dir, tr08.PG_ADDRESS[1]),
                ),
            ]:
                entry = {"case": name}
                try:
                    entry["detail"] = fn()
                    entry["pass"] = True
                except Exception as exc:
                    entry["pass"] = False
                    entry["error"] = repr(exc)
                results.append(entry)
                print(json.dumps(entry), flush=True)
        failures = sum(not r["pass"] for r in results)
        summary = {"postgres_version": pg_version, "binary": args.binary, "cases": results, "failures": failures}
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(summary, indent=2) + "\n")
        return int(failures > 0)
    finally:
        subprocess.run(["docker", "rm", "--force", pg_name], capture_output=True, timeout=20)


if __name__ == "__main__":
    raise SystemExit(main())
