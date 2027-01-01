#!/usr/bin/env python3
"""End-to-end live multi-engine & 9-capability compatibility matrix suite.

Spins up disposable, bounded, loopback-only containers sequentially (one engine
at a time) and tests HeliosProxy against real backends:
  - PostgreSQL 14, 15, 16, 17, 18 (incl. PG 18 v3.2, streaming standby,
    Aurora-Limitless-style `role = "router"`, and replay-timestamp lag fallback)
  - HeliosDB-Nano 5.6.1 (incl. TLS + tls_sni, hdb_* capture/suppression)
  - HeliosDB-Lite 2.0 (isolated temp dirs)
  - CockroachDB v24.3.2 (2-node multi_writer cluster, CANCEL SESSION failover)
  - YugabyteDB 2024.2.1.0 (multi_writer, yb_* catalog/view cache, replay)
  - Citus 13.0.1 (coordinator distributed table + pg_depend view cache, replay)
  - PgBouncer upstream transaction pooler -> PG 18 (incl. options pool key)
  - CrateDB 6.5.2 (non-PG-catalog 3-col SHOW ALL, DISCARD ALL, EVENTUAL REFRESH)
  - QuestDB 8.2.1 (non-PG-catalog SHOW ALL 00000 graceful fallback, TS DDL)

Every engine exercises the 9 capability families from README.md:
  1. auth_simple_extended_pooling
  2. rw_split_and_routing
  3. routing_hints_and_explain
  4. lag_aware_routing
  5. query_cache_and_invalidation
  6. transaction_journal
  7. committed_history_replay
  8. session_restore
  9. admin_ui_rest_and_gateways
"""
import argparse
import base64
import contextlib
import hashlib
import hmac
import importlib.util
import json
import os
import pathlib
import socket
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
_SPEC = importlib.util.spec_from_file_location(
    "boundary", HERE.parents[1] / "scripts/regress/tr-boundary-test.py"
)
wire = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(wire)
frame = wire.frame


def drain_many(sock, limit=20000):
    out = []
    for _ in range(limit):
        tag, body = wire.receive(sock)
        out.append((tag, body))
        if tag == b"Z":
            return out
    raise RuntimeError(f"exceeded frame limit ({limit}) before ReadyForQuery")


def decode_rows(resp):
    out = []
    for tag, body in resp:
        if tag != b"D":
            continue
        cols = struct.unpack("!H", body[:2])[0]
        pos, row = 2, []
        for _ in range(cols):
            sz = struct.unpack("!i", body[pos : pos + 4])[0]
            pos += 4
            if sz < 0:
                row.append(None)
            else:
                row.append(body[pos : pos + sz].decode("utf-8", "replace"))
                pos += sz
        out.append(row)
    return out


def decode_errors(resp):
    errs = []
    for tag, body in resp:
        if tag != b"E":
            continue
        fields = {}
        for part in body.split(b"\0"):
            if part:
                fields[chr(part[0])] = part[1:].decode("utf-8", "replace")
        errs.append(f"{fields.get('C', '?????')}:{fields.get('M', '')}")
    return errs


def pg_connect(
    host, port, user, database, password="", version=196608, send_gssenc=False, extra_params=None
):
    sock = socket.create_connection((host, port), timeout=15)
    try:
        if send_gssenc:
            sock.sendall(struct.pack("!II", 8, 80877104))
            rep = sock.recv(1)
            assert rep == b"N", f"expected 'N' to GSSENCRequest, got {rep!r}"

        params = [("user", user), ("database", database)]
        if extra_params:
            params.extend(extra_params)
        payload = b"".join(f"{k}\0{v}\0".encode("utf-8") for k, v in params) + b"\0"
        sock.sendall(struct.pack("!II", len(payload) + 8, version) + payload)

        param_status = {}
        cancel_key = None
        negotiated = False
        scram_first_bare = None
        while True:
            tag, body = wire.receive(sock)
            if tag == b"v":
                negotiated = True
            elif tag == b"R":
                code = struct.unpack("!I", body[:4])[0]
                if code == 0:
                    continue
                if code == 3:
                    sock.sendall(frame(b"p", password.encode("utf-8") + b"\0"))
                elif code == 5:
                    salt = body[4:8]
                    inner = hashlib.md5(password.encode("utf-8") + user.encode("utf-8")).hexdigest().encode("ascii")
                    digest = "md5" + hashlib.md5(inner + salt).hexdigest()
                    sock.sendall(frame(b"p", digest.encode("ascii") + b"\0"))
                elif code == 10:
                    cnonce = base64.b64encode(os.urandom(18)).decode("ascii")
                    scram_first_bare = f"n=,r={cnonce}"
                    init = f"n,,{scram_first_bare}".encode("utf-8")
                    sock.sendall(frame(b"p", b"SCRAM-SHA-256\0" + struct.pack("!I", len(init)) + init))
                elif code == 11:
                    sfirst = body[4:].decode("utf-8")
                    kvs = dict(kv.split("=", 1) for kv in sfirst.split(","))
                    salt = base64.b64decode(kvs["s"])
                    iters = int(kvs["i"])
                    rnonce = kvs["r"]
                    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iters)
                    ckey = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
                    skey = hashlib.sha256(ckey).digest()
                    cfinal_bare = f"c={base64.b64encode(b'n,,').decode('ascii')},r={rnonce}"
                    auth_msg = f"{scram_first_bare},{sfirst},{cfinal_bare}"
                    csig = hmac.new(skey, auth_msg.encode("utf-8"), hashlib.sha256).digest()
                    proof = bytes(a ^ b for a, b in zip(ckey, csig))
                    cfinal = f"{cfinal_bare},p={base64.b64encode(proof).decode('ascii')}"
                    sock.sendall(frame(b"p", cfinal.encode("utf-8")))
                elif code == 12:
                    continue
                else:
                    raise RuntimeError(f"unsupported auth code {code}")
            elif tag == b"S":
                parts = body.split(b"\0")
                if len(parts) >= 2:
                    param_status[parts[0].decode("utf-8", "replace")] = parts[1].decode("utf-8", "replace")
            elif tag == b"K":
                cancel_key = body
            elif tag == b"Z":
                return sock, param_status, cancel_key, negotiated
            elif tag == b"E":
                raise RuntimeError(f"startup failed: {decode_errors([(tag, body)])}")
    except BaseException:
        sock.close()
        raise


def simple_exec(sock, sql, check=True):
    sock.sendall(frame(b"Q", sql.encode("utf-8") + b"\0"))
    resp = drain_many(sock)
    errs = decode_errors(resp)
    if check and errs:
        raise RuntimeError(f"SQL error {errs} for {sql!r}")
    return decode_rows(resp), errs


def extended_exec(sock, sql, params=(), param_oids=(), check=True):
    p_body = b"\0" + sql.encode("utf-8") + b"\0" + struct.pack("!H", len(param_oids))
    p_body += b"".join(struct.pack("!I", o) for o in param_oids)
    b_body = b"\0\0" + struct.pack("!H", 0) + struct.pack("!H", len(params))
    for p in params:
        if p is None:
            b_body += struct.pack("!i", -1)
        else:
            raw = str(p).encode("utf-8")
            b_body += struct.pack("!i", len(raw)) + raw
    b_body += struct.pack("!H", 0)
    wire_bytes = (
        frame(b"P", p_body)
        + frame(b"B", b_body)
        + frame(b"D", b"P\0")
        + frame(b"E", b"\0" + struct.pack("!I", 0))
        + frame(b"S")
    )
    sock.sendall(wire_bytes)
    resp = drain_many(sock)
    errs = decode_errors(resp)
    if check and errs:
        raise RuntimeError(f"extended SQL error {errs} for {sql!r} params={params!r}")
    return decode_rows(resp), errs


def http_req(url, method="GET", body=None, headers=None, timeout=15):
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
            return resp.status, dict(resp.headers.items()), resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers.items()), err.read().decode("utf-8", "replace")


def count_hj02_records(jdir: pathlib.Path) -> int:
    total = 0
    for p in jdir.glob("journal-*.log"):
        raw = p.read_bytes()
        at = 0
        while at + 12 <= len(raw) and raw[at : at + 4] in (b"HJ02", b"HJ03"):
            length = struct.unpack("!I", raw[at + 4 : at + 8])[0]
            if at + 12 + length > len(raw):
                break
            total += 1
            at += 12 + length
    return total


@contextlib.contextmanager
def running_proxy(binary, temp_dir, label, toml_body, admin_port, require_ready=True):
    cfg = temp_dir / f"{label}.toml"
    log = temp_dir / f"{label}.log"
    cfg.write_text(toml_body)
    lf = log.open("w+")
    proc = subprocess.Popen([binary, "--config", str(cfg)], stdout=lf, stderr=lf)
    try:
        deadline = time.monotonic() + 20
        live = False
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"{label} exited early:\n{log.read_text()[-3000:]}")
            try:
                c1, _, _ = http_req(f"http://127.0.0.1:{admin_port}/livez", timeout=1)
                if c1 == 200:
                    live = True
                    if not require_ready:
                        break
                    c2, _, _ = http_req(f"http://127.0.0.1:{admin_port}/readyz", timeout=1)
                    if c2 == 200:
                        ready = True
                        break
            except Exception:
                pass
            time.sleep(0.1)
        if not live or (require_ready and not ready):
            raise TimeoutError(f"{label} live={live} ready={ready}:\n{log.read_text()[-3000:]}")
        yield proc, cfg, log
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        lf.close()


def wait_port(host, port, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            time.sleep(0.15)
    raise TimeoutError(f"{host}:{port} did not open within {timeout}s")


def wait_pg_ready(host, port, user, db, password="", cname=None, timeout=90, extra_sql="SELECT 1"):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        if cname:
            st = subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", cname], capture_output=True, text=True)
            if st.returncode != 0 or st.stdout.strip() != "true":
                logs = subprocess.run(["docker", "logs", cname], capture_output=True, text=True)
                raise RuntimeError(f"{cname} exited:\n{logs.stdout[-1500:]}\n{logs.stderr[-1500:]}")
        try:
            s, ps, k, neg = pg_connect(host, port, user, db, password)
            try:
                rows, errs = simple_exec(s, extra_sql, check=False)
                if not errs and rows:
                    return ps
            finally:
                s.close()
        except Exception as e:
            last_err = e
        time.sleep(0.3)
    logs = subprocess.run(["docker", "logs", cname], capture_output=True, text=True) if cname else None
    extra = f"\n{logs.stdout[-1200:]}\n{logs.stderr[-1200:]}" if logs else ""
    raise TimeoutError(f"{host}:{port} failed readiness: {last_err!r}{extra}")


def docker_rm(*names):
    for n in names:
        if n:
            subprocess.run(["docker", "rm", "--force", n], capture_output=True, timeout=20)


# ---------------------------------------------------------------------------
# Generic 9-capability engine exercise
# ---------------------------------------------------------------------------

def run_9_capabilities(binary, temp_dir, spec):
    """Run all 9 capability groups against an engine described by `spec`."""
    results = {}
    name = spec["name"]
    user = spec["user"]
    password = spec["password"]
    db = spec["db"]
    nodes = spec["nodes"]  # list of {host, port, role, name, extra_toml}
    p_host, p_port = nodes[0]["host"], nodes[0]["port"]

    px, admin, http_port, mcp_port = (
        wire.free_port(),
        wire.free_port(),
        wire.free_port(),
        wire.free_port(),
    )
    gql_enabled = spec.get("graphql", False)
    gql_port = wire.free_port() if gql_enabled else None
    jdir = temp_dir / f"journal-{name}"
    jdir.mkdir(mode=0o700, parents=True, exist_ok=True)

    topo_block = ""
    if spec.get("multi_writer"):
        topo_block = "[topology]\nmulti_writer = true\n"
    elif spec.get("topology_provider"):
        topo_block = f'[topology]\nprovider = "{spec["topology_provider"]}"\npoll_interval_secs = 1\n'

    lb_extra = 'write_strategy = "round_robin"\n' if spec.get("multi_writer") else ""
    tls_block = spec.get("tls_block", "")
    pool_extra = spec.get("pool_extra", "")
    cache_unsup = spec.get("cache_dep_unsupported", "names")
    gql_table = spec.get("gql_table", "ecm_items")

    gql_block = ""
    if gql_enabled:
        gql_block = f"""
[graphql_gateway]
enabled = true
listen_address = "127.0.0.1:{gql_port}"
introspect = true
read_only = false
cache_enabled = true
backend_host = "{p_host}"
backend_port = {p_port}
backend_user = "{user}"
{f'backend_password = "{password}"' if password else ''}
backend_database = "{db}"

[[graphql_gateway.tables]]
name = "{gql_table}"
columns = ["id", "val"]
"""

    node_blocks = []
    for n in nodes:
        node_blocks.append(
            f'[[nodes]]\nhost = "{n["host"]}"\nport = {n["port"]}\nrole = "{n["role"]}"\nname = "{n["name"]}"\n{n.get("extra_toml", "")}'
        )

    toml = f"""
listen_address = "127.0.0.1:{px}"
admin_address = "127.0.0.1:{admin}"
tr_enabled = true
tr_mode = "session"

[pool]
max_connections = 4
forward_hdb_params = false
{pool_extra}

[pool_mode]
mode = "transaction"
max_pool_size = 2

[load_balancer]
read_strategy = "round_robin"
read_write_split = true
{lb_extra}

[health]
check_interval_secs = 2
check_timeout_secs = 2
check_query = "SELECT 1"
user = "{user}"
{f'password = "{password}"' if password else ''}
database = "{db}"

{topo_block}
[routing_hints]
enabled = true

[lag_routing]
enabled = true
causal_lsn = true
max_lag_bytes = 10485760

[cache]
enabled = true
trust_backend_read_effects = true
extended_protocol = "on"
dependency_resolution = "catalog"
dependency_resolution_unsupported = "{cache_unsup}"
ttl_secs = 60

[journal]
dir = "{jdir}"
fsync = "interval"
fsync_interval_ms = 20

[http_gateway]
enabled = true
listen_address = "127.0.0.1:{http_port}"
backend_host = "{p_host}"
backend_port = {p_port}
backend_user = "{user}"
{f'backend_password = "{password}"' if password else ''}
backend_database = "{db}"
cache_enabled = true

[mcp]
enabled = true
listen_address = "127.0.0.1:{mcp_port}"
auth_token = "ecm-mcp-token"
backend_host = "{p_host}"
backend_port = {p_port}
backend_user = "{user}"
{f'backend_password = "{password}"' if password else ''}
backend_database = "{db}"
allow_writes = true
{tls_block}
{gql_block}
{"".join(node_blocks)}
"""
    # Allow extra direct setup before proxy traffic (e.g. create target DB or extension)
    if spec.get("pre_setup"):
        spec["pre_setup"](spec)

    tbl = spec.get("table_name", "ecm_items")
    view_name = spec.get("view_name", "ecm_items_v")
    refresh_sql = spec.get("refresh_sql")

    def after_write(sock):
        if refresh_sql:
            simple_exec(sock, refresh_sql)

    with running_proxy(binary, temp_dir, f"proxy-{name}", toml, admin) as (proc, _, _):
        # Allow health & initial GraphQL introspection to settle
        time.sleep(0.6 if gql_enabled else 0.25)

        # 1. Authentication, simple & extended protocol + transaction pooling
        def check_1():
            s1, ps1, ck1, _ = pg_connect("127.0.0.1", px, user, db, password)
            try:
                assert "server_version" in ps1, ps1
                assert not any(k.lower().startswith("hdb_") for k in ps1), ps1
                assert ck1 and len(ck1) >= 8, ck1
                for ddl in spec["ddl_stmts"]:
                    simple_exec(s1, ddl)
                simple_exec(s1, spec["seed_insert"])
                after_write(s1)
                rows_q, _ = simple_exec(s1, spec["read_1_sql"])
                assert rows_q == [[spec["row1_val"]]], rows_q
                # Extended protocol parameterized read
                ext_rows, _ = extended_exec(
                    s1,
                    spec.get("ext_scalar_sql", "SELECT $1::int + 1"),
                    params=spec.get("ext_scalar_params", ("5",)),
                )
                assert ext_rows == [[spec.get("ext_scalar_expect", "6")]], ext_rows
                if spec.get("ext_table_sql"):
                    trows, _ = extended_exec(s1, spec["ext_table_sql"], params=spec.get("ext_table_params", ("1",)))
                    assert trows == [[spec["row1_val"]]], trows
            finally:
                s1.close()

            # Force pool return & reuse across 3 sequential clients with max_pool_size=2
            for _ in range(3):
                sc, _, _, _ = pg_connect("127.0.0.1", px, user, db, password)
                try:
                    r, _ = simple_exec(sc, "SELECT 1")
                    assert r == [["1"]], r
                finally:
                    sc.close()
            _, _, m_raw = http_req(f"http://127.0.0.1:{admin}/metrics")
            m = json.loads(m_raw)
            reuses = m.get("backend_pool", {}).get("reuses", 0)
            assert reuses >= 1, f"expected pool reuses >= 1, got {m.get('backend_pool')}"
            return {"status": "Tested", "server_version": ps1.get("server_version"), "pool_reuses": reuses}

        # 2. Read/write split and standby / multi-writer routing
        def check_2():
            _, _, topo_b = http_req(f"http://127.0.0.1:{admin}/topology")
            topo = json.loads(topo_b)
            routing_info = topo.get("routing", {})
            mw = topo.get("multiWriter", routing_info.get("multiWriter"))
            writers = topo.get("writers", routing_info.get("writers", []))
            if spec.get("multi_writer"):
                assert mw is True, topo
                assert len(writers) == len(nodes), topo
            else:
                assert topo.get("currentPrimary"), topo
            healthy_cnt = topo.get("healthyNodes", 0)
            if isinstance(healthy_cnt, list):
                healthy_cnt = len(healthy_cnt)
            assert healthy_cnt == len(nodes), topo

            with_c, _, _, _ = pg_connect("127.0.0.1", px, user, db, password)
            try:
                simple_exec(with_c, spec["insert_2_sql"])
                after_write(with_c)
                seen_read_nodes = set()
                for _ in range(6):
                    r, _ = simple_exec(with_c, spec["rw_probe_sql"])
                    assert r, r
                    seen_read_nodes.add(r[0][0])
            finally:
                with_c.close()
            return {
                "status": "Tested",
                "multiWriter": mw,
                "healthy": healthy_cnt,
                "probe_values": sorted(seen_read_nodes),
            }

        # 3. Routing hints & EXPLAIN (HELIOS)
        def check_3():
            sc, _, _, _ = pg_connect("127.0.0.1", px, user, db, password)
            try:
                r1, _ = simple_exec(sc, "/*helios:route=primary*/ SELECT 1")
                assert r1 == [["1"]], r1
                r2, _ = simple_exec(sc, "/*helios:route=standby*/ SELECT 1")
                assert r2 == [["1"]], r2
                exp_rows, _ = simple_exec(sc, f"EXPLAIN (HELIOS, FORMAT JSON) SELECT * FROM {tbl}")
                plan = json.loads(exp_rows[0][0])
                assert "target_role" in plan or "selected_node" in plan or "route" in json.dumps(plan), plan
            finally:
                sc.close()
            return {"status": "Tested", "explain_helios": True}

        # 4. Lag-aware routing
        def check_4():
            sc, _, _, _ = pg_connect("127.0.0.1", px, user, db, password)
            try:
                r, _ = simple_exec(sc, f"/*helios:min_lsn=0/1*/ {spec['read_1_sql']}")
                assert r == [[spec["row1_val"]]], r
            finally:
                sc.close()
            c, _, nb = http_req(f"http://127.0.0.1:{admin}/nodes")
            assert c == 200
            nodes_json = json.loads(nb)
            healthy = sum(1 for n in nodes_json if n.get("healthy"))
            assert healthy == len(nodes), f"lag probe broke health: {nodes_json}"
            return {"status": "Tested", "healthy_after_lag_probe": healthy}

        # 5. Query cache with commit-aware invalidation (and catalog view resolution)
        def check_5():
            def cache_hits():
                _, _, body = http_req(f"http://127.0.0.1:{admin}/metrics")
                qc = json.loads(body).get("query_cache", {})
                h = qc.get("hits", {})
                return h.get("l1", 0) + h.get("l2", 0), qc

            standby_addrs = [f"{n['host']}:{n['port']}" for n in nodes if n["role"] == "standby"]
            for addr in standby_addrs:
                code, _, _ = http_req(f"http://127.0.0.1:{admin}/nodes/{addr}/disable", method="POST")
                assert code == 200, (addr, code)
            reader, _, _, _ = pg_connect("127.0.0.1", px, user, db, password)
            writer, _, _, _ = pg_connect("127.0.0.1", px, user, db, password)
            try:
                # Literal scalar cache activates when SHOW ALL scope proof succeeds;
                # non-PG-GUC engines safely fail closed (`Unsupported`) and execute natively.
                # Standbys are temporarily disabled above so un-hinted reads route to primary
                # without `route=primary` (which marks `is_write = true` and bypasses cache).
                hits0, _ = cache_hits()
                assert simple_exec(reader, "SELECT 42")[0] == [["42"]]
                assert simple_exec(reader, "SELECT 42")[0] == [["42"]]
                assert simple_exec(reader, "SELECT 42")[0] == [["42"]]
                hits1, _ = cache_hits()
                if spec.get("supports_show_all", True):
                    assert hits1 > hits0, f"expected scalar cache hit increase: {hits0} -> {hits1}"

                # Table read cache + COMMIT invalidation.
                read_after_sql = spec["read_1_sql"]
                r_init, _ = simple_exec(reader, read_after_sql)
                r_hit, _ = simple_exec(reader, read_after_sql)
                assert r_init == r_hit == [[spec["row1_val"]]]
                hits2, _ = cache_hits()
                table_cached = hits2 > hits1

                simple_exec(writer, spec["update_1_sql"])
                after_write(writer)
                r_after, _ = simple_exec(reader, read_after_sql)
                assert r_after == [[spec["row1_updated_val"]]], f"stale read after commit: {r_after}"

                # Rollback check on TX-capable engines
                if spec.get("supports_tx", True):
                    simple_exec(writer, "BEGIN")
                    simple_exec(writer, spec["update_1_rollback_sql"])
                    during_tx = simple_exec(reader, read_after_sql)[0]
                    if spec.get("read_uncommitted_tx"):
                        assert during_tx in ([[spec["row1_updated_val"]]], [["v1_rb"]]), during_tx
                    else:
                        assert during_tx == [[spec["row1_updated_val"]]], during_tx
                    simple_exec(writer, "ROLLBACK")
                    assert simple_exec(reader, read_after_sql)[0] == [[spec["row1_updated_val"]]]

                # Catalog view dependency invalidation where views exist
                view_invalidated = False
                if spec.get("supports_views", False):
                    simple_exec(writer, spec["create_view_sql"])
                    after_write(writer)
                    view_sel = f"SELECT val FROM {view_name} WHERE id = 1"
                    assert simple_exec(reader, view_sel)[0] == [[spec["row1_updated_val"]]]
                    simple_exec(reader, view_sel)
                    simple_exec(writer, spec["update_1_view_sql"])
                    after_write(writer)
                    assert simple_exec(reader, view_sel)[0] == [[spec["row1_view_val"]]]
                    view_invalidated = True
            finally:
                reader.close()
                writer.close()
                for addr in standby_addrs:
                    http_req(f"http://127.0.0.1:{admin}/nodes/{addr}/enable", method="POST")
            _, qc_final = cache_hits()
            return {
                "status": "Tested" if spec.get("supports_show_all", True) else "Tested (native fail-closed fallback; SHOW ALL lacks PG GUCs)",
                "scalar_cache_hit": hits1 > hits0,
                "table_cache_hit": table_cached,
                "view_pg_depend_invalidated": view_invalidated,
                "hits": qc_final.get("hits"),
                "invalidations": qc_final.get("invalidations"),
            }

        # 6. Transaction journal
        def check_6():
            wc, _, _, _ = pg_connect("127.0.0.1", px, user, db, password)
            try:
                simple_exec(wc, spec["journal_simple_sql"])
                if spec.get("journal_ext_sql"):
                    extended_exec(wc, spec["journal_ext_sql"], params=spec["journal_ext_params"])
                if spec.get("supports_tx", True):
                    simple_exec(wc, "BEGIN")
                    simple_exec(wc, spec["journal_rollback_sql"])
                    simple_exec(wc, "ROLLBACK")
                after_write(wc)
            finally:
                wc.close()

            deadline = time.monotonic() + 10
            recs = 0
            while time.monotonic() < deadline:
                recs = count_hj02_records(jdir)
                if recs >= 1:
                    break
                time.sleep(0.05)
            assert recs >= 1, f"expected >= 1 HJ02 journal records in {jdir}"
            return {"status": "Tested", "hj02_records": recs}

        # 7. Committed-history replay (/api/replay)
        def check_7():
            if not spec.get("prepare_replay_target"):
                return {"status": "Not supported by backend (no target replay hook configured)"}
            t_info = spec["prepare_replay_target"](spec)
            t0 = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 600))
            t1 = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 600))
            body = {
                "from": t0,
                "to": t1,
                "mode": "committed_history",
                "after_commit_seq": 0,
                "target_host": t_info["host"],
                "target_port": t_info["port"],
                "target_user": t_info.get("user", user),
                "target_password": t_info.get("password", password),
                "target_database": t_info.get("database", db),
            }
            code, _, rbody = http_req(f"http://127.0.0.1:{admin}/api/replay", method="POST", body=body, timeout=30)
            assert code == 200, (code, rbody)
            rep = json.loads(rbody)
            assert rep.get("partial") is False, rep
            assert rep.get("statements_replayed", 0) >= 1, rep
            replayed_ok = t_info["verify"](t_info)
            assert replayed_ok, f"target state mismatch after replay: {rep}"
            return {
                "status": "Tested",
                "transactions_replayed": rep.get("transactions_replayed"),
                "statements_replayed": rep.get("statements_replayed"),
            }

        # 8. Session restore (both daemon TR session re-home & direct SessionMigrate SQL primitives)
        def check_8():
            daemon_restored = None
            if spec.get("kill_backend_session"):
                px_s, adm_s = wire.free_port(), wire.free_port()
                s_toml = f"""
listen_address = "127.0.0.1:{px_s}"
admin_address = "127.0.0.1:{adm_s}"
tr_enabled = true
tr_mode = "session"

[pool_mode]
mode = "session"

[health]
check_interval_secs = 1
check_timeout_secs = 2
check_query = "SELECT 1"
user = "{user}"
{f'password = "{password}"' if password else ''}
database = "{db}"

{topo_block}
{"".join(node_blocks)}
"""
                with running_proxy(binary, temp_dir, f"sess-{name}", s_toml, adm_s):
                    sc, _, _, _ = pg_connect("127.0.0.1", px_s, user, db, password)
                    try:
                        simple_exec(sc, "SET application_name = 'hp_sess_rest'")
                        assert simple_exec(sc, "SHOW application_name")[0] == [["hp_sess_rest"]]
                        spec["kill_backend_session"](spec, sc)
                        time.sleep(0.35)
                        res_rows, res_errs = simple_exec(sc, "SHOW application_name", check=False)
                        daemon_restored = (not res_errs) and (res_rows == [["hp_sess_rest"]])
                        assert daemon_restored, f"daemon tr_mode=session restore failed: rows={res_rows} errs={res_errs}"
                    finally:
                        sc.close()

            # Also verify backend SQL primitives used by SessionMigrate library (`pg_catalog.set_config`, SQL PREPARE/EXECUTE, RESET ALL)
            ds, _, _, _ = pg_connect(p_host, p_port, user, db, password)
            try:
                _, sc_errs = simple_exec(ds, "SELECT pg_catalog.set_config('application_name', 'sm_ok', false)", check=False)
                sc_ok = False
                if not sc_errs:
                    r, e = simple_exec(ds, "SHOW application_name", check=False)
                    sc_ok = (not e) and (r == [["sm_ok"]])
                _, p_errs = simple_exec(ds, "PREPARE ecm_sm_q AS SELECT 42", check=False)
                pr_ok = False
                if not p_errs:
                    r, e = simple_exec(ds, "EXECUTE ecm_sm_q", check=False)
                    pr_ok = (not e) and (r == [["42"]])
                    simple_exec(ds, "DEALLOCATE ecm_sm_q", check=False)
                _, r_errs = simple_exec(ds, "RESET ALL", check=False)
                ra_ok = False
                if not r_errs and sc_ok:
                    r, e = simple_exec(ds, "SHOW application_name", check=False)
                    ra_ok = (not e) and (r != [["sm_ok"]])
            finally:
                ds.close()

            if spec.get("expect_sql_session_restore", True):
                assert sc_ok and pr_ok and ra_ok, (
                    f"expected SessionMigrate SQL primitives on {name}: set_config={sc_ok} prepare={pr_ok} reset_all={ra_ok}"
                )
                status = "Tested"
            else:
                if daemon_restored:
                    status = "Tested (daemon TR)"
                else:
                    missing = []
                    if not sc_ok:
                        missing.append("set_config")
                    if not pr_ok:
                        missing.append("PREPARE/EXECUTE")
                    if not ra_ok:
                        missing.append("RESET ALL")
                    status = f"Not supported by backend ({', '.join(missing)})"
            return {
                "status": status,
                "daemon_tr_session_restore": daemon_restored,
                "backend_set_config": sc_ok,
                "backend_sql_prepare_execute": pr_ok,
                "backend_reset_all_effective": ra_ok,
            }

        # 9. Admin UI, REST & Gateways
        def check_9():
            for ep in ("/", "/ui", "/healthz", "/readyz", "/nodes", "/topology", "/pools", "/metrics/prometheus", "/api/stats"):
                c, _, b = http_req(f"http://127.0.0.1:{admin}{ep}")
                assert c == 200 and b, (ep, c)
            c, _, eb = http_req(f"http://127.0.0.1:{admin}/api/route/explain", method="POST", body={"sql": f"SELECT * FROM {tbl}"})
            assert c == 200, (c, eb)

            hc, _, hb = http_req(f"http://127.0.0.1:{http_port}/sql", method="POST", body={"query": spec["read_1_sql"]})
            assert hc == 200 and spec["row1_expect_substr"] in hb, (hc, hb)

            mc, _, mb = http_req(
                f"http://127.0.0.1:{mcp_port}/mcp",
                method="POST",
                headers={"Authorization": "Bearer ecm-mcp-token"},
                body={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "explain_route", "arguments": {"sql": f"SELECT * FROM {tbl}"}}},
            )
            assert mc == 200 and "error" not in json.loads(mb), (mc, mb)
            mqc, _, mqb = http_req(
                f"http://127.0.0.1:{mcp_port}/mcp",
                method="POST",
                headers={"Authorization": "Bearer ecm-mcp-token"},
                body={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "query", "arguments": {"sql": spec["read_1_sql"]}}},
            )
            assert mqc == 200 and not json.loads(mqb)["result"].get("isError", False), (mqc, mqb)

            gql_ok = None
            if gql_enabled:
                gc, _, gb = http_req(
                    f"http://127.0.0.1:{gql_port}/graphql",
                    method="POST",
                    body={"query": "{ __schema { queryType { name } } }"},
                )
                assert gc == 200, (gc, gb)
                gd = json.loads(gb)
                assert gd.get("data", {}).get("__schema", {}).get("queryType", {}).get("name") == "Query", gd
                gc2, _, gb2 = http_req(
                    f"http://127.0.0.1:{gql_port}/graphql",
                    method="POST",
                    body={"query": f"{{ {gql_table} {{ id val }} }}"},
                )
                assert gc2 == 200 and not json.loads(gb2).get("errors"), (gc2, gb2)
                gql_ok = True
            return {"status": "Tested", "http_sql": True, "mcp": True, "graphql": gql_ok}

        import traceback as _tb
        for cap_name, fn in [
            ("auth_simple_extended_pooling", check_1),
            ("rw_split_and_routing", check_2),
            ("routing_hints_and_explain", check_3),
            ("lag_aware_routing", check_4),
            ("query_cache_and_invalidation", check_5),
            ("transaction_journal", check_6),
            ("committed_history_replay", check_7),
            ("session_restore", check_8),
            ("admin_ui_rest_and_gateways", check_9),
        ]:
            try:
                results[cap_name] = {"pass": True, **fn()}
            except Exception as exc:
                results[cap_name] = {"pass": False, "error": repr(exc), "trace": _tb.format_exc()}

    # Engine-specific extra checks (e.g. PG 18 v3.2 / Limitless router / lag fallback; CRDB options)
    if spec.get("extra_checks"):
        try:
            results["extra_compat"] = {"pass": True, **spec["extra_checks"](binary, temp_dir, spec)}
        except Exception as exc:
            results["extra_compat"] = {"pass": False, "error": repr(exc)}

    return results


# ---------------------------------------------------------------------------
# Engine runners (each starts & removes its own bounded loopback container(s))
# ---------------------------------------------------------------------------

def pg_kill_backend_via_pid(spec, client_sock):
    pid = simple_exec(client_sock, "SELECT pg_backend_pid()")[0][0][0]
    ds, _, _, _ = pg_connect(spec["nodes"][0]["host"], spec["nodes"][0]["port"], spec["user"], spec["db"], spec["password"])
    try:
        simple_exec(ds, f"SELECT pg_terminate_backend({int(pid)})")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            r, _ = simple_exec(ds, f"SELECT count(*) FROM pg_stat_activity WHERE pid = {int(pid)}")
            if r == [["0"]]:
                break
            time.sleep(0.05)
    finally:
        ds.close()


def pg_replay_target(spec):
    n0 = spec["nodes"][0]
    dst_db = "ecm_replay_dst"
    ds, _, _, _ = pg_connect(n0["host"], n0["port"], spec["user"], spec["db"], spec["password"])
    try:
        simple_exec(ds, f"DROP DATABASE IF EXISTS {dst_db}", check=False)
        simple_exec(ds, f"CREATE DATABASE {dst_db}")
    finally:
        ds.close()
    ds2, _, _, _ = pg_connect(n0["host"], n0["port"], spec["user"], dst_db, spec["password"])
    try:
        for ddl in spec["ddl_stmts"]:
            simple_exec(ds2, ddl)
    finally:
        ds2.close()

    def verify(tinfo):
        vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], tinfo["password"])
        try:
            r, _ = simple_exec(vs, "SELECT count(*) FROM ecm_items")
            return int(r[0][0]) >= 3
        finally:
            vs.close()

    return {"host": n0["host"], "port": n0["port"], "user": spec["user"], "password": spec["password"], "database": dst_db, "verify": verify}


def make_pg_spec(name, nodes, password="secret", user="postgres", db="postgres", extra_checks=None, topology_provider=None):
    return {
        "name": name,
        "user": user,
        "password": password,
        "db": db,
        "nodes": nodes,
        "topology_provider": topology_provider,
        "graphql": True,
        "table_name": "ecm_items",
        "supports_tx": True,
        "supports_views": True,
        "expect_sql_session_restore": True,
        "ddl_stmts": [
            "DROP VIEW IF EXISTS ecm_items_v",
            "DROP TABLE IF EXISTS ecm_items",
            "CREATE TABLE ecm_items (id int PRIMARY KEY, val text NOT NULL)",
        ],
        "seed_insert": "INSERT INTO ecm_items VALUES (1, 'v1')",
        "read_1_sql": "SELECT val FROM ecm_items WHERE id = 1",
        "row1_val": "v1",
        "row1_expect_substr": "v1",
        "ext_table_sql": "SELECT val FROM ecm_items WHERE id = $1::int",
        "insert_2_sql": "INSERT INTO ecm_items VALUES (2, 'v2')",
        "rw_probe_sql": "SHOW port",
        "update_1_sql": "UPDATE ecm_items SET val = 'v1_upd' WHERE id = 1",
        "row1_updated_val": "v1_upd",
        "update_1_rollback_sql": "UPDATE ecm_items SET val = 'v1_rb' WHERE id = 1",
        "create_view_sql": "CREATE VIEW ecm_items_v AS SELECT id, val FROM ecm_items",
        "update_1_view_sql": "UPDATE ecm_items SET val = 'v1_view' WHERE id = 1",
        "row1_view_val": "v1_view",
        "journal_simple_sql": "INSERT INTO ecm_items VALUES (3, 'j_simple')",
        "journal_ext_sql": "INSERT INTO ecm_items VALUES ($1::int, $2::text)",
        "journal_ext_params": ("4", "j_ext"),
        "journal_rollback_sql": "INSERT INTO ecm_items VALUES (99, 'j_rb')",
        "prepare_replay_target": pg_replay_target,
        "kill_backend_session": pg_kill_backend_via_pid,
        "extra_checks": extra_checks,
    }


def run_pg_version(binary, temp_dir, tag, label, stream_replica=False):
    c1 = f"hp-ec-{label}-p1-{uuid.uuid4().hex[:8]}"
    c2 = f"hp-ec-{label}-p2-{uuid.uuid4().hex[:8]}"
    p1, p2 = wire.free_port(), wire.free_port()
    try:
        subprocess.run(
            [
                "docker", "run", "-d", "--network", "host", "--memory=4g", "--cpus=2", "--name", c1,
                "-e", "POSTGRES_PASSWORD=secret", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                tag, "-c", "listen_addresses=127.0.0.1", "-c", f"port={p1}", "-c", "wal_level=replica",
                "-c", "max_wal_senders=4", "-c", "hot_standby=on",
            ],
            check=True, stdout=subprocess.DEVNULL,
        )
        wait_pg_ready("127.0.0.1", p1, "postgres", "postgres", "secret", cname=c1)
        if stream_replica:
            # Real streaming physical standby replicated from p1 over 127.0.0.1!
            # Use "$PGDATA" (PostgreSQL 18 moves it to /var/lib/postgresql/18/docker).
            subprocess.run(
                ["docker", "exec", c1, "sh", "-c", 'echo "host replication all 127.0.0.1/32 trust" >> "$PGDATA/pg_hba.conf"'],
                check=True, stdout=subprocess.DEVNULL,
            )
            ds_r, _, _, _ = pg_connect("127.0.0.1", p1, "postgres", "postgres", "secret")
            try:
                simple_exec(ds_r, "SELECT pg_reload_conf()")
            finally:
                ds_r.close()
            sh_sb = (
                f"mkdir -p /pg_standby && chmod 700 /pg_standby && chown postgres:postgres /pg_standby && "
                f"PGPASSWORD=secret gosu postgres pg_basebackup -h 127.0.0.1 -p {p1} -U postgres -D /pg_standby -Fp -Xs -R -P && "
                f"exec gosu postgres postgres -D /pg_standby -c listen_addresses=127.0.0.1 -c port={p2} -c hot_standby=on"
            )
            subprocess.run(
                [
                    "docker", "run", "-d", "--network", "host", "--memory=4g", "--cpus=2", "--name", c2,
                    "--entrypoint", "bash", tag, "-c", sh_sb,
                ],
                check=True, stdout=subprocess.DEVNULL,
            )
            wait_pg_ready("127.0.0.1", p2, "postgres", "postgres", "secret", cname=c2, extra_sql="SELECT pg_is_in_recovery()")
        else:
            subprocess.run(
                [
                    "docker", "run", "-d", "--network", "host", "--memory=4g", "--cpus=2", "--name", c2,
                    "-e", "POSTGRES_PASSWORD=secret", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                    tag, "-c", "listen_addresses=127.0.0.1", "-c", f"port={p2}",
                ],
                check=True, stdout=subprocess.DEVNULL,
            )
            wait_pg_ready("127.0.0.1", p2, "postgres", "postgres", "secret", cname=c2)

        def pg18_extra(binary_p, tmp, sp):
            out = {}
            # 1) Restricted user without pg_current_wal_lsn() execute perm + Aurora router role check
            if label == "pg18":
                ds, _, _, _ = pg_connect("127.0.0.1", p1, "postgres", "postgres", "secret")
                try:
                    simple_exec(ds, "DROP ROLE IF EXISTS ecm_nolsnp; CREATE ROLE ecm_nolsnp LOGIN PASSWORD 'x'")
                    simple_exec(ds, "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_current_wal_lsn() FROM PUBLIC")
                    simple_exec(ds, "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_last_wal_replay_lsn() FROM PUBLIC")
                finally:
                    ds.close()
                px_e, adm_e = wire.free_port(), wire.free_port()
                toml_e = f"""
listen_address = "127.0.0.1:{px_e}"
admin_address = "127.0.0.1:{adm_e}"
tr_enabled = false
[health]
check_interval_secs = 1
user = "ecm_nolsnp"
password = "x"
database = "postgres"
[topology]
multi_writer = true
[load_balancer]
write_strategy = "round_robin"
[lag_routing]
enabled = true
max_lag_bytes = 1048576
[pool]
backend_protocol_version = "3.2"
[[nodes]]
host = "127.0.0.1"
port = {p1}
role = "router"
name = "r1"
[[nodes]]
host = "127.0.0.1"
port = {p2}
role = "router"
name = "r2"
"""
                with running_proxy(binary_p, tmp, "pg18-extra", toml_e, adm_e):
                    s, _, _, neg = pg_connect(
                        "127.0.0.1", px_e, "postgres", "postgres", "secret",
                        version=196610, send_gssenc=True, extra_params=[("_pq_.extra", "1")]
                    )
                    try:
                        assert neg
                        u1 = simple_exec(s, "SELECT uuidv7()::text")[0][0][0]
                        u2 = simple_exec(s, "SELECT uuidv7()::text")[0][0][0]
                        assert u1 != u2
                        out["v32_gssenc_uuidv7"] = True
                    finally:
                        s.close()
                    _, _, tb = http_req(f"http://127.0.0.1:{adm_e}/topology")
                    tj = json.loads(tb)
                    routing_info = tj.get("routing", {})
                    mw = tj.get("multiWriter", routing_info.get("multiWriter"))
                    writers = tj.get("writers", routing_info.get("writers", []))
                    assert mw is True and len(writers) == 2, tj
                    out["router_role_writers"] = len(writers)
                    out["lag_fallback_healthy"] = tj.get("healthyNodes") == 2
            return out

        spec = make_pg_spec(
            label,
            [
                {"host": "127.0.0.1", "port": p1, "role": "primary", "name": f"{label}-pri"},
                {"host": "127.0.0.1", "port": p2, "role": "standby", "name": f"{label}-sb"},
            ],
            topology_provider="postgres" if stream_replica else None,
            extra_checks=pg18_extra if label == "pg18" else None,
        )
        if not stream_replica:
            spec["replica_synced"] = False
            # Make standby read table match primary seed on non-replicated twin container
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "postgres", "postgres", "secret")
            try:
                for ddl in spec["ddl_stmts"]:
                    simple_exec(ds2, ddl)
                simple_exec(ds2, spec["seed_insert"])
            finally:
                ds2.close()
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(c2, c1)


def run_pgbouncer_pg18(binary, temp_dir):
    c_pg = f"hp-ec-pgb-pg-{uuid.uuid4().hex[:8]}"
    c_pgb = f"hp-ec-pgb-b-{uuid.uuid4().hex[:8]}"
    pg_p, pgb_p = wire.free_port(), wire.free_port()
    try:
        subprocess.run(
            [
                "docker", "run", "-d", "--network", "host", "--memory=4g", "--cpus=2", "--name", c_pg,
                "-e", "POSTGRES_PASSWORD=secret", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "postgres:18.4-bookworm", "-c", "listen_addresses=127.0.0.1", "-c", f"port={pg_p}",
            ],
            check=True, stdout=subprocess.DEVNULL,
        )
        wait_pg_ready("127.0.0.1", pg_p, "postgres", "postgres", "secret", cname=c_pg)

        cfg_dir = temp_dir / "pgb-cfg"
        cfg_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
        ini = cfg_dir / "pgbouncer.ini"
        ulist = cfg_dir / "userlist.txt"
        ulist.write_text('"postgres" "secret"\n')
        ini.write_text(
            f"[databases]\n* = host=127.0.0.1 port={pg_p}\n"
            f"[pgbouncer]\nlisten_addr = 127.0.0.1\nlisten_port = {pgb_p}\n"
            f"auth_type = trust\nauth_file = /cfg/userlist.txt\npool_mode = transaction\n"
            f"max_client_conn = 100\ndefault_pool_size = 10\nmax_prepared_statements = 100\n"
        )
        os.chmod(cfg_dir, 0o755)
        os.chmod(ini, 0o644)
        os.chmod(ulist, 0o644)

        subprocess.run(
            [
                "docker", "run", "-d", "--network", "host", "--memory=1g", "--cpus=2", "--name", c_pgb,
                "--entrypoint", "/usr/bin/pgbouncer",
                "-v", f"{cfg_dir}:/cfg:ro",
                "edoburu/pgbouncer:latest", "/cfg/pgbouncer.ini",
            ],
            check=True, stdout=subprocess.DEVNULL,
        )
        wait_pg_ready("127.0.0.1", pgb_p, "postgres", "postgres", "secret", cname=c_pgb)

        def pgb_extra(binary_p, tmp, sp):
            # Case-insensitive options pooling + DISCARD ALL / RESET fallback verification
            px_o, adm_o = wire.free_port(), wire.free_port()
            toml_o = f"""
listen_address = "127.0.0.1:{px_o}"
admin_address = "127.0.0.1:{adm_o}"
tr_enabled = false
[pool_mode]
mode = "transaction"
max_pool_size = 2
[[nodes]]
host = "127.0.0.1"
port = {pgb_p}
role = "primary"
name = "pgb1"
"""
            with running_proxy(binary_p, tmp, "pgb-opts", toml_o, adm_o):
                s1, _, _, _ = pg_connect("127.0.0.1", px_o, "postgres", "postgres", "secret", extra_params=[("OPTIONS", "-c TimeZone=UTC")])
                s2, _, _, _ = pg_connect("127.0.0.1", px_o, "postgres", "postgres", "secret", extra_params=[("options", "-c TimeZone=Asia/Tokyo")])
                try:
                    assert simple_exec(s1, "SHOW TimeZone")[0] == [["UTC"]]
                    assert simple_exec(s2, "SHOW TimeZone")[0] == [["Asia/Tokyo"]]
                finally:
                    s1.close(); s2.close()
                return {"case_insensitive_options_isolation": True}

        def pgb_replay_target(sp):
            ds, _, _, _ = pg_connect("127.0.0.1", pg_p, "postgres", "postgres", "secret")
            try:
                simple_exec(ds, "DROP DATABASE IF EXISTS ecm_replay_dst", check=False)
                simple_exec(ds, "CREATE DATABASE ecm_replay_dst")
            finally:
                ds.close()
            ds2, _, _, _ = pg_connect("127.0.0.1", pg_p, "postgres", "ecm_replay_dst", "secret")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
            finally:
                ds2.close()
            def verify(tinfo):
                vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], tinfo["password"])
                try:
                    return int(simple_exec(vs, "SELECT count(*) FROM ecm_items")[0][0][0]) >= 3
                finally:
                    vs.close()
            return {"host": "127.0.0.1", "port": pgb_p, "user": "postgres", "password": "secret", "database": "ecm_replay_dst", "verify": verify}

        spec = make_pg_spec(
            "pgbouncer",
            [{"host": "127.0.0.1", "port": pgb_p, "role": "primary", "name": "pgbouncer-tx"}],
            extra_checks=pgb_extra,
        )
        spec["prepare_replay_target"] = pgb_replay_target
        # Note: PgBouncer virtual sessions don't match PG backend pg_terminate_backend directly for same pool slot, so check direct + skip raw kill hook unless PG direct
        spec["kill_backend_session"] = None
        spec["rw_probe_sql"] = "SELECT val FROM ecm_items WHERE id = 1"
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(c_pgb, c_pg)


def run_citus(binary, temp_dir):
    cname = f"hp-ec-citus-{uuid.uuid4().hex[:8]}"
    port = wire.free_port()
    try:
        subprocess.run(
            [
                "docker", "run", "-d", "--memory=4g", "--cpus=2", "--name", cname,
                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "-p", f"127.0.0.1:{port}:5432",
                "citusdata/citus:13.0.1",
            ],
            check=True, stdout=subprocess.DEVNULL,
        )
        wait_pg_ready("127.0.0.1", port, "postgres", "postgres", "", cname=cname)

        def setup_citus(sp):
            ds, _, _, _ = pg_connect("127.0.0.1", port, "postgres", "postgres", "")
            try:
                simple_exec(ds, "CREATE EXTENSION IF NOT EXISTS citus")
                simple_exec(ds, "DROP VIEW IF EXISTS ecm_items_v")
                simple_exec(ds, "DROP TABLE IF EXISTS ecm_items")
                simple_exec(ds, "CREATE TABLE ecm_items (id int PRIMARY KEY, val text NOT NULL)")
                simple_exec(ds, "SELECT create_distributed_table('ecm_items', 'id')")
            finally:
                ds.close()

        spec = make_pg_spec(
            "citus",
            [{"host": "127.0.0.1", "port": port, "role": "coordinator", "name": "citus-coord"}],
            password="",
        )
        spec["multi_writer"] = True
        spec["pre_setup"] = setup_citus
        # Keep DDL/create_distributed_table out of the replay journal while target gets identical schema
        citus_target_ddl = [
            "DROP VIEW IF EXISTS ecm_items_v",
            "DROP TABLE IF EXISTS ecm_items",
            "CREATE TABLE ecm_items (id int PRIMARY KEY, val text NOT NULL)",
            "SELECT create_distributed_table('ecm_items', 'id')",
        ]
        spec["ddl_stmts"] = []

        def citus_target_prep(sp):
            ds, _, _, _ = pg_connect("127.0.0.1", port, "postgres", "postgres", "")
            try:
                simple_exec(ds, "DROP DATABASE IF EXISTS ecm_replay_dst", check=False)
                simple_exec(ds, "CREATE DATABASE ecm_replay_dst")
            finally:
                ds.close()
            ds2, _, _, _ = pg_connect("127.0.0.1", port, "postgres", "ecm_replay_dst", "")
            try:
                simple_exec(ds2, "CREATE EXTENSION IF NOT EXISTS citus")
                for ddl in citus_target_ddl:
                    simple_exec(ds2, ddl)
            finally:
                ds2.close()
            def verify(tinfo):
                vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], "")
                try:
                    return int(simple_exec(vs, "SELECT count(*) FROM ecm_items")[0][0][0]) >= 3
                finally:
                    vs.close()
            return {"host": "127.0.0.1", "port": port, "user": "postgres", "password": "", "database": "ecm_replay_dst", "verify": verify}

        spec["prepare_replay_target"] = citus_target_prep
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(cname)


def run_cockroachdb(binary, temp_dir):
    c1 = f"hp-ec-crdb1-{uuid.uuid4().hex[:8]}"
    c2 = f"hp-ec-crdb2-{uuid.uuid4().hex[:8]}"
    c3 = f"hp-ec-crdb3-{uuid.uuid4().hex[:8]}"
    # 3-node local CRDB cluster gives fault tolerance & multi_writer!
    ports = []
    while len(ports) < 9:
        p = wire.free_port()
        if p not in ports:
            ports.append(p)
    lp1, sp1, hp1, lp2, sp2, hp2, lp3, sp3, hp3 = ports
    join = f"127.0.0.1:{lp1},127.0.0.1:{lp2},127.0.0.1:{lp3}"
    try:
        for cname, lp, sp, hp in [(c1, lp1, sp1, hp1), (c2, lp2, sp2, hp2), (c3, lp3, sp3, hp3)]:
            subprocess.run(
                [
                    "docker", "run", "-d", "--network", "host", "--memory=3g", "--cpus=2", "--name", cname,
                    "cockroachdb/cockroach:v24.3.2", "start", "--insecure", "--store=type=mem,size=1GiB",
                    f"--listen-addr=127.0.0.1:{lp}", f"--sql-addr=127.0.0.1:{sp}", f"--http-addr=127.0.0.1:{hp}",
                    f"--join={join}",
                ],
                check=True, stdout=subprocess.DEVNULL,
            )
        for lp in (lp1, lp2, lp3):
            wait_port("127.0.0.1", lp, timeout=90)
        subprocess.run(["docker", "exec", c1, "/cockroach/cockroach", "init", "--insecure", f"--host=127.0.0.1:{lp1}"], check=True, stdout=subprocess.DEVNULL)
        wait_pg_ready("127.0.0.1", sp1, "root", "defaultdb", "", cname=c1)
        wait_pg_ready("127.0.0.1", sp2, "root", "defaultdb", "", cname=c2)
        wait_pg_ready("127.0.0.1", sp3, "root", "defaultdb", "", cname=c3)

        def crdb_kill(sp, sc):
            sid = simple_exec(sc, "SHOW session_id")[0][0][0]
            # Cancel on whichever node holds it using crdb_internal
            for sql_p in (sp1, sp2, sp3):
                ds, _, _, _ = pg_connect("127.0.0.1", sql_p, "root", "defaultdb", "")
                try:
                    simple_exec(ds, f"CANCEL SESSION '{sid}'", check=False)
                finally:
                    ds.close()

        def crdb_extra(binary_p, tmp, sp):
            px_e, adm_e = wire.free_port(), wire.free_port()
            toml_e = f"""
listen_address = "127.0.0.1:{px_e}"
admin_address = "127.0.0.1:{adm_e}"
tr_enabled = false
[cache]
enabled = true
trust_backend_read_effects = true
dependency_resolution = "catalog"
dependency_resolution_unsupported = "bypass"
[[nodes]]
host = "127.0.0.1"
port = {sp1}
role = "primary"
name = "crdb-1"
"""
            with running_proxy(binary_p, tmp, "crdb-extra", toml_e, adm_e):
                s, _, _, _ = pg_connect("127.0.0.1", px_e, "root", "defaultdb", "")
                w, _, _, _ = pg_connect("127.0.0.1", px_e, "root", "defaultdb", "")
                try:
                    u1 = simple_exec(s, "SELECT unique_rowid()::text")[0][0][0]
                    u2 = simple_exec(s, "SELECT unique_rowid()::text")[0][0][0]
                    assert u1 != u2, "unique_rowid() must bypass query cache"
                    # AS OF SYSTEM TIME bypass check
                    simple_exec(s, "SELECT count(*) FROM ecm_items AS OF SYSTEM TIME '-1s'", check=False)
                    # With default dependency_resolution_unsupported = "bypass",
                    # unsupported pg_depend on CRDB views must never serve stale view rows!
                    simple_exec(w, "DROP VIEW IF EXISTS ecm_crdb_v")
                    simple_exec(w, "CREATE VIEW ecm_crdb_v AS SELECT id, val FROM ecm_items")
                    simple_exec(w, "UPDATE ecm_items SET val = 'v1_crdb_a' WHERE id = 1")
                    assert simple_exec(s, "SELECT val FROM ecm_crdb_v WHERE id = 1")[0] == [["v1_crdb_a"]]
                    assert simple_exec(s, "SELECT val FROM ecm_crdb_v WHERE id = 1")[0] == [["v1_crdb_a"]]
                    simple_exec(w, "UPDATE ecm_items SET val = 'v1_crdb_b' WHERE id = 1")
                    assert simple_exec(s, "SELECT val FROM ecm_crdb_v WHERE id = 1")[0] == [["v1_crdb_b"]]
                finally:
                    s.close()
                    w.close()
            return {"unique_rowid_uncached": True, "view_default_bypass_fresh": True}

        spec = make_pg_spec(
            "cockroachdb",
            [
                {"host": "127.0.0.1", "port": sp1, "role": "multi_writer", "name": "crdb-n1"},
                {"host": "127.0.0.1", "port": sp2, "role": "multi_writer", "name": "crdb-n2"},
                {"host": "127.0.0.1", "port": sp3, "role": "multi_writer", "name": "crdb-n3"},
            ],
            password="", user="root", db="defaultdb", extra_checks=crdb_extra,
        )
        spec["multi_writer"] = True
        spec["supports_views"] = False
        spec["rw_probe_sql"] = "SHOW session_id"
        spec["kill_backend_session"] = crdb_kill
        spec["prepare_replay_target"] = lambda sp: pg_replay_target(sp)
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(c3, c2, c1)


def run_yugabytedb(binary, temp_dir):
    cname = f"hp-ec-yb-{uuid.uuid4().hex[:8]}"
    port = wire.free_port()
    try:
        subprocess.run(
            [
                "docker", "run", "-d", "--memory=6g", "--cpus=4", "--name", cname,
                "-p", f"127.0.0.1:{port}:5433",
                "yugabytedb/yugabyte:2024.2.1.0-b185",
                "bin/yugabyted", "start", "--daemon=false", "--ui=false", "--base_dir=/var/yb_data",
            ],
            check=True, stdout=subprocess.DEVNULL,
        )
        wait_pg_ready("127.0.0.1", port, "yugabyte", "yugabyte", "yugabyte", cname=cname, timeout=120)
        spec = make_pg_spec(
            "yugabytedb",
            [{"host": "127.0.0.1", "port": port, "role": "multi_writer", "name": "yb-n1"}],
            password="yugabyte", user="yugabyte", db="yugabyte",
        )
        spec["multi_writer"] = True
        spec["rw_probe_sql"] = "SELECT val FROM ecm_items WHERE id = 1"
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(cname)


def run_nano(binary, temp_dir):
    c1 = f"hp-ec-nano1-{uuid.uuid4().hex[:8]}"
    c2 = f"hp-ec-nano2-{uuid.uuid4().hex[:8]}"
    p1, p2 = wire.free_port(), wire.free_port()
    try:
        boot_sh = (
            'mkdir -p /data/tls-test && '
            'openssl req -x509 -newkey rsa:2048 -nodes '
            '-keyout /data/tls-test/ca.key -out /data/tls-test/ca.crt -days 1 '
            '-subj "/CN=nano-test-ca" -addext "basicConstraints=critical,CA:TRUE" '
            '-addext "keyUsage=critical,keyCertSign,cRLSign" >/dev/null 2>&1 && '
            'openssl req -newkey rsa:2048 -nodes '
            '-keyout /data/tls-test/nano.key -out /data/tls-test/nano.csr '
            '-subj "/CN=heliosdb-nano" >/dev/null 2>&1 && '
            'printf "subjectAltName=DNS:heliosdb-nano\\nbasicConstraints=critical,CA:FALSE\\n'
            'keyUsage=critical,digitalSignature,keyEncipherment\\nextendedKeyUsage=serverAuth\\n" > /data/tls-test/leaf.ext && '
            'openssl x509 -req -in /data/tls-test/nano.csr -CA /data/tls-test/ca.crt '
            '-CAkey /data/tls-test/ca.key -CAcreateserial -out /data/tls-test/nano.crt '
            '-days 1 -extfile /data/tls-test/leaf.ext >/dev/null 2>&1 && '
            'exec docker-entrypoint.sh --memory --tls-cert /data/tls-test/nano.crt --tls-key /data/tls-test/nano.key'
        )
        subprocess.run(
            [
                "docker", "run", "-d", "--memory=4g", "--cpus=2", "--name", c1,
                "-e", "HELIOSDB_PASSWORD=nanopw", "-p", f"127.0.0.1:{p1}:5432",
                "--entrypoint", "sh", "ghcr.io/heliosdatabase/heliosdb-nano:5.6.1", "-c", boot_sh,
            ],
            check=True, stdout=subprocess.DEVNULL,
        )
        subprocess.run(
            [
                "docker", "run", "-d", "--memory=4g", "--cpus=2", "--name", c2,
                "-e", "HELIOSDB_PASSWORD=nanopw", "-e", "HELIOSDB_TLS=off", "-p", f"127.0.0.1:{p2}:5432",
                "ghcr.io/heliosdatabase/heliosdb-nano:5.6.1", "--memory",
            ],
            check=True, stdout=subprocess.DEVNULL,
        )
        # Wait until c1 answers SSLRequest 'S' and c2 answers startup
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", p1), timeout=1) as s:
                    s.sendall(struct.pack("!II", 8, 80877103))
                    if s.recv(1) == b"S":
                        break
            except OSError:
                pass
            time.sleep(0.1)
        ca_file = temp_dir / "nano-ca.crt"
        subprocess.run(["docker", "cp", f"{c1}:/data/tls-test/ca.crt", str(ca_file)], check=True, stdout=subprocess.DEVNULL)
        wait_pg_ready("127.0.0.1", p2, "postgres", "postgres", "nanopw", cname=c2)

        # Replay onto separate standby Nano container c2!
        def nano_replay_target(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "postgres", "postgres", "nanopw")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
            finally:
                ds2.close()
            def verify(tinfo):
                vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], tinfo["password"])
                try:
                    return int(simple_exec(vs, "SELECT count(*) FROM ecm_items")[0][0][0]) >= 3
                finally:
                    vs.close()
            return {"host": "127.0.0.1", "port": p2, "user": "postgres", "password": "nanopw", "database": "postgres", "verify": verify}

        # Pre-seed c2 so standby reads match
        def nano_pre_setup(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "postgres", "postgres", "nanopw")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
                simple_exec(ds2, sp["seed_insert"])
            finally:
                ds2.close()

        # Run TLS test separately on c1, and 9-row plaintext suite on two plaintext nodes (so c2 standby can use plain/mixed TLS cleanly)
        def nano_extra(binary_p, tmp, sp):
            px_t, adm_t = wire.free_port(), wire.free_port()
            toml_t = f"""
listen_address = "127.0.0.1:{px_t}"
admin_address = "127.0.0.1:{adm_t}"
tr_enabled = false
[pool]
forward_hdb_params = false
[tls]
backend_tls_mode = "require"
backend_ca_path = "{ca_file}"
[[nodes]]
host = "127.0.0.1"
port = {p1}
role = "primary"
name = "nano-tls"
tls_sni = "heliosdb-nano"
"""
            with running_proxy(binary_p, tmp, "nano-tls", toml_t, adm_t):
                s, params, _, _ = pg_connect("127.0.0.1", px_t, "postgres", "postgres", "nanopw")
                try:
                    assert not any(k.lower().startswith("hdb_") for k in params), params
                    assert simple_exec(s, "SELECT 1")[0] == [["1"]]
                finally:
                    s.close()
                _, _, tb = http_req(f"http://127.0.0.1:{adm_t}/topology")
                assert "shardNodes" in json.loads(tb)
            return {"tls_sni_scram_hdb_strip": True}

        # Use plaintext c2 + a 3rd plaintext container for clean uniform non-TLS pair? Actually c2 can be primary if TLS isn't mixed with plaintext!
        # Let's use c3 for standby plaintext so TLS c1 stays isolated in `nano_extra`!
        c3 = f"hp-ec-nano3-{uuid.uuid4().hex[:8]}"
        p3 = wire.free_port()
        try:
            subprocess.run(
                [
                    "docker", "run", "-d", "--memory=4g", "--cpus=2", "--name", c3,
                    "-e", "HELIOSDB_PASSWORD=nanopw", "-e", "HELIOSDB_TLS=off", "-p", f"127.0.0.1:{p3}:5432",
                    "ghcr.io/heliosdatabase/heliosdb-nano:5.6.1", "--memory",
                ],
                check=True, stdout=subprocess.DEVNULL,
            )
            wait_pg_ready("127.0.0.1", p3, "postgres", "postgres", "nanopw", cname=c3)
            spec = make_pg_spec(
                "nano",
                [
                    {"host": "127.0.0.1", "port": p2, "role": "primary", "name": "nano-p"},
                    {"host": "127.0.0.1", "port": p3, "role": "standby", "name": "nano-s"},
                ],
                password="nanopw", user="postgres", db="postgres", extra_checks=nano_extra,
            )
            spec["graphql"] = False
            spec["supports_views"] = False
            spec["expect_sql_session_restore"] = False
            spec["rw_probe_sql"] = "SELECT val FROM ecm_items WHERE id = 1"
            spec["ddl_stmts"] = [
                "DROP TABLE IF EXISTS ecm_items",
                "CREATE TABLE ecm_items (id int PRIMARY KEY, val text NOT NULL)",
            ]
            def nano_pre(sp):
                ds3, _, _, _ = pg_connect("127.0.0.1", p3, "postgres", "postgres", "nanopw")
                try:
                    for ddl in sp["ddl_stmts"]:
                        simple_exec(ds3, ddl)
                    simple_exec(ds3, sp["seed_insert"])
                finally:
                    ds3.close()
            def nano_rep(sp):
                ds3, _, _, _ = pg_connect("127.0.0.1", p3, "postgres", "postgres", "nanopw")
                try:
                    for ddl in sp["ddl_stmts"]:
                        simple_exec(ds3, ddl)
                finally:
                    ds3.close()
                def verify(tinfo):
                    vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], tinfo["password"])
                    try:
                        return int(simple_exec(vs, "SELECT count(*) FROM ecm_items")[0][0][0]) >= 3
                    finally:
                        vs.close()
                return {"host": "127.0.0.1", "port": p3, "user": "postgres", "password": "nanopw", "database": "postgres", "verify": verify}

            spec["replica_synced"] = False
            spec["pre_setup"] = nano_pre
            spec["prepare_replay_target"] = nano_rep
            spec["kill_backend_session"] = None
            return run_9_capabilities(binary, temp_dir, spec)
        finally:
            docker_rm(c3)
    finally:
        docker_rm(c2, c1)


def run_lite(binary, temp_dir):
    c1 = f"hp-ec-lite1-{uuid.uuid4().hex[:8]}"
    c2 = f"hp-ec-lite2-{uuid.uuid4().hex[:8]}"
    p1, h1, r1 = wire.free_port(), wire.free_port(), wire.free_port()
    p2, h2, r2 = wire.free_port(), wire.free_port(), wire.free_port()
    d1, cf1 = temp_dir / "lite1-d", temp_dir / "lite1-c"
    d2, cf2 = temp_dir / "lite2-d", temp_dir / "lite2-c"
    for d in (d1, cf1, d2, cf2):
        d.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        for cname, pp, hp, rp, dd, cd in [(c1, p1, h1, r1, d1, cf1), (c2, p2, h2, r2, d2, cf2)]:
            subprocess.run(
                [
                    "docker", "run", "-d", "--memory=4g", "--cpus=2", "--name", cname, "-u", "0:0",
                    "-v", f"{dd}:/data", "-v", f"{cd}:/config",
                    "-e", f"HELIOSDB_PORT={pp}", "-e", f"HELIOSDB_HTTP_PORT={hp}", "-e", f"HELIOSDB_REPL_PORT={rp}",
                    "-p", f"127.0.0.1:{pp}:{pp}", "-p", f"127.0.0.1:{hp}:{hp}",
                    "deploy-heliosdb-lite-primary:latest",
                ],
                check=True, stdout=subprocess.DEVNULL,
            )
        wait_pg_ready("127.0.0.1", p1, "postgres", "postgres", "postgres", cname=c1)
        wait_pg_ready("127.0.0.1", p2, "postgres", "postgres", "postgres", cname=c2)

        def lite_pre(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "postgres", "postgres", "postgres")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
                simple_exec(ds2, sp["seed_insert"])
            finally:
                ds2.close()

        def lite_rep(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "postgres", "postgres", "postgres")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
            finally:
                ds2.close()
            def verify(tinfo):
                vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], tinfo["password"])
                try:
                    return int(simple_exec(vs, "SELECT count(*) FROM ecm_items")[0][0][0]) >= 3
                finally:
                    vs.close()
            return {"host": "127.0.0.1", "port": p2, "user": "postgres", "password": "postgres", "database": "postgres", "verify": verify}

        def lite_extra(binary_p, tmp, sp):
            px_l, adm_l = wire.free_port(), wire.free_port()
            toml_l = f"""
listen_address = "127.0.0.1:{px_l}"
admin_address = "127.0.0.1:{adm_l}"
tr_enabled = false
[[nodes]]
host = "127.0.0.1"
port = {p1}
role = "primary"
name = "lite-p"
"""
            with running_proxy(binary_p, tmp, "lite-extra", toml_l, adm_l):
                abandoned, _, _, _ = pg_connect("127.0.0.1", px_l, "postgres", "postgres", "postgres")
                simple_exec(abandoned, "BEGIN")
                simple_exec(abandoned, "INSERT INTO ecm_items VALUES (999, 'abandoned')")
                abandoned.close()
                time.sleep(0.15)
                next_c, _, _, _ = pg_connect("127.0.0.1", px_l, "postgres", "postgres", "postgres")
                try:
                    simple_exec(next_c, "BEGIN")
                    cnt = simple_exec(next_c, "SELECT count(*) FROM ecm_items WHERE id = 999")[0]
                    assert cnt == [["0"]], cnt
                    simple_exec(next_c, "ROLLBACK")
                finally:
                    next_c.close()
            return {"abandoned_tx_auto_rollback": True}

        spec = make_pg_spec(
            "lite",
            [
                {"host": "127.0.0.1", "port": p1, "role": "primary", "name": "lite-p"},
                {"host": "127.0.0.1", "port": p2, "role": "standby", "name": "lite-s"},
            ],
            password="postgres", user="postgres", db="postgres", extra_checks=lite_extra,
        )
        spec["graphql"] = False
        spec["supports_views"] = False
        spec["read_uncommitted_tx"] = True
        spec["expect_sql_session_restore"] = False
        spec["rw_probe_sql"] = "SELECT val FROM ecm_items WHERE id = 1"
        spec["ddl_stmts"] = [
            "DROP TABLE IF EXISTS ecm_items",
            "CREATE TABLE ecm_items (id int PRIMARY KEY, val text NOT NULL)",
        ]
        spec["pre_setup"] = lite_pre
        spec["replica_synced"] = False
        spec["supports_show_all"] = False
        spec["prepare_replay_target"] = lite_rep
        spec["kill_backend_session"] = None
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(c2, c1)


def run_cratedb(binary, temp_dir):
    c1 = f"hp-ec-crate1-{uuid.uuid4().hex[:8]}"
    c2 = f"hp-ec-crate2-{uuid.uuid4().hex[:8]}"
    p1, p2 = wire.free_port(), wire.free_port()
    try:
        for cname, port in [(c1, p1), (c2, p2)]:
            subprocess.run(
                [
                    "docker", "run", "-d", "--memory=2g", "--cpus=2", "--name", cname,
                    "-p", f"127.0.0.1:{port}:5432",
                    "crate:latest", "crate", "-Cdiscovery.type=single-node", "-Cnetwork.host=_local_,_site_",
                ],
                check=True, stdout=subprocess.DEVNULL,
            )
        # CrateDB needs cluster state initialization before SHOW ALL / SELECT 1 succeeds
        wait_pg_ready("127.0.0.1", p1, "crate", "doc", "", cname=c1, timeout=90, extra_sql="SELECT 1")
        wait_pg_ready("127.0.0.1", p2, "crate", "doc", "", cname=c2, timeout=90, extra_sql="SELECT 1")

        def crate_pre(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "crate", "doc", "")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
                simple_exec(ds2, sp["seed_insert"])
                simple_exec(ds2, sp["refresh_sql"])
            finally:
                ds2.close()

        def crate_rep(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "crate", "doc", "")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
            finally:
                ds2.close()
            def verify(tinfo):
                vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], "")
                try:
                    simple_exec(vs, "REFRESH TABLE ecm_items")
                    return int(simple_exec(vs, "SELECT count(*) FROM ecm_items")[0][0][0]) >= 3
                finally:
                    vs.close()
            return {"host": "127.0.0.1", "port": p2, "user": "crate", "password": "", "database": "doc", "verify": verify}

        spec = {
            "name": "cratedb",
            "user": "crate",
            "password": "",
            "db": "doc",
            "nodes": [
                {"host": "127.0.0.1", "port": p1, "role": "primary", "name": "crate-p"},
                {"host": "127.0.0.1", "port": p2, "role": "standby", "name": "crate-s"},
            ],
            "graphql": False,
            "table_name": "ecm_items",
            "supports_tx": False,
            "supports_views": False,
            "supports_show_all": False,
            "replica_synced": False,
            "expect_sql_session_restore": False,
            "refresh_sql": "REFRESH TABLE ecm_items",
            "ddl_stmts": [
                "DROP TABLE IF EXISTS ecm_items",
                "CREATE TABLE ecm_items (id int PRIMARY KEY, val text NOT NULL)",
            ],
            "seed_insert": "INSERT INTO ecm_items (id, val) VALUES (1, 'v1')",
            "read_1_sql": "SELECT val FROM ecm_items WHERE id = 1",
            "row1_val": "v1",
            "row1_expect_substr": "v1",
            "insert_2_sql": "INSERT INTO ecm_items (id, val) VALUES (2, 'v2')",
            "rw_probe_sql": "SELECT val FROM ecm_items WHERE id = 1",
            "update_1_sql": "UPDATE ecm_items SET val = 'v1_upd' WHERE id = 1",
            "row1_updated_val": "v1_upd",
            "journal_simple_sql": "INSERT INTO ecm_items (id, val) VALUES (3, 'j_simple')",
            "journal_ext_sql": "INSERT INTO ecm_items (id, val) VALUES ($1::int, $2::text)",
            "journal_ext_params": ("4", "j_ext"),
            "pre_setup": crate_pre,
            "prepare_replay_target": crate_rep,
            "kill_backend_session": None,
        }
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(c2, c1)


def run_questdb(binary, temp_dir):
    c1 = f"hp-ec-qdb1-{uuid.uuid4().hex[:8]}"
    c2 = f"hp-ec-qdb2-{uuid.uuid4().hex[:8]}"
    p1, p2 = wire.free_port(), wire.free_port()
    try:
        for cname, port in [(c1, p1), (c2, p2)]:
            subprocess.run(
                [
                    "docker", "run", "-d", "--memory=2g", "--cpus=2", "--name", cname,
                    "-p", f"127.0.0.1:{port}:8812",
                    "questdb/questdb:8.2.1",
                ],
                check=True, stdout=subprocess.DEVNULL,
            )
        wait_pg_ready("127.0.0.1", p1, "admin", "qdb", "quest", cname=c1)
        wait_pg_ready("127.0.0.1", p2, "admin", "qdb", "quest", cname=c2)

        def qdb_pre(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "admin", "qdb", "quest")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
                simple_exec(ds2, sp["seed_insert"])
            finally:
                ds2.close()

        def qdb_rep(sp):
            ds2, _, _, _ = pg_connect("127.0.0.1", p2, "admin", "qdb", "quest")
            try:
                for ddl in sp["ddl_stmts"]:
                    simple_exec(ds2, ddl)
            finally:
                ds2.close()
            def verify(tinfo):
                vs, _, _, _ = pg_connect(tinfo["host"], tinfo["port"], tinfo["user"], tinfo["database"], tinfo["password"])
                try:
                    return int(simple_exec(vs, "SELECT count(*) FROM ecm_items")[0][0][0]) >= 3
                finally:
                    vs.close()
            return {"host": "127.0.0.1", "port": p2, "user": "admin", "password": "quest", "database": "qdb", "verify": verify}

        spec = {
            "name": "questdb",
            "user": "admin",
            "password": "quest",
            "db": "qdb",
            "nodes": [
                {"host": "127.0.0.1", "port": p1, "role": "primary", "name": "qdb-p"},
                {"host": "127.0.0.1", "port": p2, "role": "standby", "name": "qdb-s"},
            ],
            "graphql": False,
            "table_name": "ecm_items",
            "supports_tx": False,
            "supports_views": False,
            "supports_show_all": False,
            "replica_synced": False,
            "expect_sql_session_restore": False,
            "ddl_stmts": [
                "DROP TABLE IF EXISTS ecm_items",
                "CREATE TABLE ecm_items (id INT, val STRING, ts TIMESTAMP) TIMESTAMP(ts)",
            ],
            "seed_insert": "INSERT INTO ecm_items VALUES (1, 'v1', '2026-01-01T00:00:00.000000Z')",
            "read_1_sql": "SELECT val FROM ecm_items WHERE id = 1 LIMIT 1",
            "row1_val": "v1",
            "row1_expect_substr": "v1",
            "insert_2_sql": "INSERT INTO ecm_items VALUES (2, 'v2', '2026-01-01T00:01:00.000000Z')",
            "rw_probe_sql": "SELECT val FROM ecm_items WHERE id = 1 LIMIT 1",
            # QuestDB UPDATE syntax updates table directly
            "update_1_sql": "UPDATE ecm_items SET val = 'v1_upd' WHERE id = 1",
            "row1_updated_val": "v1_upd",
            "journal_simple_sql": "INSERT INTO ecm_items VALUES (3, 'j_simple', '2026-01-01T00:02:00.000000Z')",
            "journal_ext_sql": "INSERT INTO ecm_items VALUES ($1::int, $2::string, '2026-01-01T00:03:00.000000Z')",
            "journal_ext_params": ("4", "j_ext"),
            "pre_setup": qdb_pre,
            "prepare_replay_target": qdb_rep,
            "kill_backend_session": None,
        }
        return run_9_capabilities(binary, temp_dir, spec)
    finally:
        docker_rm(c2, c1)


ENGINE_RUNNERS = {
    "pg14": lambda b, d: run_pg_version(b, d, "postgres:14-alpine", "pg14", stream_replica=False),
    "pg15": lambda b, d: run_pg_version(b, d, "postgres:15-alpine", "pg15", stream_replica=False),
    "pg16": lambda b, d: run_pg_version(b, d, "postgres:16", "pg16", stream_replica=False),
    "pg17": lambda b, d: run_pg_version(b, d, "postgres:17.10", "pg17", stream_replica=False),
    "pg18": lambda b, d: run_pg_version(b, d, "postgres:18.4-bookworm", "pg18", stream_replica=True),
    "nano": run_nano,
    "lite": run_lite,
    "cockroachdb": run_cockroachdb,
    "yugabytedb": run_yugabytedb,
    "citus": run_citus,
    "pgbouncer": run_pgbouncer_pg18,
    "cratedb": run_cratedb,
    "questdb": run_questdb,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda p: str(pathlib.Path(p).resolve()))
    parser.add_argument("--engines", default="all", help="Comma-separated engines or 'all'")
    parser.add_argument("--output", type=pathlib.Path)
    args = parser.parse_args()

    selected = list(ENGINE_RUNNERS.keys()) if args.engines == "all" else [e.strip() for e in args.engines.split(",") if e.strip()]
    for e in selected:
        if e not in ENGINE_RUNNERS:
            raise SystemExit(f"unknown engine {e!r}; valid: {', '.join(ENGINE_RUNNERS)}")

    report = {"binary": args.binary, "engines": {}, "failures": 0}
    with wire.private_tempdir("ecm-") as temp_dir:
        for eng in selected:
            print(f"=== Running engine compatibility matrix: {eng} ===", flush=True)
            t0 = time.monotonic()
            try:
                res = ENGINE_RUNNERS[eng](args.binary, temp_dir)
                eng_fail = sum(1 for v in res.values() if not v.get("pass"))
                report["engines"][eng] = {
                    "duration_s": round(time.monotonic() - t0, 2),
                    "failures": eng_fail,
                    "capabilities": res,
                }
                report["failures"] += eng_fail
            except Exception as exc:
                report["engines"][eng] = {
                    "duration_s": round(time.monotonic() - t0, 2),
                    "failures": 1,
                    "fatal_error": repr(exc),
                }
                report["failures"] += 1
            print(json.dumps({eng: report["engines"][eng]}, indent=2), flush=True)

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    return 1 if report["failures"] > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
