#!/usr/bin/env python3
"""Live drill of the result caches' dependency resolution (PX-F05) on an owned,
disposable PostgreSQL 18.4 backend.

Run with the fleet build lock and a 24GiB/no-swap scope; it needs Docker and
explicit owner approval like every Docker harness here. No existing database
is used: the script starts its own labelled `postgres:18.4-bookworm` container
(host network, tmpfs data, `wal_level=logical`) and removes it.

Usage:
  cache_dependency_resolution.py PROXY_BINARY [--output NEW_DIRECTORY]
      [--resolution catalog|off]
"""
import argparse
import contextlib
import hashlib
import importlib.util
import json
import pathlib
import secrets
import shutil
import socket
import struct
import subprocess
import sys
import time
import urllib.request

sys.dont_write_bytecode = True
_spec = importlib.util.spec_from_file_location(
    "boundary",
    pathlib.Path(__file__).resolve().parents[2] / "scripts/regress/tr-boundary-test.py",
)
wire = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(wire)

LABEL = "proxy-cache-deps-owned"
IMAGE = "postgres:18.4-bookworm"
READ_DEADLINE = 10
TTL_SECS = 2
FEEDBACK_MS = 200


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def frame(tag, payload=b""):
    return tag + struct.pack("!I", len(payload) + 4) + payload


def exact(s, n):
    out = b""
    while len(out) < n:
        chunk = s.recv(n - len(out))
        if not chunk:
            raise EOFError("connection closed")
        out += chunk
    return out


def receive(s):
    tag = exact(s, 1)
    n = struct.unpack("!I", exact(s, 4))[0]
    if not 4 <= n <= 1 << 24:
        raise ValueError("invalid frame length")
    return tag, exact(s, n - 4)


def drain(s):
    out = []
    for _ in range(10_000):
        m = receive(s)
        out.append(m)
        if m[0] == b"Z":
            return out
    raise RuntimeError("frame limit")


def connect(port, user="audit", database="audit"):
    s = socket.create_connection(("127.0.0.1", port), timeout=READ_DEADLINE)
    try:
        params = f"user\0{user}\0database\0{database}\0application_name\0cache_deps_drill\0\0".encode()
        data = struct.pack("!I", 196608) + params
        s.sendall(struct.pack("!I", len(data) + 4) + data)
        for tag, body in drain(s):
            if tag == b"E":
                raise RuntimeError(repr(body))
            if tag == b"R" and body != b"\0\0\0\0":
                raise RuntimeError("the owned fixture must use trust")
        return s
    except BaseException:
        s.close()
        raise


def rows(response):
    out = []
    for tag, body in response:
        if tag != b"D":
            continue
        n = struct.unpack("!H", body[:2])[0]
        at, values = 2, []
        for _ in range(n):
            length = struct.unpack("!i", body[at:at + 4])[0]
            at += 4
            if length < 0:
                values.append(None)
            else:
                values.append(body[at:at + length].decode())
                at += length
        out.append(values)
    return out


def check_errors(sql, response):
    errors = [body for tag, body in response if tag == b"E"]
    if errors:
        raise RuntimeError((sql, errors))
    if response[-1][0] != b"Z":
        raise RuntimeError((sql, "no ReadyForQuery"))


def query(s, sql):
    s.sendall(frame(b"Q", sql.encode() + b"\0"))
    response = drain(s)
    check_errors(sql, response)
    return rows(response)


def extended(s, sql, params):
    parse = b"\0" + sql.encode() + b"\0" + struct.pack("!H", 0)
    bind = b"\0\0" + struct.pack("!H", 0) + struct.pack("!H", len(params))
    for value in params:
        encoded = str(value).encode()
        bind += struct.pack("!i", len(encoded)) + encoded
    bind += struct.pack("!H", 0)
    s.sendall(
        frame(b"P", parse)
        + frame(b"B", bind)
        + frame(b"E", b"\0" + struct.pack("!I", 0))
        + frame(b"S")
    )
    response = drain(s)
    check_errors(sql, response)
    return rows(response)


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def metrics(admin_port):
    with urllib.request.urlopen(f"http://127.0.0.1:{admin_port}/metrics", timeout=5) as r:
        body = json.loads(r.read())
    cache = body.get("query_cache") or {}
    return {
        "cache_dependencies": body.get("cache_dependencies"),
        "puts": cache.get("puts"),
        "hits": cache.get("hits"),
        "misses": cache.get("misses"),
        "stale_rejected": cache.get("stale_rejected"),
        "fills_raced": cache.get("fills_raced"),
        "single_flight": cache.get("single_flight"),
        "logical_source": cache.get("logical_source"),
    }


def until(what, fn, deadline=READ_DEADLINE):
    end = time.monotonic() + deadline
    while True:
        got = fn()
        if got:
            return got
        if time.monotonic() > end:
            raise AssertionError(what)
        time.sleep(0.05)


class Drill:
    def __init__(self, pg_port, proxy_port, logical):
        self.pg = pg_port
        self.px = proxy_port
        self.logical = logical

    def warm(self, reader, read, run=query, params=()):
        last = None
        for _ in range(3):
            last = run(reader, read, *params) if params else run(reader, read)
        return last

    def admitted(self, reader, read, direct_write, run=query, params=()):
        before = self.warm(reader, read, run, params)
        with connect(self.pg) as direct:
            query(direct, direct_write)
        after = run(reader, read, *params) if params else run(reader, read)
        assert after == before, {"error": "the read is not cached", "before": before, "after": after}
        return before

    def retired(self, reader, read, write, run=query, params=(), reader_user="audit"):
        with connect(self.px) as writer:
            query(writer, write)
        got = run(reader, read, *params) if params else run(reader, read)
        with connect(self.pg, user=reader_user) as direct:
            actual = extended(direct, read, *params) if params else query(direct, read)
        assert got == actual, {"error": "stale read after a write through the proxy", "proxy": got, "backend": actual}
        return {"proxy": got, "backend": actual}

    def schema(self, statements):
        with connect(self.pg) as direct:
            for sql in statements:
                query(direct, sql)

    def table(self):
        return "t_" + secrets.token_hex(4)

    def view(self):
        base, view = self.table(), self.table()
        self.schema([
            f"CREATE TABLE {base} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {base} VALUES (1, 0)",
            f"CREATE VIEW {view} AS SELECT id, v FROM {base}",
        ])
        read = f"SELECT v FROM {view} WHERE id = 1"
        with connect(self.px) as reader:
            self.admitted(reader, read, f"UPDATE {base} SET v = 9 WHERE id = 1")
            return self.retired(reader, read, f"UPDATE {base} SET v = 1 WHERE id = 1")

    def view_chain(self):
        base, inner, outer = self.table(), self.table(), self.table()
        self.schema([
            f"CREATE TABLE {base} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {base} VALUES (1, 0)",
            f"CREATE VIEW {inner} AS SELECT id, v FROM {base}",
            f"CREATE VIEW {outer} AS SELECT id, v FROM {inner}",
        ])
        read = f"SELECT v FROM {outer} WHERE id = 1"
        with connect(self.px) as reader:
            self.admitted(reader, read, f"UPDATE {base} SET v = 9 WHERE id = 1")
            return self.retired(reader, read, f"UPDATE {base} SET v = 1 WHERE id = 1")

    def materialized_view(self):
        base, mv = self.table(), self.table()
        self.schema([
            f"CREATE TABLE {base} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {base} VALUES (1, 0)",
            f"CREATE MATERIALIZED VIEW {mv} AS SELECT id, v FROM {base}",
        ])
        read = f"SELECT v FROM {mv} WHERE id = 1"
        with connect(self.px) as reader:
            self.warm(reader, read)
            unchanged = self.retired(reader, read, f"UPDATE {base} SET v = 5 WHERE id = 1")
            assert unchanged["proxy"] == [["0"]], unchanged
            refreshed = self.retired(reader, read, f"REFRESH MATERIALIZED VIEW {mv}")
            assert refreshed["proxy"] == [["5"]], refreshed
            return {"before_refresh": unchanged, "after_refresh": refreshed}

    def rls(self):
        docs, acl, role = self.table(), self.table(), "r_" + secrets.token_hex(4)
        self.schema([
            f"CREATE ROLE {role} LOGIN",
            f"CREATE TABLE {docs} (id int PRIMARY KEY, body text)",
            f"CREATE TABLE {acl} (doc_id int PRIMARY KEY, allowed bool)",
            f"INSERT INTO {docs} VALUES (1, 'one'), (2, 'two')",
            f"INSERT INTO {acl} VALUES (1, true), (2, false)",
            f"ALTER TABLE {docs} ENABLE ROW LEVEL SECURITY",
            f"CREATE POLICY p ON {docs} FOR SELECT USING "
            f"(EXISTS (SELECT 1 FROM {acl} a WHERE a.doc_id = {docs}.id AND a.allowed))",
            f"GRANT SELECT ON {docs}, {acl} TO {role}",
        ])
        read = f"SELECT id, body FROM {docs} ORDER BY id"
        with connect(self.px, user=role) as reader:
            self.admitted(reader, read, f"UPDATE {acl} SET allowed = true WHERE doc_id = 2")
            got = self.retired(
                reader, read, f"UPDATE {acl} SET allowed = false WHERE doc_id = 1", reader_user=role
            )
            assert got["proxy"] == [["2", "two"]], got
            return got

    def opaque(self):
        base, fn_view, clock_view = self.table(), self.table(), self.table()
        fn = "f_" + secrets.token_hex(4)
        srf = "srf_" + secrets.token_hex(4)
        self.schema([
            f"CREATE TABLE {base} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {base} VALUES (1, 0)",
            f"CREATE FUNCTION {fn}(x int) RETURNS int LANGUAGE sql STABLE AS 'SELECT x + 1'",
            f"CREATE FUNCTION {srf}() RETURNS TABLE(v int) LANGUAGE sql STABLE AS 'SELECT v FROM {base}'",
            f"CREATE VIEW {fn_view} AS SELECT id, {fn}(v) AS w FROM {base}",
            f"CREATE VIEW {clock_view} AS SELECT id, v, now() AS at FROM {base}",
        ])
        out = {}
        for label, read in [
            (fn_view, f"SELECT w FROM {fn_view} WHERE id = 1"),
            (clock_view, f"SELECT v FROM {clock_view} WHERE id = 1"),
            ("srf", f"SELECT v FROM {srf}()"),
            ("outer_fn", f"SELECT {fn}(v) FROM {base} WHERE id = 1"),
        ]:
            with connect(self.px) as reader:
                self.warm(reader, read)
                with connect(self.pg) as direct:
                    query(direct, f"UPDATE {base} SET v = v + 10 WHERE id = 1")
                    actual = query(direct, read)
                got = query(reader, read)
                assert got == actual, {"error": f"opaque {label} was cached", "proxy": got, "backend": actual}
                out[label] = got
        hinted = f"SELECT w FROM {fn_view} WHERE id = 1 /*helios:cache_tables={base}*/"
        with connect(self.px) as reader:
            self.admitted(reader, hinted, f"UPDATE {base} SET v = 100 WHERE id = 1")
            out["hinted"] = self.retired(reader, hinted, f"UPDATE {base} SET v = 7 WHERE id = 1")
        return out

    def partitions(self):
        parent = self.table()
        p1, p2 = parent + "_p1", parent + "_p2"
        self.schema([
            f"CREATE TABLE {parent} (id int, k int, v int, PRIMARY KEY (k, id)) PARTITION BY RANGE (k)",
            f"CREATE TABLE {p1} PARTITION OF {parent} FOR VALUES FROM (0) TO (100)",
            f"CREATE TABLE {p2} PARTITION OF {parent} FOR VALUES FROM (100) TO (200)",
            f"INSERT INTO {parent} VALUES (1, 5, 0), (2, 150, 0)",
        ])
        out = {}
        read = f"SELECT v FROM {parent} WHERE id = 1"
        with connect(self.px) as reader:
            self.admitted(reader, read, f"UPDATE {p1} SET v = 9 WHERE id = 1")
            out["parent_read_partition_write"] = self.retired(reader, read, f"UPDATE {p1} SET v = 1 WHERE id = 1")
        read = f"SELECT v FROM {p2} WHERE id = 2"
        with connect(self.px) as reader:
            self.admitted(reader, read, f"UPDATE {p2} SET v = 9 WHERE id = 2")
            out["partition_read_parent_write"] = self.retired(reader, read, f"UPDATE {parent} SET v = 2 WHERE id = 2")
        return out

    def replaced_view(self):
        a, b, view = self.table(), self.table(), self.table()
        self.schema([
            f"CREATE TABLE {a} (id int PRIMARY KEY, v int)",
            f"CREATE TABLE {b} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {a} VALUES (1, 0)",
            f"INSERT INTO {b} VALUES (1, 100)",
            f"CREATE VIEW {view} AS SELECT id, v FROM {a}",
        ])
        read = f"SELECT v FROM {view} WHERE id = 1"
        with connect(self.px) as reader:
            self.admitted(reader, read, f"UPDATE {a} SET v = 9 WHERE id = 1")
            replaced = self.retired(reader, read, f"CREATE OR REPLACE VIEW {view} AS SELECT id, v FROM {b}")
            assert replaced["proxy"] == [["100"]], replaced
            self.admitted(reader, read, f"UPDATE {b} SET v = 101 WHERE id = 1")
            return {"replaced": replaced, "new_base": self.retired(reader, read, f"UPDATE {b} SET v = 102 WHERE id = 1")}

    def replaced_outside(self):
        a, c, view = self.table(), self.table(), self.table()
        self.schema([
            f"CREATE TABLE {a} (id int PRIMARY KEY, v int)",
            f"CREATE TABLE {c} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {a} VALUES (1, 0)",
            f"INSERT INTO {c} VALUES (1, 200)",
            f"CREATE VIEW {view} AS SELECT id, v FROM {a}",
        ])
        read = f"SELECT v FROM {view} WHERE id = 1"
        with connect(self.px) as reader:
            self.warm(reader, read)
            self.schema([f"CREATE OR REPLACE VIEW {view} AS SELECT id, v FROM {c}"])
            time.sleep(TTL_SECS + 1)
            first = self.retired(reader, read, f"UPDATE {a} SET v = 1 WHERE id = 1")
            assert first["proxy"] == [["200"]], first
            self.warm(reader, read)
            return {"after_ttl": first, "new_base": self.retired(reader, read, f"UPDATE {c} SET v = 201 WHERE id = 1")}

    def search_path(self):
        s1, s2 = "s1_" + secrets.token_hex(3), "s2_" + secrets.token_hex(3)
        r1, r2 = "r1_" + secrets.token_hex(3), "r2_" + secrets.token_hex(3)
        self.schema([
            f"CREATE SCHEMA {s1}",
            f"CREATE SCHEMA {s2}",
            f"CREATE TABLE {s1}.items (id int PRIMARY KEY, v int)",
            f"CREATE TABLE {s2}.base (id int PRIMARY KEY, v int)",
            f"CREATE VIEW {s2}.items AS SELECT id, v FROM {s2}.base",
            f"INSERT INTO {s1}.items VALUES (1, 1)",
            f"INSERT INTO {s2}.base VALUES (1, 2)",
            f"CREATE ROLE {r1} LOGIN",
            f"CREATE ROLE {r2} LOGIN",
            f"ALTER ROLE {r1} SET search_path = {s1}",
            f"ALTER ROLE {r2} SET search_path = {s2}",
            f"GRANT USAGE ON SCHEMA {s1} TO {r1}",
            f"GRANT USAGE ON SCHEMA {s2} TO {r2}",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {s1} TO {r1}",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {s2} TO {r2}",
        ])
        read = "SELECT v FROM items WHERE id = 1"
        with connect(self.px, user=r1) as one, connect(self.px, user=r2) as two:
            assert self.warm(one, read) == [["1"]]
            assert self.warm(two, read) == [["2"]]
            got = self.retired(two, read, f"UPDATE {s2}.base SET v = 3 WHERE id = 1", reader_user=r2)
            assert got["proxy"] == [["3"]], got
            assert query(one, read) == [["1"]]
            return got

    def extended_protocol(self):
        base, view = self.table(), self.table()
        self.schema([
            f"CREATE TABLE {base} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {base} VALUES (1, 0)",
            f"CREATE VIEW {view} AS SELECT id, v FROM {base}",
        ])
        read = f"SELECT v FROM {view} WHERE id = $1"
        with connect(self.px) as reader:
            self.admitted(reader, read, f"UPDATE {base} SET v = 9 WHERE id = 1", run=extended, params=([1],))
            return self.retired(reader, read, f"UPDATE {base} SET v = 1 WHERE id = 1", run=extended, params=([1],))

    def logical_source(self):
        base, view = self.table(), self.table()
        self.schema([
            f"CREATE TABLE {base} (id int PRIMARY KEY, v int)",
            f"INSERT INTO {base} VALUES (1, 0)",
            f"CREATE VIEW {view} AS SELECT id, v FROM {base}",
        ])
        read = f"SELECT v FROM {view} WHERE id = 1"
        with connect(self.px) as reader:
            self.warm(reader, read)
            with connect(self.pg) as direct:
                query(direct, f"UPDATE {base} SET v = 9 WHERE id = 1")
            got = until(
                "the decoded base-table write retires the view read",
                lambda: query(reader, read) == [["9"]] and [["9"]],
            )
            return {"proxy": got}


def start_container(pg_port, name):
    return subprocess.check_output([
        "docker", "run", "-d", "--rm", "--pull=never", "--name", name, "--label", f"{LABEL}={name}",
        "--network", "host", "--memory", "1g", "--memory-swap", "1g", "--cpus", "2", "--pids-limit", "256",
        "--tmpfs", "/var/lib/postgresql:rw,size=512m",
        "-e", "POSTGRES_USER=audit", "-e", "POSTGRES_DB=audit", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
        IMAGE, "postgres", "-c", "listen_addresses=127.0.0.1", "-c", f"port={pg_port}",
        "-c", f"cluster_name={name}", "-c", "wal_level=logical", "-c", "max_replication_slots=4",
        "-c", "max_wal_senders=4", "-c", "shared_buffers=64MB",
    ], text=True, timeout=60).strip()


def stop_container(owned, name):
    record = {"id": owned, "removed": False, "errors": []}
    try:
        inspected = subprocess.run(["docker", "inspect", owned or name], capture_output=True, text=True, timeout=10)
        if inspected.returncode:
            record["removed"] = "no such" in inspected.stderr.lower()
            if not record["removed"]:
                record["errors"].append(("docker inspect", inspected.stderr))
            return record
        info = json.loads(inspected.stdout)[0]
        if info["Config"]["Labels"].get(LABEL) != name:
            record["errors"].append("container ownership label mismatch")
            return record
        owned = record["id"] = info["Id"]
        subprocess.run(["docker", "stop", "--time", "5", owned], capture_output=True, text=True, timeout=30)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            gone = subprocess.run(["docker", "inspect", owned], capture_output=True, text=True, timeout=5)
            if gone.returncode and "no such" in gone.stderr.lower():
                record["removed"] = True
                break
            time.sleep(0.1)
        if not record["removed"]:
            subprocess.run(["docker", "rm", "--force", owned], capture_output=True, text=True, timeout=15)
            gone = subprocess.run(["docker", "inspect", owned], capture_output=True, text=True, timeout=5)
            record["removed"] = bool(gone.returncode) and "no such" in gone.stderr.lower()
    except Exception as e:
        record["errors"].append(repr(e))
    return record


def stop_proxy(proxy):
    record = {"pid": proxy.pid, "reaped": False, "errors": []}
    try:
        if proxy.poll() is None:
            proxy.terminate()
        proxy.wait(timeout=10)
    except Exception as e:
        record["errors"].append(repr(e))
        with contextlib.suppress(Exception):
            proxy.kill()
            proxy.wait(timeout=5)
    record["reaped"] = proxy.poll() is not None
    return record


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("binary", type=pathlib.Path)
    ap.add_argument("--output", type=pathlib.Path)
    ap.add_argument("--resolution", choices=["catalog", "off"], default="catalog")
    args = ap.parse_args()
    binary = args.binary.resolve()
    explicit_out = args.output.resolve() if args.output else None
    if explicit_out is not None:
        explicit_out.mkdir(parents=True, exist_ok=False, mode=0o700)

    pg_port = free_port()
    name = "pg-cache-deps-" + secrets.token_hex(8)
    owned, proxies, reports, cleanup, proxy_cleanup, runs = None, [], [], [], [], []
    initial_digest = sha256(binary)

    with wire.private_tempdir() as scratch_str:
        scratch = pathlib.Path(scratch_str)
        try:
            owned = start_container(pg_port, name)
            deadline = time.monotonic() + 60
            while True:
                try:
                    with connect(pg_port) as s:
                        version = query(s, "SHOW server_version")[0][0]
                        if query(s, "SHOW cluster_name") != [[name]]:
                            raise RuntimeError("the endpoint is not the owned backend")
                    break
                except (OSError, EOFError, RuntimeError):
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.25)
            assert version.startswith("18.4"), version
            time.sleep(2)
            with connect(pg_port) as s:
                query(s, "CREATE PUBLICATION heliosdb_proxy_cache FOR ALL TABLES")
            for source in ["proxy", "logical"]:
                px, admin = free_port(), free_port()
                cfg = scratch / f"cfg-{source}.toml"
                jdir = scratch / f"journal-{source}"
                jdir.mkdir(mode=0o700)
                logical = (
                    f'invalidation_source="logical"\nlogical_dsn="host=127.0.0.1 port={pg_port} user=audit dbname=audit"\n'
                    f"logical_feedback_ms={FEEDBACK_MS}\n"
                    if source == "logical" else ""
                )
                cfg.write_text(
                    f'listen_address="127.0.0.1:{px}"\nadmin_address="127.0.0.1:{admin}"\n'
                    f"[journal]\ndir=\"{jdir}\"\n"
                    f"[cache]\nenabled=true\nextended_protocol=\"on\"\nttl_secs=3600\n"
                    f"trust_backend_read_effects=true\n"
                    f'dependency_resolution="{args.resolution}"\n'
                    f"dependency_resolution_ttl_secs={TTL_SECS}\n{logical}"
                    f'[[nodes]]\nhost="127.0.0.1"\nport={pg_port}\nrole="primary"\n'
                )
                log_path = scratch / f"run-{source}.log"
                log = log_path.open("w")
                assert sha256(binary) == initial_digest, "the binary changed before launch"
                proxy = subprocess.Popen(
                    [str(binary), "--config", str(cfg), "--log-level", "heliosdb_proxy=warn,helios::cache=debug"],
                    stdout=log, stderr=subprocess.STDOUT,
                )
                proxies.append(proxy)
                deadline = time.monotonic() + 20
                while True:
                    try:
                        with connect(px) as s:
                            query(s, "SELECT 1")
                        break
                    except (OSError, EOFError, RuntimeError):
                        if proxy.poll() is not None or time.monotonic() > deadline:
                            raise
                        time.sleep(0.1)
                executed = sha256(f"/proc/{proxy.pid}/exe")
                assert executed == initial_digest, "the executed binary is not the input"
                runs.append({"source": source, "pid": proxy.pid, "executed_sha256": executed})
                drill = Drill(pg_port, px, source == "logical")
                cases = (
                    ["view", "view_chain", "materialized_view", "rls", "opaque", "partitions",
                     "replaced_view", "replaced_outside", "search_path", "extended_protocol"]
                    if source == "proxy" else ["logical_source"]
                )
                for case in cases:
                    try:
                        detail = getattr(drill, case)()
                        reports.append({"source": source, "case": case, "pass": True, "detail": detail})
                    except AssertionError as e:
                        reports.append({"source": source, "case": case, "pass": False, "stale": True, "error": repr(e)})
                    except Exception as e:
                        reports.append({"source": source, "case": case, "pass": False, "stale": False, "error": repr(e)})
                    print(json.dumps(reports[-1]), flush=True)
                try:
                    runs[-1]["metrics"] = metrics(admin)
                except Exception as e:
                    runs[-1]["metrics_error"] = repr(e)
                proxy_cleanup.append(stop_proxy(proxy))
                log.close()
                if explicit_out is not None:
                    shutil.copy2(cfg, explicit_out / f"proxy-{source}.toml")
                    shutil.copy2(log_path, explicit_out / f"proxy-{source}.log")
        except Exception as e:
            reports.append({"case": "infrastructure", "pass": False, "stale": False, "error": repr(e)})
        finally:
            for proxy in proxies:
                if proxy.poll() is None:
                    proxy_cleanup.append(stop_proxy(proxy))
            cleanup.append(stop_container(owned, name))
            final_digest = None
            with contextlib.suppress(Exception):
                final_digest = sha256(binary)
            cases = [r for r in reports if r.get("case") != "infrastructure"]
            setup_ok = all(r.get("case") != "infrastructure" for r in reports) and len(cases) == 11
            cleanup_ok = all(c["removed"] and not c["errors"] for c in cleanup) and all(
                c["reaped"] and not c["errors"] for c in proxy_cleanup)
            identity_ok = final_digest == initial_digest and len(runs) == 2
            if args.resolution == "catalog":
                verdict = setup_ok and all(r["pass"] for r in cases)
            else:
                stale = {r["case"] for r in cases if not r["pass"] and r.get("stale")}
                verdict = setup_ok and {"view", "view_chain", "rls", "partitions"} <= stale and not any(
                    not r["pass"] and not r.get("stale") for r in cases)
            result = {
                "resolution": args.resolution,
                "binary": str(binary),
                "binary_sha256": initial_digest,
                "final_binary_sha256": final_digest,
                "script_sha256": sha256(__file__),
                "runs": runs,
                "reports": reports,
                "cleanup": cleanup,
                "proxy_cleanup": proxy_cleanup,
                "pass": verdict and cleanup_ok and identity_ok,
            }
            if explicit_out is not None:
                (explicit_out / "result.json").write_text(json.dumps(result, indent=2) + "\n")

    if args.resolution == "off":
        return 1 if result["pass"] else 2
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
