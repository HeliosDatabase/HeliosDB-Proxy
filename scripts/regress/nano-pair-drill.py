#!/usr/bin/env python3
"""HeliosProxy in front of a HeliosDB-Nano physical primary + standby pair.

Usage: python3 scripts/regress/nano-pair-drill.py --nano-binary PATH --fixture PATH
          --proxy-binary PATH [--dir DIR] [--load-rate N] [--output evidence.json]
          [--fixture-arg=ARG ...] [--promote-mode fixture|online|online-nowait]

`--fixture` is Nano's scripts/regress/nano-physical-pair.sh (branch feat/physical-standby);
every `--fixture-arg=ARG` (written with `=`, since ARG itself starts with dashes: for example
`--fixture-arg=--tls`, Nano P2.2) is passed to each of its invocations.
The pair listens on 127.0.0.1:27721/27722 (replication 27741, HTTP 27751/27752); the
proxy uses scripts/regress/proxy-nano-pair.toml (27730, admin 27731) with
write_timeout_secs lowered to 5 so the fail-closed cases settle quickly. Needs only
python3 (standard library). Every Nano process is started and stopped by the fixture;
the proxy is terminated at the end.

Cases:
  startup        the config loads with no ignored key; /topology names the primary;
                 both nodes healthy; the standby's lag is measured (sequence units)
  write_read     a write lands and is read back through the proxy
  offload        reads outside the read-your-writes window are served by the standby
                 (reads_offloaded grows)
  chaos_standby  force_unhealthy on the standby empties the read set, reads keep
                 working from the primary; restore brings it back
  chaos_primary  force_unhealthy on the primary drops the leader, a write fails closed
                 (08006) inside write_timeout; restore resumes
  kill_standby   SIGKILL the standby: it leaves the read set; --restart brings it back
                 ready, with lag measured again
  load           N inserts/s on the primary: the standby stays healthy and under the
                 lag ceiling (nodes sampled every 0.5 s)
  kill_primary   SIGKILL the primary: the leader is dropped, writes fail closed; the
                 restarted primary is the leader again and the standby survived
  promote        (a fixture with `--promote standby`, Nano P5.1) a transaction is left open
                 on the primary, the standby is promoted with the fence: the proxy's leader
                 moves to the standby's address (higher timeline, the fenced node failing
                 heliosdb_require_ready()), writes land there, the fenced node leaves the
                 read set and refuses a direct write (25006), and the open transaction's
                 next statement fails while its uncommitted row never appears. Last case:
                 the pair stays promoted. Without the fixture action it is SKIPPED (listed
                 under `skipped`, never counted as a pass).
  promote_online (--promote-mode online, Nano P5.2) the same, but the standby is promoted
                 while it runs: `SELECT pg_promote(true, 60)` on its own PG port answers `t`
                 once it serves as the primary. Before it, `pg_promote` on the primary is
                 refused (55000); a session held on the standby gets FATAL 57P01; a fresh
                 connection to the promoted node answers pg_is_in_recovery() = f, and its
                 timeline is above the fenced node's. Then every check of `promote`.
  promote_online_nowait (--promote-mode online-nowait) the same with
                 `pg_promote(false, 60)`, which answers `t` at once while the promotion runs
                 in the background; `pg_promote(false, 0)` before it is refused (22023, no
                 promotion starts) and a second call right after it answers 55000.
Exit 1 if any case fails its expectation.
"""
import argparse
import hashlib
import json
import os
import pathlib
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


def _private_base_dir() -> pathlib.Path:
    os.umask(0o077)
    for var, suffix in (("HDB_TEST_TMPDIR", None), ("XDG_RUNTIME_DIR", "t")):
        raw = os.environ.get(var, "").strip()
        if raw and raw not in ("/tmp", "/dev/shm") and not raw.startswith(("/tmp/", "/dev/shm/")):
            base = pathlib.Path(raw) / suffix if suffix else pathlib.Path(raw)
            break
    else:
        base = pathlib.Path.home() / ".cache" / "wt-tmp"
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(base, 0o700)
    return base

HERE = pathlib.Path(__file__).resolve().parent
PRIMARY = "127.0.0.1:27721"
STANDBY = "127.0.0.1:27722"
PROXY_PORT = 27730
ADMIN = 27731
PRIMARY_PORT = int(PRIMARY.rsplit(":", 1)[1])
STANDBY_PORT = int(STANDBY.rsplit(":", 1)[1])


# ---------------------------------------------------------------- PG-wire client
def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("backend closed")
        buf += chunk
    return buf


def recv_message(sock):
    tag = recv_exact(sock, 1)
    length = struct.unpack("!I", recv_exact(sock, 4))[0]
    return tag, recv_exact(sock, length - 4)


class Client:
    """One simple-query session through the proxy (trust auth)."""

    def __init__(self, port, user="postgres", database="postgres"):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=20)
        params = struct.pack("!I", 196608) + f"user\0{user}\0database\0{database}\0\0".encode()
        self.sock.sendall(struct.pack("!I", len(params) + 4) + params)
        while True:
            tag, body = recv_message(self.sock)
            if tag == b"E":
                raise RuntimeError(f"startup refused: {body!r}")
            if tag == b"Z":
                break

    def query(self, sql):
        payload = sql.encode() + b"\0"
        self.sock.sendall(b"Q" + struct.pack("!I", len(payload) + 4) + payload)
        rows, errors, tags = [], [], []
        while True:
            try:
                tag, body = recv_message(self.sock)
            except ConnectionError:
                if not errors:  # a FATAL before the close still names its SQLSTATE
                    raise
                break
            tags.append(tag.decode())
            if tag == b"D":
                ncols = struct.unpack("!H", body[:2])[0]
                at, row = 2, []
                for _ in range(ncols):
                    size = struct.unpack("!i", body[at:at + 4])[0]
                    at += 4
                    if size < 0:
                        row.append(None)
                    else:
                        row.append(body[at:at + size].decode(errors="replace"))
                        at += size
                rows.append(row)
            elif tag == b"E":
                fields = {}
                for part in body.split(b"\0"):
                    if part:
                        fields[chr(part[0])] = part[1:].decode(errors="replace")
                errors.append(fields)
            elif tag == b"Z":
                break
        return {"rows": rows, "errors": errors, "tags": "".join(tags),
                "sqlstate": errors[0].get("C") if errors else None}

    def close(self):
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except OSError:
            pass
        self.sock.close()


def write(sql):
    client = None
    try:
        client = Client(PROXY_PORT)  # a refused startup is a result too, never an exception
        return client.query(sql)
    except (ConnectionError, OSError, RuntimeError) as error:
        return {"rows": [], "errors": [{"M": str(error)}], "tags": "", "sqlstate": "connection"}
    finally:
        if client is not None:
            client.close()


def direct(port, sql):
    """One statement on a Nano node's own PG port, bypassing the proxy; a refused
    startup or a dropped connection is a result too."""
    client = None
    try:
        client = Client(port)
        return client.query(sql)
    except (ConnectionError, OSError, RuntimeError) as error:
        return {"rows": [], "errors": [{"M": str(error)}], "tags": "", "sqlstate": "connection"}
    finally:
        if client is not None:
            client.close()


def pending_error(client, timeout):
    """The ErrorResponse the server sends on an idle session (a FATAL before it
    closes it), or what happened instead."""
    client.sock.settimeout(timeout)
    try:
        tag, body = recv_message(client.sock)
    except socket.timeout:
        return {"sqlstate": None, "message": f"nothing within {timeout} s"}
    except (ConnectionError, OSError) as error:
        return {"sqlstate": "connection", "message": str(error)}
    if tag != b"E":
        return {"sqlstate": None, "message": f"unexpected message {tag!r}"}
    fields = {chr(part[0]): part[1:].decode(errors="replace") for part in body.split(b"\0") if part}
    return {"sqlstate": fields.get("C"), "severity": fields.get("S"), "message": fields.get("M")}


def promote_online(wait):
    """Spec P5.2: promote the running standby with `SELECT pg_promote(wait, 60)` on its own
    PG port. Returns whether the node-side expectations held, and what was seen."""
    seen = {"on_primary": direct(PRIMARY_PORT, "SELECT pg_promote(true, 5)")}
    if not wait:
        seen["zero_wait_seconds"] = direct(STANDBY_PORT, "SELECT pg_promote(false, 0)")
    held = Client(STANDBY_PORT)
    seen["held_before"] = held.query("SELECT 1")
    started = time.monotonic()
    seen["call"] = direct(STANDBY_PORT, f"SELECT pg_promote({'true' if wait else 'false'}, 60)")
    seen["call_s"] = round(time.monotonic() - started, 2)
    if not wait:
        seen["second_call"] = direct(STANDBY_PORT, "SELECT pg_promote(false, 60)")
    seen["held_session"] = pending_error(held, 60)
    held.close()
    seen["recovery_after"] = wait_for(
        lambda: (r := direct(STANDBY_PORT, "SELECT pg_is_in_recovery()"))["rows"] == [["f"]] and r, 60)
    timeline = "SELECT timeline_id FROM pg_control_checkpoint()"
    seen["timelines"] = {"promoted": direct(STANDBY_PORT, timeline)["rows"],
                         "fenced": direct(PRIMARY_PORT, timeline)["rows"]}
    try:
        timelines_ok = int(seen["timelines"]["promoted"][0][0]) > int(seen["timelines"]["fenced"][0][0])
    except (IndexError, TypeError, ValueError):
        timelines_ok = False
    ok = (seen["on_primary"]["sqlstate"] == "55000" and not seen["held_before"]["errors"]
          and seen["call"]["rows"] == [["t"]]
          and (wait or (seen["zero_wait_seconds"]["sqlstate"] == "22023" and seen["call_s"] < 2
                        and seen["second_call"]["sqlstate"] == "55000"))
          and seen["held_session"]["sqlstate"] == "57P01"
          and bool(seen["recovery_after"]) and timelines_ok)
    return ok, seen


# ---------------------------------------------------------------- admin API
def http(path):
    with urllib.request.urlopen(f"http://127.0.0.1:{ADMIN}{path}", timeout=5) as r:
        return json.loads(r.read())


def post(path, body):
    request = urllib.request.Request(f"http://127.0.0.1:{ADMIN}{path}", method="POST",
                                     data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=5) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def node(addr):
    for entry in http("/nodes"):
        if entry["address"] == addr:
            return entry
    raise AssertionError(f"{addr} missing from /nodes")


def replicas():
    return sorted(r["address"] for r in http("/topology")["routing"]["replicas"])


def primary():
    return http("/topology").get("currentPrimary")


def wait_for(predicate, timeout, step=0.25):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except (OSError, urllib.error.URLError, AssertionError, KeyError):
            pass
        time.sleep(step)
    return last


def reads_offloaded():
    """`heliosdb_proxy_reads_offloaded_total` from the Prometheus text (the JSON
    `/metrics` endpoint does not carry this counter)."""
    with urllib.request.urlopen(f"http://127.0.0.1:{ADMIN}/metrics/prometheus", timeout=5) as r:
        raw = r.read().decode("utf-8", errors="replace")
    text = json.loads(raw)["text"] if raw.lstrip().startswith("{") else raw
    for line in text.splitlines():
        if line.startswith("heliosdb_proxy_reads_offloaded_total "):
            return int(float(line.split()[1]))
    return 0


# ---------------------------------------------------------------- fixture
class Fixture:
    def __init__(self, script, nano_binary, directory, log, extra=()):
        self.base = ["bash", str(script), "--binary", str(nano_binary), "--dir", str(directory), *extra]
        self.log = log

    def run(self, *actions, timeout=240):
        proc = subprocess.run(self.base + list(actions), capture_output=True, text=True, timeout=timeout)
        self.log.write(f"$ nano-physical-pair.sh {' '.join(actions)} -> {proc.returncode}\n{proc.stderr}\n")
        self.log.flush()
        summary = None
        for line in reversed(proc.stdout.splitlines()):
            if line.startswith("{"):
                summary = json.loads(line)
                break
        if proc.returncode != 0:
            raise RuntimeError(f"fixture {' '.join(actions)} failed ({proc.returncode}): {proc.stderr[-800:]}")
        return summary


def check(report, name, ok, detail):
    report[name] = {"ok": bool(ok), **detail}
    print(f"  {'PASS' if ok else 'FAIL'} {name}: {json.dumps(detail, default=str)[:400]}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--nano-binary", required=True)
    parser.add_argument("--fixture", required=True)
    parser.add_argument("--proxy-binary", required=True)
    parser.add_argument("--dir")
    parser.add_argument("--load-rate", type=int, default=500)
    parser.add_argument("--load-duration", type=int, default=8)
    parser.add_argument("--output")
    parser.add_argument("--fixture-arg", action="append", default=[],
                        help="extra option passed to every fixture invocation, written with "
                             "'=' (e.g. --fixture-arg=--tls); repeatable")
    parser.add_argument("--promote-mode", choices=["fixture", "online", "online-nowait"], default="fixture",
                        help="how the last case promotes the standby: the fixture's --promote (Nano P5.1, "
                             "offline) or SELECT pg_promote on the running standby (Nano P5.2)")
    args = parser.parse_args()

    owns_workdir = not args.dir
    if args.dir:
        workdir = pathlib.Path(args.dir)
        workdir.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(workdir, 0o700)
    else:
        workdir = pathlib.Path(tempfile.mkdtemp(prefix="w-", dir=str(_private_base_dir())))
        os.chmod(workdir, 0o700)
    try:
        log = (workdir / "drill.log").open("w")
        report = {"nano_binary": args.nano_binary,
                  "nano_sha256": hashlib.sha256(pathlib.Path(args.nano_binary).read_bytes()).hexdigest(),
                  "proxy_binary": args.proxy_binary,
                  "proxy_sha256": hashlib.sha256(pathlib.Path(args.proxy_binary).read_bytes()).hexdigest(),
                  "dir": str(workdir), "fixture_args": args.fixture_arg, "promote_mode": args.promote_mode,
                  "cases": {}}
        cases = report["cases"]
        print(f"nano pair drill: nano {report['nano_sha256'][:12]} proxy {report['proxy_sha256'][:12]} dir {workdir}")

        fixture = Fixture(args.fixture, args.nano_binary, workdir / "pair", log, args.fixture_arg)
        proxy = None
        proxy_log = None
        try:
            started = fixture.run("--start")
            report["fixture_start"] = started

            config_text = (HERE / "proxy-nano-pair.toml").read_text().replace(
                "write_timeout_secs = 30", "write_timeout_secs = 5")
            config = workdir / "proxy-nano-pair.toml"
            config.write_text(config_text)
            proxy_log = (workdir / "proxy.log").open("w+")
            proxy = subprocess.Popen([args.proxy_binary, "--config", str(config)], stdout=proxy_log, stderr=proxy_log)

            # ---- startup
            leader = wait_for(lambda: primary() == PRIMARY and primary(), 30)
            both = wait_for(lambda: node(PRIMARY)["healthy"] and node(STANDBY)["healthy"], 15)
            lag = wait_for(lambda: node(STANDBY).get("replication_lag_bytes") is not None and node(STANDBY), 15)
            ignored = http("/config").get("ignored_config_keys")
            proxy_log.flush()
            proxy_log.seek(0)
            unknown_lines = [l for l in proxy_log.read().splitlines() if "unknown config key" in l]
            check(cases, "startup", leader == PRIMARY and both and lag and ignored == [] and not unknown_lines
                  and replicas() == [STANDBY],
                  {"currentPrimary": leader, "standby": lag if lag else node(STANDBY), "ignored_config_keys": ignored,
                   "replicas": replicas(), "fixture": started})

            # ---- write_read
            write("CREATE TABLE IF NOT EXISTS drill (id INT PRIMARY KEY, v TEXT)")
            write("DELETE FROM drill")
            inserted = write("INSERT INTO drill VALUES (1, 'one')")
            time.sleep(1.5)
            read = write("SELECT count(*) FROM drill")
            check(cases, "write_read", not inserted["errors"] and read["rows"] == [["1"]],
                  {"insert": inserted, "read": read})

            # ---- offload
            before = reads_offloaded()
            time.sleep(1.5)  # outside read_your_writes_ms
            results = [write("SELECT count(*) FROM drill") for _ in range(6)]
            after = reads_offloaded()
            check(cases, "offload", after > before and all(r["rows"] == [["1"]] for r in results),
                  {"reads_offloaded_before": before, "after": after,
                   "standby_lag": node(STANDBY).get("replication_lag_bytes")})

            # ---- chaos_standby
            status, body = post("/api/chaos", {"action": "force_unhealthy", "target_node": STANDBY})
            forced = node(STANDBY)
            empty = replicas()
            during = reads_offloaded()
            reads = [write("SELECT count(*) FROM drill") for _ in range(4)]
            still = reads_offloaded()
            post("/api/chaos", {"action": "restore", "target_node": STANDBY})
            back = wait_for(lambda: replicas() == [STANDBY] and replicas(), 10)
            check(cases, "chaos_standby",
                  status == 200 and forced["healthy"] is False and forced.get("override", {}).get("kind") == "force_unhealthy"
                  and empty == [] and all(r["rows"] == [["1"]] for r in reads) and still == during and back == [STANDBY],
                  {"status": status, "node_forced": forced, "replicas_forced": empty,
                   "reads_offloaded_during": (during, still), "replicas_after_restore": back})

            # ---- chaos_primary
            status, body = post("/api/chaos", {"action": "force_unhealthy", "target_node": PRIMARY})
            dropped = wait_for(lambda: primary() is None and True, 5)
            t0 = time.monotonic()
            refused = write("INSERT INTO drill VALUES (2, 'two')")
            elapsed = time.monotonic() - t0
            post("/api/chaos", {"action": "restore", "target_node": PRIMARY})
            back = wait_for(lambda: primary() == PRIMARY and primary(), 15)
            resumed = write("INSERT INTO drill VALUES (3, 'three')")
            check(cases, "chaos_primary",
                  status == 200 and dropped and refused["sqlstate"] == "08006" and elapsed < 12
                  and back == PRIMARY and not resumed["errors"],
                  {"leader_dropped": dropped, "write_while_forced": refused, "elapsed_s": round(elapsed, 2),
                   "leader_after_restore": back, "write_after_restore": resumed})

            # ---- kill_standby
            fixture.run("--kill", "standby")
            gone = wait_for(lambda: node(STANDBY)["healthy"] is False and replicas() == [] and node(STANDBY), 15)
            restarted = fixture.run("--restart", "standby")
            ready = wait_for(lambda: node(STANDBY)["healthy"] and replicas() == [STANDBY]
                             and node(STANDBY).get("replication_lag_bytes") is not None and node(STANDBY), 60)
            check(cases, "kill_standby", bool(gone) and bool(ready),
                  {"after_kill": gone, "fixture_restart": restarted, "after_restart": ready})

            # ---- load
            samples = []
            stop = threading.Event()

            def sampler():
                while not stop.is_set():
                    try:
                        n = node(STANDBY)
                        samples.append((round(time.monotonic(), 2), n["healthy"], n.get("replication_lag_bytes"),
                                        STANDBY in replicas()))
                    except (OSError, urllib.error.URLError, AssertionError):
                        samples.append((round(time.monotonic(), 2), None, None, None))
                    time.sleep(0.5)

            thread = threading.Thread(target=sampler, daemon=True)
            thread.start()
            loaded = fixture.run("--load", str(args.load_rate), "--duration", str(args.load_duration),
                                 timeout=args.load_duration + 120)
            time.sleep(3)
            stop.set()
            thread.join(5)
            lags = [s[2] for s in samples if s[2] is not None]
            check(cases, "load",
                  bool(samples) and all(s[1] is True for s in samples) and all(s[3] for s in samples)
                  and lags and max(lags) < 30000,
                  {"ops_per_s": loaded.get("ops_per_s") if loaded else None, "samples": len(samples),
                   "max_lag": max(lags) if lags else None, "unhealthy_samples": sum(1 for s in samples if s[1] is not True),
                   "out_of_read_set_samples": sum(1 for s in samples if not s[3])})

            # ---- kill_primary
            fixture.run("--kill", "primary")
            dropped = wait_for(lambda: primary() is None and node(PRIMARY)["healthy"] is False and True, 15)
            refused = write("INSERT INTO drill VALUES (4, 'four')")
            standby_alive = node(STANDBY)
            restarted = fixture.run("--restart", "primary")
            back = wait_for(lambda: primary() == PRIMARY and node(PRIMARY)["healthy"] and primary(), 60)
            resumed = write("INSERT INTO drill VALUES (5, 'five')")
            standby_after = wait_for(lambda: node(STANDBY)["healthy"] and STANDBY in replicas() and node(STANDBY), 30)
            check(cases, "kill_primary",
                  bool(dropped) and refused["sqlstate"] in ("08006", "connection") and back == PRIMARY
                  and not resumed["errors"] and bool(standby_after),
                  {"leader_dropped": dropped, "write_while_down": refused, "standby_while_primary_down": standby_alive,
                   "fixture_restart": restarted, "leader_after_restart": back, "write_after_restart": resumed,
                   "standby_after": standby_after})

            # ---- promote (the fixture's offline action, Nano P5.1; or pg_promote online, P5.2)
            case = {"fixture": "promote", "online": "promote_online",
                    "online-nowait": "promote_online_nowait"}[args.promote_mode]
            if args.promote_mode == "fixture" and "--promote" not in pathlib.Path(args.fixture).read_text():
                report.setdefault("skipped", []).append("promote")
                print("  SKIP promote: the fixture has no --promote action (Nano before P5.1)")
            else:
                pinned = Client(PROXY_PORT)
                opened = [pinned.query("BEGIN"), pinned.query("INSERT INTO drill VALUES (6, 'six')")]
                if args.promote_mode == "fixture":
                    node_side_ok, promoted = True, fixture.run("--promote", "standby")
                else:
                    node_side_ok, promoted = promote_online(args.promote_mode == "online")
                moved = wait_for(lambda: primary() == STANDBY and node(STANDBY)["healthy"] and primary(), 60)
                try:
                    after_fence = pinned.query("INSERT INTO drill VALUES (7, 'seven')")
                except (ConnectionError, OSError, RuntimeError) as error:
                    after_fence = {"rows": [], "errors": [{"M": str(error)}], "tags": "", "sqlstate": "connection"}
                pinned.close()
                landed = write("INSERT INTO drill VALUES (8, 'eight')")
                time.sleep(1.5)
                new_row = write("SELECT count(*) FROM drill WHERE id = 8")
                lost_rows = write("SELECT count(*) FROM drill WHERE id IN (6, 7)")
                fenced = wait_for(lambda: node(PRIMARY)["healthy"] is False and PRIMARY not in replicas()
                                  and node(PRIMARY), 30)
                direct_write = direct(PRIMARY_PORT, "INSERT INTO drill VALUES (9, 'nine')")
                epochs = (promoted or {}).get("nodes") if args.promote_mode == "fixture" else promoted.get("timelines")
                check(cases, case,
                      node_side_ok and all(not o["errors"] for o in opened) and moved == STANDBY
                      and after_fence["sqlstate"] is not None and not landed["errors"]
                      and new_row["rows"] == [["1"]] and lost_rows["rows"] == [["0"]]
                      and bool(fenced) and direct_write["sqlstate"] == "25006",
                      {"open_transaction": opened, "promotion": promoted, "epochs": epochs,
                       "leader_after_promote": moved, "open_transaction_after_fence": after_fence,
                       "write_after_promote": landed, "row_after_promote": new_row,
                       "uncommitted_rows_visible": lost_rows, "fenced_node": fenced,
                       "direct_write_on_fenced_node": direct_write})
        except Exception as error:  # noqa: BLE001 - the report must say what broke
            cases["exception"] = {"ok": False, "error": repr(error)}
            print(f"  FAIL exception: {error!r}")
        finally:
            if proxy is not None:
                proxy.terminate()
                try:
                    proxy.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proxy.kill()
            if proxy_log is not None:
                proxy_log.close()
            try:
                report["fixture_stop"] = fixture.run("--stop")
            except Exception as error:  # noqa: BLE001
                report["fixture_stop"] = repr(error)
            log.close()

        failed = [name for name, case in cases.items() if not case["ok"]]
        report["failed"] = failed
        if args.output:
            out_path = pathlib.Path(args.output)
            out_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            out_path.write_text(json.dumps(report, indent=2, default=str) + "\n")
        print("FAILED: " + ", ".join(failed) if failed else "all cases passed")
        sys.exit(1 if failed else 0)
    finally:
        if owns_workdir:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
