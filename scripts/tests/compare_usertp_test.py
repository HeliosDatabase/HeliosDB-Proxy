#!/usr/bin/env python3
"""Tests of the user-path gate (no Docker, no backend, no proxy).

Run: python3 scripts/tests/compare_usertp_test.py

- the comparison, scripts/regress/compare-usertp.py, on synthetic archives shaped
  like those of scripts/regress/bench-usertp.sh, under both gate scopes
- the run record, scripts/regress/usertp-record.py
- the planted slowdown, scripts/regress/slow-process.py, with a clock of its own
- the shell scripts from end to end: `docker` and the proxy are stubs, which
  answer what the scripts ask and measure nothing

The first three run inside this process. The others start short-lived processes.
"""
import contextlib
import copy
import importlib.util
import io
import json
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

SCRIPTS = pathlib.Path(__file__).resolve().parents[1]
REGRESS = SCRIPTS / "regress"
COMPARE = REGRESS / "compare-usertp.py"
PREFIX = "t"
PASSES = 2
LINUX = sys.platform.startswith("linux")


def load_script(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), REGRESS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


sys.dont_write_bytecode = True
compare = load_script("compare-usertp")
record = load_script("usertp-record")
slow = load_script("slow-process")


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


def scratch(test):
    """A private directory that goes away with the test."""
    path = pathlib.Path(tempfile.mkdtemp(prefix="w-", dir=str(_private_base_dir())))
    test.addCleanup(shutil.rmtree, path, ignore_errors=True)
    return path


def row(mode, clients, workload, tps, p99, protocol=None):
    r = {
        "mode": mode,
        "clients": clients,
        "workload": workload,
        "tps": tps,
        "failed_txns": 0,
        "latency_ms": [1.0, 1.0, 1.5, p99, p99 * 2],
        "rss_kb": 0,
        "cpu_percent": 0,
        "first_row_ms": 0.5,
        "checkpoints": 0,
    }
    if protocol is not None:
        r["protocol"] = protocol
    return r


def rows(protocol=None, write_tps=1000.0, read_tps=5000.0):
    return [
        row("session", 16, "read", read_tps, 2.0, protocol),
        row("session", 16, "committed_write", write_tps, 4.0, protocol),
    ]


def run_compare(out, **env):
    """compare-usertp.py's main() on `out`: (result like a finished process, summary)."""
    settings = dict({"OUT": str(out), "PREFIX": PREFIX, "PASSES": str(PASSES), "CAND": "cand"}, **env)
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = compare.main(settings)
    summary = json.loads((out / f"{PREFIX}-compare-summary.json").read_text())
    return types.SimpleNamespace(returncode=code, stdout=stdout.getvalue(), stderr=stderr.getvalue()), summary


class CommittedWriteScopeTest(unittest.TestCase):
    """GATE_SCOPE=committed_write, the rule until 3.5.0. No run records."""

    def run_rows(self, base_rows, cand_rows, scope="committed_write"):
        out = scratch(self)
        for label, data in (("base", base_rows), ("cand", cand_rows)):
            for p in range(1, PASSES + 1):
                (out / f"{PREFIX}-{label}-p{p}-results.json").write_text(json.dumps(data))
        self.out = out
        return run_compare(out, GATE_SCOPE=scope, ALLOW_THREAD_MISMATCH="1")

    def test_prepared_on_both_sides_is_reported(self):
        p, summary = self.run_rows(rows("prepared"), rows("prepared"))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(summary["protocol_base"], ["prepared"])
        self.assertEqual(summary["protocol_cand"], ["prepared"])
        self.assertTrue(p.stdout.startswith("pgbench protocol: base=prepared cand=prepared\n"), p.stdout)
        self.assertNotIn("WARN", p.stderr)

    def test_rows_without_a_protocol_count_as_simple(self):
        p, summary = self.run_rows(rows(), rows())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(summary["protocol_base"], ["simple"])
        self.assertEqual(summary["protocol_cand"], ["simple"])
        self.assertTrue(p.stdout.startswith("pgbench protocol: base=simple cand=simple\n"), p.stdout)

    def test_mismatched_protocols_warn_without_changing_the_exit_code(self):
        p, summary = self.run_rows(rows("simple"), rows("prepared"))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(summary["exit_code"], 0)
        self.assertEqual((summary["protocol_base"], summary["protocol_cand"]), (["simple"], ["prepared"]))
        self.assertIn("WARN: base ran pgbench protocol ['simple'], cand ran ['prepared']", p.stderr)
        self.assertTrue(p.stdout.startswith("pgbench protocol: base=simple cand=prepared\n"), p.stdout)

    def test_committed_write_regression_still_fails_the_gate(self):
        p, summary = self.run_rows(rows("prepared"), rows("prepared", write_tps=900.0))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(summary["exit_code"], 1)
        self.assertEqual([(f["mode"], f["clients"]) for f in summary["gated_failures"]], [("session", 16)])
        self.assertIn("GATE FAIL", p.stdout)

    def test_a_slower_read_decides_only_under_the_scope_all(self):
        slower = rows(read_tps=4500.0)
        p, summary = self.run_rows(rows(), slower)
        self.assertEqual((p.returncode, summary["gated_failures"]), (0, []), p.stdout)
        p, summary = self.run_rows(rows(), slower, scope="all")
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual([f["workload"] for f in summary["gated_failures"]], ["read"])

    def test_a_missing_file_is_skipped(self):
        self.run_rows(rows(), rows())
        (self.out / f"{PREFIX}-cand-p2-results.json").unlink()
        p, _ = run_compare(self.out, GATE_SCOPE="committed_write")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        p, _ = run_compare(self.out, GATE_SCOPE="all", ALLOW_THREAD_MISMATCH="1")
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)

    def test_a_cell_that_is_zero_on_both_sides_is_excluded(self):
        dead = [dict(r, tps=0, latency_ms=[0, 0, 0, 0, 0]) for r in rows()]
        p, summary = self.run_rows(dead, dead)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual({c["verdict"] for c in summary["cells"]}, {"EXCL"})

    def test_a_base_without_tps_and_a_worse_p99_still_fail(self):
        base = [dict(r, tps=0) for r in rows()]
        cand = [dict(r, latency_ms=[1.0, 1.0, 1.5, 9.0, 9.0]) for r in rows()]
        p, _ = self.run_rows(base, cand)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("tps 0.0 -> 1000.0 (n/a), p99 4.00 -> 9.00 (+125.0%)", p.stdout)


MODES, CLIENTS = ("session", "transaction"), (16, 64)
CELLS = [(m, c, w) for m in MODES for c in CLIENTS for w in ("read", "committed_write")]


def run_record(modes=MODES, engine="pg", tokio=4, per_core=0):
    """A record like usertp-record.py's."""
    version = {"pg": "PostgreSQL 18.4 on x86_64", "nano": "PostgreSQL 16.0 (HeliosDB Nano 5.3.0)"}[engine]
    return {
        "schema": 1,
        "started_at": "2026-12-01T00:00:00+00:00",
        "ended_at": "2026-12-01T00:04:00+00:00",
        "load_before": [1.5, 1.0, 1.0],
        "load_after": [6.5, 2.0, 1.0],
        "binary": {"path": "/x/heliosdb-proxy", "sha256": "a" * 64, "version": "heliosdb-proxy 3.5.0"},
        "backend": {"engine": engine, "address": "127.0.0.1:1", "version": version, "durability": "off"},
        "settings": {"modes": " ".join(modes), "clients": " ".join(map(str, CLIENTS)), "dur": "12"},
        "plant": {"pct": "0"},
        "host": {"cpus": 8, "kernel": "6.0"},
        "proxies": {
            mode: {
                "config": f'[pool_mode]\nmode = "{mode}"\n',
                "config_sha256": mode,
                "threads": {"tokio": tokio, "per_core": per_core, "total": tokio + per_core + 1, "names": {}},
                "reported_workers": None,
                "env": {"TOKIO_WORKER_THREADS": str(tokio)},
                "cpus_allowed": "0-7",
                "cpu_quota": None,
            }
            for mode in modes
            if mode != "direct"
        },
    }


class Archive:
    """The files of one gate run, all cells alike until a test changes some."""

    def __init__(self, test, modes=MODES, passes=PASSES, engine="pg"):
        self.out = scratch(test)
        self.passes = passes
        cells = [(m, c, w) for m in modes for c in CLIENTS for w in ("read", "committed_write")]
        self.rows, self.records = {}, {}
        for arm in ("base", "cand"):
            for p in range(1, passes + 1):
                self.rows[arm, p] = {
                    k: dict(row(*k, 5000.0 if k[2] == "read" else 1000.0, 2.0, "simple"), pgbench_exit=0, planted_pct=0)
                    for k in cells
                }
                self.records[arm, p] = run_record(modes, engine)

    def edit(self, arm, cell, only=None, tps=1.0, p99=1.0, **fields):
        """Scale TPS and p99 of a cell, or set fields, in all passes or in `only`."""
        for p in [only] if only else range(1, self.passes + 1):
            r = self.rows[arm, p][cell]
            r["tps"] *= tps
            r["latency_ms"][3] *= p99
            r.update(copy.deepcopy(fields))
        return self

    def run(self, **env):
        for (arm, p), cells in self.rows.items():
            if cells is not None:
                data = cells if isinstance(cells, list) else list(cells.values())
                (self.out / f"{PREFIX}-{arm}-p{p}-results.json").write_text(json.dumps(data))
        for (arm, p), r in self.records.items():
            if r is not None:
                (self.out / f"{PREFIX}-{arm}-p{p}-run.json").write_text(json.dumps(r))
        return run_compare(self.out, **dict({"PASSES": str(self.passes)}, **env))


def failed_cells(summary):
    return [(f["mode"], f["clients"], f["workload"]) for f in summary["gated_failures"]]


class AllCellsTest(unittest.TestCase):
    def check(self, archive, code, *texts, **env):
        """Run it; every text must be in what the user sees."""
        p, summary = archive.run(**env)
        self.assertEqual(p.returncode, code, p.stdout + p.stderr)
        self.assertEqual(summary["exit_code"], code)
        self.assertIn({0: "GATE PASS", 1: "GATE FAIL", 2: "GATE INVALID"}[code], p.stdout)
        for text in texts:
            self.assertIn(text, p.stdout + p.stderr)
        return p, summary

    def test_equal_arms_pass_on_both_backends(self):
        for engine in ("pg", "nano"):
            p, summary = self.check(Archive(self, engine=engine), 0, "all 8 proxy-mode cells")
            self.assertEqual((summary["invalid"], summary["warnings"], p.stderr), ([], [], ""))
            self.assertEqual({c["verdict"] for c in summary["cells"]}, {"PASS"})

    def test_a_regression_in_any_single_cell_fails_and_names_that_cell(self):
        for cell in CELLS:
            for change, reason in (({"tps": 0.95}, "tps"), ({"p99": 1.05}, "p99")):
                with self.subTest(cell=cell, reason=reason):
                    _, summary = self.check(Archive(self).edit("cand", cell, **change), 1)
                    self.assertEqual(failed_cells(summary), [cell])
                    self.assertEqual(summary["gated_failures"][0]["reasons"], [reason])

    def test_the_budget_decides(self):
        read = CELLS[0]
        self.check(Archive(self).edit("cand", read, tps=0.971), 0)
        self.check(Archive(self).edit("cand", read, p99=1.029), 0)
        self.check(Archive(self).edit("cand", read, tps=0.95, p99=1.05), 0, BUDGET_PCT="10")
        self.check(Archive(self).edit("cand", read, tps=0.985), 1, BUDGET_PCT="1")
        self.check(Archive(self).edit("cand", read, tps=1.5, p99=0.5), 0)

    def test_a_missing_cell_is_invalid(self):
        for engine in ("pg", "nano"):
            for arm in ("base", "cand"):
                with self.subTest(engine=engine, arm=arm):
                    a = Archive(self, engine=engine)
                    del a.rows[arm, 2]["transaction", 64, "read"]
                    self.check(a, 2, f"{arm} pass 2, transaction clients=64 workload=read: the cell is missing")

    def test_a_cell_missing_everywhere_is_found_by_the_settings(self):
        a = Archive(self)
        for cells in a.rows.values():
            del cells["session", 16, "read"]
        # from the run records, and from the caller when there are none
        self.check(a, 2, "base pass 1, session clients=16 workload=read: the cell is missing")
        a.records = {k: None for k in a.records}
        for f in a.out.glob("*-run.json"):
            f.unlink()
        self.check(a, 2, "cand pass 2, session clients=16 workload=read: the cell is missing",
                   CLIENTS="16 64", MODES="session transaction", ALLOW_THREAD_MISMATCH="1")

    def test_a_missing_or_broken_result_file_is_invalid(self):
        a = Archive(self)
        a.rows["cand", 1] = None
        p, _ = self.check(a, 2, "cand pass 1: the result file t-cand-p1-results.json is missing")
        self.assertNotIn("the cell is missing", p.stdout)
        for text, message in (("[{", "is not readable"), ('{"a": 1}', "is not a list"), ("[7]", "row 1 of")):
            with self.subTest(text=text):
                a = Archive(self)
                a.rows["base", 2] = None
                (a.out / f"{PREFIX}-base-p2-results.json").write_text(text)
                self.check(a, 2, "base pass 2", message)

    def test_an_empty_archive_is_invalid(self):
        a = Archive(self)
        a.rows = {k: [] for k in a.rows}
        a.records = {k: None for k in a.records}
        self.check(a, 2, "there is no proxy-mode cell to compare")

    def test_a_malformed_cell_is_invalid(self):
        cases = {
            "nan": {"tps": float("nan")},
            "infinite": {"tps": float("inf")},
            "text": {"tps": "5000"},
            "negative": {"tps": -1.0},
            "boolean": {"tps": True},
            "failed": {"failed_txns": None},
            "four latencies": {"latency_ms": [1.0, 1.0, 1.0, 1.0]},
            "latency text": {"latency_ms": [1.0, 1.0, 1.0, "2", 3.0]},
            "no latency log": {"latency_ms": [0, 0, 0, 0, 0]},
            "unknown slowdown": {"planted_pct": -1},
            "unknown exit code": {"pgbench_exit": -1},
        }
        for engine in ("pg", "nano"):
            for name, fields in cases.items():
                with self.subTest(engine=engine, case=name):
                    a = Archive(self, engine=engine)
                    a.rows["cand", 2]["session", 64, "committed_write"].update(fields)
                    _, summary = self.check(
                        a, 2, "cand pass 2, session clients=64 workload=committed_write: malformed")
                    bad = [c for c in summary["cells"] if c["verdict"] == "INVALID"]
                    self.assertEqual([(c["mode"], c["clients"], c["workload"]) for c in bad],
                                     [("session", 64, "committed_write")])

    def test_a_cell_that_is_there_twice_is_invalid(self):
        a = Archive(self)
        cells = list(a.rows["base", 1].values())
        a.rows["base", 1] = cells + [cells[0]]
        self.check(a, 2, "base pass 1, session clients=16 workload=read: the cell is there twice")

    def test_failures_are_listed_beside_the_problems(self):
        a = Archive(self).edit("cand", CELLS[0], tps=0.9)
        del a.rows["base", 1][CELLS[-1]]
        _, summary = self.check(a, 2, "session clients=16 read: tps 5000.0 -> 4500.0 (-10.0%)")
        self.assertEqual(failed_cells(summary), [CELLS[0]])

    def test_a_collapsed_pass_is_seen_although_the_median_hides_it(self):
        write = ("session", 64, "committed_write")
        for fields in ({"tps": 0.5}, {"pgbench_exit": 2}, {"tps": 0.0, "pgbench_exit": 1}):
            with self.subTest(fields=fields):
                a = Archive(self, passes=3).edit("cand", write, only=2, **fields)
                _, summary = self.check(a, 1, "pass 2: ")
                self.assertEqual(failed_cells(summary), [write])
                self.assertEqual(summary["gated_failures"][0]["reasons"], ["collapsed"])
                a = Archive(self, passes=3).edit("base", write, only=2, **fields)
                self.check(a, 2, "base pass 2, session clients=64", "the reference did not measure")
        a = Archive(self, passes=3).edit("cand", write, only=2, tps=0.5)
        self.check(a, 0, COLLAPSE_PCT="60")

    def test_failed_transactions(self):
        write = ("transaction", 16, "committed_write")
        _, summary = self.check(Archive(self).edit("cand", write, only=1, failed_txns=3), 1,
                                "pass 1: 3 failed transaction(s), 0 allowed")
        self.assertEqual(summary["gated_failures"][0]["reasons"], ["failed_txns"])
        self.check(Archive(self).edit("base", write, only=1, failed_txns=3), 2, "3 failed transaction(s)")
        self.check(Archive(self).edit("cand", write, only=1, failed_txns=3), 0, MAX_FAILED_TXNS="10")

    def test_different_worker_threads_are_invalid_unless_asked_for(self):
        for counts, text in (((16, 0), "tokio=16"), ((4, 4), "tokio=4 per_core=4")):
            with self.subTest(counts=counts):
                a = Archive(self)
                for p in (1, 2):
                    a.records["cand", p]["proxies"]["session"]["threads"].update(tokio=counts[0], per_core=counts[1])
                message = f"worker threads differ: session base tokio=4, cand {text}"
                self.check(a, 2, message + "; set ALLOW_THREAD_MISMATCH=1")
                _, summary = self.check(a, 0, f"WARN: {message}", ALLOW_THREAD_MISMATCH="1")
                self.assertTrue(summary["allow_thread_mismatch"])

    def test_threads_that_change_between_passes_are_invalid(self):
        a = Archive(self)
        a.records["base", 2]["proxies"]["transaction"]["threads"]["tokio"] = 5
        self.check(a, 2, "worker threads differ: transaction base tokio=4 or tokio=5, cand tokio=4")

    def test_unknown_worker_threads_are_invalid_unless_accepted(self):
        a = Archive(self)
        a.records["cand", 2] = None
        self.check(a, 2, "worker threads unknown: session cand, pass 2")
        self.check(a, 0, "WARN: worker threads unknown", ALLOW_THREAD_MISMATCH="1")

    def test_a_broken_record_is_invalid(self):
        a = Archive(self)
        a.records["base", 1] = None
        (a.out / f"{PREFIX}-base-p1-run.json").write_text("{")
        self.check(a, 2, "base pass 1: the run record t-base-p1-run.json is not readable", ALLOW_THREAD_MISMATCH="1")

    def test_conditions_that_must_not_differ(self):
        def other_binary(r):
            r["binary"]["sha256"] = "b" * 64

        def other_backend(r):
            r["backend"]["version"] = "PostgreSQL 17.9"

        def other_durability(r):
            r["backend"]["durability"] = "on"

        def other_length(r):
            r["settings"]["dur"] = "60"

        def other_config(r):
            r["proxies"]["session"].update(config="x = 1\n", config_sha256="x")

        for change, text in ((other_binary, "not the same everywhere: the binary of one arm"),
                             (other_backend, "not the same everywhere: the backend"),
                             (other_durability, "not the same everywhere: the backend"),
                             (other_length, "not the same everywhere: the settings"),
                             (other_config, "not the same everywhere: the session configuration of one arm")):
            with self.subTest(change=change.__name__):
                a = Archive(self)
                change(a.records["cand", 2])
                self.check(a, 2, text, "in cand pass 2")

    def test_different_protocols_are_invalid(self):
        a = Archive(self)
        for p in (1, 2):
            for r in a.rows["cand", p].values():
                r["protocol"] = "prepared"
        self.check(a, 2, "the pgbench protocol differs: base ran ['simple'], cand ran ['prepared']")

    def test_different_configurations_warn_and_are_shown(self):
        a = Archive(self)
        for p in (1, 2):
            a.records["cand", p]["proxies"]["session"].update(
                config='[pool_mode]\nmode = "session"\n[cache]\nenabled = true\n', config_sha256="y")
            a.records["cand", p]["proxies"]["session"]["env"]["RUST_LOG"] = "info"
        p, summary = self.check(a, 0, "WARN: the session configurations of the arms differ",
                                "WARN: the runtime variables of the session proxies differ")
        self.assertEqual(list(summary["record"]["config_diff"]), ["session"])
        self.assertIn("+enabled = true", summary["record"]["config_diff"]["session"])

    def test_checkpoints_and_load_warn(self):
        a = Archive(self).edit("base", CELLS[1], only=1, checkpoints=1).edit("cand", CELLS[1], checkpoints=-1)
        a.records["cand", 1]["load_before"] = [40.0, 1.0, 1.0]
        self.check(a, 0, "a backend checkpoint started during 1 base / 0 cand pass(es)",
                   "WARN: cand pass 1 started at a load average of 40 on 8 CPUs")

    def test_direct_is_a_reference(self):
        modes = ("direct", "session")
        a = Archive(self, modes=modes).edit("cand", ("direct", 16, "read"), tps=0.9)
        p, summary = self.check(a, 0, "all 4 proxy-mode cells", "moved by more than the budget with no proxy in it")
        self.assertEqual({c["verdict"] for c in summary["cells"] if c["mode"] == "direct"}, {"REF"})
        self.assertNotIn("worker threads", p.stdout)
        a = Archive(self, modes=modes).edit("cand", ("direct", 16, "read"), only=1, pgbench_exit=2)
        self.check(a, 2, "the backend had a problem")

    def test_expect_same_fails_in_both_directions(self):
        same = {"EXPECT_SAME": "1", "BUDGET_PCT": "2"}
        self.check(Archive(self), 0, **same)
        for change in ({"tps": 1.025}, {"tps": 0.975}, {"p99": 0.975}, {"p99": 1.025}):
            with self.subTest(change=change):
                self.check(Archive(self).edit("cand", CELLS[2], **change), 1, "in either direction", **same)
                self.check(Archive(self).edit("cand", CELLS[2], **change), 0)

    def test_expect_same_needs_one_binary_and_no_slowdown(self):
        a = Archive(self)
        for p in (1, 2):
            a.records["cand", p]["binary"]["sha256"] = "b" * 64
        self.check(a, 2, "EXPECT_SAME=1, but the binaries differ", EXPECT_SAME="1")
        self.check(a, 0)
        a = Archive(self).edit("cand", CELLS[0], planted_pct=5.02)
        self.check(a, 2, "EXPECT_SAME=1, but cand was slowed on purpose", EXPECT_SAME="1")
        _, summary = self.check(a, 0, "WARN: cand was slowed on purpose: held still for 5.02%")
        self.assertEqual(summary["cells"][0]["mode"], "session")
        self.assertIn(5.02, [c["planted_pct"] for c in summary["cells"]])

    def test_the_summary_is_the_record_of_the_run(self):
        p, summary = self.check(Archive(self).edit("cand", CELLS[0], tps=0.99), 0)
        kept = summary["record"]
        self.assertEqual(kept["host"]["cpus"], 8)
        self.assertEqual(kept["backend"]["version"], "PostgreSQL 18.4 on x86_64")
        for arm in ("base", "cand"):
            self.assertEqual(kept["arms"][arm]["binary"]["sha256"], "a" * 64)
            self.assertEqual(kept["arms"][arm]["binary"]["version"], "heliosdb-proxy 3.5.0")
            for mode in MODES:
                served = kept["arms"][arm]["modes"][mode]
                self.assertIn(mode, served["config"])
                self.assertEqual(served["threads"]["tokio"], 4)
                self.assertEqual(served["env"], {"TOKIO_WORKER_THREADS": "4"})
            self.assertEqual([one["pass"] for one in kept["arms"][arm]["passes"]], [1, 2])
            self.assertEqual(kept["arms"][arm]["passes"][0]["load_before"], [1.5, 1.0, 1.0])
            self.assertEqual(kept["arms"][arm]["passes"][0]["load_after"], [6.5, 2.0, 1.0])
        self.assertIn("base: heliosdb-proxy 3.5.0, sha256 aaaaaaaaaaaa, threads: session tokio=4, "
                      "transaction tokio=4, load per pass: 1.5->6.5 1.5->6.5", p.stdout)
        cell = next(c for c in summary["cells"] if (c["mode"], c["clients"], c["workload"]) == CELLS[0])
        self.assertEqual([round(d, 6) for d in cell["tps_delta_per_pass_pct"]], [-1.0, -1.0])

    def test_settings_that_make_no_sense_are_refused(self):
        for env in ({"GATE_SCOPE": "reads"}, {"BUDGET_PCT": "nan"}, {"BUDGET_PCT": "-1"}, {"PASSES": "0"},
                    {"MAX_FAILED_TXNS": "-1"}, {"COLLAPSE_PCT": "x"}, {"EXPECT_SAME": "yes"}):
            with self.subTest(env=env), self.assertRaises(ValueError):
                compare.main(dict({"OUT": str(scratch(self))}, **env))


class RecordTest(unittest.TestCase):
    def test_threads_are_counted_by_name(self):
        names = ["heliosdb-proxy"] + ["tokio-rt-worker"] * 4 + ["tokio-runtime-w"] * 2 + ["helios-w0", "helios-w13"]
        counted = record.classify(names + ["helios-wal", "journal"])
        self.assertEqual((counted["tokio"], counted["per_core"], counted["total"]), (6, 2, 11))
        self.assertEqual(counted["names"]["tokio-rt-worker"], 4)

    def test_the_lower_count_of_two_samples_is_kept(self):
        first, second = record.classify(["tokio-rt-worker"] * 4), record.classify(["tokio-rt-worker"] * 6)
        self.assertEqual(record.fewest(first, second)["tokio"], 4)
        self.assertEqual(record.fewest(second, first)["tokio"], 4)
        self.assertEqual(record.fewest(None, second)["tokio"], 6)

    def test_only_listed_variables_are_recorded(self):
        environ = (b"TOKIO_WORKER_THREADS=4\0HELIOS_ADMIN_TOKEN=secret\0PGPASSWORD=secret\0RUST_LOG=a=warn\0"
                   b"MALLOC_ARENA_MAX=2\0LD_PRELOAD=/x.so\0PATH=/bin\0")
        self.assertEqual(record.pick_env(environ), {
            "LD_PRELOAD": "/x.so", "MALLOC_ARENA_MAX": "2", "RUST_LOG": "a=warn", "TOKIO_WORKER_THREADS": "4"})

    def test_the_smallest_cpu_limit_on_the_way_up_counts(self):
        root = scratch(self)
        leaf = root / "user.slice" / "app.slice" / "x.scope"
        leaf.mkdir(parents=True)
        self.assertIsNone(record.cpu_quota("0::/user.slice/app.slice/x.scope\n", root))
        (leaf / "cpu.max").write_text("max 100000\n")
        (root / "user.slice" / "app.slice" / "cpu.max").write_text("800000 100000\n")
        (root / "user.slice" / "cpu.max").write_text("250000 100000\n")
        self.assertEqual(record.cpu_quota("0::/user.slice/app.slice/x.scope\n", root), 2.5)
        self.assertIsNone(record.cpu_quota("4:cpu:/old\n", root))

    @unittest.skipUnless(LINUX, "reads /proc")
    def test_a_record_from_begin_to_end(self):
        out = scratch(self)
        binary, config, path = out / "proxy", out / "p.toml", str(out / "run.json")
        binary.write_text("not a program")  # not executable: it has no version
        config.write_text('listen_address = "127.0.0.1:1"\n')
        self.assertEqual(record.main(["x", "begin", path, f"binary.path={binary}", "backend.version=PostgreSQL 18.4",
                                      "settings.pgoptions=-c synchronous_commit=off"]), 0)
        # port 1 of the loopback address: nothing answers GET /api/runtime
        self.assertEqual(record.main(["x", "proxy", path, "session", str(os.getpid()), str(config), "127.0.0.1:1"]), 0)
        self.assertEqual(record.main(["x", "end", path]), 0)
        kept = json.loads(pathlib.Path(path).read_text())
        self.assertEqual(len(kept["binary"]["sha256"]), 64)
        self.assertIsNone(kept["binary"]["version"])
        self.assertEqual(kept["settings"]["pgoptions"], "-c synchronous_commit=off")
        self.assertEqual(kept["host"]["cpus"], os.cpu_count())
        self.assertEqual((len(kept["load_before"]), len(kept["load_after"])), (3, 3))
        served = kept["proxies"]["session"]
        self.assertEqual(served["config"], config.read_text())
        self.assertGreaterEqual(served["threads"]["total"], 1)
        self.assertIsNone(served["reported_workers"])
        self.assertTrue(served["cpus_allowed"])

    @unittest.skipUnless(LINUX, "reads /proc")
    def test_a_proxy_that_died_keeps_its_first_sample(self):
        out = scratch(self)
        path, config = str(out / "run.json"), out / "p.toml"
        config.write_text("")
        record.begin(path, [f"binary.path={config}"])
        call = (path, "session", str(os.getpid()), str(config), "127.0.0.1:1")
        with mock.patch.object(record, "thread_names", return_value=["tokio-rt-worker"] * 4):
            record.proxy(*call)
        with mock.patch.object(record, "thread_names", return_value=["heliosdb-proxy"]):
            with self.assertRaises(ProcessLookupError):
                record.proxy(*call)
        self.assertEqual(json.loads(pathlib.Path(path).read_text())["proxies"]["session"]["threads"]["tokio"], 4)

    def test_a_wrong_call_is_refused(self):
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(record.main(["x"]), 2)
            self.assertEqual(record.main(["x", "proxy", "a"]), 2)
        with self.assertRaises(ValueError):
            record.begin(str(scratch(self) / "r.json"), ["no section=1"])


class FakeProcess:
    """A clock that `sleep` moves, and the signals a process got."""

    def __init__(self, late=()):
        self.now, self.late, self.signals = 100.0, list(late), []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds
        if self.signals and self.signals[-1][1] == signal.SIGSTOP and self.late:
            self.now += self.late.pop(0)

    def kill(self, _pid, sig):
        self.signals.append((self.now - 100.0, sig))

    def run(self, pct, period, until):
        return slow.run(7, pct, period, self.clock, self.sleep, self.kill, lambda: self.now - 100.0 < until)


class SlowProcessTest(unittest.TestCase):
    def test_four_stops_make_five_percent_of_twelve_seconds(self):
        fake = FakeProcess()
        report = fake.run(5, 3.0, 12.0)
        self.assertEqual((report["stops"], report["actual_pct"], report["stopped_ms"]), (4, 5.0, 600.0))
        begins = [round(t, 3) for t, sig in fake.signals if sig == signal.SIGSTOP]
        self.assertEqual(begins, [1.425, 4.425, 7.425, 10.425])
        self.assertEqual(fake.signals[-1][1], signal.SIGCONT)

    def test_a_stop_that_took_too_long_is_made_up_for(self):
        report = FakeProcess(late=[0.1]).run(5, 3.0, 12.0)
        self.assertEqual((report["stops"], report["actual_pct"]), (4, 5.0))
        report = FakeProcess(late=[0.4]).run(5, 3.0, 12.0)
        self.assertEqual((report["stops"], report["actual_pct"]), (4, 5.0))

    def test_an_end_in_the_middle_of_a_stop_continues_the_process(self):
        fake = FakeProcess()

        def sleep(seconds):
            if fake.signals and fake.signals[-1][1] == signal.SIGSTOP:
                raise slow.Ended
            fake.sleep(seconds)

        report = slow.run(7, 5, 3.0, fake.clock, sleep, fake.kill, lambda: True)
        self.assertEqual([sig for _, sig in fake.signals], [signal.SIGSTOP, signal.SIGCONT])
        self.assertEqual((report["stops"], report["actual_pct"]), (0, 0.0))

    def test_a_process_that_is_gone_ends_it(self):
        def kill(_pid, _sig):
            raise ProcessLookupError

        fake = FakeProcess()
        self.assertEqual(slow.run(7, 5, 3.0, fake.clock, fake.sleep, kill, lambda: True)["stops"], 0)

    def test_a_wrong_call_is_refused(self):
        with contextlib.redirect_stderr(io.StringIO()):
            for args in ([], ["7", "5"], ["7", "0", "100"], ["7", "100", "100"], ["1", "5", "100"], ["x", "5", "100"],
                         ["7", "5", "0"], ["7", "5", "100", "1"]):
                self.assertEqual(slow.main(["x"] + args), 2, args)


# ── from here on the tests start processes ───────────────────────────────


@unittest.skipUnless(LINUX, "reads /proc")
class SlowProcessLiveTest(unittest.TestCase):
    @staticmethod
    def state(pid):
        return pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]

    def test_the_target_runs_on_after_a_sigterm_during_a_stop(self):
        target = subprocess.Popen(["sleep", "60"])
        self.addCleanup(target.wait)
        self.addCleanup(target.kill)
        tool = subprocess.Popen([sys.executable, str(REGRESS / "slow-process.py"), str(target.pid), "90", "20000"],
                                stdout=subprocess.PIPE, text=True)
        self.addCleanup(tool.stdout.close)
        self.addCleanup(tool.wait)
        self.addCleanup(tool.kill)
        deadline = time.monotonic() + 30
        while self.state(target.pid) != "T":
            self.assertLess(time.monotonic(), deadline, "the process was never stopped")
            time.sleep(0.02)
        tool.terminate()
        self.assertEqual(tool.wait(30), 0)
        self.assertNotEqual(self.state(target.pid), "T")
        lines = tool.stdout.read().splitlines()
        self.assertEqual((lines[0], json.loads(lines[-1])["stops"]), ("started", 0))


class CommandLineTest(unittest.TestCase):
    def test_the_exit_code_reaches_the_caller(self):
        a = Archive(self).edit("cand", CELLS[0], tps=0.9)
        a.run()
        env = {k: v for k, v in os.environ.items() if k not in GATE_VARIABLES}
        env.update(OUT=str(a.out), PREFIX=PREFIX, PASSES=str(PASSES))
        for more, code in (({}, 1), ({"BUDGET_PCT": "20"}, 0), ({"PASSES": "3"}, 2), ({"BUDGET_PCT": "nan"}, 2)):
            p = subprocess.run([sys.executable, str(COMPARE)], capture_output=True, text=True, env=dict(env, **more))
            self.assertEqual(p.returncode, code, p.stdout + p.stderr)


# Settings of the scripts under test that the caller's shell may export.
GATE_VARIABLES = {
    "ALLOW_THREAD_MISMATCH", "BASELINE_ROOT", "BASE_EXTRA_TOML", "BASE_TOKIO_WORKER_THREADS", "BK", "BUDGET_PCT",
    "CAND", "CAND_EXTRA_TOML", "CAND_PLANT_PCT", "CAND_TOKIO_WORKER_THREADS", "CKPT_BEFORE_WRITE", "CLIENTS",
    "CLIENT_TIMEOUT_SECS", "COLLAPSE_PCT", "DUR", "EXPECT_SAME", "EXTRA_TOML", "GATE_SCOPE", "INIT", "JSON_OUT", "LOCK",
    "MAX_FAILED_TXNS", "MEM", "MODES", "NANO_BACKEND_DB", "NANO_BACKEND_HOST", "NANO_BACKEND_PASSWORD", "NANO_BACKEND_PORT",
    "NANO_BACKEND_USER", "NO_LOCK", "ORDER", "OUT", "PASSES", "PGBENCH_PROTOCOL", "PGOPTIONS", "PG_BACKEND_DB",
    "PG_BACKEND_HOST", "PG_BACKEND_PASSWORD", "PG_BACKEND_PORT", "PG_BACKEND_USER", "PLANT_PCT", "PLANT_STOPS",
    "PLANT_WORKLOADS", "PREFIX", "PROXY_ADMIN_PORT", "PROXY_PORT", "PROXY_STOP_SECS", "READ_SCRIPT",
    "REGRESS_BACKEND", "SAME_PCT", "TOKIO_WORKER_THREADS", "TR_ENABLED", "TR_MODE", "WARMUP_SECS",
}


def clean_env(**more):
    env = {k: v for k, v in os.environ.items() if k not in GATE_VARIABLES}
    env["HDB_TEST_TMPDIR"] = str(_private_base_dir())
    env.update(more)
    return env


def script(path, text):
    path.write_text(text)
    path.chmod(0o700)
    return path


class BackendTest(unittest.TestCase):
    """scripts/regress/usertp-backend.sh resolves the server from the environment."""

    def resolve(self, **env):
        p = subprocess.run(
            ["bash", "-uc", '. "$1"; usertp_backend || exit; echo "$BK|$PGHOST|$PGPORT|$BUSER|$BPASS|$BDB"',
             "x", str(REGRESS / "usertp-backend.sh")],
            capture_output=True, text=True, env=clean_env(**env))
        return p.returncode, (p.stdout + p.stderr).strip()

    def test_defaults_and_overrides(self):
        self.assertEqual(self.resolve(), (0, "pg|127.0.0.1|25433|bench|benchpass|benchdb"))
        self.assertEqual(self.resolve(BK="nano", NANO_BACKEND_PASSWORD="p", NANO_BACKEND_PORT="7"),
                         (0, "nano|127.0.0.1|7|postgres|p|postgres"))
        self.assertEqual(self.resolve(BK="nano", REGRESS_BACKEND="10.0.0.2:5:u::d"), (0, "nano|10.0.0.2|5|u||d"))

    def test_what_cannot_be_a_server_is_refused(self):
        for env, text in (({"BK": "mysql"}, "unknown BK=mysql"),
                          ({"BK": "nano"}, "requires NANO_BACKEND_PASSWORD"),
                          ({"REGRESS_BACKEND": "h:x:u:p:d"}, "port 'x'"),
                          ({"REGRESS_BACKEND": "h h:1:u:p:d"}, "host 'h h'"),
                          ({"REGRESS_BACKEND": "h:1::p:d"}, "user is empty"),
                          ({"CLIENT_TIMEOUT_SECS": "0"}, "CLIENT_TIMEOUT_SECS must be"),
                          ({"REGRESS_BACKEND": "h:1:u:p"}, "database is empty")):
            with self.subTest(env=env):
                code, output = self.resolve(**env)
                self.assertEqual(code, 2, output)
                self.assertIn(text, output)


STUB_GATE = """#!/usr/bin/env bash
echo "EXPECT_SAME=$EXPECT_SAME BUDGET_PCT=$BUDGET_PCT CAND_PLANT_PCT=$CAND_PLANT_PCT GATE_SCOPE=$GATE_SCOPE \\
THREADS=$ALLOW_THREAD_MISMATCH ORDER=$ORDER PASSES=$PASSES same=$([ "$1" = "$2" ] && echo yes)" > "$OUT/$3-seen.txt"
case "$3" in
  *-same) exit "$SAME_EXIT" ;;
  *-planted) cp "$SUMMARY" "$OUT/$3-compare-summary.json"; exit "$PLANTED_EXIT" ;;
esac
"""


class SelfCheckTest(unittest.TestCase):
    """scripts/perf-gate-selfcheck.sh beside a gate that only gives exit codes."""

    def run_check(self, same, planted, flagged=(), reasons=("tps",), held=5.0, **env):
        here = scratch(self)
        shutil.copy(SCRIPTS / "perf-gate-selfcheck.sh", here)
        script(here / "perf-gate-userpath.sh", STUB_GATE)
        cells = [
            {"mode": "session", "clients": 16, "workload": w, "gated": True, "planted_pct": held,
             "tps_delta_pct": -4.9 if w in flagged else -1.0, "p99_delta_pct": 0.1, "reasons": list(reasons)}
            for w in ("read", "committed_write")
        ]
        failures = [c for c in cells if c["workload"] in flagged]
        summary = {"exit_code": planted, "cells": cells, "gated_failures": failures}
        (here / "summary.json").write_text(json.dumps(summary))
        out = here / "out"
        p = subprocess.run(
            ["bash", str(here / "perf-gate-selfcheck.sh"), "/bin/true", "L"], capture_output=True, text=True,
            env=clean_env(OUT=str(out), SUMMARY=str(here / "summary.json"), SAME_EXIT=str(same),
                          PLANTED_EXIT=str(planted), **env))
        self.seen = {f.name: f.read_text().strip() for f in out.glob("*-seen.txt")}
        self.assertEqual((out / "L-selfcheck.txt").read_text(), p.stdout)
        return p

    def test_a_gate_that_can_judge(self):
        p = self.run_check(0, 1, ("read", "committed_write"))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("SELF-CHECK PASS", p.stdout)
        common = "GATE_SCOPE=all THREADS=0 ORDER=alternate PASSES=4 same=yes"
        self.assertEqual(self.seen, {
            "L-same-seen.txt": f"EXPECT_SAME=1 BUDGET_PCT=2 CAND_PLANT_PCT=0 {common}",
            "L-planted-seen.txt": f"EXPECT_SAME=0 BUDGET_PCT=3.0 CAND_PLANT_PCT=5 {common}"})

    def test_noise_stops_it(self):
        p = self.run_check(1, 1, ("read", "committed_write"))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual(list(self.seen), ["L-same-seen.txt"])

    def test_a_slowdown_that_is_not_seen(self):
        self.assertEqual(self.run_check(0, 0).returncode, 1)
        p = self.run_check(0, 1, ("committed_write",))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("no cell was found for: read", p.stdout)
        self.assertEqual(self.run_check(0, 1, ("committed_write",), PLANT_WORKLOADS="committed_write").returncode, 0)

    def test_a_p99_failure_is_not_the_slowdown(self):
        self.assertEqual(self.run_check(0, 1, ("read", "committed_write"), reasons=("p99",)).returncode, 1)

    def test_a_loss_of_another_size_proves_nothing(self):
        for held in (0, 2.0, 20.0, None):
            with self.subTest(held=held):
                p = self.run_check(0, 1, ("read", "committed_write"), held=held)
                self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
                self.assertIn("found, not counted", p.stdout)
        self.assertEqual(self.run_check(0, 1, ("read", "committed_write"), held=5.4).returncode, 0)

    def test_a_run_without_a_verdict_is_invalid(self):
        self.assertEqual(self.run_check(2, 1).returncode, 2)
        self.assertEqual(self.run_check(0, 2, ("read", "committed_write")).returncode, 2)


# Answers the client calls of the scripts. The proxy stub says on every
# connection how fast reads are, in percent; `none` makes pgbench fail. Every client
# must run under a time limit.
STUB_DOCKER = r"""#!/usr/bin/env bash
dir="" host="" port="" prefix="" sql="" workload=write
shift
while :; do
  case "$1" in
    -v) dir="${2%:/w}"; shift 2 ;;
    -e|--network) shift 2 ;;
    --rm) shift ;;
    *) break ;;
  esac
done
shift
[ "$1" = timeout ] || { echo "stub: no time limit: $*" >&2; exit 99; }
shift 4
tool=$1
shift
while [ $# -gt 0 ]; do
  case "$1" in
    -h) host=$2; shift 2 ;;
    -p) port=$2; shift 2 ;;
    -S) workload=read; shift ;;
    --log-prefix=*) prefix="${1#--log-prefix=/w/}"; shift ;;
    -c|-tAc|-qAtc|-qtAc) sql="$sql$2;"; shift 2 ;;
    *) shift ;;
  esac
done
case "$tool:$sql" in
  bash:*) echo 500 ;;
  psql:*"version()"*) printf '%s\noff\n' "$STUB_VERSION" ;;
  psql:*pgbench_accounts*) echo 1000000 ;;
  psql:*pg_stat_checkpointer*) echo 7 ;;
  psql:"select 1;") exec 3<>"/dev/tcp/$host/$port" && echo 1 ;;
  pgbench:*)
    exec 3<>"/dev/tcp/$host/$port"
    read -r percent <&3
    [ "$workload" = read ] || percent=100
    [ "$percent" != none ] || { echo "pgbench: error: stub"; exit 2; }
    sleep "$STUB_SECS"
    for i in 1 2 3 4 5 6 7 8 9; do echo "0 $i 1000 0 0 0"; done > "$dir/$prefix.1"
    echo "number of failed transactions: 0 (0.000%)"
    echo "tps = ${percent}0.5 (without initial connection time)" ;;
esac
"""

STUB_PROXY = """#!{python}
import os, re, socket, sys, threading
if sys.argv[1:] == ["--version"]:
    print("heliosdb-proxy stub")
    sys.exit(0)
if {dies}:
    print("no such setting")
    sys.exit(3)
workers = int(os.environ["TOKIO_WORKER_THREADS"])
named = threading.Barrier(workers + 1)
def work():
    with open(f"/proc/self/task/{{threading.get_native_id()}}/comm", "w") as fh:
        fh.write("tokio-rt-worker")
    named.wait()
    threading.Event().wait()
for _ in range(workers):
    threading.Thread(target=work, daemon=True).start()
named.wait()
port = re.search(r'^listen_address = "127.0.0.1:([0-9]+)"', open(sys.argv[2]).read(), re.M).group(1)
server = socket.create_server(("127.0.0.1", int(port)))
while True:
    client = server.accept()[0]
    client.sendall(b"{reads}\\n")
    client.close()
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@unittest.skipUnless(LINUX, "reads /proc")
class WholeChainTest(unittest.TestCase):
    """perf-gate-userpath.sh, bench-usertp.sh, the record and the comparison."""

    def setUp(self):
        self.dir = scratch(self)
        self.out = self.dir / "out"
        (self.dir / "bin").mkdir()
        script(self.dir / "bin" / "docker", STUB_DOCKER)

    def proxy(self, name, reads=100, dies=False):
        text = STUB_PROXY.format(python=sys.executable, reads=reads, dies=dies)
        return str(script(self.dir / name, f"{text}# {name}\n"))

    def gate(self, base, cand, label="L", **env):
        settings = dict(
            PATH=f"{self.dir / 'bin'}:{os.environ['PATH']}", OUT=str(self.out), NO_LOCK="1", PASSES="1", CLIENTS="2",
            DUR="1", MODES="session", WARMUP_SECS="0", TOKIO_WORKER_THREADS="3", STUB_SECS="0",
            STUB_VERSION="PostgreSQL 18.4 on x86_64", PG_BACKEND_PASSWORD="chain-secret",
            HELIOS_ADMIN_TOKEN="chain-secret", PROXY_PORT=str(free_port()), PROXY_ADMIN_PORT=str(free_port()))
        settings.update(env)
        p = subprocess.run(["bash", str(SCRIPTS / "perf-gate-userpath.sh"), base, cand, label],
                           capture_output=True, text=True, env=clean_env(**settings), timeout=300)
        path = self.out / f"{label}-compare-summary.json"
        return p, json.loads(path.read_text()) if path.exists() else None

    def test_equal_arms_pass_once_per_label_and_leave_no_password(self):
        binary = self.proxy("proxy")
        p, summary = self.gate(binary, binary, EXPECT_SAME="1")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual([c["verdict"] for c in summary["cells"]], ["PASS", "PASS"])
        arm = summary["record"]["arms"]["cand"]
        self.assertEqual(arm["binary"]["version"], "heliosdb-proxy stub")
        self.assertEqual(arm["modes"]["session"]["threads"]["tokio"], 3)
        self.assertEqual(arm["modes"]["session"]["env"]["TOKIO_WORKER_THREADS"], "3")
        self.assertEqual(summary["record"]["backend"]["durability"], "off")
        self.assertIn("backend_version=PostgreSQL 18.4", (self.out / "L-env.txt").read_text())
        for f in self.out.iterdir():
            self.assertNotIn("chain-secret", f.read_text(), f.name)
        p, _ = self.gate(binary, binary)
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("label L was used before", p.stderr)

    def test_slower_reads_fail_and_the_planted_share_is_recorded(self):
        p, summary = self.gate(self.proxy("base"), self.proxy("cand", reads=90),
                               CAND_PLANT_PCT="5", PLANT_STOPS="1", STUB_SECS="1")
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual([f["workload"] for f in summary["gated_failures"]], ["read"])
        for cell in summary["cells"]:
            # a stop can be longer than asked for on a busy host, never shorter
            self.assertGreaterEqual(cell["planted_pct"], 5.0)
        base = json.loads((self.out / "L-base-p1-results.json").read_text())
        self.assertEqual([r["planted_pct"] for r in base], [0, 0])

    def test_a_failed_pgbench_is_a_failure_of_the_candidate_and_invalid_in_the_base(self):
        good, bad = self.proxy("good"), self.proxy("bad", reads="none")
        p, summary = self.gate(good, bad)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertEqual([f["workload"] for f in summary["gated_failures"]], ["read"])
        self.assertIn("pgbench ended with exit code 2", p.stdout)
        p, _ = self.gate(bad, good, label="M")
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("the reference did not measure", p.stdout)

    def test_nano_runs_through_the_same_chain(self):
        binary = self.proxy("proxy")
        p, summary = self.gate(binary, binary, BK="nano", NANO_BACKEND_PASSWORD="chain-secret",
                               STUB_VERSION="PostgreSQL 16.0 (HeliosDB Nano 5.3.0)")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(summary["record"]["backend"]["engine"], "nano")
        base = json.loads((self.out / "L-base-p1-results.json").read_text())
        self.assertEqual([r["checkpoints"] for r in base], [-1, -1])

    def test_more_worker_threads_on_one_side_are_invalid(self):
        binary = self.proxy("proxy")
        p, _ = self.gate(binary, binary, CAND_TOKIO_WORKER_THREADS="5")
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("worker threads differ: session base tokio=3, cand tokio=5", p.stdout)

    def test_a_proxy_that_dies_is_invalid(self):
        p, summary = self.gate(self.proxy("base", dies=True), self.proxy("cand"))
        self.assertEqual((p.returncode, summary), (2, None), p.stdout + p.stderr)
        self.assertIn("proxy died (mode session):\nno such setting", p.stderr)
        self.assertIn("GATE INVALID: pass 1 base did not finish", p.stderr)

    def test_the_wrong_kind_of_backend_is_refused(self):
        binary = self.proxy("proxy")
        p, _ = self.gate(binary, binary, BK="nano", NANO_BACKEND_PASSWORD="p")
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("is no HeliosDB-Nano", p.stderr)
        p, _ = self.gate(binary, binary, STUB_VERSION="PostgreSQL 16.0 (HeliosDB Nano 5.3.0)")
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("is no PostgreSQL", p.stderr)
        self.assertFalse((self.out / "L-env.txt").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
