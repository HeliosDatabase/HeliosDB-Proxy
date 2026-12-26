#!/usr/bin/env python3
"""Offline unit tests for scripts/bench-tpc-matrix.sh (Row 16 3-arm matrix).

Run: python3 scripts/tests/bench_tpc_matrix_test.py
Zero Docker, zero live backends, zero proxy processes.
"""
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

SCRIPTS = pathlib.Path(__file__).resolve().parents[1]
MATRIX_SCRIPT = SCRIPTS / "bench-tpc-matrix.sh"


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


def _make_summary(
    *,
    base_workers=4,
    cand_workers=4,
    cand_is_tpc=True,
    tps_delta_pct=15.0,
    p99_delta_pct=-10.0,
    override_cell=None,
    exit_code=0,
    invalid=None,
):
    cells = []
    for mode in ("session", "transaction"):
        for clients in (16, 32, 64, 128):
            for workload in ("read", "committed_write"):
                dt = tps_delta_pct
                dp = p99_delta_pct
                verdict = "PASS"
                if override_cell and override_cell[:3] == (mode, clients, workload):
                    dt, dp, verdict = override_cell[3], override_cell[4], override_cell[5]
                cells.append({
                    "mode": mode,
                    "clients": clients,
                    "workload": workload,
                    "tps_base": 10000.0,
                    "tps_cand": 10000.0 * (1.0 + dt / 100.0),
                    "tps_delta_pct": dt,
                    "p99_base": 5.0,
                    "p99_cand": 5.0 * (1.0 + dp / 100.0),
                    "p99_delta_pct": dp,
                    "failed_txns_base": 0,
                    "failed_txns_cand": 0,
                    "gated": True,
                    "verdict": verdict,
                })

    def mode_block(workers, is_tpc):
        if workers is None:
            return {"session": {}, "transaction": {}}
        threads = {"tokio": 2, "per_core": workers} if is_tpc else {"tokio": workers, "per_core": 0}
        return {
            m: {"reported_workers": workers, "threads": threads}
            for m in ("session", "transaction")
        }

    return {
        "cand_label": "cand",
        "exit_code": exit_code,
        "invalid": invalid or [],
        "cells": cells,
        "record": {
            "arms": {
                "base": {"modes": mode_block(base_workers, is_tpc=False)},
                "cand": {"modes": mode_block(cand_workers, is_tpc=cand_is_tpc)},
            }
        },
    }


class TpcMatrixTest(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp(prefix="w-", dir=str(_private_base_dir())))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)

    def _populate_archive(self, archive, spec_fn):
        for bk in ("pg", "nano"):
            for proto in ("simple", "prepared"):
                for arm in ("tpc_pinned", "tpc_unpinned"):
                    leg = archive / f"{bk}-{proto}-{arm}"
                    leg.mkdir(parents=True, exist_ok=True)
                    summary = spec_fn(bk, proto, arm)
                    if summary is not None:
                        (leg / f"run-{bk}-{proto}-{arm}-compare-summary.json").write_text(
                            json.dumps(summary)
                        )

    def _run(self, *args, **env_overrides):
        env = dict(os.environ)
        env.update(env_overrides)
        return subprocess.run(
            ["bash", str(MATRIX_SCRIPT), *args],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=30,
        )

    def test_bash_syntax_is_valid(self):
        res = subprocess.run(["bash", "-n", str(MATRIX_SCRIPT)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_dry_run_prints_full_3arm_plan(self):
        res = self._run("--dry-run", "/nonexistent/bin", "r16-dry")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WORKERS=4", res.stdout)
        self.assertIn('CLIENTS="16 32 64 128"', res.stdout)
        for bk in ("pg", "nano"):
            for proto in ("simple", "prepared"):
                for arm in ("tpc_pinned", "tpc_unpinned"):
                    self.assertIn(f"bk={bk} proto={proto} base=ws_equal(workers=4) vs cand={arm}", res.stdout)

    def test_promote_default_when_all_cells_pass_and_gain_exceeds_10pct(self):
        archive = self.root / "promote"
        self._populate_archive(
            archive,
            lambda _bk, _proto, arm: _make_summary(
                tps_delta_pct=14.5 if arm == "tpc_pinned" else 8.0,
                p99_delta_pct=-9.0,
            ),
        )
        res = self._run("--eval-only", str(archive))
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        summary = json.loads((archive / "tpc-matrix-summary.json").read_text())
        self.assertEqual(summary["verdict"], "PROMOTE_DEFAULT")
        self.assertEqual(summary["arms"]["tpc_pinned"]["cells"], 64)

    def test_keep_work_stealing_when_gain_below_10pct_on_one_backend(self):
        archive = self.root / "low-gain"
        self._populate_archive(
            archive,
            lambda bk, _proto, _arm: _make_summary(
                tps_delta_pct=15.0 if bk == "pg" else 7.5,
                p99_delta_pct=-2.0,
            ),
        )
        res = self._run("--eval-only", str(archive))
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        summary = json.loads((archive / "tpc-matrix-summary.json").read_text())
        self.assertEqual(summary["verdict"], "KEEP_WORK_STEALING")

    def test_keep_work_stealing_when_single_cell_regresses_over_3pct(self):
        archive = self.root / "single-cell-reg"

        def spec(bk, proto, arm):
            override = None
            if bk == "pg" and proto == "simple" and arm == "tpc_pinned":
                override = ("transaction", 16, "read", -3.4, 1.0, "FAIL")
            return _make_summary(tps_delta_pct=18.0, p99_delta_pct=-8.0, override_cell=override)

        self._populate_archive(archive, spec)
        res = self._run("--eval-only", str(archive))
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        summary = json.loads((archive / "tpc-matrix-summary.json").read_text())
        self.assertEqual(summary["verdict"], "KEEP_WORK_STEALING")
        self.assertEqual(len(summary["arms"]["tpc_pinned"]["regressions"]), 1)

    def test_invalid_when_worker_thread_count_mismatches_or_unrecorded(self):
        archive_mismatch = self.root / "thread-mismatch"
        self._populate_archive(
            archive_mismatch,
            lambda bk, _proto, arm: _make_summary(
                base_workers=4,
                cand_workers=8 if (bk == "pg" and arm == "tpc_pinned") else 4,
            ),
        )
        res = self._run("--eval-only", str(archive_mismatch))
        self.assertEqual(res.returncode, 2, res.stdout + res.stderr)
        summary = json.loads((archive_mismatch / "tpc-matrix-summary.json").read_text())
        self.assertEqual(summary["verdict"], "INVALID")

        archive_missing = self.root / "thread-missing"
        self._populate_archive(
            archive_missing,
            lambda _bk, _proto, _arm: _make_summary(base_workers=None, cand_workers=4),
        )
        res2 = self._run("--eval-only", str(archive_missing))
        self.assertEqual(res2.returncode, 2, res2.stdout + res2.stderr)

    def test_invalid_when_nano_backend_missing(self):
        archive = self.root / "missing-nano"
        self._populate_archive(
            archive,
            lambda bk, _proto, _arm: _make_summary() if bk == "pg" else None,
        )
        res = self._run("--eval-only", str(archive))
        self.assertEqual(res.returncode, 2, res.stdout + res.stderr)


if __name__ == "__main__":
    unittest.main()
