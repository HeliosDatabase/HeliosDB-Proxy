#!/usr/bin/env python3
"""Unit tests for scripts/regress/hwcount-process.py."""
import json
import os
import subprocess
import sys
import unittest

SCRIPT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "regress",
    "hwcount-process.py",
)


class HwcountProcessTest(unittest.TestCase):
    def test_help_and_arg_validation(self):
        r = subprocess.run([sys.executable, SCRIPT, "--help"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0)
        self.assertIn("perf_event_open", r.stdout)

        bad_pid = subprocess.run(
            [sys.executable, SCRIPT, "--pid", "0", "--duration", "0.1"],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(bad_pid.returncode, 0)

        missing_mode = subprocess.run(
            [sys.executable, SCRIPT, "--pid", str(os.getpid())],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(missing_mode.returncode, 0)

    def test_measure_self_if_perf_available(self):
        if sys.platform != "linux":
            self.skipTest("Linux-only test")
        r = subprocess.run(
            [
                sys.executable,
                SCRIPT,
                "--pid",
                str(os.getpid()),
                "--tx-count",
                "10",
                "--json",
                "--",
                sys.executable,
                "-c",
                "sum(range(50000))",
            ],
            capture_output=True,
            text=True,
        )
        if r.returncode == 2 and ("Operation not permitted" in r.stderr or "Permission denied" in r.stderr):
            self.skipTest(f"perf_event_open unavailable: {r.stderr.strip()}")
        self.assertEqual(r.returncode, 0, msg=r.stderr)
        data = json.loads(r.stdout)
        self.assertEqual(data["pid"], os.getpid())
        self.assertGreaterEqual(data["threads"], 1)
        self.assertIn("instr_per_tx", data)
        self.assertIn("cycles_per_tx", data)


if __name__ == "__main__":
    unittest.main()
