#!/usr/bin/env python3
"""Tests for scripts/install.sh (no network: a stub curl serves the release).

Run: python3 scripts/tests/install_test.py
"""
import hashlib
import io
import os
import pathlib
import shutil
import subprocess
import tarfile
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "install.sh"
ARTIFACT = "heliosdb-proxy-linux-x86_64"


def _private_base_dir() -> pathlib.Path:
    os.umask(0o077)
    base = pathlib.Path(os.environ.get("HDB_TEST_TMPDIR") or pathlib.Path.home() / ".cache/wt-tmp")
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    return base


class Install(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp(prefix="ins-", dir=_private_base_dir()))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.release = self.root / "release"
        self.release.mkdir()
        self.installed = self.root / "prefix" / "bin" / "heliosdb-proxy"
        self.command("curl", 'while [ "$1" != -o ]; do shift; done; '
                             f'echo "$3" >> {self.root}/requests; '
                             f'cp "{self.release}/$(basename "$3")" "$2"')
        self.command("uname", '[ "$1" = -s ] && echo Linux || echo x86_64')
        self.command("getconf", "echo glibc 2.28")
        self.publish("echo heliosdb-proxy 9.9.9")

    def command(self, name, body):
        path = self.root / "bin" / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)

    def publish(self, body):
        """Release a shell script as the binary."""
        data = f"#!/bin/sh\n{body}\n".encode()
        tarball = self.release / f"{ARTIFACT}.tar.gz"
        with tarfile.open(tarball, "w:gz") as archive:
            member = tarfile.TarInfo(ARTIFACT)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
        digest = hashlib.sha256(tarball.read_bytes()).hexdigest()
        (self.release / f"{tarball.name}.sha256").write_text(f"{digest}  {tarball.name}\n")

    def install(self):
        """Returns (exit code, output)."""
        done = subprocess.run(
            ["bash", str(SCRIPT), "--version", "v9.9.9", "--prefix", str(self.root / "prefix")],
            env={**os.environ, "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=60,
        )
        return done.returncode, done.stdout

    def assert_refused(self, message):
        code, out = self.install()
        self.assertEqual(code, 1, out)
        self.assertIn(message, out)
        self.assertFalse((self.root / "requests").exists(), "nothing is downloaded")

    def test_reports_the_version_that_runs(self):
        code, out = self.install()
        self.assertEqual(code, 0, out)
        self.assertIn(f"Installed heliosdb-proxy 9.9.9 to {self.installed}", out)
        self.assertTrue(os.access(self.installed, os.X_OK))

    def test_binary_that_does_not_run_replaces_nothing(self):
        self.assertEqual(self.install()[0], 0)
        self.publish("echo version GLIBC_2.99 not found; exit 1")
        code, out = self.install()
        self.assertEqual(code, 1, out)
        self.assertIn("does not run on this system: version GLIBC_2.99 not found", out)
        self.assertNotIn("Installed", out)
        self.assertIn("9.9.9", self.installed.read_text())
        self.assertEqual(os.listdir(self.installed.parent), ["heliosdb-proxy"])

    def test_older_glibc_is_refused(self):
        self.command("getconf", "echo glibc 2.17")
        self.assert_refused("need glibc 2.28 or newer; this system has glibc 2.17")

    def test_musl_is_refused(self):
        self.command("getconf", "exit 1")
        self.command("ldd", "echo 'musl libc (x86_64)' >&2; exit 1")
        self.assert_refused("need glibc 2.28 or newer; musl is not supported")

    def test_unknown_libc_is_left_to_the_version_check(self):
        self.command("getconf", "exit 1")
        self.command("ldd", "exit 127")
        code, out = self.install()
        self.assertEqual(code, 0, out)


if __name__ == "__main__":
    unittest.main()
