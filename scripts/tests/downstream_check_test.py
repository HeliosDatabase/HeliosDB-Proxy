#!/usr/bin/env python3
"""Tests for scripts/release/downstream-check.sh (no real cargo, no network).

Run: python3 scripts/tests/downstream_check_test.py
Each case lays out a throwaway portfolio directory (this repository's script in
a Git checkout, consumers next to it) and checks which consumers the script
finds, what it reports and its exit code. The cases that compile put a stub
cargo first on PATH, which logs its arguments and resolves the Cargo.lock it finds.
"""
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = "scripts/release/downstream-check.sh"
VERSION = "9.9.9"
CONFIG = ("CONSUMERS", "OADS_REPOS", "OADS_ORG", "OADS_FETCH", "CHECK_OADS", "REQUIRE_LITE", "HDB")
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"

# As in cargo, a version that something in the graph insists on (STUB_KEEP) stays locked, an
# unused patch is no error, and --locked refuses to change the lock file.
STUB_CARGO = r'''#!/usr/bin/env python3
import json, os, pathlib, re, sys

args, lock = sys.argv[1:], pathlib.Path("Cargo.lock")
with open(os.environ["STUB_LOG"], "a") as log:
    log.write(json.dumps(args) + "\n")
keep = os.environ.get("STUB_KEEP", "").split()
patch = re.search(r'patch\.crates-io\.heliosdb-proxy\.path="(.*?)"', " ".join(args))


def entry(version):
    name = r'name = "heliosdb-proxy"\n'
    return re.compile(name + r'version = "(%s)"\n(?:source = "([^"]*)")?' % version)


copies = entry('[^"]*').findall(lock.read_text())
if args[0] == "update":
    version = next(arg for arg in args if arg.startswith("heliosdb-proxy@")).partition("@")[2]
    if version not in keep:
        moved = 'name = "heliosdb-proxy"\nversion = "9.9.9"\n'
        lock.write_text(entry(re.escape(version)).sub(moved, lock.read_text()))
    elif "--precise" in args:
        sys.exit("error: failed to select a version for the requirement `heliosdb-proxy`")
elif args[0] == "check":
    if "--locked" in args and patch and any(source for _, source in copies):
        sys.exit("error: cannot update the lock file because --locked was passed to prevent this")
    if os.environ.get("STUB_CHECK") == "fail":
        sys.exit("error[E0063]: missing field `tags` in initializer")
elif args[0] == "metadata":
    manifest = pathlib.Path("Cargo.toml")
    local = re.search(r'heliosdb-proxy.*\bpath = "([^"]*)"', manifest.read_text()) or patch
    packages = [{"id": "app", "name": "app", "version": "0.1.0",
                 "manifest_path": str(manifest.resolve())}]
    for version, source in copies:
        home = pathlib.Path("/registry" if source else local.group(1))
        if not source:
            version = re.search(r'version = "(.*)"', (home / "Cargo.toml").read_text()).group(1)
        packages.append({"id": f"{home}@{version}", "name": "heliosdb-proxy", "version": version,
                         "source": source or None, "manifest_path": str(home / "Cargo.toml")})
    nodes = [{"id": "app", "dependencies": [package["id"] for package in packages[1:]]}]
    print(json.dumps({"packages": packages, "resolve": {"nodes": nodes}}))
'''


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


def git(cwd, *args):
    done = subprocess.run(
        [
            "git",
            "-c", "user.name=test",
            "-c", "user.email=test@example.invalid",
            "-c", "commit.gpgsign=false",
            "-c", "core.hooksPath=/dev/null",
            *args,
        ],
        cwd=cwd,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    return done.stdout


def lock_file(*copies):
    """A Cargo.lock with one heliosdb-proxy per (version, source); no source for a local one."""
    text = "version = 4\n"
    for version, source in copies:
        text += f'\n[[package]]\nname = "heliosdb-proxy"\nversion = "{version}"\n'
        text += f'source = "{source}"\n' if source else ""
    return text


def has_toml_parser():
    names = ("python3", "python3.14", "python3.13", "python3.12", "python3.11")
    return any(
        shutil.which(name)
        and not subprocess.run([name, "-c", "import tomllib"], stderr=subprocess.DEVNULL).returncode
        for name in names
    )


class Portfolio(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp(prefix="dsc-", dir=_private_base_dir())).resolve()
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.proxy = self.root / "Proxy"
        for rel in (SCRIPT, "scripts/lib/temp.sh"):
            (self.proxy / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(REPO / rel, self.proxy / rel)
        (self.proxy / "Cargo.toml").write_text(f'[package]\nname = "p"\nversion = "{VERSION}"\n')

    def consumer(self, rel, pin=None, manifest=None):
        path = self.root / rel / "Cargo.toml"
        path.parent.mkdir(parents=True)
        path.write_text(manifest or f'[dependencies]\nheliosdb-proxy = "{pin}"\n')
        return path.parent

    def run_script(self, *args, checkout=None, **env):
        """Returns (exit code, output)."""
        clean = {k: v for k, v in os.environ.items() if k not in CONFIG}
        done = subprocess.run(
            ["bash", str((checkout or self.proxy) / SCRIPT), *args],
            env={**clean, **env},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=120,
        )
        return done.returncode, done.stdout


class DryRun(Portfolio):
    def run_check(self, *args, **env):
        """A dry run; without OADS_FETCH=1 it does not plan to fetch either."""
        return self.run_script("--dry-run", *args, **{"OADS_FETCH": "0", **env})

    def test_default_consumer_is_checked(self):
        self.consumer("Lite", f"={VERSION}")
        code, out = self.run_check("--skip-oads")
        self.assertEqual(code, 0, out)
        self.assertIn("(checked: Lite; planned: none; skipped: none", out)

    def test_stale_exact_pin_fails(self):
        self.consumer("Lite", "=1.0.0")
        code, out = self.run_check("--skip-oads")
        self.assertEqual(code, 1, out)
        self.assertIn("Lite pin '=1.0.0' is incompatible", out)

    def test_empty_consumers_checks_no_local_consumer(self):
        self.consumer("Lite", "=1.0.0")
        self.consumer("spectx", "9")
        code, out = self.run_check(CONSUMERS="", OADS_REPOS="spectx")
        self.assertEqual(code, 0, out)
        self.assertNotIn("Lite", out)
        self.assertIn("(checked: oads/spectx; planned: none; skipped: none", out)

    def test_empty_oads_repos_checks_no_oads_repository(self):
        self.consumer("Lite", f"={VERSION}")
        code, out = self.run_check(OADS_REPOS="")
        self.assertEqual(code, 0, out)
        self.assertNotIn("oads/", out)

    def test_oads_repo_under_satellites_is_used(self):
        local = self.consumer("satellites/agent-data/spectx", "9")
        code, out = self.run_check(CONSUMERS="", OADS_REPOS="spectx")
        self.assertEqual(code, 0, out)
        self.assertIn(f"oads/spectx [local ({local})]", out)

    def test_sibling_checkout_wins_over_satellites(self):
        self.consumer("satellites/agent-data/spectx", "9")
        sibling = self.consumer("spectx", "9")
        _, out = self.run_check(CONSUMERS="", OADS_REPOS="spectx")
        self.assertIn(f"[local ({sibling})]", out)

    def test_linked_worktree_searches_next_to_the_main_checkout(self):
        self.consumer("Lite", f"={VERSION}")
        self.consumer("satellites/agent-data/spectx", "9")
        git(self.proxy, "init", "-q")
        git(self.proxy, "add", "-A")
        git(self.proxy, "commit", "-q", "-m", "x")
        topic = self.root / "worktrees" / "proxy" / "topic"
        git(self.proxy, "worktree", "add", "-q", "--detach", str(topic))
        code, out = self.run_check(checkout=topic, OADS_REPOS="spectx")
        self.assertEqual(code, 0, out)
        self.assertIn(f"heliosdb-proxy {VERSION} at {topic} ", out)
        self.assertIn("(checked: Lite oads/spectx; planned: none; skipped: none", out)

    def test_explicit_hdb_wins(self):
        elsewhere = self.root / "elsewhere"
        self.consumer("Lite", "=1.0.0")
        self.consumer("elsewhere/Lite", f"={VERSION}")
        code, out = self.run_check("--skip-oads", HDB=str(elsewhere))
        self.assertEqual(code, 0, out)

    def test_nothing_checked_is_a_failure(self):
        code, out = self.run_check(OADS_REPOS="spectx")
        self.assertEqual(code, 1, out)
        self.assertIn("no consumer was checked (skipped: Lite oads/spectx)", out)
        self.assertNotIn("PASS", out)

    def test_repository_to_clone_is_planned_not_checked(self):
        code, out = self.run_check(CONSUMERS="", OADS_REPOS="spectx", OADS_FETCH="1")
        self.assertEqual(code, 0, out)
        self.assertIn("(checked: none; planned: oads/spectx; skipped: none", out)

    def test_path_dependency_without_a_version(self):
        self.consumer("Lite", manifest='[dependencies]\nheliosdb-proxy = { path = "../P" }\n')
        code, out = self.run_check("--skip-oads")
        self.assertEqual(code, 0, out)
        self.assertIn("pins '<none>' [none] via path ../P in Cargo.toml", out)

    @unittest.skipUnless(has_toml_parser(), "needs Python 3.11+")
    def test_dependency_table_and_workspace_member_are_read(self):
        self.consumer("Lite", manifest='[dependencies.heliosdb-proxy]\nversion = "=1.0.0"\n')
        spectx = self.consumer("spectx", manifest='[workspace]\nmembers = ["crates/*"]\n')
        self.consumer("spectx/crates/core", "=2.0.0")
        code, out = self.run_check(OADS_REPOS="spectx")
        self.assertEqual(code, 1, out)
        self.assertIn("Lite pin '=1.0.0' is incompatible", out)
        self.assertIn(f"oads/spectx [local ({spectx})] pins '=2.0.0'", out)

    def test_one_line_dependency_is_read_without_a_toml_parser(self):
        (self.root / "tomllib.py").write_text("raise ImportError('as before Python 3.11')\n")
        self.consumer("Lite", manifest='[dependencies]\nheliosdb-proxy = { version = "=1.0.0" }\n')
        code, out = self.run_check("--skip-oads", PYTHONPATH=str(self.root))
        self.assertEqual(code, 1, out)
        self.assertIn("Lite pin '=1.0.0' is incompatible", out)

    def test_help_prints_the_whole_header(self):
        code, out = self.run_check("--help")
        self.assertEqual(code, 0, out)
        self.assertTrue(out.startswith("Release-time downstream consumer"), out)
        self.assertIn("when no consumer was checked at all.", out)
        self.assertNotIn("set -uo pipefail", out)


class Compiled(Portfolio):
    """The real mode, with the stub cargo."""

    def setUp(self):
        super().setUp()
        cargo = self.root / "bin" / "cargo"
        cargo.parent.mkdir()
        cargo.write_text(STUB_CARGO)
        cargo.chmod(0o755)
        self.log = self.root / "cargo.log"
        self.patch = ["--config", f'patch.crates-io.heliosdb-proxy.path="{self.proxy}"']

    def repository(self, rel, *copies, **kwargs):
        """A committed consumer with a Cargo.lock that names these copies of heliosdb-proxy."""
        path = self.consumer(rel, **kwargs)
        (path / "Cargo.lock").write_text(lock_file(*copies))
        git(path, "init", "-q")
        git(path, "add", "-A")
        git(path, "commit", "-q", "-m", "x")
        return path

    def run_check(self, *args, **env):
        path = f"{self.root / 'bin'}:{os.environ['PATH']}"
        env = {"PATH": path, "STUB_LOG": str(self.log), "NO_LOCK": "1", "CONSUMERS": "",
               "OADS_REPOS": "", "OADS_FETCH": "0", **env}
        return self.run_script(*args, **env)

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()]

    def test_locked_consumer_is_compiled_with_this_checkout(self):
        spectx = self.repository("spectx", ("9.1.0", REGISTRY), pin="9.1.0")
        code, out = self.run_check(OADS_REPOS="spectx")
        self.assertEqual(code, 0, out)
        self.assertIn(f"oads/spectx — PASS (compiled with {VERSION} from {self.proxy})", out)
        self.assertIn("(checked: oads/spectx; skipped: none)", out)
        self.assertEqual(self.calls(), [
            ["update", *self.patch, "heliosdb-proxy@9.1.0", "--precise", VERSION],
            ["check", "--locked", *self.patch, "--workspace"],
            ["metadata", "--locked", "--format-version", "1", *self.patch],
        ])
        self.assertEqual(git(spectx, "status", "--porcelain"), "", "the sibling was written to")

    def test_unused_patch_fails(self):
        self.repository("spectx", ("9.1.0", REGISTRY), pin="9.1.0")
        code, out = self.run_check(OADS_REPOS="spectx", STUB_KEEP="9.1.0")
        self.assertEqual(code, 1, out)
        self.assertIn(f"9.1.0 from {REGISTRY} (needed by app)", out)
        self.assertNotIn("PASS", out)

    def test_second_version_in_the_graph_fails(self):
        self.repository("trusttags", ("8.0.0", REGISTRY), ("9.1.0", REGISTRY), pin="9.1.0")
        code, out = self.run_check(OADS_REPOS="trusttags", STUB_KEEP="8.0.0")
        self.assertEqual(code, 1, out)
        self.assertIn(f"8.0.0 from {REGISTRY}", out)
        self.assertNotIn("9.1.0 from", out)
        self.assertNotIn("PASS", out)

    def test_compile_failure_fails_and_shows_the_error(self):
        self.repository("spectx", ("9.1.0", REGISTRY), pin="9.1.0")
        code, out = self.run_check(OADS_REPOS="spectx", STUB_CHECK="fail")
        self.assertEqual(code, 1, out)
        self.assertIn(f"oads/spectx does not compile against Proxy {VERSION}", out)
        self.assertIn("missing field `tags`", out)

    def test_git_source_of_another_dependency_is_patched_too(self):
        source = "git+https://example.invalid/proxy.git?tag=v9.1.0#0123abc"
        self.repository("spectx", ("9.1.0", source), pin="9.1.0")
        code, out = self.run_check(OADS_REPOS="spectx")
        self.assertEqual(code, 0, out)
        patch = f'patch."https://example.invalid/proxy.git".heliosdb-proxy.path="{self.proxy}"'
        self.assertIn(patch, self.calls()[1])

    def test_path_dependency_is_pointed_at_this_checkout(self):
        manifest = f'[dependencies]\nheliosdb-proxy = {{ version = "={VERSION}", path = "../P" }}\n'
        lite = self.repository("Lite", ("9.0.0", None), manifest=manifest)
        code, out = self.run_check(CONSUMERS="Lite:ha-proxy")
        self.assertEqual(code, 0, out)
        self.assertIn(f"Lite — PASS (compiled with {VERSION} from {self.proxy})", out)
        # The lock names 9.0.0, so --locked could not have succeeded.
        self.assertEqual(self.calls()[0], ["check", *self.patch, "--features", "ha-proxy"])
        self.assertEqual(git(lite, "status", "--porcelain"), "", "the sibling was written to")

    def test_apply_rewrites_the_pin_in_the_checkout(self):
        lite = self.repository("Lite", ("9.1.0", REGISTRY), pin="=9.1.0")
        code, out = self.run_check("--apply", CONSUMERS="Lite:ha-proxy")
        self.assertEqual(code, 0, out)
        self.assertIn(f'heliosdb-proxy = "={VERSION}"', (lite / "Cargo.toml").read_text())
        self.assertEqual(git(lite, "status", "--porcelain").split(), ["M", "Cargo.toml"])

    def test_repository_without_the_dependency(self):
        self.repository("standards", manifest='[workspace]\nmembers = []\n')
        code, out = self.run_check(OADS_REPOS="standards")
        self.assertEqual(code, 0, out)
        self.assertIn("oads/standards — PASS (no heliosdb-proxy in its crate graph)", out)
        self.assertEqual(self.calls()[0], ["check", "--locked", "--workspace"])


if __name__ == "__main__":
    unittest.main()
