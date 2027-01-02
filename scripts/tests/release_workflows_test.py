#!/usr/bin/env python3
"""Tests for the release workflows and what they publish (no network, no Docker).

Run: python3 scripts/tests/release_workflows_test.py
The shell steps are read from .github/workflows and run as they are, with stub gh and
docker commands first on PATH and a local repository in place of the Homebrew tap.
"""
import itertools
import json
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import textwrap
import types
import unittest

REPO = pathlib.Path(__file__).resolve().parents[2]
TAP = "https://x-access-token:token@github.com/HeliosDatabase/homebrew-tap.git"
STUBS = {
    "gh": '''case "$1" in
  api) printf '%s\\n' $PUBLISHED ;;
  release) for target in macos-aarch64 macos-x86_64 linux-x86_64 linux-aarch64; do
             echo "0123  heliosdb-proxy-$target.tar.gz"; done > dl/SHA256SUMS ;;
esac''',
    "docker": '''echo "$@" >> "$DOCKER_LOG"; [ "$1" != run ] || echo "$RUN_PRINTS"''',
}


def workflow(name):
    return (REPO / ".github/workflows" / f"{name}.yml").read_text()


def scripts(name, step=".*"):
    """The shell scripts of a workflow's steps with this name."""
    found = []
    for part in re.split(r"\n      - (?=name: )", workflow(name))[1:]:
        if re.match(f"name: {step}\n", part) and "        run: |\n" in part:
            lines = part.split("        run: |\n", 1)[1].splitlines()
            body = itertools.takewhile(lambda line: not line or line.startswith(" " * 10), lines)
            found.append(textwrap.dedent("\n".join(body)))
    return found


def _private_base_dir() -> pathlib.Path:
    os.umask(0o077)
    base = pathlib.Path(os.environ.get("HDB_TEST_TMPDIR") or pathlib.Path.home() / ".cache/wt-tmp")
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    return base


class Workflows(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp(prefix="rel-", dir=_private_base_dir()))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        (self.root / "bin").mkdir()
        for name, body in STUBS.items():
            (self.root / "bin" / name).write_text(f"#!/bin/sh\n{body}\n")
            (self.root / "bin" / name).chmod(0o755)
        self.log = self.root / "docker.log"

    def run_step(self, script, **env):
        """Returns (exit code, what it printed, what it wrote to GITHUB_OUTPUT)."""
        work = pathlib.Path(tempfile.mkdtemp(dir=self.root))
        self.log.write_text("")
        done = subprocess.run(
            ["bash", "-e", "-c", script],
            cwd=work,
            env={
                "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}",
                "HOME": str(self.root),
                "GITHUB_REPOSITORY": "o/r",
                "GITHUB_OUTPUT": str(work / "output"),
                "DOCKER_LOG": str(self.log),
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": f"url.{self.root / 'tap.git'}.insteadOf",
                "GIT_CONFIG_VALUE_0": TAP,
                **env,
            },
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=60,
        )
        output = work / "output"
        return done.returncode, done.stdout, output.read_text() if output.exists() else ""

    def test_only_release_tags_are_accepted(self):
        checks = {name: scripts(name, "Validate release tag") for name in ("release", "crates-io")}
        checks["docker"] = scripts("docker", "Resolve and validate release tag")
        self.assertEqual([len(found) for found in checks.values()], [3, 1, 1])
        for script in itertools.chain(*checks.values()):
            for tag, code in [("v3.5.0", 0), ("v3.5.0-rc.1", 0), ("3.5.0", 1), ("main", 1),
                              ("v3.5.0$(touch${IFS}run)", 1), ("v3.5.0\nv3.5.0", 1)]:
                self.assertEqual(self.run_step(script, TAG=tag, INPUT_TAG=tag)[0], code, tag)

    def test_a_tag_name_never_becomes_part_of_a_script(self):
        for name in ("release", "crates-io", "docker"):
            for script in scripts(name):
                self.assertNotRegex(script, r"\$\{\{\s*(inputs|github|env)\b")

    def test_floating_image_tags_never_move_back(self):
        script, = scripts("docker", "Move the floating tags")
        for tag, published, moved in [
            ("v3.5.1", "v3.5.0 v3.4.0", ["3.5", "latest"]),
            ("v3.4.1", "v3.5.0 v3.4.0", ["3.4"]),
            ("v3.5.0", "v3.5.0 v3.5.1", []),
            ("v3.1.0", "v3.10.0 v3.9.0 v3.1.0", ["3.1"]),
            ("v3.6.0-rc1", "v3.5.0", []),
        ]:
            with self.subTest(tag=tag):
                code, out, outputs = self.run_step(
                    script, RELEASE_TAG=tag, VERSION=tag[1:], IMAGE="i", DIGEST="sha256:d",
                    PUBLISHED=published)
                self.assertEqual(code, 0, out)
                self.assertEqual(
                    self.log.read_text().splitlines(),
                    [f"buildx imagetools create -t i:{name} i@sha256:d" for name in moved])
                self.assertEqual(outputs.splitlines()[1:-1], [f"i:{t}" for t in [tag[1:], *moved]])

    def test_the_pushed_image_runs_before_a_floating_tag_moves(self):
        name = "Run the pushed image on each platform"
        text = workflow("docker")
        self.assertLess(text.index(f"name: {name}"), text.index("name: Move the floating tags"))
        script, = scripts("docker", name)
        for version, prints, code in [
            ("3.5.0", "heliosdb-proxy 3.5.0", 0),
            ("3.5.0-rc1", "heliosdb-proxy 3.5.0", 0),
            ("3.5.0", "heliosdb-proxy 3.4.0", 1),
            ("3.5.0", "", 1),
        ]:
            with self.subTest(version=version, prints=prints):
                done = self.run_step(script, IMAGE="i@d", VERSION=version, RUN_PRINTS=prints)
                self.assertEqual(done[0], code, done[1])
        self.assertEqual(self.run_step(script, IMAGE="i@d", VERSION="3.5.0",
                                       RUN_PRINTS="heliosdb-proxy 3.5.0")[0], 0)
        self.assertEqual(re.findall(r"--platform (\S+) i@d --version", self.log.read_text()),
                         ["linux/amd64", "linux/arm64"])

    def test_the_main_image_runs_before_it_gets_a_tag(self):
        text = workflow("docker")
        self.assertLess(text.index("name: Run the pushed image\n"),
                        text.index("name: Export image digest"))
        script, = scripts("docker", "Run the pushed image")
        for prints, code in [("heliosdb-proxy 3.5.0", 0), ("heliosdb-proxy 3.4.0", 1), ("", 1)]:
            done = self.run_step(script, IMAGE="i@d", VERSION="3.5.0", RUN_PRINTS=prints)
            self.assertEqual(done[0], code, done[1])

    def test_the_files_of_a_complete_release_stay(self):
        script, = scripts("release", "Look for a complete release")
        script = "mkdir artifacts; touch artifacts/a.tar.gz artifacts/SHA256SUMS\n" + script
        for published, complete in [
            ("", "false"),
            ("a.tar.gz", "false"),
            ("SHA256SUMS a.tar.gz.sha256", "false"),
            ("SHA256SUMS a.tar.gz", "true"),
        ]:
            with self.subTest(published=published):
                code, out, outputs = self.run_step(script, RELEASE_TAG="v3.5.0", PUBLISHED=published)
                self.assertEqual((code, outputs), (0, f"complete={complete}\n"), out)
        create = workflow("release").split("- name: Create release\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("if: ${{ steps.files.outputs.complete == 'false' }}", create)
        self.assertIn("prerelease: ${{ contains(env.RELEASE_TAG, '-') }}", create)

    def test_the_latest_release_never_moves_back(self):
        script, = scripts("release", "Compare with the published releases")
        for tag, published, latest in [
            ("v3.5.0", "v3.4.0", "true"),
            ("v3.4.0", "v3.4.0 v3.5.0", "false"),
            ("v3.9.0", "v3.10.0", "false"),
            ("v3.6.0-rc1", "v3.5.0", "false"),
            ("v3.6.0-rc1", "", "false"),
        ]:
            code, out, outputs = self.run_step(script, RELEASE_TAG=tag, PUBLISHED=published)
            self.assertEqual((code, outputs), (0, f"latest={latest}\n"), out)
        self.assertIn("make_latest: ${{ steps.newest.outputs.latest }}", workflow("release"))

    def test_the_homebrew_formula_never_moves_back(self):
        script, = scripts("release", "Bump HeliosDatabase/homebrew-tap formula")
        tap = self.root / "tap.git"
        subprocess.run(["git", "init", "-q", "--bare", str(tap)], check=True)

        def formula_after(tag, published):
            code, out, _ = self.run_step(script, TAP_TOKEN="token", RELEASE_TAG=tag,
                                         PUBLISHED=published)
            self.assertEqual(code, 0, out)
            formula = subprocess.check_output(
                ["git", "--git-dir", str(tap), "show", "HEAD:Formula/heliosdb-proxy.rb"], text=True)
            return re.search(r'version "(.*)"', formula).group(1)

        self.assertEqual(formula_after("v3.5.0", "v3.4.0 v3.5.0"), "3.5.0")
        self.assertEqual(formula_after("v3.4.0", "v3.4.0 v3.5.0"), "3.5.0")
        self.assertEqual(formula_after("v3.5.1", "v3.5.0"), "3.5.1")

    def test_the_main_image_comes_from_main_only(self):
        text = workflow("docker")

        def jobs(event, ref, tag=None):
            names = {"event_name": event, "ref": ref}
            scope = {"github": types.SimpleNamespace(**names), "startsWith": str.startswith,
                     "inputs": types.SimpleNamespace(tag=tag)}
            conditions = re.findall(r"\n  (\S+):\n    name: .*\n    if: \$\{\{ (.*) \}\}\n", text)
            for operator, word in (("&&", " and "), ("||", " or "), ("!inputs", " not inputs")):
                conditions = [(job, text.replace(operator, word)) for job, text in conditions]
            return [job for job, condition in conditions if eval(condition, dict(scope))]

        release, source = ["docker-from-release"], ["docker-from-source-build"]
        self.assertEqual(jobs("push", "refs/heads/main"), source)
        self.assertEqual(jobs("push", "refs/tags/v3.5.0"), release)
        self.assertEqual(jobs("workflow_dispatch", "refs/heads/main", ""), source)
        self.assertEqual(jobs("workflow_dispatch", "refs/heads/main", "v3.5.0"), release)
        self.assertEqual(jobs("workflow_dispatch", "refs/heads/topic", ""), [])
        self.assertEqual(jobs("workflow_dispatch", "refs/tags/v3.5.0", ""), release)
        self.assertEqual(text.count(":sha-${"), 1, "one job writes :sha-<commit>")

    def test_the_mcp_manifest_matches_the_image_label(self):
        manifest = json.loads((REPO / "server.json").read_text())
        self.assertLessEqual(len(manifest["description"]), 100, "the limit of the MCP registry")
        label = f'io.modelcontextprotocol.server.name="{manifest["name"]}"'
        for name in ("Dockerfile", "Dockerfile.binary"):
            self.assertIn(label, (REPO / "docker" / name).read_text())

    def test_live_sharding_ha_workflow_covers_pg_nano_and_drivers(self):
        text = workflow("live-sharding-ha")
        for trigger in ("schedule:", "workflow_dispatch:", "release:"):
            self.assertIn(trigger, text)
        for script in scripts("live-sharding-ha"):
            self.assertNotRegex(script, r"\$\{\{\s*(inputs|github|env)\b")
        for required in (
            "sharding_battery",
            "sharding_auto_family_live",
            "row14_live_isolation",
            "commit_outcome_token",
            "sharding_wave2_handover",
            "sharding-nano-handover-soak.sh",
            "sharding-real-drivers.sh",
            "drivers-orm-matrix.sh",
            "heliosdb-nano:5.6.1",
            "postgres:18.4-bookworm",
        ):
            self.assertIn(required, text, f"live-sharding-ha.yml missing {required}")


if __name__ == "__main__":
    unittest.main()
