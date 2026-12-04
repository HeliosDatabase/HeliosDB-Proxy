#!/usr/bin/env python3
"""Offline SPDX license gate for heliosdb-proxy dependencies.

Runs `cargo metadata --format-version 1 --locked --offline`, evaluates every
third-party package's SPDX license expression (honoring `OR` / `AND` / parens)
against an explicit permissive allowlist, and fails non-zero if any dependency
has a missing/empty license without an approved exception or only offers
copyleft / non-permissive terms.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys

PERMISSIVE_LICENSES = {
    "MIT",
    "Apache-2.0",
    "Apache-2.0 WITH LLVM-exception",
    "BSD-2-Clause",
    "BSD-3-Clause",
    "ISC",
    "Zlib",
    "CC0-1.0",
    "CDLA-Permissive-2.0",
    "Unicode-3.0",
    "Unicode-DFS-2016",
    "0BSD",
    "BSL-1.0",
    "Unlicense",
    "OpenSSL",
    "NCSA",
}

# Packages that embed custom license-file notices verified permissive offline.
VERIFIED_LICENSE_FILES: dict[str, set[str]] = {}

TOKEN_RE = re.compile(r"\(|\)|\bOR\b|\bAND\b|[^()\s]+")


def tokenize(expr: str) -> list[str]:
    tokens: list[str] = []
    raw = TOKEN_RE.findall(expr.replace("/", " OR "))
    i = 0
    while i < len(raw):
        tok = raw[i]
        if (
            tok == "Apache-2.0"
            and i + 2 < len(raw)
            and raw[i + 1] == "WITH"
            and raw[i + 2] == "LLVM-exception"
        ):
            tokens.append("Apache-2.0 WITH LLVM-exception")
            i += 3
            continue
        tokens.append(tok)
        i += 1
    return tokens


def eval_spdx(expr: str) -> bool:
    tokens = tokenize(expr)
    if not tokens:
        return False
    pos = 0

    def parse_or() -> bool:
        nonlocal pos
        val = parse_and()
        while pos < len(tokens) and tokens[pos] == "OR":
            pos += 1
            rhs = parse_and()
            val = val or rhs
        return val

    def parse_and() -> bool:
        nonlocal pos
        val = parse_atom()
        while pos < len(tokens) and tokens[pos] == "AND":
            pos += 1
            rhs = parse_atom()
            val = val and rhs
        return val

    def parse_atom() -> bool:
        nonlocal pos
        if pos >= len(tokens):
            return False
        tok = tokens[pos]
        pos += 1
        if tok == "(":
            inner = parse_or()
            if pos < len(tokens) and tokens[pos] == ")":
                pos += 1
            return inner
        return tok in PERMISSIVE_LICENSES

    ok = parse_or()
    return ok and pos == len(tokens)


def main() -> int:
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    cargo_bin = shutil.which("cargo") or os.path.expanduser("~/.cargo/bin/cargo")
    cmd = [cargo_bin, "metadata", "--format-version", "1", "--locked", "--offline"]
    res = subprocess.run(
        cmd, cwd=repo_root, capture_output=True, text=True, check=False
    )
    if res.returncode != 0:
        print(f"ERROR: {' '.join(cmd)} failed: {res.stderr}", file=sys.stderr)
        return 2

    meta = json.loads(res.stdout)
    failures: list[str] = []
    checked = 0

    for pkg in meta.get("packages", []):
        if pkg.get("source") is None:
            # Workspace / path root crate
            continue
        checked += 1
        name = pkg["name"]
        ver = pkg["version"]
        lic = (pkg.get("license") or "").strip()
        if lic:
            if not eval_spdx(lic):
                failures.append(f"{name} {ver}: unsupported license {lic!r}")
        else:
            lic_file = (pkg.get("license_file") or "").strip()
            allowed_files = VERIFIED_LICENSE_FILES.get(name, set())
            if lic_file not in allowed_files:
                failures.append(
                    f"{name} {ver}: missing SPDX license field (license_file={lic_file!r})"
                )

    if failures:
        print("LICENSE GATE FAILED:", file=sys.stderr)
        for item in failures:
            print(f"  - {item}", file=sys.stderr)
        return 1

    print(f"LICENSE GATE PASS: {checked} third-party crates verified offline.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
