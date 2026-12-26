#!/usr/bin/env bash
# Emit deterministic JSON and Markdown release manifests (config reference,
# compiled features, and embedded skill bundle) for a release tag or build.
#
# Usage:
#   scripts/release/emit-manifests.sh --out <dir> [--bin <heliosdb-proxy>]
#
# Output files in <dir> (byte-deterministic, sorted keys, no timestamps):
#   release-manifest.json
#   release-manifest.md
#   config-reference.json
#   config-reference.md
#   capabilities.json

set -euo pipefail

OUT_DIR=""
PROXY_BIN=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --out|-o)
            OUT_DIR="${2:-}"
            shift 2
            ;;
        --bin)
            PROXY_BIN="${2:-}"
            shift 2
            ;;
        -h|--help)
            sed -n '2,14p' "$0"
            exit 0
            ;;
        *)
            echo "error: unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

if [[ -z "$OUT_DIR" ]]; then
    echo "error: --out <dir> is required" >&2
    exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

mkdir -p "$OUT_DIR"

if [[ -n "$PROXY_BIN" ]]; then
    "$PROXY_BIN" manifest --out "$OUT_DIR"
else
    (
        cd "$REPO_ROOT"
        cargo run --locked --features all-features --bin heliosdb-proxy -- manifest --out "$OUT_DIR"
    )
fi

for f in \
    release-manifest.json \
    release-manifest.md \
    config-reference.json \
    config-reference.md \
    capabilities.json
do
    if [[ ! -s "${OUT_DIR}/${f}" ]]; then
        echo "error: expected manifest file missing or empty: ${OUT_DIR}/${f}" >&2
        exit 1
    fi
done

if command -v sha256sum >/dev/null 2>&1; then
    (
        cd "$OUT_DIR"
        sha256sum \
            release-manifest.json \
            release-manifest.md \
            config-reference.json \
            config-reference.md \
            capabilities.json
    )
fi
