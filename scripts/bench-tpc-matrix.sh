#!/usr/bin/env bash
# Row 16 — `thread_per_core` 3-arm benchmark matrix harness & 4.0-default evaluator.
#
# Measures a single proxy binary across three runtime arms at equal configured
# worker thread counts, over 16..128 clients, simple + prepared protocols, and
# both PostgreSQL 18.4 (`pg`) and HeliosDB-Nano (`nano`):
#
#   Arm 1 (baseline):   ws_equal     — mode="work_stealing",   workers=$WORKERS
#   Arm 2 (candidate):  tpc_pinned   — mode="thread_per_core", workers=$WORKERS, pin_cores=true
#   Arm 3 (ablation):   tpc_unpinned — mode="thread_per_core", workers=$WORKERS, pin_cores=false
#                       (or ARM3_MODE=ws_auto for uncapped work_stealing reference)
#
# Decision rule (Row 16):
#   - Exit 0 (PROMOTE_DEFAULT): valid equal-thread run across every required
#     backend & protocol, NO cell worse than BUDGET_PCT (default 3.0%) in TPS
#     or p99, AND both median and mean TPS delta of `tpc_pinned` vs `ws_equal`
#     are >= +MIN_GAIN_PCT (default +10.0%) across every required backend.
#   - Exit 1 (KEEP_WORK_STEALING): valid measurement, but either gain is below
#     +MIN_GAIN_PCT or at least one cell regressed beyond BUDGET_PCT.
#   - Exit 2 (INVALID): missing/malformed archive, thread-count mismatch or
#     unrecorded worker count, underlying gate INVALID, or bad arguments.
#
# Usage:
#   scripts/bench-tpc-matrix.sh <proxy-binary> <label>
#   scripts/bench-tpc-matrix.sh --dry-run <proxy-binary> <label>
#   scripts/bench-tpc-matrix.sh --eval-only <matrix-archive-dir>
#
# Running live benchmarks requires explicit owner approval per CLAUDE.md
# Resource Constraints; use --dry-run or --eval-only for offline checks.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/temp.sh
. "$HERE/lib/temp.sh"
trap hdb_cleanup_tmp EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

MODE="run"
case "${1:-}" in
  --dry-run)
    MODE="dry-run"
    shift
    ;;
  --eval-only)
    MODE="eval-only"
    shift
    ;;
  -h|--help)
    sed -n '2,32p' "${BASH_SOURCE[0]}"
    exit 0
    ;;
esac

WORKERS="${WORKERS:-4}"
CLIENTS="${CLIENTS:-16 32 64 128}"
BACKENDS="${BACKENDS:-pg nano}"
PROTOCOLS="${PROTOCOLS:-simple prepared}"
MODES="${MODES:-session transaction}"
PASSES="${PASSES:-4}"
ORDER="${ORDER:-alternate}"
DUR="${DUR:-12}"
BUDGET_PCT="${BUDGET_PCT:-3.0}"
MIN_GAIN_PCT="${MIN_GAIN_PCT:-10.0}"
ARM3_MODE="${ARM3_MODE:-tpc_unpinned}"
BASELINE_ROOT="${BASELINE_ROOT:-${HELIOS_SPRINT:-$HOME/HDB/sprint}/baselines/proxy}"

validate_inputs() {
  [[ "$WORKERS" =~ ^[1-9][0-9]*$ ]] \
    || { echo "FATAL: WORKERS must be a positive integer (got '$WORKERS')" >&2; exit 2; }
  [[ "$PASSES" =~ ^[1-9][0-9]*$ ]] \
    || { echo "FATAL: PASSES must be a positive integer (got '$PASSES')" >&2; exit 2; }
  [[ "$DUR" =~ ^[1-9][0-9]*$ ]] \
    || { echo "FATAL: DUR must be a positive integer (got '$DUR')" >&2; exit 2; }
  case "$ORDER" in fixed|alternate) ;; *) echo "FATAL: ORDER must be fixed or alternate" >&2; exit 2 ;; esac
  case "$ARM3_MODE" in tpc_unpinned|ws_auto) ;; *) echo "FATAL: ARM3_MODE must be tpc_unpinned or ws_auto" >&2; exit 2 ;; esac
  [[ "$CLIENTS" =~ ^[0-9\ ]+$ ]] \
    || { echo "FATAL: CLIENTS must be space-separated integers" >&2; exit 2; }
  for c in $CLIENTS; do
    [ "$c" -ge 1 ] || { echo "FATAL: client count must be >= 1 (got '$c')" >&2; exit 2; }
  done
  for bk in $BACKENDS; do
    case "$bk" in pg|nano) ;; *) echo "FATAL: unknown backend '$bk' (expected pg or nano)" >&2; exit 2 ;; esac
  done
  for proto in $PROTOCOLS; do
    case "$proto" in simple|extended|prepared) ;; *) echo "FATAL: unknown protocol '$proto'" >&2; exit 2 ;; esac
  done
  for pct_var in BUDGET_PCT MIN_GAIN_PCT; do
    [[ "${!pct_var}" =~ ^[0-9]+([.][0-9]+)?$ ]] \
      || { echo "FATAL: $pct_var must be a non-negative number (got '${!pct_var}')" >&2; exit 2; }
  done
}

evaluate_matrix() {
  local matrix_dir="$1"
  python3 - "$matrix_dir" "$WORKERS" "$BACKENDS" "$PROTOCOLS" "$BUDGET_PCT" "$MIN_GAIN_PCT" "$ARM3_MODE" <<'PY'
import json
import math
import os
import statistics
import sys
from datetime import datetime, timezone

matrix_dir = sys.argv[1]
expected_workers = int(sys.argv[2])
backends = sys.argv[3].split()
protocols = sys.argv[4].split()
budget_pct = float(sys.argv[5])
min_gain_pct = float(sys.argv[6])
arm3_mode = sys.argv[7]

arms_to_check = ["tpc_pinned", arm3_mode]
invalid_reasons = []
arm_summaries = {}


def extract_effective_workers(arm_rec, is_tpc):
    """Return a set of observed effective worker counts across proxy modes, or None if missing."""
    modes = (arm_rec or {}).get("modes")
    if not isinstance(modes, dict) or not modes:
        return None
    observed = set()
    for mode_name, info in modes.items():
        if not isinstance(info, dict):
            return None
        reported = info.get("reported_workers")
        threads = info.get("threads") or {}
        if isinstance(reported, int) and reported > 0:
            observed.add(reported)
        else:
            key = "per_core" if is_tpc else "tokio"
            val = threads.get(key)
            if isinstance(val, int) and val > 0:
                observed.add(val)
            else:
                return None
    return observed


for arm in arms_to_check:
    is_tpc = arm.startswith("tpc_")
    require_equal_threads = (arm != "ws_auto")
    all_tps_deltas = []
    all_p99_deltas = []
    regressions = []
    by_backend = {}
    arm_invalid = []

    for bk in backends:
        bk_tps = []
        bk_p99 = []
        for proto in protocols:
            cell_dir = os.path.join(matrix_dir, f"{bk}-{proto}-{arm}")
            matches = []
            if os.path.isdir(cell_dir):
                for name in sorted(os.listdir(cell_dir)):
                    if name.endswith("-compare-summary.json"):
                        matches.append(os.path.join(cell_dir, name))
            if not matches:
                arm_invalid.append(f"{arm}/{bk}/{proto}: missing *-compare-summary.json in {cell_dir}")
                continue
            summary_path = matches[0]
            try:
                with open(summary_path) as fh:
                    data = json.load(fh)
            except (OSError, ValueError) as exc:
                arm_invalid.append(f"{arm}/{bk}/{proto}: unreadable summary ({exc})")
                continue

            if data.get("exit_code") == 2 or data.get("invalid"):
                arm_invalid.append(
                    f"{arm}/{bk}/{proto}: underlying compare-usertp INVALID: {data.get('invalid')}"
                )
                continue

            rec_arms = (data.get("record") or {}).get("arms") or {}
            base_workers = extract_effective_workers(rec_arms.get("base"), is_tpc=False)
            cand_workers = extract_effective_workers(rec_arms.get(data.get("cand_label", "cand")), is_tpc=is_tpc)

            if base_workers is None:
                arm_invalid.append(f"{arm}/{bk}/{proto}: base worker thread count not recorded")
            elif base_workers != {expected_workers}:
                arm_invalid.append(
                    f"{arm}/{bk}/{proto}: base recorded workers {sorted(base_workers)} != expected {expected_workers}"
                )

            if cand_workers is None:
                arm_invalid.append(f"{arm}/{bk}/{proto}: candidate worker thread count not recorded")
            elif require_equal_threads and cand_workers != {expected_workers}:
                arm_invalid.append(
                    f"{arm}/{bk}/{proto}: candidate recorded workers {sorted(cand_workers)} != expected {expected_workers}"
                )

            cells = data.get("cells") or []
            proxy_cells = [c for c in cells if c.get("gated", True) and c.get("mode") != "direct"]
            if not proxy_cells:
                arm_invalid.append(f"{arm}/{bk}/{proto}: no gated proxy cells found")
                continue

            for c in proxy_cells:
                if c.get("verdict") == "INVALID":
                    arm_invalid.append(
                        f"{arm}/{bk}/{proto}: cell {c.get('mode')}/{c.get('clients')}/{c.get('workload')} is INVALID"
                    )
                    continue
                dt = c.get("tps_delta_pct")
                dp = c.get("p99_delta_pct")
                if not (isinstance(dt, (int, float)) and math.isfinite(dt)):
                    arm_invalid.append(f"{arm}/{bk}/{proto}: missing finite tps_delta_pct in cell {c}")
                    continue
                if not (isinstance(dp, (int, float)) and math.isfinite(dp)):
                    arm_invalid.append(f"{arm}/{bk}/{proto}: missing finite p99_delta_pct in cell {c}")
                    continue
                all_tps_deltas.append(dt)
                all_p99_deltas.append(dp)
                bk_tps.append(dt)
                bk_p99.append(dp)

                failed = c.get("failed_txns_cand", 0) or 0
                if dt < -budget_pct or dp > budget_pct or failed > 0 or c.get("verdict") == "FAIL":
                    regressions.append({
                        "backend": bk,
                        "protocol": proto,
                        "mode": c.get("mode"),
                        "clients": c.get("clients"),
                        "workload": c.get("workload"),
                        "tps_delta_pct": dt,
                        "p99_delta_pct": dp,
                        "failed_txns_cand": failed,
                        "verdict": c.get("verdict"),
                    })

        by_backend[bk] = {
            "cells": len(bk_tps),
            "tps_delta_mean_pct": statistics.fmean(bk_tps) if bk_tps else None,
            "tps_delta_median_pct": statistics.median(bk_tps) if bk_tps else None,
            "worst_tps_delta_pct": min(bk_tps) if bk_tps else None,
            "worst_p99_delta_pct": max(bk_p99) if bk_p99 else None,
        }

    if arm_invalid:
        invalid_reasons.extend(arm_invalid)

    arm_summaries[arm] = {
        "expected_workers": expected_workers if require_equal_threads else "auto",
        "cells": len(all_tps_deltas),
        "tps_delta_mean_pct": statistics.fmean(all_tps_deltas) if all_tps_deltas else None,
        "tps_delta_median_pct": statistics.median(all_tps_deltas) if all_tps_deltas else None,
        "worst_tps_delta_pct": min(all_tps_deltas) if all_tps_deltas else None,
        "worst_p99_delta_pct": max(all_p99_deltas) if all_p99_deltas else None,
        "regressions": regressions,
        "by_backend": by_backend,
        "invalid": arm_invalid,
    }

primary = arm_summaries["tpc_pinned"]
if invalid_reasons:
    verdict = "INVALID"
    exit_code = 2
else:
    backend_gains_ok = all(
        (primary["by_backend"][bk]["tps_delta_mean_pct"] is not None
         and primary["by_backend"][bk]["tps_delta_median_pct"] is not None
         and primary["by_backend"][bk]["tps_delta_mean_pct"] >= min_gain_pct
         and primary["by_backend"][bk]["tps_delta_median_pct"] >= min_gain_pct)
        for bk in backends
    )
    if not primary["regressions"] and backend_gains_ok:
        verdict = "PROMOTE_DEFAULT"
        exit_code = 0
    else:
        verdict = "KEEP_WORK_STEALING"
        exit_code = 1

summary = {
    "generated_at": datetime.now(timezone.utc).isoformat(),
    "matrix_dir": matrix_dir,
    "expected_workers": expected_workers,
    "backends": backends,
    "protocols": protocols,
    "budget_pct": budget_pct,
    "min_gain_pct": min_gain_pct,
    "arms": arm_summaries,
    "invalid": invalid_reasons,
    "verdict": verdict,
    "exit_code": exit_code,
}

out_path = os.path.join(matrix_dir, "tpc-matrix-summary.json")
os.makedirs(matrix_dir, exist_ok=True)
with open(out_path, "w") as fh:
    json.dump(summary, fh, indent=2)
    fh.write("\n")

print(f"Row 16 TPC Matrix Verdict: {verdict} (workers={expected_workers}, budget={budget_pct:g}%, min_gain=+{min_gain_pct:g}%)")
for arm, s in arm_summaries.items():
    mean_s = f"{s['tps_delta_mean_pct']:+.2f}%" if s["tps_delta_mean_pct"] is not None else "n/a"
    med_s = f"{s['tps_delta_median_pct']:+.2f}%" if s["tps_delta_median_pct"] is not None else "n/a"
    wtps_s = f"{s['worst_tps_delta_pct']:+.2f}%" if s["worst_tps_delta_pct"] is not None else "n/a"
    wp99_s = f"{s['worst_p99_delta_pct']:+.2f}%" if s["worst_p99_delta_pct"] is not None else "n/a"
    print(f"  arm={arm:14s} cells={s['cells']:3d} mean_tps={mean_s:>8s} med_tps={med_s:>8s} worst_tps={wtps_s:>8s} worst_p99={wp99_s:>8s} regressions={len(s['regressions'])}")
if invalid_reasons:
    for r in invalid_reasons:
        print(f"INVALID: {r}", file=sys.stderr)
print(f"wrote {out_path}")
sys.exit(exit_code)
PY
}

validate_inputs

if [ "$MODE" = "eval-only" ]; then
  MATRIX_DIR="${1:?usage: bench-tpc-matrix.sh --eval-only <matrix-archive-dir>}"
  [ -d "$MATRIX_DIR" ] || { echo "FATAL: archive dir '$MATRIX_DIR' does not exist" >&2; exit 2; }
  evaluate_matrix "$MATRIX_DIR"
  exit $?
fi

BIN="${1:?usage: bench-tpc-matrix.sh [--dry-run] <proxy-binary> <label>}"
LABEL="${2:?usage: bench-tpc-matrix.sh [--dry-run] <proxy-binary> <label>}"
OUT="${OUT:-$BASELINE_ROOT/$LABEL/tpc-matrix}"

WS_EQUAL_TOML="$(printf '[runtime]\nmode = "work_stealing"\nworkers = %s\npin_cores = false' "$WORKERS")"
TPC_PINNED_TOML="$(printf '[runtime]\nmode = "thread_per_core"\nworkers = %s\npin_cores = true\ndriver = "epoll"' "$WORKERS")"
TPC_UNPINNED_TOML="$(printf '[runtime]\nmode = "thread_per_core"\nworkers = %s\npin_cores = false\ndriver = "epoll"' "$WORKERS")"
WS_AUTO_TOML="$(printf '[runtime]\nmode = "work_stealing"\nworkers = 0\npin_cores = false')"

if [ "$MODE" = "dry-run" ]; then
  echo "== bench-tpc-matrix DRY-RUN (label=$LABEL) =="
  echo "binary=$BIN"
  echo "archive=$OUT"
  echo "WORKERS=$WORKERS CLIENTS=\"$CLIENTS\" BACKENDS=\"$BACKENDS\" PROTOCOLS=\"$PROTOCOLS\" MODES=\"$MODES\" PASSES=$PASSES ORDER=$ORDER DUR=$DUR"
  echo "thresholds: min_gain=+${MIN_GAIN_PCT}% TPS at equal threads, max_regression=${BUDGET_PCT}% TPS/p99"
  for bk in $BACKENDS; do
    for proto in $PROTOCOLS; do
      for arm in tpc_pinned "$ARM3_MODE"; do
        echo "  PLAN: bk=$bk proto=$proto base=ws_equal(workers=$WORKERS) vs cand=$arm out=$OUT/${bk}-${proto}-${arm}"
      done
    done
  done
  exit 0
fi

[ -x "$BIN" ] || { echo "FATAL: $BIN is not an executable file" >&2; exit 2; }
hdb_ensure_private_dir "$OUT"

echo "== bench-tpc-matrix($LABEL): 3-arm matrix (WORKERS=$WORKERS, CLIENTS=\"$CLIENTS\", BACKENDS=\"$BACKENDS\", PROTOCOLS=\"$PROTOCOLS\") =="
for bk in $BACKENDS; do
  for proto in $PROTOCOLS; do
    for arm in tpc_pinned "$ARM3_MODE"; do
      case "$arm" in
        tpc_pinned)
          cand_toml="$TPC_PINNED_TOML"
          cand_tokio="$WORKERS"
          ;;
        tpc_unpinned)
          cand_toml="$TPC_UNPINNED_TOML"
          cand_tokio="$WORKERS"
          ;;
        ws_auto)
          cand_toml="$WS_AUTO_TOML"
          cand_tokio="auto"
          ;;
      esac
      cell_label="${LABEL}-${bk}-${proto}-${arm}"
      cell_out="$OUT/${bk}-${proto}-${arm}"
      echo "-- matrix leg: bk=$bk proto=$proto arm=$arm ($cell_label) --"
      set +e
      OUT="$cell_out" \
      BK="$bk" \
      CLIENTS="$CLIENTS" \
      DUR="$DUR" \
      PASSES="$PASSES" \
      ORDER="$ORDER" \
      MODES="$MODES" \
      PGBENCH_PROTOCOL="$proto" \
      BUDGET_PCT="$BUDGET_PCT" \
      ALLOW_THREAD_MISMATCH=1 \
      BASE_TOKIO_WORKER_THREADS="$WORKERS" \
      CAND_TOKIO_WORKER_THREADS="$cand_tokio" \
      BASE_EXTRA_TOML="$WS_EQUAL_TOML" \
      CAND_EXTRA_TOML="$cand_toml" \
      bash "$HERE/perf-gate-userpath.sh" "$BIN" "$BIN" "$cell_label"
      leg_rc=$?
      set -e
      echo "leg $cell_label finished with exit $leg_rc"
    done
  done
done

evaluate_matrix "$OUT"
