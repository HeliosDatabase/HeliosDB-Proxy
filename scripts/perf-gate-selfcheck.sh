#!/usr/bin/env bash
# Can the user-path gate judge on this host, against this backend? Two runs of
# scripts/perf-gate-userpath.sh with one proxy binary on both sides:
#
#   1. <label>-same     nothing differs: every cell must stay within SAME_PCT, in
#                       both directions. If not, the noise is too large for the
#                       budget, and a pass or a failure of the gate says little.
#   2. <label>-planted  the candidate is held still for PLANT_PCT of the time: the
#                       gate must fail, by the TPS of at least one cell of each
#                       workload in PLANT_WORKLOADS. If not, it would also miss a
#                       real regression of that size. A cell counts only when the
#                       share it was really held still for is within a quarter of
#                       PLANT_PCT: finding a much larger loss proves nothing.
#
# Run it once per backend before the first gate of a cycle, and again after a
# change of the host or of the harness. How the slowdown is made, and why that way:
# scripts/regress/slow-process.py.
#
# Usage: scripts/perf-gate-selfcheck.sh <binary> <label>
#
# Exit code: 0 the gate can judge; 1 it cannot, one of the two did not hold;
# 2 INVALID, a run gave no verdict. The result is printed and kept as
# $OUT/<label>-selfcheck.txt.
#
# Env: every variable of perf-gate-userpath.sh (BK=nano, PGBENCH_PROTOCOL, CLIENTS,
# DUR, NO_LOCK, ...), with these differences:
#   SAME_PCT         limit for identical binaries, percent  (default 2)
#   PLANT_PCT        planted slowdown, percent of the time  (default 5)
#   PLANT_WORKLOADS  cells to slow down                      (default "read committed_write";
#                    reads and writes are separate cells, so one run shows both)
#   BUDGET_PCT       budget of the second run                (default 3.0)
#   ORDER, PASSES    default alternate and 4, so that neither side always measures
#                    on the backend state the other one left
#   OUT              archive directory of both runs
#                    (default $BASELINE_ROOT/<label>/selfcheck)
#   GATE_SCOPE, EXPECT_SAME, ALLOW_THREAD_MISMATCH, CAND_PLANT_PCT and the settings for one arm only
#   (BASE_*, CAND_*) are set by this script or ignored.
#
# It takes twice as long as one gate run with the same settings and needs the same
# approval (CLAUDE.md, Resource Constraints).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN="${1:?usage: perf-gate-selfcheck.sh <binary> <label>}"
LABEL="${2:?usage: perf-gate-selfcheck.sh <binary> <label>}"
umask 077

SAME_PCT="${SAME_PCT:-2}"
PLANT_PCT="${PLANT_PCT:-5}"
PLANT_WORKLOADS="${PLANT_WORKLOADS:-read committed_write}"
BUDGET_PCT="${BUDGET_PCT:-3.0}"
BASELINE_ROOT="${BASELINE_ROOT:-${HELIOS_SPRINT:-$HOME/HDB/sprint}/baselines/proxy}"
OUT="${OUT:-$BASELINE_ROOT/$LABEL/selfcheck}"
ORDER="${ORDER:-alternate}"
PASSES="${PASSES:-4}"
# Checked here, or a typo would show only after the first of the two runs.
for name in SAME_PCT PLANT_PCT BUDGET_PCT; do
  [[ "${!name}" =~ ^[0-9]{1,2}([.][0-9]+)?$ ]] \
    || { echo "FATAL: $name must be a number of percent, from 0 to under 100" >&2; exit 2; }
done
for w in $PLANT_WORKLOADS; do
  case "$w" in read|committed_write) ;; *) echo "FATAL: PLANT_WORKLOADS knows read and committed_write, not $w" >&2; exit 2;; esac
done
[[ "$PLANT_PCT" =~ [1-9] ]] || { echo "FATAL: PLANT_PCT must be above 0" >&2; exit 2; }
[ -n "${PLANT_WORKLOADS// /}" ] || { echo "FATAL: PLANT_WORKLOADS names no workload" >&2; exit 2; }
export OUT ORDER PASSES PLANT_WORKLOADS
export GATE_SCOPE=all ALLOW_THREAD_MISMATCH=0
# Both arms are alike here but for the slowdown.
unset JSON_OUT BASE_EXTRA_TOML CAND_EXTRA_TOML BASE_TOKIO_WORKER_THREADS CAND_TOKIO_WORKER_THREADS
mkdir -p "$OUT"
RESULT="$OUT/$LABEL-selfcheck.txt"
[ ! -e "$RESULT" ] || { echo "FATAL: label $LABEL was used before ($RESULT exists); choose another label" >&2; exit 2; }

say(){ printf '%s\n' "$*" | tee -a "$RESULT"; }
gate(){ bash "$HERE/perf-gate-userpath.sh" "$BIN" "$BIN" "$@"; }

say "self-check $LABEL: identical binaries within $SAME_PCT%, then a planted slowdown of $PLANT_PCT% in: $PLANT_WORKLOADS (budget $BUDGET_PCT%)"

status=0
EXPECT_SAME=1 CAND_PLANT_PCT=0 BUDGET_PCT="$SAME_PCT" gate "$LABEL-same" || status=$?
case "$status" in
  0) say "1. identical binaries: every cell within $SAME_PCT%" ;;
  1) say "1. identical binaries differ by more than $SAME_PCT%: this host, or this length of run, cannot support the gate"
     say "SELF-CHECK FAIL (see $LABEL-same-compare.txt; more PASSES or a longer DUR reduce the noise)"
     exit 1 ;;
  *) say "SELF-CHECK INVALID: the run with identical binaries gave no verdict (exit $status)"
     exit 2 ;;
esac

status=0
EXPECT_SAME=0 CAND_PLANT_PCT="$PLANT_PCT" BUDGET_PCT="$BUDGET_PCT" gate "$LABEL-planted" || status=$?
case "$status" in
  0|1) ;;
  *) say "SELF-CHECK INVALID: the run with the planted slowdown gave no verdict (exit $status)"
     exit 2 ;;
esac

# Per slowed cell: what was asked for, what the process got, what the gate saw.
# A cell counts as found by its TPS: p99 alone can move by chance.
status=0
report="$(python3 - "$OUT/$LABEL-planted-compare-summary.json" "$PLANT_PCT" "$PLANT_WORKLOADS" <<'PY'
import json, sys

TOLERANCE = 0.25  # of the share asked for, see the header of this script
path, asked, workloads = sys.argv[1], sys.argv[2], sys.argv[3].split()
with open(path) as fh:
    summary = json.load(fh)


def cell(c):
    return c["mode"], c["clients"], c["workload"]


def signed(v):
    return "n/a" if v is None else f"{v:+.1f}%"


flagged = {cell(f) for f in summary["gated_failures"] if "tps" in f["reasons"]}
found = {w: 0 for w in workloads}
missed = off = 0
for c in summary["cells"]:
    if not c["gated"] or c["workload"] not in found:
        continue
    held = c["planted_pct"]
    as_asked = held is not None and abs(held - float(asked)) <= TOLERANCE * float(asked)
    hit = cell(c) in flagged
    found[c["workload"]] += hit and as_asked
    missed += not hit
    off += not as_asked
    print(f"   {c['mode']} clients={c['clients']} {c['workload']}: asked {asked}%, held still "
          f"{held}%, tps {signed(c['tps_delta_pct'])}, p99 {signed(c['p99_delta_pct'])}: "
          f"{'found' if hit else 'MISSED'}{'' if as_asked else ', not counted'}")
if missed:
    print(f"   warning: {missed} slowed cell(s) stayed within the budget; the gate has no margin there")
if off:
    print(f"   warning: {off} cell(s) were not held still for the share asked for and prove nothing")
blind = [w for w, n in found.items() if n == 0]
if blind:
    print(f"   no cell was found for: {', '.join(blind)}")
sys.exit(1 if blind or summary["exit_code"] != 1 else 0)
PY
)" || status=$?
say "2. planted slowdown of $PLANT_PCT%:"
say "$report"
if [ "$status" != 0 ]; then
  say "SELF-CHECK FAIL: the gate does not see a slowdown of $PLANT_PCT% (see $LABEL-planted-compare.txt)"
  exit 1
fi
say "SELF-CHECK PASS (archive: $OUT)"
