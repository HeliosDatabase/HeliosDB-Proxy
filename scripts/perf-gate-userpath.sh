#!/usr/bin/env bash
# User-path performance gate: base proxy binary vs candidate, interleaved passes
# of the live-backend harness. Every proxy-mode cell, reads included, is gated in
# TPS and p99 against a budget. This is the MANDATORY gate (CLAUDE.md gate 3,
# CONTRIBUTING.md "Releasing") for changes that touch the src/server/ relay paths,
# src/journal_capture.rs, src/transaction_journal.rs, or src/pool/, and for
# every release. Criterion (scripts/bench-gate.sh) stays the gate for
# microbenchmarks; it runs one task per lock and cannot see the scheduler
# convoys that only show up under concurrent write load on a live backend —
# that is exactly how the regression of 2026-09-21 (Criterion +2.97%, this
# harness -40% committed TPS at 16 clients, fixed in 8f412dc) got through.
#
# Usage: scripts/perf-gate-userpath.sh <base-binary> <cand-binary> <label>
#
# Exit code: 0 pass; 1 the candidate is slower than the budget allows, collapsed
# or had failed transactions; 2 INVALID, which is never a pass: a pass or a cell
# is missing or malformed, the base itself collapsed, the arms ran under
# different conditions, or the run could not start. Rules: compare-usertp.py.
#
# A label is used once per archive directory. <label>-compare-summary.json is the
# record of the run: both binaries (sha256, version), both proxy configurations,
# threads and runtime variables of each arm, CPUs, load average around each pass,
# backend version. scripts/perf-gate-selfcheck.sh shows whether this gate can
# judge on this host and backend.
#
# Env (defaults match the item's acceptance run; do not raise CLIENTS beyond
# what CLAUDE.md's Resource Constraints allow):
#   CLIENTS       pgbench client counts to sweep      (default "16 64")
#   DUR            seconds per pgbench run              (default 12)
#   PASSES         interleaved base/cand pass count     (default 3)
#   ORDER          which arm runs first in each pass     (default fixed = base
#                  first every pass; alternate = base first in odd passes,
#                  cand first in even ones, so neither arm always runs on the
#                  backend state the other one left; use an even PASSES)
#   MODES          proxy pool modes to test             (default "session transaction")
#   PGOPTIONS      passed through to pgbench            (default "-c synchronous_commit=off")
#   PGBENCH_PROTOCOL  pgbench query protocol, -M (simple|extended|prepared;
#                  default unset = simple). extended/prepared measure the
#                  extended-protocol relay; use a distinct label per protocol
#   TR_MODE        the proxies' tr_mode                  (default unset = session;
#                  `transaction` exercises the in-session replay recording)
#   TR_ENABLED     enable or disable Transaction Replay on both arms
#                  (default true; diagnostic ablations may set false)
#   EXTRA_TOML     TOML appended to both proxies' config  (default empty; e.g. a
#                  `[multi_tenancy]` section for a capped run, both arms alike)
#   BUDGET_PCT     regression budget, TPS and p99        (default 3.0, see compare-usertp.py)
#   BK             pg (PostgreSQL 18.4) or nano (HeliosDB-Nano)  (default pg). Address
#                  and login: PG_BACKEND_*, NANO_BACKEND_* or
#                  REGRESS_BACKEND=host:port:user:password:db, see
#                  scripts/regress/usertp-backend.sh
#   GATE_SCOPE     all = every proxy-mode cell decides    (default all);
#                  committed_write = the rule until 3.5.0: only the committed_write
#                  cells decide and a missing cell is reported but not refused. For
#                  a comparison with older records
#   MAX_FAILED_TXNS  failed transactions allowed per cell and pass  (default 0)
#   COLLAPSE_PCT   a cell of one pass this far below its own arm's median TPS
#                  counts as collapsed, even if the median hides it  (default 30)
#   EXPECT_SAME=1  both binaries are the same file: a faster candidate beyond the
#                  budget fails too                       (default 0)
#   BASE_EXTRA_TOML / CAND_EXTRA_TOML   TOML for one arm only, after EXTRA_TOML
#                                                         (default empty)
#   BASE_TOKIO_WORKER_THREADS / CAND_TOKIO_WORKER_THREADS   worker threads of one
#                  arm: a number, or `auto` for the proxy's own choice (one per CPU)
#                  even when this shell exports TOKIO_WORKER_THREADS
#                                                         (default unset = inherited)
#   ALLOW_THREAD_MISMATCH=1  accept arms with different worker thread counts,
#                  when that is what the run compares     (default 0 = INVALID)
#   CAND_PLANT_PCT  hold the candidate still for this share of the time, in
#                  percent, to test the gate itself       (default 0 = off);
#                  PLANT_WORKLOADS (default "read committed_write") and
#                  PLANT_STOPS (default 4 per cell): see scripts/regress/bench-usertp.sh
#   INIT=1         let `pgbench -i -s 10` replace pgbench tables of another size
#                  (default 0: refuse; missing tables are always created)
#   PROXY_PORT / PROXY_ADMIN_PORT   ports of the proxies under test on 127.0.0.1
#                                                         (default 6432 / 9099)
#   CLIENT_TIMEOUT_SECS  limit for a psql call, and for what a pgbench run takes
#                  beyond its duration: a proxy that hangs ends its cell with an
#                  error (default 120)
#   PROXY_STOP_SECS  a proxy still there this long after SIGTERM is killed
#                                                         (default 75)
#   BASELINE_ROOT  where labelled runs are archived      (default $HELIOS_SPRINT/baselines/proxy)
#   OUT            this run's archive dir                (default $BASELINE_ROOT/$LABEL/usertp)
#   LOCK           fleet-wide heavy-job lock file         (default $HELIOS_SPRINT/coordination/build.lock)
#   HELIOS_SPRINT  the maintainers' sprint tree            (default $HOME/HDB/sprint)
#   MEM            systemd-run MemoryMax per heavy job    (default 24G)
#   NO_LOCK=1      skip the per-pass flock/systemd-run (CI containers, or when the
#                  caller already holds the lock around the whole run, see below)
#
# Prerequisites (same as scripts/regress/bench-usertp.sh): a backend that is
# already running (default: PostgreSQL 18.4 at 127.0.0.1:25433, user
# bench/benchpass, db benchdb) and Docker for the psql/pgbench client image. This
# script does not start or stop the backend or any other container beyond
# short-lived `docker run --rm` clients; in the backend it writes to the pgbench
# tables only.
#
# HeliosDB-Nano (BK=nano) ignores synchronous_commit in PGOPTIONS: start the
# server with the durability to be measured, the record shows its durable_commit.
# The first run creates the pgbench tables, which needs Nano 5.0.0 or newer.
#
# Every heavy step below (backend init, each base/cand pass) is individually
# wrapped in the fleet build lock + a memory-bounded systemd scope (same
# fleet-lock-OUTSIDE, memory-bound-INSIDE pattern as scripts/bench-gate.sh),
# per CLAUDE.md's "Bounded benchmark invocation" (root cause of the
# 2026-07-08 host crash) — so invoke THIS script directly; do not also wrap
# the whole invocation in another flock/systemd-run, or the nested flock on
# the same lock file will deadlock. The one exception: to keep every pass
# back to back in a single window (a contended lock otherwise spreads the six
# passes over hours of changing host load), wrap the WHOLE run in one
# `flock $LOCK systemd-run --user --scope -p MemoryMax=… -p MemorySwapMax=0`
# and set NO_LOCK=1 so the per-pass lock is skipped. Running this gate needs
# the same explicit owner approval as any other Docker/pgbench harness run in
# this repo — get it before invoking this script, and record it in the
# GATE-RECORD alongside the archived output.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/temp.sh
. "$HERE/lib/temp.sh"
# shellcheck source=scripts/regress/usertp-backend.sh
. "$HERE/regress/usertp-backend.sh"
trap hdb_cleanup_tmp EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
BASE_BIN="${1:?usage: perf-gate-userpath.sh <base-binary> <cand-binary> <label>}"
CAND_BIN="${2:?usage: perf-gate-userpath.sh <base-binary> <cand-binary> <label>}"
LABEL="${3:?usage: perf-gate-userpath.sh <base-binary> <cand-binary> <label>}"

usertp_backend || exit 2

CLIENTS="${CLIENTS:-16 64}"
DUR="${DUR:-12}"
PASSES="${PASSES:-3}"
ORDER="${ORDER:-fixed}"
case "$ORDER" in fixed|alternate) ;; *) echo "FATAL: ORDER must be fixed or alternate" >&2; exit 2;; esac
MODES="${MODES:-session transaction}"
PGOPTIONS="${PGOPTIONS:--c synchronous_commit=off}"
PGBENCH_PROTOCOL="${PGBENCH_PROTOCOL:-}"
case "$PGBENCH_PROTOCOL" in ""|simple|extended|prepared) ;; *) echo "FATAL: PGBENCH_PROTOCOL must be simple, extended or prepared" >&2; exit 2;; esac
BUDGET_PCT="${BUDGET_PCT:-3.0}"
[[ "$PASSES" =~ ^[1-9][0-9]*$ ]] || { echo "FATAL: PASSES must be a whole number, 1 or more" >&2; exit 2; }
GATE_SCOPE="${GATE_SCOPE:-all}"
case "$GATE_SCOPE" in all|committed_write) ;; *) echo "FATAL: GATE_SCOPE must be all or committed_write" >&2; exit 2;; esac
MAX_FAILED_TXNS="${MAX_FAILED_TXNS:-0}"
COLLAPSE_PCT="${COLLAPSE_PCT:-30}"
EXPECT_SAME="${EXPECT_SAME:-0}"
ALLOW_THREAD_MISMATCH="${ALLOW_THREAD_MISMATCH:-0}"
CAND_PLANT_PCT="${CAND_PLANT_PCT:-0}"
PLANT_WORKLOADS="${PLANT_WORKLOADS:-read committed_write}"
PLANT_STOPS="${PLANT_STOPS:-4}"
INIT="${INIT:-0}"
# Checked here and not only where they are used, which is after the passes.
for name in BUDGET_PCT COLLAPSE_PCT CAND_PLANT_PCT; do
  [[ "${!name}" =~ ^[0-9]{1,2}([.][0-9]+)?$ ]] \
    || { echo "FATAL: $name must be a number of percent, from 0 to under 100" >&2; exit 2; }
done
for name in EXPECT_SAME ALLOW_THREAD_MISMATCH INIT; do
  [[ "${!name}" =~ ^[01]$ ]] || { echo "FATAL: $name must be 0 or 1" >&2; exit 2; }
done
[[ "$CLIENTS" =~ ^[0-9\ ]+$ ]] || { echo "FATAL: CLIENTS must be whole numbers separated by spaces" >&2; exit 2; }
[[ "$MAX_FAILED_TXNS" =~ ^[0-9]+$ ]] || { echo "FATAL: MAX_FAILED_TXNS must be a whole number, 0 or more" >&2; exit 2; }
for name in BASE_TOKIO_WORKER_THREADS CAND_TOKIO_WORKER_THREADS; do
  [[ "${!name:-auto}" =~ ^(auto|[1-9][0-9]*)$ ]] \
    || { echo "FATAL: $name must be a whole number, 1 or more, or auto" >&2; exit 2; }
done
BASELINE_ROOT="${BASELINE_ROOT:-${HELIOS_SPRINT:-$HOME/HDB/sprint}/baselines/proxy}"
OUT="${OUT:-$BASELINE_ROOT/$LABEL/usertp}"
LOCK="${LOCK:-${HELIOS_SPRINT:-$HOME/HDB/sprint}/coordination/build.lock}"
LOCK2="${LOCK2:-${LOCK}.2}"
HOLD_ALL_BUILD_SLOTS="${HOLD_ALL_BUILD_SLOTS:-0}"
ISOLATE_MODES="${ISOLATE_MODES:-0}"
COOLDOWN_SECS="${COOLDOWN_SECS:-0}"
COOLDOWN_PASS_SECS="${COOLDOWN_PASS_SECS:-0}"
HWCOUNT="${HWCOUNT:-0}"
MEM="${MEM:-24G}"
NO_LOCK="${NO_LOCK:-0}"
for name in HOLD_ALL_BUILD_SLOTS ISOLATE_MODES HWCOUNT; do
  [[ "${!name}" =~ ^[01]$ ]] || { echo "FATAL: $name must be 0 or 1" >&2; exit 2; }
done
for name in COOLDOWN_SECS COOLDOWN_PASS_SECS; do
  [[ "${!name}" =~ ^[0-9]+$ ]] || { echo "FATAL: $name must be a whole number of seconds" >&2; exit 2; }
done

for bin in "$BASE_BIN" "$CAND_BIN"; do
  [ -x "$bin" ] || { echo "FATAL: $bin is not an executable file" >&2; exit 2; }
done
command -v docker >/dev/null || { echo "FATAL: docker is required (pgbench/psql client image)" >&2; exit 2; }
if [ "$NO_LOCK" != 1 ]; then
  command -v flock >/dev/null || { echo "FATAL: flock is required (fleet build lock; or set NO_LOCK=1)" >&2; exit 2; }
  command -v systemd-run >/dev/null || { echo "FATAL: systemd-run is required (bounded benchmark invocation; or set NO_LOCK=1)" >&2; exit 2; }
fi

hdb_ensure_private_dir "$OUT"
# A label is used once: results left by an earlier run could stand in for a pass
# of this one that did not finish.
for f in "$OUT/$LABEL-env.txt" "$OUT/$LABEL"-base-p*-results.json "$OUT/$LABEL"-cand-p*-results.json; do
  [ ! -e "$f" ] || { echo "FATAL: label $LABEL was used before ($f exists); choose another label" >&2; exit 2; }
done

echo "== perf-gate-userpath($LABEL): preflight =="
usertp_check_backend || exit 2
echo "backend: BK=$BK $PGHOST:$PGPORT, $BACKEND_VERSION, durability $BACKEND_DURABILITY"

# The settings this run measured, archived next to its results.
{
  echo "label=$LABEL"
  echo "base_bin=$BASE_BIN"
  echo "base_sha256=$(sha256sum "$BASE_BIN" | cut -d' ' -f1)"
  echo "cand_bin=$CAND_BIN"
  echo "cand_sha256=$(sha256sum "$CAND_BIN" | cut -d' ' -f1)"
  echo "CLIENTS=$CLIENTS"
  echo "DUR=$DUR"
  echo "PASSES=$PASSES"
  echo "ORDER=$ORDER"
  echo "MODES=$MODES"
  echo "PGOPTIONS=$PGOPTIONS"
  echo "PGBENCH_PROTOCOL=${PGBENCH_PROTOCOL:-simple}"
  echo "TR_MODE=${TR_MODE:-session}"
  echo "TR_ENABLED=${TR_ENABLED:-true}"
  printf 'EXTRA_TOML=%q\n' "${EXTRA_TOML:-}"
  echo "BUDGET_PCT=$BUDGET_PCT"
  echo "BK=$BK"
  echo "backend=$PGHOST:$PGPORT"
  echo "backend_version=$BACKEND_VERSION"
  echo "backend_durability=$BACKEND_DURABILITY"
  echo "GATE_SCOPE=$GATE_SCOPE"
  echo "MAX_FAILED_TXNS=$MAX_FAILED_TXNS"
  echo "COLLAPSE_PCT=$COLLAPSE_PCT"
  echo "EXPECT_SAME=$EXPECT_SAME"
  echo "ALLOW_THREAD_MISMATCH=$ALLOW_THREAD_MISMATCH"
  echo "nproc=$(nproc)"
  echo "TOKIO_WORKER_THREADS=${TOKIO_WORKER_THREADS-unset}"
  echo "BASE_TOKIO_WORKER_THREADS=${BASE_TOKIO_WORKER_THREADS:-inherited}"
  echo "CAND_TOKIO_WORKER_THREADS=${CAND_TOKIO_WORKER_THREADS:-inherited}"
  printf 'BASE_EXTRA_TOML=%q\n' "${BASE_EXTRA_TOML:-}"
  printf 'CAND_EXTRA_TOML=%q\n' "${CAND_EXTRA_TOML:-}"
  echo "CAND_PLANT_PCT=$CAND_PLANT_PCT"
  echo "PLANT_WORKLOADS=$PLANT_WORKLOADS"
  echo "PLANT_STOPS=$PLANT_STOPS"
} > "$OUT/$LABEL-env.txt"

# fleet lock OUTSIDE, memory bound INSIDE — both mandatory on this host (see
# scripts/bench-gate.sh, same pattern). NO_LOCK=1 is for CI containers only.
heavy(){
  if [ "$NO_LOCK" = 1 ]; then "$@";
  elif [ "$HOLD_ALL_BUILD_SLOTS" = 1 ] && [ -e "$LOCK2" ]; then
    flock "$LOCK" flock "$LOCK2" systemd-run --user --scope --collect --quiet \
      -p MemoryMax="$MEM" -p MemorySwapMax=0 "$@"
  else
    flock "$LOCK" systemd-run --user --scope --collect --quiet \
      -p MemoryMax="$MEM" -p MemorySwapMax=0 "$@"
  fi
}

# The row count, or the SQLSTATE when there is no such table (42P01). `pgbench -i`
# drops the tables before it creates them, and the backend can be any server:
# tables of another size may belong to somebody, and an answer that is neither a
# count nor "no such table" says nothing about them.
rows="$(pg psql -h "$PGHOST" -p "$PGPORT" -U "$BUSER" -d "$BDB" -v VERBOSITY=sqlstate \
  -qtAc "select count(*) from pgbench_accounts" 2>&1 | tr -d '[:space:]' || true)"
case "$rows" in *42P01*) rows=0 ;; esac
if [ "$rows" != 1000000 ]; then
  if [ "$rows" != 0 ] && [ "$INIT" != 1 ]; then
    echo "FATAL: pgbench_accounts in $BDB on $PGHOST:$PGPORT does not have the 1,000,000 rows this gate needs (answer: $rows). INIT=1 drops and creates the pgbench tables." >&2
    exit 2
  fi
  echo "pgbench_accounts is missing or not the right size (answer: $rows) — initializing with pgbench -i -s 10"
  # inlined rather than via the pg() shell function: heavy()'s systemd-run
  # exec's argv directly and would not see a function defined in this shell.
  PGPASSWORD="$BPASS" heavy docker run --rm --network host -e PGPASSWORD "$IMG" \
    pgbench -h "$PGHOST" -p "$PGPORT" -U "$BUSER" -d "$BDB" -i -s 10 \
    || { echo "FATAL: pgbench -i failed" >&2; exit 2; }
fi

run_pass(){
  local bin=$1 tag=$2 pass=$3
  local plabel="$LABEL-$tag-p$pass" workers extra plant
  case "$tag" in
    base) workers="${BASE_TOKIO_WORKER_THREADS:-}"; extra="${BASE_EXTRA_TOML:-}"; plant=0 ;;
    *)    workers="${CAND_TOKIO_WORKER_THREADS:-}"; extra="${CAND_EXTRA_TOML:-}"; plant="$CAND_PLANT_PCT" ;;
  esac
  local vars=(OUT="$OUT" CLIENTS="$CLIENTS" DUR="$DUR" MODES="$MODES" PGOPTIONS="$PGOPTIONS"
    PGBENCH_PROTOCOL="$PGBENCH_PROTOCOL" TR_MODE="${TR_MODE:-}" TR_ENABLED="${TR_ENABLED:-true}"
    EXTRA_TOML="${EXTRA_TOML:-}${extra:+$'\n'$extra}"
    BK="$BK" PLANT_PCT="$plant" PLANT_WORKLOADS="$PLANT_WORKLOADS" PLANT_STOPS="$PLANT_STOPS")
  # Tokio refuses to start with an empty or zero TOKIO_WORKER_THREADS, so `auto`
  # removes the variable. `env` wants its -u before the assignments.
  case "$workers" in
    "") ;;
    auto) vars=(-u TOKIO_WORKER_THREADS "${vars[@]}") ;;
    *) vars+=(TOKIO_WORKER_THREADS="$workers") ;;
  esac
  echo "-- pass $pass/$PASSES: $tag ($bin) --"
  # invoked via `bash` rather than relying on the file's executable bit —
  # scripts/regress/bench-usertp.sh is tracked without +x in git.
  if ! heavy env "${vars[@]}" bash "$HERE/regress/bench-usertp.sh" "$bin" "$plabel"; then
    echo "GATE INVALID: pass $pass $tag did not finish (see the messages above)" >&2
    exit 2
  fi
}

run_pass_modes(){
  local bin=$1 tag=$2 pass=$3
  if [ "$ISOLATE_MODES" = 1 ]; then
    local mode_idx=0
    for mode in $MODES; do
      if [ "$mode_idx" -gt 0 ] && [ "$COOLDOWN_SECS" -gt 0 ]; then
        sleep "$COOLDOWN_SECS"
      fi
      MODES="$mode" run_pass "$bin" "$tag" "$pass"
      mode_idx=$((mode_idx + 1))
    done
  else
    run_pass "$bin" "$tag" "$pass"
  fi
  if [ "$HWCOUNT" = 1 ] && [ -f "$HERE/regress/hwcount-process.py" ]; then
    echo "hwcount: enabled for pass $pass ($tag) — use scripts/regress/hwcount-process.py --pid <proxy_pid> for direct counter sampling"
  fi
}

echo "== perf-gate-userpath($LABEL): $PASSES interleaved pass(es), BK=$BK ORDER=$ORDER, CLIENTS=\"$CLIENTS\" DUR=$DUR MODES=\"$MODES\" PGBENCH_PROTOCOL=${PGBENCH_PROTOCOL:-simple} ISOLATE_MODES=$ISOLATE_MODES HOLD_ALL_BUILD_SLOTS=$HOLD_ALL_BUILD_SLOTS =="
for p in $(seq 1 "$PASSES"); do
  if [ "$p" -gt 1 ] && [ "$COOLDOWN_PASS_SECS" -gt 0 ]; then
    sleep "$COOLDOWN_PASS_SECS"
  fi
  if [ "$ORDER" = alternate ] && [ $((p % 2)) = 0 ]; then
    run_pass_modes "$CAND_BIN" cand "$p"
    run_pass_modes "$BASE_BIN" base "$p"
  else
    run_pass_modes "$BASE_BIN" base "$p"
    run_pass_modes "$CAND_BIN" cand "$p"
  fi
done

echo "== perf-gate-userpath($LABEL): compare (budget ${BUDGET_PCT}%, GATE_SCOPE=$GATE_SCOPE) =="
set +e
OUT="$OUT" PREFIX="$LABEL" PASSES="$PASSES" CAND=cand BUDGET_PCT="$BUDGET_PCT" \
  CLIENTS="$CLIENTS" MODES="$MODES" GATE_SCOPE="$GATE_SCOPE" EXPECT_SAME="$EXPECT_SAME" \
  ALLOW_THREAD_MISMATCH="$ALLOW_THREAD_MISMATCH" MAX_FAILED_TXNS="$MAX_FAILED_TXNS" COLLAPSE_PCT="$COLLAPSE_PCT" \
  python3 "$HERE/regress/compare-usertp.py" | tee "$OUT/$LABEL-compare.txt"
status="${PIPESTATUS[0]}"
set -e

echo "perf-gate-userpath($LABEL): exit $status  (archive: $OUT)"
exit "$status"
