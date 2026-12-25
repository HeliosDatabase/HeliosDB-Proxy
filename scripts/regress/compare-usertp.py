#!/usr/bin/env python3
"""Compare user-path results: baseline vs candidate binary, N interleaved
passes each (produced by scripts/regress/bench-usertp.sh, normally driven by
scripts/perf-gate-userpath.sh).

Per (mode, clients, workload) cell: median-over-passes TPS / p99 latency /
first-row latency for base and candidate, and the base->candidate delta.

Exit code:
  0  every gated cell is within the budget
  1  the candidate failed
  2  INVALID: the archive does not support a verdict. Never a pass. Failures
     found on the way are listed all the same.

GATE_SCOPE=all (default) gates every proxy-mode cell, reads included.

  The candidate fails when, in any cell,
  - the median TPS is more than BUDGET_PCT lower or the median p99 more than
    BUDGET_PCT higher (with EXPECT_SAME=1: in either direction),
  - one pass collapsed: pgbench ended with an error, or the TPS is 0 or more than
    COLLAPSE_PCT below the candidate's own median. The median over passes would
    hide this,
  - one pass had more failed transactions than MAX_FAILED_TXNS.

  The run is INVALID when
  - a result file, a pass or a cell is missing, twice there or malformed,
  - the base collapsed or had failed transactions: then the reference did not
    measure. The same in mode "direct", which runs without a proxy, on either
    side: then the backend had a problem,
  - the arms ran different pgbench protocols, backends or settings, or one arm
    changed its binary or its configuration between passes,
  - the worker thread counts of the arms differ or are not known (there is no
    <prefix>-<arm>-p<n>-run.json); ALLOW_THREAD_MISMATCH=1 makes this a warning,
  - EXPECT_SAME=1 and the two binaries differ, or one arm was slowed on purpose.

  Mode "direct" is a reference and never gated (verdict REF). A checkpoint in a
  cell, different proxy configurations, different runtime variables or CPU limits
  and a host with more load than CPUs give warnings.

GATE_SCOPE=committed_write is the rule that was in use until 3.5.0, for
comparisons with older records: only proxy-mode committed_write cells decide, a
cell that is 0 on both sides is excluded, a missing cell is reported as N/A, and
different protocols only warn. It needs no run record, and what it finds in the
archive gives 0 or 1, never 2.

The first stdout line names the pgbench query protocol(s) each side ran
("pgbench protocol: base=<p> cand=<p>", from each result row's "protocol";
rows older than PGBENCH_PROTOCOL count as "simple"); the summary records them
as protocol_base / protocol_cand.

Env:
  OUT         results directory (default <private-tmp>/usertp)
  PREFIX      result-file prefix; matches the <label> passed to
              perf-gate-userpath.sh / bench-usertp.sh (default "tr07")
  PASSES      number of interleaved passes to load (default 2)
  CAND        candidate label (default "cand"); baseline label is always "base"
  BUDGET_PCT  regression budget in percent, TPS and p99 (default 3.0)
  GATE_SCOPE  all | committed_write (default all)
  CLIENTS, MODES   the cells that must be there: every mode with every client
              count, read and committed_write (default: the settings in the run
              records). A cell found in any pass must be in all of them anyway
  EXPECT_SAME=1            the two arms are the same binary (default 0)
  ALLOW_THREAD_MISMATCH=1  accept different or unknown thread counts (default 0)
  MAX_FAILED_TXNS  failed transactions allowed per cell and pass (default 0)
  COLLAPSE_PCT     a pass this far below its arm's median collapsed (default 30)
  JSON_OUT    path for the machine-readable summary, which holds the complete
              record of the run (default $OUT/$PREFIX-compare-summary.json)
"""
import difflib
import json
import math
import os
import pathlib
import statistics
import sys
import traceback
from datetime import datetime, timezone

BASE = "base"
DIRECT = "direct"
READ, WRITE = "read", "committed_write"
WORKLOADS = (READ, WRITE)
P99 = 3  # index in latency_ms: mean, p50, p95, p99, p99.9
LATENCIES = 5


def _default_out() -> str:
    os.umask(0o077)
    for var, suffix in (("HDB_TEST_TMPDIR", None), ("XDG_RUNTIME_DIR", "t")):
        raw = os.environ.get(var, "").strip()
        if raw and raw not in ("/tmp", "/dev/shm") and not raw.startswith(("/tmp/", "/dev/shm/")):
            base = pathlib.Path(raw) / suffix if suffix else pathlib.Path(raw)
            break
    else:
        base = pathlib.Path.home() / ".cache" / "wt-tmp"
    out = base / "usertp"
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(out, 0o700)
    return str(out)


class Settings:
    """What the environment asks for."""

    def __init__(self, env):
        self.out = env.get("OUT") or _default_out()
        self.prefix = env.get("PREFIX", "tr07")
        self.passes = int(env.get("PASSES", "2"))
        self.cand = env.get("CAND", "cand")
        self.budget = self._percent(env, "BUDGET_PCT", "3.0")
        self.collapse = self._percent(env, "COLLAPSE_PCT", "30")
        self.max_failed = int(env.get("MAX_FAILED_TXNS") or "0")
        self.scope = env.get("GATE_SCOPE") or "all"
        self.expect_same = self._switch(env, "EXPECT_SAME")
        self.allow_threads = self._switch(env, "ALLOW_THREAD_MISMATCH")
        self.clients = [int(c) for c in env.get("CLIENTS", "").split()]
        self.modes = env.get("MODES", "").split()
        self.json_out = env.get("JSON_OUT") or os.path.join(self.out, f"{self.prefix}-compare-summary.json")
        if self.scope not in ("all", "committed_write"):
            raise ValueError(f"GATE_SCOPE={self.scope!r}: use all or committed_write")
        if self.passes < 1 or self.max_failed < 0:
            raise ValueError("PASSES must be at least 1 and MAX_FAILED_TXNS at least 0")

    @staticmethod
    def _switch(env, name):
        value = env.get(name) or "0"
        if value not in ("0", "1"):
            raise ValueError(f"{name}={value!r}: use 0 or 1")
        return value == "1"

    @staticmethod
    def _percent(env, name, default):
        value = float(env.get(name) or default)
        if not (math.isfinite(value) and value >= 0):
            raise ValueError(f"{name}={value} is not a percentage")
        return value

    def path(self, arm, pass_no, kind):
        return os.path.join(self.out, f"{self.prefix}-{arm}-p{pass_no}-{kind}.json")


# ── what both rules share ────────────────────────────────────────────────


def key(r):
    return (r["mode"], r["clients"], r["workload"])


def med(rs, f):
    vals = [f(r) for r in rs if f(r) is not None]
    return statistics.median(vals) if vals else None


def pct(r, i):
    lat = r.get("latency_ms") or []
    return lat[i] if len(lat) > i else None


def delta(b, c):
    """(delta_pct or None, status). status:
    'ok'                 both non-zero -> normal percent delta
    'excluded-zero-both' both 0 -> undefined, no delta
    'baseline-zero'      base 0, cand > 0 -> can't express as a %, not a regression
    'cand-zero'          base > 0, cand 0 -> scored as a full -100% regression,
                         because calling that "n/a" would hide a collapse
    'missing'            one or both sides absent (no result for this cell)
    """
    if b is None or c is None:
        return None, "missing"
    if b == 0 and c == 0:
        return None, "excluded-zero-both"
    if b == 0:
        return None, "baseline-zero"
    if c == 0:
        return -100.0, "cand-zero"
    return (c - b) / b * 100, "ok"


def protocols(runs):
    """The pgbench query protocols the rows of `runs` ran (bench-usertp.sh's
    PGBENCH_PROTOCOL); a row without one predates the knob and ran simple."""
    return sorted({r.get("protocol", "simple") for run in runs for r in run})


def measure(b, c):
    """Medians over passes of one cell, base rows `b` against candidate rows `c`,
    and the delta status of TPS and p99."""
    tb, tc = med(b, lambda r: r["tps"]), med(c, lambda r: r["tps"])
    pb, pc = med(b, lambda r: pct(r, P99)), med(c, lambda r: pct(r, P99))
    dt, tstatus = delta(tb, tc)
    dp, pstatus = delta(pb, pc)
    return {
        "tps_base": tb,
        "tps_cand": tc,
        "tps_delta_pct": dt,
        "p99_base": pb,
        "p99_cand": pc,
        "p99_delta_pct": dp,
        "first_row_ms_base": med(b, lambda r: r.get("first_row_ms")),
        "first_row_ms_cand": med(c, lambda r: r.get("first_row_ms")),
        "failed_txns_base": sum(r.get("failed_txns", 0) for r in b),
        "failed_txns_cand": sum(r.get("failed_txns", 0) for r in c),
        # passes whose cell overlapped a backend checkpoint ("checkpoints" is
        # absent from results older than 2026-09-24, and -1 when unreadable)
        "checkpoint_passes_base": sum(1 for r in b if (r.get("checkpoints") or 0) > 0),
        "checkpoint_passes_cand": sum(1 for r in c if (r.get("checkpoints") or 0) > 0),
    }, tstatus, pstatus


def checkpoint_warning(k, m):
    ckb, ckc = m["checkpoint_passes_base"], m["checkpoint_passes_cand"]
    if not (ckb or ckc):
        return None
    mode, clients, workload = k
    return (
        f"WARN: {mode} clients={clients} workload={workload}: a backend checkpoint "
        f"started during {ckb} base / {ckc} cand pass(es) of this cell; those passes "
        f"measured the backend, not the proxy, so re-run before trusting its delta"
    )


def fmt(v, w):
    return f"{v:{w}.1f}" if isinstance(v, (int, float)) else f"{'n/a':>{w}s}"


def print_header(protocol_base, protocol_cand):
    print(
        f"pgbench protocol: base={','.join(protocol_base) or 'none'} "
        f"cand={','.join(protocol_cand) or 'none'}"
    )
    print(
        f"{'mode':12s} {'cl':>3s} {'workload':14s} {'tps base':>10s} {'tps cand':>10s} {'d%':>7s} "
        f"{'p99 base':>9s} {'p99 cand':>9s} {'d%':>7s} {'frow base':>9s} {'frow cand':>9s} "
        f"{'fail b/c':>8s} {'verdict':>8s}"
    )


def print_cell(k, m, verdict):
    mode, clients, workload = k
    print(
        f"{mode:12s} {clients:>3d} {workload:14s} {fmt(m['tps_base'], 10)} {fmt(m['tps_cand'], 10)} "
        f"{fmt(m['tps_delta_pct'], 7)} {fmt(m['p99_base'], 9)} {fmt(m['p99_cand'], 9)} "
        f"{fmt(m['p99_delta_pct'], 7)} {fmt(m['first_row_ms_base'], 9)} {fmt(m['first_row_ms_cand'], 9)} "
        f"{m['failed_txns_base']:>3d}/{m['failed_txns_cand']:<4d} {verdict:>8s}"
    )


def print_aggregate(cfg, tps_deltas, p99_deltas, budget_text):
    if tps_deltas and p99_deltas:
        print(
            f"\nproxy modes only: mean TPS delta {statistics.fmean(tps_deltas):+.2f}% "
            f"(median {statistics.median(tps_deltas):+.2f}%), mean p99 delta "
            f"{statistics.fmean(p99_deltas):+.2f}% (median {statistics.median(p99_deltas):+.2f}%)  "
            f"[budget {cfg.budget:g}% on {budget_text}]"
        )


def failure(k, m):
    mode, clients, workload = k
    names = ("tps_base", "tps_cand", "tps_delta_pct", "p99_base", "p99_cand", "p99_delta_pct")
    return dict({"mode": mode, "clients": clients, "workload": workload}, **{n: m[n] for n in names})


def write_summary(cfg, results, exit_code, invalid, warnings, records):
    """`results`: (protocol_base, protocol_cand, cells, failures, tps_deltas, p99_deltas)."""
    protocol_base, protocol_cand, cells, failures, tps_deltas, p99_deltas = results
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "out_dir": cfg.out,
        "prefix": cfg.prefix,
        "passes": cfg.passes,
        "base_label": BASE,
        "cand_label": cfg.cand,
        "budget_pct": cfg.budget,
        "protocol_base": protocol_base,
        "protocol_cand": protocol_cand,
        "cells": cells,
        "gated_failures": failures,
        "aggregate_proxy_modes": {
            "tps_delta_mean_pct": statistics.fmean(tps_deltas) if tps_deltas else None,
            "tps_delta_median_pct": statistics.median(tps_deltas) if tps_deltas else None,
            "p99_delta_mean_pct": statistics.fmean(p99_deltas) if p99_deltas else None,
            "p99_delta_median_pct": statistics.median(p99_deltas) if p99_deltas else None,
        },
        "exit_code": exit_code,
        "gate_scope": cfg.scope,
        "expect_same": cfg.expect_same,
        "allow_thread_mismatch": cfg.allow_threads,
        "max_failed_txns": cfg.max_failed,
        "collapse_pct": cfg.collapse,
        "invalid": invalid,
        "warnings": warnings,
        "record": full_record(records, cfg.cand),
    }
    os.makedirs(os.path.dirname(cfg.json_out) or ".", exist_ok=True)
    with open(cfg.json_out, "w") as fh:
        json.dump(summary, fh, indent=1)
    print(f"\nwrote {cfg.json_out}")


# ── the run records ──────────────────────────────────────────────────────


def load_records(cfg, arm, complain):
    """{pass: run record}, without the passes that have none; `complain(text)` is
    called for a record that cannot be read."""
    records = {}
    for p in range(1, cfg.passes + 1):
        path = cfg.path(arm, p, "run")
        try:
            with open(path) as fh:
                record = json.load(fh)
            if not isinstance(record, dict):
                raise ValueError("it is not an object")
        except FileNotFoundError:
            continue
        except (OSError, ValueError) as e:
            complain(f"{arm} pass {p}: the run record {os.path.basename(path)} is not readable: {e}")
            continue
        records[p] = record
    return records


def section(record, name):
    """A section of a run record; an empty one when it is missing."""
    value = record.get(name)
    return value if isinstance(value, dict) else {}


def proxy_of(record, mode):
    return section(section(record, "proxies"), mode)


def threads_of(record, mode):
    """(tokio, per_core) worker threads of the proxy of `mode`, or None."""
    threads = section(proxy_of(record, mode), "threads")
    counts = (threads.get("tokio"), threads.get("per_core"))
    return counts if all(isinstance(n, int) for n in counts) and sum(counts) > 0 else None


def threads_text(counts):
    if counts is None:
        return "unknown"
    return f"tokio={counts[0]}" + (f" per_core={counts[1]}" if counts[1] else "")


def modes_of(record):
    return sorted(section(record, "proxies"))


def first_of(records):
    return records[min(records)] if records else {}


def config_diff(records, cand):
    """{mode: unified diff} of the modes whose configuration differs between the
    arms (first pass of each)."""
    base, other = first_of(records[BASE]), first_of(records[cand])
    diffs = {}
    for mode in sorted(set(modes_of(base)) & set(modes_of(other))):
        a, b = ((proxy_of(r, mode).get("config") or "").splitlines() for r in (base, other))
        if a != b:
            diffs[mode] = "\n".join(difflib.unified_diff(a, b, BASE, cand, lineterm=""))
    return diffs


def full_record(records, cand):
    """The conditions of the whole run in one object, for the summary."""
    first = first_of(records[BASE]) or first_of(records[cand])
    arms = {}
    for arm in (BASE, cand):
        arms[arm] = {
            "binary": first_of(records[arm]).get("binary"),
            "plant": first_of(records[arm]).get("plant"),
            "modes": first_of(records[arm]).get("proxies"),
            "passes": [
                {
                    "pass": p,
                    "started_at": r.get("started_at"),
                    "ended_at": r.get("ended_at"),
                    "load_before": r.get("load_before"),
                    "load_after": r.get("load_after"),
                    "threads": {mode: threads_text(threads_of(r, mode)) for mode in modes_of(r)},
                }
                for p, r in sorted(records[arm].items())
            ],
        }
    return {
        "host": first.get("host"),
        "backend": first.get("backend"),
        "settings": first.get("settings"),
        "arms": arms,
        "config_diff": config_diff(records, cand),
    }


# ── GATE_SCOPE=committed_write: the rule until 3.5.0 ─────────────────────


def load(cfg, label):
    runs = []
    for pass_no in range(1, cfg.passes + 1):
        f = cfg.path(label, pass_no, "results")
        if os.path.exists(f):
            with open(f) as fh:
                runs.append(json.load(fh))
    return runs


def agg(runs):
    out = {}
    for run in runs:
        for r in run:
            out.setdefault(key(r), []).append(r)
    return out


def committed_write_gate(cfg):
    base_loaded, cand_loaded = load(cfg, BASE), load(cfg, cfg.cand)
    base_runs, cand_runs = agg(base_loaded), agg(cand_loaded)
    protocol_base, protocol_cand = protocols(base_loaded), protocols(cand_loaded)

    cells, warnings, gated_failures = [], [], []
    tps_deltas, p99_deltas = [], []
    if protocol_base != protocol_cand:
        warnings.append(
            f"WARN: base ran pgbench protocol {protocol_base}, cand ran {protocol_cand}; "
            f"the deltas compare protocols, not binaries"
        )
    print_header(protocol_base, protocol_cand)

    for k in sorted(set(base_runs) | set(cand_runs)):
        mode, clients, workload = k
        m, tstatus, pstatus = measure(base_runs.get(k, []), cand_runs.get(k, []))
        warning = checkpoint_warning(k, m)
        if warning:
            warnings.append(warning)
        dt, dp = m["tps_delta_pct"], m["p99_delta_pct"]
        gated = mode != DIRECT and workload == WRITE

        if tstatus == "excluded-zero-both" or pstatus == "excluded-zero-both":
            # a 0/0 delta is undefined, not "no regression"
            verdict = "EXCL"
            warnings.append(
                f"WARN: excluding {mode} clients={clients} workload={workload} from every "
                f"delta/gate computation — 0 TPS/p99 on both binaries "
                f"(tps base={m['tps_base']} cand={m['tps_cand']}, "
                f"p99 base={m['p99_base']} cand={m['p99_cand']})"
            )
        elif tstatus == "missing" or pstatus == "missing":
            verdict = "N/A"
        else:
            if mode != DIRECT:
                # matches the historical "proxy modes only" aggregate: every
                # non-direct, non-excluded cell (read and committed_write alike).
                if dt is not None:
                    tps_deltas.append(dt)
                if dp is not None:
                    p99_deltas.append(dp)
            tps_bad = dt is not None and dt < -cfg.budget
            p99_bad = dp is not None and dp > cfg.budget
            verdict = "FAIL" if (tps_bad or p99_bad) else "PASS"
            if gated and verdict == "FAIL":
                gated_failures.append(failure(k, m))

        print_cell(k, m, verdict)
        cells.append(
            dict({"mode": mode, "clients": clients, "workload": workload}, **m, gated=gated, verdict=verdict)
        )

    for w in warnings:
        print(w, file=sys.stderr)
    print_aggregate(cfg, tps_deltas, p99_deltas, "committed TPS and p99")

    if gated_failures:
        print(f"\nGATE FAIL: {len(gated_failures)} committed_write cell(s) exceed the {cfg.budget:g}% budget:")
        for f in gated_failures:
            print(
                f"  {f['mode']} clients={f['clients']}: tps {f['tps_base']:.1f} -> {f['tps_cand']:.1f} "
                f"({signed(f['tps_delta_pct'])}), p99 {f['p99_base']:.2f} -> {f['p99_cand']:.2f} "
                f"({signed(f['p99_delta_pct'])})"
            )
    else:
        print("\nGATE PASS: no gated committed_write cell exceeds the budget.")

    exit_code = 1 if gated_failures else 0
    # The records decide nothing here, so one that cannot be read is no problem.
    records = {arm: load_records(cfg, arm, lambda _text: None) for arm in (BASE, cfg.cand)}
    results = (protocol_base, protocol_cand, cells, gated_failures, tps_deltas, p99_deltas)
    write_summary(cfg, results, exit_code, [], warnings, records)
    return exit_code


# ── GATE_SCOPE=all ───────────────────────────────────────────────────────


class Report:
    """What speaks against the verdict of a run."""

    def __init__(self):
        self.invalid = []
        self.warnings = []
        self.invalid_cells = set()

    def bad(self, text, cell=None):
        self.invalid.append(text)
        if cell is not None:
            self.invalid_cells.add(cell)

    def warn(self, text):
        self.warnings.append(f"WARN: {text}")


def cell_name(k):
    return f"{k[0]} clients={k[1]} workload={k[2]}"


def one(v, digits=1):
    return "n/a" if v is None else f"{v:.{digits}f}"


def signed(v):
    return "n/a" if v is None else f"{v:+.1f}%"


def is_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v >= 0


def malformed(row):
    """Why this result row is no measurement; empty when it is one."""
    why = [f"{f} is {row.get(f)!r}" for f in ("tps", "failed_txns") if not is_number(row.get(f))]
    latency = row.get("latency_ms")
    if not (isinstance(latency, list) and len(latency) == LATENCIES and all(is_number(v) for v in latency)):
        why.append(f"latency_ms is {latency!r}, not {LATENCIES} numbers")
    elif not why and row["tps"] > 0 and latency[P99] == 0:
        why.append("it has a TPS but no latency (no latency log)")
    if not is_number(row.get("planted_pct", 0)):
        why.append(f"planted_pct is {row['planted_pct']!r}")
    code = row.get("pgbench_exit", 0)
    if not isinstance(code, int) or isinstance(code, bool) or code < 0:
        why.append(f"pgbench_exit is {code!r}")
    return why


def load_rows(cfg, arm, report):
    """{pass: {cell: row}}. A malformed row is None; a pass without a readable
    result file is None. Both are reported here."""
    passes = {}
    for p in range(1, cfg.passes + 1):
        path = cfg.path(arm, p, "results")
        name = os.path.basename(path)
        passes[p] = None
        try:
            with open(path) as fh:
                data = json.load(fh)
        except FileNotFoundError:
            report.bad(f"{arm} pass {p}: the result file {name} is missing")
            continue
        except (OSError, ValueError) as e:
            report.bad(f"{arm} pass {p}: the result file {name} is not readable: {e}")
            continue
        if not isinstance(data, list):
            report.bad(f"{arm} pass {p}: the result file {name} is not a list of cells")
            continue
        rows = passes[p] = {}
        for n, row in enumerate(data, 1):
            k = tuple(row.get(f) for f in ("mode", "clients", "workload")) if isinstance(row, dict) else ()
            if [type(v) for v in k] != [str, int, str]:
                report.bad(f"{arm} pass {p}: row {n} of {name} does not name its mode, clients and workload")
                continue
            if k in rows:
                report.bad(f"{arm} pass {p}, {cell_name(k)}: the cell is there twice", k)
                rows[k] = None
                continue
            why = malformed(row)
            if why:
                report.bad(f"{arm} pass {p}, {cell_name(k)}: malformed, {'; '.join(why)}", k)
            rows[k] = None if why else row
    return passes


def expected_cells(cfg, rows, records):
    """The cells every pass of both arms must have."""
    cells = {k for passes in rows.values() for found in passes.values() for k in (found or {})}
    grids = [(cfg.modes, cfg.clients)]
    if not (cfg.modes and cfg.clients):
        asked = [section(r, "settings") for arm in records.values() for r in arm.values()]
        grids = [
            (str(s.get("modes", "")).split(), [int(c) for c in str(s.get("clients", "")).split()]) for s in asked
        ]
    for modes, clients in grids:
        cells |= {(m, c, w) for m in modes for c in clients for w in WORKLOADS}
    return sorted(cells)


def check_missing(rows, wanted, report):
    for arm, passes in rows.items():
        for p, found in passes.items():
            if found is None:
                continue  # the whole file is reported already
            for k in wanted:
                if k not in found:
                    report.bad(f"{arm} pass {p}, {cell_name(k)}: the cell is missing", k)


def pass_problems(cfg, row, median):
    """(reason, text) of what went wrong in one pass of a cell; `median` is the
    TPS of its arm over all passes."""
    code = row.get("pgbench_exit", 0)
    if code != 0:
        yield "collapsed", f"pgbench ended with exit code {code} (tps {row['tps']:.1f})"
    elif row["tps"] == 0:
        yield "collapsed", "0 TPS"
    elif row["tps"] < median * (1 - cfg.collapse / 100):
        yield "collapsed", f"tps {row['tps']:.1f} is more than {cfg.collapse:g}% below its arm's median {median:.1f}"
    if row["failed_txns"] > cfg.max_failed:
        yield "failed_txns", f"{row['failed_txns']} failed transaction(s), {cfg.max_failed} allowed"


def judge_cell(cfg, k, rows, report):
    """The summary entry of one cell; `reasons` says why the candidate failed."""
    arms = (BASE, cfg.cand)
    good = {arm: {p: found[k] for p, found in rows[arm].items() if found and found.get(k)} for arm in arms}
    m, _, _ = measure(*(list(good[arm].values()) for arm in arms))
    warning = checkpoint_warning(k, m)
    if warning:
        report.warnings.append(warning)

    direct = k[0] == DIRECT
    reasons, details = set(), []
    for arm in arms:
        median = med(good[arm].values(), lambda r: r["tps"])
        for p, row in good[arm].items():
            for reason, text in pass_problems(cfg, row, median):
                if arm == cfg.cand and not direct:
                    reasons.add(reason)
                    details.append(f"pass {p}: {text}")
                else:
                    what = "the backend had a problem" if direct else "the reference did not measure"
                    report.bad(f"{arm} pass {p}, {cell_name(k)}: {text}; {what}", k)

    dt, dp = m["tps_delta_pct"], m["p99_delta_pct"]
    tps_bad = dt is not None and (dt < -cfg.budget or (cfg.expect_same and dt > cfg.budget))
    p99_bad = dp is not None and (dp > cfg.budget or (cfg.expect_same and dp < -cfg.budget))
    if not direct:
        reasons |= {name for name, bad in (("tps", tps_bad), ("p99", p99_bad)) if bad}
    elif tps_bad or p99_bad:
        report.warn(
            f"{cell_name(k)} moved by more than the budget with no proxy in it "
            f"(tps {signed(dt)}, p99 {signed(dp)}): noise of the host or the backend"
        )

    if k in report.invalid_cells:
        verdict = "INVALID"
    elif direct:
        verdict = "REF"
    else:
        verdict = "FAIL" if reasons else "PASS"
    per_pass = []
    for p in range(1, cfg.passes + 1):
        b, c = (good[arm].get(p) for arm in arms)
        per_pass.append(delta(b["tps"], c["tps"])[0] if b and c else None)
    planted = [row.get("planted_pct", 0) for row in good[cfg.cand].values()]
    return dict(
        {"mode": k[0], "clients": k[1], "workload": k[2]},
        **m,
        gated=not direct,
        verdict=verdict,
        tps_delta_per_pass_pct=per_pass,
        planted_pct=statistics.median(planted) if planted else None,
        reasons=sorted(reasons),
        details=details,
    )


def check_threads(cfg, records, modes, report):
    """The worker threads of both arms, by mode, in every pass."""
    complain = report.warn if cfg.allow_threads else report.bad
    ask = "" if cfg.allow_threads else "; set ALLOW_THREAD_MISMATCH=1 if that is the point of the run"
    for mode in modes:
        seen = {}
        for arm in (BASE, cfg.cand):
            by_pass = {p: threads_of(records[arm].get(p, {}), mode) for p in range(1, cfg.passes + 1)}
            blind = [str(p) for p, counts in by_pass.items() if counts is None]
            if blind:
                complain(
                    f"worker threads unknown: {mode} {arm}, pass {', '.join(blind)} (no run record, or no threads "
                    f"in it)" + ("" if cfg.allow_threads else "; ALLOW_THREAD_MISMATCH=1 compares all the same")
                )
            seen[arm] = sorted({counts for counts in by_pass.values() if counts is not None})
        if len(set(seen[BASE]) | set(seen[cfg.cand])) > 1:
            shown = ", ".join(f"{arm} {' or '.join(map(threads_text, seen[arm])) or 'unknown'}" for arm in seen)
            complain(f"worker threads differ: {mode} {shown}{ask}")


def check_same(records, name, pick, report):
    """`pick(record)` must be one value over all `records` ({where: record})."""
    values = {}
    for where, record in records.items():
        values.setdefault(json.dumps(pick(record), sort_keys=True), []).append(where)
    if len(values) > 1:
        shown = "; ".join(f"{v} in {', '.join(w)}" for v, w in values.items())
        report.bad(f"not the same everywhere: {name}: {shown}")


def check_conditions(cfg, records, modes, report):
    """Did both arms, and all passes of one arm, run under the same conditions?"""
    arms = (BASE, cfg.cand)
    named = {arm: {f"{arm} pass {p}": r for p, r in sorted(records[arm].items())} for arm in arms}
    everything = dict(named[BASE], **named[cfg.cand])
    check_same(everything, "the backend", lambda r: r.get("backend"), report)
    check_same(everything, "the settings", lambda r: r.get("settings"), report)
    for mine in named.values():
        check_same(mine, "the binary of one arm", lambda r: section(r, "binary").get("sha256"), report)
        check_same(mine, "the planted slowdown of one arm", lambda r: r.get("plant"), report)
        for mode in modes:
            check_same(mine, f"the {mode} configuration of one arm",
                       lambda r, mode=mode: proxy_of(r, mode).get("config_sha256"), report)
    if cfg.expect_same:
        digests = [section(first_of(records[arm]), "binary").get("sha256") for arm in arms]
        if None in digests or digests[0] != digests[1]:
            report.bad(f"EXPECT_SAME=1, but the binaries differ or are not known (sha256 {digests[0]}, {digests[1]})")


def check_plant(cfg, rows, report):
    for arm, passes in rows.items():
        found = [row for cells in passes.values() for row in (cells or {}).values() if row]
        shares = sorted({row["planted_pct"] for row in found if row.get("planted_pct")})
        if shares and cfg.expect_same:
            report.bad(f"EXPECT_SAME=1, but {arm} was slowed on purpose")
        elif shares:
            report.warn(f"{arm} was slowed on purpose: held still for {shares[0]:g}% to {shares[-1]:g}% of the time")


def warn_about_conditions(cfg, records, report):
    """What differs without making the run invalid."""
    arms = (BASE, cfg.cand)
    for arm in arms:
        for p, r in sorted(records[arm].items()):
            load_before, cpus = r.get("load_before"), section(r, "host").get("cpus")
            if load_before and cpus and load_before[0] > cpus:
                report.warn(f"{arm} pass {p} started at a load average of {load_before[0]:g} on {cpus} CPUs")
    for mode in config_diff(records, cfg.cand):
        report.warn(f"the {mode} configurations of the arms differ (record.config_diff in the summary)")
    base, other = (first_of(records[arm]) for arm in arms)
    for mode in sorted(set(modes_of(base)) & set(modes_of(other))):
        a, b = proxy_of(base, mode), proxy_of(other, mode)
        for name, text in (("env", "runtime variables"), ("cpus_allowed", "allowed CPUs"), ("cpu_quota", "CPU quota")):
            if a.get(name) != b.get(name):
                report.warn(f"the {text} of the {mode} proxies differ: base {a.get(name)}, cand {b.get(name)}")


def print_arms(records, cand):
    for arm in (BASE, cand):
        if not records[arm]:
            print(f"{arm}: no run record")
            continue
        first = first_of(records[arm])
        binary = section(first, "binary")
        threads = ", ".join(f"{mode} {threads_text(threads_of(first, mode))}" for mode in modes_of(first))
        loads = " ".join(
            "->".join(f"{r[name][0]:g}" if r.get(name) else "?" for name in ("load_before", "load_after"))
            for _, r in sorted(records[arm].items())
        )
        print(
            f"{arm}: {binary.get('version') or 'version unknown'}, sha256 {(binary.get('sha256') or 'unknown')[:12]}, "
            f"threads: {threads or 'none'}, load per pass: {loads}"
        )


def print_failures(cfg, failures):
    direction = ", in either direction" if cfg.expect_same else ""
    print(f"\n{len(failures)} proxy-mode cell(s) of the candidate fail (budget {cfg.budget:g}%{direction}):")
    for f in failures:
        print(
            f"  {f['mode']} clients={f['clients']} {f['workload']}: "
            f"tps {one(f['tps_base'])} -> {one(f['tps_cand'])} ({signed(f['tps_delta_pct'])}), "
            f"p99 {one(f['p99_base'], 3)} -> {one(f['p99_cand'], 3)} ms ({signed(f['p99_delta_pct'])}); "
            f"per-pass TPS {' '.join(map(signed, f['tps_delta_per_pass_pct']))}"
            + "".join(f"; {text}" for text in f["details"])
        )


def all_cells_gate(cfg):
    report = Report()
    arms = (BASE, cfg.cand)
    rows = {arm: load_rows(cfg, arm, report) for arm in arms}
    records = {arm: load_records(cfg, arm, report.bad) for arm in arms}
    wanted = expected_cells(cfg, rows, records)
    proxy_modes = sorted({k[0] for k in wanted if k[0] != DIRECT})
    if not proxy_modes:
        report.bad("there is no proxy-mode cell to compare")
    check_missing(rows, wanted, report)

    loaded = {arm: [[row for row in found.values() if row] for found in rows[arm].values() if found] for arm in arms}
    protocol_base, protocol_cand = (protocols(loaded[arm]) for arm in arms)
    if len(set(protocol_base) | set(protocol_cand)) > 1:
        report.bad(f"the pgbench protocol differs: base ran {protocol_base}, cand ran {protocol_cand}")
    check_threads(cfg, records, proxy_modes, report)
    check_conditions(cfg, records, proxy_modes, report)
    check_plant(cfg, rows, report)
    warn_about_conditions(cfg, records, report)

    print_header(protocol_base, protocol_cand)
    cells = []
    for k in wanted:
        cells.append(judge_cell(cfg, k, rows, report))
        print_cell(k, cells[-1], cells[-1]["verdict"])
    gated = [c for c in cells if c["gated"]]
    tps_deltas = [c["tps_delta_pct"] for c in gated if c["tps_delta_pct"] is not None]
    p99_deltas = [c["p99_delta_pct"] for c in gated if c["p99_delta_pct"] is not None]
    print_aggregate(cfg, tps_deltas, p99_deltas, "TPS and p99 of every proxy-mode cell")
    print()
    print_arms(records, cfg.cand)
    for w in report.warnings:
        print(w, file=sys.stderr)

    failures = [
        dict(failure((c["mode"], c["clients"], c["workload"]), c),
             **{name: c[name] for name in ("reasons", "details", "tps_delta_per_pass_pct")})
        for c in gated if c["reasons"]
    ]
    if failures:
        print_failures(cfg, failures)
    if report.invalid:
        exit_code = 2
        print(f"\nGATE INVALID: {len(report.invalid)} problem(s), the run supports no verdict:")
        for text in report.invalid:
            print(f"  {text}")
    elif failures:
        exit_code = 1
        print(f"\nGATE FAIL: {len(failures)} of {len(gated)} proxy-mode cells.")
    else:
        exit_code = 0
        print(f"\nGATE PASS: all {len(gated)} proxy-mode cells are within {cfg.budget:g}% in TPS and p99.")

    results = (protocol_base, protocol_cand, cells, failures, tps_deltas, p99_deltas)
    write_summary(cfg, results, exit_code, report.invalid, report.warnings, records)
    return exit_code


def main(env):
    os.umask(0o077)
    cfg = Settings(env)
    return committed_write_gate(cfg) if cfg.scope == "committed_write" else all_cells_gate(cfg)


if __name__ == "__main__":
    try:
        code = main(os.environ)
    except Exception:
        # Anything unforeseen is no verdict. Python's own exit code for it would
        # be 1, which means a regression here.
        traceback.print_exc()
        print("GATE INVALID: the comparison itself failed, see the traceback", file=sys.stderr)
        code = 2
    sys.exit(code)
