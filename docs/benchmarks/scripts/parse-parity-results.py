#!/usr/bin/env python3
"""Parse raw pgbench + heliosdb-proxy top outputs from parity benchmark runs."""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any


PREFERRED_ORDER = [
    "stock_par",
    "stock_iso",
    "optA_par",
    "optA_iso",
    "optB_par",
    "optB_iso",
]


def suite_sort_key(name: str) -> tuple[int, int, str]:
    bucket = len(PREFERRED_ORDER)
    for idx, prefix in enumerate(PREFERRED_ORDER):
        if name.startswith(prefix):
            bucket = idx
            break
    m_c = re.search(r"_c(\d+)$", name)
    clients = int(m_c.group(1)) if m_c else 0
    return (bucket, clients, name)


def parse_cluster_run(run_dir: pathlib.Path, cluster: str) -> dict[str, Any] | None:
    pgbench_log = run_dir / f"pgbench-{cluster}.log"
    if not pgbench_log.exists():
        return None

    text = pgbench_log.read_text(errors="replace")
    txns_m = re.search(r"number of transactions actually processed:\s*(\d+)", text)
    fail_m = re.search(r"number of failed transactions:\s*(\d+)", text)
    tps_m = re.search(r"tps = ([0-9.]+) \(without initial connection time\)", text)
    lat_m = re.search(r"latency average = ([0-9.]+) ms", text)
    clients_m = re.search(r"number of clients:\s*(\d+)", text)
    dur_m = re.search(r"duration:\s*(\d+)\s*s", text)

    rec: dict[str, Any] = {
        "cluster": cluster,
        "clients": int(clients_m.group(1)) if clients_m else None,
        "duration_secs": int(dur_m.group(1)) if dur_m else None,
        "txns": int(txns_m.group(1)) if txns_m else -1,
        "failed": int(fail_m.group(1)) if fail_m else -1,
        "pgbench_tps": float(tps_m.group(1)) if tps_m else 0.0,
        "avg_lat_ms": float(lat_m.group(1)) if lat_m else 0.0,
        "proxy_qps": 0.0,
        "node_rtt_ms": 0.0,
        "offload_qps": 0.0,
        "cache_hit_pct": 0.0,
        "db_commit_tps": 0.0,
        "sql_avg_ms": None,
        "sql_p50_ms": None,
        "sql_p99_ms": None,
        "gini": None,
    }

    top_json = run_dir / f"top-{cluster}.json"
    if top_json.exists() and top_json.stat().st_size > 0:
        try:
            doc = json.loads(top_json.read_text())
            pa = doc.get("proxy_aggregate", {})
            dc = doc.get("db_cluster", {})
            rec["proxy_qps"] = round(float(pa.get("total_qps", 0.0)), 1)
            rec["node_rtt_ms"] = round(float(pa.get("avg_node_latency_ms", 0.0)), 2)
            rec["offload_qps"] = round(float(pa.get("offload_qps", 0.0)), 1)
            rec["cache_hit_pct"] = round(float(pa.get("cache_hit_ratio", 0.0)) * 100.0, 1)
            rec["db_commit_tps"] = round(float(dc.get("commit_tps", 0.0)), 1)
        except json.JSONDecodeError:
            pass

    topo_txt = run_dir / f"top-{cluster}-topology.txt"
    if topo_txt.exists():
        raw = topo_txt.read_text(errors="replace")
        m_hdr = re.search(r"SQL (?:avg )?([0-9.]+)ms avg / ([0-9.]+)ms p99", raw)
        if m_hdr:
            rec["sql_avg_ms"] = float(m_hdr.group(1))
            rec["sql_p99_ms"] = float(m_hdr.group(2))
        else:
            m_box = re.search(r"2\. SQL LAT:\s*([0-9.]+)ms avg \| p50 ([0-9.]+)", raw)
            if m_box:
                rec["sql_avg_ms"] = float(m_box.group(1))
                rec["sql_p50_ms"] = float(m_box.group(2))
        m_gini = re.search(r"Gini ([0-9.]+)", raw)
        if m_gini:
            rec["gini"] = float(m_gini.group(1))

    return rec


def main() -> int:
    parser = argparse.ArgumentParser(description="Summarize top-arena parity benchmark logs.")
    parser.add_argument("results_dir", type=pathlib.Path, help="Directory holding suite subdirectories")
    parser.add_argument("--json-out", type=pathlib.Path, default=None, help="Optional path to write parsed JSON")
    parser.add_argument(
        "--allow-failures",
        action="store_true",
        help="Exit 0 even if any pgbench run recorded failed transactions > 0",
    )
    args = parser.parse_args()

    if not args.results_dir.is_dir():
        print(f"error: results directory does not exist: {args.results_dir}", file=sys.stderr)
        return 2

    suite_dirs = sorted(
        [d for d in args.results_dir.iterdir() if d.is_dir()],
        key=lambda d: suite_sort_key(d.name),
    )

    summary: dict[str, Any] = {"suites": {}, "total_runs": 0, "total_failed_runs": 0}
    any_failed = False

    for sdir in suite_dirs:
        clusters: dict[str, Any] = {}
        for cl in ["nano", "pg", "citus"]:
            parsed = parse_cluster_run(sdir, cl)
            if parsed is not None:
                clusters[cl] = parsed
                summary["total_runs"] += 1
                if parsed["failed"] != 0:
                    any_failed = True
                    summary["total_failed_runs"] += 1

        if not clusters:
            continue

        summary["suites"][sdir.name] = clusters
        print(f"\n### {sdir.name}")
        print(
            "| Cluster | Txns | Failed | pgbench TPS | Avg Lat (ms) | Proxy QPS | "
            "Node RTT (ms) | Offload/s | CacheHit% | DB commit_tps | SQL Lat | Gini |"
        )
        print("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :---: |")
        for cl in ["nano", "pg", "citus"]:
            r = clusters.get(cl)
            if r is None:
                continue
            if r["sql_avg_ms"] is not None and r["sql_p99_ms"] is not None:
                sql_str = f"{r['sql_avg_ms']:.1f} ms / {r['sql_p99_ms']:.1f} ms p99"
            elif r["sql_avg_ms"] is not None and r["sql_p50_ms"] is not None:
                sql_str = f"{r['sql_avg_ms']:.1f} ms / p50 {r['sql_p50_ms']:.1f}"
            else:
                sql_str = "—"
            gini_str = f"{r['gini']:.2f}" if r["gini"] is not None else "—"
            print(
                f"| {cl} | {r['txns']} | {r['failed']} | {r['pgbench_tps']:.2f} | "
                f"{r['avg_lat_ms']:.3f} | {r['proxy_qps']:.1f}/s | {r['node_rtt_ms']:.2f} | "
                f"{r['offload_qps']:.1f}/s | {r['cache_hit_pct']:.1f}% | {r['db_commit_tps']:.1f}/s | "
                f"{sql_str} | {gini_str} |"
            )

    if summary["total_runs"] == 0:
        print(f"error: no pgbench-*.log files found under {args.results_dir}", file=sys.stderr)
        return 2

    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(summary, indent=2) + "\n")
        print(f"\n[parse] Wrote JSON summary to {args.json_out}")

    if any_failed and not args.allow_failures:
        print("\nERROR: One or more pgbench runs reported failed transactions > 0.", file=sys.stderr)
        return 1

    print(f"\n[parse] Verified {summary['total_runs']} cluster runs across {len(summary['suites'])} suites with 0 failed transactions.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
