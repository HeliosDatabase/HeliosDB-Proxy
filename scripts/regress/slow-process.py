#!/usr/bin/env python3
"""Hold a running process still for a given share of the time: the planted
slowdown that shows whether scripts/perf-gate-userpath.sh can see a regression.

    slow-process.py <pid> <percent> <period_ms>

Once per period the process is stopped (SIGSTOP), kept so for <percent> of the
period and continued (SIGCONT). Stop number k is centred at
start + (k + 0.5) * period, so every window of n periods holds the centres of n
stops, wherever it begins. Each stop makes up for the error of the ones before.
It runs until SIGTERM, until the process is gone, or until its own parent is
gone, and always continues the process before it ends.

The first output line is `started`. The last one is JSON:
  asked_pct, stops, stopped_ms (whole stops only), elapsed_ms, and actual_pct,
  the share of the periods with a stop that the process was held still.

Why the process is stopped, and not something slower put in its way:
- A TCP relay such as tcp-relay.py would have to add about 20 microseconds to a
  read of 0.4 ms. asyncio timers have a resolution of 1 ms, and a relay in
  Python costs far more than 5% by itself: it would have to stand in front of
  both binaries, and the gate would measure the relay.
- A delay alone is also absorbed when the proxy is saturated: the clients wait
  in a closed loop, and the throughput stays at the capacity of the proxy.
- A proxy setting (analytics, a rewrite rule) costs an amount of CPU that
  changes from version to version; it cannot be set to 5%.
- Holding the whole process still for 5% of the time takes 5% of its capacity
  and delays the requests by the same share, whether CPU or latency limits them.

What to expect: with stops of length S, and a backend that can go on for the
time L without the proxy (at most one transaction), the loss of throughput is
percent * (1 - L / S). Few long stops therefore show more of the slowdown than
many short ones. Fewer than 1% of the transactions meet a stop, so the p99 of a
cell mostly does not move: the loss shows in the TPS.
"""
import json
import os
import signal
import sys
import time


class Ended(Exception):
    """SIGTERM or SIGINT arrived."""


def run(pid, pct, period, clock, sleep, kill, alive):
    """Stop and continue `pid` until `alive()` is false, the process is gone or
    `Ended` is raised; `period` in seconds. Returns the report."""
    start = clock()
    stops, stopped = 0, 0.0
    try:
        while True:
            # what is missing to `pct` of all periods up to this one
            want = min(max(period * pct / 100 * (stops + 1) - stopped, 0.0), period)
            pause = start + (stops + 0.5) * period - want / 2 - clock()
            if pause > 0:
                sleep(pause)
            if not alive():
                break
            began = clock()
            kill(pid, signal.SIGSTOP)
            sleep(want)
            kill(pid, signal.SIGCONT)
            stopped += clock() - began
            stops += 1
    except (Ended, ProcessLookupError):
        pass
    finally:
        try:
            kill(pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
    return {
        "asked_pct": pct,
        "stops": stops,
        "stopped_ms": round(stopped * 1000, 1),
        "elapsed_ms": round((clock() - start) * 1000, 1),
        "actual_pct": round(stopped / (stops * period) * 100, 2) if stops else 0.0,
    }


def main(argv):
    try:
        pid, pct, period_ms = int(argv[1]), float(argv[2]), float(argv[3])
        if len(argv) != 4 or pid <= 1 or not 0 < pct < 100 or not 0 < period_ms < float("inf"):
            raise ValueError
    except (IndexError, ValueError):
        print("usage: slow-process.py <pid> <percent, over 0 and under 100> <period_ms>", file=sys.stderr)
        return 2

    def end(_signum, _frame):
        # one is enough: a second signal must not interrupt the clean-up
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        raise Ended

    parent = os.getppid()
    report = None
    try:
        signal.signal(signal.SIGTERM, end)
        signal.signal(signal.SIGINT, end)
        print("started", flush=True)
        report = run(pid, pct, period_ms / 1000, time.monotonic, time.sleep, os.kill,
                     lambda: os.getppid() == parent)
    except Ended:
        pass  # before the first stop, or after the last one
    finally:
        try:
            os.kill(pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
    if report is not None:
        print(json.dumps(report), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
