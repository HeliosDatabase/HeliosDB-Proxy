#!/usr/bin/env python3
"""Measure user-space instructions, CPU cycles, and context switches for a
running Linux process across all its threads via perf_event_open(2).

Usage:
  hwcount-process.py --pid <pid> --duration <secs> [--tx-count <N>] [--json]
  hwcount-process.py --pid <pid> [--json] -- <command...>

Requires Linux x86_64/arm64 with perf_event_open(2) permitted
(e.g. /proc/sys/kernel/perf_event_paranoid <= 2 for user-space events).
"""
from __future__ import annotations

import argparse
import ctypes
import fcntl
import json
import os
import platform
import struct
import subprocess
import sys
import time

PERF_TYPE_HARDWARE = 0
PERF_COUNT_HW_CPU_CYCLES = 0
PERF_COUNT_HW_INSTRUCTIONS = 1
PERF_FLAG_FD_CLOEXEC = 8
# perf_event_attr flags bitfield: disabled=bit0, exclude_kernel=bit5, exclude_hv=bit6
ATTR_FLAGS = (1 << 0) | (1 << 5) | (1 << 6)
PERF_EVENT_IOC_ENABLE = 0x2400
PERF_EVENT_IOC_DISABLE = 0x2401
PERF_EVENT_IOC_RESET = 0x2403


def perf_syscall_nr() -> int:
    machine = platform.machine().lower()
    if machine in ("x86_64", "amd64"):
        return 298
    if machine in ("aarch64", "arm64"):
        return 241
    raise OSError(f"unsupported architecture for perf_event_open: {machine}")


def open_counter(libc, sys_nr: int, tid: int, hw_config: int) -> int:
    buf = bytearray(128)
    struct.pack_into(
        "IIQQQQQ",
        buf,
        0,
        PERF_TYPE_HARDWARE,
        128,
        hw_config,
        0,
        0,
        0,
        ATTR_FLAGS,
    )
    c_buf = ctypes.create_string_buffer(bytes(buf), len(buf))
    fd = libc.syscall(sys_nr, c_buf, tid, -1, -1, PERF_FLAG_FD_CLOEXEC)
    if fd < 0:
        err = ctypes.get_errno()
        raise OSError(err, f"perf_event_open(tid={tid}, cfg={hw_config}): {os.strerror(err)}")
    return fd


def read_ctxt_switches(pid: int) -> tuple[int, int]:
    vol = 0
    nonvol = 0
    task_dir = f"/proc/{pid}/task"
    for tid in os.listdir(task_dir):
        try:
            with open(f"{task_dir}/{tid}/status", "r", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("voluntary_ctxt_switches:"):
                        vol += int(line.split()[1])
                    elif line.startswith("nonvoluntary_ctxt_switches:"):
                        nonvol += int(line.split()[1])
        except OSError:
            pass
    return vol, nonvol


def measure(pid: int, duration: float | None, cmd: list[str], tx_count: int | None) -> dict:
    if sys.platform != "linux":
        raise OSError("hwcount-process.py requires Linux perf_event_open(2)")
    task_dir = f"/proc/{pid}/task"
    if not os.path.isdir(task_dir):
        raise FileNotFoundError(f"process {pid} not found ({task_dir})")

    sys_nr = perf_syscall_nr()
    libc = ctypes.CDLL(None, use_errno=True)
    tids = [int(t) for t in os.listdir(task_dir)]
    fds: list[tuple[int, int]] = []
    try:
        for tid in tids:
            try:
                fd_i = open_counter(libc, sys_nr, tid, PERF_COUNT_HW_INSTRUCTIONS)
            except OSError:
                if not os.path.isdir(f"{task_dir}/{tid}"):
                    continue
                raise
            try:
                fd_c = open_counter(libc, sys_nr, tid, PERF_COUNT_HW_CPU_CYCLES)
            except OSError:
                os.close(fd_i)
                if not os.path.isdir(f"{task_dir}/{tid}"):
                    continue
                raise
            fds.append((fd_i, fd_c))

        if not fds:
            raise RuntimeError(f"no live threads attached for pid {pid}")

        for fd_i, fd_c in fds:
            fcntl.ioctl(fd_i, PERF_EVENT_IOC_RESET, 0)
            fcntl.ioctl(fd_c, PERF_EVENT_IOC_RESET, 0)
        vol0, nvol0 = read_ctxt_switches(pid)
        t0 = time.monotonic()
        for fd_i, fd_c in fds:
            fcntl.ioctl(fd_i, PERF_EVENT_IOC_ENABLE, 0)
            fcntl.ioctl(fd_c, PERF_EVENT_IOC_ENABLE, 0)

        cmd_exit = 0
        if cmd:
            cmd_exit = subprocess.run(cmd, check=False).returncode
        else:
            time.sleep(duration or 1.0)

        for fd_i, fd_c in fds:
            fcntl.ioctl(fd_i, PERF_EVENT_IOC_DISABLE, 0)
            fcntl.ioctl(fd_c, PERF_EVENT_IOC_DISABLE, 0)
        elapsed = time.monotonic() - t0
        vol1, nvol1 = read_ctxt_switches(pid)

        instructions = sum(struct.unpack("Q", os.read(fd_i, 8))[0] for fd_i, _ in fds)
        cycles = sum(struct.unpack("Q", os.read(fd_c, 8))[0] for _, fd_c in fds)
        vol_cs = max(0, vol1 - vol0)
        nonvol_cs = max(0, nvol1 - nvol0)
        out = {
            "pid": pid,
            "threads": len(fds),
            "elapsed_secs": round(elapsed, 4),
            "instructions": instructions,
            "cycles": cycles,
            "ipc": round(instructions / cycles, 4) if cycles > 0 else 0.0,
            "voluntary_ctxt_switches": vol_cs,
            "nonvoluntary_ctxt_switches": nonvol_cs,
            "cmd_exit": cmd_exit,
        }
        if tx_count and tx_count > 0:
            out["tx_count"] = tx_count
            out["instr_per_tx"] = round(instructions / tx_count, 2)
            out["cycles_per_tx"] = round(cycles / tx_count, 2)
            out["vol_cs_per_tx"] = round(vol_cs / tx_count, 4)
            out["nonvol_cs_per_tx"] = round(nonvol_cs / tx_count, 4)
        return out
    finally:
        for fd_i, fd_c in fds:
            for fd in (fd_i, fd_c):
                try:
                    os.close(fd)
                except OSError:
                    pass


def parse_args(argv: list[str]) -> argparse.Namespace:
    if "--" in argv:
        idx = argv.index("--")
        head, cmd = argv[:idx], argv[idx + 1 :]
    else:
        head, cmd = argv, []
    p = argparse.ArgumentParser(
        description="Measure user-space instructions, CPU cycles, and context switches via perf_event_open(2)."
    )
    p.add_argument("--pid", type=int, required=True, help="Target process ID")
    p.add_argument("--duration", type=float, default=None, help="Sampling duration in seconds (when no -- command is given)")
    p.add_argument("--tx-count", type=int, default=None, help="Optional transaction count to compute per-tx ratios")
    p.add_argument("--json", action="store_true", help="Emit JSON output")
    ns = p.parse_args(head)
    if ns.pid <= 0:
        p.error("--pid must be a positive integer")
    if not cmd and (ns.duration is None or ns.duration <= 0):
        p.error("either --duration <secs> (> 0) or -- <command...> is required")
    if ns.tx_count is not None and ns.tx_count <= 0:
        p.error("--tx-count must be a positive integer")
    ns.cmd = cmd
    return ns


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    try:
        res = measure(args.pid, args.duration, args.cmd, args.tx_count)
    except (OSError, FileNotFoundError, RuntimeError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(res, indent=2, sort_keys=True))
    else:
        parts = [
            f"pid={res['pid']}",
            f"threads={res['threads']}",
            f"elapsed={res['elapsed_secs']:.3f}s",
            f"instructions={res['instructions']}",
            f"cycles={res['cycles']}",
            f"ipc={res['ipc']:.3f}",
            f"vcs={res['voluntary_ctxt_switches']}",
            f"nvcs={res['nonvoluntary_ctxt_switches']}",
        ]
        if "instr_per_tx" in res:
            parts.append(f"instr/tx={res['instr_per_tx']:.1f}")
            parts.append(f"cyc/tx={res['cycles_per_tx']:.1f}")
        print(" ".join(parts))
    return res["cmd_exit"]


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
