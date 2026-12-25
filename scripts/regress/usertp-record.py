#!/usr/bin/env python3
"""The record of one user-path pass: what ran, on what, under which load.

scripts/regress/bench-usertp.sh keeps it as <out>/<label>-run.json, and
scripts/regress/compare-usertp.py reads it to refuse a comparison of arms that
did not run under the same conditions.

    usertp-record.py begin FILE section.key=value ...
        starts the record: the caller's values (sections binary, backend,
        settings, plant), the time, the load average, the sha256 and
        `--version` of binary.path, the CPU count and the kernel
    usertp-record.py proxy FILE MODE PID CONFIG ADMIN
        adds the proxy that serves pool mode MODE: its configuration, its
        threads by name, the runtime variables it was started with, its CPU
        limits. Called when the proxy is ready and again after its last cell.
    usertp-record.py end FILE
        adds the time and the load average after the pass

Only variables on the list below are recorded, and they are read from the
running proxy, so the record holds what it was really given. Tokens and
passwords are on no list.
"""
import hashlib
import json
import os
import pathlib
import platform
import re
import subprocess
import sys
import urllib.request
from datetime import datetime, timezone

SCHEMA = 1
VERSION_TIMEOUT_SECS = 5
ADMIN_TIMEOUT_SECS = 2

ENV_PREFIXES = ("TOKIO_", "RAYON_", "RUST_", "MALLOC_", "MIMALLOC_", "_RJEM_")
ENV_NAMES = ("GLIBC_TUNABLES", "LD_PRELOAD", "LD_LIBRARY_PATH")

# Linux cuts a thread name to 15 characters: "tokio-rt-worker" (tokio 1.50 and
# newer) just fits, "tokio-runtime-worker" (older) does not.
TOKIO_THREADS = ("tokio-rt-worker", "tokio-runtime-w")
PER_CORE_THREAD = re.compile(r"helios-w\d+")


def now():
    return datetime.now(timezone.utc).isoformat()


def load_average():
    return [float(x) for x in pathlib.Path("/proc/loadavg").read_text().split()[:3]]


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def binary_version(path):
    """The first line of `<binary> --version`, or None."""
    try:
        p = subprocess.run([path, "--version"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, timeout=VERSION_TIMEOUT_SECS, check=True)
    except (OSError, subprocess.SubprocessError):
        return None
    lines = p.stdout.decode(errors="replace").strip().splitlines()
    return lines[0] if lines else None


def classify(names):
    """Count threads by name. `tokio` holds the workers of the Tokio runtime and
    its blocking threads, which carry the same name; `per_core` the workers of
    `[runtime] mode = "thread_per_core"`."""
    count = {}
    for name in names:
        count[name] = count.get(name, 0) + 1
    return {
        "tokio": sum(n for name, n in count.items() if name.startswith(TOKIO_THREADS)),
        "per_core": sum(n for name, n in count.items() if PER_CORE_THREAD.fullmatch(name)),
        "total": sum(count.values()),
        "names": dict(sorted(count.items())),
    }


def fewest(first, second):
    """Of two samples of one proxy, both without load: the lower count of each
    kind. Tokio's blocking threads end after some seconds without work, its
    workers do not, so the lower count is nearer to the workers."""
    if not first:
        return second
    return dict(second,
                tokio=min(first["tokio"], second["tokio"]),
                per_core=min(first["per_core"], second["per_core"]))


def thread_names(pid):
    names = []
    for comm in pathlib.Path(f"/proc/{pid}/task").glob("*/comm"):
        try:
            names.append(comm.read_text().rstrip("\n"))
        except OSError:
            continue  # the thread ended meanwhile
    return names


def pick_env(environ):
    """The recorded variables out of the bytes of /proc/<pid>/environ."""
    picked = {}
    for item in environ.split(b"\0"):
        name, sep, value = item.decode(errors="replace").partition("=")
        if sep and (name.startswith(ENV_PREFIXES) or name in ENV_NAMES):
            picked[name] = value
    return dict(sorted(picked.items()))


def cpu_quota(cgroup_text, root="/sys/fs/cgroup"):
    """The smallest CPU limit, in CPUs, of a process's cgroup and those above it
    (cgroup v2, `cgroup_text` is /proc/<pid>/cgroup); None without a limit."""
    path = next((line[3:] for line in cgroup_text.splitlines() if line.startswith("0::")), None)
    if path is None:
        return None
    limits = []
    root = pathlib.Path(root)
    group = root / path.strip("/")
    while True:
        try:
            quota, period = (group / "cpu.max").read_text().split()
            if quota != "max":
                limits.append(int(quota) / int(period))
        except (OSError, ValueError):
            pass  # the root group has no such file
        if group == root or root not in group.parents:
            break
        group = group.parent
    return min(limits) if limits else None


def cpus_allowed(status_text):
    for line in status_text.splitlines():
        if line.startswith("Cpus_allowed_list:"):
            return line.split(":", 1)[1].strip()
    return None


def reported_workers(admin):
    """`workers` of GET /api/runtime, which proxies before 3.5.0 do not have.
    For information: the comparison counts threads, the same way for every
    version."""
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(f"http://{admin}/api/runtime", timeout=ADMIN_TIMEOUT_SECS) as answer:
            workers = json.load(answer).get("workers")
    except (OSError, ValueError, AttributeError):
        return None
    return workers if isinstance(workers, int) else None


def save(path, record):
    tmp = f"{path}.tmp"
    with open(tmp, "w") as fh:
        json.dump(record, fh, indent=1)
        fh.write("\n")
    os.replace(tmp, path)


def begin(path, values):
    record = {"schema": SCHEMA, "started_at": now(), "load_before": load_average()}
    for item in values:
        name, sep, value = item.partition("=")
        section, dot, key = name.partition(".")
        if not (sep and dot and section and key):
            raise ValueError(f"{item!r} is not section.key=value")
        record.setdefault(section, {})[key] = value
    binary = record["binary"]
    binary["sha256"] = sha256(binary["path"])
    binary["version"] = binary_version(binary["path"])
    record["host"] = {"cpus": os.cpu_count(), "kernel": platform.release()}
    record["proxies"] = {}
    save(path, record)


def proxy(path, mode, pid, config, admin):
    with open(path) as fh:
        record = json.load(fh)
    proc = pathlib.Path("/proc") / str(int(pid))
    text = pathlib.Path(config).read_text()
    threads = classify(thread_names(pid))
    earlier = record["proxies"].get(mode)
    if earlier and threads["tokio"] + threads["per_core"] == 0:
        # It died under load. What is known of it stays, its cells show the rest.
        raise ProcessLookupError(f"the proxy {pid} has no worker threads any more")
    record["proxies"][mode] = {
        "config": text,
        "config_sha256": hashlib.sha256(text.encode()).hexdigest(),
        "threads": fewest(earlier["threads"] if earlier else None, threads),
        "reported_workers": reported_workers(admin),
        "env": pick_env((proc / "environ").read_bytes()),
        "cpus_allowed": cpus_allowed((proc / "status").read_text()),
        "cpu_quota": cpu_quota((proc / "cgroup").read_text()),
    }
    save(path, record)


def end(path):
    with open(path) as fh:
        record = json.load(fh)
    record["load_after"] = load_average()
    record["ended_at"] = now()
    save(path, record)


def main(argv):
    os.umask(0o077)
    command, args = (argv[1], argv[2:]) if len(argv) > 1 else (None, [])
    if command == "begin" and len(args) >= 2:
        begin(args[0], args[1:])
    elif command == "proxy" and len(args) == 5:
        proxy(*args)
    elif command == "end" and len(args) == 1:
        end(args[0])
    else:
        print(__doc__, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
