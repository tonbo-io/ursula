"""The runner's resources during test/large.e2e.ts, for .github/workflows/sqlite-vfs-large.yml.

`sample <out>`: once a second until killed, appends one JSON line to `out`: the time in epoch ms;
CPU percent (user, system, iowait) over all cores; MemAvailable, Cached, Dirty and Writeback in MiB;
the whole disks' read and write MB/s and busy percent; loopback and other interfaces' receive MB/s;
and RSS (MiB) and CPU percent of the ursula nodes (summed) and of each large-child.mjs process.

`summary <samples> <large.jsonl> <vitest log>`: prints Markdown: for each open, the samples' mean
and peak between its `opened` event's start_ms and end_ms, then every `event=built` line of the log
(the VFS's split of each build into download, check, image, install, tail and publish).
"""

import json
import os
import re
import sys
import time

TICK = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")
MIB = 1 << 20


def cpu():
    with open("/proc/stat") as f:
        v = [int(x) for x in f.readline().split()[1:]]
    # user nice system idle iowait irq softirq steal
    return {"user": v[0] + v[1], "system": v[2] + v[5] + v[6], "iowait": v[4], "total": sum(v[:8])}


def meminfo():
    out = {}
    with open("/proc/meminfo") as f:
        for line in f:
            k, rest = line.split(":", 1)
            if k in ("MemAvailable", "Cached", "Dirty", "Writeback"):
                out[k] = int(rest.split()[0]) // 1024
    return out


def disks():
    names = [d for d in os.listdir("/sys/block") if not d.startswith(("loop", "ram", "zram"))]
    read = write = 0
    busy = {}
    with open("/proc/diskstats") as f:
        for line in f:
            p = line.split()
            if p[2] in names:
                read += int(p[5]) * 512
                write += int(p[9]) * 512
                busy[p[2]] = int(p[12])
    return {"read": read, "write": write, "busy_ms": busy}


def net():
    lo = other = 0
    with open("/proc/net/dev") as f:
        for line in f.readlines()[2:]:
            name, rest = line.split(":", 1)
            rx = int(rest.split()[0])
            if name.strip() == "lo":
                lo += rx
            else:
                other += rx
    return {"lo": lo, "other": other}


def procs():
    """Per watched process: (group, rss bytes, cpu ticks)."""
    out = {}
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                argv = f.read().split(b"\0")
            with open(f"/proc/{pid}/stat") as f:
                stat = f.read().rsplit(")", 1)[1].split()
        except OSError:
            continue
        exe = os.path.basename(argv[0].decode(errors="replace"))
        if exe == "ursula":
            group = "ursula"
        elif any(a.endswith(b"large-child.mjs") for a in argv):
            group = f"child:{pid}"
        else:
            continue
        # stat after the name: state is [0], utime [11], stime [12], rss pages [21]
        out[pid] = (group, int(stat[21]) * PAGE, int(stat[11]) + int(stat[12]))
    return out


def sample(path):
    prev = None
    while True:
        now = {"t": time.time(), "cpu": cpu(), "disk": disks(), "net": net(), "procs": procs()}
        if prev is not None:
            dt = now["t"] - prev["t"]
            c, pc = now["cpu"], prev["cpu"]
            total = max(c["total"] - pc["total"], 1)
            line = {
                "t": int(now["t"] * 1000),
                "cpu": {k: round(100 * (c[k] - pc[k]) / total, 1) for k in ("user", "system", "iowait")},
                "mem": meminfo(),
                "disk": {
                    "read_mbs": round((now["disk"]["read"] - prev["disk"]["read"]) / MIB / dt, 1),
                    "write_mbs": round((now["disk"]["write"] - prev["disk"]["write"]) / MIB / dt, 1),
                    # The busiest disk's share of the second.
                    "busy": round(
                        100 * max([v - prev["disk"]["busy_ms"].get(d, v) for d, v in now["disk"]["busy_ms"].items()] + [0]) / 1000 / dt,
                        1,
                    ),
                },
                "net": {k: round((now["net"][k] - prev["net"][k]) / MIB / dt, 1) for k in ("lo", "other")},
                "procs": {},
            }
            for pid, (group, rss, ticks) in now["procs"].items():
                before = prev["procs"].get(pid)
                used = 0 if before is None else (ticks - before[2]) / TICK / dt * 100
                g = line["procs"].setdefault(group, {"rss_mib": 0, "cpu": 0.0})
                g["rss_mib"] += rss // MIB
                g["cpu"] = round(g["cpu"] + used, 1)
            with open(path, "a") as f:
                f.write(json.dumps(line) + "\n")
        prev = now
        time.sleep(1)


def flat(line):
    out = {f"cpu_{k}": v for k, v in line["cpu"].items()}
    out.update({f"mem_{k}": v for k, v in line["mem"].items()})
    out.update({f"disk_{k}": v for k, v in line["disk"].items()})
    out.update({f"net_{k}": v for k, v in line["net"].items()})
    ursula = line["procs"].get("ursula", {"rss_mib": 0, "cpu": 0})
    child = [v for k, v in line["procs"].items() if k.startswith("child:")]
    out["ursula_rss_mib"] = ursula["rss_mib"]
    out["ursula_cpu"] = ursula["cpu"]
    out["child_rss_mib"] = sum(v["rss_mib"] for v in child)
    out["child_cpu"] = sum(v["cpu"] for v in child)
    return out


def lines(path):
    """The JSON lines of `path`, without one a kill cut short."""
    out = []
    with open(path) as f:
        for l in f:
            try:
                out.append(json.loads(l))
            except ValueError:
                pass
    return out


def summary(samples_path, large_path, log_path):
    samples = lines(samples_path)
    with open(large_path) as f:
        results = [json.loads(l) for l in f if l.strip()]
    for r in results:
        opens = [("cold open after import", r["cold1"]), ("owner open", r["owner"]["opened"]), ("cold open after publish", r["cold2"])]
        for name, o in opens:
            inside = [flat(s) for s in samples if o["start_ms"] <= s["t"] <= o["end_ms"]]
            print(f"### {r['size_mib']} MiB: {name}, {o['ms']} ms, {len(inside)} samples\n")
            if not inside:
                continue
            print("| metric | mean | peak |\n| --- | --- | --- |")
            for k in sorted({k for s in inside for k in s}):
                vals = [s.get(k, 0) for s in inside]
                print(f"| {k} | {round(sum(vals) / len(vals), 1)} | {max(vals)} |")
            print()
    with open(log_path, errors="replace") as f:
        built = [l.strip() for l in f if re.search(r"\bevent=built\b", l)]
    print("### VFS builds, in order\n\n```")
    for l in built:
        print(l)
    print("```")


if __name__ == "__main__":
    if sys.argv[1] == "sample":
        sample(sys.argv[2])
    else:
        summary(sys.argv[2], sys.argv[3], sys.argv[4])
