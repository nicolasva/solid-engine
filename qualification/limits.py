#!/usr/bin/env python3
"""What limits the throughput in each durability mode: the processor or the disk (Linux).

  limits.py --work <directory on the disk to measure> [--memory /dev/shm/solid-engine-limits] [--out runs.tsv]

The same load runs in `memory`, `balanced` and `strict`. In the durable modes it runs twice: data directory on the disk, then on files in
memory, where a synchronization costs nothing: the difference is what the disk takes. In the meantime, the threads of the server are observed:

  shard    share of the time that the busiest shard thread spends computing. Close to 100 %, the shard is the limit
  journal  the same for the busiest writer of a journal, then the share of the time that writers spend waiting for the disk
  machine  share of the processors used by everything, load generator included. Close to 100 %, the machine is the limit

When nothing is close to its limit, the time goes in the exchanges: the threads and the client wait for each other. With one shard in a durable
mode, the shard and its journal work in turn: neither is busy all the time, but together they are. More shards can then help although no
processor is full: compare the rows with one and with four shards.

A value is the median of the repetitions. It proves nothing on a machine that also does something else, nor in a container that cannot use every
processor of the machine."""
import argparse
import collections
import glob
import os
import random
import re
import statistics
import subprocess
import sys
import time

import common
import perf

TICKS = os.sysconf("SC_CLK_TCK")
LOADS = {  # name: (options of the load generator, numbers of shards)
    "batches of 256": ("--producers 6 --consumers 6 --batch 256 --window 16", (1, 4)),
    "batches of 32": (perf.HEAVY, (1, 4)),  # `cycle-high` of perf.py
    "one job at a time": ("", (4,)),  # `cycle-low`
}
WARM, WINDOW = 1, 2  # seconds


def threads_of(pid, name):
    """Directories in /proc of the threads whose name starts with `name`."""
    found = []
    for path in glob.glob(f"/proc/{pid}/task/*/comm"):
        try:
            if open(path).read().startswith(name):
                found.append(os.path.dirname(path))
        except OSError:
            pass  # ended in the meantime
    return found


def state(thread):
    """(waiting for the disk, processor time in ticks)"""
    fields = open(f"{thread}/stat").read().rsplit(")", 1)[1].split()
    return fields[0] == "D", int(fields[11]) + int(fields[12])


def server_of(client, deadline):
    """Process started by the load generator, once it serves connections."""
    while time.time() < deadline:
        for path in glob.glob("/proc/[0-9]*/stat"):
            try:
                parent = open(path).read().rsplit(")", 1)[1].split()[1]
            except OSError:
                continue  # ended in the meantime
            if parent == str(client) and threads_of(path.split("/")[2], "se-writer"):
                return path.split("/")[2]
        time.sleep(0.01)
    sys.exit("the server did not start")


def measure(a, load, shards, mode, directory):
    line = [common.tool("load"), "--server", a.new, "--dir", f"{directory}/load", "--mode", mode, "--shards", str(shards), "--scenario", "cycle",
            "--snapshot-every", "100000", "--warm", str(WARM), "--secs", str(WINDOW + 1), *LOADS[load][0].split()]
    client = subprocess.Popen(line, env=common.environment({}), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    server = server_of(client.pid, time.time() + 30)
    time.sleep(WARM + 0.3)
    threads, journals = threads_of(server, "shard-"), threads_of(server, "solid-engine-wa")
    before = {t: state(t)[1] for t in threads + journals}
    processor, start, waits = perf.Processor(), time.time(), []
    while time.time() - start < WINDOW:
        time.sleep(0.02)
        waits += [state(t)[0] for t in journals]
    seconds, ticks = time.time() - start, perf.Processor.ticks() - processor.busy
    busiest = lambda group: max((state(t)[1] - before[t] for t in group), default=0) / TICKS / seconds
    shard, journal = busiest(threads), busiest(journals)
    out, errors = client.communicate(timeout=120)
    if client.returncode:
        sys.exit(f"{' '.join(line)}: {errors[-800:]}")
    found = dict(re.findall(r"(\w+)=([\d.]+)", out))
    return {"jobs_per_s": float(found["jobs_per_s"]), "server": float(found["cpu_cores"]), "shard": shard, "journal": journal,
            "disk": statistics.mean(waits or [0]), "machine": ticks / TICKS / seconds / os.cpu_count(), "push_p99_us": float(found["push_p99_us"])}


def synchronization_ms(directory):
    """Median time of the synchronization of one small write, as the journal does."""
    os.makedirs(directory, exist_ok=True)
    times = []
    with open(f"{directory}/probe", "wb", buffering=0) as f:
        for _ in range(100):
            f.write(bytes(4096))
            start = time.perf_counter()
            os.fdatasync(f.fileno())
            times.append(time.perf_counter() - start)
    os.remove(f"{directory}/probe")
    return statistics.median(times) * 1000


def verdict(found, in_memory):
    """What limits the medians `found`. `in_memory`: the same load on files in memory."""
    limits = []
    if found["jobs_per_s"] < 0.9 * in_memory["jobs_per_s"]:
        limits.append(f"disk ({1 - found['jobs_per_s'] / in_memory['jobs_per_s']:.0%} of the throughput)")
    if found["shard"] >= 0.85:
        limits.append("processor of a shard")
    if found["machine"] >= 0.9:
        limits.append("processors of the machine")
    return ", ".join(limits) or "none alone: the threads and the client wait for each other"


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter), previous=False)
    parser.add_argument("--memory", default="/dev/shm/solid-engine-limits", help="directory on files in memory")
    parser.add_argument("--repeat", type=int, default=3)
    a = parser.parse_args()
    if not common.LINUX:
        sys.exit("Linux only: the state of the threads is read in /proc")
    places = {"disk": f"{a.work}/limits", "memory": a.memory}
    for place, directory in places.items():
        print(f"synchronization of 4 KiB, {place}: {synchronization_ms(directory):.3f} ms ({directory})")
    cases = [(load, shards, mode, place) for load, (_, counts) in LOADS.items() for shards in counts for mode in perf.MODES
             for place in (places if mode != "memory" else ("memory",))]
    found, order = collections.defaultdict(list), random.Random(1)
    out = open(a.out, "w", buffering=1) if a.out else None
    for _ in range(a.repeat):
        order.shuffle(cases)
        for case in cases:
            result = measure(a, *case[:3], places[case[3]])
            found[case].append(result)
            if out:
                out.write("\t".join(map(str, case)) + "\t" + " ".join(f"{k}={v:.4g}" for k, v in result.items()) + "\n")
    median = {case: {k: statistics.median(r[k] for r in runs) for k in runs[0]} for case, runs in found.items()}
    print(f"\n{os.cpu_count()} processors, {a.repeat} repetitions\n")
    print("| Load | Shards | Mode | Files on | jobs/s | Push p99 | Busiest shard | Busiest journal | Journals waiting for the disk | Server "
          "| Machine | Limit |\n|---|---|---|---|---|---|---|---|---|---|---|---|")
    for load, shards, mode, place in sorted(median, key=lambda c: (list(LOADS).index(c[0]), c[1], perf.MODES.index(c[2]), c[3])):
        m = median[load, shards, mode, place]
        limit = verdict(m, median[load, shards, mode, "memory"])
        print(f"| {load} | {shards} | {mode} | {'-' if mode == 'memory' else place} | {m['jobs_per_s']:,.0f} | {m['push_p99_us'] / 1000:.2f} ms "
              f"| {m['shard']:.0%} | {m['journal']:.0%} | {m['disk']:.0%} | {m['server']:.1f} cores | {m['machine']:.0%} | {limit} |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
