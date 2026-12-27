#!/usr/bin/env python3
"""Performance of the server under test against an earlier release.

  perf.py run --previous DIR --out runs.tsv    measures; the same command again resumes an interrupted campaign
  perf.py report runs.tsv...                   compares; the exit code is 1 when a result is beyond its threshold

Randomised complete blocks: inside a block, every scenario runs three times in a row, in random order, with the earlier
release, with the same executable again (its difference is the noise of the machine) and with the version under test.
A value is always divided by the value of the earlier release in the same block.

Decision, on the exact confidence interval of the median of these ratios: "within" when the whole interval respects the
threshold, "beyond" when the whole interval exceeds it, "not conclusive" otherwise. NOT CONCLUSIVE IS NOT A PASS: repeat the
scenario with more blocks (--first, --only), on a quieter machine."""
import argparse
import collections
import ctypes
import math
import os
import random
import re
import resource
import shutil
import statistics
import sys
import time

import common

HEAVY = "--producers 8 --consumers 8 --batch 32 --window 8"
MODES = ("memory", "balanced", "strict")
SCENARIOS = {  # options of the load generator; four shards, 128-byte payloads, a snapshot every 100,000 records unless stated
    **{f"cycle-low-{m}": f"--scenario cycle --mode {m} --secs {3 if m == 'memory' else 6}" for m in MODES},
    **{f"cycle-high-{m}": f"--scenario cycle --mode {m} {HEAVY} --secs 3" for m in MODES},
    **{f"admission-{m}": f"--scenario admission --mode {m} --producers 8 --window 64 --secs 3" for m in MODES},
    **{f"backlog-{m}": f"--scenario cycle --mode {m} {HEAVY} --backlog 400000 --secs 3" for m in MODES},
    **{f"drain-{m}": f"--scenario drain --mode {m} --consumers 8 --batch 64 --backlog 400000" for m in MODES[1:]},
    **{f"snapshots-{m}": f"--scenario cycle --mode {m} {HEAVY} --backlog 100000 --secs 3 --snapshot-every 20000" for m in MODES[1:]},
    "recover-wal": "--scenario recover --mode strict --backlog 400000 --snapshot-every 0",
    "recover-snapshot": "--scenario recover --mode strict --backlog 400000",
}
# Without the network: examples of the repository, with the expression that finds their result.
EXAMPLES = {
    "engine-only": ("engine_only", ["8", "32", "1000000"], "jobs_per_s", r"\| ([\d.]+) jobs/s"),
    "engine-batch": ("engine_batch", [], "us_per_job", r"µs/job total ([\d.]+)"),
    "shard-floor": ("shard_floor", ["4000000"], "us_per_job", r"([\d.]+) µs/job"),
}
REACTORS = {  # measured on Linux only, reported everywhere
    "direct": {"SOLID_ENGINE_REACTORS": "4", "SOLID_ENGINE_REACTOR_DIRECT": "1"},
    "spsc": {"SOLID_ENGINE_REACTORS": "2", "SOLID_ENGINE_SPSC": "1"},
}
SCENARIOS.update({f"{r}-high-{m}": SCENARIOS[f"cycle-high-{m}"] for r in REACTORS for m in MODES[:2]})
EVERY = [*SCENARIOS, *EXAMPLES, "micro"]
# What can run on a directory divided into partitions.
DIVISIBLE = [s for s, options in SCENARIOS.items() if "--mode memory" not in options and s.split("-")[0] not in REACTORS]

# metric: (label, +1 when higher is better, threshold in %)
METRICS = {
    "jobs_per_s": ("throughput", 1, 5), "us_per_job": ("time per job", -1, 5), "recovery_ms": ("recovery time", -1, 10),
    **{f"{o}_p99_us": (f"{o} p99", -1, 10) for o in ("push", "claim", "ack")},
    **{f"{o}_p{p}_us": (f"{o} p{q}", -1, None) for o in ("push", "claim", "ack") for p, q in (("50", 50), ("95", 95), ("999", "99.9"))},
    "cpu_us_per_job": ("CPU per job", -1, None), "instr_per_job": ("instructions per job", -1, None),
    "cpu_ms": ("recovery CPU", -1, None), "max_footprint_mb": ("peak memory", -1, None),
    "written_b_per_job": ("bytes written per job", -1, None),
}


class Processor:
    """Cores used by the other programs of the machine: it must be close to 0 on an isolated machine."""

    def __init__(self):
        self.start, self.busy, self.own = time.time(), self.ticks(), self.children()

    @staticmethod
    def ticks():
        if common.LINUX:
            user, nice, system = open("/proc/stat").readline().split()[1:4]
            return int(user) + int(nice) + int(system)
        libc, size, load = ctypes.CDLL(None), ctypes.c_uint(4), (ctypes.c_uint * 4)()
        assert libc.host_statistics(libc.mach_host_self(), 3, load, ctypes.byref(size)) == 0
        return load[0] + load[1] + load[3]  # user, system, nice

    @staticmethod
    def children():
        r = resource.getrusage(resource.RUSAGE_CHILDREN)
        return r.ru_utime + r.ru_stime

    def others(self):
        busy = (self.ticks() - self.busy) / os.sysconf("SC_CLK_TCK")
        return max(0.0, (busy - (self.children() - self.own)) / (time.time() - self.start))


def command(scenario, version, a):
    """(command, environment, reader of the result) for one version, "previous" or "new"."""
    repository = common.REPOSITORY if version == "new" else a.previous
    release = (lambda d, n: common.built(d, n)) if version == "new" else (lambda d, n: f"{d}/target/release/{n}")
    whole = lambda text: text if "=" in text else None
    if scenario == "micro":
        return [release(f"{repository}/qualification", "micro"), f"{a.work}/micro"], {}, whole
    if scenario in EXAMPLES:
        name, arguments, metric, expression = EXAMPLES[scenario]
        found = lambda text: (m := re.search(expression, text)) and f"{metric}={m[1]}"
        return [release(repository, f"examples/{name}"), *arguments], {}, found
    options = SCENARIOS[scenario].split()
    if a.seconds and "--secs" in options:
        options[options.index("--secs") + 1] = str(a.seconds)
    options += [] if "--snapshot-every" in options else ["--snapshot-every", "100000"]
    extra = {"SOLID_ENGINE_WAL_ROTATE_BYTES": "4194304"} if scenario.startswith("snapshots-") else {}
    extra.update(REACTORS.get(scenario.split("-")[0], {}))
    options += ["--activated", "1"] if a.activated and version == "new" else []
    # One client for both versions: only the server changes.
    return [common.tool("load"), "--server", release(repository, "solid-engine-server"), "--dir", f"{a.work}/load", *options], extra, whole


def measure(a):
    done = {tuple(line.split("\t")[:3]) for line in open(a.out)} if os.path.exists(a.out) else set()
    os.makedirs(a.work, exist_ok=True)
    failed, start = 0, time.time()
    with open(a.out, "a", buffering=1) as out:
        for block in range(a.first, a.first + a.blocks):
            order = random.Random(f"{a.seed}-{block}")
            scenarios = [s for s in EVERY if re.search(a.only, s) and (common.LINUX or s.split("-")[0] not in REACTORS)]
            if a.activated:
                scenarios = [s for s in scenarios if s in DIVISIBLE]
            order.shuffle(scenarios)
            for scenario in scenarios:
                variants = ["previous", "previous-again", "new"]
                order.shuffle(variants)
                for variant in variants:
                    if (scenario, variant, str(block)) in done:
                        continue
                    line, extra, reader = command(scenario, variant.split("-")[0], a)
                    processor = Processor()
                    code, text, seconds = common.run(line, extra)
                    others, result = processor.others(), reader(text) if code == 0 else None
                    if not result:
                        failed += 1
                        print(f"FAILED {scenario} {variant} block={block}: {code} {text[-400:]}", flush=True)
                        continue
                    out.write(f"{scenario}\t{variant}\t{block}\t{seconds:.1f}\t{others:.2f}\t{result}\n")
            print(f"block {block}: {time.time() - start:.0f} s since the start", flush=True)
    shutil.rmtree(a.work, ignore_errors=True)
    return failed


def interval(ratios):
    """Exact interval for the median, whatever the distribution: the j-th smallest and j-th largest ratios, with the largest j
    whose coverage 1 - 2 P(Bin(n, 1/2) < j) is at least 95 %. Fewer than six blocks cannot reach it: no interval."""
    ratios, n, best = sorted(ratios), len(ratios), None
    for j in range(1, n // 2 + 1):
        if 1 - 2 * sum(math.comb(n, i) for i in range(j)) / 2**n >= 0.95:
            best = (ratios[j - 1], ratios[n - j])
    return best


def report(paths):
    values, others, refused = collections.defaultdict(dict), [], collections.Counter()
    for line in (line for p in paths for line in open(p)):
        scenario, variant, block, _, foreign, result = line.rstrip("\n").split("\t")
        others.append(float(foreign))
        for name, value in (x.split("=", 1) for x in result.split() if "=" in x):
            if re.fullmatch(r"[\d.]+", value):
                values[scenario, name][variant, int(block)] = float(value)
            if name in ("refused_claims", "refused_acks"):
                refused[name, variant] += int(value)

    def compare(series, variant):
        blocks = sorted(b for v, b in series if v == variant and series.get(("previous", b)))
        ratios = [series[variant, b] / series["previous", b] for b in blocks]
        return ratios, interval(ratios)

    percent = lambda r: f"{(r - 1) * 100:+.1f}"
    show = lambda r, i: f"{percent(statistics.median(r))} [{percent(i[0])}; {percent(i[1])}]" if i else "–"
    print("Differences in %, median of the paired ratios and its interval at 95 % or more.\n")
    print("| Scenario | Metric | Blocks | Earlier release | Noise | Version under test | Threshold | Result |")
    print("|---|---|---|---|---|---|---|---|")
    count = collections.Counter()
    for scenario in (s for s in EVERY if any(k[0] == s for k in values)):
        names = [n for s, n in values if s == scenario and (n in METRICS or scenario == "micro")]
        for name in sorted(names, key=lambda n: (METRICS.get(n, (0, 0, None))[2] is None, list(METRICS).index(n) if n in METRICS else 0)):
            label, sense, threshold = METRICS.get(name, (name, -1, None))
            series = values[scenario, name]
            if not max(series.values()):
                continue  # not measured by this scenario or on this system
            ratios, bounds = compare(series, "new")
            if not ratios:
                continue
            result = "information"
            if threshold:
                losses = sorted((1 - x) * 100 if sense > 0 else (x - 1) * 100 for x in bounds or (0, math.inf))
                result = "within" if losses[1] <= threshold else "**beyond**" if losses[0] > threshold else "not conclusive"
                count[result] += 1
            earlier = statistics.median(v for (variant, _), v in series.items() if variant == "previous")
            limit = "" if not threshold else f"{-threshold if sense > 0 else threshold:+d} %"
            print(f"| `{scenario}` | {label} | {len(ratios)} | {earlier:,.6g} | {show(*compare(series, 'previous-again'))} "
                  f"| {show(ratios, bounds)} | {limit} | {result} |")
    print(f"\n{count['within']} within the threshold, {count['not conclusive']} not conclusive (not a pass), "
          f"{count['**beyond**']} beyond the threshold.")
    for name, request in (("refused_claims", "Claims"), ("refused_acks", "Acknowledgements")):
        print(f"{request} refused as `Overloaded`, then sent again: "
              + ", ".join(f"{refused[name, v]} {label}" for v, label in (("previous", "earlier release"), ("previous-again", "earlier release again"),
                                                                       ("new", "version under test"))) + ".")
    if others:
        print(f"CPU used by other programs during the runs: median {statistics.median(others):.2f} core, maximum {max(others):.2f}.")
    return count["**beyond**"] or not others


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--previous", required=True, help="directory of build_previous.sh")
    run.add_argument("--out", required=True)
    run.add_argument("--work", default="/tmp/solid-engine-qualification/performance", help="directory of the data, on the disk to measure")
    run.add_argument("--blocks", type=int, default=12)
    run.add_argument("--first", type=int, default=0, help="number of the first block, to add blocks to a campaign")
    run.add_argument("--only", default="", help="regular expression on the scenario")
    run.add_argument("--activated", action="store_true", help="the version under test runs on directories divided into partitions")
    run.add_argument("--seconds", type=int, help="length of a measure, instead of the one of the scenario")
    run.add_argument("--seed", type=int, default=1)
    commands.add_parser("report").add_argument("runs", nargs="+")
    a = parser.parse_args()
    return 1 if (measure(a) if a.command == "run" else report(a.runs)) else 0


if __name__ == "__main__":
    sys.exit(main())
