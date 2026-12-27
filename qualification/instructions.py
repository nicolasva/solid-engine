#!/usr/bin/env python3
"""Instructions of each operation of an ordinary directory (Linux, valgrind), for the previous release and for the version under test.

  instructions.py --previous DIR

A number of instructions does not depend on what else the machine does: one percent shows in two minutes, where a measure of time needs a quiet
machine and hours. It is only the work of the program itself: neither the kernel, nor the disk, nor the caches of the processor. It completes
perf.py and does not replace it.

On x86_64 the C library copies a large block with one repeated instruction, which valgrind counts once for each byte: whether a buffer moves when it
grows would then weigh as much as the operation. This instruction is not used here.

Fails when an operation needs more than 10 % more instructions than with the previous release."""
import argparse
import concurrent.futures as futures
import re
import shutil
import statistics
import subprocess
import sys

import common

LIMIT = 10  # %
REPEAT = 3  # the keys of the hash tables are random
NOT_OPERATIONS = {"start", "stop"}
NO_REPEATED_INSTRUCTION = {"GLIBC_TUNABLES": f"glibc.cpu.x86_rep_movsb_threshold={1 << 30}:glibc.cpu.x86_rep_stosb_threshold={1 << 30}"}


def measure(program, directory, stage):
    """(name of the stage, jobs, instructions since the start of the program), or None after the last stage."""
    counted = []
    for _ in range(REPEAT):
        p = subprocess.run(["valgrind", "--tool=cachegrind", "--cache-sim=no", "--cachegrind-out-file=/dev/null", program, directory, str(stage)],
                           env=common.environment(NO_REPEATED_INSTRUCTION), capture_output=True, text=True)
        shutil.rmtree(directory, ignore_errors=True)
        if p.returncode:
            sys.exit(f"{program}: {p.stderr[-2000:]}")
        end = re.search(r"jobs=(\d+) stage=(.+)", p.stdout)
        if not end:
            return None
        counted.append(int(re.search(r"I\s+refs:\s+([\d,]+)", p.stderr)[1].replace(",", "")))
    return end[2], int(end[1]), statistics.median(counted)


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter))
    a = parser.parse_args()
    programs = {"previous": f"{a.previous}/qualification/target/release/cost", "new": common.tool("cost")}
    with futures.ThreadPoolExecutor(a.jobs) as pool:
        stages = {v: pool.map(lambda n, v=v: measure(programs[v], f"{a.work}/cost-{v}-{n}", n), range(20)) for v in programs}
        stages = {v: [s for s in found if s] for v, found in stages.items()}
    beyond = operations = 0
    print(f"{'instructions per job':42}{'previous':>10}{'new':>10}")
    for n, (name, jobs, _) in enumerate(stages["new"]):
        if name in NOT_OPERATIONS:
            continue
        old, new = ((stages[v][n][2] - stages[v][n - 1][2]) / jobs for v in programs)
        change = 100 * (new / old - 1)
        operations += 1
        beyond += change > LIMIT
        print(f"{name:42}{old:10.1f}{new:10.1f}{change:+8.1f} %{'  BEYOND' if change > LIMIT else ''}")
    print(f"instructions: {operations} operations, {beyond} beyond +{LIMIT} %")
    return 1 if beyond or not operations else 0


if __name__ == "__main__":
    sys.exit(main())
