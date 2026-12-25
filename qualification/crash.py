#!/usr/bin/env python3
"""SIGKILL campaigns on released servers.

  crash.py load       kills the server under load, 12 times per run, and restarts it on the same directory
  crash.py recovery   kills the server during the recovery itself, many times in a row
  crash.py stop       ends the server with SIGTERM or SIGKILL under a heavy load of pushes, then looks for every acknowledged job

Every combination of version sequence, durability mode, number of shards and server options. With --previous, the directory
also passes from one release to the other (upgrade, rollback). The client judges every job against the answers received.

On Linux a signal can cut the record being written; the engine then refuses to start (decision Q-C10). The tools apply the procedure of
docs/DURABILITY.md, only in this exact case, and count it: `records_cut`.
"""
import argparse
import itertools
import re
import sys

import common


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter))
    parser.add_argument("when", choices=["load", "recovery", "stop"])
    parser.add_argument("--seed", type=int, default=1000)
    parser.add_argument("--phases", type=int, default=12, help="load: number of kills per run")
    parser.add_argument("--cycles", type=int, default=40, help="recovery: number of kills per run")
    parser.add_argument("--rounds", type=int, default=5, help="stop: number of runs per configuration")
    a = parser.parse_args()
    sequences = {"new": [a.new]}
    if a.previous:
        previous = f"{a.previous}/target/release/solid-engine-server"
        sequences.update(upgrade=[previous, a.new], rollback=[a.new, previous])
    modes, client, cut = ("strict", "balanced"), common.tool("e2e"), []

    if a.when == "load":
        cases = [(s, m, n, o) for s, m, n in itertools.product(sequences, modes, (1, 2, 4)) for o in common.server_options(n)]
    elif a.when == "recovery":
        cases = [(s, m, n, every) for s, m, (n, every) in itertools.product(sequences, modes, ((1, 0), (2, 20000), (4, 5000)))]
    else:
        client, sequences = common.tool("stress"), {"new": [a.new], **({"previous": [previous]} if a.previous else {})}
        cases = [(s, m, n, (signal, batch)) for s, m, n, signal, batch, _ in
                 itertools.product(sequences, modes, (1, 4), ("TERM", "KILL"), (1, 64), range(a.rounds))]

    def one(numbered):
        i, (sequence, mode, shards, choice) = numbered
        seed = a.seed + i
        command = ["--servers", ",".join(sequences[sequence]), "--dir", f"{a.work}/crash-{a.when}-{seed}", "--mode", mode,
                   "--shards", str(shards), "--seed", str(seed)]
        if a.when == "load":
            extra = common.server_options(shards)[choice]
            command = ["crash", *command, "--phases", str(a.phases), "--snapshot-every", "150" if i % 2 else "600"]
        elif a.when == "stop":
            extra, (signal, batch) = {}, choice
            command = ["stop", "--server", sequences[sequence][0], *command[2:], "--signal", signal, "--push-batch", str(batch),
                       "--ms", str(200 + seed * 37 % 300)]
        else:
            extra = {"SOLID_ENGINE_WAL_ROTATE_BYTES": "1048576", **common.TWO_GENERATIONS} if i % 2 else {}
            command = ["recover-kill", *command, "--jobs", "60000", "--cycles", str(a.cycles), "--snapshot-every", str(choice)]
        code, text, seconds = common.run([client, *command], extra)
        cut.extend(int(n) for n in re.findall(r"records_cut=(\d+)", text))
        return f"{sequence} {mode} shards={shards} {choice} seed={seed}", code, text, seconds

    verdict = common.campaign(f"crash {a.when}", list(enumerate(cases)), one, a)
    print(f"runs with a start refused then repaired: {sum(n > 0 for n in cut)}, records cut: {sum(cut)}")
    return verdict


if __name__ == "__main__":
    sys.exit(main())
