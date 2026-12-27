#!/usr/bin/env python3
"""SIGKILL campaigns on released servers.

  crash.py load        kills the server under load, 12 times per run, and restarts it on the same directory
  crash.py recovery    kills the server during the recovery itself, many times in a row
  crash.py stop        ends the server with SIGTERM or SIGKILL under a heavy load of pushes, then looks for every acknowledged job
  crash.py activation  kills the command that divides a directory into partitions, many times from the same directory

Every combination of version sequence, durability mode, number of shards and server options. With --previous, the directory
also passes from one release to the other (upgrade, rollback). The client judges every job against the answers received.

With --activated, the directory is divided into partitions during the run: under the previous load or after half of the jobs. The
earlier release can only come before. Every later start must give the same incarnation to all the shards, and the jobs without a
partition must be exactly those that existed before the division.

With --moves, the directory is divided before its first job. `load`: between two lives of the server, a program moves partitions from shard to
shard; it is killed at any moment, two times out of three, and so are some of the starts that follow it. `recovery`: this program is killed again
and again while it moves up to all the jobs of a shard; each of them first ends what the previous one has left.

A signal can cut the record being written; the engine then refuses to start (decision Q-C10). The tools apply the procedure of
docs/DURABILITY.md, only in this exact case, and count it: `records_cut`.
"""
import argparse
import collections
import itertools
import re
import sys

import common


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter))
    parser.add_argument("when", choices=["load", "recovery", "stop", "activation"])
    parser.add_argument("--seed", type=int, default=1000)
    parser.add_argument("--phases", type=int, default=12, help="load: number of kills per run")
    parser.add_argument("--cycles", type=int, default=40, help="recovery, activation: number of kills per run")
    parser.add_argument("--rounds", type=int, default=5, help="stop: number of runs per configuration")
    parser.add_argument("--moves", action="store_true", help="load, recovery: partitions change shards between two lives")
    a = parser.parse_args()
    sequences = {"new": [a.new]}
    if a.previous:
        previous = f"{a.previous}/target/release/solid-engine-server"
        sequences.update(upgrade=[previous, a.new], rollback=[a.new, previous])
    modes, client, cut, moves = ("strict", "balanced"), common.tool("e2e"), [], collections.Counter()
    if a.moves and (a.when not in ("load", "recovery") or a.previous):
        parser.error("--moves is only for `load` and `recovery`, with the server under test alone")
    division = a.activated or a.moves or a.when == "activation"
    if division:
        sequences.pop("rollback", None)
    activated = ["--moves", "1"] if a.moves else ["--activated", "1"] if division else []

    if a.when == "load":
        shards = (2, 4, 7) if division else (1, 2, 4)
        cases = [(s, m, n, o) for s, m, n in itertools.product(sequences, modes, shards) for o in common.server_options(n, division)]
    elif a.when == "recovery":
        shards = ((2, 0), (2, 20000), (4, 5000)) if division else ((1, 0), (2, 20000), (4, 5000))
        cases = [(s, m, n, every) for s, m, (n, every) in itertools.product(sequences, modes, shards)]
    elif a.when == "activation":
        cases = [(s, m, n, o) for s, m, n, o in itertools.product(sequences, modes, (2, 4, 16), ("default", "two-generations"))]
    else:
        client, sequences = common.tool("stress"), {"new": [a.new], **({"previous": [previous]} if a.previous and not division else {})}
        cases = [(s, m, n, (signal, batch)) for s, m, n, signal, batch, _ in
                 itertools.product(sequences, modes, (2, 4) if division else (1, 4), ("TERM", "KILL"), (1, 64), range(a.rounds))]

    def one(numbered):
        i, (sequence, mode, shards, choice) = numbered
        seed = a.seed + i
        command = ["--servers", ",".join(sequences[sequence]), "--dir", f"{a.work}/crash-{a.when}-{seed}", "--mode", mode,
                   "--shards", str(shards), "--seed", str(seed)]
        if a.when == "load":
            extra = common.server_options(shards)[choice]
            command = ["crash", *command, "--phases", str(a.phases), "--snapshot-every", "150" if i % 2 else "600"]
            command += activated if a.moves else ["--activate-at", str(1 + seed % (a.phases - 1))] if division else []
        elif a.when == "stop":
            extra, (signal, batch) = {}, choice
            command = ["stop", "--server", sequences[sequence][0], *command[2:], "--signal", signal, "--push-batch", str(batch),
                       "--ms", str(200 + seed * 37 % 300), *activated]
        elif a.when == "activation":
            extra = common.server_options(shards)[choice]
            command = ["activate-kill", *command, "--cycles", str(a.cycles), "--snapshot-every", "150" if i % 2 else "600"]
        else:
            extra = {"SOLID_ENGINE_WAL_ROTATE_BYTES": "1048576", **common.TWO_GENERATIONS} if i % 2 else {}
            command = ["recover-kill", *command, "--jobs", "60000", "--cycles", str(a.cycles), "--snapshot-every", str(choice), *activated]
        code, text, seconds = common.run([client, *command], extra)
        cut.extend(int(n) for n in re.findall(r"records_cut=(\d+)", text))
        moves.update({name: int(n) for name, n in re.findall(r"\b(moves|forgotten|starts_that_end_a_move)=(\d+)", text)})
        return f"{sequence} {mode} shards={shards} {choice} seed={seed}", code, text, seconds

    verdict = common.campaign(f"crash {a.when}", list(enumerate(cases)), one, a)
    print(f"runs with a start refused then repaired: {sum(n > 0 for n in cut)}, records cut: {sum(cut)}")
    if a.moves:
        print(f"migrations: {moves['moves']}, interrupted before their COMMIT: {moves['forgotten']}, "
              f"starts with a migration to end: {moves['starts_that_end_a_move']}")
    return verdict


if __name__ == "__main__":
    sys.exit(main())
