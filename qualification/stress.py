#!/usr/bin/env python3
"""Concurrent stress on a released server, with an exact account of every job: accepted once, never two valid reservations at the
same time, increasing fencing tokens, acknowledged once, nothing left, no descriptor or thread leaked. With many keys, the first
reservations of each key also follow the order of its pushes.

Topologies x durability modes x shards x seeds x ways to run the engine.

  stress.py --controls    the client plays one defect of an engine at a time: the checks must see each of them"""
import argparse
import itertools
import re
import sys

import common

TOPOLOGIES = {
    "saturated-mailbox": ("--mailbox 32 --producers 16 --window 64 --push-batch 1 --consumers 4", {}),
    "job-limit": ("--max-jobs 1500 --producers 8 --push-batch 16 --consumers 2 --pause-us 300", {}),
    "one-producer": ("--producers 1 --window 64 --push-batch 16 --consumers 16 --claim-batch 4", {}),
    "one-consumer": ("--producers 16 --consumers 1 --claim-batch 256", {}),
    "subscribers": ("--consumers 0 --subscribers 8", {}),
    "slow-readers": ("--consumers 4 --subscribers 4 --slow 8 --payload 4096", {}),
    "expirations": ("--hold 2 --nack 10 --lease 1000 --jobs 6000", {}),
    "snapshots-rotations": ("--snapshot-every 500 --payload 2048", {"SOLID_ENGINE_WAL_ROTATE_BYTES": "65536"}),
    "two-generations": ("--snapshot-every 700", {**common.TWO_GENERATIONS, "SOLID_ENGINE_WAL_ROTATE_BYTES": "131072"}),
    "many-keys": ("--keys 1024 --push-batch 64 --nack 5", {}),
    "heartbeats": ("--extend 10 --lease 400 --nack 5", {}),
}
FAULTS = {  # defect played by the client: what the checks must say
    "lost": "stopped at",
    "again": "delivered after its acknowledgement",
    "order": "pushed earlier with the same key",
    "owner": "before the end of a valid reservation",
    "token": "not greater than the previous one",
    "payload": "altered",
    "extend": "before the end of its reservation",
}
ENGINES = {"threads": {}}
if common.LINUX:
    ENGINES.update({
        "reactors": {"SOLID_ENGINE_REACTORS": "2"},
        "direct": {"SOLID_ENGINE_REACTORS": "{shards}", "SOLID_ENGINE_REACTOR_DIRECT": "1"},
        "spsc": {"SOLID_ENGINE_REACTORS": "2", "SOLID_ENGINE_SPSC": "1"},
    })


def controls(a):
    def one(fault):
        command = [common.tool("stress"), "stress", "--server", a.new, "--dir", f"{a.work}/control-{fault or 'none'}", "--mode", "strict",
                   "--keys", "64", "--jobs", "1280", "--rounds", "2", "--nack", "20", "--extend", "20", "--lease", "400"]
        command += ["--fault", fault] if fault else []
        command += ["--activated", "1"] if a.activated else []
        code, text, seconds = common.run(command, {}, timeout=300)
        seen = code == 1 and FAULTS[fault] in text if fault else code == 0
        return f"defect played: {fault or 'none'}", 0 if seen else 1, text, seconds

    return common.campaign("stress controls", ["", *FAULTS], one, a)


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__), previous=False)
    parser.add_argument("--seeds", default="1,2")
    parser.add_argument("--shards", default="1,4,16")
    parser.add_argument("--only", default="", help="regular expression on the topology or the way to run the engine")
    parser.add_argument("--controls", action="store_true", help="defects played by the client, to check the checks")
    a = parser.parse_args()
    if a.controls:
        return controls(a)

    if a.activated:
        for engine in [e for e, extra in ENGINES.items() if common.WITHOUT_PARTITIONS & extra.keys()]:
            del ENGINES[engine]
    modes = ("balanced", "strict") if a.activated else ("memory", "balanced", "strict")

    def possible(topology, engine):
        # Reactors without the direct mode refuse subscriptions (documented limit).
        subscribers = "--subscribers" in TOPOLOGIES[topology][0]
        return re.search(a.only, f"{topology} {engine}") and not (subscribers and engine in ("reactors", "spsc"))

    cases = [c for c in itertools.product(ENGINES, TOPOLOGIES, modes, a.shards.split(","), a.seeds.split(",")) if possible(c[1], c[0])]
    if a.activated:  # one shard cannot be divided
        cases = [c for c in cases if int(c[3]) > 1]

    def one(case):
        engine, topology, mode, shards, seed = case
        text, extra = TOPOLOGIES[topology]
        extra = {**extra, **{k: v.format(shards=shards) for k, v in ENGINES[engine].items()}}
        label = f"{engine} {topology} {mode} shards={shards} seed={seed}"
        command = [common.tool("stress"), "stress", "--server", a.new, "--dir", f"{a.work}/stress-{label.replace(' ', '-')}",
                   "--mode", mode, "--shards", shards, "--seed", seed, *text.split()]
        command += [] if "--jobs" in text else ["--jobs", "8000"]
        command += ["--activated", "1"] if a.activated else []
        return (label, *common.run(command, extra, timeout=300))

    return common.campaign("stress", cases, one, a)


if __name__ == "__main__":
    sys.exit(main())
