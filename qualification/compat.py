#!/usr/bin/env python3
"""Compatibility of the files and of the protocol with an earlier release, and behaviour on damaged files.

The harness (src/bin/compat.rs) is built twice: here against the current sources, and against the earlier release in the directory
given by --previous (see build_previous.sh). Virtual clock and seeded operations: a scenario is the same for both versions.

  bytes    the same operations write the same files, byte for byte, at every milestone; same protocol frames
  cross    each version recovers the directories written by the other; the state is compared with the live state of the writer
  chain    directories handed over between the versions four times give the same files as without any change of version
  damage   every truncation, flipped byte, forged checksum, lost, renamed or exchanged file: same verdict in both versions, no file
           changed by a refusal, and an accepted state is the complete history or a prefix that the format cannot tell apart.
           One difference is expected with 1.2.1: it refuses a last record cut between two pages. Since 1.3.0 the record is removed and
           its bytes are kept
  one-way  with the released servers: the previous release refuses a directory divided into partitions and changes nothing in it, now,
           after new jobs and once restored from a backup; it opens the copy made before, with every job; the new version can divide the
           copy again
"""
import argparse
import collections
import concurrent.futures as futures
import hashlib
import itertools
import os
import re
import shutil
import subprocess
import sys

import common

# name: (exact channels, snapshot generations kept, rotation threshold, hard limit of a segment)
SCENARIOS = {
    "legacy": (0, 1, 0, 0),
    "legacy-rotation": (0, 1, 4096, 8192),
    "legacy-rotation-two-generations": (0, 2, 4096, 8192),
    "exact-rotation": (1, 1, 4096, 8192),
    "exact-two-generations": (1, 2, 0, 0),
    "exact-rotation-two-generations": (1, 2, 2048, 2048),
}
CHAINS = {"upgrade": "ppnn", "rollback": "nnpp", "alternate": "pnpn", "alternate-from-new": "npnp"}
READY, CLAIMED, COMPLETED, SCHEDULED, DEAD, CANCELLED = range(6)
TERMINAL = (COMPLETED, DEAD, CANCELLED)
SLICE_MS = 128  # a purge is delayed by one slice of the retention index at most, never advanced


class Harness:
    def __init__(self, arguments):
        self.a = arguments
        self.work = f"{arguments.work}/compat"
        self.tools = {"p": f"{arguments.previous}/qualification/target/release/compat", "n": common.tool("compat")}
        self.seeds = [int(x) for x in arguments.seeds.split(",")]
        self.fixtures = [(s, seed) for s in SCENARIOS for seed in self.seeds]
        self.problems = []

    def call(self, version, scenario, *arguments, fixed_hash):
        exact, generations, rotation, hard = SCENARIOS[scenario]
        extra = {"TMPDIR": f"{self.work}/tmp"}
        if rotation:
            extra.update(SOLID_ENGINE_WAL_ROTATE_BYTES=str(rotation), SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES=str(hard))
        if generations == 2:
            extra.update(common.TWO_GENERATIONS)
        if fixed_hash:  # iteration order of the hash maps, hence of the jobs in a snapshot
            extra["COMPAT_FIXED_HASH"] = "1"
        command = [self.tools[version], *map(str, arguments), "--exact", str(exact)]
        p = subprocess.run(command, env=common.environment(extra), capture_output=True, text=True)
        if p.returncode:
            sys.exit(f"{' '.join(command)}: {p.returncode}\n{p.stderr[-2000:]}")
        return p.stdout

    def parallel(self, function, jobs):
        with futures.ThreadPoolExecutor(self.a.jobs) as pool:
            return dict(zip(jobs, pool.map(lambda j: function(*j), jobs)))

    def problem(self, text):
        self.problems.append(text)
        if len(self.problems) <= 12:
            print("  PROBLEM", text, flush=True)

    # -------------------------------------------------------------------------------------------- bytes

    def bytes(self):
        def write(version, scenario, seed):
            out = f"{self.work}/bytes/{version}/{scenario}-{seed}"
            self.call(version, scenario, "gen", out, "--seed", seed, "--steps", self.a.steps, fixed_hash=True)
            return tree(out)

        written = self.parallel(write, [(v, *f) for f in self.fixtures for v in "pn"])
        same = self.compare([(f, written[("p", *f)], written[("n", *f)]) for f in self.fixtures], "bytes")
        frames = [subprocess.run([self.tools[v], "frames"], capture_output=True, text=True, check=True).stdout for v in "pn"]
        if frames[0] != frames[1] or not frames[0]:
            self.problem("the protocol frames differ")
        print(f"bytes: {same}; {len(frames[0].splitlines())} protocol frames identical: {frames[0] == frames[1]}")

    def compare(self, pairs, step):
        kinds = collections.Counter()
        for label, before, after in pairs:
            for path in sorted(set(before) | set(after)):
                if before.get(path) == after.get(path):
                    kinds[kind(path)] += 1
                else:
                    kinds["different"] += 1
                    self.problem(f"{step} {label}: {path} differs")
        return ", ".join(f"{n} {k}" for k, n in sorted(kinds.items())) + " identical"

    # -------------------------------------------------------------------------------------------- cross

    def cross(self):
        def write(version, scenario, seed):
            out = f"{self.work}/cross/{version}/{scenario}-{seed}"  # random hash keys, as in production
            self.call(version, scenario, "gen", out, "--seed", seed, "--steps", self.a.steps, fixed_hash=False)
            return milestones(out)

        written = self.parallel(write, [(v, *f) for f in self.fixtures for v in "pn"])

        def read(writer, scenario, seed, milestone, reader):
            at = f"{self.work}/cross/{writer}/{scenario}-{seed}/{milestone}"
            return self.call(reader, scenario, "dump", at, "--now", now_of(at), "--held", f"{at}.held", fixed_hash=True)

        reads = self.parallel(read, [(*w, m, r) for w, marks in written.items() for m in marks for r in "pn"])
        count = collections.Counter()
        for (writer, scenario, seed, milestone, reader), out in reads.items():
            at = f"{self.work}/cross/{writer}/{scenario}-{seed}/{milestone}"
            label = f"cross {scenario}-{seed} {milestone}, written by {name(writer)}, read by {name(reader)}"
            self.judge(label, at, out, reader, count)
            if reader == "n":
                other = reads[(writer, scenario, seed, milestone, "p")]
                due = expired(out, now_of(at)) | expired(other, now_of(at))
                if comparable(out, due) != comparable(other, due):
                    self.problem(f"{label}: the two versions recover different states")
        print(f"cross: {len(reads)} recoveries, " + ", ".join(f"{n} {k}" for k, n in sorted(count.items())))

    def judge(self, label, at, out, reader, count):
        """Compares a recovered state with the live state of the writer. The rank in the ready queue (`seq`) is given again by the
        replay of a due retry, and the recovery releases the reservations of the previous life."""
        if out.startswith("refused"):
            return self.problem(f"{label}: {out.splitlines()[0]}")
        if "ACCEPTED" in out:
            self.problem(f"{label}: a reservation of the previous life is accepted")
        count["old reservations refused"] += len(re.findall(r"^old reservation .*: refused", out, re.M))
        now, live, recovered = now_of(at), rows(open(f"{at}.live").read()), rows(out)
        count["jobs compared"] += len(live)
        for job, was in live.items():
            is_now = recovered.get(job)
            if is_now is None:
                if was["st"] not in TERMINAL or was["purge"] > now:
                    self.problem(f"{label}: lost {was}")
            elif not consistent(was, is_now, now):
                self.problem(f"{label}: changed\n    live      {was}\n    recovered {is_now}")
        for job in recovered.keys() - live.keys():
            late = now - recovered[job]["purge"]
            if recovered[job]["st"] not in TERMINAL or late < 0:
                self.problem(f"{label}: unknown job {recovered[job]}")
            elif late > SLICE_MS:
                # SE-CORE-01, corrected in 1.3.0: the trace of a reused identifier delayed the purge of the following ones.
                count[f"late purges by {name(reader)}"] += 1
                if reader == "n":
                    self.problem(f"{label}: purge {late} ms late")

    # -------------------------------------------------------------------------------------------- chain

    def chain(self):
        def hand_over(sequence, scenario, seed):
            previous, now, trees = None, 1_760_000_000_000, []
            for i, version in enumerate(sequence):
                out = f"{self.work}/chain/{sequence}/{scenario}-{seed}/{i}"
                source = ["gen", out] if previous is None else ["cont", f"{previous}/live", out]
                self.call(version, scenario, *source, "--seed", seed * 100 + i, "--steps", 50, "--now", now, "--inc", 1 + 3 * i,
                          "--next-id", 100_000 * i, fixed_hash=True)
                now, previous = now_of(f"{out}/{milestones(out)[-1]}") + 1000, out
                trees.append(tree(out))
            return trees

        chains = self.parallel(hand_over, [(s, *f) for f in self.fixtures for s in ("pppp", *CHAINS.values())])
        for label, sequence in CHAINS.items():
            pairs = [((label, *f, i), chains[("pppp", *f)][i], chains[(sequence, *f)][i]) for f in self.fixtures for i in range(4)]
            print(f"chain {label}: {self.compare(pairs, 'chain')}")

    # -------------------------------------------------------------------------------------------- damage

    def damage(self):
        picks = {"legacy-rotation": "09", "legacy-rotation-two-generations": "07", "exact-rotation": "09",
                 "exact-rotation-two-generations": "07", "legacy": "04", "exact-two-generations": "09"}

        def fixture(scenario):
            out = f"{self.work}/damage/{scenario}"
            self.call("p", scenario, "gen", out, "--seed", 7, "--steps", 9, fixed_hash=True)
            return next(f"{out}/{m}" for m in milestones(out) if m.startswith(picks[scenario]))

        at = {s: path for (s,), path in self.parallel(fixture, [(s,) for s in picks]).items()}

        def damaged(scenario, version):
            if scenario == "crafted":
                return self.call(version, "legacy", "craft", fixed_hash=True)
            path = at[scenario]
            return self.call(version, scenario, "matrix", path, "--now", now_of(path), "--stride", self.a.stride, fixed_hash=True)

        results = self.parallel(damaged, [(s, v) for s in (*picks, "crafted") for v in "pn"])
        for scenario in (*picks, "crafted"):
            before, after = (results[(scenario, v)].splitlines() for v in "pn")
            pairs = list(itertools.zip_longest(before, after, fillvalue=""))
            removed = {y.split("\t")[0] for x, y in pairs if unfinished_record(x, y)}
            for x, y in [(x, y) for x, y in pairs if x != y and not unfinished_record(x, y)][:1]:
                self.problem(f"damage {scenario}: the versions differ\n    previous {x}\n    new      {y}")
            print(f"damage {scenario}: {self.verdicts(scenario, after, removed)}")

    # ------------------------------------------------------------------------------------------ one-way

    def one_way(self):
        servers = f"{self.a.previous}/target/release/solid-engine-server,{self.a.new}"

        def one(mode, shards, every, seed):
            at = f"{self.work}/one-way/{mode}-{shards}-{every}-{seed}"
            command = [common.tool("e2e"), "one-way", "--servers", servers, "--dir", at, "--mode", mode, "--shards", str(shards),
                       "--snapshot-every", str(every), "--seed", str(seed)]
            return common.run(command, {})

        jobs = list(itertools.product(("strict", "balanced"), (2, 4, 16), (150, 100_000), self.seeds))
        count = collections.Counter()
        for case, (code, text, _) in self.parallel(one, jobs).items():
            if code != 0:
                self.problem(f"one-way {case}: {text}")
            count.update({k: int(n) for k, n in re.findall(r"(refusals|job_checks)=(\d+)", text)})
        print(f"one-way: {len(jobs)} directories, " + ", ".join(f"{n} {k}" for k, n in sorted(count.items())))

    def verdicts(self, scenario, lines, removed):
        lines = [l.split("\t") for l in lines]
        prefixes = {l[4].removeprefix("sem="): int(l[2].removeprefix("upto=")) for l in lines if l[0] == "expected"}
        last, count = max(prefixes.values(), default=0), collections.Counter()
        for case, *result in (l for l in lines if l[0] not in ("expected", "cases")):
            verdict, detail, effect = result
            if verdict == "PANIC":
                self.problem(f"damage {scenario}: {case}: panic, {detail}")
            elif verdict == "refused":
                count["refused"] += 1
                if effect != "intact":
                    self.problem(f"damage {scenario}: {case}: refused, but {effect}")
            elif case in removed and re.search(r"sem=(\w+)", detail)[1] in prefixes:
                count["unfinished record removed, the history before it complete"] += 1
            elif "REWRITTEN" in effect:
                self.problem(f"damage {scenario}: {case}: accepted, {effect}")
            elif scenario == "crafted":
                count["accepted"] += 1
            else:
                state = re.search(r"sem=(\w+)", detail)[1]
                forged = "crc-fixed" in case
                if prefixes.get(state) == last:
                    count["complete"] += 1
                elif forged:
                    count["accepted with a forged checksum"] += 1
                elif state in prefixes and re.search(r"^wal-\S+ (trunc@\d+|removed|rec\d+ dropped)$", case):
                    count["prefix: end of the journal lost between two records"] += 1
                else:
                    self.problem(f"damage {scenario}: {case}: unexpected state {detail}")
        return ", ".join(f"{n} {k}" for k, n in sorted(count.items()))


def unfinished_record(before, after):
    """The last segment ends inside a record, on a page (docs/DURABILITY.md, "Torn or doubtful WAL tail"): the new version removes the
    record and keeps its bytes. The previous release does exactly the same (1.3.0), or refuses the record at the same offset (1.2.1)."""
    case, *new = after.split("\t")
    cut = re.fullmatch(r"(wal-\d+\.log) trunc@(\d+)", case)
    if not cut or int(cut[2]) % 4096 or new[0] != "accepted":
        return False
    kept = re.fullmatch(rf"REWRITTEN:{cut[1]}:{cut[2]}->\d+,created:cut-{cut[1]}-(\d+)", new[2])
    if not kept or before == after:
        return bool(kept)
    same, *old = before.split("\t")
    return [same, *old[:1], *old[2:]] == [case, "refused", "intact"] and bool(
        re.search(rf"{cut[1]}: incomplete record(?: header)? at offset {kept[1]} ", old[1]))


def name(version):
    return {"p": "the previous release", "n": "the new one"}[version]


def tree(root):
    return {os.path.relpath(os.path.join(d, f), root): hashlib.sha256(open(os.path.join(d, f), "rb").read()).digest()
            for d, _, files in os.walk(root) for f in files}


def kind(path):
    base = os.path.basename(path)
    kinds = {"wal-": "segments", "snap-": "snapshots", "journal": "logs of the answers"}
    return next((k for start, k in kinds.items() if base.startswith(start)),
                "live states" if base.endswith((".live", ".held")) else "other files")


def milestones(directory):
    return sorted(f.removesuffix(".live") for f in os.listdir(directory) if f.endswith(".live"))


def now_of(milestone):
    return int(re.match(r"now=(\d+)", open(f"{milestone}.live").read())[1])


def rows(text):
    """{job: fields} of a printed state."""
    jobs = {}
    for line in text.splitlines():
        if line.startswith("id="):
            fields = dict(f.split("=") for f in line.split(" "))
            jobs[fields["id"]] = {k: int(v) if k not in ("id", "ch", "fence", "payload") else v for k, v in fields.items()}
    return jobs


def consistent(was, is_now, now):
    same = lambda *ignored: all(was[k] == is_now[k] for k in was if k not in ignored)
    if was["st"] in TERMINAL:
        return same()
    if was["st"] == CLAIMED:  # released by the recovery: due again, or dead after its last attempt
        dead = is_now["st"] == DEAD and was["att"] >= was["max"]
        due = is_now["st"] in (READY, SCHEDULED) and was["payload"] == is_now["payload"]
        return (dead or due) and same("st", "res", "lease", "sched", "seq", "purge", "payload", "len")
    due = was["st"] == SCHEDULED and is_now["st"] == READY and was["sched"] <= now
    return (was["st"] == is_now["st"] or due) and same("st", "seq")


def expired(output, now):
    """Traces of finished jobs whose purge is due: a recovered shard may hold them or not."""
    return {job for job, x in rows(output).items() if x["st"] in TERMINAL and x["purge"] <= now}


def comparable(output, due):
    """Output of a recovery without these traces, their number, and the answers about them (`NotFound` once they are purged)."""
    about = lambda l: re.match(r"(?:id=|old reservation )(\w+)", l)
    lines = [l for l in output.splitlines() if not (about(l) and about(l)[1].zfill(32) in due)]
    return [re.sub(r"\b(jobs=|completed: |dead: |cancelled: )\d+", r"\1", l) for l in lines] if due else lines


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter))
    parser.add_argument("what", nargs="*", help="bytes, cross, chain, damage, one-way; everything by default")
    parser.add_argument("--seeds", default="1,2,3,4")
    parser.add_argument("--steps", type=int, default=120, help="operations between two milestones")
    parser.add_argument("--stride", type=int, default=1, help="damage: one byte out of N")
    a = parser.parse_args()
    if not a.previous:
        parser.error("--previous is required")
    h = Harness(a)
    shutil.rmtree(h.work, ignore_errors=True)
    os.makedirs(f"{h.work}/tmp")
    for step in a.what or ("bytes", "cross", "chain", "damage", "one-way"):
        getattr(h, step.replace("-", "_"))()
        shutil.rmtree(f"{h.work}/{step}", ignore_errors=True)
    print(f"compat: {len(h.problems)} problems")
    return 1 if h.problems else 0


if __name__ == "__main__":
    sys.exit(main())
