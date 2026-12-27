#!/usr/bin/env python3
"""Power cut model (Linux, strace): what survives if only synchronized data is on the disk.

A SIGKILL leaves the written pages to the kernel: a server that answers before its fsync passes every crash test. Here one
sequential client runs against the released server under strace, over several lives ended by SIGKILL. The trace is replayed on a
model of the file system which keeps, for each file, the content covered by its last successful fsync and, for each directory, the
names covered by its last fsync. At every instant (each effect on the disk, the start of each answer) four survivors are built:

  A  only synchronized content under synchronized names (the strictest reading of POSIX)
  B  every name change survives at once, but only synchronized content (a rename ahead of the data)
  U  like A, but removals survive at once (a segment removed before the snapshot that replaces it is durable)
  L  like A, with the last name change of each directory (two changes of one directory reach the disk in any order)

The engine is started on each distinct survivor and every job is compared with the history of the answers. A completed fsync is
assumed to be honoured by the disk.

  powercut.py               every configuration of the engine, strict and balanced
  powercut.py --activated   the directory is divided into partitions between the first two lives: the command is one more life. The copy, the
                            only way back, must be on the disk before the division. The command is also killed at each synchronization of the
                            directory, and the next life goes on with what it left
  powercut.py --moves       the directory is divided before its first job. Then two migrations come before each life of the server: the program
                            that moves the partitions is one more life. It is also killed at each synchronization of a migration
  powercut.py --controls    removes one barrier at a time from a copy of the sources: each removal must be detected
"""
import argparse
import collections
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile

import common

SMALL_SEGMENTS = {"SOLID_ENGINE_WAL_ROTATE_BYTES": "16384", "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES": "32768"}
TINY_SEGMENTS = {"SOLID_ENGINE_WAL_ROTATE_BYTES": "4096", "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES": "4096"}
CONFIGURATIONS = {  # name: (shards, server options)
    "default": (1, {}),
    "generations+segments": (2, {**common.TWO_GENERATIONS, **SMALL_SEGMENTS}),
    "tiny-segments": (1, TINY_SEGMENTS),
    "direct+worker": (2, {"SOLID_ENGINE_REACTORS": "2", "SOLID_ENGINE_REACTOR_DIRECT": "1", "SOLID_ENGINE_SNAPSHOT_WORKER": "1"}),
    "spsc+segments": (2, {"SOLID_ENGINE_REACTORS": "2", "SOLID_ENGINE_SPSC": "1", **SMALL_SEGMENTS}),
}
DIVIDED = {  # one shard cannot be divided; the direct reactors and SPSC refuse a divided directory
    "default": (2, {}),
    "generations+segments": (3, {**common.TWO_GENERATIONS, **SMALL_SEGMENTS}),
    "tiny-segments": (2, TINY_SEGMENTS),
    "reactors+worker": (4, {"SOLID_ENGINE_REACTORS": "2", "SOLID_ENGINE_SNAPSHOT_WORKER": "1"}),
}
# One durability barrier removed from the sources: file, line, replacement, configuration that shows it.
BARRIERS = {
    "sync of the WAL": ("crates/solid-wal/src/sync.rs", "self.file.sync_data()?;", "", "default"),
    "directory sync of a new segment": (
        "crates/solid-wal/src/segment.rs", "Some(c) => sync_dir_stamped(dir, c)?,", "Some(_) => {}", "default"),
    "sync of the snapshot file": ("crates/solid-engine-storage/src/coordinator.rs", "tmp.sync()?;", "", "default"),
    "directory sync of a snapshot": (
        "crates/solid-engine-storage/src/coordinator.rs", "sync_dir_stamped(self.writer.dir(), self.writer.clock())?;", "",
        "tiny-segments"),
}
# `fsync` of the command in the `default` configuration of DIVIDED. The files of the copy use `fdatasync`.
SYNCS_OF_THE_COPY = 4  # its directory, two shards, its name
SYNCS_OF_THE_DIVISION = 4  # ROUTES, its name, META, its name
# Synchronizations of a migration: INTENT, image, COMMIT, ACTIVATE, RELEASE, DONE. ROUTES uses `fsync`, the journals of the shards `fdatasync`.
SYNCS_OF_A_MOVE = ["fsync", "fdatasync", "fsync", "fdatasync", "fdatasync", "fsync"]
# Those of the start of the first program that moves partitions, in the `default` configuration of DIVIDED.
SYNCS_BEFORE_THE_MOVES = {"fsync": 7, "fdatasync": 2}
# The same calls as strace counts them: the call number N of its kind, for each synchronization of the first migration.
KILLS_OF_A_MOVE = [f"{call}:{SYNCS_BEFORE_THE_MOVES[call] + SYNCS_OF_A_MOVE[:i + 1].count(call)}" for i, call in enumerate(SYNCS_OF_A_MOVE)]
_, _, COMMIT, ACTIVATE, _, _ = KILLS_OF_A_MOVE
ROUTES = "crates/solid-engine-storage/src/routes.rs"
ACTIVATION = "crates/solid-engine-storage/src/activation.rs"
# The same for the division into partitions, in the `default` configuration of DIVIDED.
BARRIERS_OF_THE_DIVISION = {
    "sync of the files of the copy": (ACTIVATION, "File::open(copy.join(file))?.sync_data()?;", ""),
    "directory sync of the copy": (ACTIVATION, "sync_dir(&copy.join(directory))?;", ""),
    "directory sync of the name of the copy": (ACTIVATION, "fs::canonicalize(copy)?.parent().map_or(Ok(()), sync_dir)", "Ok(())"),
    "sync of ROUTES": (ROUTES, """        fault("routes_sync")?;
        f.sync_all()?;
""", ""),
    "directory sync of ROUTES": (ROUTES, "    sync_dir(dir)?;\n", ""),
    "ROUTES before META": (
        ACTIVATION,
        """        routes::publish(dir, report.partitions).map_err(|e| e.to_string())?;
        meta::install_routes_marker(dir, shards).map_err(|e| e.to_string())?;
""", """        meta::install_routes_marker(dir, shards).map_err(|e| e.to_string())?;
        routes::publish(dir, report.partitions).map_err(|e| e.to_string())?;
"""),
}
MIGRATION = "crates/solid-engine-storage/src/migration.rs"
NEW_FILE = "            replace(self.auth.root(), &encode(&self.table))?;\n"  # of ROUTES, when a start finds migrations in it
# The same for a migration, with the synchronization at which its program is killed, if the barrier only serves after that.
BARRIERS_OF_A_MOVE = {
    "sync of a record of ROUTES": (ROUTES, """        fault(points[1])?;
        f.sync_all()?;
""", "", None),
    "sync of a step in a journal": (MIGRATION, """    fault(points[1])?;
    wal.sync()
""", """    let _ = points;
    Ok(())
""", None),
    "image before COMMIT": (MIGRATION, """    record(target_wal, steps, ["image_write", "image_sync"])?;
    routes.commit()?;
""", """    routes.commit()?;
    record(target_wal, steps, ["image_write", "image_sync"])?;
""", None),
    "RELEASE before DONE": (MIGRATION, """    record(source_wal, [step], RELEASE_POINTS)?;
    source
        .release(migration, partitions)
        .map_err(StorageError::Corrupt)?;
    routes.done()?;
""", """    routes.done()?;
    record(source_wal, [step], RELEASE_POINTS)?;
    source
        .release(migration, partitions)
        .map_err(StorageError::Corrupt)?;
""", None),
    "new file for the records that a start finds in ROUTES": (ROUTES, NEW_FILE, "", COMMIT),
    "sync of this new file": (ROUTES, NEW_FILE, """            let tmp = self.auth.root().join(TMP);
            fs::write(&tmp, encode(&self.table))?;
            fs::rename(&tmp, self.auth.root().join(FILE))?;
            sync_dir(self.auth.root())?;
""", None),
    "directory sync of this new file": (ROUTES, NEW_FILE, """            let tmp = self.auth.root().join(TMP);
            let mut f = File::create(&tmp)?;
            f.write_all(&encode(&self.table))?;
            f.sync_all()?;
            fs::rename(&tmp, self.auth.root().join(FILE))?;
""", COMMIT),  # otherwise, the start of each shard synchronizes this directory again before the next record
    "sync of a step that a start finds in a journal": (
        "crates/solid-engine-storage/src/recovery.rs", "    record(&mut wal, step, points)?;\n",
        "    if step.is_some() {\n        record(&mut wal, step, points)?;\n    }\n", ACTIVATE),
}


# x86_64 has both families of calls, aarch64 only the calls in "at".
SAME_AS = {"open": "openat", "mkdir": "mkdirat", "rename": "renameat", "renameat2": "renameat", "link": "linkat", "unlink": "unlinkat"}
NOT_MODELLED = {"creat", "openat2", "rmdir", "symlink", "symlinkat", "truncate", "ftruncate", "fallocate", "sync_file_range", "writev",
                "pwritev", "pwritev2", "copy_file_range", "sendfile", "splice", "dup2", "dup3", "sync", "syncfs", "io_uring_setup"}


class File:
    def __init__(self):
        self.content, self.durable, self.digest = b"", None, None

    def sync(self, content):
        self.durable, self.digest = content, hashlib.sha1(content).hexdigest()


class Directory:
    def __init__(self):
        self.entries, self.durable, self.last = {}, {}, {}

    def change(self, names):
        """One atomic change of names: {name: its file or directory, or None if it is removed}."""
        self.last = names
        self.entries.update(names)
        self.entries = {name: x for name, x in self.entries.items() if x}

    def sync(self, covered):
        self.durable = covered
        if covered == self.entries:
            self.last = {}


class Disk:
    """Replays the traces of the successive lives and collects every distinct survivor."""

    def __init__(self, work):
        self.work, self.path = work, work + "/data"
        self.parent, self.root = Directory(), Directory()  # `parent` holds the name of the data directory itself
        self.parent.entries["data"] = self.root
        self.removed, self.survivors, self.count = set(), {}, collections.Counter()
        self.copy, self.copied, self.unprotected = work + "/copy", set(), None

    def locate(self, path):
        """(directory, name) of a path of the data directory, else (None, None)."""
        if not path.startswith("/"):
            sys.exit(f"relative path {path}: not modelled")
        path = path.rstrip("/")
        if path == self.path:
            return self.parent, "data"
        if not path.startswith(self.path + "/"):
            return None, None
        d, parts = self.root, path[len(self.path) + 1:].split("/")
        for p in parts[:-1]:
            d = d.entries[p]
        return d, parts[-1]

    def walk(self, d, variant, prefix=""):
        names = d.entries if variant == "B" else d.durable | d.last if variant == "L" else d.durable
        for name, x in sorted(names.items()):
            if x is None or variant == "U" and name not in d.entries and (d, name) in self.removed:
                continue
            if isinstance(x, Directory):
                yield prefix + name + "/", None, None
                yield from self.walk(x, variant, prefix + name + "/")
            else:
                yield prefix + name, x.digest, x.durable

    def instant(self, life, answers):
        for variant in "ABUL":
            files = list(self.walk(self.root, variant))
            key = tuple((path, digest) for path, digest, _ in files)
            state = self.survivors.setdefault(key, [life, answers, set(), files])
            state[2].add(variant)
            state[0], state[1] = max((state[0], state[1]), (life, answers))

    def divided(self):
        """META has just received the line that divides the directory: from now on, the only way back is the copy, which was complete when the
        command started. Finds what the command has not synchronized in it."""
        names = {"", "copy"} | {f"copy/{path.rstrip('/')}" for path, _, _ in self.walk(self.root, "B")}
        names -= {"copy/LOCK", "copy/ROUTES"}
        self.unprotected = sorted(names - self.copied)
        self.count["names in the copy"] = len(names)

    def replay(self, life, trace):
        self.copied = set()
        descriptors, answers = {}, 0  # number -> [kind, object, position, append]
        begun = {}  # thread -> (arguments, content covered by the synchronization under way)
        for line in open(trace):
            m = re.match(r"(\d+)\s+(\d+\.\d+) (.*)", line)
            if not m:
                continue
            thread, rest = m[1], m[3]
            if rest.startswith("<... "):
                if thread not in begun:
                    continue
                name = rest.split()[1]
                arguments, covered = begun.pop(thread)
                text, resumed = arguments + rest.split("resumed>", 1)[1], True
            elif "(" in rest and not rest.startswith(("+++", "---")):
                name, arguments = rest.split("(", 1)
                text, resumed, covered = arguments, False, None
            else:
                continue
            number = re.match(r"\d+", text)
            entry = descriptors.get(int(number[0])) if number else None
            kind = entry[0] if entry else None
            if not resumed:
                # An answer counts as sent as soon as its write begins; a sync covers what was written before it began.
                if kind == "socket" and name in ("write", "writev", "sendto", "sendmsg"):
                    answers += 1
                    self.instant(life, answers)
                if name in ("fsync", "fdatasync"):
                    covered = entry[1].content if kind == "file" else dict(entry[1].entries) if kind == "directory" else None
                if name == "close" and number:
                    # The number is free as soon as the call begins: another thread can receive it before the call ends.
                    descriptors.pop(int(number[0]), None)
                if rest.endswith("<unfinished ...>"):
                    begun[thread] = (arguments.replace(" <unfinished ...>", ""), covered)
                    continue
            result = re.search(r"\)\s+= (-?\d+)", text)
            if result and int(result[1]) >= 0:
                self.effect(name, text, int(result[1]), number and int(number[0]), entry, covered, descriptors, (life, answers))
        self.count["answers"] += answers

    def effect(self, name, text, result, number, entry, covered, descriptors, now):
        kind, name = entry[0] if entry else None, SAME_AS.get(name, name)
        paths = [p.decode() for p in strings(text)[:2]] if name.endswith("at") else []
        if name in NOT_MODELLED and (name != "writev" or kind == "file"):
            sys.exit(f"{name}({text[:200]}: not modelled")
        if name in ("accept4", "accept"):
            descriptors[result] = ["socket"]
        elif name == "dup" or name == "fcntl" and "F_DUPFD" in text:
            descriptors[result] = entry
        elif name == "mkdirat":
            d, new = self.locate(paths[0])
            if d is not None:
                d.change({new: self.root if d is self.parent else Directory()})
                self.instant(*now)
        elif name == "openat":
            descriptors[result] = self.opened(paths[0], text, now)
        elif name in ("write", "pwrite64") and kind == "file":
            data, f = strings(text)[0][:result], entry[1]
            if name == "pwrite64":
                at = int(re.search(r", (\d+)\)\s+= ", text)[1])
            else:
                at = len(f.content) if entry[3] else entry[2]
                entry[2] = at + len(data)
            f.content = f.content[:at].ljust(at, b"\0") + data + f.content[at + len(data):]
            self.count["file writes"] += 1
        elif name == "lseek" and kind == "file":
            entry[2] = result
        elif name in ("fsync", "fdatasync") and kind == "file":
            entry[1].sync(covered)
            self.count["file syncs"] += 1
            self.instant(*now)
        elif name in ("fsync", "fdatasync") and kind == "directory":
            entry[1].sync(covered)
            self.count["directory syncs"] += 1
            self.instant(*now)
            if entry[1] is self.parent:
                self.copied.add("")
        elif name in ("fsync", "fdatasync") and kind == "copy":
            self.copied.add(entry[1])
        elif name in ("renameat", "linkat"):
            (d1, old), (d2, new) = map(self.locate, paths)
            if d1 is not None:
                if d1 is not d2:
                    sys.exit(f"{paths}: a change of directory is not modelled")
                d1.change({new: d1.entries[old], **({} if name == "linkat" else {old: None})})
                self.removed.discard((d1, new))
                self.count["names published"] += 1
                self.instant(*now)
                if d2 is self.root and new == "META" and self.unprotected is None and b"requires=routes-1" in d2.entries[new].content:
                    self.divided()
        elif name == "unlinkat":
            d, old = self.locate(paths[0])
            if d is not None:
                d.change({old: None})
                self.removed.add((d, old))
                self.count["removals"] += 1
                self.instant(*now)

    def opened(self, path, text, now):
        if path == self.work:
            return ["directory", self.parent]
        if (path + "/").startswith(self.copy + "/"):
            return ["copy", path[len(self.work) + 1:].rstrip("/")]
        d, name = self.locate(path)
        if d is None:
            return ["other"]
        x = d.entries.get(name)
        if x is None:
            x = File()
            d.change({name: x})
            self.removed.discard((d, name))
            self.instant(*now)
        if isinstance(x, Directory):
            return ["directory", x]
        if "O_TRUNC" in text:
            x.content = b""
        return ["file", x, 0, "O_APPEND" in text]

    def differences(self):
        """Files of the model that are not the files of the disk after the last life. The model is then wrong: nothing is concluded."""
        def compare(d, path):
            for name in sorted(d.entries.keys() | set(os.listdir(path))):
                x, real = d.entries.get(name), f"{path}/{name}"
                if isinstance(x, Directory) and os.path.isdir(real):
                    yield from compare(x, real)
                elif not isinstance(x, File) or not os.path.isfile(real):
                    yield f"{real}: {'only on the disk' if x is None else 'only in the model'}"
                elif x.content != open(real, "rb").read():
                    yield f"{real}: {len(x.content)} bytes in the model, {os.path.getsize(real)} on the disk"
        return list(compare(self.root, self.path))

    def write(self, directory):
        """Creates every survivor; returns the list read by `e2e check-states`."""
        listing = []
        for i, (life, answers, variants, files) in enumerate(self.survivors.values()):
            data = f"{directory}/{i}/data"
            os.makedirs(data)
            for path, _, content in files:
                if path.endswith("/"):
                    os.makedirs(f"{data}/{path}", exist_ok=True)
                else:
                    with open(f"{data}/{path}", "wb") as f:
                        f.write(content or b"")
            listing.append(f"{directory}/{i}\t{life}\t{answers}\t{''.join(sorted(variants))}\n")
        return listing


def strings(text):
    return [bytes.fromhex(m.replace("\\x", "")) for m in re.findall(r'"((?:\\x[0-9a-f]{2})*)"', text)]


def simulate(server, checker, work, mode, configuration, seed, operations, lives, parallel, divided=False, migrate=None, kill=None):
    """One run: (exit code, report). The survivors are judged with `checker`, a sound server. `migrate`: the program that moves partitions between
    two lives of the server. `kill`: the synchronization that ends the first of these programs or, without them, the command that divides."""
    shards, extra = (DIVIDED if divided else CONFIGURATIONS)[configuration]
    interruption = {"KILLED": "--moves" if migrate else "--activate-partitions", "KILL_AT": kill} if kill else {}
    client, environment = common.tool("e2e"), common.environment({**extra, **interruption, "SERVER": server})
    shared = ["--mode", mode, "--shards", str(shards), "--snapshot-every", "60"]
    options = (["--moves", migrate] if migrate else ["--activated", "1"] if divided else []) + (["--interrupted", "1"] if kill else [])
    p = subprocess.run([client, "trace-run", "--servers", f"{common.HERE}/straced.sh", "--dir", work, *shared, "--seed", str(seed),
                        "--ops", str(operations), "--lives", str(lives), *options],
                       env=environment, capture_output=True, text=True)
    if p.returncode:
        return 2, f"trace-run failed: {p.stdout} {p.stderr[-1500:]}"
    disk = Disk(work)
    for life in range(sum(name.startswith("trace.") for name in os.listdir(work))):
        disk.replay(life, f"{work}/trace.{life}")
    wrong = disk.differences()
    if wrong:
        return 2, f"the model is not the disk: {'; '.join(wrong)}"
    if disk.unprotected:
        return 1, f"divided before its copy was on the disk: {disk.unprotected}"
    if divided and not kill:
        if disk.unprotected is None:
            return 2, "no division in the traces"
        if server == checker and configuration == "default":
            wrong = wrong_syncs(work, migrate)
            if wrong:
                return 2, wrong
    with open(f"{work}/list.txt", "w") as f:
        f.writelines(disk.write(f"{work}/states"))
    report = p.stdout.strip()
    p = subprocess.run([client, "check-states", "--servers", checker, "--list", f"{work}/list.txt", "--history",
                        f"{work}/history.txt", *shared, "--jobs", str(parallel)], env=environment, capture_output=True, text=True)
    if p.returncode == 0:
        shutil.rmtree(work)
    return p.returncode, f"{report}; {dict(disk.count)} | {p.stdout.strip()} {p.stderr[-800:]}".replace("\n", " | ")


def wrong_syncs(work, migrate):
    """Where the commands would be killed, if they no longer have the synchronizations that this file counts."""
    def syncs(life):
        return re.findall(r" (fsync|fdatasync)\(", open(f"{work}/trace.{life}").read())

    division = syncs(1).count("fsync")
    if division != SYNCS_OF_THE_COPY + SYNCS_OF_THE_DIVISION:
        return f"{division} fsync in the command: SYNCS_OF_THE_COPY and SYNCS_OF_THE_DIVISION are wrong"
    if migrate:
        both = 2 * len(SYNCS_OF_A_MOVE)
        before, moves = collections.Counter(syncs(3)[:-both]), syncs(3)[-both:]
        if before != SYNCS_BEFORE_THE_MOVES or moves != 2 * SYNCS_OF_A_MOVE:
            return f"{dict(before)}, then {moves}: SYNCS_BEFORE_THE_MOVES and SYNCS_OF_A_MOVE are wrong"


def refused_after_an_answer(report):
    refused = re.search(r"REFUSED x\d+: life (?:\d+, one answer|[1-9])[^|]*", report)
    return refused and refused[0]


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter), previous=False)
    parser.add_argument("--moves", action="store_true", help="partitions change shards between two lives")
    parser.add_argument("--controls", action="store_true")
    parser.add_argument("--seed", type=int, default=100)
    parser.add_argument("--operations", type=int, default=160)
    parser.add_argument("--lives", type=int, default=3)
    a = parser.parse_args()
    divided = a.activated or a.moves
    parallel = max(1, (os.cpu_count() or 4) // a.jobs) + 1

    if not a.controls:
        migrate = common.tool("migrate") if a.moves else None

        def one(numbered):
            i, (mode, configuration, kill) = numbered
            label = f"{mode} {configuration}{f' killed at {kill}' if kill else ''} seed={a.seed + i}"
            code, report = simulate(a.new, a.new, f"{a.work}/powercut-{i}", mode, configuration, a.seed + i, a.operations,
                                    a.lives + a.moves, parallel, divided, migrate, kill)
            # Before the first answer of the first life, INCARNATION.md accepts a refusal that needs an operator; never after.
            return label, code or (3 if refused_after_an_answer(report) else 0), report, 0

        modes = ("strict", "balanced")
        cases = [(mode, configuration, None) for configuration in (DIVIDED if divided else CONFIGURATIONS) for mode in modes]
        division = [f"fsync:{SYNCS_OF_THE_COPY + n}" for n in range(SYNCS_OF_THE_DIVISION + 1)]
        kills = KILLS_OF_A_MOVE if a.moves else division if divided else []
        cases += [(mode, "default", kill) for kill in kills for mode in modes]
        return common.campaign("power cut", list(enumerate(cases)), one, a)

    failed = 0
    controls = [(name, *barrier, None) for name, barrier in BARRIERS.items()]
    if a.moves:
        controls = [(name, *barrier, "default", kill) for name, (*barrier, kill) in BARRIERS_OF_A_MOVE.items()]
    elif divided:
        controls = [(name, *barrier, "default", None) for name, barrier in BARRIERS_OF_THE_DIVISION.items()]
    with tempfile.TemporaryDirectory() as copy:
        # `shutil.copy` gives new dates: with the old ones, cargo takes the last executable of an earlier campaign, without a barrier, for this one.
        ignored = shutil.ignore_patterns(".git", "target")
        shutil.copytree(common.REPOSITORY, copy, dirs_exist_ok=True, ignore=ignored, copy_function=shutil.copy)
        for i, (barrier, file, line, replacement, configuration, kill) in enumerate([("none", "", "", "", "default", None), *controls]):
            pristine = open(f"{copy}/{file}").read() if file else ""
            if file:
                if pristine.count(line) != 1:
                    sys.exit(f"{file}: `{line}` found {pristine.count(line)} times")
                open(f"{copy}/{file}", "w").write(pristine.replace(line, replacement, 1))
            build = ["cargo", "build", "--release", "--locked", "--target-dir", f"{a.work}/mutant"]
            subprocess.run([*build, "-p", "solid-engine-server"], cwd=copy, check=True, capture_output=True)
            if a.moves:
                subprocess.run([*build, "--bin", "migrate"], cwd=f"{copy}/qualification", check=True, capture_output=True)
            programs = f"{a.work}/mutant/release"
            code, report = simulate(f"{programs}/solid-engine-server", a.new, f"{a.work}/control-{i}", "strict", configuration, a.seed + 200,
                                    120, 4 if a.moves else 2, os.cpu_count() or 4, divided, f"{programs}/migrate" if a.moves else None, kill)
            refused = refused_after_an_answer(report)
            detected = code == 1 or bool(refused)
            expected = bool(file)
            failed += detected != expected or code == 2
            print(f"{'ok' if detected == expected and code != 2 else 'FAILED'}\tbarrier removed: {barrier}: "
                  f"{'detected' if detected else 'nothing detected'} | {refused or ''} | {report[:700]}", flush=True)
            if file:
                open(f"{copy}/{file}", "w").write(pristine)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
