#!/usr/bin/env python3
"""Costs of a source in a SQLite file (crates/solid-engine-outbox), on one machine: the application, the server and a worker.

  outbox_sqlite_perf.py [--only <regular expression on the names below>] [--rounds 3] [--out FILE]

  drain       rows per second when a backlog waits
  latency     at constant rates: time of the transactions of the application without the outbox, with its row, with the server; time between a row
              and its reception by a worker
  contention  the same, when the writers of the application never stop: SQLite has one writer at a time, and no queue
  growth      drain with many delivered rows that stay in the table
  idle        a source with nothing to deliver

The application has the settings of Rails: WAL, synchronous = NORMAL, BEGIN IMMEDIATE. The server needs the option outbox-sqlite. A result is a
measure of its machine, not a promise; no limit is judged here. The run fails if a job is missing or received twice.
"""
import argparse
import collections
import functools
import multiprocessing
import os
import re
import shutil
import signal
import sqlite3
import statistics
import struct
import subprocess
import sys
import time

import common

TABLES = os.path.join(common.REPOSITORY, "crates", "solid-engine-outbox", "sql", "sqlite.sql")
CHANNEL = 5
ROW = "INSERT INTO solid_engine_outbox (channel, payload) VALUES ('jobs', ?)"


def connect(file, timeout=60):
    connection = sqlite3.connect(file, timeout=timeout, isolation_level=None)
    connection.execute("PRAGMA synchronous = NORMAL")
    return connection


def payload():
    """The date of the row on 8 bytes, then what a small job has."""
    return struct.pack(">q", int(time.time() * 1e6)) + b"x" * 192


def begin(connection, asks_often):
    """Waits for the other writers. The pauses of SQLite itself grow up to 100 ms; recent versions of Rails ask every millisecond."""
    while True:
        try:
            return connection.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as e:
            if not asks_often or "locked" not in str(e):
                raise
            time.sleep(0.001)


def application(file, asks_often, with_row):
    """Returns what makes one transaction, in a process of the application."""
    connection = connect(file, 0 if asks_often else 60)

    def transact():
        begin(connection, asks_often)
        connection.execute("INSERT INTO orders (total, note) VALUES (99.9, ?)", ("o" * 100,))
        if with_row:
            connection.execute(ROW, (payload(),))
        connection.execute("COMMIT")

    return transact


def write(open_application, number, rate, secs, start, answer):
    """One process of the application. `rate`: its transactions per second, or none to never stop. A late one counts from its date."""
    transact, times = open_application(), []
    start.wait()
    began, n = time.time(), 0
    while time.time() < began + secs:
        due = began + (n + number) / rate if rate else time.time()
        time.sleep(max(0, due - time.time()))
        transact()
        times.append((time.time() - due) * 1000)
        n += 1
    answer.put(times)


class Site:
    """A new file, a new engine. The source is attached by `attach`."""

    def __init__(self, a):
        self.a, self.dir, self.server = a, os.path.join(a.work, "outbox-sqlite"), None
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir, mode=0o700)
        self.file = f"{self.dir}/app.sqlite3"
        self.app = connect(self.file)
        self.app.execute("PRAGMA journal_mode = WAL")
        self.app.executescript(open(TABLES).read())
        self.app.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL, note TEXT)")

    def one(self, text):
        """The first row of an answer."""
        return self.app.execute(text).fetchone()

    def insert(self, rows):
        """A backlog, in one transaction."""
        self.app.execute("BEGIN")
        self.app.executemany(ROW, ((payload(),) for _ in range(rows)))
        self.app.execute("COMMIT")

    def keep(self, rows):
        """Rows that were delivered long ago."""
        self.app.execute(f"WITH RECURSIVE n(n) AS (VALUES (0) UNION ALL SELECT n + 1 FROM n WHERE n < {rows} - 1) "
                         "INSERT INTO solid_engine_outbox (channel, payload, state, mark, delivered_at) "
                         "SELECT 'jobs', randomblob(200), 1, 1 + n / 200, 1 FROM n")

    def megabytes(self):
        return os.path.getsize(self.file) / 1e6

    def application(self, with_row):
        return functools.partial(application, self.file, self.a.busy == "often", with_row)

    def attach(self):
        self.start()
        self.stop()
        source = self.one("SELECT hex(source_id) FROM solid_engine_outbox_source")[0].lower()
        source = "-".join([source[:8], source[8:12], source[12:16], source[16:20], source[20:]])
        done = subprocess.run(**self.program(self.section(), "--outbox", "s", "--attach", "--confirm", source), stdout=subprocess.DEVNULL)
        if done.returncode:
            sys.exit(done.stderr)

    def __enter__(self):
        return self

    def close(self):
        self.app.close()

    def __exit__(self, *_):
        self.stop()
        self.close()
        shutil.rmtree(self.dir)

    def section(self, poll_ms=100):
        return (f'[outbox]\n[[outbox.sources]]\nname = "s"\nkind = "sqlite"\npath = "{self.file}"\n'
                f"channels = {{ jobs = {CHANNEL} }}\nbatch = 200\npoll_ms = {poll_ms}\n")

    def program(self, section, *arguments):
        file = f"{self.dir}/engine.toml"
        with open(file, "w") as f:
            f.write(f'[engine]\nshards = 2\n[server]\ntcp_addr = "127.0.0.1:0"\nunix_socket = "{self.dir}/engine.sock"\n'
                    f'[storage]\ndurability = "strict"\ndata_dir = "{self.dir}/engine"\n[jobs]\ncompleted_retention_ms = 1000\n{section}')
        return dict(args=[self.a.new, "--config", file, *arguments], env=common.environment({}), stderr=subprocess.PIPE, text=True)

    def start(self, section=""):
        self.server = subprocess.Popen(**self.program(section))
        self.address = None
        for line in self.server.stderr:
            found = re.search(r"tcp://(\S+)", line)
            self.address = found[1] if found else self.address
            if re.search(r"^source s: (?!open)", line):
                sys.exit(line)
            if self.address and (not section or line.startswith("source s: open")):
                return
        sys.exit("the server has stopped")

    def stop(self):
        """Returns what the server has said since its opening."""
        said = ""
        if self.server:
            self.server.send_signal(signal.SIGTERM)
            said = self.server.communicate()[1]
            self.server = None
        return [line for line in said.splitlines() if line.startswith("source s: ")]

    def worker(self, **options):
        words = [w for k, v in options.items() for w in (f"--{k}", str(v))]
        command = [self.a.worker, "--addr", self.address, "--channel", str(CHANNEL), *words]
        return subprocess.Popen(command, stdout=subprocess.PIPE, text=True)

    def drain(self, rows):
        self.insert(rows)
        self.start(self.section())
        found = values(self.worker(count=rows, secs=300))
        self.stop()
        if (found["jobs"], found["duplicates"]) != (rows, 0):
            sys.exit(f"{rows} rows, and {found}")
        return rows / found["seconds"]

    def bench(self, clients, rate, secs, with_row):
        start, answer = multiprocessing.Event(), multiprocessing.Queue()
        each = rate / clients if rate else None
        writers = [multiprocessing.Process(target=write, args=(self.application(with_row), n / clients, each, secs, start, answer))
                   for n in range(clients)]
        for writer in writers:
            writer.start()
        time.sleep(0.5)
        start.set()
        times = sorted(t for _ in writers for t in answer.get())
        for writer in writers:
            writer.join()
        at = lambda p: times[min(int(len(times) * p), len(times) - 1)]
        return {"tps": len(times) / secs, "p50_ms": at(0.5), "p99_ms": at(0.99), "max_ms": times[-1]}


def values(process):
    line = process.communicate()[0]
    if process.returncode:
        sys.exit("a worker has failed")
    return {k: float(v) for k, v in re.findall(r"(\w+)=([-\d.]+)", line)}


def drain(a, say):
    with a.site(a) as site:
        site.attach()
        say("200 rows at a time", rows_s=site.drain(a.rows))


def compare(a, say, clients, rate):
    for case in ("orders alone", "with a row", "with a row and the server"):
        with a.site(a) as site:
            site.attach()
            served = "server" in case
            if served:
                site.start(site.section(poll_ms=10))
                worker = site.worker(secs=a.secs + a.more)
            found = site.bench(clients, rate, a.secs, case != "orders alone")
            if served:
                read = values(worker)
                rows = site.one("SELECT count(*), sum(state = 1) FROM solid_engine_outbox")
                found.update({f"job_{k}": read[k] for k in ("p50_ms", "p99_ms", "max_ms")}, delivered=float(rows[1] / rows[0]))
                lines = site.stop()
                if read["duplicates"] or rate and read["jobs"] != rows[0] or lines:
                    sys.exit(f"{rows} rows, and {read} {lines}")
            say(f"{clients} writers, {f'{rate} transactions/s' if rate else 'without any pause'}, {case}", **found)


def latency(a, say):
    for rate in (20, 200, 1000):
        compare(a, say, 4, rate)


def contention(a, say):
    for clients in (1, 4):
        compare(a, say, clients, None)


def growth(a, say):
    for kept in (0, a.kept):
        with a.site(a) as site:
            if kept:
                site.keep(kept)
                last = 1 + kept // 200
                site.app.execute(f"UPDATE solid_engine_outbox_source SET marks = {last}, finished = {last}")
            site.attach()
            say(f"{kept} delivered rows", rows_s=site.drain(a.rows), megabytes=site.megabytes())


def processor(pid):
    """Seconds of processor of a process."""
    text = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return sum(float(n) * 60**i for i, n in enumerate(reversed(text.split(":"))))


def idle(a, say):
    with a.site(a) as site:
        site.attach()
        site.start(site.section())
        time.sleep(2)
        waits = "SELECT waits + marks FROM solid_engine_outbox_source"
        before = processor(site.server.pid), site.one(waits)[0]
        time.sleep(a.secs)
        after = processor(site.server.pid), site.one(waits)[0]
        say("a source with nothing to deliver", server_percent=100 * (after[0] - before[0]) / a.secs, commits=after[1] - before[1])


def main(site=Site, description=__doc__, more=lambda parser: None):
    parser = common.options(argparse.ArgumentParser(description=description, formatter_class=argparse.RawTextHelpFormatter), previous=False)
    parser.add_argument("--worker", default=common.tool("outbox_worker"))
    parser.add_argument("--only", default="", help="regular expression on the name of a measure")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--secs", type=int, default=10, help="time of a measure under a load")
    parser.add_argument("--more", type=int, default=5, help="time that the last jobs have to run")
    parser.add_argument("--rows", type=int, default=50_000, help="rows of a backlog")
    parser.add_argument("--kept", type=int, default=1_000_000, help="delivered rows that stay")
    more(parser)
    a = parser.parse_args()
    a.site = site
    results, out = collections.OrderedDict(), open(a.out, "w", buffering=1) if a.out else None
    for n in range(a.rounds):
        for measure in (drain, latency, contention, growth, idle):
            if not re.search(a.only, measure.__name__):
                continue

            def say(case, **found):
                key = (measure.__name__, case)
                results.setdefault(key, []).append(found)
                line = "\t".join([str(n + 1), *key, *(f"{k}={v:.3f}" for k, v in found.items())])
                print(line, flush=True)
                if out:
                    out.write(line + "\n")

            measure(a, say)
    print("| Measure | Case | Median of the rounds (lowest to highest) |\n|---|---|---|")
    for (measure, case), rounds in results.items():
        cells = []
        for name in rounds[0]:
            found = [r[name] for r in rounds]
            cells.append(f"{name} {statistics.median(found):.4g} ({min(found):.4g} to {max(found):.4g})")
        print(f"| {measure} | {case} | {', '.join(cells)} |")
    return 0 if results else 1


if __name__ == "__main__":
    sys.exit(main(more=lambda parser: parser.add_argument(
        "--busy", choices=["often", "sqlite"], default="often", help="how the application waits for the file")))
