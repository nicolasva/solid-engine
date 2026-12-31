#!/usr/bin/env python3
"""Costs of a source in PostgreSQL (crates/solid-engine-outbox), on one machine with everything on it: database, server, workers, application.

  outbox_perf.py --bin <programs of PostgreSQL> [--only <regular expression on the names below>] [--rounds 3] [--out FILE] [--summary FILE]

  drain       rows per second when a backlog waits, by size of batch
  latency     time between a row and its reception by a worker, without backlog
  contention  transactions of an application: without any row of the outbox, with one, with the server that reads them, with an old open transaction
  parts       where the cost of a row goes: statement, indexes, journal; rows one by one or together, prepared statements
  growth      drain with many delivered rows that stay in the table
  cleaning    deletion of old rows while the server delivers
  partitions  drain by number of days, end of a day
  idle        a source with nothing to deliver

The server needs the option outbox-postgres. A result is a measure of its machine, not a promise; no limit is judged here. The run fails if a job
is missing or received twice.
"""
import argparse
import collections
import glob
import os
import re
import shutil
import signal
import statistics
import subprocess
import sys
import time

import common

SQL = os.path.join(common.REPOSITORY, "crates", "solid-engine-outbox", "sql")
CHANNEL = 5
# The date of the row on 8 bytes, then what a small job has.
DATE = "int8send((extract(epoch FROM clock_timestamp()) * 1000000)::bigint) || convert_to(repeat('x', 192), 'UTF8')"


class Site:
    """A new database, a new engine. The source is attached by `attach`."""

    def __init__(self, a, days=0):
        self.a, self.dir, self.server = a, os.path.join(a.work, "outbox"), None
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir, mode=0o700)
        self.run("initdb", "-D", self.data(), "-U", "admin", "-A", "trust", "-E", "UTF8", "--locale=C")
        settings = "-c shared_buffers=512MB -c max_wal_size=4GB -c listen_addresses= -c autovacuum_naptime=10s"
        self.run("pg_ctl", "-w", "-D", self.data(), "-l", f"{self.dir}/log", "-o", f"-k {self.dir} {settings}", "start")
        self.sql("CREATE SCHEMA app; CREATE ROLE relay LOGIN; CREATE TABLE orders (id bigserial PRIMARY KEY, total numeric, note text)")
        for script in ["postgresql.sql", "postgresql-partitions.sql"][:1 + bool(days)]:
            self.psql("--single-transaction", "-c", "SET search_path = app", "-f", f"{SQL}/{script}")
        if days:
            self.sql(f"SET search_path = app; SELECT solid_engine_outbox_add_days(current_date - {days - 2}, {days})")
        self.sql("GRANT USAGE ON SCHEMA app TO relay; GRANT SELECT, UPDATE, DELETE ON app.solid_engine_outbox TO relay;"
                 "GRANT SELECT, UPDATE ON app.solid_engine_outbox_source TO relay; GRANT INSERT ON app.solid_engine_outbox_log TO relay")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()
        self.run("pg_ctl", "-m", "immediate", "-D", self.data(), "stop")
        shutil.rmtree(self.dir)

    def data(self):
        return f"{self.dir}/data"

    def run(self, program, *arguments):
        done = subprocess.run([f"{self.a.bin}/{program}", *arguments], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        if done.returncode:
            sys.exit(f"{program} {arguments}: {done.stderr}")

    def psql(self, *arguments):
        command = [f"{self.a.bin}/psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "admin", "-h", self.dir, *arguments, "postgres"]
        done = subprocess.run(command, capture_output=True, text=True)
        if done.returncode:
            sys.exit(f"psql {arguments}: {done.stderr}")
        return done.stdout.strip()

    def sql(self, text):
        return self.psql("-c", text)

    def program(self, section, *arguments):
        file = f"{self.dir}/engine.toml"
        with open(file, "w") as f:
            f.write(f'[engine]\nshards = 2\n[server]\ntcp_addr = "127.0.0.1:0"\nunix_socket = "{self.dir}/engine.sock"\n'
                    f'[storage]\ndurability = "strict"\ndata_dir = "{self.dir}/engine"\n[jobs]\ncompleted_retention_ms = 1000\n{section}')
        env = common.environment({"SOURCE_URL": f"host={self.dir} user=relay dbname=postgres"})
        return dict(args=[self.a.new, "--config", file, *arguments], env=env, stderr=subprocess.PIPE, text=True)

    def section(self, **settings):
        values = {"batch": 200, "poll_ms": 100, **settings}
        lines = "\n".join(f"{k} = {v!r}".replace("'", '"') for k, v in values.items())
        return (f'[outbox]\n[[outbox.sources]]\nname = "s"\nkind = "postgresql"\nurl_env = "SOURCE_URL"\nschema = "app"\n'
                f"channels = {{ jobs = {CHANNEL} }}\n{lines}\n")

    def start(self, section="", opened=True):
        self.server = subprocess.Popen(**self.program(section))
        address = None
        while not address or opened and section:
            line = self.server.stderr.readline()
            if not line:
                sys.exit("the server has stopped")
            found = re.search(r"tcp://(\S+)", line)
            address = found[1] if found else address
            if re.search(r"^source s: (?!open)", line):
                sys.exit(line)
            if line.startswith("source s: open"):
                break
        self.address = address

    def stop(self):
        if self.server:
            self.server.send_signal(signal.SIGTERM)
            self.server.communicate()
            self.server = None

    def attach(self):
        self.start()
        self.stop()
        source = self.sql("SELECT source_id FROM app.solid_engine_outbox_source")
        done = subprocess.run(**self.program(self.section(), "--outbox", "s", "--attach", "--confirm", source), stdout=subprocess.DEVNULL)
        if done.returncode:
            sys.exit(done.stderr)

    def insert(self, rows):
        self.sql(f"INSERT INTO app.solid_engine_outbox (channel, payload) SELECT 'jobs', {DATE} FROM generate_series(1, {rows})")

    def delivered(self, rows, days=None):
        """Rows of former days, before the attachment: 200 for each mark, and every job has ended."""
        id = ("overlay(gen_random_uuid()::text PLACING substr(app.solid_engine_outbox_first_id(current_date - "
              f"(n % {days - 2})::integer)::text, 1, 13) FROM 1 FOR 13)::uuid" if days else "gen_random_uuid()")
        self.sql("INSERT INTO app.solid_engine_outbox (id, channel, payload, state, mark, run_at, created_at, delivered_at)"
                 f"SELECT {id}, 'jobs', {DATE}, 1, 1 + n / 200, now() - interval '40 days', now() - interval '40 days', now() - interval '40 days' "
                 f"FROM generate_series(0, {rows} - 1) n")
        self.sql(f"UPDATE app.solid_engine_outbox_source SET marks = 1 + {rows} / 200, finished = 1 + {rows} / 200")
        self.sql("VACUUM ANALYZE app.solid_engine_outbox")

    def worker(self, **options):
        words = [w for k, v in options.items() for w in (f"--{k}", str(v))]
        command = [self.a.worker, "--addr", self.address, "--channel", str(CHANNEL), *words]
        return subprocess.Popen(command, stdout=subprocess.PIPE, text=True)

    def drain(self, rows, **settings):
        """Rows per second of a backlog of `rows`."""
        self.insert(rows)
        self.start(self.section(**settings))
        found = values(self.worker(count=rows, secs=300))
        self.stop()
        if (found["jobs"], found["duplicates"]) != (rows, 0):
            sys.exit(f"{rows} rows, and {found}")
        return rows / found["seconds"]

    def bench(self, statements, clients, secs, rate=None, prepared=False, block=True):
        """Transactions per second of an application, and their latencies in milliseconds."""
        file, log = f"{self.dir}/transaction.sql", f"{self.dir}/bench"
        for old in glob.glob(f"{log}*"):
            os.remove(old)
        with open(file, "w") as f:
            f.write("\n".join(["BEGIN;", *statements, "COMMIT;"] if block else statements) + "\n")
        command = [f"{self.a.bin}/pgbench", "-n", "-h", self.dir, "-U", "admin", "-c", str(clients), "-j", "2", "-T", str(secs), "-f", file,
                   "-l", "--log-prefix", log, *(["-R", str(rate)] if rate else []), "-M", "prepared" if prepared else "simple", "postgres"]
        done = subprocess.run(command, capture_output=True, text=True)
        if done.returncode:
            sys.exit(done.stderr)
        times = sorted(int(line.split()[2]) / 1000 for name in glob.glob(f"{log}*") for line in open(name))
        at = lambda p: times[min(int(len(times) * p), len(times) - 1)]
        return {"tps": len(times) / secs, "p50_ms": at(0.5), "p99_ms": at(0.99), "max_ms": times[-1]}


def values(process):
    line = process.communicate()[0]
    if process.returncode:
        sys.exit("a worker has failed")
    return {k: float(v) for k, v in re.findall(r"(\w+)=([-\d.]+)", line)}


ORDER = "INSERT INTO orders (total, note) VALUES (99.9, repeat('o', 100));"
ROW = f"INSERT INTO app.solid_engine_outbox (channel, payload) VALUES ('jobs', {DATE});"


def drain(a, say):
    for batch in (50, 200, 1000):
        with Site(a) as site:
            site.attach()
            say(f"batch {batch}", rows_s=site.drain(a.rows, batch=batch))


def latency(a, say):
    for poll in (10, 100):
        with Site(a) as site:
            site.attach()
            site.start(site.section(poll_ms=poll))
            worker = site.worker(secs=a.secs + 3)
            bench = site.bench([ORDER, ROW], 4, a.secs, rate=200)
            found = values(worker)
            if found["jobs"] != int(site.sql("SELECT count(*) FROM app.solid_engine_outbox")) or found["duplicates"]:
                sys.exit(f"latency: {found}")
            say(f"200 rows/s, poll_ms {poll}", tps=bench["tps"], **{k: found[k] for k in ("p50_ms", "p99_ms", "max_ms")})


def contention(a, say):
    for clients in (1, 4, 16):
        for case in ("orders alone", "with a row", "with a row and the server", "the same, an old transaction open"):
            with Site(a) as site:
                site.attach()
                worker = old = None
                if "server" in case or "same" in case:
                    site.start(site.section())
                    worker = site.worker(secs=a.secs + 1)
                if "old" in case:
                    old = subprocess.Popen([f"{a.bin}/psql", "-Xq", "-U", "admin", "-h", site.dir, "postgres"], stdin=subprocess.PIPE,
                                           stdout=subprocess.DEVNULL, text=True)
                    old.stdin.write("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM orders;\n")
                    old.stdin.flush()
                found = site.bench([ORDER] if case == "orders alone" else [ORDER, ROW], clients, a.secs)
                if old:
                    old.communicate("ROLLBACK;\n")
                read = values(worker) if worker else {"jobs": 0, "seconds": 1}
                say(f"{clients} clients, {case}", **found, delivered_s=read["jobs"] / read["seconds"])


def parts(a, say):
    pending = "DROP INDEX app.solid_engine_outbox_pending;"
    every = f"{pending} DROP INDEX app.solid_engine_outbox_mark; ALTER TABLE app.solid_engine_outbox DROP CONSTRAINT solid_engine_outbox_pkey"
    both = f"WITH o AS ({ORDER[:-1]}) {ROW}"
    ten = f"INSERT INTO app.solid_engine_outbox (channel, payload) SELECT 'jobs', {DATE} FROM generate_series(1, 10);"
    for case, statements, change in (
        ("an order", [ORDER], ""),
        ("an order, an empty statement", [ORDER, "SELECT 1;"], ""),
        ("two orders", [ORDER, ORDER], ""),
        ("an order, a row", [ORDER, ROW], ""),
        ("an order and a row in one statement", [both], ""),
        ("an order, a row, no index of the pending ones", [ORDER, ROW], pending),
        ("an order, a row, no index", [ORDER, ROW], every),
        ("prepared, an order", [ORDER], ""),
        ("prepared, an order, a row", [ORDER, ROW], ""),
        ("prepared, an order and a row in one statement", [both], ""),
        ("ten orders", [ORDER] * 10, ""),
        ("ten orders, ten rows one by one", [ORDER, ROW] * 10, ""),
        ("ten orders, ten rows together", [*[ORDER] * 10, ten], ""),
    ):
        with Site(a) as site:
            if change:
                site.sql(change)
            before = int(site.sql("SELECT pg_current_wal_lsn() - '0/0'"))
            found = site.bench(statements, 16, a.secs, prepared=case.startswith("prepared"), block="in one statement" not in case)
            journal = int(site.sql("SELECT pg_current_wal_lsn() - '0/0'")) - before
            say(case, **found, journal_bytes=journal / (found["tps"] * a.secs))


def growth(a, say):
    for kept in (0, a.kept // 4, a.kept):
        with Site(a) as site:
            if kept:
                site.delivered(kept)
            site.attach()
            say(f"{kept} delivered rows", rows_s=site.drain(a.rows), index_mb=int(site.sql(
                "SELECT pg_indexes_size('app.solid_engine_outbox')")) / 1e6)


def cleaning(a, say):
    kept = a.kept // 4
    for keep in (None, "30d"):
        with Site(a) as site:
            site.delivered(kept)
            site.attach()
            settings = {"keep_delivered": keep, "restore_horizon": "14d"} if keep else {}
            start = time.time()
            site.start(site.section(**settings))
            worker = site.worker(secs=a.secs + 1)
            found = site.bench([ORDER, ROW], 4, a.secs, rate=200)
            waited = values(worker)
            left = lambda: int(site.sql("SELECT count(*) FROM app.solid_engine_outbox WHERE delivered_at < now() - interval '30 days'"))
            deleted, seconds = kept - left(), time.time() - start
            say(f"{kept} old rows, " + ("deleted" if keep else "kept"), deleted_s=deleted / seconds, application_p99_ms=found["p99_ms"],
                p50_ms=waited["p50_ms"], p99_ms=waited["p99_ms"])


def partitions(a, say):
    kept = a.kept // 4
    for days in (0, 8, 31, 92):
        with Site(a, days) as site:
            site.delivered(kept, days or None)
            site.attach()
            say(f"{kept} delivered rows, {days or 'no'} days", rows_s=site.drain(a.rows))
            if days == 8:
                day = site.sql("SELECT 'app.solid_engine_outbox_' || to_char(current_date - 3, 'YYYYMMDD')")
                rows, start = int(site.sql(f"SELECT count(*) FROM {day}")), time.time()
                site.sql(f"SET search_path = app; SELECT solid_engine_outbox_drop_partition('{day}', '30 days')")
                say(f"end of a day of {rows} rows, dropped", seconds=time.time() - start)
                day = site.sql("SELECT 'app.solid_engine_outbox_' || to_char(current_date - 2, 'YYYYMMDD')")
                start = time.time()
                site.sql(f"DELETE FROM {day}")
                say(f"end of a day of {rows} rows, deleted", seconds=time.time() - start)


def processor(pid):
    """Seconds of processor of a process."""
    text = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    if common.LINUX:
        fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    return sum(float(n) * 60**i for i, n in enumerate(reversed(text.split(":"))))


def idle(a, say):
    with Site(a) as site:
        # An engine that has a source refuses to start without it: the measure without a source comes first.
        for name in ("server without a source", "server with a source"):
            relay = None
            if name == "server with a source":
                site.attach()
                site.start(site.section())
                relay = int(site.sql("SELECT pid FROM pg_stat_activity WHERE usename = 'relay'"))
            else:
                site.start()
            time.sleep(2)

            def used():
                journal = int(site.sql("SELECT pg_current_wal_lsn() - '0/0'"))
                return processor(site.server.pid), processor(relay) if relay else 0, journal

            before = used()
            time.sleep(a.secs)
            server, database, journal = (y - x for x, y in zip(before, used()))
            say(name, server_percent=100 * server / a.secs, database_percent=100 * database / a.secs, journal_bytes_s=journal / a.secs)
            site.stop()


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter), previous=False)
    parser.add_argument("--bin", required=True, help="directory of initdb, pg_ctl, psql and pgbench")
    parser.add_argument("--worker", default=common.tool("outbox_worker"))
    parser.add_argument("--only", default="", help="regular expression on the name of a measure")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--secs", type=int, default=15, help="time of a measure under a constant load")
    parser.add_argument("--rows", type=int, default=50_000, help="rows of a backlog")
    parser.add_argument("--kept", type=int, default=2_000_000, help="largest number of delivered rows")
    parser.add_argument("--summary", help="medians, in Markdown")
    a = parser.parse_args()
    results, out = collections.OrderedDict(), open(a.out, "w", buffering=1) if a.out else None
    for n in range(a.rounds):
        for measure in (drain, latency, contention, parts, growth, cleaning, partitions, idle):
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
    lines = ["| Measure | Case | Median of the rounds (lowest to highest) |", "|---|---|---|"]
    for (measure, case), rounds in results.items():
        cells = []
        for name in rounds[0]:
            found = [r[name] for r in rounds]
            cells.append(f"{name} {statistics.median(found):.6g} ({min(found):.6g} to {max(found):.6g})")
        lines.append(f"| {measure} | {case} | {', '.join(cells)} |")
    if a.summary:
        with open(a.summary, "w") as f:
            f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0 if results else 1


if __name__ == "__main__":
    sys.exit(main())
