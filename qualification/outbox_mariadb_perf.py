#!/usr/bin/env python3
"""Costs of a source in MariaDB (crates/solid-engine-outbox), on one machine: the database, the application, the server and a worker.

  outbox_mariadb_perf.py [--installed /usr] [--binary-log] [--only <regular expression on the names below>] [--rounds 3] [--out FILE]

  drain       rows per second when a backlog waits
  latency     at constant rates: time of the transactions of the application without the outbox, with its row, with the server; time between a row
              and its reception by a worker
  contention  the same, when the writers of the application never stop
  growth      drain with many delivered rows that stay in the table
  idle        a source with nothing to deliver

It starts a server of its own, with the settings of MariaDB except what it says here, and its files in --work. It needs PyMySQL. The server of the
jobs needs the option outbox-mariadb. A result is a measure of its machine, not a promise; no limit is judged here. The run fails if a job is missing
or received twice.
"""
import functools
import os
import shutil
import subprocess
import sys
import time

import common
import outbox_sqlite_perf as shared
import pymysql

TABLES = os.path.join(common.REPOSITORY, "crates", "solid-engine-outbox", "sql", "mariadb.sql")
ROW = shared.ROW.replace("?", "%s")


def connect(socket):
    return pymysql.connect(unix_socket=socket, user="root", database="app", autocommit=True,
                           client_flag=pymysql.constants.CLIENT.MULTI_STATEMENTS)


def application(socket, with_row):
    """Returns what makes one transaction, in a process of the application."""
    cursor = connect(socket).cursor()

    def transact():
        cursor.execute("BEGIN")
        cursor.execute("INSERT INTO orders (total, note) VALUES (99.9, %s)", ("o" * 100,))
        if with_row:
            cursor.execute(ROW, (shared.payload(),))
        cursor.execute("COMMIT")

    return transact


class Site(shared.Site):
    """A new database, a new engine."""

    def __init__(self, a):
        self.a, self.dir, self.server = a, os.path.join(a.work, "outbox-mariadb"), None
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(f"{self.dir}/tmp", mode=0o700)
        self.socket = f"{self.dir}/socket"
        own = [f"--basedir={a.installed}", f"--datadir={self.dir}/data", f"--tmpdir={self.dir}/tmp", *["--user=root"] * (os.getuid() == 0)]
        install = [self.tool("mariadb-install-db"), "--no-defaults", *own, "--auth-root-authentication-method=normal", "--skip-test-db"]
        subprocess.run(install, check=True, capture_output=True)
        log = ["--log-bin=binlog", "--sync-binlog=1"] if a.binary_log else []
        self.log = open(f"{self.dir}/log", "w")
        self.database = subprocess.Popen([self.tool("mariadbd"), "--no-defaults", *own, f"--socket={self.socket}", "--skip-networking", *log],
                                         stdout=self.log, stderr=self.log)
        limit = time.time() + 60
        while subprocess.run([self.tool("mariadb-admin"), "--no-defaults", f"--socket={self.socket}", "--user=root", "ping"], capture_output=True).returncode:
            if self.database.poll() is not None or time.time() > limit:
                sys.exit(open(f"{self.dir}/log").read())
            time.sleep(0.1)
        create = ["--user=root", "-e", "CREATE DATABASE app"]
        subprocess.run([self.tool("mariadb"), "--no-defaults", f"--socket={self.socket}", *create], check=True)
        self.app = connect(self.socket).cursor()
        self.app.execute(open(TABLES).read())
        while self.app.nextset():
            pass
        self.app.execute("CREATE TABLE orders (id BIGINT AUTO_INCREMENT PRIMARY KEY, total DECIMAL(10, 2), note TEXT)")
        # The address of the source, for the programs of the server.
        os.environ["OUTBOX_PERF_URL"] = f"mariadb://root@localhost/app?socket={self.socket.replace('/', '%2F')}"

    def tool(self, name):
        places = [os.path.join(self.a.installed, place, name) for place in ("bin", "sbin", "scripts")]
        return next((place for place in places if os.path.exists(place)), None) or sys.exit(f"{name} is missing")

    def one(self, text):
        self.app.execute(text)
        return self.app.fetchone()

    def insert(self, rows):
        self.app.execute("BEGIN")
        self.app.executemany(ROW, [(shared.payload(),) for _ in range(rows)])
        self.app.execute("COMMIT")

    def keep(self, rows):
        self.app.execute("INSERT INTO solid_engine_outbox (channel, payload, state, mark, delivered_at) "
                         f"SELECT 'jobs', RANDOM_BYTES(200), 1, 1 + seq DIV 200, '2020-01-01' FROM seq_0_to_{rows - 1}")

    def megabytes(self):
        return os.path.getsize(f"{self.dir}/data/app/solid_engine_outbox.ibd") / 1e6

    def application(self, with_row):
        return functools.partial(application, self.socket, with_row)

    def close(self):
        self.database.kill()
        self.database.wait()
        self.log.close()

    def section(self, poll_ms=100):
        return ('[outbox]\n[[outbox.sources]]\nname = "s"\nkind = "mariadb"\nurl_env = "OUTBOX_PERF_URL"\n'
                f"channels = {{ jobs = {shared.CHANNEL} }}\nbatch = 200\npoll_ms = {poll_ms}\n")


def options(parser):
    parser.add_argument("--installed", default="/usr", help="where MariaDB is installed")
    parser.add_argument("--binary-log", action="store_true", help="the database has a binary log, on the disk at each commit")


if __name__ == "__main__":
    sys.exit(shared.main(Site, __doc__, options))
