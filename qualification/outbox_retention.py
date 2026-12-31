#!/usr/bin/env python3
"""Ends of old rows under load, for several retentions (crates/solid-engine-outbox). The server needs the option outbox-postgres.

  outbox_retention.py --bin <programs of PostgreSQL> [--only <regular expression on the names below>] [--per-day 20000] [--out FILE]

  2, 8, 31, 92 days     one partition for each day; days are dropped and added, one after the other
  8 days, full          the same, with ten times more rows in each day
  deletion              no partition: the server deletes all these old rows
  8 days, deletion      both: the server empties the days, the operator drops them
  8 days, long reader   a transaction reads the table, as a backup does: this day stays, and the application waits for 0.2 s at most

Meanwhile an application commits 200 rows per second. Each line has the delays of its transactions and of its jobs. The run fails if a job is missing
or received twice, or if a day that still has something to keep can be dropped. A commit that waits for a slow disk also holds a drop back: the run
then calls the function again, as the README says, counts it in `slow_disk`, and shows what was in the way. Any other refusal is a failure.
"""
import argparse
import glob
import re
import subprocess
import sys
import time

import common
from outbox_perf import ORDER, ROW, Site, values

TABLE = "app.solid_engine_outbox"
RATE = 200
CHANGES = 5
TRIES = 5
BLOCKERS = """
  SELECT coalesce(string_agg(DISTINCT b.backend_type || ', ' || coalesce(b.wait_event, 'no wait') || ', ' || left(b.query, 40), ' / '), '')
  FROM pg_stat_activity w, pg_stat_activity b
  WHERE w.query LIKE '%drop_partition%' AND w.pid <> pg_backend_pid() AND b.pid = ANY(pg_blocking_pids(w.pid))"""
CASES = {  # name: (days kept, times more rows in a day, does the server delete, is there a long reader)
    "2 days": (2, 1, False, False),
    "8 days": (8, 1, False, False),
    "31 days": (31, 1, False, False),
    "92 days": (92, 1, False, False),
    "8 days, full": (8, 10, False, False),
    "deletion": (0, 8, True, False),
    "8 days, deletion": (8, 1, True, False),
    "8 days, long reader": (8, 1, False, True),
}


def percentile(sorted_values, part):
    return sorted_values[min(len(sorted_values) - 1, int(len(sorted_values) * part))]


def change(site, day, next_day):
    """Drops a day and adds one. Returns the milliseconds, why the day stays, and what was in the way after 0.1 s."""
    start = time.monotonic()
    drop = f"SET search_path = app; SELECT solid_engine_outbox_drop_partition('{day}', '30 days')"
    add = f"SET search_path = app; SELECT solid_engine_outbox_add_days(current_date + {next_day}, 1)"
    command = [f"{site.a.bin}/psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "admin", "-h", site.dir, "-c", drop, "-c", add, "postgres"]
    done = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    blockers = ""
    try:
        done.wait(0.1)
    except subprocess.TimeoutExpired:
        blockers = site.sql(BLOCKERS)
    why = done.communicate()[1]
    return (time.monotonic() - start) * 1000, re.sub(r"\s+", " ", why)[:200], blockers


def is_slow_disk(why, blockers):
    """Each transaction in the way waits for the journal of the database to reach the disk."""
    waits = [b.split(", ")[1].lower() for b in blockers.split(" / ")] if blockers else []
    return "lock timeout" in why and bool(waits) and all(w in ("walsync", "walwrite") for w in waits)


def one(a, name, problems):
    kept, times, deletes, reads = CASES[name]
    # `Site` counts today and tomorrow, and the days that are going to end.
    days = kept + CHANGES + 2 if kept else 0
    with Site(a, days) as site:
        site.delivered(a.per_day * times * ((days - 2) if days else 1), days)
        site.attach()
        site.start(site.section(**({"keep_delivered": "30d", "restore_horizon": "14d"} if deletes else {})))
        secs = CHANGES * 5
        worker = site.worker(secs=secs + 5)
        with open(f"{site.dir}/load.sql", "w") as f:
            f.write(f"BEGIN;\n{ORDER}\n{ROW}\nCOMMIT;\n")
        load = subprocess.Popen([f"{a.bin}/pgbench", "-n", "-h", site.dir, "-U", "admin", "-c", "4", "-T", str(secs), "-R", str(RATE), "-l",
                                 "--log-prefix", f"{site.dir}/transactions", "-f", f"{site.dir}/load.sql", "postgres"], stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)
        changes, refused, slow_disk, start = [], [], 0, time.monotonic()
        for n in range(CHANGES if days else 0):
            time.sleep(max(0, start + 2 + 4 * n - time.monotonic()))
            reader = None
            if reads and n == 1:
                reader = subprocess.Popen([f"{a.bin}/psql", "-Xq", "-U", "admin", "-h", site.dir, "postgres", "-c",
                                           f"BEGIN; SELECT count(*) FROM {TABLE}; SELECT pg_sleep(4); COMMIT"], stdout=subprocess.DEVNULL)
                time.sleep(0.5)
            day = site.sql(f"SELECT 'app.solid_engine_outbox_' || to_char(current_date - {days - 2 - n}, 'YYYYMMDD')")
            for left in reversed(range(TRIES)):
                took, why, blockers = change(site, day, 2 + n)
                (refused if why else changes).append(took)
                if reader or not left or not is_slow_disk(why, blockers):
                    break
                slow_disk += 1
                print(f"{name}: change {n}: a slow disk: {blockers}", flush=True)
                time.sleep(0.5)
            if bool(why) != bool(reader):
                problems.append(f"{name}: change {n}: {why or 'a day has gone under a reader'} [{blockers}]")
            if reader:
                reader.wait()
        committed = int(re.search(r"actually processed: (\d+)", load.communicate()[0])[1])
        found = values(worker)
        if int(found["jobs"]) != committed or found["duplicates"]:
            problems.append(f"{name}: {committed} rows, {found}")
        # The delay of a transaction counts from the moment when it had to start.
        waits = sorted(int(line.split()[2]) / 1000 for file in glob.glob(f"{site.dir}/transactions*") for line in open(file))
        # The day of today has rows whose jobs have just ended.
        today = site.sql("SELECT 'app.solid_engine_outbox_' || to_char(current_date, 'YYYYMMDD')") if days else None
        if today and "still has rows to keep" not in change(site, today, 2 + CHANGES)[1]:
            problems.append(f"{name}: the day of today can be dropped")
        if reads and waits[-1] > 1000:
            problems.append(f"{name}: a transaction has waited for {waits[-1]:.0f} ms")
        left = int(site.sql(f"SELECT count(*) FROM {TABLE} WHERE delivered_at < now() - interval '35 days'"))
        result = {"changes": len(changes), "change_max_ms": max(changes, default=0), "refused_ms": max(refused, default=0), "slow_disk": slow_disk,
                  "transaction_p50_ms": percentile(waits, 0.5), "transaction_p99_ms": percentile(waits, 0.99), "transaction_max_ms": waits[-1],
                  "job_p99_ms": found["p99_ms"], "job_max_ms": found["max_ms"], "old_rows_left": left}
    return name + "\t" + "\t".join(f"{k}={v:.6g}" for k, v in result.items())


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter), previous=False)
    parser.add_argument("--bin", required=True, help="directory of initdb, pg_ctl, psql and pgbench")
    parser.add_argument("--worker", default=common.tool("outbox_worker"))
    parser.add_argument("--only", default="")
    parser.add_argument("--per-day", type=int, default=20_000, help="old rows of each day")
    a = parser.parse_args()
    problems, lines = [], []
    for name in CASES:
        if re.search(a.only, name):
            lines.append(one(a, name, problems))
            print(lines[-1], flush=True)
    if a.out:
        with open(a.out, "w") as f:
            f.write("\n".join(lines) + "\n")
    print("\n".join(problems) or "ok")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
