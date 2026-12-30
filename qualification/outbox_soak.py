#!/usr/bin/env python3
"""A source under a constant load for hours: what must stay stable does (crates/solid-engine-outbox). The server needs the option outbox-postgres.

  outbox_soak.py --bin <programs of PostgreSQL> [--hours 6] [--rate 300] [--keep 600] [--days 0] [--out FILE]

An application commits `rate` rows per second. The server deletes the delivered rows after `keep` seconds. With `days`, the table is divided by day,
and has full former days: every minute, the oldest one is dropped and a day is added at the end, while the rows go on.

One line per minute: rows received and their delay, rows in the table, its size and the size of its indexes, memory and files of the server. The run
fails if a job is missing or received twice, if the server has said that something was wrong, or if the last hour needs much more than the second
one (the first one fills the table).
"""
import argparse
import os
import re
import statistics
import subprocess
import sys
import threading
import time

import common
from outbox_perf import ORDER, ROW, Site, values

TABLE = "app.solid_engine_outbox"
# Growth between two parts of the run: more than this is not a variation.
GROWTH = 1.25


def resident(pid):
    """Megabytes of memory of a process."""
    return int(subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True).stdout) / 1024


def files(directory):
    """Megabytes of the files of a directory. They change meanwhile."""
    total = 0
    for place, _, names in os.walk(directory):
        for name in names:
            try:
                total += os.path.getsize(os.path.join(place, name))
            except FileNotFoundError:
                pass
    return total / 1e6


def listen(lines, said):
    """What the server prints, until its stop closes the pipe."""
    try:
        said.extend(iter(lines.readline, ""))
    except ValueError:
        pass


def load(site, secs, rate):
    file = f"{site.dir}/load.sql"
    with open(file, "w") as f:
        f.write(f"BEGIN;\n{ORDER}\n{ROW}\nCOMMIT;\n")
    command = [f"{site.a.bin}/pgbench", "-n", "-h", site.dir, "-U", "admin", "-c", "4", "-j", "2", "-T", str(secs), "-R", str(rate),
               "-f", file, "postgres"]
    return subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter), previous=False)
    parser.add_argument("--bin", required=True, help="directory of initdb, pg_ctl, psql and pgbench")
    parser.add_argument("--worker", default=common.tool("outbox_worker"))
    parser.add_argument("--hours", type=float, default=6)
    parser.add_argument("--rate", type=int, default=300, help="rows per second")
    parser.add_argument("--keep", type=int, default=600, help="seconds before the end of a delivered row")
    parser.add_argument("--days", type=int, default=0, help="partitions, 200000 old rows in the former ones")
    a = parser.parse_args()
    out = open(a.out, "w", buffering=1) if a.out else None
    minutes, samples, received, problems = int(a.hours * 60), [], 0, []
    with Site(a, a.days) as site:
        if a.days:
            site.delivered(200_000, a.days)
        old = int(site.sql(f"SELECT count(*) FROM {TABLE}"))
        site.attach()
        # Without partitions, the server deletes. With them, the operator does.
        keep = {} if a.days else {"keep_delivered": f"{a.keep}s", "restore_horizon": f"{a.keep}s"}
        site.start(site.section(**keep))
        said = []
        threading.Thread(target=listen, args=(site.server.stderr, said), daemon=True).start()
        application, start = load(site, minutes * 60, a.rate), time.monotonic()
        dropped, workers = 0, []
        for minute in range(minutes + 1):
            # The next workers come before the end of the former ones: no job waits for them.
            workers.append(site.worker(secs=62 if minute < minutes else 20))
            blocked = None
            if a.days and minute % 2 == 1 and minute // 2 < a.days - 3:
                day = site.sql(f"SELECT 'app.solid_engine_outbox_' || to_char(current_date - {a.days - 2 - minute // 2}, 'YYYYMMDD')")
                dropped += int(site.sql(f"SELECT count(*) FROM {day}"))
                since = time.monotonic()
                site.sql(f"SET search_path = app; SELECT solid_engine_outbox_drop_partition('{day}', '30 days');"
                         f"SELECT solid_engine_outbox_add_days(current_date + {2 + minute // 2}, 1)")
                blocked = (time.monotonic() - since) * 1000
            if minute == minutes:
                break
            time.sleep(max(0, start + (minute + 1) * 60 - time.monotonic()))
            found = values(workers.pop(0)) if len(workers) > 1 else None
            if found:
                received += int(found["jobs"])
                if found["duplicates"]:
                    problems.append(f"minute {minute}: {found}")
            rows, table, index, dead = map(int, site.sql(
                f"SELECT (SELECT count(*) FROM {TABLE}), sum(pg_table_size(c)), sum(pg_indexes_size(c)), sum(pg_stat_get_dead_tuples(c)) "
                f"FROM (SELECT '{TABLE}'::regclass c UNION SELECT inhrelid FROM pg_inherits WHERE inhparent = '{TABLE}'::regclass) t").split("|"))
            sample = {"minute": minute + 1, "rows": rows, "table_mb": table / 1e6, "index_mb": index / 1e6, "dead_rows": dead,
                      "server_mb": resident(site.server.pid), "engine_files_mb": files(f"{site.dir}/engine"),
                      **({k: found[k] for k in ("p50_ms", "p99_ms", "max_ms")} if found else {})}
            if blocked:
                sample["change_of_day_ms"] = blocked
            samples.append(sample)
            line = "\t".join(f"{k}={v:.6g}" for k, v in sample.items())
            print(line, flush=True)
            if out:
                out.write(line + "\n")
        printed = application.communicate()[0]
        committed = int(re.search(r"actually processed: (\d+)", printed)[1])
        for worker in workers:
            found = values(worker)
            received += int(found["jobs"])
        if received != committed:
            problems.append(f"{committed} rows, {received} jobs received")
        lines = [line for line in said if re.search(r"^source |panic", line)]
        problems += [f"the server said: {line.strip()}" for line in lines]
        waiting = site.sql(f"SELECT count(*) FROM {TABLE} WHERE state <> 1")
        if waiting != "0":
            problems.append(f"{waiting} rows are not delivered")
    print(f"{committed} rows, {received} jobs, {old} old rows, {dropped} dropped")
    if minutes >= 180:
        for name in ("server_mb", "engine_files_mb", "p50_ms", *(() if a.days else ("table_mb", "index_mb"))):
            second, last = (statistics.median(s[name] for s in part if name in s) for part in (samples[60:120], samples[-60:]))
            print(f"{name}: {second:.4g} in the second hour, {last:.4g} in the last one")
            if last > second * GROWTH:
                problems.append(f"{name} grows")
    print("\n".join(problems) or "ok")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
