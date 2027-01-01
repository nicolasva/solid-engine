# A source in a SQLite file

What [README.md](README.md) says of a source is true here too: the guarantees, the states of the rows, the commands, the restores. This page has what differs. **Experimental, like the rest**, and not in the version 1.5.0.

It is for an application whose database is a SQLite file, on the same machine as the server: a Rails application, for example. The server opens this file beside the application.

## Before you choose it

- **The server can read and change the whole file.** SQLite has no accounts: nothing limits the server to its three tables, except its own code. It only names these three tables.
- **The file has one writer at a time.** The server writes once for each group of rows, and waits for the disk before it lets the file go. The transactions of the application wait meanwhile: see [What it costs](#what-it-costs).
- **The file is on a disk of this machine.** The server refuses the network disks that it recognizes, on Linux only. A disk shared between a machine and its guests is one of them.

## Installation

The option contains SQLite itself, and needs a C compiler:

```sh
cargo install solid-engine-server --features outbox-sqlite
```

**1. Journal.** The file must have the mode WAL, which recent versions of Rails choose. The server verifies it and never changes it. It stays in the file:

```sql
PRAGMA journal_mode = WAL;
```

**2. Tables.** Run [`sql/sqlite.sql`](sql/sqlite.sql) once in the file of the application. It needs SQLite 3.37 or later, and so does the application from then on:

```sh
sqlite3 -bail production.sqlite3 < sqlite.sql
```

**3. Rights.** The server and its commands use the same account of the system, which reads and writes the file, and creates files in its directory: the `-wal` and `-shm` of SQLite, and `<file>-solid-engine-outbox`, the lock of the source. The simplest choice is the account of the application. Nobody else should have any right on this directory.

**4. Configuration.** The path is absolute, and the other settings of a source do not change:

```toml
[[outbox.sources]]
name = "orders"
kind = "sqlite"
path = "/srv/shop/storage/production.sqlite3"
channels = { mails = 5, bills = 6 }
```

`durability` has to be `"strict"`. Then [attach the source](README.md#installation), and start the server.

## What the application writes

The row is in the same transaction and in the same file as the business data. Two files that `ATTACH` brings together are not enough: a power cut can keep one and lose the other.

```sql
BEGIN IMMEDIATE;
INSERT INTO orders (id, total) VALUES (42, 99.90);
INSERT INTO solid_engine_outbox (channel, payload) VALUES ('mails', CAST('{"order": 42}' AS BLOB));
COMMIT;
```

- `payload` and `partition_key` are blobs: a text is refused. A payload has at most 16 MiB, whatever `limits.max_payload_bytes` says: SQLite writes the whole row again each time that its state changes.
- `id` is a blob of 16 bytes, random by default.
- `run_at` is a number of microseconds since 1970, in UTC. Tomorrow is `(unixepoch() + 86400) * 1000000`.

**Settings of its connections:**

- `synchronous` is `NORMAL`, the choice of Rails, or more. With `NORMAL`, a power cut can lose the last commits: the business data and the rows disappear together, and none of their jobs was admitted. The server puts on its disk what it has read before it uses it. **Never `OFF`**: a power cut can then damage the file.
- `locking_mode` is `NORMAL`, its default: with `EXCLUSIVE`, the server never has the file.
- a time to wait for the file, as always when a file has several writers. Recent versions of Rails ask again every millisecond. The pauses of SQLite itself (`busy_timeout`) grow up to 100 ms, and an unlucky transaction waits for much longer.
- SQLite 3.51.3, 3.50.7, 3.44.6 or later: the ones before have [a rare defect](https://www.sqlite.org/wal.html#walresetbug) that can damage a file with several connections. The server prints a warning when the file says so.

Short transactions matter more than elsewhere: one that stays open and has written keeps everybody away, the server included. After 10 seconds the server says that the file is busy, and tries again.

## Follow the rows

The statements are those of [README.md](README.md#follow-the-rows), without the schema. An identity is written `x'…'`, and read with `hex`:

```sql
SELECT state, refusal, count(*), min(run_at) AS oldest FROM solid_engine_outbox GROUP BY 1, 2 ORDER BY 1, 2;
SELECT hex(r.id), r.delivered_at FROM solid_engine_outbox r, solid_engine_outbox_source s WHERE r.state = 1 AND r.mark > s.finished;
UPDATE solid_engine_outbox SET state = 4 WHERE id = x'<identity of the row>' AND state = 0;
```

`keep_delivered` and `restore_horizon` delete the [old rows](README.md#old-rows) as elsewhere. The file keeps its size: SQLite uses the free pages again. The server never runs `VACUUM`.

A transaction that reads for a long time, a report for example, does not hold the deliveries back. But the file `-wal` grows until its end.

## Backups and restores

**The file alone is not a backup** while somebody uses it: its last commits are in the file `-wal`. These ones are, even while the application works:

```sql
VACUUM INTO '/backups/production.sqlite3';
```

or `.backup` in the shell of SQLite. The [rules for the data directory](README.md#backups) do not change.

To restore the file:

1. Stop the application and the server. Nobody uses the file any more.
2. Remove its files `-wal` and `-shm`: they belong to the former one. Then put the backup in its place.
3. Run these statements in it. A backup has lost the mode WAL, and the second one [declares the restore](README.md#after-a-restore):

```sql
PRAGMA journal_mode = WAL;
UPDATE solid_engine_outbox_source SET state = 3, link = randomblob(16);
```

4. Go on with the [command of the restore](README.md#after-a-restore), before the server starts.

When another file takes the place of the one that the server uses, it stops using it at once, and verifies the new one like any source that it opens. But the application can lose what it writes at this moment: this is why everybody stops first.

## Replace an engine

The lock of the source belongs to the process of the server, even suspended. As long as this process exists on this machine, no other engine can have the source: `--isolated` is refused.

## What it costs

On a laptop that had other work, with 4 processes of the application, a transaction that writes an order and a row, and an application that asks for the file every millisecond:

| Transactions per second | Half of them last at most | 99 % | A job is received, median |
|---|---|---|---|
| 20, without the server | 3.2 ms | 5.6 ms | |
| 20, with the server | 3.5 ms | 10 ms | 24 ms |
| 200, without the server | 2.8 ms | 7.2 ms | |
| 200, with the server | 3.7 ms | 15 ms | 44 ms |
| 1000, without the server | 1.3 ms | 7.6 ms | |
| 1000, with the server | 2.4 ms | 29 ms | 62 ms |

With the pauses of SQLite itself instead, 1 % of the transactions waited for more than 165 ms at 200 per second. One round of 8 seconds for each line: an order of magnitude, not a promise. The measure is `outbox_sqlite_perf.py`, in [`qualification/`](https://github.com/nicolasva/solid-engine/tree/main/qualification).

**A slow disk is felt more.** SQLite has one writer at a time, and each commit of the server waits for the disk while it is this writer. When other programs kept the disk of a virtual machine busy, at 200 transactions per second, 1 % of the transactions waited for more than 0.8 s without the server and 1.5 s with it; on the same machine at rest, 5 ms and 8 ms.

With nothing to deliver, the server reads the file every `poll_ms` and writes nothing.

## What was not studied

Litestream, LiteFS and any other tool that replicates the file; encrypted files (SQLCipher); two containers that share a volume of Docker Desktop; Windows.
