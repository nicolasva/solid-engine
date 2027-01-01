# solid-engine-outbox

An application writes its jobs as rows of its own database, in the transaction of its business data. SolidEngine reads these rows and runs the jobs.

**Experimental: not qualified for production.** Its tests are long campaigns with synthetic data ([what they are](../../docs/VALIDATION.md#transactional-outbox-experimental)): no application uses it yet, and nobody but its author has reviewed it. Its tables, settings and commands can change in a later minor version. Three kinds of databases exist: PostgreSQL 15 to 19, which this page describes, and, after the version 1.5.0, [a SQLite file](SQLITE.md) on the machine of the server and [MariaDB](MARIADB.md). A source is attached, served whatever stops, released, given to another engine, and brought back into service after a restore. MySQL is refused. [A shop](../../examples/outbox-orders) shows it at work.

## What it guarantees

As long as the database and the engine keep what they have written ([what the database must keep](#what-the-database-must-keep)):

- a committed row gives one job, admitted once by the engine, whatever stops and whenever it stops: application, server, connection, database;
- a row that was rolled back gives none;
- a job starts only when its row durably says that it is delivered. A pending row has never been executed;
- a row that cannot be delivered stays in its table, with a reason. Nothing is dropped to make room.

When one of them comes back from a copy, the two sides do not have the same history any more. The server then closes the source, and none of its jobs starts before the command of an operator. After it, a job that may have been executed waits for a decision: none runs again by itself. [Some restores](#what-nothing-can-see) escape the server, and the procedures of this document avoid them.

It does not guarantee a single execution. Once admitted, a job runs *at least once*, like any job of SolidEngine: the effects of its worker have to be idempotent. The jobs have no order, whatever the order of the commits.

## Installation

The server is compiled with an option that the default build does not have. It needs a C compiler, for the library that encrypts the connections:

```sh
cargo install solid-engine-server --features outbox-postgres
```

**1. Tables.** The owner of the database runs [`sql/postgresql.sql`](sql/postgresql.sql) once, in the schema of the application. These three tables are one *source*. The server never creates nor changes a table.

**2. Accounts.** The application only inserts rows. The server has its own account, with the rights that the end of the script gives, and none on the other tables: it prints a warning when it has more.

**3. Configuration.** `durability` has to be `"strict"`. The address of the database is in an environment variable, never in the file:

```toml
[[outbox.sources]]
name = "orders"
kind = "postgresql"
url_env = "SOLID_OUTBOX_ORDERS_URL"
schema = "app"
channels = { mails = 5, bills = 6 }
```

**4. Attachment.** The server is stopped, and it has already used its data directory: with a new directory, start it once without this section, then stop it. Each command first says what it would do, and changes nothing without the identity that it asks to repeat:

```sh
solid-engine-server --config solid-engine.toml --outbox orders
solid-engine-server --config solid-engine.toml --outbox orders --attach
solid-engine-server --config solid-engine.toml --outbox orders --attach --confirm <identity>
```

**5. Start.** The server serves the source, and prints `source orders: open`.

An attached directory only starts with its source in the configuration, and solid-engine 1.4.2 or older refuses it. The way back is a [release](#release).

### A database on another machine

The connection is encrypted, and the certificate of the server is always verified: its authority, its dates, and the name or the IP that the address has. There is no setting for less. The configuration of the source gives the file of this authority, in PEM:

```toml
tls_ca = "/etc/solid-engine/database-authority.pem"
```

The server reads it when it starts. It has no revocation list, and presents no certificate of its own: its account has a password. `sslmode` can be left out of the address, and `sslmode=disable` is refused.

Without `tls_ca`, only a database of the same machine is accepted: a Unix socket, or a loopback address.

## What the database must keep

The guarantees are those of the commits of PostgreSQL. The server verifies the first three conditions each time that it opens the source, and refuses it otherwise. Nothing can verify the last two for you:

- the connection goes to the primary server, PostgreSQL 15 to 19, and not to a pooler: PgBouncer, for example, is refused in all its modes;
- `fsync` and `full_page_writes` are on;
- the tables of the outbox are ordinary ones: neither temporary nor `UNLOGGED`;
- `data_sync_retry` is off, its default, and the disk has really written what it says: no volatile write cache;
- a failover to a replica, `pg_resetwal` and a repair by hand are [restores](#backups-and-restores).

**`synchronous_commit`.** The session of the server always has it on. The one of the application is its own choice. With `off`, a crash of the database can lose its last commits: the business data and the rows disappear together. No job of these rows was admitted, because the server only uses a row whose commit is on the disk. The source stays open.

## What the application writes

The row and the business data are in the same transaction, on the same connection. Another connection, or a callback after the commit, gives no guarantee.

```sql
BEGIN;
INSERT INTO app.orders (id, total) VALUES (42, 99.90);
INSERT INTO app.solid_engine_outbox (channel, payload) VALUES ('mails', convert_to('{"order": 42}', 'UTF8'));
COMMIT;
```

| Column | By default | |
|---|---|---|
| `channel` | | a name of `channels` in the configuration |
| `payload` | | what the worker receives, at most `limits.max_payload_bytes` |
| `id` | random | identity of the job. An application that chooses it uses a UUID of version 4 or 7, only once. The numbers of a sequence do not suit: after a restore, a new row would have the identity of a former job |
| `partition_key`, `priority`, `max_attempts` | empty, 0, 0 | the same meaning as in a direct push |
| `run_at` | now | the job does not start before this date, on the clock of the server |

- Never change a committed row.
- The channels of a source are for its rows only: a direct push to them is refused.
- A transaction that stays open for a long time does not hold the other rows back.

### Make a row cost less

On a database at its limit, a row is a second write in each transaction. The number of round trips between the application and the database counts as much as the row:

- **Several rows in a transaction: insert them together**, with one `INSERT` of several rows.
- **One row: write it in the same statement as the business data** when the application can. This statement is a transaction by itself, without `BEGIN` nor `COMMIT`:

```sql
WITH placed AS (INSERT INTO app.orders (id, total) VALUES (42, 99.90) RETURNING id)
INSERT INTO app.solid_engine_outbox (channel, payload)
SELECT 'mails', convert_to(json_build_object('order', id)::text, 'UTF8') FROM placed;
```

- Use prepared statements.

| Transactions per second, 16 clients | PostgreSQL 15 | 17 | 19 |
|---|---|---|---|
| `BEGIN`, an order, `COMMIT` | 39,186 | 38,490 | 37,819 |
| the same, and a second order | -23 % | -21 % | -23 % |
| the same, and a row | -44 % | -45 % | -43 % |
| an order and a row in one statement | -23 % | -23 % | -23 % |
| `BEGIN`, ten orders, `COMMIT` | 10,536 | 10,410 | 10,370 |
| the same, and ten rows one by one | -67 % | -67 % | -66 % |
| the same, and ten rows together | -42 % | -42 % | -43 % |

This is the worst case: very small transactions that do nothing else, on a machine of 4 cores that also runs the clients, and without the server, which takes its own part of the database. Below the limit of the database, a row adds a fraction of a millisecond to its transaction. The measure is `outbox_perf.py --only parts`, in [`qualification/`](https://github.com/nicolasva/solid-engine/tree/main/qualification).

## Follow the rows

| `state` | | An operator can give it |
|---|---|---|
| 0 pending | not delivered, never executed | 4 |
| 1 delivered | the engine has the job. It does not say that the job has succeeded | |
| 2 blocked | refused for good, and `refusal` says why: 2 payload too large, 3 identity already used by another job, 4 unknown channel. The other rows go on | 0 or 4 |
| 3 uncertain | after a restore, or the loss of an engine: nobody knows whether the job was executed | 5 or 4 |
| 4 skipped | withdrawn by an operator | 5 |
| 5 again | to deliver like a pending row, whatever happened before | 4 |
| 6 dead | delivered, then given up by the engine: too many attempts, or refused by its worker | 5 or 4 |

The rows in each state:

```sql
SELECT state, refusal, count(*), min(run_at) AS oldest FROM app.solid_engine_outbox GROUP BY 1, 2 ORDER BY 1, 2;
```

The delivered rows whose job may still have to run. The server updates `finished` at most once every `checkpoint_ms` when there is nothing to deliver:

```sql
SELECT r.id, r.delivered_at FROM app.solid_engine_outbox r, app.solid_engine_outbox_source s WHERE r.state = 1 AND r.mark > s.finished;
```

The owner of the tables decides, and always names the state that the row has: if this changes nothing, the row has changed meanwhile. **Withdraw** a pending row. If it is delivered, the engine already has the job:

```sql
UPDATE app.solid_engine_outbox SET state = 4 WHERE id = '<identity of the row>' AND state = 0;
```

**Send again a blocked row**, once its cause has gone, for example with a larger `limits.max_payload_bytes`:

```sql
UPDATE app.solid_engine_outbox SET state = 0, refusal = NULL WHERE id = '<identity of the row>' AND state = 2;
```

**Run again** a dead, a skipped or an uncertain row. Its job keeps its identity, and may run for the second time:

```sql
UPDATE app.solid_engine_outbox SET state = 5 WHERE id = '<identity of the row>' AND state IN (3, 4, 6);
```

Never delete a row that is not delivered: the engine may hold its job. Never change the other table, except to [declare a restore](#after-a-restore).

## Old rows

Without a setting, no row is ever deleted. With these two ones, in the section of the source, the server deletes the delivered rows whose job has ended, by batches of 1000, without holding the deliveries back. Its account then needs the right to delete, which the end of the script gives:

```toml
keep_delivered = "30d"
restore_horizon = "14d"
```

`restore_horizon` is the age of the oldest copy of the data directory that could still be restored, and `keep_delivered` cannot be shorter. The rows of the last mark stay: they show that the table is complete.

**By day.** With many rows, dropping a table costs less than deleting them. [`sql/postgresql-partitions.sql`](sql/postgresql-partitions.sql) is optional, and divides an empty table by day. Its identities are UUIDs of version 7, for the application too if it chooses them. Every day, the owner of the database adds the next days and drops an old one. This function refuses a day that still has something to keep:

```sql
SELECT app.solid_engine_outbox_add_days(current_date, 7);
SELECT app.solid_engine_outbox_drop_partition('app.solid_engine_outbox_20270115', '30 days');
```

- **During a long transaction that reads the table, `pg_dump` for example, a day cannot be dropped.** The function gives up after 0.2 s (`canceling statement due to lock timeout`), and the insertions of the application wait during this time. Call it again once the transaction is over, not in a loop. An automatic `VACUUM` of this same day, or a disk so slow that a commit lasts longer than that, has the same effect.
- **One row that is blocked, uncertain, skipped or dead keeps its whole day.** Look for them before the end of the retention, with the query of [the states](#follow-the-rows).
- The more days are kept, the slower the server reads: about a week is a good choice, and a month already costs up to half of the speed of a backlog.

## Settings

| | By default | Limits | |
|---|---|---|---|
| `[outbox]` `checkpoint_ms` | 10000 | 100 to 3600000 | without any row to deliver, how long the database can ignore that jobs have started or ended. A shorter time makes more commits |
| `[outbox]` `look_ahead_ms` | 60000 | 0 to 86400000 | rows with a later date wait in the database |
| `name` | | letters, digits, `-`, `_` | for the commands and the messages |
| `kind` | | `postgresql`, `sqlite`, `mariadb` | [a SQLite file](SQLITE.md) has `path` instead of the three next ones, and [MariaDB](MARIADB.md) has no `schema` |
| `url_env` | | | environment variable with the address: `postgres://account:password@localhost/database`, or `host=/run/postgresql user=account dbname=database` |
| `tls_ca` | none | | authority of a [database on another machine](#a-database-on-another-machine) |
| `schema` | `public` | | schema of the tables |
| `channels` | | 0 to 65535 | names in the rows, channels of the engine. They only change between a release and an attachment |
| `batch` | 200 | 1 to 1000 | rows delivered together. The engine holds at most four batches that the database has not marked |
| `poll_ms` | 100 | 1 to 10000 | pause when there is nothing to deliver |
| `keep_delivered`, `restore_horizon` | none | 1 s to 65535 d | [old rows](#old-rows), with the unit `s`, `m`, `h` or `d` |

These values are choices, and none of them is a guarantee.

## Commands

The server is stopped. `--outbox orders` shows both sides of the source and changes nothing. The other commands say what they would do, and do nothing without `--confirm`. An interrupted one is given again: it goes on from where it was, or does everything again with `--reconcile both`. So is one that the database refuses because another session changes the same rows (`SQLSTATE 40P01`): nothing was done in the source. Until then, no job of the source starts. The table `solid_engine_outbox_log` keeps what they have done.

### Release

Another engine can then attach the source, and the rows that nobody has delivered wait for it.

1. Stop the inserts of the application, and wait until no row is pending and every job has ended: the second query above returns nothing.
2. Stop the server, then release the source. The first form says what is still to run, if there is anything:

```sh
solid-engine-server --config solid-engine.toml --outbox orders --release
solid-engine-server --config solid-engine.toml --outbox orders --release --confirm <identity>
```

3. Remove the source from the configuration. After the release of all its sources, the directory can become an ordinary one again, which solid-engine 1.4.2 or older can use:

```sh
solid-engine-server --config solid-engine.toml --outbox --remove-marker
solid-engine-server --config solid-engine.toml --outbox --remove-marker --confirm <storage.data_dir>
```

### Replace an engine

For an engine that is lost, or that must not come back. The command runs with the configuration of the new one. **The former engine has to be out first**, and there are two ways to say it:

```sh
solid-engine-server --config solid-engine.toml --outbox orders --attach --replace <former engine> --former-directory <its directory>
solid-engine-server --config solid-engine.toml --outbox orders --attach --replace <former engine> --isolated "its machine was destroyed"
```

- `--former-directory` proves it: no server uses this directory, and the command writes there that it will never serve the source again. Always prefer it.
- `--isolated` is only what you say. The command looks for the former engine for 30 seconds, and refuses if it sees it. If this engine still runs, it cannot deliver any row, but **the jobs that it has already released go on and can run twice**. Be sure that its machine is off, or cut from its workers too.

The pending rows go to the new engine. Those whose job the former one had, and that it has not finished, become uncertain.

Keep the former directory aside, and never start it again. To give the source back to an engine that was only isolated, replace the new one in the same way.

## What the server prints

Its lines begin with the name of the source, for example `source orders: open`, and none is repeated as long as nothing changes.

| Line | |
|---|---|
| `open` | the source is served |
| `… Trying again` | the database is away, or refuses. The server tries again after 0.1 s to 10 s. The jobs already delivered, the other sources and the direct channels go on. After a restart of the server, those of the source wait for the database |
| `… It requires a reconciliation, and none of its jobs starts before` | the two sides do not have the same history: see [After a restore](#after-a-restore) |
| `shard 0: … Its rows wait until the server restarts` | the engine can no longer write in the journal of this shard. The other shards go on |
| `a shard has failed, and the last mark is to verify: restart the server` | the connection has broken as well, at a bad moment: every row of the source waits for the restart |
| `outbox/COPY is there: …` | the directory is a copy, or its backup is not over |
| `a command was interrupted: …` | stop the server, and give the command again |
| `an order has given it to another engine: …` | this directory was replaced: stop this server |
| `its old rows stay for the moment: …` | the deletion of the old rows has failed, for example without the right to delete. The deliveries go on |
| `Warning: its account can read or change other tables …` | remove these rights |

No line has an address, a password nor the content of a row.

When the disk of the engine is full, the rows wait in the database, and the line of each shard gives its error. Make room, then restart the server: [DURABILITY.md](../../docs/DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10) says what to do if it refuses to start.

After a power cut, the engine can also refuse the end of a journal, and the same page says how to cut it. If this removes something that the engine had confirmed to the source, the source is closed and requires a reconciliation.

## Backups and restores

The rules of [DURABILITY.md](../../docs/DURABILITY.md#copies-clones-and-restored-backups) stay. A source adds these ones.

### Backups

- **Data directory.** Stop the server, create the empty file `outbox/COPY` in the directory, run `sync`, copy the whole directory, then remove this file from the original. With a server that runs, only an atomic snapshot of the volume is a backup, with the same file before and after it. A copy of a part of the directory is not a backup.
- **Database.** Its usual tools. The two backups do not have to be of the same moment.
- Never start a copy of the directory beside the original.

### After a restore

It is the same procedure for the database, for the data directory and for both.

1. Stop the server and its workers. If the source has changed its engine since the backup, stop **every server that has had it**: a restored database does not name them all, and a server that goes on finishes the jobs that it has released. One that starts again holds them, and does not open the source. Restore the side that has to be, whole.
2. Before any server starts, **declare the restore** in the source. A server that finds this declaration does not open the source, even if nothing else shows the restore:

```sql
SET search_path = app;
UPDATE solid_engine_outbox_source SET state = 3, link = gen_random_uuid();
```

3. Say what comes from a copy: `engine`, `source` or `both`. The command refuses what the other side disproves. If you are not sure, `both` is always right: it only puts more rows in doubt.

```sh
solid-engine-server --config solid-engine.toml --outbox orders --reconcile both
solid-engine-server --config solid-engine.toml --outbox orders --reconcile both --jobs-without-row drop --confirm <identity>
```

`--jobs-without-row` is only necessary if the command asks for it: the engine still has jobs whose row has disappeared from the restored database, and so has the transaction that wanted them. `drop` forgets them, `keep` runs them.

4. Start the server. The rows that nothing puts in doubt go on. The others are uncertain, and wait for you: compare them with the effects of their jobs, then decide, one by one or by a condition of your own, with [state 5 or 4](#follow-the-rows). Decisions that were taken before the command have to be taken again.

| What comes from a copy | Rows that become uncertain |
|---|---|
| engine | delivered, unless their job is known to have ended. The pending ones were never executed, and go on |
| source | pending, blocked or delivered in the copy, unless their job is known to have ended, or the engine still has it: this job goes on |
| both | the same, and nothing goes on: the jobs that the engine has are in doubt too |

A new engine that attaches a source without an owner cannot know that this database was restored: declare it too. If the restored source names a former engine, or none, the last one takes it back: its command says what to add.

### What nothing can see

Each mark that the engine writes in the source has a random link, and the file of the engine knows the last one and the one that it prepares. A restore that nobody declares is seen when these links do not agree. This is what happens when a server opens the source:

| What came back, without any declaration | |
|---|---|
| database alone | seen, if the engine had written in the source since the backup. Otherwise only the rows committed since then are lost, and none of their jobs has run |
| data directory alone, with `outbox/COPY` | seen, always |
| data directory alone, without it | seen, if the engine has written more than one mark in the source since the copy. **Otherwise not** |
| both, the data directory with `outbox/COPY` | seen, always |
| both, without it | seen, if more than one mark separates the two copies. **Otherwise not, however old they are** |
| one of the three tables alone | seen if its last mark does not agree with the others. **Otherwise not** |
| anything, declared before the first start | seen, always |

How long this lasts:

- **data directory alone:** with a database that answers, `checkpoint_ms` at most after the first job that has started or ended since the copy;
- **both sides:** no time limit. Two backups of the same night, while the source has nothing to do, have the same links. The jobs that ran after them have left no trace in either copy: no program can find them again.

Jobs of the copy can then run again in silence. The file `outbox/COPY` in every backup avoids the first two cases, and the declaration after every restore avoids them all. In the same way, nothing contradicts a false `--isolated`.

## Limits

- One engine for each source, one source for each set of tables. A source has one thread and one connection, and reads its table every `poll_ms`.
- Finished jobs count in `limits.max_jobs_per_shard` until the end of their retention. The rows of a full shard wait in the database.
- An uncertain row whose job the engine still holds keeps a place in its shard until the decision.
