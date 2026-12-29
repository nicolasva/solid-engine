# solid-engine-outbox

An application writes its jobs as rows of its own database, in the transaction of its business data. SolidEngine reads these rows and runs the jobs.

**Prototype: not published, not qualified for production.** What exists is the normal operation with PostgreSQL: attach a source, serve it whatever stops, release it. What does not exist yet: the way out after a restore ([Backups and restores](#backups-and-restores)), the replacement of a lost engine, the automatic deletion of old rows, a second run of a job, a database on another machine, MySQL and SQLite.

## What it guarantees

As long as the engine and the database keep what they have written, and neither of them comes back from a copy:

- a committed row gives one job, admitted once by the engine, whatever stops and whenever it stops: application, server, connection, database;
- a row that was rolled back gives none;
- a job starts only when its row durably says that it is delivered. A pending row has never been executed;
- a row that cannot be delivered stays in its table, with a reason. Nothing is dropped to make room.

It does not guarantee a single execution. Once admitted, a job runs *at least once*, like any job of SolidEngine: the effects of its worker have to be idempotent. The jobs have no order, whatever the order of the commits.

When the engine and the database do not have the same history, the server closes the source: none of its jobs starts.

## Installation

The server is compiled with an option that the default build does not have:

```sh
cargo build --release -p solid-engine-server --features outbox-postgres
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

- Keep `synchronous_commit = on`, the default of PostgreSQL, for these transactions. With `off`, a crash of the database can lose a commit that the server has already read. The job has not started, but the source is closed as after a restore.
- Never change a committed row.
- The channels of a source are for its rows only: a direct push to them is refused.

## Follow the rows

| `state` | |
|---|---|
| 0 pending | not delivered, never executed |
| 1 delivered | the engine has the job. It does not say that the job has succeeded |
| 2 blocked | refused for good, and `refusal` says why: 2 payload too large, 3 identity already used by another job, 4 unknown channel. The other rows go on |
| 4 skipped | withdrawn by an operator |
| 6 dead | delivered, then given up by the engine: too many attempts, or refused by its worker |

3 and 5 are for what does not exist yet. The rows in each state:

```sql
SELECT state, refusal, count(*), min(run_at) AS oldest FROM app.solid_engine_outbox GROUP BY 1, 2 ORDER BY 1, 2;
```

The delivered rows whose job may still have to run. The server updates `finished` at most once every `checkpoint_ms` when there is nothing to deliver:

```sql
SELECT r.id, r.delivered_at FROM app.solid_engine_outbox r, app.solid_engine_outbox_source s WHERE r.state = 1 AND r.mark > s.finished;
```

The owner of the tables can do three things. **Withdraw** a pending row. If this changes nothing, the engine already has the job:

```sql
UPDATE app.solid_engine_outbox SET state = 4 WHERE id = '<identity of the row>' AND state = 0;
```

**Send again a blocked row**, once its cause has gone, for example with a larger `limits.max_payload_bytes`:

```sql
UPDATE app.solid_engine_outbox SET state = 0, refusal = NULL WHERE id = '<identity of the row>' AND state = 2;
```

**Delete old rows.** Their jobs have ended, and the rows of the last mark have to stay: they show that the tables are complete. Keep the rows for longer than the age of the oldest copy of the data directory that could be restored:

```sql
DELETE FROM app.solid_engine_outbox r USING app.solid_engine_outbox_source s
WHERE r.state = 1 AND r.mark <= s.finished AND r.mark < s.last_mark AND r.delivered_at < now() - interval '7 days';
```

Never delete a pending or a skipped row, whose job the engine may hold, and never change the other table.

## Settings

| | By default | Limits | |
|---|---|---|---|
| `[outbox]` `checkpoint_ms` | 10000 | 100 to 3600000 | without any row to deliver, how long the database can ignore that jobs have started or ended. A shorter time makes more commits |
| `[outbox]` `look_ahead_ms` | 60000 | 0 to 86400000 | rows with a later date wait in the database |
| `name` | | letters, digits, `-`, `_` | for the commands and the messages |
| `kind` | | `postgresql` | |
| `url_env` | | | environment variable with the address: `postgres://account:password@localhost/database`, or `host=/run/postgresql user=account dbname=database` |
| `schema` | `public` | | schema of the tables |
| `channels` | | 0 to 65535 | names in the rows, channels of the engine. They only change between a release and an attachment |
| `batch` | 200 | 1 to 1000 | rows delivered together. The engine holds at most four batches that the database has not marked |
| `poll_ms` | 100 | 1 to 10000 | pause when there is nothing to deliver |

None of these values is a condition of the guarantees.

## Commands

The server is stopped. `--outbox orders` shows both sides of the source and changes nothing. `--attach` and `--release` do nothing without `--confirm`, and an interrupted one is given again: it goes on from where it was. Until then, no job of the source starts.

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

## What the server prints

Its lines begin with the name of the source, for example `source orders: open`, and none is repeated as long as nothing changes.

| Line | |
|---|---|
| `open` | the source is served |
| `… Trying again` | the database is away, or refuses. The server tries again after 0.1 s to 10 s. The jobs already delivered, the other sources and the direct channels go on |
| `… It requires a reconciliation, and none of its jobs starts before` | the two sides do not have the same history |
| `shard 0: … Its rows wait until the server restarts` | the engine can no longer write in the journal of this shard. The other shards go on |
| `a shard has failed, and the last mark is to verify: restart the server` | the connection has broken as well, at a bad moment: every row of the source waits for the restart |
| `outbox/COPY is there: …` | the directory is a copy, or its backup is not over |
| `a command was interrupted: …` | stop the server, and give the command again |
| `Warning: its account can read or change other tables …` | remove these rights |

No line has an address, a password nor the content of a row.

When the disk of the engine is full, the rows wait in the database, and the line of each shard gives its error. Make room, then restart the server: [DURABILITY.md](../../docs/DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10) says what to do if it refuses to start.

## Backups and restores

The rules of [DURABILITY.md](../../docs/DURABILITY.md#copies-clones-and-restored-backups) stay. A source adds these ones:

- **Data directory.** Stop the server, create the empty file `outbox/COPY` in the directory, run `sync`, copy the whole directory, then remove this file from the original. With a server that runs, only an atomic snapshot of the volume is a backup, with the same file before and after it.
- **Database.** Its usual tools.
- **After a restore of either side**, jobs have run that one side does not know. The server sees it and closes the source. **No command opens it again yet**: this is the reason why this prototype is not for production.
- A copy made without `outbox/COPY` can go unseen if the database has not changed since: its jobs would run again.
- Never start a copy of the directory beside the original.

## Limits

- The database is on the same machine, by a Unix socket or a loopback address: nothing here encrypts a connection.
- PostgreSQL 15 to 19, the primary server, with `fsync` and `full_page_writes`. The connection goes to the server itself: a pooler, PgBouncer for example, is refused in all its modes.
- One engine for each source, one source for each set of tables. A source has one thread and one connection, and reads its table every `poll_ms`.
- Finished jobs count in `limits.max_jobs_per_shard` until the end of their retention. The rows of a full shard wait in the database.
