# A source in MariaDB

What [README.md](README.md) says of a source is true here too: the guarantees, the states of the rows, the commands, the restores. This page has what differs. **Experimental, like the rest**, and not in the version 1.5.0.

It is for MariaDB 10.11 or later, and was tested with 10.11, 11.4, 11.8 and 12.3. **MySQL is refused**: its tables and its locks are not the same.

## Installation

The option needs a C compiler, for the library that encrypts the connections:

```sh
cargo install solid-engine-server --features outbox-mariadb
```

**1. Tables.** The owner of the database runs [`sql/mariadb.sql`](sql/mariadb.sql) once, in the database of the application. The server never creates nor changes a table:

```sh
mariadb shop < mariadb.sql
```

**2. Accounts.** The application only inserts rows. The server has its own account, with a password and the rights that the end of the script gives, and none on the other tables: it prints a warning when it has more.

**3. Configuration.** The address of the database is in an environment variable, never in the file, and the tables are in the database that it names. The other settings of a source do not change:

```toml
[[outbox.sources]]
name = "orders"
kind = "mariadb"
url_env = "SOLID_OUTBOX_ORDERS_URL"
channels = { mails = 5, bills = 6 }
```

The address is `mariadb://account:password@localhost/shop`, or `mariadb://account:password@localhost/shop?socket=%2Frun%2Fmysqld%2Fmysqld.sock` for a Unix socket. Nothing else in it counts, and a character that an address reserves is written `%` and its code. The port is 3306 by default. Each source has its own variable.

`durability` has to be `"strict"`. Then [attach the source](README.md#installation), and start the server.

**On another machine**, the connection is encrypted and the certificate verified, [as elsewhere](README.md#a-database-on-another-machine): add `tls_ca` to the section of the source. Since the version 11.4, a server of MariaDB makes a certificate by itself when it has none: it has no authority that `tls_ca` could name, and is refused.

## What the database must keep

The server verifies these conditions when it opens the source, and refuses it otherwise:

- the connection goes to the server itself, not to a pooler such as ProxySQL or MaxScale;
- this server accepts writes, is not a replica of another one, and is not a node of Galera;
- `innodb_flush_log_at_trx_commit = 1`, its default, and `innodb_doublewrite` is on;
- **with a binary log, `sync_binlog = 1`. This is not its default**: after a power cut, MariaDB forgets the commits that its binary log has lost. `binlog_format` is `MIXED`, its default, or `ROW`;
- the tables of the outbox use InnoDB and are not partitioned.

The two settings of the disk are read again after each commit of the server: if somebody changes them while it works, it stops serving the source until they are back.

Nothing can verify that the disk has really written what it says. A failover to a replica, a repair by hand and `innodb_force_recovery` are [restores](README.md#backups-and-restores).

InnoDB shows a commit to everybody before the disk has it. The server only uses a row once its commit is on the disk, and makes a small commit of its own, in the column `waits`, when it cannot know.

## What the application writes

The row and the business data are in the same transaction, on the same connection, and both tables use InnoDB:

```sql
BEGIN;
INSERT INTO orders (id, total) VALUES (42, 99.90);
INSERT INTO solid_engine_outbox (channel, payload) VALUES ('mails', '{"order": 42}');
COMMIT;
```

- `id` has 16 bytes, random by default. A UUID is written `UNHEX(REPLACE('<uuid>', '-', ''))`.
- **`run_at` is in UTC**: `UTC_TIMESTAMP(6) + INTERVAL 1 DAY` for tomorrow. `NOW()` is the time of the session, and is wrong by some hours when its time zone is another one.
- A payload that is larger than `max_allowed_packet` cannot be delivered, and the source waits: keep this setting of MariaDB above `limits.max_payload_bytes`.
- Nobody else locks the rows for a long time. A transaction that only inserts holds nothing back. With `REPEATABLE READ`, the default of MariaDB, one that looks for rows to change or to lock holds back the insertions of everybody until its end: choose the rows by their identity, and keep it short.

## Follow the rows

The statements are those of [README.md](README.md#follow-the-rows), without the schema. An identity is written `X'…'`, and read with `HEX`:

```sql
SELECT state, refusal, COUNT(*), MIN(run_at) AS oldest FROM solid_engine_outbox GROUP BY 1, 2 ORDER BY 1, 2;
SELECT HEX(r.id), r.delivered_at FROM solid_engine_outbox r, solid_engine_outbox_source s WHERE r.state = 1 AND r.mark > s.finished;
UPDATE solid_engine_outbox SET state = 4 WHERE id = X'<identity of the row>' AND state = 0;
```

`keep_delivered` and `restore_horizon` delete the [old rows](README.md#old-rows) as elsewhere. There is no division by day. The file of the table keeps its size, and InnoDB uses the free room again.

## Backups and restores

`mariadb-backup`, `mariadb-dump --single-transaction`, and one of them followed by the binary log up to a moment, were tested. The [rules for the data directory](README.md#backups) do not change.

After any of them, before a server starts, [declare the restore](README.md#after-a-restore), then go on with its command:

```sql
UPDATE solid_engine_outbox_source SET state = 3, link = RANDOM_BYTES(16);
```

MariaDB can refuse a command because another session changes the same rows (`MariaDB 1213`): nothing was done in the source, and the command is given again.

## What it costs

In a Linux container on a laptop that had other work, without a binary log, with 4 connections of the application and a transaction that writes an order and a row. Lowest and highest of two rounds of 8 seconds:

| Transactions per second | Half of them last at most | 99 % | A job is received, median |
|---|---|---|---|
| 20, without the server | 2.0 to 2.8 ms | 9 to 20 ms | |
| 20, with the server | 1.5 to 1.7 ms | 5 to 7 ms | 10 to 12 ms |
| 200, without the server | 1.2 to 1.3 ms | 5 to 7 ms | |
| 200, with the server | 0.9 to 1.0 ms | 3 to 4 ms | 8 to 9 ms |

These times say that the server is not visible at these rates, not that it makes the application faster. **At 1000 per second this machine was full**: the application alone kept this rate, and only made 720 to 810 transactions per second beside the server. An order of magnitude, not a promise: the measure is `outbox_mariadb_perf.py`, in [`qualification/`](https://github.com/nicolasva/solid-engine/tree/main/qualification).

**A binary log costs more**, and the disk decides how much: each commit waits for it too, and two rounds of the same measure differed by up to ten times. In 15 minutes at 200 transactions per second, 1 % of the transactions of the application waited for more than one second. In shorter rounds, such pauses came without the server too, and were longer with it in two rounds of three. With `binlog_row_image = FULL`, its default, each change of state of a row writes its payload twice more in this log. When it cannot know that a row is on the disk, the server makes one more small commit.

**Many delivered rows slow the deliveries down** when the table is larger than the memory of InnoDB (`innodb_buffer_pool_size`, 128 MB by default). With one million of them, 600 MB, the server delivered 4,500 to 7,300 rows per second, and 17,000 with 1.5 GB of memory: see [the old rows](README.md#old-rows).

With nothing to deliver, the server reads the table every `poll_ms` and writes nothing.

**After a crash of MariaDB, never remove its binary log nor start without it**: it holds the end of the last transactions, and MariaDB does not start.

## What was not studied

Managed databases, a database at a real distance, Galera, a failover to a replica, `mariadb-dump` with other options, other engines than InnoDB, Windows. The accounts use the authentication of MariaDB by default, `mysql_native_password`: `ed25519`, `parsec`, `unix_socket` and the certificates of accounts do not work.
