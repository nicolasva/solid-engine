//! Sources in a PostgreSQL database, with the tables of `sql/postgresql.sql`.
//!
//! The driver gives the answer to a request once the server is ready for the next one: a statement that writes is then committed, and its commit is
//! on the disk of the server, since the session has `synchronous_commit`.
//!
//! The other sessions may not have it: a crash of the server can lose their last commits, which everybody has seen. A synchronous commit makes all
//! those before it durable. The reads of an opening and of a mark therefore belong to a transaction that writes, and nothing uses them before its
//! commit; a read alone asks the server how far its disk is, and makes a commit of its own if something is missing.

use crate::source::{
    Batch, Change, Control, Database, Date, Found, Known, Lost, Mark, Marked, Next, Old, Row,
    RowState, SourceState,
};
use crate::tls::explain;
use bytes::BytesMut;
use futures_util::future::{join3, try_join, try_join4};
use solid_engine_storage::outbox::name;
use std::error::Error as _;
use std::future::Future;
use std::net::IpAddr;
use std::path::Path;
use std::time::{Duration, Instant};
use tls::Tls;
use tokio::task::AbortHandle;
use tokio::time::{sleep, timeout};
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::types::{accepts, to_sql_checked, FromSql, IsNull, ToSql, Type};
use tokio_postgres::{Client, Config, Error, NoTls, Row as Columns, Statement};

mod tls;

/// How an operator says, in the source, that one side was restored.
pub const DECLARATION: &str =
    "UPDATE solid_engine_outbox_source SET state = 3, link = gen_random_uuid()";
/// Version of the tables.
const FORMAT: i16 = 1;
/// The oldest server that is qualified.
const OLDEST: i32 = 15;
/// Limits of the waits, for a connection and for an answer. The server has shorter ones for its own work.
const CONNECT: Duration = Duration::from_secs(10);
const ANSWER: Duration = Duration::from_secs(30);
/// The same, for a command that reads or changes all the rows of a source, in seconds.
const LONG: u64 = 3600;
/// Identifiers in one request of an opening or of a command.
const PAGE: usize = 10_000;

/// Settings of the session. They are a part of the connection itself: a pooler, which shares its connections, refuses them or forgets them.
const SETTINGS: [(&str, &str); 10] = [
    ("search_path", "pg_catalog"),
    ("default_transaction_isolation", "read committed"),
    ("synchronous_commit", "on"),
    // A row that a policy hides would look like a lost one.
    ("row_security", "off"),
    ("lock_timeout", "10s"),
    ("statement_timeout", "20s"),
    ("idle_in_transaction_session_timeout", "30s"),
    ("client_min_messages", "error"),
    ("jit", "off"),
    // The next rows are read in the order of an index. Without this, a planner that expects few of them reads and sorts them all for each page.
    ("enable_sort", "off"),
];

/// Reasons to refuse a server, in the order of `UNFIT`.
const REASONS: [&str; 4] = [
    "this server is a replica, or this account can only read",
    "without fsync and full_page_writes, this server can lose what it has committed",
    "something changes the settings of the session: the connection must go to the server itself, not to a pooler",
    "the three tables of the outbox are not in this schema, or one of them, or a partition, is not an ordinary permanent table",
];
const UNFIT: &str = "
SELECT current_setting('server_version_num')::integer / 10000, ARRAY[
  pg_is_in_recovery() OR current_setting('transaction_read_only')::boolean,
  NOT (current_setting('fsync')::boolean AND current_setting('full_page_writes')::boolean),
  EXISTS (SELECT FROM unnest($1::text[], $2::text[]) AS s (name, value) WHERE current_setting(name) <> value),
  3 > (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $3 AND c.relpersistence = 'p'
    AND c.relname IN ('solid_engine_outbox_source', 'solid_engine_outbox', 'solid_engine_outbox_log')
    AND CASE c.relkind WHEN 'r' THEN NOT EXISTS (SELECT FROM pg_inherits WHERE inhparent = c.oid)
      WHEN 'p' THEN c.relname = 'solid_engine_outbox' AND NOT EXISTS (SELECT FROM pg_partition_tree(c.oid) t JOIN pg_class l ON l.oid = t.relid
        WHERE t.isleaf AND (l.relkind <> 'r' OR l.relpersistence <> 'p'))
      ELSE false END)
]";

// In the next statements, `@` is the schema of the tables.

const CONTROL: &str = "
SELECT source_id, state, coalesce(engine_id, '00000000-0000-0000-0000-000000000000'), link, marks, last_mark, last_count::bigint, finished
FROM @solid_engine_outbox_source FOR UPDATE";

/// Most reads ask for no row. If the planner sees an empty array, any index looks free, and it can choose to read a large one whole. So it never
/// sees the array, here and in the next statements: a query gives it.
const KNOWN: &str = "
SELECT c.link, r.id, r.state, coalesce(r.mark, 0), r.run_at
FROM @solid_engine_outbox_source c LEFT JOIN @solid_engine_outbox r ON r.id = ANY (ARRAY(SELECT unnest($1::uuid[])))";

/// The rows to deliver after a place, as many as `$4` and `$5` bytes allow. `found` counts those that only the bytes leave out.
const PENDING: &str = "
SELECT id, channel, partition_key, CASE WHEN fits THEN payload END, priority::integer, max_attempts, run_at, found, state = 5 FROM (
  SELECT *, count(*) OVER () AS found, row_number() OVER w AS place, sum(CASE WHEN fits THEN octet_length(payload) ELSE 0 END) OVER w AS bytes
  FROM (
    SELECT id, channel, partition_key, payload, priority, max_attempts, run_at, state, octet_length(payload) <= $6::bigint AS fits
    FROM @solid_engine_outbox WHERE state IN (0, 5) AND (run_at, id) > ($1, $2) AND run_at <= $3 ORDER BY run_at, id LIMIT $4
  ) p WINDOW w AS (ORDER BY run_at, id)
) p WHERE place = 1 OR bytes <= $5::bigint ORDER BY run_at, id";

/// One statement, so one transaction: nothing happens without the expected link. `s` locks the control row, `l` the rows that no other transaction
/// has, and says their last state. `d` delivers those that are held, `b` blocks the refused ones, `e` tells the dead jobs, `c` ends with the control
/// row. A job that dies has never finished: a dead one whose row says so died in a former life, that a restored engine brings back.
/// The updates find their rows with one array each. With a join, the planner can compare every row with the whole batch.
const MARK: &str = "
WITH s AS MATERIALIZED (
  SELECT source_id, marks + 1 AS mark, finished FROM @solid_engine_outbox_source WHERE link = $1 AND state = 1 AND engine_id = $2 FOR UPDATE
), l AS MATERIALIZED (
  SELECT r.id, r.state, r.mark > s.finished AS runs FROM @solid_engine_outbox r, s
  WHERE r.id = ANY (ARRAY(SELECT unnest($5::uuid[] || $6::uuid[] || $8::uuid[])))
  FOR NO KEY UPDATE OF r SKIP LOCKED
), d AS (
  UPDATE @solid_engine_outbox r SET state = 1, mark = s.mark, delivered_at = now() FROM s
  WHERE r.id = ANY (ARRAY(SELECT id FROM l WHERE state IN (0, 5) AND id = ANY ($5))) RETURNING r.id, r.run_at
), b AS (
  UPDATE @solid_engine_outbox r SET state = 2, refusal = ($7::smallint[])[array_position($6, r.id)]
  WHERE r.id = ANY (ARRAY(SELECT id FROM l WHERE state IN (0, 5) AND id = ANY ($6)))
), e AS (
  UPDATE @solid_engine_outbox r SET state = 6 WHERE r.id = ANY (ARRAY(SELECT id FROM l WHERE state = 1 AND runs AND id = ANY ($8)))
), n AS (
  SELECT count(*)::integer AS rows, coalesce(array_agg(id), '{}') AS ids, coalesce(array_agg(run_at), '{}') AS dates FROM d
), c AS (
  UPDATE @solid_engine_outbox_source c SET link = $3, marks = s.mark, finished = greatest(c.finished, $4), marked_at = now(),
    last_mark = CASE WHEN n.rows > 0 THEN s.mark ELSE c.last_mark END, last_count = CASE WHEN n.rows > 0 THEN n.rows ELSE c.last_count END
  FROM s, n WHERE c.source_id = s.source_id
)
SELECT s.mark, n.ids, n.dates, ARRAY(SELECT id FROM l WHERE id = ANY ($6)), ARRAY(
  SELECT x.id FROM unnest($8) AS x (id) WHERE EXISTS (SELECT FROM l WHERE l.id = x.id AND l.state <> 0)
    OR NOT EXISTS (SELECT FROM @solid_engine_outbox r WHERE r.id = x.id)
)
FROM s, n";

/// `l`: the next delivered rows whose jobs have ended, `k`: the old ones among them, unless another transaction has them. The first number is the
/// mark of the first one that stays, or the last one. Whatever the planner knows of the table, this form only reads these rows: the limit comes
/// before the last mark, the identities are in arrays, and the session does not sort.
const CLEAN: &str = "
WITH l AS MATERIALIZED (
  SELECT id, mark, delivered_at < now() - $4 * interval '1 second' AS old
  FROM (SELECT id, mark, delivered_at FROM @solid_engine_outbox WHERE state = 1 AND mark >= $2 ORDER BY mark LIMIT $3) r
  WHERE mark <= (SELECT least(finished, last_mark - 1) FROM @solid_engine_outbox_source WHERE link = $1)
), k AS (
  SELECT id FROM @solid_engine_outbox WHERE id = ANY (ARRAY(SELECT id FROM l WHERE old)) AND state = 1 FOR UPDATE SKIP LOCKED
), d AS (
  DELETE FROM @solid_engine_outbox WHERE id = ANY (ARRAY(SELECT id FROM k)) RETURNING id
)
SELECT coalesce(min(l.mark) FILTER (WHERE d.id IS NULL), max(l.mark), $2), count(*) = $3 AND count(d.id) > 0 FROM l LEFT JOIN d ON d.id = l.id";
/// A crash of the server can bring these rows back: nothing has to wait for its disk.
const BEGIN_CLEAN: &str =
    "BEGIN; SET LOCAL synchronous_commit = off; SET LOCAL statement_timeout = '2s'";

/// True if the disk has everything that the former statements have seen: the record of a commit comes before anybody sees it.
const DURABLE: &str = "SELECT pg_current_wal_flush_lsn() >= pg_current_wal_insert_lsn()";
/// It changes nothing. A lock has a record in the journal of the server, so the end of its transaction waits for the disk.
const COMMIT: &str = "SELECT FROM @solid_engine_outbox_source FOR UPDATE";

/// Tables of the others that the account can read or change. The server needs none of them.
const OTHERS: &str = "
SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
  AND c.relname NOT IN ('solid_engine_outbox_source', 'solid_engine_outbox', 'solid_engine_outbox_log')
  AND (has_any_column_privilege(c.oid, 'SELECT, INSERT, UPDATE') OR has_table_privilege(c.oid, 'DELETE, TRUNCATE'))";

/// The lock of the source, whose key has 64 bits, and whether a session has it.
const LOCK: &str = "SELECT pg_try_advisory_lock($1)";
const IS_LOCKED: &str = "
SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND granted AND objsubid = 1
  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND classid = ($1::bigint >> 32 & 4294967295)::oid AND objid = ($1::bigint & 4294967295)::oid)";

/// Rows without any job in the engine of a command, which may have been executed or lost (see `Lost`).
const LOST: &str = "id <> ALL ($1) AND CASE state WHEN 1 THEN mark > $2 OR mark BETWEEN $3 AND $4 ELSE $5 AND state IN (0, 2, 5) END";

/// The commands change the owner and the link together, and say it in the log. `$1` is the link that they have found.
const CHANGE: &str = "
WITH s AS (
  UPDATE @solid_engine_outbox_source SET state = 1, engine_id = $3, link = $4, marks = $5, last_mark = $5, last_count = $6
  WHERE link = $1 AND engine_id IS NOT DISTINCT FROM $2 RETURNING engine_id
)
INSERT INTO @solid_engine_outbox_log (action, engine_id, former_engine_id, statement, details) SELECT $7, engine_id, $2, $8, $9 FROM s";
const RELEASE: &str = "
WITH s AS (
  UPDATE @solid_engine_outbox_source SET state = 2, engine_id = NULL, link = $3, finished = marks WHERE link = $1 AND engine_id = $2 RETURNING link
)
INSERT INTO @solid_engine_outbox_log (action, former_engine_id) SELECT 'release', $2 FROM s";
const TELL: &str = "
UPDATE @solid_engine_outbox SET state = 6 WHERE state = 1 AND id = ANY ($1) AND mark > (SELECT finished FROM @solid_engine_outbox_source)";

/// Address and account of a database. Nothing of it is ever a part of an error.
#[derive(Clone)]
pub struct Address {
    config: Config,
    /// Without it, the connection is clear, and stays on this machine.
    tls: Option<Tls>,
}

/// Session with the database of a source, for a relay or a command. It has the lock of this source.
pub struct Session {
    /// Identity of the source.
    pub source: u128,
    client: Client,
    /// Schema of the tables, as the statements write it.
    schema: String,
    known: Statement,
    pending: Statement,
    mark: Statement,
    durable: Statement,
    commit: Statement,
    clean: Statement,
    /// Link that `look` has found.
    found: u128,
    /// Carries the messages of the client.
    _connection: Connection,
}

struct Connection(AbortHandle);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Session {
    /// `patience`: how long another session can keep the lock of this source. The server sees the end of a session a little later than its client.
    pub async fn open(address: &Address, schema: &str, patience: Duration) -> Result<Self, String> {
        let (client, connection) = within(CONNECT, "connection", address.connect()).await?;
        let start = Self::start(client, connection, schema, patience);
        within(ANSWER, "opening", start).await
    }

    async fn start(
        client: Client,
        connection: Connection,
        schema: &str,
        patience: Duration,
    ) -> Result<Self, Failure> {
        let (names, values): (Vec<&str>, Vec<&str>) = SETTINGS.into_iter().unzip();
        let server = client.query_one(UNFIT, &[&names, &values, &schema]).await?;
        let version: i32 = server.try_get(0)?;
        if version < OLDEST {
            return Err(format!("PostgreSQL {version} is too old, {OLDEST} is needed").into());
        }
        let unfit: Vec<bool> = server.try_get(1)?;
        if let Some(reason) = unfit.iter().position(|unfit| *unfit) {
            return Err(REASONS[reason].into());
        }

        let schema = format!("\"{}\".", schema.replace('"', "\"\""));
        let named = |text: &str| text.replace('@', &schema);
        let control = named("SELECT source_id, format, engine_id FROM @solid_engine_outbox_source");
        let control = client.query_opt(&control, &[]).await?.ok_or(NO_CONTROL)?;
        let format: i16 = control.try_get(1)?;
        if format != FORMAT {
            return Err(format!("its tables have the version {format}, not {FORMAT}").into());
        }
        let Id(source) = control.try_get(0)?;
        let limit = Instant::now() + patience;
        loop {
            let lock = client.query_one(LOCK, &[&(source as i64)]).await?;
            if lock.try_get(0)? {
                break;
            }
            if Instant::now() >= limit {
                let owner: Option<Id> = control.try_get(2)?;
                let owner =
                    owner.map(|Id(id)| format!(", which belongs to the engine {}", name(id)));
                let owner = owner.unwrap_or_default();
                return Err(format!("another session has the lock of this source{owner}").into());
            }
            sleep(Duration::from_millis(50)).await;
        }
        Ok(Self {
            source,
            known: client.prepare(&named(KNOWN)).await?,
            pending: client.prepare(&named(PENDING)).await?,
            mark: client.prepare(&named(MARK)).await?,
            durable: client.prepare(DURABLE).await?,
            commit: client.prepare(&named(COMMIT)).await?,
            clean: client.prepare(&named(CLEAN)).await?,
            found: 0,
            schema,
            client,
            _connection: connection,
        })
    }

    fn named(&self, text: &str) -> String {
        text.replace('@', &self.schema)
    }

    async fn find(&self, ids: &[u128]) -> Result<Found, Failure> {
        let client = &self.client;
        client.batch_execute("BEGIN").await?;
        let control = client.query_opt(&self.named(CONTROL), &[]).await?;
        let control = read_control(&control.ok_or(NO_CONTROL)?)?;
        // The former statement has waited for the last transaction of any other relay: the next ones see it.
        let count =
            self.named("SELECT count(*) FROM @solid_engine_outbox WHERE mark = $1 AND mark > 0");
        let last_mark = control.last_mark as i64;
        let last_rows = number(&client.query_one(&count, &[&last_mark]).await?, 0)?;
        let known = client.query(&self.known, &[&wire(ids)]).await?;
        Ok(Found {
            control,
            last_rows,
            known: read_known(&known)?,
        })
    }

    async fn next(&self, next: &Next) -> Result<Batch, Failure> {
        let ids = wire(&next.known);
        let ((date, id), limits) = (next.after, [next.rows, next.bytes, next.payload]);
        let (date, id, until) = (Moment(date), Id(id), Moment(next.until));
        let [rows, bytes, payload] = limits.map(|n| n as i64);
        let (known, rows) = try_join(
            self.client.query(&self.known, &[&ids]),
            self.client.query(
                &self.pending,
                &[&date, &id, &until, &rows, &bytes, &payload],
            ),
        )
        .await?;
        let Id(link) = known.first().ok_or(NO_CONTROL)?.try_get(0)?;
        let found = rows.first().map_or(Ok(0), |row| number(row, 7))?;
        let rows: Vec<Row> = rows.iter().map(read_row).collect::<Result<_, _>>()?;
        Ok(Batch {
            link,
            known: read_known(&known)?,
            end: rows.len() < next.rows && rows.len() as u64 == found,
            rows,
        })
    }

    async fn read_durably(&self, next: &Next) -> Result<Batch, Failure> {
        let durable = async {
            let answer = self.client.query_one(&self.durable, &[]).await?;
            Ok(answer.try_get::<_, bool>(0)?)
        };
        // In this order: the disk is asked after what the reads have seen.
        let (batch, durable) = try_join(self.next(next), durable).await?;
        if !durable && !(batch.known.is_empty() && batch.rows.is_empty()) {
            self.client.execute(&self.commit, &[]).await?;
        }
        Ok(batch)
    }

    async fn write(&self, mark: &Mark<'_>) -> Result<Option<Marked>, Failure> {
        let refused = mark.refused.iter().map(|(id, why)| (Id(*id), *why as i16));
        let (refused, codes): (Vec<Id>, Vec<i16>) = refused.unzip();
        let (expected, engine, link) = (Id(mark.expected), Id(mark.engine), Id(mark.link));
        let (finished, held, dead) = (mark.finished as i64, wire(mark.held), wire(mark.dead));
        let values: [&(dyn ToSql + Sync); 8] = [
            &expected, &engine, &link, &finished, &held, &refused, &codes, &dead,
        ];
        let Some(row) = self.client.query_opt(&self.mark, &values).await? else {
            return Ok(None);
        };
        let ids = |column| -> Result<Vec<u128>, Failure> {
            let ids: Vec<Id> = row.try_get(column)?;
            Ok(ids.into_iter().map(|Id(id)| id).collect())
        };
        let dates: Vec<Moment> = row.try_get(2)?;
        let dates = dates.into_iter().map(|Moment(date)| date);
        Ok(Some(Marked {
            marks: number(&row, 0)?,
            delivered: ids(1)?.into_iter().zip(dates).collect(),
            blocked: ids(3)?,
            told: ids(4)?,
        }))
    }
}

impl Session {
    /// Something that the owner of the database should change, if there is anything.
    pub async fn warning(&self) -> Result<Option<String>, String> {
        let others = async { number(&self.client.query_one(OTHERS, &[]).await?, 0) };
        let others = within(ANSWER, "rights", others).await?;
        Ok((others > 0).then(|| {
            format!("Warning: its account can read or change other tables ({others}), and the server needs none of them")
        }))
    }
}

/// For the commands only.
impl Session {
    /// `look`, without its transaction: a command can last. Its lock keeps every relay away.
    pub async fn examine(&mut self, ids: &[u128]) -> Result<Found, String> {
        let found = self.look(ids).await?;
        // The lock of the control row makes it wait for the disk, which then has everything that was read.
        let commit = async { Ok(self.client.batch_execute("COMMIT").await?) };
        within(ANSWER, "opening", commit).await?;
        Ok(found)
    }

    /// Gives the lock of the source back for this time, then takes it again. Fails if another session has had it, or has changed the link: the
    /// former engine still runs. A success proves nothing: this engine may only be cut from the source for a while.
    pub async fn observe(&mut self, time: Duration) -> Result<(), String> {
        const RUNS: &str = "the former engine still serves the source";
        let (key, found) = (self.source as i64, Id(self.found));
        let observe = async {
            let client = &self.client;
            client
                .query_one("SELECT pg_advisory_unlock($1)", &[&key])
                .await?;
            let limit = Instant::now() + time;
            while Instant::now() < limit {
                if client.query_one(IS_LOCKED, &[&key]).await?.try_get(0)? {
                    return Err(RUNS.into());
                }
                sleep(Duration::from_millis(100)).await;
            }
            let link = self.named("SELECT link = $1 FROM @solid_engine_outbox_source");
            let lock: bool = client.query_one(LOCK, &[&key]).await?.try_get(0)?;
            let same: bool = client.query_one(&link, &[&found]).await?.try_get(0)?;
            match lock && same {
                true => Ok(()),
                false => Err(RUNS.into()),
            }
        };
        within(time + ANSWER, "observation", observe).await
    }

    /// Number of rows in each state, in the order of the states.
    pub async fn count(&self) -> Result<Vec<(RowState, u64)>, String> {
        let text = "SELECT state, count(*) FROM @solid_engine_outbox GROUP BY state";
        let count = async {
            let rows = self.client.query(&self.named(text), &[]).await?;
            let read = |row: &Columns| {
                let state = RowState::read(row.try_get(0)?).ok_or(NO_STATE)?;
                Ok((state, number(row, 1)?))
            };
            let mut rows = rows.iter().map(read).collect::<Result<Vec<_>, Failure>>()?;
            rows.sort_unstable_by_key(|(state, _)| *state as u8);
            Ok(rows)
        };
        self.transaction("count", count).await
    }

    /// Number of rows that `Change::lost` describes.
    pub async fn count_lost(&self, change: &Change) -> Result<u64, String> {
        let text = format!("SELECT count(*) FROM @solid_engine_outbox WHERE {LOST}");
        let count = async {
            let lost = LostValues::new(change);
            number(
                &self
                    .client
                    .query_one(&self.named(&text), &lost.values())
                    .await?,
                0,
            )
        };
        self.transaction("count", count).await
    }

    /// Takes the source from its engine, whose jobs have all ended. `dead`: those that are dead.
    pub async fn release(&mut self, engine: u128, link: u128, dead: &[u128]) -> Result<(), String> {
        let release = async {
            for some in dead.chunks(PAGE) {
                self.client
                    .execute(&self.named(TELL), &[&wire(some)])
                    .await?;
            }
            let (found, engine, link) = (Id(self.found), Id(engine), Id(link));
            let values: [&(dyn ToSql + Sync); 3] = [&found, &engine, &link];
            self.replace_link(RELEASE, &values).await
        };
        self.transaction("release", release).await
    }

    async fn replace_link(
        &self,
        text: &str,
        values: &[&(dyn ToSql + Sync)],
    ) -> Result<(), Failure> {
        match self.client.execute(&self.named(text), values).await? {
            1 => Ok(()),
            _ => Err("its link has changed".into()),
        }
    }

    /// A transaction that can last. It ends with the session if something fails.
    async fn transaction<T>(
        &self,
        what: &str,
        work: impl Future<Output = Result<T, Failure>>,
    ) -> Result<T, String> {
        let all = async {
            let begin = format!("BEGIN; SET LOCAL statement_timeout = '{LONG}s'");
            self.client.batch_execute(&begin).await?;
            let done = work.await?;
            self.client.batch_execute("COMMIT").await?;
            Ok(done)
        };
        within(Duration::from_secs(LONG + 10), what, all).await
    }

    async fn rewrite(&self, change: &Change) -> Result<(), Failure> {
        let client = &self.client;
        let lost = LostValues::new(change);
        let text = format!("UPDATE @solid_engine_outbox SET state = 3 WHERE {LOST}");
        let mut uncertain = client.execute(&self.named(&text), &lost.values()).await?;
        let text = "UPDATE @solid_engine_outbox SET state = 3 WHERE state <> 3 AND id = ANY ($1)";
        for some in change.uncertain.chunks(PAGE) {
            uncertain += client.execute(&self.named(text), &[&wire(some)]).await?;
        }
        let marks = change.marks as i64;
        let text = "UPDATE @solid_engine_outbox SET state = 1, mark = $1, delivered_at = now() WHERE id = ANY ($2)";
        let mut delivered = 0;
        for some in change.delivered.chunks(PAGE) {
            delivered += client
                .execute(&self.named(text), &[&marks, &wire(some)])
                .await?;
        }
        let former = (change.former != 0).then_some(Id(change.former));
        let count = delivered as i32;
        let details = format!("rows uncertain: {uncertain}, rows whose job goes on: {delivered}");
        let (found, engine, link) = (Id(self.found), Id(change.engine), Id(change.link));
        let values: [&(dyn ToSql + Sync); 9] = [
            &found,
            &former,
            &engine,
            &link,
            &marks,
            &count,
            &change.action,
            &change.statement,
            &details,
        ];
        self.replace_link(CHANGE, &values).await
    }
}

/// Values of `LOST`.
struct LostValues(Vec<Id>, [i64; 3], bool);

impl LostValues {
    fn new(change: &Change) -> Self {
        let Lost {
            waiting,
            above,
            between: (first, last),
        } = change.lost;
        let marks = [above, first, last].map(|n| n as i64);
        Self(wire(&change.jobs), marks, waiting)
    }

    fn values(&self) -> [&(dyn ToSql + Sync); 5] {
        let Self(jobs, [above, first, last], waiting) = self;
        [jobs, above, first, last, waiting]
    }
}

impl Database for Session {
    async fn look(&mut self, ids: &[u128]) -> Result<Found, String> {
        let (first, others) = ids.split_at(ids.len().min(PAGE));
        let mut found = within(ANSWER, "opening", self.find(first)).await?;
        for some in others.chunks(PAGE) {
            let known =
                async { read_known(&self.client.query(&self.known, &[&wire(some)]).await?) };
            found.known.extend(within(ANSWER, "opening", known).await?);
        }
        self.found = found.control.link;
        Ok(found)
    }

    async fn take(&mut self, link: u128) -> Result<(), String> {
        let take = async {
            let text = "UPDATE @solid_engine_outbox_source SET link = $1 WHERE link = $2";
            let (text, link, found) = (self.named(text), Id(link), Id(self.found));
            match self.client.execute(&text, &[&link, &found]).await? {
                1 => Ok(self.client.batch_execute("COMMIT").await?),
                _ => Err("its link has changed".into()),
            }
        };
        within(ANSWER, "opening", take).await
    }

    async fn read(&mut self, next: &Next) -> Result<Batch, String> {
        within(ANSWER, "read", self.read_durably(next)).await
    }

    async fn mark(
        &mut self,
        mark: &Mark<'_>,
        next: &Next,
    ) -> Result<Option<(Marked, Batch)>, String> {
        let say = async |text| Ok(self.client.batch_execute(text).await?);
        // They leave together, in this order. Without the expected link, the transaction writes nothing: what it has read is not used.
        let all = try_join4(
            say("BEGIN"),
            self.write(mark),
            self.next(next),
            say("COMMIT"),
        );
        let ((), marked, batch, ()) = within(ANSWER, "mark", all).await?;
        Ok(marked.map(|marked| (marked, batch)))
    }

    async fn clean(&mut self, old: &Old) -> Result<(u64, bool), String> {
        let (from, rows) = (old.from as i64, old.rows as i64);
        let seconds = old.keep.as_secs_f64();
        let say = async |text| Ok(self.client.batch_execute(text).await?);
        let clean = async {
            let values: [&(dyn ToSql + Sync); 4] = [&Id(old.link), &from, &rows, &seconds];
            let row = self.client.query_one(&self.clean, &values).await?;
            Ok((number(&row, 0)?, row.try_get(1)?))
        };
        // The end of the transaction leaves with the rest: a statement that fails does not leave it open.
        let (begin, clean, end) = within(ANSWER, "old rows", async {
            Ok(join3(say(BEGIN_CLEAN), clean, say("COMMIT")).await)
        })
        .await?;
        begin.and(end).and(clean).map_err(|Failure(why)| why)
    }

    async fn change(&mut self, change: &Change) -> Result<(), String> {
        self.transaction(change.action, self.rewrite(change)).await
    }
}

impl Address {
    /// This environment variable has it.
    pub fn of(variable: &str, authority: Option<&Path>) -> Result<Self, String> {
        let url = std::env::var(variable);
        let url = url.map_err(|_| format!("the environment variable {variable} has no address"))?;
        Self::read(&url, authority).map_err(|e| format!("{variable}: {e}"))
    }

    /// `authority`: the one of the certificate of the server. A database on another machine needs it.
    pub fn read(url: &str, authority: Option<&Path>) -> Result<Self, String> {
        let config = url.parse::<Config>();
        let mut config =
            config.map_err(|_| "its address is not the one of a PostgreSQL database")?;
        let is_here = |host: &Host| match host {
            Host::Unix(_) => true,
            Host::Tcp(name) if name == "localhost" => true,
            Host::Tcp(name) => name.parse().is_ok_and(|ip: IpAddr| ip.is_loopback()),
        };
        let (hosts, addresses) = (config.get_hosts(), config.get_hostaddrs());
        if hosts.is_empty() && addresses.is_empty() {
            return Err("its address has no host".into());
        }
        let is_here = hosts.iter().all(is_here) && addresses.iter().all(IpAddr::is_loopback);
        let (is_unix, mode) = (|h: &Host| matches!(h, Host::Unix(_)), config.get_ssl_mode());
        let tls = match authority {
            Some(_) if mode == SslMode::Disable => {
                return Err("its address refuses the encryption that tls_ca asks for".into());
            }
            Some(_) if hosts.is_empty() || hosts.iter().any(is_unix) => {
                return Err("tls_ca is for a host with a name, which its certificate has".into());
            }
            Some(authority) => {
                let tls = Tls::new(authority).map_err(|e| format!("tls_ca: {e}"))?;
                config.ssl_mode(SslMode::Require);
                Some(tls)
            }
            None if is_here && mode != SslMode::Require => None,
            None => {
                let why = "the connection has to be encrypted, and tls_ca must be the file of the authority of its certificate";
                return Err(why.into());
            }
        };
        let mut options = config.get_options().unwrap_or_default().to_owned();
        for (name, value) in SETTINGS {
            options += &format!(" -c {name}={}", value.replace(' ', "\\ "));
        }
        // The server sees that the machine of a relay has disappeared, and frees its lock. The last one is for an answer that was on its way: Linux
        // does not send the others meanwhile, and would wait for a quarter of an hour. Other systems ignore it.
        options += " -c tcp_keepalives_idle=10 -c tcp_keepalives_interval=5 -c tcp_keepalives_count=3 -c tcp_user_timeout=25000";
        config.options(options);
        if config.get_application_name().is_none() {
            config.application_name("solid-engine-outbox");
        }
        Ok(Self { config, tls })
    }

    async fn connect(&self) -> Result<(Client, Connection), Failure> {
        let (client, task) = match &self.tls {
            None => {
                let (client, connection) = self.config.connect(NoTls).await?;
                (client, tokio::spawn(connection))
            }
            Some(tls) => {
                let (client, connection) = self.config.connect(tls.clone()).await?;
                (client, tokio::spawn(connection))
            }
        };
        Ok((client, Connection(task.abort_handle())))
    }
}

const NO_CONTROL: &str = "its control row is missing";
const NO_STATE: &str = "the state of a row is unknown";

/// Why a request has failed. The messages of a server can have the values of a row: only its codes are repeated.
struct Failure(String);

impl From<&str> for Failure {
    fn from(why: &str) -> Self {
        Self(why.into())
    }
}

impl From<String> for Failure {
    fn from(why: String) -> Self {
        Self(why)
    }
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        if let Some(code) = e.code().map(|c| c.code()) {
            let why = match code {
                // PostgreSQL does not answer so to a driver that respects its protocol, but PgBouncer does.
                "08P01" => {
                    "this is probably a pooler, and the connection must go to the server itself"
                }
                "25006" => "read only",
                "28000" | "28P01" => "account refused",
                "3D000" => "unknown database",
                "42501" => "missing right",
                "53300" => "too many connections",
                "55P03" => "a lock was not free in time",
                "57014" => "too long",
                "57P01" | "57P02" | "57P03" => "the server stops or starts",
                _ => "refused",
            };
            return Self(format!("{why} (SQLSTATE {code})"));
        }
        let cause = e.source();
        if cause.is_some_and(|e| e.to_string() == "server does not support TLS") {
            return Self("the server does not encrypt its connections".into());
        }
        let io = cause.and_then(|e| e.downcast_ref::<std::io::Error>());
        if let Some(why) = io.and_then(explain) {
            return Self(why.into());
        }
        Self(io.map_or(e.to_string(), |io| format!("{e}: {}", io.kind())))
    }
}

/// The answer to a request, or its name and what went wrong.
async fn within<T>(
    limit: Duration,
    what: &str,
    request: impl Future<Output = Result<T, Failure>>,
) -> Result<T, String> {
    match timeout(limit, request).await {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(Failure(why))) => Err(format!("{what}: {why}")),
        Err(_) => Err(format!("{what}: no answer")),
    }
}

fn read_control(row: &Columns) -> Result<Control, Failure> {
    let id = |column| row.try_get(column).map(|Id(id)| id);
    Ok(Control {
        source: id(0)?,
        state: SourceState::read(row.try_get(1)?).ok_or("its state is unknown")?,
        engine: id(2)?,
        link: id(3)?,
        marks: number(row, 4)?,
        last_mark: number(row, 5)?,
        last_count: number(row, 6)?,
        finished: number(row, 7)?,
    })
}

fn read_known(rows: &[Columns]) -> Result<Vec<Known>, Failure> {
    let mut known = Vec::new();
    for row in rows {
        // Without any row, the control row comes alone.
        if let Some(Id(id)) = row.try_get(1)? {
            let Moment(run_at) = row.try_get(4)?;
            known.push(Known {
                id,
                state: RowState::read(row.try_get(2)?).ok_or(NO_STATE)?,
                mark: number(row, 3)?,
                run_at,
            });
        }
    }
    Ok(known)
}

fn read_row(row: &Columns) -> Result<Row, Failure> {
    let (Id(id), Moment(run_at)) = (row.try_get(0)?, row.try_get(6)?);
    Ok(Row {
        id,
        channel: row.try_get(1)?,
        key: row.try_get(2)?,
        payload: row.try_get(3)?,
        priority: row.try_get(4)?,
        max_attempts: row.try_get(5)?,
        run_at,
        again: row.try_get(8)?,
    })
}

fn number(row: &Columns, column: usize) -> Result<u64, Failure> {
    let number: i64 = row.try_get(column)?;
    Ok(u64::try_from(number).map_err(|_| "a number is negative")?)
}

fn wire(ids: &[u128]) -> Vec<Id> {
    ids.iter().copied().map(Id).collect()
}

/// An identifier: a UUID.
#[derive(Debug)]
struct Id(u128);

/// A date: the server counts from 2000.
#[derive(Debug)]
struct Moment(Date);

const YEAR_2000: Date = 946_684_800_000_000;

type Unexpected = Box<dyn std::error::Error + Sync + Send>;

impl ToSql for Id {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Unexpected> {
        out.extend_from_slice(&self.0.to_be_bytes());
        Ok(IsNull::No)
    }

    accepts!(UUID);
    to_sql_checked!();
}

impl FromSql<'_> for Id {
    fn from_sql(_: &Type, raw: &[u8]) -> Result<Self, Unexpected> {
        Ok(Self(u128::from_be_bytes(raw.try_into()?)))
    }

    accepts!(UUID);
}

impl ToSql for Moment {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Unexpected> {
        let date = self.0.saturating_sub(YEAR_2000);
        out.extend_from_slice(&date.to_be_bytes());
        Ok(IsNull::No)
    }

    accepts!(TIMESTAMPTZ);
    to_sql_checked!();
}

impl FromSql<'_> for Moment {
    fn from_sql(_: &Type, raw: &[u8]) -> Result<Self, Unexpected> {
        let date = i64::from_be_bytes(raw.try_into()?);
        Ok(Self(date.saturating_add(YEAR_2000)))
    }

    accepts!(TIMESTAMPTZ);
}
