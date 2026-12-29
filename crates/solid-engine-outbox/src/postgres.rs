//! Sources in a PostgreSQL database, with the tables of `sql/postgresql.sql`.
//!
//! The driver gives the answer to a request once the server is ready for the next one: a statement that writes is then committed, and its commit is
//! on the disk of the server, since the session has `synchronous_commit`.

use crate::settings::Settings;
use crate::source::{
    Batch, Control, Database, Date, Found, Known, Mark, Marked, Next, Row, RowState, SourceState,
};
use bytes::BytesMut;
use futures_util::future::try_join;
use solid_engine_storage::outbox::name;
use std::error::Error as _;
use std::future::Future;
use std::net::IpAddr;
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;
use tokio::time::{sleep, timeout};
use tokio_postgres::config::Host;
use tokio_postgres::types::{accepts, to_sql_checked, FromSql, IsNull, ToSql, Type};
use tokio_postgres::{Client, Config, Error, NoTls, Row as Columns, Statement};

/// Version of the tables.
const FORMAT: i16 = 1;
/// The oldest server that is qualified.
const OLDEST: i32 = 15;
/// Limits of the waits, for a connection and for an answer. The server has shorter ones for its own work.
const CONNECT: Duration = Duration::from_secs(10);
const ANSWER: Duration = Duration::from_secs(30);
/// The same, to count all the rows of a source, in seconds.
const COUNT: u64 = 600;

/// Settings of the session. They are a part of the connection itself: a pooler, which shares its connections, refuses them or forgets them.
const SETTINGS: [(&str, &str); 9] = [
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
];

/// Reasons to refuse a server, in the order of `UNFIT`.
const REASONS: [&str; 4] = [
    "this server is a replica, or this account can only read",
    "without fsync and full_page_writes, this server can lose what it has committed",
    "something changes the settings of the session: the connection must go to the server itself, not to a pooler",
    "the three tables of the outbox are not in this schema, or they are not ordinary permanent ones",
];
const UNFIT: &str = "
SELECT current_setting('server_version_num')::integer / 10000, ARRAY[
  pg_is_in_recovery() OR current_setting('transaction_read_only')::boolean,
  NOT (current_setting('fsync')::boolean AND current_setting('full_page_writes')::boolean),
  EXISTS (SELECT FROM unnest($1::text[], $2::text[]) AS s (name, value) WHERE current_setting(name) <> value),
  3 > (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $3
    AND c.relname IN ('solid_engine_outbox_source', 'solid_engine_outbox', 'solid_engine_outbox_log') AND c.relkind = 'r' AND c.relpersistence = 'p')
]";

// In the next statements, `@` is the schema of the tables.

const CONTROL: &str = "
SELECT source_id, state, coalesce(engine_id, '00000000-0000-0000-0000-000000000000'), link, marks, last_mark, last_count::bigint, finished
FROM @solid_engine_outbox_source FOR UPDATE";

const KNOWN: &str = "
SELECT c.link, r.id, r.state, coalesce(r.mark, 0), r.run_at
FROM @solid_engine_outbox_source c LEFT JOIN @solid_engine_outbox r ON r.id = ANY ($1)";

/// The pending rows after a place, as many as `$4` and `$5` bytes allow. `found` counts those that only the bytes leave out.
const PENDING: &str = "
SELECT id, channel, partition_key, CASE WHEN fits THEN payload END, priority::integer, max_attempts, run_at, found FROM (
  SELECT *, count(*) OVER () AS found, row_number() OVER w AS place, sum(CASE WHEN fits THEN octet_length(payload) ELSE 0 END) OVER w AS bytes
  FROM (
    SELECT id, channel, partition_key, payload, priority, max_attempts, run_at, octet_length(payload) <= $6::bigint AS fits
    FROM @solid_engine_outbox WHERE state = 0 AND (run_at, id) > ($1, $2) AND run_at <= $3 ORDER BY run_at, id LIMIT $4
  ) p WINDOW w AS (ORDER BY run_at, id)
) p WHERE place = 1 OR bytes <= $5::bigint ORDER BY run_at, id";

/// One statement, so one transaction: nothing happens without the expected link. `s` locks the control row, `l` the rows that no other transaction
/// has, and says their last state. `d` delivers those that are held, `b` blocks the refused ones, `e` tells the dead jobs, `c` ends with the control
/// row.
const MARK: &str = "
WITH s AS MATERIALIZED (
  SELECT source_id, marks + 1 AS mark FROM @solid_engine_outbox_source WHERE link = $1 AND state = 1 AND engine_id = $2 FOR UPDATE
), l AS MATERIALIZED (
  SELECT r.id, r.state FROM @solid_engine_outbox r, s WHERE r.id = ANY ($5::uuid[] || $6::uuid[] || $8::uuid[])
  FOR NO KEY UPDATE OF r SKIP LOCKED
), d AS (
  UPDATE @solid_engine_outbox r SET state = 1, mark = s.mark, delivered_at = now() FROM s, l
  WHERE r.id = l.id AND l.state = 0 AND r.id = ANY ($5) RETURNING r.id, r.run_at
), b AS (
  UPDATE @solid_engine_outbox r SET state = 2, refusal = x.code FROM l, unnest($6, $7::smallint[]) AS x (id, code)
  WHERE r.id = l.id AND l.state = 0 AND r.id = x.id
), e AS (
  UPDATE @solid_engine_outbox r SET state = 6 FROM l WHERE r.id = l.id AND l.state = 1 AND r.id = ANY ($8)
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

/// Tables of the others that the account can read or change. The server needs none of them.
const OTHERS: &str = "
SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
  AND c.relname NOT IN ('solid_engine_outbox_source', 'solid_engine_outbox', 'solid_engine_outbox_log')
  AND (has_any_column_privilege(c.oid, 'SELECT, INSERT, UPDATE') OR has_table_privilege(c.oid, 'DELETE, TRUNCATE'))";

/// The commands change the owner and the link together, and say it in the log.
const ATTACH: &str = "
WITH s AS (
  UPDATE @solid_engine_outbox_source SET state = 1, engine_id = $1, link = $2 WHERE link = $3 RETURNING engine_id
)
INSERT INTO @solid_engine_outbox_log (action, engine_id) SELECT 'attach', engine_id FROM s";
const RELEASE: &str = "
WITH s AS (
  UPDATE @solid_engine_outbox_source SET state = 2, engine_id = NULL, link = $2, finished = marks WHERE link = $3 RETURNING link
)
INSERT INTO @solid_engine_outbox_log (action, former_engine_id) SELECT 'release', $1 FROM s";

/// Address and account of a database. Nothing of it is ever a part of an error.
#[derive(Clone)]
pub struct Address(Config);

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
        let connect = async { Ok(address.0.connect(NoTls).await?) };
        let (client, connection) = within(CONNECT, "connection", connect).await?;
        let connection = Connection(tokio::spawn(connection).abort_handle());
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
            let lock = "SELECT pg_try_advisory_lock($1)";
            let lock = client.query_one(lock, &[&(source as i64)]).await?;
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
        let count = self.named("SELECT count(*) FROM @solid_engine_outbox WHERE mark = $1");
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
    /// Number of rows in each state.
    pub async fn count(&self) -> Result<Vec<(RowState, u64)>, String> {
        let count = async {
            // It ends with the transaction, or with the session.
            let limit = format!("SET LOCAL statement_timeout = '{COUNT}s'");
            self.client.batch_execute(&limit).await?;
            let text =
                "SELECT state, count(*) FROM @solid_engine_outbox GROUP BY state ORDER BY state";
            let rows = self.client.query(&self.named(text), &[]).await?;
            let read = |row: &Columns| {
                let state = RowState::read(row.try_get(0)?).ok_or(NO_STATE)?;
                Ok((state, number(row, 1)?))
            };
            rows.iter().map(read).collect()
        };
        within(Duration::from_secs(COUNT + 10), "count", count).await
    }

    /// Gives the source to an engine, and ends the transaction of `look`.
    pub async fn attach(&mut self, engine: u128, link: u128) -> Result<(), String> {
        within(ANSWER, "attachment", self.change(ATTACH, engine, link)).await
    }

    /// Takes the source from its engine, whose jobs have all ended, and ends the transaction of `look`. `dead`: those that are dead.
    pub async fn release(&mut self, engine: u128, link: u128, dead: &[u128]) -> Result<(), String> {
        let text = "UPDATE @solid_engine_outbox SET state = 6 WHERE state = 1 AND id = ANY ($1)";
        let text = self.named(text);
        for some in dead.chunks(10_000) {
            let some = wire(some);
            let tell = async { Ok(self.client.execute(&text, &[&some]).await?) };
            within(ANSWER, "release", tell).await?;
        }
        within(ANSWER, "release", self.change(RELEASE, engine, link)).await
    }

    async fn change(&self, text: &str, engine: u128, link: u128) -> Result<(), Failure> {
        let (engine, link, found) = (Id(engine), Id(link), Id(self.found));
        let (text, values): (_, [&(dyn ToSql + Sync); 3]) =
            (self.named(text), [&engine, &link, &found]);
        match self.client.execute(&text, &values).await? {
            1 => Ok(self.client.batch_execute("COMMIT").await?),
            _ => Err("its link has changed".into()),
        }
    }
}

impl Database for Session {
    async fn look(&mut self, ids: &[u128]) -> Result<Found, String> {
        let found = within(ANSWER, "opening", self.find(ids)).await?;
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
        within(ANSWER, "read", self.next(next)).await
    }

    async fn mark(
        &mut self,
        mark: &Mark<'_>,
        next: &Next,
    ) -> Result<Option<(Marked, Batch)>, String> {
        // The three statements leave together, in this order, and each one is a transaction: the reads see what the mark has done.
        let both = try_join(self.write(mark), self.next(next));
        let (marked, batch) = within(ANSWER, "mark", both).await?;
        Ok(marked.map(|marked| (marked, batch)))
    }
}

impl Address {
    /// The environment variable of these settings has it.
    pub fn of(settings: &Settings) -> Result<Self, String> {
        let variable = &settings.url_env;
        let url = std::env::var(variable);
        let url = url.map_err(|_| format!("the environment variable {variable} has no address"))?;
        Self::read(&url).map_err(|e| format!("{variable}: {e}"))
    }

    /// Address of a database of this machine: nothing here encrypts a connection.
    pub fn read(url: &str) -> Result<Self, String> {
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
        if !hosts.iter().all(is_here) || !addresses.iter().all(IpAddr::is_loopback) {
            let why =
                "its database is on another machine, and nothing would encrypt the connection";
            return Err(why.into());
        }
        let mut options = config.get_options().unwrap_or_default().to_owned();
        for (name, value) in SETTINGS {
            options += &format!(" -c {name}={}", value.replace(' ', "\\ "));
        }
        // The server sees that the machine of a relay has disappeared, and frees its lock.
        options +=
            " -c tcp_keepalives_idle=10 -c tcp_keepalives_interval=5 -c tcp_keepalives_count=3";
        config.options(options);
        if config.get_application_name().is_none() {
            config.application_name("solid-engine-outbox");
        }
        Ok(Self(config))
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
        let io = e.source().and_then(|e| e.downcast_ref::<std::io::Error>());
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
