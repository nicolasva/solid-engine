//! Sources in a MariaDB database, with the tables of `sql/mariadb.sql`.
//!
//! The statements that go together leave in one packet: the server stops at the first one that fails. They only have numbers, and identifiers in
//! hexadecimal: a text is always a parameter.
//!
//! InnoDB shows a commit to everybody before the disk has it. A durable commit makes all those before it durable. What an opening or a mark has read
//! is therefore used after its own commit, and a read alone makes one, unless the journal of the server is on the disk. This commit has to write: for
//! InnoDB, a lock leaves nothing in the journal.
//!
//! The settings that this depends on can change while the server runs: they are read again after each of these commits.

use crate::source::{
    Batch, Change, Control, Database, Date, Found, Known, Lost, Mark, Marked, Next, Old, Row,
    RowState, SourceState,
};
use crate::tls::{explain, Authority};
use mysql_async::prelude::{FromValue, Queryable};
use mysql_async::{Conn, DriverError, Error, IoError, Opts, OptsBuilder, SslOpts};
use solid_engine_storage::outbox::name;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::future::Future;
use std::net::IpAddr;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

/// How an operator says, in the source, that one side was restored.
pub const DECLARATION: &str =
    "UPDATE solid_engine_outbox_source SET state = 3, link = RANDOM_BYTES(16)";
/// Version of the tables.
const FORMAT: i64 = 1;
/// The oldest server that is qualified.
const OLDEST: (u64, u64) = (10, 11);
/// Limits of the waits, for a connection and for an answer. The server has shorter ones for its own work.
const CONNECT: Duration = Duration::from_secs(10);
const ANSWER: Duration = Duration::from_secs(30);
/// The same, for a command that reads or changes all the rows of a source, in seconds.
const LONG: u64 = 3600;
/// Identifiers in one statement of an opening or of a command.
const PAGE: usize = 1000;

/// Settings of the session. The server ends the one of a machine that has disappeared, and its lock with it, after `wait_timeout`.
const SETTINGS: &str = "
SET SESSION sql_mode = 'STRICT_ALL_TABLES', autocommit = 1, completion_type = 0, tx_isolation = 'READ-COMMITTED', tx_read_only = 0,
  innodb_lock_wait_timeout = 10, lock_wait_timeout = 10, max_statement_time = 20, idle_transaction_timeout = 30, wait_timeout = 60,
  net_read_timeout = 30, net_write_timeout = 30, sql_select_limit = 18446744073709551615, sql_safe_updates = 0, in_predicate_conversion_threshold = 0";
/// It is not alone: a pooler answers by itself to this question.
const IDENTITY: &str = "SELECT CONNECTION_ID(), @@SESSION.wait_timeout, VERSION()";
const SERVER: &str = "
SHOW GLOBAL VARIABLES WHERE Variable_name IN ('read_only', 'innodb_read_only', 'tx_read_only', 'wsrep_on', 'innodb_doublewrite',
  'innodb_flush_method', 'binlog_storage_engine', 'log_bin', 'binlog_format')";
const REPLICATION: &str = "SHOW GLOBAL STATUS LIKE 'Slaves_running'";
const TABLES: &str = "
SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'
  AND CREATE_OPTIONS NOT LIKE '%partitioned%' AND TABLE_NAME IN ('solid_engine_outbox_source', 'solid_engine_outbox', 'solid_engine_outbox_log')";
/// Tables of the others that the account can use. The server needs none of them.
const OTHERS: &str = "
SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')
  AND TABLE_NAME NOT IN ('solid_engine_outbox_source', 'solid_engine_outbox', 'solid_engine_outbox_log')";

/// After a commit: was it on the disk before its answer?
const IS_SAFE: &str = "
SELECT @@GLOBAL.innodb_flush_log_at_trx_commit IN (1, 3) AND (NOT @@GLOBAL.log_bin OR @@GLOBAL.sync_binlog = 1)";
const UNSAFE: &str =
    "this server can lose what it has committed: it needs innodb_flush_log_at_trx_commit = 1, and sync_binlog = 1 with a binary log";
/// How far the journal is written, and how far the disk has it. A server with a binary log says it late: one more commit, and nothing else.
const JOURNAL: &str =
    "SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_lsn_current', 'Innodb_lsn_flushed')";
const WAIT: &str = "UPDATE solid_engine_outbox_source SET waits = waits + 1";

/// The rows of a statement that names them. On a small table, MariaDB would rather read them all, and wait for those that another transaction has.
const BY_ID: &str = "solid_engine_outbox FORCE INDEX (PRIMARY)";
const BY_ID_AS_R: &str = "solid_engine_outbox r FORCE INDEX (PRIMARY)";

const CONTROL: &str = "
SELECT source_id, state, IFNULL(engine_id, X'00000000000000000000000000000000'), link, marks, last_mark, last_count, finished
FROM solid_engine_outbox_source FOR UPDATE";

/// Address and account of a database. Nothing of it is ever a part of an error.
#[derive(Clone)]
pub struct Address(Opts);

/// Session with the database of a source, for a relay or a command. It has the lock of this source.
pub struct Session {
    /// Identity of the source.
    pub source: u128,
    client: Client,
    /// Link that `look` has found.
    found: u128,
}

/// One row of an answer.
type Columns = mysql_async::Row;

/// The connection. It closes at once: the driver would first wait for the end of the last answer, in a task that nobody can stop.
struct Client(Option<Conn>);

impl Drop for Client {
    fn drop(&mut self) {
        close(self.0.take());
    }
}

/// Without a runtime around it, the driver only closes.
fn close(connection: impl Send + 'static) {
    let closing = std::thread::Builder::new().spawn(move || drop(connection));
    drop(closing.map(|thread| thread.join()));
}

impl Client {
    async fn connect(address: &Address) -> Result<Self, String> {
        let mut connection = Conn::new(address.0.clone());
        let answer = within(CONNECT, "connection", async {
            Ok((&mut connection).await?)
        });
        match answer.await {
            Ok(answer) => Ok(Self(Some(answer))),
            Err(why) => {
                close(connection);
                Err(why)
            }
        }
    }

    fn connection(&mut self) -> Result<&mut Conn, Failure> {
        self.0.as_mut().ok_or_else(|| "closed".into())
    }

    /// Sends these statements. Returns the rows of those that give some, in their order.
    async fn ask(&mut self, text: &str) -> Result<Vec<Vec<Columns>>, Failure> {
        let mut answer = self.connection()?.query_iter(text).await?;
        let mut all = Vec::new();
        while !answer.is_empty() {
            let has_columns = !answer.columns_ref().is_empty();
            let rows = answer.collect().await?;
            if has_columns {
                all.push(rows);
            }
        }
        // The driver keeps the error of a statement that is not the first one: without this, it looks like the end of the answer.
        answer.drop_result().await?;
        Ok(all)
    }

    /// The answer of a statement that gives one value.
    async fn value<T: FromValue>(&mut self, text: &str) -> Result<T, Failure> {
        let all = self.ask(text).await?;
        get(
            all.first().and_then(|rows| rows.first()).ok_or(ANSWERED)?,
            0,
        )
    }

    /// Ends the transaction, after these other statements of it. Everything that it has seen or written is then on the disk.
    async fn commit(&mut self, text: &str) -> Result<Vec<Vec<Columns>>, Failure> {
        let mut all = self.ask(&format!("{text}; COMMIT; {IS_SAFE}")).await?;
        is_safe(all.pop())?;
        Ok(all)
    }

    async fn affected(&mut self, text: &str) -> Result<u64, Failure> {
        let connection = self.connection()?;
        connection.query_drop(text).await?;
        Ok(connection.affected_rows())
    }
}

impl Session {
    /// `patience`: how long another session can keep the lock of this source. The server sees the end of a session a little later than its client.
    pub async fn open(address: &Address, patience: Duration) -> Result<Self, String> {
        let client = Client::connect(address).await?;
        within(ANSWER, "opening", Self::start(client, patience)).await
    }

    async fn start(mut client: Client, patience: Duration) -> Result<Self, Failure> {
        let number = client.connection()?.id();
        let text = format!("{SETTINGS}; {IDENTITY}; {SERVER}; {REPLICATION}; {TABLES}; {IS_SAFE}");
        let all = client.ask(&text).await?;
        let [identity, settings, replication, tables, safe] = &all[..] else {
            return Err(ANSWERED.into());
        };
        let identity = identity.first().ok_or(ANSWERED)?;
        fit(&get::<String>(identity, 2)?)?;
        if (get::<u32>(identity, 0)?, get::<u32>(identity, 1)?) != (number, 60) {
            return Err("something changes the settings of the session: the connection must go to the server itself, not to a pooler".into());
        }
        let pairs = settings.iter().chain(replication);
        let pairs = pairs.map(|row| Ok((get(row, 0)?, get(row, 1)?)));
        can_serve(&pairs.collect::<Result<_, Failure>>()?)?;
        is_safe(Some(safe.clone()))?;
        if get::<u64>(tables.first().ok_or(ANSWERED)?, 0)? != 3 {
            return Err("this account does not see the three tables of the outbox in this database, as ordinary InnoDB tables".into());
        }
        let text = "SELECT source_id, format, engine_id FROM solid_engine_outbox_source";
        let control = client.ask(text).await?;
        let control = control.first().and_then(|r| r.first()).ok_or(NO_CONTROL)?;
        let format: i64 = get(control, 1)?;
        if format != FORMAT {
            return Err(format!("its tables have the version {format}, not {FORMAT}").into());
        }
        let source = id(control, 0)?;
        let limit = Instant::now() + patience;
        while !client
            .value::<bool>(&lock("GET_LOCK", source, ", 0"))
            .await?
        {
            if Instant::now() >= limit {
                let owner = match get::<Option<Vec<u8>>>(control, 2)? {
                    Some(_) => format!(", which belongs to the engine {}", name(id(control, 2)?)),
                    None => String::new(),
                };
                return Err(format!("another session has the lock of this source{owner}").into());
            }
            sleep(Duration::from_millis(50)).await;
        }
        Ok(Self {
            source,
            client,
            found: 0,
        })
    }

    async fn find(&mut self, ids: &[u128]) -> Result<Found, Failure> {
        let control = self.client.ask(&format!("BEGIN; {CONTROL}")).await?;
        let control = control.first().and_then(|r| r.first()).ok_or(NO_CONTROL)?;
        let control = read_control(control)?;
        // The former statement has waited for the last transaction of any other relay: the next ones see it.
        let last_mark = control.last_mark;
        let count = format!(
            "SELECT COUNT(*) FROM solid_engine_outbox WHERE mark = {last_mark} AND mark > 0"
        );
        let last_rows = self.client.value(&count).await?;
        Ok(Found {
            control,
            last_rows,
            known: read_known(&self.client.ask(&known(ids)).await?)?,
        })
    }

    async fn read_durably(&mut self, next: &Next) -> Result<Batch, Failure> {
        // In this order: the disk is asked after what the reads have seen.
        let text = format!("{}; {}; {JOURNAL}", known(&next.known), pending(next));
        let mut all = self.client.ask(&text).await?;
        let journal = all.pop().ok_or(ANSWERED)?;
        let batch = read_batch(&all, next)?;
        let places = journal.iter().map(|row| Ok((get(row, 0)?, get(row, 1)?)));
        let places: BTreeMap<String, u64> = places.collect::<Result<_, Failure>>()?;
        let place = |name| places.get(name).copied().ok_or(ANSWERED);
        let durable = place("Innodb_lsn_flushed")? >= place("Innodb_lsn_current")?;
        if !durable && !(batch.known.is_empty() && batch.rows.is_empty()) {
            self.client.commit(&format!("BEGIN; {WAIT}")).await?;
        }
        Ok(batch)
    }

    async fn write(
        &mut self,
        mark: &Mark<'_>,
        next: &Next,
    ) -> Result<Option<(Marked, Batch)>, Failure> {
        // The control row first, then the rows that no other transaction has, with their last state.
        let (expected, engine) = (hex(mark.expected), hex(mark.engine));
        let refused = mark.refused.iter().map(|(id, _)| id);
        let ids = mark.held.iter().chain(refused).chain(mark.dead);
        let ids: Vec<u128> = ids.copied().collect();
        let mut text = format!(
            "BEGIN; SELECT marks + 1, finished FROM solid_engine_outbox_source
             WHERE link = {expected} AND state = 1 AND engine_id = {engine} FOR UPDATE"
        );
        if !ids.is_empty() {
            let ids = list(&ids);
            write!(
                text,
                "; SELECT id, state, IFNULL(mark, 0), {RUN_AT} FROM {BY_ID} WHERE id IN ({ids}) FOR UPDATE SKIP LOCKED"
            )?;
        }
        let all = self.client.ask(&text).await?;
        let Some(control) = all.first().ok_or(ANSWERED)?.first() else {
            self.client.ask("ROLLBACK").await?;
            return Ok(None);
        };
        let (marks, finished): (u64, u64) = (get(control, 0)?, get(control, 1)?);
        let mut free = HashMap::new();
        for row in all.get(1).into_iter().flatten() {
            let row = read_one(row, 0)?;
            free.insert(row.id, row);
        }
        let waits = |id: &u128| {
            let row = free.get(id);
            row.filter(|r| matches!(r.state, RowState::Pending | RowState::Again))
        };

        let mut text = String::new();
        let mut set = |values: &str, ids: &[u128]| match ids {
            [] => Ok(()),
            _ => write!(
                text,
                "UPDATE {BY_ID} SET {values} WHERE id IN ({}); ",
                list(ids)
            ),
        };
        let delivered = mark.held.iter().filter_map(waits);
        let delivered: Vec<(u128, Date)> = delivered.map(|r| (r.id, r.run_at)).collect();
        let ids: Vec<u128> = delivered.iter().map(|(id, _)| *id).collect();
        set(
            &format!("state = 1, mark = {marks}, delivered_at = UTC_TIMESTAMP(6)"),
            &ids,
        )?;
        let mut reasons: BTreeMap<_, Vec<u128>> = BTreeMap::new();
        for (id, why) in mark.refused.iter().filter(|(id, _)| waits(id).is_some()) {
            reasons.entry(*why).or_default().push(*id);
        }
        for (why, ids) in &reasons {
            set(&format!("state = 2, refusal = {}", *why as u8), ids)?;
        }
        // A job that dies has never finished: a dead one whose row says so died in a former life, that a restored engine brings back.
        let dies = |r: &&Known| r.state == RowState::Delivered && r.mark > finished;
        let dead = mark.dead.iter().filter_map(|id| free.get(id)).filter(dies);
        set("state = 6", &dead.map(|r| r.id).collect::<Vec<_>>())?;

        // Another transaction has the missing ones, or they have no row any more.
        let missing = mark.dead.iter().filter(|id| !free.contains_key(id));
        let missing: Vec<u128> = missing.copied().collect();
        let (link, number, rows) = (hex(mark.link), mark.finished, delivered.len());
        write!(
            text,
            "UPDATE solid_engine_outbox_source SET link = {link}, marks = {marks}, finished = GREATEST(finished, {number}),
               marked_at = UTC_TIMESTAMP(6), last_mark = IF({rows} > 0, {marks}, last_mark), last_count = IF({rows} > 0, {rows}, last_count);
             {}; {}; {}",
            known(&missing),
            known(&next.known),
            pending(next)
        )?;
        let all = self.client.commit(&text).await?;
        let (first, others) = all.split_first().ok_or(ANSWERED)?;
        let held: HashSet<u128> = read_known(std::slice::from_ref(first))?
            .iter()
            .map(|r| r.id)
            .collect();
        let told = mark.dead.iter().filter(|id| match free.get(id) {
            Some(row) => row.state != RowState::Pending,
            None => !held.contains(id),
        });
        let told = told.copied().collect();
        let blocked = mark.refused.iter().map(|(id, _)| *id);
        let marked = Marked {
            marks,
            delivered,
            blocked: blocked.filter(|id| free.contains_key(id)).collect(),
            told,
        };
        Ok(Some((marked, read_batch(others, next)?)))
    }

    /// Something that the owner of the database should change, if there is anything.
    pub async fn warning(&mut self) -> Result<Option<String>, String> {
        let others = within(ANSWER, "rights", self.client.value::<u64>(OTHERS)).await?;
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
        within(ANSWER, "opening", self.client.commit(WAIT)).await?;
        Ok(found)
    }

    /// Gives the lock of the source back for this time, then takes it again. Fails if another session has had it, or has changed the link: the
    /// former engine still runs. A success proves nothing: this engine may only be cut from the source for a while.
    pub async fn observe(&mut self, time: Duration) -> Result<(), String> {
        const RUNS: &str = "the former engine still serves the source";
        let (source, found, client) = (self.source, hex(self.found), &mut self.client);
        let observe = async {
            client.ask(&lock("RELEASE_LOCK", source, "")).await?;
            let limit = Instant::now() + time;
            let is_used = lock("IS_USED_LOCK", source, "");
            while Instant::now() < limit {
                if client.value::<Option<u64>>(&is_used).await?.is_some() {
                    return Err(RUNS.into());
                }
                sleep(Duration::from_millis(100)).await;
            }
            let link = format!("SELECT link = {found} FROM solid_engine_outbox_source");
            let lock: bool = client.value(&lock("GET_LOCK", source, ", 0")).await?;
            match lock && client.value::<bool>(&link).await? {
                true => Ok(()),
                false => Err(RUNS.into()),
            }
        };
        within(time + ANSWER, "observation", observe).await
    }

    /// Number of rows in each state, in the order of the states.
    pub async fn count(&mut self) -> Result<Vec<(RowState, u64)>, String> {
        let text = "SELECT state, COUNT(*) FROM solid_engine_outbox GROUP BY state ORDER BY state";
        let count = async |client: &mut Client| {
            let all = client.ask(text).await?;
            let read = |row| Ok((state(row, 0)?, get(row, 1)?));
            all.iter().flatten().map(read).collect()
        };
        self.long("count", count).await
    }

    /// Number of rows that `Change::lost` describes.
    pub async fn count_lost(&mut self, change: &Change) -> Result<u64, String> {
        let count = async |client: &mut Client| Ok(lost(client, change, "").await?.len() as u64);
        self.long("count", count).await
    }

    /// Takes the source from its engine, whose jobs have all ended. `dead`: those that are dead.
    pub async fn release(&mut self, engine: u128, link: u128, dead: &[u128]) -> Result<(), String> {
        let found = self.found;
        let release = async |client: &mut Client| {
            own(client, found, engine).await?;
            for some in dead.chunks(PAGE) {
                let ids = list(some);
                let text = format!(
                    "UPDATE {BY_ID} SET state = 6
                     WHERE id IN ({ids}) AND state = 1 AND mark > (SELECT finished FROM solid_engine_outbox_source)"
                );
                client.ask(&text).await?;
            }
            let (link, engine) = (hex(link), hex(engine));
            let text = format!(
                "UPDATE solid_engine_outbox_source SET state = 2, engine_id = NULL, link = {link}, finished = marks;
                 INSERT INTO solid_engine_outbox_log (action, former_engine_id) VALUES ('release', {engine})"
            );
            client.commit(&text).await?;
            Ok(())
        };
        self.long("release", release).await
    }

    /// Statements that can last. A failure ends the session, and their transaction.
    async fn long<T>(
        &mut self,
        what: &str,
        work: impl AsyncFnOnce(&mut Client) -> Result<T, Failure>,
    ) -> Result<T, String> {
        let all = async {
            let limit = format!("SET SESSION max_statement_time = {LONG}");
            self.client.ask(&limit).await?;
            work(&mut self.client).await
        };
        within(Duration::from_secs(LONG + 10), what, all).await
    }
}

/// Begins the transaction of a command: the source must still have this link and this owner.
async fn own(client: &mut Client, found: u128, former: u128) -> Result<(), Failure> {
    let (found, former) = (hex(found), owner(former));
    let text = format!(
        "BEGIN; SELECT 1 FROM solid_engine_outbox_source WHERE link = {found} AND engine_id <=> {former} FOR UPDATE"
    );
    match client
        .ask(&text)
        .await?
        .first()
        .is_some_and(|r| r.len() == 1)
    {
        true => Ok(()),
        false => Err("its link has changed".into()),
    }
}

/// Rows without any job in the engine of a command, which may have been executed or lost (see `Lost`).
async fn lost(client: &mut Client, change: &Change, end: &str) -> Result<Vec<u128>, Failure> {
    let Lost {
        waiting,
        above,
        between: (first, last),
    } = change.lost;
    let text = format!(
        "SELECT id FROM solid_engine_outbox
         WHERE state = 1 AND (mark > {above} OR mark BETWEEN {first} AND {last}) OR {waiting} AND state IN (0, 2, 5) {end}"
    );
    let all = client.ask(&text).await?;
    let jobs: HashSet<u128> = change.jobs.iter().copied().collect();
    let ids = all.iter().flatten().map(|row| id(row, 0));
    ids.filter(|id| !id.as_ref().is_ok_and(|id| jobs.contains(id)))
        .collect()
}

async fn rewrite(client: &mut Client, found: u128, change: &Change) -> Result<(), Failure> {
    own(client, found, change.former).await?;
    let (mut uncertain, mut delivered) = (0, 0);
    let lost = lost(client, change, "FOR UPDATE").await?;
    for some in lost.chunks(PAGE).chain(change.uncertain.chunks(PAGE)) {
        let ids = list(some);
        let text = format!("UPDATE {BY_ID} SET state = 3 WHERE id IN ({ids}) AND state <> 3");
        uncertain += client.affected(&text).await?;
    }
    let marks = change.marks;
    for some in change.delivered.chunks(PAGE) {
        let ids = list(some);
        let text = format!(
            "UPDATE {BY_ID} SET state = 1, mark = {marks}, delivered_at = UTC_TIMESTAMP(6) WHERE id IN ({ids})"
        );
        delivered += client.affected(&text).await?;
    }
    let (engine, former) = (hex(change.engine), owner(change.former));
    let details = format!("rows uncertain: {uncertain}, rows whose job goes on: {delivered}");
    let text = format!(
        "INSERT INTO solid_engine_outbox_log (action, engine_id, former_engine_id, statement, details) VALUES (?, {engine}, {former}, ?, ?)"
    );
    let values = (change.action, change.statement.as_deref(), details);
    client.connection()?.exec_drop(text, values).await?;
    let link = hex(change.link);
    let text = format!(
        "UPDATE solid_engine_outbox_source SET state = 1, engine_id = {engine}, link = {link}, marks = {marks}, last_mark = {marks},
           last_count = {delivered}"
    );
    client.commit(&text).await?;
    Ok(())
}

/// The rows of the other transactions stay for later.
async fn clean(client: &mut Client, old: &Old) -> Result<(u64, bool), Failure> {
    let (link, from, rows, keep) = (hex(old.link), old.from, old.rows, old.keep.as_micros());
    let text = format!(
        "SELECT id, mark, IFNULL(delivered_at < UTC_TIMESTAMP(6) - INTERVAL {keep} MICROSECOND, 0)
         FROM (SELECT id, mark, delivered_at FROM solid_engine_outbox FORCE INDEX (solid_engine_outbox_mark)
               WHERE state = 1 AND mark >= {from} ORDER BY mark LIMIT {rows}) r
         WHERE mark <= (SELECT LEAST(finished, last_mark - 1) FROM solid_engine_outbox_source WHERE link = {link})
         ORDER BY mark"
    );
    let ended = client.ask(&text).await?;
    let read = |row| Ok((id(row, 0)?, get(row, 1)?, get(row, 2)?));
    let ended = ended.iter().flatten().map(read);
    let ended: Vec<(u128, u64, bool)> = ended.collect::<Result<_, Failure>>()?;
    let old: Vec<u128> = ended.iter().filter(|r| r.2).map(|r| r.0).collect();
    let mut gone = Vec::new();
    if !old.is_empty() {
        let text = format!(
            "BEGIN; SELECT id FROM {BY_ID} WHERE id IN ({}) AND state = 1 FOR UPDATE SKIP LOCKED",
            list(&old)
        );
        let free = client.ask(&text).await?;
        let free = free.iter().flatten().map(|row| id(row, 0));
        gone = free.collect::<Result<_, _>>()?;
        let delete = match &gone[..] {
            [] => String::new(),
            // Without this join, MariaDB 10.11 does not listen to the name of the index.
            ids => {
                let ids = ids.iter().map(|id| format!("SELECT {} AS id", hex(*id)));
                let ids: Vec<String> = ids.collect();
                let ids = ids.join(" UNION ALL ");
                format!("DELETE r FROM ({ids}) p STRAIGHT_JOIN {BY_ID_AS_R} ON r.id = p.id; ")
            }
        };
        client.ask(&format!("{delete}COMMIT")).await?;
    }
    let is_gone: HashSet<u128> = gone.iter().copied().collect();
    let first = ended.iter().find(|(id, ..)| !is_gone.contains(id));
    let next = first.or(ended.last()).map_or(from, |(_, mark, _)| *mark);
    Ok((next, ended.len() == rows && !gone.is_empty()))
}

impl Database for Session {
    async fn look(&mut self, ids: &[u128]) -> Result<Found, String> {
        let (first, others) = ids.split_at(ids.len().min(PAGE));
        let mut found = within(ANSWER, "opening", self.find(first)).await?;
        for some in others.chunks(PAGE) {
            let rows = within(ANSWER, "opening", async {
                read_known(&self.client.ask(&known(some)).await?)
            });
            found.known.extend(rows.await?);
        }
        self.found = found.control.link;
        Ok(found)
    }

    async fn take(&mut self, link: u128) -> Result<(), String> {
        let (link, found) = (hex(link), hex(self.found));
        let take = async {
            let text = format!(
                "UPDATE solid_engine_outbox_source SET link = {link} WHERE link = {found}; SELECT ROW_COUNT()"
            );
            let all = self.client.commit(&text).await?;
            let row = all.first().and_then(|rows| rows.first());
            match get(row.ok_or(ANSWERED)?, 0)? {
                1 => Ok(()),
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
        within(ANSWER, "mark", self.write(mark, next)).await
    }

    async fn clean(&mut self, old: &Old) -> Result<(u64, bool), String> {
        let clean = within(ANSWER, "old rows", async {
            let done = clean(&mut self.client, old).await;
            if done.is_err() {
                // An error of the server leaves the transaction open.
                self.client.ask("ROLLBACK").await?;
            }
            Ok(done)
        });
        clean.await?.map_err(|Failure(why)| why)
    }

    async fn change(&mut self, change: &Change) -> Result<(), String> {
        let found = self.found;
        let work = async |client: &mut Client| rewrite(client, found, change).await;
        self.long(change.action, work).await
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
        let named = url.strip_prefix("mariadb://");
        let url = named.map_or_else(|| url.to_owned(), |rest| format!("mysql://{rest}"));
        let given =
            Opts::from_url(&url).map_err(|_| "its address is not the one of a MariaDB database")?;
        if given.db_name().is_none_or(str::is_empty) {
            return Err("its address has no database".into());
        }
        let host = given.ip_or_hostname();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let is_here = given.socket().is_some()
            || host == "localhost"
            || host.parse().is_ok_and(|ip: IpAddr| ip.is_loopback());
        let tls = match authority {
            Some(_) if given.socket().is_some() => {
                return Err("tls_ca is for a host with a name, which its certificate has".into());
            }
            Some(authority) => {
                let authority = Authority::read(authority).map_err(|e| format!("tls_ca: {e}"))?;
                let tls = SslOpts::default().with_root_certs(vec![authority.text.into()]);
                Some(tls.with_disable_built_in_roots(true))
            }
            None if is_here && given.ssl_opts().is_none() => None,
            None => {
                let why = "the connection has to be encrypted, and tls_ca must be the file of the authority of its certificate";
                return Err(why.into());
            }
        };
        // Nothing else of the address counts.
        let options = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(given.tcp_port())
            .socket(given.socket())
            .user(given.user())
            .pass(given.pass())
            .db_name(given.db_name())
            .prefer_socket(false)
            // A row that already has its value is a changed one, as for the other databases.
            .client_found_rows(true)
            .tcp_keepalive(Some(Duration::from_secs(10)))
            .ssl_opts(tls);
        Ok(Self(options.into()))
    }
}

/// The version of the server, as it says it.
fn fit(version: &str) -> Result<(), Failure> {
    if !version.contains("MariaDB") {
        return Err("this server is not MariaDB".into());
    }
    let mut numbers = version.split(['.', '-']).map(|n| n.parse().unwrap_or(0));
    let (major, minor) = (numbers.next().unwrap_or(0), numbers.next().unwrap_or(0));
    if (major, minor) < OLDEST {
        let (first, second) = OLDEST;
        let why = format!("MariaDB {major}.{minor} is too old, {first}.{second} is needed");
        return Err(why.into());
    }
    Ok(())
}

/// The answer to `IS_SAFE`.
fn is_safe(answer: Option<Vec<Columns>>) -> Result<(), Failure> {
    let row = answer.and_then(|rows| rows.into_iter().next());
    match get(&row.ok_or(ANSWERED)?, 0)? {
        1 => Ok(()),
        _ => Err(UNSAFE.into()),
    }
}

/// Reasons to refuse a server, from its settings.
fn can_serve(settings: &BTreeMap<String, String>) -> Result<(), Failure> {
    let value = |name| settings.get(name).map_or("", String::as_str);
    let is_on = |name| !matches!(value(name), "" | "0" | "OFF");
    if is_on("read_only") || is_on("innodb_read_only") || is_on("tx_read_only") {
        return Err("this server only accepts reads".into());
    }
    if is_on("Slaves_running") {
        return Err("this server is a replica".into());
    }
    if is_on("wsrep_on") {
        return Err("Galera is not supported".into());
    }
    if !is_on("innodb_doublewrite") || value("innodb_flush_method") == "nosync" {
        return Err("without innodb_doublewrite, or with innodb_flush_method = nosync, this server can lose what it has committed".into());
    }
    if is_on("log_bin") && value("binlog_format") == "STATEMENT" {
        return Err("binlog_format must be ROW or MIXED".into());
    }
    if !matches!(value("binlog_storage_engine"), "" | "OFF") {
        return Err("a binary log in InnoDB is not supported".into());
    }
    Ok(())
}

const NO_CONTROL: &str = "its control row is missing";
const NO_STATE: &str = "the state of a row is unknown";
const ANSWERED: &str = "unexpected answer";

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

impl From<std::fmt::Error> for Failure {
    fn from(why: std::fmt::Error) -> Self {
        Self(why.to_string())
    }
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Self(match e {
            Error::Server(e) => {
                let why = match e.code {
                    3 | 1026 => "its disk could not be written",
                    1021 | 1114 => "its disk is full",
                    1040 | 1203 | 1226 => "too many connections",
                    1044 | 1142 | 1143 => "missing right",
                    1045 | 1698 => "account refused",
                    1049 => "unknown database",
                    1053 | 1927 => "the server stops, or has closed the session",
                    1153 => "a row is larger than max_allowed_packet",
                    1205 => "a lock was not free in time",
                    1290 | 1792 | 1836 => "read only",
                    1969 => "too long",
                    _ => "refused",
                };
                format!("{why} (MariaDB {})", e.code)
            }
            Error::Io(IoError::Io(e)) => explain(&e).map_or(e.kind().to_string(), str::to_owned),
            Error::Io(IoError::Tls(_)) => "the connection cannot be encrypted".into(),
            Error::Driver(DriverError::NoClientSslFlagFromServer) => {
                "the server does not encrypt its connections".into()
            }
            Error::Driver(e) => e.to_string(),
            Error::Url(_) | Error::Other(_) => ANSWERED.into(),
        })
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

/// A date, in microseconds since 1970.
const RUN_AT: &str = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', run_at)";

/// The link of the source, alone in its row, and these rows: one statement, so one moment.
fn known(ids: &[u128]) -> String {
    let link = "SELECT link, NULL, NULL, NULL, NULL FROM solid_engine_outbox_source";
    match ids {
        [] => link.into(),
        _ => format!(
            "{link} UNION ALL SELECT NULL, id, state, IFNULL(mark, 0), {RUN_AT} FROM {BY_ID} WHERE id IN ({})",
            list(ids)
        ),
    }
}

/// The rows to deliver after a place, as many as the limits allow. The index is enough to choose them: only the payloads that leave are read.
/// `found` counts those that only the bytes leave out.
fn pending(next: &Next) -> String {
    let Next {
        after: (date, id),
        until,
        rows,
        bytes,
        payload,
        ..
    } = next;
    // No row is older than 1970.
    let (id, date) = match date {
        ..0 => (0, 0),
        _ => (*id, *date),
    };
    let moment =
        |date: Date| format!("CAST('1970-01-01' AS DATETIME(6)) + INTERVAL {date} MICROSECOND");
    let (id, date, until) = (hex(id), moment(date), moment(*until));
    format!(
        "SELECT STRAIGHT_JOIN r.id, CAST(channel AS BINARY), partition_key, IF(p.size <= {payload}, payload, NULL), priority, max_attempts, {RUN_AT},
           found, state = 5
         FROM (
           SELECT id, due, size, COUNT(*) OVER () AS found, ROW_NUMBER() OVER w AS place, SUM(IF(size <= {payload}, size, 0)) OVER w AS bytes
           FROM (
             SELECT id, due, size FROM solid_engine_outbox FORCE INDEX (solid_engine_outbox_pending)
             WHERE due >= {date} AND (due > {date} OR id > {id}) AND due <= {until} ORDER BY due, id LIMIT {rows}
           ) p WINDOW w AS (ORDER BY due, id)
         ) p JOIN {BY_ID_AS_R} ON r.id = p.id WHERE place = 1 OR bytes <= {bytes} ORDER BY p.due, p.id"
    )
}

/// The answers to `known`, then to `pending`.
fn read_batch(all: &[Vec<Columns>], next: &Next) -> Result<Batch, Failure> {
    let [known, rows] = all else {
        return Err(ANSWERED.into());
    };
    let found = rows.first().map_or(Ok(0), |row| get(row, 7))?;
    let rows: Vec<Row> = rows.iter().map(read_row).collect::<Result<_, _>>()?;
    let mut link = None;
    for row in known {
        if get::<Option<Vec<u8>>>(row, 0)?.is_some() {
            link = Some(id(row, 0)?);
        }
    }
    Ok(Batch {
        link: link.ok_or(NO_CONTROL)?,
        known: read_known(std::slice::from_ref(known))?,
        end: rows.len() < next.rows && rows.len() as u64 == found,
        rows,
    })
}

fn read_control(row: &Columns) -> Result<Control, Failure> {
    Ok(Control {
        source: id(row, 0)?,
        state: SourceState::read(get(row, 1)?).ok_or("its state is unknown")?,
        engine: id(row, 2)?,
        link: id(row, 3)?,
        marks: get(row, 4)?,
        last_mark: get(row, 5)?,
        last_count: get(row, 6)?,
        finished: get(row, 7)?,
    })
}

/// The rows of an answer to `known`, without the link.
fn read_known(all: &[Vec<Columns>]) -> Result<Vec<Known>, Failure> {
    let mut known = Vec::new();
    for row in all.iter().flatten() {
        if get::<Option<Vec<u8>>>(row, 1)?.is_some() {
            known.push(read_one(row, 1)?);
        }
    }
    Ok(known)
}

/// From this column on.
fn read_one(row: &Columns, first: usize) -> Result<Known, Failure> {
    Ok(Known {
        id: id(row, first)?,
        state: state(row, first + 1)?,
        mark: get(row, first + 2)?,
        run_at: get(row, first + 3)?,
    })
}

fn read_row(row: &Columns) -> Result<Row, Failure> {
    Ok(Row {
        id: id(row, 0)?,
        channel: String::from_utf8_lossy(&get::<Vec<u8>>(row, 1)?).into(),
        key: get(row, 2)?,
        payload: get(row, 3)?,
        priority: get(row, 4)?,
        max_attempts: get(row, 5)?,
        run_at: get(row, 6)?,
        again: get(row, 8)?,
    })
}

fn get<T: FromValue>(row: &Columns, column: usize) -> Result<T, Failure> {
    let value = row.get_opt(column).ok_or(ANSWERED)?;
    value.map_err(|_| ANSWERED.into())
}

fn state(row: &Columns, column: usize) -> Result<RowState, Failure> {
    Ok(RowState::read(get(row, column)?).ok_or(NO_STATE)?)
}

fn id(row: &Columns, column: usize) -> Result<u128, Failure> {
    let bytes: Vec<u8> = get(row, column)?;
    let bytes: [u8; 16] = bytes.try_into().map_err(|_| ANSWERED)?;
    Ok(u128::from_be_bytes(bytes))
}

fn hex(id: u128) -> String {
    format!("X'{id:032x}'")
}

fn list(ids: &[u128]) -> String {
    ids.iter().map(|id| hex(*id)).collect::<Vec<_>>().join(",")
}

/// The owner of a source, 0 if there is none.
fn owner(engine: u128) -> String {
    match engine {
        0 => "NULL".into(),
        _ => hex(engine),
    }
}

/// One of the functions of the lock of a source, which the whole server shares.
fn lock(function: &str, source: u128, more: &str) -> String {
    format!("SELECT {function}('solid_engine_outbox_{source:032x}'{more})")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_servers_that_cannot_keep_their_word_are_refused() {
        let why = |changed: &[(&str, &str)]| {
            let usual = [
                ("read_only", "OFF"),
                ("innodb_read_only", "OFF"),
                ("wsrep_on", "OFF"),
                ("innodb_doublewrite", "ON"),
                ("innodb_flush_method", "O_DIRECT"),
                ("log_bin", "ON"),
                ("binlog_format", "MIXED"),
                ("Slaves_running", "0"),
            ];
            let all = usual.iter().chain(changed);
            let all = all.map(|(name, value)| (name.to_string(), value.to_string()));
            can_serve(&all.collect()).err().map(|Failure(why)| why)
        };
        assert_eq!(why(&[]), None);
        assert_eq!(
            why(&[("log_bin", "OFF"), ("binlog_format", "STATEMENT")]),
            None
        );
        for (name, value, reason) in [
            ("read_only", "ON", "only accepts reads"),
            ("read_only", "NO_LOCK_NO_ADMIN", "only accepts reads"),
            ("innodb_read_only", "ON", "only accepts reads"),
            ("tx_read_only", "ON", "only accepts reads"),
            ("Slaves_running", "1", "is a replica"),
            ("wsrep_on", "ON", "Galera"),
            ("innodb_doublewrite", "OFF", "can lose"),
            ("innodb_flush_method", "nosync", "can lose"),
            ("binlog_format", "STATEMENT", "ROW or MIXED"),
            ("binlog_storage_engine", "innodb", "in InnoDB"),
        ] {
            let why = why(&[(name, value)]).unwrap_or_default();
            assert!(why.contains(reason), "{name} = {value}: {why}");
        }
    }

    #[test]
    fn only_the_versions_of_mariadb_that_are_qualified_are_accepted() {
        let accepts = |version: &str| fit(version).is_ok();
        for version in [
            "10.11.20-MariaDB-ubu2204-log",
            "11.8.10-MariaDB",
            "12.3.1-MariaDB",
        ] {
            assert!(accepts(version), "{version}");
        }
        for version in ["8.4.3", "10.6.20-MariaDB", "9.1.0-commercial", "MariaDB"] {
            assert!(!accepts(version), "{version}");
        }
    }
}
