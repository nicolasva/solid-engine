//! Sources in a SQLite file of this machine, with the tables of `sql/sqlite.sql`. The application writes in the same file, from its own process.
//!
//! The file has one writer at a time, and SQLite has no queue for them: a transaction that finds it busy asks again soon, without holding the thread
//! of its relay. None lasts longer than its own work: nothing here waits for an engine while it has the file.
//!
//! A commit of this session is on the disk when it returns (`synchronous = FULL`). Those of the application may not be: Rails asks for `NORMAL`, and
//! a power cut can lose its last commits, which everybody has seen. A commit of this session puts all the former ones on the disk, since they are in
//! the same journal. What a read has found is therefore never used before such a commit, and a read makes one of its own if somebody has written
//! since.

use crate::source::{
    Batch, Change, Control, Database, Date, Found, Known, Lost, Mark, Marked, Next, Old, Row,
    RowState, SourceState,
};
use rusqlite::{ffi, params, Connection, ErrorCode, OpenFlags, OptionalExtension};
use std::collections::HashSet;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

/// How an operator says, in the source, that one side was restored.
pub const DECLARATION: &str =
    "UPDATE solid_engine_outbox_source SET state = 3, link = randomblob(16)";
/// Version of the tables.
const FORMAT: i64 = 1;
/// How long a transaction waits for the writers of the application, and the pause between two attempts.
const BUSY: Duration = Duration::from_secs(10);
const PAUSE: Duration = Duration::from_millis(1);
/// The same, for the old rows: they can wait.
const BUSY_CLEAN: Duration = Duration::from_secs(1);
/// What the name of the lock has after the one of the database.
const LOCK: &str = "-solid-engine-outbox";

/// Settings of the session. The journal mode belongs to the file: it is only read.
const SETTINGS: &str = "
PRAGMA fullfsync = ON;
PRAGMA checkpoint_fullfsync = ON;
PRAGMA trusted_schema = OFF;
PRAGMA busy_timeout = 0";

const CONTROL: &str = "
SELECT source_id, state, coalesce(engine_id, zeroblob(16)), link, marks, last_mark, last_count, finished FROM solid_engine_outbox_source";
const KNOWN: &str =
    "SELECT state, coalesce(mark, 0), run_at FROM solid_engine_outbox WHERE id = ?1";
/// A payload that is larger than `?5` is not read.
const PENDING: &str = "
SELECT id, CAST(channel AS BLOB), partition_key, CASE WHEN length(payload) <= ?5 THEN payload END, priority, max_attempts, run_at, state = 5
FROM solid_engine_outbox WHERE state IN (0, 5) AND (run_at, id) > (?1, ?2) AND run_at <= ?3 ORDER BY run_at, id LIMIT ?4";
/// Rows without any job in the engine of a command, which may have been executed or lost (see `Lost`).
const LOST: &str = "
SELECT id FROM solid_engine_outbox WHERE CASE state WHEN 1 THEN mark > ?1 OR mark BETWEEN ?2 AND ?3 ELSE ?4 AND state IN (0, 2, 5) END";

/// Systems of files that SQLite cannot share between two machines, or between a machine and its guests. `fuse.` is the beginning of several names.
const SHARED: [&str; 16] = [
    "nfs",
    "nfs4",
    "cifs",
    "smb3",
    "smbfs",
    "9p",
    "virtiofs",
    "fuse.",
    "ceph",
    "glusterfs",
    "gfs2",
    "ocfs2",
    "lustre",
    "afs",
    "gpfs",
    "beegfs",
];

/// File of a database.
#[derive(Clone)]
pub struct Address(PathBuf);

impl Address {
    pub fn of(path: &Path) -> Self {
        Self(path.to_owned())
    }
}

/// Session with the database of a source, for a relay or a command. It has the lock of this source.
pub struct Session {
    /// Identity of the source.
    pub source: u128,
    connection: Connection,
    /// Dropped after the connection.
    lock: File,
    /// The file that is open, and its name: a restore can put another one there.
    path: PathBuf,
    file: (u64, u64),
    /// Everything that the others have written until this version is on the disk.
    durable: i64,
    /// Link that `look` has found.
    found: u128,
    warning: Option<String>,
}

impl Session {
    /// `patience`: how long another session can keep the lock of this source.
    pub async fn open(address: &Address, patience: Duration) -> Result<Self, String> {
        // Two names of the same file have the same lock.
        let real = address.0.canonicalize();
        let real = real.map_err(|e| format!("its file: {}", e.kind()))?;
        if let Some(system) = mounts().and_then(|mounts| shared(&mounts, &real)) {
            return Err(format!(
                "its file is on {system}: SQLite needs a disk of this machine"
            ));
        }
        let mut lock = real.clone().into_os_string();
        lock.push(LOCK);
        let mut options = OpenOptions::new();
        let lock = options.create(true).truncate(false).write(true).open(lock);
        let lock = lock.map_err(|e| format!("its lock: {}", e.kind()))?;
        let end = Instant::now() + patience;
        while !try_lock(&lock)? {
            if Instant::now() >= end {
                return Err("another session has the lock of this source".into());
            }
            sleep(Duration::from_millis(50)).await;
        }
        // Only now: closing this file would release the locks that another session of this process has.
        let warning = written_by(&real).and_then(warn);
        Self::start(address.0.clone(), lock, warning)
            .await
            .map_err(|Failure(why, _)| format!("opening: {why}"))
    }

    async fn start(path: PathBuf, lock: File, warning: Option<String>) -> Result<Self, Failure> {
        let file = identity(&path)?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let connection = Connection::open_with_flags(&path, flags)?;
        connection.execute_batch(SETTINGS)?;
        let end = Instant::now() + BUSY;
        let source = loop {
            match examine(&connection) {
                Err(Failure(_, true)) if Instant::now() < end => sleep(PAUSE).await,
                source => break source?,
            }
        };
        Ok(Self {
            source,
            connection,
            lock,
            path,
            file,
            durable: -1,
            found: 0,
            warning,
        })
    }

    /// Runs a whole transaction, again as long as another one has the file. If it fails, nothing of it stays.
    async fn attempt<T>(
        &self,
        what: &str,
        patience: Duration,
        mut work: impl FnMut(&Connection) -> Result<T, Failure>,
    ) -> Result<T, String> {
        let end = Instant::now() + patience;
        loop {
            let done = self.is_there().and_then(|()| work(&self.connection));
            let Err(Failure(why, busy)) = done else {
                return done.map_err(|Failure(why, _)| why);
            };
            if !self.connection.is_autocommit() {
                let end = self.connection.execute_batch("ROLLBACK");
                end.map_err(|e| format!("{what}: {why}, {}", Failure::from(e).0))?;
            }
            if !busy || Instant::now() >= end {
                return Err(format!("{what}: {why}"));
            }
            sleep(PAUSE).await;
        }
    }

    /// Fails if the name of the database is not the one of the open file any more.
    fn is_there(&self) -> Result<(), Failure> {
        match identity(&self.path)? == self.file {
            true => Ok(()),
            false => Err("its file has been replaced".into()),
        }
    }

    /// Puts on the disk everything that the others have written. The commit must change something: SQLite writes nothing otherwise.
    async fn wait_for_the_disk(&mut self, what: &str) -> Result<(), String> {
        let wait = self.attempt(what, BUSY, |c| {
            begin(c, "FULL")?;
            c.execute(
                "UPDATE solid_engine_outbox_source SET waits = waits + 1",
                [],
            )?;
            commit(c)
        });
        self.durable = wait.await?;
        Ok(())
    }

    /// Something that the owner of the database should change, if there is anything.
    pub async fn warning(&self) -> Result<Option<String>, String> {
        Ok(self.warning.clone())
    }
}

/// For the commands only.
impl Session {
    /// `look`, without its transaction: a command can last. Its lock keeps every relay away.
    pub async fn examine(&mut self, ids: &[u128]) -> Result<Found, String> {
        let found = self.attempt("opening", BUSY, |c| {
            c.execute_batch("BEGIN")?;
            let found = find(c, ids)?;
            c.execute_batch("COMMIT")?;
            Ok(found)
        });
        let found = found.await?;
        self.wait_for_the_disk("opening").await?;
        self.found = found.control.link;
        Ok(found)
    }

    /// Gives the lock of the source back for this time, then takes it again. Fails if another session has had it, or has changed the link: the
    /// former engine still runs. A success proves nothing: this engine may only be cut from the source for a while.
    pub async fn observe(&mut self, time: Duration) -> Result<(), String> {
        const RUNS: &str = "observation: the former engine still serves the source";
        let end = Instant::now() + time;
        loop {
            self.lock.unlock().map_err(|e| e.to_string())?;
            sleep(Duration::from_millis(100)).await;
            if !try_lock(&self.lock)? {
                return Err(RUNS.into());
            }
            let control = self.attempt("observation", BUSY, control).await?;
            if control.link != self.found {
                return Err(RUNS.into());
            }
            if Instant::now() >= end {
                return Ok(());
            }
        }
    }

    /// Number of rows in each state, in the order of the states.
    pub async fn count(&self) -> Result<Vec<(RowState, u64)>, String> {
        let count = self.attempt("count", BUSY, |c| {
            let text =
                "SELECT state, count(*) FROM solid_engine_outbox GROUP BY state ORDER BY state";
            let mut text = c.prepare(text)?;
            let rows = text.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.map(|row| {
                let (state, number): (i16, u64) = row?;
                Ok((RowState::read(state).ok_or(NO_STATE)?, number))
            })
            .collect()
        });
        count.await
    }

    /// Number of rows that `Change::lost` describes.
    pub async fn count_lost(&self, change: &Change) -> Result<u64, String> {
        let count = self.attempt("count", BUSY, |c| Ok(lost(c, change)?.len() as u64));
        count.await
    }

    /// Takes the source from its engine, whose jobs have all ended. `dead`: those that are dead.
    pub async fn release(&mut self, engine: u128, link: u128, dead: &[u128]) -> Result<(), String> {
        let found = self.found;
        let release = self.attempt("release", BUSY, |c| {
            begin(c, "FULL")?;
            for id in dead {
                c.prepare_cached(
                    "UPDATE solid_engine_outbox SET state = 6
                     WHERE state = 1 AND id = ?1 AND mark > (SELECT finished FROM solid_engine_outbox_source)",
                )?
                .execute([wire(*id)])?;
            }
            one(c.execute(
                "UPDATE solid_engine_outbox_source SET state = 2, engine_id = NULL, link = ?3, finished = marks WHERE link = ?1 AND engine_id = ?2",
                params![wire(found), wire(engine), wire(link)],
            )?)?;
            c.execute(
                "INSERT INTO solid_engine_outbox_log (action, former_engine_id) VALUES ('release', ?1)",
                [wire(engine)],
            )?;
            commit(c)
        });
        self.durable = release.await?;
        Ok(())
    }
}

impl Database for Session {
    async fn look(&mut self, ids: &[u128]) -> Result<Found, String> {
        // The lock of the file waits for the last transaction of any other relay.
        let found = self.attempt("opening", BUSY, |c| {
            begin(c, "FULL")?;
            find(c, ids)
        });
        let found = found.await?;
        self.found = found.control.link;
        Ok(found)
    }

    async fn take(&mut self, link: u128) -> Result<(), String> {
        let take = |c: &Connection| {
            let text = "UPDATE solid_engine_outbox_source SET link = ?1 WHERE link = ?2";
            one(c.execute(text, [wire(link), wire(self.found)])?)?;
            commit(c)
        };
        // Only once: after a failure, its transaction is over.
        self.durable = self.attempt("opening", Duration::ZERO, take).await?;
        Ok(())
    }

    async fn read(&mut self, next: &Next) -> Result<Batch, String> {
        let read = self.attempt("read", BUSY, |c| {
            c.execute_batch("BEGIN")?;
            let batch = read(c, next)?;
            let version = version(c)?;
            c.execute_batch("COMMIT")?;
            Ok((batch, version))
        });
        let (batch, version) = read.await?;
        let is_empty = batch.known.is_empty() && batch.rows.is_empty();
        if version != self.durable && !is_empty {
            self.wait_for_the_disk("read").await?;
        }
        Ok(batch)
    }

    async fn mark(
        &mut self,
        mark: &Mark<'_>,
        next: &Next,
    ) -> Result<Option<(Marked, Batch)>, String> {
        let done = self.attempt("mark", BUSY, |c| {
            begin(c, "FULL")?;
            let Some(marked) = write(c, mark)? else {
                c.execute_batch("ROLLBACK")?;
                return Ok(None);
            };
            let batch = read(c, next)?;
            Ok(Some((marked, batch, commit(c)?)))
        });
        Ok(done.await?.map(|(marked, batch, version)| {
            self.durable = version;
            (marked, batch)
        }))
    }

    async fn clean(&mut self, old: &Old) -> Result<(u64, bool), String> {
        let since = now() - old.keep.as_micros() as Date;
        let (link, from, rows) = (wire(old.link), old.from as i64, old.rows as i64);
        let find = self.attempt("old rows", BUSY_CLEAN, |c| {
            let mut text = c.prepare_cached(
                "SELECT id, mark, coalesce(delivered_at < ?4, 0)
                 FROM (SELECT id, mark, delivered_at FROM solid_engine_outbox WHERE state = 1 AND mark >= ?2 ORDER BY mark LIMIT ?3)
                 WHERE mark <= (SELECT min(finished, last_mark - 1) FROM solid_engine_outbox_source WHERE link = ?1)
                 ORDER BY mark",
            )?;
            let rows = text.query_map(params![link, from, rows, since], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
            Ok(rows.collect::<Result<Vec<([u8; 16], u64, bool)>, _>>()?)
        });
        let ended = find.await?;
        let gone: Vec<_> = ended.iter().filter(|(.., old)| *old).collect();
        if !gone.is_empty() {
            // A power cut can bring these rows back: nothing has to wait for the disk.
            let delete = self.attempt("old rows", BUSY_CLEAN, |c| {
                begin(c, "NORMAL")?;
                let text = "DELETE FROM solid_engine_outbox WHERE id = ?1 AND state = 1";
                let mut delete = c.prepare_cached(text)?;
                for (id, ..) in &gone {
                    delete.execute([id])?;
                }
                Ok(c.execute_batch("COMMIT")?)
            });
            delete.await?;
        }
        let first = ended.iter().find(|(.., old)| !old);
        let next = first
            .or(ended.last())
            .map_or(old.from, |(_, mark, _)| *mark);
        Ok((next, ended.len() == old.rows && !gone.is_empty()))
    }

    async fn change(&mut self, change: &Change) -> Result<(), String> {
        let found = self.found;
        let done = self.attempt(change.action, BUSY, |c| {
            begin(c, "FULL")?;
            rewrite(c, found, change)?;
            commit(c)
        });
        self.durable = done.await?;
        Ok(())
    }
}

const NO_STATE: &str = "the state of a row is unknown";

/// Why a request has failed, and whether another transaction has the file: the same one can then succeed later. The texts of SQLite name tables and
/// columns, never a value, but only its codes are repeated.
struct Failure(String, bool);

impl From<&str> for Failure {
    fn from(why: &str) -> Self {
        Self(why.into(), false)
    }
}

impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Self {
        let rusqlite::Error::SqliteFailure(e, _) = e else {
            return Self("unexpected answer".into(), false);
        };
        let busy = e.code == ErrorCode::DatabaseBusy || e.code == ErrorCode::DatabaseLocked;
        let code = e.extended_code.get();
        Self(format!("{} (SQLite {code})", ffi::code_to_str(code)), busy)
    }
}

impl From<std::io::Error> for Failure {
    fn from(e: std::io::Error) -> Self {
        Self(format!("its file: {}", e.kind()), false)
    }
}

/// Verifies the file and its tables. Returns the identity of the source.
fn examine(c: &Connection) -> Result<u128, Failure> {
    let journal: String = c.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    if journal != "wal" {
        return Err("its journal mode is not WAL: PRAGMA journal_mode = WAL".into());
    }
    let tables: i64 = c.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type = 'table' AND sql NOT LIKE 'CREATE VIRTUAL%'
           AND name IN ('solid_engine_outbox_source', 'solid_engine_outbox', 'solid_engine_outbox_log')",
        [],
        |r| r.get(0),
    )?;
    if tables != 3 {
        return Err("the three tables of the outbox are not in this file".into());
    }
    let text = "SELECT source_id, format FROM solid_engine_outbox_source";
    let control = c.query_row(text, [], |r| Ok((r.get(0)?, r.get(1)?)));
    let (source, format): ([u8; 16], i64) = control.optional()?.ok_or(NO_CONTROL)?;
    if format != FORMAT {
        let why = format!("its tables have the version {format}, not {FORMAT}");
        return Err(Failure(why, false));
    }
    Ok(u128::from_be_bytes(source))
}

const NO_CONTROL: &str = "its control row is missing";

fn control(c: &Connection) -> Result<Control, Failure> {
    let read = |r: &rusqlite::Row<'_>| {
        let id = |column| r.get(column).map(u128::from_be_bytes);
        let state = SourceState::read(r.get(1)?);
        Ok(state.map(|state| -> rusqlite::Result<Control> {
            Ok(Control {
                source: id(0)?,
                state,
                engine: id(2)?,
                link: id(3)?,
                marks: r.get(4)?,
                last_mark: r.get(5)?,
                last_count: r.get(6)?,
                finished: r.get(7)?,
            })
        }))
    };
    let control = c.query_row(CONTROL, [], read).optional()?;
    Ok(control.ok_or(NO_CONTROL)?.ok_or("its state is unknown")??)
}

fn find(c: &Connection, ids: &[u128]) -> Result<Found, Failure> {
    let control = control(c)?;
    let text = "SELECT count(*) FROM solid_engine_outbox WHERE mark = ?1 AND mark > 0";
    let last_rows = c.query_row(text, [control.last_mark as i64], |r| r.get(0))?;
    Ok(Found {
        last_rows,
        known: known(c, ids)?,
        control,
    })
}

fn known(c: &Connection, ids: &[u128]) -> Result<Vec<Known>, Failure> {
    let mut text = c.prepare_cached(KNOWN)?;
    let mut known = Vec::new();
    for id in ids {
        let row = text.query_row([wire(*id)], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)));
        if let Some((state, mark, run_at)) = row.optional()? {
            known.push(Known {
                id: *id,
                state: RowState::read(state).ok_or(NO_STATE)?,
                mark,
                run_at,
            });
        }
    }
    Ok(known)
}

fn read(c: &Connection, next: &Next) -> Result<Batch, Failure> {
    let link = c.prepare_cached("SELECT link FROM solid_engine_outbox_source")?;
    let link = { link }.query_row([], |r| r.get(0)).optional()?;
    let mut text = c.prepare_cached(PENDING)?;
    let ((date, id), limits) = (next.after, [next.rows, next.payload].map(|n| n as i64));
    let mut found = text.query(params![date, wire(id), next.until, limits[0], limits[1]])?;
    let (mut rows, mut bytes, mut whole) = (Vec::new(), 0, true);
    while let Some(row) = found.next()? {
        let row = read_row(row)?;
        bytes += row.payload.as_ref().map_or(0, Vec::len);
        if bytes > next.bytes && !rows.is_empty() {
            whole = false;
            break;
        }
        rows.push(row);
    }
    Ok(Batch {
        link: u128::from_be_bytes(link.ok_or(NO_CONTROL)?),
        known: known(c, &next.known)?,
        end: whole && rows.len() < next.rows,
        rows,
    })
}

fn read_row(row: &rusqlite::Row<'_>) -> Result<Row, Failure> {
    Ok(Row {
        id: u128::from_be_bytes(row.get(0)?),
        // SQLite accepts any bytes in a text. Such a name is no channel of the configuration: the row is refused, and holds nothing back.
        channel: String::from_utf8_lossy(row.get_ref(1)?.as_blob().map_err(|_| NO_TEXT)?).into(),
        key: row.get(2)?,
        payload: row.get(3)?,
        priority: row.get(4)?,
        max_attempts: row.get(5)?,
        run_at: row.get(6)?,
        again: row.get(7)?,
    })
}

const NO_TEXT: &str = "a channel is not a text";

/// The changes of a mark, unless the link is not the expected one.
fn write(c: &Connection, mark: &Mark<'_>) -> Result<Option<Marked>, Failure> {
    let text = "SELECT marks + 1, finished FROM solid_engine_outbox_source WHERE link = ?1 AND state = 1 AND engine_id = ?2";
    let owned = c
        .prepare_cached(text)?
        .query_row([wire(mark.expected), wire(mark.engine)], |r| {
            Ok((r.get(0)?, r.get(1)?))
        });
    let Some((marks, finished)): Option<(u64, u64)> = owned.optional()? else {
        return Ok(None);
    };
    let (number, date) = (marks as i64, now());
    let mut marked = Marked {
        marks,
        delivered: Vec::new(),
        blocked: Vec::new(),
        told: Vec::new(),
    };
    let mut deliver = c.prepare_cached(
        "UPDATE solid_engine_outbox SET state = 1, mark = ?2, delivered_at = ?3 WHERE id = ?1 AND state IN (0, 5) RETURNING run_at",
    )?;
    for id in mark.held {
        let row = deliver.query_row(params![wire(*id), number, date], |r| r.get(0));
        if let Some(run_at) = row.optional()? {
            marked.delivered.push((*id, run_at));
        }
    }
    let text =
        "UPDATE solid_engine_outbox SET state = 2, refusal = ?2 WHERE id = ?1 AND state IN (0, 5)";
    let mut block = c.prepare_cached(text)?;
    for (id, refusal) in mark.refused {
        block.execute(params![wire(*id), *refusal as i64])?;
        if !known(c, &[*id])?.is_empty() {
            marked.blocked.push(*id);
        }
    }
    let mut tell = c.prepare_cached("UPDATE solid_engine_outbox SET state = 6 WHERE id = ?1")?;
    for id in mark.dead {
        // A job that dies has never finished: a dead one whose row says so died in a former life, that a restored engine brings back.
        match known(c, &[*id])?.first() {
            Some(row) if row.state == RowState::Pending => continue,
            Some(row) if row.state == RowState::Delivered && row.mark > finished => {
                tell.execute([wire(*id)])?;
            }
            _ => {}
        }
        marked.told.push(*id);
    }
    c.prepare_cached(
        "UPDATE solid_engine_outbox_source SET link = ?1, marks = ?2, finished = max(finished, ?3), marked_at = ?4,
           last_mark = CASE WHEN ?5 > 0 THEN ?2 ELSE last_mark END, last_count = CASE WHEN ?5 > 0 THEN ?5 ELSE last_count END",
    )?
    .execute(params![
        wire(mark.link),
        number,
        mark.finished as i64,
        date,
        marked.delivered.len() as i64
    ])?;
    Ok(Some(marked))
}

fn lost(c: &Connection, change: &Change) -> Result<Vec<[u8; 16]>, Failure> {
    let Lost {
        waiting,
        above,
        between: (first, last),
    } = change.lost;
    let jobs: HashSet<[u8; 16]> = change.jobs.iter().copied().map(wire).collect();
    let mut text = c.prepare(LOST)?;
    let [above, first, last] = [above, first, last].map(|n| n as i64);
    let rows = text.query_map(params![above, first, last, waiting], |r| r.get(0))?;
    let rows = rows.filter(|id| !id.as_ref().is_ok_and(|id| jobs.contains(id)));
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The transaction of a command, without its end.
fn rewrite(c: &Connection, found: u128, change: &Change) -> Result<(), Failure> {
    let text = "UPDATE solid_engine_outbox SET state = 3 WHERE id = ?1 AND state <> 3";
    let mut doubt = c.prepare(text)?;
    let (mut uncertain, mut delivered) = (0, 0);
    let named = change.uncertain.iter().copied().map(wire);
    for id in lost(c, change)?.into_iter().chain(named) {
        uncertain += doubt.execute([id])?;
    }
    let text =
        "UPDATE solid_engine_outbox SET state = 1, mark = ?2, delivered_at = ?3 WHERE id = ?1";
    let (mut deliver, marks) = (c.prepare(text)?, change.marks as i64);
    for id in &change.delivered {
        delivered += deliver.execute(params![wire(*id), marks, now()])?;
    }
    let former = (change.former != 0).then(|| wire(change.former));
    one(c.execute(
        "UPDATE solid_engine_outbox_source SET state = 1, engine_id = ?3, link = ?4, marks = ?5, last_mark = ?5, last_count = ?6
         WHERE link = ?1 AND engine_id IS ?2",
        params![
            wire(found),
            former,
            wire(change.engine),
            wire(change.link),
            marks,
            delivered as i64
        ],
    )?)?;
    let details = format!("rows uncertain: {uncertain}, rows whose job goes on: {delivered}");
    c.execute(
        "INSERT INTO solid_engine_outbox_log (action, engine_id, former_engine_id, statement, details) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![change.action, wire(change.engine), former, change.statement, details],
    )?;
    Ok(())
}

/// The control row has been changed.
fn one(rows: usize) -> Result<(), Failure> {
    match rows {
        1 => Ok(()),
        _ => Err("its link has changed".into()),
    }
}

/// Begins a transaction that writes. `synchronous`: FULL if its commit must be on the disk.
fn begin(c: &Connection, synchronous: &str) -> Result<(), Failure> {
    let text = format!("PRAGMA synchronous = {synchronous}; BEGIN IMMEDIATE");
    Ok(c.execute_batch(&text)?)
}

/// Ends a transaction that writes. Returns the version of the file that the disk has then: nobody else can have written since its beginning.
fn commit(c: &Connection) -> Result<i64, Failure> {
    let version = version(c)?;
    c.execute_batch("COMMIT")?;
    Ok(version)
}

/// It changes when another connection has written.
fn version(c: &Connection) -> Result<i64, Failure> {
    Ok(c.query_row("PRAGMA data_version", [], |r| r.get(0))?)
}

fn now() -> Date {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |since| since.as_micros() as Date)
}

fn wire(id: u128) -> [u8; 16] {
    id.to_be_bytes()
}

fn identity(path: &Path) -> std::io::Result<(u64, u64)> {
    let file = path.metadata()?;
    Ok((file.dev(), file.ino()))
}

fn try_lock(lock: &File) -> Result<bool, String> {
    match lock.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(format!("its lock: {}", e.kind())),
    }
}

/// The version of SQLite that the header of a file names: one of those that have written in it.
fn written_by(path: &Path) -> Option<u32> {
    let mut header = [0; 100];
    File::open(path).ok()?.read_exact(&mut header).ok()?;
    Some(u32::from_be_bytes(header[96..].try_into().ok()?))
}

/// The versions that can damage a file when two connections write at the same time: <https://www.sqlite.org/wal.html#walresetbug>.
fn warn(version: u32) -> Option<String> {
    let (minor, patch) = (version / 1000 % 1000, version % 1000);
    let is_correct = match minor {
        44 => patch >= 6,
        50 => patch >= 7,
        51 => patch >= 3,
        _ => minor > 51,
    };
    (version / 1_000_000 == 3 && !is_correct).then(|| {
        let defect = "a rare defect that can damage a file with several connections: the application needs 3.51.3 or later";
        format!("Warning: SQLite 3.{minor}.{patch} has written in this file, and it has {defect}")
    })
}

/// The mounted systems of files, on Linux. Elsewhere, nothing says it.
fn mounts() -> Option<String> {
    std::fs::read_to_string("/proc/self/mountinfo").ok()
}

/// The system of files of this path, if it is a shared one.
fn shared(mounts: &str, path: &Path) -> Option<String> {
    let read = |line: &str| {
        let (mount, system) = line.split_once(" - ")?;
        let point = mount.split(' ').nth(4)?.replace("\\040", " ");
        let system = system.split(' ').next()?.to_owned();
        path.starts_with(&point).then_some((point.len(), system))
    };
    // The last one hides the others.
    let (_, system) = mounts.lines().filter_map(read).max_by_key(|(n, _)| *n)?;
    let is_shared = |name: &str| match name.strip_suffix('.') {
        Some(_) => system.starts_with(name),
        None => system == name,
    };
    SHARED.iter().any(|name| is_shared(name)).then_some(system)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shared_disk_is_seen() {
        let mounts = "\
21 1 8:1 / / rw - ext4 /dev/sda1 rw
22 21 0:5 / /srv rw shared:3 - nfs4 files:/srv rw
23 22 8:2 / /srv/my\\040disk rw - xfs /dev/sdb rw
24 21 0:6 / /host rw - fuse.sshfs host: rw
25 21 0:7 / /old rw - ext4 /dev/sdc rw
26 21 0:8 / /old rw - cifs //files rw";
        let on = |path: &str| shared(mounts, Path::new(path));
        assert_eq!(on("/var/app.sqlite3"), None);
        assert_eq!(on("/srvother/app.sqlite3"), None);
        assert_eq!(on("/srv/app.sqlite3").as_deref(), Some("nfs4"));
        assert_eq!(on("/srv/my disk/app.sqlite3"), None);
        assert_eq!(on("/host/app.sqlite3").as_deref(), Some("fuse.sshfs"));
        assert_eq!(on("/old/app.sqlite3").as_deref(), Some("cifs"));
    }

    #[test]
    fn only_a_version_with_the_defect_has_a_warning() {
        for version in [3_007_000, 3_044_005, 3_046_001, 3_050_006, 3_051_002] {
            assert!(warn(version).is_some(), "{version}");
        }
        for version in [0, 3_044_006, 3_050_007, 3_051_003, 3_055_000] {
            assert_eq!(warn(version), None, "{version}");
        }
    }
}
