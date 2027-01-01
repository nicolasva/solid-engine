//! A real SQLite file does what the tables of the simulation do.
//!
//! `OUTBOX_SEEDS=<first>:<count>` runs other sequences of orders.
#![cfg(feature = "sqlite")]
#[path = "../../solid-engine-core/tests/outbox_reference/random.rs"]
mod random;
mod tables;

use random::Random;
use rusqlite::{params, Connection};
use solid_engine_outbox::source::{
    Change, Control, Database, Lost, Mark, Next, Old, Refusal, Row, RowState, SourceState,
};
use solid_engine_outbox::sqlite::{Address, Session, DECLARATION};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tables::{Line, Tables};

const TABLES: &str = include_str!("../sql/sqlite.sql");
const ENGINE: u128 = 77;
/// 2026-01-01, in microseconds.
const DATE: i64 = 1_767_225_600_000_000;
/// The same, for the age of a delivery.
const HOUR: i64 = 3_600_000_000;

fn run<T>(test: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    runtime.unwrap().block_on(test)
}

/// A directory that disappears with its test.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("outbox-sqlite-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn file(&self) -> PathBuf {
        self.0.join("app.sqlite3")
    }

    /// A file with the tables, and a connection of the application, with the settings of Rails.
    fn database(&self) -> Connection {
        let connection = application(&self.file());
        connection
            .execute_batch(&format!("PRAGMA journal_mode = WAL; {TABLES}"))
            .unwrap();
        connection
    }

    /// The same, with an owner.
    fn attached(&self) -> Connection {
        let connection = self.database();
        let text = "UPDATE solid_engine_outbox_source SET state = 1, engine_id = ?1";
        connection.execute(text, [wire(ENGINE)]).unwrap();
        connection
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn application(path: &Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch("PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 10000")
        .unwrap();
    connection
}

async fn open(path: &Path) -> Session {
    let address = Address::of(path);
    let session = Session::open(&address, Duration::from_secs(10));
    session.await.unwrap()
}

async fn refusal(path: &Path) -> String {
    let opened = Session::open(&Address::of(path), Duration::ZERO).await;
    opened.err().expect("opened")
}

fn wire(id: u128) -> [u8; 16] {
    id.to_be_bytes()
}

fn control(connection: &Connection) -> Control {
    let columns = "source_id, state, coalesce(engine_id, zeroblob(16)), link, marks, last_mark, last_count, finished";
    let text = format!("SELECT {columns} FROM solid_engine_outbox_source");
    let read = |r: &rusqlite::Row<'_>| {
        let id = |column| r.get(column).map(u128::from_be_bytes);
        Ok(Control {
            source: id(0)?,
            state: SourceState::read(r.get(1)?).unwrap(),
            engine: id(2)?,
            link: id(3)?,
            marks: r.get(4)?,
            last_mark: r.get(5)?,
            last_count: r.get(6)?,
            finished: r.get(7)?,
        })
    };
    connection.query_row(&text, [], read).unwrap()
}

struct Comparison {
    dir: Dir,
    random: Random,
    application: Connection,
    session: Option<Session>,
    tables: Tables,
    /// Rows deleted for their age, commands done, commands refused, releases.
    done: [usize; 4],
}

impl Comparison {
    async fn new(seed: u64) -> Self {
        let dir = Dir::new();
        let application = dir.attached();
        Self {
            random: Random(seed),
            session: Some(open(&dir.file()).await),
            tables: Tables {
                date: DATE,
                control: control(&application),
                lines: BTreeMap::new(),
            },
            application,
            dir,
            done: [0; 4],
        }
    }

    /// Some identifiers: most of them are those of a row.
    fn some(&mut self, most: usize) -> Vec<u128> {
        let all: Vec<u128> = self.tables.lines.keys().copied().collect();
        let mut some = BTreeSet::new();
        for _ in 0..self.random.below(most + 1) {
            some.extend(self.random.pick(&all));
        }
        if self.random.one_in(4) {
            some.insert(self.random.next() as u128);
        }
        some.into_iter().collect()
    }

    fn next(&mut self) -> Next {
        let random = &mut self.random;
        let places = self.tables.lines.values();
        let places: Vec<_> = places.map(|l| (l.row.run_at, l.row.id)).collect();
        let place = random.pick(&places).filter(|_| random.one_in(2));
        let last = random.pick(&places).filter(|_| random.one_in(2));
        let (rows, bytes, payload) = (
            random.pick(&[0, 1, 2, 5, 1000]).unwrap(),
            random.pick(&[0, 1, 200, 6_000, 8 << 20]).unwrap(),
            random.pick(&[0, 10, 4_999, 1 << 20]).unwrap(),
        );
        Next {
            after: place.unwrap_or((i64::MIN, 0)),
            until: last.map_or(DATE + random.below(6_000_000) as i64, |place| place.0),
            rows,
            bytes,
            payload,
            known: self.some(6),
        }
    }

    async fn step(&mut self) {
        self.tables.date += 1;
        match self.random.below(24) {
            0..=4 => self.insert(),
            5..=7 => self.touch(),
            8..=10 => {
                let next = self.next();
                let batch = self.session().read(&next).await.unwrap();
                assert_eq!(batch, self.tables.read(&next), "{next:?}");
            }
            11..=16 => self.mark().await,
            17 => self.age(),
            18..=20 => self.clean().await,
            21 => self.change().await,
            22 => self.leave().await,
            _ => self.open().await,
        }
        self.verify();
    }

    fn insert(&mut self) {
        for _ in 0..1 + self.random.below(5) {
            let random = &mut self.random;
            let id = ((random.next() as u128) << 64) | random.next() as u128;
            let mut bytes = |n: usize| (0..n).map(|_| random.next() as u8).collect::<Vec<u8>>();
            let key = bytes(3);
            let size = random.pick(&[0, 1, 100, 5_000]).unwrap();
            let payload = (0..size).map(|_| random.next() as u8).collect();
            let row = Row {
                id,
                channel: random
                    .pick(&["mails", "bills", "", "é🎉\"'\\"])
                    .unwrap()
                    .into(),
                key: key[..random.below(4)].to_vec(),
                payload: Some(payload),
                priority: random.below(256) as i32,
                max_attempts: random.pick(&[0, 1, i32::MAX]).unwrap(),
                run_at: DATE + (random.below(5) * 1_000_000 + random.below(3)) as i64,
                again: false,
            };
            let text = "INSERT INTO solid_engine_outbox (id, channel, partition_key, payload, priority, max_attempts, run_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";
            let values = params![
                wire(id),
                row.channel,
                row.key,
                row.payload,
                row.priority,
                row.max_attempts,
                row.run_at
            ];
            self.application.execute(text, values).unwrap();
            let line = Line {
                row,
                state: RowState::Pending,
                mark: 0,
                delivered: 0,
                refusal: None,
                locked: false,
                kept: false,
            };
            self.tables.lines.insert(id, line);
        }
    }

    /// An operator changes a row, or deletes it.
    fn touch(&mut self) {
        let all: Vec<u128> = self.tables.lines.keys().copied().collect();
        let Some(id) = self.random.pick(&all) else {
            return;
        };
        let state = self.random.below(8) as i16;
        let text = match RowState::read(state) {
            Some(read) => {
                self.tables.lines.get_mut(&id).unwrap().state = read;
                format!("UPDATE solid_engine_outbox SET state = {state}, mark = coalesce(mark, 0) WHERE id = ?1")
            }
            None => {
                self.tables.lines.remove(&id);
                "DELETE FROM solid_engine_outbox WHERE id = ?1".into()
            }
        };
        self.application.execute(&text, [wire(id)]).unwrap();
    }

    async fn mark(&mut self) {
        let (mut held, mut refused, mut dead) = (vec![], vec![], vec![]);
        let reasons = [
            Refusal::InvalidId,
            Refusal::PayloadTooLarge,
            Refusal::IdTaken,
            Refusal::UnknownChannel,
            Refusal::InvalidValue,
        ];
        // The jobs of the marks up to `finished` have ended: a death that comes back must not be told, not even for the last one.
        let control = &self.tables.control;
        let last = |l: &&Line| l.state == RowState::Delivered && l.mark == control.finished;
        let ended = self.tables.lines.values().find(last).map(|l| l.row.id);
        dead.extend(ended.filter(|_| self.random.one_in(2)));
        for id in self.some(12) {
            if dead.contains(&id) {
                continue;
            }
            match self.random.below(4) {
                0 | 1 => held.push(id),
                2 => refused.push((id, self.random.pick(&reasons).unwrap())),
                _ => dead.push(id),
            }
        }
        let marks = self.tables.lines.values().filter(|l| l.mark > 0);
        let marks: Vec<u64> = marks.map(|l| l.mark).collect();
        let control = &self.tables.control;
        let finished = self.random.below(control.marks as usize + 1) as u64;
        let of_a_row = self.random.pick(&marks).filter(|m| *m <= control.marks);
        let mark = Mark {
            engine: ENGINE + self.random.one_in(20) as u128,
            expected: control.link + self.random.one_in(10) as u128,
            link: self.random.next() as u128 + 1,
            finished: of_a_row.unwrap_or(finished),
            held: &held,
            refused: &refused,
            dead: &dead,
        };
        let next = self.next();
        // An operator changes the state of the source, and forgets its link.
        let taken = self.random.one_in(20);
        if taken {
            self.declare(SourceState::Restored);
        }
        let done = self.session().mark(&mark, &next).await.unwrap();
        let expected = self.tables.mark(&mark);
        let expected = expected.map(|marked| (marked, self.tables.read(&next)));
        assert_eq!(done, expected, "{mark:?} {next:?}");
        if taken {
            self.declare(SourceState::Attached);
        }
    }

    /// Some deliveries become old.
    fn age(&mut self) {
        for id in self.some(6) {
            let Some(line) = self.tables.lines.get_mut(&id) else {
                continue;
            };
            if line.delivered > 0 {
                line.delivered = self.tables.date - 2 * HOUR;
                let text = "UPDATE solid_engine_outbox SET delivered_at = (unixepoch() - 7200) * 1000000 WHERE id = ?1";
                self.application.execute(text, [wire(id)]).unwrap();
            }
        }
    }

    async fn clean(&mut self) {
        let random = &mut self.random;
        let control = &self.tables.control;
        let mut old = Old {
            link: control.link + random.one_in(10) as u128,
            keep: random
                .pick(&[Duration::ZERO, Duration::from_micros(HOUR as u64)])
                .unwrap(),
            from: random.below(control.marks as usize + 2) as u64,
            rows: 1000,
        };
        // The rows of one mark have no order: a page ends with all of them.
        let marks: Vec<u64> = self.tables.ended(&old).iter().map(|l| l.mark).collect();
        let ends = (1..=marks.len()).filter(|n| marks.get(*n) != Some(&marks[n - 1]));
        let ends: Vec<usize> = ends.collect();
        if let Some(rows) = random.pick(&ends).filter(|_| random.one_in(2)) {
            old.rows = rows;
        }
        // A delivery of this very microsecond is not old yet.
        std::thread::sleep(Duration::from_micros(2));
        let done = self.session().clean(&old).await.unwrap();
        let before = self.tables.lines.len();
        assert_eq!(done, self.tables.clean(&old), "{old:?}");
        self.done[0] += before - self.tables.lines.len();
    }

    /// The transaction of a command, and what it has looked at before.
    async fn change(&mut self) {
        let ids = self.some(20);
        let found = self.session().examine(&ids).await.unwrap();
        let expected = self.tables.look(&ids);
        assert_eq!(format!("{found:?}"), format!("{expected:?}"));

        let (jobs, uncertain, delivered) = (self.some(20), self.some(5), self.some(5));
        let random = &mut self.random;
        let control = &self.tables.control;
        let mut mark = || random.below(control.marks as usize + 2) as u64;
        let (above, first, last) = (mark(), mark(), mark());
        let change = Change {
            former: control.engine + random.one_in(10) as u128,
            engine: ENGINE,
            link: random.next() as u128 + 1,
            marks: control.marks + 1 + random.below(1000) as u64,
            jobs,
            uncertain,
            delivered,
            lost: Lost {
                waiting: random.one_in(4),
                // Most rows are not lost.
                above: if random.one_in(3) {
                    above
                } else {
                    control.marks
                },
                between: if random.one_in(3) {
                    (first, last)
                } else {
                    (1, 0)
                },
            },
            action: "reconcile",
            statement: random.one_in(2).then(|| "é'".into()),
        };
        let lost: BTreeSet<u128> = self.tables.lost(&change).into_iter().collect();
        let count = self.session().count_lost(&change).await.unwrap();
        assert_eq!(count, lost.len() as u64, "{change:?}");
        let link = self.tables.control.link;
        if self.random.one_in(10) {
            // Somebody else changes the source before the transaction.
            self.tables.control.link += 1;
            let text = "UPDATE solid_engine_outbox_source SET link = ?1";
            let link = wire(self.tables.control.link);
            self.application.execute(text, [link]).unwrap();
        }
        let becomes_uncertain = |id: &&u128| {
            let line = self.tables.lines.get(id);
            !lost.contains(id) && line.is_some_and(|l| l.state != RowState::Uncertain)
        };
        let others = change.uncertain.iter().filter(becomes_uncertain).count();
        let has_row = |id: &&u128| self.tables.lines.contains_key(id);
        let details = format!(
            "rows uncertain: {}, rows whose job goes on: {}",
            lost.len() + others,
            change.delivered.iter().filter(has_row).count()
        );
        let done = self.session().change(&change).await;
        if let Err(why) = self.tables.change(link, &change) {
            assert_eq!(done.unwrap_err(), format!("reconcile: {why}"));
            self.done[2] += 1;
            return;
        }
        done.unwrap();
        let said = [change.statement, Some(details)];
        self.log("reconcile", ENGINE, change.former, said);
        self.done[1] += 1;
    }

    /// An operator declares a restore, or the engine gives the source up. Then the source goes to an engine by a command.
    async fn leave(&mut self) {
        match self.random.one_in(2) {
            true => self.declare(SourceState::Restored),
            false => self.release().await,
        }
        while self.tables.control.state != SourceState::Attached {
            self.verify();
            self.change().await;
        }
    }

    async fn release(&mut self) {
        let (dead, link) = (self.some(12), self.random.next() as u128 + 1);
        self.session().examine(&[]).await.unwrap();
        if self.random.one_in(4) {
            let done = self.session().release(ENGINE + 1, link, &dead).await;
            assert_eq!(done.unwrap_err(), "release: its link has changed");
            return;
        }
        self.session().release(ENGINE, link, &dead).await.unwrap();
        let control = &mut self.tables.control;
        for id in dead {
            if let Some(line) = self.tables.lines.get_mut(&id) {
                if line.state == RowState::Delivered && line.mark > control.finished {
                    line.state = RowState::Dead;
                }
            }
        }
        (control.state, control.engine) = (SourceState::Released, 0);
        (control.link, control.finished) = (link, control.marks);
        self.log("release", 0, ENGINE, [None, None]);
        self.done[3] += 1;
    }

    /// The last line of the log of the source.
    fn log(&self, action: &str, engine: u128, former: u128, said: [Option<String>; 2]) {
        let text = "SELECT action, coalesce(engine_id, zeroblob(16)), coalesce(former_engine_id, zeroblob(16)), statement, details
            FROM solid_engine_outbox_log ORDER BY rowid DESC LIMIT 1";
        let written = self.application.query_row(text, [], |r| {
            let id = |column| r.get(column).map(u128::from_be_bytes);
            let action: String = r.get(0)?;
            Ok((action, id(1)?, id(2)?, [r.get(3)?, r.get(4)?]))
        });
        assert_eq!(written.unwrap(), (action.into(), engine, former, said));
    }

    fn declare(&mut self, state: SourceState) {
        let text = "UPDATE solid_engine_outbox_source SET state = ?1";
        self.application.execute(text, [state as i16]).unwrap();
        self.tables.control.state = state;
    }

    /// A relay opens the source, in the same session or in another one.
    async fn open(&mut self) {
        if self.random.one_in(2) {
            self.session = None;
            self.session = Some(open(&self.dir.file()).await);
        }
        let (ids, link) = (self.some(6), self.random.next() as u128 + 1);
        let found = self.session().look(&ids).await.unwrap();
        let expected = self.tables.look(&ids);
        assert_eq!(format!("{found:?}"), format!("{expected:?}"));
        self.session().take(link).await.unwrap();
        self.tables.control.link = link;
    }

    fn session(&mut self) -> &mut Session {
        self.session.as_mut().unwrap()
    }

    fn verify(&self) {
        assert_eq!(control(&self.application), self.tables.control);
        let mut text = self
            .application
            .prepare_cached(
                "SELECT id, state, coalesce(mark, 0), refusal, coalesce(delivered_at > (unixepoch() - 3600) * 1000000, false)
                 FROM solid_engine_outbox ORDER BY id",
            )
            .unwrap();
        let rows = text.query_map([], |r| {
            let id = u128::from_be_bytes(r.get(0)?);
            Ok((id, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        });
        let found: Vec<(u128, i16, u64, Option<i16>, bool)> =
            rows.unwrap().collect::<Result<_, _>>().unwrap();
        let expected = self.tables.lines.iter().map(|(id, l)| {
            let refusal = l.refusal.map(|r| r as i16);
            let is_recent = l.delivered > self.tables.date - HOUR;
            (*id, l.state as i16, l.mark, refusal, is_recent)
        });
        assert_eq!(found, expected.collect::<Vec<_>>());
    }
}

#[test]
fn every_answer_is_the_one_of_the_tables_in_memory() {
    let seeds = std::env::var("OUTBOX_SEEDS").unwrap_or("1:10".into());
    let (first, count) = seeds.split_once(':').unwrap();
    let (first, count): (u64, u64) = (first.parse().unwrap(), count.parse().unwrap());
    let mut done = [0; 4];
    run(async {
        for seed in first..first + count {
            let mut comparison = Comparison::new(seed).await;
            for step in 0..300 {
                println!("OUTBOX_SEEDS={seed}:1, step {step}");
                comparison.step().await;
            }
            let control = &comparison.tables.control;
            assert!(control.marks > 20 && control.last_mark > 0, "{control:?}");
            for (sum, number) in done.iter_mut().zip(comparison.done) {
                *sum += number;
            }
        }
    });
    // A few seeds are enough for every kind of order, one is not.
    assert!(count < 5 || done.into_iter().all(|n| n > 0), "{done:?}");
}

/// What one row needs to be delivered, and what a relay asks after it.
fn first_mark<'a>(control: &Control, held: &'a [u128]) -> (Mark<'a>, Next) {
    let mark = Mark {
        engine: control.engine,
        expected: control.link,
        link: 1,
        finished: 0,
        held,
        refused: &[],
        dead: &[],
    };
    let next = Next {
        known: held.to_vec(),
        after: (i64::MIN, 0),
        until: i64::MAX,
        rows: 10,
        bytes: 1 << 20,
        payload: 1 << 20,
    };
    (mark, next)
}

fn insert(connection: &Connection, id: u128) {
    let text = "INSERT INTO solid_engine_outbox (id, channel, payload) VALUES (?1, 'mails', x'01')";
    connection.execute(text, [wire(id)]).unwrap();
}

fn count(connection: &Connection, condition: &str) -> usize {
    let text = format!("SELECT count(*) FROM solid_engine_outbox WHERE {condition}");
    connection.query_row(&text, [], |r| r.get(0)).unwrap()
}

/// The locks of SQLite belong to the process: closing the file anywhere in it gives them all back. Another process that leaves the file could then
/// believe that it is the last one, and remove the journal that this one still uses: SQLite 3.46 does.
#[test]
#[cfg(target_os = "linux")]
fn a_session_that_is_refused_leaves_the_locks_of_the_other_one() {
    use std::os::unix::fs::MetadataExt;
    let dir = Dir::new();
    dir.attached();
    let file = format!(":{} ", dir.file().metadata().unwrap().ino());
    let locks = || {
        let all = std::fs::read_to_string("/proc/locks").unwrap();
        all.lines().filter(|l| l.contains(&file)).count()
    };
    run(async {
        let _relay = open(&dir.file()).await;
        assert_eq!(locks(), 1);
        let why = refusal(&dir.file()).await;
        assert_eq!(why, "another session has the lock of this source");
        assert_eq!(locks(), 1);
    });
}

/// The transactions of the application are short, but there can be one at any moment: the relay waits for its end, and its thread does other things.
#[test]
fn a_busy_file_is_asked_again() {
    let dir = Dir::new();
    let application = dir.attached();
    insert(&application, 5);
    run(async {
        let mut relay = open(&dir.file()).await;
        let control = control(&application);
        application.execute_batch("BEGIN IMMEDIATE").unwrap();
        insert(&application, 6);
        let (mark, next) = first_mark(&control, &[5]);
        let began = Instant::now();
        let end = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            application.execute_batch("COMMIT").unwrap();
        };
        let (marked, ()) = futures_util::future::join(relay.mark(&mark, &next), end).await;
        assert!(began.elapsed() >= Duration::from_millis(300));
        let (marked, batch) = marked.unwrap().unwrap();
        assert_eq!(marked.delivered.len(), 1);
        // The transaction that it has waited for is over: its row is there.
        assert_eq!(batch.rows.iter().map(|r| r.id).collect::<Vec<_>>(), [6]);
    });
    assert_eq!(count(&application, "state = 1"), 1);
}

/// The relay has the file while it opens the source, and a late mark then changes nothing.
#[test]
fn a_late_mark_changes_nothing() {
    let dir = Dir::new();
    let application = dir.attached();
    insert(&application, 5);
    let found = control(&application);
    run(async {
        // The lock of the source is not what protects it here.
        let mut late = open(&dir.file()).await;
        std::fs::remove_file(lock(&dir.file())).unwrap();
        let mut opening = open(&dir.file()).await;
        opening.look(&[]).await.unwrap();
        let (mark, next) = first_mark(&found, &[5]);
        let end = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            opening.take(9).await.unwrap();
        };
        let (marked, ()) = futures_util::future::join(late.mark(&mark, &next), end).await;
        assert_eq!(marked, Ok(None));
    });
    assert_eq!(count(&application, "state = 0"), 1);
    assert_eq!(control(&application).link, 9);
}

fn lock(path: &Path) -> PathBuf {
    let mut name = path.canonicalize().unwrap().into_os_string();
    name.push("-solid-engine-outbox");
    name.into()
}

/// An opening that stops leaves the file to the others.
#[test]
fn a_session_that_ends_gives_everything_back() {
    let dir = Dir::new();
    let application = dir.attached();
    run(async {
        let mut relay = open(&dir.file()).await;
        relay.look(&[]).await.unwrap();
        let other = refusal(&dir.file()).await;
        assert!(other.contains("another session has the lock"), "{other}");
        // Another name of the same file has the same lock.
        let link = dir.0.join("link");
        std::os::unix::fs::symlink(dir.file(), &link).unwrap();
        assert!(refusal(&link).await.contains("another session"));
        drop(relay);
        application
            .execute_batch("PRAGMA busy_timeout = 0")
            .unwrap();
        insert(&application, 5);
        open(&dir.file()).await;
    });
}

#[test]
fn a_file_that_is_replaced_is_not_served_any_more() {
    let dir = Dir::new();
    let application = dir.attached();
    insert(&application, 5);
    let found = control(&application);
    run(async {
        let mut relay = open(&dir.file()).await;
        let copy = dir.0.join("copy");
        application
            .execute("VACUUM INTO ?1", [copy.to_str()])
            .unwrap();
        std::fs::rename(&copy, dir.file()).unwrap();
        let (mark, next) = first_mark(&found, &[5]);
        let why = relay.mark(&mark, &next).await.unwrap_err();
        assert_eq!(why, "mark: its file has been replaced");
        assert!(relay.read(&next).await.unwrap_err().contains("replaced"));
        std::fs::remove_file(dir.file()).unwrap();
        assert!(relay.read(&next).await.unwrap_err().contains("not found"));
    });
    assert_eq!(count(&application, "state = 0"), 1);
}

#[test]
fn an_engine_that_still_runs_is_seen() {
    let dir = Dir::new();
    let application = dir.attached();
    run(async {
        let mut command = open(&dir.file()).await;
        command.examine(&[]).await.unwrap();
        command.observe(Duration::from_millis(300)).await.unwrap();
        // It takes the lock as soon as it is free.
        let former = async {
            let session = open(&dir.file()).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            drop(session);
        };
        let time = Duration::from_secs(5);
        let (seen, ()) = futures_util::future::join(command.observe(time), former).await;
        assert!(seen.unwrap_err().contains("still serves the source"));
        drop(command);

        let mut command = open(&dir.file()).await;
        command.examine(&[]).await.unwrap();
        application.execute_batch(DECLARATION).unwrap();
        let seen = command.observe(Duration::ZERO).await.unwrap_err();
        assert!(seen.contains("still serves the source"));
    });
}

#[test]
fn a_file_that_cannot_be_served_is_refused() {
    let dir = Dir::new();
    run(async {
        assert!(refusal(&dir.file()).await.contains("not found"));
        std::fs::write(
            dir.file(),
            "this is not a database, and it is long enough to have a header: ".repeat(20),
        )
        .unwrap();
        let why = refusal(&dir.file()).await;
        assert!(why.contains("SQLite 26"), "{why}");
        std::fs::remove_file(dir.file()).unwrap();

        let empty = application(&dir.file());
        empty.execute_batch("CREATE TABLE orders (id)").unwrap();
        let why = refusal(&dir.file()).await;
        assert!(why.contains("PRAGMA journal_mode = WAL"), "{why}");
        empty.execute_batch("PRAGMA journal_mode = WAL").unwrap();
        let why = refusal(&dir.file()).await;
        assert!(why.contains("three tables"), "{why}");

        empty.execute_batch(TABLES).unwrap();
        let session = open(&dir.file()).await;
        assert_eq!(session.source, control(&empty).source);
        drop(session);
        let set = |text: &str| empty.execute_batch(text).unwrap();
        set("UPDATE solid_engine_outbox_source SET format = 2");
        let why = refusal(&dir.file()).await;
        assert!(why.contains("the version 2, not 1"), "{why}");
        set("DELETE FROM solid_engine_outbox_source");
        let why = refusal(&dir.file()).await;
        assert!(why.contains("control row is missing"), "{why}");
    });
}

#[test]
fn the_tables_refuse_impossible_values() {
    let dir = Dir::new();
    let database = dir.attached();
    let insert = |columns: &str, values: &str| {
        let text =
            format!("INSERT INTO solid_engine_outbox (channel, {columns}) VALUES ('a', {values})");
        database.execute_batch(&text)
    };
    insert("payload", "x''").unwrap();
    for (columns, values) in [
        ("payload", "'text'"),
        ("payload", "NULL"),
        ("payload", "zeroblob(16777217)"),
        ("payload, id", "x'', zeroblob(16)"),
        ("payload, id", "x'', x'01'"),
        ("payload, id", "x'', NULL"),
        ("payload, id", "x'', '0123456789abcdef'"),
        ("payload, partition_key", "x'', zeroblob(1025)"),
        ("payload, priority", "x'', 256"),
        ("payload, priority", "x'', -1"),
        ("payload, max_attempts", "x'', -1"),
        ("payload, max_attempts", "x'', 2147483648"),
        ("payload, run_at", "x'', '2027-01-01'"),
        ("payload, state", "x'', 7"),
        ("payload, state", "x'', 1"),
    ] {
        assert!(insert(columns, values).is_err(), "{columns}: {values}");
    }
    let refused = |text: &str| database.execute_batch(text).is_err();
    assert!(refused(
        "INSERT INTO solid_engine_outbox (channel, payload) VALUES (printf('%.256c', 'a'), x'')"
    ));
    assert!(refused(
        "INSERT INTO solid_engine_outbox_source (one) VALUES (2)"
    ));
    assert!(refused(
        "INSERT INTO solid_engine_outbox_source DEFAULT VALUES"
    ));
    assert!(refused(
        "UPDATE solid_engine_outbox_source SET state = 1, engine_id = NULL"
    ));
    // The date by default is now, and two rows have two identities.
    insert("payload", "x''").unwrap();
    assert_eq!(
        count(&database, "abs(run_at / 1000000 - unixepoch()) < 5"),
        2
    );
}

/// A name that is not a text in UTF-8 is no channel, and the next rows go on.
#[test]
fn a_channel_of_any_bytes_is_read() {
    let dir = Dir::new();
    let database = dir.attached();
    let text =
        "INSERT INTO solid_engine_outbox (channel, payload) VALUES (CAST(x'6dff' AS TEXT), x'')";
    database.execute_batch(text).unwrap();
    run(async {
        let (_, next) = first_mark(&control(&database), &[]);
        let batch = open(&dir.file()).await.read(&next).await.unwrap();
        assert_eq!(batch.rows[0].channel, "m\u{fffd}");
    });
}

/// What the others have written is put on the disk once, before anything uses it.
#[test]
fn a_relay_waits_for_the_disk_only_if_it_must() {
    let dir = Dir::new();
    let application = dir.attached();
    let waits = || -> i64 {
        let text = "SELECT waits FROM solid_engine_outbox_source";
        application.query_row(text, [], |r| r.get(0)).unwrap()
    };
    run(async {
        let mut relay = open(&dir.file()).await;
        let (_, mut next) = first_mark(&control(&application), &[]);
        relay.read(&next).await.unwrap();
        assert_eq!(waits(), 0, "nothing was read");
        insert(&application, 5);
        for _ in 0..3 {
            assert_eq!(relay.read(&next).await.unwrap().rows.len(), 1);
            assert_eq!(waits(), 1);
        }
        // So does the state of a row.
        application
            .execute_batch("UPDATE solid_engine_outbox SET state = 4")
            .unwrap();
        next.known = vec![5];
        relay.read(&next).await.unwrap();
        assert_eq!(waits(), 2);
        // The commit of a mark puts on the disk what the same transaction has read.
        insert(&application, 6);
        let found = control(&application);
        let (mark, next) = first_mark(&found, &[6]);
        insert(&application, 7);
        let (_, batch) = relay.mark(&mark, &next).await.unwrap().unwrap();
        assert_eq!(batch.rows.len(), 1);
        relay.read(&next).await.unwrap();
        assert_eq!(waits(), 2);
        // The deletion of old rows does not wait for the disk, and says nothing of the rows of the others.
        application
            .execute_batch("UPDATE solid_engine_outbox_source SET finished = 1, last_mark = 2; UPDATE solid_engine_outbox SET delivered_at = 1")
            .unwrap();
        let old = Old {
            link: 1,
            keep: Duration::ZERO,
            from: 0,
            rows: 10,
        };
        assert_eq!(relay.clean(&old).await, Ok((1, false)));
        assert_eq!(count(&application, "state = 1"), 0);
        let (_, next) = first_mark(&found, &[]);
        relay.read(&next).await.unwrap();
        assert_eq!(waits(), 3);
    });
}

/// The pages that SQLite reads do not depend on the number of delivered rows.
#[test]
fn a_large_table_is_never_read_whole() {
    let dir = Dir::new();
    let database = dir.attached();
    database
        .execute_batch(
            "WITH RECURSIVE n (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM n WHERE n < 50000)
             INSERT INTO solid_engine_outbox (channel, payload, state, mark, delivered_at, run_at) SELECT 'mails', zeroblob(200), 1, n, 1, n FROM n",
        )
        .unwrap();
    for (text, index) in [
        ("SELECT id FROM solid_engine_outbox WHERE state IN (0, 5) AND (run_at, id) > (?1, ?2) AND run_at <= 9 ORDER BY run_at, id LIMIT 9", "_pending"),
        ("SELECT id FROM solid_engine_outbox WHERE state = 1 AND mark >= ?1 ORDER BY mark LIMIT 9", "_mark"),
        ("SELECT count(*) FROM solid_engine_outbox WHERE mark = ?1", "_mark"),
    ] {
        for analyzed in [false, true] {
            if analyzed {
                database.execute_batch("ANALYZE").unwrap();
            }
            let mut plan = database.prepare(&format!("EXPLAIN QUERY PLAN {text}")).unwrap();
            let nothing = vec![rusqlite::types::Null; plan.parameter_count()];
            let steps = plan.query_map(rusqlite::params_from_iter(nothing), |r| r.get::<_, String>(3));
            let steps: Vec<String> = steps.unwrap().collect::<Result<_, _>>().unwrap();
            assert!(steps.len() == 1 && steps[0].starts_with("SEARCH") && steps[0].contains(index), "{steps:?}");
        }
    }
}
