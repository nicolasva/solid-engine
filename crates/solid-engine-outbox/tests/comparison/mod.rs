//! A real database does what the tables of the simulation do: both get the same random orders, and every answer is compared.
//!
//! `OUTBOX_SEEDS=<first>:<count>` runs other sequences of orders.

#[path = "../../../solid-engine-core/tests/outbox_reference/random.rs"]
mod random;
#[path = "../tables/mod.rs"]
mod tables;

use random::Random;
use solid_engine_outbox::database::Session;
use solid_engine_outbox::source::{
    Batch, Change, Control, Database, Lost, Mark, Marked, Next, Old, Refusal, Row, RowState,
    SourceState,
};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tables::{Line, Tables};

pub const ENGINE: u128 = 77;
/// 2026-01-01, in microseconds.
pub const DATE: i64 = 1_767_225_600_000_000;
/// The same, for the age of a delivery.
const HOUR: i64 = 3_600_000_000;

pub fn run<T>(test: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    runtime.unwrap().block_on(test)
}

/// A transaction of somebody else, which has some rows for a while.
pub struct Transaction {
    /// No relay can change them meanwhile, nor delete them.
    pub locks: bool,
    pub keeps: bool,
    /// Rows that it changes: nobody sees it before its commit.
    pub skipped: Vec<u128>,
}

/// What a row says. `is_recent`: delivered for less than one hour.
#[derive(Debug, PartialEq)]
pub struct Written {
    pub id: u128,
    pub state: i16,
    pub mark: u64,
    pub refusal: Option<i16>,
    pub is_recent: bool,
}

/// A database with the tables of a source, which belongs to `ENGINE`. Everybody but the relay uses it with these orders.
pub trait Source {
    /// Names that the tables accept.
    const CHANNELS: [&'static str; 4];

    /// A session of a relay. The last one may have just ended.
    async fn open(&self) -> Session;
    async fn control(&self) -> Control;
    /// In the order of their identifiers.
    async fn rows(&self) -> Vec<Written>;
    /// The last line of the log: action, engine, former engine, statement and details.
    async fn log(&self) -> (String, u128, u128, [Option<String>; 2]);
    async fn insert(&self, rows: &[Row]);
    /// An operator changes the state of a row, or deletes it. Its mark is 0 if it has none.
    async fn touch(&self, id: u128, state: Option<RowState>);
    /// It was delivered two hours ago.
    async fn age(&self, id: u128);
    async fn declare(&self, state: SourceState);
    async fn link(&self, link: u128);
    /// The transaction of this number, if this kind of database has it. `end` ends it.
    async fn begin(&self, number: usize, ids: &[u128]) -> Option<Transaction>;
    async fn end(&self, commit: bool);
}

struct Comparison<S> {
    source: S,
    random: Random,
    transaction: Option<Transaction>,
    session: Option<Session>,
    tables: Tables,
    /// Rows deleted for their age, commands done, commands refused, releases.
    done: [usize; 4],
}

impl<S: Source> Comparison<S> {
    async fn new(source: S, seed: u64) -> Self {
        Self {
            random: Random(seed),
            transaction: None,
            session: Some(source.open().await),
            tables: Tables {
                date: DATE,
                control: source.control().await,
                lines: BTreeMap::new(),
            },
            done: [0; 4],
            source,
        }
    }

    /// In a new session.
    async fn open_again(&mut self) {
        self.session = None;
        self.session = Some(self.source.open().await);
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
        let places: Vec<_> = self
            .tables
            .lines
            .values()
            .map(|l| (l.row.run_at, l.row.id))
            .collect();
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
        match self.random.below(26) {
            0..=4 => self.insert().await,
            5 | 6 => self.begin().await,
            7 => self.end().await,
            8 | 9 => self.touch().await,
            10..=12 => {
                let next = self.next();
                let batch = self.session().read(&next).await.unwrap();
                assert_eq!(sorted(batch), sorted(self.tables.read(&next)), "{next:?}");
            }
            13..=18 => self.mark().await,
            19 => self.age().await,
            20..=22 => self.clean().await,
            23 => self.change().await,
            24 => self.leave().await,
            _ => self.open().await,
        }
        self.verify().await;
    }

    async fn insert(&mut self) {
        let mut rows = Vec::new();
        for _ in 0..1 + self.random.below(5) {
            let random = &mut self.random;
            let id = ((random.next() as u128) << 64) | random.next() as u128;
            // Most of them have a date of these days, like a UUID of version 7.
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let day = now.as_millis() - 86_400_000 + random.below(3) as u128 * 86_400_000;
            let id = match random.below(4) {
                0 => id,
                _ => day << 80 | id >> 48,
            };
            let mut bytes = |n: usize| (0..n).map(|_| random.next() as u8).collect::<Vec<u8>>();
            let (key, sizes) = (bytes(3), [0, 1, 100, 5_000]);
            let size = random.pick(&sizes).unwrap();
            let payload = (0..size).map(|_| random.next() as u8).collect();
            let row = Row {
                id,
                channel: random.pick(&S::CHANNELS).unwrap().into(),
                key: key[..random.below(4)].to_vec(),
                payload: Some(payload),
                priority: random.below(256) as i32,
                max_attempts: random.pick(&[0, 1, i32::MAX]).unwrap(),
                run_at: DATE + (random.below(5) * 1_000_000 + random.below(3)) as i64,
                again: false,
            };
            rows.push(row.clone());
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
        self.source.insert(&rows).await;
    }

    /// Another transaction takes some rows, or only prevents their deletion: this one does not hinder a relay.
    async fn begin(&mut self) {
        let ids = self.some(4);
        let known = ids.iter().filter(|id| self.tables.lines.contains_key(id));
        let known: Vec<u128> = known.copied().collect();
        if self.transaction.is_some() || known.is_empty() {
            return;
        }
        let number = self.random.below(6);
        self.transaction = self.source.begin(number, &known).await;
        let Some(transaction) = &self.transaction else {
            return;
        };
        for id in known {
            let line = self.tables.lines.get_mut(&id).unwrap();
            (line.locked, line.kept) = (transaction.locks, transaction.keeps);
        }
    }

    async fn end(&mut self) {
        let Some(transaction) = self.transaction.take() else {
            return;
        };
        let commit = self.random.one_in(2);
        self.source.end(commit).await;
        for (id, line) in &mut self.tables.lines {
            (line.locked, line.kept) = (false, false);
            if commit && transaction.skipped.contains(id) {
                line.state = RowState::Skipped;
            }
        }
    }

    /// An operator changes a row, or deletes it.
    async fn touch(&mut self) {
        let free = self.tables.lines.iter().filter(|(_, l)| !l.locked);
        let free: Vec<u128> = free.map(|(id, _)| *id).collect();
        let (Some(id), false) = (self.random.pick(&free), self.transaction.is_some()) else {
            return;
        };
        let state = RowState::read(self.random.below(8) as i16);
        match state {
            Some(state) => self.tables.lines.get_mut(&id).unwrap().state = state,
            None => drop(self.tables.lines.remove(&id)),
        }
        self.source.touch(id, state).await;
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
            self.declare(SourceState::Restored).await;
        }
        let done = self.session().mark(&mark, &next).await.unwrap();
        let expected = self.tables.mark(&mark);
        let expected = expected.map(|marked| (marked, self.tables.read(&next)));
        let all = |(marked, batch)| (in_order(marked), sorted(batch));
        assert_eq!(done.map(all), expected.map(all), "{mark:?} {next:?}");
        if taken {
            self.declare(SourceState::Attached).await;
        }
    }

    /// Some deliveries become old.
    async fn age(&mut self) {
        for id in self.some(6) {
            let Some(line) = self.tables.lines.get_mut(&id) else {
                continue;
            };
            if !line.locked && line.delivered > 0 {
                line.delivered = self.tables.date - 2 * HOUR;
                self.source.age(id).await;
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
        self.end().await;
        let ids = self.some(20);
        let mut found = self.session().examine(&ids).await.unwrap();
        found.known.sort_by_key(|k| k.id);
        let expected = self.tables.look(&ids);
        assert_eq!(format!("{found:?}"), format!("{expected:?}"));

        let (jobs, uncertain, delivered) = (self.some(20), self.some(5), self.some(5));
        let random = &mut self.random;
        let control = &self.tables.control;
        let mut mark = || random.below(control.marks as usize + 2) as u64;
        let (above, first, last) = (mark(), mark(), mark());
        // Most rows are not lost.
        let above = if random.one_in(3) {
            above
        } else {
            control.marks
        };
        let between = if random.one_in(3) {
            (first, last)
        } else {
            (1, 0)
        };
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
                above,
                between,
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
            self.source.link(self.tables.control.link).await;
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
            self.open_again().await;
            return;
        }
        done.unwrap();
        let said = [change.statement, Some(details)];
        self.log("reconcile", ENGINE, change.former, said).await;
        self.done[1] += 1;
    }

    /// An operator declares a restore, or the engine gives the source up. Then the source goes to an engine by a command.
    async fn leave(&mut self) {
        match self.random.one_in(2) {
            true => self.declare(SourceState::Restored).await,
            false => self.release().await,
        }
        while self.tables.control.state != SourceState::Attached {
            self.verify().await;
            self.change().await;
        }
    }

    async fn release(&mut self) {
        self.end().await;
        let (dead, link) = (self.some(12), self.random.next() as u128 + 1);
        self.session().examine(&[]).await.unwrap();
        if self.random.one_in(4) {
            let done = self.session().release(ENGINE + 1, link, &dead).await;
            assert_eq!(done.unwrap_err(), "release: its link has changed");
            self.open_again().await;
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
        self.log("release", 0, ENGINE, [None, None]).await;
        self.done[3] += 1;
    }

    /// The last line of the log of the source.
    async fn log(&self, action: &str, engine: u128, former: u128, said: [Option<String>; 2]) {
        let written = self.source.log().await;
        assert_eq!(written, (action.into(), engine, former, said));
    }

    async fn declare(&mut self, state: SourceState) {
        self.source.declare(state).await;
        self.tables.control.state = state;
    }

    /// A relay opens the source, in the same session or in another one.
    async fn open(&mut self) {
        if self.random.one_in(2) {
            self.open_again().await;
        }
        let (ids, link) = (self.some(6), self.random.next() as u128 + 1);
        let mut found = self.session().look(&ids).await.unwrap();
        found.known.sort_by_key(|k| k.id);
        let expected = self.tables.look(&ids);
        assert_eq!(found.control, expected.control);
        assert_eq!(
            (found.last_rows, found.known),
            (expected.last_rows, expected.known)
        );
        self.session().take(link).await.unwrap();
        self.tables.control.link = link;
    }

    fn session(&mut self) -> &mut Session {
        self.session.as_mut().unwrap()
    }

    async fn verify(&self) {
        assert_eq!(self.source.control().await, self.tables.control);
        let expected = self.tables.lines.iter().map(|(id, l)| Written {
            id: *id,
            state: l.state as i16,
            mark: l.mark,
            refusal: l.refusal.map(|r| r as i16),
            is_recent: l.delivered > self.tables.date - HOUR,
        });
        assert_eq!(self.source.rows().await, expected.collect::<Vec<_>>());
    }
}

/// The database gives sets in any order.
fn sorted(mut batch: Batch) -> Batch {
    batch.known.sort_by_key(|k| k.id);
    batch
}

fn in_order(mut marked: Marked) -> Marked {
    marked.delivered.sort();
    marked.blocked.sort();
    marked.told.sort();
    marked
}

/// Gives all these orders to the source that `new` makes for each sequence.
pub async fn compare<S: Source>(new: impl AsyncFn(u64) -> S) {
    let seeds = std::env::var("OUTBOX_SEEDS").unwrap_or("1:10".into());
    let (first, count) = seeds.split_once(':').unwrap();
    let (first, count): (u64, u64) = (first.parse().unwrap(), count.parse().unwrap());
    let mut done = [0; 4];
    for seed in first..first + count {
        let mut comparison = Comparison::new(new(seed).await, seed).await;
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
    // A few sequences are enough for every kind of order, one is not.
    assert!(count < 5 || done.into_iter().all(|n| n > 0), "{done:?}");
}
