//! The relay of a source: it gives the rows to the shards as held jobs, marks them in the source, then releases their jobs.
//!
//! Nothing here reads a clock, a disk or a network: a [`Host`] and a [`Database`] do, and the tests have their own ones. The relay can stop at any
//! `await`, like a process that dies: what it must remember is in the file of the source before it matters.
//!
//! In a turn, the shards get the rows that the former turn has read, and what it has left to do. When they have all answered, one transaction marks
//! these rows and brings the next ones. Then the file says that the source has the link of this mark, and the next turn can release the jobs.

use crate::settings::Settings;
use crate::source::{
    Batch, Control, Database, Date, Found, Known, Mark, Next, Old, Place, Refusal, Row, RowState,
    SourceState,
};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::outbox::{Admission, Intent, Reports, Source};
use solid_engine_core::partition::Partition;
use solid_engine_core::shard::Shard;
use solid_engine_core::{EngineError, ErrorCode};
use solid_engine_storage::outbox::{name, State};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::Future;
use std::ops::Bound;

/// Payloads of a batch, in bytes, or one row.
const BYTES: usize = 8 << 20;
/// Held jobs of a source, in batches, without those that wait for a decision. Beyond, the relay admits nothing new.
const HELD: usize = 4;
/// Pause between two questions about the rows that wait for a decision, in milliseconds, unless `checkpoint_ms` is shorter.
const DECISIONS: u64 = 1000;
/// Old rows that are deleted together, and the pause after a failure, in milliseconds.
const OLD: usize = 1000;
const FAILED: u64 = 60_000;
/// Before every row to deliver.
const START: Place = (Date::MIN, 0);

/// What surrounds a relay.
pub trait Host {
    /// Milliseconds since 1970.
    fn date(&self) -> u64;

    /// Milliseconds of a clock that never goes back.
    fn clock(&self) -> u64;

    /// Never 0.
    fn random(&self) -> Result<u128, String>;

    fn shards(&self) -> usize;

    fn place(&self, channel: ChannelRef, key: &[u8], id: u128) -> (usize, Option<Partition>);

    /// Largest payload of a job, in bytes.
    fn max_payload(&self) -> usize;

    /// What the file of the source says.
    fn state(&self) -> State;

    /// Changes it, durably.
    fn write(&self, change: impl FnOnce(&mut State)) -> Result<(), String>;

    /// Sends orders to a shard, at once. The future is its answer, once its disk has everything that came before.
    fn ask(
        &self,
        shard: usize,
        orders: Orders,
    ) -> impl Future<Output = solid_engine_core::Result<Done>>;

    fn pause(&self, ms: u64) -> impl Future<Output = ()>;

    /// Lets the workers receive the jobs of the source.
    fn open(&self);

    /// A shard has failed: its rows wait for the next start of the engine. It can be said several times.
    fn failed(&self, shard: usize, why: &EngineError);

    /// The old rows stay in the source for the moment.
    fn uncleaned(&self, why: &str);
}

/// What a shard has to do for a relay, in this order.
#[derive(Debug, Default)]
pub struct Orders {
    /// Held jobs whose row is not pending any more.
    settle: Vec<(u128, Fate)>,
    /// Marks of the jobs that the shard has reported without any.
    marks: Vec<(u128, u64)>,
    /// Dead jobs whose row says it.
    told: Vec<u128>,
    admit: Vec<Intent>,
    /// Number of reports of each kind to give at most.
    reports: usize,
    /// The list of the held jobs.
    list: bool,
}

/// What becomes of a held job.
#[derive(Clone, Copy, Debug)]
enum Fate {
    Released { run_at: u64, mark: u64 },
    Dropped,
}

/// Answer of a shard to its orders.
#[derive(Debug, Default)]
pub struct Done {
    admitted: Vec<Admission>,
    reports: Reports,
    held: Vec<u128>,
}

impl Orders {
    fn is_empty(&self) -> bool {
        let nothing = self.settle.is_empty() && self.marks.is_empty() && self.told.is_empty();
        nothing && self.admit.is_empty() && self.reports == 0 && !self.list
    }

    /// The work of the shard, on its thread.
    pub fn run(
        self,
        shard: &mut Shard,
        source: &Source,
        now: u64,
    ) -> solid_engine_core::Result<Done> {
        // What came before an error is done: nobody can say that nothing was executed.
        self.execute(shard, source, now)
            .map_err(|e| EngineError::new(e.code, e.message))
    }

    fn execute(
        self,
        shard: &mut Shard,
        source: &Source,
        now: u64,
    ) -> solid_engine_core::Result<Done> {
        for (id, fate) in self.settle {
            // It may not be held any more: a former relay had already asked for it.
            match fate {
                Fate::Released { run_at, mark } => shard.release_held(id, run_at, mark, now)?,
                Fate::Dropped => shard.drop_held(id, now)?,
            };
        }
        if !self.marks.is_empty() {
            shard.learn_marks(source, &self.marks)?;
        }
        if !self.told.is_empty() {
            shard.told_dead(source, &self.told)?;
        }
        let mut done = Done::default();
        for intent in self.admit {
            done.admitted.push(shard.admit_held(intent, now)?);
        }
        if self.reports > 0 {
            done.reports = shard.reports(source, self.reports)?;
        }
        if self.list {
            let held = shard.held_jobs(source, 0, usize::MAX)?;
            done.held = held.into_iter().map(|(id, _)| id).collect();
        }
        Ok(done)
    }
}

/// Why a relay stops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum End {
    /// Another one can try, with another session.
    Retry(String),
    /// The source and the engine do not have the same history. The file says it, and nothing goes on without the command of an operator.
    Reconcile(String),
}

impl From<String> for End {
    fn from(error: String) -> Self {
        Self::Retry(error)
    }
}

/// Serves a source until something goes wrong.
pub async fn serve<H: Host, D: Database>(
    host: &H,
    database: &mut D,
    source: &Source,
    settings: &Settings,
) -> End {
    let mut relay = Relay {
        host,
        database,
        source,
        settings,
        engine: 0,
        link: 0,
        marks: 0,
        prepared: 0,
        noticed: true,
        covered: false,
        checkpoint: 0,
        unreported: true,
        next_reports: 0,
        last: 0,
        behind: false,
        kept: BTreeMap::new(),
        doubtful: BTreeMap::new(),
        asked: 0,
        next_decisions: 0,
        avoided: BTreeSet::new(),
        next_try: 0,
        unmarked: BTreeMap::new(),
        orders: (0..host.shards()).map(|_| Orders::default()).collect(),
        after: START,
        until: 0,
        rest: 0,
        cleaned: 0,
        next_cleaning: 0,
    };
    let Err(end) = relay.run().await;
    if let End::Reconcile(why) = &end {
        source.set_open(false);
        if let Err(e) = host.write(|s| s.required = true) {
            return End::Retry(format!("{why}, and its file does not say it: {e}"));
        }
    }
    end
}

struct Relay<'a, H, D> {
    host: &'a H,
    database: &'a mut D,
    source: &'a Source,
    settings: &'a Settings,
    engine: u128,
    /// Link of the source, and its number of marks.
    link: u128,
    marks: u64,
    /// Link of the next mark, if the file already has it, otherwise 0.
    prepared: u128,
    /// A worker received a job, or a job ended, and no mark says so. It came before the choice of the prepared link, or after it: a mark only counts
    /// for what came before its link. Nobody knows what the last mark of a former relay has said: something may have happened before each opening.
    covered: bool,
    noticed: bool,
    /// Moment from which a mark is due if there is something to say, even without any row.
    checkpoint: u64,
    /// It may be the death of a job, which its shard only reports if the relay asks; and when it can ask.
    unreported: bool,
    next_reports: u64,
    /// Last mark whose jobs are all released, those of the former marks included, with the answers of their shards.
    last: u64,
    /// A shard has failed with jobs to release: `last` does not move before the next opening.
    behind: bool,
    /// Rows to deliver whose job is already held, and its shard: those of an opening, and those that another transaction had during their mark. The
    /// source is asked what they become, since no mark may ever name them again.
    kept: BTreeMap<u128, usize>,
    /// The same for the uncertain rows, after a reconciliation: an operator may never decide for them. They can be many: the source is asked for
    /// some of them at a time, those after `asked`, not before `next_decisions`.
    doubtful: BTreeMap<u128, usize>,
    asked: u128,
    next_decisions: u64,
    /// Refused rows that another transaction had during their mark.
    avoided: BTreeSet<u128>,
    /// When a mark can try all these rows again.
    next_try: u64,
    /// Released jobs whose mark was lost by a restart, and their shard. The source knows it.
    unmarked: BTreeMap<u128, usize>,
    /// What each shard has to do in the next turn.
    orders: Vec<Orders>,
    /// The pending rows are read in turn: the last one that was read, and the last date of this pass.
    after: Place,
    until: Date,
    /// Pause before the next rows, when some of the last ones found no room.
    rest: u64,
    /// The marks before this one have no old row any more, and when to look for others.
    cleaned: u64,
    next_cleaning: u64,
}

/// Orders on their way to a shard.
struct Sent<F> {
    shard: usize,
    settle: Vec<(u128, Fate)>,
    admit: Vec<u128>,
    answer: F,
}

/// What a turn has to mark.
#[derive(Default)]
struct Outcome {
    held: Vec<(u128, usize)>,
    refused: Vec<(u128, Refusal)>,
    /// For each shard, the dead jobs that it has reported.
    dead: Vec<(usize, Vec<u128>)>,
    /// Number of rows that stay pending: their shards have no room.
    left: usize,
}

impl<'a, H: Host, D: Database> Relay<'a, H, D> {
    async fn run(&mut self) -> Result<Infallible, End> {
        self.open().await?;
        let mut rows = Vec::new();
        loop {
            rows = self.turn(rows).await?;
            self.clean().await;
        }
    }

    /// Verifies that the source and the engine have the same history.
    async fn open(&mut self) -> Result<(), End> {
        // What a former relay has left on its way is refused from now on.
        self.source.next_batch();
        let known = self.host.state();
        // The last opening may have ended without its answer: its link is the only one that the source can have besides the others of the file.
        let mut link = known.next_opening;
        if link == 0 {
            link = self.host.random()?;
            self.host.write(|s| s.next_opening = link)?;
        }
        self.list().await?;
        let held: Vec<u128> = self.kept.keys().copied().collect();
        let found = self.database.look(&held).await?;
        verify(&known, &found, self.kept.len(), self.behind)?;
        for row in &found.known {
            self.settle(row)?;
        }
        self.database.take(link).await?;
        let marks = found.control.marks;
        self.host.write(|s| {
            (s.link, s.marks) = (link, marks);
            (s.next_mark, s.next_opening) = (0, 0);
        })?;
        (self.engine, self.link, self.marks) = (known.engine, link, marks);
        self.host.open();
        Ok(())
    }

    /// Asks every shard for its held jobs.
    async fn list(&mut self) -> Result<(), End> {
        let order = || Orders {
            list: true,
            ..Orders::default()
        };
        let shards = 0..self.host.shards();
        let answers: Vec<_> = shards.map(|s| self.host.ask(s, order())).collect();
        for (shard, answer) in answers.into_iter().enumerate() {
            match answer.await {
                Ok(done) => self
                    .kept
                    .extend(done.held.into_iter().map(|id| (id, shard))),
                Err(e) if has_failed(&e) => {
                    self.host.failed(shard, &e);
                    self.behind = true;
                }
                Err(e) => return Err(refused_by(shard, &e)),
            }
        }
        Ok(())
    }

    /// What the source says of a row whose job is held.
    fn settle(&mut self, row: &Known) -> Result<(), End> {
        let shard = self
            .kept
            .get(&row.id)
            .or_else(|| self.doubtful.get(&row.id));
        let Some(&shard) = shard else {
            return Ok(());
        };
        let fate = match row.state {
            RowState::Pending | RowState::Again => return Ok(()),
            RowState::Uncertain => {
                self.kept.remove(&row.id);
                self.doubtful.insert(row.id, shard);
                return Ok(());
            }
            RowState::Delivered => Fate::Released {
                run_at: milliseconds(row.run_at),
                mark: row.mark,
            },
            RowState::Blocked | RowState::Skipped => Fate::Dropped,
            RowState::Dead => {
                let id = name(row.id);
                let why = format!("the row {id} is dead, and its job was never released");
                return Err(End::Reconcile(why));
            }
        };
        self.kept.remove(&row.id);
        self.doubtful.remove(&row.id);
        self.orders[shard].settle.push((row.id, fate));
        Ok(())
    }

    /// Delivers these rows, returns the next ones.
    async fn turn(&mut self, rows: Vec<Row>) -> Result<Vec<Row>, End> {
        let clock = self.host.clock();
        self.notice();
        let due = (self.noticed || self.covered) && clock >= self.checkpoint;
        if self.unreported && clock >= self.next_reports {
            self.unreported = false;
            self.next_reports = clock + self.settings.checkpoint_ms;
            let all = self.orders.iter_mut();
            all.for_each(|o| o.reports = self.settings.batch);
        }

        let again = clock >= self.next_try;
        if again {
            self.avoided.clear();
        }

        let total = rows.len();
        let mut outcome = self.admit(rows);
        let reports = self.orders.iter().any(|o| o.reports > 0);
        let sent = self.send();
        if again {
            outcome
                .held
                .extend(self.kept.iter().map(|(id, s)| (*id, *s)));
        }
        // The shards work meanwhile.
        let work = total > 0 || reports || !outcome.held.is_empty();
        let link = match work || due {
            true => Some(self.prepare(due)?),
            false => None,
        };
        for sent in sent {
            self.receive(sent, &mut outcome).await?;
        }
        if !self.behind && self.orders.iter().all(|o| o.settle.is_empty()) {
            self.last = self.marks;
        }
        if total > 0 {
            self.rest = self.settings.poll_ms * outcome.left as u64 / total as u64;
        }

        let nothing = outcome.held.is_empty() && outcome.refused.is_empty();
        let nothing = nothing && outcome.dead.is_empty() && !due;
        match link.filter(|_| !nothing) {
            Some(link) => self.mark(link, outcome).await,
            None => {
                let rest = match total == 0 && self.rest == 0 {
                    true => self.settings.poll_ms,
                    false => std::mem::take(&mut self.rest),
                };
                // The marks that a restart has lost come page after page.
                if rest > 0 && self.unmarked.is_empty() {
                    self.host.pause(rest).await;
                }
                let next = self.next(self.settings.batch);
                let batch = self.database.read(&next).await?;
                self.learn(next, batch)
            }
        }
    }

    /// Deletes some old rows, if the source does not keep them for ever. The deliveries do not depend on it.
    async fn clean(&mut self) {
        let Some(keep) = self.settings.keep_delivered else {
            return;
        };
        if self.host.clock() < self.next_cleaning {
            return;
        }
        let old = Old {
            link: self.link,
            keep,
            from: self.cleaned,
            rows: OLD,
        };
        let pause = match self.database.clean(&old).await {
            Ok((from, more)) => {
                self.cleaned = from;
                match more {
                    true => 0,
                    false => self.settings.checkpoint_ms,
                }
            }
            Err(why) => {
                self.host.uncleaned(&why);
                FAILED
            }
        };
        self.next_cleaning = self.host.clock() + pause;
    }

    /// Jobs were given to workers or ended, maybe.
    fn notice(&mut self) {
        let active = self.source.take_activity();
        self.noticed |= active;
        self.unreported |= active;
    }

    /// Gives the rows to the orders of their shards.
    fn admit(&mut self, rows: Vec<Row>) -> Outcome {
        let mut outcome = Outcome::default();
        let batch = self.source.next_batch();
        let mut held = self.kept.len();
        for row in rows {
            let id = row.id;
            if self.kept.contains_key(&id) || self.avoided.contains(&id) {
                outcome.left += 1;
                continue;
            }
            if let Some(shard) = self.doubtful.remove(&id) {
                // An operator has decided: its job is already there.
                outcome.held.push((id, shard));
                continue;
            }
            match self.intent(batch, row) {
                Err(refusal) => outcome.refused.push((id, refusal)),
                Ok(_) if held >= HELD * self.settings.batch => outcome.left += 1,
                Ok((shard, intent)) => {
                    self.orders[shard].admit.push(intent);
                    held += 1;
                }
            }
        }
        outcome
    }

    fn intent(&self, batch: u64, row: Row) -> Result<(usize, Intent), Refusal> {
        let channel = self.settings.channels.get(&row.channel);
        let channel = *channel.ok_or(Refusal::UnknownChannel)?;
        let invalid = |_| Refusal::InvalidValue;
        let priority = u8::try_from(row.priority).map_err(invalid)?;
        let max_attempts = u32::try_from(row.max_attempts).map_err(invalid)?;
        let payload = row.payload.ok_or(Refusal::PayloadTooLarge)?;
        let (shard, partition) = self.host.place(channel, &row.key, row.id);
        let intent = Intent {
            batch,
            job_id: row.id,
            channel,
            partition,
            priority,
            max_attempts,
            payload,
            again: row.again,
        };
        Ok((shard, intent))
    }

    fn send(
        &mut self,
    ) -> Vec<Sent<impl Future<Output = solid_engine_core::Result<Done>> + use<'a, H, D>>> {
        let host = self.host;
        let orders = self.orders.iter_mut().map(std::mem::take).enumerate();
        orders
            .filter(|(_, orders)| !orders.is_empty())
            .map(|(shard, orders)| Sent {
                shard,
                settle: orders.settle.clone(),
                admit: orders.admit.iter().map(|i| i.job_id).collect(),
                answer: host.ask(shard, orders),
            })
            .collect()
    }

    /// Waits for the answer of a shard.
    async fn receive(
        &mut self,
        sent: Sent<impl Future<Output = solid_engine_core::Result<Done>>>,
        outcome: &mut Outcome,
    ) -> Result<(), End> {
        let shard = sent.shard;
        let done = match sent.answer.await {
            Ok(done) => done,
            Err(e) if has_failed(&e) => {
                self.host.failed(shard, &e);
                self.behind |= !sent.settle.is_empty();
                outcome.left += sent.admit.len();
                return Ok(());
            }
            Err(e) if e.is_not_executed() => {
                // Its queue was full.
                self.orders[shard].settle = sent.settle;
                self.orders[shard].reports = self.settings.batch;
                outcome.left += sent.admit.len();
                return Ok(());
            }
            Err(e) => return Err(refused_by(shard, &e)),
        };
        for (id, admission) in sent.admit.into_iter().zip(done.admitted) {
            match admission {
                Admission::Held => outcome.held.push((id, shard)),
                Admission::Full | Admission::Closed => outcome.left += 1,
                Admission::Refused(why) => outcome.refused.push((id, why.into())),
                Admission::Diverged => {
                    let id = name(id);
                    let why = format!("the row {id} is pending, and its job was already released");
                    return Err(End::Reconcile(why));
                }
            }
        }
        let Reports { unmarked, dead } = done.reports;
        if unmarked.len() == self.settings.batch {
            self.orders[shard].reports = self.settings.batch;
        }
        self.unmarked
            .extend(unmarked.into_iter().map(|id| (id, shard)));
        if !dead.is_empty() {
            outcome.dead.push((shard, dead));
        }
        Ok(())
    }

    /// Link of the next mark, once the file has it. `fresh`: chosen now, whatever the file already has.
    fn prepare(&mut self, fresh: bool) -> Result<u128, End> {
        if fresh || self.prepared == 0 {
            let link = self.choose()?;
            self.host.write(|s| s.next_mark = link)?;
            self.prepared = link;
        }
        Ok(self.prepared)
    }

    /// Chooses a link. Its mark counts for everything that happened before: an older copy of the engine does not know it.
    fn choose(&mut self) -> Result<u128, End> {
        self.notice();
        self.covered |= std::mem::take(&mut self.noticed);
        Ok(self.host.random()?)
    }

    /// Marks the source, then prepares the release of the jobs.
    async fn mark(&mut self, link: u128, outcome: Outcome) -> Result<Vec<Row>, End> {
        let Outcome {
            held,
            refused,
            dead,
            ..
        } = outcome;
        let finished = self.source.finished(self.last).unwrap_or(0);
        let ids: Vec<u128> = held.iter().map(|(id, _)| *id).collect();
        let reported: Vec<u128> = dead.iter().flat_map(|(_, ids)| ids).copied().collect();
        let mark = Mark {
            engine: self.engine,
            expected: self.link,
            link,
            finished,
            held: &ids,
            refused: &refused,
            dead: &reported,
        };
        // After a pause, the rows would be those of another moment.
        let next = self.next(if self.rest == 0 {
            self.settings.batch
        } else {
            0
        });
        let marked = self.database.mark(&mark, &next).await?;
        let Some((marked, batch)) = marked else {
            return Err(End::Retry("its link has changed".into()));
        };
        (self.link, self.marks) = (link, marked.marks);
        self.covered = false;
        self.checkpoint = self.host.clock() + self.settings.checkpoint_ms;
        self.prepared = match batch.rows.is_empty() {
            true => 0,
            false => self.choose()?,
        };
        let (marks, prepared) = (self.marks, self.prepared);
        self.host
            .write(|s| (s.link, s.marks, s.next_mark) = (link, marks, prepared))?;

        let delivered: BTreeMap<u128, Date> = marked.delivered.into_iter().collect();
        for (id, shard) in held {
            match delivered.get(&id) {
                Some(date) => {
                    let run_at = milliseconds(*date);
                    let fate = Fate::Released {
                        run_at,
                        mark: marks,
                    };
                    self.kept.remove(&id);
                    self.orders[shard].settle.push((id, fate));
                }
                // Another transaction has this row, or an operator does not want it any more: the next read says it.
                None => {
                    self.kept.insert(id, shard);
                    self.next_try = self.checkpoint;
                }
            }
        }
        let blocked: BTreeSet<u128> = marked.blocked.into_iter().collect();
        for (id, _) in refused {
            if !blocked.contains(&id) {
                self.avoided.insert(id);
                self.next_try = self.checkpoint;
            }
        }
        let told: BTreeSet<u128> = marked.told.into_iter().collect();
        for (shard, mut ids) in dead {
            let reported = ids.len();
            ids.retain(|id| told.contains(id));
            if ids.len() < reported {
                // Another transaction has the others.
                self.unreported = true;
            } else if reported == self.settings.batch {
                self.orders[shard].reports = self.settings.batch;
            }
            self.orders[shard].told = ids;
        }
        self.learn(next, batch)
    }

    fn next(&mut self, rows: usize) -> Next {
        if self.after == START {
            let until = self.host.date() + self.settings.look_ahead_ms;
            self.until = until as Date * 1000;
        }
        let known = self.kept.keys().chain(self.unmarked.keys());
        let mut known: Vec<u128> = known.copied().collect();
        known.extend(self.undecided());
        Next {
            known,
            after: self.after,
            until: self.until,
            rows,
            bytes: BYTES,
            payload: self.host.max_payload(),
        }
    }

    /// Uncertain rows to ask for now.
    fn undecided(&mut self) -> Vec<u128> {
        let clock = self.host.clock();
        if self.doubtful.is_empty() || clock < self.next_decisions {
            return Vec::new();
        }
        self.next_decisions = clock + self.settings.checkpoint_ms.min(DECISIONS);
        let after = (Bound::Excluded(self.asked), Bound::Unbounded);
        let next = self.doubtful.range(after).take(self.settings.batch);
        let next: Vec<u128> = next.map(|(id, _)| *id).collect();
        self.asked = match next.last() {
            Some(last) if next.len() == self.settings.batch => *last,
            _ => 0,
        };
        next
    }

    /// What a read has brought.
    fn learn(&mut self, next: Next, batch: Batch) -> Result<Vec<Row>, End> {
        if batch.link != self.link {
            return Err(End::Retry("its link has changed".into()));
        }
        let known: BTreeMap<u128, Known> = batch.known.into_iter().map(|k| (k.id, k)).collect();
        for id in next.known {
            let row = known.get(&id);
            if let Some(shard) = self.unmarked.remove(&id) {
                let mark = row.map_or(0, |r| r.mark);
                self.orders[shard].marks.push((id, mark));
            } else if let Some(row) = row {
                self.settle(row)?;
            } else {
                // The next opening says what it means.
                return Err(End::Retry(format!("the row {} has gone", name(id))));
            }
        }
        if batch.end {
            self.after = START;
        } else if let Some(last) = batch.rows.last() {
            self.after = (last.run_at, last.id);
        }
        Ok(batch.rows)
    }
}

/// Fails unless the source and the engine have the same history. Whatever the transactions of the former relays became, they leave what is accepted
/// here and nothing else. `held`: number of jobs that the engine holds, those that `found` had to look for. `partial`: a shard could not say its own.
pub(crate) fn verify(known: &State, found: &Found, held: usize, partial: bool) -> Result<(), End> {
    let control = &found.control;
    if control.source != known.source {
        let other = name(control.source);
        return Err(End::Retry(format!("this database is the source {other}")));
    }
    match control.state {
        SourceState::Attached if control.engine == known.engine => {}
        SourceState::Attached => {
            let owner = name(control.engine);
            return Err(End::Retry(format!("it belongs to the engine {owner}")));
        }
        SourceState::Restored => {
            let why = "a restore was declared in the source";
            return Err(End::Reconcile(why.into()));
        }
        SourceState::New | SourceState::Released => {
            return Err(End::Retry("it is not attached to any engine".into()));
        }
    }
    if !continues(known, control) {
        return Err(End::Reconcile(format!(
            "its link is not one of this engine, or not at its place: mark {}, and {} in the file",
            control.marks, known.marks
        )));
    }
    if found.last_rows != control.last_count {
        return Err(End::Reconcile(format!(
            "its last mark had {} rows, and {} are left",
            control.last_count, found.last_rows
        )));
    }
    if found.known.len() != held {
        let missing = held - found.known.len();
        return Err(End::Reconcile(format!("{missing} held jobs have no row")));
    }
    if control.marks != known.marks {
        // The file did not know this mark: none of its jobs was released.
        if partial {
            let why = "a shard has failed, and the last mark is to verify: restart the server";
            return Err(End::Retry(why.into()));
        }
        let marked = |row: &&Known| row.mark == control.marks;
        let held = found.known.iter().filter(marked).count() as u64;
        let delivered = match control.last_mark == control.marks {
            true => control.last_count,
            false => 0,
        };
        if held != delivered {
            return Err(End::Reconcile(format!(
                "its last mark delivered {delivered} rows, and {held} have a held job"
            )));
        }
    }
    Ok(())
}

/// True if the last write that the source has had is one of those that the file knows, at its place.
pub(crate) fn continues(known: &State, control: &Control) -> bool {
    let same = control.marks == known.marks;
    let one_more = known.next_mark != 0 && control.marks == known.marks + 1;
    match control.link {
        0 => false,
        link if link == known.link => same,
        link if link == known.next_mark => one_more,
        link if link == known.next_opening => same || one_more,
        _ => false,
    }
}

/// The disk of the shard has failed: it refuses everything until the next start.
fn has_failed(e: &EngineError) -> bool {
    e.is_not_executed() && e.code != ErrorCode::Overloaded
}

fn refused_by(shard: usize, e: &EngineError) -> End {
    End::Retry(format!("shard {shard}: {e}"))
}

/// Date of a job: never before the one of its row.
fn milliseconds(date: Date) -> u64 {
    (date.max(0) as u64).div_ceil(1000)
}
