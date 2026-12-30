//! What becomes of a source when it gets an engine, when it changes its engine, or after a restore. The engine is stopped, and an operator says what
//! was restored.
//!
//! What one side knows for certain goes on. A job that may have been executed, or lost, waits for a decision, which its row asks for: nothing here
//! runs a job again.
//!
//! There are four durable steps: the journals, if this engine may have jobs of the source, its file, one transaction in the source, the file again.
//! From the beginning to the last one, the file says that the source is not to open. It only gets the link of the transaction once the journals are
//! ready: a copy of the directory that knows this link has the same jobs. After an interruption, the link of the source tells whether the
//! transaction is there. Then the last step is left; otherwise, and if both sides were restored, everything starts again, with the same result.
//!
//! An engine that comes back from a copy takes the rows up to its last mark, without any job, for finished ones: this number must tell the truth. So
//! the next mark is the date, in microseconds, which is more than any former number: two histories that a restore has separated never have the same
//! ones. And the rows of all the jobs that go on have this mark: a restored source can have the one of a former life of the same job.

use crate::relay::{continues, verify, End};
use crate::source::{Change, Control, Database, Found, Known, Lost, RowState, SourceState};
use solid_engine_storage::outbox::{name, Edit, Jobs, Phase, State};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;

pub const REQUIRED: &str = "it requires a reconciliation";
pub const GIVEN_UP: &str =
    "an order has given it to another engine: this directory must stay aside";
pub const COPY: &str =
    "outbox/COPY is in its directory, which is a copy, or whose backup is not over";
/// How an operator says, in the source, that one side was restored.
pub const DECLARATION: &str =
    "UPDATE solid_engine_outbox_source SET state = 3, link = gen_random_uuid()";

/// Sides that come from a copy, as an operator says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Restored {
    /// Or an engine that has never had the source.
    Engine,
    Source,
    Both,
}

/// What a command knows of both sides.
#[derive(Clone, Debug)]
pub struct Sides {
    /// The source, with the rows of all these jobs.
    pub found: Found,
    /// First state of the file of the source, with the channels of the configuration. The identity of the engine is 0 if it does not have any yet.
    pub new: State,
    /// What this file says, if there is one.
    pub file: Option<State>,
    /// Why a journal is older than this file.
    pub older: Option<String>,
    /// `outbox/COPY` is there.
    pub is_copy: bool,
    /// Jobs of the channels of this file. An engine that has no job of the source, see [`has_no_job`], has the channels of the configuration.
    pub jobs: Jobs,
    /// Of this command, in microseconds.
    pub date: u64,
}

/// What a command has to do.
#[derive(Clone, Debug)]
pub enum Work {
    Plan(Box<Plan>),
    /// A former command was interrupted before its last step.
    LastStep,
}

/// What a command will do.
#[derive(Clone, Debug)]
pub struct Plan {
    /// For each job that changes, its shard.
    pub edits: Vec<(usize, u128, Edit)>,
    /// Jobs without a row: the source was restored, and the transaction that wanted them is gone too, or they are those of other clients. An operator
    /// decides for them.
    pub orphans: Vec<(usize, u128)>,
    pub change: Change,
    /// File of the source at the beginning.
    pub file: State,
}

/// An engine that is stopped, for one source.
pub trait Engine {
    /// The engine has no job of the source: this is the first state of its file, durably.
    fn begin(&mut self, state: State) -> impl Future<Output = Result<(), String>>;

    /// Changes its journals, durably.
    fn edit(&mut self, edits: &[(usize, u128, Edit)]) -> impl Future<Output = Result<(), String>>;

    /// Changes the file of the source, durably.
    fn write(
        &mut self,
        change: impl FnOnce(&mut State),
    ) -> impl Future<Output = Result<(), String>>;
}

/// The engine of this file has no job of the source: it does not have it yet, or not any more.
pub fn has_no_job(file: &State) -> bool {
    matches!(file.phase, Phase::Attaching | Phase::Released)
}

/// True if the source has the transaction that the file has announced: only the last step is left.
pub fn is_almost_done(file: &State, control: &Control) -> bool {
    let announced = matches!(file.phase, Phase::Attaching | Phase::Attached) && file.command != 0;
    announced && control.link == file.command && control.engine == file.engine
}

/// Engine that a source names.
enum Owner {
    Nobody,
    This,
    Other(String),
}

impl Sides {
    fn owner(&self) -> Owner {
        match self.found.control.engine {
            0 => Owner::Nobody,
            engine if engine == self.new.engine => Owner::This,
            other => Owner::Other(name(other)),
        }
    }

    pub fn belongs_to_another(&self) -> bool {
        matches!(self.owner(), Owner::Other(_))
    }

    fn phase(&self) -> Option<Phase> {
        self.file.as_ref().map(|f| f.phase)
    }

    fn has_no_job(&self) -> bool {
        self.file.as_ref().is_none_or(has_no_job)
    }

    /// The jobs of these channels are those of the source. This file can say the contrary, and be older than the journals, if `outbox/` was restored
    /// alone: held jobs show it, and so do those of an attachment in progress, which had to wait for the end of the others, or of a source that
    /// names this engine.
    fn has_its_jobs(&self) -> bool {
        !self.has_no_job()
            || !self.jobs.held.is_empty()
            || self.phase() == Some(Phase::Attaching) && !self.jobs.released.is_empty()
            || matches!(self.owner(), Owner::This)
    }

    /// Something in the directory of this engine says that a side was restored.
    fn is_required(&self) -> bool {
        self.is_copy || self.file.as_ref().is_some_and(|f| f.required)
    }

    /// The source says that a side was restored, or this engine knows more marks than it.
    fn is_source_restored(&self) -> bool {
        let control = &self.found.control;
        let known = self.file.as_ref().map_or(0, |f| f.marks);
        control.state == SourceState::Restored || control.marks < known
    }

    /// In a copy, the last step of a command proves nothing: its jobs may have run since, and the source may be a copy of the same moment.
    fn is_almost_done(&self) -> bool {
        let (file, control) = (self.file.as_ref(), &self.found.control);
        !self.is_copy && file.is_some_and(|f| is_almost_done(f, control))
    }

    /// Fails if this engine still has a job to run in the channels of the source.
    pub fn idle(&self) -> Result<(), String> {
        let (held, unfinished) = (self.jobs.held.len(), self.jobs.released.len());
        if held + unfinished == 0 {
            return Ok(());
        }
        Err(format!(
            "its channels still have jobs in this engine, held: {held}, not ended: {unfinished}. Start the server, and wait for their end"
        ))
    }

    /// What the opening of a relay that has this file would say.
    pub fn verify(&self, file: &State) -> Result<(), End> {
        let held: BTreeSet<u128> = self.jobs.held.iter().map(|(_, id, _)| *id).collect();
        let mut found = self.found.clone();
        found.known.retain(|k| held.contains(&k.id));
        verify(file, &found, held.len(), false)
    }

    /// This engine takes a source that belongs to nobody.
    pub fn attach(&self) -> Result<Work, String> {
        use Phase::*;
        if self.phase() == Some(GivenUp) {
            return Err(GIVEN_UP.into());
        }
        if self.is_copy {
            return Err(COPY.into());
        }
        if self.is_almost_done() {
            return Ok(Work::LastStep);
        }
        let is_declared = self.found.control.state == SourceState::Restored;
        let refusal = match (self.owner(), self.phase()) {
            (_, Some(Releasing)) => "its release is not finished: --release goes on",
            _ if self.is_required() => REQUIRED,
            (Owner::Other(owner), _) => return Err(format!("it belongs to the engine {owner}")),
            (Owner::This, Some(Attached)) if !is_declared => {
                "it is already attached to this engine"
            }
            (Owner::This, Some(Attached)) => {
                "a restore was declared in the source: it requires a reconciliation"
            }
            (Owner::This, _) => "it belongs to this engine, and its file does not say so: an older copy of the directory was restored, or a file is missing. It requires a reconciliation",
            (Owner::Nobody, Some(Attached)) => "its file says that it belongs to this engine, and the source does not: the source was restored. It requires a reconciliation",
            (Owner::Nobody, _) => {
                let restored = match self.is_source_restored() || self.has_its_jobs() {
                    // Its pending rows may have run, in this engine or in another one.
                    true => Restored::Both,
                    false => Restored::Engine,
                };
                return self.plan(restored, "attach", None);
            }
        };
        Err(refusal.into())
    }

    /// This engine takes the source from another one, `engine`, that will never serve it again. `former`: the file of the source in its directory.
    pub fn replace(
        &self,
        engine: &str,
        former: Option<&State>,
        statement: String,
    ) -> Result<Work, String> {
        if self.phase() == Some(Phase::GivenUp) {
            return Err(GIVEN_UP.into());
        }
        if self.is_almost_done() {
            return Ok(Work::LastStep);
        }
        match self.owner() {
            Owner::Nobody => return Err("it belongs to no engine: --attach is enough".into()),
            Owner::This => return Err("it already belongs to this engine".into()),
            Owner::Other(owner) if owner != engine => {
                return Err(format!("it belongs to the engine {owner}"));
            }
            Owner::Other(_) => {}
        }
        // A former engine that did not write the last link of the source proves a restore that nobody has declared.
        let control = &self.found.control;
        let is_known =
            |f: &State| !f.required && (continues(f, control) || is_almost_done(f, control));
        let is_certain = former.is_none_or(is_known) && !self.is_source_restored();
        // The jobs that this engine has are those of another moment.
        let restored = match is_certain && !self.has_its_jobs() && !self.is_required() {
            true => Restored::Engine,
            false => Restored::Both,
        };
        self.plan(restored, "replace", Some(statement))
    }

    /// The source stays where it is, after a restore.
    pub fn reconcile(&self, restored: Restored) -> Result<Work, String> {
        if self.phase() == Some(Phase::GivenUp) {
            return Err(GIVEN_UP.into());
        }
        // Copies of both sides, of a moment when the last step of a former command was left, look like this command: jobs may have run since.
        if restored != Restored::Both && self.is_almost_done() {
            return Ok(Work::LastStep);
        }
        match self.owner() {
            Owner::Other(owner) => {
                return Err(format!(
                    "it belongs to the engine {owner}: --attach --replace {owner} takes it"
                ));
            }
            Owner::Nobody if self.has_no_job() && !self.is_required() => {
                return Err("it is not attached to this engine: --attach".into());
            }
            _ => {}
        }
        let own = self.file.as_ref().filter(|f| !has_no_job(f));
        if !self.is_required() && own.is_some_and(|f| self.verify(f).is_ok()) {
            return Err(format!(
                "both sides have the same history, and nothing says that one of them was restored. If one was, declare it in the source first: {DECLARATION}"
            ));
        }
        self.check(restored)?;
        let statement = format!("restored: {restored:?}").to_lowercase();
        self.plan(restored, "reconcile", Some(statement))
    }

    /// Fails if one side proves that the other one was restored too.
    fn check(&self, restored: Restored) -> Result<(), String> {
        let marks = self.found.control.marks;
        let known = self.file.as_ref().map_or(0, |f| f.marks);
        let side = match restored {
            Restored::Source if self.is_copy => return Err(COPY.into()),
            // The file may not know the last mark yet.
            Restored::Source if marks > known + 1 => "engine",
            Restored::Engine if marks < known => "source",
            _ => match (restored, &self.older) {
                (Restored::Source, Some(why)) => return Err(why.clone()),
                _ => return Ok(()),
            },
        };
        Err(format!(
            "the last mark that this engine knows is {known}, and the one of the source is {marks}: the {side} comes from a copy"
        ))
    }

    fn plan(
        &self,
        restored: Restored,
        action: &'static str,
        statement: Option<String>,
    ) -> Result<Work, String> {
        let mut file = self.file.clone().unwrap_or_else(|| self.new.clone());
        if self.has_no_job() {
            (file.phase, file.command, file.doubtful) = (Phase::Attaching, 0, (0, 0));
            file.channels.clone_from(&self.new.channels);
        }
        let mut plan = if self.has_its_jobs() {
            Plan::new(file, restored, &self.jobs, &self.found)
        } else {
            self.idle()?;
            Plan::new(file, restored, &Jobs::default(), &self.found)
        };
        let last = self.found.control.marks.max(plan.file.marks);
        plan.change.marks = last.max(self.date) + 1;
        (plan.change.action, plan.change.statement) = (action, statement);
        Ok(Work::Plan(Box::new(plan)))
    }
}

impl Restored {
    fn engine(self) -> bool {
        self != Self::Source
    }

    fn source(self) -> bool {
        self != Self::Engine
    }
}

impl Plan {
    /// `jobs`: all those that this engine has for the source, whose rows are in `found`.
    fn new(file: State, restored: Restored, jobs: &Jobs, found: &Found) -> Self {
        let control = &found.control;
        let finished = control.finished;
        let rows: HashMap<u128, &Known> = found.known.iter().map(|k| (k.id, k)).collect();
        // The row says that its job goes on, or that nothing is left to do for it.
        let runs = |row: &Known| row.state == RowState::Delivered && row.mark > finished;
        let is_over = |row: &Known| match row.state {
            RowState::Delivered => row.mark <= finished,
            state => matches!(state, RowState::Dead | RowState::Skipped),
        };
        let (mut edits, mut orphans) = (Vec::new(), Vec::new());
        let (mut uncertain, mut delivered) = (Vec::new(), Vec::new());

        let held = jobs
            .held
            .iter()
            .map(|(shard, id, d)| (*shard, *id, Some(*d)));
        let released = jobs.released.iter().map(|(shard, id)| (*shard, *id, None));
        for (shard, id, held) in held.chain(released) {
            let Some(row) = rows.get(&id) else {
                match restored {
                    // A row only goes away after the end of its job.
                    Restored::Engine if !has_no_job(&file) => {
                        edits.push((shard, id, Edit::Drop));
                    }
                    _ => orphans.push((shard, id)),
                }
                continue;
            };
            if !restored.engine() && held.is_none() {
                // This engine knows its jobs. The row says it again.
                delivered.push(id);
            } else if is_over(row) {
                edits.push((shard, id, Edit::Drop));
            } else if restored.engine() || held == Some(true) || row.state == RowState::Uncertain {
                edits.push((shard, id, Edit::Hold));
                if restored.source() || runs(row) {
                    uncertain.push(id);
                }
            } else if runs(row) {
                delivered.push(id);
            }
        }
        for id in &jobs.dead {
            let Some(row) = rows.get(id) else {
                continue;
            };
            if !restored.engine() {
                // The relay will tell the death.
                if row.state != RowState::Dead {
                    delivered.push(*id);
                }
            } else if !is_over(row) {
                let pending = row.state == RowState::Pending;
                if restored.source() || runs(row) || pending {
                    uncertain.push(*id);
                }
            }
        }

        let released = jobs.released.iter().map(|(_, id)| id);
        let known = jobs.held.iter().map(|(_, id, _)| id).chain(released);
        // An engine that has the source still has the job of a row that it has delivered, unless it has ended.
        let above = match restored.source() || has_no_job(&file) {
            true => 0,
            false => file.marks,
        };
        let (first, last) = file.doubtful;
        Self {
            change: Change {
                former: control.engine,
                engine: file.engine,
                link: 0,
                marks: 0,
                jobs: known.chain(&jobs.dead).copied().collect(),
                uncertain,
                delivered,
                lost: Lost {
                    waiting: restored.source(),
                    above: above.max(finished),
                    between: (first.max(finished + 1), last),
                },
                action: "",
                statement: None,
            },
            edits,
            orphans,
            file,
        }
    }

    /// The jobs without a row become ordinary ones, or disappear. The source keeps this decision even if none is left: a former attempt may have
    /// already done it.
    pub fn decide(&mut self, keep: bool) {
        let (edit, decision) = match keep {
            true => (Edit::Release, "jobs without a row: keep"),
            false => (Edit::Drop, "jobs without a row: drop"),
        };
        self.change.statement = Some(match self.change.statement.take() {
            Some(statement) => format!("{statement}, {decision}"),
            None => decision.into(),
        });
        let orphans = self.orphans.drain(..);
        self.edits
            .extend(orphans.map(|(shard, id)| (shard, id, edit)));
    }

    /// Does it. `link` is a new one.
    pub async fn run(
        self,
        link: u128,
        engine: &mut impl Engine,
        database: &mut impl Database,
    ) -> Result<(), String> {
        if !self.orphans.is_empty() {
            return Err("some jobs have no row, and wait for a decision".into());
        }
        let phase = if has_no_job(&self.file) {
            engine.begin(self.file).await?;
            Phase::Attaching
        } else {
            engine.write(|s| s.required = true).await?;
            Phase::Attached
        };
        // Even without any change, a file that knows more than its journals learns where they end.
        if phase == Phase::Attached || !self.edits.is_empty() {
            engine.edit(&self.edits).await?;
        }
        engine
            .write(|s| (s.phase, s.command) = (phase, link))
            .await?;
        let change = Change {
            link,
            ..self.change
        };
        database.change(&change).await?;
        last_step(engine, change.marks).await
    }
}

/// The next opening is an ordinary one. `marks`: number of marks of the source.
pub async fn last_step(engine: &mut impl Engine, marks: u64) -> Result<(), String> {
    let end = |s: &mut State| {
        // The marks of the source that this engine did not know stay doubtful: a later restore can bring their rows back.
        if marks - 1 > s.marks {
            let first = match s.doubtful {
                (0, _) => s.marks + 1,
                (first, _) => first,
            };
            s.doubtful = (first, marks - 1);
        }
        (s.phase, s.required) = (Phase::Attached, false);
        (s.link, s.marks) = (s.command, marks);
        (s.next_mark, s.next_opening, s.command) = (0, 0, 0);
    };
    engine.write(end).await
}
