//! Commands of an operator for one source, while the server is stopped. Each one first says what it would do and changes nothing: the identity of the
//! source confirms it.
//!
//! An attachment, a replacement and a reconciliation give the source to this engine, or leave it there: `reconcile` has their steps. A release has
//! three writes: the file of the source says what is going to happen, with a new link; one transaction does it in the source, which gets this link;
//! the file says that it is done. An interruption leaves a file that says so. No relay opens the source then, and the same command goes on from
//! there: the source tells whether the transaction was committed.

use crate::database::{Address, Session};
use crate::order::{Action, Order, Proof};
use crate::reconcile::{
    has_no_job, is_almost_done, last_step, Engine, Sides, Work, COPY, GIVEN_UP, REQUIRED,
};
use crate::relay::End;
use crate::settings::Settings;
use crate::source::{Control, SourceState};
use solid_engine_core::config::{Config, Durability};
use solid_engine_storage::outbox::{name, random, Edit, Phase, SourceFile, State, Stopped};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Runs a command, and returns what it has to say.
pub fn run(cfg: &Arc<Config>, settings: &Settings, order: &Order) -> Result<String, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let runtime = runtime.map_err(|e| e.to_string())?;
    let said = runtime.block_on(execute(cfg, settings, order));
    // A name that the system still looks for does not hold the command back.
    runtime.shutdown_background();
    said
}

async fn execute(cfg: &Arc<Config>, settings: &Settings, order: &Order) -> Result<String, String> {
    let mut command = Command::open(cfg, settings).await?;
    let source = name(command.session.source());
    let confirmation = order.confirmation.as_deref();
    if let Some(other) = confirmation.filter(|c| *c != source) {
        return Err(format!(
            "--confirm {other}: the identity of this source is {source}. Nothing has been changed."
        ));
    }
    let title = format!("The source {} ({source})", settings.name);
    let confirm = format!("Nothing has been changed. To do it, add: --confirm {source}");
    let (work, can, done) = match &order.action {
        Action::Show => return command.show().await,
        Action::Release => {
            let left = command.releasable();
            if confirmation.is_none() {
                left.map_err(reason)?;
                return Ok(format!("{title} can be released.\n{confirm}"));
            }
            if let Err(End::Reconcile(why)) = &left {
                command.require_reconciliation(why)?;
            }
            command.release(left.map_err(reason)?).await?;
            return Ok(format!(
                "{title} is released. This engine does not start with it in its configuration any more."
            ));
        }
        Action::Attach => (
            command.attachable()?,
            "can be attached to this engine.",
            "is attached to this engine.",
        ),
        Action::Replace { engine, proof } => (
            command.replaceable(engine, proof)?,
            match proof {
                Proof::Directory(_) => "can be given to this engine. The directory of the former one will never serve it again.",
                Proof::Isolated(_) => "can be given to this engine. Nothing proves that the former one is out: if it still runs, the jobs that it has already released can run twice.",
            },
            "belongs to this engine.",
        ),
        Action::Reconcile(restored) => (
            command.sides.reconcile(*restored)?,
            "can be reconciled.",
            "is reconciled.",
        ),
    };
    let report = command.report(&work).await?;
    if confirmation.is_none() {
        let warning = command.warning().await?;
        let doubt = doubt(&work, &order.action, command.sides.declaration);
        return Ok(format!("{title} {can}{report}{warning}{doubt}\n{confirm}"));
    }
    command.give(work, order).await?;
    Ok(format!("{title} {done}{report}"))
}

/// What nothing shows here. The rows that wait in the source would run again if it was restored. And a restored source does not name the engines that
/// it has had since its backup: one that still runs goes on with the jobs that it has released.
fn doubt(work: &Work, action: &Action, declaration: &str) -> String {
    let is_blind = match action {
        Action::Attach => true,
        Action::Replace { proof, .. } => matches!(proof, Proof::Isolated(_)),
        _ => false,
    };
    match work {
        Work::Plan(plan) if plan.change.lost.waiting => {
            "\nIf another engine has had this source since the backup, stop it first: the jobs that it has released go on, and these rows are the same ones.".into()
        }
        Work::Plan(_) if is_blind => format!(
            "\nIf this database was restored from a backup, some of these rows may already have been executed. Declare it first: {declaration}"
        ),
        _ => String::new(),
    }
}

/// Both sides of a source. The directory of the engine is locked, and so is the source.
struct Command<'a> {
    cfg: &'a Arc<Config>,
    settings: &'a Settings,
    stopped: Stopped,
    session: Session,
    sides: Sides,
    /// Why a journal is older than the file of a source, this one or another one.
    older: Option<String>,
    /// Directory of the former engine, locked too, for a replacement that has it.
    former: Option<Stopped>,
}

/// What a release still has to do.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Left {
    Everything,
    /// There is no transaction to do, or it is already committed.
    File,
}

/// The server may have stopped just before the command.
const PATIENCE: Duration = Duration::from_secs(2);
/// How long a command looks for an engine that an operator says to be isolated. The relay of an engine that runs tries again after 10 seconds at
/// most, and its connection can take 10 more.
const OBSERVATION: Duration = Duration::from_secs(30);
/// Jobs without a row that a command names.
const NAMES: usize = 10;

const GONE: &str = "its file has gone";

impl<'a> Command<'a> {
    async fn open(cfg: &'a Arc<Config>, settings: &'a Settings) -> Result<Self, String> {
        if cfg.storage.durability != Durability::Strict {
            return Err("durability must be strict: the engine serves sources".into());
        }
        let address = Address::of(settings)?;
        let dir = cfg.storage.data_dir.as_deref().unwrap_or_default();
        let mut stopped = Stopped::open(Path::new(dir), cfg)?;
        let mut session = Session::open(&address, PATIENCE).await?;
        let source = session.source();
        let (mut engine, mut is_copy, mut file) = (0, false, None);
        if let Some(directory) = stopped.directory() {
            engine = directory.engine();
            is_copy = directory.is_copy().map_err(|e| e.to_string())?;
            file = directory.file(source).map(|f| f.state().clone());
        }
        // The configuration may already have other channels than those of its jobs.
        let own = file.as_ref().filter(|f| !has_no_job(f));
        let channels = own.map_or_else(|| settings.channels(), |f| f.channels.clone());
        // It can last: nothing in the source waits for it.
        let (mut jobs, mut older) = stopped.jobs(&[channels])?;
        let (jobs, own) = (jobs.remove(0), older.get(&source).cloned());
        if let Some(file) = file.as_mut().filter(|_| own.is_some()) {
            file.suspect();
        }
        let held = jobs.held.iter().map(|(_, id, _)| id);
        let released = jobs.released.iter().map(|(_, id)| id);
        let ids: Vec<u128> = held.chain(released).chain(&jobs.dead).copied().collect();
        let date = SystemTime::now().duration_since(UNIX_EPOCH);
        let date = date.map_err(|e| e.to_string())?.as_micros() as u64;
        let sides = Sides {
            found: session.examine(&ids).await?,
            new: State {
                source,
                engine,
                phase: Phase::Attaching,
                required: false,
                link: 0,
                marks: 0,
                next_mark: 0,
                next_opening: 0,
                command: 0,
                doubtful: (0, 0),
                synced: vec![0; cfg.engine.shards],
                channels: settings.channels(),
            },
            file,
            older: own,
            is_copy,
            jobs,
            date,
            declaration: address.declaration(),
        };
        Ok(Self {
            cfg,
            settings,
            stopped,
            session,
            sides,
            older: older.pop_first().map(|(_, why)| why),
            former: None,
        })
    }

    fn attachable(&mut self) -> Result<Work, String> {
        if let Some(why) = &self.older {
            return Err(why.clone());
        }
        let work = self.sides.attach()?;
        self.check(&work)?;
        Ok(work)
    }

    fn replaceable(&mut self, engine: &str, proof: &Proof) -> Result<Work, String> {
        let work = match proof {
            Proof::Isolated(how) => {
                let statement = format!("isolated, says the operator: {how}");
                self.sides.replace(engine, None, statement)?
            }
            Proof::Directory(path) => {
                // Otherwise, only the last step can be left: this directory has already said that it is out.
                let former = match self.sides.belongs_to_another() {
                    true => Some(self.lock_former(path)?),
                    false => None,
                };
                let statement = format!("verified stop: {path}");
                self.sides.replace(engine, former.as_ref(), statement)?
            }
        };
        self.check(&work)?;
        Ok(work)
    }

    /// The channels of a new source must not be those of another one.
    fn check(&mut self, work: &Work) -> Result<(), String> {
        match (work, self.stopped.directory()) {
            (Work::Plan(plan), Some(directory)) => directory.check(plan.file.source, &plan.file),
            _ => Ok(()),
        }
    }

    /// Locks the directory of the engine that has the source, and returns the state of its file.
    fn lock_former(&mut self, path: &str) -> Result<State, String> {
        let refused = |why: &str| format!("{path}: {why}");
        let control = &self.sides.found.control;
        let former = Stopped::of_another(Path::new(path), self.cfg);
        let mut former = former.map_err(|e| refused(&e))?;
        let directory = former.directory();
        let Some(directory) = directory.filter(|d| d.engine() == control.engine) else {
            return Err(refused(
                "this is not the directory of the engine that has it",
            ));
        };
        if directory.is_copy().map_err(|e| refused(&e.to_string()))? {
            return Err(refused(
                "outbox/COPY is there, and a copy says nothing of its original",
            ));
        }
        let Some(file) = directory.file(control.source) else {
            return Err(refused("this directory has never had it"));
        };
        let state = file.state().clone();
        self.former = Some(former);
        Ok(state)
    }

    /// The source goes to this engine, or stays there.
    async fn give(&mut self, work: Work, order: &Order) -> Result<(), String> {
        let (source, marks) = (self.session.source(), self.sides.found.control.marks);
        let mut plan = match work {
            Work::Plan(plan) => plan,
            Work::LastStep => {
                let mut files = Files::of(&mut self.stopped, source)?;
                return last_step(&mut files, marks).await;
            }
        };
        match order.keep {
            Some(keep) => plan.decide(keep),
            None if plan.orphans.is_empty() => {}
            None => {
                return Err(format!(
                    "{} jobs have no row. Say what becomes of them: --jobs-without-row keep, or drop. Nothing has been changed.",
                    plan.orphans.len()
                ));
            }
        }
        if let Action::Replace { .. } = order.action {
            match &mut self.former {
                // Its own directory says it before the source has another owner.
                Some(former) => {
                    let file = former.directory().and_then(|d| d.file(source));
                    change(file.ok_or(GONE)?, |s| s.phase = Phase::GivenUp)?;
                }
                None => self.session.observe(OBSERVATION).await?,
            }
        }
        let mut files = Files::of(&mut self.stopped, source)?;
        let directory = files.stopped.install().map_err(|e| e.to_string())?;
        (plan.file.engine, plan.change.engine) = (directory.engine(), directory.engine());
        let link = random().map_err(|e| e.to_string())?;
        plan.run(link, &mut files, &mut self.session).await
    }

    /// What a release has to do, or why it is refused.
    fn releasable(&self) -> Result<Left, End> {
        let refused = |why: &str| Err(End::Retry(why.into()));
        let Some(file) = &self.sides.file else {
            return refused("this engine has never had it");
        };
        match file.phase {
            Phase::Released => return refused("it is already released"),
            Phase::GivenUp => return refused(GIVEN_UP),
            _ => {}
        }
        if self.sides.is_copy {
            return refused(COPY);
        }
        if let Some(why) = &self.older {
            return refused(why);
        }
        if file.required {
            return refused(REQUIRED);
        }
        self.sides.idle()?;
        let control = &self.sides.found.control;
        let is_ours = control.state == SourceState::Attached && control.engine == file.engine;
        let mut known = file.clone();
        match file.phase {
            // Its attachment was never committed, or its release was.
            Phase::Attaching | Phase::Releasing if !is_ours => return Ok(Left::File),
            Phase::Attaching if is_almost_done(file, control) => {
                (known.link, known.marks) = (file.command, control.marks);
            }
            _ => {}
        }
        self.sides.verify(&known)?;
        Ok(Left::Everything)
    }

    async fn release(&mut self, left: Left) -> Result<(), String> {
        let control = &self.sides.found.control;
        let directory = self.stopped.directory();
        let file = directory.and_then(|d| d.file(control.source));
        let file = file.ok_or(GONE)?;
        if left == Left::Everything {
            let command = random().map_err(|e| e.to_string())?;
            change(file, |s| {
                (s.phase, s.command) = (Phase::Releasing, command);
                (s.link, s.marks) = (control.link, control.marks);
                (s.next_mark, s.next_opening) = (0, 0);
            })?;
            let dead = &self.sides.jobs.dead;
            self.session.release(control.engine, command, dead).await?;
        }
        change(file, |s| {
            if s.phase == Phase::Releasing {
                s.link = s.command;
            }
            (s.phase, s.command, s.doubtful) = (Phase::Released, 0, (0, 0));
        })
    }

    /// The source and the engine do not have the same history: this is written as soon as it is known.
    fn require_reconciliation(&mut self, why: &str) -> Result<(), String> {
        let source = self.session.source();
        let file = self.stopped.directory().and_then(|d| d.file(source));
        change(file.ok_or(GONE)?, |s| s.required = true)
            .map_err(|e| format!("{why}, and its file does not say it: {e}"))
    }

    async fn warning(&mut self) -> Result<String, String> {
        let warning = self.session.warning().await?;
        Ok(warning.map_or_else(String::new, |w| format!("\n{w}.")))
    }

    /// What a command changes besides the owner, in numbers.
    async fn report(&mut self, work: &Work) -> Result<String, String> {
        let Work::Plan(plan) = work else {
            return Ok(" A former command was interrupted before its last step.".into());
        };
        let lost = self.session.count_lost(&plan.change).await? as usize;
        let jobs = |edit| plan.edits.iter().filter(|(.., e)| *e == edit).count();
        let numbers = [
            (
                "rows that wait for a decision",
                lost + plan.change.uncertain.len(),
            ),
            ("rows whose job goes on", plan.change.delivered.len()),
            ("jobs held again", jobs(Edit::Hold)),
            ("jobs that disappear", jobs(Edit::Drop)),
            ("jobs without a row", plan.orphans.len()),
        ];
        let numbers = numbers.iter().filter(|(_, n)| *n > 0);
        let mut report: String = numbers.map(|(what, n)| format!("\n{what}: {n}")).collect();
        for (n, (_, id)) in plan.orphans.iter().take(NAMES).enumerate() {
            report += if n == 0 { ", the first ones: " } else { ", " };
            report += &name(*id);
        }
        Ok(report)
    }

    async fn show(&mut self) -> Result<String, String> {
        let rows = self.session.count().await?;
        let rows = rows.iter().map(|(state, n)| format!(", {state:?}: {n}"));
        let rows = rows.collect::<String>().to_lowercase();
        let warning = self.warning().await?;
        let last = self.conclusion().unwrap_or_else(|why| why);
        let Control {
            source,
            state,
            engine,
            marks,
            finished,
            ..
        } = self.sides.found.control;
        let owner = match state {
            SourceState::New => "new".into(),
            SourceState::Attached => format!("attached to the engine {}", name(engine)),
            SourceState::Released => "released".into(),
            SourceState::Restored if engine == 0 => "restored".into(),
            SourceState::Restored => format!("restored, of the engine {}", name(engine)),
        };
        let own = match &self.sides.file {
            None => "no file".into(),
            Some(file) => {
                let phase = match file.phase {
                    Phase::Attaching => "attachment not finished",
                    Phase::Attached => "attached",
                    Phase::Releasing => "release not finished",
                    Phase::Released => "released",
                    Phase::GivenUp => "given up",
                };
                format!("{phase}, last mark: {}", file.marks)
            }
        };
        let jobs = &self.sides.jobs;
        let (held, unfinished, dead) = (jobs.held.len(), jobs.released.len(), jobs.dead.len());
        Ok(format!(
            "source {}: {}
its database: {owner}, last mark: {marks}, all jobs ended up to: {finished}{rows}
this engine: {own}, jobs held: {held}, not ended: {unfinished}, dead: {dead}
{last}{warning}",
            self.settings.name,
            name(source),
        ))
    }

    /// What an operator can expect now, or what prevents it.
    fn conclusion(&mut self) -> Result<String, String> {
        let file = self.sides.file.as_ref();
        let Some(file) = file.filter(|f| f.phase == Phase::Attached) else {
            self.attachable()?;
            return Ok("it can be attached to this engine".into());
        };
        if self.sides.is_copy {
            return Err(COPY.into());
        }
        if let Some(why) = &self.sides.older {
            return Err(format!("{why}: {REQUIRED}"));
        }
        if file.required {
            return Err(REQUIRED.into());
        }
        self.sides.verify(file).map_err(reason)?;
        Ok("both sides have the same history".into())
    }
}

/// The files of this engine, for a source.
struct Files<'a> {
    stopped: &'a mut Stopped,
    source: u128,
    /// Last sequence of each journal on its disk, once they have changed. Otherwise the disk has nothing new.
    synced: Option<Vec<u64>>,
}

impl<'a> Files<'a> {
    /// A restored copy becomes an ordinary directory, whose sources all require a reconciliation.
    fn of(stopped: &'a mut Stopped, source: u128) -> Result<Self, String> {
        if let Some(directory) = stopped.directory() {
            if directory.is_copy().map_err(|e| e.to_string())? {
                directory.take_copy().map_err(|e| e.to_string())?;
            }
        }
        Ok(Self {
            stopped,
            source,
            synced: None,
        })
    }

    fn file(&mut self) -> Result<&mut SourceFile, String> {
        let directory = self.stopped.directory();
        let file = directory.and_then(|d| d.file(self.source));
        file.ok_or_else(|| GONE.into())
    }
}

impl Engine for Files<'_> {
    async fn begin(&mut self, state: State) -> Result<(), String> {
        let directory = self.stopped.directory().ok_or(GONE)?;
        match directory.file(self.source) {
            None => directory.create(state).map_err(|e| e.to_string()),
            Some(file) => change(file, |s| {
                (s.phase, s.command, s.doubtful) = (state.phase, state.command, state.doubtful);
                s.channels = state.channels;
            }),
        }
    }

    async fn edit(&mut self, edits: &[(usize, u128, Edit)]) -> Result<(), String> {
        let ends = self.stopped.edit(edits).map_err(|e| e.to_string())?;
        self.synced = Some(ends);
        Ok(())
    }

    async fn write(&mut self, change: impl FnOnce(&mut State)) -> Result<(), String> {
        let synced = self.synced.clone();
        let file = self.file()?;
        let synced = synced.unwrap_or_else(|| file.state().synced.clone());
        file.write(synced, change).map_err(|e| e.to_string())
    }
}

fn reason(end: End) -> String {
    match end {
        End::Retry(why) => why,
        End::Reconcile(why) => format!("{why}: {REQUIRED}"),
    }
}

/// The disk has nothing new: only a running engine knows more sequences.
fn change(file: &mut SourceFile, change: impl FnOnce(&mut State)) -> Result<(), String> {
    let synced = file.state().synced.clone();
    file.write(synced, change).map_err(|e| e.to_string())
}
