//! Commands of an operator for one source, while the server is stopped. Each one first says what it would do and changes nothing: the identity of the
//! source confirms it.
//!
//! An attachment and a release have three writes: the file of the source says what is going to happen, with a new link; one transaction does it in
//! the source, which gets this link; the file says that it is done. An interruption leaves a file that says so. No relay opens the source then, and
//! the same command goes on from there: the source tells whether the transaction was committed.

use crate::postgres::{Address, Session};
use crate::relay::{verify, End};
use crate::settings::Settings;
use crate::source::{Control, Database, Found, SourceState};
use solid_engine_core::config::{Config, Durability};
use solid_engine_storage::outbox::{name, random, Jobs, Phase, SourceFile, State, Stopped};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Says what both sides have.
    Show,
    Attach,
    Release,
}

/// Runs a command, and returns what it has to say. `confirmation` is the identity of the source, repeated by the operator.
pub fn run(
    cfg: &Arc<Config>,
    settings: &Settings,
    action: Action,
    confirmation: Option<&str>,
) -> Result<String, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let runtime = runtime.map_err(|e| e.to_string())?;
    let said = runtime.block_on(execute(cfg, settings, action, confirmation));
    // A name that the system still looks for does not hold the command back.
    runtime.shutdown_background();
    said
}

async fn execute(
    cfg: &Arc<Config>,
    settings: &Settings,
    action: Action,
    confirmation: Option<&str>,
) -> Result<String, String> {
    let mut sides = Sides::open(cfg, settings, action).await?;
    let source = name(sides.session.source);
    if let Some(other) = confirmation.filter(|c| *c != source) {
        return Err(format!(
            "--confirm {other}: the identity of this source is {source}. Nothing has been changed."
        ));
    }
    let title = format!("The source {} ({source})", settings.name);
    let confirm = format!("Nothing has been changed. To do it, add: --confirm {source}");
    match action {
        Action::Show => sides.show().await,
        Action::Attach => {
            let left = sides.attachable()?;
            if confirmation.is_none() {
                let warning = sides.warning().await?;
                return Ok(format!(
                    "{title} can be attached to this engine.{warning}\n{confirm}"
                ));
            }
            sides.attach(left).await?;
            Ok(format!("{title} is attached to this engine."))
        }
        Action::Release => {
            let left = sides.releasable();
            if confirmation.is_none() {
                left.map_err(reason)?;
                return Ok(format!("{title} can be released.\n{confirm}"));
            }
            if let Err(End::Reconcile(why)) = &left {
                sides.require_reconciliation(why)?;
            }
            sides.release(left.map_err(reason)?).await?;
            Ok(format!(
                "{title} is released. This engine does not start with it in its configuration any more."
            ))
        }
    }
}

/// Both sides of a source. The directory of the engine is locked, and so are the source and its control row.
struct Sides<'a> {
    settings: &'a Settings,
    shards: usize,
    stopped: Stopped,
    session: Session,
    /// Identity of this engine, 0 if it does not have any marker of a source.
    engine: u128,
    /// `outbox/COPY` is there.
    is_copy: bool,
    file: Option<State>,
    jobs: Jobs,
    found: Found,
}

/// What a command still has to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Left {
    Everything,
    /// There is no transaction to do, or it is already committed.
    File,
}

/// The server may have stopped just before the command.
const PATIENCE: Duration = Duration::from_secs(2);

const REQUIRED: &str = "it requires a reconciliation";
const GIVEN_UP: &str = "an order has given it to another engine: this directory must stay aside";
const COPY: &str = "outbox/COPY is in its directory, which is a copy, or whose backup is not over";

impl<'a> Sides<'a> {
    async fn open(
        cfg: &Arc<Config>,
        settings: &'a Settings,
        action: Action,
    ) -> Result<Self, String> {
        if cfg.storage.durability != Durability::Strict {
            return Err("durability must be strict: the engine serves sources".into());
        }
        let address = Address::of(settings)?;
        let dir = cfg.storage.data_dir.as_deref().unwrap_or_default();
        let mut stopped = Stopped::open(Path::new(dir), cfg)?;
        let mut session = Session::open(&address, &settings.schema, PATIENCE).await?;
        let (mut engine, mut is_copy, mut file) = (0, false, None);
        if let Some(directory) = stopped.directory() {
            engine = directory.engine();
            is_copy = directory.is_copy().map_err(|e| e.to_string())?;
            file = directory.file(session.source).map(|f| f.state().clone());
        }
        // The configuration may already have other channels than those of its jobs.
        let own: Option<&State> = file.as_ref().filter(|f| f.phase != Phase::Released);
        let channels = match own.filter(|_| action != Action::Attach) {
            Some(file) => file.channels.clone(),
            None => settings.channels(),
        };
        // It can last: the transaction in the source starts afterwards.
        let jobs = stopped.jobs(&[channels])?.remove(0);
        let held: Vec<u128> = jobs.held.iter().map(|(_, id)| *id).collect();
        Ok(Self {
            settings,
            shards: cfg.engine.shards,
            found: session.look(&held).await?,
            stopped,
            session,
            engine,
            is_copy,
            file,
            jobs,
        })
    }

    /// The source says that it belongs to this engine.
    fn is_ours(&self) -> bool {
        let Control { state, engine, .. } = self.found.control;
        state == SourceState::Attached && engine == self.engine
    }

    /// The transaction of the attachment that the file announces is committed, and nothing has changed since.
    fn has_just_been_attached(&self) -> bool {
        let link = self.found.control.link;
        self.is_ours() && self.file.as_ref().is_some_and(|f| f.command == link)
    }

    /// What an attachment has to do, or why it is refused.
    fn attachable(&mut self) -> Result<Left, String> {
        use Phase::*;
        let control = &self.found.control;
        let phase = self.file.as_ref().map(|f| f.phase);
        if self.is_copy {
            return Err(COPY.into());
        }
        if self.file.as_ref().is_some_and(|f| f.required) {
            return Err(REQUIRED.into());
        }
        let left = match (control.state, phase) {
            (SourceState::Restored, _) => {
                return Err(
                    "a restore was declared in the source: it requires a reconciliation".into(),
                );
            }
            (SourceState::Attached, _) if !self.is_ours() => {
                let owner = name(control.engine);
                return Err(format!("it belongs to the engine {owner}"));
            }
            (_, Some(Releasing)) => {
                return Err("its release is not finished: --release goes on".into());
            }
            (_, Some(GivenUp)) => return Err(GIVEN_UP.into()),
            (SourceState::Attached, Some(Attached)) => {
                return Err("it is already attached to this engine".into());
            }
            (SourceState::Attached, Some(Attaching)) if self.has_just_been_attached() => Left::File,
            (SourceState::Attached, _) => {
                return Err("it belongs to this engine, and its file does not say so: an older copy of the directory was restored, or a file is missing".into());
            }
            (_, Some(Attached)) => {
                return Err("its file says that it belongs to this engine, and the source does not: the source was restored".into());
            }
            (_, Some(Attaching | Released) | None) => Left::Everything,
        };
        // Its pending rows may have run in this engine.
        let marks = self.file.as_ref().map_or(0, |f| f.marks);
        if control.marks < marks {
            return Err(format!(
                "it has {} marks, and {marks} when this engine gave it back: the source was restored",
                control.marks
            ));
        }
        self.idle()?;
        let state = self.attaching(0);
        if let Some(directory) = self.stopped.directory() {
            directory.check(state.source, &state)?;
        }
        Ok(left)
    }

    /// First state of the file of a source.
    fn attaching(&self, command: u128) -> State {
        State {
            source: self.session.source,
            engine: self.engine,
            phase: Phase::Attaching,
            required: false,
            link: 0,
            marks: 0,
            next_mark: 0,
            next_opening: 0,
            command,
            doubtful: (0, 0),
            synced: vec![0; self.shards],
            channels: self.settings.channels(),
        }
    }

    /// Fails if this engine still has a job to run in the channels of the source.
    fn idle(&self) -> Result<(), String> {
        let (held, unfinished) = (self.jobs.held.len(), self.jobs.unfinished);
        if held + unfinished == 0 {
            return Ok(());
        }
        Err(format!(
            "its channels still have jobs in this engine, held: {held}, not ended: {unfinished}. Start the server, and wait for their end"
        ))
    }

    async fn attach(&mut self, left: Left) -> Result<(), String> {
        let (source, marks) = (self.session.source, self.found.control.marks);
        let interrupted = self.file.as_ref().filter(|f| f.phase == Phase::Attaching);
        let command = match interrupted {
            Some(file) => file.command,
            None => random().map_err(|e| e.to_string())?,
        };
        let mut state = self.attaching(command);
        let channels = state.channels.clone();
        let directory = self.stopped.install().map_err(|e| e.to_string())?;
        if left == Left::Everything {
            state.engine = directory.engine();
            match directory.file(source) {
                None => directory.create(state).map_err(|e| e.to_string())?,
                Some(file) => change(file, |s| {
                    (s.phase, s.command, s.channels) = (state.phase, command, state.channels);
                })?,
            }
            self.session.attach(directory.engine(), command).await?;
        }
        let file = directory.file(source).ok_or("its file has gone")?;
        change(file, |s| {
            (s.phase, s.channels) = (Phase::Attached, channels);
            (s.link, s.marks, s.command) = (command, marks, 0);
        })
    }

    /// What a release has to do, or why it is refused.
    fn releasable(&self) -> Result<Left, End> {
        let refused = |why: &str| Err(End::Retry(why.into()));
        let Some(file) = &self.file else {
            return refused("this engine has never had it");
        };
        if self.is_copy {
            return refused(COPY);
        }
        if file.required {
            return refused(REQUIRED);
        }
        self.idle()?;
        let mut known = file.clone();
        match file.phase {
            Phase::Released => return refused("it is already released"),
            Phase::GivenUp => return refused(GIVEN_UP),
            // Its attachment was never committed, or its release was.
            Phase::Attaching | Phase::Releasing if !self.is_ours() => return Ok(Left::File),
            Phase::Attaching if self.has_just_been_attached() => {
                (known.link, known.marks) = (file.command, self.found.control.marks);
            }
            _ => {}
        }
        verify(&known, &self.found, 0, false)?;
        Ok(Left::Everything)
    }

    async fn release(&mut self, left: Left) -> Result<(), String> {
        let control = &self.found.control;
        let directory = self.stopped.directory();
        let file = directory.and_then(|d| d.file(control.source));
        let file = file.ok_or("its file has gone")?;
        if left == Left::Everything {
            let command = random().map_err(|e| e.to_string())?;
            change(file, |s| {
                (s.phase, s.command) = (Phase::Releasing, command);
                (s.link, s.marks) = (control.link, control.marks);
                (s.next_mark, s.next_opening) = (0, 0);
            })?;
            let dead = &self.jobs.dead;
            self.session.release(self.engine, command, dead).await?;
        }
        change(file, |s| {
            if s.phase == Phase::Releasing {
                s.link = s.command;
            }
            (s.phase, s.command) = (Phase::Released, 0);
        })
    }

    /// The source and the engine do not have the same history: this is written as soon as it is known.
    fn require_reconciliation(&mut self, why: &str) -> Result<(), String> {
        let source = self.session.source;
        let file = self.stopped.directory().and_then(|d| d.file(source));
        let file = file.ok_or("its file has gone")?;
        change(file, |s| s.required = true)
            .map_err(|e| format!("{why}, and its file does not say it: {e}"))
    }

    async fn warning(&self) -> Result<String, String> {
        let warning = self.session.warning().await?;
        Ok(warning.map_or_else(String::new, |w| format!("\n{w}.")))
    }

    async fn show(&mut self) -> Result<String, String> {
        let rows = self.session.count().await?;
        let rows = rows.iter().map(|(state, n)| format!(", {state:?}: {n}"));
        let rows = rows.collect::<String>().to_lowercase();
        let warning = self.warning().await?;
        let Control {
            source,
            state,
            engine,
            marks,
            finished,
            ..
        } = self.found.control;
        let owner = match state {
            SourceState::New => "new".into(),
            SourceState::Attached => format!("attached to the engine {}", name(engine)),
            SourceState::Released => "released".into(),
            SourceState::Restored => "restored".into(),
        };
        let own = match &self.file {
            None => "no file".into(),
            Some(file) => {
                let phase = match file.phase {
                    Phase::Attaching => "attachment not finished",
                    Phase::Attached => "attached",
                    Phase::Releasing => "release not finished",
                    Phase::Released => "released",
                    Phase::GivenUp => "given up",
                };
                format!("{phase}, marks: {}", file.marks)
            }
        };
        let (held, dead) = (self.jobs.held.len(), self.jobs.dead.len());
        let unfinished = self.jobs.unfinished;
        let attached = self.file.as_ref().filter(|f| f.phase == Phase::Attached);
        let last = match attached {
            Some(_) if self.is_copy => Err(COPY.into()),
            Some(file) if file.required => Err(REQUIRED.into()),
            Some(file) => verify(file, &self.found, held, false)
                .map(|()| "both sides have the same history")
                .map_err(reason),
            None => self
                .attachable()
                .map(|_| "it can be attached to this engine"),
        };
        Ok(format!(
            "source {}: {}
its database: {owner}, marks: {marks}, all jobs ended up to: {finished}{rows}
this engine: {own}, jobs held: {held}, not ended: {unfinished}, dead: {dead}
{}{warning}",
            self.settings.name,
            name(source),
            last.map_or_else(|why: String| why, String::from)
        ))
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
