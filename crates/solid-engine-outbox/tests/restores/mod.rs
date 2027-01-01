//! Restores, replacements and returns of engines in the middle of a run, and the operator who repairs them with the commands of the server.
//!
//! The supported procedure is followed: a copy of the directory of an engine has its marker, or its restore is declared in the sources, and the
//! operator tells the truth. The commands can stop at any step, with a copy taken in the middle, and another restore can come before they go on.
//! Whatever happens, no job runs again after its end without a decision of the operator (`World::given`), what the sources say of the finished jobs
//! is true, and at the end every row has a job that has ended, or a decision.
//!
//! `OUTBOX_RESTORES=<first>:<count>` runs other seeds.
use super::*;
use solid_engine_outbox::reconcile::{last_step, Engine, Restored, Sides, Work, GIVEN_UP};
use solid_engine_storage::outbox::{name, Edit, Jobs};

type Outcome<T> = std::result::Result<T, String>;
type Command = Pin<Box<dyn Future<Output = Outcome<()>>>>;

/// The directory of an engine that does not run.
#[derive(Clone)]
struct Machine {
    journals: Vec<Vec<Record>>,
    files: Vec<State>,
    /// `outbox/COPY` is there.
    is_copy: bool,
}

/// What came back from a copy since the last opening of a source: its engine, or itself.
#[derive(Clone, Copy, Default)]
struct Back {
    engine: bool,
    source: bool,
    openings: usize,
}

#[derive(Clone, Copy, Debug)]
enum Order {
    Reconcile(Restored),
    /// Place of the former engine among the machines, if its directory is there.
    Replace(Option<usize>),
}

/// What the runs have gone through.
#[derive(Debug, Default)]
struct Seen {
    restores: usize,
    replacements: usize,
    orders: usize,
    done: usize,
    interrupted: usize,
    /// True statements that looked false: the clock had gone back between two commands.
    refused: usize,
    last_steps: usize,
    kept: usize,
    dropped: usize,
    uncertain: usize,
    decisions: usize,
    given_up: usize,
}

struct Run {
    simulation: Simulation,
    /// Copies of the engine, and the number of the directories that had taken its place before.
    copies: Vec<(usize, Machine)>,
    line: usize,
    /// Copies of each source.
    tables: Vec<Vec<Tables>>,
    /// Engines that were replaced, with their directories.
    machines: Rc<RefCell<Vec<Machine>>>,
    back: Vec<Back>,
    command: Option<(usize, Command)>,
    next_engine: u128,
    seen: Rc<RefCell<Seen>>,
}

/// An engine that is stopped.
struct Stopped(Around);

impl Engine for Stopped {
    async fn begin(&mut self, state: State) -> Outcome<()> {
        let first = |s: &mut State| {
            (s.phase, s.command, s.doubtful) = (state.phase, state.command, state.doubtful);
        };
        Engine::write(self, first).await
    }

    async fn edit(&mut self, edits: &[(usize, u128, Edit)]) -> Outcome<()> {
        for (n, id, edit) in edits {
            self.0.travel().await?;
            let world = &mut *self.0.world.borrow_mut();
            let shard = &mut world.nodes[*n].shard;
            edit.run(shard, *id, world.date)
                .map_err(|e| e.to_string())?;
            if *edit == Edit::Release {
                world.accept(*id);
            }
            world.write(*n);
        }
        self.0.travel().await?;
        self.0.world.borrow_mut().confirm();
        Ok(())
    }

    async fn write(&mut self, change: impl FnOnce(&mut State)) -> Outcome<()> {
        self.0.travel().await?;
        Host::write(&self.0, change)
    }
}

impl World {
    /// An operator accepts another execution.
    fn accept(&mut self, id: u128) {
        let history = self.history.entry(id).or_default();
        history.life = Life::Again;
        history.decisions += 1;
    }

    /// The disks have the journals of a stopped engine.
    fn confirm(&mut self) {
        for n in 0..SHARDS {
            let node = &mut self.nodes[n];
            let (end, news) = (node.journal.len(), node.shard.take_news());
            let answers = vec![];
            node.turns.push_back(Turn { end, news, answers });
            self.disk(n, usize::MAX);
        }
    }

    /// The journals of the engine disappear, with the last ends that they have had, and nobody learns them.
    fn disappear(&mut self) {
        for (n, job) in std::mem::take(&mut self.leases) {
            let (id, disk) = (job.job_id, &self.nodes[n].disk);
            let live = disk.jobs.get(&id) == Some(&Fate::Live) && !disk.direct.contains(&id);
            if live && self.random.one_in(2) {
                let history = self.history.entry(id).or_default();
                history.life = Life::Over;
                self.done.insert(id, history.mark);
            }
        }
    }

    fn machine(&self) -> Machine {
        let journal = |n: &Node| n.journal[..n.durable].to_vec();
        Machine {
            journals: self.nodes.iter().map(journal).collect(),
            files: self.sites.iter().map(|s| s.disk.clone()).collect(),
            is_copy: self.is_copy,
        }
    }

    fn load(&mut self, machine: Machine) {
        for (node, journal) in self.nodes.iter_mut().zip(machine.journals) {
            (node.durable, node.journal) = (journal.len(), journal);
        }
        for (site, file) in self.sites.iter_mut().zip(machine.files) {
            site.disk = file;
        }
        self.is_copy = machine.is_copy;
    }

    fn declare(&mut self, s: usize) {
        let link = self.random.next() as u128 + 1000;
        let control = &mut self.sites[s].tables.control;
        (control.state, control.link) = (SourceState::Restored, link);
    }

    /// No relay opens this source before a command.
    fn needs_a_command(&self, s: usize) -> bool {
        let (file, control) = (&self.sites[s].disk, &self.sites[s].tables.control);
        let is_open = control.state == SourceState::Attached && control.engine == file.engine;
        self.is_copy || file.required || file.phase != Phase::Attached || !is_open
    }

    fn sides(&mut self, s: usize, found: Found) -> Sides {
        let site = &self.sites[s];
        let (file, channels) = (site.disk.clone(), site.source.channels().to_vec());
        Sides {
            found,
            new: self.empty(s, file.engine, channels),
            jobs: self.jobs(s),
            file: Some(file),
            older: None,
            is_copy: self.is_copy,
            date: self.date * 1000,
            declaration: "",
        }
    }

    fn jobs(&mut self, s: usize) -> Jobs {
        let source = self.sites[s].source.clone();
        let mut jobs = Jobs::default();
        for (n, node) in self.nodes.iter_mut().enumerate() {
            let held = node.shard.held_jobs(&source, 0, usize::MAX).unwrap();
            let reports = node.shard.reports(&source, usize::MAX).unwrap();
            jobs.held.extend(held.into_iter().map(|(id, d)| (n, id, d)));
            jobs.released
                .extend(reports.unmarked.into_iter().map(|id| (n, id)));
            jobs.dead.extend(reports.dead);
        }
        jobs
    }

    /// File of an engine that has never had the source.
    fn empty(&self, s: usize, engine: u128, channels: Vec<ChannelRef>) -> State {
        State {
            source: self.sites[s].tables.control.source,
            engine,
            phase: Phase::Attaching,
            required: false,
            link: 0,
            marks: 0,
            next_mark: 0,
            next_opening: 0,
            command: 0,
            doubtful: (0, 0),
            synced: vec![0; SHARDS],
            channels,
        }
    }

    /// What must be true at any moment, in any engine and after any restore.
    fn check_history(&self) {
        for s in 0..SOURCES {
            for (id, line) in self.finished_rows(s) {
                let (control, history) = (&self.sites[s].tables.control, self.history.get(id));
                let done = self.done.get(id).is_some_and(|mark| *mark >= line.mark);
                assert!(
                    done,
                    "job {id} has not ended: {control:?}, {line:?}, {history:?}"
                );
            }
        }
    }

    /// What is not over yet.
    fn repaired(&self) -> Outcome<()> {
        for (s, site) in self.sites.iter().enumerate() {
            if self.needs_a_command(s) {
                return Err(format!("source {s}: {:?}", site.disk));
            }
            let control = &site.tables.control;
            for (id, line) in &site.tables.lines {
                let fates = self.fates(*id);
                let runs = fates.contains(&Fate::Held) || fates.contains(&Fate::Live);
                let over = match line.state {
                    RowState::Delivered => line.mark <= control.finished && !runs,
                    RowState::Dead | RowState::Skipped | RowState::Blocked => !runs,
                    _ => false,
                };
                if !over {
                    return Err(format!("{control:?}: {line:?}, {fates:?}"));
                }
            }
        }
        let held = |n: &Node| n.disk.jobs.values().any(|f| *f == Fate::Held);
        match self.nodes.iter().any(held) {
            true => Err("a job is held".into()),
            false => Ok(()),
        }
    }
}

/// The command of the server, as `command` gives it with real files.
async fn execute(
    world: Shared,
    s: usize,
    order: Order,
    machines: Rc<RefCell<Vec<Machine>>>,
    seen: Rc<RefCell<Seen>>,
) -> Outcome<()> {
    let around = || Around {
        world: world.clone(),
        s,
    };
    let (mut engine, mut database) = (Stopped(around()), around());
    let jobs = world.borrow_mut().jobs(s);
    let held = jobs.held.iter().map(|(_, id, _)| id);
    let released = jobs.released.iter().map(|(_, id)| id);
    let ids: Vec<u128> = held.chain(released).chain(&jobs.dead).copied().collect();
    let found = database.look(&ids).await?;
    let marks = found.control.marks;
    let owner = name(found.control.engine);
    let sides = world.borrow_mut().sides(s, found);
    let work = match order {
        Order::Reconcile(restored) => sides.reconcile(restored).or_else(|why| {
            assert!(why.contains("comes from a copy"), "{why}: {sides:?}");
            seen.borrow_mut().refused += 1;
            sides.reconcile(Restored::Both)
        }),
        Order::Replace(former) => {
            let former = former.map(|n| machines.borrow()[n].files[s].clone());
            sides.replace(&owner, former.as_ref(), String::new())
        }
    };
    let work = work.unwrap_or_else(|why| panic!("{order:?} is refused: {why}. {sides:?}"));
    let mut plan = match work {
        Work::Plan(plan) => Some(plan),
        Work::LastStep => None,
    };
    if let Some(plan) = plan.as_mut().filter(|p| !p.orphans.is_empty()) {
        let keep = world.borrow_mut().random.one_in(2);
        let seen = &mut *seen.borrow_mut();
        let counter = if keep {
            &mut seen.kept
        } else {
            &mut seen.dropped
        };
        *counter += plan.orphans.len();
        plan.decide(keep);
    }
    if let (Some(_), Order::Replace(Some(former))) = (&plan, order) {
        database.travel().await?;
        machines.borrow_mut()[former].files[s].phase = Phase::GivenUp;
    }
    if sides.is_copy {
        for s in 0..SOURCES {
            database.travel().await?;
            let world = world.clone();
            let take = |s: &mut State| (s.required, s.command) = (true, 0);
            Host::write(&Around { world, s }, take)?;
        }
        database.travel().await?;
        world.borrow_mut().is_copy = false;
    }
    let Some(plan) = plan else {
        seen.borrow_mut().last_steps += 1;
        return last_step(&mut engine, marks).await;
    };
    seen.borrow_mut().uncertain += plan.change.uncertain.len();
    let link = Host::random(&engine.0)?;
    plan.run(link, &mut engine, &mut database).await
}

impl Run {
    fn new(seed: u64, seen: Rc<RefCell<Seen>>) -> Self {
        let simulation = Simulation::new(seed);
        simulation.world.borrow_mut().careless = false;
        Self {
            simulation,
            copies: vec![],
            line: 0,
            tables: vec![vec![]; SOURCES],
            machines: Rc::default(),
            back: vec![Back::default(); SOURCES],
            command: None,
            next_engine: 1000,
            seen,
        }
    }

    fn below(&self, n: usize) -> usize {
        self.simulation.world.borrow_mut().random.below(n)
    }

    fn pick<T: Clone>(&self, all: &[T]) -> Option<T> {
        (!all.is_empty()).then(|| all[self.below(all.len())].clone())
    }

    /// The server, or the command, ends.
    fn stop(&mut self) {
        self.simulation.relays.fill_with(|| None);
        self.command = None;
    }

    /// Something comes back from a copy.
    fn note(&mut self, sites: std::ops::Range<usize>, note: impl Fn(&mut Back)) {
        let world = &mut *self.simulation.world.borrow_mut();
        world.restored = true;
        for s in sites {
            note(&mut self.back[s]);
            self.back[s].openings = world.sites[s].openings;
        }
        self.seen.borrow_mut().restores += 1;
    }

    /// Another directory takes the place of the one of the engine.
    fn restore_engine(&mut self, machine: Machine, declared: bool) {
        self.stop();
        self.line += 1;
        self.note(0..SOURCES, |b| b.engine = true);
        let world = &mut *self.simulation.world.borrow_mut();
        world.load(machine);
        if declared {
            (0..SOURCES).for_each(|s| world.declare(s));
        }
        world.start();
    }

    /// Without the engine, which goes on until its relay sees it.
    fn restore_source(&mut self, s: usize, mut tables: Tables, declared: bool) {
        if self.command.is_some() {
            self.stop();
            self.simulation.world.borrow_mut().start();
        }
        self.simulation.relays[s] = None;
        self.note(s..s + 1, |b| b.source = true);
        // The transactions in progress are not in a copy.
        tables.lines.values_mut().for_each(|l| l.locked = false);
        let world = &mut *self.simulation.world.borrow_mut();
        world.sites[s].tables = tables;
        if declared {
            world.declare(s);
        }
    }

    fn copy_engine(&mut self) {
        let mut machine = self.simulation.world.borrow().machine();
        machine.is_copy |= self.below(3) > 0;
        self.copies.push((self.line, machine));
        if self.copies.len() > 3 {
            self.copies.remove(0);
        }
    }

    fn copy_source(&mut self, s: usize) {
        let tables = self.simulation.world.borrow().sites[s].tables.clone();
        self.tables[s].push(tables);
        if self.tables[s].len() > 3 {
            self.tables[s].remove(0);
        }
    }

    /// A copy of the engine, whole or not. The journals and the files of the sources can come from different moments.
    fn return_of_the_engine(&mut self) {
        let Some((line, copy)) = self.pick(&self.copies) else {
            return;
        };
        let (mut machine, part) = (copy.clone(), self.below(6));
        let now = self.simulation.world.borrow().machine();
        // Nothing can see that a part comes from a directory that a former restore has replaced: only a whole one is supported then.
        let same = line == self.line;
        if part < 3 && same {
            machine.is_copy = now.is_copy;
            match part {
                0 => machine.journals = now.journals,
                1 => machine.files = now.files,
                _ => (machine.files, machine.journals[0]) = (now.files, now.journals[0].clone()),
            }
        }
        let declared = !copy.is_copy || (part < 3 && same) || self.below(2) == 0;
        self.simulation.world.borrow_mut().disappear();
        self.restore_engine(machine, declared);
    }

    fn return_of_the_source(&mut self, s: usize) {
        if let Some(tables) = self.pick(&self.tables[s]) {
            // The engine can come from a copy of the same moment, and only this source said it.
            let is_known = {
                let world = self.simulation.world.borrow();
                !self.back[s].engine || world.is_copy || world.sites[s].disk.required
            };
            let declared = !is_known || self.below(2) == 0;
            self.restore_source(s, tables, declared);
        }
    }

    /// Another engine takes the place of this one, whose directory is lost or not: an empty one, or one that was replaced before.
    fn change_the_engine(&mut self) {
        self.seen.borrow_mut().replacements += 1;
        let machine = self.simulation.world.borrow().machine();
        let is_lost = self.below(3) == 0;
        let known = self.machines.borrow().len();
        let former = self.below(known + 1);
        let next = match former < known {
            true => self.machines.borrow_mut().swap_remove(former),
            false => {
                self.next_engine += 1;
                let world = self.simulation.world.borrow();
                let file = |s: usize| {
                    let channels = channels(s).into_iter().map(|(_, c)| c).collect();
                    world.empty(s, self.next_engine, channels)
                };
                Machine {
                    journals: vec![vec![]; SHARDS],
                    files: (0..SOURCES).map(file).collect(),
                    is_copy: false,
                }
            }
        };
        match is_lost {
            true => self.simulation.world.borrow_mut().disappear(),
            false => self.machines.borrow_mut().push(machine),
        }
        self.restore_engine(next, false);
        // An engine that had this source before cannot see that it was restored to that time.
        let returns = (0..SOURCES).filter(|s| self.back[*s].source);
        returns.for_each(|s| self.simulation.world.borrow_mut().declare(s));
    }

    fn needs_a_command(&self, s: usize) -> bool {
        self.simulation.world.borrow().needs_a_command(s)
    }

    /// The operator stops the server and gives a command.
    fn operate(&mut self, s: usize) {
        if !self.needs_a_command(s) {
            return;
        }
        let (file, owner) = {
            let world = self.simulation.world.borrow();
            let site = &world.sites[s];
            (site.disk.clone(), site.tables.control.engine)
        };
        let order = if owner == file.engine {
            Order::Reconcile(match (self.back[s].engine, self.back[s].source) {
                (true, false) => Restored::Engine,
                (true, true) => Restored::Both,
                (false, _) => Restored::Source,
            })
        } else {
            let has_it = |m: &Machine| {
                let (file, phase) = (&m.files[s], m.files[s].phase);
                file.engine == owner && phase != Phase::Attaching && !m.is_copy
            };
            let former = self.machines.borrow().iter().position(has_it);
            let former = former.filter(|_| self.below(2) == 0);
            if former.is_none() && self.back[s].source {
                // Nothing else can say that this source was restored.
                self.simulation.world.borrow_mut().declare(s);
            }
            Order::Replace(former)
        };
        self.stop();
        let world = self.simulation.world.clone();
        world.borrow_mut().start();
        if file.phase == Phase::GivenUp {
            self.seen.borrow_mut().given_up += 1;
            let found = world.borrow().sites[s].tables.look(&[]);
            let sides = world.borrow_mut().sides(s, found);
            let refused = [
                sides.attach(),
                sides.reconcile(Restored::Both),
                sides.replace(&name(owner), None, String::new()),
            ];
            for work in refused {
                assert_eq!(work.unwrap_err(), GIVEN_UP);
            }
            return;
        }
        world.borrow_mut().edited = true;
        world.borrow_mut().sites[s].messages = 0;
        self.seen.borrow_mut().orders += 1;
        let (machines, seen) = (self.machines.clone(), self.seen.clone());
        self.command = Some((s, Box::pin(execute(world, s, order, machines, seen))));
    }

    /// The command goes on, or stops there.
    fn go_on(&mut self, interrupted: bool) {
        let Some((s, command)) = &mut self.command else {
            return;
        };
        let s = *s;
        let context = &mut Context::from_waker(Waker::noop());
        let done = match interrupted {
            true => Err("interrupted".into()),
            false => match command.as_mut().poll(context) {
                Poll::Pending => return,
                Poll::Ready(done) => done,
            },
        };
        self.stop();
        self.simulation.world.borrow_mut().start();
        let over = !self.needs_a_command(s);
        assert!(over || done.is_err(), "a command does nothing");
        if over {
            self.back[s] = Back::default();
        }
        let seen = &mut *self.seen.borrow_mut();
        match done {
            Ok(()) => seen.done += 1,
            Err(_) => seen.interrupted += 1,
        }
    }

    /// The operator decides for a row in doubt, or for the row of a dead job.
    fn decide(&mut self, s: usize) {
        let world = &mut *self.simulation.world.borrow_mut();
        let waits = |l: &Line| matches!(l.state, RowState::Uncertain | RowState::Dead);
        let lines = world.sites[s].tables.lines.iter();
        let ids: Vec<u128> = lines
            .filter(|(_, l)| waits(l) && !l.locked)
            .map(|(id, _)| *id)
            .collect();
        let Some(id) = world.random.pick(&ids) else {
            return;
        };
        let choice = world.random.below(8);
        let line = world.sites[s].tables.lines.get_mut(&id).unwrap();
        let was_dead = line.state == RowState::Dead;
        line.state = match choice {
            0 | 1 => RowState::Skipped,
            // This state is only for a row that has never run: the relay stops the source if the engine still knows the dead job.
            2 if was_dead => RowState::Pending,
            _ => RowState::Again,
        };
        let state = line.state;
        self.seen.borrow_mut().decisions += 1;
        if state != RowState::Skipped {
            world.accept(id);
        }
        if state == RowState::Pending {
            world.restored = true;
            self.back[s].source = true;
            self.back[s].openings = world.sites[s].openings;
        }
    }

    fn step(&mut self) {
        let s = self.below(SOURCES);
        if self.command.is_some() {
            match self.below(40) {
                0 | 1 => self.go_on(true),
                2 => self.simulation.world.borrow_mut().insert(s),
                3 => self.decide(s),
                4 => self.copy_engine(),
                5 => self.copy_source(s),
                6 => self.simulation.world.borrow_mut().wait(100),
                7 if self.below(4) == 0 => self.return_of_the_engine(),
                8 if self.below(4) == 0 => self.return_of_the_source(s),
                _ => {
                    let s = self.command.as_ref().unwrap().0;
                    self.simulation.world.borrow_mut().sites[s].messages += 1;
                    self.go_on(false);
                }
            }
        } else {
            match self.below(1000) {
                0..=9 => self.copy_engine(),
                10..=19 => self.copy_source(s),
                20..=22 => self.return_of_the_engine(),
                23..=25 => self.return_of_the_source(s),
                26 => {
                    self.return_of_the_source(s);
                    self.return_of_the_engine();
                }
                27..=28 => self.change_the_engine(),
                29..=69 => self.operate(s),
                70..=139 => self.decide(s),
                _ => self.simulation.step(),
            }
        }
        self.after_a_step();
    }

    fn after_a_step(&mut self) {
        let world = self.simulation.world.borrow();
        world.check_history();
        for (site, back) in world.sites.iter().zip(&mut self.back) {
            // Its relay has found the same history on both sides.
            if site.openings > back.openings {
                *back = Back::default();
            }
        }
    }

    /// Nothing fails any more, and the operator does everything that is needed.
    fn repair(&mut self) {
        self.go_on(true);
        self.simulation.world.borrow_mut().calm = true;
        self.simulation.repair();
        let mut left = Ok(());
        for round in 0..3_000 {
            for s in 0..SOURCES {
                // This directory must stay aside: another engine takes its place.
                let given_up = {
                    let world = self.simulation.world.borrow();
                    world.sites[s].disk.phase == Phase::GivenUp
                };
                if given_up {
                    self.machines.borrow_mut().clear();
                    self.change_the_engine();
                }
                self.operate(s);
                while self.command.is_some() {
                    self.simulation.world.borrow_mut().sites[s].messages = 1;
                    self.go_on(false);
                    self.after_a_step();
                }
                self.decide_everything(s);
            }
            let simulation = &mut self.simulation;
            for s in 0..SOURCES {
                simulation.world.borrow_mut().sites[s].messages = 1;
                simulation.relay(s);
            }
            simulation.world.borrow_mut().work_hard(round);
            self.after_a_step();
            left = self.simulation.world.borrow().repaired();
            if left.is_ok() {
                return;
            }
        }
        panic!("{left:?}, {:?}", self.simulation.ends);
    }

    fn decide_everything(&mut self, s: usize) {
        let world = &mut *self.simulation.world.borrow_mut();
        let lines = world.sites[s].tables.lines.iter_mut();
        let waits = lines.filter(|(_, l)| l.state == RowState::Uncertain);
        let ids: Vec<u128> = waits.map(|(id, _)| *id).collect();
        for id in ids {
            let again = world.random.below(4) > 0;
            let line = world.sites[s].tables.lines.get_mut(&id).unwrap();
            line.state = match again {
                true => RowState::Again,
                false => RowState::Skipped,
            };
            if again {
                world.accept(id);
            }
        }
    }
}

struct Seed(u64);

impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("OUTBOX_RESTORES={}:1", self.0);
        }
    }
}

#[test]
fn nothing_runs_again_without_a_decision_whatever_comes_back() {
    let seeds = std::env::var("OUTBOX_RESTORES").unwrap_or("1:200".into());
    let (first, count) = seeds.split_once(':').unwrap();
    let (first, count): (u64, u64) = (first.parse().unwrap(), count.parse().unwrap());
    let seen = Rc::default();
    for seed in first..first + count {
        let _seed = Seed(seed);
        let mut run = Run::new(seed, Rc::clone(&seen));
        for _ in 0..1_500 {
            run.step();
        }
        run.repair();
    }
    println!("{count} seeds from {first}: {seen:?}");
}

/// After a reconciliation, many held jobs can wait for the decision of an operator, or never have it. The source is asked for each of them in turn, a
/// few at a time, and no more for those that have it.
#[test]
fn rows_that_wait_for_a_decision_cost_little() {
    let wanted = |c: &Config, s: &Settings| c.limits.max_jobs_per_shard >= 1000 && s.batch == 3;
    let mut simulation = Simulation::with(wanted);
    (1..=10).for_each(|id| simulation.row(id, "mails", 0, 0));
    simulation.deliver(1..=10);
    let world = simulation.world.clone();
    {
        let world = &mut *world.borrow_mut();
        (world.restored, world.edited) = (true, true);
        world.declare(0);
    }
    simulation.restart();
    let order = Order::Reconcile(Restored::Engine);
    let mut command = Box::pin(execute(
        world.clone(),
        0,
        order,
        Rc::default(),
        Rc::default(),
    ));
    loop {
        world.borrow_mut().sites[0].messages = 1;
        if let Poll::Ready(done) = command
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            break done.unwrap();
        }
    }
    drop(command);
    simulation.restart();
    let state = |id| simulation.line(id).state;
    assert!((1..=10)
        .all(|id| state(id) == RowState::Uncertain && world.borrow().fates(id) == [Fate::Held]));

    let asked = |simulation: &mut Simulation| {
        simulation.wait(1_000);
        {
            let site = &mut world.borrow_mut().sites[0];
            (site.asked, site.most) = (BTreeMap::new(), 0);
        }
        simulation.wait(20_000);
        let site = &world.borrow().sites[0];
        let turns = 20_000 / site.settings.checkpoint_ms.min(1_000) as usize;
        let all: usize = site.asked.values().sum();
        assert!(
            site.most <= 3 && all <= 3 * (turns + 1),
            "{all}, {}",
            site.most
        );
        site.asked.clone()
    };
    let before = asked(&mut simulation);
    let (least, most) = (
        before.values().min().unwrap(),
        before.values().max().unwrap(),
    );
    assert!(before.len() == 10 && most - least <= 1, "{before:?}");
    simulation.change(9, |l| l.state = RowState::Skipped);
    simulation.change(10, |l| l.state = RowState::Again);
    world.borrow_mut().accept(10);
    let after: Vec<u128> = asked(&mut simulation).into_keys().collect();
    assert_eq!(after, (1..=8).collect::<Vec<_>>());
    assert_eq!(simulation.line(10).state, RowState::Delivered);
    assert_eq!(world.borrow().fates(9), [Fate::Ended]);
}
