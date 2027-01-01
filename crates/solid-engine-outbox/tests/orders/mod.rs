//! What each command accepts, and what becomes of each job and of each row, without any I/O. The `restores` part of the simulation shows that these
//! decisions are enough, whatever comes back and whatever stops; here is the reason of each of them.
use super::tables::{Line, Tables};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_outbox::reconcile::{
    last_step, Engine, Plan, Restored, Sides, Work, COPY, GIVEN_UP, REQUIRED,
};
use solid_engine_outbox::source::{
    Batch, Change, Control, Database, Found, Mark, Marked, Next, Old, Row, RowState, SourceState,
};
use solid_engine_storage::outbox::{name, Edit, Jobs, Phase, State};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

const SOURCE: u128 = 100;
/// This engine, and another one.
const ENGINE: u128 = 200;
const OTHER: u128 = 201;
const LINK: u128 = 300;
/// Last mark of both sides. All the jobs have ended up to `FINISHED`.
const MARKS: u64 = 20;
const FINISHED: u64 = 10;
/// Date of the command.
const DATE: u64 = 1_000;

fn file(phase: Phase) -> State {
    State {
        source: SOURCE,
        engine: ENGINE,
        phase,
        required: false,
        link: LINK,
        marks: MARKS,
        next_mark: 0,
        next_opening: 0,
        command: 0,
        doubtful: (0, 0),
        synced: vec![0],
        channels: vec![ChannelRef::legacy(7)],
    }
}

fn control(engine: u128) -> Control {
    let state = match engine {
        0 => SourceState::Released,
        _ => SourceState::Attached,
    };
    Control {
        source: SOURCE,
        state,
        engine,
        link: LINK,
        marks: MARKS,
        last_mark: 0,
        last_count: 0,
        finished: FINISHED,
    }
}

fn sides(owner: u128, phase: Option<Phase>) -> Sides {
    let tables = Tables {
        date: 0,
        control: control(owner),
        lines: BTreeMap::new(),
    };
    Sides {
        found: tables.look(&[]),
        new: State {
            phase: Phase::Attaching,
            link: 0,
            marks: 0,
            ..file(Phase::Attaching)
        },
        file: phase.map(file),
        older: None,
        is_copy: false,
        jobs: Jobs::default(),
        date: DATE,
        declaration: "",
    }
}

// --------------------------------------------------------------------------------------------------------------- the jobs and the rows

/// A row in each state, as the columns of the table below: none, 0 pending, 5 again, 2 blocked, 3 uncertain, 4 skipped, 6 dead, 1 delivered with a
/// job that has ended, 1 delivered with a job that may have to run.
const ROWS: [Option<(RowState, u64)>; 9] = [
    None,
    Some((RowState::Pending, 0)),
    Some((RowState::Again, 0)),
    Some((RowState::Blocked, 0)),
    Some((RowState::Uncertain, FINISHED + 1)),
    Some((RowState::Skipped, FINISHED + 1)),
    Some((RowState::Dead, FINISHED + 1)),
    Some((RowState::Delivered, FINISHED)),
    Some((RowState::Delivered, FINISHED + 1)),
];

/// What becomes of a job: `H` held in doubt, `D` dropped, `O` an operator decides. Then of its row: `u` uncertain, `m` delivered by the new mark.
/// `.`: it stays what it is.
const FATES: &str = "
  Source live   O. .m .m .m .m .m .m .m .m
  Source held   O. .. .. .. H. D. D. D. .m
  Source doubt  O. Hu Hu Hu H. D. D. D. Hu
  Source dead   .. .m .m .m .m .m .. .m .m
  Source none   .. .u .u .u .. .. .. .. .u
  Engine live   D. H. H. H. H. D. D. D. Hu
  Engine held   D. H. H. H. H. D. D. D. Hu
  Engine doubt  D. H. H. H. H. D. D. D. Hu
  Engine dead   .. .u .. .. .. .. .. .. .u
  Engine none   .. .. .. .. .. .. .. .. ..
  Both   live   O. Hu Hu Hu H. D. D. D. Hu
  Both   held   O. Hu Hu Hu H. D. D. D. Hu
  Both   doubt  O. Hu Hu Hu H. D. D. D. Hu
  Both   dead   .. .u .u .u .. .. .. .. .u
  Both   none   .. .u .u .u .. .. .. .. .u";

fn line(id: u128, state: RowState, mark: u64) -> Line {
    let row = Row {
        id,
        channel: "mails".into(),
        key: vec![],
        payload: Some(vec![]),
        priority: 0,
        max_attempts: 0,
        run_at: 0,
        again: false,
    };
    Line {
        row,
        state,
        mark,
        delivered: 0,
        refusal: None,
        locked: false,
        kept: false,
    }
}

fn plan(work: Result<Work, String>) -> Plan {
    match work {
        Ok(Work::Plan(plan)) => *plan,
        other => panic!("{other:?}"),
    }
}

#[test]
fn each_job_and_each_row_has_one_fate() {
    for text in FATES.trim().lines() {
        let words: Vec<&str> = text.split_whitespace().collect();
        let restored = match words[0] {
            "Source" => Restored::Source,
            "Engine" => Restored::Engine,
            _ => Restored::Both,
        };
        for (row, expected) in ROWS.into_iter().zip(&words[2..]) {
            let id = 1;
            let mut tables = Tables {
                date: 0,
                control: control(ENGINE),
                lines: BTreeMap::new(),
            };
            if let Some((state, mark)) = row {
                tables.lines.insert(id, line(id, state, mark));
            }
            let mut sides = sides(ENGINE, Some(Phase::Attached));
            sides.file.as_mut().unwrap().required = true;
            match words[1] {
                "live" => sides.jobs.released.push((3, id)),
                "held" => sides.jobs.held.push((3, id, false)),
                "doubt" => sides.jobs.held.push((3, id, true)),
                "dead" => sides.jobs.dead.push(id),
                _ => {}
            }
            sides.found = tables.look(&[id]);
            if words[1] == "none" {
                sides.found.known.clear();
            }
            let plan = plan(sides.reconcile(restored));
            let job = match (&plan.edits[..], &plan.orphans[..]) {
                ([], []) => '.',
                ([], [(3, 1)]) => 'O',
                ([(3, 1, Edit::Hold)], []) => 'H',
                ([(3, 1, Edit::Drop)], []) => 'D',
                other => panic!("{other:?}"),
            };
            // The operator reads their number before the confirmation: a row whose job is known is not one of them.
            let lost = tables.lost(&plan.change);
            assert!(lost.is_empty() || words[1] == "none", "{row:?}: {lost:?}");
            tables.change(LINK, &plan.change).unwrap();
            let now = tables.lines.get(&id).map(|l| (l.state, l.mark));
            let row_is = match now {
                _ if now == row => '.',
                Some((RowState::Uncertain, _)) => 'u',
                Some((RowState::Delivered, mark)) if mark == plan.change.marks => 'm',
                other => panic!("{other:?}"),
            };
            let found: String = [job, row_is].into_iter().collect();
            assert_eq!(found, *expected, "{} {} {row:?}", words[0], words[1]);
        }
    }
}

/// An engine that comes back alone has every job that it has ever delivered, up to its last mark, unless the job has ended. Beyond, and where a
/// former restore has left a doubt, nobody knows.
#[test]
fn the_marks_of_an_engine_say_which_rows_are_lost() {
    let lost = |doubtful, phase| {
        let mut tables = Tables {
            date: 0,
            control: Control {
                marks: MARKS + 5,
                ..control(ENGINE)
            },
            lines: BTreeMap::new(),
        };
        for mark in 1..=MARKS + 5 {
            let id = mark as u128;
            tables.lines.insert(id, line(id, RowState::Delivered, mark));
        }
        let mut sides = sides(ENGINE, Some(phase));
        let file = sides.file.as_mut().unwrap();
        (file.required, file.doubtful) = (true, doubtful);
        sides.found = tables.look(&[]);
        let change = plan(sides.reconcile(Restored::Engine)).change;
        tables.lost(&change)
    };
    let all = |first: u128, last: u128| (first..=last).collect::<Vec<_>>();
    assert_eq!(lost((0, 0), Phase::Attached), all(21, 25));
    // Every job has ended up to 10, doubt or not.
    let doubtful = [all(11, 13), all(21, 25)].concat();
    assert_eq!(lost((5, 13), Phase::Attached), doubtful);
    // This file does not have the source any more: it says nothing of the jobs that came later.
    assert_eq!(lost((0, 0), Phase::Released), all(11, 25));
}

#[test]
fn an_operator_decides_for_the_jobs_without_a_row() {
    let mut restored = sides(ENGINE, Some(Phase::Attached));
    restored.file.as_mut().unwrap().required = true;
    // `outbox/` alone was restored: its file says that this engine has no job of the source.
    let mut older = sides(0, Some(Phase::Released));
    for (keep, edit, said) in [(true, Edit::Release, "keep"), (false, Edit::Drop, "drop")] {
        let decision = format!("jobs without a row: {said}");
        // A former attempt may have already done it. The source has the decision all the same.
        for orphans in [vec![(0, 1), (1, 2)], vec![]] {
            restored.jobs.released.clone_from(&orphans);
            older.jobs.held = orphans.iter().map(|(s, id)| (*s, *id, false)).collect();
            for (work, before) in [
                (restored.reconcile(Restored::Both), "restored: both, "),
                (older.attach(), ""),
            ] {
                let mut plan = plan(work);
                plan.decide(keep);
                let edits: Vec<_> = orphans.iter().map(|(s, id)| (*s, *id, edit)).collect();
                assert_eq!(plan.edits, edits);
                assert!(plan.orphans.is_empty());
                assert_eq!(plan.change.statement, Some(format!("{before}{decision}")));
            }
        }
    }
}

/// Two histories that a restore has separated never have the same numbers, even if the clock of the machine has gone back.
#[test]
fn the_number_of_a_command_was_never_used() {
    for (source, file, expected) in [
        (20, 20, DATE + 1),
        (DATE + 7, 20, DATE + 8),
        (DATE + 6, DATE + 9, DATE + 10),
    ] {
        let mut sides = sides(ENGINE, Some(Phase::Attached));
        sides.found.control.marks = source;
        let own = sides.file.as_mut().unwrap();
        (own.required, own.marks) = (true, file);
        let plan = plan(sides.reconcile(Restored::Both));
        assert_eq!(plan.change.marks, expected);
    }
}

// ------------------------------------------------------------------------------------------------------------------------ the commands

/// `Ok(true)`: the source may come from a copy too, so its pending rows are in doubt.
type Answer = Result<bool, &'static str>;

fn judge(what: &str, work: Result<Work, String>, expected: Answer) {
    let answer = match work {
        Ok(Work::Plan(plan)) => Ok(plan.change.lost.waiting),
        Ok(Work::LastStep) => Err("last step".into()),
        Err(why) => Err(why),
    };
    match (&answer, expected) {
        (Ok(found), Ok(expected)) if *found == expected => {}
        (Err(found), Err(expected)) if found.contains(expected) => {}
        _ => panic!("{what}: {answer:?}, and not {expected:?}"),
    }
}

/// Changes of `Sides`, by their names.
fn change(sides: &mut Sides, names: &str) {
    for name in names.split_whitespace() {
        let own = sides.file.as_mut();
        match name {
            "copy" => sides.is_copy = true,
            "required" => own.unwrap().required = true,
            "declared" => sides.found.control.state = SourceState::Restored,
            // The transaction of a command that was interrupted before its last step.
            "announced" => own.unwrap().command = LINK,
            "unknown-link" => own.unwrap().link = LINK + 1,
            "next-mark" => {
                let own = own.unwrap();
                (own.link, own.next_mark) = (LINK + 1, LINK);
                sides.found.control.marks += 1;
            }
            "source-behind" => sides.found.control.marks -= 1,
            "source-ahead" => sides.found.control.marks += 1,
            "source-far-ahead" => sides.found.control.marks += 2,
            "older" => sides.older = Some("an older journal".into()),
            "held" => sides.jobs.held.push((0, 1, false)),
            "live" => sides.jobs.released.push((0, 2)),
            "dead" => sides.jobs.dead.push(3),
            other => panic!("{other}"),
        }
    }
}

#[test]
fn an_attachment_takes_what_belongs_to_nobody() {
    use Phase::*;
    let (here, there) = (ENGINE, OTHER);
    let elsewhere = "it belongs to the engine 00000000-0000-0000-0000-0000000000c9";
    let unwritten = "its file does not say so";
    let jobs = "held: 0, not ended: 1. Start the server, and wait for their end";
    for (owner, phase, names, expected) in [
        (0, None, "", Ok(false)),
        (0, None, "declared", Ok(true)),
        (0, None, "live", Err(jobs)),
        (0, None, "dead", Ok(false)),
        // Only a source that this engine has had can have held jobs: its file has disappeared.
        (0, None, "held", Ok(true)),
        (0, Some(Released), "", Ok(false)),
        (0, Some(Released), "live", Err(jobs)),
        (0, Some(Released), "held", Ok(true)),
        (0, Some(Released), "declared", Ok(true)),
        (0, Some(Released), "source-behind", Ok(true)),
        (0, Some(Released), "source-ahead", Ok(false)),
        (0, Some(Released), "copy", Err(COPY)),
        (0, Some(Released), "required", Err(REQUIRED)),
        // An attachment that was never committed. Its channels had no job.
        (0, Some(Attaching), "", Ok(false)),
        (0, Some(Attaching), "live", Ok(true)),
        (0, Some(Attaching), "required", Err(REQUIRED)),
        (here, Some(Attaching), "announced", Err("last step")),
        (here, Some(Attached), "announced", Err("last step")),
        (here, Some(Attached), "announced copy", Err(COPY)),
        (0, Some(Attached), "", Err("the source was restored")),
        (0, Some(Releasing), "", Err("--release goes on")),
        (here, Some(Releasing), "", Err("--release goes on")),
        (here, Some(Attached), "", Err("already attached")),
        (
            here,
            Some(Attached),
            "declared",
            Err("a restore was declared in the source"),
        ),
        (here, Some(Attached), "required", Err(REQUIRED)),
        (here, Some(Released), "", Err(unwritten)),
        (here, Some(Attaching), "", Err(unwritten)),
        (here, None, "", Err(unwritten)),
        (there, None, "", Err(elsewhere)),
        (there, None, "declared", Err(elsewhere)),
        (there, Some(Attached), "", Err(elsewhere)),
        (there, Some(Released), "", Err(elsewhere)),
        (0, Some(GivenUp), "", Err(GIVEN_UP)),
        (here, Some(GivenUp), "", Err(GIVEN_UP)),
        (there, Some(GivenUp), "copy", Err(GIVEN_UP)),
    ] {
        let mut sides = sides(owner, phase);
        change(&mut sides, names);
        judge(
            &format!("{owner} {phase:?} {names}"),
            sides.attach(),
            expected,
        );
    }
}

#[test]
fn a_replacement_only_trusts_what_the_former_engine_knows() {
    use Phase::*;
    let engine = name(OTHER);
    // The former directory is not there.
    for (owner, phase, names, expected) in [
        (OTHER, None, "", Ok(false)),
        (OTHER, None, "declared", Ok(true)),
        (OTHER, None, "live", Err("wait for their end")),
        (OTHER, None, "held", Ok(true)),
        // This engine comes back: the former one had taken its place.
        (OTHER, Some(Attached), "", Ok(true)),
        (OTHER, Some(Released), "", Ok(false)),
        (OTHER, Some(Released), "source-behind", Ok(true)),
        (OTHER, Some(Released), "required", Ok(true)),
        (OTHER, Some(Released), "copy", Ok(true)),
        (OTHER, Some(Attaching), "live", Ok(true)),
        (OTHER, Some(GivenUp), "", Err(GIVEN_UP)),
        (
            OTHER + 1,
            None,
            "",
            Err("it belongs to the engine 00000000-0000-0000-0000-0000000000ca"),
        ),
        (
            ENGINE,
            Some(Attached),
            "",
            Err("it already belongs to this engine"),
        ),
        (ENGINE, Some(Attached), "announced", Err("last step")),
        (0, None, "", Err("--attach is enough")),
    ] {
        let mut sides = sides(owner, phase);
        change(&mut sides, names);
        let what = format!("isolated: {owner} {phase:?} {names}");
        judge(&what, sides.replace(&engine, None, String::new()), expected);
    }
    // It is there. A mark or a link that it does not know comes from another history.
    for (phase, names, expected) in [
        (Attached, "", Ok(false)),
        (Attached, "next-mark", Ok(false)),
        (Attached, "announced unknown-link", Ok(false)),
        (Attaching, "announced unknown-link", Ok(false)),
        (Attached, "unknown-link", Ok(true)),
        (Attached, "source-ahead", Ok(true)),
        (Attached, "source-behind", Ok(true)),
        (Attached, "required", Ok(true)),
        (Attached, "declared", Ok(true)),
        (GivenUp, "", Ok(false)),
    ] {
        let mut former = sides(OTHER, Some(phase));
        former.file.as_mut().unwrap().engine = OTHER;
        change(&mut former, names);
        let mut new = sides(OTHER, None);
        new.found = former.found;
        let work = new.replace(&engine, former.file.as_ref(), String::new());
        judge(&format!("directory: {phase:?} {names}"), work, expected);
    }
}

#[test]
fn a_reconciliation_refuses_what_the_other_side_disproves() {
    use Phase::*;
    use Restored::*;
    let equal = "both sides have the same history";
    let engine = "the engine comes from a copy";
    let source = "the source comes from a copy";
    for (owner, phase, names, expected) in [
        // Source, then engine, then both.
        (ENGINE, Some(Attached), "", [Err(equal); 3]),
        (ENGINE, Some(Attached), "next-mark", [Err(equal); 3]),
        // Both sides can come from copies of the same moment, before the last step of a former command.
        (
            ENGINE,
            Some(Attached),
            "required announced",
            [Err("last step"), Err("last step"), Ok(true)],
        ),
        (
            ENGINE,
            Some(Attached),
            "announced",
            [Err("last step"), Err("last step"), Err(equal)],
        ),
        (
            ENGINE,
            Some(Attached),
            "required",
            [Ok(true), Ok(false), Ok(true)],
        ),
        (
            ENGINE,
            Some(Attached),
            "declared",
            [Ok(true), Ok(false), Ok(true)],
        ),
        (
            ENGINE,
            Some(Attached),
            "unknown-link",
            [Ok(true), Ok(false), Ok(true)],
        ),
        (
            ENGINE,
            Some(Attached),
            "copy",
            [Err(COPY), Ok(false), Ok(true)],
        ),
        // The link of a command in progress proves nothing in a copy.
        (
            ENGINE,
            Some(Attached),
            "copy announced",
            [Err(COPY), Ok(false), Ok(true)],
        ),
        (
            ENGINE,
            Some(Attached),
            "required older",
            [Err("an older journal"), Ok(false), Ok(true)],
        ),
        (
            ENGINE,
            Some(Attached),
            "source-behind",
            [Ok(true), Err(source), Ok(true)],
        ),
        // The file may not know the last mark yet.
        (
            ENGINE,
            Some(Attached),
            "source-ahead",
            [Ok(true), Ok(false), Ok(true)],
        ),
        (
            ENGINE,
            Some(Attached),
            "source-far-ahead",
            [Err(engine), Ok(false), Ok(true)],
        ),
        (ENGINE, Some(Released), "", [Ok(true), Ok(false), Ok(true)]),
        (ENGINE, Some(Attaching), "", [Ok(true), Ok(false), Ok(true)]),
        (0, Some(Attached), "", [Ok(true), Ok(false), Ok(true)]),
        (0, Some(Released), "", [Err("--attach"); 3]),
        (
            0,
            Some(Released),
            "required",
            [Ok(true), Ok(false), Ok(true)],
        ),
        (0, None, "", [Err("--attach"); 3]),
        (
            OTHER,
            Some(Attached),
            "required",
            [Err("--attach --replace 00000000-0000-0000-0000-0000000000c9 takes it"); 3],
        ),
        (ENGINE, Some(GivenUp), "required", [Err(GIVEN_UP); 3]),
    ] {
        for (restored, expected) in [Source, Engine, Both].into_iter().zip(expected) {
            let mut sides = sides(owner, phase);
            change(&mut sides, names);
            let what = format!("{restored:?}: {owner} {phase:?} {names}");
            judge(&what, sides.reconcile(restored), expected);
        }
    }
}

// --------------------------------------------------------------------------------------------------------------------------- the steps

/// A command ends with a mark of its own. This engine does not know those before it, and says so as long as it has the source.
#[test]
fn the_marks_that_an_engine_does_not_know_stay_in_doubt() {
    let nothing = (0, 0);
    for (doubtful, marks, expected) in [
        (nothing, MARKS + 1, nothing),
        (nothing, MARKS + 2, (MARKS + 1, MARKS + 1)),
        (nothing, 1001, (MARKS + 1, 1000)),
        ((5, 13), MARKS + 1, (5, 13)),
        ((5, 13), 1001, (5, 1000)),
    ] {
        let mut disks = Disks {
            file: Some(State {
                required: true,
                command: LINK + 1,
                next_mark: LINK + 2,
                next_opening: LINK + 3,
                doubtful,
                ..file(Phase::Attached)
            }),
            jobs: BTreeMap::new(),
            dead: vec![],
            tables: Tables {
                date: 0,
                control: Control {
                    link: LINK + 1,
                    marks,
                    ..control(ENGINE)
                },
                lines: BTreeMap::new(),
            },
            writes: 0,
        };
        let order = |s: &Sides| s.reconcile(Restored::Source);
        disks.give(&order, LINK + 4, 1).unwrap();
        let ready = State {
            link: LINK + 1,
            marks,
            doubtful: expected,
            ..file(Phase::Attached)
        };
        assert_eq!(disks.file, Some(ready));
    }
}

/// Both sides, as their disks have them. A command stops after some writes.
#[derive(Clone)]
struct Disks {
    file: Option<State>,
    /// Jobs of the journals: held, in doubt or not, or ready to run.
    jobs: BTreeMap<u128, Option<bool>>,
    dead: Vec<u128>,
    tables: Tables,
    writes: usize,
}

struct Side(Rc<RefCell<Disks>>);

impl Side {
    fn on_disk<T>(&self, write: impl FnOnce(&mut Disks) -> T) -> Result<T, String> {
        let disks = &mut *self.0.borrow_mut();
        disks.writes = disks.writes.checked_sub(1).ok_or("stopped")?;
        Ok(write(disks))
    }
}

impl Engine for Side {
    async fn begin(&mut self, state: State) -> Result<(), String> {
        self.on_disk(|d| d.file = Some(state))
    }

    async fn edit(&mut self, edits: &[(usize, u128, Edit)]) -> Result<(), String> {
        for (_, id, edit) in edits {
            self.on_disk(|d| match edit {
                Edit::Hold => drop(d.jobs.insert(*id, Some(true))),
                Edit::Release => drop(d.jobs.insert(*id, None)),
                Edit::Drop => drop(d.jobs.remove(id)),
            })?;
        }
        Ok(())
    }

    async fn write(&mut self, change: impl FnOnce(&mut State)) -> Result<(), String> {
        self.on_disk(|d| change(d.file.as_mut().unwrap()))
    }
}

impl Database for Side {
    async fn look(&mut self, _: &[u128]) -> Result<Found, String> {
        unreachable!()
    }

    async fn take(&mut self, _: u128) -> Result<(), String> {
        unreachable!()
    }

    async fn read(&mut self, _: &Next) -> Result<Batch, String> {
        unreachable!()
    }

    async fn mark(&mut self, _: &Mark<'_>, _: &Next) -> Result<Option<(Marked, Batch)>, String> {
        unreachable!()
    }

    async fn clean(&mut self, _: &Old) -> Result<(u64, bool), String> {
        unreachable!()
    }

    async fn change(&mut self, change: &Change) -> Result<(), String> {
        self.on_disk(|d| d.tables.change(d.tables.control.link, change))?
    }
}

/// Nothing waits here.
fn now<T>(work: impl Future<Output = T>) -> T {
    match pin!(work).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(done) => done,
        Poll::Pending => unreachable!(),
    }
}

impl Disks {
    fn sides(&self) -> Sides {
        let held = |(id, held): (&u128, &Option<bool>)| Some((0, *id, (*held)?));
        let ids = self.jobs.keys().chain(&self.dead).copied();
        Sides {
            found: self.tables.look(&ids.collect::<Vec<_>>()),
            file: self.file.clone(),
            jobs: Jobs {
                held: self.jobs.iter().filter_map(held).collect(),
                released: (self.jobs.iter())
                    .filter(|(_, held)| held.is_none())
                    .map(|(id, _)| (0, *id))
                    .collect(),
                dead: self.dead.clone(),
            },
            ..sides(0, None)
        }
    }

    /// Gives this command, which can write so many times.
    fn give(
        &mut self,
        order: &dyn Fn(&Sides) -> Result<Work, String>,
        link: u128,
        writes: usize,
    ) -> Result<(), String> {
        let work = order(&self.sides())?;
        let disks = Rc::new(RefCell::new(Self {
            writes,
            ..self.clone()
        }));
        let (mut engine, mut source) = (Side(disks.clone()), Side(disks.clone()));
        let done = match work {
            Work::LastStep => now(last_step(&mut engine, self.tables.control.marks)),
            Work::Plan(mut plan) => {
                plan.decide(false);
                now(plan.run(link, &mut engine, &mut source))
            }
        };
        self.clone_from(&disks.borrow());
        done
    }

    /// Everything that a command decides. The links are only different.
    fn result(&self) -> String {
        let rows = self.tables.lines.iter();
        let rows: Vec<_> = rows.map(|(id, l)| (*id, l.state, l.mark)).collect();
        let (mut file, mut control) = (self.file.clone().unwrap(), self.tables.control.clone());
        assert_eq!(file.link, control.link);
        (file.link, control.link) = (0, 0);
        format!("{file:?} {control:?} {:?} {rows:?}", self.jobs)
    }
}

/// A command that stops after any of its writes, then is given again, does what it would have done at once. Until its end no relay can open the
/// source, and a copy of the directory taken at any moment never knows the link of the source without the jobs that go with it.
#[test]
fn an_interrupted_command_does_the_same_thing_in_the_end() {
    /// Every job of `FATES` with every row.
    fn everything(owner: u128, file: Option<State>, has_jobs: bool) -> Disks {
        let mut disks = Disks {
            file,
            jobs: BTreeMap::new(),
            dead: vec![],
            tables: Tables {
                date: 0,
                control: control(owner),
                lines: BTreeMap::new(),
            },
            writes: 0,
        };
        for id in 1..=45 {
            if let Some((state, mark)) = ROWS[id as usize % 9] {
                disks.tables.lines.insert(id, line(id, state, mark));
            }
            match id % 5 {
                _ if !has_jobs => {}
                0 => {}
                1 => disks.dead.push(id),
                2 => drop(disks.jobs.insert(id, None)),
                n => drop(disks.jobs.insert(id, Some(n == 3))),
            }
        }
        disks
    }
    type Order = Box<dyn Fn(&Sides) -> Result<Work, String>>;
    let required = State {
        required: true,
        ..file(Phase::Attached)
    };
    let replace: fn(&Sides) -> _ = |s| s.replace(&name(OTHER), None, "isolated".into());
    let of_restored = |restored| Box::new(move |s: &Sides| s.reconcile(restored)) as Order;
    let mine = || everything(ENGINE, Some(required.clone()), true);
    let commands: [(&str, Disks, Order); 7] = [
        ("source", mine(), of_restored(Restored::Source)),
        ("engine", mine(), of_restored(Restored::Engine)),
        ("both", mine(), of_restored(Restored::Both)),
        (
            "attach",
            everything(0, None, false),
            Box::new(Sides::attach),
        ),
        (
            "attach again",
            everything(0, Some(file(Phase::Released)), false),
            Box::new(Sides::attach),
        ),
        ("replace", everything(OTHER, None, false), Box::new(replace)),
        (
            "come back",
            everything(OTHER, Some(file(Phase::Attached)), true),
            Box::new(replace),
        ),
    ];
    for (what, first, order) in commands {
        let mut whole = first.clone();
        whole.give(&order, LINK + 1, 1000).unwrap();
        let writes = 1000 - whole.writes;
        println!("{what}: {writes} writes");
        assert!(writes > 3);
        for stop in 0..writes {
            let mut disks = first.clone();
            let why = disks.give(&order, LINK + 1, stop).unwrap_err();
            assert_eq!(why, "stopped");
            let is_closed = |f: &State| f.required || f.phase != Phase::Attached;
            let closed = disks.file.as_ref().is_none_or(is_closed);
            assert!(closed || stop == 0, "{what}, {stop}: {:?}", disks.file);

            let mut copy = disks.clone();
            let is_done = disks.tables.control.link != first.tables.control.link;
            disks.give(&order, LINK + 2, 1000).unwrap();
            let mut expected = whole.clone();
            if what == "both" && is_done {
                // Everything is done again, with the next mark: the engine does not know the first one.
                let file = expected.file.as_mut().unwrap();
                (file.marks, file.doubtful.1) = (file.marks + 1, file.marks);
                let control = &mut expected.tables.control;
                (control.marks, control.last_mark) = (file.marks, file.marks);
            }
            assert_eq!(disks.result(), expected.result(), "{what}, {stop}");

            copy.tables = whole.tables.clone();
            let reconcile = |s: &Sides| s.reconcile(Restored::Engine);
            copy.give(&reconcile, LINK + 3, 1000).unwrap();
            for (id, held) in &copy.jobs {
                let same = held.is_some() || whole.jobs.get(id) == Some(&None);
                assert!(same, "{what}, {stop}: the job {id} is ready to run");
            }
        }
    }
}
