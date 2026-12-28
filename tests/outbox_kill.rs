//! Engine that serves a source, killed (`SIGKILL`) at each step of its relay. The source, its rows and the account of the executions are in this
//! process, which survives: a transaction is whole and durable by construction. The engine, a relay, workers and a client are in another one: this
//! program, started again.
//!
//! `OUTBOX_LIVES=<number>` and `OUTBOX_SEED=<number>` ask for a longer campaign.

#[path = "../crates/solid-engine-server/tests/outbox_common/mod.rs"]
mod outbox_common;

use outbox_common::{ask, Site, ORDERS, SHARDS};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::Config;
use solid_engine_core::outbox::{Admission, Intent, Refusal, Source};
use solid_engine_core::record::Record;
use solid_engine_core::*;
use solid_engine_server::Engine;
use solid_engine_storage::outbox::{self, Attached, State as FileState};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::mem::ManuallyDrop;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

const DIRECTORY: &str = "OUTBOX_KILL_DIRECTORY";
const SNAPSHOTS: &str = "OUTBOX_KILL_SNAPSHOTS";
const DIRECT: ChannelRef = ChannelRef::legacy(1);
/// Identifiers of the direct jobs, above those of the rows.
const DIRECT_IDS: u128 = 1 << 64;
const MAX_PAYLOAD: usize = 512;
const LEASE: u32 = 300;

/// Steps of an opening, then of a cycle: the last thing that was done when the process dies. The relay announces most of them. A transaction is
/// `received`, then `committed` without any answer yet.
const STEPS: [&str; 13] = [
    "opening",
    "opening-linked",
    "opening-received",
    "opening-committed",
    "opening-confirmed",
    "opening-released",
    "admitted",
    "linked",
    "received",
    "committed",
    "answered",
    "confirmed",
    "released",
];

/// First step of a cycle.
const CYCLE: usize = 6;

struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn moment(&mut self, max_us: usize) -> Duration {
        Duration::from_micros(self.below(max_us) as u64)
    }
}

// ----------------------------------------------------------------------------------------------------- the source and the account

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Pending,
    Delivered,
    Blocked,
    Skipped,
    Dead,
}

/// What the workers and the client did with a job.
#[derive(Debug, Default)]
struct Job {
    payload: Vec<u8>,
    runs: u32,
    /// The order to end it was given: by a worker, with a success or a permanent failure, or by a client.
    acked: bool,
    failed: bool,
    cancelled: bool,
    /// The engine has confirmed that it is over.
    over: bool,
}

#[derive(Debug)]
struct Row {
    state: State,
    mark: u64,
    run_at: u64,
    job: Job,
}

/// How a life ends, at a step.
#[derive(Clone, Copy, Debug)]
enum End {
    Kill,
    /// In the middle of what follows.
    KillAfter(Duration),
    /// Only the connection of the relay ends: it opens the source again.
    Cut,
}

struct World {
    random: Random,
    rows: BTreeMap<u128, Row>,
    direct: BTreeMap<u128, Job>,
    /// Direct jobs whose push was confirmed.
    pushed: BTreeSet<u128>,
    link: u128,
    marks: u64,
    finished: u64,
    /// Number of rows to commit.
    target: usize,
    /// The end of the campaign: the client has nothing more to ask, and says so before the engine counts its jobs.
    closing: bool,
    idle: bool,
    left: u64,
    stopping: bool,
    /// Step, number of times that it passes, end.
    plan: VecDeque<(&'static str, usize, End)>,
    ends: BTreeMap<String, usize>,
}

fn number(word: &str) -> u128 {
    word.parse().unwrap()
}

fn join(ids: impl IntoIterator<Item = u128>) -> String {
    let ids: Vec<String> = ids.into_iter().map(|id| id.to_string()).collect();
    format!("[{}]", ids.join(","))
}

fn list(word: &str) -> Vec<u128> {
    let ids = word.trim_matches(['[', ']']).split(',');
    ids.filter(|id| !id.is_empty()).map(number).collect()
}

impl World {
    /// What this step does, if it is in the plan.
    fn reached(&mut self, step: &str) -> Option<End> {
        let (at, passes, end) = self.plan.front_mut()?;
        if *at != step {
            return None;
        }
        if *passes > 0 {
            *passes -= 1;
            return None;
        }
        let end = *end;
        self.plan.pop_front();
        let what = match end {
            End::Kill => "killed at",
            End::KillAfter(_) => "killed after",
            End::Cut => "cut at",
        };
        *self.ends.entry(format!("{what} {step}")).or_default() += 1;
        Some(end)
    }

    fn job(&mut self, id: &str) -> &mut Job {
        let id = number(id);
        match id < DIRECT_IDS {
            true => &mut self.rows.get_mut(&id).unwrap().job,
            false => self.direct.get_mut(&id).unwrap(),
        }
    }

    fn answer(&mut self, request: &[&str]) -> String {
        match *request {
            ["step", _] => "go".into(),
            ["control"] => {
                let last = |r: &&Row| r.mark == self.marks && r.state != State::Pending;
                let last = self.rows.iter().filter(|(_, r)| last(r)).map(|(id, _)| *id);
                let (link, marks, finished) = (self.link, self.marks, self.finished);
                format!("{link} {marks} {finished} {}", join(last))
            }
            ["rows", ids] => {
                let row = |id: u128| {
                    let row = &self.rows[&id];
                    format!("{id}:{:?}:{}:{}", row.state, row.mark, row.run_at)
                };
                let rows: Vec<String> = list(ids).into_iter().map(row).collect();
                rows.join(" ")
            }
            ["open", expected, new] => {
                if number(expected) != self.link {
                    return "moved".into();
                }
                self.link = number(new);
                "done".into()
            }
            ["batch", left] => {
                self.left = if self.idle {
                    number(left) as u64
                } else {
                    u64::MAX
                };
                self.batch()
            }
            ["mark", expected, new, finished, held, refused, dead] => {
                if number(expected) != self.link {
                    return "moved".into();
                }
                self.link = number(new);
                self.mark(number(finished) as u64, held, refused, dead)
            }
            ["given", id, payload, deadline] => {
                // The disk can take longer than the lease to confirm a reservation. The job may be over since, and not by this worker.
                if now_ms() >= deadline.parse().unwrap() {
                    return "leave".into();
                }
                self.given(id, payload)
            }
            ["over", id] => {
                self.job(id).over = true;
                "noted".into()
            }
            ["client"] => self.client(),
            ["pushed", id] => {
                self.pushed.insert(number(id));
                "noted".into()
            }
            _ => panic!("{request:?}"),
        }
    }

    /// The application commits new rows. The relay reads some of those that wait, not always the oldest first.
    fn batch(&mut self) -> String {
        if self.stopping {
            return "stop".into();
        }
        for _ in 0..self.random.below(8) {
            if self.rows.len() < self.target {
                let id = self.rows.len() as u128 + 1;
                let length = match self.random.one_in(40) {
                    true => MAX_PAYLOAD + 1,
                    false => self.random.below(200),
                };
                let later = [0, 0, 0, 0, 200][self.random.below(5)];
                let row = Row {
                    state: State::Pending,
                    mark: 0,
                    run_at: now_ms() + later,
                    job: Job {
                        payload: vec![id as u8; length],
                        ..Job::default()
                    },
                };
                self.rows.insert(id, row);
            }
        }
        let waits = self.rows.iter().filter(|(_, r)| r.state == State::Pending);
        let mut waits: Vec<u128> = waits.map(|(id, _)| *id).collect();
        let mut rows = Vec::new();
        while !waits.is_empty() && rows.len() < 8 {
            let id = waits.swap_remove(self.random.below(waits.len()));
            let row = &self.rows[&id];
            rows.push(format!("{id}:{}:{}", row.run_at, hex(&row.job.payload)));
        }
        // The relay does not always wait for every answer of the shards.
        let patience = match self.random.one_in(2) {
            true => self.random.below(rows.len() + 1),
            false => rows.len(),
        };
        format!("{patience} {}", rows.join(" "))
    }

    fn mark(&mut self, finished: u64, held: &str, refused: &str, dead: &str) -> String {
        // An operator withdraws a row that the relay has just read, maybe.
        if self.random.one_in(3) {
            let waits = self.rows.values_mut();
            let mut waits: Vec<_> = waits.filter(|r| r.state == State::Pending).collect();
            if !waits.is_empty() {
                let row = self.random.below(waits.len());
                waits[row].state = State::Skipped;
            }
        }
        self.marks += 1;
        let mut changed = Vec::new();
        for id in list(held) {
            let row = self.rows.get_mut(&id).unwrap();
            if row.state == State::Pending {
                (row.state, row.mark) = (State::Delivered, self.marks);
                changed.push(id);
            }
        }
        for id in list(refused) {
            let row = self.rows.get_mut(&id).unwrap();
            assert!(row.job.payload.len() > MAX_PAYLOAD, "row {id}");
            if row.state == State::Pending {
                row.state = State::Blocked;
            }
        }
        for id in list(dead) {
            let row = self.rows.get_mut(&id).unwrap();
            assert!(row.job.failed, "row {id}: {row:?}");
            if row.state == State::Delivered {
                row.state = State::Dead;
            }
        }
        self.finished = self.finished.max(finished);
        for (id, row) in &self.rows {
            if row.state == State::Delivered && row.mark <= self.finished {
                let ended = row.job.acked || row.job.cancelled;
                assert!(ended, "{} is finished, row {id}: {row:?}", self.finished);
            }
        }
        format!("{} {}", self.marks, join(changed))
    }

    /// A worker has received a job. The answer is what it does with it.
    fn given(&mut self, id: &str, payload: &str) -> String {
        if let Some(row) = self.rows.get(&number(id)) {
            assert_eq!(row.state, State::Delivered, "row {id}: {row:?}");
            assert!(row.mark > self.finished, "row {id}: {row:?}");
            assert!(row.run_at <= now_ms(), "row {id}: {row:?}");
        }
        let choice = self.random.below(20);
        let job = self.job(id);
        assert!(!job.over, "job {id} runs after its end: {job:?}");
        assert_eq!(hex(&job.payload), payload, "job {id}");
        job.runs += 1;
        let what = match choice {
            0 => "fail",
            1 | 2 => "retry",
            // The worker disappears: the lease will expire.
            3 => "leave",
            _ => "ack",
        };
        job.failed |= what == "fail";
        job.acked |= what == "ack";
        what.into()
    }

    fn client(&mut self) -> String {
        self.idle = self.closing;
        match self.random.below(8) {
            _ if self.closing => {}
            0 => {
                let alive = |r: &&mut Row| r.state == State::Delivered && !r.job.over;
                let rows = self.rows.iter_mut().filter(|(_, r)| alive(r));
                let mut rows: Vec<_> = rows.collect();
                if !rows.is_empty() {
                    let at = self.random.below(rows.len());
                    rows[at].1.job.cancelled = true;
                    return format!("cancel {}", rows[at].0);
                }
            }
            1 if self.direct.len() < self.target / 2 => {
                let id = DIRECT_IDS + self.direct.len() as u128;
                let job = Job {
                    payload: b"direct".into(),
                    ..Job::default()
                };
                self.direct.insert(id, job);
                return format!("push {id}");
            }
            _ => {}
        }
        "wait".into()
    }

    /// Every row is over, for the source and for the engine.
    fn settled(&mut self) -> bool {
        self.closing = true;
        let over = |r: &Row| match r.state {
            State::Pending => false,
            State::Delivered => r.mark <= self.finished,
            _ => true,
        };
        self.left == 0 && self.rows.len() == self.target && self.rows.values().all(over)
    }
}

fn hex(bytes: &[u8]) -> String {
    let digits: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("x{digits}")
}

fn bytes(hex: &str) -> Vec<u8> {
    let digit = |i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap();
    (1..hex.len()).step_by(2).map(digit).collect()
}

/// Serves one connection of the other process.
fn serve(world: &Mutex<World>, killer: &mpsc::Sender<Duration>, stream: UnixStream) {
    let mut lines = BufReader::new(stream);
    let mut line = String::new();
    while lines.read_line(&mut line).is_ok_and(|n| n > 0) {
        let request: Vec<&str> = line.split_whitespace().collect();
        let (before, after) = match *request {
            ["step", step] => (Some(step), None),
            ["open", ..] => (Some("opening-received"), Some("opening-committed")),
            ["mark", ..] => (Some("received"), Some("committed")),
            _ => (None, None),
        };
        // False if this connection never gets its answer.
        let mut passes = |step: Option<&str>| {
            let end = step.and_then(|step| world.lock().unwrap().reached(step));
            match end {
                None => return true,
                Some(End::KillAfter(moment)) => {
                    killer.send(moment).unwrap();
                    return true;
                }
                Some(End::Kill) => {
                    killer.send(Duration::ZERO).unwrap();
                    // The process waits for this answer when it dies.
                    let _ = io::copy(&mut lines, &mut io::sink());
                }
                Some(End::Cut) => {}
            }
            false
        };
        if !passes(before) {
            return;
        }
        let answer = world.lock().unwrap().answer(&request);
        if !passes(after) || writeln!(lines.get_mut(), "{answer}").is_err() {
            return;
        }
        line.clear();
    }
}

fn environment(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

fn socket(site: &Site) -> PathBuf {
    site.0.with_extension("sock")
}

fn settings(snapshots: usize) -> impl FnOnce(&mut Config) {
    move |cfg| {
        cfg.storage.snapshot_every_records = snapshots as u64;
        cfg.limits.max_payload_bytes = MAX_PAYLOAD;
        cfg.jobs.completed_retention_ms = 200;
        cfg.jobs.dead_retention_ms = 200;
    }
}

/// The other process. What it prints is shown if it ends by itself.
fn start(site: &Site, snapshots: usize) -> Child {
    let log = File::options()
        .create(true)
        .append(true)
        .open(site.0.with_extension("log"));
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "engine_to_kill", "--nocapture"])
        .env(DIRECTORY, &site.0)
        .env(SNAPSHOTS, snapshots.to_string())
        .stdout(Stdio::null())
        .stderr(log.unwrap())
        .spawn()
        .unwrap()
}

fn campaign(tag: &str, snapshots: usize) {
    let lives = environment("OUTBOX_LIVES", 3 * STEPS.len());
    let site = Site::attached(tag);
    let world = World {
        random: Random(environment("OUTBOX_SEED", 1) as u64),
        rows: BTreeMap::new(),
        direct: BTreeMap::new(),
        pushed: BTreeSet::new(),
        link: 1,
        marks: 0,
        finished: 0,
        target: 0,
        closing: false,
        idle: false,
        left: u64::MAX,
        stopping: false,
        plan: VecDeque::new(),
        ends: BTreeMap::new(),
    };
    let world = Arc::new(Mutex::new(world));
    let (killer, orders) = mpsc::channel();
    let listener = UnixListener::bind(socket(&site)).unwrap();
    let shared = world.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let (world, killer) = (shared.clone(), killer.clone());
            std::thread::spawn(move || serve(&world, &killer, stream.unwrap()));
        }
    });
    let alive = |child: &mut Child| {
        if let Some(status) = child.try_wait().unwrap() {
            let log = std::fs::read_to_string(site.0.with_extension("log")).unwrap();
            let last: Vec<&str> = log.lines().rev().take(30).collect();
            panic!("{status}: {last:#?}");
        }
    };

    for life in 0..lives {
        let mut at_start = None;
        {
            let mut w = world.lock().unwrap();
            let (step, moment) = (w.random.below(STEPS.len()), w.random.moment(4000));
            w.target += 8;
            w.plan.clear();
            // Each step once, then once with a moment more, then anything.
            match (life / STEPS.len(), life % STEPS.len()) {
                (0, n) => w.plan.push_back((STEPS[n], 0, End::Kill)),
                (1, n) => w.plan.push_back((STEPS[n], 0, End::KillAfter(moment))),
                _ if w.random.one_in(8) => {
                    at_start = Some(w.random.moment(120_000));
                    *w.ends.entry("killed during the start".into()).or_default() += 1;
                }
                _ => {
                    // The steps of an opening come once, unless a cut makes another one.
                    let passes = |step, n| if step < CYCLE { 0 } else { n };
                    if w.random.one_in(2) {
                        let (cut, n) = (w.random.below(STEPS.len()), w.random.below(3));
                        w.plan.push_back((STEPS[cut], passes(cut, n), End::Cut));
                    }
                    let end = [End::Kill, End::KillAfter(moment)][w.random.below(2)];
                    let n = w.random.below(4);
                    w.plan.push_back((STEPS[step], passes(step, n), end));
                }
            }
        }
        while orders.try_recv().is_ok() {}
        let mut child = start(&site, snapshots);
        let moment = match at_start {
            Some(moment) => moment,
            // An opening does not follow its own success, for example.
            None => orders
                .recv_timeout(Duration::from_secs(3))
                .unwrap_or_default(),
        };
        std::thread::sleep(moment);
        alive(&mut child);
        child.kill().unwrap();
        child.wait().unwrap();
    }

    // The last life ends by itself, once every row and every job is over.
    world.lock().unwrap().plan.clear();
    let mut child = start(&site, snapshots);
    let (mut since, mut last) = (Instant::now(), (0, 0, 0));
    while !world.lock().unwrap().settled() {
        alive(&mut child);
        let world = world.lock().unwrap();
        let progress = (world.rows.len(), world.finished, world.left);
        if progress != last {
            (since, last) = (Instant::now(), progress);
        } else if since.elapsed() > Duration::from_secs(120) {
            panic!("{} jobs left: {:?}", world.left, world.rows);
        }
        drop(world);
        std::thread::sleep(Duration::from_millis(5));
    }
    world.lock().unwrap().stopping = true;
    assert!(child.wait().unwrap().success());
    let world = world.lock().unwrap();
    println!("{tag}: {} rows, {} marks", world.rows.len(), world.marks);
    for (end, times) in &world.ends {
        println!("{times:6}  {end}");
    }
    for step in STEPS {
        let killed = world.ends.contains_key(&format!("killed at {step}"));
        assert!(killed, "{step}");
    }
    account(&site, &world, snapshots);
    for file in ["sock", "log"] {
        std::fs::remove_file(site.0.with_extension(file)).unwrap();
    }
}

/// Compares the rows, the executions and the engine, one identifier after the other.
fn account(site: &Site, world: &World, snapshots: usize) {
    let admissions = (snapshots == 0).then(|| admissions(&site.0));
    let mut states = BTreeMap::new();
    for (id, row) in &world.rows {
        let (runs, long) = (row.job.runs, row.job.payload.len() > MAX_PAYLOAD);
        let (right, admitted) = match row.state {
            State::Pending => (false, 0..=0),
            State::Delivered => (runs > 0 || row.job.cancelled, 1..=1),
            State::Dead => (runs > 0 && row.job.failed, 1..=1),
            State::Blocked => (runs == 0 && long, 0..=0),
            State::Skipped => (runs == 0, 0..=1),
        };
        assert!(right, "row {id}: {row:?}");
        if let Some(admissions) = &admissions {
            let admissions = admissions.get(id).copied().unwrap_or(0);
            assert!(admitted.contains(&admissions), "row {id}: {admissions}");
        }
        *states.entry(format!("{:?}", row.state)).or_insert(0) += 1;
    }
    println!("{states:?}, {} direct jobs", world.pushed.len());
    for id in &world.pushed {
        assert!(world.direct[id].runs > 0, "direct job {id}");
    }

    let engine = site.start(settings(snapshots));
    let attached = &engine.sources()[0];
    assert_eq!(attached.obstacle().unwrap(), None);
    let state = attached.file().state().clone();
    assert_eq!((state.link, state.marks), (world.link, world.marks));
    for shard in 0..SHARDS {
        let source = attached.source.clone();
        let left = ask(&engine, shard, move |s, _| {
            let held = s.held_jobs(&source, 0, usize::MAX)?;
            Ok((held, s.reports(&source, usize::MAX)?.unmarked))
        });
        let (held, unmarked) = left.unwrap();
        let ids = held.iter().map(|(id, _)| id).chain(&unmarked);
        let rows: Vec<_> = ids.map(|id| (id, &world.rows[id])).collect();
        assert!(rows.is_empty(), "{held:?} {unmarked:?} {rows:?}");
    }
    let left = engine.stats(None).unwrap();
    assert_eq!((left.ready, left.claimed, left.scheduled), (0, 0, 0));
    engine.shutdown();
}

/// Number of times that the journals create each job. Nothing has compacted them.
fn admissions(data: &Path) -> BTreeMap<u128, usize> {
    let mut found = BTreeMap::new();
    for shard in 0..SHARDS {
        for (_, segment) in solid_wal::segment::list(&data.join(format!("shard-{shard}"))).unwrap()
        {
            let segment = std::fs::read(segment).unwrap();
            for frame in solid_wal::reader::frames(&segment, 1 << 20).unwrap() {
                let frame = frame.unwrap();
                let record = Record::decode(frame.record_type, frame.job_id, frame.payload);
                if let Record::Push { job_id, .. } = record.unwrap() {
                    *found.entry(job_id).or_default() += 1;
                }
            }
        }
    }
    found
}

#[test]
fn an_engine_killed_at_each_step_admits_each_row_once() {
    campaign("kill", 0);
}

/// The held jobs also go through the snapshots, and the journals are compacted.
#[test]
fn an_engine_killed_while_it_compacts_its_journals_loses_nothing() {
    campaign("kill-snapshots", 40);
}

// --------------------------------------------------------------------------------------------------------------- the other process

/// Connection to the source, or to the account. Each request waits for its answer.
struct Link(BufReader<UnixStream>);

impl Link {
    fn new(site: &Site) -> Self {
        // Without the other process, there is nothing to do any more.
        let stream = UnixStream::connect(socket(site));
        Self(BufReader::new(
            stream.unwrap_or_else(|_| std::process::exit(3)),
        ))
    }

    fn ask(&mut self, request: String) -> io::Result<String> {
        self.0.get_mut().write_all((request + "\n").as_bytes())?;
        let mut answer = String::new();
        match self.0.read_line(&mut answer)? {
            0 => Err(io::ErrorKind::UnexpectedEof.into()),
            _ => Ok(answer.trim_end().into()),
        }
    }

    fn step(&mut self, step: &str) -> io::Result<()> {
        self.ask(format!("step {step}")).map(drop)
    }

    /// State, mark and date of these rows.
    fn rows(&mut self, ids: &[u128]) -> io::Result<Vec<(u128, String, u64, u64)>> {
        let rows = self.ask(format!("rows {}", join(ids.iter().copied())))?;
        let row = |row: &str| {
            let row: Vec<&str> = row.split(':').collect();
            let (id, mark, date) = (number(row[0]), number(row[2]), number(row[3]));
            (id, row[1].into(), mark as u64, date as u64)
        };
        Ok(rows.split_whitespace().map(row).collect())
    }
}

struct Relay<'a> {
    engine: &'a Engine,
    attached: &'a Attached,
    source: Arc<Source>,
    link: Link,
    /// Rows whose jobs are held, or may be: their answers were not awaited, or came before the opening.
    kept: BTreeSet<u128>,
    /// Last mark whose jobs are all released.
    last: u64,
    /// The number `finished` that the source has.
    told: u64,
}

impl Relay<'_> {
    fn state(&self) -> FileState {
        self.attached.file().state().clone()
    }

    fn write(&self, change: impl FnOnce(&mut FileState)) {
        let mut file = self.attached.file();
        file.write(self.engine.synced(), change).unwrap();
    }

    fn shard(&self, id: u128) -> usize {
        self.engine.place(ORDERS, b"", id).0
    }

    /// Releases a held job, or drops the one of a row that was withdrawn.
    fn settle(&self, id: u128, release: Option<(u64, u64)>) {
        let done = ask(self.engine, self.shard(id), move |s, now| match release {
            Some((run_at, mark)) => s.release_held(id, run_at, mark, now),
            None => s.drop_held(id, now),
        });
        assert_eq!(done, Ok(true), "job {id}");
    }

    /// Drops the held jobs of the kept rows that an operator withdrew: no mark will ever name them.
    fn forget_withdrawn(&mut self) -> io::Result<()> {
        let kept: Vec<u128> = self.kept.iter().copied().collect();
        for (id, state, ..) in self.link.rows(&kept)? {
            if state != "Pending" {
                assert_eq!(state, "Skipped", "row {id}");
                // There is no job if the end of its batch came first.
                let dropped = ask(self.engine, self.shard(id), move |s, now| {
                    s.drop_held(id, now)
                });
                dropped.unwrap();
                self.kept.remove(&id);
            }
        }
        Ok(())
    }

    /// An opening, then cycles until the end of the connection or of the campaign.
    fn serve(&mut self) -> io::Result<()> {
        self.open()?;
        while self.cycle()? {}
        Ok(())
    }

    fn open(&mut self) -> io::Result<()> {
        self.link.step("opening")?;
        // The link of an opening that did not finish is used again.
        let new = match self.state().next_opening {
            0 => outbox::random()?,
            link => link,
        };
        self.write(|s| s.next_opening = new);
        self.link.step("opening-linked")?;
        let mut held = Vec::new();
        for shard in 0..SHARDS {
            let source = self.source.clone();
            let jobs = ask(self.engine, shard, move |s, _| {
                s.held_jobs(&source, 0, usize::MAX)
            });
            held.extend(jobs.unwrap().into_iter().map(|(id, _)| id));
        }
        let known = self.state();
        let control = self.link.ask("control".into())?;
        let control: Vec<&str> = control.split(' ').collect();
        let (link, marks) = (number(control[0]), number(control[1]) as u64);
        let links = [known.link, known.next_mark, known.next_opening];
        assert!(links.contains(&link), "{link} is unknown: {known:?}");
        match marks.checked_sub(known.marks) {
            Some(0) => {}
            Some(1) => {
                let last = list(control[3]);
                assert!(last.iter().all(|id| held.contains(id)), "{last:?} {held:?}");
            }
            _ => panic!("{marks} marks: {known:?}"),
        }
        if self.link.ask(format!("open {link} {new}"))? == "moved" {
            return Err(io::Error::other("another opening"));
        }
        self.write(|s| {
            (s.link, s.marks) = (new, marks);
            (s.next_mark, s.next_opening) = (0, 0);
        });
        self.link.step("opening-confirmed")?;
        self.kept.clear();
        for (id, state, mark, run_at) in self.link.rows(&held)? {
            match &*state {
                "Pending" => drop(self.kept.insert(id)),
                "Delivered" => self.settle(id, Some((run_at, mark))),
                "Skipped" => self.settle(id, None),
                _ => panic!("{id} is held: {state}"),
            }
        }
        (self.last, self.told) = (marks, number(control[2]) as u64);
        self.engine.open_source(&self.source);
        self.link.step("opening-released")
    }

    /// Jobs whose marks were lost by a restart: the source knows them. Returns the dead jobs.
    fn report(&mut self) -> io::Result<Vec<u128>> {
        let mut dead = Vec::new();
        for shard in 0..SHARDS {
            let source = self.source.clone();
            let reports = ask(self.engine, shard, move |s, _| s.reports(&source, 8)).unwrap();
            dead.extend(reports.dead);
            let rows = self.link.rows(&reports.unmarked)?;
            let marks: Vec<_> = rows
                .into_iter()
                .map(|(id, _, mark, _)| (id, mark))
                .collect();
            let source = self.source.clone();
            let learn = ask(self.engine, shard, move |s, _| {
                s.learn_marks(&source, &marks)
            });
            learn.unwrap();
        }
        Ok(dead)
    }

    /// False at the end of the campaign.
    fn cycle(&mut self) -> io::Result<bool> {
        self.forget_withdrawn()?;
        let jobs = self.engine.stats(None).unwrap();
        let left = jobs.ready + jobs.claimed + jobs.scheduled;
        let answer = self.link.ask(format!("batch {left}"))?;
        if answer == "stop" {
            return Ok(false);
        }
        let mut words = answer.split_whitespace();
        let patience = number(words.next().unwrap());
        let batch = self.source.next_batch();
        let (tx, answers) = mpsc::channel();
        let mut dates = BTreeMap::new();
        for row in words {
            let row: Vec<&str> = row.split(':').collect();
            let id = number(row[0]);
            dates.insert(id, number(row[1]) as u64);
            self.kept.insert(id);
            let (shard, partition) = self.engine.place(ORDERS, b"", id);
            let intent = Intent {
                batch,
                job_id: id,
                channel: ORDERS,
                partition,
                priority: 0,
                max_attempts: 1000,
                payload: bytes(row[2]),
                again: false,
            };
            let tx = tx.clone();
            let work = move |s: &mut shard::Shard, now| s.admit_held(intent, now);
            self.engine.on_shard(shard, work, move |answer| {
                let _ = tx.send((id, answer));
            });
        }
        let (mut held, mut refused) = (Vec::new(), Vec::new());
        for _ in 0..patience {
            match answers.recv().unwrap() {
                (id, Ok(Admission::Held)) => held.push(id),
                (id, Ok(Admission::Refused(Refusal::PayloadTooLarge))) => refused.push(id),
                (id, other) => panic!("row {id}: {other:?}"),
            }
        }
        // The shards refuse what is still on its way.
        self.source.next_batch();
        let dead = self.report()?;
        self.link.step("admitted")?;

        // Before the choice of the link: what happens from now on needs another mark.
        let active = self.source.take_activity();
        let finished = self.source.finished(self.last).unwrap_or(0);
        let nothing = held.is_empty() && refused.is_empty() && dead.is_empty();
        if nothing && !active && finished <= self.told {
            std::thread::sleep(Duration::from_millis(1));
            return Ok(true);
        }
        let link = outbox::random()?;
        self.write(|s| s.next_mark = link);
        self.link.step("linked")?;
        let [held_, refused_, dead_] = [&held, &refused, &dead].map(|ids| join(ids.clone()));
        let expected = self.state().link;
        let mark = format!("mark {expected} {link} {finished} {held_} {refused_} {dead_}");
        let answer = self.link.ask(mark)?;
        let Some((marks, changed)) = answer.split_once(' ') else {
            return Err(io::Error::other("another opening"));
        };
        let (marks, changed) = (number(marks) as u64, list(changed));
        self.link.step("answered")?;
        self.write(|s| (s.link, s.marks, s.next_mark) = (link, marks, 0));
        self.link.step("confirmed")?;
        self.kept.retain(|id| !refused.contains(id));
        for id in held {
            let released = changed.contains(&id).then(|| (dates[&id], marks));
            self.settle(id, released);
            self.kept.remove(&id);
        }
        for id in dead {
            let source = self.source.clone();
            let told = ask(self.engine, self.shard(id), move |s, _| {
                s.told_dead(&source, &[id])
            });
            told.unwrap();
        }
        (self.last, self.told) = (marks, self.told.max(finished));
        self.link.step("released")?;
        Ok(true)
    }
}

/// Runs jobs until the engine stops.
fn work(engine: &Engine, channel: ChannelRef, mut account: Link) {
    while let Ok(job) = engine.claim(channel.legacy_id().unwrap(), LEASE, 100) {
        let Some(job) = job else { continue };
        let reservation = Reservation {
            job_id: job.job_id,
            reservation_id: job.reservation_id,
            fencing_token: job.fencing_token,
        };
        let payload = hex(&job.payload);
        let given = format!("given {} {payload} {}", job.job_id, job.lease_deadline);
        let end = match &*account.ask(given).unwrap() {
            "ack" => engine.ack(reservation),
            "fail" => engine.nack(reservation, NackKind::Fail),
            "retry" => {
                let retry = NackKind::Retry { delay_ms: Some(5) };
                let _ = engine.nack(reservation, retry);
                continue;
            }
            _ => continue,
        };
        // Otherwise the lease has expired, or the engine stops.
        if end.is_ok() {
            account.ask(format!("over {}", job.job_id)).unwrap();
        }
    }
}

/// Pushes direct jobs and cancels jobs of the source.
fn client(engine: &Engine, mut account: Link) {
    loop {
        let order = account.ask("client".into()).unwrap();
        let Some((what, id)) = order.split_once(' ') else {
            std::thread::sleep(Duration::from_millis(2));
            continue;
        };
        if what == "cancel" {
            if engine.cancel(number(id)).is_ok() {
                account.ask(format!("over {id}")).unwrap();
            }
            continue;
        }
        let request = PushRequest {
            job_id: number(id),
            channel_id: DIRECT.legacy_id().unwrap(),
            priority: 0,
            max_attempts: 1000,
            delay_ms: 0,
            partition_key: vec![],
            payload: b"direct".into(),
        };
        if engine.push(request).is_ok() {
            account.ask(format!("pushed {id}")).unwrap();
        }
    }
}

/// The process that dies. Without its environment, this test does nothing.
#[test]
fn engine_to_kill() {
    let Some(dir) = std::env::var_os(DIRECTORY) else {
        return;
    };
    // A failure ends the whole process, whatever its thread: the other one sees it.
    let print = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |failure| {
        print(failure);
        std::process::exit(101);
    }));
    let site = Arc::new(ManuallyDrop::new(Site(dir.into())));
    let engine = site.start(settings(environment(SNAPSHOTS, 0)));
    let attached = engine.sources()[0].clone();
    let obstacle = attached.obstacle().unwrap();
    assert_eq!(obstacle, None, "an interruption is not a restore");
    for channel in [ORDERS, ORDERS, DIRECT] {
        let (engine, account) = (engine.clone(), Link::new(&site));
        std::thread::spawn(move || work(&engine, channel, account));
    }
    let (other, account) = (engine.clone(), Link::new(&site));
    std::thread::spawn(move || client(&other, account));
    let mut relay = Relay {
        engine: &engine,
        attached: &attached,
        source: attached.source.clone(),
        link: Link::new(&site),
        kept: BTreeSet::new(),
        last: 0,
        told: 0,
    };
    while relay.serve().is_err() {
        relay.link = Link::new(&site);
    }
    engine.shutdown();
    std::process::exit(0);
}
