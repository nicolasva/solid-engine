//! Jobs of two sources through real shards, with a simulated disk, relays, databases, workers and clients. Everything that can stop does: the
//! engine, a relay alone, a disk. A seed gives the order of the events. After each of them, a reference that only reads the records of the disks
//! verifies the rules of the outbox.
//!
//! `OUTBOX_SEEDS=<first>:<count>` runs other seeds. The tables of a shard have an order of their own at each run: a failure can need several ones.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{BackoffStrategy, Config, Durability};
use solid_engine_core::outbox::{Admission, Intent, News, Reports, Source};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

const SHARDS: usize = 2;
const SOURCES: usize = 2;
const DIRECT: ChannelRef = ChannelRef::legacy(1);
const T0: u64 = 1_700_000_000_000;
const MAX_PAYLOAD: usize = 8;

fn channels(source: usize) -> Vec<ChannelRef> {
    match source {
        0 => vec![ChannelRef::legacy(7), ChannelRef::exact(70_000).unwrap()],
        _ => vec![ChannelRef::legacy(8)],
    }
}

fn shard_of(id: u128) -> usize {
    (id % SHARDS as u128) as usize
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Copy>(&mut self, all: &[T]) -> Option<T> {
        (!all.is_empty()).then(|| all[self.below(all.len())])
    }
}

// ---------------------------------------------------------------------------------------------------------------------------- the database

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Pending,
    Delivered,
    Blocked,
    Skipped,
    Again,
    Dead,
}

#[derive(Clone, Debug)]
struct Row {
    state: State,
    mark: u64,
    channel: ChannelRef,
    payload: Vec<u8>,
    max_attempts: u32,
    run_at: u64,
    /// Number of runs that an operator asked for.
    decisions: usize,
}

#[derive(Default)]
struct Database {
    rows: BTreeMap<u128, Row>,
    marks: u64,
    finished: u64,
}

// ------------------------------------------------------------------------------------------------------------------------------ the relay

/// What a relay waits for. A relay that stops loses all of it.
enum Phase {
    Stopped,
    Listing {
        waiting: BTreeSet<usize>,
        held: Vec<u128>,
    },
    Settling {
        waiting: BTreeSet<u128>,
    },
    Idle,
    Admitting {
        batch: u64,
        waiting: BTreeSet<u128>,
        admitted: Vec<u128>,
        refused: Vec<u128>,
    },
    Releasing {
        mark: u64,
        waiting: BTreeSet<u128>,
    },
    Reporting {
        waiting: BTreeSet<usize>,
        dead: Vec<u128>,
    },
}

struct Relay {
    source: Arc<Source>,
    /// Answers to a former life of the relay are ignored.
    life: u64,
    phase: Phase,
    /// Last mark whose jobs are all released, with those before it.
    last: u64,
    /// The answer of a shard is missing: `last` cannot go further before the next opening.
    behind: bool,
    /// Rows whose jobs are held, or may be: their answers were not awaited, or came before the opening.
    kept: BTreeSet<u128>,
}

/// One request of a relay to a shard, or of a worker or a client.
enum Command {
    Admit(Intent),
    Release {
        id: u128,
        run_at: u64,
        mark: u64,
    },
    Drop(u128),
    /// Like `Drop`, for a job that may not be there.
    Forget(u128),
    List,
    Report,
    Learn(Vec<(u128, u64)>),
    Told(Vec<u128>),
    Claim(ChannelRef),
    End(Reservation, Option<NackKind>),
    Cancel(u128),
    Push(u128),
}

enum Answer {
    Admitted(u64, u128, Result<Admission>),
    Settled(u128, Result<bool>),
    Held(Result<Vec<(u128, bool)>>),
    Reports(Result<Reports>),
    Given(ClaimedJob),
    None,
}

/// Source and life of the relay that waits for an answer; `None` for a worker or a client.
type From = Option<(usize, u64)>;

// ------------------------------------------------------------------------------------------------------------------------------ the shards

/// A job as the records of a journal say it, without any code of the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Held,
    Live,
    Ended,
    Dead,
}

#[derive(Clone, Default)]
struct Reference {
    jobs: HashMap<u128, Fate>,
    pushes: HashMap<u128, usize>,
    /// Jobs of the direct clients, which can ask for any date.
    direct: HashSet<u128>,
}

impl Reference {
    fn apply(&mut self, record: &Record) {
        let id = record.job_id();
        if record.is_push() {
            *self.pushes.entry(id).or_default() += 1;
            self.direct.remove(&id);
        }
        if matches!(record, Record::Push { channel_id: 1, .. }) {
            self.direct.insert(id);
        }
        let fate = match record {
            Record::Push { scheduled_at, .. }
            | Record::PushExact { scheduled_at, .. }
            | Record::Retry { scheduled_at, .. }
                if *scheduled_at >= 1 << 63 && !self.direct.contains(&id) =>
            {
                Fate::Held
            }
            Record::Ack { .. } | Record::Cancel { .. } => Fate::Ended,
            Record::Dead { .. } => Fate::Dead,
            _ => Fate::Live,
        };
        self.jobs.insert(id, fate);
    }
}

struct Turn {
    /// Length of the journal with the records of this turn.
    end: usize,
    news: Option<News>,
    answers: Vec<(From, Answer)>,
}

struct Node {
    shard: Shard,
    queue: VecDeque<(From, Command)>,
    journal: Vec<Record>,
    turns: VecDeque<Turn>,
    /// Records that the disk has confirmed.
    durable: usize,
    disk: Reference,
    memory: Reference,
    failed: bool,
}

struct World {
    random: Random,
    cfg: Arc<Config>,
    now: u64,
    incarnation: u32,
    nodes: Vec<Node>,
    relays: Vec<Relay>,
    databases: Vec<Database>,
    leases: Vec<(usize, ClaimedJob)>,
    /// Identifiers that a direct client has used.
    direct: HashSet<u128>,
    next_id: u128,
    /// Number of the event in progress; the last ones that gave or ended a job of each source, and that started a mark.
    event: u64,
    active_at: [u64; SOURCES],
    linked_at: [u64; SOURCES],
}

fn config(random: &mut Random) -> Arc<Config> {
    let mut c = Config::default();
    c.storage.durability = Durability::Strict;
    c.storage.data_dir = Some("unused".into());
    c.jobs.completed_retention_ms = [0, 200, 5_000][random.below(3)];
    c.jobs.dead_retention_ms = [0, 300, 20_000][random.below(3)];
    c.jobs.default_max_attempts = 3;
    c.jobs.retry.strategy = BackoffStrategy::Fixed;
    c.jobs.retry.base_delay_ms = 50;
    c.limits.max_payload_bytes = MAX_PAYLOAD;
    c.limits.max_jobs_per_shard = [5, 12, 1_000][random.below(3)];
    Arc::new(c)
}

impl World {
    fn new(seed: u64) -> Self {
        let mut random = Random(seed);
        let cfg = config(&mut random);
        let relay = |_| Relay {
            source: Arc::new(Source::new(vec![], 0)),
            life: 0,
            phase: Phase::Stopped,
            last: 0,
            behind: false,
            kept: BTreeSet::new(),
        };
        let node = |id| Node {
            shard: Shard::new(id as u16, cfg.clone()),
            queue: VecDeque::new(),
            journal: vec![],
            turns: VecDeque::new(),
            durable: 0,
            disk: Reference::default(),
            memory: Reference::default(),
            failed: false,
        };
        let mut world = Self {
            nodes: (0..SHARDS).map(node).collect(),
            relays: (0..SOURCES).map(relay).collect(),
            databases: (0..SOURCES).map(|_| Database::default()).collect(),
            random,
            cfg,
            now: T0,
            incarnation: 0,
            leases: vec![],
            direct: HashSet::new(),
            next_id: 1,
            event: 0,
            active_at: [0; SOURCES],
            linked_at: [0; SOURCES],
        };
        world.start();
        world
    }

    fn source_of(&self, id: u128) -> Option<usize> {
        (0..SOURCES).find(|s| self.databases[*s].rows.contains_key(&id))
    }

    // ------------------------------------------------------------------------------------------------------------------ the engine and its disks

    /// Start of the engine from its disks. The records that were not confirmed may be there or not.
    fn start(&mut self) {
        self.incarnation += 1;
        self.leases.clear();
        for (s, relay) in self.relays.iter_mut().enumerate() {
            relay.source = Arc::new(Source::new(channels(s), SHARDS));
            relay.phase = Phase::Stopped;
            relay.life += 1;
        }
        let sources: Vec<_> = self.relays.iter().map(|r| r.source.clone()).collect();
        for (n, node) in self.nodes.iter_mut().enumerate() {
            let kept = node.durable + self.random.below(node.journal.len() - node.durable + 1);
            node.journal.truncate(kept);
            for record in &node.journal[node.durable..] {
                node.disk.apply(record);
            }
            node.durable = kept;
            node.memory = node.disk.clone();
            node.turns.clear();
            node.queue.clear();
            node.failed = false;
            node.shard = Shard::new(n as u16, self.cfg.clone());
            for record in &node.journal {
                node.shard.apply(record).unwrap();
            }
            if self.random.one_in(2) {
                let image = node.shard.encode_snapshot();
                node.shard = Shard::from_snapshot(n as u16, self.cfg.clone(), &image).unwrap();
            }
            node.shard.set_incarnation(self.incarnation);
            node.shard.set_logging(true);
            node.shard.set_sources(&sources);
            node.shard.finish_recovery(self.now);
        }
        for n in 0..SHARDS {
            self.turn(n, 0);
            self.disk(n, usize::MAX);
        }
    }

    /// One turn of a shard: some commands, then their records leave for the disk. Like the engine, a turn that writes nothing and confirms nothing
    /// does not wait for it.
    fn turn(&mut self, n: usize, commands: usize) {
        let before = self.nodes[n].journal.len();
        let mut answers = vec![];
        if !self.nodes[n].failed {
            self.nodes[n].shard.tick(self.now);
            self.write(n);
        }
        for _ in 0..commands {
            let Some((from, command)) = self.nodes[n].queue.pop_front() else {
                break;
            };
            let answer = self.run(n, from, command);
            answers.push((from, answer));
            self.write(n);
        }
        let node = &mut self.nodes[n];
        let news = node.shard.take_news();
        let confirms = node.shard.take_duplicate_answered();
        let end = node.journal.len();
        if !node.failed && (end > before || confirms || news.is_some()) {
            node.turns.push_back(Turn { end, news, answers });
        } else {
            for (from, answer) in answers {
                self.receive(n, from, answer);
            }
        }
    }

    fn write(&mut self, n: usize) {
        let node = &mut self.nodes[n];
        for record in node.shard.take_batch().into_records() {
            node.memory.apply(&record);
            node.journal.push(record);
        }
    }

    /// The disk of a shard confirms some turns: the relays learn the news, then the answers leave.
    fn disk(&mut self, n: usize, turns: usize) {
        for _ in 0..turns {
            let node = &mut self.nodes[n];
            let Some(turn) = node.turns.pop_front() else {
                return;
            };
            let mut ended = vec![];
            for record in &node.journal[node.durable..turn.end] {
                let id = record.job_id();
                // A held job that is dropped is no event: nobody has ever received it.
                let live = node.disk.jobs.get(&id) == Some(&Fate::Live);
                node.disk.apply(record);
                let fate = node.disk.jobs[&id];
                if live && matches!(fate, Fate::Ended | Fate::Dead) {
                    ended.push(id);
                }
            }
            node.durable = turn.end;
            for id in ended {
                self.happened(id);
            }
            if let Some(news) = turn.news {
                news.tell(true);
            }
            for (from, answer) in turn.answers {
                self.receive(n, from, answer);
            }
        }
    }

    /// The disk of a shard fails: every answer that waits is an error, and the shard refuses everything until the engine starts again.
    fn fail(&mut self, n: usize) {
        self.nodes[n].failed = true;
        while let Some(turn) = self.nodes[n].turns.pop_front() {
            if let Some(news) = turn.news {
                news.tell(false);
            }
            for (from, answer) in turn.answers {
                self.receive(n, from, failed(answer));
            }
        }
    }

    fn run(&mut self, n: usize, from: From, command: Command) -> Answer {
        let now = self.now;
        let source = from.map(|(s, _)| self.relays[s].source.clone());
        let node = &mut self.nodes[n];
        if node.failed {
            return refused(command);
        }
        let shard = &mut node.shard;
        let source = || source.expect("a relay");
        match command {
            Command::Admit(intent) => {
                let (batch, id) = (intent.batch, intent.job_id);
                Answer::Admitted(batch, id, shard.admit_held(intent, now))
            }
            Command::Release { id, run_at, mark } => {
                Answer::Settled(id, shard.release_held(id, run_at, mark, now))
            }
            Command::Drop(id) => Answer::Settled(id, shard.drop_held(id, now)),
            Command::Forget(id) => {
                shard.drop_held(id, now).unwrap();
                Answer::None
            }
            Command::List => Answer::Held(shard.held_jobs(&source(), 0, usize::MAX)),
            Command::Report => Answer::Reports(shard.reports(&source(), 2)),
            Command::Learn(marks) => {
                shard.learn_marks(&source(), &marks).unwrap();
                Answer::None
            }
            Command::Told(ids) => {
                shard.told_dead(&source(), &ids).unwrap();
                Answer::None
            }
            Command::Claim(channel) => match shard.claim_ref(channel, 400, now).unwrap() {
                Some(job) => Answer::Given(job),
                None => Answer::None,
            },
            Command::End(reservation, kind) => {
                // Too late: the lease has expired.
                match kind {
                    None => drop(shard.ack(reservation, now)),
                    Some(kind) => drop(shard.nack(reservation, kind, now)),
                }
                Answer::None
            }
            Command::Cancel(id) => {
                let all = shard.stats_ref(None, now);
                let live = |fate: &&Fate| **fate == Fate::Live;
                let live = node.memory.jobs.values().filter(live).count() as u64;
                assert_eq!(all.ready + all.claimed + all.scheduled, live);
                let seen = shard.get_ref(id, now).map(|v| v.state);
                let done = shard.cancel(id, now);
                if node.memory.jobs.get(&id) == Some(&Fate::Held) {
                    assert_eq!(seen.unwrap_err().code, ErrorCode::NotFound, "job {id}");
                    assert_eq!(done.unwrap_err().code, ErrorCode::NotFound, "job {id}");
                }
                Answer::None
            }
            Command::Push(id) => {
                let request = PushRequest {
                    job_id: id,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 0,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: vec![],
                };
                // A full shard, or an identifier that already belongs to a row.
                drop(shard.push(request, now));
                Answer::None
            }
        }
    }
}

fn failed(answer: Answer) -> Answer {
    let error = || EngineError::new(ErrorCode::Internal, "disk");
    match answer {
        Answer::Admitted(batch, id, _) => Answer::Admitted(batch, id, Err(error())),
        Answer::Settled(id, _) => Answer::Settled(id, Err(error())),
        Answer::Held(_) => Answer::Held(Err(error())),
        Answer::Reports(_) => Answer::Reports(Err(error())),
        Answer::Given(_) | Answer::None => Answer::None,
    }
}

fn refused(command: Command) -> Answer {
    failed(match command {
        Command::Admit(i) => Answer::Admitted(i.batch, i.job_id, Ok(Admission::Full)),
        Command::Release { id, .. } | Command::Drop(id) => Answer::Settled(id, Ok(true)),
        Command::List => Answer::Held(Ok(vec![])),
        Command::Report => Answer::Reports(Ok(Reports::default())),
        _ => Answer::None,
    })
}

// --------------------------------------------------------------------------------------------------------------------------- the relays

impl World {
    /// A worker has received this job, or it has ended: a mark of its source that starts later must follow.
    fn happened(&mut self, id: u128) {
        if self.nodes[shard_of(id)].disk.direct.contains(&id) {
            return;
        }
        if let Some(s) = self.source_of(id) {
            self.active_at[s] = self.event;
        }
    }

    fn send(&mut self, s: usize, n: usize, command: Command) {
        let from = Some((s, self.relays[s].life));
        self.nodes[n].queue.push_back((from, command));
    }

    /// The relay loses its memory. What it sent is still on its way.
    fn stop_relay(&mut self, s: usize) {
        self.relays[s].life += 1;
        self.relays[s].phase = Phase::Stopped;
    }

    fn receive(&mut self, n: usize, from: From, answer: Answer) {
        let Some((s, life)) = from else {
            if let Answer::Given(job) = answer {
                self.given(n, job);
            }
            return;
        };
        let relay = &mut self.relays[s];
        if relay.life != life {
            return;
        }
        match (answer, &mut relay.phase) {
            (Answer::Held(jobs), Phase::Listing { waiting, held }) => {
                waiting.remove(&n);
                // A shard that has failed does not say which jobs it holds: a delivered row may still wait for its release.
                relay.behind |= jobs.is_err();
                held.extend(jobs.unwrap_or_default().into_iter().map(|(id, _)| id));
            }
            (
                Answer::Settled(id, done),
                Phase::Settling { waiting } | Phase::Releasing { waiting, .. },
            ) => {
                waiting.remove(&id);
                match done {
                    Ok(done) => assert!(done, "job {id} was not held any more"),
                    Err(_) => relay.behind = true,
                }
            }
            (
                Answer::Admitted(of, id, answer),
                Phase::Admitting {
                    batch,
                    waiting,
                    admitted,
                    refused,
                },
            ) => {
                if of != *batch {
                    return;
                }
                waiting.remove(&id);
                match answer {
                    Ok(Admission::Held) => admitted.push(id),
                    Ok(Admission::Refused(_)) => refused.push(id),
                    Ok(Admission::Diverged) => panic!("false alarm for the row {id}"),
                    Ok(Admission::Full | Admission::Closed) | Err(_) => {}
                }
            }
            (Answer::Reports(reports), Phase::Reporting { waiting, dead }) => {
                waiting.remove(&n);
                let reports = reports.unwrap_or_default();
                dead.extend(reports.dead);
                let rows = &self.databases[s].rows;
                let marks: Vec<_> = reports
                    .unmarked
                    .iter()
                    .map(|id| (*id, rows[id].mark))
                    .collect();
                if !marks.is_empty() {
                    self.send(s, n, Command::Learn(marks));
                }
            }
            _ => {}
        }
    }

    /// Next step of a relay, if it does not wait for anything. `patient`: it waits for all its answers.
    fn relay(&mut self, s: usize, patient: bool) {
        let source = self.relays[s].source.clone();
        let phase = std::mem::replace(&mut self.relays[s].phase, Phase::Idle);
        let next = match phase {
            Phase::Stopped => {
                // Whatever the former life of the relay has sent is refused from now on. An opening has its own link.
                source.next_batch();
                self.linked_at[s] = self.event;
                self.relays[s].behind = false;
                self.relays[s].kept.clear();
                Phase::Listing {
                    waiting: self.send_all(s, || Command::List),
                    held: vec![],
                }
            }
            Phase::Listing { waiting, held } if waiting.is_empty() => self.settle(s, held),
            Phase::Settling { waiting } if waiting.is_empty() => {
                let marks = self.databases[s].marks;
                self.relays[s].last = if self.relays[s].behind { 0 } else { marks };
                source.set_open(true);
                Phase::Idle
            }
            Phase::Idle => match self.random.below(4) {
                0 if source.take_activity() || self.can_say_more(s) => {
                    self.mark(s, vec![], vec![], vec![])
                }
                0 | 1 => Phase::Reporting {
                    waiting: self.send_all(s, || Command::Report),
                    dead: vec![],
                },
                _ => self.admit(s),
            },
            Phase::Admitting {
                waiting,
                admitted,
                refused,
                ..
            } if waiting.is_empty() || !patient => {
                source.next_batch();
                self.mark(s, admitted, refused, vec![])
            }
            Phase::Releasing { mark, waiting } if waiting.is_empty() => {
                if !self.relays[s].behind {
                    self.relays[s].last = mark;
                }
                Phase::Idle
            }
            Phase::Reporting { waiting, dead } if waiting.is_empty() && !dead.is_empty() => {
                self.mark(s, vec![], vec![], dead)
            }
            Phase::Reporting { waiting, .. } if waiting.is_empty() => Phase::Idle,
            waits => waits,
        };
        self.relays[s].phase = next;
    }

    /// The last mark was lost with its number, or there was nothing to mark when a job ended.
    fn can_say_more(&self, s: usize) -> bool {
        let relay = &self.relays[s];
        relay.source.finished(relay.last) > Some(self.databases[s].finished)
    }

    fn send_all(&mut self, s: usize, command: impl Fn() -> Command) -> BTreeSet<usize> {
        for n in 0..SHARDS {
            self.send(s, n, command());
        }
        (0..SHARDS).collect()
    }

    /// The opening: the rows say what becomes of the held jobs.
    fn settle(&mut self, s: usize, held: Vec<u128>) -> Phase {
        let mut waiting = BTreeSet::new();
        for id in held {
            let row = &self.databases[s].rows[&id];
            let command = match row.state {
                State::Delivered => Command::Release {
                    id,
                    run_at: row.run_at,
                    mark: row.mark,
                },
                State::Pending | State::Again => {
                    self.relays[s].kept.insert(id);
                    continue;
                }
                State::Skipped => Command::Drop(id),
                State::Blocked | State::Dead => panic!("held job of a {:?} row", row.state),
            };
            waiting.insert(id);
            self.send(s, shard_of(id), command);
        }
        Phase::Settling { waiting }
    }

    /// Drops the held jobs of the kept rows that an operator withdrew: no mark will ever name them.
    fn forget_withdrawn(&mut self, s: usize) {
        let rows = &self.databases[s].rows;
        let withdrawn = |id: &u128| rows[id].state == State::Skipped;
        let kept = &mut self.relays[s].kept;
        let withdrawn: Vec<u128> = kept.extract_if(.., withdrawn).collect();
        for id in withdrawn {
            self.send(s, shard_of(id), Command::Forget(id));
        }
    }

    /// Reads some rows that wait and sends them.
    fn admit(&mut self, s: usize) -> Phase {
        self.forget_withdrawn(s);
        let waits = |r: &&u128| {
            matches!(
                self.databases[s].rows[r].state,
                State::Pending | State::Again
            )
        };
        let mut rows: Vec<u128> = self.databases[s]
            .rows
            .keys()
            .filter(waits)
            .copied()
            .collect();
        let source = self.relays[s].source.clone();
        let (batch, mut waiting) = (source.next_batch(), BTreeSet::new());
        for _ in 0..1 + self.random.below(5) {
            if rows.is_empty() {
                break;
            }
            let id = rows.swap_remove(self.random.below(rows.len()));
            let row = &self.databases[s].rows[&id];
            let intent = Intent {
                batch,
                job_id: id,
                channel: row.channel,
                partition: None,
                priority: 0,
                max_attempts: row.max_attempts,
                payload: row.payload.clone(),
                again: row.state == State::Again,
            };
            waiting.insert(id);
            self.relays[s].kept.insert(id);
            self.send(s, shard_of(id), Command::Admit(intent));
        }
        if waiting.is_empty() {
            return Phase::Idle;
        }
        Phase::Admitting {
            batch,
            waiting,
            admitted: vec![],
            refused: vec![],
        }
    }

    /// The transaction of the relay. Its answer can be lost, whether it was done or not: the relay then opens the source again.
    fn mark(
        &mut self,
        s: usize,
        admitted: Vec<u128>,
        refused: Vec<u128>,
        dead: Vec<u128>,
    ) -> Phase {
        let relay = &self.relays[s];
        // The link of this mark is chosen here: what happens from now on needs another one.
        relay.source.take_activity();
        let finished = relay.source.finished(relay.last);
        let outcome = self.random.below(12);
        if outcome == 0 {
            self.stop_relay(s);
            return Phase::Stopped;
        }
        self.linked_at[s] = self.event;
        let database = &mut self.databases[s];
        database.marks += 1;
        let mark = database.marks;
        let mut changed = BTreeSet::new();
        for id in &admitted {
            let row = database.rows.get_mut(id).unwrap();
            if matches!(row.state, State::Pending | State::Again) {
                (row.state, row.mark) = (State::Delivered, mark);
                changed.insert(*id);
                let fate = self.nodes[shard_of(*id)].disk.jobs.get(id);
                assert_eq!(fate, Some(&Fate::Held), "delivered row {id}");
            }
        }
        for id in &refused {
            let row = database.rows.get_mut(id).unwrap();
            if matches!(row.state, State::Pending | State::Again) {
                row.state = State::Blocked;
            }
        }
        for id in &dead {
            let row = database.rows.get_mut(id).unwrap();
            if row.state == State::Delivered {
                row.state = State::Dead;
            }
        }
        database.finished = database.finished.max(finished.unwrap_or(0));
        self.check_finished(s);
        if outcome == 1 {
            self.stop_relay(s);
            return Phase::Stopped;
        }
        let answered = |id: &u128| admitted.contains(id) || refused.contains(id);
        self.relays[s].kept.retain(|id| !answered(id));
        for id in dead {
            self.send(s, shard_of(id), Command::Told(vec![id]));
        }
        let mut waiting = BTreeSet::new();
        for id in admitted {
            let command = if changed.contains(&id) {
                let run_at = self.databases[s].rows[&id].run_at;
                Command::Release { id, run_at, mark }
            } else {
                Command::Drop(id)
            };
            waiting.insert(id);
            self.send(s, shard_of(id), command);
        }
        Phase::Releasing { mark, waiting }
    }

    /// Every job delivered up to `finished` has ended, and the disk of its shard has it.
    fn check_finished(&self, s: usize) {
        let database = &self.databases[s];
        for (id, row) in &database.rows {
            if row.state == State::Delivered && row.mark <= database.finished {
                let fate = self.nodes[shard_of(*id)].disk.jobs[id];
                assert_eq!(fate, Fate::Ended, "row {id} of the mark {}", row.mark);
            }
        }
    }

    // -------------------------------------------------------------------------------------------- the application, the operator, the workers

    fn insert(&mut self, s: usize) {
        let id = self.next_id;
        self.next_id += 1;
        let length = if self.random.one_in(15) {
            MAX_PAYLOAD + 1
        } else {
            self.random.below(MAX_PAYLOAD + 1)
        };
        let row = Row {
            state: State::Pending,
            mark: 0,
            channel: self.random.pick(&channels(s)).unwrap(),
            payload: vec![id as u8; length],
            max_attempts: self.random.below(3) as u32,
            run_at: [0, self.now, self.now + 300, u64::MAX][self.random.below(16).min(3) % 4],
            decisions: 0,
        };
        self.databases[s].rows.insert(id, row);
        // Another client already uses this identifier, or is about to.
        if self.random.one_in(20) {
            self.direct.insert(id);
            self.nodes[shard_of(id)]
                .queue
                .push_back((None, Command::Push(id)));
        }
    }

    fn decide(&mut self, s: usize) {
        let ids: Vec<u128> = self.databases[s].rows.keys().copied().collect();
        let Some(id) = self.random.pick(&ids) else {
            return;
        };
        let row = self.databases[s].rows.get_mut(&id).unwrap();
        let again = self.random.one_in(2);
        row.state = match row.state {
            State::Pending | State::Again | State::Dead if !again => State::Skipped,
            State::Dead | State::Skipped if again => {
                row.decisions += 1;
                State::Again
            }
            State::Blocked => State::Skipped,
            other => other,
        };
    }

    /// A worker receives a job: its row was delivered before (G3).
    fn given(&mut self, n: usize, job: ClaimedJob) {
        let id = job.job_id;
        if let Some(s) = self.source_of(id) {
            if !self.direct.contains(&id) || self.databases[s].rows[&id].mark > 0 {
                let row = &self.databases[s].rows[&id];
                assert_eq!(row.state, State::Delivered, "job {id}");
                assert_eq!(job.payload, row.payload, "job {id}");
            }
        }
        self.happened(id);
        self.leases.push((n, job));
    }

    fn work(&mut self) {
        if self.leases.is_empty() || self.random.one_in(2) {
            let channel = match self.random.below(4) {
                0 => DIRECT,
                k => channels(k % SOURCES)[self.random.below(channels(k % SOURCES).len())],
            };
            let n = self.random.below(SHARDS);
            self.nodes[n]
                .queue
                .push_back((None, Command::Claim(channel)));
            return;
        }
        let (n, job) = self
            .leases
            .swap_remove(self.random.below(self.leases.len()));
        let delay = |delay_ms| Some(NackKind::Retry { delay_ms });
        let kind = match self.random.below(12) {
            0 => Some(NackKind::Fail),
            1 => delay(None),
            2 => delay(Some(0)),
            3 => delay(Some(u64::MAX)),
            // The worker disappears: its lease will expire.
            4 => return,
            _ => None,
        };
        self.nodes[n]
            .queue
            .push_back((None, Command::End(reservation(&job), kind)));
    }

    // --------------------------------------------------------------------------------------------------------------------------- the events

    fn step(&mut self) {
        self.event += 1;
        let (n, s) = (self.random.below(SHARDS), self.random.below(SOURCES));
        match self.random.below(100) {
            0..=24 => {
                let commands = 1 + self.random.below(4);
                self.turn(n, commands);
            }
            25..=44 => {
                let turns = 1 + self.random.below(3);
                self.disk(n, turns);
            }
            45..=64 => {
                let patient = !self.random.one_in(10);
                self.relay(s, patient);
            }
            65..=74 => self.work(),
            75..=82 if self.databases[s].rows.len() < 25 => self.insert(s),
            83..=88 => self.now += self.random.below(200) as u64,
            89..=91 => self.decide(s),
            92..=93 => {
                let id = 1 + self.random.below(self.next_id as usize) as u128;
                self.nodes[shard_of(id)]
                    .queue
                    .push_back((None, Command::Cancel(id)));
            }
            94 if self.random.one_in(3) => self.stop_relay(s),
            95 if self.random.one_in(4) => {
                // The clock can go back at a restart.
                self.now = self.now + 1_000 - self.random.below(1_500) as u64;
                self.start();
            }
            96 if self.random.one_in(20) => self.fail(n),
            _ => {}
        }
        self.check();
    }

    /// G2: one admission for each decision, on the disks. One shard for each identifier.
    fn check(&self) {
        for (n, node) in self.nodes.iter().enumerate() {
            for (id, pushes) in &node.disk.pushes {
                let Some(s) = self.source_of(*id) else {
                    continue;
                };
                assert_eq!(shard_of(*id), n);
                let direct = self.direct.contains(id) as usize;
                let decisions = self.databases[s].rows[id].decisions;
                assert!(
                    *pushes <= 1 + decisions + direct,
                    "job {id}: {pushes} admissions"
                );
            }
        }
    }

    /// Nothing fails any more: every row ends, every number catches up. `stuck` is a source whose jobs no worker takes.
    fn settle_everything(&mut self, stuck: Option<usize>) {
        if self.nodes.iter().any(|n| n.failed) {
            self.start();
        }
        let mut left = Ok(());
        for round in 0..400 {
            self.event += 1;
            for s in 0..SOURCES {
                self.relay(s, true);
                for channel in channels(s).into_iter().filter(|_| stuck != Some(s)) {
                    for node in &mut self.nodes {
                        node.queue.push_back((None, Command::Claim(channel)));
                    }
                }
            }
            for (n, job) in std::mem::take(&mut self.leases) {
                let end = Command::End(reservation(&job), None);
                self.nodes[n].queue.push_back((None, end));
            }
            // The jobs that wait for a date that never comes, and the direct ones that take the place of the others.
            if round % 20 == 19 {
                for id in 1..self.next_id {
                    let s = self.source_of(id);
                    if stuck.is_none() || s != stuck {
                        let node = &mut self.nodes[shard_of(id)];
                        node.queue.push_back((None, Command::Cancel(id)));
                    }
                }
            }
            for n in 0..SHARDS {
                self.turn(n, usize::MAX);
                self.disk(n, usize::MAX);
            }
            self.now += 500;
            self.check();
            left = self.settled(stuck);
            if left.is_ok() {
                break;
            }
        }
        left.unwrap();
    }

    /// What is not over yet.
    fn settled(&self, stuck: Option<usize>) -> std::result::Result<(), String> {
        let small = self.cfg.limits.max_jobs_per_shard < 1_000;
        for s in 0..SOURCES {
            let database = &self.databases[s];
            let mut unfinished = false;
            for (id, row) in &database.rows {
                let node = &self.nodes[shard_of(*id)];
                let fate = node.disk.jobs.get(id);
                let over = match row.state {
                    // The jobs that nobody takes can fill a small shard.
                    State::Pending | State::Again => stuck.is_some() && small,
                    State::Delivered if stuck == Some(s) => {
                        unfinished |= fate == Some(&Fate::Live);
                        fate != Some(&Fate::Held)
                    }
                    State::Delivered => fate == Some(&Fate::Ended),
                    State::Dead => fate == Some(&Fate::Dead),
                    State::Blocked => row.payload.len() > MAX_PAYLOAD || self.direct.contains(id),
                    State::Skipped => fate != Some(&Fate::Held),
                };
                if !over {
                    return Err(format!("row {id}: {:?}, {fate:?}", row.state));
                }
            }
            let (finished, marks) = (database.finished, database.marks);
            if !unfinished && finished + 1 < marks {
                return Err(format!("source {s}: {finished} finished of {marks}"));
            }
            if self.linked_at[s] < self.active_at[s] {
                return Err(format!("source {s}: no mark after the last event"));
            }
        }
        Ok(())
    }
}

fn reservation(job: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: job.job_id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    }
}

struct Seed(u64);

impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("OUTBOX_SEEDS={}:1", self.0);
        }
    }
}

fn run(first: u64, count: u64) {
    let (mut deliveries, mut finished, mut starts) = (0, 0, 0);
    for seed in first..first + count {
        let _seed = Seed(seed);
        let mut world = World::new(seed);
        for _ in 0..600 {
            world.step();
        }
        let stuck = (seed % 4 == 3).then_some(1);
        world.settle_everything(stuck);
        for database in &world.databases {
            deliveries += database.rows.values().filter(|r| r.mark > 0).count();
            finished += database.finished;
        }
        starts += world.incarnation;
    }
    println!(
        "{count} seeds: {deliveries} rows delivered, {finished} marks finished, {starts} starts"
    );
}

#[test]
fn whatever_stops_the_rules_hold() {
    match std::env::var("OUTBOX_SEEDS") {
        Ok(seeds) => {
            let (first, count) = seeds.split_once(':').expect("<first>:<count>");
            run(first.parse().unwrap(), count.parse().unwrap());
        }
        Err(_) => run(0, 300),
    }
}
