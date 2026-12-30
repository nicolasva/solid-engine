//! The relay of the server, with real shards. Its disks, databases, network and clock are simulated, like the workers, the operators and the
//! application. Everything that can stop does: the engine, a relay at any of its steps, a disk, a connection. A seed gives the order of the events.
//! After each of them, a reference that only reads the records of the disks verifies the rules of the outbox. At the end, a part comes from an older
//! copy: the relay must see it. In `restores`, this happens in the middle of a run, and an operator repairs it.
//!
//! `OUTBOX_SEEDS=<first>:<count>` runs other seeds. The tables of a shard have an order of their own at each run: a failure can need several ones.
mod orders;
#[path = "../../solid-engine-core/tests/outbox_reference/mod.rs"]
mod outbox_reference;
mod restores;
mod tables;

use outbox_reference::{Fate, Random, Reference};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{BackoffStrategy, Config, Durability};
use solid_engine_core::outbox::{News, Source};
use solid_engine_core::partition::{Partition, Partitions};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_outbox::relay::{serve, Done, End, Host, Orders};
use solid_engine_outbox::settings::Settings;
use solid_engine_outbox::source::{
    Batch, Change, Control, Database, Found, Mark, Marked, Next, Old, Refusal, Row, RowState,
    SourceState,
};
use solid_engine_storage::outbox::{Phase, State};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tables::{Line, Tables};

const SHARDS: usize = 2;
const SOURCES: usize = 2;
const DIRECT: ChannelRef = ChannelRef::legacy(1);
const T0: u64 = 1_700_000_000_000;
const MAX_PAYLOAD: usize = 8;

type Shared = Rc<RefCell<World>>;
type Slot = Rc<RefCell<Option<Result<Done>>>>;

fn channels(source: usize) -> Vec<(&'static str, ChannelRef)> {
    match source {
        0 => vec![
            ("mails", ChannelRef::legacy(7)),
            ("bills", ChannelRef::exact(70_000).unwrap()),
        ],
        _ => vec![("mails", ChannelRef::legacy(8))],
    }
}

fn shard_of(key: &[u8], id: u128) -> usize {
    key.first().map_or(id, |k| *k as u128) as usize % SHARDS
}

// ------------------------------------------------------------------------------------------------------------------------------ the shards

/// Work of a shard, for a relay, a worker or a client.
enum Command {
    Orders(Arc<Source>, Orders, Slot),
    Claim(ChannelRef),
    End(Reservation, Option<NackKind>),
    Cancel(u128),
    Push(u128),
}

enum Answer {
    Orders(Slot, Result<Done>),
    Given(ClaimedJob),
}

struct Turn {
    /// Length of the journal with the records of this turn.
    end: usize,
    news: Option<News>,
    answers: Vec<Answer>,
}

struct Node {
    shard: Shard,
    queue: VecDeque<Command>,
    journal: Vec<Record>,
    turns: VecDeque<Turn>,
    /// Records that the disk has confirmed.
    durable: usize,
    disk: Reference,
    memory: Reference,
    failed: bool,
}

/// One source: its database, and what the server has for it.
struct Site {
    settings: Settings,
    tables: Tables,
    /// Rows that the application changed after their commit, which is forbidden.
    changed: HashSet<u128>,
    source: Arc<Source>,
    /// What its relay reads, and what a restart would find.
    file: State,
    disk: State,
    /// False after a write that failed.
    usable: bool,
    /// Messages that can arrive.
    messages: usize,
    /// Nothing arrives any more, before another session.
    lost: bool,
    /// Answers that the relay waits for.
    slots: Vec<Slot>,
    /// Link that the last opening, or the last command, has found.
    found: u128,
    /// Event that chose each link.
    chosen: HashMap<u128, u64>,
    /// The last events that gave or ended a job, and that chose the link of a mark.
    active_at: u64,
    linked_at: u64,
    openings: usize,
    /// Since the last start of the engine: an opening, and the shards that failed, as far as its relay has said it.
    opened: bool,
    failed: BTreeSet<usize>,
    /// When this relay has marked, or tried to mark, each row, and when it has made its last mark.
    tried: HashMap<u128, u64>,
    marked_at: Option<u64>,
    /// When it can look for old rows again. `None`: the database has refused, and it waits for longer.
    cleaning: Option<u64>,
    /// Where the next page of old rows starts, and a failure that its relay has not told.
    page: u64,
    untold: bool,
    reads: usize,
    /// How many times each row was asked for, beside those to deliver, and most of them in one read.
    asked: BTreeMap<u128, usize>,
    most: usize,
}

struct World {
    random: Random,
    cfg: Arc<Config>,
    date: u64,
    /// The clock of the dates can go back: the latest one that it gave.
    latest: u64,
    /// Never 0, which is no date at all for a delivery.
    clock: u64,
    incarnation: u32,
    nodes: Vec<Node>,
    sites: Vec<Site>,
    leases: Vec<(usize, ClaimedJob)>,
    /// Identifiers that a direct client has used.
    direct: HashSet<u128>,
    next_id: u128,
    event: u64,
    /// The application changes the keys of committed rows, which is forbidden. The relay sees it, unless the shard that has the first job does not
    /// answer any more: then the job can run twice. The two never come together here.
    careless: bool,
    /// Nothing fails any more.
    calm: bool,
    /// The queues of the shards are full until this moment of the clock.
    full_until: u64,
    /// The rows go to a shard that does not have their partition.
    misplaced: bool,
    /// A part comes from an older copy.
    restored: bool,
    /// And nothing says so: what happened just after the copy can happen again.
    silent: bool,
    /// What has really happened to the jobs of the rows: no restore changes it.
    history: HashMap<u128, History>,
    /// The jobs that have ended, and not by a death, with the last mark that had delivered their row.
    done: HashMap<u128, u64>,
    /// The engine is stopped, and a command changes its jobs: their ends are no execution.
    edited: bool,
    /// `outbox/COPY` is in the directory of the engine.
    is_copy: bool,
    /// Number of rows that the relays have deleted.
    cleaned: usize,
}

#[derive(Clone, Copy, Debug, Default)]
struct History {
    life: Life,
    /// Last mark that has delivered its row.
    mark: u64,
    /// Number of times that an operator has accepted another execution.
    decisions: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Life {
    #[default]
    New,
    /// An operator has accepted another execution, whatever has happened before.
    Again,
    /// A worker has received the job.
    Given,
    Over,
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
        let nodes = (0..SHARDS).map(node).collect();
        let sites = (0..SOURCES).map(|s| Site::new(s, &mut random)).collect();
        let mut world = Self {
            careless: random.one_in(2),
            random,
            nodes,
            sites,
            cfg,
            date: T0,
            latest: T0,
            clock: 1,
            incarnation: 0,
            leases: vec![],
            direct: HashSet::new(),
            next_id: 1,
            event: 0,
            calm: false,
            full_until: 0,
            misplaced: false,
            restored: false,
            silent: false,
            history: HashMap::new(),
            done: HashMap::new(),
            edited: false,
            is_copy: false,
            cleaned: 0,
        };
        world.start();
        world
    }

    fn wait(&mut self, ms: u64) {
        self.date += ms;
        self.clock += ms;
        self.latest = self.latest.max(self.date);
    }

    /// The threads of the shards and their disks go on while a relay works.
    fn meanwhile(&mut self) {
        self.event += 1;
        let n = self.random.below(SHARDS);
        match self.random.below(8) {
            0 => self.turn(n, 1),
            1 => self.disk(n, 1),
            _ => {}
        }
    }

    /// The orders of a relay that is over arrive after those of the next one.
    fn delay(&mut self, n: usize) {
        let queue = &mut self.nodes[n].queue;
        // The order and the list of its source have the slot, and nobody else.
        let late =
            |c: &Command| matches!(c, Command::Orders(_, _, slot) if Rc::strong_count(slot) <= 2);
        if let Some(command) = queue.iter().position(late).and_then(|i| queue.remove(i)) {
            queue.push_back(command);
        }
    }

    /// True once in `n` events, as long as something can fail.
    fn fails(&mut self, n: usize) -> bool {
        self.random.one_in(n) && !self.calm
    }

    fn site_of(&self, id: u128) -> Option<usize> {
        (0..SOURCES).find(|s| self.sites[*s].tables.lines.contains_key(&id))
    }

    // ------------------------------------------------------------------------------------------------------------------ the engine and its disks

    /// Start of the engine from its disks. The records that were not confirmed may be there or not.
    fn start(&mut self) {
        self.incarnation += 1;
        self.leases.clear();
        for n in 0..SHARDS {
            let node = &self.nodes[n];
            let kept = node.durable + self.random.below(node.journal.len() - node.durable + 1);
            self.reach(n, kept);
            self.nodes[n].journal.truncate(kept);
            for site in &mut self.sites {
                if (kept as u64) < site.disk.synced[n] {
                    assert!(self.restored, "shard {n}: false alarm");
                    site.disk.suspect();
                }
            }
        }
        self.edited = false;
        for (s, site) in self.sites.iter_mut().enumerate() {
            let channels = channels(s).into_iter().map(|(_, c)| c).collect();
            site.source = Arc::new(Source::new(channels, SHARDS));
            site.file = site.disk.clone();
            site.usable = true;
            site.opened = false;
            site.failed.clear();
            site.slots.clear();
        }
        let sources: Vec<_> = self.sites.iter().map(|r| r.source.clone()).collect();
        for (n, node) in self.nodes.iter_mut().enumerate() {
            node.disk = Reference::default();
            node.shard = Shard::new(n as u16, self.cfg.clone());
            for record in &node.journal {
                node.disk.apply(record);
                node.shard.apply(record).unwrap();
            }
            node.memory = node.disk.clone();
            node.turns.clear();
            node.queue.clear();
            node.failed = false;
            if self.random.one_in(2) {
                let image = node.shard.encode_snapshot();
                node.shard = Shard::from_snapshot(n as u16, self.cfg.clone(), &image).unwrap();
            }
            node.shard.set_incarnation(self.incarnation);
            node.shard.set_logging(true);
            node.shard.set_sources(&sources);
            node.shard.finish_recovery(self.date);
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
            self.nodes[n].shard.tick(self.date);
            self.write(n);
        }
        for _ in 0..commands {
            let Some(command) = self.nodes[n].queue.pop_front() else {
                break;
            };
            answers.extend(self.run(n, command));
            self.write(n);
        }
        let node = &mut self.nodes[n];
        let news = node.shard.take_news();
        let confirms = node.shard.take_duplicate_answered();
        let end = node.journal.len();
        if !node.failed && (end > before || confirms || news.is_some()) {
            node.turns.push_back(Turn { end, news, answers });
        } else {
            // A shard whose disk has failed refuses its commands first, then says that nothing can be told about its jobs.
            if node.failed && (self.calm || self.random.one_in(3)) {
                node.shard.lose_sources();
            }
            answers.into_iter().for_each(|a| self.receive(n, a));
        }
    }

    fn write(&mut self, n: usize) {
        let node = &mut self.nodes[n];
        let mut admitted = vec![];
        for record in node.shard.take_batch().into_records() {
            let id = record.job_id();
            let known = node.memory.jobs.contains_key(&id);
            node.memory.apply(&record);
            if !known && node.memory.jobs[&id] == Fate::Held {
                admitted.push(id);
            }
            node.journal.push(record);
        }
        for id in admitted {
            self.check_limit(id);
        }
    }

    /// A relay knows the jobs that wait for a mark, except those of a shard that has failed: it does not admit this one beside too many others.
    fn check_limit(&self, id: u128) {
        let Some(s) = self.site_of(id).filter(|_| !self.restored) else {
            return;
        };
        let site = &self.sites[s];
        let waits = |id: &u128| {
            let line = site.tables.lines.get(id);
            line.is_some_and(|l| l.state == RowState::Pending)
        };
        let nodes = self.nodes.iter().filter(|n| !n.failed);
        let jobs = nodes.flat_map(|n| &n.memory.jobs);
        let held = jobs.filter(|(id, fate)| **fate == Fate::Held && waits(id));
        let (held, batch) = (held.count(), site.settings.batch);
        assert!(held <= 4 * batch, "{held} held jobs, batch of {batch}");
    }

    /// The disk of a shard has its journal up to `end`. Returns the jobs that these records end.
    fn reach(&mut self, n: usize, end: usize) -> Vec<u128> {
        let node = &mut self.nodes[n];
        let mut ended = vec![];
        for record in &node.journal[node.durable..end] {
            let id = record.job_id();
            // A held job that is dropped is no event: nobody has ever received it.
            let live = node.disk.jobs.get(&id) == Some(&Fate::Live);
            node.disk.apply(record);
            let fate = node.disk.jobs[&id];
            if !live || !matches!(fate, Fate::Ended | Fate::Dead) {
                continue;
            }
            ended.push(id);
            if self.edited || node.disk.direct.contains(&id) {
                continue;
            }
            let (history, completed) = (self.history.entry(id).or_default(), fate == Fate::Ended);
            if completed {
                self.done.insert(id, history.mark);
            }
            // A job can also be cancelled before any worker has it. In a copy that comes back, it can lose its last attempt a second time.
            if history.life == Life::Given || (completed && history.life == Life::New) {
                history.life = Life::Over;
            }
        }
        node.durable = end;
        ended
    }

    /// The disk of a shard confirms some turns: the relays learn the news, then the answers leave.
    fn disk(&mut self, n: usize, turns: usize) {
        for _ in 0..turns {
            let Some(turn) = self.nodes[n].turns.pop_front() else {
                return;
            };
            let ended = self.reach(n, turn.end);
            ended.into_iter().for_each(|id| self.happened(n, id));
            if let Some(news) = turn.news {
                news.tell(true);
            }
            turn.answers.into_iter().for_each(|a| self.receive(n, a));
        }
    }

    /// The disk of a shard fails: every answer that waits is an error, and the shard refuses everything until the engine starts again.
    fn fail(&mut self, n: usize) {
        self.nodes[n].failed = true;
        while let Some(turn) = self.nodes[n].turns.pop_front() {
            if let Some(news) = turn.news {
                news.tell(false);
            }
            for answer in turn.answers {
                if let Answer::Orders(slot, _) = answer {
                    let e = EngineError::new(ErrorCode::Internal, "the disk has failed");
                    self.receive(n, Answer::Orders(slot, Err(e)));
                }
            }
        }
    }

    fn run(&mut self, n: usize, command: Command) -> Option<Answer> {
        let now = self.date;
        let node = &mut self.nodes[n];
        let shard = &mut node.shard;
        match command {
            Command::Orders(_, _, slot) if node.failed => {
                let e = EngineError::not_executed(ErrorCode::Internal, "the disk has failed");
                return Some(Answer::Orders(slot, Err(e)));
            }
            _ if node.failed => {}
            Command::Orders(source, orders, slot) => {
                return Some(Answer::Orders(slot, orders.run(shard, &source, now)));
            }
            Command::Claim(channel) => {
                return shard
                    .claim_ref(channel, 400, now)
                    .unwrap()
                    .map(Answer::Given)
            }
            // Too late, maybe: the lease has expired.
            Command::End(reservation, None) => drop(shard.ack(reservation, now)),
            Command::End(reservation, Some(kind)) => drop(shard.nack(reservation, kind, now)),
            Command::Cancel(id) => {
                let done = shard.cancel(id, now);
                if node.memory.jobs.get(&id) == Some(&Fate::Held) {
                    assert_eq!(done.unwrap_err().code, ErrorCode::NotFound, "job {id}");
                }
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
            }
        }
        None
    }

    fn receive(&mut self, n: usize, answer: Answer) {
        match answer {
            Answer::Orders(slot, answer) => *slot.borrow_mut() = Some(answer),
            Answer::Given(job) => self.given(n, job),
        }
    }

    /// A worker has received this job, or it has ended: a mark of its source whose link is chosen later must follow.
    fn happened(&mut self, n: usize, id: u128) {
        if self.nodes[n].disk.direct.contains(&id) {
            return;
        }
        if let Some(s) = self.site_of(id) {
            self.sites[s].active_at = self.event;
        }
    }

    /// A worker receives a job: its row was delivered before.
    fn given(&mut self, n: usize, job: ClaimedJob) {
        let id = job.job_id;
        let direct = self.nodes[n].disk.direct.contains(&id);
        let site = self.site_of(id).filter(|_| !direct);
        if let Some(s) = site {
            assert!(self.sites[s].opened, "job {id} runs before any opening");
        }
        if !direct {
            let history = self.history.entry(id).or_default();
            assert!(
                self.silent || history.life != Life::Over,
                "job {id} runs again without any decision: {history:?}, {site:?}"
            );
            history.life = Life::Given;
        }
        if let Some(s) = site.filter(|_| !self.restored) {
            let line = &self.sites[s].tables.lines[&id];
            assert_eq!(line.state, RowState::Delivered, "job {id}");
            assert!(self.latest * 1000 >= line.row.run_at as u64, "job {id}");
            if !self.sites[s].changed.contains(&id) {
                assert_eq!(Some(&job.payload), line.row.payload.as_ref(), "job {id}");
            }
        }
        self.happened(n, id);
        self.leases.push((n, job));
    }
}

impl Site {
    fn new(s: usize, random: &mut Random) -> Self {
        let settings = Settings {
            name: format!("source-{s}"),
            url_env: String::new(),
            schema: String::new(),
            channels: channels(s)
                .into_iter()
                .map(|(n, c)| (n.into(), c))
                .collect(),
            batch: 1 + random.below(6),
            poll_ms: 1 + random.below(100) as u64,
            checkpoint_ms: [100, 400, 3_000][random.below(3)],
            look_ahead_ms: [0, 100, 1_000][random.below(3)],
            tls_ca: None,
            keep_delivered: [None, Some(0), Some(200), Some(2_000)][random.below(4)]
                .map(Duration::from_millis),
        };
        let (source, engine, link) = (100 + s as u128, 200, 300 + s as u128);
        let control = Control {
            source,
            state: SourceState::Attached,
            engine,
            link,
            marks: 0,
            last_mark: 0,
            last_count: 0,
            finished: 0,
        };
        let file = State {
            source,
            engine,
            phase: Phase::Attached,
            required: false,
            link,
            marks: 0,
            next_mark: 0,
            next_opening: 0,
            command: 0,
            doubtful: (0, 0),
            synced: vec![0; SHARDS],
            channels: channels(s).into_iter().map(|(_, c)| c).collect(),
        };
        Self {
            settings,
            tables: Tables {
                date: 0,
                control,
                lines: BTreeMap::new(),
            },
            changed: HashSet::new(),
            source: Arc::new(Source::new(vec![], 0)),
            file: file.clone(),
            disk: file,
            usable: true,
            messages: 0,
            lost: false,
            slots: vec![],
            found: 0,
            chosen: HashMap::new(),
            active_at: 0,
            linked_at: 0,
            openings: 0,
            opened: false,
            failed: BTreeSet::new(),
            tried: HashMap::new(),
            marked_at: None,
            cleaning: Some(0),
            page: 0,
            untold: false,
            asked: BTreeMap::new(),
            most: 0,
            reads: 0,
        }
    }
}

// ----------------------------------------------------------------------------------------------------------------- what surrounds a relay

struct Around {
    world: Shared,
    s: usize,
}

impl Around {
    fn site<T>(&self, read: impl FnOnce(&mut Site) -> T) -> T {
        read(&mut self.world.borrow_mut().sites[self.s])
    }

    /// A message leaves, and arrives later, or never.
    async fn travel(&self) -> std::result::Result<(), String> {
        poll_fn(|_| {
            self.site(|site| match site.messages.checked_sub(1) {
                Some(left) => {
                    site.messages = left;
                    Poll::Ready(())
                }
                None => Poll::Pending,
            })
        })
        .await;
        let fails = self.world.borrow_mut().fails(80);
        self.site(|site| site.lost |= fails);
        match self.site(|site| site.lost) {
            true => Err("the connection is lost".into()),
            false => Ok(()),
        }
    }
}

impl Host for Around {
    fn date(&self) -> u64 {
        self.world.borrow().date
    }

    fn clock(&self) -> u64 {
        self.world.borrow_mut().meanwhile();
        self.world.borrow().clock
    }

    fn random(&self) -> std::result::Result<u128, String> {
        self.world.borrow_mut().meanwhile();
        Ok(self.world.borrow_mut().random.next() as u128 + 1000)
    }

    fn shards(&self) -> usize {
        SHARDS
    }

    fn place(&self, channel: ChannelRef, key: &[u8], id: u128) -> (usize, Option<Partition>) {
        let all = Partitions::for_shards(SHARDS).unwrap();
        let partition = self.world.borrow().misplaced.then(|| all.of(channel, key));
        (shard_of(key, id), partition)
    }

    fn max_payload(&self) -> usize {
        MAX_PAYLOAD
    }

    fn state(&self) -> State {
        self.site(|site| site.file.clone())
    }

    fn write(&self, change: impl FnOnce(&mut State)) -> std::result::Result<(), String> {
        let world = &mut *self.world.borrow_mut();
        world.meanwhile();
        let (fails, written, event) = (world.fails(300), world.random.one_in(2), world.event);
        let site = &mut world.sites[self.s];
        let mut state = site.file.clone();
        state.synced = world.nodes.iter().map(|n| n.durable as u64).collect();
        change(&mut state);
        if state.next_mark != site.file.next_mark {
            site.chosen.insert(state.next_mark, event);
        }
        if site.usable && (written || !fails) {
            site.disk = state.clone();
        }
        site.usable &= !fails;
        if !site.usable {
            return Err("the disk has failed".into());
        }
        site.file = state;
        world.meanwhile();
        Ok(())
    }

    fn ask(&self, shard: usize, orders: Orders) -> impl Future<Output = Result<Done>> {
        let world = &mut *self.world.borrow_mut();
        world.meanwhile();
        let slot = Slot::default();
        let source = world.sites[self.s].source.clone();
        if world.clock < world.full_until || world.fails(60) {
            let e = EngineError::not_executed(ErrorCode::Overloaded, "full");
            *slot.borrow_mut() = Some(Err(e));
        } else {
            let command = Command::Orders(source, orders, slot.clone());
            world.nodes[shard].queue.push_back(command);
        }
        world.sites[self.s].slots.push(slot.clone());
        poll_fn(move |_| match slot.borrow_mut().take() {
            Some(answer) => Poll::Ready(answer),
            None => Poll::Pending,
        })
    }

    fn pause(&self, ms: u64) -> impl Future<Output = ()> {
        let until = self.clock() + ms;
        poll_fn(move |_| match self.clock() >= until {
            true => Poll::Ready(()),
            false => Poll::Pending,
        })
    }

    fn open(&self) {
        self.site(|site| {
            site.source.set_open(true);
            site.openings += 1;
            site.opened = true;
        });
    }

    fn uncleaned(&self, _: &str) {
        self.site(|site| site.untold = false);
    }

    fn failed(&self, shard: usize, _: &EngineError) {
        let world = &mut *self.world.borrow_mut();
        assert!(world.nodes[shard].failed, "shard {shard}");
        world.sites[self.s].failed.insert(shard);
    }
}

impl Database for Around {
    async fn look(&mut self, ids: &[u128]) -> std::result::Result<Found, String> {
        self.site(|site| site.lost = false);
        self.travel().await?;
        let found = self.site(|site| {
            site.tried.clear();
            site.marked_at = None;
            site.cleaning = Some(0);
            site.page = 0;
            site.found = site.tables.control.link;
            site.tables.look(ids)
        });
        self.travel().await?;
        Ok(found)
    }

    async fn take(&mut self, link: u128) -> std::result::Result<(), String> {
        self.travel().await?;
        self.site(|site| {
            // A write that failed may have confirmed this link: its relay does not know it.
            let known = [site.disk.next_opening, site.disk.link];
            assert!(known.contains(&link), "a link that no file has");
            site.tables.control.link = link;
        });
        self.travel().await
    }

    async fn read(&mut self, next: &Next) -> std::result::Result<Batch, String> {
        self.travel().await?;
        // The first rows have the bytes of a whole batch, maybe.
        let next = Next {
            bytes: self.world.borrow_mut().random.below(6 * MAX_PAYLOAD),
            ..next.clone()
        };
        let batch = self.site(|site| {
            site.reads += 1;
            site.most = site.most.max(next.known.len());
            for id in &next.known {
                *site.asked.entry(*id).or_default() += 1;
            }
            site.tables.read(&next)
        });
        self.travel().await?;
        Ok(batch)
    }

    async fn mark(
        &mut self,
        mark: &Mark<'_>,
        next: &Next,
    ) -> std::result::Result<Option<(Marked, Batch)>, String> {
        self.travel().await?;
        let marked = self.world.borrow_mut().mark(self.s, mark);
        let batch = self.read(next).await?;
        Ok(marked.map(|marked| (marked, batch)))
    }

    async fn clean(&mut self, old: &Old) -> std::result::Result<(u64, bool), String> {
        self.travel().await?;
        self.site(|site| assert!(!site.untold && old.from == site.page, "{old:?}"));
        // A short page, to have more of them.
        let rows = 1 + self.world.borrow_mut().random.below(4);
        let old = Old { rows, ..*old };
        if self.world.borrow_mut().fails(40) {
            self.site(|site| (site.cleaning, site.untold) = (None, true));
            return Err("refused".into());
        }
        let answer = self.world.borrow_mut().clean(self.s, &old);
        self.travel().await?;
        Ok(answer)
    }

    async fn change(&mut self, change: &Change) -> std::result::Result<(), String> {
        self.travel().await?;
        self.site(|site| site.tables.change(site.found, change))?;
        let delivered = change.delivered.iter().copied();
        self.world.borrow_mut().delivered(delivered, change.marks);
        self.travel().await
    }
}

impl World {
    /// The transaction of a mark, and what it must have before it.
    fn mark(&mut self, s: usize, mark: &Mark<'_>) -> Option<Marked> {
        let site = &mut self.sites[s];
        site.tables.date = self.clock as i64 * 1000;
        assert_eq!(site.disk.next_mark, mark.link, "a link that no file has");
        let marked = site.tables.mark(mark)?;
        site.linked_at = site.chosen[&mark.link];
        for (id, _) in &marked.delivered {
            let held = |n: &Node| n.disk.jobs.get(id) == Some(&Fate::Held);
            let held = self.nodes.iter().filter(|n| held(n)).count();
            assert_eq!(held, 1, "row {id}: delivered without its job");
        }
        let wrong = |id: &u128, refusal: Refusal| {
            let row = &site.tables.lines[id].row;
            match refusal {
                Refusal::InvalidId => *id == 0,
                Refusal::PayloadTooLarge => row.payload.as_ref().unwrap().len() > MAX_PAYLOAD,
                Refusal::IdTaken => self.direct.contains(id),
                Refusal::UnknownChannel => !site.settings.channels.contains_key(&row.channel),
                Refusal::InvalidValue => row.priority > 255 || row.max_attempts < 0,
            }
        };
        for (id, refusal) in mark.refused {
            let gone = !site.tables.lines.contains_key(id);
            let expected = gone || site.changed.contains(id) || wrong(id, *refusal);
            assert!(expected, "row {id}: {refusal:?}");
        }
        for (id, _) in &marked.delivered {
            // The payload that its job has may not be there any more.
            if self.restored && site.changed.contains(id) {
                continue;
            }
            let values = [
                Refusal::InvalidId,
                Refusal::PayloadTooLarge,
                Refusal::UnknownChannel,
                Refusal::InvalidValue,
            ];
            let found = values.into_iter().find(|v| wrong(id, *v));
            assert_eq!(found, None, "row {id}: delivered");
        }
        // The rows that another transaction has, and the marks without any row, wait for a period.
        let least = site.settings.checkpoint_ms;
        let refused = mark.refused.iter().map(|(id, _)| id);
        for id in mark.held.iter().chain(refused) {
            let former = site.tried.insert(*id, self.clock);
            let early = former.is_some_and(|t| self.clock < t + least);
            assert!(!early, "row {id} at {former:?}, then at {}", self.clock);
        }
        for (id, _) in &marked.delivered {
            site.tried.remove(id);
        }
        let former = site.marked_at.replace(self.clock);
        let early = former.is_some_and(|t| self.clock < t + least);
        let rows = [mark.held.len(), mark.refused.len(), mark.dead.len()];
        assert!(
            !early || rows != [0; 3],
            "nothing to mark at {}, after {former:?}",
            self.clock
        );
        self.check_finished(s);
        self.delivered(marked.delivered.iter().map(|(id, _)| *id), marked.marks);
        Some(marked)
    }

    /// Only the rows whose jobs have ended go away, and the last mark keeps its own ones.
    fn clean(&mut self, s: usize, old: &Old) -> (u64, bool) {
        let clock = self.clock as i64 * 1000;
        let site = &mut self.sites[s];
        let early = site.cleaning.is_none_or(|date| self.clock < date);
        assert!(
            !early,
            "old rows at {}, not before {:?}",
            self.clock, site.cleaning
        );
        site.tables.date = clock;
        let before = site.tables.lines.clone();
        let answer = site.tables.clean(old);
        site.page = answer.0;
        site.cleaning = Some(match answer {
            (_, true) => self.clock,
            _ => self.clock + site.settings.checkpoint_ms,
        });
        let gone = |id: &u128| !site.tables.lines.contains_key(id);
        let mut gone: Vec<&Line> = before.values().filter(|l| gone(&l.row.id)).collect();
        self.cleaned += gone.len();
        gone.retain(|l| {
            let done = self.done.get(&l.row.id).is_some_and(|mark| *mark >= l.mark);
            let is_old = l.delivered + (old.keep.as_micros() as i64) < clock;
            let is_last = l.mark == site.tables.control.last_mark;
            l.state != RowState::Delivered || !done || !is_old || is_last
        });
        assert!(gone.is_empty(), "deleted: {gone:?}");
        answer
    }

    /// Rows that a mark has just delivered.
    fn delivered(&mut self, ids: impl Iterator<Item = u128>, mark: u64) {
        ids.for_each(|id| self.history.entry(id).or_default().mark = mark);
    }

    fn decisions(&self, id: u128) -> usize {
        self.history.get(&id).map_or(0, |h| h.decisions)
    }

    /// What the disks say of the job of a row. A direct one can have the same identifier in another shard.
    fn fates(&self, id: u128) -> Vec<Fate> {
        let own = self.nodes.iter().filter(|n| !n.disk.direct.contains(&id));
        own.filter_map(|n| n.disk.jobs.get(&id)).copied().collect()
    }

    /// Every job delivered up to `finished` has ended, and the disk of its shard has it.
    fn check_finished(&self, s: usize) {
        // An older engine runs again what has ended since its copy, if its links do not say it.
        if self.restored {
            return;
        }
        for (id, line) in self.finished_rows(s) {
            let control = &self.sites[s].tables.control;
            assert_eq!(self.fates(*id), [Fate::Ended], "{control:?}: {line:?}");
        }
    }

    fn finished_rows(&self, s: usize) -> impl Iterator<Item = (&u128, &Line)> {
        let Tables { control, lines, .. } = &self.sites[s].tables;
        lines
            .iter()
            .filter(|(_, l)| l.state == RowState::Delivered && l.mark <= control.finished)
    }

    // -------------------------------------------------------------------------------------------- the application, the operator, the workers

    fn insert(&mut self, s: usize) {
        let id = self.next_id;
        self.next_id += 1;
        let random = &mut self.random;
        let length = match random.one_in(15) {
            true => MAX_PAYLOAD + 1,
            false => random.below(MAX_PAYLOAD + 1),
        };
        let names: Vec<&str> = channels(s).into_iter().map(|(name, _)| name).collect();
        let name = random.pick(&names).unwrap();
        let later = [0, 0, 0, 50, 300, 1_500][random.below(6)];
        let row = Row {
            id,
            channel: [name, "unknown"][random.one_in(40) as usize].into(),
            key: vec![random.next() as u8; random.below(2)],
            payload: Some(vec![id as u8; length]),
            priority: [random.below(256) as i32, 256][random.one_in(60) as usize],
            max_attempts: [random.below(3) as i32, -1][random.one_in(60) as usize],
            run_at: ((self.date + later) * 1000 - random.below(3_000) as u64) as i64,
            again: false,
        };
        // Another client already uses this identifier, or is about to.
        if self.random.one_in(20) {
            self.direct.insert(id);
            let shard = shard_of(&row.key, id);
            self.nodes[shard].queue.push_back(Command::Push(id));
        }
        let line = Line {
            row,
            state: RowState::Pending,
            mark: 0,
            delivered: 0,
            refusal: None,
            locked: false,
            kept: false,
        };
        self.sites[s].tables.lines.insert(id, line);
    }

    /// An operator, or a faulty application, touches a row.
    fn touch(&mut self, s: usize) {
        let ids: Vec<u128> = self.sites[s].tables.lines.keys().copied().collect();
        let Some(id) = self.random.pick(&ids) else {
            return;
        };
        let (what, byte) = (self.random.below(5), self.random.next() as u8);
        let careless = self.careless;
        let site = &mut self.sites[s];
        let line = site.tables.lines.get_mut(&id).unwrap();
        match what {
            0 | 1 => line.locked = !line.locked,
            _ if line.locked => {}
            2 if line.state == RowState::Pending && careless => {
                site.changed.insert(id);
                line.row.key = vec![byte];
            }
            3 if line.state == RowState::Pending => {
                site.changed.insert(id);
                line.row.payload = Some(vec![byte; 2]);
            }
            _ if matches!(line.state, RowState::Pending | RowState::Dead) => {
                line.state = RowState::Skipped;
            }
            _ => {}
        }
    }

    fn work(&mut self) {
        if self.leases.is_empty() || self.random.one_in(2) {
            let all = (0..SOURCES).flat_map(channels).map(|(_, c)| c);
            let all: Vec<ChannelRef> = all.chain([DIRECT]).collect();
            let channel = self.random.pick(&all).unwrap();
            let n = self.random.below(SHARDS);
            self.nodes[n].queue.push_back(Command::Claim(channel));
            return;
        }
        let lease = self.random.below(self.leases.len());
        let (n, job) = self.leases.swap_remove(lease);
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
        let end = Command::End(reservation(&job), kind);
        self.nodes[n].queue.push_back(end);
    }

    /// The workers take everything, and finish it.
    fn work_hard(&mut self, round: usize) {
        for (_, channel) in (0..SOURCES).flat_map(channels) {
            for node in &mut self.nodes {
                node.queue.push_back(Command::Claim(channel));
            }
        }
        for (n, job) in std::mem::take(&mut self.leases) {
            let end = Command::End(reservation(&job), None);
            self.nodes[n].queue.push_back(end);
        }
        // The jobs that wait for a date that never comes, and the direct ones that take the place of the others.
        if round % 100 == 99 {
            for id in 1..self.next_id {
                for node in &mut self.nodes {
                    node.queue.push_back(Command::Cancel(id));
                }
            }
        }
        self.go_on();
    }

    /// Every shard does what it has to do, and time goes on.
    fn go_on(&mut self) {
        self.event += 1;
        for n in 0..SHARDS {
            self.turn(n, usize::MAX);
            self.disk(n, usize::MAX);
        }
        self.wait(20);
    }

    // ---------------------------------------------------------------------------------------------------------------------------- the judge

    /// One admission for each row, on the disks, and one more for each decision of an operator.
    fn check(&self) {
        // A command can have dropped a job whose row comes back later.
        if self.restored {
            return;
        }
        let mut pushes: HashMap<u128, usize> = HashMap::new();
        for node in &self.nodes {
            for (id, n) in &node.disk.pushes {
                *pushes.entry(*id).or_default() += n;
            }
        }
        for (id, pushes) in pushes {
            let more = self.direct.contains(&id) as usize + self.decisions(id);
            let line = self.site_of(id).map(|s| &self.sites[s].tables.lines[&id]);
            assert!(
                pushes <= 1 + more,
                "{pushes} admissions: {line:?} {:?}",
                self.fates(id)
            );
        }
    }

    /// What is not over yet.
    fn settled(&self) -> std::result::Result<(), String> {
        for (s, site) in self.sites.iter().enumerate() {
            for (id, line) in &site.tables.lines {
                let fates = self.fates(*id);
                let over = match line.state {
                    RowState::Pending => false,
                    RowState::Delivered => fates == [Fate::Ended],
                    RowState::Dead => fates == [Fate::Dead],
                    _ => !fates.contains(&Fate::Held),
                };
                if !over {
                    return Err(format!("{line:?}, {fates:?}"));
                }
            }
            let control = &site.tables.control;
            if control.finished + 1 < control.marks {
                return Err(format!("source {s}: {control:?}"));
            }
            if let Some(line) = self.old_row(site) {
                return Err(format!("source {s}: an old row stays: {line:?}"));
            }
            if site.linked_at < site.active_at {
                return Err(format!("source {s}: no mark after the last event"));
            }
        }
        Ok(())
    }
}

impl World {
    /// A row that the relay should have deleted.
    fn old_row<'a>(&self, site: &'a Site) -> Option<&'a Line> {
        let Tables { control, lines, .. } = &site.tables;
        let keep = site.settings.keep_delivered?.as_millis() as u64;
        let pause = site.settings.checkpoint_ms + 1_000;
        let until = self.clock.checked_sub(keep + pause)? as i64 * 1000;
        let ended = |l: &&Line| {
            let mark = l.mark <= control.finished && l.mark < control.last_mark;
            l.state == RowState::Delivered && mark && l.delivered < until
        };
        site.cleaning?;
        lines.values().find(ended)
    }
}

fn reservation(job: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: job.job_id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    }
}

// --------------------------------------------------------------------------------------------------------------------------- the simulation

struct Simulation {
    world: Shared,
    relays: Vec<Option<Pin<Box<dyn Future<Output = End>>>>>,
    ends: Vec<Option<End>>,
}

/// Everything durable at one moment, on both sides.
struct Copy {
    journals: Vec<Vec<Record>>,
    files: Vec<State>,
    tables: Vec<Tables>,
}

impl Simulation {
    fn new(seed: u64) -> Self {
        Self {
            world: Rc::new(RefCell::new(World::new(seed))),
            relays: (0..SOURCES).map(|_| None).collect(),
            ends: vec![None; SOURCES],
        }
    }

    /// The relay goes as far as it can. Without any relay, a new one starts.
    fn relay(&mut self, s: usize) {
        let around = || Around {
            world: self.world.clone(),
            s,
        };
        let file = around().state();
        let is_closed = file.required || file.phase != Phase::Attached;
        if self.relays[s].is_none() && !is_closed && !self.world.borrow().is_copy {
            let (host, mut database) = (around(), around());
            let (source, settings) = around().site(|site| {
                site.messages = 0;
                (site.source.clone(), site.settings.clone())
            });
            self.relays[s] = Some(Box::pin(async move {
                serve(&host, &mut database, &source, &settings).await
            }));
        }
        let Some(relay) = &mut self.relays[s] else {
            return;
        };
        let end = relay.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        if let Poll::Ready(end) = end {
            self.relays[s] = None;
            let world = self.world.borrow();
            if let End::Reconcile(why) = &end {
                assert!(world.restored, "false alarm: {why}");
            }
            self.ends[s] = Some(end);
        }
    }

    fn step(&mut self) {
        let mut relay = None;
        {
            let world = &mut *self.world.borrow_mut();
            world.event += 1;
            let (n, s) = (world.random.below(SHARDS), world.random.below(SOURCES));
            match world.random.below(100) {
                0..=17 => {
                    let commands = 1 + world.random.below(4);
                    world.turn(n, commands);
                }
                18..=35 => {
                    let turns = 1 + world.random.below(3);
                    world.disk(n, turns);
                }
                36..=59 => {
                    world.sites[s].messages += 1;
                    relay = Some(s);
                }
                60..=68 => relay = Some(s),
                69..=78 => world.work(),
                79..=85 if world.sites[s].tables.lines.len() < 25 => world.insert(s),
                86..=90 => {
                    let ms = world.random.below(200) as u64;
                    world.wait(ms);
                }
                91..=92 => world.touch(s),
                93 => {
                    let id = 1 + world.random.below(world.next_id as usize) as u128;
                    world.nodes[n].queue.push_back(Command::Cancel(id));
                }
                94 if world.random.one_in(3) => self.relays[s] = None,
                95 if world.random.one_in(4) => {
                    // The clock can go back at a restart.
                    world.date -= world.random.below(500) as u64;
                    self.relays.fill_with(|| None);
                    world.start();
                }
                96 if world.random.one_in(20) && !world.careless => world.fail(n),
                97 if world.random.one_in(5) => {
                    // The relay does not wait any more for a shard, which goes on.
                    for slot in world.sites[s].slots.drain(..) {
                        let e = EngineError::new(ErrorCode::Internal, "no answer");
                        slot.borrow_mut().get_or_insert(Err(e));
                    }
                }
                98 => world.delay(n),
                _ => {}
            }
        }
        if let Some(s) = relay {
            self.relay(s);
        }
        self.world.borrow().check();
    }

    /// Nothing fails any more: the relays, the disks and the workers go on until `over`.
    fn calm(&mut self, over: impl Fn(&World) -> std::result::Result<(), String>) {
        self.go_on(true, over);
    }

    fn go_on(&mut self, work: bool, over: impl Fn(&World) -> std::result::Result<(), String>) {
        self.world.borrow_mut().calm = true;
        let mut left = Ok(());
        for round in 0..3_000 {
            for s in 0..SOURCES {
                self.world.borrow_mut().sites[s].messages = 1;
                self.relay(s);
            }
            let world = &mut *self.world.borrow_mut();
            if work {
                world.work_hard(round);
            } else {
                world.go_on();
            }
            left = over(world);
            if left.is_ok() {
                return;
            }
        }
        panic!("{left:?}, {:?}", self.ends);
    }

    fn restart(&mut self) {
        self.relays.fill_with(|| None);
        self.ends = vec![None; SOURCES];
        self.world.borrow_mut().start();
    }

    /// The failed disks are replaced, and no transaction is in progress in the sources.
    fn repair(&mut self) {
        let failed = {
            let world = &mut *self.world.borrow_mut();
            for site in &mut world.sites {
                let lines = site.tables.lines.values_mut();
                lines.for_each(|l| l.locked = false);
            }
            let usable = world.sites.iter().all(|s| s.usable);
            !usable || world.nodes.iter().any(|n| n.failed)
        };
        if failed {
            self.restart();
        }
    }

    /// Every row ends, every number catches up.
    fn settle_everything(&mut self) {
        self.repair();
        self.calm(World::settled);
        self.world.borrow().check();
    }

    fn copy(&self) -> Copy {
        let world = self.world.borrow();
        let journal = |n: &Node| n.journal[..n.durable].to_vec();
        Copy {
            journals: world.nodes.iter().map(journal).collect(),
            files: world.sites.iter().map(|s| s.disk.clone()).collect(),
            tables: world.sites.iter().map(|s| s.tables.clone()).collect(),
        }
    }

    /// One side comes back from a copy. Returns the number of sources whose link says it.
    fn restore(&mut self, copy: Copy, engine: bool, same: bool) -> usize {
        self.relays.fill_with(|| None);
        self.repair();
        {
            let world = &mut *self.world.borrow_mut();
            (world.restored, world.silent) = (true, true);
            if engine {
                for (node, journal) in world.nodes.iter_mut().zip(copy.journals) {
                    (node.durable, node.journal) = (journal.len(), journal);
                }
            }
            let sides = copy.files.into_iter().zip(copy.tables);
            for (site, (file, tables)) in world.sites.iter_mut().zip(sides) {
                match engine {
                    true => site.disk = file,
                    false => site.tables = tables,
                }
            }
        }
        self.repair();
        self.restart();
        // What each opening must find: a link that its file does not know, or a delivered row without any job.
        let world = self.world.borrow();
        let expected = world.sites.iter().map(|site| {
            let (file, control) = (&site.disk, &site.tables.control);
            let links = [file.link, file.next_mark, file.next_opening];
            let mut delivered = site.tables.lines.iter().filter(|(_, l)| l.mark > 0);
            let lost = delivered.any(|(id, _)| world.fates(*id).is_empty());
            let unknown = !links.contains(&control.link);
            (unknown, (unknown || lost).then(|| control.clone()))
        });
        let (unknown, expected): (Vec<bool>, Vec<Option<Control>>) = expected.unzip();
        drop(world);
        self.calm(|world| {
            let over = |s: &Site| s.opened || s.file.required;
            match world.sites.iter().all(over) {
                true => Ok(()),
                false => Err("an opening goes on".into()),
            }
        });
        for (site, expected) in self.world.borrow().sites.iter().zip(&expected) {
            if let Some(control) = expected {
                assert_eq!(&site.tables.control, control, "a write after a restore");
                assert!(!site.opened && site.file.required, "{control:?}");
            }
            assert!(!same || expected.is_none() && !site.file.required);
        }
        unknown.into_iter().filter(|u| *u).count()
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
    let (mut delivered, mut openings, mut deleted, mut seen) = (0, 0, 0, 0);
    for seed in first..first + count {
        let _seed = Seed(seed);
        let mut simulation = Simulation::new(seed);
        // At the end, one side comes back from a copy: of any moment, of the last events before a sudden stop, or of the end.
        let (events, copied, sudden, engine) = {
            let random = &mut simulation.world.borrow_mut().random;
            let sudden = random.one_in(2);
            let events = if sudden { 100 + random.below(700) } else { 800 };
            let copied = match sudden {
                true => events - 1 - random.below(60),
                false => random.below(1000),
            };
            (events, copied, sudden, random.one_in(2))
        };
        let mut copy = None;
        for event in 0..events {
            if event == copied {
                copy = Some(simulation.copy());
            }
            simulation.step();
        }
        if !sudden {
            simulation.settle_everything();
        }
        for site in &simulation.world.borrow().sites {
            let lines = site.tables.lines.values();
            delivered += lines.filter(|l| l.mark > 0).count();
            openings += site.openings;
        }
        deleted += simulation.world.borrow().cleaned;
        let same = copy.is_none();
        let copy = copy.unwrap_or_else(|| simulation.copy());
        seen += simulation.restore(copy, engine, same);
    }
    println!("{count} seeds from {first}: {delivered} rows delivered, {deleted} others deleted, {openings} openings, {seen} restores seen");
    // One seed alone can have none of them.
    let all = [delivered, deleted, openings, seen];
    assert!(count < 100 || all.iter().all(|n| *n > 0));
}

#[test]
fn every_row_is_admitted_once_whatever_stops() {
    let seeds = std::env::var("OUTBOX_SEEDS").unwrap_or("1:300".into());
    let (first, count) = seeds.split_once(':').unwrap();
    run(first.parse().unwrap(), count.parse().unwrap());
}

/// Rows that disappear, or that go back: nobody but an operator, or the restore of one table, does it.
#[test]
fn a_damaged_source_is_seen() {
    type Damage = fn(&World, u128, &Line, &Control) -> bool;
    let damages: [Damage; 3] = [
        // A row whose job is held, and a row of the last mark: they are deleted.
        |world, id, line, _| line.state == RowState::Pending && world.fates(id) == [Fate::Held],
        |_, _, line, control| line.mark > 0 && line.mark == control.last_mark,
        // A row whose job runs: it is pending again, with the same key.
        |world, id, line, control| {
            let running = world.fates(id) == [Fate::Live];
            let changed = world.sites.iter().any(|s| s.changed.contains(&id));
            running && line.mark < control.last_mark && !changed
        },
    ];
    for (damage, chosen) in damages.into_iter().enumerate() {
        let mut seen = 0;
        for seed in 0..200 {
            let _seed = Seed(seed);
            let mut simulation = Simulation::new(seed);
            for _ in 0..200 {
                simulation.step();
            }
            simulation.relays.fill_with(|| None);
            simulation.repair();
            let found = {
                let world = &mut *simulation.world.borrow_mut();
                world.restored = true;
                (0..SHARDS).for_each(|n| world.turn(n, usize::MAX));
                (0..SHARDS).for_each(|n| world.disk(n, usize::MAX));
                let lines = |s: usize| world.sites[s].tables.lines.iter();
                let found = (0..SOURCES).find_map(|s| {
                    let control = &world.sites[s].tables.control;
                    let line = lines(s).find(|(id, l)| chosen(world, **id, l, control));
                    line.map(|(id, _)| (s, *id))
                });
                if let Some((s, id)) = found {
                    let lines = &mut world.sites[s].tables.lines;
                    let line = lines.remove(&id).unwrap();
                    if damage == 2 {
                        let (state, mark) = (RowState::Pending, 0);
                        lines.insert(
                            id,
                            Line {
                                state,
                                mark,
                                ..line
                            },
                        );
                    }
                }
                found
            };
            let Some((s, _)) = found else {
                continue;
            };
            simulation.go_on(false, |world| match world.sites[s].file.required {
                true => Ok(()),
                false => Err("nobody sees it".into()),
            });
            let world = &mut *simulation.world.borrow_mut();
            world.leases.clear();
            for n in 0..SHARDS {
                let claims = channels(s).into_iter().map(|(_, c)| Command::Claim(c));
                world.nodes[n].queue.extend(claims);
                world.turn(n, usize::MAX);
                world.disk(n, usize::MAX);
            }
            let given = world.leases.iter().map(|(_, job)| job.job_id);
            assert_eq!(given.collect::<Vec<_>>(), [], "jobs of a source in doubt");
            seen += 1;
        }
        assert!(seen > 20, "damage {damage}: {seen}");
    }
}

/// The source has another owner, or none: nothing is written. An operator has declared a restore, or the number of its marks is not the one of its
/// link: it is written down, on the side of the engine only.
#[test]
fn a_source_that_is_not_its_own_is_left_alone() {
    let changes: [fn(&mut Control); 6] = [
        |c| c.source += 1,
        |c| c.engine += 1,
        |c| (c.state, c.engine) = (SourceState::New, 0),
        |c| (c.state, c.engine) = (SourceState::Released, 0),
        |c| c.state = SourceState::Restored,
        |c| c.marks += 1,
    ];
    for (n, change) in changes.into_iter().enumerate() {
        let mut simulation = Simulation::new(1);
        let control = {
            let world = &mut *simulation.world.borrow_mut();
            (world.restored, world.calm) = (true, true);
            change(&mut world.sites[0].tables.control);
            world.insert(0);
            world.sites[0].tables.control.clone()
        };
        for _ in 0..200 {
            simulation.world.borrow_mut().sites[0].messages += 1;
            simulation.relay(0);
            let world = &mut *simulation.world.borrow_mut();
            (0..SHARDS).for_each(|n| world.turn(n, usize::MAX));
            (0..SHARDS).for_each(|n| world.disk(n, usize::MAX));
        }
        let site = &simulation.world.borrow().sites[0];
        assert_eq!(site.tables.control, control);
        assert!(!site.opened);
        assert_eq!(site.file.required, n >= 4);
        match simulation.ends[0].as_ref().unwrap() {
            End::Retry(_) => assert!(n < 4),
            End::Reconcile(_) => assert!(n >= 4),
        }
    }
}

impl Simulation {
    /// The first world that has these settings.
    fn with(wanted: impl Fn(&Config, &Settings) -> bool) -> Self {
        let wanted = |seed: &u64| {
            let world = World::new(*seed);
            wanted(&world.cfg, &world.sites[0].settings)
        };
        Self::new((0..).find(wanted).unwrap())
    }

    fn line(&self, id: u128) -> Line {
        self.world.borrow().sites[0].tables.lines[&id].clone()
    }

    fn change(&mut self, id: u128, change: impl FnOnce(&mut Line)) {
        let world = &mut *self.world.borrow_mut();
        change(world.sites[0].tables.lines.get_mut(&id).unwrap());
    }

    /// Workers receive this number of jobs from shard 0.
    fn claim(&mut self, channel: ChannelRef, jobs: usize) {
        for _ in 0..jobs {
            let claim = Command::Claim(channel);
            self.world.borrow_mut().nodes[0].queue.push_back(claim);
        }
        self.go_on(false, |world| match world.leases.len() == jobs {
            true => Ok(()),
            false => Err(format!("{} jobs", world.leases.len())),
        });
    }

    /// Their jobs end.
    fn end(&mut self, kind: Option<NackKind>) {
        let world = &mut *self.world.borrow_mut();
        for (n, job) in std::mem::take(&mut world.leases) {
            let end = Command::End(reservation(&job), kind);
            world.nodes[n].queue.push_back(end);
        }
    }

    /// Time goes on, without any worker.
    fn wait(&mut self, ms: u64) {
        let start = self.world.borrow().clock;
        self.go_on(false, |world| match world.clock - start >= ms {
            true => Ok(()),
            false => Err("time goes on".into()),
        });
    }

    /// A row for a given shard, dated `us` microseconds after the start.
    fn row(&mut self, id: u128, channel: &str, shard: u8, us: i64) {
        let row = Row {
            id,
            channel: channel.into(),
            key: vec![shard],
            payload: Some(vec![]),
            priority: 0,
            max_attempts: 0,
            run_at: T0 as i64 * 1000 + us,
            again: false,
        };
        let line = Line {
            row,
            state: RowState::Pending,
            mark: 0,
            delivered: 0,
            refusal: None,
            locked: false,
            kept: false,
        };
        let world = &mut *self.world.borrow_mut();
        world.sites[0].tables.lines.insert(id, line);
    }

    /// Goes on until these rows are delivered, without any worker.
    fn deliver(&mut self, ids: std::ops::RangeInclusive<u128>) {
        self.go_on(false, |world| {
            let lines = &world.sites[0].tables.lines;
            let delivered = |id| lines[&id].state == RowState::Delivered;
            match ids.clone().all(delivered) {
                true => Ok(()),
                false => Err("some rows wait".into()),
            }
        });
    }

    /// Number of reads and of marks in 20 seconds, without any worker.
    fn idle(&mut self) -> (usize, usize) {
        let count = |world: &World| {
            let site = &world.sites[0];
            (site.reads, site.tables.control.marks as usize)
        };
        let before = count(&self.world.borrow());
        self.wait(20_000);
        let after = count(&self.world.borrow());
        (after.0 - before.0, after.1 - before.1)
    }
}

const MAILS: ChannelRef = ChannelRef::legacy(7);

/// The rows that a full shard refuses do not hide the others, and a source without any news costs little.
#[test]
fn a_full_shard_stops_only_its_rows() {
    let small = |c: &Config, s: &Settings| c.limits.max_jobs_per_shard == 5 && s.poll_ms >= 60;
    let mut simulation = Simulation::with(small);
    (1..=40).for_each(|id| simulation.row(id, "mails", 0, 0));
    (41..=43).for_each(|id| simulation.row(id, "mails", 1, 1));
    simulation.deliver(41..=43);
    let (reads, marks) = simulation.idle();
    let world = simulation.world.borrow();
    let poll_ms = world.sites[0].settings.poll_ms;
    assert!(reads as u64 <= 20_000 / poll_ms, "{reads}");
    assert!(marks <= 2, "{marks}");
    let lines = world.sites[0].tables.lines.values();
    assert_eq!(lines.filter(|l| l.mark > 0).count(), 5 + 3);
}

/// The disk of a shard fails while somebody else uses it, before an opening or after it: only the relay knows that rows wait for this shard.
#[test]
fn a_failed_shard_is_told() {
    for opened in [false, true] {
        let mut simulation = Simulation::new(1);
        if opened {
            simulation.row(1, "mails", 1, 0);
            simulation.deliver(1..=1);
        }
        simulation.world.borrow_mut().fail(0);
        if opened {
            simulation.row(2, "mails", 0, 0);
        }
        simulation.row(3, "mails", 1, 0);
        simulation.deliver(3..=3);
        simulation.idle();
        let failed = simulation.world.borrow().sites[0].failed.clone();
        assert_eq!(failed, BTreeSet::from([0]), "{opened}");
    }
}

/// Beside a failed shard, the opening of a source that has a mark unknown to its file is refused until the next start: the operator must know which
/// shard it is.
#[test]
fn a_failed_shard_that_refuses_an_opening_is_told() {
    let mut simulation = Simulation::new(1);
    {
        let world = &mut *simulation.world.borrow_mut();
        let site = &mut world.sites[0];
        // The former relay had announced this mark, and has died just after it.
        site.file.next_mark = 7;
        site.disk = site.file.clone();
        let control = &mut site.tables.control;
        (control.link, control.marks) = (7, control.marks + 1);
        world.fail(0);
    }
    simulation.wait(1_000);
    let site = &simulation.world.borrow().sites[0];
    assert!(!site.opened && !site.file.required);
    assert_eq!(site.failed, BTreeSet::from([0]));
}

/// No job, no event: the database and the file are left alone, and the reads are rare.
#[test]
fn nothing_is_written_once_everything_has_ended() {
    let mut simulation = Simulation::with(|_, s| s.poll_ms >= 60);
    simulation.row(1, "mails", 0, 0);
    simulation.calm(World::settled);
    simulation.idle();
    let file = simulation.world.borrow().sites[0].file.clone();
    let (reads, marks) = simulation.idle();
    let site = &simulation.world.borrow().sites[0];
    assert!(reads as u64 <= 20_000 / site.settings.poll_ms, "{reads}");
    assert_eq!((marks, &site.file), (0, &file));
}

/// A transaction that is still open has a row to deliver, a row to refuse, and the row of a dead job.
#[test]
fn rows_that_another_transaction_has_cost_little() {
    let mut simulation = Simulation::new(1);
    simulation.row(1, "mails", 0, 0);
    simulation.deliver(1..=1);
    // Its job is released.
    simulation.idle();
    simulation.row(2, "mails", 0, 0);
    simulation.row(3, "unknown", 0, 0);
    (1..=3).for_each(|id| simulation.change(id, |l| l.locked = true));
    simulation.claim(MAILS, 1);
    simulation.end(Some(NackKind::Fail));
    let least = simulation.world.borrow().sites[0].settings.checkpoint_ms;
    let (_, marks) = simulation.idle();
    assert!(
        marks > 0 && marks as u64 <= 3 * (20_000 / least + 1),
        "{marks}"
    );

    let states = |simulation: &Simulation| [1, 2, 3].map(|id| simulation.line(id).state);
    let waits = [RowState::Delivered, RowState::Pending, RowState::Pending];
    assert_eq!(states(&simulation), waits);
    simulation.repair();
    simulation.idle();
    let ends = [RowState::Dead, RowState::Delivered, RowState::Blocked];
    assert_eq!(states(&simulation), ends);
}

/// A transaction has the row of a held job. When it ends, the source has another owner, or this row has gone: nobody but an operator can say what
/// becomes of this job.
#[test]
fn a_held_job_waits_for_the_word_of_its_own_source() {
    for gone in [false, true] {
        let mut simulation = Simulation::new(1);
        simulation.row(1, "mails", 0, 0);
        simulation.change(1, |l| l.locked = true);
        simulation.idle();
        {
            let world = &mut *simulation.world.borrow_mut();
            assert_eq!(world.fates(1), [Fate::Held]);
            world.restored = true;
            let Tables { control, lines, .. } = &mut world.sites[0].tables;
            if gone {
                lines.clear();
            } else {
                (control.link, control.marks) = (control.link + 1, control.marks + 1);
                let line = lines.get_mut(&1).unwrap();
                (line.state, line.mark, line.locked) = (RowState::Delivered, control.marks, false);
            }
        }
        simulation.go_on(false, |world| match world.sites[0].file.required {
            true => Ok(()),
            false => Err("nobody sees it".into()),
        });
        assert_eq!(simulation.world.borrow().fates(1), [Fate::Held]);
    }
}

#[test]
fn a_refused_row_says_why() {
    let mut simulation = Simulation::with(|c, _| c.limits.max_jobs_per_shard == 1000);
    {
        let world = &mut *simulation.world.borrow_mut();
        world.direct.insert(5);
        world.nodes[0].queue.push_back(Command::Push(5));
    }
    simulation.wait(100);
    (0..=6).for_each(|id| simulation.row(id, "mails", 0, 0));
    simulation.change(1, |l| l.row.payload = Some(vec![0; MAX_PAYLOAD + 1]));
    simulation.change(2, |l| l.row.channel = "unknown".into());
    simulation.change(3, |l| l.row.priority = 256);
    simulation.change(4, |l| l.row.max_attempts = -1);
    simulation.deliver(6..=6);
    simulation.idle();
    let reasons = [
        Refusal::InvalidId,
        Refusal::PayloadTooLarge,
        Refusal::UnknownChannel,
        Refusal::InvalidValue,
        Refusal::InvalidValue,
        Refusal::IdTaken,
    ];
    for (id, reason) in reasons.into_iter().enumerate() {
        let line = simulation.line(id as u128);
        let refused = (line.state, line.refusal);
        assert_eq!(refused, (RowState::Blocked, Some(reason)), "row {id}");
    }
}

/// More dead jobs than a page of reports, a queue that is full at first, and nothing else that happens.
#[test]
fn every_dead_job_is_told_soon() {
    let few = |c: &Config, s: &Settings| {
        s.batch == 2 && s.checkpoint_ms == 3_000 && c.limits.max_jobs_per_shard == 1000
    };
    let mut simulation = Simulation::with(few);
    (1..=9).for_each(|id| simulation.row(id, "mails", 0, 0));
    simulation.deliver(1..=9);
    simulation.idle();
    simulation.claim(MAILS, 9);
    simulation.end(Some(NackKind::Fail));
    let clock = simulation.world.borrow().clock;
    simulation.world.borrow_mut().full_until = clock + 5_000;
    simulation.wait(5_000 + 3_000);
    (1..=9).for_each(|id| assert_eq!(simulation.line(id).state, RowState::Dead, "row {id}"));
}

/// Many old rows: their pages follow one another. With a pause after each one, the table of a busy source would never stop growing.
#[test]
fn the_old_rows_do_not_wait_for_one_another() {
    let few = |c: &Config, s: &Settings| {
        let keeps_nothing = s.keep_delivered == Some(Duration::ZERO);
        keeps_nothing && s.checkpoint_ms == 3_000 && c.limits.max_jobs_per_shard == 1000
    };
    let mut simulation = Simulation::with(few);
    (1..=60).for_each(|id| simulation.row(id, "mails", 0, 0));
    simulation.deliver(1..=60);
    simulation.idle();
    simulation.claim(MAILS, 60);
    simulation.end(None);
    // One checkpoint for the end of the jobs, one for the first page. A page has four rows at most.
    simulation.wait(3 * 3_000);
    let world = simulation.world.borrow();
    let (batch, left) = (world.sites[0].settings.batch, &world.sites[0].tables.lines);
    assert!(left.len() <= batch, "{} rows", left.len());
}

/// After a restart, nothing happens any more: the source still learns how far its jobs have ended.
#[test]
fn a_restart_does_not_hide_what_has_ended() {
    let few = |c: &Config, s: &Settings| s.batch == 2 && c.limits.max_jobs_per_shard == 1000;
    let mut simulation = Simulation::with(few);
    simulation.row(1, "bills", 0, 0);
    simulation.deliver(1..=1);
    // More jobs than a page of reports.
    (2..=10).for_each(|id| simulation.row(id, "mails", 0, 0));
    simulation.deliver(2..=10);
    simulation.idle();
    simulation.claim(ChannelRef::exact(70_000).unwrap(), 1);
    simulation.end(None);
    {
        let world = &mut *simulation.world.borrow_mut();
        world.turn(0, usize::MAX);
        world.disk(0, usize::MAX);
        assert!(world.sites[0].tables.control.finished < world.sites[0].tables.lines[&1].mark);
    }
    simulation.restart();
    simulation.idle();
    let first = (2..=10).map(|id| simulation.line(id).mark).min().unwrap();
    let site = &simulation.world.borrow().sites[0];
    assert_eq!(site.tables.control.finished, first - 1);
}

/// A worker receives one job, at any moment of a cycle: a mark whose link is chosen later follows, although the file already had one.
#[test]
fn a_mark_follows_every_event() {
    let slow = |_: &Config, s: &Settings| s.batch == 1 && s.checkpoint_ms == 3_000;
    let seeds: Vec<u64> = (0..)
        .filter(|seed| slow(&World::new(*seed).cfg, &World::new(*seed).sites[0].settings))
        .take(20)
        .collect();
    let mut events = 0;
    for (seed, moment) in seeds.iter().flat_map(|s| (0..60).map(move |m| (*s, m))) {
        let _seed = Seed(seed);
        let mut simulation = Simulation::new(seed);
        (1..=8).for_each(|id| simulation.row(id, "mails", 0, 0));
        simulation.wait(20 * moment);
        let claim = Command::Claim(MAILS);
        simulation.world.borrow_mut().nodes[0]
            .queue
            .push_back(claim);
        simulation.wait(100);
        events += simulation.world.borrow().leases.len();
        simulation.idle();
        let site = &simulation.world.borrow().sites[0];
        assert!(site.linked_at >= site.active_at, "moment {moment}");
    }
    assert!(events > 100, "{events}");
}

/// The relay stops at any moment after an event: the next one says it all the same.
#[test]
fn a_lost_mark_is_made_again() {
    for (moment, dead) in (0..40).flat_map(|m| [(m, false), (m, true)]) {
        let mut simulation = Simulation::with(|_, s| s.checkpoint_ms == 400);
        simulation.row(1, "mails", 0, 0);
        simulation.deliver(1..=1);
        simulation.idle();
        simulation.claim(MAILS, 1);
        if dead {
            simulation.end(Some(NackKind::Fail));
        }
        simulation.wait(20 * moment);
        simulation.relays[0] = None;
        simulation.idle();
        let site = &simulation.world.borrow().sites[0];
        assert!(site.linked_at >= site.active_at, "moment {moment}");
        let ends = site.tables.lines[&1].state == RowState::Dead;
        assert_eq!(ends, dead, "moment {moment}");
    }
}

/// The orders of a former relay arrive after those of the next one, and an operator has withdrawn the row: its job does not stay held for ever.
#[test]
fn the_late_orders_of_a_former_relay_change_nothing() {
    let mut simulation = Simulation::new(1);
    simulation.world.borrow_mut().calm = true;
    simulation.row(1, "mails", 0, 0);
    let is_on_its_way = |simulation: &Simulation| {
        let world = simulation.world.borrow();
        !world.nodes[0].queue.is_empty() && world.sites[0].reads > 0
    };
    let mut steps = 0;
    while !is_on_its_way(&simulation) {
        steps += 1;
        assert!(steps < 100, "the row does not leave its source");
        {
            let world = &mut *simulation.world.borrow_mut();
            (0..SHARDS).for_each(|n| world.turn(n, usize::MAX));
            (0..SHARDS).for_each(|n| world.disk(n, usize::MAX));
            world.sites[0].messages = 1;
        }
        simulation.relay(0);
    }
    simulation.relays[0] = None;
    simulation.change(1, |l| l.state = RowState::Skipped);
    simulation.relay(0);
    simulation.world.borrow_mut().delay(0);
    simulation.idle();
    assert_eq!(simulation.world.borrow().fates(1), []);
}

/// The rows that find no room leave a link in the file. It does not count for what happens later: the mark that says it comes at once with another.
#[test]
fn an_old_link_does_not_delay_a_mark() {
    let small = |c: &Config, s: &Settings| {
        c.limits.max_jobs_per_shard == 5 && s.checkpoint_ms == 3_000 && s.poll_ms <= 100
    };
    let mut simulation = Simulation::with(small);
    (1..=10).for_each(|id| simulation.row(id, "mails", 0, 0));
    simulation.idle();
    simulation.claim(MAILS, 1);
    simulation.wait(1_000);
    let site = &simulation.world.borrow().sites[0];
    assert!(site.active_at > 0 && site.linked_at >= site.active_at);
}

/// An order that a shard cannot execute comes after others that it has executed: the relay stops, and says it.
#[test]
fn an_order_that_fails_stops_the_relay() {
    let mut simulation = Simulation::new(1);
    simulation.row(1, "mails", 0, 0);
    simulation.deliver(1..=1);
    simulation.world.borrow_mut().misplaced = true;
    simulation.row(2, "mails", 0, 0);
    simulation.wait(1_000);
    let end = simulation.ends[0].take();
    assert!(
        matches!(&end, Some(End::Retry(why)) if why.contains("partition_not_owned")),
        "{end:?}"
    );
}
