//! The server and its database stop at any moment, while an application, an operator and workers go on. Then every row is accounted for: what the
//! database has committed says what had to run. In the second campaign, both sides also come back from copies, and the source goes to other engines:
//! nothing runs again without a decision, and every row that has lost its job waits for one.
//!
//! `OUTBOX_LIVES=<number>` and `OUTBOX_SEED=<number>` ask for a longer campaign.
use super::*;
use crate::random::Random;
use solid_engine_core::now_ms;
use solid_engine_protocol::ProtocolError;
use solid_engine_storage::outbox::{name, random as random_id};
use std::collections::BTreeSet;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::thread::sleep;

/// What the application, the operator and those who save the database do in it. It can be away.
pub trait Shop: Source {
    /// The business data: an identity, and what its job becomes.
    const SHOP: &'static str;

    fn open_shop(&self);

    /// Runs these statements one after the other.
    fn attempt(&self, statements: &[&str]) -> Result<String, String>;

    /// The operator does not want some of the pending rows any more.
    fn skip_some(&self) -> String {
        let table = Self::TABLE;
        let some = format!("SELECT id FROM {table} WHERE state = 0 ORDER BY random() LIMIT 2");
        format!("UPDATE {table} SET state = 4 WHERE state = 0 AND id IN ({some})")
    }

    /// A transaction that lasts for `pause` seconds.
    fn transaction(&self, work: &str, pause: &str, end: &str);

    /// A date of the rows, in a statement, from milliseconds since 1970.
    fn date(&self, ms: u64) -> String;

    /// Business data with their rows. `kind`: below 0.02, nobody has the channel; above 0.98, the payload is too large.
    fn new_orders(&self, number: usize) -> String {
        let mut random = Random(random_id().unwrap() as u64);
        let (mut orders, mut rows) = (Vec::new(), Vec::new());
        for _ in 0..number {
            let id = name(random_id().unwrap());
            let kind = random.below(1_000_000) as f64 / 1e6;
            let channel = match kind {
                ..0.02 => "letters",
                ..0.5 => "mails",
                _ => "bills",
            };
            let key = if kind < 0.7 { "" } else { &id[..1] };
            let end = " ".repeat(if kind > 0.98 { 1000 } else { 0 });
            let date = now_ms() + if random.one_in(3) { 250 } else { 0 };
            let [key, payload] = [key, &format!("{id} {date}{end}")].map(|text| self.payload(text));
            let (id, date) = (self.identity(&id), self.date(date));
            orders.push(format!("({id}, {kind:?})"));
            rows.push(format!(
                "({id}, '{channel}', {key}, {payload}, 1000, {date})"
            ));
        }
        let (orders, rows) = (orders.join(", "), rows.join(", "));
        let columns = "id, channel, partition_key, payload, max_attempts, run_at";
        format!(
            "INSERT INTO {} (id, kind) VALUES {orders}; INSERT INTO {} ({columns}) VALUES {rows}",
            Self::SHOP,
            Self::TABLE
        )
    }

    /// A backup of the database, of one moment.
    fn back_up(&self);

    /// The database goes back to its backup. The operator says it before any server starts. Returns the rows that are not there any more.
    fn go_back(&self) -> Vec<u128>;
}

/// Lease of the jobs.
const LEASE: Duration = Duration::from_millis(400);

/// What the workers did with a job.
#[derive(Debug, Default)]
struct Job {
    runs: usize,
    /// The order to end it was given, with a success or a permanent failure.
    acked: bool,
    failed: bool,
    /// The engine has confirmed that it is over, and no operator has wanted it again since.
    over: bool,
    /// Number of times that an operator has wanted it again.
    wanted: usize,
}

impl Job {
    fn want_again(&mut self) {
        self.over = false;
        self.wanted += 1;
    }
}

pub struct World<'a, S> {
    site: &'a S,
    socket: PathBuf,
    jobs: Mutex<BTreeMap<u128, Job>>,
    /// Rows that a restore of the database has taken away.
    gone: Mutex<BTreeSet<u128>>,
    /// Nobody writes in the source any more.
    closing: AtomicBool,
    over: AtomicBool,
}

/// Everybody stops after an error.
struct Stop<'a, S>(&'a World<'a, S>);

impl<S> Drop for Stop<'_, S> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.closing.store(true, SeqCst);
            self.0.over.store(true, SeqCst);
        }
    }
}

pub fn milliseconds(random: &mut Random, limit: usize) -> Duration {
    Duration::from_millis(random.below(limit) as u64)
}

impl<S: Shop> World<'_, S> {
    /// Commits business data and rows together, or neither.
    fn application(&self, mut random: Random) {
        let _stop = Stop(self);
        while !self.closing.load(SeqCst) {
            // Some transactions last: their rows appear after more recent ones.
            let pause = random.pick(&["0", "0", "0", "0.05"]).unwrap();
            let end = random.pick(&["COMMIT", "COMMIT", "COMMIT", "ROLLBACK"]);
            let work = self.site.new_orders(1 + random.below(30));
            self.site.transaction(&work, pause, end.unwrap());
            sleep(milliseconds(&mut random, 40));
        }
    }

    /// Every row that waits for a decision gets one. Returns their number.
    fn decide(&self, random: &mut Random) -> usize {
        let table = S::TABLE;
        let select = format!("SELECT id FROM {table} WHERE state = 3 ORDER BY id");
        // The database can be away.
        let found = self.site.attempt(&[&select]).unwrap_or_default();
        let (again, never): (Vec<&str>, Vec<&str>) = found.lines().partition(|_| random.one_in(2));
        let mut jobs = self.jobs.lock().unwrap();
        for id in &again {
            jobs.entry(number(id)).and_modify(Job::want_again);
        }
        drop(jobs);
        let decide = |state: u8, ids: &[&str]| {
            // No row has the identity 0.
            let ids = ids.iter().map(|id| self.site.identity(id) + ", ");
            let ids = ids.collect::<String>() + &self.site.identity(&name(0));
            format!("UPDATE {table} SET state = {state} WHERE state = 3 AND id IN ({ids})")
        };
        let _ = self.site.attempt(&[&decide(5, &again), &decide(4, &never)]);
        found.lines().count()
    }

    /// Does not want some of the pending rows any more, and sometimes changes its mind. Nobody else has them meanwhile.
    fn operator(&self, mut random: Random) {
        let _stop = Stop(self);
        while !self.closing.load(SeqCst) {
            self.decide(&mut random);
            let end = random.pick(&["COMMIT", "ROLLBACK"]).unwrap();
            self.site.transaction(&self.site.skip_some(), "0.03", end);
            sleep(milliseconds(&mut random, 60));
        }
    }

    fn runs(&self) -> usize {
        self.jobs.lock().unwrap().values().map(|j| j.runs).sum()
    }

    fn worker(&self, mut random: Random) {
        let _stop = Stop(self);
        let connect = || {
            let stream = UnixStream::connect(&self.socket)?;
            // macOS can forget to end a connection that comes while its server stops. Once it has ended it, it refuses this limit.
            stream.set_read_timeout(Some(Duration::from_secs(10)))?;
            std::io::Result::Ok(Client::new(stream))
        };
        while !self.over.load(SeqCst) {
            match connect() {
                Ok(mut client) => while self.work(&mut client, &mut random).is_ok() {},
                Err(_) => sleep(Duration::from_millis(5)),
            }
        }
    }

    /// Runs a job, or fails to. An error is the end of the server, or of the campaign.
    fn work(
        &self,
        client: &mut Client<UnixStream>,
        random: &mut Random,
    ) -> Result<(), ProtocolError> {
        if self.over.load(SeqCst) {
            return Err(ProtocolError::Malformed("the end"));
        }
        let claim = Request::ClaimNextJob {
            channel_id: random.pick(&[MAILS, BILLS]).unwrap(),
            lease_ms: LEASE.as_millis() as u32,
            wait_ms: 20,
        };
        let Response::Claim(Some(job)) = client.call(&claim)? else {
            return Ok(());
        };
        let Some((order, wanted)) = self.given(&job, random) else {
            return Ok(());
        };
        let done = client.call(&order)?;
        let ends = !matches!(
            order,
            Request::NackJob {
                kind: NackKind::Retry { .. },
                ..
            }
        );
        if ends && matches!(done, Response::Ack | Response::Nack) {
            let mut jobs = self.jobs.lock().unwrap();
            let known = jobs.get_mut(&job.job_id).unwrap();
            // This worker can have been suspended since the answer, until an operator wants the job again.
            known.over = known.over || known.wanted == wanted;
        }
        Ok(())
    }

    /// A worker has received a job. Returns what it says, with the number of times that the job was wanted, or nothing: its lease will expire.
    fn given(&self, job: &ClaimedJob, random: &mut Random) -> Option<(Request, usize)> {
        let payload = String::from_utf8(job.payload.clone()).unwrap();
        let (id, date) = payload.split_once(' ').unwrap();
        assert_eq!(id, name(job.job_id));
        // Read once nobody else can end the job: a worker can be suspended for longer than its lease before that.
        let mut jobs = self.jobs.lock().unwrap();
        let now = now_ms();
        // A tool can make the clocks of the server and of the database jump: a job that was ready stays ready.
        let clocks_jump = std::env::var_os("OUTBOX_CLOCKS").is_some();
        assert!(
            clocks_jump || now >= date.parse().unwrap(),
            "{payload} runs at {now}"
        );
        // The disk can take longer than the lease to confirm a reservation. The job may be over since, and not by this worker.
        if now >= job.lease_deadline {
            return None;
        }
        let known = jobs.entry(job.job_id).or_default();
        assert!(!known.over, "{id} runs after its end: {known:?}");
        known.runs += 1;
        let reservation = reservation(job);
        let kind = match random.below(20) {
            0 => {
                known.failed = true;
                NackKind::Fail
            }
            1 | 2 => NackKind::Retry {
                delay_ms: Some(random.below(100) as u64),
            },
            3 => return None,
            _ => {
                known.acked = true;
                return Some((Request::AckJob(reservation), known.wanted));
            }
        };
        Some((Request::NackJob { reservation, kind }, known.wanted))
    }

    /// The jobs that end before the mark `finished` of the source have all ended. `known`: the ones that were already verified.
    fn verify_finished(&self, known: &mut u64) {
        let finished: u64 = self.site.control("finished").parse().unwrap();
        let marks = format!("mark > {known} AND mark <= {finished}");
        let ids = format!(
            "SELECT id FROM {} WHERE state IN (1, 6) AND {marks}",
            S::TABLE
        );
        let ids = self.site.sql(&ids);
        let jobs = self.jobs.lock().unwrap();
        for id in ids.split_whitespace() {
            let job = jobs.get(&number(id));
            let ended = job.is_some_and(|j| j.acked || j.failed);
            assert!(ended, "{finished} is finished, {id}: {job:?}");
        }
        *known = finished;
    }

    /// Every row that was committed has run, unless it could not or an operator did not want it, and nothing else has.
    fn account(self, is_restored: bool) {
        let (mut jobs, gone) = (self.jobs.into_inner(), self.gone.into_inner().unwrap());
        let jobs = jobs.as_mut().unwrap();
        let (shop, table) = (S::SHOP, S::TABLE);
        let rows = self.site.sql(&format!(
            "SELECT id, CASE WHEN kind < 0.02 THEN 4 WHEN kind > 0.98 THEN 2 ELSE 0 END, state, coalesce(refusal, 0)
             FROM {shop} LEFT JOIN {table} USING (id)
             UNION ALL SELECT id, 0, state, 0 FROM {table} WHERE id NOT IN (SELECT id FROM {shop})"
        ));
        let (mut states, mut runs) = (BTreeMap::new(), 0);
        for row in rows.lines() {
            let columns: Vec<&str> = row.split('|').collect();
            let job = jobs.remove(&number(columns[0]));
            let said = format!("{row}: {job:?}");
            let runs_as_expected = match (columns[2], &job) {
                ("1", Some(job)) => job.acked && columns[1] == "0",
                ("6", Some(job)) => job.failed && columns[1] == "0",
                // It could have run before a restore.
                ("4", job) => job.is_none() || is_restored,
                ("2", None) => columns[1] == columns[3] && columns[1] != "0",
                _ => false,
            };
            assert!(runs_as_expected, "{said}");
            *states.entry(columns[2].to_owned()).or_insert(0) += 1;
            runs += job.map_or(0, |j| j.runs);
        }
        jobs.retain(|id, _| !gone.contains(id));
        assert!(jobs.is_empty(), "jobs without any row: {jobs:?}");
        println!("rows by state: {states:?}, executions: {runs}");
        assert!(["1", "2", "4", "6"].iter().all(|s| states.contains_key(*s)));
    }
}

/// What the last end of the engine has left. The link of the source is always one of those that its file has.
fn left(site: &impl Source, ends: &mut BTreeMap<&'static str, usize>) {
    if !site.jobs(ENGINE).held.is_empty() {
        *ends.entry("with held jobs").or_default() += 1;
    }
    let (file, link) = (site.file(), number(&site.control("link")));
    let what = match link {
        _ if link == file.link => "after the last write in the file",
        _ if link == file.next_mark => "between a mark and its file",
        _ if link == file.next_opening => "between an opening and its file",
        _ => panic!("the link of the source is lost: {file:?}"),
    };
    *ends.entry(what).or_default() += 1;
}

pub fn environment(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// The traces of the jobs go away at once: nothing but the marks prevents a second admission. A job whose lease expires does not wait longer each
/// time: the last ones would hold back the end of the campaign.
fn section<S: Source>() -> String {
    format!(
        "[jobs]\ncompleted_retention_ms = 100\ndead_retention_ms = 100\n[jobs.retry]\nmax_delay_ms = 100\n[limits]\nmax_payload_bytes = 500\n{}",
        S::ORDERS
    )
}

/// `live`: one life of the server with this configuration, and how it has ended. Whatever has stopped is back then, the server excepted.
pub fn run<S: Shop>(site: &S, mut live: impl FnMut(&mut Random, &str) -> &'static str) {
    let (seed, lives) = (
        environment("OUTBOX_SEED", 1),
        environment("OUTBOX_LIVES", 15),
    );
    site.open_shop();
    let section = section::<S>();
    let world = World {
        site,
        socket: site.data("engine.sock"),
        jobs: Mutex::default(),
        gone: Mutex::default(),
        closing: AtomicBool::new(false),
        over: AtomicBool::new(false),
    };
    let mut random = Random(seed as u64);
    let (mut ends, mut finished) = (BTreeMap::new(), 0);
    std::thread::scope(|s| {
        let _stop = Stop(&world);
        let mut someone = || Random(random.next());
        let (application, operator) = (someone(), someone());
        let writers = [
            s.spawn(|| world.application(application)),
            s.spawn(|| world.operator(operator)),
        ];
        for worker in [(); 6].map(|()| someone()) {
            let world = &world;
            s.spawn(move || world.worker(worker));
        }
        for _ in 0..lives {
            let end = live(&mut random, &section);
            *ends.entry(end).or_default() += 1;
            left(site, &mut ends);
            world.verify_finished(&mut finished);
        }
        world.closing.store(true, SeqCst);
        let server = site.start(&mut site.program(ENGINE, &section));
        for writer in writers {
            writer.join().unwrap();
        }
        wait_for_all(
            "the end of every row",
            || world.runs(),
            || site.is_settled(),
        );
        world.verify_finished(&mut finished);
        world.over.store(true, SeqCst);
        server.stop();
    });
    println!("seed {seed}, {lives} lives: {ends:?}");
    let shown = site.says(&[]);
    assert!(shown.contains("jobs held: 0, not ended: 0,"), "{shown}");
    assert!(
        shown.contains("both sides have the same history"),
        "{shown}"
    );
    world.account(false);
    site.confirmed("--release");
}

/// A side of the source, or both.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Restored {
    Engine,
    Source,
    Both,
}

impl<S: Shop> World<'_, S> {
    /// Gives a command that is interrupted once or twice before it succeeds.
    fn command(&self, random: &mut Random, action: &[&str], interrupt: &Interrupt<'_>) {
        let source = self.site.control("source_id");
        let program = || {
            let mut program = self.site.program(ENGINE, S::ORDERS);
            program.args(["--outbox", "orders"]).args(action);
            program.args(["--confirm", &source]);
            program
        };
        for _ in 0..random.below(3) {
            if interrupt(random, &mut program()) {
                return;
            }
        }
        // A database can refuse a command whose rows another session changes too: a deadlock. Nothing is done, and it is given again.
        let (code, said) = loop {
            let (code, said) = finish(&mut program());
            let deadlocks = ["refused (SQLSTATE 40P01)", "refused (MariaDB 1213)"];
            if !deadlocks.iter().any(|d| said.contains(d)) {
                break (code, said);
            }
        };
        // The last write of an interrupted command can be the last one of all.
        let already = ["have the same history", "already belongs to this engine"];
        let is_done = code == Some(0) || already.iter().any(|a| said.contains(a));
        assert!(is_done, "{action:?}: {said}");
    }

    /// The jobs of this directory that have no row in the source run again if the operator keeps them.
    fn permit_orphans(&self) {
        let jobs = self.site.jobs(ENGINE);
        let held = jobs.held.iter().map(|(_, id, _)| *id);
        let released = jobs.released.iter().map(|(_, id)| *id);
        let mut known = self.jobs.lock().unwrap();
        for id in held.chain(released) {
            known.entry(id).and_modify(Job::want_again);
        }
    }
}

type Interrupt<'a> = dyn Fn(&mut Random, &mut Command) -> bool + 'a;

/// Neither the application nor the workers stop when a side comes back from its last copy, or when the source goes to another engine.
/// `interrupt`: runs a command and stops it at some moment, or not. True if it has succeeded.
pub fn run_with_restores<S: Shop>(site: &S, interrupt: &Interrupt<'_>) {
    let (seed, lives) = (
        environment("OUTBOX_SEED", 1),
        environment("OUTBOX_LIVES", 12),
    );
    site.open_shop();
    let section = section::<S>();
    let world = World {
        site,
        socket: site.data("engine.sock"),
        jobs: Mutex::default(),
        gone: Mutex::default(),
        closing: AtomicBool::new(false),
        over: AtomicBool::new(false),
    };
    let mut random = Random(seed as u64);
    let (mut what, mut decisions) = (BTreeMap::new(), 0);
    let serve = || site.start(&mut site.program(ENGINE, &section));
    std::thread::scope(|s| {
        let _stop = Stop(&world);
        let mut someone = || Random(random.next());
        let (application, operator) = (someone(), someone());
        let writers = [
            s.spawn(|| world.application(application)),
            s.spawn(|| world.operator(operator)),
        ];
        for worker in [(); 6].map(|()| someone()) {
            let world = &world;
            s.spawn(move || world.worker(worker));
        }
        let (mut has_copy, mut has_backup) = (false, false);
        for _ in 0..lives {
            let server = serve();
            for _ in 0..2 {
                sleep(milliseconds(&mut random, 300));
                match random.below(4) {
                    0 | 1 => {
                        site.back_up();
                        has_backup = true;
                    }
                    2 => {
                        // Its files are those of one moment, and its marker goes with them.
                        let _ = std::fs::remove_dir_all(site.data("copy"));
                        server.signal("-STOP");
                        site.copy(ENGINE, "copy");
                        server.signal("-CONT");
                        std::fs::write(site.data("copy").join("outbox/COPY"), "").unwrap();
                        has_copy = true;
                    }
                    _ => {}
                }
            }
            sleep(milliseconds(&mut random, 300));
            match random.one_in(2) {
                true => drop(server.stop()),
                false => drop(server),
            }
            // A worker that has received a job and was suspended does not run it any more.
            sleep(LEASE);
            world.verify_finished(&mut 0);

            let sides = match (has_copy, has_backup) {
                (true, true) => &[Restored::Engine, Restored::Source, Restored::Both][..],
                (true, false) => &[Restored::Engine],
                (false, true) => &[Restored::Source],
                (false, false) => &[],
            };
            let Some(side) = random.pick(sides).filter(|_| !random.one_in(4)) else {
                if random.one_in(2) {
                    // Another engine takes the source, from the directory of this one. The former copies are not of any use any more.
                    let _ = std::fs::remove_dir_all(site.data("former"));
                    std::fs::rename(site.data(ENGINE), site.data("former")).unwrap();
                    site.start(&mut site.program(ENGINE, "")).stop();
                    let (engine, former) = (site.control("engine_id"), site.data("former"));
                    let replace = ["--attach", "--replace", &engine, "--former-directory"];
                    let replace = [&replace[..], &[former.to_str().unwrap()]].concat();
                    world.command(&mut random, &replace, interrupt);
                    (has_copy, has_backup) = (false, false);
                    *what.entry("replaced".to_owned()).or_insert(0) += 1;
                }
                continue;
            };
            if side != Restored::Source {
                std::fs::remove_dir_all(site.data(ENGINE)).unwrap();
                site.copy("copy", ENGINE);
            }
            if side != Restored::Engine {
                let gone = site.go_back();
                world.gone.lock().unwrap().extend(gone);
            }
            if random.one_in(3) {
                // Whoever starts the server first: no job of the source starts.
                let runs = world.runs();
                let server = serve();
                let closed = match side {
                    Restored::Source => "a restore was declared in the source",
                    _ => "outbox/COPY is there",
                };
                server.says(closed);
                sleep(Duration::from_millis(50));
                server.stop();
                assert_eq!(world.runs(), runs);
            }
            let keep = random.one_in(2);
            if keep && side == Restored::Both {
                world.permit_orphans();
            }
            let restored = format!("{side:?}").to_lowercase();
            let orphans = if keep { "keep" } else { "drop" };
            let reconcile = ["--reconcile", &restored, "--jobs-without-row", orphans];
            world.command(&mut random, &reconcile, interrupt);
            *what.entry(restored).or_default() += 1;
        }
        world.closing.store(true, SeqCst);
        for writer in writers {
            writer.join().unwrap();
        }
        let server = serve();
        wait_for_all(
            "the end of every row",
            || world.runs(),
            || {
                let left = world.decide(&mut random);
                decisions += left;
                left == 0 && site.is_settled()
            },
        );
        world.verify_finished(&mut 0);
        world.over.store(true, SeqCst);
        server.stop();
    });
    println!("seed {seed}, {lives} lives: {what:?}, last decisions: {decisions}");
    assert!(site.says(&[]).contains("jobs held: 0, not ended: 0,"));
    world.account(true);
    site.confirmed("--release");
}
