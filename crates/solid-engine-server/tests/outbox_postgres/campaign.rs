//! The server, PostgreSQL and the connection between them stop at any moment, while an application, an operator and workers go on. Then every row
//! is accounted for: what the database has committed says what had to run. In the second campaign, both sides also come back from copies, and the
//! source goes to other engines: nothing runs again without a decision, and every row that has lost its job waits for one.
use crate::proxy::{Fault, Proxy, FAR};
use crate::random::Random;
use crate::site::*;
use solid_engine_core::{now_ms, ClaimedJob, NackKind};
use solid_engine_outbox::reconcile::DECLARATION;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{ProtocolError, Request, Response};
use solid_engine_storage::outbox::name;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Mutex;
use std::thread::sleep;
use std::time::Duration;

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

struct World<'a> {
    site: &'a Site,
    socket: PathBuf,
    jobs: Mutex<BTreeMap<u128, Job>>,
    /// Rows that a restore of the database has taken away.
    gone: Mutex<BTreeSet<u128>>,
    /// Nobody writes in the source any more.
    closing: AtomicBool,
    over: AtomicBool,
}

/// Everybody stops after an error.
struct Stop<'a>(&'a World<'a>);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.closing.store(true, SeqCst);
            self.0.over.store(true, SeqCst);
        }
    }
}

fn milliseconds(random: &mut Random, limit: usize) -> Duration {
    Duration::from_millis(random.below(limit) as u64)
}

impl World<'_> {
    /// A transaction that lasts for `pause` seconds. The database does not count them, since its clock can jump. It may be away: its tables say what
    /// it has committed.
    fn transaction(&self, work: &str, pause: &str, end: &str) {
        let (work, pause) = (format!("BEGIN; {work}"), format!("\\! sleep {pause}"));
        let parts = ["-c", &work, "-c", &pause, "-c", end];
        let _ = self.site.0.psql(&parts);
    }

    /// Commits business data and rows together, or neither.
    fn application(&self, mut random: Random) {
        let _stop = Stop(self);
        while !self.closing.load(SeqCst) {
            // Some transactions last: their rows appear after more recent ones.
            let pause = random.pick(&["0", "0", "0", "0.05"]).unwrap();
            let end = random.pick(&["COMMIT", "COMMIT", "COMMIT", "ROLLBACK"]);
            let work = format!(
                "WITH o AS (
                   INSERT INTO app.orders SELECT gen_random_uuid(), random(), now() + interval '250 ms' * (random() * 1.2)::integer
                   FROM generate_series(1, {}) RETURNING *
                 )
                 INSERT INTO app.solid_engine_outbox (id, channel, partition_key, payload, max_attempts, run_at)
                 SELECT id, CASE WHEN kind < 0.02 THEN 'letters' WHEN kind < 0.5 THEN 'mails' ELSE 'bills' END,
                   CASE WHEN kind < 0.7 THEN ''::bytea ELSE substr(uuid_send(id), 1, 1) END,
                   convert_to(id || ' ' || ceil(extract(epoch FROM run_at) * 1000) || CASE WHEN kind > 0.98 THEN repeat(' ', 1000) ELSE '' END, 'UTF8'),
                   1000, run_at
                 FROM o",
                1 + random.below(30)
            );
            self.transaction(&work, pause, end.unwrap());
            sleep(milliseconds(&mut random, 40));
        }
    }

    /// Every row that waits for a decision gets one. Returns their number.
    fn decide(&self, random: &mut Random) -> usize {
        let table = "app.solid_engine_outbox";
        let select = format!("SELECT id FROM {table} WHERE state = 3 ORDER BY id");
        // The database can be away.
        let found = self.site.0.psql(&["-c", &select]).unwrap_or_default();
        let (again, never): (Vec<&str>, Vec<&str>) = found.lines().partition(|_| random.one_in(2));
        let mut jobs = self.jobs.lock().unwrap();
        for id in &again {
            jobs.entry(number(id)).and_modify(Job::want_again);
        }
        drop(jobs);
        let decide = |state: u8, ids: &[&str]| {
            let row = format!("state = 3 AND id = ANY ('{{{}}}')", ids.join(","));
            format!("UPDATE {table} SET state = {state} WHERE {row}")
        };
        let _ = self
            .site
            .0
            .psql(&["-c", &decide(5, &again), "-c", &decide(4, &never)]);
        found.lines().count()
    }

    /// Does not want some of the pending rows any more, and sometimes changes its mind. Nobody else has them meanwhile.
    fn operator(&self, mut random: Random) {
        let _stop = Stop(self);
        while !self.closing.load(SeqCst) {
            self.decide(&mut random);
            let table = "app.solid_engine_outbox";
            let some = format!("SELECT id FROM {table} WHERE state = 0 ORDER BY random() LIMIT 2");
            let end = random.pick(&["COMMIT", "ROLLBACK"]).unwrap();
            let work = format!("UPDATE {table} SET state = 4 WHERE state = 0 AND id IN ({some})");
            self.transaction(&work, "0.03", end);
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
        let text = "SELECT finished, coalesce(string_agg(r.id::text, ' '), '') FROM app.solid_engine_outbox_source
            LEFT JOIN app.solid_engine_outbox r ON r.state IN (1, 6) AND mark <= finished AND mark >";
        let found = self.site.0.sql(&format!("{text} {known} GROUP BY 1"));
        let (finished, ids) = found.split_once('|').unwrap();
        let jobs = self.jobs.lock().unwrap();
        for id in ids.split_whitespace() {
            let job = jobs.get(&number(id));
            let ended = job.is_some_and(|j| j.acked || j.failed);
            assert!(ended, "{finished} is finished, {id}: {job:?}");
        }
        *known = finished.parse().unwrap();
    }

    /// Every row that was committed has run, unless it could not or an operator did not want it, and nothing else has.
    fn account(self, is_restored: bool) {
        let (mut jobs, gone) = (self.jobs.into_inner(), self.gone.into_inner().unwrap());
        let jobs = jobs.as_mut().unwrap();
        let rows = self.site.0.sql(
            "SELECT id, CASE WHEN kind < 0.02 THEN 4 WHEN kind > 0.98 THEN 2 ELSE 0 END, state, coalesce(refusal, 0)
             FROM app.orders FULL JOIN app.solid_engine_outbox USING (id)",
        );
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
fn left(site: &Site, ends: &mut BTreeMap<&'static str, usize>) {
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

fn environment(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// The database and the engine on machines of their own, if there is a program for it: qualification/outbox_machines.sh.
struct Machines<'a> {
    site: &'a Site,
    program: String,
    port: u16,
    /// Directory of the files that an investigation needs, with OUTBOX_KEEP: those of every refusal, and everything after a failure.
    kept: Option<PathBuf>,
}

/// Ends of journals that were cut.
#[derive(Debug, Default)]
struct Repairs {
    damaged_by_the_campaign: usize,
    damaged_by_a_power_cut: usize,
}

const DISKS: [&str; 2] = ["data", ENGINE];

impl<'a> Machines<'a> {
    fn install(site: &'a Site) -> Option<Self> {
        let program = std::env::var("OUTBOX_MACHINES").ok()?;
        let port = site.0.certificates();
        let machines = Self {
            site,
            program,
            port,
            kept: std::env::var_os("OUTBOX_KEEP").map(PathBuf::from),
        };
        site.0.crash();
        machines.run("install", &site.0.dir.display().to_string(), &DISKS);
        site.0.up("");
        site.0.up_on(port, Some("good"), "");
        Some(machines)
    }

    fn run(&self, action: &str, place: &str, more: &[&str]) {
        let mut program = std::process::Command::new(&self.program);
        let done = program.args([action, place]).args(more).status().unwrap();
        assert!(done.success(), "{action} {more:?}");
    }

    /// These disks only have what they had received. Nobody uses them.
    fn cut(&self, disks: &[&str]) {
        self.run("cut", &self.site.0.dir.display().to_string(), disks);
    }

    /// Copies these directories in the one of OUTBOX_KEEP, with what was seen.
    fn keep(&self, name: &str, directories: &[&str], seen: &str) {
        let Some(kept) = &self.kept else { return };
        let to = kept.join(name);
        std::fs::create_dir_all(&to).unwrap();
        std::fs::write(to.join("seen.txt"), seen).unwrap();
        for directory in directories {
            copy(&self.site.data(directory), &to.join(directory));
        }
    }

    /// Its disk was writing records that nobody had confirmed, sometimes: the engine refuses such an end of a journal, and does not repair it. This is
    /// what docs/DURABILITY.md tells the operator to do.
    fn repair(&self, random: &mut Random, repairs: &mut Repairs) {
        let segments = |shard: &str| {
            let dir = self.site.data(ENGINE).join(shard);
            let files = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().path());
            let is_segment = |f: &PathBuf| f.extension().is_some_and(|e| e == "log");
            let mut segments: Vec<PathBuf> = files.filter(is_segment).collect();
            segments.sort();
            segments
        };
        let open = |file: &PathBuf| std::fs::OpenOptions::new().append(true).open(file).unwrap();
        let damaged = random.one_in(3).then(|| {
            // The file system has kept the size of the file, not its content.
            let shard = random.pick(&["shard-0", "shard-1"]).unwrap();
            let last = segments(shard).pop().unwrap();
            let length = last.metadata().unwrap().len();
            let zeros = vec![0; 100 + random.below(9000)];
            open(&last).write_all(&zeros).unwrap();
            (shard, length)
        });
        let mut cut = 0;
        while let Err(why) = self.site.stopped(ENGINE).jobs(&[]) {
            // shard 1: storage corruption: wal-00000000000000000001.log: checksum mismatch at offset 312584
            let parts: Vec<&str> = why.split(": ").collect();
            let [shard, "storage corruption", segment, damage] = parts[..] else {
                panic!("{why}");
            };
            let shard = shard.replace(' ', "-");
            let offset = damage.split_once("at offset ").expect(&why).1;
            let offset: u64 = offset.split(' ').next().unwrap().parse().unwrap();
            let last = segments(&shard).pop().unwrap();
            assert!(last.ends_with(segment), "not the last one: {why}");
            if damaged.is_some_and(|(name, length)| name == shard && offset >= length) {
                repairs.damaged_by_the_campaign += 1;
            } else {
                repairs.damaged_by_a_power_cut += 1;
                let name = format!("refusal-{}", repairs.damaged_by_a_power_cut);
                self.keep(&name, &[ENGINE], &why);
            }
            open(&last).set_len(offset).unwrap();
            cut += 1;
            assert!(cut <= 2, "{why}");
        }
    }

    /// What the network loses: `all`, `answers` of the database, `some`, `none`.
    fn lose(&self, what: &str) {
        self.run("network", &self.port.to_string(), &[what]);
    }

    /// The program goes through the network.
    fn far(&self, section: &str) -> std::process::Command {
        let ca = self.site.0.dir.join("ca.pem");
        let encrypted = format!("schema = \"app\"\ntls_ca = \"{}\"", ca.display());
        let section = section.replace("schema = \"app\"", &encrypted);
        let mut program = self.site.program(ENGINE, &section);
        let address = format!(
            "host=db.example.com hostaddr=127.0.0.1 port={} user=relay dbname=postgres password=secret",
            self.port
        );
        program.env("ORDERS_URL", address);
        program
    }

    /// One of the ends that a machine can have.
    fn end(&self, random: &mut Random, section: &str, repairs: &mut Repairs) -> &'static str {
        let site = self.site;
        let server = site.start(&mut self.far(section));
        sleep(milliseconds(random, 600));
        match random.below(6) {
            0 => {
                site.0.crash();
                self.cut(&["data"]);
                let server = random.one_in(2).then_some(server);
                self.up();
                sleep(milliseconds(random, 400));
                drop(server);
                "killed around a power cut of the database"
            }
            1 => {
                drop(server);
                self.cut(&[ENGINE]);
                self.repair(random, repairs);
                "power cut of the engine"
            }
            2 => {
                drop(server);
                site.0.crash();
                self.cut(&DISKS);
                self.repair(random, repairs);
                self.up();
                "power cut of both"
            }
            _ => {
                let lost = random.pick(&["all", "answers", "some"]).unwrap();
                self.lose(lost);
                // Longer than the time that both sides wait for an answer, sometimes.
                let long = Duration::from_secs(if random.one_in(6) { 35 } else { 0 });
                sleep(long + milliseconds(random, 1500));
                let server = random.one_in(2).then_some(server);
                self.lose("none");
                sleep(milliseconds(random, 1500));
                drop(server);
                "killed around a silence of the network"
            }
        }
    }

    fn up(&self) {
        let options = self.site.0.listening(self.port, Some("good"));
        self.site.0.up(&options);
    }
}

impl Drop for Machines<'_> {
    fn drop(&mut self) {
        self.lose("none");
        // It may be away already, after an error.
        let _ = std::process::Command::new(self.site.0.bin.join("pg_ctl"))
            .args(["-m", "immediate", "stop", "-D"])
            .arg(self.site.data("data"))
            .status();
        if std::thread::panicking() {
            self.keep("failure", &DISKS, "see the output of the test");
        }
        self.run("remove", &self.site.0.dir.display().to_string(), &DISKS);
    }
}

pub fn run() {
    let (seed, lives) = (
        environment("OUTBOX_SEED", 1),
        environment("OUTBOX_LIVES", 15),
    );
    let site = Site::attached("lives");
    let machines = Machines::install(&site);
    let up = || {
        machines
            .as_ref()
            .map_or_else(|| site.0.up(""), Machines::up)
    };
    let orders = "CREATE TABLE app.orders (id uuid PRIMARY KEY, kind float8, run_at timestamptz)";
    site.0.sql(orders);
    let proxy = Proxy::start(&site);
    // The traces of the jobs go away at once: nothing but the marks prevents a second admission. A job whose lease expires does not wait longer
    // each time: the last ones would hold back the end of the campaign.
    let section = format!(
        "[jobs]\ncompleted_retention_ms = 100\ndead_retention_ms = 100\n[jobs.retry]\nmax_delay_ms = 100\n[limits]\nmax_payload_bytes = 500\n{ORDERS}"
    );
    let world = World {
        site: &site,
        socket: site.data("engine.sock"),
        jobs: Mutex::default(),
        gone: Mutex::default(),
        closing: AtomicBool::new(false),
        over: AtomicBool::new(false),
    };
    let mut random = Random(seed as u64);
    let (mut ends, mut finished, mut repairs) = (BTreeMap::new(), 0, Repairs::default());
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
            let mut program = site.program(ENGINE, &section);
            let message = 1 + random.below(100);
            let ends_alone = machines.is_none() || random.one_in(2);
            let end = match random.below(10) {
                _ if !ends_alone => {
                    machines
                        .as_ref()
                        .unwrap()
                        .end(&mut random, &section, &mut repairs)
                }
                0 => {
                    let mut child = program.stderr(Stdio::null()).spawn().unwrap();
                    sleep(milliseconds(&mut random, 80));
                    child.kill().unwrap();
                    child.wait().unwrap();
                    "killed during its start"
                }
                1..=4 => {
                    proxy.between(&mut program, Fault::Kill, message);
                    let mut server = site.start(&mut program);
                    proxy.watch(server.running.0.id());
                    wait("the death of the server", || {
                        server.running.0.try_wait().unwrap().is_some()
                    });
                    "killed at a message"
                }
                5 | 6 => {
                    proxy.between(&mut program, Fault::Cut, message);
                    let server = site.start(&mut program);
                    sleep(milliseconds(&mut random, 600));
                    drop(server);
                    "killed after a cut"
                }
                7 => {
                    let server = site.start(&mut program);
                    sleep(milliseconds(&mut random, 200));
                    site.0.crash();
                    let survives = random.one_in(2);
                    let server = survives.then_some(server);
                    up();
                    sleep(milliseconds(&mut random, 400));
                    drop(server);
                    "killed around a crash of the database"
                }
                8 => {
                    let server = site.start(&mut program);
                    sleep(milliseconds(&mut random, 400));
                    server.stop();
                    "stopped"
                }
                _ => {
                    let server = site.start(&mut program);
                    sleep(milliseconds(&mut random, 400));
                    drop(server);
                    "killed at a moment"
                }
            };
            *ends.entry(end).or_default() += 1;
            left(&site, &mut ends);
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
    println!("seed {seed}, {lives} lives: {ends:?}, ends of journals that were cut: {repairs:?}");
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

const TABLES: [&str; 4] = [
    "orders",
    "solid_engine_outbox_source",
    "solid_engine_outbox",
    "solid_engine_outbox_log",
];

impl World<'_> {
    /// A backup of the database, of one moment.
    fn back_up(&self) {
        let save = TABLES.map(|t| format!("CREATE TABLE saved.{t} AS TABLE app.{t}"));
        self.site.0.sql(&format!(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; DROP SCHEMA IF EXISTS saved CASCADE; CREATE SCHEMA saved; {}; COMMIT",
            save.join("; ")
        ));
    }

    /// The database goes back to its backup. The operator says it before any server starts.
    fn restore_source(&self) {
        let tables = TABLES.map(|t| format!("app.{t}")).join(", ");
        let rows = |schema| format!("SELECT id FROM {schema}.solid_engine_outbox");
        let gone = format!("{} EXCEPT {}", rows("app"), rows("saved"));
        let back = TABLES.map(|t| format!("INSERT INTO app.{t} SELECT * FROM saved.{t}"));
        let gone = self.site.0.sql(&format!(
            "BEGIN; LOCK TABLE {tables}; {gone}; TRUNCATE {tables}; {}; SET search_path = app; {DECLARATION}; COMMIT",
            back.join("; ")
        ));
        self.gone.lock().unwrap().extend(gone.lines().map(number));
    }

    /// Gives a command that is interrupted once or twice before it succeeds.
    fn command(&self, proxy: &Proxy, random: &mut Random, action: &[&str]) {
        let source = self.site.control("source_id");
        let run = |fault, message| {
            let mut program = self.site.program(ENGINE, ORDERS);
            program.args(["--outbox", "orders"]).args(action);
            proxy.between(program.args(["--confirm", &source]), fault, message);
            let program = program.stdout(Stdio::piped()).stderr(Stdio::piped());
            let program = program.spawn().unwrap();
            proxy.watch(program.id());
            let ended = program.wait_with_output().unwrap();
            let said = [ended.stdout, ended.stderr].concat();
            (ended.status.success(), String::from_utf8(said).unwrap())
        };
        for _ in 0..random.below(3) {
            let fault = random.pick(&[Fault::Kill, Fault::Cut]).unwrap();
            if run(fault, 40 + random.below(40)).0 {
                return;
            }
        }
        // The database can refuse a command whose rows another session changes too (40P01, deadlock). Nothing is done, and it is given again.
        let (is_done, said) = loop {
            let (is_done, said) = run(Fault::Cut, FAR);
            if !said.contains("refused (SQLSTATE 40P01)") {
                break (is_done, said);
            }
        };
        // The last write of an interrupted command can be the last one of all.
        let already = ["have the same history", "already belongs to this engine"];
        let is_done = is_done || already.iter().any(|a| said.contains(a));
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

/// Neither the application nor the workers stop when a side comes back from its last copy, or when the source goes to another engine.
pub fn run_with_restores() {
    let (seed, lives) = (
        environment("OUTBOX_SEED", 1),
        environment("OUTBOX_LIVES", 12),
    );
    let site = Site::attached("copies");
    let orders = "CREATE TABLE app.orders (id uuid PRIMARY KEY, kind float8, run_at timestamptz)";
    site.0.sql(orders);
    let proxy = Proxy::start(&site);
    let section = format!(
        "[jobs]\ncompleted_retention_ms = 100\ndead_retention_ms = 100\n[jobs.retry]\nmax_delay_ms = 100\n[limits]\nmax_payload_bytes = 500\n{ORDERS}"
    );
    let world = World {
        site: &site,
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
                        world.back_up();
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
                    world.command(&proxy, &mut random, &replace);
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
                world.restore_source();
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
            world.command(&proxy, &mut random, &reconcile);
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
