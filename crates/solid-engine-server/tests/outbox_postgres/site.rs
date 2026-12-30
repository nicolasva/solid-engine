//! A PostgreSQL server with a source, the program that serves it, and those who use both.
use crate::cluster::Cluster;
use crate::program_common::{content, finish, serve, stop, Running, Served};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_storage::outbox::{Jobs, State, Stopped};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Directory of the engine that has the source.
pub const ENGINE: &str = "engine";
/// Channels of the source, and another one.
pub const MAILS: u16 = 5;
pub const BILLS: u16 = 6;
pub const DIRECT: u16 = 1;

/// Its section in the configuration.
pub const ORDERS: &str = "
[outbox]
checkpoint_ms = 100
[[outbox.sources]]
name = \"orders\"
kind = \"postgresql\"
url_env = \"ORDERS_URL\"
schema = \"app\"
channels = { mails = 5, bills = 6 }
poll_ms = 10
";

/// The program never prints the address of a database nor the content of a row.
pub fn discreet(text: &str) {
    for secret in ["secret", "user=", "confidential"] {
        assert!(!text.contains(secret), "{secret}: {text}");
    }
}

/// Waits for something that must happen.
pub fn wait(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Waits for the end of a long work, whatever the speed of the computer: it only fails when nothing more is done. `runs`: what is done.
pub fn wait_for_all(what: &str, runs: impl Fn() -> usize, mut over: impl FnMut() -> bool) {
    while !over() {
        let before = runs();
        wait(what, || over() || runs() > before);
    }
}

/// Those who use the engine.
pub type Worker = Client<TcpStream>;

/// The directories of the engines are next to the files of the server.
pub struct Site(pub Cluster);

impl Site {
    /// The source is new, and there is no engine.
    pub fn empty(name: &str) -> Self {
        let site = Self(Cluster::start(name));
        site.0.source("app", false);
        site
    }

    /// An engine has used its directory.
    pub fn new(name: &str) -> Self {
        let site = Self::empty(name);
        site.start(&mut site.program(ENGINE, "")).stop();
        site
    }

    pub fn attached(name: &str) -> Self {
        let site = Self::new(name);
        site.confirmed("--attach");
        site
    }

    pub fn data(&self, directory: &str) -> PathBuf {
        self.0.dir.join(directory)
    }

    /// The program for one of the directories, with these lines more in its configuration.
    pub fn program(&self, directory: &str, more: &str) -> Command {
        let (data, file) = (self.data(directory), format!("{directory}.toml"));
        let toml = format!(
            "[engine]\nshards = 2\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{0}.sock\"\n\
             [storage]\ndurability = \"strict\"\ndata_dir = \"{0}\"\n{more}",
            data.display()
        );
        let file = self.0.dir.join(file);
        std::fs::write(&file, toml).unwrap();
        let mut program = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        program.arg("--config").arg(file);
        program.env("ORDERS_URL", self.0.url("relay"));
        program
    }

    pub fn start(&self, program: &mut Command) -> Server {
        Server::from(serve(program))
    }

    pub fn serve(&self) -> Server {
        self.start(&mut self.program(ENGINE, ORDERS))
    }

    /// The same, with this section, once the relay has nothing more to write: each opening has a mark of its own.
    pub fn serve_until_quiet(&self, section: &str) -> Server {
        let before = self.control("marks");
        let server = self.start(&mut self.program(ENGINE, section));
        wait("the mark of an opening", || self.control("marks") != before);
        // What it has found can need another one. The relay reads its source every 10 ms.
        let (mut link, mut since) = (self.control("link"), Instant::now());
        wait("a relay without anything to write", || {
            let now = self.control("link");
            if now != link {
                (link, since) = (now, Instant::now());
            }
            since.elapsed() > Duration::from_millis(500)
        });
        server
    }

    /// Runs a command for the source to its end.
    pub fn command(&self, directory: &str, arguments: &[&str]) -> (Option<i32>, String) {
        let mut program = self.program(directory, ORDERS);
        let (code, text) = finish(program.args(["--outbox", "orders"]).args(arguments));
        discreet(&text);
        (code, text)
    }

    /// What a command prints when it succeeds.
    pub fn says(&self, arguments: &[&str]) -> String {
        let (code, text) = self.command(ENGINE, arguments);
        assert_eq!(code, Some(0), "{text}");
        text
    }

    /// Gives a command with its confirmation.
    pub fn confirmed(&self, action: &str) -> String {
        self.says(&[action, "--confirm", &self.control("source_id")])
    }

    /// The command says why it refuses, and changes nothing.
    pub fn refused(&self, directory: &str, arguments: &[&str], why: &str) {
        let before = self.everything(directory);
        let (code, text) = self.command(directory, arguments);
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains(why), "{why}: {text}");
        assert!(self.everything(directory) == before, "{why}");
    }

    /// The program does not start with this section, and changes nothing.
    pub fn does_not_start(&self, directory: &str, more: &str, why: &str) {
        let before = self.everything(directory);
        let (code, text) = finish(&mut self.program(directory, more));
        discreet(&text);
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains(why), "{why}: {text}");
        assert!(self.everything(directory) == before, "{why}");
    }

    /// A directory, and the tables.
    pub fn everything(&self, directory: &str) -> (BTreeMap<PathBuf, Vec<u8>>, String) {
        (content(&self.data(directory)), self.tables())
    }

    pub fn tables(&self) -> String {
        let tables = ["_source", "", "_log"];
        let lines = tables.map(|t| format!("SELECT t::text FROM app.solid_engine_outbox{t} t"));
        self.0.sql(&(lines.join(" UNION ALL ") + " ORDER BY 1"))
    }

    /// A column of the control row.
    pub fn control(&self, column: &str) -> String {
        let text = format!("SELECT {column} FROM app.solid_engine_outbox_source");
        self.0.sql(&text)
    }

    /// The application commits these rows.
    pub fn insert(&self, columns: &str, rows: &str) {
        let table = "app.solid_engine_outbox";
        self.0.sql(&format!(
            "SET ROLE application; INSERT INTO {table} ({columns}) {rows}"
        ));
    }

    /// State of the rows, with the reason of a refusal, in the order of their payloads.
    pub fn states(&self) -> String {
        let state = "state || coalesce(':' || refusal, '')";
        self.0.sql(&format!(
            "SELECT string_agg({state}, ' ' ORDER BY payload) FROM app.solid_engine_outbox"
        ))
    }

    /// No row is pending, and the source knows that all the jobs have ended.
    pub fn is_settled(&self) -> bool {
        let pending = "SELECT FROM app.solid_engine_outbox WHERE state IN (0, 5)";
        self.control(&format!("finished >= last_mark AND NOT EXISTS ({pending})")) == "t"
    }

    /// The directory of an engine that is stopped. A program that another thread starts can have the lock of a former call until it runs.
    pub fn stopped(&self, directory: &str) -> Stopped {
        let mut cfg = Config::default();
        cfg.engine.shards = 2;
        cfg.storage.durability = Durability::Strict;
        let (cfg, end) = (Arc::new(cfg), Instant::now() + Duration::from_secs(10));
        loop {
            match Stopped::open(&self.data(directory), &cfg) {
                Err(why) if why.contains("is locked") && Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                opened => return opened.unwrap(),
            }
        }
    }

    /// Its jobs in this directory.
    pub fn jobs(&self, directory: &str) -> Jobs {
        let channels = [MAILS, BILLS].map(ChannelRef::legacy).to_vec();
        let (mut jobs, older) = self.stopped(directory).jobs(&[channels]).unwrap();
        assert!(older.is_empty(), "{older:?}");
        jobs.remove(0)
    }

    /// Copies the directory of an engine.
    pub fn copy(&self, from: &str, to: &str) {
        copy(&self.data(from), &self.data(to));
    }

    /// What the file of the source says.
    pub fn file(&self) -> State {
        let source = number(&self.control("source_id"));
        let mut stopped = self.stopped(ENGINE);
        let file = stopped.directory().unwrap().file(source);
        file.unwrap().state().clone()
    }

    /// The file of the source does not announce anything any more, and has its link.
    pub fn file_is_final(&self) -> bool {
        let file = self.file();
        let announced = [file.next_mark, file.next_opening, file.command];
        announced == [0; 3] && file.link == number(&self.control("link"))
    }

    /// Waits until the relay waits for a lock of another session, in a statement that begins so.
    pub fn waits_in(&self, statement: &str) {
        let waiting = "usename = 'relay' AND wait_event_type = 'Lock'";
        let waiting = format!("SELECT query FROM pg_stat_activity WHERE {waiting}");
        wait(statement, || self.0.sql(&waiting).starts_with(statement));
    }

    /// Process of the session that has the lock of the source.
    pub fn backend(&self) -> u32 {
        let lock = "SELECT pid FROM pg_locks WHERE locktype = 'advisory'";
        self.0.sql(lock).parse().unwrap()
    }

    /// Ends the session of the relay, like a failure of the network.
    pub fn disconnect(&self) {
        let end = format!("SELECT pg_terminate_backend({}, 5000)", self.backend());
        assert_eq!(self.0.sql(&end), "t");
    }
}

pub struct Server {
    pub running: Running,
    pub addr: String,
    pub printed: Arc<Mutex<String>>,
}

impl From<Served> for Server {
    fn from((running, addr, printed): Served) -> Self {
        Self {
            running,
            addr,
            printed,
        }
    }
}

impl Server {
    pub fn client(&self) -> Worker {
        Worker::connect_tcp(&self.addr).unwrap()
    }

    /// Waits until it prints a line that begins so, about its source.
    pub fn says(&self, what: &str) {
        let line = format!("source orders: {what}");
        let says = || self.printed.lock().unwrap().contains(&line);
        let end = Instant::now() + Duration::from_secs(60);
        while !says() {
            let printed = self.printed.lock().unwrap();
            assert!(Instant::now() < end, "{line}: {printed}");
            drop(printed);
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Waits until its relay is open.
    pub fn opens(&self) {
        self.says("open\n");
    }

    pub fn signal(&self, name: &str) {
        signal(self.running.0.id(), name);
    }

    /// Runs what a source that has just opened still has to run, to its end. Returns the payloads, in order.
    pub fn runs(&self, site: &Site) -> Vec<String> {
        self.opens();
        let (mut client, mut payloads) = (self.client(), Vec::new());
        loop {
            // Asked first: a job that comes later has a row that is not settled yet.
            let is_over = site.is_settled();
            match claim(&mut client, MAILS, 0) {
                Some(job) => {
                    ack(&mut client, &job);
                    payloads.push(String::from_utf8(job.payload).unwrap());
                }
                None if is_over => break,
                None => std::thread::sleep(Duration::from_millis(5)),
            }
        }
        payloads.sort_unstable();
        payloads
    }

    /// Orderly stop. Returns all that it has printed.
    pub fn stop(self) -> String {
        stop(self.running);
        // The one who reads its lines can end a little later.
        wait("last line", || Arc::strong_count(&self.printed) == 1);
        let text = self.printed.lock().unwrap().clone();
        discreet(&text);
        text
    }
}

pub fn copy(from: &Path, to: &Path) {
    let copied = Command::new("cp").arg("-R").args([from, to]).status();
    assert!(copied.unwrap().success());
}

/// An identity, as the database writes it.
pub fn number(name: &str) -> u128 {
    u128::from_str_radix(&name.replace('-', ""), 16).unwrap()
}

pub fn signal(process: u32, name: &str) {
    let done = Command::new("kill")
        .args([name, &process.to_string()])
        .status();
    assert!(done.unwrap().success());
}

/// The next job of a channel, if there is one in time.
pub fn claim(client: &mut Worker, channel_id: u16, wait_ms: u32) -> Option<ClaimedJob> {
    let claim = Request::ClaimNextJob {
        channel_id,
        lease_ms: 60_000,
        wait_ms,
    };
    let mut found = None;
    wait("an answer of the shards", || {
        match client.call(&claim).unwrap() {
            Response::Claim(job) => found = Some(job),
            // A shard that writes for more than 100 ms is not asked: it may have a job.
            Response::Error(error) if error.code == ErrorCode::Overloaded => {}
            other => panic!("{other:?}"),
        }
        found.is_some()
    });
    found.unwrap()
}

pub fn reservation(job: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: job.job_id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    }
}

/// Runs the next job of a channel. Returns its payload.
pub fn run(client: &mut Worker, channel: u16) -> String {
    let job = claim(client, channel, 40_000).expect("a job");
    ack(client, &job);
    String::from_utf8(job.payload).unwrap()
}

pub fn ack(client: &mut Worker, job: &ClaimedJob) {
    let done = client.call(&Request::AckJob(reservation(job))).unwrap();
    assert!(matches!(done, Response::Ack), "{done:?}");
}

pub fn push(client: &mut Worker, channel_id: u16, job_id: u128) -> Response {
    let push = PushRequest {
        job_id,
        channel_id,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: b"direct".into(),
    };
    client.call(&Request::PushJob(push)).unwrap()
}

/// A session of the administrator, which stays open.
pub struct Psql(Child);

impl Psql {
    pub fn open(site: &Site) -> Self {
        let psql = Command::new(site.0.bin.join("psql"))
            .env_clear()
            .args(["-X", "-q", "-A", "-t", "-U", "admin", "-h"])
            .arg(&site.0.dir)
            .arg("postgres")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn();
        Self(psql.unwrap())
    }

    /// Runs these statements to their end.
    pub fn run(&mut self, text: &str) {
        writeln!(self.0.stdin.as_mut().unwrap(), "{text};\n\\echo done").unwrap();
        let mut end = [0; 5];
        while end != *b"done\n" {
            end.rotate_left(1);
            let stdout = self.0.stdout.as_mut().unwrap();
            stdout.read_exact(&mut end[4..]).unwrap();
        }
    }
}

/// Killed, like an application whose machine stops.
impl Drop for Psql {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
