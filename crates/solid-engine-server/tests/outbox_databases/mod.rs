//! What the tests of every database have in common: a source, the program that serves it, and those who use both.
pub mod campaign;
pub mod commands;
pub mod machines;
pub mod memory;
pub mod restores;
#[cfg(target_os = "linux")]
pub mod strace;

use crate::program_common::{content, finish, serve, stop, Running, Served};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::{ClaimedJob, ErrorCode, NackKind, PushRequest, Reservation};
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_storage::outbox::{Jobs, State, Stopped};
use std::collections::BTreeMap;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Directory of the engine that has the source.
pub const ENGINE: &str = "engine";
/// Channels of the source, and another one.
pub const MAILS: u16 = 5;
pub const BILLS: u16 = 6;
pub const DIRECT: u16 = 1;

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

/// A database with the tables of a source. The directories of the engines are next to its files.
pub trait Source: Sized + Sync {
    /// Its section in the configuration.
    const ORDERS: &'static str;
    /// Its table. Those of the control row and of the log have the same name, with an end.
    const TABLE: &'static str;

    /// The source is new, and there is no engine.
    fn empty(name: &str) -> Self;

    fn dir(&self) -> &Path;

    /// These lines of a configuration, if they say where the database is.
    fn located(&self, section: &str) -> String {
        section.into()
    }

    /// The program learns where the database is, unless its configuration says it.
    fn introduce(&self, program: &mut Command);

    /// Runs these statements for the owner of the database. Returns their rows, one by line, with `|` between the columns.
    fn sql(&self, text: &str) -> String;

    /// An identity, and the payload of a row, in a statement.
    fn identity(&self, name: &str) -> String;
    fn payload(&self, text: &str) -> String;

    /// The application commits these rows.
    fn insert(&self, columns: &str, rows: &str);

    /// Everything that the tables have.
    fn tables(&self) -> String;

    /// The application commits these rows of the channel `mails` together.
    fn insert_numbers(&self, from: usize, to: usize);

    /// How the database is saved. The first one is enough for most of the scenarios.
    type Backup: Copy + std::fmt::Debug + 'static;
    const BACKUPS: &'static [Self::Backup];

    /// What has to be there long before the moment to come back to.
    fn prepare(&self, backup: Self::Backup);
    fn take(&self, backup: Self::Backup);
    fn restore(&self, backup: Self::Backup);

    /// An operator says that the database was restored.
    fn declare(&self);

    /// The program of the engine when it does not reach its database.
    fn without_its_database(&self) -> Command;

    /// Commits this row, for a relay without anything to write. Its job is held in the engine, and its mark cannot be written until `then` is over.
    fn hold_the_next_row(&self, server: Server, row: usize, then: impl FnOnce(Server));

    /// A column of the control row.
    fn control(&self, column: &str) -> String {
        self.sql(&format!("SELECT {column} FROM {}_source", Self::TABLE))
    }

    /// State of the rows, with the reason of a refusal, in the order of their payloads.
    fn states(&self) -> String {
        let state = "CAST(state AS text) || coalesce(':' || refusal, '')";
        let states = format!("SELECT {state} FROM {} ORDER BY payload", Self::TABLE);
        self.sql(&states).replace('\n', " ")
    }

    /// No row is pending, and the source knows that all the jobs have ended.
    fn is_settled(&self) -> bool {
        let pending = format!("SELECT 1 FROM {} WHERE state IN (0, 5)", Self::TABLE);
        let settled = format!("finished >= last_mark AND NOT EXISTS ({pending})");
        self.control(&format!("CASE WHEN {settled} THEN 'yes' END")) == "yes"
    }

    /// An engine has used its directory.
    fn new(name: &str) -> Self {
        let site = Self::empty(name);
        site.start(&mut site.program(ENGINE, "")).stop();
        site
    }

    fn attached(name: &str) -> Self {
        let site = Self::new(name);
        site.confirmed("--attach");
        site
    }

    fn data(&self, directory: &str) -> PathBuf {
        self.dir().join(directory)
    }

    /// The program for one of the directories, with these lines more in its configuration.
    fn program(&self, directory: &str, more: &str) -> Command {
        let (data, file) = (self.data(directory), format!("{directory}.toml"));
        let more = self.located(more);
        let toml = format!(
            "[engine]\nshards = 2\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{0}.sock\"\n\
             [storage]\ndurability = \"strict\"\ndata_dir = \"{0}\"\n{more}",
            data.display()
        );
        let file = self.dir().join(file);
        std::fs::write(&file, toml).unwrap();
        let mut program = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        program.arg("--config").arg(file);
        self.introduce(&mut program);
        program
    }

    fn start(&self, program: &mut Command) -> Server {
        Server::from(serve(program))
    }

    fn serve(&self) -> Server {
        self.start(&mut self.program(ENGINE, Self::ORDERS))
    }

    /// The same, with this section, once the relay has nothing more to write: each opening has a mark of its own.
    fn serve_until_quiet(&self, section: &str) -> Server {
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
    fn command(&self, directory: &str, arguments: &[&str]) -> (Option<i32>, String) {
        let mut program = self.program(directory, Self::ORDERS);
        let (code, text) = finish(program.args(["--outbox", "orders"]).args(arguments));
        discreet(&text);
        (code, text)
    }

    /// What a command prints when it succeeds.
    fn says(&self, arguments: &[&str]) -> String {
        let (code, text) = self.command(ENGINE, arguments);
        assert_eq!(code, Some(0), "{text}");
        text
    }

    /// Gives a command with its confirmation.
    fn confirmed(&self, action: &str) -> String {
        self.says(&[action, "--confirm", &self.control("source_id")])
    }

    /// The command says why it refuses, and changes nothing.
    fn refused(&self, directory: &str, arguments: &[&str], why: &str) {
        let before = self.everything(directory);
        let (code, text) = self.command(directory, arguments);
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains(why), "{why}: {text}");
        assert!(self.everything(directory) == before, "{why}");
    }

    /// The program does not start with this section, and changes nothing.
    fn does_not_start(&self, directory: &str, more: &str, why: &str) {
        let before = self.everything(directory);
        let (code, text) = finish(&mut self.program(directory, more));
        discreet(&text);
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains(why), "{why}: {text}");
        assert!(self.everything(directory) == before, "{why}");
    }

    /// A directory, and the tables.
    fn everything(&self, directory: &str) -> (BTreeMap<PathBuf, Vec<u8>>, String) {
        (content(&self.data(directory)), self.tables())
    }

    /// The directory of an engine that is stopped. A program that another thread starts can have the lock of a former call until it runs.
    fn stopped(&self, directory: &str) -> Stopped {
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
    fn jobs(&self, directory: &str) -> Jobs {
        let channels = [MAILS, BILLS].map(ChannelRef::legacy).to_vec();
        let (mut jobs, older) = self.stopped(directory).jobs(&[channels]).unwrap();
        assert!(older.is_empty(), "{older:?}");
        jobs.remove(0)
    }

    /// Copies the directory of an engine.
    fn copy(&self, from: &str, to: &str) {
        copy(&self.data(from), &self.data(to));
    }

    /// What the file of the source says.
    fn file(&self) -> State {
        let source = number(&self.control("source_id"));
        let mut stopped = self.stopped(ENGINE);
        let file = stopped.directory().unwrap().file(source);
        file.unwrap().state().clone()
    }

    /// The file of the source does not announce anything any more, and has its link.
    fn file_is_final(&self) -> bool {
        let file = self.file();
        let announced = [file.next_mark, file.next_opening, file.command];
        announced == [0; 3] && file.link == number(&self.control("link"))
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
    pub fn runs(&self, site: &impl Source) -> Vec<String> {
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

/// Payloads of these rows.
pub fn numbers(from: usize, to: usize) -> Vec<String> {
    (from..=to).map(|n| format!("row {n:03}")).collect()
}

/// The next payloads of a channel, whatever their order.
pub fn run_all(client: &mut Worker, channel: u16, number: usize) -> Vec<String> {
    let mut payloads: Vec<String> = (0..number).map(|_| run(client, channel)).collect();
    payloads.sort_unstable();
    payloads
}

pub fn settled(site: &impl Source) {
    wait("a source without anything to do", || site.is_settled());
}

/// A worker gives this job up for good.
pub fn give_up(client: &mut Worker, job: &ClaimedJob) {
    let fail = Request::NackJob {
        reservation: reservation(job),
        kind: NackKind::Fail,
    };
    assert!(matches!(client.call(&fail), Ok(Response::Nack)));
}
