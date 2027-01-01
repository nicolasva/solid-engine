//! The server and the application stop at any moment, and both use the same file: see the campaigns of every database.
//!
//! On Linux, `OUTBOX_STRACE=1` also kills the server at a chosen call to the system, and `OUTBOX_MACHINES=<qualification/outbox_machines.sh>` cuts
//! the power of its machine.
use crate::outbox_databases::campaign::{self, *};
use crate::outbox_databases::machines::{Machines, Repairs};
use crate::program_common::{alone, try_serve};
use crate::random::Random;
use crate::site::*;
use rusqlite::Connection;
use solid_engine_core::now_ms;
use solid_engine_outbox::sqlite::DECLARATION;
use solid_engine_storage::outbox::{name, random as random_id};
use std::collections::BTreeSet;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::thread::sleep;
use std::time::Duration;

/// Work of an application that has its own process, and its end.
const WORK: &str = "OUTBOX_APPLICATION";
/// The same machine has both, and its power cut is the one of both.
const DISKS: [&str; 2] = ["app", ENGINE];

fn transact(site: &Site, work: &str, pause: Duration, end: &str) {
    let (_works, connection) = site.connect();
    let begin = format!("BEGIN IMMEDIATE; {work}");
    connection.execute_batch(&begin).unwrap();
    sleep(pause);
    connection.execute_batch(end).unwrap();
}

/// Not a test: the process that `transaction` starts, and sometimes kills.
#[test]
#[ignore = "started by the campaigns"]
fn application() {
    let Ok(work) = std::env::var(WORK) else {
        return;
    };
    let [file, work, pause, end] = work.split('\n').collect::<Vec<_>>()[..] else {
        panic!("{work}");
    };
    let connection = connect(file.as_ref());
    let begin = format!("BEGIN IMMEDIATE; {work}");
    connection.execute_batch(&begin).unwrap();
    sleep(Duration::from_secs_f64(pause.parse().unwrap()));
    connection.execute_batch(end).unwrap();
}

impl Shop for Site {
    const SHOP: &'static str = "orders";

    fn open_shop(&self) {
        self.sql("CREATE TABLE orders (id BLOB PRIMARY KEY, kind REAL) STRICT");
    }

    fn attempt(&self, statements: &[&str]) -> Result<String, String> {
        self.try_sql(&statements.join("; "))
    }

    /// One time out of eight, in a process that is killed at some moment, its commit included.
    fn transaction(&self, work: &str, pause: &str, end: &str) {
        static NUMBER: AtomicU64 = AtomicU64::new(1);
        let number = NUMBER.fetch_add(1, SeqCst);
        if !number.is_multiple_of(8) {
            let pause = Duration::from_secs_f64(pause.parse().unwrap());
            return transact(self, work, pause, end);
        }
        let (works, connection) = self.connect();
        // The last one who leaves the file cleans it: it must not always be this process.
        drop(connection);
        let all = [&self.path().display().to_string(), work, pause, end].join("\n");
        let mut process = Command::new(std::env::current_exe().unwrap());
        process.args(["--exact", "--ignored", "campaign::application"]);
        let process = process.env(WORK, all).stdout(Stdio::null()).spawn();
        let mut process = process.unwrap();
        sleep(Duration::from_millis(Random(number).below(120) as u64));
        process.kill().unwrap();
        process.wait().unwrap();
        drop(works);
    }

    fn new_orders(&self, number: usize) -> String {
        let mut random = Random(random_id().unwrap() as u64);
        let (mut orders, mut rows) = (Vec::new(), Vec::new());
        for _ in 0..number {
            let id = random_id().unwrap();
            let kind = random.below(1_000_000) as f64 / 1e6;
            let channel = match kind {
                ..0.02 => "letters",
                ..0.5 => "mails",
                _ => "bills",
            };
            let key = if kind < 0.7 { 0 } else { 1 };
            let end = if kind > 0.98 {
                " ".repeat(1000)
            } else {
                "".into()
            };
            let run_at = now_ms() + if random.one_in(3) { 250 } else { 0 };
            let payload = bytes(&format!("{} {run_at}{end}", name(id)));
            orders.push(format!("(x'{id:032x}', {kind:?})"));
            rows.push(format!(
                "(x'{id:032x}', '{channel}', substr(x'{id:032x}', 1, {key}), {payload}, 1000, {run_at} * 1000)"
            ));
        }
        let columns = "id, channel, partition_key, payload, max_attempts, run_at";
        format!(
            "INSERT INTO orders VALUES {}; INSERT INTO solid_engine_outbox ({columns}) VALUES {}",
            orders.join(", "),
            rows.join(", ")
        )
    }

    fn back_up(&self) {
        let _ = std::fs::remove_file(self.data("backup"));
        self.take(Backup::Vacuum);
    }

    fn go_back(&self) -> Vec<u128> {
        // The backup can be used again.
        copy(&self.data("backup"), &self.data("restored"));
        let ids = |connection: &Connection| {
            let ids = run_sql(connection, "SELECT id FROM solid_engine_outbox").unwrap();
            ids.lines().map(number).collect::<BTreeSet<u128>>()
        };
        let _stopped = self.stopped.write().unwrap();
        let before = ids(&connect(&self.path()));
        self.swap(&self.data("restored"));
        let connection = connect(&self.path());
        let declared = format!("PRAGMA journal_mode = WAL; {DECLARATION}");
        connection.execute_batch(&declared).unwrap();
        before.difference(&ids(&connection)).copied().collect()
    }
}

/// The server is killed when it asks the system for one of its next changes, in its own files or in the one of the application.
fn strike(site: &Site, random: &mut Random, section: &str) {
    const CHANGES: &str = "pwrite64,fsync,fdatasync,ftruncate";
    let program = site.program(ENGINE, section);
    let mut strace = Command::new("strace");
    strace.args(["-f", "-qq", "-o", "/dev/null", "-e"]);
    strace.arg(format!("trace={CHANGES}")).arg("-e");
    let number = 1 + random.below(400);
    strace.arg(format!("inject={CHANGES}:signal=KILL:when={number}"));
    strace.arg(program.get_program()).args(program.get_args());
    // It can end before it serves.
    let Ok(mut server) = try_serve(&mut strace) else {
        return;
    };
    wait("the death of the server", || {
        server.0 .0.try_wait().unwrap().is_some()
    });
}

/// One life of the server, and how it has ended.
fn live(
    site: &Site,
    random: &mut Random,
    section: &str,
    machines: Option<&Machines<'_, Site>>,
    repairs: &mut Repairs,
) -> &'static str {
    let mut program = site.program(ENGINE, section);
    if std::env::var_os("OUTBOX_STRACE").is_some() && random.one_in(2) {
        strike(site, random, section);
        return "killed at a change";
    }
    if let Some(machines) = machines.filter(|_| random.one_in(2)) {
        let server = site.start(&mut program);
        sleep(milliseconds(random, 800));
        let _stopped = site.stopped.write().unwrap();
        drop(server);
        machines.cut(&DISKS);
        machines.repair(random, repairs);
        return "power cut";
    }
    match random.below(8) {
        0 => {
            let mut child = program.stderr(Stdio::null()).spawn().unwrap();
            sleep(milliseconds(random, 80));
            child.kill().unwrap();
            child.wait().unwrap();
            "killed during its start"
        }
        1 => {
            let server = site.start(&mut program);
            sleep(milliseconds(random, 400));
            server.stop();
            "stopped"
        }
        2 => {
            // Somebody has the file for a long time, and the end comes before or after.
            let server = site.start(&mut program);
            sleep(milliseconds(random, 200));
            let (_works, connection) = site.connect();
            connection.execute_batch("BEGIN IMMEDIATE").unwrap();
            sleep(milliseconds(random, 300));
            let server = random.one_in(2).then_some(server);
            connection.execute_batch("ROLLBACK").unwrap();
            sleep(milliseconds(random, 300));
            drop(server);
            "killed around a busy file"
        }
        3 => {
            // Its journal goes back in the file, which has other readers.
            let server = site.start(&mut program);
            for _ in 0..4 {
                sleep(milliseconds(random, 100));
                site.sql("PRAGMA wal_checkpoint(TRUNCATE)");
            }
            drop(server);
            "killed around the end of a journal"
        }
        4 => {
            let server = site.start(&mut program);
            sleep(milliseconds(random, 300));
            server.signal("-STOP");
            sleep(milliseconds(random, 1000));
            server.signal("-CONT");
            sleep(milliseconds(random, 300));
            drop(server);
            "killed after a pause"
        }
        _ => {
            let server = site.start(&mut program);
            sleep(milliseconds(random, 600));
            drop(server);
            "killed at a moment"
        }
    }
}

#[test]
fn every_row_is_accounted_for_whatever_stops() {
    let _alone = alone();
    let site = Site::attached("lives");
    let machines = Machines::install(&site, &DISKS);
    let mut repairs = Repairs::default();
    campaign::run(&site, |random, section| {
        live(&site, random, section, machines.as_ref(), &mut repairs)
    });
    println!("ends of journals that were cut: {repairs:?}");
}

#[test]
fn every_row_is_accounted_for_whatever_comes_back() {
    let _alone = alone();
    let site = Site::attached("copies");
    campaign::run_with_restores(&site, &|random, program| {
        let program = program.stdout(Stdio::null()).stderr(Stdio::null());
        let mut program = program.spawn().unwrap();
        sleep(milliseconds(random, 120));
        let _ = program.kill();
        program.wait().unwrap().success()
    });
}
