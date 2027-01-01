//! The server, PostgreSQL and the connection between them stop at any moment: see the campaigns of every database.
use crate::outbox_databases::campaign::{self, *};
use crate::outbox_databases::machines::{Machines, Repairs};
use crate::program_common::alone;
use crate::proxy::{Fault, Proxy};
use crate::random::Random;
use crate::site::*;
use solid_engine_outbox::postgres::DECLARATION;
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::Duration;

const TABLES: [&str; 4] = [
    "orders",
    "solid_engine_outbox_source",
    "solid_engine_outbox",
    "solid_engine_outbox_log",
];

impl Shop for Site {
    const SHOP: &'static str = "app.orders";

    fn open_shop(&self) {
        let columns = "id uuid PRIMARY KEY, kind float8, run_at timestamptz";
        self.sql(&format!("CREATE TABLE app.orders ({columns})"));
    }

    fn attempt(&self, statements: &[&str]) -> Result<String, String> {
        let parts = statements.iter().flat_map(|s| ["-c", s]);
        self.0.psql(&parts.collect::<Vec<_>>())
    }

    /// The database does not count the seconds, since its clock can jump. It may be away: its tables say what it has committed.
    fn transaction(&self, work: &str, pause: &str, end: &str) {
        let (work, pause) = (format!("BEGIN; {work}"), format!("\\! sleep {pause}"));
        let _ = self.attempt(&[&work, &pause, end]);
    }

    fn new_orders(&self, number: usize) -> String {
        format!(
            "WITH o AS (
               INSERT INTO app.orders SELECT gen_random_uuid(), random(), now() + interval '250 ms' * (random() * 1.2)::integer
               FROM generate_series(1, {number}) RETURNING *
             )
             INSERT INTO app.solid_engine_outbox (id, channel, partition_key, payload, max_attempts, run_at)
             SELECT id, CASE WHEN kind < 0.02 THEN 'letters' WHEN kind < 0.5 THEN 'mails' ELSE 'bills' END,
               CASE WHEN kind < 0.7 THEN ''::bytea ELSE substr(uuid_send(id), 1, 1) END,
               convert_to(id || ' ' || ceil(extract(epoch FROM run_at) * 1000) || CASE WHEN kind > 0.98 THEN repeat(' ', 1000) ELSE '' END, 'UTF8'),
               1000, run_at
             FROM o"
        )
    }

    fn back_up(&self) {
        let save = TABLES.map(|t| format!("CREATE TABLE saved.{t} AS TABLE app.{t}"));
        self.sql(&format!(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; DROP SCHEMA IF EXISTS saved CASCADE; CREATE SCHEMA saved; {}; COMMIT",
            save.join("; ")
        ));
    }

    fn go_back(&self) -> Vec<u128> {
        let tables = TABLES.map(|t| format!("app.{t}")).join(", ");
        let rows = |schema| format!("SELECT id FROM {schema}.solid_engine_outbox");
        let gone = format!("{} EXCEPT {}", rows("app"), rows("saved"));
        let back = TABLES.map(|t| format!("INSERT INTO app.{t} SELECT * FROM saved.{t}"));
        let gone = self.sql(&format!(
            "BEGIN; LOCK TABLE {tables}; {gone}; TRUNCATE {tables}; {}; SET search_path = app; {DECLARATION}; COMMIT",
            back.join("; ")
        ));
        gone.lines().map(number).collect()
    }
}

/// The database and the engine on machines of their own, if there is a program for it: qualification/outbox_machines.sh.
struct Network<'a> {
    site: &'a Site,
    port: u16,
    /// Dropped last: nobody uses its disks any more.
    machines: Machines<'a, Site>,
}

const DISKS: [&str; 2] = ["data", ENGINE];

impl<'a> Network<'a> {
    fn install(site: &'a Site) -> Option<Self> {
        std::env::var_os("OUTBOX_MACHINES")?;
        let port = site.0.certificates();
        site.0.crash();
        let machines = Machines::install(site, &DISKS)?;
        site.0.up("");
        site.0.up_on(port, Some("good"), "");
        Some(Self {
            site,
            port,
            machines,
        })
    }

    /// What the network loses: `all`, `answers` of the database, `some`, `none`.
    fn lose(&self, what: &str) {
        self.machines
            .run("network", &self.port.to_string(), &[what]);
    }

    /// The program goes through the network.
    fn far(&self, section: &str) -> Command {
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
                self.machines.cut(&["data"]);
                let server = random.one_in(2).then_some(server);
                self.up();
                sleep(milliseconds(random, 400));
                drop(server);
                "killed around a power cut of the database"
            }
            1 => {
                drop(server);
                self.machines.cut(&[ENGINE]);
                self.machines.repair(random, repairs);
                "power cut of the engine"
            }
            2 => {
                drop(server);
                site.0.crash();
                self.machines.cut(&DISKS);
                self.machines.repair(random, repairs);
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

impl Drop for Network<'_> {
    fn drop(&mut self) {
        self.lose("none");
        // It may be away already, after an error.
        let _ = Command::new(self.site.0.bin.join("pg_ctl"))
            .args(["-m", "immediate", "stop", "-D"])
            .arg(self.site.data("data"))
            .status();
    }
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_row_is_accounted_for_whatever_stops() {
    let _alone = alone();
    let site = Site::attached("lives");
    let network = Network::install(&site);
    let up = || network.as_ref().map_or_else(|| site.0.up(""), Network::up);
    let proxy = Proxy::start(&site);
    let mut repairs = Repairs::default();
    campaign::run(&site, |random, section| {
        let mut program = site.program(ENGINE, section);
        let message = 1 + random.below(100);
        let ends_alone = network.is_none() || random.one_in(2);
        match random.below(10) {
            _ if !ends_alone => network.as_ref().unwrap().end(random, section, &mut repairs),
            0 => {
                let mut child = program.stderr(Stdio::null()).spawn().unwrap();
                sleep(milliseconds(random, 80));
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
                sleep(milliseconds(random, 600));
                drop(server);
                "killed after a cut"
            }
            7 => {
                let server = site.start(&mut program);
                sleep(milliseconds(random, 200));
                site.0.crash();
                let survives = random.one_in(2);
                let server = survives.then_some(server);
                up();
                sleep(milliseconds(random, 400));
                drop(server);
                "killed around a crash of the database"
            }
            8 => {
                let server = site.start(&mut program);
                sleep(milliseconds(random, 400));
                server.stop();
                "stopped"
            }
            _ => {
                let server = site.start(&mut program);
                sleep(milliseconds(random, 400));
                drop(server);
                "killed at a moment"
            }
        }
    });
    println!("ends of journals that were cut: {repairs:?}");
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_row_is_accounted_for_whatever_comes_back() {
    let _alone = alone();
    let site = Site::attached("copies");
    let proxy = Proxy::start(&site);
    campaign::run_with_restores(&site, &|random, program| {
        let fault = random.pick(&[Fault::Kill, Fault::Cut]).unwrap();
        // The database can also refuse it, because another session changes the same rows.
        let ended = proxy.run(program, fault, 40 + random.below(40));
        ended.status.success()
    });
}
