//! A PostgreSQL server with a source, the program that serves it, and those who use both.
use crate::cluster::Cluster;
pub use crate::outbox_databases::*;
use crate::outbox_servers::{Host, DATA};
use crate::restores::Backup;
use solid_engine_outbox::postgres::DECLARATION;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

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

/// The directories of the engines are next to the files of the server.
pub struct Site(pub Cluster);

impl Source for Site {
    const ORDERS: &'static str = ORDERS;
    const TABLE: &'static str = "app.solid_engine_outbox";

    fn empty(name: &str) -> Self {
        let site = Self(Cluster::start(name));
        site.0.source("app", false);
        site
    }

    fn dir(&self) -> &Path {
        &self.0.dir
    }

    fn introduce(&self, program: &mut Command) {
        program.env("ORDERS_URL", self.0.url("relay"));
    }

    fn sql(&self, text: &str) -> String {
        self.0.sql(text)
    }

    fn identity(&self, name: &str) -> String {
        format!("'{name}'")
    }

    fn payload(&self, text: &str) -> String {
        format!("'{text}'")
    }

    fn insert(&self, columns: &str, rows: &str) {
        self.0.sql(&format!(
            "SET ROLE application; INSERT INTO {} ({columns}) {rows}",
            Self::TABLE
        ));
    }

    fn insert_numbers(&self, from: usize, to: usize) {
        let payload = "convert_to('row ' || lpad(n::text, 3, '0'), 'UTF8')";
        let rows = format!("SELECT 'mails', {payload} FROM generate_series({from}, {to}) n");
        self.insert("channel, payload", &rows);
    }

    fn tables(&self) -> String {
        let tables = ["_source", "", "_log"];
        let lines = tables.map(|t| format!("SELECT t::text FROM {}{t} t", Self::TABLE));
        self.0.sql(&(lines.join(" UNION ALL ") + " ORDER BY 1"))
    }

    type Backup = Backup;
    const BACKUPS: &'static [Backup] = &[Backup::Files, Backup::Journal, Backup::Statements];

    fn prepare(&self, backup: Backup) {
        backup.prepare(self);
    }

    fn take(&self, backup: Backup) {
        backup.take(self);
    }

    fn restore(&self, backup: Backup) {
        backup.restore(self);
    }

    fn declare(&self) {
        self.0.sql(&format!("SET search_path = app; {DECLARATION}"));
    }

    fn without_its_database(&self) -> Command {
        let mut program = self.program(ENGINE, ORDERS);
        program.env("ORDERS_URL", "host=/nowhere user=relay");
        program
    }

    fn hold_the_next_row(&self, server: Server, row: usize, then: impl FnOnce(Server)) {
        let mut other = Psql::open(self);
        other.run("BEGIN; SELECT FROM app.solid_engine_outbox_source FOR UPDATE");
        self.insert_numbers(row, row);
        self.waits_in("\nWITH s AS MATERIALIZED (");
        then(server);
    }
}

impl Host for Site {
    fn socket(&self) -> PathBuf {
        self.0.dir.join(".s.PGSQL.5432")
    }

    fn url(socket: &Path) -> String {
        let dir = socket.parent().unwrap().display();
        format!("host={dir} user=relay dbname=postgres password=secret")
    }

    /// It may be away already, after an error.
    fn crash(&self) {
        if self.data(DATA).join("postmaster.pid").exists() {
            self.0.crash();
        }
    }

    fn up(&self) {
        self.0.up("");
    }

    fn open_to_the_network(&self) -> u16 {
        let port = self.0.certificates();
        self.0.up_on(port, Some("good"), "");
        port
    }

    fn up_on(&self, port: u16) {
        self.0.up(&self.0.listening(port, Some("good")));
    }

    fn far(&self, port: u16, section: &str) -> Command {
        let ca = self.data("ca.pem");
        let encrypted = format!("schema = \"app\"\ntls_ca = \"{}\"", ca.display());
        let section = section.replace("schema = \"app\"", &encrypted);
        let mut program = self.program(ENGINE, &section);
        let address = format!(
            "host=db.example.com hostaddr=127.0.0.1 port={port} user=relay dbname=postgres password=secret"
        );
        program.env("ORDERS_URL", address);
        program
    }
}

impl Site {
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
