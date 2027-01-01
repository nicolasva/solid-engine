//! A MariaDB server with a source, the program that serves it, and those who use both.
use crate::certificates::certificates;
use crate::mariadb_server;
pub use crate::outbox_databases::*;
use crate::outbox_servers::Host;
use crate::restores::Backup;
use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Error, OptsBuilder, Row, Value};
use solid_engine_outbox::mariadb::DECLARATION;
use solid_engine_storage::outbox::name;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use tokio::runtime::{Builder, Runtime};

/// Its section in the configuration.
pub const ORDERS: &str = "
[outbox]
checkpoint_ms = 100
[[outbox.sources]]
name = \"orders\"
kind = \"mariadb\"
url_env = \"ORDERS_URL\"
channels = { mails = 5, bills = 6 }
poll_ms = 10
";
/// What the programs of a binary log need, and its durability.
pub const BINARY_LOG: &str = "--log-bin=binlog --sync-binlog=1 ";

/// The directories of the engines are next to the files of the server.
pub struct Site {
    pub server: mariadb_server::Server,
    /// Options of the server, besides its own ones.
    options: Mutex<String>,
}

/// A session, which stays open. Its transaction goes away with it, like the one of an application whose machine stops.
pub struct Session {
    connection: Conn,
    runtime: Runtime,
}

impl Session {
    pub fn open(site: &Site, user: &str) -> Result<Self, String> {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let options = OptsBuilder::default()
            .socket(Some(site.server.socket().to_str().unwrap()))
            .user(Some(user))
            .pass((user != "root").then_some("secret"))
            .db_name(Some("app"));
        let connection = runtime.block_on(Conn::new(options));
        Ok(Self {
            connection: connection.map_err(|e| e.to_string())?,
            runtime,
        })
    }

    /// Runs these statements. Returns their rows, one by line, with `|` between the columns.
    pub fn run(&mut self, text: &str) -> Result<String, String> {
        let connection = &mut self.connection;
        let rows = self.runtime.block_on(async {
            let mut answer = connection.query_iter(text).await?;
            let mut lines = Vec::new();
            while !answer.is_empty() {
                let rows: Vec<Row> = answer.collect().await?;
                lines.extend(rows.iter().map(line));
            }
            // The error of a statement that is not the first one.
            answer.drop_result().await?;
            Ok::<_, Error>(lines)
        });
        let rows = rows.map_err(|e| format!("{text:.300}: {e}"))?;
        Ok(rows.join("\n"))
    }
}

fn line(row: &Row) -> String {
    const BINARY: u16 = 63;
    let columns = row.columns_ref().iter().enumerate().map(|(n, column)| {
        let is_identity = column.character_set() == BINARY
            && matches!(
                column.column_type(),
                ColumnType::MYSQL_TYPE_STRING | ColumnType::MYSQL_TYPE_VAR_STRING
            );
        match &row[n] {
            Value::NULL => String::new(),
            Value::Bytes(bytes) => match bytes[..].try_into() {
                Ok(id) if is_identity => name(u128::from_be_bytes(id)),
                _ => String::from_utf8_lossy(bytes).into(),
            },
            other => panic!("{other:?}"),
        }
    });
    columns.collect::<Vec<_>>().join("|")
}

impl Site {
    /// The administrator. Its session is not strict: the columns that the server computes can be copied like the other ones.
    pub fn administrator(&self) -> Result<Session, String> {
        let mut session = Session::open(self, "root")?;
        session.run("SET SESSION sql_mode = 'PIPES_AS_CONCAT'")?;
        Ok(session)
    }

    pub fn try_sql(&self, text: &str) -> Result<String, String> {
        self.administrator()?.run(text)
    }

    /// From its next start on, the server also has these options.
    pub fn with(&self, options: &str) {
        self.options.lock().unwrap().push_str(options);
    }

    /// Ends the session of the relay, like a failure of the network.
    pub fn disconnect(&self) {
        let source = self.control("source_id").replace('-', "");
        let owner = format!("SELECT IS_USED_LOCK('solid_engine_outbox_{source}')");
        let session = self.sql(&owner);
        self.sql(&format!("KILL {session}"));
        wait("the end of a session", || self.sql(&owner) != session);
    }

    /// The process of the server.
    pub fn process(&self) -> u32 {
        let pid = std::fs::read_to_string(self.data("pid")).unwrap();
        pid.trim().parse().unwrap()
    }

    fn start_with(&self, more: &str) {
        let options = self.options.lock().unwrap().clone();
        self.server.up(&format!("{options} {more}"));
    }
}

impl Source for Site {
    const ORDERS: &'static str = ORDERS;
    const TABLE: &'static str = "app.solid_engine_outbox";

    /// `OUTBOX_BINARY_LOG=1`: the server has a binary log, and the relay has one more commit for each read.
    fn empty(name: &str) -> Self {
        let site = Self {
            server: mariadb_server::Server::empty(name),
            options: Mutex::default(),
        };
        site.server.install();
        if std::env::var_os("OUTBOX_BINARY_LOG").is_some() {
            site.with(BINARY_LOG);
        }
        site.up();
        site.server.source();
        site
    }

    fn dir(&self) -> &Path {
        &self.server.dir
    }

    fn introduce(&self, program: &mut Command) {
        program.env("ORDERS_URL", Self::url(&self.socket()));
    }

    fn sql(&self, text: &str) -> String {
        self.try_sql(text).unwrap()
    }

    fn identity(&self, name: &str) -> String {
        format!("X'{}'", name.replace('-', ""))
    }

    fn payload(&self, text: &str) -> String {
        format!("'{text}'")
    }

    fn insert(&self, columns: &str, rows: &str) {
        let mut application = Session::open(self, "application").unwrap();
        let row = format!("INSERT INTO {} ({columns}) {rows}", Self::TABLE);
        application.run(&row).unwrap();
    }

    fn insert_numbers(&self, from: usize, to: usize) {
        let rows = numbers(from, to);
        let rows: Vec<String> = rows.iter().map(|r| format!("('mails', '{r}')")).collect();
        self.insert("channel, payload", &format!("VALUES {}", rows.join(", ")));
    }

    /// Except the number of commits that only wait for the disk.
    fn tables(&self) -> String {
        let control = "source_id, format, state, engine_id, link, marks, last_mark, last_count, finished, marked_at";
        let table = Self::TABLE;
        self.sql(&format!(
            "SELECT {control} FROM {table}_source; SELECT * FROM {table} ORDER BY id; SELECT * FROM {table}_log ORDER BY entry"
        ))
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
        self.sql(DECLARATION);
    }

    fn without_its_database(&self) -> Command {
        let mut program = self.program(ENGINE, ORDERS);
        program.env("ORDERS_URL", Self::url(Path::new("/nowhere")));
        program
    }

    fn hold_the_next_row(&self, server: Server, row: usize, then: impl FnOnce(Server)) {
        // A lock of the control row would hold its reads back too: they wait for the disk.
        let table = format!("{}_source", Self::TABLE);
        let fails = "IF NEW.marks <> OLD.marks THEN SIGNAL SQLSTATE '45000'; END IF";
        self.sql(&format!(
            "CREATE TRIGGER no_mark BEFORE UPDATE ON {table} FOR EACH ROW {fails}"
        ));
        self.insert_numbers(row, row);
        server.says("mark: refused (MariaDB 1644)");
        then(server);
        self.sql("DROP TRIGGER no_mark");
    }
}

impl Host for Site {
    fn socket(&self) -> PathBuf {
        self.server.socket()
    }

    fn url(socket: &Path) -> String {
        let socket = socket.display().to_string().replace('/', "%2F");
        format!("mariadb://relay:secret@localhost/app?socket={socket}")
    }

    fn crash(&self) {
        self.server.crash();
    }

    fn up(&self) {
        self.start_with("");
    }

    fn open_to_the_network(&self) -> u16 {
        certificates(self.dir());
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr();
        let port = port.unwrap().port();
        self.crash();
        self.up_on(port);
        port
    }

    fn up_on(&self, port: u16) {
        let dir = self.dir().display();
        let tls = format!("--ssl-cert={dir}/good.pem --ssl-key={dir}/server.key");
        self.start_with(&format!("--port={port} --bind-address=127.0.0.1 {tls}"));
    }

    fn far(&self, port: u16, section: &str) -> Command {
        let ca = self.data("ca.pem");
        let encrypted = format!("url_env = \"ORDERS_URL\"\ntls_ca = \"{}\"", ca.display());
        let section = section.replace("url_env = \"ORDERS_URL\"", &encrypted);
        let mut program = self.program(ENGINE, &section);
        let url = format!("mariadb://relay:secret@127.0.0.1:{port}/app");
        program.env("ORDERS_URL", url);
        program
    }
}
