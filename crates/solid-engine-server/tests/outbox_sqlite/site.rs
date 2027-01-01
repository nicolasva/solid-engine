//! A SQLite file with a source, the program that serves it, and those who use both. This process is the application: it has its own SQLite.
pub use crate::outbox_databases::*;
use rusqlite::fallible_iterator::FallibleIterator;
use rusqlite::types::ValueRef;
use rusqlite::{Batch, Connection};
use solid_engine_outbox::sqlite::DECLARATION;
use solid_engine_storage::outbox::name;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{RwLock, RwLockReadGuard};

const TABLES: &str = include_str!("../../../solid-engine-outbox/sql/sqlite.sql");
/// The file of the application. Its configuration has its whole path.
pub const FILE: &str = "app/app.sqlite3";

/// Its section in the configuration.
pub const ORDERS: &str = "
[outbox]
checkpoint_ms = 100
[[outbox.sources]]
name = \"orders\"
kind = \"sqlite\"
path = \"app/app.sqlite3\"
channels = { mails = 5, bills = 6 }
poll_ms = 10
";

/// A new file with the journal mode of Rails, and these tables.
pub fn create(file: &Path, tables: &str) {
    let script = format!("PRAGMA journal_mode = WAL; {tables}");
    connect(file).execute_batch(&script).unwrap();
}

/// A connection with the settings of Rails.
pub fn connect(file: &Path) -> Connection {
    let connection = Connection::open(file).unwrap();
    let settings = "PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 30000";
    connection.execute_batch(settings).unwrap();
    connection
}

/// Runs these statements. Returns their rows, one by line, with `|` between the columns.
pub fn run_sql(connection: &Connection, text: &str) -> rusqlite::Result<String> {
    let (mut lines, mut batch) = (Vec::new(), Batch::new(connection, text));
    while let Some(mut statement) = batch.next()? {
        let columns = statement.column_count();
        let mut rows = statement.raw_query();
        while let Some(row) = rows.next()? {
            let value = |n| {
                Ok(match row.get_ref(n)? {
                    ValueRef::Null => String::new(),
                    ValueRef::Integer(value) => value.to_string(),
                    ValueRef::Real(value) => value.to_string(),
                    ValueRef::Text(text) => String::from_utf8_lossy(text).into(),
                    ValueRef::Blob(bytes) => match bytes.try_into() {
                        Ok(id) => name(u128::from_be_bytes(id)),
                        Err(_) => String::from_utf8_lossy(bytes).into(),
                    },
                })
            };
            let values: rusqlite::Result<Vec<String>> = (0..columns).map(value).collect();
            lines.push(values?.join("|"));
        }
    }
    Ok(lines.join("\n"))
}

/// The bytes of a text, in a statement.
pub fn bytes(text: &str) -> String {
    let digits: String = text.bytes().map(|b| format!("{b:02x}")).collect();
    format!("x'{digits}'")
}

/// The directories of the engines are next to the file.
pub struct Site {
    dir: PathBuf,
    /// The application is stopped while its file is replaced.
    pub stopped: RwLock<()>,
}

impl Site {
    pub fn path(&self) -> PathBuf {
        self.dir.join(FILE)
    }

    /// A connection of the application, which does not stop before its end.
    pub fn connect(&self) -> (RwLockReadGuard<'_, ()>, Connection) {
        let works = self.stopped.read().unwrap();
        (works, connect(&self.path()))
    }

    pub fn try_sql(&self, text: &str) -> Result<String, String> {
        let (_works, connection) = self.connect();
        run_sql(&connection, text).map_err(|e| format!("{text}: {e}"))
    }

    /// Nobody uses the file any more: this one takes its place, whole, and nothing stays of the former journal.
    pub fn replace(&self, file: &Path) {
        let _stopped = self.stopped.write().unwrap();
        self.swap(file);
    }

    /// The same, for the one who has stopped the application.
    pub fn swap(&self, file: &Path) {
        for end in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(self.dir.join(format!("{FILE}{end}")));
        }
        std::fs::rename(file, self.path()).unwrap();
        let journal = PathBuf::from(format!("{}-wal", file.display()));
        if journal.exists() {
            std::fs::rename(journal, self.dir.join(format!("{FILE}-wal"))).unwrap();
        }
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        // What a failure leaves is to be read.
        if !std::thread::panicking() {
            std::fs::remove_dir_all(&self.dir).unwrap();
        }
    }
}

/// How the file is saved.
#[derive(Clone, Copy, Debug)]
pub enum Backup {
    /// A whole new file, while the application works.
    Vacuum,
    /// Its pages, in the same way: the command `.backup` of the shell of SQLite.
    Pages,
    /// The file and its journal, when nobody uses them.
    Files,
}

impl Source for Site {
    const ORDERS: &'static str = ORDERS;
    const TABLE: &'static str = "solid_engine_outbox";

    fn empty(name: &str) -> Self {
        let dir = format!("se-sqlite-{}-{name}", std::process::id());
        let dir = std::env::temp_dir().join(dir);
        std::fs::create_dir(&dir).unwrap();
        std::fs::create_dir(dir.join("app")).unwrap();
        create(&dir.join(FILE), TABLES);
        Self {
            dir,
            stopped: RwLock::default(),
        }
    }

    fn dir(&self) -> &Path {
        &self.dir
    }

    fn located(&self, section: &str) -> String {
        section.replace("path = \"", &format!("path = \"{}/", self.dir.display()))
    }

    fn introduce(&self, _program: &mut Command) {}

    fn sql(&self, text: &str) -> String {
        self.try_sql(text).unwrap()
    }

    fn identity(&self, name: &str) -> String {
        format!("x'{}'", name.replace('-', ""))
    }

    fn payload(&self, text: &str) -> String {
        bytes(text)
    }

    fn insert(&self, columns: &str, rows: &str) {
        self.sql(&format!("INSERT INTO {} ({columns}) {rows}", Self::TABLE));
    }

    fn insert_numbers(&self, from: usize, to: usize) {
        let rows = numbers(from, to);
        let rows = rows.iter().map(|r| format!("('mails', {})", bytes(r)));
        let rows: Vec<String> = rows.collect();
        self.insert("channel, payload", &format!("VALUES {}", rows.join(", ")));
    }

    /// Except the number of commits that only wait for the disk.
    fn tables(&self) -> String {
        let control = "source_id, format, state, engine_id, link, marks, last_mark, last_count, finished, marked_at";
        let table = Self::TABLE;
        self.sql(&format!(
            "SELECT {control} FROM {table}_source; SELECT * FROM {table} ORDER BY id; SELECT * FROM {table}_log ORDER BY rowid"
        ))
    }

    type Backup = Backup;
    const BACKUPS: &'static [Backup] = &[Backup::Vacuum, Backup::Pages, Backup::Files];

    fn prepare(&self, _backup: Backup) {}

    fn take(&self, backup: Backup) {
        let saved = self.data("backup");
        let (works, connection) = self.connect();
        match backup {
            Backup::Vacuum => {
                let save = format!("VACUUM INTO '{}'", saved.display());
                connection.execute_batch(&save).unwrap();
            }
            Backup::Pages => connection.backup("main", &saved, None::<fn(_)>).unwrap(),
            Backup::Files => {
                // The last one who leaves the file would put its journal back in it.
                let reader = "BEGIN; SELECT count(*) FROM sqlite_schema";
                run_sql(&connection, reader).unwrap();
                let journal = format!("{}-wal", saved.display());
                copy(&self.path(), &saved);
                copy(&self.data(&format!("{FILE}-wal")), Path::new(&journal));
            }
        }
        drop((works, connection));
    }

    /// The new files of SQLite do not have the journal mode of the former one.
    fn restore(&self, _backup: Backup) {
        self.replace(&self.data("backup"));
        self.sql("PRAGMA journal_mode = WAL");
    }

    fn declare(&self) {
        self.sql(DECLARATION);
    }

    fn without_its_database(&self) -> Command {
        self.program(ENGINE, &ORDERS.replace(FILE, "nowhere.sqlite3"))
    }

    fn hold_the_next_row(&self, server: Server, row: usize, then: impl FnOnce(Server)) {
        let fails = "BEFORE UPDATE OF marks ON solid_engine_outbox_source BEGIN SELECT RAISE(ABORT, 'no mark'); END";
        self.sql(&format!("CREATE TRIGGER no_mark {fails}"));
        self.insert_numbers(row, row);
        // The trigger has refused its mark.
        server.says("mark: constraint failed (SQLite 1811)");
        then(server);
        self.sql("DROP TRIGGER no_mark");
    }
}
