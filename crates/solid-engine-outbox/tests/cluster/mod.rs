//! A PostgreSQL server of its own for a test: a temporary directory, a Unix socket in it, no network. `OUTBOX_POSTGRES_BIN` is the directory of its
//! programs: `initdb`, `pg_ctl`, `psql`.

mod certificates;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub struct Cluster {
    pub bin: PathBuf,
    /// Its files, and its socket.
    pub dir: PathBuf,
}

impl Cluster {
    pub fn start(name: &str) -> Self {
        let cluster = Self::empty(name);
        cluster.run("initdb", "-U admin -A trust -E UTF8 --locale=C --no-sync");
        cluster.up("");
        cluster
    }

    pub fn empty(name: &str) -> Self {
        let bin = std::env::var_os("OUTBOX_POSTGRES_BIN");
        let bin = bin.expect("OUTBOX_POSTGRES_BIN: the directory of initdb, pg_ctl and psql");
        let dir = std::env::temp_dir().join(format!("se-pg-{}-{name}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            bin: bin.into(),
            dir,
        }
    }

    /// One of the programs that need the directory of the data.
    pub fn run(&self, program: &str, arguments: &str) {
        let done = Command::new(self.bin.join(program))
            .arg("-D")
            .arg(self.dir.join("data"))
            .args(arguments.split_whitespace())
            .stdout(Stdio::null())
            .status();
        assert!(done.unwrap().success(), "{program} {arguments}");
    }

    /// Starts the server with these options besides its own ones.
    pub fn up(&self, options: &str) {
        let dir = self.dir.display();
        let own = format!("-k {dir} -c listen_addresses= -c shared_buffers=16MB {options}");
        let done = Command::new(self.bin.join("pg_ctl"))
            .args(["-w", "-D"])
            .arg(self.dir.join("data"))
            .arg("-l")
            .arg(self.dir.join("log"))
            .args(["-o", &own, "start"])
            .stdout(Stdio::null())
            .status();
        assert!(done.unwrap().success(), "pg_ctl start {options}");
    }

    /// Stops it like a crash.
    pub fn crash(&self) {
        self.run("pg_ctl", "-m immediate stop");
    }

    pub fn url(&self, user: &str) -> String {
        let dir = self.dir.display();
        format!("host={dir} user={user} dbname=postgres password=secret")
    }

    /// Runs these statements for the administrator. Returns their rows, one by line, with `|` between the columns.
    pub fn sql(&self, text: &str) -> String {
        self.psql(&["-c", text]).unwrap()
    }

    /// The same, for a server that may be away.
    pub fn psql(&self, arguments: &[&str]) -> Result<String, String> {
        let done = Command::new(self.bin.join("psql"))
            .env_clear()
            .args([
                "-X",
                "-q",
                "-A",
                "-t",
                "--set",
                "ON_ERROR_STOP=1",
                "-U",
                "admin",
                "-h",
            ])
            .arg(&self.dir)
            .args(arguments)
            .arg("postgres")
            .output()
            .unwrap();
        if !done.status.success() {
            let said = String::from_utf8_lossy(&done.stderr);
            return Err(format!("{arguments:?}: {said}"));
        }
        Ok(String::from_utf8(done.stdout).unwrap().trim_end().into())
    }

    /// The tables of a source, with the scripts that are given to the users, their commands and the rights that they document. `by_day`: with one
    /// partition for each of these last days, and of the next ones.
    pub fn source(&self, schema: &str, by_day: bool) {
        let mut text = format!("CREATE SCHEMA {schema};");
        for role in ["application", "relay"] {
            text += &format!(
                "DO $$ BEGIN CREATE ROLE {role} LOGIN; EXCEPTION WHEN duplicate_object THEN END $$;"
            );
        }
        self.sql(&text);
        let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let script = |name: &str| crates.join("solid-engine-outbox/sql").join(name);
        let path = format!("SET search_path = {schema}");
        let scripts = ["postgresql.sql", "postgresql-partitions.sql"];
        for name in &scripts[..1 + by_day as usize] {
            let script = script(name);
            let done = self.psql(&[
                "--single-transaction",
                "--command",
                &path,
                "--file",
                script.to_str().unwrap(),
            ]);
            done.unwrap();
        }
        if by_day {
            let days = "SELECT solid_engine_outbox_add_days(current_date - 2, 5)";
            self.sql(&format!("{path}; {days}"));
        }
        let script = std::fs::read_to_string(script(scripts[0])).unwrap();
        let grants = script.lines().filter_map(|l| l.strip_prefix("--   GRANT "));
        let names = [
            ("<schema>", schema),
            ("<application>", "application"),
            ("<server>", "relay"),
        ];
        let named = |line: &str| {
            let line = names
                .iter()
                .fold(line.to_owned(), |l, (from, to)| l.replace(from, to));
            format!("GRANT {line}\n")
        };
        let grants: String = grants.map(named).collect();
        assert!(!grants.is_empty());
        self.sql(&format!("{path}; {grants}"));
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let data = self.dir.join("data");
        let stop = Command::new(self.bin.join("pg_ctl"))
            .args(["-m", "immediate", "stop", "-D"])
            .arg(data)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        drop(stop);
        drop(std::fs::remove_dir_all(&self.dir));
    }
}
