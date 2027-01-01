//! A MariaDB server of its own for a test: a temporary directory, a Unix socket in it, no network. `OUTBOX_MARIADB` is the directory where MariaDB is
//! installed, `/usr` for instance: its programs are in `bin`, `sbin` or `scripts`.

use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct Server {
    pub home: PathBuf,
    /// Its files, and its socket.
    pub dir: PathBuf,
    process: Mutex<Option<Child>>,
}

impl Server {
    pub fn empty(name: &str) -> Self {
        let home = std::env::var_os("OUTBOX_MARIADB");
        let home = home.expect("OUTBOX_MARIADB: the directory where MariaDB is installed");
        let dir = std::env::temp_dir().join(format!("se-my-{}-{name}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            home: home.into(),
            dir,
            process: Mutex::new(None),
        }
    }

    pub fn program(&self, name: &str) -> Command {
        let places = ["bin", "sbin", "scripts"].map(|place| self.home.join(place).join(name));
        let path = places.iter().find(|path| path.exists());
        let mut command = Command::new(path.unwrap_or_else(|| panic!("{name} is missing")));
        command.env_clear().arg("--no-defaults");
        command
    }

    /// A program of the server itself. It refuses to run for root without being told.
    fn of_server(&self, name: &str) -> Command {
        let mut command = self.program(name);
        command
            .arg(format!("--basedir={}", self.home.display()))
            .arg(format!("--datadir={}", self.dir.join("data").display()));
        // A server that starts removes the temporary tables that it finds: two of them must not share a directory.
        let temporary = self.dir.join("tmp");
        std::fs::create_dir_all(&temporary).unwrap();
        command.arg(format!("--tmpdir={}", temporary.display()));
        if self.dir.metadata().unwrap().uid() == 0 {
            command.arg("--user=root");
        }
        command
    }

    /// Makes an empty server. The account of the administrator has no password, and nobody else has one.
    pub fn install(&self) {
        let done = self
            .of_server("mariadb-install-db")
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .args(["--auth-root-authentication-method=normal", "--skip-test-db"])
            .args(["--skip-name-resolve", "--innodb-use-native-aio=0"])
            .output()
            .unwrap();
        let log = std::fs::read_to_string(self.dir.join("data/install.log"));
        assert!(done.status.success(), "{done:?} {log:?}");
    }

    /// Starts the server with these options besides its own ones.
    pub fn up(&self, options: &str) {
        self.try_up(options).unwrap();
    }

    pub fn try_up(&self, options: &str) -> Result<(), String> {
        let mut log = std::fs::File::options();
        let log = log.create(true).append(true).open(self.dir.join("log"));
        let mut process = self
            .of_server("mariadbd")
            .arg(format!("--socket={}", self.socket().display()))
            .arg(format!("--pid-file={}", self.dir.join("pid").display()))
            .args([
                "--skip-name-resolve",
                "--innodb-buffer-pool-size=32M",
                "--innodb-use-native-aio=0",
            ])
            .args((!options.contains("--port")).then_some("--skip-networking"))
            .args(["--innodb-log-file-size=32M"])
            .args(options.split_whitespace())
            .stdout(Stdio::null())
            .stderr(log.unwrap())
            .spawn()
            .unwrap();
        let limit = Instant::now() + Duration::from_secs(60);
        while self.query("SELECT 1").is_err() {
            let ended = process.try_wait().unwrap();
            if ended.is_some() || Instant::now() > limit {
                let _ = process.kill();
                let log = std::fs::read_to_string(self.dir.join("log")).unwrap();
                return Err(format!("mariadbd {options}: {log}"));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        *self.process.lock().unwrap() = Some(process);
        Ok(())
    }

    /// Stops it like a crash.
    pub fn crash(&self) {
        if let Some(mut process) = self.process.lock().unwrap().take() {
            process.kill().unwrap();
            process.wait().unwrap();
        }
        let _ = std::fs::remove_file(self.socket());
    }

    pub fn socket(&self) -> PathBuf {
        self.dir.join("socket")
    }

    /// Runs these statements for the administrator. Returns their rows, one by line, with a tabulation between the columns.
    pub fn sql(&self, text: &str) -> String {
        self.query(text)
            .unwrap_or_else(|why| panic!("{text}: {why}"))
    }

    /// The same, for a server that may be away.
    pub fn query(&self, text: &str) -> Result<String, String> {
        let done = self
            .program("mariadb")
            .arg(format!("--socket={}", self.socket().display()))
            .args([
                "--skip-ssl",
                "-u",
                "root",
                "-N",
                "-B",
                "--default-character-set=utf8mb4",
            ])
            .args(["-e", text])
            .output()
            .unwrap();
        match done.status.success() {
            true => Ok(String::from_utf8_lossy(&done.stdout).trim_end().into()),
            false => Err(String::from_utf8_lossy(&done.stderr).into()),
        }
    }

    /// The database `app` with the tables of a source, by the script that is given to the users, and the rights that it documents.
    pub fn source(&self) {
        let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let script = crates.join("solid-engine-outbox/sql/mariadb.sql");
        let script = std::fs::read_to_string(script).unwrap();
        self.sql("DROP DATABASE IF EXISTS app; CREATE DATABASE app");
        self.sql(&format!("USE app; {script}"));
        for name in ["application", "relay"] {
            self.sql(&format!(
                "DROP USER IF EXISTS {name}; CREATE USER {name} IDENTIFIED BY 'secret'"
            ));
        }
        let grants = script.lines().filter_map(|l| l.strip_prefix("--   GRANT "));
        let named = |line: &str| {
            let line = line.replace("<application>", "application");
            format!("GRANT {}\n", line.replace("<server>", "relay"))
        };
        let grants: String = grants.map(named).collect();
        assert!(!grants.is_empty());
        self.sql(&format!("USE app; {grants}"));
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.crash();
        drop(std::fs::remove_dir_all(&self.dir));
    }
}
