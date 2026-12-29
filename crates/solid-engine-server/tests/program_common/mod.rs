//! The server program, for the tests of its command line.
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// One test at a time, until this is dropped. A process that starts has a copy of every open file of this program until it runs its own one, the
/// locks of the directories included: beside a test that starts one, a directory that was just closed could not be opened again.
pub fn alone() -> MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    // A test that has failed lets the other ones run.
    ALONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The program: a test that fails does not leave it behind.
pub struct Running(pub Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The program once it accepts connections, its address, and what it prints from its start to its end.
pub type Served = (Running, String, Arc<Mutex<String>>);

pub fn serve(program: &mut Command) -> Served {
    try_serve(program).unwrap_or_else(|printed| panic!("start refused: {printed}"))
}

/// Starts the program. Returns what it has printed if it ends instead of accepting connections.
pub fn try_serve(program: &mut Command) -> Result<Served, String> {
    let child = program.stderr(Stdio::piped()).spawn();
    let mut child = Running(child.unwrap());
    let lines = BufReader::new(child.0.stderr.take().unwrap()).lines();
    let printed = Arc::new(Mutex::new(String::new()));
    let text = printed.clone();
    let mut lines = lines.map_while(std::io::Result::ok).inspect(move |line| {
        let mut text = text.lock().unwrap();
        text.push_str(line);
        text.push('\n');
    });
    let addr = lines.find_map(|line| {
        let addr = line.strip_prefix("solid-engine listening on tcp://");
        addr.map(String::from)
    });
    let Some(addr) = addr else {
        return Err(printed.lock().unwrap().clone());
    };
    std::thread::spawn(move || lines.for_each(drop));
    Ok((child, addr, printed))
}

/// The end of a program that must end by itself. After a minute, it is killed: it has no exit code.
pub fn end(program: &mut Child) -> ExitStatus {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = program.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > end {
            program.kill().unwrap();
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Exit code and texts of a program that must end by itself. Without the refusal that a test expects, a server starts and never ends.
pub fn finish(program: &mut Command) -> (Option<i32>, String) {
    let program = program.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = program.spawn().unwrap();
    end(&mut child);
    let Output {
        status,
        stdout,
        stderr,
    } = child.wait_with_output().unwrap();
    let text = String::from_utf8([stdout, stderr].concat()).unwrap();
    (status.code(), text)
}

pub fn stop(mut child: Running) {
    let pid = child.0.id().to_string();
    let signal = Command::new("kill").args(["-TERM", &pid]).status();
    assert!(signal.unwrap().success());
    assert!(end(&mut child.0).success());
}

/// Every file under `dir` with its content, `LOCK` excepted.
pub fn content(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(content(&path));
        } else if !path.ends_with("LOCK") {
            let bytes = std::fs::read(&path).unwrap();
            found.insert(path, bytes);
        }
    }
    found
}
