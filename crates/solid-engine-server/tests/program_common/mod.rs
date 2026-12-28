//! The server program, for the tests of its command line.
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

/// The program: a test that fails does not leave it behind.
pub struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts the program and waits until it accepts connections. Returns its address and what it printed before.
pub fn serve(program: &mut Command) -> (Running, String, Vec<String>) {
    let child = program.stderr(Stdio::piped()).spawn();
    let mut child = Running(child.unwrap());
    let lines = BufReader::new(child.0.stderr.take().unwrap()).lines();
    let mut lines = lines.map_while(std::io::Result::ok);
    let mut printed = Vec::new();
    let addr = lines.find_map(|line| {
        let addr = line.strip_prefix("solid-engine listening on tcp://");
        let addr = addr.map(String::from);
        printed.push(line);
        addr
    });
    let addr = addr.unwrap_or_else(|| panic!("start refused: {printed:?}"));
    // The pipe stays read: the server prints during its stop.
    std::thread::spawn(move || lines.for_each(drop));
    (child, addr, printed)
}

/// Exit code and texts of a program that must end by itself. Without the refusal that a test expects, a server starts and never ends: it is
/// killed after a minute, and has no exit code.
pub fn finish(program: &mut Command) -> (Option<i32>, String) {
    let program = program.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = program.spawn().unwrap();
    let end = Instant::now() + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > end {
            child.kill().unwrap();
        }
        std::thread::sleep(Duration::from_millis(2));
    }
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
    assert!(child.0.wait().unwrap().success());
}
