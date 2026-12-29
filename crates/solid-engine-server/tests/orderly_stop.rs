//! Orderly stop: every acknowledged operation is on the disk, the next start is accepted, and the stop always ends. A suspension is not a stop.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

const WINDOW: usize = 200;

fn temp_dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("solid-engine-stop-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn push(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 1,
        delay_ms: 0,
        partition_key: vec![id as u8],
        payload: vec![7; 256],
    })
}

/// Pushes with `WINDOW` requests in flight until the connection closes; returns the acknowledged jobs.
fn push_until_closed(addr: &str, first: u128) -> Vec<u128> {
    let mut c = Client::new(TcpStream::connect(addr).unwrap());
    let (mut id, mut flying, mut acked) = (first, 0, vec![]);
    loop {
        while flying < WINDOW {
            if c.send(&push(id)).is_err() {
                return acked;
            }
            (id, flying) = (id + 1, flying + 1);
        }
        match c.recv() {
            Ok((_, Response::Push(o))) => acked.push(o.job_id),
            Ok(_) => {}
            Err(_) => return acked,
        }
        flying -= 1;
    }
}

fn start(dir: &Path, mode: &str) -> (Child, String) {
    let server = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
    start_with(server, dir, mode)
}

fn spawn(command: &mut Command, dir: &Path, mode: &str) -> Child {
    let cfg = dir.join("engine.toml");
    let toml = format!(
        "[engine]\nshards = 2\n[server]\ntcp_addr = \"127.0.0.1:0\"\n\
         [storage]\ndurability = \"{mode}\"\ndata_dir = \"{}\"\n",
        dir.join("data").display()
    );
    std::fs::write(&cfg, toml).unwrap();
    let command = command.arg("--config").arg(&cfg);
    command.stderr(Stdio::piped()).spawn().unwrap()
}

fn start_with(mut command: Command, dir: &Path, mode: &str) -> (Child, String) {
    let mut child = spawn(&mut command, dir, mode);
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let addr = lines
        .by_ref()
        .map_while(std::io::Result::ok)
        .find_map(|l| {
            Some(
                l.strip_prefix("solid-engine listening on tcp://")?
                    .to_string(),
            )
        })
        .expect("démarrage refusé");
    // The pipe stays read: the server prints during its stop.
    std::thread::spawn(move || lines.for_each(drop));
    (child, addr)
}

fn send(signal: &str, child: &Child) {
    let pid = child.id().to_string();
    let sent = Command::new("kill").args([signal, &pid]).status();
    assert!(sent.unwrap().success());
}

fn stop(child: Child) -> ExitStatus {
    send("-TERM", &child);
    wait(child)
}

fn wait(mut child: Child) -> ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > deadline {
            child.kill().unwrap();
            panic!("arrêt non terminé après 20 s");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn sigterm_under_load_keeps_every_acknowledged_job() {
    for mode in ["balanced", "strict"] {
        let dir = temp_dir(mode);
        let (server, addr) = start(&dir, mode);
        let producers: Vec<_> = (1..=4u128)
            .map(|t| {
                let addr = addr.clone();
                std::thread::spawn(move || push_until_closed(&addr, t << 64))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        let status = stop(server);
        assert!(status.success(), "{mode} : {status}");
        let acked: Vec<u128> = producers
            .into_iter()
            .flat_map(|p| p.join().unwrap())
            .collect();
        assert!(acked.len() > 100, "{mode} : {} push confirmés", acked.len());

        let (server, addr) = start(&dir, mode);
        let mut c = Client::new(TcpStream::connect(&addr).unwrap());
        let Response::Stats(s) = c
            .call(&Request::GetQueueStats { channel_id: None })
            .unwrap()
        else {
            panic!()
        };
        // Every push is distinct: fewer jobs than acknowledgements means a loss. The last ones are checked by name.
        assert!(
            s.ready >= acked.len() as u64,
            "{mode} : {} jobs pour {} push confirmés",
            s.ready,
            acked.len()
        );
        for id in acked.iter().rev().take(200) {
            let r = c.call(&Request::GetJob { job_id: *id }).unwrap();
            assert!(
                matches!(&r, Response::Job(v) if v.state == JobState::Ready),
                "{mode} : {r:?}"
            );
        }
        assert!(stop(server).success(), "arrêt sans charge");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn a_stop_with_a_full_mailbox_ends() {
    for round in 0..15 {
        let mut cfg = Config::default();
        cfg.engine.shards = 2;
        cfg.engine.mailbox_capacity = 4;
        cfg.server.tcp_addr = Some("127.0.0.1:0".into());
        cfg.storage.durability = Durability::Memory;
        let server = Server::start(cfg).unwrap();
        let addr = server.tcp_addr().unwrap().to_string();
        for t in 1..=8u128 {
            let addr = addr.clone();
            std::thread::spawn(move || push_until_closed(&addr, t << 64));
        }
        std::thread::sleep(Duration::from_millis(40));
        let (done, ended) = channel();
        std::thread::spawn(move || {
            server.shutdown();
            let _ = done.send(());
        });
        assert!(
            ended.recv_timeout(Duration::from_secs(10)).is_ok(),
            "tour {round} : arrêt non terminé après 10 s"
        );
    }
}

/// The disk refuses to write before the stop. The limit on the size of a file gives an error to every later write, like a full disk; without
/// `trap`, the signal that comes with it would end the process.
#[test]
fn a_stop_with_a_failed_journal_is_not_reported_as_orderly() {
    for mode in ["balanced", "strict"] {
        let dir = temp_dir(&format!("failed-{mode}"));
        let mut limited = Command::new("sh");
        limited.args(["-c", "trap '' XFSZ; ulimit -f 128; exec \"$0\" \"$@\""]);
        limited.arg(env!("CARGO_BIN_EXE_solid-engine-server"));
        let (server, addr) = start_with(limited, &dir, mode);
        let mut c = Client::new(TcpStream::connect(&addr).unwrap());
        // `balanced` confirms before it writes: on a slow disk, the error comes after thousands of pushes.
        let limit = Instant::now() + Duration::from_secs(60);
        let refused = (1..)
            .take_while(|_| Instant::now() < limit)
            .map(|id| c.call(&push(id)).unwrap())
            .find(|r| !matches!(r, Response::Push(_)));
        assert!(
            matches!(&refused, Some(Response::Error(e)) if e.code == ErrorCode::Internal),
            "{mode} : {refused:?}"
        );
        assert_eq!(stop(server).code(), Some(1), "{mode}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Starts a server and suspends it before it listens: what it has printed proves that its start is not finished.
fn suspended_start(dir: &Path) -> (Child, Receiver<String>) {
    for _ in 0..20 {
        let mut command = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        let mut child = spawn(&mut command, dir, "balanced");
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let (print, printed) = channel();
        std::thread::spawn(move || {
            lines
                .map_while(std::io::Result::ok)
                .try_for_each(|l| print.send(l))
        });
        let first = printed.recv().unwrap();
        send("-STOP", &child);
        std::thread::sleep(Duration::from_millis(50));
        let mut before = printed.try_iter().chain([first]);
        if before.all(|l| !l.contains("listening")) {
            return (child, printed);
        }
        send("-CONT", &child);
        assert!(stop(child).success());
    }
    panic!("the server always listens before it is suspended");
}

#[test]
fn a_signal_during_the_start_is_an_orderly_stop() {
    let dir = temp_dir("start");
    let (server, addr) = start(&dir, "balanced");
    let mut c = Client::new(TcpStream::connect(&addr).unwrap());
    // One key: its shard has much to read at the next start, the other one nothing.
    for batch in 0..400u128 {
        let jobs = (1..=250).map(|n| match push(batch * 250 + n) {
            Request::PushJob(mut job) => {
                job.partition_key = vec![1];
                job
            }
            _ => unreachable!(),
        });
        let answer = c.call(&Request::PushBatch(jobs.collect())).unwrap();
        assert!(matches!(answer, Response::PushBatch(v) if v.iter().all(Result::is_ok)));
    }
    assert!(stop(server).success());
    // A second signal ends the process at once. It is repeated: a signal is lost while the previous one is not handled.
    for repeated in [true, false] {
        let (mut child, printed) = suspended_start(&dir);
        send("-TERM", &child);
        send("-CONT", &child);
        while repeated && child.try_wait().unwrap().is_none() {
            send("-TERM", &child);
        }
        let status = wait(child);
        assert_eq!(status.code(), (!repeated).then_some(0), "{status}");
        let after: Vec<String> = printed.iter().collect();
        let stopped = after.last().is_some_and(|l| l == "stopped");
        assert_eq!(stopped, !repeated, "{after:?}");
    }
    let (server, addr) = start(&dir, "balanced");
    let mut c = Client::new(TcpStream::connect(&addr).unwrap());
    let stats = c.call(&Request::GetQueueStats { channel_id: None });
    assert!(matches!(stats.unwrap(), Response::Stats(s) if s.ready == 100_000));
    assert!(stop(server).success());
    let _ = std::fs::remove_dir_all(&dir);
}

/// On Linux, a process that was suspended and goes on finds the reads that waited for its clients interrupted.
#[test]
fn a_suspended_server_keeps_its_clients() {
    let dir = temp_dir("suspended");
    let (server, addr) = start(&dir, "balanced");
    let mut c = Client::new(TcpStream::connect(&addr).unwrap());
    for _ in 0..3 {
        assert_eq!(c.call(&Request::Ping).unwrap(), Response::Pong);
        send("-STOP", &server);
        let pid = server.id().to_string();
        let mut state = Command::new("ps");
        state.args(["-o", "state=", "-p", &pid]);
        while !state.output().unwrap().stdout.starts_with(b"T") {
            std::thread::sleep(Duration::from_millis(1));
        }
        send("-CONT", &server);
    }
    assert_eq!(c.call(&Request::Ping).unwrap(), Response::Pong);
    assert!(stop(server).success());
    let _ = std::fs::remove_dir_all(&dir);
}
