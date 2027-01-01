//! Between the program and PostgreSQL. It counts the messages of both, and one of them never arrives: the program is killed at this moment, or its
//! connection is cut.
use crate::outbox_databases::commands::Interruptions;
use crate::program_common::finish;
use crate::site::Site;
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

/// A message that never comes.
pub const FAR: usize = 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Kill,
    Cut,
}

pub struct Proxy {
    dir: PathBuf,
    /// Messages to come, the one that never arrives included. Below 1, it has come.
    left: AtomicI64,
    kills: AtomicBool,
    /// Nothing goes through.
    away: AtomicBool,
    /// The program, once it is known.
    process: AtomicU32,
}

impl Proxy {
    pub fn start(site: &Site) -> Arc<Self> {
        const SOCKET: &str = ".s.PGSQL.5432";
        let (dir, server) = (site.0.dir.join("proxy"), site.0.dir.join(SOCKET));
        std::fs::create_dir(&dir).unwrap();
        let listener = UnixListener::bind(dir.join(SOCKET)).unwrap();
        let proxy = Arc::new(Self {
            dir,
            left: AtomicI64::new(i64::MAX),
            kills: AtomicBool::new(false),
            away: AtomicBool::new(false),
            process: AtomicU32::new(0),
        });
        let shared = proxy.clone();
        std::thread::spawn(move || {
            for client in listener.incoming() {
                // The server may be away: the program loses its connection.
                let (client, Ok(server)) = (client.unwrap(), UnixStream::connect(&server)) else {
                    continue;
                };
                for (from, to) in [(&client, &server), (&server, &client)] {
                    let (from, to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
                    let proxy = shared.clone();
                    std::thread::spawn(move || proxy.carry(from, to));
                }
            }
        });
        proxy
    }

    fn carry(&self, mut from: UnixStream, mut to: UnixStream) {
        let mut bytes = [0; 1 << 16];
        while let Ok(length @ 1..) = from.read(&mut bytes) {
            if self.away.load(SeqCst) {
                break;
            }
            if self.left.fetch_sub(1, SeqCst) == 1 {
                self.strike();
                break;
            }
            if to.write_all(&bytes[..length]).is_err() {
                break;
            }
        }
        for stream in [from, to] {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    fn strike(&self) {
        while self.kills.load(SeqCst) {
            match self.process.load(SeqCst) {
                0 => std::thread::sleep(Duration::from_millis(1)),
                process => {
                    // It may have ended by itself.
                    let kill = ["-KILL", &process.to_string()];
                    let _ = Command::new("kill").args(kill).status();
                    return;
                }
            }
        }
    }

    /// The program connects through here, and loses this message, counted from 1.
    pub fn between(&self, program: &mut Command, fault: Fault, message: usize) {
        let url = format!("host={} user=relay dbname=postgres", self.dir.display());
        program.env("ORDERS_URL", url);
        self.process.store(0, SeqCst);
        self.kills.store(fault == Fault::Kill, SeqCst);
        self.left.store(message as i64, SeqCst);
    }

    /// Every connection is cut at its next message, until it is over.
    pub fn away(&self, away: bool) {
        self.away.store(away, SeqCst);
    }

    /// What dies at this message.
    pub fn watch(&self, process: u32) {
        self.process.store(process, SeqCst);
    }

    /// Runs a program that has this fault at one of its messages, counted from 1.
    pub fn run(&self, program: &mut Command, fault: Fault, number: usize) -> Output {
        self.between(program, fault, number);
        let program = program.stdout(Stdio::piped()).stderr(Stdio::piped());
        let program = program.spawn().unwrap();
        self.watch(program.id());
        program.wait_with_output().unwrap()
    }

    /// The same. False if it has ended before.
    fn interrupt(&self, program: &mut Command, fault: Fault, number: usize) -> bool {
        let ended = self.run(program, fault, number);
        let struck = self.left.load(SeqCst) < 1;
        assert_ne!(struck, ended.status.success(), "{number}: {ended:?}");
        struck
    }

    /// Messages since the program was told to connect through here.
    pub fn count(&self, message: usize) -> usize {
        message - self.left.load(SeqCst) as usize
    }
}

/// A command loses one of its messages, each one in turn.
pub fn interruptions(site: &Site, fault: Fault) -> Interruptions {
    let proxy = Proxy::start(site);
    let whole = proxy.clone();
    Interruptions {
        interrupt: Box::new(move |program, number| proxy.interrupt(program, fault, number)),
        count: Box::new(move |program| {
            whole.between(program, fault, FAR);
            let (code, text) = finish(program);
            assert_eq!(code, Some(0), "{text}");
            Some(whole.count(FAR))
        }),
        are_changes: false,
        are_exact: true,
    }
}
