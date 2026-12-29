//! Between the program and PostgreSQL. It counts the messages of both, and one of them never arrives: the program is killed at this moment, or its
//! connection is cut.
use crate::site::Site;
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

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

    /// What dies at this message.
    pub fn watch(&self, process: u32) {
        self.process.store(process, SeqCst);
    }

    pub fn has_struck(&self) -> bool {
        self.left.load(SeqCst) < 1
    }
}
