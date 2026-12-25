//! G3-b2-R1 / D1302: shared helpers for the real TCP witnesses (Linux, epoll reactors, SPSC enabled by the environment at startup).
//! No direct call to `Engine`: each request goes through a real TCP connection, the reactor, the lane (or the mailbox) and the shard.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::engine::spsc_hooks as h;
use solid_engine_server::Server;
use std::net::TcpStream;
use std::path::Path;
use std::sync::{Mutex, Once};
use std::time::Duration;

pub use h::*;

static LOCK: Mutex<()> = Mutex::new(());
static INIT: Once = Once::new();

pub fn serial() -> std::sync::MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

/// `G3B2_TCP_MODE=on` (default): SPSC explicitly enabled at startup. `off`: same reactors, MPSC only.
pub fn spsc_on() -> bool {
    INIT.call_once(|| {
        std::env::set_var("SOLID_ENGINE_REACTORS", "2");
        std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
        if std::env::var("G3B2_TCP_MODE").as_deref() == Ok("off") {
            std::env::remove_var("SOLID_ENGINE_SPSC");
        } else {
            std::env::set_var("SOLID_ENGINE_SPSC", "1");
        }
    });
    std::env::var("G3B2_TCP_MODE").as_deref() != Ok("off")
}

pub fn cfg(shards: usize, mode: Durability, dir: Option<&Path>) -> Config {
    let mut c = Config::default();
    c.engine.shards = shards;
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.storage.durability = mode;
    if mode != Durability::Memory {
        c.storage.sync_interval_ms = 5;
        c.storage.data_dir = Some(dir.expect("répertoire durable").to_string_lossy().into());
    } else {
        c.storage.data_dir = None;
    }
    c
}

pub fn start(shards: usize, mode: Durability, dir: Option<&Path>) -> Server {
    let _ = spsc_on();
    h::events_clear();
    Server::start(cfg(shards, mode, dir)).unwrap()
}

pub fn pr(id: u128, ch: u16, key: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts: 9,
        delay_ms: 0,
        partition_key: key.to_vec(),
        payload: vec![5; 12],
    }
}

pub struct Conn {
    pub s: TcpStream,
}

impl Conn {
    pub fn new(server: &Server) -> Self {
        let s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
        s.set_nodelay(true).unwrap();
        Conn { s }
    }
    /// Send stamp BEFORE the write: any server event of this request has a higher `seq`.
    pub fn send(&mut self, rid: u64, req: &Request) -> u64 {
        let t = h::tick();
        write_frame(&mut self.s, &req.to_frame(rid)).unwrap();
        t
    }
    /// Receive stamp AFTER reading the frame.
    pub fn recv(&mut self, wait: Duration) -> Option<(u64, Response, u64)> {
        self.s.set_read_timeout(Some(wait)).unwrap();
        let f = read_frame(&mut self.s, 1 << 24).ok()?;
        let t = h::tick();
        Some((
            f.request_id,
            Response::decode(f.msg_type, &f.body).unwrap(),
            t,
        ))
    }
    pub fn call(&mut self, rid: u64, req: &Request) -> (Response, u64, u64) {
        let t0 = self.send(rid, req);
        let (r, resp, t1) = self
            .recv(Duration::from_secs(10))
            .expect("réponse attendue");
        assert_eq!(r, rid, "identité de requête");
        (resp, t0, t1)
    }
    /// `call`, repeated as long as the answer is `Overloaded`, which means "not executed". On a busy machine the reactor gives the
    /// place of a finished wait back late, and a sequential client meets its limit of 32: neither an absence nor a failure.
    pub fn admitted(&mut self, rid: u64, req: &Request) -> (Response, u64, u64) {
        for _ in 0..20_000 {
            match self.call(rid, req) {
                (Response::Error(e), ..) if e.code == ErrorCode::Overloaded => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                answer => return answer,
            }
        }
        panic!("toujours refusée : {req:?}");
    }
}
