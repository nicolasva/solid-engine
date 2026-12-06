//! G3-b2-R1 / D1302 : aides communes des témoins TCP réels (Linux, réacteurs epoll, SPSC activé par l'environnement au démarrage).
//! Aucun appel direct à `Engine` : chaque requête traverse une vraie connexion TCP, le réacteur, la lane (ou la mailbox) et le shard.
#![allow(dead_code)]
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::engine::spsc_hooks as h;
use solid_engine_server::Server;
use std::net::TcpStream;
use std::path::Path;
use std::sync::{Mutex, Once};
use std::time::Duration;

pub use h::{Event, K_ACK, K_CANCEL, K_CLAIM, K_CLAIM_BATCH, K_EXTEND, K_GET, K_NACK, K_PUSH, K_PUSH_BATCH, K_STATS, STAGE_APPLY, STAGE_AUTH, STAGE_CONSUME, STAGE_PUB_LANE, STAGE_PUB_MAILBOX};

static LOCK: Mutex<()> = Mutex::new(());
static INIT: Once = Once::new();

pub fn serial() -> std::sync::MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

/// `G3B2_TCP_MODE=on` (défaut) : SPSC activé explicitement au démarrage. `off` : mêmes réacteurs, MPSC seul.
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
    PushRequest { job_id: id, channel_id: ch, priority: 0, max_attempts: 9, delay_ms: 0, partition_key: key.to_vec(), payload: vec![5; 12] }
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
    /// Estampille d'envoi AVANT l'écriture : tout événement serveur de cette requête a un `seq` supérieur.
    pub fn send(&mut self, rid: u64, req: &Request) -> u64 {
        let t = h::tick();
        write_frame(&mut self.s, &req.to_frame(rid)).unwrap();
        t
    }
    /// Estampille de réception APRÈS la lecture de la trame.
    pub fn recv(&mut self, wait: Duration) -> Option<(u64, Response, u64)> {
        self.s.set_read_timeout(Some(wait)).unwrap();
        let f = read_frame(&mut self.s, 1 << 24).ok()?;
        let t = h::tick();
        Some((f.request_id, Response::decode(f.msg_type, &f.body).unwrap(), t))
    }
    pub fn call(&mut self, rid: u64, req: &Request) -> (Response, u64, u64) {
        let t0 = self.send(rid, req);
        let (r, resp, t1) = self.recv(Duration::from_secs(10)).expect("réponse attendue");
        assert_eq!(r, rid, "identité de requête");
        (resp, t0, t1)
    }
}

/// Événements de (genre, identité) strictement entre `t0` et `t1`.
pub fn window(kind: u8, id: u128, t0: u64, t1: u64) -> Vec<Event> {
    h::events().into_iter().filter(|e| e.kind == kind && e.id == id && e.seq > t0 && e.seq < t1).collect()
}

pub fn stage(evs: &[Event], st: u8) -> Vec<Event> {
    evs.iter().copied().filter(|e| e.stage == st).collect()
}

/// Chemin attendu d'une commande éligible isolée : publication -> (consommation) -> application -> autorisation -> réception client.
/// Retourne une description (journalisée) ou panique avec le détail du témoin.
pub fn assert_path(name: &str, kind: u8, id: u128, t0: u64, t1: u64, eligible_on: bool) -> String {
    let evs = window(kind, id, t0, t1);
    let lane = stage(&evs, STAGE_PUB_LANE);
    let mbx = stage(&evs, STAGE_PUB_MAILBOX);
    let con = stage(&evs, STAGE_CONSUME);
    let app = stage(&evs, STAGE_APPLY);
    let aut = stage(&evs, STAGE_AUTH);
    let ctx = format!("{name}: événements {evs:?}");
    assert_eq!(app.len(), 1, "application unique : {ctx}");
    assert_eq!(aut.len(), 1, "autorisation de réponse unique : {ctx}");
    let (pub_seq, via) = if eligible_on {
        assert_eq!((lane.len(), mbx.len()), (1, 0), "publication par la lane uniquement : {ctx}");
        assert_eq!(app[0].src, h::SRC_LANE, "appliquée depuis la lane : {ctx}");
        (lane[0].seq, "SPSC")
    } else {
        assert_eq!((lane.len(), mbx.len()), (0, 1), "publication par la mailbox uniquement : {ctx}");
        assert_eq!(app[0].src, h::SRC_MAILBOX, "appliquée depuis la mailbox : {ctx}");
        (mbx[0].seq, "MPSC")
    };
    assert!(t0 < pub_seq && pub_seq < app[0].seq && app[0].seq < aut[0].seq && aut[0].seq < t1, "ordre publication < application < autorisation < réception : {ctx}");
    if let Some(c) = con.first() {
        assert!(pub_seq < c.seq && c.seq < app[0].seq, "consommation physique entre publication et application : {ctx}");
    }
    format!("{name}: voie={via} pub={pub_seq} consommation={} application={} autorisation={} reception_client={t1}", con.first().map_or("(drainée par barrière)".to_string(), |c| c.seq.to_string()), app[0].seq, aut[0].seq)
}
