//! C2.5-c4 : témoins du porteur de sortie (chemin classique). Lecteur = `Cursor` (EOF après les requêtes), écrivain = doublure qui
//! enregistre les octets réellement acceptés (oracle indépendant des compteurs d'abandon). Les compteurs d'abandon sont globaux :
//! `cargo test --release -p solid-engine-server --lib c4_witness -- --test-threads=1`
use super::*;
use solid_engine_core::config::Config;
use solid_engine_protocol::{write_frame, Request};
use std::sync::atomic::{AtomicBool, AtomicUsize};

struct Sink {
    budget: Option<usize>,
    accepted: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
}

impl Write for Sink {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        let room = self.budget.map_or(b.len(), |x| x.saturating_sub(self.accepted.load(Ordering::SeqCst)));
        if room == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        }
        let n = room.min(b.len());
        self.accepted.fetch_add(n, Ordering::SeqCst);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

fn abandoned() -> (u64, u64, u64) {
    (OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), OUT_ABANDONED_ZERO.load(Ordering::SeqCst), OUT_ABANDONED_PARTIAL.load(Ordering::SeqCst))
}

/// Envoie `n` PushJob puis EOF ; rend (octets acceptés, abandons (queued, zero, partial), jobs présents).
fn run(budget: Option<usize>, n: u128) -> (usize, (u64, u64, u64), usize) {
    let engine = Engine::start({
        let mut c = Config::default();
        c.engine.shards = 1;
        c
    })
    .unwrap();
    let mut req = Vec::new();
    for i in 0..n {
        let p = PushRequest { job_id: 1 + i, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: vec![], payload: vec![1] };
        write_frame(&mut req, &Request::PushJob(p).to_frame(i as u64 + 1)).unwrap();
    }
    let (accepted, closed) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
    let before = abandoned();
    let sink = Sink { budget, accepted: accepted.clone(), closed: closed.clone() };
    let e = engine.clone();
    std::thread::spawn(move || serve_connection(e, std::io::Cursor::new(req), sink, None)).join().unwrap();
    let t = Instant::now();
    // Effet métier observé indépendamment, par le moteur.
    while (1..=n).filter(|id| engine.get(*id).is_ok()).count() < n as usize && t.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(2));
    }
    while !closed.load(Ordering::SeqCst) && t.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(100));
    let after = abandoned();
    let jobs = (1..=n).filter(|id| engine.get(*id).is_ok()).count();
    engine.shutdown();
    (accepted.load(Ordering::SeqCst), (after.0 - before.0, after.1 - before.1, after.2 - before.2), jobs)
}

use std::time::{Duration, Instant};

/// Clôture nominale : tout est accepté, aucune disposition d'abandon.
#[test]
fn c4_full_write_closes_every_carrier_without_abandon() {
    let (bytes, ab, jobs) = run(None, 3);
    assert!(bytes > 0);
    assert_eq!(ab, (0, 0, 0));
    assert_eq!(jobs, 3);
}

/// Abandon avant écriture : la socket refuse tout. Les 3 réponses sont abandonnées (une seule fois chacune), les 3 jobs existent.
#[test]
fn c4_abandon_before_write_is_recorded_once_and_effects_remain() {
    let (bytes, (q, z, p), jobs) = run(Some(0), 3);
    assert_eq!(bytes, 0);
    assert_eq!(p, 0, "aucun octet accepté");
    assert_eq!(q + z, 3, "chaque réponse a exactement une disposition : queued={q} zero={z}");
    assert_eq!(jobs, 3, "l'abandon n'annule pas l'opération");
}

/// Abandon après écriture partielle : 5 octets acceptés (moins qu'un en-tête), puis erreur.
#[test]
fn c4_abandon_after_partial_write_is_recorded_once_and_effects_remain() {
    let (bytes, (q, z, p), jobs) = run(Some(5), 3);
    assert_eq!(bytes, 5);
    assert_eq!(z, 0, "des octets ont été acceptés");
    assert!(p >= 1, "le lot tenté est abandonné après écriture partielle");
    assert_eq!(q + p, 3, "queued={q} partial={p}");
    assert_eq!(jobs, 3);
}

/// Double clôture impossible : `into_frame` consomme le porteur ; seul un porteur détruit sans clôture est compté, une fois.
#[test]
fn c4_carrier_is_closed_once() {
    let before = OUT_ABANDONED_QUEUED.load(Ordering::SeqCst);
    let c = OutCarrier(Some(OutMsg::Frame(Response::Pong.to_frame(0, 1))));
    let _f = c.into_frame();
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before, "clôturé : pas d'abandon");
    drop(OutCarrier(Some(OutMsg::Frame(Response::Pong.to_frame(0, 2)))));
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before + 1, "détruit sans clôture : un abandon");
}

/// Trame en attente (`Carry`) : abandonnée une fois si le writer se termine avant de l'écrire ; une trame reprise n'est pas comptée.
#[test]
fn c4_carry_abandon_is_recorded_once() {
    let before = OUT_ABANDONED_QUEUED.load(Ordering::SeqCst);
    let mut c = Carry(Some(Response::Pong.to_frame(0, 1)));
    let _taken = c.0.take();
    drop(c);
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before, "reprise : pas d'abandon");
    drop(Carry(Some(Response::Pong.to_frame(0, 2))));
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before + 1);
}

/// D498 : tailles (octets). Le porteur n'ajoute pas de champ : `Option<OutMsg>` utilise la niche de l'énumération.
#[test]
fn c4_sizes() {
    println!(
        "C4-SIZES EngineError={} CancelGate={} Out={} OutMsg={} OutCarrier={} Carry={} Frame={}",
        std::mem::size_of::<EngineError>(),
        std::mem::size_of::<crate::engine::CancelGate>(),
        std::mem::size_of::<Out>(),
        std::mem::size_of::<OutMsg>(),
        std::mem::size_of::<OutCarrier>(),
        std::mem::size_of::<Carry>(),
        std::mem::size_of::<Frame>()
    );
    assert_eq!(std::mem::size_of::<OutCarrier>(), std::mem::size_of::<OutMsg>(), "le porteur ne grossit pas le message");
}
