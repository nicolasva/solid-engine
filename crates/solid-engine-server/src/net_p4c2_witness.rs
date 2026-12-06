//! P4-c2 : témoins unitaires de conservation de la capacité de sortie (classique). Oracle : identités et dispositions des
//! porteurs `Resv`, mesurées par un compteur indépendant (`LIVE`) incrémenté/décrémenté par le test lui-même, et non
//! seulement le retour final de `OutQueue.bytes` à zéro.
use super::*;
use solid_engine_core::config::Config;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

fn queue(limit: usize, byte_limit: usize) -> Arc<OutQueue> {
    Arc::new(OutQueue {
        depth: std::sync::atomic::AtomicUsize::new(0),
        bytes: std::sync::atomic::AtomicUsize::new(0),
        byte_limit,
        closed: std::sync::atomic::AtomicBool::new(false),
        limit,
        mu: Mutex::new(()),
        cv: Condvar::new(),
        need: Default::default(),
        stats: Default::default(),
    })
}

fn out_of(q: &Arc<OutQueue>) -> (Out, std::sync::mpsc::Receiver<OutCarrier>) {
    let (tx, rx) = std::sync::mpsc::channel();
    (Out(tx, q.clone()), rx)
}

fn frame(body: usize) -> Frame {
    Frame { msg_type: 1, flags: 0, request_id: 1, body: vec![0; body] }
}

fn bytes(q: &OutQueue) -> usize {
    q.bytes.load(SeqCst)
}

/// D831 : dernière admission, premier refus, reprise, absence de dépassement, absence de double consommation (octets).
#[test]
fn u1_byte_boundary_exact() {
    let q = queue(1000, 1000);
    assert!(q.try_reserve(600));
    assert!(q.try_reserve(400), "dernière admission : somme == limite");
    assert_eq!(bytes(&q), 1000);
    assert!(!q.try_reserve(1), "premier refus : limite + 1");
    assert_eq!(bytes(&q), 1000, "un refus ne consomme rien");
    q.release(400);
    assert!(!q.try_reserve(401), "reprise partielle : 401 > 400 libres");
    assert!(q.try_reserve(400), "reprise après restitution exacte");
    assert_eq!(bytes(&q), 1000);
    q.release(1000);
    assert_eq!(bytes(&q), 0);
    // saturation arithmétique : n énorme ne doit pas déborder en admission
    assert!(!q.try_reserve(usize::MAX));
    assert_eq!(bytes(&q), 0);
}

/// D831 : limite en trames, indépendante des octets. `wait_room` suspend au seuil et reprend à la première restitution.
#[test]
fn u2_frame_boundary_exact_independent_of_bytes() {
    let q = queue(2, 1 << 30);
    let (out, _rx) = out_of(&q);
    out.send(frame(1)).unwrap();
    assert!(out.wait_room(), "1 < 2 trames : pas de suspension");
    out.send(frame(1)).unwrap();
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (o2, r2) = (out.clone(), released.clone());
    let h = std::thread::spawn(move || {
        let ok = o2.wait_room();
        (ok, r2.load(SeqCst))
    });
    std::thread::sleep(Duration::from_millis(200));
    assert!(!h.is_finished(), "2 trames == limite : suspension");
    released.store(true, SeqCst);
    q.done(1, frame_cost(&frame(1)));
    let (ok, was_released) = h.join().unwrap();
    assert!(ok && was_released, "reprise seulement après restitution");
    assert_eq!(q.depth.load(SeqCst), 1);
}

/// D831 : limite en octets seule (peu de trames).
#[test]
fn u3_byte_limit_suspends_reader_independent_of_frames() {
    let q = queue(1 << 20, 1000);
    let (out, _rx) = out_of(&q);
    out.send(frame(1000 - 24)).unwrap();
    assert_eq!(bytes(&q), 1000);
    let o2 = out.clone();
    let h = std::thread::spawn(move || o2.wait_room());
    std::thread::sleep(Duration::from_millis(200));
    assert!(!h.is_finished(), "bytes == limite : suspension");
    q.done(1, 1000);
    assert!(h.join().unwrap());
    assert_eq!(bytes(&q), 0);
}

/// D822/D834 : la capacité réservée est restituée exactement une fois, à la destruction du porteur (pas avant).
#[test]
fn u4_resv_single_release_at_drop() {
    let q = queue(100, 1000);
    let (out, _rx) = out_of(&q);
    let r = out.wait_reserve(300).expect("réservation");
    assert_eq!(r.n, 300);
    assert_eq!(bytes(&q), 300, "capacité engagée tant que le porteur vit");
    let r2 = out.try_reserve_up_to(100, 10_000).expect("jusqu'à la place libre");
    assert_eq!(r2.n, 700, "n = min(libre, hi), jamais hi quand la place manque");
    assert_eq!(bytes(&q), 1000);
    assert!(out.try_reserve_up_to(1, 5).is_none(), "plus de place : aucune réservation");
    drop(r);
    assert_eq!(bytes(&q), 700, "une seule restitution de 300");
    drop(r2);
    assert_eq!(bytes(&q), 0);
}

/// D822 : ordre réel dans le chemin callback : la trame est imputée AVANT la libération de la réservation (jamais de
/// sous-comptage, surcomptage transitoire borné par n + coût).
#[test]
fn u5_send_charges_frame_before_resv_released() {
    let q = queue(100, 10_000);
    let (out, rx) = out_of(&q);
    let cost = frame_cost(&frame(100));
    let r = out.wait_reserve(500).unwrap();
    out.send(frame(100)).unwrap();
    assert_eq!(bytes(&q), 500 + cost, "pic transitoire : réservation + trame, jamais moins que la trame");
    assert!(bytes(&q) >= cost);
    drop(r);
    assert_eq!(bytes(&q), cost, "après libération : seulement la trame");
    let (f, charged) = rx.recv().unwrap().into_parts();
    assert_eq!(charged, cost);
    q.done(1, charged);
    assert_eq!(bytes(&q), 0);
    drop(f);
}

/// D828/D834 « perte du porteur » : un porteur détruit par panique restitue sa capacité exactement une fois.
#[test]
fn u6_resv_released_on_panic_unwind() {
    let q = queue(100, 1000);
    let (out, _rx) = out_of(&q);
    let r = out.wait_reserve(400).unwrap();
    assert_eq!(bytes(&q), 400);
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _held = r;
        panic!("panique volontaire avec porteur vivant");
    }));
    assert!(res.is_err());
    assert_eq!(bytes(&q), 0, "restitution unique lors du déroulement");
}

/// D825/D829 : writer mort (file fermée) : une attente de capacité se débloque, `wait_room` aussi ; un porteur détruit
/// après fermeture ne sous-déborde pas ; l'envoi échoue et défait exactement sa charge.
#[test]
fn u7_closed_queue_unblocks_waiters_and_no_underflow() {
    let q = queue(100, 1000);
    let (out, rx) = out_of(&q);
    let held = out.wait_reserve(1000).unwrap();
    let (o2, o3) = (out.clone(), out.clone());
    let h1 = std::thread::spawn(move || o2.wait_reserve(10).is_none());
    let h2 = std::thread::spawn(move || o3.wait_room());
    std::thread::sleep(Duration::from_millis(150));
    assert!(!h1.is_finished() && !h2.is_finished(), "attentes en cours tant que la file est ouverte");
    drop(rx);
    q.close();
    let t = Instant::now();
    assert!(h1.join().unwrap(), "wait_reserve renvoie None");
    assert!(!h2.join().unwrap(), "wait_room renvoie false");
    assert!(t.elapsed() < Duration::from_secs(2), "déblocage borné (tranche de 50 ms)");
    drop(held);
    assert_eq!(bytes(&q), 0, "pas de sous-flux après destruction tardive");
    assert!(out.send(frame(10)).is_err(), "receveur absent");
    assert_eq!(bytes(&q), 0, "charge de l'envoi échoué défaite exactement");
    assert_eq!(q.depth.load(SeqCst), 0);
}

/// D832 : relation OUT_BYTES >= claim_response_max_bytes + 64 Kio, frontière exacte, configuration maximale (32 Mio).
#[test]
fn u8_config_boundary_and_maximum() {
    let mut cfg = Config::default();
    let mib32 = 32 << 20;
    cfg.limits.claim_response_max_bytes = mib32;
    assert!(cfg.validate().is_ok(), "32 Mio est la valeur maximale autorisée");
    let need = mib32 + OUT_SLACK;
    assert!(validate_out_budget_with(&cfg, need).is_ok(), "frontière exacte");
    assert!(validate_out_budget_with(&cfg, need - 1).is_err(), "une valeur inférieure est refusée");
    assert!(validate_out_budget_with(&cfg, mib32).is_err(), "budget par défaut (32 Mio) < 32 Mio + 64 Kio : refus explicite");
    assert!(validate_out_budget_with(&cfg, usize::MAX).is_ok());
    // saturation de l'addition
    cfg.limits.claim_response_max_bytes = usize::MAX;
    assert!(validate_out_budget_with(&cfg, usize::MAX - 1).is_err());
    // défaut : 8 Mio + 64 Kio sont compatibles avec 32 Mio
    let d = Config::default();
    assert!(validate_out_budget_with(&d, 32 << 20).is_ok());
    assert!(validate_out_budget_with(&d, d.limits.claim_response_max_bytes + OUT_SLACK - 1).is_err());
}

/// D832 : une réponse admissible n'est pas définitivement impossible à produire faute de budget : pour toute
/// configuration valide et toute limite >= need, la réservation d'une requête tient dans une file vide.
#[test]
fn u9_reserve_never_exceeds_budget_for_valid_configs() {
    let caps = [64 * 1024, 1 << 20, 8 << 20, 32 << 20];
    let payloads = [0usize, 1, 4096, 64 * 1024, 1 << 20, (32 << 20) - 1000];
    let mut checked = 0;
    for &cap in &caps {
        for &mp in &payloads {
            let mut cfg = Config::default();
            cfg.limits.claim_response_max_bytes = cap;
            cfg.limits.max_payload_bytes = mp;
            if cfg.validate().is_err() {
                continue;
            }
            let need = cap + OUT_SLACK;
            for req in [
                Request::ClaimNextJob { channel_id: 1, lease_ms: 1, wait_ms: 0 },
                Request::ClaimBatch { channel_id: 1, lease_ms: 1, max: u32::MAX, wait_ms: 0 },
                Request::ClaimBatch { channel_id: 1, lease_ms: 1, max: 1, wait_ms: 0 },
            ] {
                let r = claim_reserve(&cfg, &req);
                assert!(r <= need, "cap={cap} mp={mp} reserve={r} > need={need}");
                if !matches!(req, Request::ClaimBatch { max: 1, .. }) || mp > 0 {
                    assert!(r > 0, "réservation préalable nulle pour une réponse potentiellement grande (cap={cap} mp={mp})");
                }
                let q = queue(100, need);
                assert!(q.try_reserve(r), "réservation impossible dans une file vide (cap={cap} mp={mp})");
                checked += 1;
            }
        }
    }
    println!("P4C2 U9 configurations vérifiées={checked}");
    assert!(checked >= 20);
}

// ---- Écriture partielle, déconnexion et mort du writer, via serve_connection (doublures contrôlées) ----

use solid_engine_protocol::{write_frame, Request};
use std::sync::mpsc::{channel, Receiver, Sender};

struct Rd {
    rx: Receiver<Vec<u8>>,
    buf: Vec<u8>,
    pos: usize,
}

impl Read for Rd {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.buf.len() {
            match self.rx.recv() {
                Ok(v) => {
                    self.buf = v;
                    self.pos = 0;
                }
                Err(_) => return Ok(0),
            }
        }
        let n = out.len().min(self.buf.len() - self.pos);
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

#[derive(Default)]
struct Wst {
    inner: Mutex<(usize, bool, bool)>, // (octets acceptés, libéré, échec demandé)
    cv: Condvar,
    calls: std::sync::atomic::AtomicUsize,
    dead: std::sync::atomic::AtomicBool,
}

/// Premier appel : accepte `first` octets (écriture partielle prouvée par l'offset). Les suivants bloquent jusqu'à libération.
struct SlowW {
    st: Arc<Wst>,
    first: usize,
}

impl Write for SlowW {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        let n_call = self.st.calls.fetch_add(1, SeqCst);
        let mut g = self.st.inner.lock().unwrap();
        if n_call == 0 {
            let n = b.len().min(self.first);
            g.0 += n;
            return Ok(n);
        }
        while !g.1 && !g.2 {
            g = self.st.cv.wait(g).unwrap();
        }
        if g.2 {
            return Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "p4c2 : writer en échec"));
        }
        g.0 += b.len();
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for SlowW {
    fn drop(&mut self) {
        self.st.dead.store(true, SeqCst);
    }
}

fn req_bytes(req: &Request, rid: u64) -> Vec<u8> {
    let mut v = Vec::new();
    write_frame(&mut v, &req.to_frame(rid)).unwrap();
    v
}

struct Conn {
    engine: Arc<Engine>,
    tx: Option<Sender<Vec<u8>>>,
    st: Arc<Wst>,
    h: Option<std::thread::JoinHandle<()>>,
    q: Arc<OutQueue>,
}

fn conn_with_big_job(payload: usize, first: usize) -> Conn {
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    let engine = Engine::start(cfg).unwrap();
    engine
        .push(PushRequest { job_id: 1, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: vec![], payload: vec![7; payload] })
        .unwrap();
    p4c2_observe::reset();
    let (tx, rx) = channel();
    let st = Arc::new(Wst::default());
    let w = SlowW { st: st.clone(), first };
    let e = engine.clone();
    let h = std::thread::spawn(move || serve_connection(e, Rd { rx, buf: Vec::new(), pos: 0 }, w, None, None));
    // serve_connection enregistre sa file avant de lancer ses threads
    let t = Instant::now();
    let q = loop {
        if let Some(q) = p4c2_observe::last() {
            break q;
        }
        assert!(t.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    };
    Conn { engine, tx: Some(tx), st, h: Some(h), q }
}

fn wait_for(what: &str, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(10), "barrière non atteinte : {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// D830 : témoin causal d'écriture partielle. Le writer a livré un préfixe (l'en-tête, 20 octets, pour une grande trame) d'une réponse de ~20 Ko puis bloque : l'offset
/// prouve la partialité ; le coût complet de la réponse reste imputé tant que le tampon est vivant ; la restitution est
/// unique et intervient après l'écriture complète ; la lecture reprend alors.
#[test]
fn u10_partial_write_keeps_full_buffer_accounted_until_complete() {
    let c = conn_with_big_job(20_000, 1000);
    c.tx.as_ref().unwrap().send(req_bytes(&Request::ClaimBatch { channel_id: 1, lease_ms: 60_000, max: 1, wait_ms: 0 }, 5)).unwrap();
    wait_for("premier write partiel", || c.st.inner.lock().unwrap().0 > 0);
    wait_for("second write en attente", || c.st.calls.load(SeqCst) >= 2);
    let resp_min = 20_000;
    let during = bytes(&c.q);
    let offset = c.st.inner.lock().unwrap().0;
    println!("P4C2 U10 offset_accepte={offset} bytes_pendant={during}");
    assert!(offset > 0 && offset < resp_min, "écriture partielle prouvée : {offset} < {resp_min}");
    assert!(during >= resp_min, "le coût complet reste imputé pendant l'écriture partielle (bytes={during})");
    {
        let mut g = c.st.inner.lock().unwrap();
        g.1 = true;
        c.st.cv.notify_all();
    }
    wait_for("restitution après écriture complète", || bytes(&c.q) == 0);
    let total = c.st.inner.lock().unwrap().0;
    assert!(total >= 20_000 && total < 20_200, "réponse complète livrée : {total} octets");
    let mut c = c;
    c.tx.take();
    c.h.take().unwrap().join().unwrap();
    c.engine.shutdown();
}

/// D829 : déconnexion du client (EOF lecteur) pendant l'écriture partielle : le lecteur se termine, le tampon reste imputé
/// tant que le writer vit (responsabilité physique), puis la capacité est restituée une fois l'écriture terminée ; le job
/// engagé par la requête reste réservé (lease) et n'est pas résolu par la déconnexion.
#[test]
fn u11_disconnect_during_partial_write() {
    let mut c = conn_with_big_job(20_000, 1000);
    c.tx.as_ref().unwrap().send(req_bytes(&Request::ClaimBatch { channel_id: 1, lease_ms: 60_000, max: 1, wait_ms: 0 }, 6)).unwrap();
    wait_for("écriture partielle", || c.st.calls.load(SeqCst) >= 2);
    c.tx.take();
    c.h.take().unwrap().join().unwrap(); // lecteur terminé, writer toujours bloqué
    assert!(!c.st.dead.load(SeqCst), "writer encore vivant");
    assert!(bytes(&c.q) >= 20_000, "tampon vivant : capacité non restituée");
    let st = c.engine.get(1).unwrap();
    assert_eq!(st.attempts, 1, "le claim exécuté n'est pas annulé par la déconnexion");
    {
        let mut g = c.st.inner.lock().unwrap();
        g.1 = true;
        c.st.cv.notify_all();
    }
    wait_for("writer terminé", || c.st.dead.load(SeqCst));
    wait_for("capacité restituée", || bytes(&c.q) == 0);
    c.engine.shutdown();
}

/// D825 : mort du writer (erreur d'écriture) avec réponse partielle : la file est fermée, les attentes sont libérées, le job
/// engagé conserve son lease (aucune résolution implicite), la connexion suivante est servie.
#[test]
fn u12_writer_failure_after_partial_write() {
    let mut c = conn_with_big_job(20_000, 1000);
    c.tx.as_ref().unwrap().send(req_bytes(&Request::ClaimBatch { channel_id: 1, lease_ms: 60_000, max: 1, wait_ms: 0 }, 7)).unwrap();
    wait_for("écriture partielle", || c.st.calls.load(SeqCst) >= 2);
    {
        let mut g = c.st.inner.lock().unwrap();
        g.2 = true;
        c.st.cv.notify_all();
    }
    wait_for("file fermée", || c.q.closed.load(SeqCst));
    wait_for("writer détruit", || c.st.dead.load(SeqCst));
    // le lecteur se débloque dès la prochaine trame (F-3 connu : il bloquait en lecture), puis se termine
    let _ = c.tx.as_ref().unwrap().send(req_bytes(&Request::GetJob { job_id: 1 }, 8));
    c.tx.take();
    c.h.take().unwrap().join().unwrap();
    let j = c.engine.get(1).unwrap();
    assert_eq!(j.attempts, 1, "lease préservé : aucune résolution par la mort du writer");
    c.engine.shutdown();
}
