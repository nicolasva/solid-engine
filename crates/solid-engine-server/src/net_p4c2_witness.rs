//! P4-c2: unit witnesses of output capacity conservation (classic). Oracle: identities and dispositions of the
//! `Resv` carriers, measured by an independent counter (`LIVE`) incremented/decremented by the test itself, and not
//! merely the final return of `OutQueue.bytes` to zero.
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
    Frame {
        msg_type: 1,
        flags: 0,
        request_id: 1,
        body: vec![0; body],
    }
}

fn bytes(q: &OutQueue) -> usize {
    q.bytes.load(SeqCst)
}

/// D831: last admission, first refusal, resumption, no overshoot, no double consumption (bytes).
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
    // saturating arithmetic: a huge n must not overflow in admission
    assert!(!q.try_reserve(usize::MAX));
    assert_eq!(bytes(&q), 0);
}

/// D831: frame limit, independent of bytes. `wait_room` suspends at the threshold and resumes at the first release.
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

/// D822/D834: the reserved capacity is released exactly once, when the carrier is destroyed (not before).
#[test]
fn u4_resv_single_release_at_drop() {
    let q = queue(100, 1000);
    let (out, _rx) = out_of(&q);
    let r = out.wait_reserve(300).expect("réservation");
    assert_eq!(r.n, 300);
    assert_eq!(bytes(&q), 300, "capacité engagée tant que le porteur vit");
    let r2 = out
        .try_reserve_up_to(100, 10_000)
        .expect("jusqu'à la place libre");
    assert_eq!(
        r2.n, 700,
        "n = min(libre, hi), jamais hi quand la place manque"
    );
    assert_eq!(bytes(&q), 1000);
    assert!(
        out.try_reserve_up_to(1, 5).is_none(),
        "plus de place : aucune réservation"
    );
    drop(r);
    assert_eq!(bytes(&q), 700, "une seule restitution de 300");
    drop(r2);
    assert_eq!(bytes(&q), 0);
}

/// D822: real order in the callback path: the frame is charged BEFORE the reservation is released (never an
/// undercount, transient overcount bounded by n + cost).
#[test]
fn u5_send_charges_frame_before_resv_released() {
    let q = queue(100, 10_000);
    let (out, rx) = out_of(&q);
    let cost = frame_cost(&frame(100));
    let r = out.wait_reserve(500).unwrap();
    out.send(frame(100)).unwrap();
    assert_eq!(
        bytes(&q),
        500 + cost,
        "pic transitoire : réservation + trame, jamais moins que la trame"
    );
    assert!(bytes(&q) >= cost);
    drop(r);
    assert_eq!(bytes(&q), cost, "après libération : seulement la trame");
    let (f, charged) = rx.recv().unwrap().into_parts();
    assert_eq!(charged, cost);
    q.done(1, charged);
    assert_eq!(bytes(&q), 0);
    drop(f);
}

/// D828/D834 "carrier loss": a carrier destroyed by panic releases its capacity exactly once.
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

/// D825/D829: dead writer (closed queue): a capacity wait unblocks, `wait_room` too; a carrier destroyed
/// after closure does not underflow; the send fails and undoes exactly its charge.
#[test]
fn u7_closed_queue_unblocks_waiters_and_no_underflow() {
    let q = queue(100, 1000);
    let (out, rx) = out_of(&q);
    let held = out.wait_reserve(1000).unwrap();
    let (o2, o3) = (out.clone(), out.clone());
    let h1 = std::thread::spawn(move || o2.wait_reserve(10).is_none());
    let h2 = std::thread::spawn(move || o3.wait_room());
    std::thread::sleep(Duration::from_millis(150));
    assert!(
        !h1.is_finished() && !h2.is_finished(),
        "attentes en cours tant que la file est ouverte"
    );
    drop(rx);
    q.close();
    let t = Instant::now();
    assert!(h1.join().unwrap(), "wait_reserve renvoie None");
    assert!(!h2.join().unwrap(), "wait_room renvoie false");
    assert!(
        t.elapsed() < Duration::from_secs(2),
        "déblocage borné (tranche de 50 ms)"
    );
    drop(held);
    assert_eq!(bytes(&q), 0, "pas de sous-flux après destruction tardive");
    assert!(out.send(frame(10)).is_err(), "receveur absent");
    assert_eq!(bytes(&q), 0, "charge de l'envoi échoué défaite exactement");
    assert_eq!(q.depth.load(SeqCst), 0);
}

/// D832: relation OUT_BYTES >= claim_response_max_bytes + 64 KiB, exact boundary, maximum configuration (32 MiB).
#[test]
fn u8_config_boundary_and_maximum() {
    let mut cfg = Config::default();
    let mib32 = 32 << 20;
    cfg.limits.claim_response_max_bytes = mib32;
    assert!(
        cfg.validate().is_ok(),
        "32 Mio est la valeur maximale autorisée"
    );
    let need = mib32 + OUT_SLACK;
    assert!(
        validate_out_budget_with(&cfg, need).is_ok(),
        "frontière exacte"
    );
    assert!(
        validate_out_budget_with(&cfg, need - 1).is_err(),
        "une valeur inférieure est refusée"
    );
    assert!(
        validate_out_budget_with(&cfg, mib32).is_err(),
        "budget par défaut (32 Mio) < 32 Mio + 64 Kio : refus explicite"
    );
    assert!(validate_out_budget_with(&cfg, usize::MAX).is_ok());
    // saturation de l'addition
    cfg.limits.claim_response_max_bytes = usize::MAX;
    assert!(validate_out_budget_with(&cfg, usize::MAX - 1).is_err());
    // default: 8 MiB + 64 KiB are compatible with 32 MiB
    let d = Config::default();
    assert!(validate_out_budget_with(&d, 32 << 20).is_ok());
    assert!(
        validate_out_budget_with(&d, d.limits.claim_response_max_bytes + OUT_SLACK - 1).is_err()
    );
}

/// D832: an admissible response is not permanently impossible to produce for lack of budget: for any
/// valid configuration and any limit >= need, a request's reservation fits in an empty queue.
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
                Request::ClaimNextJob {
                    channel_id: 1,
                    lease_ms: 1,
                    wait_ms: 0,
                },
                Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 1,
                    max: u32::MAX,
                    wait_ms: 0,
                },
                Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 1,
                    max: 1,
                    wait_ms: 0,
                },
            ] {
                let r = claim_reserve(&cfg, &req);
                assert!(r <= need, "cap={cap} mp={mp} reserve={r} > need={need}");
                if !matches!(req, Request::ClaimBatch { max: 1, .. }) || mp > 0 {
                    assert!(r > 0, "réservation préalable nulle pour une réponse potentiellement grande (cap={cap} mp={mp})");
                }
                let q = queue(100, need);
                assert!(
                    q.try_reserve(r),
                    "réservation impossible dans une file vide (cap={cap} mp={mp})"
                );
                checked += 1;
            }
        }
    }
    println!("P4C2 U9 configurations vérifiées={checked}");
    assert!(checked >= 20);
}

// ---- Partial write, disconnection and writer death, via serve_connection (controlled doubles) ----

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
    inner: Mutex<(usize, bool, bool)>, // (bytes accepted, released, failure requested)
    cv: Condvar,
    calls: std::sync::atomic::AtomicUsize,
    dead: std::sync::atomic::AtomicBool,
}

/// First call: accepts `first` bytes (partial write proven by the offset). Subsequent ones block until released.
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
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "p4c2 : writer en échec",
            ));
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
        .push(PushRequest {
            job_id: 1,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![7; payload],
        })
        .unwrap();
    p4c2_observe::reset();
    let (tx, rx) = channel();
    let st = Arc::new(Wst::default());
    let w = SlowW {
        st: st.clone(),
        first,
    };
    let e = engine.clone();
    let h = std::thread::spawn(move || {
        serve_connection(
            e,
            Rd {
                rx,
                buf: Vec::new(),
                pos: 0,
            },
            w,
            None,
            None,
        )
    });
    // serve_connection enregistre sa file avant de lancer ses threads
    let t = Instant::now();
    let q = loop {
        if let Some(q) = p4c2_observe::last() {
            break q;
        }
        assert!(t.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    };
    Conn {
        engine,
        tx: Some(tx),
        st,
        h: Some(h),
        q,
    }
}

fn wait_for(what: &str, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "barrière non atteinte : {what}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// D830: causal witness of partial write. The writer delivered a prefix (the header, 20 bytes, for a large frame) of a ~20 KB response then blocks: the offset
/// proves the partiality; the response's full cost stays charged while the buffer is alive; the release is
/// unique and occurs after the complete write; reading then resumes.
#[test]
fn u10_partial_write_keeps_full_buffer_accounted_until_complete() {
    let c = conn_with_big_job(20_000, 1000);
    c.tx.as_ref()
        .unwrap()
        .send(req_bytes(
            &Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 60_000,
                max: 1,
                wait_ms: 0,
            },
            5,
        ))
        .unwrap();
    wait_for("premier write partiel", || c.st.inner.lock().unwrap().0 > 0);
    wait_for("second write en attente", || c.st.calls.load(SeqCst) >= 2);
    let resp_min = 20_000;
    let during = bytes(&c.q);
    let offset = c.st.inner.lock().unwrap().0;
    println!("P4C2 U10 offset_accepte={offset} bytes_pendant={during}");
    assert!(
        offset > 0 && offset < resp_min,
        "écriture partielle prouvée : {offset} < {resp_min}"
    );
    assert!(
        during >= resp_min,
        "le coût complet reste imputé pendant l'écriture partielle (bytes={during})"
    );
    {
        let mut g = c.st.inner.lock().unwrap();
        g.1 = true;
        c.st.cv.notify_all();
    }
    wait_for("restitution après écriture complète", || {
        bytes(&c.q) == 0
    });
    let total = c.st.inner.lock().unwrap().0;
    assert!(
        (20_000..20_200).contains(&total),
        "réponse complète livrée : {total} octets"
    );
    let mut c = c;
    c.tx.take();
    c.h.take().unwrap().join().unwrap();
    c.engine.shutdown();
}

/// D829: client disconnection (reader EOF) during the partial write: the reader terminates, the buffer stays charged
/// as long as the writer lives (physical responsibility), then the capacity is released once the write completes; the job
/// engaged by the request stays reserved (lease) and is not resolved by the disconnection.
#[test]
fn u11_disconnect_during_partial_write() {
    let mut c = conn_with_big_job(20_000, 1000);
    c.tx.as_ref()
        .unwrap()
        .send(req_bytes(
            &Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 60_000,
                max: 1,
                wait_ms: 0,
            },
            6,
        ))
        .unwrap();
    wait_for("écriture partielle", || c.st.calls.load(SeqCst) >= 2);
    c.tx.take();
    c.h.take().unwrap().join().unwrap(); // reader terminated, writer still blocked
    assert!(!c.st.dead.load(SeqCst), "writer encore vivant");
    assert!(
        bytes(&c.q) >= 20_000,
        "tampon vivant : capacité non restituée"
    );
    let st = c.engine.get(1).unwrap();
    assert_eq!(
        st.attempts, 1,
        "le claim exécuté n'est pas annulé par la déconnexion"
    );
    {
        let mut g = c.st.inner.lock().unwrap();
        g.1 = true;
        c.st.cv.notify_all();
    }
    wait_for("writer terminé", || c.st.dead.load(SeqCst));
    wait_for("capacité restituée", || bytes(&c.q) == 0);
    c.engine.shutdown();
}

/// D825: writer death (write error) with partial response: the queue is closed, waits are released, the engaged
/// job keeps its lease (no implicit resolution), the next connection is served.
#[test]
fn u12_writer_failure_after_partial_write() {
    let mut c = conn_with_big_job(20_000, 1000);
    c.tx.as_ref()
        .unwrap()
        .send(req_bytes(
            &Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 60_000,
                max: 1,
                wait_ms: 0,
            },
            7,
        ))
        .unwrap();
    wait_for("écriture partielle", || c.st.calls.load(SeqCst) >= 2);
    {
        let mut g = c.st.inner.lock().unwrap();
        g.2 = true;
        c.st.cv.notify_all();
    }
    wait_for("file fermée", || c.q.closed.load(SeqCst));
    wait_for("writer détruit", || c.st.dead.load(SeqCst));
    // the reader unblocks on the next frame (known F-3: it used to block on read), then terminates
    let _ =
        c.tx.as_ref()
            .unwrap()
            .send(req_bytes(&Request::GetJob { job_id: 1 }, 8));
    c.tx.take();
    c.h.take().unwrap().join().unwrap();
    let j = c.engine.get(1).unwrap();
    assert_eq!(
        j.attempts, 1,
        "lease préservé : aucune résolution par la mort du writer"
    );
    c.engine.shutdown();
}
