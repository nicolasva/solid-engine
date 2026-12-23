//! Deterministic witnesses of the `wait_reserve` notification fix (D1642): a return sufficient for the requester
//! but not crossing the old `OUT_SLACK` threshold must wake it before the 50 ms timeout expires.
//! Negative control: `--features mut_p4c_old_notify` (old condition) makes `restitution_suffisante_reveille_sans_timeout` fail.
use super::*;
use std::sync::atomic::Ordering::SeqCst;

const LIMIT: usize = 32 * 1024 * 1024;
const NEED: usize = 8 * 1024 * 1024 + 100;

fn queue() -> Arc<OutQueue> {
    Arc::new(OutQueue {
        depth: std::sync::atomic::AtomicUsize::new(0),
        bytes: std::sync::atomic::AtomicUsize::new(0),
        byte_limit: LIMIT,
        closed: std::sync::atomic::AtomicBool::new(false),
        limit: 1024,
        mu: Mutex::new(()),
        cv: Condvar::new(),
        need: std::sync::atomic::AtomicUsize::new(0),
        stats: WaitStats::default(),
    })
}

fn out_of(q: &Arc<OutQueue>) -> Out {
    let (tx, rx) = std::sync::mpsc::channel::<OutCarrier>();
    std::mem::forget(rx);
    Out(tx, q.clone())
}

fn until(f: impl Fn() -> bool) {
    let t = std::time::Instant::now();
    while !f() {
        assert!(
            t.elapsed() < std::time::Duration::from_secs(5),
            "condition non atteinte"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// Saturated budget: 3 reservations of NEED (free = LIMIT - 3 NEED < NEED), requester blocked.
fn saturated() -> (
    Arc<OutQueue>,
    Out,
    Vec<Resv>,
    std::thread::JoinHandle<Option<Resv>>,
) {
    let q = queue();
    let out = out_of(&q);
    let held: Vec<Resv> = (0..3)
        .map(|_| out.wait_reserve(NEED).expect("réservation"))
        .collect();
    assert!(q.bytes.load(SeqCst) + NEED > LIMIT);
    let (o2, q2) = (out.clone(), q.clone());
    let h = std::thread::spawn(move || {
        let _ = &q2;
        o2.wait_reserve(NEED)
    });
    until(|| q.stats.blocked.load(SeqCst) >= 1);
    (q, out, held, h)
}

#[test]
fn restitution_suffisante_reveille_sans_timeout() {
    let (q, _out, mut held, h) = saturated();
    // Return too small: no notification (no wake-up storm).
    q.release(1);
    q.bytes.fetch_add(1, SeqCst);
    assert_eq!(q.stats.notif_sent.load(SeqCst), 0);
    // Sufficient return, but does not cross the old threshold: before = 3 NEED + 64 KiB < LIMIT - OUT_SLACK.
    const { assert!(3 * NEED + OUT_SLACK < LIMIT) };
    drop(held.remove(0));
    let r = h.join().unwrap().expect("admis");
    assert_eq!(
        q.stats.timeouts.load(SeqCst),
        0,
        "le demandeur a attendu l'expiration du timeout"
    );
    assert_eq!(q.stats.notified.load(SeqCst), 1);
    assert!(q.bytes.load(SeqCst) <= LIMIT, "dépassement du budget");
    assert_eq!(q.need.load(SeqCst), 0, "besoin non effacé");
    drop(r);
    drop(held);
    assert_eq!(q.bytes.load(SeqCst), 0, "double restitution ou fuite");
}

#[test]
fn fermeture_pendant_l_attente() {
    let (q, _out, held, h) = saturated();
    q.close();
    assert!(
        h.join().unwrap().is_none(),
        "aucune progression après fermeture"
    );
    assert_eq!(q.need.load(SeqCst), 0);
    assert_eq!(
        q.bytes.load(SeqCst),
        3 * NEED,
        "le demandeur fermé n'a rien réservé"
    );
    drop(held);
    assert_eq!(q.bytes.load(SeqCst), 0);
}

#[test]
fn restitution_par_done_reveille_aussi() {
    let (q, _out, mut held, h) = saturated();
    // The reservation is "transferred" to the writer (consumed by the send); `done` returns its bytes once the response is written.
    std::mem::forget(held.remove(0));
    q.depth.fetch_add(1, SeqCst);
    q.done(1, NEED);
    let r = h.join().unwrap().expect("admis");
    assert_eq!(q.stats.timeouts.load(SeqCst), 0);
    assert!(q.bytes.load(SeqCst) <= LIMIT);
    drop(r);
    drop(held);
    assert_eq!(
        q.bytes.load(SeqCst),
        0,
        "octets transférés restitués une seule fois par done"
    );
}

#[test]
fn saturation_concurrente_sans_attente_injustifiee_ni_depassement() {
    let q = queue();
    let out = out_of(&q);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let workers: Vec<_> = (0..3)
        .map(|_| {
            let (o, stop, peak, q) = (out.clone(), stop.clone(), peak.clone(), q.clone());
            std::thread::spawn(move || {
                while !stop.load(SeqCst) {
                    if let Some(r) = o.try_reserve_up_to(1024, 1024 * 1024) {
                        peak.fetch_max(q.bytes.load(SeqCst), SeqCst);
                        std::thread::sleep(std::time::Duration::from_micros(200));
                        drop(r);
                    }
                }
            })
        })
        .collect();
    let t = std::time::Instant::now();
    for _ in 0..300 {
        let r = out.wait_reserve(NEED).expect("admis");
        peak.fetch_max(q.bytes.load(SeqCst), SeqCst);
        drop(r);
    }
    let el = t.elapsed();
    stop.store(true, SeqCst);
    for w in workers {
        w.join().unwrap();
    }
    assert!(peak.load(SeqCst) <= LIMIT, "budget physique dépassé");
    assert_eq!(q.bytes.load(SeqCst), 0);
    assert_eq!(q.need.load(SeqCst), 0);
    // The budget is not saturated on average (3 × 1 MiB + NEED < LIMIT): no wait should last a full timeout.
    assert!(el < std::time::Duration::from_secs(2), "{el:?}");
}

/// D1643: slow client, partially written response, requester blocked on the budget (real `serve_connection` path).
mod slow_client {
    use super::*;
    use solid_engine_core::config::Config;
    use solid_engine_core::PushRequest;
    use solid_engine_protocol::{write_frame, Request};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::mpsc::{channel, Receiver};

    struct ChanReader {
        rx: Receiver<Vec<u8>>,
        buf: Vec<u8>,
        pos: usize,
    }

    impl Read for ChanReader {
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

    /// Accepts exactly 1 byte of the first write (partial response), then blocks until `go`; fails afterwards if `fail`.
    struct SlowWriter {
        go: Arc<AtomicBool>,
        fail: Arc<AtomicBool>,
        accepted: Arc<AtomicUsize>,
    }

    impl Write for SlowWriter {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            if self.accepted.load(SeqCst) == 0 {
                self.accepted.store(1, SeqCst);
                return Ok(1);
            }
            while !self.go.load(SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            if self.fail.load(SeqCst) {
                return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
            }
            self.accepted.fetch_add(b.len(), SeqCst);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn frame(req: &Request, rid: u64) -> Vec<u8> {
        let mut v = Vec::new();
        write_frame(&mut v, &req.to_frame(rid)).unwrap();
        v
    }

    struct Rig {
        q: Arc<OutQueue>,
        engine: Arc<Engine>,
        tx: Option<std::sync::mpsc::Sender<Vec<u8>>>,
        go: Arc<AtomicBool>,
        accepted: Arc<AtomicUsize>,
        held: Option<Resv>,
        need: usize,
        h: Option<std::thread::JoinHandle<()>>,
        _serial: std::sync::MutexGuard<'static, ()>,
    }

    /// The p4c2 observer is process-global: one rig at a time.
    static RIG_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Push sent, response partially written (1 byte), then a Claim whose reservation does not fit: requester blocked.
    fn rig(fail: bool) -> Rig {
        let serial = RIG_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
        let mut cfg = Config::default();
        cfg.engine.shards = 1;
        let engine = Engine::start(cfg).unwrap();
        let claim = Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 0,
        };
        let need = claim_reserve(engine.config(), &claim);
        let limit = out_bytes_limit();
        assert!(need > 0 && need < limit);
        p4c2_observe::reset();
        let (tx, rx) = channel();
        let (go, failf, accepted) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(fail)),
            Arc::new(AtomicUsize::new(0)),
        );
        let (e, w) = (
            engine.clone(),
            SlowWriter {
                go: go.clone(),
                fail: failf,
                accepted: accepted.clone(),
            },
        );
        let h = std::thread::spawn(move || {
            serve_connection(
                e,
                ChanReader {
                    rx,
                    buf: Vec::new(),
                    pos: 0,
                },
                w,
                None,
                None,
            )
        });
        let t = std::time::Instant::now();
        let q = loop {
            if let Some(q) = p4c2_observe::last() {
                break q;
            }
            assert!(t.elapsed() < std::time::Duration::from_secs(5));
            std::thread::sleep(std::time::Duration::from_millis(1));
        };
        // Foreign occupation: free = need exactly, so any extra queued response prevents the Claim's admission.
        assert!(q.try_reserve(limit - need));
        let held = Resv {
            q: q.clone(),
            n: limit - need,
        };
        let push = Request::PushJob(PushRequest {
            job_id: 1,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        });
        tx.send(frame(&push, 1)).unwrap();
        until(|| accepted.load(SeqCst) == 1);
        let c1 = q.bytes.load(SeqCst) - (limit - need);
        assert!(c1 > 0, "la réponse partielle reste imputée");
        let mut r = Rig {
            q,
            engine,
            tx: Some(tx),
            go,
            accepted,
            held: Some(held),
            need,
            h: Some(h),
            _serial: serial,
        };
        r.tx.as_ref().unwrap().send(frame(&claim, 2)).unwrap();
        until(|| r.q.stats.blocked.load(SeqCst) >= 1);
        r.need = need;
        let _ = &mut r;
        r
    }

    #[test]
    fn octets_transmis_ne_sont_pas_restitues_et_la_restitution_reveille_le_demandeur() {
        let mut r = rig(false);
        let limit = out_bytes_limit();
        let held_n = limit - r.need;
        let before = r.q.bytes.load(SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(r.q.bytes.load(SeqCst), before, "1 octet transmis ≠ octets libérés : la charge reste imputée tant que l'écriture n'est pas terminée");
        assert!(before > held_n && before <= limit);
        // Expirations during the block are the normal safety net (no return); only those after the return count.
        // We release right after an expiration: the next one is at 50 ms, far beyond the notification delay.
        let t0 = r.q.stats.timeouts.load(SeqCst);
        until(|| r.q.stats.timeouts.load(SeqCst) > t0);
        let timeouts_before = r.q.stats.timeouts.load(SeqCst);
        r.go.store(true, SeqCst);
        // End of the write: `done` returns the load (once), the predicate becomes true (free = need), the requester is notified.
        until(|| r.q.stats.notified.load(SeqCst) >= 1);
        assert_eq!(
            r.q.stats.timeouts.load(SeqCst),
            timeouts_before,
            "réveil par notification, pas par expiration"
        );
        until(|| {
            r.q.bytes.load(SeqCst) == held_n
                && r.accepted.load(SeqCst) > 1
                && r.q.depth.load(SeqCst) == 0
        });
        assert!(r.q.bytes.load(SeqCst) <= limit);
        assert_eq!(r.q.need.load(SeqCst), 0);
        drop(r.held.take());
        assert_eq!(
            r.q.bytes.load(SeqCst),
            0,
            "restitution unique : ni fuite ni double restitution"
        );
        drop(r.tx.take());
        r.h.take().unwrap().join().unwrap();
        r.engine.shutdown();
    }

    #[test]
    fn echec_du_client_pendant_la_reponse_partielle_avec_demandeur_bloque() {
        let mut r = rig(true);
        let limit = out_bytes_limit();
        let held_n = limit - r.need;
        r.go.store(true, SeqCst);
        // The writer fails after 1 byte: its load is returned once, the connection closes, the requester finishes.
        drop(r.tx.take());
        let h = r.h.take().unwrap();
        let t = std::time::Instant::now();
        while !h.is_finished() {
            assert!(
                t.elapsed() < std::time::Duration::from_secs(5),
                "lecteur bloqué après échec du client"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        h.join().unwrap();
        until(|| r.q.bytes.load(SeqCst) <= held_n);
        assert!(
            r.q.bytes.load(SeqCst) <= held_n,
            "restitution du lot en échec"
        );
        assert_eq!(r.q.need.load(SeqCst), 0);
        drop(r.held.take());
        until(|| r.q.bytes.load(SeqCst) == 0);
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(
            r.q.bytes.load(SeqCst),
            0,
            "aucune double restitution (pas de débordement)"
        );
        r.engine.shutdown();
    }
}
