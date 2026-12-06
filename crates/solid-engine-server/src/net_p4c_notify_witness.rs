//! Témoins déterministes du correctif de notification de `wait_reserve` (D1642) : une restitution suffisante pour le demandeur
//! mais qui ne franchit pas l'ancien seuil `OUT_SLACK` doit le réveiller avant l'expiration du timeout de 50 ms.
//! Contrôle négatif : `--features mut_p4c_old_notify` (ancienne condition) fait échouer `restitution_suffisante_reveille_sans_timeout`.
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
        assert!(t.elapsed() < std::time::Duration::from_secs(5), "condition non atteinte");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// Budget saturé : 3 réservations de NEED (libre = LIMIT - 3 NEED < NEED), demandeur bloqué.
fn saturated() -> (Arc<OutQueue>, Out, Vec<Resv>, std::thread::JoinHandle<Option<Resv>>) {
    let q = queue();
    let out = out_of(&q);
    let held: Vec<Resv> = (0..3).map(|_| out.wait_reserve(NEED).expect("réservation")).collect();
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
    // Restitution trop petite : pas de notification (pas de tempête de réveils).
    q.release(1);
    q.bytes.fetch_add(1, SeqCst);
    assert_eq!(q.stats.notif_sent.load(SeqCst), 0);
    // Restitution suffisante, mais ne franchit pas l'ancien seuil : avant = 3 NEED + 64 Kio < LIMIT - OUT_SLACK.
    assert!(3 * NEED + OUT_SLACK < LIMIT);
    drop(held.remove(0));
    let r = h.join().unwrap().expect("admis");
    assert_eq!(q.stats.timeouts.load(SeqCst), 0, "le demandeur a attendu l'expiration du timeout");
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
    assert!(h.join().unwrap().is_none(), "aucune progression après fermeture");
    assert_eq!(q.need.load(SeqCst), 0);
    assert_eq!(q.bytes.load(SeqCst), 3 * NEED, "le demandeur fermé n'a rien réservé");
    drop(held);
    assert_eq!(q.bytes.load(SeqCst), 0);
}

#[test]
fn restitution_par_done_reveille_aussi() {
    let (q, _out, mut held, h) = saturated();
    // La réservation est « transférée » au writer (consommée par l'envoi) ; `done` restitue ses octets une fois la réponse écrite.
    std::mem::forget(held.remove(0));
    q.depth.fetch_add(1, SeqCst);
    q.done(1, NEED);
    let r = h.join().unwrap().expect("admis");
    assert_eq!(q.stats.timeouts.load(SeqCst), 0);
    assert!(q.bytes.load(SeqCst) <= LIMIT);
    drop(r);
    drop(held);
    assert_eq!(q.bytes.load(SeqCst), 0, "octets transférés restitués une seule fois par done");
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
    // Le budget n'est pas saturé en moyenne (3 × 1 Mio + NEED < LIMIT) : aucune attente ne doit durer un timeout.
    assert!(el < std::time::Duration::from_secs(2), "{el:?}");
}
