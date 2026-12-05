//! C2.5-c4 / D522 : saturation réelle de la sortie classique (`SOLID_ENGINE_OUT_LIMIT=4`, processus dédié : limite lue une fois).
//! Socket simulée bloquée : la file de sortie se remplit, le lecteur cesse d'admettre ; puis la socket échoue (fermeture avec porteurs
//! présents). Oracles indépendants : jobs présents dans le moteur (admissions), octets acceptés, `out_queue_peak`, compteurs d'abandon.
#![cfg(feature = "snapshot-fault-injection")]
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::{write_frame, Request};
use solid_engine_server::net::{out_queue_peak, serve_connection_for_witness, OUT_ABANDONED_PARTIAL, OUT_ABANDONED_QUEUED, OUT_ABANDONED_ZERO};
use solid_engine_server::Engine;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Blocked {
    release: Arc<AtomicBool>,
    accepted: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
}

impl Write for Blocked {
    fn write(&mut self, _b: &[u8]) -> std::io::Result<usize> {
        while !self.release.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for Blocked {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

#[test]
fn c4_out_saturation_stops_admission_then_closes_with_carriers_present() {
    // D573 : la limite peut être imposée de l'extérieur pour vérifier la borne `peak <= limite + MAX_IN_FLIGHT + 1` (défaut : 4).
    let limit: usize = std::env::var("SOLID_ENGINE_OUT_LIMIT").ok().and_then(|v| v.parse().ok()).unwrap_or(4);
    std::env::set_var("SOLID_ENGINE_OUT_LIMIT", limit.to_string());
    let n: u128 = 1000;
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
    let (release, accepted, closed) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
    let w = Blocked { release: release.clone(), accepted: accepted.clone(), closed: closed.clone() };
    let e = engine.clone();
    let h = std::thread::spawn(move || serve_connection_for_witness(e, std::io::Cursor::new(req), w));
    let count = || (1..=n).filter(|id| engine.get(*id).is_ok()).count();
    // Admissions stabilisées : deux lectures identiques à 200 ms d'intervalle (observation, pas preuve causale).
    let t = Instant::now();
    let mut last = usize::MAX;
    let admitted_blocked = loop {
        std::thread::sleep(Duration::from_millis(200));
        let c = count();
        if c == last || t.elapsed() > Duration::from_secs(10) {
            break c;
        }
        last = c;
    };
    let peak = out_queue_peak();
    println!("C4 saturation : admis_pendant_blocage={admitted_blocked}/{n} peak_file={peak} limite={limit} octets={}", accepted.load(Ordering::SeqCst));
    // Borne dérivée : à la dernière vérification de `wait_room` la file porte < limite réponses, au plus 256 requêtes (MAX_IN_FLIGHT) sont
    // admises mais non terminées, et le lecteur en admet au plus une de plus avant de revérifier.
    assert!(peak <= limit + 256 + 1, "responsabilités de sortie admises {peak} > limite {limit} + MAX_IN_FLIGHT 256 + 1");
    assert!(!h.is_finished(), "lecteur suspendu par la contre-pression");
    assert!(admitted_blocked < n as usize, "la saturation a stoppé l'admission");
    let before = (OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), OUT_ABANDONED_ZERO.load(Ordering::SeqCst), OUT_ABANDONED_PARTIAL.load(Ordering::SeqCst));
    release.store(true, Ordering::SeqCst); // la socket échoue : fermeture avec porteurs présents
    h.join().unwrap();
    let t = Instant::now();
    while !closed.load(Ordering::SeqCst) && t.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(200));
    let after = (OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), OUT_ABANDONED_ZERO.load(Ordering::SeqCst), OUT_ABANDONED_PARTIAL.load(Ordering::SeqCst));
    let (q, z, p) = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
    let jobs = count();
    println!("C4 saturation : fermeture queued={q} zero={z} partial={p} jobs_final={jobs}");
    assert_eq!(accepted.load(Ordering::SeqCst), 0);
    assert_eq!(p, 0);
    assert_eq!(q + z, jobs as u64, "chaque commande admise a exactement une disposition");
    assert!(jobs >= admitted_blocked);
    engine.shutdown();
}
