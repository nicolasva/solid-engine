//! C2.5-c4 / D522: real saturation of the classic output (`SOLID_ENGINE_OUT_LIMIT=4`, dedicated process: limit read once).
//! Simulated socket blocked: the output queue fills up, the reader stops admitting; then the socket fails (closure with carriers
//! present). Independent oracles: jobs present in the engine (admissions), bytes accepted, `out_queue_peak`, abandon counters.
#![cfg(feature = "snapshot-fault-injection")]
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::{write_frame, Request};
use solid_engine_server::net::{
    out_queue_peak, serve_connection_for_witness, OUT_ABANDONED_PARTIAL, OUT_ABANDONED_QUEUED,
    OUT_ABANDONED_ZERO,
};
use solid_engine_server::Engine;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Blocked {
    release: Arc<AtomicBool>,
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
    // D573: the limit can be imposed from outside to verify the bound `peak <= limit + MAX_IN_FLIGHT + 1` (default: 4).
    let limit: usize = std::env::var("SOLID_ENGINE_OUT_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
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
        let p = PushRequest {
            job_id: 1 + i,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        };
        write_frame(&mut req, &Request::PushJob(p).to_frame(i as u64 + 1)).unwrap();
    }
    let (release, closed) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let w = Blocked {
        release: release.clone(),
        closed: closed.clone(),
    };
    let e = engine.clone();
    let h =
        std::thread::spawn(move || serve_connection_for_witness(e, std::io::Cursor::new(req), w));
    let count = || (1..=n).filter(|id| engine.get(*id).is_ok()).count();
    // Admissions stabilized: two identical reads 200 ms apart (observation, not causal proof).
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
    println!("C4 saturation : admis_pendant_blocage={admitted_blocked}/{n} peak_file={peak} limite={limit}");
    // Derived bound: at the last `wait_room` check the queue carries < limit responses, at most 256 requests (MAX_IN_FLIGHT) are
    // admitted but not finished, and the reader admits at most one more before re-checking.
    assert!(
        peak <= limit + 256 + 1,
        "responsabilités de sortie admises {peak} > limite {limit} + MAX_IN_FLIGHT 256 + 1"
    );
    assert!(!h.is_finished(), "lecteur suspendu par la contre-pression");
    assert!(
        admitted_blocked < n as usize,
        "la saturation a stoppé l'admission"
    );
    let before = (
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        OUT_ABANDONED_ZERO.load(Ordering::SeqCst),
        OUT_ABANDONED_PARTIAL.load(Ordering::SeqCst),
    );
    release.store(true, Ordering::SeqCst); // the socket fails: closure with carriers present
    h.join().unwrap();
    let t = Instant::now();
    while !closed.load(Ordering::SeqCst) && t.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(200));
    let after = (
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        OUT_ABANDONED_ZERO.load(Ordering::SeqCst),
        OUT_ABANDONED_PARTIAL.load(Ordering::SeqCst),
    );
    let (q, z, p) = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
    let jobs = count();
    println!("C4 saturation : fermeture queued={q} zero={z} partial={p} jobs_final={jobs}");
    assert_eq!(p, 0);
    assert_eq!(
        q + z,
        jobs as u64,
        "chaque commande admise a exactement une disposition"
    );
    assert!(jobs >= admitted_blocked);
    engine.shutdown();
}
