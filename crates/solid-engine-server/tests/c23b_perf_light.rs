//! C-2.3 option B — light check of the `push_async` / mailbox path (Memory mode, 1 shard, no durability guarantee involved).
//! Identical file in the reference tree and in tree B. Explicit run:
//! `cargo test --release -p solid-engine-server --test c23b_perf_light -- --ignored --nocapture --test-threads=1`
//! Variables: C23P_THREADS (default 8), C23P_SECS (default 4), C23P_TAG.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Engine;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[test]
#[ignore]
fn c23b_push_async_light() {
    let (threads, secs): (usize, u64) = (
        env("C23P_THREADS", "8").parse().unwrap(),
        env("C23P_SECS", "4").parse().unwrap(),
    );
    let tag = env("C23P_TAG", "x");
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.storage.durability = Durability::Memory;
    cfg.storage.data_dir = None;
    let e = Engine::start(cfg).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ids = Arc::new(AtomicU64::new(1));
    let t0 = Instant::now();
    let hs: Vec<_> = (0..threads)
        .map(|_| {
            let (e, stop, ids) = (e.clone(), stop.clone(), ids.clone());
            std::thread::spawn(move || {
                let (tx, rx) = mpsc::channel();
                let mut lat = Vec::<u64>::new();
                while !stop.load(SeqCst) {
                    let id = ids.fetch_add(1, SeqCst) as u128;
                    let tx = tx.clone();
                    let s = Instant::now();
                    e.push_async(
                        PushRequest {
                            job_id: id,
                            channel_id: 1,
                            priority: 0,
                            max_attempts: 0,
                            delay_ms: 0,
                            partition_key: vec![],
                            payload: vec![7; 16],
                        },
                        move |r| {
                            let _ = tx.send(r.is_ok());
                        },
                    );
                    if rx.recv_timeout(Duration::from_secs(20)).is_err() {
                        break;
                    }
                    lat.push(s.elapsed().as_nanos() as u64);
                }
                lat
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs(secs));
    stop.store(true, SeqCst);
    let mut lat: Vec<u64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let el = t0.elapsed().as_secs_f64();
    e.shutdown();
    lat.sort();
    let q = |p: f64| {
        lat.get(((lat.len().max(1) - 1) as f64 * p) as usize)
            .copied()
            .unwrap_or(0)
    };
    println!(
        "RESULT c23p tag={tag} threads={threads} ops={} duree_s={el:.2} debit_ops_par_s={:.0} p50_ns={} p99_ns={}",
        lat.len(),
        lat.len() as f64 / el,
        q(0.5),
        q(0.99)
    );
}
