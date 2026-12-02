//! AN-C-WD-01 (A + E) : récupération locale au shard après panique du thread du shard, sans callback depuis Drop ni sous unwind.
//! `cargo test -p solid-engine-server --features levelc-fault,snapshot-fault-injection --test levelc_c23c -- --test-threads=1 --nocapture`
//! Oracles : une réponse par requête ; compteurs CALLBACK_FROM_DROP / CALLBACK_WHILE_PANICKING / ORPHANS_LOST à zéro ;
//! shard défaillant confiné (SHARD_PANICS = SHARD_RECOVERED = 1) ; shard sain actif ; arrêt propre.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::engine::{fault, CALLBACK_FROM_DROP, CALLBACK_WHILE_PANICKING, ORPHANS_LOST, SHARD_PANICS, SHARD_RECOVERED};
use solid_engine_server::Engine;
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Log = Arc<Mutex<Vec<(u128, std::result::Result<(), String>)>>>;

fn req(id: u128) -> PushRequest {
    PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: vec![], payload: vec![1; 32] }
}

fn start(tag: &str, shards: usize) -> (Arc<Engine>, PathBuf) {
    let root = std::env::temp_dir().join(format!("se-c23c-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    (Engine::start_with_capacity(cfg, Some(1 << 30)).unwrap(), root)
}

fn submit(e: &Engine, log: &Log, id: u128) {
    let l = log.clone();
    e.push_async(req(id), move |r| l.lock().unwrap().push((id, r.map(|_| ()).map_err(|e| e.message))));
}

fn wait_all(log: &Log, ids: &[u128]) {
    let t = Instant::now();
    let done = |log: &Log| ids.iter().all(|i| log.lock().unwrap().iter().any(|(j, _)| j == i));
    while t.elapsed() < Duration::from_secs(10) && !done(log) {
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(300));
}

fn stop(e: Arc<Engine>) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        e.shutdown();
        drop(e);
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(15)).is_ok()
}

fn counters() -> [u64; 5] {
    [CALLBACK_FROM_DROP.load(SeqCst), CALLBACK_WHILE_PANICKING.load(SeqCst), ORPHANS_LOST.load(SeqCst), SHARD_PANICS.load(SeqCst), SHARD_RECOVERED.load(SeqCst)]
}

fn case(tag: &str, kill_writer: bool) -> bool {
    // Double défaillance : un seul shard, pour que le writer mort et la panique frappent le même shard dans le même flush.
    let (e, root) = start(tag, if kill_writer { 1 } else { 2 });
    let log: Log = Default::default();
    let warm: Vec<u128> = (1..=8).collect();
    for i in &warm {
        submit(&e, &log, *i);
    }
    wait_all(&log, &warm);
    let c0 = counters();
    fault::KILL_WRITER_BEFORE_SEND.store(kill_writer, SeqCst);
    fault::SHARD_PANIC_AFTER_FLUSH.store(true, SeqCst);
    let first: Vec<u128> = (100..140).collect();
    for i in &first {
        submit(&e, &log, *i);
    }
    wait_all(&log, &first);
    let later: Vec<u128> = (200..240).collect();
    for i in &later {
        submit(&e, &log, *i);
    }
    wait_all(&log, &later);
    let clean = stop(e);
    let c1 = counters();
    let l = log.lock().unwrap();
    let all: Vec<u128> = first.iter().chain(later.iter()).copied().collect();
    let once = all.iter().all(|i| l.iter().filter(|(j, _)| j == i).count() == 1);
    let res = |ids: &[u128]| ids.iter().map(|i| l.iter().find(|(j, _)| j == i).unwrap().1.clone()).collect::<Vec<_>>();
    let first_ok = res(&first).iter().filter(|r| r.is_ok()).count();
    let first_unknown = res(&first).iter().filter(|r| matches!(r, Err(m) if m.contains("outcome unknown"))).count();
    let later_ok = res(&later).iter().filter(|r| r.is_ok()).count();
    let later_refused = res(&later).iter().filter(|r| matches!(r, Err(m) if m.contains("unavailable") || m.contains("shutting down"))).count();
    let d: Vec<u64> = c1.iter().zip(c0.iter()).map(|(a, b)| a - b).collect();
    // Une panique, une récupération ; aucun callback depuis Drop ou sous unwind ; aucune responsabilité perdue.
    let ok = once && clean && d == [0, 0, 0, 1, 1] && (kill_writer || later_ok > 0) && later_refused > 0 && (kill_writer || first_unknown == 0);
    println!(
        "RESULT c23c {tag} reponses_uniques={once} d[drop,unwind,perdu,panics,recup]={d:?} premier_ok={first_ok} premier_inconnu={first_unknown} \
         suivants_ok={later_ok} suivants_refuses={later_refused} arret_propre={clean} conforme={ok}"
    );
    let _ = std::fs::remove_dir_all(&root);
    ok
}

/// W-FIN-1 : panique du shard après l'envoi, writer vivant : le writer répond (preuve durable), le shard sain reste actif.
#[test]
fn w_fin_1_shard_panic_with_live_writer() {
    assert!(case("fin1", false));
}

/// W-FIN-2 : double défaillance (writer mort avant l'envoi, puis panique du shard) : `SendError` récupéré, `pending` finalisé en Unknown.
#[test]
fn w_fin_2_writer_dead_then_shard_panic() {
    assert!(case("fin2", true));
}
