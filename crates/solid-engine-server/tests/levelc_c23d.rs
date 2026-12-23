//! C-2.3 corrective audit — real-engine witnesses (validation hooks only, feature `snapshot-fault-injection`).
//! `cargo test -p solid-engine-server --features levelc-fault,snapshot-fault-injection --test levelc_c23d -- --test-threads=1 --nocapture`
//! WD-02: a command admitted by `try_send` between the last drain of the shard queue and `drop(rx)` is destroyed without a response.
//! These witnesses CHARACTERIZE the current behavior (manifested violation = PASS-DET); they will fail once the violation is fixed.
//! Vocabulary: admission = the `push_async` call returns without synchronous refusal; acceptance = `try_send` Ok (deduced: the receiver is
//! still open, the hook is set before `drop(rx)`); business execution = never (the shard no longer reads); response = callback invocation.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::engine::fault;
use solid_engine_server::Engine;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

type Log = Arc<Mutex<Vec<(u128, std::result::Result<(), String>)>>>;

static SERIAL: Mutex<()> = Mutex::new(());

fn req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; 32],
    }
}

fn start(tag: &str, shards: usize, mailbox: Option<usize>) -> (Arc<Engine>, PathBuf) {
    let root = std::env::temp_dir().join(format!("se-c23d-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    if let Some(m) = mailbox {
        cfg.engine.mailbox_capacity = m;
    }
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    (
        Engine::start_with_capacity(cfg, Some(1 << 30)).unwrap(),
        root,
    )
}

/// Identifiers whose routing (`push_shard`, empty partition key) designates `shard`.
fn ids_for(shard: usize, n_shards: usize, count: usize, from: u128) -> Vec<u128> {
    (from..)
        .filter(|id| shard_for(1, &id.to_le_bytes(), n_shards) == shard)
        .take(count)
        .collect()
}

fn submit(e: &Engine, log: &Log, id: u128) -> bool {
    let l = log.clone();
    e.push_async(req(id), move |r| {
        l.lock()
            .unwrap()
            .push((id, r.map(|_| ()).map_err(|e| e.message)))
    });
    // Admitted = no callback already invoked (synchronous refusal otherwise).
    !log.lock().unwrap().iter().any(|(j, _)| *j == id)
}

fn responses(log: &Log, id: u128) -> Vec<std::result::Result<(), String>> {
    log.lock()
        .unwrap()
        .iter()
        .filter(|(j, _)| *j == id)
        .map(|(_, r)| r.clone())
        .collect()
}

fn settle(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

fn wait_for(log: &Log, ids: &[u128]) {
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(10)
        && !ids.iter().all(|i| !responses(log, *i).is_empty())
    {
        settle(2);
    }
}

fn stop(e: Arc<Engine>) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        e.shutdown();
        drop(e);
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(20)).is_ok()
}

/// Sets the hook: on the first pass (shard, step) it hands control back to the test (`reach`) then waits for `go`.
fn install_window(shard: usize, stage: u8) -> (Arc<Barrier>, Arc<Barrier>) {
    let (reach, go) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let (r2, g2, fired) = (reach.clone(), go.clone(), Arc::new(AtomicBool::new(false)));
    *fault::SHARD_DRAIN_HOOK.lock().unwrap() = Some(Arc::new(move |s, st| {
        if s == shard && st == stage && !fired.swap(true, SeqCst) {
            r2.wait();
            g2.wait();
        }
    }));
    (reach, go)
}

fn clear_hook() {
    *fault::SHARD_DRAIN_HOOK.lock().unwrap() = None;
}

struct Window {
    admitted: usize,
    answered_in_window: usize,
    lost: usize,
    control_ok_once: bool,
    healthy_ok: bool,
    clean: bool,
}

/// Panic of shard 0 (writer alive), window between the last `try_recv` and `drop(rx)`, `n` senders during the window.
fn panic_window(tag: &str, n: usize, sync_callers: bool) -> Window {
    let (e, root) = start(tag, 2, None);
    let log: Log = Default::default();
    let warm: Vec<u128> = ids_for(0, 2, 4, 1)
        .into_iter()
        .chain(ids_for(1, 2, 4, 1))
        .collect();
    for i in &warm {
        submit(&e, &log, *i);
    }
    wait_for(&log, &warm);
    let (reach, go) = install_window(0, 0);
    fault::SHARD_PANIC_AFTER_FLUSH.store(true, SeqCst);
    let trigger = ids_for(0, 2, 1, 1000)[0];
    submit(&e, &log, trigger);
    reach.wait(); // shard 0 finished its last drain; `rx` is still open
    let ids = ids_for(0, 2, n, 2000);
    let mut sync_results = Vec::new();
    let mut admitted = 0;
    if sync_callers {
        let (tx, rx) = std::sync::mpsc::channel();
        for id in &ids {
            let (e2, tx2, id) = (e.clone(), tx.clone(), *id);
            std::thread::spawn(move || {
                let r = e2.push(req(id)).map(|_| ()).map_err(|e| e.message);
                let _ = tx2.send((id, r));
            });
        }
        settle(200);
        admitted = ids.len() - rx.try_iter().count();
        go.wait();
        for _ in 0..ids.len() {
            if let Ok(v) = rx.recv_timeout(Duration::from_secs(5)) {
                sync_results.push(v);
            }
        }
    } else {
        let handles: Vec<_> = ids
            .iter()
            .map(|id| {
                let (e2, l2, id) = (e.clone(), log.clone(), *id);
                std::thread::spawn(move || submit(&e2, &l2, id))
            })
            .collect();
        for h in handles {
            admitted += usize::from(h.join().unwrap());
        }
        go.wait();
    }
    settle(1500);
    let answered_in_window = if sync_callers {
        sync_results.len()
    } else {
        ids.iter()
            .filter(|i| !responses(&log, **i).is_empty())
            .count()
    };
    let lost = ids.len() - answered_in_window;
    // Negative control: a command sent after `drop(rx)` is refused exactly once.
    let control = ids_for(0, 2, 1, 5000)[0];
    submit(&e, &log, control);
    settle(100);
    let c = responses(&log, control);
    let control_ok_once = c.len() == 1 && c[0].is_err();
    // Isolation: the healthy shard still responds.
    let healthy = ids_for(1, 2, 1, 6000)[0];
    submit(&e, &log, healthy);
    wait_for(&log, &[healthy]);
    let healthy_ok = responses(&log, healthy) == vec![Ok(())];
    clear_hook();
    let clean = stop(e);
    println!(
        "RESULT wd02 {tag} sync={sync_callers} emetteurs={n} admis={admitted} repondus_apres_fenetre={answered_in_window} perdus={lost} \
         sync_resultats={:?} controle_refuse_une_fois={control_ok_once} shard_sain_ok={healthy_ok} arret_propre={clean}",
        sync_results.iter().map(|(_, r)| r.clone().err().unwrap_or_default()).take(1).collect::<Vec<_>>()
    );
    let _ = std::fs::remove_dir_all(&root);
    Window {
        admitted,
        answered_in_window,
        lost,
        control_ok_once,
        healthy_ok,
        clean,
    }
}

/// Step 0 (shutdown after panic), one sender, `call_async`: response lost (PASS-DET: violation manifested).
#[test]
fn wd02_panic_window_async_single() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let w = panic_window("a1", 1, false);
    assert!(
        w.admitted == 1 && w.answered_in_window == 0 && w.lost == 1,
        "perte attendue (violation) non manifestée"
    );
    assert!(w.control_ok_once && w.healthy_ok && w.clean);
}

/// Several senders (8 threads) during the window: all admitted responses are lost.
#[test]
fn wd02_panic_window_async_multi() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let w = panic_window("a8", 8, false);
    assert!(
        w.admitted == 8 && w.lost == 8,
        "perte attendue (violation) non manifestée"
    );
    assert!(w.control_ok_once && w.healthy_ok && w.clean);
}

/// Synchronous `Engine::call`: the caller receives an error (finalization by failure), no blocking.
#[test]
fn wd02_panic_window_sync_callers_are_unblocked_by_error() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let w = panic_window("s4", 4, true);
    assert!(w.admitted == 4 && w.answered_in_window == 4 && w.lost == 0);
    assert!(w.control_ok_once && w.healthy_ok && w.clean);
}

/// Step 1: normal shutdown. The window also exists without panic: a command admitted during shutdown is destroyed without a response.
#[test]
fn wd02_normal_shutdown_window() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (e, root) = start("norm", 2, None);
    let log: Log = Default::default();
    let warm = ids_for(0, 2, 4, 1);
    for i in &warm {
        submit(&e, &log, *i);
    }
    wait_for(&log, &warm);
    let (reach, go) = install_window(0, 1);
    let (e2, done) = (e.clone(), Arc::new(AtomicBool::new(false)));
    let d2 = done.clone();
    let stopper = std::thread::spawn(move || {
        e2.shutdown();
        d2.store(true, SeqCst);
    });
    reach.wait();
    let ids = ids_for(0, 2, 3, 3000);
    let admitted = ids.iter().filter(|i| submit(&e, &log, **i)).count();
    go.wait();
    stopper.join().unwrap();
    settle(500);
    let lost = ids
        .iter()
        .filter(|i| responses(&log, **i).is_empty())
        .count();
    clear_hook();
    println!(
        "RESULT wd02 normal_shutdown admis={admitted} perdus={lost} arret_termine={}",
        done.load(SeqCst)
    );
    drop(e);
    let _ = std::fs::remove_dir_all(&root);
    assert!(
        admitted == 3 && lost == 3,
        "perte attendue (violation) non manifestée à l'arrêt normal"
    );
}

/// Concurrent closing without barrier (non-deterministic): four senders flood shard 0 during the panic; we count
/// admitted requests left without a response. No assertion on the value (the window is a few instructions).
#[test]
fn wd02_concurrent_flood_characterization() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (e, root) = start("flood", 2, None);
    let (sub, ans, quit) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let ids = ids_for(0, 2, 4, 10_000_000);
    let hs: Vec<_> = ids
        .iter()
        .map(|base| {
            let (e2, s2, a2, q2, base) = (e.clone(), sub.clone(), ans.clone(), quit.clone(), *base);
            std::thread::spawn(move || {
                let mut k = 0u128;
                while !q2.load(SeqCst) {
                    let id = loop {
                        k += 1;
                        let c = base + k * 4096;
                        if shard_for(1, &c.to_le_bytes(), 2) == 0 {
                            break c;
                        }
                    };
                    s2.fetch_add(1, SeqCst);
                    let a3 = a2.clone();
                    e2.push_async(req(id), move |_| {
                        a3.fetch_add(1, SeqCst);
                    });
                }
            })
        })
        .collect();
    settle(50);
    fault::SHARD_PANIC_AFTER_FLUSH.store(true, SeqCst);
    settle(600);
    quit.store(true, SeqCst);
    for h in hs {
        h.join().unwrap();
    }
    settle(1500);
    let (s, a) = (sub.load(SeqCst), ans.load(SeqCst));
    stop(e);
    println!(
        "RESULT wd02 flood soumis={s} repondus={a} sans_reponse={}",
        s - a
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// M-NC-1: by the time `Engine::shutdown()` returns, every submitted request has received its response (writer held 600 ms,
/// shard panic after send). Without writer `finish` after panic (MNc), the batch is released AFTER the return: detection.
#[test]
fn m_nc_1_all_callbacks_answered_when_shutdown_returns() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (e, root) = start("mnc1", 1, None);
    let log: Log = Default::default();
    let warm: Vec<u128> = (1..=4).collect();
    for i in &warm {
        submit(&e, &log, *i);
    }
    wait_for(&log, &warm);
    fault::WRITER_COMMIT_DELAY_MS.store(600, SeqCst);
    fault::SHARD_PANIC_AFTER_FLUSH.store(true, SeqCst);
    let ids: Vec<u128> = (100..140).collect();
    for i in &ids {
        submit(&e, &log, *i);
    }
    let t = Instant::now();
    let clean = stop(e);
    let elapsed = t.elapsed();
    let at_return = ids
        .iter()
        .filter(|i| !responses(&log, **i).is_empty())
        .count();
    settle(1500);
    let finally = ids
        .iter()
        .filter(|i| responses(&log, **i).len() == 1)
        .count();
    println!(
        "RESULT mnc1 soumis={} repondus_au_retour_de_shutdown={at_return} repondus_une_fois_apres_attente={finally} duree_shutdown_ms={} arret_propre={clean}",
        ids.len(),
        elapsed.as_millis()
    );
    let _ = std::fs::remove_dir_all(&root);
    assert!(clean && finally == ids.len());
    assert_eq!(
        at_return,
        ids.len(),
        "M-NC-1 : réponses manquantes au retour de shutdown"
    );
}

/// Bound harness at REDUCED capacity (writer channel 8, group 4, mailbox 64): does NOT qualify the real capacity (65,536 / 1,024).
/// Three successive fills behind a held writer; retained responsibilities stay under the bound and return to zero.
#[test]
fn bound_reduced_capacity_harness() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    fault::WAL_CHANNEL_CAP_OVERRIDE.store(8, SeqCst);
    fault::WAL_BATCH_CAP_OVERRIDE.store(4, SeqCst);
    let (mailbox, lot) = (64usize, 256usize); // lot = writer's MAX_BATCH
    let (e, root) = start("bound", 1, Some(mailbox));
    let bound = (8 + 4 + 1) * lot + mailbox + lot;
    let mut peaks = Vec::new();
    let (sub, ans) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    // Conservation BY IDENTITY: one cell per request (round, rank), incremented on response; exactly 1 expected per submitted request.
    const SLOT: usize = 4_000_000;
    let seen: Arc<Vec<std::sync::atomic::AtomicU8>> =
        Arc::new((0..3 * SLOT).map(|_| Default::default()).collect());
    let mut submitted_idx: Vec<(usize, usize)> = Vec::new();
    for round in 0..3u128 {
        fault::WRITER_COMMIT_DELAY_MS.store(1500, SeqCst);
        let t = Instant::now();
        let mut k = 0u128;
        while t.elapsed() < Duration::from_millis(1200) {
            k += 1;
            assert!(
                (k as usize) < SLOT,
                "ronde trop longue pour le tableau d'identités"
            );
            sub.fetch_add(1, SeqCst);
            let (a2, s2, idx) = (
                ans.clone(),
                seen.clone(),
                round as usize * SLOT + k as usize,
            );
            e.push_async(req(round * 10_000_000 + k), move |_| {
                s2[idx].fetch_add(1, SeqCst);
                a2.fetch_add(1, SeqCst);
            });
        }
        submitted_idx.push((
            round as usize * SLOT + 1,
            round as usize * SLOT + k as usize,
        ));
        let held = sub.load(SeqCst) - ans.load(SeqCst);
        peaks.push(held);
        let t = Instant::now();
        while sub.load(SeqCst) != ans.load(SeqCst) && t.elapsed() < Duration::from_secs(20) {
            settle(5);
        }
        assert_eq!(
            sub.load(SeqCst),
            ans.load(SeqCst),
            "round {round} : responsabilités non rendues"
        );
    }
    let clean = stop(e);
    let (mut exact, mut missing, mut dup, mut stray) = (0usize, 0usize, 0usize, 0usize);
    for (i, c) in seen.iter().enumerate() {
        let inside = submitted_idx.iter().any(|(a, b)| i >= *a && i <= *b);
        match (inside, c.load(SeqCst)) {
            (true, 1) => exact += 1,
            (true, 0) => missing += 1,
            (true, _) => dup += 1,
            (false, 0) => {}
            (false, _) => stray += 1,
        }
    }
    println!("RESULT bound identite exactement_une_fois={exact} manquantes={missing} doublons={dup} hors_plage={stray}");
    assert!(
        missing == 0 && dup == 0 && stray == 0,
        "conservation par identité violée"
    );
    fault::WAL_CHANNEL_CAP_OVERRIDE.store(0, SeqCst);
    fault::WAL_BATCH_CAP_OVERRIDE.store(0, SeqCst);
    println!("RESULT bound pics_retenus={peaks:?} borne_logique={bound} soumis={} repondus={} arret_propre={clean}", sub.load(SeqCst), ans.load(SeqCst));
    let _ = std::fs::remove_dir_all(&root);
    assert!(
        clean && peaks.iter().all(|p| (*p as usize) <= bound),
        "borne dépassée"
    );
}
