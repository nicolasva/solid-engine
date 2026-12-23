//! C-2.3 option B — WD-02 witnesses replayed on the fix (`Reply` guard, recovery bin of the shard thread).
//! `cargo test -p solid-engine-server --features levelc-fault,snapshot-fault-injection --test levelc_c23e -- --test-threads=1 --nocapture`
//! Independent oracles: count PER IDENTITY (each submitted `job_id` has exactly one response), response content
//! (Unknown = `ErrorCode::Internal`, message "outcome unknown"; never "command not executed" for an admitted command),
//! engine oracle counters (callback from Drop / during unwind, loss of `Orphans`, `Reply` without owner).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::engine::{
    fault, CALLBACK_FROM_DROP, CALLBACK_WHILE_PANICKING, ORPHANS_LOST, REPLY_DROPPED_UNOWNED,
    REPLY_RECOVERED, REPLY_TRANSFERRED, REPLY_TRANSFER_FAILED,
};
use solid_engine_server::Engine;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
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

fn start(tag: &str, shards: usize) -> (Arc<Engine>, PathBuf) {
    start_cap(tag, shards, None)
}

fn start_cap(tag: &str, shards: usize, mailbox: Option<usize>) -> (Arc<Engine>, PathBuf) {
    let root = std::env::temp_dir().join(format!("se-c23e-{tag}-{}", std::process::id()));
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

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Oracles {
    from_drop: u64,
    while_panicking: u64,
    orphans_lost: u64,
    unowned: u64,
    transfer_failed: u64,
    transferred: u64,
    recovered: u64,
}

fn oracles() -> Oracles {
    Oracles {
        from_drop: CALLBACK_FROM_DROP.load(SeqCst),
        while_panicking: CALLBACK_WHILE_PANICKING.load(SeqCst),
        orphans_lost: ORPHANS_LOST.load(SeqCst),
        unowned: REPLY_DROPPED_UNOWNED.load(SeqCst),
        transfer_failed: REPLY_TRANSFER_FAILED.load(SeqCst),
        transferred: REPLY_TRANSFERRED.load(SeqCst),
        recovered: REPLY_RECOVERED.load(SeqCst),
    }
}

fn is_unknown(m: &str) -> bool {
    m.contains("outcome unknown")
}

struct Window {
    ids: Vec<u128>,
    per_id: Vec<usize>,
    all_unknown: bool,
    any_not_executed: bool,
    warm_known_once: bool,
    control_ok_once: bool,
    healthy_ok: bool,
    clean: bool,
    before: Oracles,
    after: Oracles,
}

/// Panic of shard 0, window between the last `try_recv` and `drop(rx)`, `n` senders during the window.
fn panic_window(tag: &str, n: usize, sync_callers: bool) -> Window {
    let (e, root) = start(tag, 2);
    let log: Log = Default::default();
    let warm: Vec<u128> = ids_for(0, 2, 4, 1)
        .into_iter()
        .chain(ids_for(1, 2, 4, 1))
        .collect();
    for i in &warm {
        submit(&e, &log, *i);
    }
    wait_for(&log, &warm);
    let before = oracles();
    let (reach, go) = install_window(0, 0);
    fault::SHARD_PANIC_AFTER_FLUSH.store(true, SeqCst);
    let trigger = ids_for(0, 2, 1, 1000)[0];
    submit(&e, &log, trigger);
    reach.wait();
    let ids = ids_for(0, 2, n, 2000);
    let mut sync_results: Vec<(u128, std::result::Result<(), String>)> = Vec::new();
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
            assert!(
                h.join().unwrap(),
                "émetteur refusé de façon synchrone : fenêtre non exercée"
            );
        }
        go.wait();
    }
    settle(1500);
    let got: Vec<Vec<std::result::Result<(), String>>> = if sync_callers {
        ids.iter()
            .map(|i| {
                sync_results
                    .iter()
                    .filter(|(j, _)| j == i)
                    .map(|(_, r)| r.clone())
                    .collect()
            })
            .collect()
    } else {
        ids.iter().map(|i| responses(&log, *i)).collect()
    };
    let per_id: Vec<usize> = got.iter().map(Vec::len).collect();
    let flat: Vec<&std::result::Result<(), String>> = got.iter().flatten().collect();
    let all_unknown = flat
        .iter()
        .all(|r| r.as_ref().err().is_some_and(|m| is_unknown(m)));
    let any_not_executed = flat.iter().any(|r| {
        r.as_ref()
            .err()
            .is_some_and(|m| m.contains("command not executed"))
    });
    let warm_known_once = warm.iter().all(|i| responses(&log, *i) == vec![Ok(())]);
    let control = ids_for(0, 2, 1, 5000)[0];
    submit(&e, &log, control);
    settle(100);
    let c = responses(&log, control);
    let control_ok_once = c.len() == 1 && c[0].is_err();
    let healthy = ids_for(1, 2, 1, 6000)[0];
    submit(&e, &log, healthy);
    wait_for(&log, &[healthy]);
    let healthy_ok = responses(&log, healthy) == vec![Ok(())];
    clear_hook();
    let clean = stop(e);
    let after = oracles();
    println!(
        "RESULT wdB {tag} sync={sync_callers} emetteurs={n} reponses_par_id={per_id:?} tous_unknown={all_unknown} not_executed={any_not_executed} \
         known_prealable_une_fois={warm_known_once} controle_refuse_une_fois={control_ok_once} shard_sain_ok={healthy_ok} arret_propre={clean} \
         oracles_avant={before:?} oracles_apres={after:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
    Window {
        ids,
        per_id,
        all_unknown,
        any_not_executed,
        warm_known_once,
        control_ok_once,
        healthy_ok,
        clean,
        before,
        after,
    }
}

fn assert_window(w: &Window, n: usize) {
    assert_eq!(w.ids.len(), n);
    assert!(
        w.per_id.iter().all(|c| *c == 1),
        "chaque identité exactement une réponse : {:?}",
        w.per_id
    );
    assert!(
        w.all_unknown,
        "résultat Unknown attendu pour une commande admise détruite"
    );
    assert!(
        !w.any_not_executed,
        "jamais NotExecuted sur la seule base d'une destruction"
    );
    assert!(
        w.warm_known_once,
        "Known déjà publié préservé, une seule fois"
    );
    assert!(w.control_ok_once && w.healthy_ok && w.clean);
    assert_eq!(
        (
            w.after.from_drop,
            w.after.while_panicking,
            w.after.orphans_lost
        ),
        (
            w.before.from_drop,
            w.before.while_panicking,
            w.before.orphans_lost
        )
    );
    assert_eq!(
        (w.after.unowned, w.after.transfer_failed),
        (w.before.unowned, w.before.transfer_failed)
    );
    assert!(w.after.recovered - w.before.recovered >= n as u64);
}

#[test]
fn wdb_panic_window_async_single() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_window(&panic_window("a1", 1, false), 1);
}

#[test]
fn wdb_panic_window_async_multi8() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_window(&panic_window("a8", 8, false), 8);
}

/// Several late transfers (32 senders): all recovered exactly once.
#[test]
fn wdb_panic_window_late_transfers_32() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_window(&panic_window("a32", 32, false), 32);
}

/// Synchronous calls: the caller receives the Unknown finalization from the owner (no longer a mere channel disconnection).
#[test]
fn wdb_panic_window_sync_callers_get_finalization() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_window(&panic_window("s4", 4, true), 4);
}

/// Normal shutdown: a command admitted during shutdown (after the last drain, before `drop(rx)`) is finalized Unknown.
#[test]
fn wdb_normal_shutdown_window() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (e, root) = start("norm", 2);
    let log: Log = Default::default();
    let warm = ids_for(0, 2, 4, 1);
    for i in &warm {
        submit(&e, &log, *i);
    }
    wait_for(&log, &warm);
    let before = oracles();
    let (reach, go) = install_window(0, 1);
    let e2 = e.clone();
    let stopper = std::thread::spawn(move || e2.shutdown());
    reach.wait();
    let ids = ids_for(0, 2, 3, 3000);
    let admitted = ids.iter().filter(|i| submit(&e, &log, **i)).count();
    go.wait();
    stopper.join().unwrap();
    settle(300);
    let after = oracles();
    let per_id: Vec<usize> = ids.iter().map(|i| responses(&log, *i).len()).collect();
    let unknown = ids.iter().all(|i| {
        responses(&log, *i)
            .iter()
            .all(|r| r.as_ref().err().is_some_and(|m| is_unknown(m)))
    });
    clear_hook();
    println!("RESULT wdB normal_shutdown admis={admitted} reponses_par_id={per_id:?} tous_unknown={unknown} oracles_avant={before:?} oracles_apres={after:?}");
    drop(e);
    let _ = std::fs::remove_dir_all(&root);
    assert!(admitted == 3 && per_id.iter().all(|c| *c == 1) && unknown);
    assert_eq!(
        (
            after.from_drop,
            after.while_panicking,
            after.orphans_lost,
            after.unowned,
            after.transfer_failed
        ),
        (
            before.from_drop,
            before.while_panicking,
            before.orphans_lost,
            before.unowned,
            before.transfer_failed
        )
    );
}

/// Refusal after close and command without admission: synchronous refusal exactly once, no spurious Unknown response.
#[test]
fn wdb_refusal_after_close_is_exactly_once() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let w = panic_window("ctl", 1, false);
    assert!(w.control_ok_once);
}

/// Deterministic saturation at reduced capacity (mailbox 64), shard held in the panic window: the queue is full, the 65th
/// command is refused exactly once (Overloaded, non-admission), the 64 admitted ones are all recovered exactly once
/// (Unknown). This does NOT qualify the real capacity (4,096).
#[test]
fn wdb_reduced_capacity_saturation() {
    let _g = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (e, root) = start_cap("sat", 1, Some(64));
    let log: Log = Default::default();
    let warm = ids_for(0, 1, 2, 1);
    for i in &warm {
        submit(&e, &log, *i);
    }
    wait_for(&log, &warm);
    let before = oracles();
    let (reach, go) = install_window(0, 0);
    fault::SHARD_PANIC_AFTER_FLUSH.store(true, SeqCst);
    submit(&e, &log, ids_for(0, 1, 1, 1000)[0]);
    reach.wait();
    let ids = ids_for(0, 1, 70, 2000);
    let admitted: Vec<u128> = ids
        .iter()
        .copied()
        .filter(|i| submit(&e, &log, *i))
        .collect();
    let refused: Vec<u128> = ids
        .iter()
        .copied()
        .filter(|i| !admitted.contains(i))
        .collect();
    go.wait();
    settle(1500);
    let adm_once = admitted.iter().all(|i| {
        let r = responses(&log, *i);
        r.len() == 1 && r[0].as_ref().err().is_some_and(|m| is_unknown(m))
    });
    let ref_once = refused.iter().all(|i| {
        let r = responses(&log, *i);
        r.len() == 1
            && r[0]
                .as_ref()
                .err()
                .is_some_and(|m| m.contains("full") && !is_unknown(m))
    });
    let known = warm.iter().all(|i| responses(&log, *i) == vec![Ok(())]);
    clear_hook();
    let clean = stop(e);
    let after = oracles();
    println!(
        "RESULT wdB saturation mailbox=64 admises={} refuses={} admises_unknown_une_fois={adm_once} refuses_une_fois={ref_once} known_prealable={known} \
         arret_propre={clean} transferts={} recuperes={} oracles_avant={before:?} oracles_apres={after:?}",
        admitted.len(),
        refused.len(),
        after.transferred - before.transferred,
        after.recovered - before.recovered
    );
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(admitted.len(), 64);
    assert!(adm_once && ref_once && known && clean);
    assert_eq!(
        after.recovered - before.recovered,
        64,
        "les 64 admises (le déclencheur est finalisé par `pending`/writer, pas par la garde)"
    );
    assert_eq!(
        (
            after.unowned,
            after.transfer_failed,
            after.from_drop,
            after.while_panicking
        ),
        (
            before.unowned,
            before.transfer_failed,
            before.from_drop,
            before.while_panicking
        )
    );
}
