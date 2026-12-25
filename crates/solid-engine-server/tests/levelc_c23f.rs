//! C-2.3 Linux — deterministic WD-03 witnesses (shard-owning reactor) on fix B.
//! `cargo test -p solid-engine-server --features levelc-fault,snapshot-fault-injection --test levelc_c23f -- --test-threads=1 --nocapture`
//! Independent oracles, BY IDENTITY: each submitted `job_id` receives exactly one response; the content distinguishes Ok (Known),
//! Unknown ("outcome unknown") and NotExec ("command not executed", reserved for commands never extracted); the engine
//! counters (callback from Drop / during unwind, lost `Orphans`, `Reply` without owner, transfer failure) stay at 0.
#![cfg(target_os = "linux")]
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::engine::{
    fault, mailbox_close_counters, CALLBACK_FROM_DROP, CALLBACK_WHILE_PANICKING, ORPHANS_LOST,
    REPLY_DROPPED_UNOWNED, REPLY_RECOVERED, REPLY_TRANSFERRED, REPLY_TRANSFER_FAILED,
    WRITER_CALLBACK_PANICS,
};
use solid_engine_server::Engine;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq)]
enum K {
    Ok,
    Unknown,
    NotExec,
    Refused(String),
}

type Log = Arc<Mutex<Vec<(u128, K)>>>;

static SERIAL: Mutex<()> = Mutex::new(());

fn kind(r: std::result::Result<PushOutcome, EngineError>) -> K {
    match r {
        Ok(_) => K::Ok,
        Err(e) if e.message.contains("outcome unknown") => K::Unknown,
        Err(e) if e.message.contains("command not executed") => K::NotExec,
        Err(e) => K::Refused(format!("{:?}: {}", e.code, e.message)),
    }
}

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

fn rig(tag: &str) -> (Arc<Engine>, PathBuf) {
    std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
    let root = std::env::temp_dir().join(format!("se-c23f-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut cfg = Config::default();
    cfg.engine.shards = 2;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    let e = Engine::start_with_capacity(cfg, Some(1 << 30)).unwrap();
    let live = Arc::new(AtomicUsize::new(0));
    let (h, t) = solid_engine_server::reactor::start(&e, &live, 2, None);
    std::mem::forget((h, t, live));
    (e, root)
}

fn ids_for(shard: usize, count: usize, from: u128) -> Vec<u128> {
    (from..)
        .filter(|id| shard_for(1, &id.to_le_bytes(), 2) == shard)
        .take(count)
        .collect()
}

fn submit(e: &Engine, log: &Log, id: u128) {
    let l = log.clone();
    e.push_async(req(id), move |r| l.lock().unwrap().push((id, kind(r))));
}

fn responses(log: &Log, id: u128) -> Vec<K> {
    log.lock()
        .unwrap()
        .iter()
        .filter(|(j, _)| *j == id)
        .map(|(_, k)| k.clone())
        .collect()
}

/// Waits for a response per identity, then leaves time for a possible second response (double finalization) to show up.
fn wait_all(log: &Log, ids: &[u128]) {
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(20)
        && !ids.iter().all(|i| !responses(log, *i).is_empty())
    {
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(400));
}

fn once(log: &Log, ids: &[u128]) -> Vec<K> {
    ids.iter()
        .map(|i| {
            let v = responses(log, *i);
            assert_eq!(
                v.len(),
                1,
                "identité {i} : {} réponse(s) au lieu d'une ({v:?})",
                v.len()
            );
            v[0].clone()
        })
        .collect()
}

fn warm(e: &Engine, log: &Log, ids: &[u128]) {
    for id in ids {
        submit(e, log, *id);
    }
    wait_all(log, ids);
    assert!(
        once(log, ids).iter().all(|k| *k == K::Ok),
        "échauffement : Ok attendu"
    );
}

fn arm_reactor(shard: usize, needs_cmd: bool) {
    fault::REACTOR_PANIC_NEEDS_CMD.store(needs_cmd, SeqCst);
    fault::REACTOR_PANIC_SHARD.store(shard, SeqCst);
}

fn wait_reactor_dead(before: u64) {
    let t = Instant::now();
    while mailbox_close_counters()[0] <= before {
        assert!(t.elapsed() < Duration::from_secs(15), "reactor jamais mort");
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[derive(Clone, Copy, Debug)]
struct O {
    from_drop: u64,
    while_panicking: u64,
    orphans_lost: u64,
    unowned: u64,
    transfer_failed: u64,
    transferred: u64,
    recovered: u64,
    cb_panics: u64,
}

fn o() -> O {
    O {
        from_drop: CALLBACK_FROM_DROP.load(SeqCst),
        while_panicking: CALLBACK_WHILE_PANICKING.load(SeqCst),
        orphans_lost: ORPHANS_LOST.load(SeqCst),
        unowned: REPLY_DROPPED_UNOWNED.load(SeqCst),
        transfer_failed: REPLY_TRANSFER_FAILED.load(SeqCst),
        transferred: REPLY_TRANSFERRED.load(SeqCst),
        recovered: REPLY_RECOVERED.load(SeqCst),
        cb_panics: WRITER_CALLBACK_PANICS.load(SeqCst),
    }
}

/// Common invariants, checked after the engine has fully stopped.
fn clean(b: O, tag: &str) {
    let a = o();
    // Observable activation (C2.5-d, D546): a witness with transferred=0 does not qualify the recovery.
    println!(
        "ACT {tag} transferred={} recovered={} unowned={} transfer_failed={}",
        a.transferred - b.transferred,
        a.recovered - b.recovered,
        a.unowned - b.unowned,
        a.transfer_failed - b.transfer_failed
    );
    assert_eq!(a.from_drop - b.from_drop, 0, "{tag}: callback depuis Drop");
    assert_eq!(
        a.while_panicking - b.while_panicking,
        0,
        "{tag}: callback pendant unwind"
    );
    assert_eq!(a.orphans_lost - b.orphans_lost, 0, "{tag}: Orphans perdu");
    assert_eq!(
        a.unowned - b.unowned,
        0,
        "{tag}: Reply détruite sans propriétaire"
    );
    assert_eq!(
        a.transfer_failed - b.transfer_failed,
        0,
        "{tag}: transfert en échec"
    );
    assert_eq!(
        a.transferred - b.transferred,
        a.recovered - b.recovered,
        "{tag}: transferts != récupérations (responsabilité non finalisée)"
    );
}

fn stop(e: Arc<Engine>, root: PathBuf) {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        e.shutdown();
        drop(e);
        let _ = tx.send(());
    });
    assert!(
        rx.recv_timeout(Duration::from_secs(30)).is_ok(),
        "arrêt bloqué"
    );
    std::thread::sleep(Duration::from_millis(300));
    let _ = std::fs::remove_dir_all(&root);
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
}

fn healthy_shard_serves(e: &Engine) {
    for id in ids_for(1, 3, 900_000) {
        e.push(req(id)).expect("shard sain isolé");
    }
}

/// W-1: panic with responsibilities in `Direct.pending` (after `apply`, before any finalization).
#[test]
fn w1_panic_with_direct_pending() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w1");
    let log: Log = Default::default();
    let w = ids_for(0, 3, 1);
    warm(&e, &log, &w);
    let b = o();
    let c0 = mailbox_close_counters()[0];
    fault::REACTOR_PANIC_AFTER_APPLY.store(0, SeqCst);
    let ids = ids_for(0, 4, 1000);
    submit(&e, &log, ids[0]);
    wait_reactor_dead(c0);
    for id in &ids[1..] {
        submit(&e, &log, *id);
    }
    wait_all(&log, &ids);
    let k = once(&log, &ids);
    assert_eq!(
        k[0],
        K::Unknown,
        "commande extraite (pending) : Unknown, jamais NotExec ni Ok"
    );
    assert!(
        k.iter().all(|x| matches!(x, K::NotExec | K::Unknown)),
        "{k:?}"
    );
    assert!(
        once(&log, &w).iter().all(|x| *x == K::Ok),
        "Known conservé, sans seconde finalisation"
    );
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w1");
}

/// W-2: panic in the middle of consuming an `apply` batch (two commands applied, four destroyed by the unwind).
#[test]
fn w2_panic_in_the_middle_of_an_apply_batch() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w2");
    let log: Log = Default::default();
    let w = ids_for(0, 3, 1);
    warm(&e, &log, &w);
    let gate = e.stall_shard(0);
    gate.wait_started();
    let ids = ids_for(0, 6, 2000);
    for id in &ids {
        submit(&e, &log, *id);
    }
    let b = o();
    let c0 = mailbox_close_counters()[0];
    fault::REACTOR_APPLY_PANIC.store(2, SeqCst);
    gate.release();
    wait_reactor_dead(c0);
    wait_all(&log, &ids);
    let k = once(&log, &ids);
    assert!(
        k.iter().all(|x| *x == K::Unknown),
        "toutes admises (extraites) : Unknown ; aucun Ok, aucun NotExec : {k:?}"
    );
    let a = o();
    assert_eq!(
        (a.transferred - b.transferred, a.recovered - b.recovered),
        (4, 4),
        "4 Reply détruites par l'unwind, 4 récupérées"
    );
    assert!(once(&log, &w).iter().all(|x| *x == K::Ok));
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w2");
}

/// W-3: mailbox closure while concurrent producers are submitting.
#[test]
fn w3_concurrent_producers_during_close() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w3");
    let log: Log = Default::default();
    let b = o();
    let c0 = mailbox_close_counters()[0];
    let mut hs = vec![];
    let all: Vec<u128> = ids_for(0, 6000, 10_000);
    // The reactor panics on a command that arrives after the arming: the last ones of each producer wait for it, even if this thread is late.
    let armed = Arc::new(AtomicBool::new(false));
    for chunk in all.chunks(1500) {
        let (e2, l2, ids) = (e.clone(), log.clone(), chunk.to_vec());
        let armed = armed.clone();
        hs.push(std::thread::spawn(move || {
            for (i, id) in ids.into_iter().enumerate() {
                while i >= 1400 && !armed.load(SeqCst) {
                    std::thread::yield_now();
                }
                submit(&e2, &l2, id);
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(2));
    arm_reactor(0, true);
    armed.store(true, SeqCst);
    for h in hs {
        h.join().unwrap();
    }
    wait_reactor_dead(c0);
    wait_all(&log, &all);
    let k = once(&log, &all);
    let bad: Vec<_> = k
        .iter()
        .filter(|x| matches!(x, K::Refused(m) if !m.contains("mailbox is full")))
        .collect();
    assert!(bad.is_empty(), "refus inattendus : {bad:?}");
    println!(
        "W3 Ok={} Unknown={} NotExec={} Refused={}",
        k.iter().filter(|x| **x == K::Ok).count(),
        k.iter().filter(|x| **x == K::Unknown).count(),
        k.iter().filter(|x| **x == K::NotExec).count(),
        k.iter().filter(|x| matches!(x, K::Refused(_))).count()
    );
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w3");
}

/// W-4: writer already dead (real SendError) then reactor panic.
#[test]
fn w4_writer_already_dead_then_reactor_panic() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w4");
    let log: Log = Default::default();
    let w = ids_for(0, 2, 1);
    warm(&e, &log, &w);
    let b = o();
    let se0 = fault::SEND_ERROR_RECOVERED.load(SeqCst);
    fault::KILL_WRITER_BEFORE_SEND.store(true, SeqCst);
    let first = ids_for(0, 1, 3000);
    submit(&e, &log, first[0]);
    wait_all(&log, &first);
    assert!(
        fault::SEND_ERROR_RECOVERED.load(SeqCst) > se0,
        "activation : chemin SendError réellement parcouru"
    );
    assert_ne!(
        once(&log, &first)[0],
        K::Ok,
        "writer mort : aucun succès confirmé"
    );
    let c0 = mailbox_close_counters()[0];
    arm_reactor(0, true);
    let ids = ids_for(0, 3, 3100);
    for id in &ids {
        submit(&e, &log, *id);
    }
    wait_reactor_dead(c0);
    wait_all(&log, &ids);
    let k = once(&log, &ids);
    assert!(k.iter().all(|x| *x != K::Ok), "{k:?}");
    assert!(once(&log, &w).iter().all(|x| *x == K::Ok));
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w4");
}

/// W-5: live writer (batch held) during the reactor panic: the already-written batch is durably finalized (Known).
#[test]
fn w5_writer_alive_during_reactor_panic() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w5");
    let log: Log = Default::default();
    let b = o();
    fault::WRITER_COMMIT_DELAY_MS.store(600, SeqCst);
    let first = ids_for(0, 1, 4000);
    submit(&e, &log, first[0]);
    std::thread::sleep(Duration::from_millis(150));
    assert!(
        responses(&log, first[0]).is_empty(),
        "activation : lot retenu par le writer"
    );
    let c0 = mailbox_close_counters()[0];
    arm_reactor(0, true);
    let second = ids_for(0, 2, 4100);
    for id in &second {
        submit(&e, &log, *id);
    }
    wait_reactor_dead(c0);
    wait_all(&log, &[first[0], second[0], second[1]]);
    assert_eq!(
        once(&log, &first)[0],
        K::Ok,
        "lot déjà écrit et synchronisé par le writer vivant : Known conservé"
    );
    assert!(
        once(&log, &second).iter().all(|x| *x != K::Ok),
        "commandes jamais écrites : jamais Ok"
    );
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w5");
}

/// W-10 (MR6): writer lifecycle. A batch A is held by the live writer, a batch B waits in its queue, then the reactor
/// dies. Oracles independent of the client responses: (1) the writer actually shuts down (`WRITER_FINALIZED`) while the
/// engine is still running (no `shutdown`); (2) it is shut down BEFORE the recovery declares itself finished
/// (`SHARD_RECOVERED`); (3) A and B finalized Known (responsibilities kept to the end), exactly once each.
#[test]
fn w10_writer_is_extinguished_before_recovery_completes_and_keeps_its_responsibilities() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w10");
    let log: Log = Default::default();
    let b = o();
    fault::WRITER_COMMIT_DELAY_MS.store(600, SeqCst);
    let a = ids_for(0, 1, 5000);
    submit(&e, &log, a[0]);
    std::thread::sleep(Duration::from_millis(150));
    assert!(
        responses(&log, a[0]).is_empty(),
        "activation : lot A retenu par le writer"
    );
    let bb = ids_for(0, 1, 5100);
    submit(&e, &log, bb[0]);
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        responses(&log, bb[0]).is_empty(),
        "activation : lot B en file derrière le writer"
    );
    let (wf0, sr0) = (
        fault::WRITER_FINALIZED.load(SeqCst),
        solid_engine_server::engine::SHARD_RECOVERED.load(SeqCst),
    );
    let c0 = mailbox_close_counters()[0];
    arm_reactor(0, true);
    let t = ids_for(0, 1, 5200);
    submit(&e, &log, t[0]);
    wait_reactor_dead(c0);
    let start = Instant::now();
    while solid_engine_server::engine::SHARD_RECOVERED.load(SeqCst) <= sr0 {
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "récupération jamais terminée"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        fault::WRITER_FINALIZED.load(SeqCst) > wf0,
        "récupération déclarée terminée alors que le writer n'est pas éteint (moteur toujours actif)"
    );
    wait_all(&log, &[a[0], bb[0], t[0]]);
    let k = once(&log, &[a[0], bb[0], t[0]]);
    assert_eq!(k[0], K::Ok, "lot A conservé : Known");
    assert_eq!(k[1], K::Ok, "lot B (en file) conservé : Known");
    assert_ne!(k[2], K::Ok, "commande jamais appliquée : jamais Ok");
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w10");
}

/// W-6: normal shutdown with responsibilities still held by the writer.
#[test]
fn w6_normal_shutdown_with_pending_responsibilities() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w6");
    let log: Log = Default::default();
    let b = o();
    fault::WRITER_COMMIT_DELAY_MS.store(400, SeqCst);
    let ids: Vec<u128> = ids_for(0, 5, 5000)
        .into_iter()
        .chain(ids_for(1, 5, 5000))
        .collect();
    for id in &ids {
        submit(&e, &log, *id);
    }
    std::thread::sleep(Duration::from_millis(80));
    stop(e, root);
    wait_all(&log, &ids);
    let k = once(&log, &ids);
    assert!(k
        .iter()
        .all(|x| matches!(x, K::Ok | K::Unknown | K::NotExec | K::Refused(_))));
    assert!(
        !k.contains(&K::Unknown),
        "arrêt normal : aucune responsabilité perdue ni rendue incertaine : {k:?}"
    );
    clean(b, "w6");
}

/// W-7: panicking callback and reentrant callback during recovery (entire `pending` batch).
#[test]
fn w7_panicking_and_reentrant_callbacks_during_recovery() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w7");
    let log: Log = Default::default();
    let b = o();
    let gate = e.stall_shard(0);
    gate.wait_started();
    let ids = ids_for(0, 5, 6000);
    let z = ids_for(0, 1, 6500)[0];
    for (n, id) in ids.iter().enumerate() {
        let (l, e2, id) = (log.clone(), e.clone(), *id);
        e.push_async(req(id), move |r| {
            l.lock().unwrap().push((id, kind(r)));
            match n {
                1 => panic!("callback en panic (W-7)"),
                2 => {
                    let l3 = l.clone();
                    e2.push_async(req(z), move |r| l3.lock().unwrap().push((z, kind(r))));
                }
                _ => {}
            }
        });
    }
    let c0 = mailbox_close_counters()[0];
    fault::REACTOR_PANIC_AFTER_APPLY.store(0, SeqCst);
    gate.release();
    wait_reactor_dead(c0);
    let all: Vec<u128> = ids.iter().copied().chain([z]).collect();
    wait_all(&log, &all);
    let k = once(&log, &all);
    assert!(k[..5].iter().all(|x| *x == K::Unknown), "{k:?}");
    assert_eq!(
        k[5],
        K::NotExec,
        "commande soumise depuis un callback de récupération : refus explicite"
    );
    assert!(
        o().cb_panics > b.cb_panics,
        "activation : le callback en panic a été exécuté et isolé"
    );
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w7");
}

/// W-8: response already authorized (durable) but not transmitted (writer dead after sync): the Known content is kept.
#[test]
fn w8_authorized_response_not_yet_transmitted() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (e, root) = rig("w8");
    let log: Log = Default::default();
    let b = o();
    fault::WRITER_PANIC_AFTER_SYNC_OK.store(true, SeqCst);
    let first = ids_for(0, 1, 7000);
    submit(&e, &log, first[0]);
    wait_all(&log, &first);
    assert_eq!(
        once(&log, &first)[0],
        K::Ok,
        "sync réussi avant la panique du writer : Known (jamais Unknown)"
    );
    let c0 = mailbox_close_counters()[0];
    arm_reactor(0, true);
    let more = ids_for(0, 2, 7100);
    for id in &more {
        submit(&e, &log, *id);
    }
    wait_reactor_dead(c0);
    wait_all(&log, &more);
    assert!(once(&log, &more).iter().all(|x| *x != K::Ok));
    assert_eq!(
        responses(&log, first[0]).len(),
        1,
        "aucune seconde finalisation"
    );
    healthy_shard_serves(&e);
    stop(e, root);
    clean(b, "w8");
}

/// Independent observation: the callback itself captures its call stack and the unwind state. No engine counter.
/// A `Drop::drop`/`drop_in_place` frame of a type whose name contains `needle` means "executed from the destruction of that type".
#[inline(never)]
fn run_from_drop_of(needle: &str) -> (bool, bool) {
    let bt = std::backtrace::Backtrace::force_capture().to_string();
    let from_drop = bt.lines().any(|l| {
        l.contains(needle) && (l.contains("ops::drop::Drop>::drop") || l.contains("drop_in_place"))
    });
    (from_drop, std::thread::panicking())
}

struct DropProbe(Arc<Mutex<Option<(bool, bool)>>>);
impl Drop for DropProbe {
    #[inline(never)]
    fn drop(&mut self) {
        *self.0.lock().unwrap() = Some(run_from_drop_of("DropProbe"));
    }
}

/// W-9 (reserve MB4): no callback is executed from `Reply::drop` nor during an unwind, observed from the callback.
#[test]
fn w9_no_callback_runs_from_reply_drop_or_during_unwind() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Positive control of the method: a callback executed from a Drop is indeed recognized.
    let seen = Arc::new(Mutex::new(None));
    drop(DropProbe(seen.clone()));
    assert_eq!(
        *seen.lock().unwrap(),
        Some((true, false)),
        "la méthode d'observation doit reconnaître un callback depuis Drop"
    );
    // Scenario W-2: 4 Replies destroyed by the reactor unwind; each callback observes its own stack.
    let (e, root) = rig("w9");
    let obs: Arc<Mutex<Vec<(u128, bool, bool)>>> = Default::default();
    let log: Log = Default::default();
    let gate = e.stall_shard(0);
    gate.wait_started();
    let ids = ids_for(0, 6, 8000);
    for id in &ids {
        let (l, ob, id) = (log.clone(), obs.clone(), *id);
        e.push_async(req(id), move |r| {
            let (from_drop, unwinding) = run_from_drop_of("engine::Reply");
            ob.lock().unwrap().push((id, from_drop, unwinding));
            l.lock().unwrap().push((id, kind(r)));
        });
    }
    let b = o();
    let c0 = mailbox_close_counters()[0];
    fault::REACTOR_APPLY_PANIC.store(2, SeqCst);
    gate.release();
    wait_reactor_dead(c0);
    wait_all(&log, &ids);
    assert!(once(&log, &ids).iter().all(|x| *x == K::Unknown));
    let ob = obs.lock().unwrap().clone();
    assert_eq!(ob.len(), 6, "une observation par identité");
    assert!(
        ob.iter().all(|(_, d, u)| !d && !u),
        "callback exécuté depuis Reply::drop ou pendant un unwind : {ob:?}"
    );
    stop(e, root);
    clean(b, "w9");
}

fn mem_engine() -> Arc<Engine> {
    std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.storage.durability = Durability::Memory;
    Engine::start(cfg).unwrap()
}

/// Q-START, phase A: command admitted BEFORE the reactor starts, then reactor started. The responsibility must be honored once.
#[test]
#[ignore = "témoin HISTORIQUE (comportement avant Q-START : admission avant démarrage) ; remplacé par qs_* actifs"]
fn q_start_a_admitted_before_reactor_start_is_honoured_when_reactor_starts() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    let log: Log = Default::default();
    let u0 = REPLY_DROPPED_UNOWNED.load(SeqCst);
    submit(&e, &log, 9001); // submitted; admitted (no synchronous response: no refusal)
    assert!(
        responses(&log, 9001).is_empty(),
        "pas de refus synchrone : la commande est admise et la responsabilité transférée au moteur"
    );
    let live = Arc::new(AtomicUsize::new(0));
    let (h, t) = solid_engine_server::reactor::start(&e, &live, 1, None); // reactor started
    std::mem::forget((h, t, live));
    wait_all(&log, &[9001]);
    assert_eq!(responses(&log, 9001), vec![K::Ok]);
    assert_eq!(REPLY_DROPPED_UNOWNED.load(SeqCst) - u0, 0);
}

/// Q-START, phase B: command admitted, reactor NEVER started, engine destroyed. Characterization: observes the fate of the responsibility.
#[test]
#[ignore = "témoin HISTORIQUE AN-C-WD-05 (échouait avant Q-START : finalisations=0, unowned=1) ; remplacé par qs_* actifs"]
fn q_start_b_admitted_never_started_then_engine_destroyed_characterization() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    let log: Log = Default::default();
    let u0 = REPLY_DROPPED_UNOWNED.load(SeqCst);
    submit(&e, &log, 9002);
    let admitted = responses(&log, 9002).is_empty();
    drop(e); // engine destroyed, without a reactor
    std::thread::sleep(Duration::from_millis(300));
    let fin = responses(&log, 9002);
    let un = REPLY_DROPPED_UNOWNED.load(SeqCst) - u0;
    println!(
        "QSTART_B admitted={admitted} finalisations={} unowned={un}",
        fin.len()
    );
    assert!(admitted);
    assert_eq!(
        fin.len(),
        1,
        "responsabilité admise détruite sans finalisation (finalisations={}, unowned={un})",
        fin.len()
    );
}

/// Q-OOM, child: injected `try_reserve(1)` failure (never a real OOM) during the destruction of `Reply` by the reactor unwind.
/// Only runs when launched by the parent (`C23F_OOM_CHILD=1`).
#[test]
#[ignore = "sous-processus de q_oom_fail_stop_in_supervised_subprocess"]
fn q_oom_child() {
    if std::env::var("C23F_OOM_CHILD").is_err() {
        return;
    }
    let (e, _root) = rig("qoom");
    let gate = e.stall_shard(0);
    gate.wait_started();
    for id in ids_for(0, 6, 9500) {
        e.push_async(req(id), move |_| {
            let (from_drop, unwinding) = run_from_drop_of("engine::Reply");
            println!("CB id={id} from_drop={from_drop} unwinding={unwinding}");
        });
    }
    if std::env::var("C23F_OOM_NOINJECT").is_err() {
        fault::FAIL_TRANSFER_RESERVE.store(true, SeqCst);
    }
    fault::REACTOR_APPLY_PANIC.store(2, SeqCst);
    gate.release();
    std::thread::sleep(Duration::from_secs(8));
    println!("SURVIVED");
}

/// Q-OOM: the fail-stop is triggered (process abort), with no silent continuation nor callback from Drop.
#[test]
fn q_oom_fail_stop_in_supervised_subprocess() {
    use std::os::unix::process::ExitStatusExt;
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "q_oom_child",
            "--ignored",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("C23F_OOM_CHILD", "1")
        .output()
        .unwrap();
    let (so, se) = (
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    println!(
        "QOOM status={:?} signal={:?}",
        out.status.code(),
        out.status.signal()
    );
    assert!(
        se.contains("Q-OOM injection active"),
        "activation de l'injection non observée : {se}"
    );
    assert_eq!(
        out.status.signal(),
        Some(6),
        "terminaison anormale attendue (SIGABRT) ; status={:?}",
        out.status
    );
    assert!(
        !so.contains("SURVIVED"),
        "poursuite silencieuse après l'échec de réservation"
    );
    assert!(
        !so.contains("from_drop=true") && !so.contains("unwinding=true"),
        "callback depuis Drop ou pendant unwind : {so}"
    );
}

/// Negative control of Q-OOM: without injection, the same scenario does NOT end with an abort (the fail-stop does come from the injection).
#[test]
fn q_oom_control_without_injection_does_not_abort() {
    use std::os::unix::process::ExitStatusExt;
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "q_oom_child",
            "--ignored",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("C23F_OOM_CHILD", "1")
        .env("C23F_OOM_NOINJECT", "1")
        .output()
        .unwrap();
    let so = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.signal(), None);
    assert!(so.contains("SURVIVED"));
    assert!(
        so.matches("CB id=").count() >= 1
            && !so.contains("from_drop=true")
            && !so.contains("unwinding=true"),
        "{so}"
    );
}

// ---- Q-START witnesses for the proposed diff (mailbox closed until `open` by the armed reactor) ----

fn start_reactor_1(e: &Arc<Engine>) {
    let live = Arc::new(AtomicUsize::new(0));
    let (h, t) = solid_engine_server::reactor::start(e, &live, 1, None);
    std::mem::forget((h, t, live));
}

/// Submission before startup: refused once, no effect; normal startup; the same identity is then accepted (no residual effect).
#[test]
fn qs_submit_before_start_is_refused_without_effect_then_normal_start() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    let log: Log = Default::default();
    let u0 = REPLY_DROPPED_UNOWNED.load(SeqCst);
    submit(&e, &log, 9101);
    let r = responses(&log, 9101);
    assert!(
        matches!(r.as_slice(), [K::NotExec]) || matches!(r.as_slice(), [K::Refused(_)]),
        "refus synchrone attendu : {r:?}"
    );
    start_reactor_1(&e);
    submit(&e, &log, 9101); // same identity: if a residual effect existed, this would be a duplicate
    wait_all(&log, &[9101]);
    let all = responses(&log, 9101);
    assert_eq!(all.len(), 2, "{all:?}");
    assert_eq!(
        all[1],
        K::Ok,
        "la commande refusée n'a produit aucun effet : {all:?}"
    );
    assert_eq!(REPLY_DROPPED_UNOWNED.load(SeqCst) - u0, 0);
}

/// Destruction without startup: the command is refused (finalized once), never silently destroyed.
#[test]
fn qs_destroy_without_start_loses_nothing() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    let log: Log = Default::default();
    let u0 = REPLY_DROPPED_UNOWNED.load(SeqCst);
    submit(&e, &log, 9102);
    drop(e);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(responses(&log, 9102).len(), 1);
    assert_eq!(REPLY_DROPPED_UNOWNED.load(SeqCst) - u0, 0);
}

/// Submission concurrent with startup: exactly one response per identity (Ok or refusal), never a loss; the Oks are real effects.
#[test]
fn qs_concurrent_submission_with_start_one_response_per_identity() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    let log: Log = Default::default();
    let u0 = REPLY_DROPPED_UNOWNED.load(SeqCst);
    let ids: Vec<u128> = (20000..20800).collect();
    let go = Arc::new(std::sync::Barrier::new(5));
    let producers: Vec<_> = (0..4)
        .map(|p| {
            let (e, log, go) = (e.clone(), log.clone(), go.clone());
            let mine: Vec<u128> = ids
                .iter()
                .copied()
                .filter(|i| (*i as usize) % 4 == p)
                .collect();
            std::thread::spawn(move || {
                go.wait();
                for id in mine {
                    submit(&e, &log, id);
                }
            })
        })
        .collect();
    go.wait();
    start_reactor_1(&e);
    for p in producers {
        p.join().unwrap();
    }
    wait_all(&log, &ids);
    let mut ok = 0;
    for id in &ids {
        let r = responses(&log, *id);
        assert_eq!(r.len(), 1, "identité {id} : {r:?}");
        match &r[0] {
            K::Ok => ok += 1,
            K::NotExec | K::Refused(_) => {}
            K::Unknown => panic!("Unknown inattendu pour {id}"),
        }
    }
    println!("QS_CONCURRENT ok={ok} refused={}", ids.len() - ok);
    assert_eq!(REPLY_DROPPED_UNOWNED.load(SeqCst) - u0, 0);
}

/// Submits identities until one is ADMITTED (no synchronous refusal); returns its identity.
fn submit_until_admitted(e: &Engine, log: &Log, from: u128) -> u128 {
    let t = Instant::now();
    let mut id = from;
    while t.elapsed() < Duration::from_secs(10) {
        submit(e, log, id);
        if responses(log, id).is_empty() {
            return id;
        }
        id += 1;
        std::thread::sleep(Duration::from_micros(200));
    }
    panic!("aucune admission observée");
}

/// Startup failure BEFORE `open`: `reactor::start` fails (no indefinite wait), the mailbox stays closed and refuses.
#[test]
fn qs_start_failure_before_open_leaves_the_mailbox_closed() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    let log: Log = Default::default();
    let u0 = REPLY_DROPPED_UNOWNED.load(SeqCst);
    fault::START_PANIC_BEFORE_OPEN.store(true, SeqCst);
    let e2 = e.clone();
    let t = std::thread::spawn(move || start_reactor_1(&e2));
    assert!(
        t.join().is_err(),
        "le démarrage doit échouer, sans attente indéfinie"
    );
    assert!(
        !fault::START_PANIC_BEFORE_OPEN.load(SeqCst),
        "activation de l'injection"
    );
    submit(&e, &log, 9301);
    assert_eq!(
        responses(&log, 9301).len(),
        1,
        "refus synchrone attendu : {:?}",
        responses(&log, 9301)
    );
    drop(e);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(responses(&log, 9301).len(), 1);
    assert_eq!(REPLY_DROPPED_UNOWNED.load(SeqCst) - u0, 0);
}

/// Panic AFTER `open`, BEFORE `ready`: a command admitted in the window is recovered (a single response), never executed.
#[test]
fn qs_panic_after_open_before_ready_recovers_the_admitted_command() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    let log: Log = Default::default();
    let (u0, t0, r0) = (
        REPLY_DROPPED_UNOWNED.load(SeqCst),
        REPLY_TRANSFERRED.load(SeqCst),
        REPLY_RECOVERED.load(SeqCst),
    );
    fault::START_WINDOW_ADMITTED.store(false, SeqCst);
    fault::START_PANIC_AFTER_OPEN.store(true, SeqCst);
    let e2 = e.clone();
    let starter = std::thread::spawn(move || start_reactor_1(&e2));
    let id = submit_until_admitted(&e, &log, 9400);
    fault::START_WINDOW_ADMITTED.store(true, SeqCst);
    assert!(
        starter.join().is_err(),
        "ready jamais envoyé : le démarrage échoue"
    );
    wait_all(&log, &[id]);
    // Never extracted from the mailbox (the panic precedes `run`): "not executed" refusal, not Unknown.
    assert_eq!(responses(&log, id), vec![K::NotExec]);
    submit(&e, &log, 9499);
    assert_eq!(
        responses(&log, 9499).len(),
        1,
        "mailbox définitivement fermée : refus synchrone"
    );
    assert_eq!(REPLY_DROPPED_UNOWNED.load(SeqCst) - u0, 0);
    assert_eq!(
        REPLY_TRANSFERRED.load(SeqCst) - t0,
        REPLY_RECOVERED.load(SeqCst) - r0
    );
}

/// Submission concurrent with closure: one response per identity, no loss.
#[test]
fn qs_concurrent_submission_with_close_one_response_per_identity() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let e = mem_engine();
    start_reactor_1(&e);
    let log: Log = Default::default();
    let u0 = REPLY_DROPPED_UNOWNED.load(SeqCst);
    let ids: Vec<u128> = (30000..33000).collect();
    let go = Arc::new(std::sync::Barrier::new(5));
    let producers: Vec<_> = (0..4)
        .map(|p| {
            let (e, log, go) = (e.clone(), log.clone(), go.clone());
            let mine: Vec<u128> = ids
                .iter()
                .copied()
                .filter(|i| (*i as usize) % 4 == p)
                .collect();
            std::thread::spawn(move || {
                go.wait();
                for id in mine {
                    submit(&e, &log, id);
                }
            })
        })
        .collect();
    go.wait();
    std::thread::sleep(Duration::from_millis(1));
    e.shutdown();
    for p in producers {
        p.join().unwrap();
    }
    wait_all(&log, &ids);
    let mut counts = (0, 0);
    for id in &ids {
        let r = responses(&log, *id);
        assert_eq!(r.len(), 1, "identité {id} : {r:?}");
        match r[0] {
            K::Ok => counts.0 += 1,
            K::Unknown => panic!("Unknown inattendu pour {id}"),
            _ => counts.1 += 1,
        }
    }
    println!("QS_CLOSE ok={} refused={}", counts.0, counts.1);
    assert_eq!(REPLY_DROPPED_UNOWNED.load(SeqCst) - u0, 0);
}
