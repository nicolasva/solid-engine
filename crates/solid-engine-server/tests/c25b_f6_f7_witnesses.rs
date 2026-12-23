//! C2.5-b: reference witnesses F-6 (ambiguous Internal, fanout) and F-7 (calls without timeout). Test only, engine unmodified.
//! Injection points (HOLD_SYNC, INJECT_IO_ERROR) are process-global: a lock serializes the scenarios.
//! F-6/T7 and F-7 also need `Engine::stall_shard` (feature `snapshot-fault-injection`); with `wal-fault-injection` alone they are not compiled.
//! `cargo test --release -p solid-engine-server --features wal-fault-injection,snapshot-fault-injection --test c25b_f6_f7_witnesses -- --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Engine;
use solid_engine_storage::{HOLD_SYNC, INJECT_IO_ERROR, SYNC_BLOCKED};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Mutex;
use std::time::{Duration, Instant};

static SERIAL: Mutex<()> = Mutex::new(());

fn cfg(shards: usize, dir: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(dir.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    cfg
}

fn fresh(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("se-c25b-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn pk_for(shard: usize, shards: usize) -> Vec<u8> {
    (0..=255u8)
        .map(|n| vec![n])
        .find(|k| shard_for(1, k, shards) == shard)
        .unwrap()
}

fn push(e: &Engine, id: u128, shard: usize, shards: usize) {
    e.push(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: pk_for(shard, shards),
        payload: vec![1; 8],
    })
    .unwrap();
}

fn wait_until(what: &str, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "barrière non atteinte : {what}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Independent observation of the response: `attempts` re-read from the WAL after restart (a journaled Claim increments it;
/// the Claimed state itself is not kept across restart: leases are released on resume, see the control).
fn claimed_after_restart(dir: &Path, shards: usize, ids: &[u128]) -> (Vec<u128>, Vec<u128>) {
    let e = Engine::start(cfg(shards, dir)).unwrap();
    let (mut claimed, mut ready) = (vec![], vec![]);
    for id in ids {
        let v = e.get(*id).unwrap();
        if v.attempts > 0 {
            claimed.push(*id);
        } else {
            ready.push(*id);
        }
    }
    e.shutdown();
    (claimed, ready)
}

fn reset() {
    INJECT_IO_ERROR.store(false, SeqCst);
    HOLD_SYNC.store(0, SeqCst);
}

/// F-6 / T1-T2: on a shard, an Internal response may hide a real effect (Unknown) or a non-execution;
/// identical ErrorCode, only the string differs.
#[test]
fn c25_f6_internal_is_ambiguous_single_shard() {
    let _g = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    reset();
    let dir = fresh("t1");
    let e = Engine::start(cfg(1, &dir)).unwrap();
    push(&e, 1, 0, 1);
    push(&e, 2, 0, 1);
    HOLD_SYNC.store(1, SeqCst);
    let e2 = e.clone();
    let h = std::thread::spawn(move || e2.try_claim_many(1, 600_000, 1));
    wait_until("fsync du claim retenu", || {
        SYNC_BLOCKED.load(SeqCst) & 1 != 0
    });
    INJECT_IO_ERROR.store(true, SeqCst);
    HOLD_SYNC.store(0, SeqCst);
    let unknown = h
        .join()
        .unwrap()
        .expect_err("claim concerné par l'échec fsync");
    INJECT_IO_ERROR.store(false, SeqCst);
    // The T1 response is released by the writer before the shard has published its failure: a read (without mutation) as a barrier.
    wait_until("échec fail-stop publié par le shard", || {
        e.get(1).is_err()
    });
    // Shard now failed: a new claim is refused without execution.
    let refused = e.try_claim_many(1, 600_000, 1).expect_err("shard en échec");
    println!(
        "C25-F6-T1 unknown: code={:?} msg={:?}",
        unknown.code, unknown.message
    );
    println!(
        "C25-F6-T2 refused: code={:?} msg={:?}",
        refused.code, refused.message
    );
    e.shutdown();
    let (claimed, ready) = claimed_after_restart(&dir, 1, &[1, 2]);
    println!("C25-F6-T1/T2 effet journalisé (attempts relu après redémarrage) : attempts>0={claimed:?} attempts==0={ready:?}");
    assert_eq!(
        unknown.code, refused.code,
        "les deux issues portent le même ErrorCode"
    );
    // C2.5-c1 : the effect is typed, without reading the message.
    assert!(!unknown.is_not_executed(), "T1 : effet indéterminé");
    assert!(refused.is_not_executed(), "T2 : non-exécution prouvée");
    assert_eq!(claimed, vec![1], "T1 : l'effet existe malgré l'erreur");
    assert_eq!(ready, vec![2], "T2 : non-exécution, même ErrorCode");
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-6 / T3-T4: known shard first, indeterminate shard second; `Ok(jobs)` masks the second's reservations.
#[test]
fn c25_f6_prefix_masks_unknown_obligation() {
    let _g = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    reset();
    let dir = fresh("t3");
    let e = Engine::start(cfg(2, &dir)).unwrap();
    let ids0: Vec<u128> = (1..=4).collect();
    let ids1: Vec<u128> = (11..=16).collect();
    for i in &ids0 {
        push(&e, *i, 0, 2);
    }
    for i in &ids1 {
        push(&e, *i, 1, 2);
    }
    HOLD_SYNC.store(0b11, SeqCst);
    let e2 = e.clone();
    let h = std::thread::spawn(move || e2.try_claim_many(1, 600_000, 10));
    wait_until("premier shard visité retenu", || {
        SYNC_BLOCKED.load(SeqCst) != 0
    });
    let first = SYNC_BLOCKED.load(SeqCst).trailing_zeros() as usize;
    let second = 1 - first;
    HOLD_SYNC.store(1 << second, SeqCst); // the first shard finishes normally
    wait_until("second shard retenu au fsync", || {
        SYNC_BLOCKED.load(SeqCst) & (1 << second) != 0
    });
    INJECT_IO_ERROR.store(true, SeqCst);
    HOLD_SYNC.store(0, SeqCst);
    let got = h.join().unwrap();
    INJECT_IO_ERROR.store(false, SeqCst);
    let returned: Vec<u128> = got
        .as_ref()
        .map(|v| v.iter().map(|j| j.job_id).collect())
        .unwrap_or_default();
    println!(
        "C25-F6-T3 first_shard={first} result_is_ok={} returned={returned:?}",
        got.is_ok()
    );
    e.shutdown();
    let all: Vec<u128> = ids0.iter().chain(ids1.iter()).copied().collect();
    let (claimed, ready) = claimed_after_restart(&dir, 2, &all);
    println!("C25-F6-T3/T4 réservations journalisées={} (renvoyées={}) attempts>0={claimed:?} attempts==0={ready:?}", claimed.len(), returned.len());
    assert!(
        got.is_ok(),
        "l'erreur du second shard est masquée par Ok(jobs)"
    );
    assert!(
        claimed.len() > returned.len(),
        "réservations effectuées non rapportées"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-6 / T7 after C2.5-c1: an indeterminate shard first keeps its potential load; the next shard does not receive
/// the whole request (the C2.5-b witness observed 8 reservations for max=4). The next shard is held by a gate.
#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn c25_f6_unknown_first_budget_not_reused() {
    let _g = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    for attempt in 1..=5 {
        reset();
        let dir = fresh("t7");
        let e = Engine::start(cfg(2, &dir)).unwrap();
        let ids0: Vec<u128> = (1..=4).collect();
        let ids1: Vec<u128> = (11..=14).collect();
        for i in &ids0 {
            push(&e, *i, 0, 2);
        }
        for i in &ids1 {
            push(&e, *i, 1, 2);
        }
        let gate = e.stall_shard(1);
        gate.wait_started();
        HOLD_SYNC.store(1, SeqCst); // the first visited shard is shard 0 (initial counter 0)
        let e2 = e.clone();
        let h = std::thread::spawn(move || e2.try_claim_many(1, 600_000, 4));
        wait_until("fsync du shard 0 retenu", || {
            SYNC_BLOCKED.load(SeqCst) & 1 != 0
        });
        INJECT_IO_ERROR.store(true, SeqCst);
        HOLD_SYNC.store(0, SeqCst);
        wait_until("hold libéré", || SYNC_BLOCKED.load(SeqCst) & 1 == 0);
        std::thread::sleep(Duration::from_millis(300));
        INJECT_IO_ERROR.store(false, SeqCst);
        gate.release();
        let got = h.join().unwrap();
        let returned: Vec<u128> = got
            .as_ref()
            .map(|v| v.iter().map(|j| j.job_id).collect())
            .unwrap_or_default();
        e.shutdown();
        let all: Vec<u128> = ids0.iter().chain(ids1.iter()).copied().collect();
        let (claimed, _ready) = claimed_after_restart(&dir, 2, &all);
        let _ = std::fs::remove_dir_all(&dir);
        println!(
            "C25-F6-T7 attempt={attempt} requested_max=4 result={:?} returned={returned:?} reserved_journaled={} attempts>0={claimed:?}",
            got.as_ref().map(|_| ()).map_err(|e| (e.code, e.effect)),
            claimed.len()
        );
        assert!(
            claimed.len() <= 4,
            "budget réutilisé : plus de réservations que demandé"
        );
        assert!(
            returned.len() <= claimed.len(),
            "un job rendu doit être journalisé réservé"
        );
        if returned.is_empty() && !claimed.is_empty() {
            // Shard 0: reservations journaled, response unknown: the indeterminate error is returned, not masked.
            let e = got.expect_err("erreur indéterminée rendue");
            assert!(
                !e.is_not_executed(),
                "l'effet indéterminé ne doit pas être déclaré non exécuté"
            );
            return;
        }
    }
    panic!("scénario non manifesté (l'échec du premier shard n'a pas eu lieu) : résultat négatif à documenter");
}

/// F-7: a blocked shard returns `Overloaded` after the sweep timeout; stats/call have no timeout;
/// late callbacks are harmless.
#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn c25_f7_stalled_shard_sweep_and_untimed_call() {
    use std::sync::Arc;
    let _g = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    reset();
    let mut c = Config::default();
    c.engine.shards = 2;
    let e = Engine::start(c).unwrap();
    push(&e, 5, 0, 2);
    let gate = e.stall_shard(1);
    gate.wait_started();
    let t = Instant::now();
    let r = e.get(999_999);
    let waited = t.elapsed();
    println!(
        "C25-F7 get(job absent) avec shard bloqué: {:?} après {waited:?}",
        r.as_ref()
            .map(|_| ())
            .map_err(|e| (e.code, e.message.clone()))
    );
    let e2 = e.clone();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let d2 = done.clone();
    let h = std::thread::spawn(move || {
        let s = e2.stats(None);
        d2.store(true, SeqCst);
        s.is_ok()
    });
    std::thread::sleep(Duration::from_secs(7)); // observation: with no timeout of its own, well beyond SWEEP_TIMEOUT_MS (5 s)
    let still_blocked = !done.load(SeqCst);
    println!("C25-F7 stats() toujours bloqué après 7 s (> délai de balayage) = {still_blocked}");
    gate.release();
    let ok = h.join().unwrap();
    let after = e.get(5).map(|v| v.state);
    println!("C25-F7 après libération : stats_ok={ok} get(5)={after:?}");
    assert!(
        matches!(&r, Err(er) if er.code == ErrorCode::Overloaded),
        "balayage incomplet attendu"
    );
    assert!(still_blocked);
    assert!(ok);
    e.shutdown();
}

/// Oracle control: is a confirmed claim observable (Claimed) after restart?
#[test]
fn c25_control_confirmed_claim_visible_after_restart() {
    let _g = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    reset();
    let dir = fresh("ctl");
    let e = Engine::start(cfg(1, &dir)).unwrap();
    push(&e, 1, 0, 1);
    let got = e.try_claim_many(1, 600_000, 1).unwrap();
    e.shutdown();
    let (claimed, ready) = claimed_after_restart(&dir, 1, &[1]);
    println!("C25-CTL claim confirmée ({} job) ; après redémarrage attempts>0={claimed:?} attempts==0={ready:?}", got.len());
    let _ = std::fs::remove_dir_all(&dir);
}
