//! C2-T20-C1c-I: snapshot under capacity pressure (I1-I12), experimental, single-shard, disabled by default.
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1c_pressure -- --nocapture --test-threads=1`
//! Global environment variables: `--test-threads=1`.
use solid_engine_core::capacity::Diag;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::NackKind;
use solid_engine_core::*;
use solid_engine_server::wal_observer::files;
use solid_engine_server::Engine;
use solid_engine_storage::{
    DIR_SYNC_FAIL, EXPLICIT_BARRIER_FAIL, GLOBAL_REMOVE_FAIL, SNAPSHOT_FAIL_AT,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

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

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-t20c1c-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn start_n(root: &Path, mode: Durability, cap: u64, snap_every: u64, shards: usize) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = snap_every;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
}

fn start(root: &Path, mode: Durability, cap: u64, snap_every: u64) -> Arc<Engine> {
    start_n(root, mode, cap, snap_every, 1)
}

fn p_wal(root: &Path) -> u64 {
    files(&root.join("shard-0"))
        .iter()
        .filter(|(n, _)| n.starts_with("wal-"))
        .map(|(_, l)| *l)
        .sum()
}

fn diag(e: &Engine) -> Diag {
    e.capacity_diag().expect("contrôleur actif")
}

/// Waits for the writer to drain its backlog: the diag must stay identical across several samples.
fn settle(e: &Engine) {
    let key = |d: &Diag| {
        (
            d.used,
            d.credited_live,
            d.released_bytes,
            d.pending_sync_bytes,
            d.u_push,
            d.capacity_snapshots_completed,
            d.pressure_failed,
        )
    };
    let (mut last, mut stable) = (key(&diag(e)), 0);
    let t = Instant::now();
    while stable < 5 {
        assert!(t.elapsed().as_secs() < 20, "writer jamais stable");
        std::thread::sleep(Duration::from_millis(60));
        let k = key(&diag(e));
        stable = if k == last { stable + 1 } else { 0 };
        last = k;
    }
}

const KEYS: [&str; 5] = [
    "SOLID_ENGINE_WAL_ROTATE_BYTES",
    "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
    "SOLID_ENGINE_WAL_CAPACITY_RELEASE",
    "SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC",
    "SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT",
];

struct EnvGuard;
impl Drop for EnvGuard {
    fn drop(&mut self) {
        for k in KEYS
            .iter()
            .chain(["SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS"].iter())
        {
            std::env::remove_var(k);
        }
        SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
        GLOBAL_REMOVE_FAIL.store(0, Ordering::SeqCst);
        DIR_SYNC_FAIL.store(false, Ordering::SeqCst);
        EXPLICIT_BARRIER_FAIL.store(0, Ordering::SeqCst);
    }
}

/// `pressure`: C1c; implies C1b-A/B (restitution and explicit sync), as the engine requires.
fn with_env<F: FnOnce()>(pressure: bool, f: F) {
    let _g = EnvGuard;
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "8192");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "8192");
    std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1");
    std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC", "1");
    if pressure {
        std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT", "1");
    }
    f();
}

fn with_env_ret<T>(pressure: bool, f: impl FnOnce() -> T) -> T {
    let mut out = None;
    with_env(pressure, || out = Some(f()));
    out.unwrap()
}

fn init_bytes(tag: &str) -> u64 {
    let root = dir(tag);
    let probe = start(&root, Durability::Strict, u64::MAX / 2, 200);
    let init = diag(&probe).initial;
    probe.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    init
}

fn no_accounting_anomaly(d: &Diag) {
    assert_eq!(
        d.release_rejected + d.double_release_rejected + d.illegal_transition,
        0,
        "{d:?}"
    );
}

/// Pushes until the controller has recorded a snapshot request under pressure; returns the number admitted.
fn push_until_requested(e: &Engine, first_id: u128) -> usize {
    let mut admitted = 0;
    let t = Instant::now();
    for i in first_id..first_id + 5000 {
        if e.push(req(i)).is_ok() {
            admitted += 1;
        } else if diag(e).capacity_snapshot_requests >= 1 {
            return admitted;
        } else {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(t.elapsed().as_secs() < 30, "aucune demande de snapshot");
    }
    panic!("plafond jamais atteint ({admitted} admis)");
}

/// Burst of 600 Push, 2 s idle, then 200 new attempts (60 ms between two refusals).
fn burst_then_retries(tag: &str, mode: Durability, n: u64, every: u64) -> (usize, usize, Diag) {
    let init = init_bytes(tag);
    let root = dir(tag);
    let cap = init + 95 * n;
    let e = start(&root, mode, cap, every);
    let a = (1..=600u128).filter(|i| e.push(req(*i)).is_ok()).count();
    std::thread::sleep(Duration::from_secs(2));
    let mut b = 0;
    for i in 1001..=1200u128 {
        if e.push(req(i)).is_ok() {
            b += 1;
        } else {
            std::thread::sleep(Duration::from_millis(60));
        }
        assert!(diag(&e).used <= cap, "used <= L");
    }
    settle(&e);
    let d = diag(&e);
    no_accounting_anomaly(&d);
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    (a, b, d)
}

/// I1: with no ordinary snapshot at all (every = 0), the 260 Strict ceiling blocks; the only snapshot is the
/// pressure one, and admissions resume after a proven restitution.
#[test]
fn i1_strict_260_resumes_admissions() {
    with_env(true, || {
        let init = init_bytes("i1");
        let root = dir("i1");
        let cap = init + 95 * 260;
        let e = start(&root, Durability::Strict, cap, 0);
        assert!(e.capacity_pressure_active());
        let first = push_until_requested(&e, 1);
        settle(&e);
        let d = diag(&e);
        println!("I1 : admis avant la demande {first} ; {d:?}");
        assert!(d.capacity_snapshots_completed >= 1);
        assert!(
            d.capacity_snapshot_released_bytes > 0,
            "restitution effective attribuée au cycle"
        );
        assert!(d.capacity_snapshot_released_bytes <= d.released_bytes);
        let after = (5000..5100u128).filter(|i| e.push(req(*i)).is_ok()).count();
        assert!(after > 0, "les admissions reprennent");
        assert!(diag(&e).used <= cap);
        let d = diag(&e);
        no_accounting_anomaly(&d);
        assert!(d.used >= p_wal(&root).min(d.used), "comptabilité cohérente");
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I2: 210 Strict ceiling, C1b-B active in both arms; C1c adds a complementary recovery.
#[test]
fn i2_strict_210_after_c1b_gains_more_admissions() {
    let off = with_env_ret(false, || {
        burst_then_retries("i2off", Durability::Strict, 210, 200)
    });
    let on = with_env_ret(true, || {
        burst_then_retries("i2on", Durability::Strict, 210, 200)
    });
    println!(
        "I2 : OFF {}+{} | ON {}+{} {:?}",
        off.0, off.1, on.0, on.1, on.2
    );
    assert_eq!(
        off.2.capacity_snapshot_requests, 0,
        "flag off : aucune demande"
    );
    assert!(on.2.capacity_snapshot_requests >= 1);
    assert!(on.2.capacity_snapshot_released_bytes > 0);
    assert!(
        on.0 + on.1 > off.0 + off.1,
        "C1c doit admettre plus que C1b-B seul"
    );
}

/// I3: after the first request, no more Push is sent; the snapshot still happens.
#[test]
fn i3_wanted_progresses_without_any_further_admission() {
    with_env(true, || {
        let init = init_bytes("i3");
        let root = dir("i3");
        let e = start(&root, Durability::Strict, init + 95 * 210, 0);
        push_until_requested(&e, 1);
        let used_at_request = diag(&e).used;
        // No other command: only the refused command's `flush` path can advance the cycle.
        settle(&e);
        let d = diag(&e);
        println!("I3 : {d:?}");
        assert_eq!(d.capacity_snapshot_requests, 1);
        assert_eq!(d.capacity_snapshots_completed, 1);
        assert!(d.capacity_snapshot_released_bytes > 0);
        assert!(d.used < used_at_request);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I4: the WAL fits in a single segment (nothing deletable): normal refusals, no useless snapshot.
#[test]
fn i4_nothing_reclaimable_triggers_no_snapshot() {
    with_env(true, || {
        let init = init_bytes("i4");
        let root = dir("i4");
        let e = start(&root, Durability::Strict, init + 95 * 60, 0);
        let admitted = (1..=300u128).filter(|i| e.push(req(*i)).is_ok()).count();
        settle(&e);
        let d = diag(&e);
        println!("I4 : admis {admitted} {d:?}");
        assert!(admitted < 300 && d.refused > 0);
        assert_eq!(
            (d.capacity_snapshot_requests, d.capacity_snapshots_completed),
            (0, 0)
        );
        assert!(d.pressure_insufficient > 0 || d.pressure_no_new_records > 0);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I5: two generations kept: no premature restitution, consistent accounting.
#[test]
fn i5_two_generations_never_release_prematurely() {
    with_env(true, || {
        std::env::set_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS", "2");
        let init = init_bytes("i5");
        let root = dir("i5");
        let cap = init + 95 * 210;
        let e = start(&root, Durability::Strict, cap, 200);
        let mut ok = 0;
        for i in 1..=900u128 {
            if e.push(req(i)).is_ok() {
                ok += 1;
            } else {
                std::thread::sleep(Duration::from_millis(5));
            }
            let d = diag(&e);
            assert!(d.used <= cap);
        }
        settle(&e);
        let d = diag(&e);
        println!("I5 : admis {ok} {d:?}");
        no_accounting_anomaly(&d);
        assert!(d.capacity_snapshot_released_bytes <= d.released_bytes);
        assert!(
            d.used >= p_wal(&root),
            "used >= octets WAL physiques après restitution"
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I6: failed snapshot (write): the shard goes into failure, no credit is returned.
#[test]
fn i6_failed_snapshot_releases_nothing() {
    with_env(true, || {
        let init = init_bytes("i6");
        let root = dir("i6");
        let e = start(&root, Durability::Strict, init + 95 * 210, 0);
        SNAPSHOT_FAIL_AT.store(2, Ordering::SeqCst);
        push_until_requested(&e, 1);
        settle(&e);
        SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
        let d = diag(&e);
        println!("I6 : {d:?}");
        assert_eq!(
            (d.released_bytes, d.capacity_snapshot_released_bytes),
            (0, 0)
        );
        assert_eq!(d.pressure_failed, 1);
        assert_eq!(d.capacity_snapshots_completed, 0);
        no_accounting_anomaly(&d);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I7: failed unlink, then failed `sync_dir`: no refund without proof.
#[test]
fn i7_failed_unlink_or_sync_never_refunds() {
    // `DIR_SYNC_FAIL` also breaks the ordinary rotation: a failure of the barrier alone cannot be isolated here.
    {
        let case = "unlink";
        with_env(true, || {
            let init = init_bytes("i7");
            let root = dir("i7");
            let e = start(&root, Durability::Strict, init + 95 * 210, 0);
            let first = (1..=150u128).filter(|i| e.push(req(*i)).is_ok()).count();
            settle(&e);
            match case {
                "unlink" => GLOBAL_REMOVE_FAIL.store(1, Ordering::SeqCst),
                _ => DIR_SYNC_FAIL.store(true, Ordering::SeqCst),
            }
            let t = Instant::now();
            let mut i = 10_000u128;
            while diag(&e).capacity_snapshot_requests == 0 && t.elapsed().as_secs() < 20 {
                let _ = e.push(req(i));
                i += 1;
            }
            settle(&e);
            DIR_SYNC_FAIL.store(false, Ordering::SeqCst);
            let d = diag(&e);
            println!("I7 {case} : admis {first} {d:?}");
            assert_eq!(
                (d.released_bytes, d.capacity_snapshot_released_bytes),
                (0, 0),
                "{case}"
            );
            assert_eq!(d.capacity_snapshots_completed, 0, "{case}");
            assert!(d.pressure_failed >= 1, "{case}");
            no_accounting_anomaly(&d);
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        });
    }
}

/// I7b: successful snapshot, successful unlinks, explicit `sync_dir_barrier` failing: credits kept pending,
/// then a later valid proof restitutes exactly once, with no snapshot loop.
#[test]
fn i7b_barrier_failure_after_successful_snapshot_keeps_credits_pending() {
    with_env(true, || {
        let init = init_bytes("i7b");
        let root = dir("i7b");
        let cap = init + 95 * 260;
        let e = start(&root, Durability::Strict, cap, 0);
        EXPLICIT_BARRIER_FAIL.store(1, Ordering::SeqCst);
        push_until_requested(&e, 1);
        settle(&e);
        let d1 = diag(&e);
        println!("I7b après échec : {d1:?}");
        assert_eq!(
            EXPLICIT_BARRIER_FAIL.load(Ordering::SeqCst),
            0,
            "l'injection a bien été consommée"
        );
        assert!(d1.pressure_unlinked_bytes > 0, "unlink réussi");
        assert_eq!(
            (d1.released_bytes, d1.capacity_snapshot_released_bytes),
            (0, 0),
            "aucune restitution sans preuve"
        );
        assert!(d1.pending_sync_bytes > 0, "crédits conservés en attente");
        assert!(d1.explicit_sync_failures >= 1);
        assert!(d1.used > cap - 95, "used non diminué prématurément");
        no_accounting_anomaly(&d1);
        let t = Instant::now();
        let mut i = 20_000u128;
        while diag(&e).released_bytes == 0 && t.elapsed().as_secs() < 20 {
            let _ = e.push(req(i));
            i += 1;
            std::thread::sleep(Duration::from_millis(2));
        }
        settle(&e);
        let d2 = diag(&e);
        println!("I7b après preuve : {d2:?}");
        assert_eq!(
            d2.released_bytes, d1.pending_sync_bytes,
            "restitué exactement une fois, à hauteur de l'attente"
        );
        assert_eq!(
            d2.capacity_snapshot_released_bytes,
            d2.pressure_unlinked_bytes
        );
        assert_eq!(d2.pending_sync_bytes, 0);
        assert!(
            d2.capacity_snapshots_completed <= 2 && d2.capacity_snapshot_requests <= 2,
            "pas de boucle"
        );
        no_accounting_anomaly(&d2);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I8: 1000 concurrent refusals: a single snapshot cycle, the rest is coalesced.
#[test]
fn i8_concurrent_refusals_run_one_snapshot() {
    with_env(true, || {
        let init = init_bytes("i8");
        let root = dir("i8");
        let e = start(&root, Durability::Strict, init + 95 * 210, 0);
        for i in 1..=250u128 {
            let _ = e.push(req(i));
        }
        let e = &e;
        std::thread::scope(|s| {
            for t in 0..8u128 {
                s.spawn(move || {
                    for i in 0..125u128 {
                        let _ = e.push(req(10_000 + t * 1000 + i));
                    }
                });
            }
        });
        settle(e);
        let d = diag(e);
        println!("I8 : {d:?}");
        assert!(d.capacity_snapshot_requests >= 1);
        assert!(d.capacity_snapshots_completed <= d.capacity_snapshot_requests);
        assert!(
            d.capacity_snapshots_completed <= 6 && d.capacity_snapshots_completed * 50 < d.refused,
            "single-flight : très peu de cycles pour des centaines de refus"
        );
        assert!(d.pressure_coalesced + d.pressure_cooldown_skips + d.pressure_no_new_records > 0);
        no_accounting_anomaly(&d);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I9: restart after a cycle: accounting is rebuilt from the files.
#[test]
fn i9_restart_rebuilds_accounting() {
    with_env(true, || {
        let init = init_bytes("i9");
        let root = dir("i9");
        let cap = init + 95 * 210;
        let e = start(&root, Durability::Strict, cap, 0);
        push_until_requested(&e, 1);
        settle(&e);
        assert!(diag(&e).capacity_snapshot_released_bytes > 0);
        e.shutdown();
        let e2 = start(&root, Durability::Strict, cap, 0);
        let d = diag(&e2);
        assert_eq!(
            d.initial,
            p_wal(&root),
            "octets initiaux = octets physiques"
        );
        assert_eq!(d.used, d.initial);
        assert_eq!(d.capacity_snapshot_requests, 0);
        no_accounting_anomaly(&d);
        e2.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I10: without capacity pressure (large ceiling) or without the flag, no additional snapshot.
#[test]
fn i10_normal_mode_adds_no_snapshot() {
    for (pressure, n) in [(true, 1_000_000u64), (false, 210)] {
        with_env(pressure, || {
            let init = init_bytes("i10");
            let root = dir("i10");
            let e = start(&root, Durability::Strict, init + 95 * n, 200);
            for i in 1..=800u128 {
                let _ = e.push(req(i));
            }
            settle(&e);
            let d = diag(&e);
            assert_eq!(
                (
                    d.capacity_snapshot_requests,
                    d.capacity_snapshots_completed,
                    d.capacity_snapshot_released_bytes
                ),
                (0, 0, 0)
            );
            assert_eq!(e.capacity_pressure_active(), pressure);
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        });
    }
}

/// I11: Balanced: measured progress, without an exact number of admissions.
#[test]
fn i11_balanced_measured_progress() {
    let off = with_env_ret(false, || {
        burst_then_retries("i11off", Durability::Balanced, 210, 200)
    });
    let on = with_env_ret(true, || {
        burst_then_retries("i11on", Durability::Balanced, 210, 200)
    });
    let d = on.2;
    println!(
        "I11 : OFF {}+{} | ON {}+{} requêtes {} terminés {} échoués {} sans progrès {} unlink {} restitués {} cycle {} µs",
        off.0, off.1, on.0, on.1, d.capacity_snapshot_requests, d.capacity_snapshots_completed, d.pressure_failed,
        d.pressure_no_progress, d.pressure_unlinked_bytes, d.capacity_snapshot_released_bytes, d.pressure_cycle_last_us
    );
    assert!(d.capacity_snapshots_completed + d.pressure_failed <= d.capacity_snapshot_requests);
    assert!(d.capacity_snapshot_released_bytes <= d.pressure_unlinked_bytes);
    assert!(d.capacity_snapshot_released_bytes <= d.released_bytes);
}

/// I12: more than one shard, or missing prerequisites: the snapshot under pressure is inactive, no effect.
#[test]
fn i12_inactive_beyond_one_shard_or_without_prerequisites() {
    with_env(true, || {
        let root = dir("i12a");
        let e = start_n(&root, Durability::Strict, u64::MAX / 2, 200, 2);
        assert!(!e.capacity_pressure_active(), "2 shards : inactif");
        for i in 1..=50u128 {
            let _ = e.push(req(i));
        }
        assert_eq!(diag(&e).capacity_snapshot_requests, 0);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
    with_env(true, || {
        std::env::remove_var("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC");
        let root = dir("i12b");
        let e = start(&root, Durability::Strict, u64::MAX / 2, 200);
        assert!(
            !e.capacity_pressure_active(),
            "sans sync explicite : inactif"
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// V2: retention of `gens` generations, successive cycles under pressure: characterizes snapshots, unlinks, credits
/// restituted and admissions per cycle. Conservation: never more returned than counted; no snapshot loop.
fn v2_run(gens: &str, n: u64, cycles: usize) -> Vec<(usize, Diag)> {
    with_env_ret(true, || {
        std::env::set_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS", gens);
        let tag = format!("v2-{gens}-{n}");
        let init = init_bytes(&tag);
        let root = dir(&tag);
        let cap = init + 95 * n;
        let e = start(&root, Durability::Strict, cap, 0);
        let (mut next, mut total, mut out) = (1u128, 0u64, vec![]);
        let mut prev = diag(&e);
        for c in 0..cycles {
            let (mut adm, mut refused) = (0usize, 0);
            let t = Instant::now();
            while refused < 40 && adm < 600 && t.elapsed().as_secs() < 30 {
                if e.push(req(next)).is_ok() {
                    adm += 1;
                } else {
                    refused += 1;
                    std::thread::sleep(Duration::from_millis(60));
                }
                next += 1;
            }
            settle(&e);
            let d = diag(&e);
            total += adm as u64;
            println!(
                "V2 gens={gens} cap={n} cycle {c}: admis {adm} refus {refused} | snaps {} (+{}) req {} lib {} (+{}) unlink {} pending {} insuff {} nonew {} cooldown {} no_progress {} wal {}",
                d.capacity_snapshots_completed, d.capacity_snapshots_completed - prev.capacity_snapshots_completed,
                d.capacity_snapshot_requests, d.released_bytes, d.released_bytes - prev.released_bytes,
                d.pressure_unlinked_bytes, d.pending_sync_bytes, d.pressure_insufficient, d.pressure_no_new_records,
                d.pressure_cooldown_skips, d.pressure_no_progress, p_wal(&root)
            );
            assert!(d.used <= cap);
            assert!(
                d.released_bytes <= total * 103 + d.initial,
                "jamais plus rendu que compté"
            );
            assert!(d.capacity_snapshot_released_bytes <= d.released_bytes);
            no_accounting_anomaly(&d);
            out.push((adm, d));
            prev = d;
        }
        let d = diag(&e);
        assert!(
            d.capacity_snapshots_completed <= d.capacity_snapshot_requests,
            "un snapshot par demande au plus"
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
        out
    })
}

#[test]
fn v2_retention_generations_characterisation() {
    for (gens, n) in [("1", 260u64), ("2", 260), ("1", 210), ("2", 210)] {
        let r = v2_run(gens, n, 6);
        let admitted: usize = r.iter().map(|(a, _)| a).sum();
        let last = r.last().unwrap().1;
        if gens == "1" {
            assert_eq!(
                last.pressure_plans_started, 0,
                "1 génération : chemin C1c existant, aucun plan R_2"
            );
            assert!(
                r.iter().all(|(a, _)| *a > 0) && last.released_bytes > r[0].1.released_bytes,
                "1 génération : progression continue"
            );
        } else {
            // 2 generations without an ordinary snapshot: the 2nd snapshot would return nothing new (bound = snapshot 1),
            // so it is refused (insufficient): characterized blocking, with no loop or additional restitution.
            // R_2: S2 is executed (plan), then waits for a new record (no Claim/Ack here): no S3.
            assert_eq!(
                (
                    last.capacity_snapshots_completed,
                    last.pressure_plans_started,
                    last.pressure_s3_started
                ),
                (2, 1, 0)
            );
            assert_eq!(
                last.released_bytes, r[0].1.released_bytes,
                "aucune restitution après le premier cycle"
            );
            assert!(
                r[1..].iter().all(|(a, _)| *a == 0) && last.pressure_coalesced > 0,
                "refus coalescés pendant l'attente du record neuf"
            );
        }
        println!(
            "V2 RÉSUMÉ gens={gens} cap={n}: admis {admitted} snaps {} libérés {} attribués {}",
            last.capacity_snapshots_completed,
            last.released_bytes,
            last.capacity_snapshot_released_bytes
        );
    }
}

// ---------------------------------------------------------------------------------------------------------------
// R2: bounded plan S2 -> (new record) -> S3 for retain_generations=2.

/// Pushes until the R_2 plan has executed S2 (2 snapshots, 0 additional restitution), then a few more
/// refusals: the deficit persists, S3 waits for a new record.
fn drive_to_waiting(e: &Engine, next: &mut u128) {
    let t = Instant::now();
    loop {
        let d = diag(e);
        if d.pressure_plans_started >= 1 && d.capacity_snapshots_completed >= 2 {
            break;
        }
        if e.push(req(*next)).is_err() {
            std::thread::sleep(Duration::from_millis(2));
        }
        *next += 1;
        assert!(
            t.elapsed().as_secs() < 30,
            "plan jamais lancé : {:?}",
            diag(e)
        );
    }
    settle(e);
    for _ in 0..20 {
        let _ = e.push(req(*next));
        *next += 1;
        std::thread::sleep(Duration::from_millis(2));
    }
    settle(e);
}

fn wait_for(e: &Engine, what: &str, f: impl Fn(&Diag) -> bool) -> Diag {
    let t = Instant::now();
    while !f(&diag(e)) {
        assert!(t.elapsed().as_secs() < 15, "{what} : {:?}", diag(e));
        std::thread::sleep(Duration::from_millis(5));
    }
    settle(e);
    diag(e)
}

fn r2_env<T>(f: impl FnOnce() -> T) -> T {
    with_env_ret(true, || {
        std::env::set_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS", "2");
        f()
    })
}

/// R2-1 / R2-2: a real record (Claim, Ack or Fail) enables S3; restitution only happens after proof; unfunded
/// WAL bytes are not counted as recovered credits.
#[test]
fn r2_real_record_enables_s3() {
    for kind in ["claim", "ack", "fail"] {
        r2_env(|| {
            let init = init_bytes("r2a");
            let root = dir("r2a");
            let cap = init + 95 * 260;
            let e = start(&root, Durability::Strict, cap, 0);
            let mut next = 1u128;
            e.push(req(next)).unwrap();
            next += 1;
            let held = e.claim(1, 600_000, 0).unwrap().expect("job réservé");
            let res = Reservation {
                job_id: held.job_id,
                reservation_id: held.reservation_id,
                fencing_token: held.fencing_token,
            };
            drive_to_waiting(&e, &mut next);
            let before = diag(&e);
            println!("R2 {kind} en attente : {before:?}");
            assert_eq!(
                (
                    before.pressure_plans_started,
                    before.pressure_s3_started,
                    before.capacity_snapshots_completed
                ),
                (1, 0, 2)
            );
            let wal_before = p_wal(&root);
            match kind {
                "claim" => assert!(e.claim(1, 600_000, 0).unwrap().is_some()),
                "ack" => e.ack(res).unwrap(),
                _ => e.nack(res, NackKind::Fail).unwrap(),
            }
            let d = wait_for(&e, "S3 non terminé", |d| d.pressure_plans_completed >= 1);
            println!("R2 {kind} après S3 : {d:?}");
            assert_eq!(
                (
                    d.pressure_s3_started,
                    d.capacity_snapshots_completed,
                    d.pressure_plans_blocked
                ),
                (1, 3, 0)
            );
            assert!(
                d.released_bytes > before.released_bytes && d.capacity_snapshot_released_bytes > 0
            );
            assert!(
                d.capacity_snapshot_released_bytes <= d.released_bytes && d.pending_sync_bytes == 0
            );
            // the unfunded record's bytes (a few dozen bytes) do not appear in the returned credits
            assert!(
                d.released_bytes - before.released_bytes <= before.credited_live,
                "jamais plus rendu que crédité"
            );
            let wal_after = p_wal(&root);
            assert!(
                wal_after < wal_before,
                "gain net positif : {wal_before} -> {wal_after}"
            );
            let after = (900_000..900_100u128)
                .filter(|i| e.push(req(*i)).is_ok())
                .count();
            assert!(after > 0, "les admissions reprennent");
            no_accounting_anomaly(&diag(&e));
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        });
    }
}

/// R2-12: Claim, Ack and Fail produce WAL records (physical bytes) but no credit; S3's restitution
/// corresponds exclusively to the credits of the deleted Push segments (ledger conservation, no `used` = WAL size).
#[test]
fn r2_12_unfunded_records_create_no_credit_and_refund_only_funded_bytes() {
    r2_env(|| {
        let init = init_bytes("r2f");
        let root = dir("r2f");
        let e = start(&root, Durability::Strict, init + 95 * 260, 0);
        let mut next = 1u128;
        let mut held = Vec::new();
        for _ in 0..4 {
            e.push(req(next)).unwrap();
            next += 1;
            let c = e.claim(1, 600_000, 0).unwrap().expect("job réservé");
            held.push(Reservation {
                job_id: c.job_id,
                reservation_id: c.reservation_id,
                fencing_token: c.fencing_token,
            });
        }
        drive_to_waiting(&e, &mut next);
        let before = diag(&e);
        let wal_before = p_wal(&root);
        assert_eq!(
            (before.pressure_plans_started, before.pressure_s3_started),
            (1, 0)
        );
        // Unfunded records: the first launches S3, the following ones arrive during or after.
        e.ack(held[0]).unwrap();
        e.nack(held[1], NackKind::Fail).unwrap();
        e.ack(held[2]).unwrap();
        let d = wait_for(&e, "S3 non terminé", |d| d.pressure_plans_completed >= 1);
        e.ack(held[3]).unwrap();
        settle(&e);
        let d2 = diag(&e);
        println!("R2-12 avant {before:?}\nR2-12 après {d2:?}");
        let refunded = d2.released_bytes - before.released_bytes;
        assert!(refunded > 0 && d.capacity_snapshot_released_bytes > 0);
        // no credit created by non-Push operations, the restitution is exactly what leaves the ledger
        assert_eq!(
            before.credited_live - d2.credited_live,
            refunded,
            "crédits sortis = crédits rendus"
        );
        assert!(d2.credited_live <= before.credited_live);
        assert!(
            refunded <= before.credited_live,
            "jamais plus rendu que crédité"
        );
        assert_eq!(
            d2.capacity_snapshot_released_bytes - before.capacity_snapshot_released_bytes,
            refunded,
            "restitution due au plan uniquement"
        );
        assert_eq!(d2.double_release_rejected + d2.release_rejected, 0);
        // physical occupancy includes unfunded bytes: it is not the same as credits
        let wal_after = p_wal(&root);
        assert!(wal_after < wal_before);
        let again = diag(&e);
        assert_eq!(
            again.released_bytes, d2.released_bytes,
            "aucune restitution tardive en double"
        );
        no_accounting_anomaly(&again);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// R2 structural blocking: S3 without recovery -> plan blocked; 100 new refusals relaunch no plan;
/// only a new real record (change in ledger progress) reopens a cycle.
#[test]
fn r2_structural_block_stops_new_plans_for_same_deficit() {
    r2_env(|| {
        let init = init_bytes("r2g");
        let root = dir("r2g");
        let e = start(&root, Durability::Strict, init + 95 * 260, 0);
        let mut next = 1u128;
        e.push(req(next)).unwrap();
        next += 1;
        drive_to_waiting(&e, &mut next);
        GLOBAL_REMOVE_FAIL.store(1, Ordering::SeqCst);
        assert!(e.claim(1, 600_000, 0).unwrap().is_some());
        let d = wait_for(&e, "plan non bloqué", |d| d.pressure_plans_blocked >= 1);
        GLOBAL_REMOVE_FAIL.store(0, Ordering::SeqCst);
        println!("R2 bloqué : {d:?}");
        assert_eq!(
            (
                d.pressure_plans_started,
                d.pressure_plans_completed,
                d.pressure_s3_started
            ),
            (1, 0, 1)
        );
        let admitted = (0..100u128)
            .filter(|i| e.push(req(2_000_000 + i)).is_ok())
            .count();
        std::thread::sleep(Duration::from_millis(500));
        settle(&e);
        let d2 = diag(&e);
        println!("R2 après 100 refus : admis {admitted} {d2:?}");
        assert_eq!(admitted, 0);
        assert_eq!(
            d2.pressure_plans_started, d.pressure_plans_started,
            "aucun nouveau plan R2"
        );
        assert_eq!(
            (d2.pressure_s3_started, d2.capacity_snapshots_completed),
            (d.pressure_s3_started, d.capacity_snapshots_completed)
        );
        assert_eq!(d2.released_bytes, d.released_bytes);
        no_accounting_anomaly(&d2);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// R2-3 / R2-8: without a new record (including a Claim with no job), non-blocking wait, a single plan despite
/// concurrent refusals, no additional snapshot.
#[test]
fn r2_no_new_record_waits_without_blocking_or_looping() {
    r2_env(|| {
        let init = init_bytes("r2b");
        let root = dir("r2b");
        let e = start(&root, Durability::Strict, init + 95 * 260, 0);
        let mut next = 1u128;
        drive_to_waiting(&e, &mut next);
        let before = diag(&e);
        let t = Instant::now();
        let hs: Vec<_> = (0..4u128)
            .map(|k| {
                let e = e.clone();
                std::thread::spawn(move || {
                    (0..200u128)
                        .filter(|i| e.push(req(1_000_000 * (k + 1) + i)).is_ok())
                        .count()
                })
            })
            .collect();
        let admitted: usize = hs.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(
            e.claim(7, 1000, 0).unwrap().is_none(),
            "Claim sans job : aucun record"
        );
        assert!(t.elapsed().as_secs() < 10, "refus et Claim non bloqués");
        std::thread::sleep(Duration::from_millis(700));
        settle(&e);
        let d = diag(&e);
        println!("R2-3 : admis {admitted} {d:?}");
        assert_eq!(admitted, 0);
        assert_eq!(
            (
                d.pressure_plans_started,
                d.pressure_s3_started,
                d.capacity_snapshots_completed
            ),
            (1, 0, 2)
        );
        assert_eq!(
            (d.released_bytes, d.pressure_plans_blocked),
            (before.released_bytes, 0)
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// R2-7: S3's explicit barrier fails: no immediate restitution; a later proof restitutes once.
#[test]
fn r2_barrier_failure_on_s3_never_refunds_early() {
    r2_env(|| {
        let init = init_bytes("r2c");
        let root = dir("r2c");
        let e = start(&root, Durability::Strict, init + 95 * 260, 0);
        let mut next = 1u128;
        drive_to_waiting(&e, &mut next);
        let before = diag(&e);
        EXPLICIT_BARRIER_FAIL.store(1, Ordering::SeqCst);
        assert!(e.claim(1, 600_000, 0).unwrap().is_some());
        let d = wait_for(&e, "S3 non terminé", |d| {
            d.pressure_s3_started >= 1 && d.capacity_snapshots_completed >= 3
        });
        println!("R2-7 après échec : {d:?}");
        assert_eq!(
            d.released_bytes, before.released_bytes,
            "aucune restitution sans preuve"
        );
        assert!(d.pending_sync_bytes > 0 && d.explicit_sync_failures >= 1);
        let pend = d.pending_sync_bytes;
        let t = Instant::now();
        while diag(&e).released_bytes == before.released_bytes && t.elapsed().as_secs() < 20 {
            let _ = e.push(req(next));
            next += 1;
            std::thread::sleep(Duration::from_millis(3));
        }
        settle(&e);
        let d2 = diag(&e);
        assert_eq!(
            d2.released_bytes - before.released_bytes,
            pend,
            "restitué exactement une fois"
        );
        assert_eq!(d2.pending_sync_bytes, 0);
        no_accounting_anomaly(&d2);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// R2-9: disk image (equivalent of a SIGKILL) between S2 and S3: recovery is consistent and the plan can restart.
#[test]
fn r2_crash_image_between_s2_and_s3_recovers() {
    r2_env(|| {
        let init = init_bytes("r2d");
        let root = dir("r2d");
        let cap = init + 95 * 260;
        let e = start(&root, Durability::Strict, cap, 0);
        let mut next = 1u128;
        drive_to_waiting(&e, &mut next);
        let ready = e.stats(Some(1)).unwrap().ready;
        let image = dir("r2d-image");
        std::fs::create_dir_all(&image).unwrap();
        fn copy(src: &Path, dst: &Path) {
            std::fs::create_dir_all(dst).unwrap();
            for ent in std::fs::read_dir(src).unwrap().flatten() {
                let to = dst.join(ent.file_name());
                if ent.path().is_dir() {
                    copy(&ent.path(), &to);
                } else {
                    std::fs::copy(ent.path(), to).unwrap();
                }
            }
        }
        copy(&root, &image);
        e.shutdown();
        let e2 = start(&image, Durability::Strict, cap, 0);
        let d = diag(&e2);
        println!("R2-9 reprise : {d:?}");
        assert_eq!(
            e2.stats(Some(1)).unwrap().ready,
            ready,
            "aucun job perdu ni dupliqué"
        );
        assert!(d.used <= cap);
        no_accounting_anomaly(&d);
        // Documented limit: after recovery, the whole WAL is "initial" (no credit recoverable by the plan).
        // The engine refuses cleanly, with no snapshot or loop, and stays consistent.
        assert_eq!(d.credited_live, d.used);
        let mut refused = 0;
        for i in 0..200u128 {
            if e2.push(req(7_000_000 + i)).is_err() {
                refused += 1;
            }
        }
        settle(&e2);
        let d = diag(&e2);
        println!("R2-9 après refus : refusés={refused} {d:?}");
        assert!(refused > 0);
        assert_eq!(
            (
                d.pressure_plans_started,
                d.pressure_s3_started,
                d.capacity_snapshots_completed
            ),
            (0, 0, 0)
        );
        assert_eq!(d.released_bytes, 0, "aucune restitution sans preuve");
        no_accounting_anomaly(&d);
        e2.shutdown();
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&image);
    });
}

/// R2-10: feature disabled with 2 generations: no pressure snapshot or plan.
#[test]
fn r2_flag_off_changes_nothing() {
    with_env(false, || {
        std::env::set_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS", "2");
        let init = init_bytes("r2e");
        let root = dir("r2e");
        let e = start(&root, Durability::Strict, init + 95 * 120, 0);
        for i in 1..=400u128 {
            let _ = e.push(req(i));
        }
        settle(&e);
        let d = diag(&e);
        assert_eq!(
            (
                d.capacity_snapshot_requests,
                d.pressure_plans_started,
                d.pressure_s3_started,
                d.capacity_snapshots_completed
            ),
            (0, 0, 0, 0)
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// V3-T2: S3 really succeeds and restitutes a POSITIVE amount but below a large Push's deficit. Characterizes
/// the real classification (`finish`: `released > 0` => plan finished, not blocked) and the absence of a loop afterwards.
#[test]
fn r2_s3_succeeds_but_recovery_insufficient_for_big_push() {
    r2_env(|| {
        let init = init_bytes("r2i");
        let root = dir("r2i");
        let e = start(&root, Durability::Strict, init + 95 * 260, 0);
        let big = |id: u128| PushRequest {
            payload: vec![7; 30_000],
            ..req(id)
        };
        let mut next = 1u128;
        e.push(req(next)).unwrap();
        next += 1;
        let held = e.claim(1, 600_000, 0).unwrap().expect("job réservé");
        let res = Reservation {
            job_id: held.job_id,
            reservation_id: held.reservation_id,
            fencing_token: held.fencing_token,
        };
        drive_to_waiting(&e, &mut next);
        assert!(
            e.push(big(5_000_000)).is_err(),
            "le gros Push est refusé pendant l'attente"
        );
        let before = diag(&e);
        let deficit = before.used + solid_engine_core::capacity::push_cost(30_000) - before.limit;
        assert_eq!(
            (
                before.pressure_plans_started,
                before.pressure_s3_started,
                before.capacity_snapshots_completed
            ),
            (1, 0, 2)
        );
        e.ack(res).unwrap(); // real (unfunded) record: unblocks S3
        let d = wait_for(&e, "plan non terminé", |d| {
            d.pressure_plans_completed + d.pressure_plans_blocked >= 1
        });
        let got = d.released_bytes - before.released_bytes;
        println!("V3-T2 déficit {deficit}, restitué {got}, {d:?}");
        assert_eq!(
            (
                d.pressure_s3_started,
                d.capacity_snapshots_completed,
                d.pressure_failed
            ),
            (1, 3, 0),
            "S3 a réellement réussi"
        );
        assert!(
            got > 0 && got < deficit,
            "restitution positive mais insuffisante : {got} < {deficit}"
        );
        assert_eq!(d.pending_sync_bytes, 0);
        println!(
            "V3-T2 classification : completed={} blocked={}",
            d.pressure_plans_completed, d.pressure_plans_blocked
        );
        assert!(e.push(big(5_000_001)).is_err(), "le gros Push reste refusé");
        let refused = (0..100u128)
            .filter(|i| e.push(big(6_000_000 + i)).is_err())
            .count();
        std::thread::sleep(Duration::from_millis(500));
        settle(&e);
        let d2 = diag(&e);
        println!("V3-T2 après 100 refus : refus {refused} {d2:?}");
        assert_eq!(refused, 100);
        assert_eq!(
            d2.pressure_plans_started, d.pressure_plans_started,
            "aucun nouveau plan R2"
        );
        assert_eq!(
            (
                d2.pressure_s3_started,
                d2.capacity_snapshots_completed,
                d2.released_bytes
            ),
            (
                d.pressure_s3_started,
                d.capacity_snapshots_completed,
                d.released_bytes
            )
        );
        // workers make progress: a Claim on a ready job writes a record, then new refusals relaunch nothing
        assert!(
            e.claim(1, 600_000, 0).unwrap().is_some(),
            "le worker progresse et écrit un record réel"
        );
        let refused = (0..100u128)
            .filter(|i| e.push(big(7_000_000 + i)).is_err())
            .count();
        std::thread::sleep(Duration::from_millis(300));
        settle(&e);
        let d3 = diag(&e);
        println!("V3-T2 après record + 100 refus : refus {refused} {d3:?}");
        assert_eq!(
            (d3.capacity_snapshots_completed, d3.released_bytes),
            (d.capacity_snapshots_completed, d.released_bytes)
        );
        assert!(
            (8_000_000..8_000_050u128)
                .filter(|i| e.push(req(*i)).is_ok())
                .count()
                > 0,
            "les petits Push sont de nouveau admis"
        );
        no_accounting_anomaly(&diag(&e));
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}
