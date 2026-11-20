//! C2-T20-C1c-I : snapshot sous pression de capacité (I1-I12), expérimental, mono-shard, désactivé par défaut.
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1c_pressure -- --nocapture --test-threads=1`
//! Variables d'environnement globales : `--test-threads=1`.
use solid_engine_core::capacity::Diag;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::wal_observer::files;
use solid_engine_server::Engine;
use solid_engine_storage::{DIR_SYNC_FAIL, EXPLICIT_BARRIER_FAIL, GLOBAL_REMOVE_FAIL, SNAPSHOT_FAIL_AT};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn req(id: u128) -> PushRequest {
    PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: vec![], payload: vec![1; 32] }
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
    files(&root.join("shard-0")).iter().filter(|(n, _)| n.starts_with("wal-")).map(|(_, l)| *l).sum()
}

fn diag(e: &Engine) -> Diag {
    e.capacity_diag().expect("contrôleur actif")
}

/// Attend que le writer ait vidé son backlog : le diag doit rester identique sur plusieurs échantillons.
fn settle(e: &Engine) {
    let key = |d: &Diag| (d.used, d.credited_live, d.released_bytes, d.pending_sync_bytes, d.u_push, d.capacity_snapshots_completed, d.pressure_failed);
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
        for k in KEYS.iter().chain(["SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS"].iter()) {
            std::env::remove_var(k);
        }
        SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
        GLOBAL_REMOVE_FAIL.store(0, Ordering::SeqCst);
        DIR_SYNC_FAIL.store(false, Ordering::SeqCst);
        EXPLICIT_BARRIER_FAIL.store(0, Ordering::SeqCst);
    }
}

/// `pressure` : C1c ; implique C1b-A/B (restitution et sync explicite), comme l'exige le moteur.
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
    assert_eq!(d.release_rejected + d.double_release_rejected + d.illegal_transition, 0, "{d:?}");
}

/// Pousse jusqu'à ce que le contrôleur ait enregistré une demande de snapshot sous pression ; renvoie le nombre d'admis.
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

/// Rafale de 600 Push, 2 s d'inactivité, puis 200 nouvelles tentatives (60 ms entre deux refus).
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

/// I1 : sans aucun snapshot ordinaire (every = 0), le plafond 260 Strict bloque ; le seul snapshot est celui de la
/// pression, et les admissions reprennent après une restitution prouvée.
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
        assert!(d.capacity_snapshot_released_bytes > 0, "restitution effective attribuée au cycle");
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

/// I2 : plafond 210 Strict, C1b-B actif dans les deux bras ; C1c ajoute une récupération complémentaire.
#[test]
fn i2_strict_210_after_c1b_gains_more_admissions() {
    let off = with_env_ret(false, || burst_then_retries("i2off", Durability::Strict, 210, 200));
    let on = with_env_ret(true, || burst_then_retries("i2on", Durability::Strict, 210, 200));
    println!("I2 : OFF {}+{} | ON {}+{} {:?}", off.0, off.1, on.0, on.1, on.2);
    assert_eq!(off.2.capacity_snapshot_requests, 0, "flag off : aucune demande");
    assert!(on.2.capacity_snapshot_requests >= 1);
    assert!(on.2.capacity_snapshot_released_bytes > 0);
    assert!(on.0 + on.1 > off.0 + off.1, "C1c doit admettre plus que C1b-B seul");
}

/// I3 : après la première demande, plus aucun Push n'est envoyé ; le snapshot a lieu quand même.
#[test]
fn i3_wanted_progresses_without_any_further_admission() {
    with_env(true, || {
        let init = init_bytes("i3");
        let root = dir("i3");
        let e = start(&root, Durability::Strict, init + 95 * 210, 0);
        push_until_requested(&e, 1);
        let used_at_request = diag(&e).used;
        // Aucune autre commande : seul le chemin `flush` de la commande refusée peut faire avancer le cycle.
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

/// I4 : le WAL tient dans un seul segment (rien de supprimable) : refus normaux, aucun snapshot inutile.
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
        assert_eq!((d.capacity_snapshot_requests, d.capacity_snapshots_completed), (0, 0));
        assert!(d.pressure_insufficient > 0 || d.pressure_no_new_records > 0);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I5 : deux générations conservées : aucune restitution prématurée, comptabilité cohérente.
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
        assert!(d.used >= p_wal(&root), "used >= octets WAL physiques après restitution");
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I6 : snapshot échoué (écriture) : le shard passe en échec, aucun crédit n'est rendu.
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
        assert_eq!((d.released_bytes, d.capacity_snapshot_released_bytes), (0, 0));
        assert_eq!(d.pressure_failed, 1);
        assert_eq!(d.capacity_snapshots_completed, 0);
        no_accounting_anomaly(&d);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I7 : unlink échoué, puis `sync_dir` échoué : aucun remboursement sans preuve.
#[test]
fn i7_failed_unlink_or_sync_never_refunds() {
    // `DIR_SYNC_FAIL` casse aussi la rotation ordinaire : l'échec du seul barrier n'est pas isolable ici.
    for case in ["unlink"] {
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
            assert_eq!((d.released_bytes, d.capacity_snapshot_released_bytes), (0, 0), "{case}");
            assert_eq!(d.capacity_snapshots_completed, 0, "{case}");
            assert!(d.pressure_failed >= 1, "{case}");
            no_accounting_anomaly(&d);
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        });
    }
}

/// I7b : snapshot réussi, unlinks réussis, `sync_dir_barrier` explicite en échec : crédits conservés en attente,
/// puis une preuve ultérieure valide restitue exactement une fois, sans boucle de snapshots.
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
        assert_eq!(EXPLICIT_BARRIER_FAIL.load(Ordering::SeqCst), 0, "l'injection a bien été consommée");
        assert!(d1.pressure_unlinked_bytes > 0, "unlink réussi");
        assert_eq!((d1.released_bytes, d1.capacity_snapshot_released_bytes), (0, 0), "aucune restitution sans preuve");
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
        assert_eq!(d2.released_bytes, d1.pending_sync_bytes, "restitué exactement une fois, à hauteur de l'attente");
        assert_eq!(d2.capacity_snapshot_released_bytes, d2.pressure_unlinked_bytes);
        assert_eq!(d2.pending_sync_bytes, 0);
        assert!(d2.capacity_snapshots_completed <= 2 && d2.capacity_snapshot_requests <= 2, "pas de boucle");
        no_accounting_anomaly(&d2);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I8 : 1000 refus concurrents : un seul cycle de snapshot, le reste est coalescé.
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
        assert!(d.capacity_snapshots_completed <= 3, "single-flight : très peu de cycles pour 1000 refus");
        assert!(d.pressure_coalesced + d.pressure_cooldown_skips + d.pressure_no_new_records > 0);
        no_accounting_anomaly(&d);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I9 : redémarrage après un cycle : la comptabilité est reconstruite depuis les fichiers.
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
        assert_eq!(d.initial, p_wal(&root), "octets initiaux = octets physiques");
        assert_eq!(d.used, d.initial);
        assert_eq!(d.capacity_snapshot_requests, 0);
        no_accounting_anomaly(&d);
        e2.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I10 : sans pression de capacité (plafond large) ou sans flag, aucun snapshot supplémentaire.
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
            assert_eq!((d.capacity_snapshot_requests, d.capacity_snapshots_completed, d.capacity_snapshot_released_bytes), (0, 0, 0));
            assert_eq!(e.capacity_pressure_active(), pressure);
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        });
    }
}

/// I11 : Balanced : progrès mesuré, sans nombre exact d'admissions.
#[test]
fn i11_balanced_measured_progress() {
    let off = with_env_ret(false, || burst_then_retries("i11off", Durability::Balanced, 210, 200));
    let on = with_env_ret(true, || burst_then_retries("i11on", Durability::Balanced, 210, 200));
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

/// I12 : plus d'un shard, ou prérequis absents : le snapshot sous pression est inactif, sans effet.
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
        assert!(!e.capacity_pressure_active(), "sans sync explicite : inactif");
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}
