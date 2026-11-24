//! V3-C1 : infrastructure commune (3 shards ; B = shard 1 remplie puis inactive, A = shard 0, C = shard 2).
#![allow(dead_code)]
use solid_engine_core::capacity::{push_cost, Diag};
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Engine;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const SHARDS: usize = 3;
pub const SET: [(&str, &str); 6] = [
    ("SOLID_ENGINE_WAL_ROTATE_BYTES", "400"),
    ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "400"),
    ("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD", "1"),
];

pub fn pk_for(shard: usize) -> Vec<u8> {
    (0..=255u8).map(|n| vec![n]).find(|k| shard_for(1, k, SHARDS) == shard).unwrap()
}

pub fn req(id: u128, shard: usize, payload: usize) -> PushRequest {
    PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: pk_for(shard), payload: vec![1; payload] }
}

pub fn start(root: &std::path::Path, cap: u64) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = SHARDS;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
}

pub fn diag(e: &Engine) -> Diag {
    e.capacity_diag().unwrap()
}

pub fn wait(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed().as_secs() < secs, "délai dépassé : {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

pub fn settle(e: &Engine) {
    let key = |d: &Diag| (d.used, d.released_bytes, d.pending_sync_bytes, d.capacity_snapshots_completed);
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

pub fn env_on() {
    for (k, v) in SET {
        std::env::set_var(k, v);
    }
}

pub fn env_off() {
    for (k, _) in SET {
        std::env::remove_var(k);
    }
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
}

/// Redémarrage : le mode direct (reactor propriétaire des shards) n'est pas conservé.
pub fn reopen(root: &std::path::Path, cap: u64) -> Arc<Engine> {
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    start(root, cap)
}

pub fn jobs_present(e: &Engine) -> u64 {
    let s = e.stats(Some(1)).unwrap();
    s.ready + s.claimed + s.scheduled
}

/// Moteur neuf : B (shard 1) reçoit 30 jobs (plus gros `reclaimable`), puis `settle`. Renvoie (moteur, répertoire, capacité, `big`).
pub fn rig(tag: &str) -> (Arc<Engine>, std::path::PathBuf, u64, usize) {
    rig_mode(tag, false)
}

/// `direct` (Linux) : `SOLID_ENGINE_REACTOR_DIRECT=1`, sans thread de shard : chaque shard est possédé et servi par un reactor
/// (`flush` appelé depuis `direct_flush`), comme la variante Mailbox de `c2_t20c1c_v3b_wake`. Les Push passent par les mailboxes.
pub fn rig_mode(tag: &str, direct: bool) -> (Arc<Engine>, std::path::PathBuf, u64, usize) {
    env_on();
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    let root = std::env::temp_dir().join(format!("se-v3c1-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let probe = start(&root, u64::MAX / 2);
    let init = probe.capacity_diag().unwrap().initial;
    probe.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    let cap = init + 85 * push_cost(32);
    if direct {
        std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
    }
    let e = start(&root, cap);
    #[cfg(target_os = "linux")]
    if direct {
        let live = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (handles, threads) = solid_engine_server::reactor::start(&e, &live, SHARDS, None);
        std::mem::forget((handles, threads, live));
    }
    #[cfg(not(target_os = "linux"))]
    assert!(!direct, "mode direct : Linux uniquement");
    for i in 0..30u128 {
        e.push(req(i + 1, 1, 32)).expect("B admis");
    }
    settle(&e);
    let d0 = diag(&e);
    let big = (d0.limit - d0.used + 200 - push_cost(0)) as usize;
    (e, root, cap, big)
}

/// Suite commune : B est terminal (fail-stop) ; A reçoit 12 jobs ; un refus sur C doit sélectionner A (donneur sain) malgré
/// le plus gros `reclaimable` de B, puis C est admis après une récupération réelle. Le total de jobs acquittés ajouté ici
/// est de 13 (A : 12, C : 1).
pub fn healthy_donor_serves_c(e: &Engine, expect_cycles: u64) {
    healthy_donor_serves_c_ex(e, expect_cycles, true)
}

/// `probe_b = false` : ne pousse pas sur B (reactor propriétaire mort : un `push` vers lui ne rend jamais la main).
pub fn healthy_donor_serves_c_ex(e: &Engine, expect_cycles: u64, probe_b: bool) {
    if probe_b {
        assert!(e.push(req(9998, 1, 8)).is_err(), "B est en échec définitif");
    }
    for i in 0..12u128 {
        e.push(req(20_000 + i, 0, 32)).expect("A admis");
    }
    settle(e);
    let d1 = diag(e);
    let big = (d1.limit - d1.used + 200 - push_cost(0)) as usize;
    let (mut ok, mut idc) = (false, 5000u128);
    let t = Instant::now();
    while t.elapsed().as_secs() < 20 && !ok {
        idc += 1;
        ok = e.push(req(idc, 2, big)).is_ok();
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(ok, "C n'a jamais été admis : {:?}", diag(e));
    settle(e);
    let d = diag(e);
    assert_eq!(d.pressure_token, 0, "jeton libre");
    assert_eq!(d.pressure_token_acquired, d.pressure_token_released, "acquisitions = libérations");
    assert_eq!(d.pressure_token_acquired, expect_cycles);
    assert_eq!((d.pressure_wanted_timeout, d.stale_proof, d.double_release_rejected, d.release_rejected), (0, 0, 0, 0));
    assert_eq!(d.pressure_inflight_stalled, 0);
    assert!(d.released_bytes > d1.released_bytes, "récupération réelle");
}
