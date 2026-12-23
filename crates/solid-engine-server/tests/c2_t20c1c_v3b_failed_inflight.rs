//! V3-B: snapshot of B failed in `InFlight` (3 shards), then a new refusal on C. The global token must be released by
//! the failure, an old epoch must release nothing, and a new cycle (new epoch) must succeed through the normal controller
//! (B's Cooldown respected, not bypassed).
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1c_v3b_failed_inflight -- --nocapture --test-threads=1`
use solid_engine_core::capacity::{push_cost, token_value, Diag};
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Engine;
use solid_engine_storage::SNAPSHOT_FAIL_AT;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::{Duration, Instant};

const SHARDS: usize = 3;
const SET: [(&str, &str); 6] = [
    ("SOLID_ENGINE_WAL_ROTATE_BYTES", "400"),
    ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "400"),
    ("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD", "1"),
];

fn pk_for(shard: usize) -> Vec<u8> {
    (0..=255u8)
        .map(|n| vec![n])
        .find(|k| shard_for(1, k, SHARDS) == shard)
        .unwrap()
}

fn req(id: u128, shard: usize, payload: usize) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: pk_for(shard),
        payload: vec![1; payload],
    }
}

fn start(root: &std::path::Path, cap: u64) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = SHARDS;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
}

fn diag(e: &Engine) -> Diag {
    e.capacity_diag().unwrap()
}

fn wait(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed().as_secs() < secs, "délai dépassé : {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn settle(e: &Engine) {
    let key = |d: &Diag| {
        (
            d.used,
            d.released_bytes,
            d.pending_sync_bytes,
            d.capacity_snapshots_completed,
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

#[test]
fn failed_inflight_then_new_refusal_on_another_shard() {
    for (k, v) in SET {
        std::env::set_var(k, v);
    }
    let root = std::env::temp_dir().join(format!("se-v3b-finfl-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let probe = start(&root, u64::MAX / 2);
    let init = probe.capacity_diag().unwrap().initial;
    probe.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    let e = start(&root, init + 85 * push_cost(32));
    assert!(e.capacity_pressure_active());
    // B = shard 1: 30 jobs then idle. A = shard 0 and C = shard 2: successive requesters.
    for i in 0..30u128 {
        e.push(req(i + 1, 1, 32)).expect("B admis");
    }
    settle(&e);
    let d0 = diag(&e);
    let big = (d0.limit - d0.used + 200 - push_cost(0)) as usize;
    let ctl = e.capacity_controller().unwrap();

    // 1. A is refused; B is selected, enters InFlight and its snapshot fails.
    SNAPSHOT_FAIL_AT.store(2, SeqCst);
    assert!(e.push(req(1000, 0, big)).is_err(), "A refusé");
    let mut id = 1001u128;
    wait("échec du snapshot de B", 15, || {
        let _ = e.push(req(id, 0, big)); // refusals coalesced while the cycle is in flight
        id += 1;
        diag(&e).pressure_failed >= 1
    });
    SNAPSHOT_FAIL_AT.store(0, SeqCst);
    wait("jeton libéré", 5, || diag(&e).pressure_token == 0);
    let d1 = diag(&e);
    println!(
        "échec : foreign {} acquis {} libéré {} failed {} snapshots {} libéré_octets {} rejetés {}",
        d1.pressure_foreign_requests,
        d1.pressure_token_acquired,
        d1.pressure_token_released,
        d1.pressure_failed,
        d1.capacity_snapshots_completed,
        d1.released_bytes,
        d1.pressure_token_release_rejected
    );
    assert_eq!(
        (d1.pressure_token_acquired, d1.pressure_token_released),
        (1, 1)
    );
    assert_eq!(
        (d1.pressure_failed, d1.capacity_snapshots_completed),
        (1, 0)
    );
    assert_eq!(
        d1.released_bytes, d0.released_bytes,
        "aucune restitution après un snapshot échoué"
    );
    assert!(d1.pressure_foreign_requests >= 1);
    let epoch1 = d1.pressure_token_acquired; // a single cycle so far
    assert_eq!(epoch1, 1);

    // The old epoch releases nothing on an already-free token.
    let old = token_value(1, 1);
    assert!(!ctl.release_token(old));
    assert_eq!(
        diag(&e).pressure_token_release_rejected,
        d1.pressure_token_release_rejected + 1
    );

    // F1: a failed snapshot is fatal for B (fail-stop: its Push calls return `Internal`). B keeps 30 jobs, hence the largest
    // `reclaimable` (not reduced); A receives less but enough: A must be chosen as donor of the second cycle.
    assert!(e.push(req(9998, 1, 8)).is_err(), "B est en échec définitif");
    for i in 0..12u128 {
        e.push(req(20_000 + i, 0, 32)).expect("A admis");
    }
    settle(&e);
    let d1 = diag(&e);
    let big = (d1.limit - d1.used + 200 - push_cost(0)) as usize;

    // 2. New cycle triggered by C. Wake-up suppressed: the cycle stays Wanted and holds the token deterministically.
    ctl.set_wake_suppressed(true);
    let t = Instant::now();
    let mut idc = 5000u128;
    let mut held = 0;
    while held == 0 {
        assert!(
            t.elapsed().as_secs() < 10,
            "nouveau cycle jamais démarré (Cooldown de B non échu ?)"
        );
        assert!(
            e.push(req(idc, 2, big)).is_err(),
            "C refusé tant que B n'a rien restitué"
        );
        idc += 1;
        held = diag(&e).pressure_token;
        std::thread::sleep(Duration::from_millis(5));
    }
    let tok = diag(&e).pressure_token;
    let epoch2 = tok & ((1u64 << 48) - 1);
    println!("nouveau cycle : jeton {tok:#x} epoch {epoch2}");
    assert_eq!(
        tok >> 48,
        1,
        "donneur A (indice 0, stocké +1) : B est en échec définitif"
    );
    assert!(epoch2 > 1, "nouvel epoch");
    assert!(
        !ctl.release_token(old),
        "l'ancien epoch ne libère pas le nouveau jeton"
    );
    assert_eq!(diag(&e).pressure_token, tok);

    // 3. Wake-up restored: the controller sends the wake-up (T1) and C progresses after a real recovery.
    ctl.set_wake_suppressed(false);
    let t = Instant::now();
    let mut ok = false;
    while t.elapsed().as_secs() < 20 && !ok {
        idc += 1;
        ok = e.push(req(idc, 2, big)).is_ok();
        std::thread::sleep(Duration::from_millis(2));
    }
    if !ok {
        println!("DIAG {:?}", diag(&e));
    }
    assert!(ok, "admission de C");
    settle(&e);
    let d = diag(&e);
    println!("final : acquis {} libéré {} rejetés {} failed {} snapshots {} libéré_octets {} stale {} double {}", d.pressure_token_acquired, d.pressure_token_released, d.pressure_token_release_rejected, d.pressure_failed, d.capacity_snapshots_completed, d.released_bytes, d.stale_proof, d.double_release_rejected);
    assert!(d.capacity_snapshots_completed >= 1 && d.released_bytes > d1.released_bytes);
    assert_eq!(d.pressure_failed, 1);
    assert_eq!(
        (d.pressure_wanted_timeout, d.pressure_donor_terminal),
        (0, 0),
        "aucun cycle improductif"
    );
    assert_eq!(d.pressure_token, 0);
    assert_eq!(
        d.pressure_token_acquired, d.pressure_token_released,
        "acquisitions = libérations"
    );
    assert_eq!(
        d.pressure_token_acquired, 2,
        "deux cycles seulement : B (échoué) puis A"
    );
    assert_eq!(
        (d.stale_proof, d.double_release_rejected, d.release_rejected),
        (0, 0, 0)
    );
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    for (k, _) in SET {
        std::env::remove_var(k);
    }
}
