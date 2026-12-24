//! C1b-V3-A: two-shard integration, the pending is on B (inactive), the refusal on A.
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1b_v3a_cross_shard -- --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::{wal_observer, Engine};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The engine routes by `partition_key` when it is non-empty: the shard is pinned with a chosen key.
fn pk_for(shard: usize) -> Vec<u8> {
    (0..=255u8)
        .map(|n| vec![n])
        .find(|k| shard_for(1, k, 2) == shard)
        .unwrap()
}

fn req(id: u128, shard: usize) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: pk_for(shard),
        payload: vec![1; 32],
    }
}

fn start(root: &std::path::Path, cap: u64) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = 2;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 20;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
}

fn settle() {
    std::thread::sleep(Duration::from_millis(400));
}

/// Waits until the writer of `shard` has finished every snapshot it started.
fn snapshots_finished(shard: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let m = wal_observer::maintenance(shard);
        if m.finish_ok == m.snap_started {
            return;
        }
        assert!(Instant::now() < deadline, "snapshot de {shard} non terminé");
        std::thread::sleep(Duration::from_millis(2));
    }
}

struct EnvGuard;
impl Drop for EnvGuard {
    fn drop(&mut self) {
        for k in [
            "SOLID_ENGINE_WAL_ROTATE_BYTES",
            "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
            "SOLID_ENGINE_WAL_CAPACITY_RELEASE",
            "SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC",
        ] {
            std::env::remove_var(k);
        }
    }
}

#[test]
fn v3a_pending_on_idle_b_is_released_by_refusal_on_a() {
    let _g = EnvGuard;
    for (k, v) in [
        ("SOLID_ENGINE_WAL_ROTATE_BYTES", "400"),
        ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "400"),
        ("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1"),
        ("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC", "1"),
    ] {
        std::env::set_var(k, v);
    }
    let root = std::env::temp_dir().join(format!("se-v3a-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (cha, chb) = (0usize, 1usize);
    let probe = start(&root, u64::MAX / 2);
    let init = probe.capacity_diag().unwrap().initial;
    probe.shutdown();
    let _ = std::fs::remove_dir_all(&root);

    wal_observer::reset();
    wal_observer::enable(true);
    let e = start(&root, init + 95 * 3000);
    let mut id = 1u128;
    let mut seen = 0;
    for _ in 0..2000 {
        let _ = e.push(req(id, chb));
        id += 1;
        // The snapshot starts, then deletes segments, after the Push returns: sample once it is finished.
        std::thread::sleep(Duration::from_millis(12));
        snapshots_finished(chb as u16);
        let p = e.capacity_pending_by_shard();
        if p.iter().any(|(s, b)| *s == 1 && *b > 0) {
            seen += 1;
            break;
        }
    }
    settle();
    let before = e.capacity_pending_by_shard();
    let d0 = e.capacity_diag().unwrap();
    println!(
        "V3A avant : vu={seen} pending {:?} used {} released {} refusés {}",
        before, d0.used, d0.released_bytes, d0.refused
    );
    assert_eq!(seen, 1, "B doit détenir du pending");
    assert!(
        before.iter().any(|(sh, b)| *sh == 1 && *b > 0),
        "B reste inactif avec du pending"
    );
    assert_eq!(
        before.iter().find(|(sh, _)| *sh == 0).map(|x| x.1),
        Some(0),
        "A n'a aucun pending"
    );
    // A Push from A whose deficit (300 B) is covered by B's pending alone.
    let free = d0.limit - d0.used;
    let big = (free + 300 - solid_engine_core::capacity::push_cost(0)) as usize;
    let mut r = req(id, cha);
    r.payload = vec![1; big];
    assert!(
        e.push(r.clone()).is_err(),
        "refusé sur A : capacité globale saturée"
    );
    let t = Instant::now();
    while e.capacity_pending_by_shard().iter().any(|(_, b)| *b > 0) {
        assert!(
            t.elapsed().as_secs() < 5,
            "le pending de B n'a pas été restitué"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let d1 = e.capacity_diag().unwrap();
    println!(
        "V3A après : pending {:?} requêtes {} foreign {} syncs {} released {} -> {} stale {} double {}",
        e.capacity_pending_by_shard(), d1.explicit_sync_requests, d1.sync_requests_foreign, d1.explicit_syncs, d0.released_bytes, d1.released_bytes, d1.stale_proof, d1.double_release_rejected
    );
    assert!(d1.sync_requests_foreign >= 1 && d1.released_bytes >= d0.released_bytes + before[1].1);
    assert_eq!(
        (
            d1.stale_proof,
            d1.double_release_rejected,
            d1.release_rejected
        ),
        (0, 0, 0)
    );
    r.job_id = id + 1;
    assert!(
        e.push(r).is_ok(),
        "admis après la restitution du pending de B"
    );
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}
