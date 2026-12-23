//! C2-T20-C1b-A: experimental release of WAL credits after durable segment removal (no added I/O).
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1b_release -- --nocapture --test-threads=1`
//! Global environment variables: `--test-threads=1`.
use solid_engine_core::capacity::Diag;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::wal_observer::files;
use solid_engine_server::Engine;
use std::path::{Path, PathBuf};
use std::sync::Arc;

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
    let p = std::env::temp_dir().join(format!("se-t20c1b-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn start(root: &Path, mode: Durability, cap: u64, snap_every: u64) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = snap_every;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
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

/// Waits until the writer has drained its backlog: the diag must stay identical across several samples.
fn settle(e: &Engine) {
    let key = |d: &Diag| {
        (
            d.used,
            d.credited_live,
            d.released_bytes,
            d.pending_sync_bytes,
            d.u_push,
        )
    };
    let (mut last, mut stable) = (key(&diag(e)), 0);
    let t = std::time::Instant::now();
    while stable < 5 {
        assert!(t.elapsed().as_secs() < 20, "writer jamais stable");
        std::thread::sleep(std::time::Duration::from_millis(60));
        let k = key(&diag(e));
        stable = if k == last { stable + 1 } else { 0 };
        last = k;
    }
}

struct EnvGuard;
impl Drop for EnvGuard {
    fn drop(&mut self) {
        for k in [
            "SOLID_ENGINE_WAL_ROTATE_BYTES",
            "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
            "SOLID_ENGINE_WAL_CAPACITY_RELEASE",
        ] {
            std::env::remove_var(k);
        }
    }
}

fn with_env<F: FnOnce()>(release: bool, f: F) {
    let _g = EnvGuard;
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "400");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "400");
    if release {
        std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1");
    }
    f();
}

/// Push only: every physical byte is funded. After durable removal, `used` tracks P_WAL exactly (single release,
/// never a double refund), and I6: released ≤ bytes actually removed.
#[test]
fn b1_release_tracks_physical_bytes_exactly_once() {
    with_env(true, || {
        for mode in [Durability::Strict, Durability::Balanced] {
            let root = dir("b1");
            let e = start(&root, mode, 1 << 30, 20);
            let init = diag(&e).initial;
            let mut total_pushed = 0u64;
            for i in 1..=300u128 {
                e.push(req(i)).unwrap();
                total_pushed += 95;
            }
            settle(&e);
            let d = diag(&e);
            let phys = p_wal(&root);
            println!(
                "{mode:?} : used {} P_WAL {phys} released {} pending {} quarantined {} proofs {} rejets {}/{} illegal {}",
                d.used, d.released_bytes, d.pending_sync_bytes, d.quarantined_bytes, d.sync_proof_count, d.release_rejected,
                d.double_release_rejected, d.illegal_transition
            );
            println!(
                "credited_live {} rot {} u_push {} frozen {} refunded {} files {:?}",
                d.credited_live,
                d.rotation_consumed,
                d.u_push,
                d.frozen_margin,
                d.refunded_margin,
                files(&root.join("shard-0"))
            );
            assert!(
                d.released_bytes > 0,
                "{mode:?} : des octets doivent être restitués"
            );
            assert!(
                d.released_bytes <= init + total_pushed + d.rotation_consumed,
                "I6"
            );
            assert_eq!(
                d.release_rejected + d.double_release_rejected + d.illegal_transition,
                0
            );
            // used = physical + credits pending proof (removed but not yet durable); never below.
            assert!(
                d.used >= phys,
                "I7 : used ({}) ne peut être inférieur au physique ({phys})",
                d.used
            );
            assert_eq!(
                d.used,
                phys + d.pending_sync_bytes + d.quarantined_bytes,
                "{mode:?} : conservation U = P + en attente"
            );
            assert_eq!(
                d.released_bytes + phys + d.pending_sync_bytes + d.quarantined_bytes,
                init + total_pushed + d.rotation_consumed
            );
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        }
    });
}

/// Release disabled (default): the registry tracks but nothing is released, C1 behavior unchanged.
#[test]
fn b2_release_disabled_by_default_never_releases() {
    with_env(false, || {
        let root = dir("b2");
        let e = start(&root, Durability::Strict, 1 << 30, 20);
        for i in 1..=300u128 {
            e.push(req(i)).unwrap();
        }
        let d = diag(&e);
        assert_eq!(d.released_bytes, 0);
        assert_eq!(
            d.used,
            d.initial + 300 * 95 + d.rotation_consumed,
            "aucune restitution : used ne fait que croître"
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// I7: under a tight ceiling, the released capacity is reusable, and `used` never exceeds the limit.
#[test]
fn b3_tight_cap_reuses_released_capacity_without_overshoot() {
    with_env(true, || {
        let root = dir("b3");
        let probe = start(&root, Durability::Strict, u64::MAX / 2, 20);
        let init = diag(&probe).initial;
        probe.shutdown();
        let _ = std::fs::remove_dir_all(&root);
        let limit = init + 95 * 60;
        let e = start(&root, Durability::Strict, limit, 20);
        let (mut ok, mut refused) = (0, 0);
        for i in 1..=400u128 {
            match e.push(req(i)) {
                Ok(_) => ok += 1,
                Err(_) => {
                    refused += 1;
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
            assert!(diag(&e).used <= limit, "used <= L à tout instant");
        }
        println!(
            "limite {limit} : admis {ok} refusés {refused} released {}",
            diag(&e).released_bytes
        );
        assert!(
            ok > 60,
            "la capacité restituée a été réutilisée ({ok} admis)"
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
    // Negative control: without release, the same ceiling eventually refuses.
    with_env(false, || {
        let root = dir("b3n");
        let probe = start(&root, Durability::Strict, u64::MAX / 2, 20);
        let init = diag(&probe).initial;
        probe.shutdown();
        let _ = std::fs::remove_dir_all(&root);
        let e = start(&root, Durability::Strict, init + 95 * 60, 20);
        let refused = (1..=400u128).filter(|i| e.push(req(*i)).is_err()).count();
        assert!(refused > 0, "sans restitution le plafond doit refuser");
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// Recovery: the counters are rebuilt from the files present, without historical refund.
#[test]
fn b4_restart_rebuilds_counters_from_physical_files() {
    with_env(true, || {
        let root = dir("b4");
        let e = start(&root, Durability::Strict, 1 << 30, 20);
        for i in 1..=300u128 {
            e.push(req(i)).unwrap();
        }
        settle(&e);
        assert!(diag(&e).released_bytes > 0);
        e.shutdown();
        let phys = p_wal(&root);
        let e2 = start(&root, Durability::Strict, 1 << 30, 20);
        let d = diag(&e2);
        assert_eq!(
            (d.initial, d.used, d.released_bytes, d.pending_sync_bytes),
            (phys, phys, 0, 0)
        );
        e2.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

use solid_engine_storage::{DIR_SYNC_FAIL, GLOBAL_REMOVE_FAIL};
use std::sync::atomic::Ordering;

fn push_all(e: &Engine, from: u128, to: u128) -> usize {
    (from..=to).filter(|i| e.push(req(*i)).is_ok()).count()
}

/// T20-C1b-V1: unlink failed in the writer thread (fail-stop): no release for the segment concerned,
/// no under-accounting (used >= P_WAL), no controller rejection.
#[test]
fn v1_failed_unlink_in_writer_releases_nothing_for_that_segment() {
    with_env(true, || {
        let root = dir("v1");
        let e = start(&root, Durability::Strict, 1 << 30, 20);
        GLOBAL_REMOVE_FAIL.store(1, Ordering::SeqCst);
        let ok = push_all(&e, 1, 300);
        GLOBAL_REMOVE_FAIL.store(0, Ordering::SeqCst);
        settle(&e);
        let (d, phys) = (diag(&e), p_wal(&root));
        println!("unlink injecté : admis {ok}/300 used {} P_WAL {phys} released {} pending {} rejets {}/{}", d.used, d.released_bytes, d.pending_sync_bytes, d.release_rejected, d.double_release_rejected);
        assert!(
            ok < 300,
            "l'échec injecté doit avoir été atteint (fail-stop)"
        );
        assert!(d.used >= phys, "jamais de sous-comptabilisation");
        assert_eq!(
            d.release_rejected + d.double_release_rejected + d.illegal_transition,
            0
        );
        // No credit released beyond what was actually removed and proven.
        assert!(d.released_bytes + phys <= d.initial + d.u_push + d.rotation_consumed);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// T20-C1b-V2: sync_dir failed: no proof, hence no additional credit released.
#[test]
fn v2_failed_sync_dir_never_releases() {
    with_env(true, || {
        let root = dir("v2");
        let e = start(&root, Durability::Strict, 1 << 30, 20);
        push_all(&e, 1, 100);
        settle(&e);
        let before = diag(&e);
        DIR_SYNC_FAIL.store(true, Ordering::SeqCst);
        push_all(&e, 101, 400);
        DIR_SYNC_FAIL.store(false, Ordering::SeqCst);
        settle(&e);
        let (d, phys) = (diag(&e), p_wal(&root));
        println!(
            "sync_dir en échec : released {} -> {} pending {} -> {} preuves {} -> {}",
            before.released_bytes,
            d.released_bytes,
            before.pending_sync_bytes,
            d.pending_sync_bytes,
            before.sync_proof_count,
            d.sync_proof_count
        );
        assert_eq!(
            d.released_bytes, before.released_bytes,
            "aucune restitution sans preuve"
        );
        assert_eq!(d.sync_proof_count, before.sync_proof_count);
        assert!(d.used >= phys);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// T20-C1b-V3 (measurement): pending credits over an extended campaign, depending on the snapshot cadence.
/// `cargo test ... v3 -- --ignored --nocapture`
#[test]
#[ignore]
fn v3_pending_sync_bytes_long_campaign() {
    for snap in [2000u64, 10000, 40000] {
        let _g = EnvGuard;
        std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "65536");
        std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "65536");
        std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1");
        {
            let root = dir("v3");
            let e = start(&root, Durability::Balanced, 1 << 40, snap);
            let (mut max_pending, mut max_age) = (0u64, 0u64);
            for chunk in 0..10u128 {
                push_all(&e, chunk * 10_000 + 1, (chunk + 1) * 10_000);
                let d = diag(&e);
                max_pending = max_pending.max(d.pending_sync_bytes);
                max_age = max_age.max(d.oldest_pending_sync_age_us);
            }
            settle(&e);
            let (d, phys) = (diag(&e), p_wal(&root));
            println!(
                "snapshot/{snap}: 100k Push, P_WAL {phys} used {} released {} pending {} (max {max_pending}) âge max {} ms, preuves {}",
                d.used, d.released_bytes, d.pending_sync_bytes, max_age / 1000, d.sync_proof_count
            );
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        }
    }
}
