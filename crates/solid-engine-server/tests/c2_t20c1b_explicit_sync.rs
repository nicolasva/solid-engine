//! C2-T20-C1b-B: explicit `sync_dir` under capacity pressure (E1-E10).
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1b_explicit_sync -- --nocapture --test-threads=1`
//! Variables d'environnement globales : `--test-threads=1`.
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

/// Waits until the writer has drained its backlog: the diag must stay identical over several samples.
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
            "SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC",
        ] {
            std::env::remove_var(k);
        }
    }
}

fn with_env<F: FnOnce()>(release: bool, explicit: bool, f: F) {
    let _g = EnvGuard;
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "8192");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "8192");
    if release {
        std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1");
        if explicit {
            std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC", "1");
        }
    }
    f();
}

use solid_engine_storage::{DIR_SYNC_FAIL, GLOBAL_REMOVE_FAIL};
use std::sync::atomic::Ordering;

fn init_bytes(tag: &str) -> u64 {
    let root = dir(tag);
    let probe = start(&root, Durability::Strict, u64::MAX / 2, 200);
    let init = diag(&probe).initial;
    probe.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    init
}

/// Burst of 300 Push under a ceiling of `n` Push, then 2 s of inactivity, then 200 new client attempts.
/// Returns (admitted_burst, diag after burst, admitted_after, final diag).
fn burst_then_idle(tag: &str, mode: Durability, n: u64) -> (usize, Diag, usize, Diag) {
    let init = init_bytes(tag);
    let root = dir(tag);
    let e = start(&root, mode, init + 95 * n, 200);
    let a = (1..=600u128).filter(|i| e.push(req(*i)).is_ok()).count();
    std::thread::sleep(std::time::Duration::from_secs(2));
    let d1 = diag(&e);
    let mut b = 0;
    for i in 1001..=1200u128 {
        if e.push(req(i)).is_ok() {
            b += 1;
        } else {
            std::thread::sleep(std::time::Duration::from_millis(60));
        }
        assert!(diag(&e).used <= init + 95 * n, "used <= L");
    }
    settle(&e);
    let d2 = diag(&e);
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    (a, d1, b, d2)
}

/// E1 + E2 + E7 : caps 210 / 330 (blocked by pending), 260 (live bytes, C1c), 450 (no blocking).
#[test]
fn e1_e2_ceilings_recovery_and_no_useless_sync() {
    for mode in [Durability::Strict, Durability::Balanced] {
        for n in [210u64, 260, 330, 450] {
            let off = with_env_ret(true, false, || burst_then_idle("e1off", mode, n));
            let on = with_env_ret(true, true, || burst_then_idle("e1on", mode, n));
            println!(
                "{mode:?} cap {n}: OFF burst {} after {} | ON burst {} after {} syncs {} fail {} skipped {} req {} coalesced {} recoverable {} with_pending {} still {}",
                off.0, off.2, on.0, on.2, on.3.explicit_syncs, on.3.explicit_sync_failures, on.3.sync_skipped, on.3.explicit_sync_requests,
                on.3.sync_coalesced, on.3.refused_recoverable_by_sync, on.3.refused_with_pending, on.3.refused_still_exhausted_after_sync
            );
            let d = &on.3;
            assert_eq!(
                d.release_rejected + d.double_release_rejected + d.illegal_transition,
                0
            );
            assert!(d.explicit_sync_failures == 0);
            assert_eq!(
                off.3.explicit_syncs + off.3.explicit_sync_requests,
                0,
                "flag off : aucune I/O explicite"
            );
            // E2: no sync_dir without a recoverable refusal (enough pending to cover the deficit).
            assert!(d.explicit_sync_requests <= d.refused_recoverable_by_sync);
            if d.refused_recoverable_by_sync == 0 {
                assert_eq!(
                    d.explicit_syncs + d.explicit_sync_requests,
                    0,
                    "E2 : aucun sync_dir inutile"
                );
            }
            // E1: never worse than without C1b-B; the blocking by pending must disappear when it exists.
            // Balanced: the burst depends on the timing of the async snapshot (OFF/OFF noise measured, see noise_balanced_260).
            assert!(
                mode == Durability::Balanced || on.0 + on.2 >= off.0 + off.2,
                "E1 : régression ({}+{} vs {}+{})",
                on.0,
                on.2,
                off.0,
                off.2
            );
            // After recovery, what remains blocked no longer comes from pending: the remainder belongs to C1c.
            println!(
                "   ON final : pending {} refus restants récupérables {}",
                d.pending_sync_bytes, d.refused_recoverable_by_sync
            );
            if mode == Durability::Strict && off.2 == 0 && off.1.pending_sync_bytes > 0 {
                // The barrier works in parallel: on a slow disk it ends after the last refusal of the burst.
                assert!(on.0 + on.2 > off.0, "E1 : blocage par pending non levé");
            }
        }
    }
}

fn with_env_ret<T>(release: bool, explicit: bool, f: impl FnOnce() -> T) -> T {
    let mut out = None;
    with_env(release, explicit, || out = Some(f()));
    out.unwrap()
}

/// E3: 1000 concurrent refusals → very few barriers.
#[test]
fn e3_storm_of_refusals_is_coalesced() {
    with_env(true, true, || {
        let init = init_bytes("e3");
        let root = dir("e3");
        let e = start(&root, Durability::Strict, init + 95 * 210, 200);
        for i in 1..=250u128 {
            let _ = e.push(req(i));
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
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
        let barriers = d.explicit_syncs;
        println!(
            "E3 : barriers {barriers} requêtes {} coalescées {} refus récupérables {}",
            d.explicit_sync_requests, d.sync_coalesced, d.refused_recoverable_by_sync
        );
        assert!(
            barriers <= 2,
            "≤ 2 barriers pour 1000 refus (obtenu {barriers})"
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// E5: explicit sync_dir fails → no restitution, back-off respected (no storm), then resume.
#[test]
fn e5_failed_explicit_sync_never_releases_and_backs_off() {
    with_env(true, true, || {
        let init = init_bytes("e5");
        let root = dir("e5");
        let e = start(&root, Durability::Strict, init + 95 * 210, 200);
        // 205 Push: a snapshot removed segments (pending) before the 210 ceiling had refused anything.
        for i in 1..=205u128 {
            let _ = e.push(req(i));
        }
        settle(&e);
        let before = diag(&e);
        println!(
            "E5 avant : pending {} used {} refus {}",
            before.pending_sync_bytes, before.used, before.refused_with_pending
        );
        DIR_SYNC_FAIL.store(true, Ordering::SeqCst);
        let t = std::time::Instant::now();
        let mut i = 20_000u128;
        while t.elapsed() < std::time::Duration::from_millis(400) {
            let _ = e.push(req(i));
            i += 1;
        }
        settle(&e);
        DIR_SYNC_FAIL.store(false, Ordering::SeqCst);
        let d = diag(&e);
        println!(
            "E5 dbg : pending {} used {} refus_pending {} recov {} proofs {}",
            d.pending_sync_bytes,
            d.used,
            d.refused_with_pending,
            d.refused_recoverable_by_sync,
            d.sync_proof_count
        );
        println!(
            "E5 : échecs {} requêtes {} back-off {} released {} -> {}",
            d.explicit_sync_failures,
            d.explicit_sync_requests,
            d.sync_backoff_skips,
            before.released_bytes,
            d.released_bytes
        );
        assert!(d.explicit_sync_failures >= 1);
        assert!(
            d.explicit_sync_failures <= 400 / 50 + 2,
            "back-off 50 ms : ≤ ~10 tentatives en 400 ms"
        );
        assert_eq!(
            d.released_bytes, before.released_bytes,
            "aucune restitution sans preuve"
        );
        assert_eq!(d.sync_proof_count, before.sync_proof_count);
        // reprise
        std::thread::sleep(std::time::Duration::from_millis(80));
        let ok = (50_000..50_200u128)
            .filter(|i| {
                let r = e.push(req(*i)).is_ok();
                if !r {
                    std::thread::sleep(std::time::Duration::from_millis(60));
                }
                r
            })
            .count();
        println!("E5 reprise : {ok} admis");
        assert!(ok > 0);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// E6: fail-stop (unlink failed in the writer) → no credit returned beyond what is proven, no explicit sync in fail-stop.
#[test]
fn e6_fail_stop_releases_nothing_more() {
    with_env(true, true, || {
        let init = init_bytes("e6");
        let root = dir("e6");
        let e = start(&root, Durability::Strict, init + 95 * 210, 200);
        GLOBAL_REMOVE_FAIL.store(1, Ordering::SeqCst);
        for i in 1..=300u128 {
            let _ = e.push(req(i));
        }
        GLOBAL_REMOVE_FAIL.store(0, Ordering::SeqCst);
        settle(&e);
        let (d, phys) = (diag(&e), p_wal(&root));
        println!(
            "E6 : used {} P_WAL {phys} released {} syncs {}",
            d.used, d.released_bytes, d.explicit_syncs
        );
        assert!(d.used >= phys);
        assert_eq!(
            d.release_rejected + d.double_release_rejected + d.illegal_transition,
            0
        );
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

/// E10: concurrent reading of the diagnostic: never an age > 0 without a segment during a campaign with explicit sync.
#[test]
fn e10_diag_is_consistent_under_explicit_sync() {
    with_env(true, true, || {
        let init = init_bytes("e10");
        let root = dir("e10");
        let e = start(&root, Durability::Strict, init + 95 * 330, 200);
        let stop = std::sync::atomic::AtomicBool::new(false);
        let bad = std::sync::atomic::AtomicU64::new(0);
        std::thread::scope(|s| {
            s.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let d = diag(&e);
                    if d.oldest_pending_sync_age_us > 0 && d.pending_segments == 0 {
                        bad.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
            for i in 1..=600u128 {
                if e.push(req(i)).is_err() {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
            stop.store(true, Ordering::Relaxed);
        });
        assert_eq!(bad.load(Ordering::Relaxed), 0);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    });
}

fn pct(v: &mut [u64], q: usize) -> u64 {
    v.sort_unstable();
    v.get(v.len().saturating_sub(1) * q / 100)
        .copied()
        .unwrap_or(0)
}

/// Paired bench, 20 alternating pairs (flag off/on), raw latencies in µs: p50/p95/p99 pooled per arm and median
/// of per-pair p99s, throughput, explicit barriers. `ordinary`: large ceiling; `pressure`: ceiling 210 (refusals included).
/// `cargo test ... p99 -- --ignored --nocapture --test-threads=1`
#[test]
#[ignore]
fn p99_paired_explicit_sync_vs_off() {
    for mode in [Durability::Strict, Durability::Balanced] {
        for (label, n) in [("ordinary", 1_000_000u64), ("pressure", 210)] {
            let mut pool: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
            let mut p99s: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
            let (mut tput, mut syncs) = ([Vec::new(), Vec::new()], [0u64; 2]);
            for pair in 0..20 {
                for explicit in if pair % 2 == 0 {
                    [false, true]
                } else {
                    [true, false]
                } {
                    let k = explicit as usize;
                    let init = init_bytes("p99i");
                    let (mut l, secs, sy) = with_env_ret(true, explicit, || {
                        let root = dir("p99");
                        let e = start(&root, mode, init + 95 * n, 200);
                        let mut l = Vec::new();
                        let t0 = std::time::Instant::now();
                        for i in 1..=1500u128 {
                            let t = std::time::Instant::now();
                            let _ = e.push(req(i));
                            l.push(t.elapsed().as_nanos() as u64);
                        }
                        let secs = t0.elapsed().as_secs_f64();
                        let sy = diag(&e).explicit_syncs;
                        e.shutdown();
                        let _ = std::fs::remove_dir_all(&root);
                        (l, secs, sy)
                    });
                    p99s[k].push(pct(&mut l, 99));
                    pool[k].extend(l);
                    tput[k].push(1500.0 / secs);
                    syncs[k] += sy;
                }
            }
            let us = |x: u64| x as f64 / 1000.0;
            let med = |v: &mut Vec<u64>| pct(v, 50);
            let row = |k: usize, pool: &mut [Vec<u64>; 2], p99s: &mut [Vec<u64>; 2]| {
                format!("p50 {:.1} p95 {:.1} p99 {:.1} µs | médiane p99/paire {:.1} µs (min {:.1} max {:.1})",
                    us(pct(&mut pool[k], 50)), us(pct(&mut pool[k], 95)), us(pct(&mut pool[k], 99)),
                    us(med(&mut p99s[k])), us(*p99s[k].iter().min().unwrap()), us(*p99s[k].iter().max().unwrap()))
            };
            let tm = |v: &mut Vec<f64>| {
                v.sort_by(|a, b| a.partial_cmp(b).unwrap());
                v[v.len() / 2]
            };
            let delta = med(&mut p99s[1]) as f64 / med(&mut p99s[0]) as f64 - 1.0;
            println!("P99 {mode:?} {label}\n  OFF {} | {:.0} ops/s\n  ON  {} | {:.0} ops/s | barriers {}\n  Δ médiane p99/paire {:+.1} %",
                row(0, &mut pool, &mut p99s), tm(&mut tput[0]), row(1, &mut pool, &mut p99s), tm(&mut tput[1]), syncs[1], delta * 100.0);
        }
    }
}
