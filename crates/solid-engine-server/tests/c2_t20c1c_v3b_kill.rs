//! C1c-V3-B: real SIGKILLs of the global K=1 cycle (2 shards: A refused, B donor). `#[ignore]`: driven by an external script
//! that kills the process (SIGKILL) when the deterministic stop point is reached, then relaunches `recover`.
//! `V3BK_SCEN` = k1..k6 | recover; `V3BK_DIR`, `V3BK_MARK`, `V3BK_CAP`.
//! K1 token acquired, `Wanted` not published | K2 `Wanted` published, B blocked (wake-up not processed) | K3 `InFlight` snapshot (.tmp written, before `sync_all`)
//! K4 snapshot renamed, `sync_dir` not confirmed (boundary 9) | K5 snapshot durable + rotation, before deletion (boundary 10) | K6 credits returned, before re-admission.
use solid_engine_core::capacity::{push_cost, PUBLISH_HELD, PUBLISH_HOLD};
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::wal_observer::files;
use solid_engine_server::Engine;
use solid_engine_storage::{SNAPSHOT_HELD, SNAPSHOT_HOLD_AT};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn ev(k: &str) -> String {
    std::env::var(k).unwrap_or_default()
}
fn pk_for(shard: usize) -> Vec<u8> {
    (0..=255u8)
        .map(|n| vec![n])
        .find(|k| shard_for(1, k, 2) == shard)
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
fn start(root: &Path, cap: u64) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = 2;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
}
fn setenv() {
    for (k, v) in [
        ("SOLID_ENGINE_WAL_ROTATE_BYTES", "400"),
        ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "400"),
        ("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1"),
        ("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC", "1"),
        ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT", "1"),
        ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD", "1"),
    ] {
        std::env::set_var(k, v);
    }
}
fn phys(root: &Path) -> u64 {
    (0..2)
        .map(|s| {
            files(&root.join(format!("shard-{s}")))
                .iter()
                .filter(|(n, _)| n.starts_with("wal-"))
                .map(|(_, l)| *l)
                .sum::<u64>()
        })
        .sum()
}
fn jobs(e: &Engine) -> u64 {
    e.stats(Some(1))
        .map(|s| s.ready + s.claimed + s.scheduled)
        .unwrap_or(0)
}
fn wait(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed().as_secs() < secs, "délai dépassé : {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
#[ignore]
fn v3bk_run() {
    setenv();
    let root = PathBuf::from(ev("V3BK_DIR"));
    match ev("V3BK_SCEN").as_str() {
        s @ ("k1" | "k2" | "k3" | "k4" | "k5" | "k6") => {
            let _ = std::fs::remove_dir_all(&root);
            let probe = start(&root, u64::MAX / 2);
            let init = probe.capacity_diag().unwrap().initial;
            probe.shutdown();
            let _ = std::fs::remove_dir_all(&root);
            let cap = init + 40 * push_cost(32);
            let e = start(&root, cap);
            assert!(e.capacity_pressure_active());
            for i in 0..30u128 {
                e.push(req(i + 1, 1, 32)).expect("B admis");
            }
            std::thread::sleep(Duration::from_millis(700)); // stable writer
            let d0 = e.capacity_diag().unwrap();
            let phys_before = phys(&root);
            let jobs_before = jobs(&e); // `stats` queries the shard threads, blocked in K1/K2
            let big = (d0.limit - d0.used + 200 - push_cost(0)) as usize;
            let gate = (s == "k2").then(|| e.stall_shard(1));
            if let Some(g) = &gate {
                g.wait_started();
            }
            match s {
                "k1" => PUBLISH_HOLD.store(true, SeqCst),
                "k3" => SNAPSHOT_HOLD_AT.store(2, SeqCst),
                "k4" => SNAPSHOT_HOLD_AT.store(9, SeqCst),
                "k5" => SNAPSHOT_HOLD_AT.store(10, SeqCst),
                _ => {}
            }
            let ea = e.clone();
            let push = std::thread::spawn(move || ea.push(req(1000, 0, big)).is_err());
            match s {
                "k1" => wait("K1 jeton acquis", 20, || PUBLISH_HELD.load(SeqCst)),
                "k2" => wait("K2 Wanted publié et réveil posté", 20, || {
                    let d = e.capacity_diag().unwrap();
                    d.pressure_token != 0 && d.pressure_wake_sent + d.pressure_wake_full >= 1
                }),
                "k3" | "k4" | "k5" => wait("snapshot de B à la frontière", 20, || {
                    SNAPSHOT_HELD.load(SeqCst)
                }),
                _ => wait("K6 crédits restitués", 20, || {
                    e.capacity_diag().unwrap().released_bytes > 0
                }),
            }
            if s == "k6" {
                assert!(push.join().unwrap(), "le Push de A est refusé");
            }
            std::thread::sleep(Duration::from_millis(150));
            let d = e.capacity_diag().unwrap();
            let mark = format!(
                "scen={s} cap={cap} acked_a=0 acked_b=30 big={big} token={} acquired={} released_tok={} wake_sent={} wake_full={} snapshots={} released={} phys_before={phys_before} phys={} jobs={}",
                d.pressure_token, d.pressure_token_acquired, d.pressure_token_released, d.pressure_wake_sent, d.pressure_wake_full,
                d.capacity_snapshots_completed, d.released_bytes, phys(&root), jobs_before
            );
            std::fs::write(ev("V3BK_MARK"), &mark).unwrap();
            println!("V3BK MARK {mark}");
            loop {
                std::thread::sleep(Duration::from_secs(1));
            }
        }
        "recover" => {
            let cap: u64 = ev("V3BK_CAP").parse().unwrap();
            let p = phys(&root);
            let e = start(&root, cap);
            let d = e.capacity_diag().unwrap();
            let p_open = phys(&root);
            println!(
                "V3BK RECOVERED jobs={} phys={p} phys_open={p_open} initial={} used={} released={} pending={} token={} anomalies={} stale={}",
                jobs(&e), d.initial, d.used, d.released_bytes, d.pending_sync_bytes, d.pressure_token,
                d.release_rejected + d.double_release_rejected + d.illegal_transition, d.stale_proof
            );
            let mut id = 9_000_000u128;
            let small = (0..4)
                .filter(|_| {
                    id += 1;
                    e.push(req(id, 0, 32)).is_ok()
                })
                .count();
            let big: usize = ev("V3BK_BIG").parse().unwrap();
            let t = Instant::now();
            let try_big = |id: &mut u128, secs: u64| {
                let t = Instant::now();
                while t.elapsed() < Duration::from_secs(secs) {
                    *id += 1;
                    if e.push(req(*id, 0, big)).is_ok() {
                        return true;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                false
            };
            // (a) resume without any new write on the donor; (b) after a single fresh record on B.
            let mut big_ok = try_big(&mut id, 3);
            let big_ok_without_new_record = big_ok;
            if !big_ok {
                id += 1;
                let _ = e.push(req(id, 1, 8));
                big_ok = try_big(&mut id, 10);
            }
            std::thread::sleep(Duration::from_millis(500));
            let d = e.capacity_diag().unwrap();
            println!(
                "V3BK AFTER small_ok={small} big_ok={big_ok} big_ok_a={big_ok_without_new_record} insufficient={} no_new={} foreign={} big_after_ms={} snapshots={} released={} token={} acquired={} tok_released={} anomalies={} stale={} double={}",
                d.pressure_insufficient, d.pressure_no_new_records, d.pressure_foreign_requests, t.elapsed().as_millis(), d.capacity_snapshots_completed, d.released_bytes, d.pressure_token, d.pressure_token_acquired,
                d.pressure_token_released, d.release_rejected + d.double_release_rejected + d.illegal_transition, d.stale_proof, d.double_release_rejected
            );
            e.shutdown();
        }
        _ => panic!("scénario inconnu"),
    }
}
