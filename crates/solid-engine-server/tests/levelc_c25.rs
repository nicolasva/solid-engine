//! Level C — C-2.5, confirmation phase (no engine fix): witnesses E-3, E-4, ENOSPC/EIO.
//! `cargo test -p solid-engine-server --features levelc-fault,snapshot-fault-injection --test levelc_c25 -- --test-threads=1 --nocapture`
//! Oracles: client responses, actual WAL file sizes, controller counters (secondary).
use solid_engine_core::capacity::{push_cost, CapacityController, Credit};
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_server::engine::fault;
use solid_engine_server::Engine;
use solid_engine_storage::levelc::{self, Kind, Op, Phase, Rule};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::Duration;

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

fn start(root: &Path, cap: u64, mode: Durability) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = 2;
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 20;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
}

const KEYS: [&str; 6] = [
    "SOLID_ENGINE_WAL_ROTATE_BYTES",
    "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
    "SOLID_ENGINE_WAL_CAPACITY_RELEASE",
    "SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC",
    "SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT",
    "SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD",
];
struct EnvGuard;
impl Drop for EnvGuard {
    fn drop(&mut self) {
        for k in KEYS {
            std::env::remove_var(k);
        }
        fault::PANIC_AT_APPEND.store(usize::MAX, SeqCst);
        levelc::reset();
    }
}
fn set_env(pressure: bool) {
    for (k, v) in [
        ("ROTATE_BYTES", "400"),
        ("SEGMENT_HARD_BYTES", "400"),
        ("CAPACITY_RELEASE", "1"),
        ("CAPACITY_EXPLICIT_SYNC", "1"),
    ] {
        std::env::set_var(format!("SOLID_ENGINE_WAL_{k}"), v);
    }
    if pressure {
        std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT", "1");
        std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD", "1");
    }
}

fn wal_bytes(dir: &Path) -> u64 {
    fn walk(p: &Path, acc: &mut u64) {
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let q = e.path();
                if q.is_dir() {
                    walk(&q, acc);
                } else if e.file_name().to_string_lossy().starts_with("wal-") {
                    *acc += e.metadata().map(|m| m.len()).unwrap_or(0);
                }
            }
        }
    }
    let mut a = 0;
    walk(dir, &mut a);
    a
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-c25-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn sleep(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

/// E-3: shard B's writer dies while B holds pending; is a refusal on A judged "recoverable"?
fn e3(pressure: bool) {
    let _g = EnvGuard;
    set_env(pressure);
    let root = dir(&format!("e3-{pressure}"));
    let probe = start(&root, u64::MAX / 2, Durability::Strict);
    let init = probe.capacity_diag().unwrap().initial;
    probe.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    let e = start(&root, init + 95 * 3000, Durability::Strict);
    let mut id = 1u128;
    let mut seen = false;
    for _ in 0..2000 {
        let _ = e.push(req(id, 1));
        id += 1;
        sleep(12);
        if e.capacity_pending_by_shard()
            .iter()
            .any(|(s, b)| *s == 1 && *b > 0)
        {
            seen = true;
            break;
        }
    }
    sleep(400);
    assert!(seen, "B doit détenir du pending");
    // Precondition of the snapshot under pressure: A must carry a new record (otherwise `pressure_no_new_records`).
    assert!(e.push(req(id, 0)).is_ok());
    id += 1;
    sleep(400);
    let p0 = e.capacity_pending_by_shard();
    let d0 = e.capacity_diag().unwrap();
    println!(
        "E3[p={pressure}] avant mort : pending {p0:?} used {} released {} frozen {}",
        d0.used, d0.released_bytes, d0.frozen_margin
    );

    // 1. Effective death of B's writer: the next append panics; afterwards every Push on B fails.
    fault::PANIC_AT_APPEND.store(1, SeqCst);
    let kill = e.push(req(id, 1));
    id += 1;
    sleep(500);
    fault::PANIC_AT_APPEND.store(usize::MAX, SeqCst);
    let after_kill = e.push(req(id, 1));
    id += 1;
    println!(
        "E3 mort : push déclencheur = {:?} ; push suivant sur B = {:?}",
        kill.as_ref().map(|_| ()).map_err(|x| x.message.clone()),
        after_kill
            .as_ref()
            .map(|_| ())
            .map_err(|x| x.message.clone())
    );
    let b_dead = after_kill.is_err();
    let p1 = e.capacity_pending_by_shard();
    let d1 = e.capacity_diag().unwrap();
    println!(
        "E3 pending résiduel : {p1:?} used {} released {} frozen {}",
        d1.used, d1.released_bytes, d1.frozen_margin
    );

    // 2. Refusal on A whose deficit is only covered by B's pending (dead writer).
    let free = d1.limit - d1.used;
    let big = (free + 300 - push_cost(0)) as usize;
    let mut r = req(id, 0);
    r.payload = vec![1; big];
    let mut refused = 0;
    for _ in 0..8 {
        if e.push(r.clone()).is_err() {
            refused += 1;
        }
        r.job_id += 1;
        sleep(150);
    }
    sleep(500);
    let p2 = e.capacity_pending_by_shard();
    let d2 = e.capacity_diag().unwrap();
    println!(
        "E3 après 8 refus sur A : refusés {refused}/8 pending {p2:?} used {} released {} (Δ {}) frozen {}",
        d2.used, d2.released_bytes, d2.released_bytes as i64 - d1.released_bytes as i64, d2.frozen_margin
    );
    println!(
        "E3 compteurs : with_pending {} recoverable {} still_exhausted {} sync_req {} foreign {} send_fail {} backoff {} coalesced {} | pressure: snap_req {} plans {} insufficient {} token {} no_new {}",
        d2.refused_with_pending, d2.refused_recoverable_by_sync, d2.refused_still_exhausted_after_sync, d2.explicit_sync_requests, d2.sync_requests_foreign,
        d2.explicit_send_failures, d2.sync_backoff_skips, d2.sync_coalesced, d2.capacity_snapshot_requests, d2.pressure_plans_started, d2.pressure_insufficient, d2.pressure_token, d2.pressure_no_new_records
    );
    // 3. Healthy shard: is a small Push on A admitted if free capacity exists?
    let small = e.push(req(id + 100, 0));
    println!(
        "E3 shard sain A : push petit = {:?} (libre {})",
        small.as_ref().map(|_| ()).map_err(|x| x.message.clone()),
        d2.limit - d2.used
    );
    // Conservation invariants (must hold no matter what)
    assert!(b_dead, "le writer de B doit être mort (fail-stop)");
    assert_eq!(
        refused, 8,
        "le déficit n'est couvert par aucune ressource libérable : refus attendus"
    );
    assert!(
        d2.released_bytes <= d1.released_bytes,
        "aucune restitution après la mort du writer (rien ne l'a prouvée)"
    );
    assert_eq!(
        (
            d2.double_release_rejected,
            d2.illegal_transition,
            d2.release_rejected
        ),
        (0, 0, 0)
    );
    assert!(
        p2.iter().any(|(s, b)| *s == 1 && *b > 0),
        "C-1 : le pending de B reste conservé comptablement"
    );
    assert_eq!(
        d2.used, d1.used,
        "used conservé : aucune restitution, aucun remboursement"
    );
    assert_eq!(
        d2.refused_recoverable_by_sync, 0,
        "C-1 : le pending d'un shard terminal n'est plus une promesse de récupération"
    );
    assert_eq!(
        d2.explicit_send_failures, 0,
        "C-1 : aucun donneur terminal sollicité"
    );
    assert!(
        d2.refused_dead_pending >= 8,
        "C-1 : exclusion observée sur chaque refus"
    );
    let decided = d2.pressure_insufficient
        + d2.pressure_token_acquired
        + d2.pressure_plans_started
        + d2.capacity_snapshot_requests
        + d2.pressure_coalesced;
    println!(
        "E3 évaluation pression : décisions {decided} no_new {} insuffisant {} donor_terminal {}",
        d2.pressure_no_new_records, d2.pressure_insufficient, d2.pressure_donor_terminal
    );
    if pressure {
        assert_eq!(
            d2.pressure_no_new_records, 0,
            "précondition 'record neuf' satisfaite par le Push sur A"
        );
        assert!(decided >= 1, "C-1 : le mécanisme de pression est évalué (n'est plus court-circuité par le pending terminal)");
        assert_eq!(
            d2.pressure_donor_terminal, 0,
            "aucun donneur terminal retenu"
        );
    } else {
        assert_eq!(
            decided + d2.pressure_no_new_records,
            0,
            "sans pression : aucune évaluation"
        );
    }
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn e3_dead_writer_pending_without_pressure() {
    e3(false);
}

#[test]
fn e3_dead_writer_pending_with_pressure() {
    e3(true);
}

/// E-4: credit (tickets) lost before `flush`/`take_credit` vs credit destroyed after `take_credit`.
#[test]
fn e4_tickets_dropped_before_flush_vs_credit_dropped() {
    let ctl = CapacityController::new(1 << 20);
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    let cfg = Arc::new(cfg);
    let cost = push_cost(32);

    // (a) 3 Pushes admitted, shard destroyed before any take_credit.
    let mut s = Shard::new(0, cfg.clone());
    s.set_logging(true);
    s.set_capacity(Some(ctl.clone()));
    for i in 1..=3u128 {
        s.push(
            PushRequest {
                job_id: i,
                channel_id: 1,
                priority: 0,
                max_attempts: 0,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1; 32],
            },
            1,
        )
        .unwrap();
    }
    let a0 = ctl.diag();
    drop(s);
    let a1 = ctl.diag();
    println!("E4(a) avant drop shard : used {} frozen {} ; après : used {} frozen {} refunded {} released {}", a0.used, a0.frozen_margin, a1.used, a1.frozen_margin, a1.refunded_margin, a1.released_bytes);
    assert_eq!(a0.used, 3 * cost);
    assert_eq!(
        (
            a1.used,
            a1.frozen_margin,
            a1.refunded_margin,
            a1.released_bytes
        ),
        (3 * cost, 3 * 8, 0, 0),
        "C-2 : gel enregistré une fois par ticket abandonné"
    );

    // (b) 2 Pushes admitted, take_credit, credit destroyed without confirm.
    let mut s = Shard::new(0, cfg.clone());
    s.set_logging(true);
    s.set_capacity(Some(ctl.clone()));
    for i in 10..=11u128 {
        s.push(
            PushRequest {
                job_id: i,
                channel_id: 1,
                priority: 0,
                max_attempts: 0,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1; 32],
            },
            1,
        )
        .unwrap();
    }
    let _ = s.take_log();
    let c: Credit = s.take_credit().unwrap();
    drop(c);
    let b1 = ctl.diag();
    println!(
        "E4(b) crédit détruit : used {} frozen {} refunded {}",
        b1.used, b1.frozen_margin, b1.refunded_margin
    );
    assert_eq!(
        b1.used,
        5 * cost,
        "used conservé (aucune restitution depuis Drop)"
    );
    assert_eq!(
        b1.frozen_margin,
        (3 + 2) * 8,
        "(a) 3 tickets + (b) 2 du crédit : chacun une seule fois, sans double comptage"
    );
    assert_eq!(b1.refunded_margin, 0);

    // (c) nominal path: credit confirmed then shard destroyed; (d) destruction after legitimate transfer.
    let mut s = Shard::new(0, cfg.clone());
    s.set_logging(true);
    s.set_capacity(Some(ctl.clone()));
    s.push(
        PushRequest {
            job_id: 20,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1; 32],
        },
        1,
    )
    .unwrap();
    let _ = s.take_log();
    s.take_credit().unwrap().confirm(false);
    drop(s);
    let c1 = ctl.diag();
    assert_eq!(
        c1.frozen_margin, b1.frozen_margin,
        "chemin nominal avec confirm : aucun gel supplémentaire"
    );
    assert_eq!(
        c1.used,
        b1.used + cost - 8,
        "confirm rembourse la marge de rotation non consommée (8 o)"
    );
    assert_eq!(c1.refunded_margin, 8);
    assert_eq!(c1.released_bytes, 0);
    // Capacity decision: `frozen` does not take part in admission (same `used` ⇒ same decision).
    let ctl2 = CapacityController::new(5 * cost);
    assert!(!ctl2.try_reserve(5 * 100));
}

/// Injected ENOSPC / EIO (without real disk exhaustion): no restitution, healthy shard isolation, no reopening.
fn io_case(kind: Kind, phase: Phase, mode: Durability) {
    let _g = EnvGuard;
    set_env(false);
    let name = format!("io-{kind:?}-{phase:?}-{mode:?}").replace(['(', ')'], "");
    let root = dir(&name);
    levelc::reset();
    let e = start(&root, 1 << 30, mode);
    for i in 1..=6u128 {
        e.push(req(i, 1)).unwrap();
        e.push(req(100 + i, 0)).unwrap();
    }
    sleep(300);
    let d0 = e.capacity_diag().unwrap();
    let w0 = wal_bytes(&root);
    levelc::arm(Rule::new(1, Op::Append, 1, kind, phase));
    let mut results = vec![];
    for i in 20..26u128 {
        results.push(e.push(req(i, 1)).map(|_| ()).map_err(|x| x.message));
        sleep(20);
    }
    sleep(400);
    let fired = levelc::fired(1, Op::Append);
    let d1 = e.capacity_diag().unwrap();
    let w1 = wal_bytes(&root);
    let a_ok = e.push(req(500, 0)).is_ok();
    let b_again = e.push(req(501, 1)).is_ok();
    sleep(300);
    let d2 = e.capacity_diag().unwrap();
    println!(
        "IO {name} : fired {fired} réponses B {:?} | WAL disque {w0}->{w1} | used {}->{}->{} released {}->{}->{} refunded {}->{} frozen {}->{} | A admis {a_ok} B réadmis {b_again}",
        results.iter().map(|r| if r.is_ok() { "ok".into() } else { r.clone().unwrap_err() }).collect::<Vec<String>>(),
        d0.used, d1.used, d2.used, d0.released_bytes, d1.released_bytes, d2.released_bytes, d0.refunded_margin, d2.refunded_margin, d0.frozen_margin, d2.frozen_margin
    );
    assert!(fired, "l'injection doit avoir été exécutée");
    assert!(
        d2.refunded_margin <= d0.refunded_margin + 6 * 8,
        "aucun remboursement de marge au-delà des admissions"
    );
    assert!(a_ok, "le shard sain A reste admis");
    assert!(!b_again, "aucune réouverture automatique de B");
    assert_eq!(
        (
            d2.double_release_rejected,
            d2.illegal_transition,
            d2.release_rejected
        ),
        (0, 0, 0)
    );
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn io_enospc_before_strict() {
    io_case(Kind::Enospc, Phase::Before, Durability::Strict);
}
#[test]
fn io_enospc_partial_strict() {
    io_case(Kind::Enospc, Phase::Partial(40), Durability::Strict);
}
#[test]
fn io_enospc_afterfull_strict() {
    io_case(Kind::Enospc, Phase::AfterFull, Durability::Strict);
}
#[test]
fn io_eio_before_strict() {
    io_case(Kind::Eio, Phase::Before, Durability::Strict);
}
#[test]
fn io_eio_partial_strict() {
    io_case(Kind::Eio, Phase::Partial(40), Durability::Strict);
}
#[test]
fn io_eio_afterfull_strict() {
    io_case(Kind::Eio, Phase::AfterFull, Durability::Strict);
}

/// Reconstruction at restart: `used` restarts from the real segment bytes (oracle: file sizes), the
/// freezes and pending of the previous incarnation disappear with it.
fn restart_case(fail: bool) {
    let _g = EnvGuard;
    set_env(false);
    let root = dir(&format!("restart-{fail}"));
    levelc::reset();
    let e = start(&root, 1 << 30, Durability::Strict);
    for i in 1..=30u128 {
        e.push(req(i, (i % 2) as usize)).unwrap();
    }
    if fail {
        levelc::arm(Rule::new(1, Op::Append, 1, Kind::Eio, Phase::AfterFull));
        for i in 100..103u128 {
            let _ = e.push(req(i, 1));
        }
        sleep(300);
    }
    sleep(300);
    let before = e.capacity_diag().unwrap();
    e.shutdown();
    drop(e);
    levelc::reset();
    let disk = wal_bytes(&root);
    let e2 = start(&root, 1 << 30, Durability::Strict);
    sleep(300);
    let d = e2.capacity_diag().unwrap();
    println!(
        "RESTART fail={fail} : avant used {} frozen {} pending {} | disque {disk} | après initial {} used {} frozen {} pending {} released {}",
        before.used, before.frozen_margin, before.pending_sync_bytes, d.initial, d.used, d.frozen_margin, d.pending_sync_bytes, d.released_bytes
    );
    assert_eq!(d.initial, disk, "initial = octets réels des segments");
    assert_eq!(
        (d.frozen_margin, d.pending_sync_bytes, d.released_bytes),
        (0, 0, 0)
    );
    assert!(
        d.used >= disk,
        "used ne descend pas sous les octets présents"
    );
    e2.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn restart_rebuild_nominal() {
    restart_case(false);
}
#[test]
fn restart_rebuild_after_eio_afterfull() {
    restart_case(true);
}
