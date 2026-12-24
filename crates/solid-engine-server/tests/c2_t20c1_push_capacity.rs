//! C2-T20-C1: experimental Push-only admission control (disabled by default). Does NOT guarantee a global WAL
//! ceiling: Claim/Ack/Nack/tick/recovery write without reservation (`uncovered` exposed).
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1_push_capacity -- --nocapture --test-threads=1`
//! Environment variables and `INJECT_IO_ERROR` are global: `--test-threads=1`.
mod full_disk;
use solid_engine_core::capacity::Diag;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::wal_observer::files;
use solid_engine_server::Engine;
use solid_engine_storage::INJECT_IO_ERROR;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

fn req(id: u128, payload: usize) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; payload],
    }
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-t20c1-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn start(root: &Path, mode: Durability, cap: Option<u64>) -> Arc<Engine> {
    try_start(root, mode, cap).unwrap()
}

fn try_start(
    root: &Path,
    mode: Durability,
    cap: Option<u64>,
) -> std::result::Result<Arc<Engine>, String> {
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, cap)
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

fn is_cap_refusal(e: &EngineError) -> bool {
    e.code == ErrorCode::Overloaded && e.to_string().contains("wal_capacity_exhausted")
}

/// Limit control: first measure `initial` with a very large controller, then target `initial + k`.
fn initial_bytes(tag: &str, mode: Durability) -> u64 {
    let root = dir(tag);
    let e = start(&root, mode, Some(u64::MAX / 2));
    let i = diag(&e).initial;
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    i
}

#[test]
fn c1_1_exact_cap_and_refusal_before_mutation() {
    for mode in [Durability::Strict, Durability::Balanced] {
        let init = initial_bytes("probe", mode);
        // The k-th Push is admitted if 95·(k-1) + 103 <= limit (margins of confirmed Pushes already returned).
        // Exact limit for the 2nd Push (198), then one byte short (197); the next Push is refused.
        for (limit, admitted) in [(init + 198, 2u128), (init + 197, 1)] {
            let root = dir("exact");
            let e = start(&root, mode, Some(limit));
            for id in 1..=admitted {
                e.push(req(id, 32)).unwrap();
                // Balanced: the cost is confirmed by the writer after the response; the margin stays held until then.
                let t = std::time::Instant::now();
                while diag(&e).u_push != 95 * id as u64 {
                    assert!(t.elapsed().as_secs() < 5, "confirmation attendue");
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
            let before = (p_wal(&root), diag(&e));
            let err = e.push(req(100, 32)).unwrap_err();
            assert!(is_cap_refusal(&err), "{mode:?} limite {limit} : {err}");
            assert!(e.get(100).is_err(), "aucun job créé par le Push refusé");
            let d = diag(&e);
            assert_eq!(d.refused, before.1.refused + 1);
            assert_eq!(d.used, before.1.used, "aucun crédit conservé pour le refus");
            assert_eq!(p_wal(&root), before.0, "aucun record WAL pour le refus");
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        }
    }
}

#[test]
fn c1_2_duplicate_reserves_nothing_and_pushmany_partial() {
    let init = initial_bytes("probe2", Durability::Strict);
    let root = dir("dup");
    let e = start(&root, Durability::Strict, Some(init + 206));
    e.push(req(1, 32)).unwrap();
    let u = diag(&e).used;
    assert!(e.push(req(1, 32)).unwrap().duplicate);
    assert_eq!(
        diag(&e).used,
        u,
        "un doublon ne réserve rien, même plafond presque atteint"
    );
    // PushMany: current contract = per-element result; 1 admitted (room for only one), the rest refused.
    let rs = e.push_many(vec![req(2, 32), req(3, 32), req(4, 32)]);
    let ok = rs.iter().filter(|r| r.is_ok()).count();
    let refused = rs
        .iter()
        .filter(|r| r.as_ref().is_err_and(is_cap_refusal))
        .count();
    assert_eq!((ok, refused), (1, 2), "{rs:?}");
    assert!(e.get(3).is_err() && e.get(4).is_err());
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn c1_3_batching_without_rotation_refunds_every_margin_once() {
    let root = dir("batch");
    let e = start(&root, Durability::Strict, Some(1 << 30));
    let init = diag(&e).initial;
    let rs = e.push_many((1..=3).map(|i| req(i, 32)).collect());
    assert!(rs.iter().all(|r| r.is_ok()));
    let d = diag(&e);
    assert_eq!(d.u_push, 3 * 95, "coût exact des 3 records, marges rendues");
    assert_eq!(
        (d.refunded_margin, d.rotation_consumed, d.frozen_margin),
        (24, 0, 0)
    );
    assert_eq!(p_wal(&root), init + 285);
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn c1_4_rotation_consumes_margin_and_premature_refund_would_fail() {
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "400");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "400");
    for mode in [Durability::Strict, Durability::Balanced] {
        let root = dir("rot");
        let e = start(&root, mode, Some(1 << 30));
        for i in 1..=30u128 {
            e.push(req(i, 32)).unwrap();
        }
        if mode == Durability::Balanced {
            std::thread::sleep(std::time::Duration::from_millis(300)); // confirmations of the asynchronous appends
        }
        let d = diag(&e);
        let phys = p_wal(&root);
        println!(
            "{mode:?} : used {} P_WAL {phys} rotations consommées {} marges rendues {}",
            d.used, d.rotation_consumed, d.refunded_margin
        );
        assert!(d.rotation_consumed >= 16, "des rotations ont eu lieu");
        // Push-only load: every byte written is funded, so coverage is exact.
        assert_eq!(d.used, phys, "{mode:?}");
        // Negative control: also returning the rotation margin (premature return) would leave physical bytes
        // without accounting coverage.
        assert!(
            d.used - d.rotation_consumed < phys,
            "une restitution prématurée de 8 o par rotation serait détectée"
        );
        assert_eq!(d.frozen_margin, 0);
        e.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }
    std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
    std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
}

#[test]
fn c1_5_write_error_freezes_without_refund_and_failstop_reserves_nothing() {
    let root = dir("fail");
    let e = start(&root, Durability::Strict, Some(1 << 30));
    e.push(req(1, 32)).unwrap();
    let ok = diag(&e);
    INJECT_IO_ERROR.store(true, Ordering::SeqCst);
    let err = e.push(req(2, 32)).unwrap_err();
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
    assert_eq!(err.code, ErrorCode::Internal, "{err}");
    let d = diag(&e);
    assert_eq!(
        d.used,
        ok.used + 103,
        "la réservation complète du Push perdu reste conservée"
    );
    assert_eq!(
        (d.frozen_margin, d.refunded_margin),
        (8, ok.refunded_margin),
        "marge gelée, jamais restituée"
    );
    // The writer reports the failure at the next flush: that Push is still executed then lost (same scenario B:
    // reservation kept, margin frozen). Then the shard is in fail-stop and refuses without reserving anything.
    let err = e.push(req(3, 32)).unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal, "{err}");
    let d3 = diag(&e);
    assert_eq!(
        (d3.used, d3.refunded_margin),
        (d.used + 103, d.refunded_margin)
    );
    let err = e.push(req(4, 32)).unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal, "{err}");
    assert_eq!(diag(&e), d3, "fail-stop : aucune nouvelle réservation");
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn c1_6_restart_counts_existing_bytes_and_never_truncates() {
    let root = dir("restart");
    let e = start(&root, Durability::Strict, Some(1 << 30));
    for i in 1..=5u128 {
        e.push(req(i, 32)).unwrap();
    }
    e.shutdown();
    let existing = p_wal(&root);
    let names_before = files(&root.join("shard-0"));
    // Ceiling below the bytes already present: all Pushes refused, nothing truncated or deleted.
    let e = start(&root, Durability::Strict, Some(existing - 1));
    let d = diag(&e);
    assert!(d.initial >= existing && d.used == d.initial);
    assert!(is_cap_refusal(&e.push(req(50, 32)).unwrap_err()));
    assert!(e.get(3).is_ok(), "les jobs existants restent lisibles");
    e.shutdown();
    assert_eq!(
        files(&root.join("shard-0"))
            .iter()
            .filter(|(n, _)| n.starts_with("wal-"))
            .count(),
        names_before
            .keys()
            .filter(|n| n.starts_with("wal-"))
            .count()
    );
    assert!(p_wal(&root) >= existing);
    // A ceiling just sufficient above the bytes present admits exactly one Push.
    let probe = start(&root, Durability::Strict, Some(u64::MAX / 2));
    let init = diag(&probe).initial;
    probe.shutdown();
    let e = start(&root, Durability::Strict, Some(init + 103));
    e.push(req(60, 32)).unwrap();
    assert!(is_cap_refusal(&e.push(req(61, 32)).unwrap_err()));
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn c1_7_disabled_and_memory_are_unchanged() {
    // Disabled: no controller; WAL identical to that of a very large active controller (no rotation).
    let (a, b) = (dir("off"), dir("on"));
    let off = start(&a, Durability::Strict, None);
    let on = start(&b, Durability::Strict, Some(1 << 30));
    assert!(off.capacity_diag().is_none());
    for i in 1..=10u128 {
        off.push(req(i, 32)).unwrap();
        on.push(req(i, 32)).unwrap();
    }
    off.shutdown();
    on.shutdown();
    assert_eq!(files(&a.join("shard-0")), files(&b.join("shard-0")));
    // Memory: no controller even when requested.
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    let m = Engine::start_with_capacity(cfg, Some(1)).unwrap();
    assert!(m.capacity_diag().is_none());
    m.push(req(1, 32)).unwrap();
    m.shutdown();
    let _ = (std::fs::remove_dir_all(&a), std::fs::remove_dir_all(&b));
}

#[test]
fn c1_8_unfunded_writes_are_exposed_as_uncovered() {
    let root = dir("unfunded");
    let e = start(&root, Durability::Strict, Some(1 << 30));
    for i in 1..=3u128 {
        e.push(req(i, 32)).unwrap();
    }
    assert_eq!(diag(&e).uncovered(p_wal(&root)), 0);
    assert!(e.try_claim(1, 60_000).unwrap().is_some());
    let d = diag(&e);
    // The Claim (60 B) is not funded: the uncovered part is exposed, never masked or refunded.
    assert_eq!(d.uncovered(p_wal(&root)), 60);
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

/// Network path (classic; with `SOLID_ENGINE_REACTORS=2` on Linux: reactor): same Overloaded refusal before
/// mutation, via `Server::start` and the activation environment variable.
#[test]
fn c1_9_network_path_refuses_overloaded() {
    use solid_engine_protocol::client::Client;
    use solid_engine_protocol::{Request, Response};
    let root = dir("net");
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = Durability::Strict;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_BYTES", "206"); // 8 (header) + 198: two 32 B Pushes
    let server = solid_engine_server::Server::start(cfg).unwrap();
    std::env::remove_var("SOLID_ENGINE_WAL_CAPACITY_BYTES");
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let mut outcomes = vec![];
    for id in 1..=3u128 {
        outcomes.push(
            c.call(&Request::PushJob(req(id, 32)))
                .map(|r| matches!(r, Response::Push(_))),
        );
    }
    println!("{outcomes:?}");
    assert!(matches!(outcomes[0], Ok(true)) && matches!(outcomes[1], Ok(true)));
    assert!(
        !matches!(outcomes[2], Ok(true)),
        "le 3e Push doit être refusé : {outcomes:?}"
    );
    assert_eq!(p_wal(&root), 8 + 190, "aucun record pour le Push refusé");
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

fn start_n(root: &Path, mode: Durability, shards: usize, cap: Option<u64>) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, cap).unwrap()
}

fn p_wal_all(root: &Path, shards: usize) -> u64 {
    (0..shards)
        .map(|i| {
            files(&root.join(format!("shard-{i}")))
                .iter()
                .filter(|(n, _)| n.starts_with("wal-"))
                .map(|(_, l)| *l)
                .sum::<u64>()
        })
        .sum()
}

/// Concurrency: a single controller for 4 shards, 12 producers released by a barrier, ceiling ~1/3 of the demand.
/// No over-admission (`used <= L` at every sampled instant), exact accounting at shutdown, refused ones without a job.
#[test]
fn c1_10_concurrent_shards_never_over_admit() {
    const SHARDS: usize = 4;
    const THREADS: u128 = 12;
    const PER: u128 = 150;
    let payload = |id: u128| 16 + (id * 37 % 400) as usize;
    for mode in [Durability::Strict, Durability::Balanced] {
        for round in 0..4 {
            let root = dir("conc");
            let init = initial_bytes_n("concp", mode, SHARDS);
            let offered: u64 = (1..=THREADS * PER).map(|id| 63 + payload(id) as u64).sum();
            let limit = init + offered / 3;
            let e = start_n(&root, mode, SHARDS, Some(limit));
            assert_eq!(diag(&e).initial, init);
            let barrier = Arc::new(std::sync::Barrier::new(THREADS as usize + 1));
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let max_used = {
                let (e, stop) = (e.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut m = 0;
                    while !stop.load(Ordering::Relaxed) {
                        m = m.max(diag(&e).used);
                    }
                    m
                })
            };
            let hs: Vec<_> = (0..THREADS)
                .map(|t| {
                    let (e, b) = (e.clone(), barrier.clone());
                    std::thread::spawn(move || {
                        b.wait();
                        let mut res = vec![];
                        for k in 0..PER {
                            let id = t * PER + k + 1;
                            let r = e.push(req(id, payload(id)));
                            if let Err(err) = &r {
                                assert!(is_cap_refusal(err), "{err}");
                            }
                            res.push((id, r.is_ok()));
                        }
                        res
                    })
                })
                .collect();
            barrier.wait();
            let results: Vec<(u128, bool)> =
                hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
            stop.store(true, Ordering::Relaxed);
            let max_used = max_used.join().unwrap();
            let admitted: Vec<u128> = results
                .iter()
                .filter(|(_, ok)| *ok)
                .map(|(i, _)| *i)
                .collect();
            let sum_admitted: u64 = admitted.iter().map(|i| 63 + payload(*i) as u64).sum();
            // Balanced: wait for confirmation of the asynchronous appends (margins returned).
            let t = std::time::Instant::now();
            while diag(&e).u_push != sum_admitted {
                assert!(
                    t.elapsed().as_secs() < 10,
                    "settle : {:?} vs {sum_admitted}",
                    diag(&e)
                );
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            let d = diag(&e);
            println!("{mode:?} #{round} : admis {}/{} refusés {} used {} / L {limit} (max échantillonné {max_used})", admitted.len(), results.len(), d.refused, d.used);
            assert!(max_used <= limit, "sur-admission : {max_used} > {limit}");
            assert!(d.used <= limit && !admitted.is_empty() && admitted.len() < results.len());
            assert_eq!(
                d.refused as usize,
                results.len() - admitted.len(),
                "chaque refus compté une fois"
            );
            assert_eq!((d.frozen_margin, d.rotation_consumed), (0, 0));
            assert_eq!(
                d.used,
                init + sum_admitted,
                "aucun crédit perdu ni dupliqué entre shards"
            );
            assert_eq!(
                p_wal_all(&root, SHARDS),
                d.used,
                "charge Push seule : WAL physique = used"
            );
            for (id, ok) in &results {
                assert_eq!(e.get(*id).is_ok(), *ok, "job {id} : créé ssi admis");
            }
            e.shutdown();
            let _ = std::fs::remove_dir_all(&root);
        }
    }
}

fn initial_bytes_n(tag: &str, mode: Durability, shards: usize) -> u64 {
    let root = dir(tag);
    let e = start_n(&root, mode, shards, Some(u64::MAX / 2));
    let i = diag(&e).initial;
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    i
}

fn free_bytes(dir: &Path) -> u64 {
    let o = std::process::Command::new("stat")
        .args(["-f", "-c", "%f %S"])
        .arg(dir)
        .output()
        .expect("stat");
    let v: Vec<u64> = String::from_utf8_lossy(&o.stdout)
        .split_whitespace()
        .map(|x| x.parse().unwrap())
        .collect();
    v[0] * v[1]
}

/// Real ENOSPC (disposable tmpfs, Linux) with C1 active: partial write, credits frozen without refund,
/// timeline of the fail-stop propagation, reconstruction at restart from the WAL actually present.
/// `docker run ... --tmpfs /small:rw,size=2m -e SE_ISO_SMALL=/small ... -- --ignored`
#[test]
#[ignore]
fn c1_11_enospc_partial_write_with_controller() {
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let root = small.join("t20c1");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let e = start(&root, Durability::Strict, Some(1 << 30));
    for i in 1..=5u128 {
        e.push(req(i, 100)).unwrap();
    }
    let free = free_bytes(&small);
    if free > 10_000 + 4096 {
        std::fs::write(
            small.join("ballast"),
            vec![0u8; ((free - 10_000) / 4096 * 4096) as usize],
        )
        .unwrap();
    }
    // Timeline: (index, result, used, refunded, frozen, p_wal) after each Push.
    let t0 = std::time::Instant::now();
    let mut log: Vec<(u128, &'static str, Diag, u64)> = vec![];
    let mut first_err: Option<usize> = None;
    for i in 100..400u128 {
        let r = e.push(req(i, 3000));
        let kind = match &r {
            Ok(_) => "ok",
            Err(x) if x.code == ErrorCode::Internal => "internal",
            Err(x) if is_cap_refusal(x) => "cap",
            Err(_) => "autre",
        };
        log.push((i, kind, diag(&e), p_wal(&root)));
        if kind == "internal" && first_err.is_none() {
            first_err = Some(log.len() - 1);
        }
        if first_err.is_some_and(|f| log.len() >= f + 5) {
            break;
        }
    }
    let f = first_err.expect("ENOSPC attendu");
    for (k, (i, kind, d, p)) in log.iter().enumerate().skip(f.saturating_sub(1)) {
        println!(
            "t+{:?} push {i}: {kind:<8} used {} refunded {} frozen {} P_WAL {p}",
            t0.elapsed(),
            d.used,
            d.refunded_margin,
            d.frozen_margin
        );
        let _ = k;
    }
    // No refund after the first error; used never decreased; conservative coverage.
    let at_err = log[f].2;
    for w in log.windows(2) {
        assert!(w[1].2.used >= w[0].2.used, "used ne baisse jamais");
    }
    for (_, kind, d, p) in log.iter().skip(f) {
        assert_eq!(
            d.refunded_margin, at_err.refunded_margin,
            "aucun remboursement après l'erreur ({kind})"
        );
        assert!(
            d.used >= *p,
            "Push-only : used couvre les octets écrits, partiels compris"
        );
    }
    assert_eq!(at_err.frozen_margin, 8, "le lot échoué gèle sa marge");
    // Propagation window: at most ONE Push is still executed after the error (the shard does not yet know
    // about the failure); then the fail-stop refuses without reserving. A later reservation would be a violation.
    let after: Vec<_> = log.iter().skip(f + 1).collect();
    let reserved_after: Vec<bool> = std::iter::once(&log[f])
        .chain(after.iter().copied())
        .collect::<Vec<_>>()
        .windows(2)
        .map(|w| w[1].2.used > w[0].2.used)
        .collect();
    println!("réservations après la 1re erreur : {reserved_after:?}");
    assert!(
        reserved_after.iter().filter(|r| **r).count() <= 1,
        "au plus une réservation dans la fenêtre de propagation"
    );
    assert!(
        reserved_after.iter().skip(1).all(|r| !*r),
        "fail-stop connu : aucune nouvelle réservation"
    );
    let last = log.last().unwrap();
    assert_eq!(last.2.refused, 0);
    let present = last.3;
    e.shutdown();
    let _ = std::fs::remove_file(small.join("ballast"));
    // Restart: reconstruction from the bytes actually present, no more frozen credit.
    let e = full_disk::start_after_full_disk(&root, 1, || {
        try_start(&root, Durability::Strict, Some(1 << 30))
    });
    let d = diag(&e);
    println!(
        "restart : initial {} (WAL présent avant {present}), gelé {}",
        d.initial, d.frozen_margin
    );
    // The incomplete record was removed before the recovery: we restart from the bytes actually present
    // after it, between the last durable state and what was on disk before the restart.
    assert!(
        d.initial <= present
            && d.initial >= log[f - 1].3
            && d.frozen_margin == 0
            && d.used == d.initial
    );
    assert_eq!(d.initial, p_wal(&root));
    assert!(e.get(1).is_ok());
    e.push(req(9_000, 100)).unwrap();
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}
