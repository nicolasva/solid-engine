//! C2-T20-B3: full passive reconciliation (WAL, lease obligations, physical maintenance) after crash,
//! recovery, snapshots and fail-stop. Engine unchanged: probes and tests only.
//! Global state (observer, `INJECT_IO_ERROR`, environment variables): `--test-threads=1`.
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20b3_full_reconciliation -- --nocapture --test-threads=1`
//! Rerun with `SOLID_ENGINE_SNAPSHOT_WORKER=1` for the worker path (read once per process).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::wal_observer::{self as obs, Full, LEASE_OBLIGATION};
use solid_engine_server::Server;
use solid_engine_storage::INJECT_IO_ERROR;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

type Cl = Client<std::net::TcpStream>;

fn push(id: u128, ch: u16, max_attempts: u32) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; 32],
    })
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-t20b3-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn start(root: &Path, shards: usize, snap_every: u64) -> Server {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = snap_every;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Server::start(cfg).unwrap()
}

fn sd(root: &Path, i: usize) -> PathBuf {
    root.join(format!("shard-{i}"))
}

fn begin() {
    obs::reset();
    obs::enable(true);
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
}

fn wait<F: Fn() -> bool>(what: &str, f: F) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < Duration::from_secs(15),
            "délai dépassé : {what}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn claim(c: &mut Cl, ch: u16, lease_ms: u32) -> Option<Reservation> {
    match c
        .call(&Request::ClaimNextJob {
            channel_id: ch,
            lease_ms,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::Claim(Some(j)) => Some(Reservation {
            job_id: j.job_id,
            reservation_id: j.reservation_id,
            fencing_token: j.fencing_token,
        }),
        _ => None,
    }
}

/// Wakes the shard loops (lease polling happens after each flush) via claims on empty queues.
fn poke(c: &mut Cl) {
    for ch in 900..940 {
        let _ = claim(c, ch, 1000);
    }
}

fn lease_heap_sum(shards: usize) -> u64 {
    (0..shards)
        .map(|i| obs::maintenance(i as u16).leases_now)
        .sum()
}

fn copy_dir(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let (s, d) = (e.path(), to.join(e.file_name()));
        if s.is_dir() {
            copy_dir(&s, &d);
        } else {
            std::fs::copy(&s, &d).unwrap();
        }
    }
}

fn fulls(root: &Path, shards: usize, claimed: Option<u64>) -> Vec<Full> {
    (0..shards)
        .map(|i| obs::reconcile_full(i as u16, &sd(root, i), claimed.filter(|_| shards == 1)))
        .collect()
}

fn show(tag: &str, fs: &[Full]) {
    for f in fs {
        println!(
            "{tag} s{} WAL {} o (comptabilisé {} durable, {} incertain, {} gelé) | snapshots {} o/{} | .tmp {} o/{} | physique total {} o | tas {} => obligation majorée {} o, exacte {:?} | divergences {:?}",
            f.wal.shard, f.wal_bytes, f.wal.physical, f.wal.uncertain, f.wal.frozen, f.snap_bytes, f.snap_files, f.tmp_bytes, f.tmp_files, f.physical_total, f.lease_heap, f.obligation_heap, f.obligation_exact, f.divergences
        );
    }
}

fn total_files(root: &Path, shards: usize) -> u64 {
    (0..shards)
        .map(|i| obs::files(&sd(root, i)).values().sum::<u64>())
        .sum()
}

/// Number of jobs still claimable (all Ready/Scheduled jobs back from recovery).
fn drain(c: &mut Cl, ch: u16) -> u64 {
    let mut n = 0;
    while claim(c, ch, 600_000).is_some() {
        n += 1;
    }
    n
}

#[test]
fn b3_1_nominal_restart_one_shard() {
    begin();
    let root = dir("nom");
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=200 {
        assert!(matches!(c.call(&push(i, 1, 3)).unwrap(), Response::Push(_)));
    }
    let mut held: Vec<_> = (0..30)
        .map(|_| claim(&mut c, 1, 600_000).unwrap())
        .collect();
    for r in held.drain(..10) {
        assert!(matches!(
            c.call(&Request::AckJob(r)).unwrap(),
            Response::Ack
        ));
    }
    wait("tas", || obs::maintenance(0).leases_now == 30);
    let a = fulls(&root, 1, Some(20));
    show("B3.1 avant", &a);
    assert!(a[0].divergences.is_empty());
    assert_eq!(
        (a[0].obligation_exact, a[0].obligation_heap),
        (Some(20 * LEASE_OBLIGATION), 30 * LEASE_OBLIGATION),
        "tas = majorant, exact connu"
    );
    drop(c);
    server.shutdown();
    let before = total_files(&root, 1);
    obs::reset();
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    poke(&mut c);
    std::thread::sleep(Duration::from_millis(400));
    let b = fulls(&root, 1, Some(0));
    show("B3.1 après", &b);
    assert!(b[0].divergences.is_empty());
    assert_eq!(
        b[0].wal.physical, b[0].wal.file_bytes,
        "comptabilité reconstruite = fichiers"
    );
    assert_eq!(
        b[0].physical_total - before,
        20 * 52,
        "20 Claimed expirés en Retry au redémarrage (I4), 10 acquittés sans coût"
    );
    // Recovery replays 30 claims into the heap and does not purge expired or acknowledged entries before their deadline:
    // the heap overestimates (30 entries) whereas the exact live obligation is 0.
    println!(
        "B3.1 tas après recovery {} entrées pour 0 lease vivante",
        b[0].lease_heap
    );
    assert!(
        b[0].lease_heap >= 20 && b[0].obligation_exact == Some(0),
        "surestimation à documenter, pas un état vivant"
    );
    assert_eq!(drain(&mut c, 1), 190, "aucun job perdu");
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b3_2_restart_four_shards() {
    begin();
    let root = dir("four");
    let server = start(&root, 4, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=280u128 {
        assert!(matches!(
            c.call(&push(i, (i % 7) as u16, 3)).unwrap(),
            Response::Push(_)
        ));
    }
    let mut held = vec![];
    'o: for _ in 0..40 {
        for ch in 0..7 {
            if let Some(r) = claim(&mut c, ch, 600_000) {
                held.push(r);
                if held.len() == 40 {
                    break 'o;
                }
            }
        }
    }
    assert_eq!(held.len(), 40);
    for r in held.drain(..10) {
        assert!(matches!(
            c.call(&Request::AckJob(r)).unwrap(),
            Response::Ack
        ));
    }
    wait("tas", || lease_heap_sum(4) >= 30);
    let a = fulls(&root, 4, None);
    show("B3.2 avant", &a);
    a.iter()
        .for_each(|f| assert!(f.divergences.is_empty(), "{:?}", f.divergences));
    drop(c);
    server.shutdown();
    let before: Vec<u64> = (0..4)
        .map(|i| obs::files(&sd(&root, i)).values().sum())
        .collect();
    obs::reset();
    let server = start(&root, 4, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    poke(&mut c);
    std::thread::sleep(Duration::from_millis(400));
    let b = fulls(&root, 4, None);
    show("B3.2 après", &b);
    let mut cost = 0;
    for (i, f) in b.iter().enumerate() {
        assert!(f.divergences.is_empty());
        assert_eq!(f.wal.physical, f.wal.file_bytes);
        let d = f.physical_total - before[i];
        assert_eq!(d % 52, 0, "s{i} : seulement des Retry de 52 o");
        cost += d;
    }
    assert_eq!(
        cost,
        30 * 52,
        "30 Claimed vivants au crash, répartis sur les shards"
    );
    let n: u64 = (0..7).map(|ch| drain(&mut c, ch)).sum();
    assert_eq!(n, 270);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b3_3_crash_image_with_claims_in_flight() {
    begin();
    let root = dir("crash");
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=100 {
        assert!(matches!(c.call(&push(i, 1, 3)).unwrap(), Response::Push(_)));
    }
    for _ in 0..25 {
        claim(&mut c, 1, 600_000).unwrap();
    }
    wait("tas", || lease_heap_sum(1) == 25);
    // Crash image: file copy while the server runs (Strict: everything acknowledged is durable).
    let img = dir("crash-img");
    copy_dir(&root, &img);
    let cold = obs::files(&sd(&img, 0)).values().sum::<u64>();
    drop(c);
    server.shutdown();
    obs::reset();
    let server = start(&img, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    poke(&mut c);
    std::thread::sleep(Duration::from_millis(400));
    let f = fulls(&img, 1, Some(0));
    show("B3.3 image", &f);
    assert!(f[0].divergences.is_empty());
    assert_eq!(f[0].wal.physical, f[0].wal.file_bytes);
    assert_eq!(f[0].physical_total - cold, 25 * 52);
    assert_eq!(drain(&mut c, 1), 100);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&img);
}

#[test]
fn b3_4_retry_and_dead_during_recovery() {
    begin();
    let root = dir("rd");
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=15 {
        assert!(matches!(c.call(&push(i, 1, 3)).unwrap(), Response::Push(_)));
    }
    for i in 101..=110 {
        assert!(matches!(c.call(&push(i, 2, 1)).unwrap(), Response::Push(_)));
    }
    while claim(&mut c, 1, 600_000).is_some() {}
    while claim(&mut c, 2, 600_000).is_some() {}
    wait("tas", || lease_heap_sum(1) == 25);
    drop(c);
    server.shutdown();
    let before = total_files(&root, 1);
    obs::reset();
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    poke(&mut c);
    std::thread::sleep(Duration::from_millis(400));
    let f = fulls(&root, 1, Some(0));
    show("B3.4", &f);
    let cost = f[0].physical_total - before;
    println!("B3.4 coût recovery {cost} o = 15 Retry x52 + 10 Dead x44 = {} ; crédit 25x60 = {} ; marge {}", 15 * 52 + 10 * 44, 25 * 60, 25 * 60 - cost);
    assert_eq!(cost, 15 * 52 + 10 * 44);
    assert!(cost <= 25 * LEASE_OBLIGATION);
    assert_eq!(f[0].wal.physical, f[0].wal.file_bytes);
    assert_eq!(drain(&mut c, 2), 0, "jobs Dead : non réclamables");
    assert_eq!(drain(&mut c, 1), 15);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

fn snapshot_campaign(tag: &str, retain: &str, expect_gens: u64) {
    begin();
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "6000");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "12000");
    std::env::set_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS", retain);
    let root = dir(tag);
    let server = start(&root, 1, 150);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=900 {
        assert!(matches!(c.call(&push(i, 1, 0)).unwrap(), Response::Push(_)));
    }
    wait("snapshots", || obs::maintenance(0).finish_ok >= 3);
    std::thread::sleep(Duration::from_millis(400));
    // Records after the last boundary: must remain necessary for replay.
    for i in 901..=940 {
        assert!(matches!(c.call(&push(i, 1, 0)).unwrap(), Response::Push(_)));
    }
    std::thread::sleep(Duration::from_millis(300));
    let f = fulls(&root, 1, None);
    show(tag, &f);
    let m = obs::maintenance(0);
    println!(
        "{tag} snapshots finis {} ; supprimés {} fichiers / {} o ; pic {} o ; état stable {} o",
        m.finish_ok,
        m.removed.len(),
        m.removed_bytes,
        m.peak_total,
        m.steady_total
    );
    assert!(f[0].divergences.is_empty(), "{:?}", f[0].divergences);
    assert_eq!(f[0].tmp_files, 0, "aucun .tmp résiduel après publication");
    assert_eq!(f[0].snap_files, expect_gens, "générations conservées");
    assert!(
        f[0].wal_bytes > 0 && f[0].physical_total > f[0].wal_bytes,
        "physique total distinct du WAL"
    );
    drop(c);
    server.shutdown();
    obs::reset();
    let server = start(&root, 1, 150);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    assert_eq!(
        drain(&mut c, 1),
        940,
        "snapshot + records postérieurs : aucun job perdu"
    );
    // The restart replays then relaunches a snapshot that removes segments after the rebase: the expectation accounts for it.
    std::thread::sleep(Duration::from_millis(600));
    let r = obs::reconcile_full(0, &sd(&root, 0), None);
    show(&format!("{tag} redémarré"), std::slice::from_ref(&r));
    assert!(r.divergences.is_empty(), "{:?}", r.divergences);
    server.shutdown();
    std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
    std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
    std::env::remove_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b3_5_snapshots_one_generation() {
    snapshot_campaign("B3.5", "1", 1);
}

#[test]
fn b3_6_snapshots_two_generations() {
    snapshot_campaign("B3.6", "2", 2);
}

#[test]
fn b3_7_torn_tail_is_refused_and_bytes_are_preserved() {
    begin();
    let root = dir("torn");
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=50 {
        assert!(matches!(c.call(&push(i, 1, 3)).unwrap(), Response::Push(_)));
    }
    for _ in 0..10 {
        claim(&mut c, 1, 600_000).unwrap();
    }
    wait("tas", || lease_heap_sum(1) == 10);
    drop(c);
    server.shutdown();
    // Partial write: the last record (the 10th claim) is truncated.
    let seg = {
        let mut v: Vec<_> = obs::files(&sd(&root, 0))
            .into_keys()
            .filter(|n| n.starts_with("wal-"))
            .collect();
        v.sort();
        sd(&root, 0).join(v.pop().unwrap())
    };
    let len = std::fs::metadata(&seg).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&seg)
        .unwrap()
        .set_len(len - 10)
        .unwrap();
    // Q-C10 option A: startup is refused and the tail bytes are kept.
    let bytes = std::fs::read(&seg).unwrap();
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    assert!(Server::start(cfg).is_err(), "queue incomplète acceptée");
    assert_eq!(
        std::fs::read(&seg).unwrap(),
        bytes,
        "octets modifiés par le refus"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn b3_8_published_snapshot_unlink_failure_keeps_residual_counted() {
    use solid_engine_core::shard::Shard;
    use solid_engine_storage::{recover_shard_at, set_remove_fail_nth};
    let root = dir("unl");
    std::fs::create_dir_all(&root).unwrap();
    let mut cfg = Config::default();
    cfg.jobs.retry.jitter = 0.0;
    let cfg = std::sync::Arc::new(cfg);
    let (mut sh, mut wal): (Shard, _) = recover_shard_at(&root, 0, cfg.clone(), 1_000_000).unwrap();
    wal.set_rotation(1_200, 1_200);
    for i in 1..=60u128 {
        sh.push(
            PushRequest {
                job_id: i,
                channel_id: 1,
                priority: 0,
                max_attempts: 0,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1; 32],
            },
            1_000_000,
        )
        .unwrap();
        wal.append(&sh.take_log()).unwrap();
    }
    wal.sync().unwrap();
    let state = sh.encode_snapshot();
    let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
    let seq = job.seq;
    job.publish(&state).unwrap();
    let before = obs::files(&root);
    set_remove_fail_nth(2);
    assert!(wal.snapshot_finish(seq).is_err());
    set_remove_fail_nth(0);
    let after = obs::files(&root);
    let freed: u64 = before
        .iter()
        .filter(|(n, _)| !after.contains_key(*n))
        .map(|(_, b)| *b)
        .sum();
    let naive_all_freed: u64 = before
        .iter()
        .filter(|(n, _)| n.starts_with("wal-"))
        .map(|(_, b)| *b)
        .sum();
    let counted: u64 = after.values().sum();
    println!(
        "B3.8 avant {} o ; libéré réellement {freed} o ; hypothèse « tous les unlinks réussis » libérerait {naive_all_freed} o ; comptabilisé {counted} o",
        before.values().sum::<u64>()
    );
    assert_eq!(
        counted,
        before.values().sum::<u64>() - freed,
        "le comptable ne libère que ce qui a disparu"
    );
    assert!(
        freed < naive_all_freed,
        "arrêt au premier échec : des segments obsolètes restent comptés"
    );
    drop(wal);
    drop(sh);
    let (sh2, _w2): (Shard, _) = recover_shard_at(&root, 0, cfg, 2_000_000).unwrap();
    assert_eq!(
        sh2.sizes()[0],
        60,
        "snapshot + segments résiduels : aucun job perdu ni doublé"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b3_9_fail_stop_then_restart_releases_lost_ops() {
    begin();
    let root = dir("fs");
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=20 {
        assert!(matches!(c.call(&push(i, 1, 3)).unwrap(), Response::Push(_)));
    }
    INJECT_IO_ERROR.store(true, Ordering::SeqCst);
    let r = c.call(&push(100, 1, 3)).unwrap();
    assert!(
        matches!(&r, Response::Error(e) if e.code == ErrorCode::Internal),
        "{r:?}"
    );
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
    for i in 101..=105 {
        assert!(matches!(
            c.call(&push(i, 1, 3)).unwrap(),
            Response::Error(_)
        ));
    }
    wait("gel", || obs::reconcile(0, &sd(&root, 0)).frozen > 0);
    let a = fulls(&root, 1, None);
    show("B3.9 fail-stop", &a);
    assert!(a[0].wal.failed && a[0].wal.frozen > 0 && a[0].divergences.is_empty());
    let (frozen, files_a) = (a[0].wal.frozen, a[0].physical_total);
    drop(c);
    server.shutdown();
    obs::reset();
    let server = start(&root, 1, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let b = fulls(&root, 1, Some(0));
    show("B3.9 redémarré", &b);
    println!(
        "B3.9 gelé avant {frozen} o -> {} o après recovery ; fichiers {files_a} -> {} o",
        b[0].wal.frozen, b[0].physical_total
    );
    assert_eq!(
        (b[0].wal.frozen, b[0].wal.uncertain, b[0].wal.failed),
        (0, 0, false),
        "crédits gelés réconciliés sur les fichiers"
    );
    assert_eq!(b[0].wal.physical, b[0].wal.file_bytes);
    assert_eq!(
        b[0].physical_total, files_a,
        "les opérations perdues n'ont laissé aucun octet"
    );
    assert!(
        matches!(c.call(&push(100, 1, 3)).unwrap(), Response::Push(_)),
        "l'opération perdue n'existe pas après recovery"
    );
    assert_eq!(drain(&mut c, 1), 21);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

fn sequential_workload(root: &Path) -> std::collections::BTreeMap<String, u64> {
    let server = start(root, 1, 20);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=100 {
        assert!(matches!(c.call(&push(i, 1, 3)).unwrap(), Response::Push(_)));
    }
    let held: Vec<_> = (0..10)
        .map(|_| claim(&mut c, 1, 600_000).unwrap())
        .collect();
    for r in held.into_iter().take(5) {
        assert!(matches!(
            c.call(&Request::AckJob(r)).unwrap(),
            Response::Ack
        ));
    }
    std::thread::sleep(Duration::from_millis(400));
    drop(c);
    server.shutdown();
    obs::files(&sd(root, 0)).into_iter().collect()
}

#[test]
fn b3_10_observer_off_and_on_equivalent() {
    begin();
    obs::enable(false);
    let r1 = dir("off");
    let off = sequential_workload(&r1);
    obs::reset();
    obs::enable(true);
    let r2 = dir("on");
    let on = sequential_workload(&r2);
    println!("B3.10 off {off:?}\nB3.10 on  {on:?}");
    let split = |m: &std::collections::BTreeMap<String, u64>| {
        let snaps: Vec<_> = m
            .iter()
            .filter(|(n, _)| n.starts_with("snap-"))
            .map(|(n, b)| (n.clone(), *b))
            .collect();
        let wal: u64 = m
            .iter()
            .filter(|(n, _)| n.starts_with("wal-"))
            .map(|(_, b)| *b - 8)
            .sum();
        (snaps, wal)
    };
    let ((s_off, w_off), (s_on, w_on)) = (split(&off), split(&on));
    assert_eq!(s_off, s_on, "mêmes snapshots avec et sans observateur");
    if std::env::var("SOLID_ENGINE_SNAPSHOT_WORKER").is_ok() {
        // Asynchronous worker: the rotation boundary and the unlink of a covered segment (a 95 B record) depend on timing,
        // with or without an observer.
        assert!(
            w_off.abs_diff(w_on) <= 2 * 95,
            "WAL off {w_off} / on {w_on}"
        );
    } else {
        assert_eq!(off, on, "inline : fichiers identiques (noms et longueurs)");
    }
    let _ = std::fs::remove_dir_all(&r1);
    let _ = std::fs::remove_dir_all(&r2);
}
