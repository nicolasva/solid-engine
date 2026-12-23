//! C2-T20-B1: passive WAL observer, validation campaigns (real engine, no admission modified).
//! Question: at each shard -> writer boundary, who owns the WAL bytes, including when a write fails?
//! Dedicated file: the observer, `INJECT_IO_ERROR` and the environment variables are process-global.
//! `cargo test --release -p solid-engine-server --test c2_t20b1_wal_observer -- --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::wal_observer::{self as obs, Report};
use solid_engine_server::Server;
use solid_engine_storage::INJECT_IO_ERROR;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

fn push(id: u128, payload: usize) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: (id % 7) as u16,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; payload],
    })
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-t20b1-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn start(root: &Path, dur: Durability, shards: usize, sync_ms: u64) -> Server {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = dur;
    cfg.storage.sync_interval_ms = sync_ms;
    cfg.storage.snapshot_every_records = 100_000_000;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    Server::start(cfg).unwrap()
}

fn shard_dir(root: &Path, i: usize) -> PathBuf {
    root.join(format!("shard-{i}"))
}

fn run_clients(server: &Server, clients: u128, per: u128, payload: usize, base: u128) {
    let addr = server.tcp_addr().unwrap();
    let hs: Vec<_> = (0..clients)
        .map(|c| {
            std::thread::spawn(move || {
                let mut cl = Client::connect_tcp(addr).unwrap();
                for i in 0..per {
                    let r = cl.call(&push(base + c * 1_000_000 + i, payload)).unwrap();
                    assert!(matches!(r, Response::Push(_)), "{r:?}");
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
}

fn settle<F: Fn(&[Report]) -> bool>(root: &Path, shards: usize, ok: F) -> Vec<Report> {
    let t = Instant::now();
    loop {
        let r: Vec<Report> = (0..shards)
            .map(|i| obs::reconcile(i as u16, &shard_dir(root, i)))
            .collect();
        if ok(&r) || t.elapsed() > Duration::from_secs(8) {
            return r;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn show(tag: &str, rs: &[Report]) {
    for r in rs {
        println!(
            "{tag} s{} scellé {} ({} lots) : vol {} writer {} durable {} gelé {} incertain {} | fichiers {} o / {} seg, attendu [{}, {}] | échec={} sync_err={} | divergences {:?}",
            r.shard, r.sealed, r.sealed_batches, r.in_flight, r.in_writer, r.physical, r.frozen, r.uncertain, r.file_bytes, r.file_segments, r.expected_min, r.expected_max, r.failed, r.sync_errors, r.divergences
        );
    }
}

fn clean(rs: &[Report]) {
    for r in rs {
        assert!(
            r.divergences.is_empty(),
            "s{} : {:?}",
            r.shard,
            r.divergences
        );
    }
}

fn begin() {
    obs::reset();
    obs::enable(true);
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
}

#[test]
fn b1_1_one_shard_strict_conservation() {
    begin();
    let root = dir("s1");
    let server = start(&root, Durability::Strict, 1, 5);
    run_clients(&server, 1, 300, 32, 1);
    let rs = settle(&root, 1, |r| r[0].in_flight == 0 && r[0].in_writer == 0);
    show("B1.1", &rs);
    clean(&rs);
    // Strict: an ACK is proof of durability; nothing remains in the unsynced writer state.
    assert_eq!(rs[0].physical, rs[0].file_bytes);
    assert_eq!(rs[0].in_writer, 0);
    assert_eq!(rs[0].frozen, 0);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_2_four_shards_strict_concurrent_no_double_transfer() {
    begin();
    let root = dir("s4");
    let server = start(&root, Durability::Strict, 4, 5);
    run_clients(&server, 8, 400, 48, 1);
    let rs = settle(&root, 4, |r| {
        r.iter().all(|x| x.in_flight == 0 && x.in_writer == 0)
    });
    show("B1.2", &rs);
    clean(&rs);
    let active = rs.iter().filter(|r| r.sealed > 0).count();
    let total: u64 = rs.iter().map(|r| r.sealed).sum();
    println!(
        "B1.2 shards actifs {active}/4, octets scellés {total}, push attendus {} x 95-ish",
        8 * 400
    );
    assert!(active >= 2);
    assert!(rs.iter().all(|r| r.frozen == 0 && !r.failed));
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_3_one_shard_balanced_ack_write_sync_distinct() {
    begin();
    let root = dir("b1");
    let server = start(&root, Durability::Balanced, 1, 1500);
    run_clients(&server, 1, 200, 32, 1);
    // The ACKs have gone out; the sync timer (1.5 s) has not run: written != durable.
    let early = settle(&root, 1, |r| r[0].in_flight == 0 && r[0].in_writer > 0);
    show("B1.3 avant sync", &early);
    assert_eq!(
        early[0].physical, 8,
        "seul l'en-tête initial est durable avant la sync"
    );
    let before_sync_physical = early[0].physical;
    clean(&early);
    let late = settle(&root, 1, |r| r[0].in_writer == 0 && r[0].in_flight == 0);
    show("B1.3 après sync", &late);
    clean(&late);
    assert!(
        late[0].physical > before_sync_physical,
        "la sync doit promouvoir les octets en durables"
    );
    assert_eq!(late[0].in_writer, 0);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_4_four_shards_balanced_concurrent() {
    begin();
    let root = dir("b4");
    let server = start(&root, Durability::Balanced, 4, 20);
    run_clients(&server, 8, 400, 48, 1);
    let rs = settle(&root, 4, |r| {
        r.iter().all(|x| x.in_flight == 0 && x.in_writer == 0)
    });
    show("B1.4", &rs);
    clean(&rs);
    assert!(rs.iter().all(|r| r.frozen == 0 && !r.failed));
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_5_forced_rotation_headers_counted() {
    begin();
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "4000");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "4000");
    let root = dir("rot");
    let server = start(&root, Durability::Strict, 1, 5);
    run_clients(&server, 1, 300, 32, 1);
    let rs = settle(&root, 1, |r| r[0].in_flight == 0 && r[0].in_writer == 0);
    show("B1.5", &rs);
    std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
    std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
    println!("B1.5 segments créés : {}", rs[0].file_segments);
    assert!(rs[0].file_segments > 3, "rotation attendue");
    clean(&rs);
    assert_eq!(
        rs[0].file_bytes, rs[0].expected_min,
        "en-têtes de 8 o comptés exactement"
    );
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_6_write_error_freezes_batch_no_refund() {
    begin();
    let root = dir("werr");
    let server = start(&root, Durability::Strict, 1, 5);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=20 {
        assert!(matches!(c.call(&push(i, 32)).unwrap(), Response::Push(_)));
    }
    let ok = obs::reconcile(0, &shard_dir(&root, 0));
    INJECT_IO_ERROR.store(true, Ordering::SeqCst);
    let r = c.call(&push(100, 32)).unwrap();
    assert!(
        matches!(&r, Response::Error(e) if e.code == ErrorCode::Internal),
        "{r:?}"
    );
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
    // The shard is fail-stop: subsequent writes are no longer sealed but frozen, never returned.
    for i in 101..=105 {
        let r = c.call(&push(i, 32)).unwrap();
        assert!(matches!(&r, Response::Error(e) if e.code == ErrorCode::Internal));
    }
    let rs = settle(&root, 1, |r| r[0].in_flight == 0);
    show("B1.6", &rs);
    clean(&rs);
    assert!(rs[0].failed && rs[0].frozen > 0);
    println!(
        "B1.6 gelé {} = lot en échec {} + lots jetés au flush ensuite",
        rs[0].frozen, rs[0].uncertain
    );
    assert_eq!(
        rs[0].physical, ok.physical,
        "aucune promotion après l'erreur"
    );
    assert!(rs[0].uncertain > 0);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_7_sync_error_no_premature_release() {
    begin();
    let root = dir("serr");
    let server = start(&root, Durability::Balanced, 1, 1500);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=30 {
        assert!(matches!(c.call(&push(i, 32)).unwrap(), Response::Push(_)));
    }
    let w = settle(&root, 1, |r| r[0].in_flight == 0 && r[0].in_writer > 0);
    let (written, base_phys) = (w[0].in_writer, w[0].physical);
    // The error arrives before the sync timer: the append has already gone through, the fsync fails.
    INJECT_IO_ERROR.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(1800));
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
    let rs = settle(&root, 1, |r| r[0].sync_errors > 0);
    show("B1.7", &rs);
    clean(&rs);
    assert!(rs[0].sync_errors >= 1 && rs[0].failed);
    assert_eq!(
        rs[0].in_writer, written,
        "octets écrits conservés, non promus"
    );
    assert_eq!(rs[0].physical, base_phys, "aucune durabilité déclarée");
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_8_restart_rebuilds_from_files() {
    begin();
    let root = dir("rst");
    let server = start(&root, Durability::Strict, 2, 5);
    run_clients(&server, 4, 200, 32, 1);
    let r1 = settle(&root, 2, |r| {
        r.iter().all(|x| x.in_flight == 0 && x.in_writer == 0)
    });
    show("B1.8 avant", &r1);
    clean(&r1);
    server.shutdown();
    let files_before: Vec<u64> = (0..2)
        .map(|i| obs::reconcile(i, &shard_dir(&root, i as usize)).file_bytes)
        .collect();
    obs::reset();
    let server = start(&root, Durability::Strict, 2, 5);
    let r2 = settle(&root, 2, |r| r.iter().all(|x| x.in_flight == 0));
    show("B1.8 redémarré", &r2);
    for (i, r) in r2.iter().enumerate() {
        assert_eq!(
            r.physical, r.file_bytes,
            "s{i} reconstruit depuis les fichiers"
        );
        assert!(r.file_bytes >= files_before[i], "recovery sans perte");
        assert_eq!(r.sealed, 0);
    }
    run_clients(&server, 4, 100, 32, 5_000_000);
    let r3 = settle(&root, 2, |r| {
        r.iter().all(|x| x.in_flight == 0 && x.in_writer == 0)
    });
    show("B1.8 après écritures", &r3);
    clean(&r3);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b1_9_observer_does_not_change_behaviour() {
    // Same requests with and without observer: same responses, same WAL bytes.
    let run = |on: bool| -> Vec<u64> {
        obs::reset();
        obs::enable(on);
        let root = dir(if on { "eq-on" } else { "eq-off" });
        let server = start(&root, Durability::Strict, 1, 5);
        let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
        for i in 1..=100u128 {
            assert!(matches!(c.call(&push(i, 32)).unwrap(), Response::Push(_)));
        }
        server.shutdown();
        let mut sizes: Vec<u64> = std::fs::read_dir(shard_dir(&root, 0))
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.metadata().unwrap().len())
            .collect();
        sizes.sort();
        let _ = std::fs::remove_dir_all(&root);
        sizes
    };
    let (off, on) = (run(false), run(true));
    println!("B1.9 tailles de fichiers : observateur off {off:?} / on {on:?}");
    assert_eq!(off, on);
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

/// Real ENOSPC (disposable tmpfs, Linux): partial write; the failed batch's credit stays frozen and uncertain,
/// the bytes actually present stay within the interval [expected_min, expected_min + uncertain].
/// `docker run ... -e SE_ISO_SMALL=/small --tmpfs /small:rw,size=2m ... -- --ignored`
#[test]
#[ignore]
fn b1_10_enospc_partial_write_within_uncertain_interval() {
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let root = small.join("t20b1");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    begin();
    let server = start(&root, Durability::Strict, 1, 5);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=5 {
        assert!(matches!(c.call(&push(i, 100)).unwrap(), Response::Push(_)));
    }
    let free = free_bytes(&small);
    let leave = 10_000u64;
    if free > leave + 4096 {
        std::fs::write(
            small.join("ballast"),
            vec![0u8; ((free - leave) / 4096 * 4096) as usize],
        )
        .unwrap();
    }
    let mut errs = 0;
    for i in 100..400 {
        if let Response::Error(e) = c.call(&push(i, 3000)).unwrap() {
            assert_eq!(e.code, ErrorCode::Internal);
            errs += 1;
            if errs >= 3 {
                break;
            }
        }
    }
    let rs = settle(&root, 1, |r| r[0].in_flight == 0);
    show("B1.10", &rs);
    let r = &rs[0];
    assert!(r.failed && r.uncertain > 0, "ENOSPC attendu");
    clean(&rs);
    println!(
        "B1.10 octets partiels réellement écrits : {} sur {} incertains",
        r.file_bytes - r.expected_min,
        r.uncertain
    );
    server.shutdown();
    let _ = std::fs::remove_file(small.join("ballast"));
    let _ = std::fs::remove_dir_all(&root);
}
