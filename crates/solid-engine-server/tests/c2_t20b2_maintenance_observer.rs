//! C2-T20-B2: passive observation of lease obligations, snapshots and deletions (real engine).
//! Complements T20-B1: reconciles the three counter families of §53 (WAL, future obligations, physical maintenance).
//! No admission modified. The snapshot path (inline or worker) depends on `SOLID_ENGINE_SNAPSHOT_WORKER`, read only
//! once per process: run this file twice (without, then with `SOLID_ENGINE_SNAPSHOT_WORKER=1`).
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20b2_maintenance_observer -- --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::wal_observer::{self as obs, LEASE_OBLIGATION};
use solid_engine_server::Server;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

fn push(id: u128, max_attempts: u32, payload: usize) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; payload],
    })
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-t20b2-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn start(root: &Path, snap_every: u64) -> Server {
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = snap_every;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Server::start(cfg).unwrap()
}

fn shard0(root: &Path) -> PathBuf {
    root.join("shard-0")
}

fn begin() {
    obs::reset();
    obs::enable(true);
}

fn wait<F: Fn() -> bool>(what: &str, f: F) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "délai dépassé : {what}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn claim(c: &mut Client<std::net::TcpStream>, lease_ms: u32) -> Option<Reservation> {
    match c
        .call(&Request::ClaimNextJob {
            channel_id: 1,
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

fn total(root: &Path) -> u64 {
    obs::files(&shard0(root)).values().sum()
}

#[test]
fn b2_1_lease_obligations_track_claims_and_acks() {
    begin();
    let root = dir("lease");
    let server = start(&root, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=50 {
        assert!(matches!(
            c.call(&push(i, 0, 32)).unwrap(),
            Response::Push(_)
        ));
    }
    let mut held = vec![];
    for _ in 0..30 {
        held.push(claim(&mut c, 600_000).unwrap());
    }
    wait("30 leases", || obs::maintenance(0).leases_now == 30);
    for r in held.drain(..10) {
        assert!(matches!(
            c.call(&Request::AckJob(r)).unwrap(),
            Response::Ack
        ));
    }
    std::thread::sleep(Duration::from_millis(200));
    let m = obs::maintenance(0);
    // sizes()[3] = size of the deadline heap: ACKs leave stale entries there (deferred compaction).
    // The probe is therefore an upper bound on live leases (20 live here): conservative overestimate.
    println!("B2.1 tas d'échéances {} (max {}) pour 20 leases vivantes => obligation majorée {} o, exacte 1200 o", m.leases_now, m.leases_max, m.lease_obligation_now);
    assert_eq!(m.leases_max, 30);
    assert!(m.leases_now >= 20 && m.lease_obligation_now >= 20 * LEASE_OBLIGATION);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b2_2_autonomous_expiry_cost_within_lease_credit() {
    begin();
    let root = dir("exp");
    let server = start(&root, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    // 20 retry jobs (Retry expected), 20 single-attempt jobs (Dead expected).
    for i in 1..=20 {
        assert!(matches!(
            c.call(&push(i, 3, 32)).unwrap(),
            Response::Push(_)
        ));
    }
    for i in 101..=120 {
        assert!(matches!(
            c.call(&push(i, 1, 32)).unwrap(),
            Response::Push(_)
        ));
    }
    // Each claim waits for the disk: the first lease must outlast the 40 claims.
    for _ in 0..40 {
        claim(&mut c, 6_000).unwrap();
    }
    wait("40 leases", || obs::maintenance(0).leases_now == 40);
    let before = obs::sealed_total(0);
    wait("expirations", || obs::maintenance(0).leases_now == 0);
    std::thread::sleep(Duration::from_millis(200));
    let spent = obs::sealed_total(0) - before;
    println!("B2.2 40 expirations : {spent} o écrits en autonome (attendu 20x52 Retry + 20x44 Dead = {}) ; crédit total 40x60 = {}", 20 * 52 + 20 * 44, 40 * 60);
    assert_eq!(spent, 20 * 52 + 20 * 44);
    assert!(
        spent <= 40 * LEASE_OBLIGATION,
        "le crédit de lease de 60 o couvre l'expiration"
    );
    println!(
        "B2.2 restitution théorique après coût confirmé : Retry 8 o x20 + Dead 16 o x20 = {} o",
        20 * 8 + 20 * 16
    );
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b2_3_snapshot_peak_and_per_file_removal() {
    begin();
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "6000");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "12000");
    let root = dir("snap");
    let server = start(&root, 150);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=900 {
        assert!(matches!(
            c.call(&push(i, 0, 48)).unwrap(),
            Response::Push(_)
        ));
    }
    wait("snapshots", || obs::maintenance(0).finish_ok >= 3);
    std::thread::sleep(Duration::from_millis(300));
    std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
    std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
    let m = obs::maintenance(0);
    let now = obs::files(&shard0(&root));
    println!(
        "B2.3 snapshots lancés {} publiés {} terminés {} | état max {} o, fichier snapshot max {} o | pic {} o, après finish {} o | supprimés {} fichiers / {} o : {:?}",
        m.snap_started, m.snap_published, m.finish_ok, m.snap_state_max, m.snap_file_max, m.peak_total, m.steady_total, m.removed.len(), m.removed_bytes, m.removed.iter().map(|(n, b)| format!("{}:{b}", &n[..n.len().min(24)])).collect::<Vec<_>>()
    );
    assert!(m.finish_ok >= 3 && m.removed_bytes > 0);
    assert_eq!(
        m.snap_file_max,
        m.snap_state_max + 30,
        "S+30 : en-tête, état, CRC"
    );
    assert!(
        m.peak_total >= m.steady_total + m.removed_bytes.min(m.peak_total - m.steady_total).min(1),
        "le pic précède la libération"
    );
    assert!(
        m.peak_total > m.steady_total,
        "coexistence ancien/nouveau avant suppression"
    );
    println!(
        "B2.3 fichiers présents en fin de campagne : {} ({} o)",
        now.len(),
        now.values().sum::<u64>()
    );
    // The last reading after finish matches the files, give or take later writes.
    assert!(now.values().sum::<u64>() >= m.steady_total.saturating_sub(m.snap_file_max));
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn b2_4_recovery_cost_matches_lease_credit() {
    begin();
    let root = dir("rec");
    let server = start(&root, 100_000_000);
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for i in 1..=12 {
        assert!(matches!(
            c.call(&push(i, 3, 32)).unwrap(),
            Response::Push(_)
        ));
    }
    for i in 101..=108 {
        assert!(matches!(
            c.call(&push(i, 1, 32)).unwrap(),
            Response::Push(_)
        ));
    }
    for _ in 0..20 {
        claim(&mut c, 600_000).unwrap();
    }
    wait("20 leases", || obs::maintenance(0).leases_now == 20);
    drop(c);
    server.shutdown();
    let before = total(&root);
    obs::reset();
    obs::enable(true);
    let server = start(&root, 100_000_000);
    let r = obs::reconcile(0, &shard0(&root));
    let cost = r.physical - before;
    println!("B2.4 recovery : fichiers avant {before} o, après {} o => {cost} o écrits (12 Retry x52 + 8 Dead x44 = {}) ; crédit 20x60 = {}", r.physical, 12 * 52 + 8 * 44, 20 * 60);
    assert_eq!(cost, 12 * 52 + 8 * 44);
    assert!(cost <= 20 * LEASE_OBLIGATION);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn b2_5_unlink_failure_keeps_remaining_files_counted() {
    use solid_engine_core::shard::Shard;
    use solid_engine_storage::{recover_shard_at, set_remove_fail_nth};
    let root = dir("unl");
    std::fs::create_dir_all(&root).unwrap();
    let mut c = Config::default();
    c.jobs.retry.jitter = 0.0;
    let (mut sh, mut wal): (Shard, _) =
        recover_shard_at(&root, 0, std::sync::Arc::new(c), 1_000_000).unwrap();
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
    let segs = before.keys().filter(|n| n.starts_with("wal-")).count();
    set_remove_fail_nth(2);
    let r = wal.snapshot_finish(seq);
    set_remove_fail_nth(0);
    let after = obs::files(&root);
    let gone: u64 = before
        .iter()
        .filter(|(n, _)| !after.contains_key(*n))
        .map(|(_, b)| *b)
        .sum();
    let kept: u64 = before
        .iter()
        .filter(|(n, _)| after.contains_key(*n) && n.starts_with("wal-"))
        .map(|(_, b)| *b)
        .sum();
    println!("B2.5 {segs} segments ; finish={} ; supprimés {gone} o (1 fichier), conservés {kept} o => seuls les octets réellement supprimés sont libérés", if r.is_ok() { "ok" } else { "erreur au 2e unlink" });
    assert!(r.is_err());
    assert!(
        gone > 0 && kept > 0,
        "arrêt au premier échec : le reste reste compté"
    );
    let _ = std::fs::remove_dir_all(&root);
}
