//! E9-H3 C1: failing or delayed snapshots.
//! F-A/F-B: repeated failures (boundary 2 = before `sync_all(tmp)`, boundary 9 = before `sync_dir`) with restarts
//! during the outage, then recovery (F-D). F-C: delayed publications, WAL growth measured.
//! Driven by the process environment: SOLID_ENGINE_SNAPSHOT_WORKER (0/1), SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS
//! (1/2), SE_TEST_STRICT (0/1). The printed `FC ...` lines (--nocapture) feed the analysis.
//! Errors are synthetic (no real kernel EIO).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::{SNAPSHOT_DELAY_MS, SNAPSHOT_FAIL_AT};
use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

static SERIAL: Mutex<()> = Mutex::new(());

fn strict() -> bool {
    std::env::var("SE_TEST_STRICT").is_ok_and(|v| v == "1")
}

fn gens() -> usize {
    std::env::var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

fn fresh_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("se-fc-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn config(dir: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = if strict() {
        Durability::Strict
    } else {
        Durability::Balanced
    };
    cfg.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 50;
    cfg
}

fn push_req(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![9; 32],
    })
}

type State = BTreeMap<u128, String>;
type Conn = Client<std::net::TcpStream>;

fn views(c: &mut Conn, max: u128) -> State {
    let mut out = State::new();
    for id in 1..=max {
        if let Response::Job(v) = c.call(&Request::GetJob { job_id: id }).unwrap() {
            out.insert(
                id,
                format!(
                    "{:?}/{}/{}/{}/{}",
                    v.state, v.attempts, v.channel_id, v.priority, v.payload_length
                ),
            );
        }
    }
    out
}

fn shard_dir(dir: &Path) -> PathBuf {
    dir.join("data").join("shard-0")
}

fn seqs(dir: &Path, prefix: &str, suffix: &str) -> Vec<u64> {
    let mut v: Vec<u64> = std::fs::read_dir(shard_dir(dir))
        .map(|rd| {
            rd.filter_map(|e| {
                let n = e.unwrap().file_name().to_string_lossy().into_owned();
                n.strip_prefix(prefix)?.strip_suffix(suffix)?.parse().ok()
            })
            .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

#[derive(Clone, Copy, Debug)]
struct Disk {
    wal_bytes: u64,
    segs: usize,
    snaps: usize,
}

fn disk(dir: &Path) -> Disk {
    let mut d = Disk {
        wal_bytes: 0,
        segs: 0,
        snaps: 0,
    };
    if let Ok(rd) = std::fs::read_dir(shard_dir(dir)) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if n.starts_with("wal-") {
                d.segs += 1;
                d.wal_bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
            } else if n.ends_with(".snap") {
                d.snaps += 1;
            }
        }
    }
    d
}

// Pushes until the error (or `cap`); returns the last acknowledged id.
fn push_until_error(c: &mut Conn, from: u128, cap: u128, acked: &mut u128) {
    for id in from..from + cap {
        match c.call(&push_req(id)) {
            Ok(Response::Push(_)) => *acked = id,
            _ => return,
        }
    }
}

/// Jobs acknowledged during one life of the server, on a single connection to a single shard: their order is the journal order.
struct Life {
    acked: RangeInclusive<u128>,
    /// Number of these jobs found by the first recovery.
    kept: Option<usize>,
}

impl Life {
    fn new(acked: RangeInclusive<u128>) -> Self {
        Self { acked, kept: None }
    }
}

/// `strict`: every acknowledged job is present. `balanced`: a shard that fails can lose the last jobs it acknowledged, however
/// many they are, but never an older one, and a job found by one recovery is found by all the following ones.
fn assert_acked_present(c: &mut Conn, lives: &mut [Life], tag: &str) {
    let st = views(c, *lives.last().unwrap().acked.end());
    for life in lives {
        let acked = life.acked.clone().count();
        let kept = life.acked.clone().filter(|i| st.contains_key(i)).count();
        println!(
            "FC {tag} acked={:?} present={kept} missing={}",
            life.acked,
            acked - kept
        );
        if strict() {
            assert_eq!(kept, acked, "{tag}: ACK strict perdu");
        }
        assert!(
            life.acked.clone().take(kept).all(|i| st.contains_key(&i)),
            "{tag}: trou dans les jobs acquittés {:?}",
            life.acked
        );
        assert_eq!(
            *life.kept.get_or_insert(kept),
            kept,
            "{tag}: job récupéré puis perdu ou réapparu dans {:?}",
            life.acked
        );
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to.join(e.file_name()));
        } else if e.file_type().unwrap().is_file() && e.file_name() != "LOCK" {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

// Disarms the injections even if the test fails (SNAPSHOT_FAIL_AT is process-global).
struct Disarm;
impl Drop for Disarm {
    fn drop(&mut self) {
        SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
        SNAPSHOT_DELAY_MS.store(0, Ordering::SeqCst);
    }
}

// A failed shard refuses reads: the frozen outage state is checked on a copy, injection disarmed.
fn verify_on_copy(dir: &Path, lives: &mut [Life], tag: &str) {
    let saved = SNAPSHOT_FAIL_AT.swap(0, Ordering::SeqCst);
    let copy = fresh_dir("copy");
    copy_dir(dir, &copy);
    let server = Server::start(config(&copy)).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    assert_acked_present(&mut c, lives, tag);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&copy);
    SNAPSHOT_FAIL_AT.store(saved, Ordering::SeqCst);
}

fn contiguous_gen_chain(dir: &Path, tag: &str) {
    let (s, w) = (seqs(dir, "snap-", ".snap"), seqs(dir, "wal-", ".log"));
    assert!(
        !s.is_empty() && !w.is_empty(),
        "{tag}: snapshots={s:?} segments={w:?}"
    );
    let reference = if gens() >= 2 && s.len() >= 2 {
        s[0]
    } else {
        *s.last().unwrap()
    };
    assert!(
        w[0] <= reference + 1,
        "{tag}: le WAL ne couvre pas la génération de référence {reference} (S={s:?}, W={w:?})"
    );
}

fn healthy(dir: &Path, from: u128, n: u128) -> (u128, State) {
    let server = Server::start(config(dir)).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let mut acked = from - 1;
    push_until_error(&mut c, from, n, &mut acked);
    assert_eq!(acked, from + n - 1, "phase saine : push refusé");
    std::thread::sleep(Duration::from_millis(300));
    let st = views(&mut c, acked);
    server.shutdown();
    (acked, st)
}

// F-A (boundary 2) / F-B (boundary 9) then F-D: repeated failures with restarts during the outage.
fn repeated_failures(boundary: u8, tag: &str) {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _d = Disarm;
    let dir = fresh_dir(tag);
    let (mut acked, _) = healthy(&dir, 1, 400);
    // An orderly shutdown loses nothing, in `balanced` either.
    let mut lives = vec![Life {
        acked: 1..=acked,
        kept: Some(400),
    }];
    let base = disk(&dir);
    let snaps0 = seqs(&dir, "snap-", ".snap");
    let wal0 = seqs(&dir, "wal-", ".log");
    println!(
        "FC {tag} gens={} strict={} phase=base wal_bytes={} segs={} snaps={}",
        gens(),
        strict(),
        base.wal_bytes,
        base.segs,
        base.snaps
    );
    assert!(
        snaps0.len() >= gens().min(2),
        "générations de départ : {snaps0:?}"
    );
    let mut prev_wal = wal0.clone();
    for cycle in 1..=5u32 {
        SNAPSHOT_FAIL_AT.store(boundary, Ordering::SeqCst);
        // Restart during the outage: exact recovery, no lost ACK.
        match Server::start(config(&dir)) {
            Ok(server) => {
                let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
                let before = acked;
                push_until_error(&mut c, acked + 1, 2000, &mut acked);
                println!(
                    "FC {tag} cycle={cycle} pushes_acked_this_cycle={}",
                    acked - before
                );
                if acked > before {
                    lives.push(Life::new(before + 1..=acked));
                }
                std::thread::sleep(Duration::from_millis(200));
                SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
                server.shutdown();
            }
            Err(e) => {
                SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
                println!("FC {tag} cycle={cycle} start_failed={e:?}");
            }
        }
        verify_on_copy(
            &dir,
            &mut lives,
            &format!("{tag} cycle {cycle} copie de l'état en panne"),
        );
        let d = disk(&dir);
        let wal = seqs(&dir, "wal-", ".log");
        let snaps = seqs(&dir, "snap-", ".snap");
        println!("FC {tag} cycle={cycle} acked={acked} wal_bytes={} segs={} snaps={} snap_seqs={snaps:?}", d.wal_bytes, d.segs, d.snaps);
        // No deletion during the outage: segments and snapshots from before the injection remain.
        assert!(
            wal0.iter().all(|s| wal.contains(s)),
            "{tag} cycle {cycle}: segment supprimé {wal0:?} -> {wal:?}"
        );
        assert!(
            snaps0.iter().all(|s| snaps.contains(s)),
            "{tag} cycle {cycle}: snapshot supprimé {snaps0:?} -> {snaps:?}"
        );
        assert!(
            prev_wal.iter().all(|s| wal.contains(s)),
            "{tag} cycle {cycle}: perte de segment"
        );
        prev_wal = wal;
    }
    // F-D: recovery. Exact recovery, publications resumed, full cleanup.
    SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
    let t = Instant::now();
    let server = Server::start(config(&dir)).unwrap();
    let rec_ms = t.elapsed().as_millis();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    assert_acked_present(&mut c, &mut lives, &format!("{tag} rétablissement"));
    let mut next = acked;
    push_until_error(&mut c, acked + 1, 600, &mut next);
    assert_eq!(next, acked + 600, "{tag}: push refusé après rétablissement");
    std::thread::sleep(Duration::from_millis(400));
    let st = views(&mut c, next);
    server.shutdown();
    let after = disk(&dir);
    let snaps = seqs(&dir, "snap-", ".snap");
    println!("FC {tag} phase=recovered rec_ms={rec_ms} wal_bytes={} segs={} snaps={} snap_seqs={snaps:?}", after.wal_bytes, after.segs, after.snaps);
    assert!(
        snaps.len() <= gens() + 1 && snaps.len() >= gens().min(2),
        "{tag}: générations après nettoyage {snaps:?}"
    );
    contiguous_gen_chain(&dir, &format!("{tag} F-D"));
    // Idempotence: a new cycle recovers exactly the same state.
    let server = Server::start(config(&dir)).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    assert_eq!(
        views(&mut c, next),
        st,
        "{tag}: récupération non exacte après nettoyage"
    );
    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fa_repeated_sync_all_tmp_failures_then_recovery() {
    repeated_failures(2, "fa");
}

#[test]
fn fb_repeated_sync_dir_failures_then_recovery() {
    repeated_failures(9, "fb");
}

// F-C: delayed publications. Measures WAL growth while there is no durable snapshot, then the return to steady state (F-D).
#[test]
fn fc_delayed_publications_measure_wal_growth_and_recovery() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _d = Disarm;
    let delay_ms: u64 = std::env::var("FC_DELAY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6000);
    let stall_s: u64 = std::env::var("FC_STALL_S")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(24);
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "262144");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "524288");
    let dir = fresh_dir("fc");
    let server = Server::start(config(&dir)).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let mut acked = 0u128;
    push_until_error(&mut c, 1, 600, &mut acked);
    std::thread::sleep(Duration::from_millis(300));
    let stop = Arc::new(AtomicBool::new(false));
    let samples: Arc<Mutex<Vec<(u64, Disk)>>> = Arc::new(Mutex::new(vec![]));
    let sampler = {
        let (stop, samples, dir) = (stop.clone(), samples.clone(), dir.clone());
        std::thread::spawn(move || {
            let t0 = Instant::now();
            while !stop.load(Ordering::Relaxed) {
                samples
                    .lock()
                    .unwrap()
                    .push((t0.elapsed().as_millis() as u64, disk(&dir)));
                std::thread::sleep(Duration::from_millis(250));
            }
        })
    };
    let t_stall = Instant::now();
    SNAPSHOT_DELAY_MS.store(delay_ms, Ordering::SeqCst);
    let (mut worst_us, mut n_stall) = (0u128, 0u64);
    while t_stall.elapsed() < Duration::from_secs(stall_s) {
        let t = Instant::now();
        match c.call(&push_req(acked + 1)) {
            Ok(Response::Push(_)) => {
                acked += 1;
                n_stall += 1;
            }
            other => panic!("push refusé pendant le retard : {other:?}"),
        }
        worst_us = worst_us.max(t.elapsed().as_micros());
    }
    let stall_mark = t_stall.elapsed().as_millis() as u64;
    SNAPSHOT_DELAY_MS.store(0, Ordering::SeqCst);
    let t_rec = Instant::now();
    let mut stable_ms = None;
    while t_rec.elapsed() < Duration::from_secs(delay_ms / 1000 + 12) {
        push_until_error(&mut c, acked + 1, 200, &mut acked);
        let d = disk(&dir);
        if stable_ms.is_none() && d.snaps <= gens() + 1 && d.segs <= 3 {
            stable_ms = Some(t_rec.elapsed().as_millis());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    stop.store(true, Ordering::Relaxed);
    sampler.join().unwrap();
    server.shutdown();
    let s = samples.lock().unwrap();
    let during: Vec<&(u64, Disk)> = s.iter().filter(|(t, _)| *t <= stall_mark + 300).collect();
    let (max_bytes, max_segs, max_snaps) = (
        during.iter().map(|(_, d)| d.wal_bytes).max().unwrap(),
        during.iter().map(|(_, d)| d.segs).max().unwrap(),
        during.iter().map(|(_, d)| d.snaps).max().unwrap(),
    );
    let first = during.first().unwrap().1;
    let secs = (stall_mark as f64 / 1000.0).max(1.0);
    println!(
        "FC fc gens={} strict={} delay_ms={delay_ms} stall_s={stall_s} pushes_in_stall={n_stall} worst_push_us={worst_us} wal_start={} wal_max={} growth_mb_per_min={:.2} segs_max={max_segs} snaps_max={max_snaps} stable_after_ms={stable_ms:?} final={:?}",
        gens(),
        strict(),
        first.wal_bytes,
        max_bytes,
        (max_bytes.saturating_sub(first.wal_bytes)) as f64 / 1_048_576.0 / secs * 60.0,
        disk(&dir)
    );
    for (t, d) in s.iter().step_by(8) {
        println!(
            "FC fc_sample t_ms={t} wal_bytes={} segs={} snaps={}",
            d.wal_bytes, d.segs, d.snaps
        );
    }
    drop(s);
    // Recovery after the delay period: exact, no lost ACK.
    let t = Instant::now();
    let server = Server::start(config(&dir)).unwrap();
    let rec_ms = t.elapsed().as_millis();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    // The server was stopped in order: nothing is missing, in `balanced` either.
    let mut life = Life {
        acked: 1..=acked,
        kept: Some(acked as usize),
    };
    assert_acked_present(&mut c, std::slice::from_mut(&mut life), "fc récupération");
    server.shutdown();
    println!("FC fc recovery_ms={rec_ms} acked={acked}");
    contiguous_gen_chain(&dir, "fc final");
    let _ = std::fs::remove_dir_all(&dir);
}
