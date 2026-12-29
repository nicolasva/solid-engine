//! E9-H3 C1: validation of retention over N snapshot generations (SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS).
//! The matrix is driven by the test process environment: SOLID_ENGINE_SNAPSHOT_WORKER (0/1, read once
//! per process), SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS (1/2) and SE_TEST_STRICT (0/1).
//! Exact JobView comparison (states, attempts, channel, priority) before/after each recovery.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::SNAPSHOT_FAIL_AT;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::Mutex;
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
    let dir = std::env::temp_dir().join(format!("se-c1-{tag}-{}-{}", std::process::id(), now_ms()));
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
    cfg.storage.snapshot_every_records = 20;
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

fn views(c: &mut Client<std::net::TcpStream>, max: u128) -> State {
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

/// Pushes 1..=n; every 7 pushes, claim then ack 3 jobs (Ready -> Reserved -> Completed transitions).
fn workload(c: &mut Client<std::net::TcpStream>, from: u128, to: u128) {
    for id in from..=to {
        assert!(matches!(c.call(&push_req(id)).unwrap(), Response::Push(_)));
        if id % 7 == 0 {
            if let Response::ClaimBatch(jobs) = c
                .call(&Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 60_000,
                    max: 3,
                    wait_ms: 0,
                })
                .unwrap()
            {
                let rs: Vec<Reservation> = jobs
                    .iter()
                    .map(|j| Reservation {
                        job_id: j.job_id,
                        reservation_id: j.reservation_id,
                        fencing_token: j.fencing_token,
                    })
                    .collect();
                if !rs.is_empty() {
                    assert!(matches!(
                        c.call(&Request::AckBatch(rs)).unwrap(),
                        Response::AckBatch(_)
                    ));
                }
            }
        }
    }
}

fn shard_dir(dir: &Path) -> PathBuf {
    dir.join("data").join("shard-0")
}

fn seqs(dir: &Path, prefix: &str, suffix: &str) -> Vec<u64> {
    let mut v: Vec<u64> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| {
            let n = e.unwrap().file_name().to_string_lossy().into_owned();
            n.strip_prefix(prefix)?.strip_suffix(suffix)?.parse().ok()
        })
        .collect();
    v.sort();
    v
}

fn snaps(dir: &Path) -> Vec<u64> {
    seqs(&shard_dir(dir), "snap-", ".snap")
}

fn assert_chain(dir: &Path, tag: &str) {
    let (s, w) = (snaps(dir), seqs(&shard_dir(dir), "wal-", ".log"));
    assert!(
        !s.is_empty() && !w.is_empty(),
        "{tag}: snapshots={s:?} segments={w:?}"
    );
    // 2 generations: the WAL covers the oldest; historical policy: only the most recent.
    let reference = if gens() >= 2 {
        s[0]
    } else {
        *s.last().unwrap()
    };
    assert!(w[0] <= reference + 1, "{tag}: le WAL ne couvre pas la génération de référence {reference} (S={s:?}, segments={w:?})");
}

fn snap_path(dir: &Path, seq: u64) -> PathBuf {
    shard_dir(dir).join(format!("snap-{seq:020}.snap"))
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

fn restart_views(dir: &Path, max: u128) -> std::result::Result<State, String> {
    let server = Server::start(config(dir)).map_err(|e| format!("{e:?}"))?;
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let v = views(&mut c, max);
    assert!(
        matches!(
            c.call(&push_req(max + 1_000_000)).unwrap(),
            Response::Push(_)
        ),
        "push après récupération"
    );
    server.shutdown();
    Ok(v)
}

fn first_run(dir: &Path, n: u128) -> State {
    let server = Server::start(config(dir)).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    workload(&mut c, 1, n);
    std::thread::sleep(Duration::from_millis(300));
    let st = views(&mut c, n);
    server.shutdown();
    st
}

// Series 1: clean run, number of generations, WAL chain, exact recovery.
#[test]
fn s1_clean_run_keeps_expected_generations_and_recovers_exactly() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = fresh_dir("s1");
    let before = first_run(&dir, 400);
    let s = snaps(&dir);
    assert!(
        s.len() >= gens().min(2) && s.len() <= gens() + 1,
        "générations présentes : {s:?} (option={})",
        gens()
    );
    assert_chain(&dir, "s1");
    assert_eq!(restart_views(&dir, 400).unwrap(), before);
    let _ = std::fs::remove_dir_all(&dir);
}

// Series 2: S1, S2 durable; S3 renamed then sync_dir failure (the shard stops); resume; subsequent publications.
#[test]
fn s2_sync_dir_failure_then_next_publication() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = fresh_dir("s2");
    let mut acked = 0u128;
    let (files_before, snaps_before);
    {
        let server = Server::start(config(&dir)).unwrap();
        let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
        workload(&mut c, 1, 70);
        acked = acked.max(70);
        std::thread::sleep(Duration::from_millis(300));
        snaps_before = snaps(&dir);
        files_before = seqs(&shard_dir(&dir), "wal-", ".log");
        assert!(
            snaps_before.len() >= gens(),
            "au moins deux générations avant l'injection : {snaps_before:?}"
        );
        SNAPSHOT_FAIL_AT.store(9, Ordering::SeqCst);
        for id in 71..=400u128 {
            match c.call(&push_req(id)) {
                Ok(Response::Push(_)) => acked = id,
                _ => break,
            }
        }
        std::thread::sleep(Duration::from_millis(300));
        SNAPSHOT_FAIL_AT.store(0, Ordering::SeqCst);
        server.shutdown();
    }
    // No deletion based on S3: the old snapshots and the pre-injection segments remain.
    let after = snaps(&dir);
    assert!(
        snaps_before.iter().all(|s| after.contains(s)),
        "snapshots avant {snaps_before:?} après {after:?}"
    );
    let wal_after = seqs(&shard_dir(&dir), "wal-", ".log");
    assert!(
        files_before.iter().all(|s| wal_after.contains(s)),
        "segments supprimés : {files_before:?} -> {wal_after:?}"
    );
    assert!(
        after.len() > snaps_before.len(),
        "S3 visible mais non confirmé"
    );
    let backup = fresh_dir("s2-b");
    copy_dir(&dir, &backup);
    // Resume: all ACKs present; in strict, no ACK lost.
    let st = restart_views(&dir, acked + 20).unwrap();
    let present = (1..=acked).filter(|i| st.contains_key(i)).count() as u128;
    if strict() {
        assert_eq!(present, acked, "ACK strict perdu");
    }
    assert!(
        (1..=present).all(|i| st.contains_key(&i)),
        "s2 : trou dans les jobs présents"
    );
    // Subsequent publications (S4...): correct cleanup, exact recovery.
    let next = {
        let server = Server::start(config(&dir)).unwrap();
        let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
        // Near: `views` asks for every identifier up to the last one, and the trace of a finished job lives one minute.
        let base = acked + 1_000;
        workload(&mut c, base, base + 120);
        std::thread::sleep(Duration::from_millis(300));
        let st = views(&mut c, base + 120);
        server.shutdown();
        (st, base + 120)
    };
    assert_chain(&dir, "s2 après S4");
    assert!(snaps(&dir).len() <= gens() + 1);
    assert_eq!(restart_views(&dir, next.1).unwrap(), next.0);
    // Snapshot S3 removed after the fact (non-persistent): the backup copy remains recoverable.
    let s3 = *snaps(&backup).last().unwrap();
    std::fs::remove_file(snap_path(&backup, s3)).unwrap();
    let st = restart_views(&backup, acked + 20).unwrap();
    if strict() {
        assert_eq!(
            (1..=acked).filter(|i| st.contains_key(i)).count() as u128,
            acked,
            "sans S3 : ACK strict perdu"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&backup);
}

// Series 3: 3+ generations, stable cleanup, shutdown; corruption of the recent snapshot (header, content, truncation).
#[test]
fn s3_corrupt_newest_snapshot_falls_back_exactly() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = fresh_dir("s3");
    let before = first_run(&dir, 400);
    let s = snaps(&dir);
    assert!(s.len() >= gens(), "{s:?}");
    let newest = *s.last().unwrap();
    for (tag, mutate) in [
        ("header", 0usize),
        ("content", 1),
        ("truncate", 2),
        ("crc", 3),
    ] {
        let d = fresh_dir(&format!("s3-{tag}"));
        copy_dir(&dir, &d);
        let path = snap_path(&d, newest);
        let mut data = std::fs::read(&path).unwrap();
        match mutate {
            0 => data[3] ^= 0xFF,
            1 => {
                let mid = data.len() / 2;
                data[mid] ^= 0xFF
            }
            2 => data.truncate(data.len() / 2),
            _ => {
                let l = data.len();
                data[l - 1] ^= 0xFF
            }
        }
        std::fs::write(&path, data).unwrap();
        let res = restart_views(&d, 400);
        if gens() >= 2 && s.len() >= 2 {
            assert_eq!(res.unwrap(), before, "{tag} : repli exact attendu");
        } else {
            assert!(
                res.is_err(),
                "{tag} : une seule génération, pas de repli attendu"
            );
        }
        let _ = std::fs::remove_dir_all(&d);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// Series 4: SIGKILL (abort) after the n-th individual deletion of the cleanup.
#[test]
fn s4_sigkill_after_each_deletion_keeps_a_complete_chain() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut skipped = vec![];
    for nth in [1u32, 2, 3, 4, 5, 6, 7, 8, 9, 10, 25, 50] {
        let dir = fresh_dir(&format!("s4-{nth}"));
        let sock = dir.join("e.sock");
        let toml = dir.join("engine.toml");
        std::fs::write(
            &toml,
            format!(
                "[engine]\nshards = 1\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n[storage]\ndurability = \"{}\"\ndata_dir = \"{}\"\nsnapshot_every_records = 20\n",
                sock.display(),
                if strict() { "strict" } else { "balanced" },
                dir.join("data").display()
            ),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"))
            .arg("--config")
            .arg(&toml)
            .env("SOLID_ENGINE_TEST_REMOVE_CRASH_NTH", nth.to_string())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while Client::connect_unix(&sock).is_err() {
            assert!(Instant::now() < deadline, "serveur non démarré");
            std::thread::sleep(Duration::from_millis(20));
        }
        let mut c = Client::connect_unix(&sock).unwrap();
        let mut acked = 0u128;
        // Ranks 1 to 10 are required: on a busy disk the deletions come late, the pushes continue slowly until the crash.
        let deadline = Instant::now() + Duration::from_secs(30);
        while acked < 3000 || (nth <= 10 && Instant::now() < deadline) {
            if c.call(&push_req(acked + 1)).is_err() {
                break;
            }
            acked += 1;
            if acked >= 3000 {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        let died = child.try_wait().unwrap().is_some() || {
            std::thread::sleep(Duration::from_millis(500));
            child.try_wait().unwrap().is_some()
        };
        if !died {
            // The worker merges snapshots: fewer deletions, rank not reached (never silent, see the end).
            let _ = child.kill();
            let _ = child.wait();
            skipped.push(nth);
            let _ = std::fs::remove_dir_all(&dir);
            continue;
        }
        let _ = child.wait();
        assert_chain(&dir, &format!("nth={nth}"));
        let s = snaps(&dir);
        let backup = fresh_dir(&format!("s4b-{nth}"));
        copy_dir(&dir, &backup);
        let st = restart_views(&dir, acked + 20)
            .unwrap_or_else(|e| panic!("nth={nth} : récupération impossible : {e}"));
        let present = (1..=acked).filter(|i| st.contains_key(i)).count() as u128;
        if strict() {
            assert_eq!(present, acked, "nth={nth} : ACK strict perdu");
        }
        let contiguous = (1..=present).all(|i| st.contains_key(&i));
        assert!(contiguous, "nth={nth} : trou dans les jobs présents");
        // With 2 generations and at least 2 snapshots: corruption of the most recent after the crash.
        if gens() >= 2 && s.len() >= 2 {
            let newest = *s.last().unwrap();
            let p = snap_path(&backup, newest);
            let mut data = std::fs::read(&p).unwrap();
            let mid = data.len() / 2;
            data[mid] ^= 0xFF;
            std::fs::write(&p, data).unwrap();
            let st2 = restart_views(&backup, acked + 20)
                .unwrap_or_else(|e| panic!("nth={nth} : repli impossible : {e}"));
            if strict() {
                assert_eq!(
                    (1..=acked).filter(|i| st2.contains_key(i)).count() as u128,
                    acked,
                    "nth={nth} : repli, ACK strict perdu"
                );
            }
        }
        println!("nth={nth}: acked={acked} présents={present} snapshots={s:?}");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&backup);
    }
    println!("rangs non atteints : {skipped:?}");
    assert!(
        skipped.iter().all(|n| *n > 10),
        "rangs 1 à 10 tous requis : non atteints {skipped:?}"
    );
}
