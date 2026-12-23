//! C2.1: targeted witnesses. Each fact is printed `C21 <witness> <key>=<value>`; assertions cover the
//! invariants (rejections without mutation, E.3 order, refusal of corrupted/missing files). Feature `snapshot-fault-injection`.

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

type C = Client<TcpStream>;

fn out(w: &str, k: &str, v: impl std::fmt::Debug) {
    println!("C21 {w} {k}={v:?}");
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("c21-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(d: &Path, mode: Durability) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = 1;
    c.storage.durability = mode;
    if mode != Durability::Memory {
        c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
    }
    c
}

fn conn(s: &Server) -> C {
    Client::connect_tcp(s.tcp_addr().unwrap()).unwrap()
}

fn pr(id: u128, payload: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: vec![],
        payload: payload.to_vec(),
    }
}

fn push(c: &mut C, p: PushRequest) -> PushOutcome {
    match c.call(&Request::PushJob(p)).unwrap() {
        Response::Push(o) => o,
        r => panic!("{r:?}"),
    }
}

fn claim(c: &mut C) -> Option<ClaimedJob> {
    match c
        .call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::Claim(j) => j,
        r => panic!("{r:?}"),
    }
}

fn res(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

fn state(c: &mut C, id: u128) -> String {
    match c.call(&Request::GetJob { job_id: id }).unwrap() {
        Response::Job(v) => format!("{:?}/att={}/fence={}", v.state, v.attempts, v.fencing_token),
        Response::Error(e) => format!("ERR {:?}", e.code),
        r => format!("?{r:?}"),
    }
}

fn code(r: Response) -> String {
    match r {
        Response::Error(e) => format!("{:?}", e.code),
        Response::Ack => "OK".into(),
        r => format!("OK?{r:?}"),
    }
}

fn crc32(d: &[u8]) -> u32 {
    let mut c = !0u32;
    for b in d {
        c ^= *b as u32;
        for _ in 0..8 {
            c = if c & 1 != 0 {
                (c >> 1) ^ 0xEDB8_8320
            } else {
                c >> 1
            };
        }
    }
    !c
}

fn inc_path(d: &Path) -> PathBuf {
    d.join("data").join("shard-0").join("INCARNATION")
}

fn read_inc(d: &Path) -> Option<u32> {
    let b = std::fs::read(inc_path(d)).ok()?;
    solid_engine_storage::incarnation::decode(0, &b).ok()
}

fn write_inc_raw(d: &Path, b: &[u8]) {
    std::fs::write(inc_path(d), b).unwrap();
}

fn forged(inc: u32, version: u32) -> Vec<u8> {
    let mut b = solid_engine_storage::incarnation::encode(0, inc).to_vec();
    b[8..12].copy_from_slice(&version.to_le_bytes());
    let c = crc32(&b[..20]);
    b[20..].copy_from_slice(&c.to_le_bytes());
    b
}

/// First durable cycle: a claimed job (incarnation token >= 1), server stopped cleanly.
fn seed(d: &Path, mode: Durability) -> ClaimedJob {
    let s = Server::start(cfg(d, mode)).unwrap();
    let mut c = conn(&s);
    push(&mut c, pr(7, b"gen1"));
    let t = claim(&mut c).unwrap();
    drop(c);
    s.shutdown();
    t
}

fn start_err(d: &Path, mode: Durability) -> Option<String> {
    match Server::start(cfg(d, mode)) {
        Ok(s) => {
            s.shutdown();
            None
        }
        Err(e) => Some(e.to_string()),
    }
}

#[test]
fn c21_lifecycle_and_old_reservations_durable() {
    for (name, mode) in [
        ("balanced", Durability::Balanced),
        ("strict", Durability::Strict),
    ] {
        let w = format!("LIFE.{name}");
        for op in 0..4 {
            let d = dir("life");
            let t1 = seed(&d, mode);
            assert_eq!(read_inc(&d), Some(1));
            assert_eq!(t1.fencing_token >> 32, 1);
            let s = Server::start(cfg(&d, mode)).unwrap();
            let mut c = conn(&s);
            let inc = read_inc(&d).unwrap();
            assert!(inc >= 2);
            // The reservation claimed before the restart is invalidated by recovery: the job is ready again.
            let before = state(&mut c, 7);
            let t2 = claim(&mut c);
            let r = res(&t1);
            let old = match op {
                0 => code(c.call(&Request::AckJob(r)).unwrap()),
                1 => code(
                    c.call(&Request::NackJob {
                        reservation: r,
                        kind: NackKind::Retry { delay_ms: Some(0) },
                    })
                    .unwrap(),
                ),
                2 => code(
                    c.call(&Request::NackJob {
                        reservation: r,
                        kind: NackKind::Fail,
                    })
                    .unwrap(),
                ),
                _ => code(
                    c.call(&Request::ExtendLease {
                        reservation: r,
                        lease_ms: 120_000,
                    })
                    .unwrap(),
                ),
            };
            let after = state(&mut c, 7);
            out(
                &w,
                &format!("op{op}.inc={inc}.before/old_result/after"),
                (&before, &old, &after),
            );
            assert_eq!(old, "StaleReservation");
            let t2 = t2.expect("job reclaimable");
            assert_eq!(t2.fencing_token >> 32, inc as u64);
            assert_ne!(
                (t2.reservation_id, t2.fencing_token),
                (t1.reservation_id, t1.fencing_token)
            );
            // valid current reservation
            assert_eq!(code(c.call(&Request::AckJob(res(&t2))).unwrap()), "OK");
            drop(c);
            s.shutdown();
            for _ in 0..3 {
                Server::start(cfg(&d, mode)).unwrap().shutdown();
            }
            out(
                &w,
                &format!("op{op}.incarnation_after_3_more_restarts"),
                read_inc(&d),
            );
            assert_eq!(read_inc(&d), Some(inc + 3));
        }
    }
}

#[test]
fn c21_memory_old_reservation() {
    // Memory: volatile state, same job_id re-pushed, same reservation counter; the old token must be refused.
    let mut fences = vec![];
    let mut old = None;
    for i in 0..6 {
        let d = dir("mem");
        let s = Server::start(cfg(&d, Durability::Memory)).unwrap();
        let mut c = conn(&s);
        push(&mut c, pr(7, b"x"));
        let t = claim(&mut c).unwrap();
        fences.push(t.fencing_token >> 32);
        if let Some(o) = &old {
            let r: Reservation = res(o);
            let a = code(c.call(&Request::AckJob(r)).unwrap());
            let n = code(
                c.call(&Request::NackJob {
                    reservation: r,
                    kind: NackKind::Fail,
                })
                .unwrap(),
            );
            let e = code(
                c.call(&Request::ExtendLease {
                    reservation: r,
                    lease_ms: 1000,
                })
                .unwrap(),
            );
            out("MEM", &format!("run{i}.old_ack/nack/extend"), (&a, &n, &e));
            assert_eq!(
                (a.as_str(), n.as_str(), e.as_str()),
                ("StaleReservation", "StaleReservation", "StaleReservation")
            );
            assert!(state(&mut c, 7).starts_with("Claimed"));
            assert_eq!(code(c.call(&Request::AckJob(res(&t))).unwrap()), "OK");
        }
        if old.is_none() {
            old = Some(t);
        }
        drop(c);
        s.shutdown();
    }
    out("MEM", "incarnations", &fences);
    assert!(fences.iter().all(|f| *f >= 1));
}

#[test]
fn c21_auto_ids_single_and_batch() {
    for (name, mode) in [
        ("memory", Durability::Memory),
        ("balanced", Durability::Balanced),
        ("strict", Durability::Strict),
    ] {
        let d = dir("auto");
        let s = Server::start(cfg(&d, mode)).unwrap();
        let mut c = conn(&s);
        let mut ids = std::collections::HashSet::new();
        for i in 0..50 {
            let o = push(&mut c, pr(0, format!("a{i}").as_bytes()));
            assert!(!o.duplicate, "auto id jamais duplicate");
            assert!(ids.insert(o.job_id));
        }
        let batch: Vec<_> = (0..100)
            .map(|i| pr(0, format!("b{i}").as_bytes()))
            .collect();
        match c.call(&Request::PushBatch(batch)).unwrap() {
            Response::PushBatch(rs) => {
                assert_eq!(rs.len(), 100);
                for r in rs {
                    let o = r.expect("push batch ok");
                    assert!(!o.duplicate && ids.insert(o.job_id));
                }
            }
            r => panic!("{r:?}"),
        }
        // legitimate explicit duplicate
        assert!(!push(&mut c, pr(12345, b"e")).duplicate);
        assert!(push(&mut c, pr(12345, b"e")).duplicate);
        out("AUTO", &format!("{name}.distinct_ids"), ids.len());
        drop(c);
        s.shutdown();
    }
}

#[test]
fn c21_incarnation_file_anomalies() {
    let mode = Durability::Balanced;
    // missing on a state with an incarnation token: definitive refusal, no recreation
    let d = dir("anom");
    seed(&d, mode);
    std::fs::remove_file(inc_path(&d)).unwrap();
    let e = start_err(&d, mode);
    out("ANOM", "missing_after_use", &e);
    assert!(e.is_some());
    assert!(!inc_path(&d).exists(), "jamais recréé silencieusement");
    // corrupted / truncated / unknown version / wrong shard / extension: refusal, file kept byte for byte
    let good = solid_engine_storage::incarnation::encode(0, 1).to_vec();
    let mut flipped = good.clone();
    flipped[16] ^= 0x01;
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("truncated", good[..10].to_vec()),
        ("empty", vec![]),
        ("bitflip", flipped),
        ("unknown_version", forged(1, 2)),
        ("zero_incarnation", forged(0, 1)),
        (
            "wrong_shard",
            solid_engine_storage::incarnation::encode(5, 1).to_vec(),
        ),
        ("extended", [good.clone(), vec![0]].concat()),
    ];
    for (n, bytes) in cases {
        let d = dir("anom2");
        seed(&d, mode);
        write_inc_raw(&d, &bytes);
        let e = start_err(&d, mode);
        out("ANOM", n, &e);
        assert!(e.is_some(), "{n}: doit être refusé");
        assert_eq!(
            std::fs::read(inc_path(&d)).unwrap(),
            bytes,
            "{n}: fichier préservé"
        );
    }
    // first initialization: empty directory
    let d = dir("anom3");
    let e = start_err(&d, mode);
    assert!(e.is_none());
    assert_eq!(read_inc(&d), Some(1));
    // migration: non-empty state without an incarnation token and without a file
    let d = dir("anom4");
    {
        let s = Server::start(cfg(&d, mode)).unwrap();
        let mut c = conn(&s);
        push(&mut c, pr(9, b"hist"));
        drop(c);
        s.shutdown();
    }
    std::fs::remove_file(inc_path(&d)).unwrap();
    // historical directory: ENGINE_GEN (after AD-5) did not exist either
    std::fs::remove_file(d.join("data").join("ENGINE_GEN")).unwrap();
    let e = start_err(&d, mode);
    out("ANOM", "migration_unattested", &e);
    assert!(e.is_some() && !inc_path(&d).exists());
    std::env::set_var("SOLID_ENGINE_INCARNATION_MIGRATE", "1");
    let e = start_err(&d, mode);
    std::env::remove_var("SOLID_ENGINE_INCARNATION_MIGRATE");
    out("ANOM", "migration_attested", (&e, read_inc(&d)));
    // G3 (D1345): the operator attestation no longer allows migrating a historical state without INCARNATION: refusal, nothing written.
    assert!(e.is_some() && !inc_path(&d).exists());
    // leftover tmp: replaced, never taken as proof
    let d = dir("anom5");
    seed(&d, mode);
    std::fs::write(d.join("data/shard-0/INCARNATION.tmp"), forged(99, 1)).unwrap();
    assert!(start_err(&d, mode).is_none());
    assert_eq!(read_inc(&d), Some(2));
    // maximum incarnation
    let d = dir("anom6");
    seed(&d, mode);
    write_inc_raw(&d, &forged(u32::MAX - 1, 1));
    assert!(start_err(&d, mode).is_none());
    assert_eq!(read_inc(&d), Some(u32::MAX));
    let e = start_err(&d, mode);
    out("ANOM", "max_incarnation_refused", &e);
    assert!(e.is_some());
    assert_eq!(read_inc(&d), Some(u32::MAX));
}

// ---------------------------------------------------------------------------------------------------------
// Injected failures and order oracle (child process: environment variables are specific to the child).
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn(d: &Path, mode: &str, port: u16, fault: Option<&str>) -> std::process::Child {
    let toml = format!(
        "[server]\ntcp_addr = \"127.0.0.1:{port}\"\n[engine]\nshards = 1\n[storage]\ndurability = \"{mode}\"\ndata_dir = \"{}\"\nsync_interval_ms = 10\n",
        d.join("data").display()
    );
    let f = d.join("cfg.toml");
    std::fs::write(&f, toml).unwrap();
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
    cmd.args(["--config", f.to_str().unwrap()]).stderr(
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(d.join("stderr.log"))
            .unwrap(),
    );
    if let Some(f) = fault {
        cmd.env("SOLID_ENGINE_TEST_INC_FAULT", f);
    }
    cmd.spawn().unwrap()
}

fn wait_listen(port: u16, max: Duration) -> bool {
    let t0 = Instant::now();
    while t0.elapsed() < max {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

fn wal_files(d: &Path) -> Vec<PathBuf> {
    let mut v: Vec<_> = std::fs::read_dir(d.join("data/shard-0"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
        .collect();
    v.sort();
    v
}

#[test]
fn c21_injected_faults_close_admissions() {
    for mode in ["balanced", "strict"] {
        for point in ["write", "sync_file", "rename", "sync_dir"] {
            for action in ["err", "crash"] {
                let k = format!("{mode}.{point}.{action}");
                let d = dir("flt");
                let m = if mode == "balanced" {
                    Durability::Balanced
                } else {
                    Durability::Strict
                };
                seed(&d, m);
                let prev = read_inc(&d);
                let port = free_port();
                let mut ch = spawn(&d, mode, port, Some(&format!("{point}:{action}")));
                let listened = wait_listen(port, Duration::from_millis(1500));
                let st = ch.try_wait().unwrap();
                let _ = ch.kill();
                let _ = ch.wait();
                let after = read_inc(&d);
                out("FLT", &k, (listened, st.map(|s| s.code()), prev, after));
                assert!(!listened, "{k}: admissions jamais ouvertes");
                let ok = match point {
                    "write" | "sync_file" | "rename" => after == prev,
                    _ => after == prev || after == prev.map(|p| p + 1), // published but not proven durable
                };
                assert!(ok, "{k}: fichier final cohérent");
                // recovery without fault: incarnation strictly greater than anything that may have been published
                let port = free_port();
                let mut ch = spawn(&d, mode, port, None);
                assert!(wait_listen(port, Duration::from_secs(10)), "{k}: reprise");
                let end = read_inc(&d).unwrap();
                let _ = ch.kill();
                let _ = ch.wait();
                out("FLT", &format!("{k}.after_recovery"), end);
                assert!(end > after.unwrap().max(prev.unwrap()) || end == after.unwrap() + 1);
                assert!(end > prev.unwrap());
            }
        }
    }
}

#[test]
fn c21_order_oracle_admissions_after_incarnation_and_before_wal_repair() {
    let d = dir("ord");
    seed(&d, Durability::Balanced);
    // recovery rewrites the WAL (invalidation of the claimed reservation): this write must follow INCARNATION
    let last = wal_files(&d).pop().unwrap();
    let len_torn = std::fs::metadata(&last).unwrap().len();
    let prev = read_inc(&d).unwrap();
    let port = free_port();
    let mut ch = spawn(&d, "balanced", port, Some("after_sync_dir:sleep"));
    std::thread::sleep(Duration::from_millis(1200));
    let inc_mid = read_inc(&d);
    let len_mid = std::fs::metadata(&last).unwrap().len();
    let listening_mid = TcpStream::connect(("127.0.0.1", port)).is_ok();
    out(
        "ORD",
        "during_window(inc, wal_len_torn/mid, listening)",
        (inc_mid, len_torn, len_mid, listening_mid),
    );
    println!(
        "C21 ORD child_stderr={:?}",
        std::fs::read_to_string(d.join("stderr.log")).unwrap_or_default()
    );
    assert_eq!(inc_mid, Some(prev + 1), "INCARNATION publié et valide");
    assert_eq!(
        len_mid, len_torn,
        "aucune écriture de récupération avant l'incarnation"
    );
    assert!(!listening_mid, "admissions fermées pendant l'établissement");
    assert!(wait_listen(port, Duration::from_secs(10)));
    let len_end = std::fs::metadata(&last).unwrap().len();
    out("ORD", "after_open(wal_len)", len_end);
    assert!(
        len_end > len_torn,
        "précondition : écriture de récupération observée après ouverture"
    );
    let _ = ch.kill();
    let _ = ch.wait();
}
