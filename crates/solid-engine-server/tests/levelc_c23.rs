//! Level C — C-2.3: callback finalization on writer death. Features `levelc-fault` + `snapshot-fault-injection`.
//! Sequential tests (`--test-threads=1`). Oracle: one and only one response per admitted request (never silence,
//! never a duplicate), Known preserved (sync succeeded before the panic), Unknown otherwise (never an unproven success),
//! admissions refused after failure, healthy shard active. The client receiving `Internal` is not enough: we also check
//! the message ("outcome unknown"), the absence of duplicates and the durable state (`AfterSyncOk` flag).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::engine::fault;
use solid_engine_server::Server;
use solid_engine_storage::levelc::{self, Kind, Op, Phase, Rule};
use solid_engine_storage::{HOLD_SYNC, SYNC_BLOCKED};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "solid-levelc23-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}
fn start(mode: Durability, shards: usize, d: &std::path::Path) -> (Server, TcpStream) {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(d.to_string_lossy().into());
    let server = Server::start(cfg).unwrap();
    let s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    (server, s)
}
fn stop(server: Server) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| server.shutdown()));
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(15)).is_ok()
}
fn push(id: u128, key: &[u8]) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: key.to_vec(),
        payload: vec![7; 16],
    })
}
fn claim() -> Request {
    Request::ClaimNextJob {
        channel_id: 1,
        lease_ms: 60_000,
        wait_ms: 0,
    }
}
fn send(s: &mut TcpStream, rid: u64, req: &Request) {
    write_frame(s, &req.to_frame(rid)).unwrap();
}
fn recv(s: &mut TcpStream, wait: Duration) -> Option<(u64, Response)> {
    s.set_read_timeout(Some(wait)).unwrap();
    let f = read_frame(s, 1 << 20).ok()?;
    Some((f.request_id, Response::decode(f.msg_type, &f.body).ok()?))
}
fn rt(s: &mut TcpStream, rid: u64, req: &Request, wait: Duration) -> Option<Response> {
    send(s, rid, req);
    while let Some((r, resp)) = recv(s, wait) {
        if r == rid {
            return Some(resp);
        }
    }
    None
}
#[derive(Debug, PartialEq, Clone)]
enum K {
    Ok,
    Unknown,
    OtherErr(String),
    Silence,
}
fn kind(r: &Option<Response>) -> K {
    match r {
        None => K::Silence,
        Some(Response::Error(e)) if e.message.contains("outcome unknown") => K::Unknown,
        Some(Response::Error(e)) => K::OtherErr(e.message.clone()),
        Some(Response::Push(_)) | Some(Response::Claim(Some(_))) => K::Ok,
        Some(o) => K::OtherErr(format!("{o:?}").chars().take(40).collect()),
    }
}
fn extra_frames(s: &mut TcpStream) -> usize {
    let mut n = 0;
    while recv(s, Duration::from_millis(300)).is_some() {
        n += 1;
    }
    n
}
const T: Duration = Duration::from_secs(6);

#[derive(Clone, Copy, Debug)]
enum Fault {
    AppendBefore,
    AppendPartial,
    AppendFull,
    SyncAfterFullPanic,
    AfterSyncOk,
}

/// W-C-WD-1..5, 10: single victim request, writer panic at each boundary.
fn scenario(mode: Durability, victim_claim: bool, f: Fault) -> bool {
    let name = format!(
        "{mode:?}_{}_{f:?}",
        if victim_claim { "Claim" } else { "Push" }
    );
    let d = dir(&name);
    levelc::reset();
    fault::WRITER_PANIC_AFTER_SYNC_OK.store(false, SeqCst);
    let (server, mut s) = start(mode, 1, &d);
    let mut before = vec![];
    for j in 1..=6u128 {
        before.push(kind(&rt(&mut s, j as u64, &push(j, b""), T)));
    }
    let pre_ok = before.iter().all(|k| *k == K::Ok);
    std::thread::sleep(Duration::from_millis(150));
    match f {
        Fault::AppendBefore => levelc::arm(Rule::new(0, Op::Append, 1, Kind::Panic, Phase::Before)),
        Fault::AppendPartial => {
            levelc::arm(Rule::new(0, Op::Append, 1, Kind::Panic, Phase::Partial(40)))
        }
        Fault::AppendFull => {
            levelc::arm(Rule::new(0, Op::Append, 1, Kind::Panic, Phase::AfterFull))
        }
        Fault::SyncAfterFullPanic => {
            levelc::arm(Rule::new(0, Op::Sync, 1, Kind::Panic, Phase::AfterFull))
        }
        Fault::AfterSyncOk => fault::WRITER_PANIC_AFTER_SYNC_OK.store(true, SeqCst),
    }
    let t0 = Instant::now();
    let v = rt(
        &mut s,
        50,
        &if victim_claim { claim() } else { push(50, b"") },
        T,
    );
    let (vk, vms) = (kind(&v), t0.elapsed().as_millis());
    let dup = extra_frames(&mut s);
    let later: Vec<K> = (0..3u64)
        .map(|i| {
            kind(&rt(
                &mut s,
                60 + i,
                &push(100 + i as u128, b""),
                Duration::from_secs(3),
            ))
        })
        .collect();
    let mut s2 = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    let newconn = kind(&rt(&mut s2, 70, &push(200, b""), Duration::from_secs(3)));
    let stats = kind(&rt(
        &mut s2,
        71,
        &Request::GetQueueStats {
            channel_id: Some(1),
        },
        Duration::from_secs(3),
    ));
    let fired = match f {
        Fault::AppendBefore | Fault::AppendPartial | Fault::AppendFull => {
            levelc::fired(0, Op::Append)
        }
        Fault::SyncAfterFullPanic => levelc::fired(0, Op::Sync),
        Fault::AfterSyncOk => !fault::WRITER_PANIC_AFTER_SYNC_OK.load(SeqCst),
    };
    let clean = stop(server);
    levelc::reset();
    let want = if matches!(f, Fault::AfterSyncOk) {
        K::Ok
    } else {
        K::Unknown
    };
    let err = |k: &K| matches!(k, K::OtherErr(_) | K::Unknown);
    let ok = fired
        && pre_ok
        && vk == want
        && dup == 0
        && later.iter().all(err)
        && err(&newconn)
        && err(&stats)
        && clean;
    println!("RESULT c23 {name} precondition_faute={fired} anciennes_reponses_ok={pre_ok} victime={vk:?}@{vms}ms attendu={want:?} doublons={dup} suivantes={later:?} nouvelle_connexion={newconn:?} stats={stats:?} arret_propre={clean} conforme={ok}");
    let _ = std::fs::remove_dir_all(&d);
    ok
}

#[test]
fn c23_single_victim() {
    use Durability::*;
    let mut all = true;
    for f in [
        Fault::AppendBefore,
        Fault::AppendPartial,
        Fault::AppendFull,
        Fault::SyncAfterFullPanic,
        Fault::AfterSyncOk,
    ] {
        all &= scenario(Strict, false, f);
        all &= scenario(Strict, true, f);
        all &= scenario(Balanced, true, f);
    }
    assert!(all);
}

/// W-C-WD-4/6/7: a batch held at sync (SYNC_BLOCKED barrier), other batches queued (3 pipelined requests + 2 connections),
/// writer panic on release. Each request receives exactly one "outcome unknown" response.
fn hold_case(mode: Durability, victim_claim: bool) -> bool {
    let name = format!(
        "hold_{mode:?}_{}",
        if victim_claim { "Claim" } else { "Push" }
    );
    let d = dir(&name);
    levelc::reset();
    let (server, mut a) = start(mode, 1, &d);
    let addr = server.tcp_addr().unwrap();
    let mut b = TcpStream::connect(addr).unwrap();
    for j in 1..=20u128 {
        assert_eq!(kind(&rt(&mut a, j as u64, &push(j, b""), T)), K::Ok);
    }
    std::thread::sleep(Duration::from_millis(150));
    let mk = |i: u64| {
        if victim_claim {
            claim()
        } else {
            push(1000 + i as u128, b"")
        }
    };
    // Request already authorized before the hold: its content must not change.
    let authorized = kind(&rt(&mut a, 5, &mk(5), T));
    HOLD_SYNC.store(1, SeqCst);
    for i in 10..13u64 {
        send(&mut a, i, &mk(i));
    }
    let t = Instant::now();
    while SYNC_BLOCKED.load(SeqCst) & 1 == 0 && t.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(1));
    }
    let blocked = SYNC_BLOCKED.load(SeqCst) & 1 != 0;
    levelc::arm(Rule::new(0, Op::Sync, 1, Kind::Panic, Phase::Before));
    for i in 13..15u64 {
        send(&mut a, i, &mk(i));
    }
    for i in 20..22u64 {
        send(&mut b, i, &mk(i));
    }
    std::thread::sleep(Duration::from_millis(400));
    let early_a = recv(&mut a, Duration::from_millis(100)).is_some();
    let early_b = recv(&mut b, Duration::from_millis(100)).is_some();
    HOLD_SYNC.store(0, SeqCst);
    let mut got: std::collections::BTreeMap<u64, Vec<K>> = Default::default();
    let end = Instant::now() + Duration::from_secs(8);
    let want_a: Vec<u64> = (10..15).collect();
    let want_b: Vec<u64> = (20..22).collect();
    let total = want_a.len() + want_b.len();
    while got.values().map(Vec::len).sum::<usize>() < total && Instant::now() < end {
        for (s, w) in [(&mut a, &want_a), (&mut b, &want_b)] {
            if let Some((rid, r)) = recv(s, Duration::from_millis(100)) {
                if w.contains(&rid) {
                    got.entry(rid).or_default().push(kind(&Some(r)));
                }
            }
        }
    }
    let (da, db) = (extra_frames(&mut a), extra_frames(&mut b));
    let fired = levelc::fired(0, Op::Sync);
    let clean = stop(server);
    levelc::reset();
    let once = want_a.iter().chain(&want_b).all(|r| {
        got.get(r)
            .is_some_and(|v| v.len() == 1 && v[0] == K::Unknown)
    });
    let ok = blocked
        && !early_a
        && !early_b
        && fired
        && authorized == K::Ok
        && once
        && da == 0
        && db == 0
        && clean;
    println!("RESULT c23 {name} barriere_sync_atteinte={blocked} reponses_avant_liberation={} faute_declenchee={fired} deja_autorisee={authorized:?} reponses={:?} doublons={} arret_propre={clean} conforme={ok}", early_a || early_b, got.iter().map(|(k, v)| format!("{k}:{v:?}")).collect::<Vec<_>>(), da + db);
    let _ = std::fs::remove_dir_all(&d);
    ok
}

#[test]
fn c23_held_batches() {
    use Durability::*;
    let mut all = hold_case(Strict, false);
    all &= hold_case(Balanced, true);
    assert!(all);
}

/// W-C-WD-11: the death of shard 0's writer does not stop shard 1.
#[test]
fn c23_isolation() {
    let d = dir("iso");
    levelc::reset();
    let (server, mut s) = start(Durability::Strict, 2, &d);
    let key = |sh: usize| -> Vec<u8> {
        (0u32..)
            .map(|i| i.to_le_bytes().to_vec())
            .find(|k| shard_for(1, k, 2) == sh)
            .unwrap()
    };
    let (k0, k1) = (key(0), key(1));
    levelc::arm(Rule::new(0, Op::Append, 1, Kind::Panic, Phase::Before));
    let r0 = kind(&rt(&mut s, 1, &push(1, &k0), T));
    let r0b = kind(&rt(&mut s, 2, &push(2, &k0), Duration::from_secs(3)));
    let ok1 = (10..15u128)
        .filter(|i| kind(&rt(&mut s, *i as u64, &push(*i, &k1), T)) == K::Ok)
        .count();
    let stats = kind(&rt(
        &mut s,
        72,
        &Request::GetQueueStats {
            channel_id: Some(1),
        },
        Duration::from_secs(3),
    ));
    let fired = levelc::fired(0, Op::Append);
    let clean = stop(server);
    levelc::reset();
    let ok = fired
        && r0 == K::Unknown
        && matches!(r0b, K::OtherErr(_) | K::Unknown)
        && ok1 == 5
        && matches!(stats, K::OtherErr(_) | K::Unknown)
        && clean;
    println!("RESULT c23 isolation faute={fired} shard0_victime={r0:?} shard0_suivante={r0b:?} shard1_ok={ok1}/5 stats={stats:?} arret_propre={clean} conforme={ok}");
    let _ = std::fs::remove_dir_all(&d);
    assert!(ok);
}
