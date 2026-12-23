//! C2.2 B1: independent AD-4 witness. The shard fsync is held (HOLD_SYNC); no reservation (ClaimBatch, Dispatch)
//! must be returned before its release, in Balanced and Strict. Memory serves as the volatile control.
//! A single test: the blocking points are process-global. Output: `AD4 <scenario> <key>=<value>`.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::{HOLD_SYNC, SYNC_BLOCKED};
use std::net::TcpStream;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

static VIOLATIONS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

fn violation(msg: String) {
    println!("AD4 VIOLATION {msg}");
    VIOLATIONS.lock().unwrap().push(msg);
}

const SILENCE: Duration = Duration::from_millis(400);
const PATIENCE: Duration = Duration::from_secs(5);

fn start(mode: Durability, shards: usize, cap: usize, tag: &str) -> (Server, TcpStream) {
    let dir =
        std::env::temp_dir().join(format!("c22-ad4-{tag}-{}-{}", std::process::id(), now_ms()));
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.limits.max_payload_bytes = 100;
    cfg.limits.claim_response_max_bytes = cap;
    cfg.storage.durability = mode;
    if mode != Durability::Memory {
        cfg.storage.sync_interval_ms = 5;
        cfg.storage.data_dir = Some(dir.to_string_lossy().into());
    }
    let server = Server::start(cfg).unwrap();
    let s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    (server, s)
}

fn send(s: &mut TcpStream, rid: u64, req: &Request) {
    write_frame(s, &req.to_frame(rid)).unwrap();
}

fn recv(s: &mut TcpStream, wait: Duration) -> Option<(u64, Response)> {
    s.set_read_timeout(Some(wait)).unwrap();
    let f = read_frame(s, 1 << 24).ok()?;
    Some((f.request_id, Response::decode(f.msg_type, &f.body).unwrap()))
}

fn push(id: u128, key: &[u8]) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: key.to_vec(),
        payload: vec![3; 10],
    })
}

fn key_for(shard: usize, shards: usize) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for(1, k, shards) == shard)
        .unwrap()
}

fn wait_blocked(shard: u16) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while SYNC_BLOCKED.load(SeqCst) & (1 << shard) == 0 {
        assert!(
            Instant::now() < deadline,
            "AD4: le writer du shard {shard} n'a pas atteint le fsync (activation non démontrée)"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn seed(s: &mut TcpStream, jobs: &[(u128, Vec<u8>)]) {
    for (i, (id, k)) in jobs.iter().enumerate() {
        send(s, 1000 + i as u64, &push(*id, k));
        let (_, r) = recv(s, PATIENCE).expect("push");
        assert!(matches!(r, Response::Push(_)), "{r:?}");
    }
}

fn dispatch_supported() -> bool {
    !(std::env::var("SOLID_ENGINE_REACTORS").is_ok()
        && std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_err())
}

/// ClaimBatch with fsync held on `held`: silence while held, then the full response. Returns the number of jobs.
fn claim_scenario(
    mode: Durability,
    shards: usize,
    held: u16,
    cap: usize,
    expect: usize,
    tag: &str,
) {
    let (server, mut s) = start(mode, shards, cap, tag);
    let jobs: Vec<(u128, Vec<u8>)> = (0..6u128)
        .map(|i| (i + 1, key_for((i as usize) % shards, shards)))
        .collect();
    seed(&mut s, &jobs);
    let durable = mode != Durability::Memory;
    if durable {
        HOLD_SYNC.store(1 << held, SeqCst);
    }
    send(
        &mut s,
        1,
        &Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 60_000,
            max: 10,
            wait_ms: 0,
        },
    );
    if durable {
        wait_blocked(held);
        let early = recv(&mut s, SILENCE);
        let mut first = early;
        if first.is_some() {
            violation(format!(
                "{tag}: réservation rendue avant le fsync du shard {held}"
            ));
        }
        HOLD_SYNC.store(0, SeqCst);
        if first.is_none() {
            first = recv(&mut s, PATIENCE);
        }
        let (rid, r) = first.expect("réponse après libération");
        let Response::ClaimBatch(js) = r else {
            panic!("{r:?}")
        };
        assert_eq!((rid, js.len()), (1, expect), "{tag}");
        println!("AD4 {tag} mode={mode:?} shards={shards} held={held} reservations={} verdict=silence_puis_reponse", js.len());
        server.shutdown();
        return;
    }
    let (rid, r) = recv(&mut s, PATIENCE).expect("réponse après libération");
    let Response::ClaimBatch(js) = r else {
        panic!("{r:?}")
    };
    assert_eq!(rid, 1);
    assert_eq!(js.len(), expect, "{tag}");
    println!("AD4 {tag} mode={mode:?} shards={shards} reservations={} verdict=reponse_immediate_(volatil)", js.len());
    server.shutdown();
}

fn dispatch_scenario(mode: Durability, tag: &str) {
    let (server, mut s) = start(mode, 1, 8 << 20, tag);
    let jobs: Vec<(u128, Vec<u8>)> = (0..5u128).map(|i| (i + 1, vec![])).collect();
    seed(&mut s, &jobs);
    let durable = mode != Durability::Memory;
    if durable {
        HOLD_SYNC.store(1, SeqCst);
    }
    send(
        &mut s,
        7,
        &Request::Subscribe {
            channel_id: 1,
            lease_ms: 60_000,
            credits: 5,
        },
    );
    let mut got = 0usize;
    let mut subscribed = false;
    if durable {
        wait_blocked(0);
        let t = Instant::now();
        while t.elapsed() < SILENCE {
            if let Some((_, r)) = recv(&mut s, Duration::from_millis(50)) {
                match r {
                    Response::Subscribed => subscribed = true,
                    Response::Dispatch(j) => {
                        got += j.len();
                        violation(format!(
                            "{tag}: Dispatch de {} job(s) avant le fsync",
                            j.len()
                        ));
                    }
                    r => panic!("{r:?}"),
                }
            }
        }
        HOLD_SYNC.store(0, SeqCst);
    }
    let deadline = Instant::now() + PATIENCE;
    while got < 5 && Instant::now() < deadline {
        match recv(&mut s, Duration::from_millis(200)) {
            Some((_, Response::Subscribed)) => subscribed = true,
            Some((_, Response::Dispatch(j))) => got += j.len(),
            Some((_, r)) => panic!("{r:?}"),
            None => {}
        }
    }
    assert!(
        subscribed && got == 5,
        "{tag}: subscribed={subscribed} got={got}"
    );
    println!("AD4 {tag} mode={mode:?} dispatched={got}");
    server.shutdown();
}

#[test]
fn m6_ad4_reservations_never_released_before_their_own_fsync() {
    for mode in [Durability::Balanced, Durability::Strict] {
        let m = format!("{mode:?}").to_lowercase();
        // One shard, 6 reservations in one response.
        claim_scenario(mode, 1, 0, 8 << 20, 6, &format!("{m}_single"));
        // Partial result: only 3 jobs fit (4 + 3 * 58 = 178).
        claim_scenario(mode, 1, 0, 178, 3, &format!("{m}_partial3"));
        // Two shards, distinct local proofs: the other shard's fsync releases nothing.
        claim_scenario(mode, 2, 0, 8 << 20, 6, &format!("{m}_two_shards_hold0"));
        claim_scenario(mode, 2, 1, 8 << 20, 6, &format!("{m}_two_shards_hold1"));
        if dispatch_supported() {
            dispatch_scenario(mode, &format!("{m}_dispatch"));
        } else {
            println!("AD4 {m}_dispatch IGNORE (REACTORS=1 sans mode direct : Dispatch non pris en charge)");
        }
    }
    // Memory control: immediate response, no WAL.
    claim_scenario(Durability::Memory, 1, 0, 8 << 20, 6, "memory_single");
    if dispatch_supported() {
        dispatch_scenario(Durability::Memory, "memory_dispatch");
    }
    let v = VIOLATIONS.lock().unwrap();
    assert!(v.is_empty(), "AD4 : {} violation(s) : {:?}", v.len(), *v);
}
