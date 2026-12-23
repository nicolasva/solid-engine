//! C2.4-c3 AD4 Exact: Exact ClaimNext/ClaimBatch (frames 23/24). The shard's fsync is held (HOLD_SYNC); no reservation
//! must be returned before its release, in Balanced and Strict; Memory = volatile control with no disk requirement. After release, the identity
//! of the reservation is re-read independently after restart (GetJobExact): reopening invalidates reservations (job `Ready`), but `attempts == 1` proves the claim was journaled, the Exact channel is unchanged and the old ACK is refused.
//! Exact Dispatch (SubscribeExact): same blocking points, plus an injected synchronization error. A single test: blocking points are process-global. No physical storage qualification.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::{HOLD_SYNC, SYNC_BLOCKED};
use std::net::TcpStream;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

static VIOLATIONS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
fn violation(m: String) {
    println!("AD4X VIOLATION {m}");
    VIOLATIONS.lock().unwrap().push(m);
}
const SILENCE: Duration = Duration::from_millis(400);
const PATIENCE: Duration = Duration::from_secs(5);

fn cfg(mode: Durability, shards: usize, cap: usize, dir: &std::path::Path) -> Config {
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
    cfg
}
fn connect(server: &Server) -> TcpStream {
    let mut s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    let Response::Capabilities(caps) = call(&mut s, 900, &Request::GetCapabilities) else {
        panic!()
    };
    assert_eq!(
        call(
            &mut s,
            901,
            &Request::BindExactInstance {
                instance: caps.instance
            }
        ),
        Response::Bound
    );
    s
}
fn send(s: &mut TcpStream, rid: u64, req: &Request) {
    write_frame(s, &req.to_frame(rid)).unwrap();
}
fn recv(s: &mut TcpStream, wait: Duration) -> Option<(u64, Response)> {
    s.set_read_timeout(Some(wait)).unwrap();
    let f = read_frame(s, 1 << 24).ok()?;
    Some((f.request_id, Response::decode(f.msg_type, &f.body).unwrap()))
}
fn call(s: &mut TcpStream, rid: u64, req: &Request) -> Response {
    send(s, rid, req);
    recv(s, PATIENCE).expect("réponse").1
}
fn wait_blocked(shard: u16) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while SYNC_BLOCKED.load(SeqCst) & (1 << shard) == 0 {
        assert!(
            Instant::now() < deadline,
            "AD4X: le writer du shard {shard} n'a pas atteint le fsync (activation non démontrée)"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn key_for(ch: ChannelRef, shard: usize, shards: usize) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for_ref(ch, k, shards) == shard)
        .unwrap()
}

/// `batch`: ClaimBatch (max 10) otherwise ClaimNext (1 job). Returns the reservations handed out.
fn scenario(
    mode: Durability,
    shards: usize,
    held: u16,
    cap: usize,
    batch: bool,
    expect: usize,
    tag: &str,
) {
    scenario_k(mode, (shards, held), cap, (batch, false), expect, tag)
}

/// `dispatch`: Exact subscription (`SubscribeExact`, 10 credits); reservations arrive as `Dispatch` frames.
/// `topology`: (shard count, held shard); `claim`: (`batch`, `dispatch`).
fn scenario_k(
    mode: Durability,
    topology: (usize, u16),
    cap: usize,
    claim: (bool, bool),
    expect: usize,
    tag: &str,
) {
    let (shards, held) = topology;
    let (batch, dispatch) = claim;
    let dir =
        std::env::temp_dir().join(format!("c3-ad4x-{tag}-{}-{}", std::process::id(), now_ms()));
    let server = Server::start(cfg(mode, shards, cap, &dir)).unwrap();
    let mut s = connect(&server);
    let Response::Channel { channel: ch, .. } =
        call(&mut s, 1, &Request::CreateChannel { name: "ad4".into() })
    else {
        panic!()
    };
    for i in 0..6u128 {
        let p = PushRequest {
            job_id: i + 1,
            channel_id: 0,
            priority: 0,
            max_attempts: 5,
            delay_ms: 0,
            partition_key: key_for(ch, (i as usize) % shards, shards),
            payload: vec![3; 10],
        };
        assert!(matches!(
            call(
                &mut s,
                10 + i as u64,
                &Request::PushJobExact {
                    channel: ch,
                    req: p
                }
            ),
            Response::Push(_)
        ));
    }
    let durable = mode != Durability::Memory;
    let req = if dispatch {
        Request::SubscribeExact {
            channel: ch,
            lease_ms: 60_000,
            credits: 10,
        }
    } else if batch {
        Request::ClaimBatchExact {
            channel: ch,
            lease_ms: 60_000,
            max: 10,
            wait_ms: 0,
        }
    } else {
        Request::ClaimNextJobExact {
            channel: ch,
            lease_ms: 60_000,
            wait_ms: 0,
        }
    };
    if durable {
        HOLD_SYNC.store(1 << held, SeqCst);
    }
    send(&mut s, 99, &req);
    if dispatch {
        // `Subscribed` is not a reservation: it is returned immediately; only `Dispatch` frames carry jobs.
        assert_eq!(
            recv(&mut s, PATIENCE).expect("Subscribed").1,
            Response::Subscribed
        );
    }
    let mut first = None;
    if durable {
        wait_blocked(held);
        first = recv(&mut s, SILENCE);
        if first.is_some() {
            violation(format!(
                "{tag}: réservation rendue avant le fsync du shard {held}"
            ));
        }
        HOLD_SYNC.store(0, SeqCst);
    }
    let (rid, r) = first
        .or_else(|| recv(&mut s, PATIENCE))
        .expect("réponse après libération");
    assert_eq!(rid, 99);
    let claimed: Vec<ClaimedJob> = match r {
        Response::ClaimBatch(js) | Response::Dispatch(js) => js,
        Response::Claim(Some(j)) => vec![j],
        other => panic!("{tag}: {other:?}"),
    };
    assert_eq!(claimed.len(), expect, "{tag}");
    println!("AD4X {tag} mode={mode:?} shards={shards} held={held} batch={batch} reservations={} verdict={}", claimed.len(), if durable { "silence_puis_reponse" } else { "reponse_immediate_(volatil)" });
    drop(s);
    server.shutdown();
    if !durable {
        return;
    }
    // Identity re-read after restart: Exact channel and fencing_token of the reservations handed out.
    let server = Server::start(cfg(mode, shards, cap, &dir)).unwrap();
    let mut s = connect(&server);
    let Response::Channel {
        channel: again,
        created,
    } = call(&mut s, 1, &Request::CreateChannel { name: "ad4".into() })
    else {
        panic!()
    };
    assert!(
        !created && again == ch,
        "{tag}: identité de channel stable après redémarrage"
    );
    for j in &claimed {
        let Response::JobExact(v) = call(
            &mut s,
            2,
            &Request::GetJobExact {
                channel: ch,
                job_id: j.job_id,
            },
        ) else {
            panic!("{tag}")
        };
        if v.attempts != 1 || v.channel != ch || v.state != JobState::Ready {
            violation(format!(
                "{tag}: claim du job {} non journalisé à l'identique ({v:?})",
                j.job_id
            ));
        }
        let old = Reservation {
            job_id: j.job_id,
            reservation_id: j.reservation_id,
            fencing_token: j.fencing_token,
        };
        if !matches!(call(&mut s, 3, &Request::AckJob(old)), Response::Error(_)) {
            violation(format!(
                "{tag}: ancienne réservation du job {} acceptée après redémarrage",
                j.job_id
            ));
        }
    }
    drop(s);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Synchronization error during a `Dispatch` delay: no reservation must be delivered.
fn dispatch_sync_error(mode: Durability) {
    let tag = format!("{mode:?}_dispatch_sync_error").to_lowercase();
    let dir =
        std::env::temp_dir().join(format!("c3-ad4x-{tag}-{}-{}", std::process::id(), now_ms()));
    let server = Server::start(cfg(mode, 1, 8 << 20, &dir)).unwrap();
    let mut s = connect(&server);
    let Response::Channel { channel: ch, .. } =
        call(&mut s, 1, &Request::CreateChannel { name: "ad4".into() })
    else {
        panic!()
    };
    for i in 0..3u128 {
        let p = PushRequest {
            job_id: i + 1,
            channel_id: 0,
            priority: 0,
            max_attempts: 5,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![3; 10],
        };
        assert!(matches!(
            call(
                &mut s,
                10 + i as u64,
                &Request::PushJobExact {
                    channel: ch,
                    req: p
                }
            ),
            Response::Push(_)
        ));
    }
    HOLD_SYNC.store(1, SeqCst);
    send(
        &mut s,
        99,
        &Request::SubscribeExact {
            channel: ch,
            lease_ms: 60_000,
            credits: 10,
        },
    );
    assert_eq!(
        recv(&mut s, PATIENCE).expect("Subscribed").1,
        Response::Subscribed
    );
    wait_blocked(0);
    if recv(&mut s, SILENCE).is_some() {
        violation(format!("{tag}: réservation rendue avant le fsync"));
    }
    solid_engine_storage::INJECT_IO_ERROR.store(true, SeqCst);
    HOLD_SYNC.store(0, SeqCst);
    match recv(&mut s, PATIENCE) {
        Some((_, Response::Dispatch(js))) => violation(format!(
            "{tag}: {} réservation(s) livrée(s) malgré l'échec de synchronisation",
            js.len()
        )),
        Some((_, Response::Error(e))) => println!("AD4X {tag} verdict=erreur_{:?}", e.code),
        other => violation(format!("{tag}: réponse inattendue {other:?}")),
    }
    solid_engine_storage::INJECT_IO_ERROR.store(false, SeqCst);
    drop(s);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

fn dispatch_cases() {
    for mode in [Durability::Balanced, Durability::Strict] {
        let m = format!("{mode:?}").to_lowercase();
        scenario_k(
            mode,
            (1, 0),
            8 << 20,
            (true, true),
            6,
            &format!("{m}_dispatch_single"),
        );
        scenario_k(
            mode,
            (2, 0),
            8 << 20,
            (true, true),
            6,
            &format!("{m}_dispatch_two_shards_hold0"),
        );
        scenario_k(
            mode,
            (2, 1),
            8 << 20,
            (true, true),
            6,
            &format!("{m}_dispatch_two_shards_hold1"),
        );
        dispatch_sync_error(mode);
    }
    scenario_k(
        Durability::Memory,
        (1, 0),
        8 << 20,
        (true, true),
        6,
        "memory_dispatch",
    );
}

#[test]
fn ad4_exact_reservations_never_released_before_their_own_fsync() {
    for mode in [Durability::Balanced, Durability::Strict] {
        let m = format!("{mode:?}").to_lowercase();
        scenario(mode, 1, 0, 8 << 20, true, 6, &format!("{m}_batch_single"));
        scenario(mode, 1, 0, 8 << 20, false, 1, &format!("{m}_next_single"));
        scenario(mode, 1, 0, 178, true, 3, &format!("{m}_batch_partial3"));
        scenario(
            mode,
            2,
            0,
            8 << 20,
            true,
            6,
            &format!("{m}_batch_two_shards_hold0"),
        );
        scenario(
            mode,
            2,
            1,
            8 << 20,
            true,
            6,
            &format!("{m}_batch_two_shards_hold1"),
        );
    }
    dispatch_cases();
    scenario(Durability::Memory, 1, 0, 8 << 20, true, 6, "memory_batch");
    scenario(Durability::Memory, 1, 0, 8 << 20, false, 1, "memory_next");
    let v = VIOLATIONS.lock().unwrap();
    assert!(v.is_empty(), "AD4X : {} violation(s) : {:?}", v.len(), *v);
}
