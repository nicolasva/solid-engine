//! G3-c W6: AD4 witness with an independent temporal oracle (definition: G3C_M6_AD4_DEFINITION.md).
//! The shard's fsync is held (HOLD_SYNC). A response carrying a reservation, observed by the client before the release,
//! is an AD4 violation. The oracle reads no engine authorization predicate: only the client clock and the storage gate.
//! A precondition failure (writer not blocked, unexpected frame) is a WITNESS ANOMALY, never a detection.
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
static ANOMALIES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
const SILENCE: Duration = Duration::from_millis(600);
const PATIENCE: Duration = Duration::from_secs(8);

fn cfg(mode: Durability, shards: usize, dir: &std::path::Path) -> Config {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.limits.max_payload_bytes = 100;
    cfg.storage.durability = mode;
    if mode != Durability::Memory {
        cfg.storage.sync_interval_ms = 5;
        cfg.storage.data_dir = Some(dir.to_string_lossy().into());
    }
    cfg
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
fn key_for(ch: ChannelRef, shard: usize, shards: usize) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for_ref(ch, k, shards) == shard)
        .unwrap()
}

fn scenario(mode: Durability, shards: usize, held: u16, batch: bool, tag: &str) {
    let dir =
        std::env::temp_dir().join(format!("g3c-w6-{tag}-{}-{}", std::process::id(), now_ms()));
    let server = Server::start(cfg(mode, shards, &dir)).unwrap();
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
    let req = if batch {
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
    let t_send = Instant::now();
    send(&mut s, 99, &req);
    let mut t_blocked = None;
    let mut early = None;
    let mut t_resp = None;
    if durable {
        // Observation window: the storage gate holds the fsync; we note when the writer is blocked there and whether a response arrives.
        let deadline = t_send + SILENCE + Duration::from_secs(4);
        while Instant::now() < deadline {
            if t_blocked.is_none() && SYNC_BLOCKED.load(SeqCst) & (1 << held) != 0 {
                t_blocked = Some(Instant::now());
            }
            if let Some(t) = t_blocked {
                if t.elapsed() >= SILENCE {
                    break;
                }
            }
            if let Some(r) = recv(&mut s, Duration::from_millis(20)) {
                early = Some(r);
                t_resp = Some(Instant::now());
                break;
            }
        }
        if t_blocked.is_none() && early.is_none() {
            ANOMALIES.lock().unwrap().push(format!("{tag}: ni writer bloqué ni réponse (anomalie de témoin, activation du fsync non démontrée)"));
        }
        // Early response: the covering fsync must still be pending (held by the gate) to qualify the manifestation.
        if early.is_some() && t_blocked.is_none() {
            let until = Instant::now() + Duration::from_secs(3);
            while Instant::now() < until && SYNC_BLOCKED.load(SeqCst) & (1 << held) == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
            if SYNC_BLOCKED.load(SeqCst) & (1 << held) != 0 {
                t_blocked = Some(Instant::now());
            }
        }
    }
    let t_release = Instant::now();
    HOLD_SYNC.store(0, SeqCst);
    let premature = early.is_some();
    let (rid, r) = early
        .or_else(|| recv(&mut s, PATIENCE))
        .expect("réponse après libération");
    assert_eq!(rid, 99);
    let claimed: Vec<ClaimedJob> = match r {
        Response::ClaimBatch(js) => js,
        Response::Claim(Some(j)) => vec![j],
        other => panic!("{tag}: {other:?}"),
    };
    let ms =
        |t: Option<Instant>| t.map_or(-1i128, |t| t.duration_since(t_send).as_millis() as i128);
    println!(
        "G3C_AD4 EVIDENCE tag={tag} mode={mode:?} shards={shards} held={held} batch={batch} reservations={} t_blocked_ms={} t_resp_early_ms={} t_release_ms={} premature={premature} ids={:?}",
        claimed.len(),
        ms(t_blocked),
        ms(t_resp),
        t_release.duration_since(t_send).as_millis(),
        claimed.iter().map(|j| (j.job_id, j.reservation_id, j.fencing_token)).collect::<Vec<_>>()
    );
    if durable && premature && !claimed.is_empty() {
        let m = format!("{tag}: réservation(s) {} rendue(s) à {} ms, avant la libération du fsync ({} ms) ; writer bloqué à {} ms", claimed.len(), ms(t_resp), t_release.duration_since(t_send).as_millis(), ms(t_blocked));
        println!("G3C_AD4 VIOLATION {m}");
        VIOLATIONS.lock().unwrap().push(m);
    }
    drop(s);
    server.shutdown();
    if !durable {
        return;
    }
    // WAL record and fencing: re-read independently after restart.
    let server = Server::start(cfg(mode, shards, &dir)).unwrap();
    let mut s = connect(&server);
    let Response::Channel { channel: again, .. } =
        call(&mut s, 1, &Request::CreateChannel { name: "ad4".into() })
    else {
        panic!()
    };
    for j in &claimed {
        let Response::JobExact(v) = call(
            &mut s,
            2,
            &Request::GetJobExact {
                channel: again,
                job_id: j.job_id,
            },
        ) else {
            panic!("{tag}")
        };
        if v.attempts != 1 {
            let m = format!(
                "{tag}: claim du job {} non journalisé (attempts={})",
                j.job_id, v.attempts
            );
            println!("G3C_AD4 WAL_CORRELATION_FAIL {m}");
            ANOMALIES.lock().unwrap().push(m);
        }
        let old = Reservation {
            job_id: j.job_id,
            reservation_id: j.reservation_id,
            fencing_token: j.fencing_token,
        };
        if !matches!(call(&mut s, 3, &Request::AckJob(old)), Response::Error(_)) {
            ANOMALIES.lock().unwrap().push(format!(
                "{tag}: ancienne réservation du job {} acceptée après redémarrage",
                j.job_id
            ));
        }
    }
    drop(s);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn g3c_w6_ad4_temporal_oracle() {
    for mode in [Durability::Balanced, Durability::Strict] {
        let m = format!("{mode:?}").to_lowercase();
        scenario(mode, 1, 0, true, &format!("{m}_batch_single"));
        scenario(mode, 1, 0, false, &format!("{m}_next_single"));
        scenario(mode, 2, 0, true, &format!("{m}_batch_two_hold0"));
        scenario(mode, 2, 1, true, &format!("{m}_batch_two_hold1"));
    }
    scenario(Durability::Memory, 1, 0, true, "memory_batch");
    let (v, a) = (VIOLATIONS.lock().unwrap(), ANOMALIES.lock().unwrap());
    println!(
        "G3C_AD4 SUMMARY violations={} anomalies={}",
        v.len(),
        a.len()
    );
    assert!(
        a.is_empty(),
        "anomalies de témoin (non-détection) : {:?}",
        *a
    );
    assert!(v.is_empty(), "G3C_AD4 VIOLATIONS : {} : {:?}", v.len(), *v);
}
