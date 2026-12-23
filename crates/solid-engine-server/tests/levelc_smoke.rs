//! Level C — reference smoke test (C-1). Disposable data, no change to the nominal path.
//! S1: invalid CRC on the last record of a Strict WAL whose pushes were all confirmed.
//! S2: Balanced, a claim is confirmed to the client while the fsync is held back (bytes read from disk).
//! Independent oracle: WAL bytes re-read directly, responses received by the client.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::{HOLD_SYNC, SYNC_BLOCKED};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "solid-levelc-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn start(
    mode: Durability,
    d: &std::path::Path,
) -> std::result::Result<(Server, TcpStream), String> {
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(d.to_string_lossy().into());
    let server = std::panic::catch_unwind(|| Server::start(cfg))
        .map_err(|_| "panic".to_string())?
        .map_err(|e| e.to_string())?;
    let s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    Ok((server, s))
}

fn push(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 16],
    })
}

fn rt(s: &mut TcpStream, rid: u64, req: &Request) -> Response {
    write_frame(s, &req.to_frame(rid)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let f = read_frame(s, 1 << 20).unwrap();
    Response::decode(f.msg_type, &f.body).unwrap()
}

fn last_segment(d: &PathBuf) -> PathBuf {
    let mut v: Vec<PathBuf> = vec![];
    fn walk(p: &PathBuf, v: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(p).unwrap().flatten() {
            let q = e.path();
            if q.is_dir() {
                walk(&q, v);
            } else if q.file_name().unwrap().to_string_lossy().starts_with("wal-") {
                v.push(q);
            }
        }
    }
    walk(d, &mut v);
    v.sort();
    v.pop().expect("segment WAL")
}

#[test]
fn s1_strict_crc_flip_in_last_record_is_silently_truncated() {
    let d = dir("s1");
    let n = 10u128;
    let (server, mut s) = start(Durability::Strict, &d).unwrap();
    for i in 1..=n {
        let r = rt(&mut s, i as u64, &push(i));
        assert!(matches!(r, Response::Push(_)), "{r:?}");
    }
    server.shutdown();
    let seg = last_segment(&d);
    let mut b = std::fs::read(&seg).unwrap();
    let len = b.len();
    println!("S1 segment={} octets={len}", seg.display());
    b[len - 1] ^= 0x01; // one bit of the last record's CRC
    std::fs::write(&seg, &b).unwrap();
    match start(Durability::Strict, &d) {
        Err(e) => println!("S1 RESULT refus_de_demarrer erreur={e}"),
        Ok((server, mut s)) => {
            let mut found = 0;
            for i in 1..=n {
                if matches!(
                    rt(&mut s, 100 + i as u64, &Request::GetJob { job_id: i }),
                    Response::Job(_)
                ) {
                    found += 1;
                }
            }
            let after = std::fs::metadata(&seg).map(|m| m.len()).unwrap_or(0);
            println!("S1 RESULT demarrage_accepte confirmes={n} retrouves={found} wal_avant={len} wal_apres={after}");
            server.shutdown();
        }
    }
    let _ = std::fs::remove_dir_all(&d);
}

// Replaces (C-2.2) the historical assertion "claim confirmed while fsync held back" (AD-4 behavior fixed).
// New requirement: no response while the sync is held back; response after release.
#[test]
fn s2_balanced_claim_is_not_confirmed_while_fsync_is_held() {
    let d = dir("s2");
    let (server, mut s) = start(Durability::Balanced, &d).unwrap();
    assert!(matches!(rt(&mut s, 1, &push(1)), Response::Push(_)));
    std::thread::sleep(Duration::from_millis(100));
    HOLD_SYNC.store(1, SeqCst);
    let claim = Request::ClaimNextJob {
        channel_id: 1,
        lease_ms: 60_000,
        wait_ms: 0,
    };
    write_frame(&mut s, &claim.to_frame(2)).unwrap();
    s.set_read_timeout(Some(Duration::from_millis(1500)))
        .unwrap();
    let early = read_frame(&mut s, 1 << 20).is_ok();
    let blocked = SYNC_BLOCKED.load(SeqCst) & 1 != 0;
    HOLD_SYNC.store(0, SeqCst);
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let f = read_frame(&mut s, 1 << 20).unwrap();
    let got = matches!(
        Response::decode(f.msg_type, &f.body).unwrap(),
        Response::Claim(Some(_))
    );
    println!("S2 RESULT reponse_avant_liberation={early} sync_bloque={blocked} claim_recu_apres_liberation={got}");
    assert!(!early && blocked && got);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&d);
}
