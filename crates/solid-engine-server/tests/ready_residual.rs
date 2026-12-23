//! R1: origin of the residual `ready` jobs observed at the end of the endurance benches, without a crash.
//! A: pushers and workers stopped simultaneously (like the bench) -> `ready` > 0 expected, then consumed by a worker that stayed active.
//! B: pushers stopped first, workers active until drained -> `ready` must be 0 on every round.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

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

fn stats(c: &mut Client<std::net::TcpStream>) -> (u64, u64) {
    match c.call(&Request::GetQueueStats {
        channel_id: Some(1),
    }) {
        Ok(Response::Stats(s)) => (s.ready, s.claimed),
        other => panic!("stats : {other:?}"),
    }
}

fn claim_ack(c: &mut Client<std::net::TcpStream>, wait_ms: u32) -> u64 {
    match c.call(&Request::ClaimBatch {
        channel_id: 1,
        lease_ms: 30_000,
        max: 100,
        wait_ms,
    }) {
        Ok(Response::ClaimBatch(js)) if !js.is_empty() => {
            let rs: Vec<Reservation> = js
                .iter()
                .map(|j| Reservation {
                    job_id: j.job_id,
                    reservation_id: j.reservation_id,
                    fencing_token: j.fencing_token,
                })
                .collect();
            assert!(matches!(
                c.call(&Request::AckBatch(rs)),
                Ok(Response::AckBatch(_))
            ));
            js.len() as u64
        }
        _ => 0,
    }
}

fn round(variant_b: bool, rounds: u32) -> Vec<(u64, u64, u64)> {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    let dir = std::env::temp_dir().join(format!("se-r1-{}-{}", std::process::id(), now_ms()));
    if std::env::var("R1_STRICT").is_ok_and(|v| v == "1") {
        cfg.storage.durability = Durability::Strict;
        cfg.storage.data_dir = Some(dir.to_string_lossy().into());
    } else {
        cfg.storage.durability = Durability::Memory;
    }
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap();
    let next = Arc::new(AtomicU64::new(1));
    let mut out = vec![];
    for _ in 0..rounds {
        let (stop_push, stop_work) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let pushers: Vec<_> = (0..2)
            .map(|_| {
                let (mut c, stop, next) = (
                    Client::connect_tcp(addr).unwrap(),
                    stop_push.clone(),
                    next.clone(),
                );
                std::thread::spawn(move || {
                    while !stop.load(Relaxed) {
                        let id = next.fetch_add(1, Relaxed) as u128;
                        let _ = c.call(&push_req(id));
                        std::thread::sleep(Duration::from_micros(500));
                    }
                })
            })
            .collect();
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let (mut c, stop) = (Client::connect_tcp(addr).unwrap(), stop_work.clone());
                std::thread::spawn(move || {
                    while !stop.load(Relaxed) {
                        claim_ack(&mut c, 20);
                    }
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(
            std::env::var("R1_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(600),
        ));
        stop_push.store(true, Relaxed);
        let mut mon = Client::connect_tcp(addr).unwrap();
        if variant_b {
            for h in pushers {
                h.join().unwrap();
            }
            let t = Instant::now();
            while stats(&mut mon).0 > 0 && t.elapsed() < Duration::from_secs(2) {
                std::thread::sleep(Duration::from_millis(5));
            }
            stop_work.store(true, Relaxed);
        } else {
            stop_work.store(true, Relaxed);
            for h in pushers {
                h.join().unwrap();
            }
        }
        for h in workers {
            h.join().unwrap();
        }
        let (ready, claimed) = stats(&mut mon);
        // A worker that stays active consumes the residual.
        let (mut drained, t) = (0, Instant::now());
        while drained < ready && t.elapsed() < Duration::from_secs(2) {
            drained += claim_ack(&mut mon, 20);
        }
        out.push((ready, claimed, drained));
    }
    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
    out
}

#[test]
fn ready_residual_is_a_stop_race_not_a_lost_job() {
    let n = std::env::var("R1_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(15);
    let a = round(false, n);
    let b = round(true, n);
    println!(
        "R1 A ready par tour : {:?}",
        a.iter().map(|x| x.0).collect::<Vec<_>>()
    );
    println!(
        "R1 B ready par tour : {:?}",
        b.iter().map(|x| x.0).collect::<Vec<_>>()
    );
    println!(
        "R1 A tours avec ready>0 : {}/{}",
        a.iter().filter(|x| x.0 > 0).count(),
        a.len()
    );
    println!(
        "R1 B tours avec ready>0 : {}/{}",
        b.iter().filter(|x| x.0 > 0).count(),
        b.len()
    );
    assert!(
        a.iter().all(|x| x.2 == x.0),
        "des jobs ready n'ont pas été consommés"
    );
    assert!(
        b.iter().all(|x| x.0 == 0),
        "ready résiduel malgré le drainage"
    );
    assert!(
        a.iter().all(|x| x.1 == 0) && b.iter().all(|x| x.1 == 0),
        "claimed != 0"
    );
}
