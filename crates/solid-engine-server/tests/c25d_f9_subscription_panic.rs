//! C2.5-d / F-9: panic of a direct reactor while a Hyperlane subscription is active (Linux, direct reactor, 2 shards).
//! Oracle independent of the engine counters: job states read via `GetJob` and jobs actually received by clients.
//! Activation = the subscription connection is destroyed by the panic (EOF observed by the client). Manifestation = jobs were
//! reserved/in flight for this subscription. Property checked (healthy shards): every job is delivered at least once (to the old subscription
//! or, after lease expiry, to the new one); none is lost or stuck Claimed. Dead shard: fail-stop, outside the property.
//! `cargo test --release -p solid-engine-server --features levelc-fault,snapshot-fault-injection --test c25d_f9_subscription_panic -- --nocapture`
#![cfg(target_os = "linux")]
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::engine::fault;
use solid_engine_server::Server;
use std::collections::HashSet;
use std::net::TcpStream;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

const SH: usize = 2;
const LEASE_MS: u32 = 600;

fn key_for(shard: usize) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for(1, k, SH) == shard)
        .unwrap()
}

fn try_subscribe(addr: &str, credits: u32, wait: Duration) -> Option<TcpStream> {
    let mut s = TcpStream::connect(addr).ok()?;
    write_frame(
        &mut s,
        &Request::Subscribe {
            channel_id: 1,
            lease_ms: LEASE_MS,
            credits,
        }
        .to_frame(1),
    )
    .ok()?;
    s.set_read_timeout(Some(wait)).unwrap();
    let f = read_frame(&mut s, 1 << 20).ok()?;
    assert_eq!(
        Response::decode(f.msg_type, &f.body).unwrap(),
        Response::Subscribed
    );
    s.set_read_timeout(Some(Duration::from_millis(50))).unwrap();
    Some(s)
}

fn subscribe(addr: &str, credits: u32) -> TcpStream {
    try_subscribe(addr, credits, Duration::from_secs(5)).expect("abonnement initial")
}

/// Client reconnection: tries several connections; returns (subscription, attempts without response).
fn resubscribe(addr: &str, credits: u32) -> (Option<TcpStream>, usize) {
    for k in 0..12 {
        if let Some(s) = try_subscribe(addr, credits, Duration::from_millis(500)) {
            return (Some(s), k);
        }
    }
    (None, 12)
}

/// Reads until `until`. Returns (ids received, EOF/fatal error observed).
fn drain(s: &mut TcpStream, until: Duration, got: &mut HashSet<u128>) -> bool {
    let t = Instant::now();
    while t.elapsed() < until {
        match read_frame(s, 1 << 20) {
            Ok(f) => {
                if let Ok(Response::Dispatch(jobs)) = Response::decode(f.msg_type, &f.body) {
                    got.extend(jobs.iter().map(|j| j.job_id));
                }
            }
            Err(e) => {
                let timeout = matches!(&e, solid_engine_protocol::ProtocolError::Io(io) if matches!(io.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut));
                if !timeout {
                    return true;
                }
            }
        }
    }
    false
}

fn client(addr: &str) -> Option<solid_engine_protocol::client::Client<TcpStream>> {
    let st = TcpStream::connect(addr).ok()?;
    st.set_read_timeout(Some(Duration::from_millis(250))).ok()?;
    Some(solid_engine_protocol::client::Client::new(st))
}

fn run(dead: usize, round: usize) -> (bool, usize, usize) {
    std::env::set_var("SOLID_ENGINE_REACTORS", "1");
    std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = SH;
    cfg.storage.durability = Durability::Memory;
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    let mut sub = subscribe(&addr, 4096);
    let mut c = client(&addr).unwrap();
    let base = 1000 * (round as u128 + 1);
    let n = 200u128;
    let mut healthy_ids: Vec<u128> = Vec::new();
    let (mut push_ok, mut push_err) = (0, 0);
    fault::REACTOR_PANIC_NEEDS_CMD.store(false, SeqCst);
    for i in 0..n {
        let shard = (i % 2) as usize;
        let r = Request::PushJob(PushRequest {
            job_id: base + i,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: key_for(shard),
            payload: vec![7; 16],
        });
        // Only acknowledged pushes carry responsibility; an error (dead reactor's connection) is a refusal.
        match c.call(&r) {
            Ok(Response::Push(_)) => {
                push_ok += 1;
                if shard != dead {
                    healthy_ids.push(base + i);
                }
            }
            _ => {
                push_err += 1;
                if push_err >= 5 {
                    break;
                }
                if let Some(nc) = client(&addr) {
                    c = nc;
                }
            }
        }
        if i == 20 {
            fault::REACTOR_PANIC_SHARD.store(dead, SeqCst);
        }
    }
    let t = Instant::now();
    while fault::REACTOR_PANIC_SHARD.load(SeqCst) != usize::MAX {
        assert!(t.elapsed() < Duration::from_secs(15), "reactor jamais mort");
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(100));
    let mut old = HashSet::new();
    let mut eof = drain(&mut sub, Duration::from_millis(400), &mut old);
    // Surviving subscription (healthy reactor): it keeps serving; we leave it time for a resumption after backoff.
    if !eof {
        eof = drain(&mut sub, Duration::from_secs(3), &mut old);
    }
    // After the leases expire, a new independent subscription must receive everything that was not delivered.
    std::thread::sleep(Duration::from_millis(u64::from(LEASE_MS) + 300));
    let (fresh_sub, silent) = resubscribe(&addr, 4096);
    let mut fresh = HashSet::new();
    let reconnected = fresh_sub.is_some();
    if let Some(mut f) = fresh_sub {
        drain(&mut f, Duration::from_secs(3), &mut fresh);
    }
    let delivered: HashSet<u128> = old.union(&fresh).copied().collect();
    let lost: Vec<u128> = healthy_ids
        .iter()
        .copied()
        .filter(|id| !delivered.contains(id))
        .collect();
    let (mut ready, mut claimed, mut other) = (0, 0, 0);
    for id in &lost {
        match c.call(&Request::GetJob { job_id: *id }) {
            Ok(Response::Job(v)) if v.state == JobState::Ready => ready += 1,
            Ok(Response::Job(v)) if v.state == JobState::Claimed => claimed += 1,
            _ => other += 1,
        }
    }
    println!("C25D-F9SUB-NONLIVRES dead={dead} états_des_non_livrés ready={ready} claimed={claimed} autre={other}");
    println!(
        "C25D-F9SUB dead={dead} round={round} reconnecté={reconnected} tentatives_sans_réponse={silent} sub_eof_activation={eof} livrés_ancien={} livrés_nouveau={} poussées_ok={} poussées_refusées={} sains={} perdus_sains={}",
        old.len(),
        fresh.len(),
        push_ok,
        push_err,
        healthy_ids.len(),
        lost.len()
    );
    assert!(reconnected, "aucune reconnexion ne répond après la panique (disponibilité, non-conclusif pour la perte)");
    assert!(
        lost.is_empty(),
        "jobs de shards sains perdus après panique du reactor {dead} : {lost:?}"
    );
    drop(sub);
    server.shutdown();
    (eof, old.len(), fresh.len())
}

#[test]
fn f9_reactor_panic_with_active_subscription_loses_no_healthy_job() {
    let (mut activated, mut manifested) = (0, 0);
    for round in 0..3 {
        for dead in 0..SH {
            let (eof, old, fresh) = run(dead, round * SH + dead);
            activated += eof as usize;
            manifested += (eof && old > 0 && fresh > 0) as usize;
        }
    }
    println!(
        "C25D-F9SUB-BILAN activations={activated}/6 manifestations(ancien+nouveau>0)={manifested}"
    );
    assert!(
        activated > 0,
        "aucune activation : le témoin ne qualifie rien"
    );
}
