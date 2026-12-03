//! C2.2 : borne en octets des réponses ClaimBatch / Dispatch. Faits imprimés `C22 <témoin> <clé>=<valeur>`.

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client as Cli;
use solid_engine_protocol::{msg, DispatchBody, Request, Response};
use solid_engine_server::Server;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

type Client = Cli<std::net::TcpStream>;

fn out(w: &str, k: &str, v: impl std::fmt::Debug) {
    println!("C22 {w} {k}={v:?}");
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("c22-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(d: Option<&Path>, shards: usize, max_payload: usize, cap: usize) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = shards;
    c.limits.max_payload_bytes = max_payload;
    c.limits.claim_response_max_bytes = cap;
    match d {
        Some(d) => {
            c.storage.durability = Durability::Balanced;
            c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
        }
        None => c.storage.durability = Durability::Memory,
    }
    c
}

fn push(id: u128, ch: u16, key: &[u8], len: usize) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: key.to_vec(),
        payload: vec![7; len],
    })
}

fn batch(c: &mut Client, ch: u16, max: u32) -> std::result::Result<Vec<ClaimedJob>, EngineError> {
    match c.call(&Request::ClaimBatch { channel_id: ch, lease_ms: 60_000, max, wait_ms: 0 }).unwrap() {
        Response::ClaimBatch(j) => Ok(j),
        Response::Error(e) => Err(e),
        r => panic!("{r:?}"),
    }
}

fn stats(c: &mut Client, ch: u16) -> Stats {
    match c.call(&Request::GetQueueStats { channel_id: Some(ch) }).unwrap() {
        Response::Stats(s) => s,
        r => panic!("{r:?}"),
    }
}

fn body_cost(jobs: &[ClaimedJob]) -> usize {
    CLAIM_BODY_HEADER_BYTES + jobs.iter().map(|j| claimed_job_cost(j.payload.len()).unwrap()).sum::<usize>()
}

fn job(len: usize) -> ClaimedJob {
    ClaimedJob { job_id: 9, reservation_id: 8, fencing_token: 7, lease_deadline: 6, attempts: 1, payload: vec![1; len] }
}

fn conn(s: &Server) -> Client {
    Client::connect_tcp(s.tcp_addr().unwrap()).unwrap()
}

#[test]
fn t1_cost_matches_encoded_bytes() {
    for lens in [vec![], vec![0], vec![1], vec![0, 100, 1000], vec![65_536, 3]] {
        let jobs: Vec<_> = lens.iter().map(|&l| job(l)).collect();
        let real = Response::ClaimBatch(jobs.clone()).to_frame(msg::CLAIM_BATCH, 1).body.len();
        let mut d = DispatchBody::new();
        for j in &jobs {
            d.push(
                &ClaimMeta { job_id: j.job_id, reservation_id: 8, fencing_token: 7, lease_deadline: 6, attempts: 1 },
                &j.payload,
            );
        }
        out("t1", "lens", &lens);
        assert_eq!(real, body_cost(&jobs));
        assert_eq!(d.len(), body_cost(&jobs));
    }
    // Un seul Claim : 1 octet de discriminant + 48 + payload (hors ClaimBatch, non budgété).
    assert_eq!(Response::Claim(Some(job(10))).to_frame(msg::CLAIM_NEXT_JOB, 1).body.len(), 1 + 48 + 10);
    assert_eq!(claimed_job_cost(usize::MAX), None);
    assert_eq!(claimed_job_cost(usize::MAX - 48), Some(usize::MAX));
}

#[test]
fn t2_exact_budget_minus_and_plus_one() {
    for durable in [false, true] {
        for (delta, expect) in [(0isize, 2usize), (-1, 1), (1, 2)] {
            let d = dir("t2");
            let c = 48 + 100;
            let cap = (4 + 2 * c as isize + delta) as usize;
            let s = Server::start(cfg(durable.then_some(d.as_path()), 1, 100, cap)).unwrap();
            let mut cl = conn(&s);
            for i in 1..=3u128 {
                assert!(matches!(cl.call(&push(i, 1, b"", 100)).unwrap(), Response::Push(_)));
            }
            let got = batch(&mut cl, 1, 10).unwrap();
            let st = stats(&mut cl, 1);
            out("t2", &format!("durable={durable} delta={delta}"), (got.len(), body_cost(&got), cap, st.ready, st.claimed));
            assert_eq!(got.len(), expect);
            assert!(body_cost(&got) <= cap);
            assert_eq!((st.ready as usize, st.claimed as usize), (3 - expect, expect));
            // Réponses partielles successives : le reste est servi au tour suivant.
            let mut total = got.len();
            while total < 3 {
                let more = batch(&mut cl, 1, 10).unwrap();
                assert!(!more.is_empty() && body_cost(&more) <= cap);
                total += more.len();
            }
            assert_eq!(total, 3);
            s.shutdown();
        }
    }
}

#[test]
fn t3_w6_replay_large_payloads() {
    let s = Server::start(cfg(None, 1, 1 << 20, 8 << 20)).unwrap();
    let mut cl = conn(&s);
    let len = (1 << 20) - 1024;
    for i in 1..=70u128 {
        assert!(matches!(cl.call(&push(i, 1, b"", len)).unwrap(), Response::Push(_)));
    }
    let mut seen = HashSet::new();
    let mut calls = 0;
    while seen.len() < 70 {
        let got = batch(&mut cl, 1, 100).unwrap();
        assert!(!got.is_empty());
        assert!(body_cost(&got) <= 8 << 20);
        calls += 1;
        for j in got {
            assert!(seen.insert(j.job_id));
        }
    }
    out("t3", "calls", calls);
    assert_eq!(calls, 9);
    s.shutdown();
}

/// Démarre avec une grande config, pousse, arrête ; le répertoire est ensuite rouvert avec une config étroite.
fn seed(d: &Path, shards: usize, big_key: &[u8], small_key: &[u8]) {
    let s = Server::start(cfg(Some(d), shards, 4096, 8 << 20)).unwrap();
    let mut cl = conn(&s);
    assert!(matches!(cl.call(&push(100, 1, big_key, 3000)).unwrap(), Response::Push(_)));
    for i in 1..=4u128 {
        assert!(matches!(cl.call(&push(i, 1, small_key, 10)).unwrap(), Response::Push(_)));
    }
    assert!(matches!(cl.call(&push(500, 2, b"", 10)).unwrap(), Response::Push(_)));
    s.shutdown();
}

fn key_for(shard: usize, shards: usize) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for(1, k, shards) == shard)
        .unwrap()
}

#[test]
fn t4_first_job_too_large_single_shard() {
    let d = dir("t4");
    seed(&d, 1, b"", b"");
    // Tête de file : le job de 3000 octets est arrivé en premier (même priorité).
    let s = Server::start(cfg(Some(&d), 1, 100, 200)).unwrap();
    let mut cl = conn(&s);
    let before = stats(&mut cl, 1);
    let e = batch(&mut cl, 1, 10).unwrap_err();
    let after = stats(&mut cl, 1);
    out("t4", "error", (&e.code, &e.message));
    out("t4", "before", (before.ready, before.claimed, before.claims));
    out("t4", "after", (after.ready, after.claimed, after.claims));
    assert_eq!(e.code, ErrorCode::PayloadTooLarge);
    assert_eq!(e.message, "claim_response_too_large");
    assert_eq!((after.ready, after.claimed, after.claims), (before.ready, 0, 0));
    // L'erreur est répétable, sans effet, et ne bloque pas les autres files.
    assert!(batch(&mut cl, 1, 10).is_err());
    assert_eq!(batch(&mut cl, 2, 10).unwrap().len(), 1);
    s.shutdown();
    // Élargie, la file progresse : le job n'a ni été perdu ni réservé.
    let s = Server::start(cfg(Some(&d), 1, 4096, 8 << 20)).unwrap();
    let mut cl = conn(&s);
    let got = batch(&mut cl, 1, 10).unwrap();
    assert_eq!(got.len(), 5);
    assert!(got.iter().any(|j| j.job_id == 100 && j.attempts == 1));
    s.shutdown();
}

#[test]
fn t5_multishard_other_shards_progress() {
    let d = dir("t5");
    let (k0, k1) = (key_for(0, 2), key_for(1, 2));
    seed(&d, 2, &k0, &k1);
    let s = Server::start(cfg(Some(&d), 2, 100, 200)).unwrap();
    let mut cl = conn(&s);
    let mut ids = HashSet::new();
    for _ in 0..6 {
        match batch(&mut cl, 1, 10) {
            Ok(got) => {
                assert!(body_cost(&got) <= 200);
                for j in got {
                    assert_ne!(j.job_id, 100);
                    assert!(ids.insert(j.job_id));
                }
            }
            Err(e) => assert_eq!(e.code, ErrorCode::PayloadTooLarge),
        }
    }
    out("t5", "ids", ids.len());
    assert_eq!(ids.len(), 4);
    let st = stats(&mut cl, 1);
    assert_eq!((st.ready, st.claimed), (1, 4));
    s.shutdown();
}

#[test]
fn t6_concurrent_clients_conserve_budget() {
    let (max_payload, cap) = (100, 4 + 5 * 148);
    let s = Server::start(cfg(None, 4, max_payload, cap)).unwrap();
    let addr = s.tcp_addr().unwrap();
    let mut p = conn(&s);
    for i in 1..=400u128 {
        assert!(matches!(p.call(&push(i, 1, &i.to_le_bytes(), 100)).unwrap(), Response::Push(_)));
    }
    let handles: Vec<_> = (0..8)
        .map(|_| {
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                let mut mine = Vec::new();
                loop {
                    let got = batch(&mut c, 1, 100).unwrap();
                    if got.is_empty() {
                        break;
                    }
                    assert!(body_cost(&got) <= cap);
                    mine.extend(got.into_iter().map(|j| j.job_id));
                }
                mine
            })
        })
        .collect();
    let mut all = HashSet::new();
    for h in handles {
        for id in h.join().unwrap() {
            assert!(all.insert(id), "double réservation {id}");
        }
    }
    out("t6", "claimed", all.len());
    assert_eq!(all.len(), 400);
    s.shutdown();
}

fn dispatch_supported() -> bool {
    !(std::env::var("SOLID_ENGINE_REACTORS").is_ok() && std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_err())
}

#[test]
fn t7_dispatch_frames_within_budget_and_refusal() {
    if !dispatch_supported() {
        return;
    }
    // Un seul job par trame : cap = 4 + 48 + 1000.
    let s = Server::start(cfg(None, 1, 1000, 1052)).unwrap();
    let mut p = conn(&s);
    for i in 1..=3u128 {
        assert!(matches!(p.call(&push(i, 1, b"", 1000)).unwrap(), Response::Push(_)));
    }
    let mut sub = conn(&s);
    let sid = sub.send(&Request::Subscribe { channel_id: 1, lease_ms: 60_000, credits: 3 }).unwrap();
    assert_eq!(sub.recv().unwrap(), (sid, Response::Subscribed));
    let mut got = 0;
    while got < 3 {
        let Response::Dispatch(jobs) = sub.recv().unwrap().1 else { panic!() };
        assert!(body_cost(&jobs) <= 1052);
        got += jobs.len();
    }
    out("t7", "dispatched", got);
    s.shutdown();

    // Tête de file trop volumineuse, crédit disponible : rien n'est réservé.
    let d = dir("t7");
    seed(&d, 1, b"", b"");
    let s = Server::start(cfg(Some(&d), 1, 100, 200)).unwrap();
    let mut sub = conn(&s);
    let mut obs = conn(&s);
    let sid = sub.send(&Request::Subscribe { channel_id: 1, lease_ms: 60_000, credits: 5 }).unwrap();
    assert_eq!(sub.recv().unwrap(), (sid, Response::Subscribed));
    std::thread::sleep(Duration::from_millis(500));
    let st = stats(&mut obs, 1);
    out("t7", "refusal", (st.ready, st.claimed, st.claims));
    assert_eq!((st.ready, st.claimed, st.claims), (5, 0, 0));
    s.shutdown();
}

#[test]
fn t8_config_validation() {
    assert!(cfg(None, 1, 100, 151).validate().is_err());
    assert!(cfg(None, 1, 100, 152).validate().is_ok());
    assert!(cfg(None, 1, 100, (32 << 20) + 1).validate().is_err());
    assert!(cfg(None, 1, 1 << 20, 32 << 20).validate().is_ok());
    assert!(cfg(None, 1, usize::MAX - 10, 32 << 20).validate().is_err());
}
