//! E11 (throwaway bench, untracked): does the engine start and serve jobs with N shards?
//! E11_SHARDS, E11_MODE=memory|balanced|strict, E11_DIR (data directory).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::{HashMap, HashSet};

#[test]
#[ignore]
fn e11() {
    let shards: usize = std::env::var("E11_SHARDS").unwrap().parse().unwrap();
    let mode = std::env::var("E11_MODE").unwrap();
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.durability = match mode.as_str() {
        "memory" => Durability::Memory,
        "balanced" => Durability::Balanced,
        _ => Durability::Strict,
    };
    let dir = std::env::var("E11_DIR").ok();
    if mode != "memory" {
        cfg.storage.data_dir = dir.clone();
    }
    eprintln!("E11 start shards={shards} mode={mode}");
    let server = Server::start(cfg).expect("start");
    eprintln!("E11 started");
    let addr = server.tcp_addr().unwrap();
    let mut c = Client::connect_tcp(addr).unwrap();

    // Ids chosen so that every shard (including the highest identifier) receives at least 20 jobs.
    let mut per: HashMap<usize, Vec<u128>> = HashMap::new();
    let mut id: u128 = 1;
    while (0..shards).any(|s| per.get(&s).map_or(0, |v| v.len()) < 20) {
        let s = shard_for(1, &id.to_le_bytes(), shards);
        let e = per.entry(s).or_default();
        if e.len() < 20 {
            e.push(id);
        }
        id += 1;
    }
    let ids: Vec<u128> = per.values().flatten().copied().collect();
    for &i in &ids {
        let r = c
            .call(&Request::PushJob(PushRequest {
                job_id: i,
                channel_id: 1,
                priority: 0,
                max_attempts: 0,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![9; 64],
            }))
            .unwrap();
        assert!(matches!(r, Response::Push(_)), "push {i}: {r:?}");
    }
    let top = shards - 1;
    eprintln!(
        "E11 pushed={} jobs_to_shard_{top}={} shards_hit={}",
        ids.len(),
        per[&top].len(),
        per.len()
    );

    let mut got: HashSet<u128> = HashSet::new();
    let mut empty = 0;
    while got.len() < ids.len() && empty < 20 {
        match c
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 30_000,
                max: 64,
                wait_ms: 100,
            })
            .unwrap()
        {
            Response::ClaimBatch(js) if !js.is_empty() => {
                let res: Vec<Reservation> = js
                    .iter()
                    .map(|j| Reservation {
                        job_id: j.job_id,
                        reservation_id: j.reservation_id,
                        fencing_token: j.fencing_token,
                    })
                    .collect();
                for j in &js {
                    got.insert(j.job_id);
                }
                match c.call(&Request::AckBatch(res)).unwrap() {
                    Response::AckBatch(v) => {
                        assert!(v.iter().all(|e| e.is_none()), "ack err {v:?}")
                    }
                    o => panic!("ack: {o:?}"),
                }
            }
            _ => empty += 1,
        }
    }
    let want: HashSet<u128> = ids.iter().copied().collect();
    assert_eq!(got, want, "jobs manquants ou inattendus");
    for &i in &per[&top] {
        match c.call(&Request::GetJob { job_id: i }).unwrap() {
            Response::Job(v) => assert_eq!(v.state, JobState::Completed, "job {i}"),
            o => panic!("get {i}: {o:?}"),
        }
    }
    eprintln!(
        "E11 claimed_acked={} top_shard_completed={}",
        got.len(),
        per[&top].len()
    );
    server.shutdown();
    if let Some(d) = dir.filter(|_| mode != "memory") {
        let p = std::path::Path::new(&d).join(format!("shard-{top}"));
        let bytes: u64 = std::fs::read_dir(&p)
            .map(|r| {
                r.flatten()
                    .filter_map(|e| e.metadata().ok())
                    .map(|m| m.len())
                    .sum()
            })
            .unwrap_or(0);
        eprintln!("E11 wal_dir_shard_{top}={} bytes={bytes}", p.display());
    }
    eprintln!("E11 DONE");
}
