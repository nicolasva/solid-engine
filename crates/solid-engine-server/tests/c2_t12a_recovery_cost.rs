//! E9-H3 C2-T12-a : cost of `finish_recovery` (phase B) at restart, without controller or saturation.
//! The "ceiling" is purely theoretical: it affects neither admission nor writes; it is used to express
//! phase B writes as a fraction of a ceiling equal to the WAL size before restart.
//! `cargo test --release -p solid-engine-server --test c2_t12a_recovery_cost -- --ignored --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::{Path, PathBuf};
use std::time::Instant;

type C = Client<std::net::TcpStream>;

fn preq(id: u128, max_attempts: u32) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 32],
    }
}

struct Env {
    root: PathBuf,
    shards: usize,
}

impl Env {
    fn new(n: &str, shards: usize) -> Env {
        let root = std::env::temp_dir().join(format!("se-c2t12a-{n}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        Env { root, shards }
    }
    fn start(&self) -> (Server, C) {
        let mut cfg = Config::default();
        cfg.server.tcp_addr = Some("127.0.0.1:0".into());
        cfg.engine.shards = self.shards;
        cfg.storage.durability = Durability::Strict;
        cfg.storage.data_dir = Some(self.root.join("data").to_string_lossy().into());
        cfg.storage.snapshot_every_records = 0;
        cfg.jobs.completed_retention_ms = 3_600_000;
        let s = Server::start(cfg).unwrap();
        let c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
        (s, c)
    }
}

#[derive(Default, Clone, Debug)]
struct W {
    n: [u64; 8],
    file_bytes: u64,
    segs: u64,
    per_shard_bytes: Vec<u64>,
    per_shard_segs: Vec<u64>,
}

fn walk(root: &Path, shards: usize) -> W {
    let mut w = W::default();
    for sh in 0..shards {
        let (mut fb, mut sg) = (0u64, 0u64);
        if let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) {
            for e in rd
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
            {
                let d = std::fs::read(e.path()).unwrap();
                fb += d.len() as u64;
                sg += 1;
                let mut off = 8usize;
                while off + 36 <= d.len() {
                    let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                    w.n[d[off + 5] as usize] += 1;
                    off += 36 + len;
                }
            }
        }
        w.file_bytes += fb;
        w.segs += sg;
        w.per_shard_bytes.push(fb);
        w.per_shard_segs.push(sg);
    }
    w
}

fn fill(c: &mut C, jobs: u128) -> usize {
    let mut id = 1u128;
    while id <= jobs {
        let hi = (id + 255).min(jobs + 1);
        let batch: Vec<_> = (id..hi)
            .map(|i| preq(i, if i % 10 == 0 { 1 } else { 5 }))
            .collect();
        assert!(matches!(
            c.call(&Request::PushBatch(batch)),
            Ok(Response::PushBatch(_))
        ));
        id = hi;
    }
    let mut claimed = 0;
    loop {
        match c
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 3_600_000,
                max: 256,
                wait_ms: 0,
            })
            .unwrap()
        {
            Response::ClaimBatch(v) if !v.is_empty() => claimed += v.len(),
            _ => return claimed,
        }
    }
}

fn run(tag: &str, shards: usize, jobs: u128, rotate: Option<(u64, u64)>) {
    if let Some((r, h)) = rotate {
        std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", r.to_string());
        std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", h.to_string());
    } else {
        std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
        std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
    }
    let env = Env::new(tag, shards);
    let (srv, mut c) = env.start();
    let claimed = fill(&mut c, jobs);
    drop(c);
    srv.shutdown();
    let b = walk(&env.root, shards);
    let dead_expected = jobs / 10;
    let retry_expected = claimed as u128 - dead_expected;
    println!(
        "C2T12a {tag:<4} avant : shards={shards} jobs={jobs} Claimed={claimed} WAL={} o, segments={}, par shard={:?}",
        b.file_bytes, b.segs, b.per_shard_bytes
    );
    let t0 = Instant::now();
    let (srv, mut c) = env.start();
    let boot = t0.elapsed();
    let a = walk(&env.root, shards);
    let (dr, dd) = (a.n[5] - b.n[5], a.n[6] - b.n[6]);
    let added = a.file_bytes - b.file_bytes;
    let rec_bytes = dr * 52 + dd * 44;
    let max_shard_added = (0..shards)
        .map(|i| a.per_shard_bytes[i] - b.per_shard_bytes[i])
        .max()
        .unwrap();
    println!(
        "C2T12a {tag:<4} phase B : Retry={dr} (attendu {retry_expected}) Dead={dd} (attendu {dead_expected}) octets_records={rec_bytes} octets_fichiers={added} (en-têtes de segments={}) segments créés={} ; max par shard={max_shard_added} ; démarrage={:?}",
        added - rec_bytes,
        a.segs - b.segs,
        boot
    );
    println!(
        "C2T12a {tag:<4} plafond théorique L = WAL avant ({} o) : phase B ajoute {:.2} % de L ; WAL après = {:.2} × L",
        b.file_bytes,
        100.0 * added as f64 / b.file_bytes as f64,
        a.file_bytes as f64 / b.file_bytes as f64
    );
    let probe = match c.call(&Request::GetJob { job_id: 1 }) {
        Ok(Response::Job(j)) => format!("{:?}", j.state),
        x => format!("{x:?}"),
    };
    let probe10 = match c.call(&Request::GetJob { job_id: 10 }) {
        Ok(Response::Job(j)) => format!("{:?}", j.state),
        x => format!("{x:?}"),
    };
    println!("C2T12a {tag:<4} états après récupération : job 1 = {probe}, job 10 (max_attempts=1) = {probe10}");
    drop(c);
    srv.shutdown();
    let (srv, c) = env.start();
    let a2 = walk(&env.root, shards);
    println!(
        "C2T12a {tag:<4} second redémarrage : octets ajoutés={} records ajoutés={}",
        a2.file_bytes as i64 - a.file_bytes as i64,
        a2.n.iter().sum::<u64>() as i64 - a.n.iter().sum::<u64>() as i64
    );
    drop(c);
    srv.shutdown();
    let _ = std::fs::remove_dir_all(&env.root);
}

#[test]
#[ignore]
fn c2_t12a_recovery_cost() {
    run("S1", 1, 1_000, None);
    run("S2", 4, 40_000, None);
    // Same load with fine-grained rotation: does phase B (a single append per shard) create segments?
    run("S3", 4, 40_000, Some((64 * 1024, 128 * 1024)));
}
