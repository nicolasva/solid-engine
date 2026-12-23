//! E9-H3 C2-T12-c : lease obligations before / after `finish_recovery`, over several claim -> restart cycles.
//! Engine unchanged, no controller. Checks the D7 model: O(lease) = 52 per Claimed job, 0 for a Ready job.
//! `cargo test --release -p solid-engine-server --test c2_t12c_lease_obligations -- --ignored --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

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

fn start(root: &Path, shards: usize) -> (Server, C) {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = shards;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 0;
    cfg.jobs.completed_retention_ms = 3_600_000;
    let s = Server::start(cfg).unwrap();
    let c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
    (s, c)
}

/// Counts records by type and WAL file bytes.
fn walk(root: &Path, shards: usize) -> ([u64; 8], u64) {
    let (mut n, mut bytes) = ([0u64; 8], 0u64);
    for sh in 0..shards {
        if let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) {
            for e in rd
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
            {
                let d = std::fs::read(e.path()).unwrap();
                bytes += d.len() as u64;
                let mut off = 8usize;
                while off + 36 <= d.len() {
                    let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                    n[d[off + 5] as usize] += 1;
                    off += 36 + len;
                }
            }
        }
    }
    (n, bytes)
}

fn states(c: &mut C, jobs: u128) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    for id in 1..=jobs {
        let k = match c.call(&Request::GetJob { job_id: id }) {
            Ok(Response::Job(j)) => format!("{:?}", j.state),
            x => format!("{x:?}"),
        };
        *m.entry(k).or_insert(0) += 1;
    }
    m
}

fn claim_all(c: &mut C) -> u64 {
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
            Response::ClaimBatch(v) if !v.is_empty() => claimed += v.len() as u64,
            _ => return claimed,
        }
    }
}

fn run(tag: &str, shards: usize, jobs: u128) {
    let root: PathBuf =
        std::env::temp_dir().join(format!("se-c2t12c-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (mut srv, mut c) = start(&root, shards);
    let mut id = 1u128;
    while id <= jobs {
        let hi = (id + 255).min(jobs + 1);
        // max_attempts : 1 (10 %), 2 (10 %), 3 (80 %) : three cycles exhaust all jobs
        let b: Vec<_> = (id..hi)
            .map(|i| {
                preq(
                    i,
                    if i % 10 == 0 {
                        1
                    } else if i % 10 == 5 {
                        2
                    } else {
                        3
                    },
                )
            })
            .collect();
        assert!(matches!(
            c.call(&Request::PushBatch(b)),
            Ok(Response::PushBatch(_))
        ));
        id = hi;
    }
    let mut ok = true;
    for cycle in 1..=4 {
        let (n0, b0) = walk(&root, shards);
        let claimed = claim_all(&mut c);
        let (n1, b1) = walk(&root, shards);
        let claim_recs = n1[2] - n0[2];
        let claim_bytes = b1 - b0;
        let o_before = 52 * claimed; // D7 model: lease credit of 52 B per Claimed job
        drop(c);
        srv.shutdown();
        let (s2, mut c2) = start(&root, shards);
        let (n2, b2) = walk(&root, shards);
        let (dr, dd) = (n2[5] - n1[5], n2[6] - n1[6]);
        let phase_b = b2 - b1;
        let phase_b_records = dr * 52 + dd * 44;
        let st = states(&mut c2, jobs);
        let ready =
            st.get("Ready").copied().unwrap_or(0) + st.get("Scheduled").copied().unwrap_or(0);
        let claimed_after = st.get("Claimed").copied().unwrap_or(0);
        let o_after = 52 * claimed_after; // D7: no credit for a Ready job
        let o_prefund = 112 * ready; // counter-example: claim 60 + lease 52 prefunded per Ready job
        let once = dr + dd == claimed;
        let inv_d7 = phase_b + o_after <= o_before;
        let inv_prefund = phase_b + o_prefund <= o_before;
        ok &= once && inv_d7 && claimed_after == 0 && claim_bytes == 60 * claim_recs;
        println!(
            "C2T12c {tag} cycle {cycle}: Claimed={claimed} (Claim records={claim_recs}, {claim_bytes} o) | O_avant={o_before} | phase B: Retry={dr} Dead={dd} = {phase_b_records} o (fichiers {phase_b} o), transitions/job Claimed exactement 1 : {once} | états={st:?} | O_après(D7)={o_after}, marge P+O = {} o | préfinancement 112/Ready : O={o_prefund}, invariant {}",
            o_before as i64 - (phase_b + o_after) as i64,
            if inv_prefund { "tenu" } else { "VIOLÉ" }
        );
        drop(c2);
        s2.shutdown();
        let (s3, c3) = start(&root, shards);
        let (n3, b3) = walk(&root, shards);
        println!(
            "C2T12c {tag} cycle {cycle}: 2e redémarrage : +{} o, +{} records",
            b3 - b2,
            n3.iter().sum::<u64>() - n2.iter().sum::<u64>()
        );
        ok &= b3 == b2;
        srv = s3;
        c = c3;
        if ready == 0 {
            break;
        }
    }
    println!("C2T12c {tag} verdict : {}", if ok { "OK" } else { "ÉCHEC" });
    assert!(ok);
    drop(c);
    srv.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
#[ignore]
fn c2_t12c_lease_obligations() {
    run("S1", 1, 2_000);
    run("S4", 4, 4_000);
}
