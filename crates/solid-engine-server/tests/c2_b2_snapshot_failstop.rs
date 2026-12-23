//! C2-F case B, campaign B2: can a snapshot make durable a mutation whose WAL write failed?
//! Existing injection: `INJECT_IO_ERROR` (WAL append and fsync fail; snapshot writes do not), so a
//! job pushed after the injection is NEVER in the WAL: if it reappears after restart, a snapshot made it durable.
//! Run with and without `SOLID_ENGINE_SNAPSHOT_WORKER=1` (variable read once per process). Ignored by default.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::SNAPSHOTS_IN_FLIGHT;
use solid_engine_server::Server;
use solid_engine_storage::INJECT_IO_ERROR;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

type C = Client<std::net::TcpStream>;

fn cfg(dir: &Path, mode: Durability) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = mode;
    cfg.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 20;
    cfg.jobs.completed_retention_ms = 3_600_000;
    cfg
}

fn push(c: &mut C, id: u128, payload: usize) -> bool {
    let r = PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![9; payload],
    };
    matches!(c.call(&Request::PushJob(r)), Ok(Response::Push(_)))
}

fn live_set(dir: &Path, mode: Durability, ids: &BTreeSet<u128>) -> BTreeSet<u128> {
    let srv = Server::start(cfg(dir, mode)).expect("redémarrage");
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let live = ids
        .iter()
        .copied()
        .filter(|i| {
            matches!(
                c.call(&Request::GetJob { job_id: *i }),
                Ok(Response::Job(_))
            )
        })
        .collect();
    srv.shutdown();
    live
}

fn snaps(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir.join("data/shard-0"))
        .map(|d| {
            d.filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .filter(|n| n.ends_with(".snap"))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

struct Case {
    name: &'static str,
    payload: usize,
    pre: u128,
    wait_inflight: bool,
    post: u128,
}

fn run(case: &Case, mode: Durability) -> Vec<String> {
    let tag = format!("{} {:?}", case.name, mode);
    let dir: PathBuf =
        std::env::temp_dir().join(format!("se-b2-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    INJECT_IO_ERROR.store(false, SeqCst);
    let mut fails = vec![];
    let (mut pre_ids, mut post_ids) = (BTreeSet::new(), BTreeSet::new());
    let srv = Server::start(cfg(&dir, mode)).unwrap();
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    for id in 1..=case.pre {
        assert!(
            push(&mut c, id, case.payload),
            "{tag}: push {id} refusé avant injection"
        );
        pre_ids.insert(id);
    }
    let mut next = case.pre + 1;
    if case.wait_inflight {
        let end = Instant::now() + Duration::from_secs(20);
        while SNAPSHOTS_IN_FLIGHT.load(SeqCst) == 0 && Instant::now() < end {
            assert!(
                push(&mut c, next, case.payload),
                "{tag}: push {next} refusé avant injection"
            );
            pre_ids.insert(next);
            next += 1;
        }
    } else {
        std::thread::sleep(Duration::from_millis(500));
    }
    let snaps_before = snaps(&dir);
    let inflight = SNAPSHOTS_IN_FLIGHT.load(SeqCst);
    INJECT_IO_ERROR.store(true, SeqCst);
    let mut accepted_after = 0;
    for i in 0..case.post {
        let id = 1_000_000 + i;
        post_ids.insert(id);
        if push(&mut c, id, case.payload) {
            accepted_after += 1;
        }
    }
    let probe_refused = !push(&mut c, 2_000_000, case.payload);
    post_ids.insert(2_000_000);
    std::thread::sleep(Duration::from_millis(2000));
    let snaps_after = snaps(&dir);
    drop(c);
    srv.shutdown();
    INJECT_IO_ERROR.store(false, SeqCst);
    let all: BTreeSet<u128> = pre_ids.iter().chain(post_ids.iter()).copied().collect();
    let l1 = live_set(&dir, mode, &all);
    let l2 = live_set(&dir, mode, &all);
    let leaked: Vec<_> = post_ids.intersection(&l1).collect();
    let lost: Vec<_> = pre_ids.difference(&l1).collect();
    println!(
        "C2B2 [{tag}] snapshot en vol à l'injection : {inflight} ; snapshots avant/après : {}→{} ; acceptés après injection : {accepted_after}/{} ; probe refusé : {probe_refused} ; vivants {} (pré {} / post {}) ; fuites post→durable {} ; confirmés perdus {}",
        snaps_before.len(),
        snaps_after.len(),
        case.post,
        l1.len(),
        pre_ids.len(),
        post_ids.len(),
        leaked.len(),
        lost.len()
    );
    if !leaked.is_empty() {
        fails.push(format!(
            "{tag} : {} jobs jamais journalisés sont durables (snapshot ?) : {:?}",
            leaked.len(),
            &leaked[..leaked.len().min(5)]
        ));
    }
    // In balanced mode the ACK precedes the write: the writer lag at the time of injection is an expected outcome of the contract, not an anomaly.
    let strict = mode == Durability::Strict;
    if strict && !lost.is_empty() {
        fails.push(format!(
            "{tag} : {} jobs confirmés avant l'injection perdus : {:?}",
            lost.len(),
            &lost[..lost.len().min(5)]
        ));
    }
    if l1 != l2 {
        fails.push(format!(
            "{tag} : états différents entre les deux redémarrages"
        ));
    }
    if strict && !probe_refused {
        fails.push(format!("{tag} : push confirmé après fail-stop"));
    }
    let _ = std::fs::remove_dir_all(&dir);
    fails
}

#[test]
#[ignore]
fn c2_b2_snapshot_after_wal_failure() {
    println!(
        "C2B2 SOLID_ENGINE_SNAPSHOT_WORKER = {:?}",
        std::env::var("SOLID_ENGINE_SNAPSHOT_WORKER").ok()
    );
    let cases = [
        Case {
            name: "B2.1 hors snapshot",
            payload: 32,
            pre: 30,
            wait_inflight: false,
            post: 100,
        },
        Case {
            name: "B2.4 snapshot déjà publié",
            payload: 32,
            pre: 100,
            wait_inflight: false,
            post: 100,
        },
        Case {
            name: "B2.2 en vol, peu de pushes",
            payload: 60_000,
            pre: 100,
            wait_inflight: true,
            post: 3,
        },
        Case {
            name: "B2.3 en vol, rafale",
            payload: 60_000,
            pre: 100,
            wait_inflight: true,
            post: 150,
        },
    ];
    let mut fails = vec![];
    for mode in [Durability::Strict, Durability::Balanced] {
        for case in &cases {
            fails.extend(run(case, mode));
        }
    }
    for f in &fails {
        println!("C2B2 ÉCHEC {f}");
    }
    assert!(fails.is_empty(), "{} invariants violés", fails.len());
}
