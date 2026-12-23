//! E9-H3 C2-T0: WAL cost (bytes on disk) per command, strict, 1 shard, snapshot disabled.
//! Characterization only: no capacity controller. Ignored test: `cargo test --release -p solid-engine-server
//! --test c2_wal_cost -- --ignored --nocapture`.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::Path;
use std::time::Duration;

const N: u128 = 500;
const PAYLOAD: usize = 32;

fn wal_bytes(dir: &Path) -> u64 {
    let sd = dir.join("data").join("shard-0");
    std::fs::read_dir(sd)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
        .map(|e| e.metadata().unwrap().len())
        .sum()
}

fn push_req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 10,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![9; PAYLOAD],
    }
}

fn rsv(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

type C = Client<std::net::TcpStream>;

fn claim_n(c: &mut C, n: u128, lease_ms: u32) -> Vec<ClaimedJob> {
    // Zero-delay retries may only become available after a tick: wait at most 5 s.
    let mut out = Vec::new();
    for _ in 0..50 {
        let want = n as usize - out.len();
        match c
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms,
                max: (want as u32).min(250),
                wait_ms: 0,
            })
            .unwrap()
        {
            Response::ClaimBatch(mut v) => out.append(&mut v),
            r => panic!("{r:?}"),
        }
        if out.len() as u128 == n {
            return out;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("claim_n: {} sur {n}", out.len());
}

// Batches are limited to 256 items: batches of 250.
fn push_batch(c: &mut C, reqs: Vec<PushRequest>) {
    for ch in reqs.chunks(250) {
        match c.call(&Request::PushBatch(ch.to_vec())).unwrap() {
            Response::PushBatch(v) => assert!(v.iter().all(|x| x.is_ok())),
            x => panic!("{x:?}"),
        }
    }
}

fn ack_batch(c: &mut C, rs: Vec<Reservation>) {
    for ch in rs.chunks(250) {
        match c.call(&Request::AckBatch(ch.to_vec())).unwrap() {
            Response::AckBatch(v) => assert!(v.iter().all(|x| x.is_none())),
            x => panic!("{x:?}"),
        }
    }
}

struct Rep {
    rows: Vec<String>,
}

impl Rep {
    fn row(&mut self, dir: &Path, name: &str, ops: u128, before: u64) {
        let after = wal_bytes(dir);
        let d = after - before;
        self.rows.push(format!(
            "C2T0 {name:<34} ops={ops:<5} octets={d:<7} par_op={:.1}",
            d as f64 / ops as f64
        ));
    }
}

#[test]
#[ignore]
fn c2_t0_wal_cost_per_command() {
    let root = std::env::temp_dir().join(format!("se-c2t0-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 0;
    let server = Server::start(cfg).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let mut r = Rep { rows: vec![] };
    let mut id: u128 = 0;
    let mut next = || {
        id += 1;
        id
    };

    // single push (expected 36+27+32 = 95 B)
    let b = wal_bytes(&root);
    let ids: Vec<u128> = (0..N).map(|_| next()).collect();
    for &i in &ids {
        c.call(&Request::PushJob(push_req(i))).unwrap();
    }
    r.row(&root, "push", N, b);

    // push batch
    let b = wal_bytes(&root);
    let reqs: Vec<PushRequest> = (0..N).map(|_| push_req(next())).collect();
    push_batch(&mut c, reqs);
    r.row(&root, "push_batch", N, b);

    // single claim
    let b = wal_bytes(&root);
    let mut claimed = Vec::new();
    for _ in 0..N {
        match c
            .call(&Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 60_000,
                wait_ms: 0,
            })
            .unwrap()
        {
            Response::Claim(Some(j)) => claimed.push(j),
            x => panic!("{x:?}"),
        }
    }
    r.row(&root, "claim", N, b);

    // extend
    let b = wal_bytes(&root);
    for j in &claimed {
        c.call(&Request::ExtendLease {
            reservation: rsv(j),
            lease_ms: 60_000,
        })
        .unwrap();
    }
    r.row(&root, "extend", N, b);

    // single ack
    let b = wal_bytes(&root);
    for j in &claimed {
        c.call(&Request::AckJob(rsv(j))).unwrap();
    }
    r.row(&root, "ack", N, b);

    // duplicate ack (already acknowledged): refusal expected, WAL?
    let b = wal_bytes(&root);
    for j in &claimed {
        let _ = c.call(&Request::AckJob(rsv(j))).unwrap();
    }
    r.row(&root, "ack_duplique(refuse)", N, b);

    // batch claim then batch ack
    let b = wal_bytes(&root);
    let cb = claim_n(&mut c, N, 60_000);
    r.row(&root, "claim_batch", N, b);
    let b = wal_bytes(&root);
    ack_batch(&mut c, cb.iter().map(rsv).collect());
    r.row(&root, "ack_batch", N, b);

    // nack retry / fail: republish N jobs
    let ids: Vec<u128> = (0..N).map(|_| next()).collect();
    push_batch(&mut c, ids.iter().map(|&i| push_req(i)).collect());
    let cl = claim_n(&mut c, N, 60_000);
    let b = wal_bytes(&root);
    for j in &cl {
        c.call(&Request::NackJob {
            reservation: rsv(j),
            kind: NackKind::Retry { delay_ms: Some(0) },
        })
        .unwrap();
    }
    r.row(&root, "nack_retry", N, b);
    let cl = claim_n(&mut c, N, 60_000);
    let b = wal_bytes(&root);
    for j in &cl {
        c.call(&Request::NackJob {
            reservation: rsv(j),
            kind: NackKind::Fail,
        })
        .unwrap();
    }
    r.row(&root, "nack_fail(dead)", N, b);

    // cancel
    let ids: Vec<u128> = (0..N).map(|_| next()).collect();
    push_batch(&mut c, ids.iter().map(|&i| push_req(i)).collect());
    let b = wal_bytes(&root);
    for &i in &ids {
        c.call(&Request::CancelJob { job_id: i }).unwrap();
    }
    r.row(&root, "cancel", N, b);

    // lease expiration (no client command)
    let ids: Vec<u128> = (0..N).map(|_| next()).collect();
    push_batch(&mut c, ids.iter().map(|&i| push_req(i)).collect());
    let _ = claim_n(&mut c, N, 2000);
    let b = wal_bytes(&root);
    std::thread::sleep(Duration::from_millis(3500));
    c.call(&Request::Ping).unwrap();
    r.row(&root, "expiration_lease(N jobs, lease 2 s)", N, b);
    // Does a later claim (60 B per job) force further expirations (52 B)?
    let b = wal_bytes(&root);
    let n_claimed = match c
        .call(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 60_000,
            max: 250,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::ClaimBatch(v) => v.len() as u128,
        x => panic!("{x:?}"),
    };
    r.row(
        &root,
        "claim_apres_expiration(250 max)",
        n_claimed.max(1),
        b,
    );
    eprintln!("C2T0 claimés après expiration = {n_claimed}");

    // reads and refusals
    let b = wal_bytes(&root);
    for i in 1..=N {
        let _ = c.call(&Request::GetJob { job_id: i }).unwrap();
    }
    r.row(&root, "get_job", N, b);
    let b = wal_bytes(&root);
    for _ in 0..N {
        let _ = c
            .call(&Request::GetQueueStats {
                channel_id: Some(1),
            })
            .unwrap();
    }
    r.row(&root, "get_queue_stats", N, b);
    let b = wal_bytes(&root);
    for _ in 0..N {
        let _ = c
            .call(&Request::WaitForJob {
                channel_id: 1,
                timeout_ms: 0,
            })
            .unwrap();
    }
    r.row(&root, "wait_for_job", N, b);
    let b = wal_bytes(&root);
    for _ in 0..N {
        let _ = c
            .call(&Request::ClaimNextJob {
                channel_id: 2,
                lease_ms: 1000,
                wait_ms: 0,
            })
            .unwrap();
    }
    r.row(&root, "claim_file_vide", N, b);
    let b = wal_bytes(&root);
    for i in 1..=N {
        let _ = c.call(&Request::PushJob(push_req(i))).unwrap();
    }
    r.row(&root, "push_duplique(refuse/idempotent)", N, b);
    let b = wal_bytes(&root);
    for i in 1..=N {
        let _ = c
            .call(&Request::CancelJob {
                job_id: 1_000_000 + i,
            })
            .unwrap();
    }
    r.row(&root, "cancel_inconnu(refuse)", N, b);

    println!("C2T0 en-tête segment=8 ; push attendu=95 claim=60 ack/extend/cancel/dead=44 retry=52 (wire_len)");
    for l in &r.rows {
        println!("{l}");
    }
    drop(c);
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}
