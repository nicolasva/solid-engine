//! E9-H3 C2-T16: does the `Overloaded` refusal precede any mutation, and what batch semantics exist?
//! Engine unchanged, without the C2 controller. The only existing capacity refusal, `max_jobs_per_shard` (shard.rs:448,
//! `Overloaded` "shard job limit reached"), serves as an observable substitute: same error code, same position
//! (before `commit`). The claim/extend/cancel paths have no capacity refusal today: they are audited
//! by code reading (§42), not tested here.
//! `cargo test --release -p solid-engine-server --test c2_t16_overloaded_boundary -- --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::{Path, PathBuf};
use std::sync::Arc;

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

fn limited_shard(limit: usize) -> Shard {
    let mut cfg = Config::default();
    cfg.limits.max_jobs_per_shard = limit;
    cfg.jobs.retry.jitter = 0.0;
    let mut s = Shard::new(0, Arc::new(cfg));
    s.set_logging(true);
    s
}

fn drain(s: &mut Shard) -> Vec<(u8, u64)> {
    s.take_log()
        .iter()
        .map(|r: &Record| (r.record_type(), r.wire_len()))
        .collect()
}

#[test]
fn c2_t16_1_push_refused_before_mutation() {
    let mut s = limited_shard(5);
    for i in 1..=5 {
        s.push(preq(i, 3), 0).unwrap();
    }
    drain(&mut s);
    let (stats0, sizes0) = (s.stats(None, 1), s.encode_snapshot());
    let e = s.push(preq(99, 3), 1).unwrap_err();
    let (stats1, sizes1) = (s.stats(None, 1), s.encode_snapshot());
    let recs = drain(&mut s);
    // push of an existing id at the limit: duplicate accepted without a write (the duplicate check precedes capacity)
    let dup = s.push(preq(3, 3), 1).unwrap();
    let dup_recs = drain(&mut s);
    println!(
        "C2T16.1 limite atteinte : push -> {:?} ({}) ; records={} ; état identique (stats, snapshot)={} ; get(99)={:?} ; doublon à la limite -> duplicate={} records={}",
        e.code,
        e.message,
        recs.len(),
        sizes0 == sizes1 && format!("{stats0:?}") == format!("{stats1:?}"),
        s.get(99, 1).err().map(|e| e.code),
        dup.duplicate,
        dup_recs.len()
    );
    assert_eq!(e.code, ErrorCode::Overloaded);
    assert!(recs.is_empty() && sizes0 == sizes1 && s.get(99, 1).is_err());
    assert!(dup.duplicate && dup_recs.is_empty());
}

#[test]
fn c2_t16_1b_refusal_after_tick_may_write_funded_records() {
    // The tick precedes the check: a refusal may be preceded by autonomous writes (already funded by the credit).
    let mut s = limited_shard(3);
    for i in 1..=3 {
        s.push(preq(i, 5), 0).unwrap();
    }
    for _ in 0..3 {
        s.claim(1, 300, 0).unwrap().unwrap();
    }
    drain(&mut s);
    let e = s.push(preq(99, 3), 301).unwrap_err();
    let recs = drain(&mut s);
    println!("C2T16.1b push refusé à t=301 avec 3 leases échues : {:?} ; records écrits avant le refus = {:?}", e.code, recs);
    assert_eq!(e.code, ErrorCode::Overloaded);
    assert!(recs.len() == 3 && recs.iter().all(|r| r == &(5, 52)));
}

fn start(root: &Path, shards: usize, limit: usize) -> (Server, C) {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = shards;
    cfg.limits.max_jobs_per_shard = limit;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 0;
    let s = Server::start(cfg).unwrap();
    let c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
    (s, c)
}

fn wal_pushes(root: &Path, shards: usize) -> Vec<u128> {
    let mut ids = vec![];
    for sh in 0..shards {
        if let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) {
            for e in rd
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
            {
                let d = std::fs::read(e.path()).unwrap();
                let mut off = 8usize;
                while off + 36 <= d.len() {
                    let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                    if d[off + 5] == 1 {
                        ids.push(u128::from_le_bytes(
                            d[off + 16..off + 32].try_into().unwrap(),
                        ));
                    }
                    off += 36 + len;
                }
            }
        }
    }
    ids.sort();
    ids
}

fn batch(c: &mut C, ids: std::ops::RangeInclusive<u128>) -> Vec<Result<PushOutcome>> {
    match c
        .call(&Request::PushBatch(ids.map(|i| preq(i, 3)).collect()))
        .unwrap()
    {
        Response::PushBatch(v) => v,
        x => panic!("{x:?}"),
    }
}

fn run_batch(tag: &str, shards: usize, limit: usize, n: u128) {
    let root: PathBuf = std::env::temp_dir().join(format!("se-c2t16-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (srv, mut c) = start(&root, shards, limit);
    let res = batch(&mut c, 1..=n);
    let ok: Vec<u128> = (1..=n)
        .zip(&res)
        .filter(|(_, r)| r.is_ok())
        .map(|(i, _)| i)
        .collect();
    let over: Vec<u128> = (1..=n)
        .zip(&res)
        .filter(|(_, r)| {
            r.as_ref()
                .err()
                .is_some_and(|e| e.code == ErrorCode::Overloaded)
        })
        .map(|(i, _)| i)
        .collect();
    let other = res.len() - ok.len() - over.len();
    // contiguous prefix?
    let prefix = ok.iter().enumerate().all(|(k, &i)| i == k as u128 + 1);
    // are the refused ones absent (GetJob)?
    let leaked = over
        .iter()
        .filter(|&&i| matches!(c.call(&Request::GetJob { job_id: i }), Ok(Response::Job(_))))
        .count();
    drop(c);
    srv.shutdown();
    let wal = wal_pushes(&root, shards);
    let (srv2, mut c2) = start(&root, shards, limit);
    let present_ok = ok
        .iter()
        .filter(|&&i| {
            matches!(
                c2.call(&Request::GetJob { job_id: i }),
                Ok(Response::Job(_))
            )
        })
        .count();
    let present_over = over
        .iter()
        .filter(|&&i| {
            matches!(
                c2.call(&Request::GetJob { job_id: i }),
                Ok(Response::Job(_))
            )
        })
        .count();
    println!(
        "C2T16.2 {tag} : {shards} shard(s), limite {limit}/shard, lot de {n} : acceptés={} Overloaded={} autres={other} ; acceptés = préfixe contigu : {prefix} ; refusés visibles={leaked} ; WAL Push={} (= acceptés : {}) ; après restart : acceptés présents={present_ok}/{}, refusés présents={present_over}",
        ok.len(),
        over.len(),
        wal.len(),
        wal == ok,
        ok.len()
    );
    assert!(wal == ok && leaked == 0 && present_ok == ok.len() && present_over == 0 && other == 0);
    drop(c2);
    srv2.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn c2_t16_2_pushbatch_semantics() {
    // 1 shard: the batch exceeds the remaining capacity partway through
    run_batch("S1", 1, 20, 30);
    // 4 shards: each sub-batch is applied separately; the refusals do not form a prefix
    run_batch("S4", 4, 5, 60);
}

#[test]
fn c2_t16_3_single_push_over_tcp() {
    let root: PathBuf =
        std::env::temp_dir().join(format!("se-c2t16-single-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (srv, mut c) = start(&root, 1, 3);
    for i in 1..=3 {
        assert!(matches!(
            c.call(&Request::PushJob(preq(i, 3))),
            Ok(Response::Push(_))
        ));
    }
    let r = c.call(&Request::PushJob(preq(4, 3)));
    println!("C2T16.3 push client au-delà de la limite : {r:?}");
    let g = c.call(&Request::GetJob { job_id: 4 });
    println!("C2T16.3 GetJob(4) après refus : {g:?}");
    assert!(format!("{r:?}").contains("Overloaded"));
    assert!(!matches!(g, Ok(Response::Job(_))));
    drop(c);
    srv.shutdown();
    assert_eq!(wal_pushes(&root, 1), vec![1, 2, 3]);
    let _ = std::fs::remove_dir_all(&root);
}
