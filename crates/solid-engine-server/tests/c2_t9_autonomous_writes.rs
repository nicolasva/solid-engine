//! E9-H3 C2-T9: autonomous WAL writes (tick, reads, shard loop, recovery). Characterization only,
//! engine unchanged, no artificial saturation.
//! `cargo test --release -p solid-engine-server --test c2_t9_autonomous_writes -- --ignored --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

type C = Client<std::net::TcpStream>;

fn name(t: u8) -> &'static str {
    match t {
        1 => "Push",
        2 => "Claim",
        3 => "Extend",
        4 => "Ack",
        5 => "Retry",
        6 => "Dead",
        7 => "Cancel",
        _ => "?",
    }
}

fn shard(f: impl FnOnce(&mut Config)) -> Shard {
    let mut cfg = Config::default();
    cfg.jobs.retry.jitter = 0.0;
    f(&mut cfg);
    let mut s = Shard::new(0, Arc::new(cfg));
    s.set_logging(true);
    s
}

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

fn rsv(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

/// Drains the shard's journal: (types in order, WAL bytes = Σ wire_len).
fn drain(s: &mut Shard) -> (Vec<u8>, u64) {
    let recs: Vec<Record> = s.take_log();
    (
        recs.iter().map(|r| r.record_type()).collect(),
        recs.iter().map(|r| r.wire_len()).sum(),
    )
}

/// Summary "Retry×10 Claim×5", keeping the order of the runs.
fn runs(types: &[u8]) -> String {
    let mut out: Vec<(u8, usize)> = vec![];
    for &t in types {
        match out.last_mut() {
            Some((l, n)) if *l == t => *n += 1,
            _ => out.push((t, 1)),
        }
    }
    out.iter()
        .map(|(t, n)| format!("{}×{n}", name(*t)))
        .collect::<Vec<_>>()
        .join(" ")
}

fn line(tag: &str, what: &str, types: &[u8], bytes: u64) {
    println!(
        "C2T9 {tag:<6} {what:<58} records={:<3} octets={bytes:<6} ordre=[{}]",
        types.len(),
        runs(types)
    );
}

fn fixture(n: u128, lease_ms: u32, max_attempts: u32) -> Shard {
    let mut s = shard(|_| {});
    for i in 1..=n {
        s.push(preq(i, max_attempts), 0).unwrap();
    }
    for _ in 0..n {
        s.claim(1, lease_ms, 0).unwrap().unwrap();
    }
    drain(&mut s);
    s
}

#[test]
#[ignore]
fn c2_t9_shard_level() {
    // T9-A: reading a job after its deadline.
    let mut s = fixture(10, 300, 0);
    let v = s.get(1, 301).unwrap();
    let (t, b) = drain(&mut s);
    line(
        "T9-A",
        "10 leases échues puis get(job 1) : état renvoyé par la lecture",
        &t,
        b,
    );
    println!("C2T9 T9-A   état du job lu = {:?} (attempts={}), expiration écrite AVANT que la lecture ne réponde : {}", v.state, v.attempts, !t.is_empty());

    // T9-B: reading statistics after the deadline.
    let mut s = fixture(10, 300, 0);
    let st = s.stats(None, 301);
    let (t, b) = drain(&mut s);
    line("T9-B", "10 leases échues puis stats()", &t, b);
    println!(
        "C2T9 T9-B   stats après tick : claimed={} scheduled={} ready={}",
        st.claimed, st.scheduled, st.ready
    );

    // Read without deadline: 0 bytes.
    let mut s = fixture(10, 300, 0);
    s.get(1, 100).unwrap();
    s.stats(None, 100);
    let (t, b) = drain(&mut s);
    line("T9-A0", "10 leases NON échues puis get + stats", &t, b);

    // Command on another job: the command's tick expires first.
    let mut s = fixture(10, 300, 0);
    s.push(preq(100, 0), 301).unwrap();
    let (t, b) = drain(&mut s);
    line("T9-A2", "10 leases échues puis push(job 100)", &t, b);

    // Tick in a refused command: stale ack (expired reservation).
    let mut s = shard(|_| {});
    s.push(preq(1, 0), 0).unwrap();
    let c = s.claim(1, 300, 0).unwrap().unwrap();
    drain(&mut s);
    let r = s.ack(rsv(&c), 301);
    let (t, b) = drain(&mut s);
    line("T9-A3", "ack d'une lease échue (refusé ?)", &t, b);
    println!(
        "C2T9 T9-A3  résultat de l'ack = {:?}",
        r.as_ref().err().map(|e| e.code)
    );

    // T9-D: batch sequence with expired leases (ClaimMany = claim loop; AckBatch = ack loop).
    let mut s = shard(|_| {});
    for i in 1..=10u128 {
        s.push(preq(i, 0), 0).unwrap();
    }
    let mut old = vec![];
    for _ in 0..10 {
        old.push(s.claim(1, 300, 0).unwrap().unwrap());
    }
    for i in 11..=20u128 {
        s.push(preq(i, 0), 100).unwrap();
    }
    drain(&mut s);
    for _ in 0..5 {
        s.claim(1, 60_000, 301).unwrap().unwrap();
    }
    let (t, b) = drain(&mut s);
    line(
        "T9-D1",
        "ClaimMany(5) avec 10 leases échues + 10 jobs Ready",
        &t,
        b,
    );

    let mut s = shard(|_| {});
    for i in 1..=10u128 {
        s.push(preq(i, 0), 0).unwrap();
    }
    let mut cl = vec![];
    for i in 0..10 {
        cl.push(
            s.claim(1, if i < 5 { 300 } else { 60_000 }, 0)
                .unwrap()
                .unwrap(),
        );
    }
    drain(&mut s);
    let results: Vec<_> = cl
        .iter()
        .map(|c| s.ack(rsv(c), 301).err().map(|e| e.code))
        .collect();
    let (t, b) = drain(&mut s);
    line(
        "T9-D2",
        "AckBatch(10) : 5 réservations échues + 5 valides",
        &t,
        b,
    );
    println!("C2T9 T9-D2  résultats par élément = {:?}", results);

    // Dead instead of Retry when max_attempts is reached.
    let mut s = fixture(5, 300, 1);
    s.get(1, 301).unwrap();
    let (t, b) = drain(&mut s);
    line(
        "T9-V",
        "5 leases échues avec max_attempts=1 (Dead attendu)",
        &t,
        b,
    );

    // Full lifecycle: max_attempts=5, all leases expire (information for T10).
    let mut s = shard(|c| c.jobs.retry.base_delay_ms = 10);
    let (mut types, mut bytes) = (vec![], 0u64);
    s.push(preq(1, 5), 0).unwrap();
    let mut now = 0u64;
    loop {
        let c = s.claim(1, 300, now).unwrap();
        let (t, b) = drain(&mut s);
        types.extend(&t);
        bytes += b;
        if c.is_none() {
            // Let the backoff pass (Scheduled -> Ready) then retry, or stop if Dead.
            if matches!(s.get(1, now).map(|v| v.state), Ok(JobState::Dead)) {
                break;
            }
            now += 1_000;
            continue;
        }
        now += 301;
        let v = s.get(1, now).unwrap();
        let (t, b) = drain(&mut s);
        types.extend(&t);
        bytes += b;
        if v.state == JobState::Dead {
            break;
        }
        now += 100_000;
    }
    line(
        "T9-L",
        "cycle de vie max_attempts=5, toutes les leases échues",
        &types,
        bytes,
    );
    println!("C2T9 T9-L   coût total = {bytes} o = push 95 + 5×claim 60 + 4×retry 52 + dead 44 ; cycle nominal (ack) = 199 o");
}

// ---------- server level ----------

struct Env {
    root: PathBuf,
    shards: usize,
}

impl Env {
    fn new(n: &str, shards: usize) -> Env {
        let root = std::env::temp_dir().join(format!("se-c2t9-{n}-{}", std::process::id()));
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

/// (types in global file order, record bytes, file bytes, segments)
fn walk(root: &Path, shards: usize) -> (Vec<(u8, u128)>, u64, u64, u64) {
    let (mut recs, mut rb, mut fb, mut segs) = (vec![], 0, 0, 0);
    for sh in 0..shards {
        let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) else {
            continue;
        };
        let mut files: Vec<_> = rd
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
            .collect();
        files.sort_by_key(|e| e.file_name());
        for e in files {
            let d = std::fs::read(e.path()).unwrap();
            fb += d.len() as u64;
            segs += 1;
            let mut off = 8usize;
            while off + 36 <= d.len() {
                let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                recs.push((
                    d[off + 5],
                    u128::from_le_bytes(d[off + 16..off + 32].try_into().unwrap()),
                ));
                rb += 36 + len as u64;
                off += 36 + len;
            }
        }
    }
    (recs, rb, fb, segs)
}

fn count(v: &[(u8, u128)], t: u8) -> usize {
    v.iter().filter(|r| r.0 == t).count()
}

fn claim(c: &mut C, lease_ms: u32, max: u32) -> usize {
    match c
        .call(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms,
            max,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::ClaimBatch(v) => v.len(),
        x => panic!("{x:?}"),
    }
}

fn state(c: &mut C, id: u128) -> String {
    match c.call(&Request::GetJob { job_id: id }) {
        Ok(Response::Job(j)) => format!("{:?}/a{}", j.state, j.attempts),
        x => format!("{x:?}"),
    }
}

#[test]
#[ignore]
fn c2_t9_server_level() {
    // T9-C: no client command after the claim; is the expiration written by the shard loop?
    let env = Env::new("c", 1);
    let (srv, mut c) = env.start();
    c.call(&Request::PushBatch((1..=20).map(|i| preq(i, 0)).collect()))
        .unwrap();
    assert_eq!(claim(&mut c, 300, 20), 20);
    let (b, brb, ..) = walk(&env.root, 1);
    std::thread::sleep(Duration::from_millis(1500)); // no client call during the wait
    let (a, arb, _, _) = walk(&env.root, 1);
    println!(
        "C2T9 T9-C   20 leases échues, 0 commande client : records ajoutés={} (Retry={}, Dead={}) octets={} (attendu 20×52={})",
        a.len() - b.len(),
        count(&a, 5) - count(&b, 5),
        count(&a, 6) - count(&b, 6),
        arb - brb,
        20 * 52
    );
    drop(c);
    srv.shutdown();

    // T9-E: restart with Claimed jobs (4 shards); does finish_recovery write?
    let env = Env::new("e", 4);
    let (srv, mut c) = env.start();
    c.call(&Request::PushBatch((1..=40).map(|i| preq(i, 0)).collect()))
        .unwrap();
    c.call(&Request::PushJob(preq(1000, 1))).unwrap(); // max_attempts=1: Dead at recovery
    let n = claim(&mut c, 600_000, 256);
    let ones = state(&mut c, 1000);
    drop(c);
    srv.shutdown();
    let (b, brb, bfb, bseg) = walk(&env.root, 4);
    println!("C2T9 T9-E0  avant redémarrage : {n} jobs Claimed (job 1000 {ones}), WAL={bfb} o, segments={bseg}, records={}", b.len());
    let t0 = std::time::Instant::now();
    let (srv, mut c) = env.start();
    let boot = t0.elapsed();
    let (a, arb, afb, aseg) = walk(&env.root, 4);
    println!(
        "C2T9 T9-E1  après redémarrage : records ajoutés={} Retry={} Dead={} octets_records={} octets_fichier={} segments +{} (démarrage {:?})",
        a.len() as i64 - b.len() as i64,
        count(&a, 5) - count(&b, 5),
        count(&a, 6) - count(&b, 6),
        arb - brb,
        afb - bfb,
        aseg - bseg,
        boot
    );
    println!(
        "C2T9 T9-E1  états : job 1 = {}, job 1000 = {}",
        state(&mut c, 1),
        state(&mut c, 1000)
    );
    drop(c);
    srv.shutdown();
    // Idempotence: a second restart must rewrite nothing.
    let (srv, mut c) = env.start();
    let (a2, _, afb2, _) = walk(&env.root, 4);
    println!(
        "C2T9 T9-E2  second redémarrage : records ajoutés={} octets_fichier={} ; job 1 = {}, job 1000 = {}",
        a2.len() as i64 - a.len() as i64,
        afb2 as i64 - afb as i64,
        state(&mut c, 1),
        state(&mut c, 1000)
    );
    drop(c);
    srv.shutdown();
    for n in ["c", "e"] {
        let _ = std::fs::remove_dir_all(
            std::env::temp_dir().join(format!("se-c2t9-{n}-{}", std::process::id())),
        );
    }
}
