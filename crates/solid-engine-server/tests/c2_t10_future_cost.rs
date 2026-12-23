//! E9-H3 C2-T10: future WAL cost of a job (retries, extends, expirations). Characterization only, engine unchanged,
//! no saturation. Tested model: 95 + 60·claims + 52·retries + 44·extends + 44·terminal (32-byte payload).
//! `cargo test --release -p solid-engine-server --test c2_t10_future_cost -- --ignored --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

type C = Client<std::net::TcpStream>;

const PUSH: u64 = 95;
const CLAIM: u64 = 60;
const RETRY: u64 = 52;
const EXTEND: u64 = 44;
const TERM: u64 = 44;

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

fn drain(s: &mut Shard) -> (Vec<u8>, u64) {
    let recs: Vec<Record> = s.take_log();
    (
        recs.iter().map(|r| r.record_type()).collect(),
        recs.iter().map(|r| r.wire_len()).sum(),
    )
}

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

#[derive(Clone, Copy)]
enum End {
    Ack,
    Fail,
    /// Explicit retry (nack) on each attempt.
    NackRetry,
    /// The lease expires on each attempt.
    Expire,
}

/// Drives a job to its terminal state; returns (types, bytes, final states, claims).
fn life(
    s: &mut Shard,
    id: u128,
    max: u32,
    end: End,
    extends: u32,
    now: &mut u64,
) -> (Vec<u8>, u64) {
    let (mut types, mut bytes) = (vec![], 0u64);
    s.push(preq(id, max), *now).unwrap();
    loop {
        let c = loop {
            if let Some(c) = s.claim(1, 300, *now).unwrap() {
                break c;
            }
            *now += 1_000;
        };
        for _ in 0..extends {
            s.extend_lease(rsv(&c), 1, *now).unwrap();
        }
        match end {
            End::Ack => s.ack(rsv(&c), *now).unwrap(),
            End::Fail => s.nack(rsv(&c), NackKind::Fail, *now).unwrap(),
            End::NackRetry => s
                .nack(rsv(&c), NackKind::Retry { delay_ms: Some(0) }, *now)
                .unwrap(),
            End::Expire => {
                *now += 301;
                s.get(id, *now).unwrap();
            }
        }
        let (t, b) = drain(s);
        types.extend(&t);
        bytes += b;
        let st = s.get(id, *now).unwrap().state;
        let (t, b) = drain(s);
        types.extend(&t);
        bytes += b;
        if matches!(st, JobState::Dead | JobState::Completed) {
            return (types, bytes);
        }
    }
}

fn row(tag: &str, what: &str, types: &[u8], bytes: u64, model: u64) {
    println!("C2T10 {tag:<7} {what:<44} records={:<5} octets={bytes:<8} modèle={model:<8} écart={:<3} ordre=[{}]", types.len(), bytes as i64 - model as i64, runs(types));
}

#[test]
#[ignore]
fn c2_t10_shard_level() {
    let mut now = 0u64;
    // T10-A : max_attempts=1.
    for (lab, end) in [
        ("expiration", End::Expire),
        ("nack retry", End::NackRetry),
        ("nack fail", End::Fail),
        ("ack", End::Ack),
    ] {
        let mut s = shard(|_| {});
        let (t, b) = life(&mut s, 1, 1, end, 0, &mut now);
        row(
            "T10-A",
            &format!("max_attempts=1, fin par {lab}"),
            &t,
            b,
            PUSH + CLAIM + TERM,
        );
    }
    // T10-B: max_attempts=5, three ways to consume the attempts.
    for (lab, end) in [
        ("expirations", End::Expire),
        ("nack retry", End::NackRetry),
        ("ack à la 1ʳᵉ tentative", End::Ack),
    ] {
        let mut s = shard(|c| c.jobs.retry.base_delay_ms = 10);
        let (t, b) = life(&mut s, 1, 5, end, 0, &mut now);
        let model = match end {
            End::Ack => PUSH + CLAIM + TERM,
            _ => PUSH + 5 * CLAIM + 4 * RETRY + TERM,
        };
        row("T10-B", &format!("max_attempts=5, {lab}"), &t, b, model);
    }
    // T10-C: growth with max_attempts.
    println!(
        "C2T10 T10-C   coût d'un job qui épuise ses tentatives (nack retry) ; formule 112·N + 87 :"
    );
    for n in [1u32, 2, 5, 10, 50, 100, 1000, 10_000] {
        let mut s = shard(|c| c.jobs.retry.base_delay_ms = 1);
        let (t, b) = life(&mut s, 1, n, End::NackRetry, 0, &mut now);
        let model = PUSH + n as u64 * CLAIM + (n as u64 - 1) * RETRY + TERM;
        println!(
            "C2T10 T10-C   N={n:<6} records={:<6} octets={b:<9} 112·N+87={:<9} écart={}",
            t.len(),
            112 * n as u64 + 87,
            b as i64 - model as i64
        );
    }
    println!("C2T10 T10-C   max_attempts=u32::MAX : coût théorique = 112×4294967295+87 = {} o (≈ {:.0} GiB) par job, non exécuté", 112u64 * u32::MAX as u64 + 87, (112u64 * u32::MAX as u64) as f64 / (1u64 << 30) as f64);

    // T10-D: repeated extends (same deadline: the extend never shortens, so changes nothing).
    println!("C2T10 T10-D   extends répétés sur une seule lease (lease 3 600 000 ms, extend lease_ms=1, même instant) :");
    for k in [1u32, 10, 1_000, 100_000] {
        let mut s = shard(|_| {});
        s.push(preq(1, 0), 0).unwrap();
        let c = s.claim(1, 3_600_000, 0).unwrap().unwrap();
        drain(&mut s);
        let d0 = s.get(1, 0).unwrap().lease_deadline;
        let t0 = Instant::now();
        for _ in 0..k {
            s.extend_lease(rsv(&c), 1, 0).unwrap();
        }
        let el = t0.elapsed();
        let d1 = s.get(1, 0).unwrap().lease_deadline;
        let (t, b) = drain(&mut s);
        println!(
            "C2T10 T10-D   K={k:<7} records={:<7} octets={b:<9} 44·K={:<9} écart={} échéance inchangée={} (temps mémoire {:?})",
            t.len(),
            44 * k as u64,
            b as i64 - 44 * k as i64,
            d0 == d1,
            el
        );
    }

    // T10-E: random mixes (fixed seed), model compared to the actual write.
    let mut seed = 0x9E3779B97F4A7C15u64;
    let mut rnd = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % m
    };
    let mut s = shard(|c| c.jobs.retry.base_delay_ms = 1);
    let (mut tot, mut model, mut bad) = (0u64, 0u64, 0);
    let (mut c_claims, mut c_retries, mut c_ext, mut c_term) = (0u64, 0u64, 0u64, 0u64);
    let jobs = 300u128;
    for id in 1..=jobs {
        let max = 1 + rnd(8) as u32;
        let ext = rnd(5) as u32;
        let end = match rnd(4) {
            0 => End::Ack,
            1 => End::Fail,
            2 => End::NackRetry,
            _ => End::Expire,
        };
        let (t, b) = life(&mut s, id, max, end, ext, &mut now);
        // Model: attempts actually consumed.
        let attempts = match end {
            End::Ack | End::Fail => 1,
            _ => max as u64,
        };
        let retries = match end {
            End::Ack | End::Fail => 0,
            _ => max as u64 - 1,
        };
        let m = PUSH + attempts * CLAIM + retries * RETRY + attempts * ext as u64 * EXTEND + TERM;
        c_claims += attempts;
        c_retries += retries;
        c_ext += attempts * ext as u64;
        c_term += 1;
        tot += b;
        model += m;
        if b != m {
            bad += 1;
            println!(
                "C2T10 T10-E   écart job {id}: {} vs {m} ; ordre [{}]",
                b,
                runs(&t)
            );
        }
    }
    println!(
        "C2T10 T10-E   {jobs} jobs mixtes (max 1..8, extends 0..4/tentative, fins ack/fail/nack/expire) : octets={tot} modèle={model} écart={} jobs hors modèle={bad} ; claims={c_claims} retries={c_retries} extends={c_ext} terminaux={c_term} ({:.0} o/job)",
        tot as i64 - model as i64,
        tot as f64 / jobs as f64
    );
}

// ---------- T10-F: four shards, concurrent load ----------

struct Env {
    root: PathBuf,
    shards: usize,
}

impl Env {
    fn new(n: &str, shards: usize) -> Env {
        let root = std::env::temp_dir().join(format!("se-c2t10-{n}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        Env { root, shards }
    }
    fn start(&self) -> Server {
        let mut cfg = Config::default();
        cfg.server.tcp_addr = Some("127.0.0.1:0".into());
        cfg.engine.shards = self.shards;
        cfg.storage.durability = Durability::Strict;
        cfg.storage.data_dir = Some(self.root.join("data").to_string_lossy().into());
        cfg.storage.snapshot_every_records = 0;
        cfg.jobs.completed_retention_ms = 3_600_000;
        cfg.jobs.retry.jitter = 0.0;
        cfg.jobs.retry.base_delay_ms = 50;
        Server::start(cfg).unwrap()
    }
}

fn walk(root: &Path, shards: usize) -> ([u64; 8], u64) {
    let (mut n, mut fb) = ([0u64; 8], 0u64);
    for sh in 0..shards {
        let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) else {
            continue;
        };
        for e in rd
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
        {
            let d = std::fs::read(e.path()).unwrap();
            fb += d.len() as u64;
            let mut off = 8usize;
            while off + 36 <= d.len() {
                let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                n[d[off + 5] as usize] += 1;
                off += 36 + len;
            }
        }
    }
    (n, fb)
}

fn bytes_of(n: &[u64; 8]) -> u64 {
    n[1] * PUSH + n[2] * CLAIM + n[3] * EXTEND + n[4] * 44 + n[5] * RETRY + n[6] * 44 + n[7] * 44
}

#[test]
#[ignore]
fn c2_t10_four_shards() {
    let env = Env::new("f", 4);
    let srv = env.start();
    let addr = srv.tcp_addr().unwrap();
    let per_thread = 100u128;
    let total = 4 * per_thread;
    let mut c0 = Client::connect_tcp(addr).unwrap();
    for lo in [1u128, 201] {
        assert!(matches!(
            c0.call(&Request::PushBatch(
                (lo..lo + 200).map(|i| preq(i, 3)).collect()
            )),
            Ok(Response::PushBatch(_))
        ));
    }

    let stop = Arc::new(AtomicBool::new(false));
    let (claims, nacks, exts, acks, errs) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let mut hs = vec![];
    for _ in 0..4 {
        let (stop, claims, nacks, exts, acks, errs) = (
            stop.clone(),
            claims.clone(),
            nacks.clone(),
            exts.clone(),
            acks.clone(),
            errs.clone(),
        );
        hs.push(std::thread::spawn(move || {
            let mut c: C = Client::connect_tcp(addr).unwrap();
            while !stop.load(Ordering::Relaxed) {
                let jobs = match c.call(&Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 400,
                    max: 16,
                    wait_ms: 0,
                }) {
                    Ok(Response::ClaimBatch(v)) => v,
                    _ => vec![],
                };
                if jobs.is_empty() {
                    std::thread::sleep(Duration::from_millis(10));
                }
                for j in jobs {
                    claims.fetch_add(1, Ordering::Relaxed);
                    let r = rsv(&j);
                    let mut ok = true;
                    match j.job_id % 4 {
                        0 => {
                            ok &= matches!(c.call(&Request::AckJob(r)), Ok(Response::Ack)) && {
                                acks.fetch_add(1, Ordering::Relaxed);
                                true
                            }
                        }
                        1 => {
                            ok &= matches!(
                                c.call(&Request::NackJob {
                                    reservation: r,
                                    kind: NackKind::Retry { delay_ms: Some(0) }
                                }),
                                Ok(Response::Nack)
                            ) && {
                                nacks.fetch_add(1, Ordering::Relaxed);
                                true
                            }
                        }
                        2 => {
                            for _ in 0..2 {
                                ok &= matches!(
                                    c.call(&Request::ExtendLease {
                                        reservation: r,
                                        lease_ms: 400
                                    }),
                                    Ok(Response::ExtendLease { .. })
                                ) && {
                                    exts.fetch_add(1, Ordering::Relaxed);
                                    true
                                };
                            }
                            ok &= matches!(
                                c.call(&Request::NackJob {
                                    reservation: r,
                                    kind: NackKind::Retry { delay_ms: Some(0) }
                                }),
                                Ok(Response::Nack)
                            ) && {
                                nacks.fetch_add(1, Ordering::Relaxed);
                                true
                            };
                        }
                        _ => {} // left to expire
                    }
                    if !ok {
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }
    let t0 = Instant::now();
    let terminal = |c: &mut C| {
        (1..=total).filter(|i| matches!(c.call(&Request::GetJob { job_id: *i }), Ok(Response::Job(j)) if matches!(j.state, JobState::Dead | JobState::Completed))).count()
    };
    let mut done = 0;
    while t0.elapsed() < Duration::from_secs(30) {
        std::thread::sleep(Duration::from_millis(500));
        done = terminal(&mut c0);
        if done as u128 == total {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    std::thread::sleep(Duration::from_millis(300));
    let mut dead = 0;
    let mut completed = 0;
    for i in 1..=total {
        if let Ok(Response::Job(j)) = c0.call(&Request::GetJob { job_id: i }) {
            match j.state {
                JobState::Dead => dead += 1,
                JobState::Completed => completed += 1,
                _ => {}
            }
        }
    }
    drop(c0);
    srv.shutdown();
    let (n, fb) = walk(&env.root, 4);
    let b = bytes_of(&n);
    // Expected per class (id % 4): 0 → 199; 1 and 3 → 423; 2 → 687.
    let expected = per_thread as u64 * 4 / 4 * (199 + 423 + 687 + 423);
    println!("C2T10 T10-F   terminaux={done}/{total} en {:?} (Completed={completed}, Dead={dead}) ; erreurs client={}", t0.elapsed(), errs.load(Ordering::Relaxed));
    println!(
        "C2T10 T10-F   client : claims={} acks={} nack_retry={} extends={} | WAL : Push={} Claim={} Extend={} Ack={} Retry={} Dead={} (expirations déduites = Retry − nack = {})",
        claims.load(Ordering::Relaxed),
        acks.load(Ordering::Relaxed),
        nacks.load(Ordering::Relaxed),
        exts.load(Ordering::Relaxed),
        n[1], n[2], n[3], n[4], n[5], n[6],
        n[5] as i64 - nacks.load(Ordering::Relaxed) as i64
    );
    println!("C2T10 T10-F   octets WAL records={b} (fichiers={fb}) ; attendu par modèle={expected} ; écart={}", b as i64 - expected as i64);

    // Recovery: identical state and no additional finalization.
    let srv = env.start();
    let mut c = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let (mut dead2, mut comp2) = (0, 0);
    for i in 1..=total {
        if let Ok(Response::Job(j)) = c.call(&Request::GetJob { job_id: i }) {
            match j.state {
                JobState::Dead => dead2 += 1,
                JobState::Completed => comp2 += 1,
                _ => {}
            }
        }
    }
    drop(c);
    srv.shutdown();
    let (n2, _) = walk(&env.root, 4);
    println!(
        "C2T10 T10-F   après redémarrage : Completed={comp2} Dead={dead2} ; octets WAL ajoutés={}",
        bytes_of(&n2) as i64 - b as i64
    );
    let _ = std::fs::remove_dir_all(&env.root);
}
