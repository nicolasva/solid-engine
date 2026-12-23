//! C-2 performance study (AD-4 maintained) — measurements only, no optimization. Explicit run:
//! `cargo test --release -p solid-engine-server --features levelc-fault --test levelc_c2_perf -- --ignored --nocapture --test-threads=1`
//! Variables: C2P_MODE (balanced|strict), C2P_REPS, C2P_SECS, C2P_JOBS, C2P_ONLY (substring of the configuration name), C2P_TAG.
//! Measured cycle: Claim (ClaimNext or ClaimBatch N) then AckBatch of the received jobs. Synchronous clients (depth 1) or
//! pipelined (depth D: D Claim requests in flight per connection, then their Acks). Duration bounded per configuration.
//! Syncs: `SyncRet { performed: true, ok: true }` events of the levelc hook (instrumentation identical across versions).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::levelc::{self, Ev};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

fn recv(s: &mut TcpStream) -> Option<(u64, Response)> {
    s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let f = read_frame(s, 1 << 24).ok()?;
    Some((f.request_id, Response::decode(f.msg_type, &f.body).ok()?))
}

fn send(s: &mut TcpStream, rid: u64, req: &Request) {
    write_frame(s, &req.to_frame(rid)).unwrap();
}

struct Cfg {
    clients: usize,
    batch: u32,
    depth: usize,
}

fn name(c: &Cfg) -> String {
    format!(
        "{}_c{}_d{}",
        if c.batch == 0 {
            "ClaimNext".to_string()
        } else {
            format!("ClaimBatch{}", c.batch)
        },
        c.clients,
        c.depth
    )
}

fn claim_req(c: &Cfg) -> Request {
    if c.batch == 0 {
        Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        }
    } else {
        Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 600_000,
            max: c.batch,
            wait_ms: 0,
        }
    }
}

fn jobs_of(r: Response) -> Vec<Reservation> {
    let to = |j: &ClaimedJob| Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    };
    match r {
        Response::Claim(Some(j)) => vec![to(&j)],
        Response::ClaimBatch(js) => js.iter().map(to).collect(),
        _ => vec![],
    }
}

fn run_one(mode: Durability, c: &Cfg, jobs: usize, secs: u64, tag: &str) -> String {
    let d = std::env::temp_dir().join(format!("se-c2p-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    levelc::reset();
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(d.to_string_lossy().into());
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap();
    let mut s = TcpStream::connect(addr).unwrap();
    // Pipelined prefill (outside measurement).
    let mut sent = 0usize;
    while sent < jobs {
        let n = (jobs - sent).min(2000);
        for j in 0..n {
            let id = (sent + j + 1) as u128;
            send(
                &mut s,
                id as u64,
                &Request::PushJob(PushRequest {
                    job_id: id,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 0,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: vec![7; 16],
                }),
            );
        }
        for _ in 0..n {
            assert!(matches!(recv(&mut s), Some((_, Response::Push(_)))));
        }
        sent += n;
    }
    std::thread::sleep(Duration::from_millis(300));
    levelc::record_only();
    let stop = Arc::new(AtomicBool::new(false));
    let claimed = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let hs: Vec<_> = (0..c.clients)
        .map(|_| {
            let (stop, claimed) = (stop.clone(), claimed.clone());
            let (batch, depth) = (c.batch, c.depth);
            let creq = claim_req(c);
            std::thread::spawn(move || {
                let mut s = TcpStream::connect(addr).unwrap();
                let (mut lat, mut rid) = (Vec::<u64>::new(), 1u64);
                let _ = batch;
                'outer: while !stop.load(SeqCst) {
                    let mut starts = std::collections::HashMap::new();
                    for _ in 0..depth {
                        rid += 1;
                        starts.insert(rid, Instant::now());
                        send(&mut s, rid, &creq);
                    }
                    let mut got = vec![];
                    for _ in 0..depth {
                        let Some((r, resp)) = recv(&mut s) else {
                            break 'outer;
                        };
                        lat.push(starts[&r].elapsed().as_micros() as u64);
                        let j = jobs_of(resp);
                        if !j.is_empty() {
                            got.push(j);
                        }
                    }
                    if got.is_empty() {
                        break;
                    }
                    for j in &got {
                        claimed.fetch_add(j.len() as u64, SeqCst);
                        rid += 1;
                        send(&mut s, rid, &Request::AckBatch(j.clone()));
                    }
                    for _ in &got {
                        let Some((_, Response::AckBatch(_) | Response::Ack)) = recv(&mut s) else {
                            break 'outer;
                        };
                    }
                }
                lat
            })
        })
        .collect();
    // End of measurement: elapsed time or job exhaustion (all clients finished); throughput is relative to real time.
    while !hs.iter().all(|h| h.is_finished()) && t0.elapsed() < Duration::from_secs(secs) {
        std::thread::sleep(Duration::from_millis(5));
    }
    stop.store(true, SeqCst);
    let mut lat: Vec<u64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let el = t0.elapsed().as_secs_f64();
    let evs = levelc::events();
    let n = claimed.load(SeqCst);
    server.shutdown();
    lat.sort();
    let q = |p: f64| {
        lat.get(((lat.len().max(1) - 1) as f64 * p) as usize)
            .copied()
            .unwrap_or(0)
    };
    let syncs = evs
        .iter()
        .filter(|e| {
            matches!(
                e.ev,
                Ev::SyncRet {
                    performed: true,
                    ok: true,
                    ..
                }
            )
        })
        .count();
    let appends = evs
        .iter()
        .filter(|e| matches!(e.ev, Ev::AppendRet { ok: true, .. }))
        .count();
    let _ = std::fs::remove_dir_all(&d);
    format!(
        "RESULT c2perf tag={tag} mode={mode:?} cfg={} jobs_reclames={n} requetes_claim={} duree_s={el:.2} debit_jobs_par_s={:.0} syncs={syncs} appends={appends} reservations_par_sync={:.2} claim_p50_us={} p95_us={} p99_us={}",
        name(c),
        lat.len(),
        n as f64 / el,
        n as f64 / syncs.max(1) as f64,
        q(0.5),
        q(0.95),
        q(0.99)
    )
}

#[test]
#[ignore]
fn c2_perf_study() {
    let mode = if env("C2P_MODE", "balanced") == "strict" {
        Durability::Strict
    } else {
        Durability::Balanced
    };
    let (reps, secs, jobs): (usize, u64, usize) = (
        env("C2P_REPS", "3").parse().unwrap(),
        env("C2P_SECS", "5").parse().unwrap(),
        env("C2P_JOBS", "200000").parse().unwrap(),
    );
    let (only, tag) = (env("C2P_ONLY", ""), env("C2P_TAG", "x"));
    let mut cfgs = vec![];
    for clients in [1, 8, 32] {
        for batch in [0, 16, 50, 100, 256] {
            cfgs.push(Cfg {
                clients,
                batch,
                depth: 1,
            });
        }
    }
    for clients in [1, 8] {
        for batch in [0, 16, 100, 256] {
            cfgs.push(Cfg {
                clients,
                batch,
                depth: 8,
            });
        }
    }
    for rep in 1..=reps {
        for c in &cfgs {
            if !only.is_empty() && !name(c).contains(&only) {
                continue;
            }
            println!("{} rep={rep}", run_one(mode, c, jobs, secs, &tag));
        }
    }
}
