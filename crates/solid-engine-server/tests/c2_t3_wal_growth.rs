//! E9-H3 C2-T3: WAL growth during a delayed snapshot (60 s by default), without a capacity controller.
//! Characterization only. The delay is injected by `SNAPSHOT_DELAY_MS` at the start of publication (before tmp,
//! sync_all, rename, sync_dir; in worker mode it holds the worker, without worker mode it holds the writer).
//! Run (ignored): SOLID_ENGINE_SNAPSHOT_WORKER=1|0 cargo test --release -p solid-engine-server
//! --features snapshot-fault-injection --test c2_t3_wal_growth -- --ignored --nocapture
//! Variables: C2T3_RATE (jobs/s, 2000), C2T3_CLIENTS (8), C2T3_DELAY_S (60), C2T3_WARM_S (10), C2T3_AFTER_S (30),
//! C2T3_ROTATE (bytes, 1048576), C2T3_SNAP (cadence, 300).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::SNAP_BACKLOG_NOW;
use solid_engine_server::Server;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SHARDS: usize = 4;

fn envn(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn config(root: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = SHARDS;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = envn("C2T3_SNAP", 300);
    // Without this, Completed jobs are purged after 60 s and the final check would see them missing.
    cfg.jobs.completed_retention_ms = 3_600_000;
    cfg.limits.max_jobs_per_shard = 20_000_000;
    cfg
}

#[derive(Default, Clone)]
struct Snap {
    wal: [u64; SHARDS],
    segs: [u64; SHARDS],
    tmp: u64,
    snaps: u64,
}

fn disk(root: &Path) -> Snap {
    let mut s = Snap::default();
    for sh in 0..SHARDS {
        let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) else {
            continue;
        };
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            let len = e.metadata().map(|m| m.len()).unwrap_or(0);
            if n.starts_with("wal-") {
                s.wal[sh] += len;
                s.segs[sh] += 1;
            } else if n.ends_with(".tmp") {
                s.tmp += len;
            } else if n.starts_with("snap-") {
                s.snaps += 1;
            }
        }
    }
    s
}

fn rss_mb() -> u64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        / 1024
}

struct Counters {
    pushed: AtomicU64,
    acked: AtomicU64,
    errors: AtomicU64,
}

fn client_loop(
    addr: std::net::SocketAddr,
    idx: u64,
    per_s: u64,
    stop: Arc<AtomicBool>,
    c: Arc<Counters>,
) -> Vec<u128> {
    let mut cl = Client::connect_tcp(addr).unwrap();
    // A claim caught by the imposed freeze is only answered at its end: the lease must be longer, or it is already over then
    // and the ack is rightly refused (StaleReservation).
    let lease_ms = (envn("C2T3_DELAY_S", 60) + 60) as u32 * 1000;
    let mut acked = Vec::new();
    let mut n: u128 = 0;
    let period = Duration::from_nanos(1_000_000_000 / per_s.max(1));
    let mut next = Instant::now();
    while !stop.load(SeqCst) {
        n += 1;
        let id = ((idx as u128 + 1) << 40) | n;
        let p = PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![9; 32],
        };
        match cl.call(&Request::PushJob(p)) {
            Ok(Response::Push(_)) => {
                c.pushed.fetch_add(1, SeqCst);
            }
            _ => {
                c.errors.fetch_add(1, SeqCst);
                break;
            }
        }
        match cl.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms,
            wait_ms: 0,
        }) {
            Ok(Response::Claim(Some(j))) => {
                let r = Reservation {
                    job_id: j.job_id,
                    reservation_id: j.reservation_id,
                    fencing_token: j.fencing_token,
                };
                match cl.call(&Request::AckJob(r)) {
                    Ok(Response::Ack) => {
                        c.acked.fetch_add(1, SeqCst);
                        acked.push(j.job_id);
                    }
                    _ => {
                        c.errors.fetch_add(1, SeqCst);
                        break;
                    }
                }
            }
            Ok(Response::Claim(None)) => {}
            _ => {
                c.errors.fetch_add(1, SeqCst);
                break;
            }
        }
        next += period;
        if let Some(d) = next.checked_duration_since(Instant::now()) {
            std::thread::sleep(d);
        }
    }
    acked
}

#[test]
#[ignore]
fn c2_t3_wal_growth_under_delayed_snapshot() {
    let worker = std::env::var("SOLID_ENGINE_SNAPSHOT_WORKER").unwrap_or_default();
    std::env::set_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS", "2");
    std::env::set_var(
        "SOLID_ENGINE_WAL_ROTATE_BYTES",
        envn("C2T3_ROTATE", 1 << 20).to_string(),
    );
    std::env::set_var(
        "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
        (envn("C2T3_ROTATE", 1 << 20) * 2).to_string(),
    );
    let (rate, clients, delay_s, warm_s, after_s) = (
        envn("C2T3_RATE", 2000),
        envn("C2T3_CLIENTS", 8),
        envn("C2T3_DELAY_S", 60),
        envn("C2T3_WARM_S", 10),
        envn("C2T3_AFTER_S", 30),
    );
    let root = std::env::temp_dir().join(format!("se-c2t3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let server = Server::start(config(&root)).unwrap();
    let addr = server.tcp_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ctr = Arc::new(Counters {
        pushed: AtomicU64::new(0),
        acked: AtomicU64::new(0),
        errors: AtomicU64::new(0),
    });
    let hs: Vec<_> = (0..clients)
        .map(|i| {
            let (s, c) = (stop.clone(), ctr.clone());
            std::thread::spawn(move || client_loop(addr, i, rate / clients, s, c))
        })
        .collect();

    println!(
        "C2T3 worker={worker} rate={rate}/s clients={clients} delay={delay_s}s rotate={} snap={}",
        envn("C2T3_ROTATE", 1 << 20),
        envn("C2T3_SNAP", 300)
    );
    println!("C2T3 t(s) phase wal_total_KiB wal_par_shard_KiB segs tmp_KiB snaps backlog acked errors ops_5s rss_MiB");
    let total = warm_s + delay_s + after_s;
    let t0 = Instant::now();
    let (mut released, mut delayed_at) = (false, None::<u64>);
    let (mut last_wal, mut last_ops, mut last_t) = (0u64, 0u64, 0u64);
    let (mut max_rate, mut wal_at_delay, mut wal_peak, mut seg_peak) = (0f64, 0u64, 0u64, 0u64);
    let (mut wal_end_delay, mut recovered_at) = (0u64, None::<u64>);
    let mut tsec = 0u64;
    while tsec < total {
        std::thread::sleep(Duration::from_secs(1));
        tsec = t0.elapsed().as_secs();
        if delayed_at.is_none() && tsec >= warm_s {
            solid_engine_storage::SNAPSHOT_DELAY_MS.store(delay_s * 1000, SeqCst);
            delayed_at = Some(tsec);
            wal_at_delay = disk(&root).wal.iter().sum();
        }
        // In-flight snapshots keep their delay; subsequent ones are no longer delayed.
        if !released && delayed_at.is_some_and(|d| tsec >= d + 3) {
            solid_engine_storage::SNAPSHOT_DELAY_MS.store(0, SeqCst);
            released = true;
        }
        let d = disk(&root);
        let w: u64 = d.wal.iter().sum();
        wal_peak = wal_peak.max(w);
        seg_peak = seg_peak.max(d.segs.iter().sum());
        if delayed_at.is_some_and(|x| tsec >= x && tsec <= x + delay_s) {
            max_rate = max_rate.max((w as f64 - last_wal as f64) / (tsec - last_t).max(1) as f64);
            if tsec == delayed_at.unwrap() + delay_s {
                wal_end_delay = w;
            }
        }
        if delayed_at.is_some_and(|x| tsec > x + delay_s)
            && recovered_at.is_none()
            && w < (wal_end_delay / 2).max(1)
        {
            recovered_at = Some(tsec - (delayed_at.unwrap() + delay_s));
        }
        last_wal = w;
        last_t = tsec;
        if tsec.is_multiple_of(5) {
            let ops = ctr.pushed.load(SeqCst) + ctr.acked.load(SeqCst);
            let phase = match delayed_at {
                None => "warm",
                Some(x) if tsec <= x + delay_s => "delay",
                _ => "after",
            };
            let backlog: Vec<String> = (0..SHARDS)
                .map(|i| SNAP_BACKLOG_NOW[i].load(SeqCst).to_string())
                .collect();
            println!(
                "C2T3 {tsec:>3} {phase:<5} {:>7} {} {} {:>5} {} {} {} {} {:>6} {}",
                w / 1024,
                d.wal
                    .iter()
                    .map(|b| (b / 1024).to_string())
                    .collect::<Vec<_>>()
                    .join("/"),
                d.segs.iter().sum::<u64>(),
                d.tmp / 1024,
                d.snaps,
                backlog.join("/"),
                ctr.acked.load(SeqCst),
                ctr.errors.load(SeqCst),
                ops - last_ops,
                rss_mb()
            );
            last_ops = ops;
        }
    }
    let growth = (wal_end_delay as f64 - wal_at_delay as f64) / delay_s as f64;
    println!(
        "C2T3 RESUME worker={worker} G_moyenne={:.0} o/s G_max_1s={:.0} o/s wal_début_retard={} KiB wal_fin_retard={} KiB wal_pic={} KiB segments_pic={} retour<50%_après={:?}s",
        growth,
        max_rate,
        wal_at_delay / 1024,
        wal_end_delay / 1024,
        wal_peak / 1024,
        seg_peak,
        recovered_at
    );

    stop.store(true, SeqCst);
    let mut confirmed: Vec<u128> = Vec::new();
    for h in hs {
        confirmed.extend(h.join().unwrap());
    }
    println!(
        "C2T3 charge arrêtée : pushs={} ack_confirmés={} erreurs={}",
        ctr.pushed.load(SeqCst),
        confirmed.len(),
        ctr.errors.load(SeqCst)
    );

    // Drain: claim and acknowledge everything that remains.
    let mut cl = Client::connect_tcp(addr).unwrap();
    let td = Instant::now();
    let mut drained = 0u64;
    loop {
        match cl
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 60_000,
                max: 250,
                wait_ms: 0,
            })
            .unwrap()
        {
            Response::ClaimBatch(v) if !v.is_empty() => {
                let rs: Vec<Reservation> = v
                    .iter()
                    .map(|j| Reservation {
                        job_id: j.job_id,
                        reservation_id: j.reservation_id,
                        fencing_token: j.fencing_token,
                    })
                    .collect();
                match cl.call(&Request::AckBatch(rs)).unwrap() {
                    Response::AckBatch(r) => {
                        for (j, e) in v.iter().zip(r) {
                            if e.is_none() {
                                confirmed.push(j.job_id);
                                drained += 1;
                            }
                        }
                    }
                    x => panic!("{x:?}"),
                }
            }
            _ => break,
        }
    }
    println!("C2T3 drainage : {drained} jobs en {:?}", td.elapsed());
    drop(cl);
    std::thread::sleep(Duration::from_secs(3));
    let d = disk(&root);
    println!(
        "C2T3 WAL après drainage : {} KiB, {} segments, {} snapshots",
        d.wal.iter().sum::<u64>() / 1024,
        d.segs.iter().sum::<u64>(),
        d.snaps
    );
    server.shutdown();

    // Restart: every confirmed ACK must be Completed.
    let t = Instant::now();
    let server = Server::start(config(&root)).unwrap();
    let start_ms = t.elapsed().as_millis();
    let mut cl = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let (mut ok, mut bad) = (0u64, 0u64);
    for id in &confirmed {
        match cl.call(&Request::GetJob { job_id: *id }).unwrap() {
            Response::Job(v) if v.state == JobState::Completed => ok += 1,
            _ => bad += 1,
        }
    }
    println!(
        "C2T3 REDÉMARRAGE {start_ms} ms : ACK confirmés={} Completed={ok} divergents={bad}",
        confirmed.len()
    );
    assert_eq!(bad, 0);
    assert_eq!(ctr.errors.load(SeqCst), 0);
    drop(cl);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}
