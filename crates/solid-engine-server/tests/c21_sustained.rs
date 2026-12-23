//! C2.1 supplement: sustained Balanced `push_batch100` bench, same source compiled in LVC and c21.
//! Bounded load slices: each slice pushes <= SL_MS ms and <= SL_JOBS jobs, then a drain (ClaimBatch + AckBatch)
//! outside the timed window bounds memory. Only the push slices count toward the admission throughput.
//! Output: `SB <key>=<value>`. Variables: SB_WARM_S (5), SB_MEAS_S (15), SB_SHARDS (4), SB_CLIENTS (8), SB_SL_MS (500), SB_SL_JOBS (400000).

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

fn env_usize(k: &str, d: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn pr(i: usize) -> PushRequest {
    PushRequest {
        job_id: 0,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: (i as u64).to_le_bytes().to_vec(),
    }
}

fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines().find_map(|l| {
                l.strip_prefix("VmRSS:")
                    .map(|r| r.trim().trim_end_matches("kB").trim().parse().unwrap_or(0))
            })
        })
        .unwrap_or(0)
}

/// utime + stime of the process, in ticks (100 Hz on Linux).
fn cpu_ticks() -> u64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let rest = s.rsplit(')').next().unwrap_or("");
    let f: Vec<&str> = rest.split_whitespace().collect();
    f.get(11).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
        + f.get(12).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
}

fn dir_bytes(p: &Path) -> u64 {
    let mut t = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let m = e.metadata();
            if let Ok(m) = m {
                t += if m.is_dir() {
                    dir_bytes(&e.path())
                } else {
                    m.len()
                };
            }
        }
    }
    t
}

fn pct(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    if v.is_empty() {
        0
    } else {
        v[((v.len() - 1) as f64 * p) as usize]
    }
}

/// One slice: each client pushes batches of 100 until the deadline or the cap. Returns (jobs, requests, latencies, duration).
fn push_slice(
    addr: std::net::SocketAddr,
    clients: usize,
    ms: u64,
    cap: usize,
) -> (usize, usize, Vec<u64>, f64) {
    let total = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(Barrier::new(clients + 1));
    let hs: Vec<_> = (0..clients)
        .map(|_| {
            let (b, total) = (barrier.clone(), total.clone());
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                let mut lat = vec![];
                b.wait();
                let t0 = Instant::now();
                let mut n = 0;
                while t0.elapsed() < Duration::from_millis(ms)
                    && (total.load(Ordering::Relaxed) as usize) < cap
                {
                    let batch: Vec<_> = (0..100).map(|i| pr(n + i)).collect();
                    let t = Instant::now();
                    match c.call(&Request::PushBatch(batch)).unwrap() {
                        Response::PushBatch(rs) => {
                            if let Some(bad) =
                                rs.iter().find(|r| !r.as_ref().is_ok_and(|o| !o.duplicate))
                            {
                                panic!(
                                    "push refusé ou dupliqué après {} jobs : {bad:?}",
                                    total.load(Ordering::Relaxed)
                                );
                            }
                        }
                        r => panic!("{r:?}"),
                    }
                    lat.push(t.elapsed().as_micros() as u64);
                    n += 100;
                    total.fetch_add(100, Ordering::Relaxed);
                }
                (n, lat, t0.elapsed().as_secs_f64())
            })
        })
        .collect();
    barrier.wait();
    let (mut jobs, mut lat, mut el) = (0, vec![], 0f64);
    for h in hs {
        let (n, l, e) = h.join().unwrap();
        jobs += n;
        lat.extend(l);
        el = el.max(e);
    }
    let reqs = lat.len();
    (jobs, reqs, lat, el)
}

/// Drain: ClaimBatch then AckBatch until the queue is empty. Returns (jobs acknowledged, duration).
fn drain(addr: std::net::SocketAddr, clients: usize) -> (usize, f64) {
    let t0 = Instant::now();
    let done = Arc::new(Mutex::new(0usize));
    let hs: Vec<_> = (0..clients)
        .map(|_| {
            let done = done.clone();
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                let mut n = 0;
                loop {
                    match c
                        .call(&Request::ClaimBatch {
                            channel_id: 1,
                            lease_ms: 600_000,
                            max: 100,
                            wait_ms: 0,
                        })
                        .unwrap()
                    {
                        Response::ClaimBatch(js) if js.is_empty() => break,
                        Response::ClaimBatch(js) => {
                            let rs: Vec<_> = js
                                .iter()
                                .map(|j| Reservation {
                                    job_id: j.job_id,
                                    reservation_id: j.reservation_id,
                                    fencing_token: j.fencing_token,
                                })
                                .collect();
                            match c.call(&Request::AckBatch(rs)).unwrap() {
                                Response::AckBatch(r) => assert!(r.iter().all(|x| x.is_none())),
                                r => panic!("{r:?}"),
                            }
                            n += js.len();
                        }
                        r => panic!("{r:?}"),
                    }
                }
                *done.lock().unwrap() += n;
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let n = *done.lock().unwrap();
    (n, t0.elapsed().as_secs_f64())
}

#[test]
fn c21_sustained() {
    let (warm, meas) = (env_usize("SB_WARM_S", 5), env_usize("SB_MEAS_S", 15));
    let (shards, clients) = (env_usize("SB_SHARDS", 4), env_usize("SB_CLIENTS", 8));
    let (sl_ms, sl_jobs) = (
        env_usize("SB_SL_MS", 500) as u64,
        env_usize("SB_SL_JOBS", 400_000),
    );
    let d = std::env::temp_dir().join(format!("sb-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&d).unwrap();
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = shards;
    c.storage.durability = Durability::Balanced;
    c.jobs.completed_retention_ms = 1000; // same for both binaries: otherwise finished jobs retained for 60 s saturate max_jobs_per_shard
    c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
    let s = Server::start(c).unwrap();
    let addr = s.tcp_addr().unwrap();
    let data = d.join("data");
    println!("SB env shards={shards} clients={clients} warm_s={warm} meas_push_s={meas} slice_ms={sl_ms} slice_cap_jobs={sl_jobs} os={}", std::env::consts::OS);

    let (mut push_s, mut push_jobs, mut push_reqs, mut drain_s, mut drained) =
        (0f64, 0usize, 0usize, 0f64, 0usize);
    let mut lat_all: Vec<u64> = vec![];
    let (mut rss_peak, mut wal_peak) = (0u64, 0u64);
    let (mut cpu0, mut wall0) = (0u64, None::<Instant>);
    let mut slices = 0;
    let start = Instant::now();
    let mut warm_done = false;
    let mut measure_wall = 0f64;
    let mut cpu_meas_ticks = 0u64;
    let mut cpu_mark = cpu_ticks();
    loop {
        let in_meas = warm_done;
        if !warm_done && start.elapsed().as_secs() >= warm as u64 {
            warm_done = true;
            cpu0 = cpu_ticks();
            cpu_mark = cpu0;
            wall0 = Some(Instant::now());
            println!(
                "SB warmup_end elapsed_s={:.2}",
                start.elapsed().as_secs_f64()
            );
            continue;
        }
        if warm_done && push_s >= meas as f64 {
            break;
        }
        let c_before = cpu_ticks();
        let (j, r, l, el) = push_slice(addr, clients, sl_ms, sl_jobs);
        let c_after = cpu_ticks();
        let rss = rss_kb();
        let wal = dir_bytes(&data);
        assert!(rss < 1_800_000, "borne RSS (1,8 Go) dépassée : arrêt");
        assert!(wal < 6_000_000_000, "borne disque (6 Go) dépassée : arrêt");
        let (dn, dt) = drain(addr, clients);
        assert_eq!(dn, j, "tout job poussé est drainé");
        if in_meas {
            push_s += el;
            push_jobs += j;
            push_reqs += r;
            lat_all.extend(l);
            rss_peak = rss_peak.max(rss);
            wal_peak = wal_peak.max(wal);
            drain_s += dt;
            drained += dn;
            cpu_meas_ticks += c_after - c_before;
            slices += 1;
        }
    }
    if let Some(w) = wall0 {
        measure_wall = w.elapsed().as_secs_f64();
    }
    let _ = (cpu_mark, cpu_meas_ticks);
    let cpu_total = cpu_ticks() - cpu0;
    // remaining writes: WAL size until stabilization (500 ms without change)
    let t = Instant::now();
    let mut last = dir_bytes(&data);
    let mut stable_since = Instant::now();
    while stable_since.elapsed() < Duration::from_millis(500)
        && t.elapsed() < Duration::from_secs(60)
    {
        std::thread::sleep(Duration::from_millis(50));
        let n = dir_bytes(&data);
        if n != last {
            last = n;
            stable_since = Instant::now();
        }
    }
    let settle = t.elapsed().as_secs_f64() - 0.5;
    let stats = Client::connect_tcp(addr)
        .unwrap()
        .call(&Request::GetQueueStats {
            channel_id: Some(1),
        })
        .unwrap();
    println!("SB admission jobs={push_jobs} push_requests={push_reqs} push_time_s={push_s:.3} admission_jobs_per_s={:.0} slices={slices}", push_jobs as f64 / push_s);
    println!(
        "SB latency_us p50={} p95={} p99={}",
        pct(&mut lat_all, 0.5),
        pct(&mut lat_all, 0.95),
        pct(&mut lat_all, 0.99)
    );
    println!("SB cpu_total_s={:.2} measure_wall_s={measure_wall:.2} cpu_cores_avg={:.2} (inclut drainage, tranches et clients du banc)", cpu_total as f64 / 100.0, cpu_total as f64 / 100.0 / measure_wall);
    println!(
        "SB rss_peak_kb={rss_peak} data_dir_peak_bytes={wal_peak} rss_end_kb={}",
        rss_kb()
    );
    println!(
        "SB drain jobs={drained} drain_time_s={drain_s:.3} drain_jobs_per_s_claim_ack={:.0}",
        drained as f64 / drain_s
    );
    println!("SB sustained_cycle_jobs_per_s_push_plus_drain={:.0} (jobs admis, claimés et acquittés / (temps push + temps drainage))", drained as f64 / (push_s + drain_s));
    println!("SB wal_settle_after_measure_s={settle:.2} data_dir_final_bytes={last}");
    println!("SB engine_stats_end={stats:?}");
    s.shutdown();
    let _ = std::fs::remove_dir_all(&d);
}
