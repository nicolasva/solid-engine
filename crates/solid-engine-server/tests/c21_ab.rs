//! C2.1 A/B: same source compiled in two trees (LVC and c21). Output: `AB <phase> <key>=<value>`.
//! Variables : AB_MODE=memory|balanced|strict, AB_SHARDS (4), AB_CLIENTS (8), AB_JOBS (100000).

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::time::Instant;

fn env_usize(k: &str, d: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn cfg(dir: &std::path::Path, mode: Durability, shards: usize) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = shards;
    c.storage.durability = mode;
    if mode != Durability::Memory {
        c.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    }
    c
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

fn pct(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    if v.is_empty() {
        0
    } else {
        v[((v.len() - 1) as f64 * p) as usize]
    }
}

fn report(phase: &str, jobs: usize, el: f64, mut lat: Vec<u64>) {
    println!(
        "AB {phase} jobs_per_s={:.0} p50_us={} p99_us={} calls={} elapsed_s={:.3}",
        jobs as f64 / el,
        pct(&mut lat, 0.5),
        pct(&mut lat, 0.99),
        lat.len(),
        el
    );
}

fn run_phase<T: Send + 'static>(
    clients: usize,
    addr: std::net::SocketAddr,
    f: impl Fn(usize, &mut Client<TcpStream>, &mut Vec<u64>) -> T + Send + Sync + 'static,
) -> (f64, Vec<u64>, Vec<T>) {
    let f = std::sync::Arc::new(f);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(clients + 1));
    let hs: Vec<_> = (0..clients)
        .map(|t| {
            let (f, b) = (f.clone(), barrier.clone());
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                let mut lat = vec![];
                b.wait();
                let r = f(t, &mut c, &mut lat);
                (r, lat)
            })
        })
        .collect();
    barrier.wait();
    let t0 = Instant::now();
    let mut all = vec![];
    let mut rs = vec![];
    for h in hs {
        let (r, l) = h.join().unwrap();
        all.extend(l);
        rs.push(r);
    }
    (t0.elapsed().as_secs_f64(), all, rs)
}

#[test]
fn c21_ab() {
    let mode = match std::env::var("AB_MODE").unwrap_or("memory".into()).as_str() {
        "balanced" => Durability::Balanced,
        "strict" => Durability::Strict,
        _ => Durability::Memory,
    };
    let (shards, clients, jobs) = (
        env_usize("AB_SHARDS", 4),
        env_usize("AB_CLIENTS", 8),
        env_usize("AB_JOBS", 100_000),
    );
    let d = std::env::temp_dir().join(format!("c21ab-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&d).unwrap();
    let s = Server::start(cfg(&d, mode, shards)).unwrap();
    let addr = s.tcp_addr().unwrap();
    println!(
        "AB env mode={mode:?} shards={shards} clients={clients} jobs={jobs} os={}",
        std::env::consts::OS
    );
    let per = jobs / clients;

    let (el, lat, _) = run_phase(clients, addr, move |_, c, lat| {
        for i in 0..per {
            let t = Instant::now();
            match c.call(&Request::PushJob(pr(i))).unwrap() {
                Response::Push(o) => assert!(!o.duplicate),
                r => panic!("{r:?}"),
            }
            lat.push(t.elapsed().as_micros() as u64);
        }
    });
    report("push_auto", per * clients, el, lat);

    let (el, lat, _) = run_phase(clients, addr, move |_, c, lat| {
        for b in 0..per / 100 {
            let batch: Vec<_> = (0..100).map(|i| pr(b * 100 + i)).collect();
            let t = Instant::now();
            match c.call(&Request::PushBatch(batch)).unwrap() {
                Response::PushBatch(rs) => {
                    assert!(rs.iter().all(|r| r.as_ref().is_ok_and(|o| !o.duplicate)))
                }
                r => panic!("{r:?}"),
            }
            lat.push(t.elapsed().as_micros() as u64);
        }
    });
    report("push_batch100", (per / 100) * 100 * clients, el, lat);
    println!("AB rss_after_push_kb={}", rss_kb());

    let (el, lat, claimed) = run_phase(clients, addr, move |_, c, lat| {
        let mut got: Vec<Vec<Reservation>> = vec![];
        loop {
            let t = Instant::now();
            match c
                .call(&Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 600_000,
                    max: 100,
                    wait_ms: 0,
                })
                .unwrap()
            {
                Response::ClaimBatch(js) => {
                    lat.push(t.elapsed().as_micros() as u64);
                    if js.is_empty() {
                        break;
                    }
                    got.push(
                        js.iter()
                            .map(|j| Reservation {
                                job_id: j.job_id,
                                reservation_id: j.reservation_id,
                                fencing_token: j.fencing_token,
                            })
                            .collect(),
                    );
                }
                r => panic!("{r:?}"),
            }
        }
        got
    });
    let total: usize = claimed.iter().flatten().map(|b| b.len()).sum();
    report("claim_batch100", total, el, lat);

    let claimed = std::sync::Arc::new(std::sync::Mutex::new(claimed));
    let (el, lat, _) = run_phase(clients, addr, {
        let claimed = claimed.clone();
        move |t, c, lat| {
            let mine = std::mem::take(&mut claimed.lock().unwrap()[t]);
            for b in mine {
                let t = Instant::now();
                match c.call(&Request::AckBatch(b)).unwrap() {
                    Response::AckBatch(rs) => assert!(rs.iter().all(|r| r.is_none())),
                    r => panic!("{r:?}"),
                }
                lat.push(t.elapsed().as_micros() as u64);
            }
        }
    });
    report("ack_batch100", total, el, lat);
    println!("AB rss_end_kb={}", rss_kb());
    s.shutdown();

    // Restart cost (measured separately; includes INCARNATION on the c21 side): small state, median of 7 reopenings.
    if mode != Durability::Memory {
        let d2 = d.join("restart");
        std::fs::create_dir_all(&d2).unwrap();
        let s = Server::start(cfg(&d2, mode, shards)).unwrap();
        let mut c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
        for i in 0..1000 {
            c.call(&Request::PushJob(pr(i))).unwrap();
        }
        drop(c);
        s.shutdown();
        let mut v = vec![];
        for _ in 0..7 {
            let t = Instant::now();
            let s = Server::start(cfg(&d2, mode, shards)).unwrap();
            v.push(t.elapsed().as_micros() as u64);
            s.shutdown();
        }
        println!(
            "AB restart_start_us_all={v:?} median_us={}",
            pct(&mut v.clone(), 0.5)
        );
    }
    let _ = std::fs::remove_dir_all(&d);
}
