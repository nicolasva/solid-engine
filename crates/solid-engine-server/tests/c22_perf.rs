//! C2.2 perf : ClaimBatch256 (small payloads) and ClaimBatch100 (64 KiB payload), compiles identically on C2.1 and C2.2.
//! Variables : AB_MODE, AB_SHARDS (4), AB_CLIENTS (8), AB_JOBS (100000), AB_BIG_JOBS (4000).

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

fn pct(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    if v.is_empty() {
        0
    } else {
        v[((v.len() - 1) as f64 * p) as usize]
    }
}

fn run(
    clients: usize,
    addr: std::net::SocketAddr,
    f: impl Fn(usize, &mut Client<TcpStream>, &mut Vec<u64>) -> usize + Send + Sync + 'static,
) -> (f64, Vec<u64>, usize) {
    let f = std::sync::Arc::new(f);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(clients + 1));
    let hs: Vec<_> = (0..clients)
        .map(|t| {
            let (f, b) = (f.clone(), barrier.clone());
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                let mut lat = vec![];
                b.wait();
                let n = f(t, &mut c, &mut lat);
                (n, lat)
            })
        })
        .collect();
    barrier.wait();
    let t0 = Instant::now();
    let (mut all, mut tot) = (vec![], 0);
    for h in hs {
        let (n, l) = h.join().unwrap();
        all.extend(l);
        tot += n;
    }
    (t0.elapsed().as_secs_f64(), all, tot)
}

fn phase(
    name: &str,
    addr: std::net::SocketAddr,
    clients: usize,
    jobs: usize,
    payload: usize,
    max: u32,
) {
    let per = jobs / clients;
    run(clients, addr, move |_, c, _| {
        let bs = if payload > 1024 { 16 } else { 100 };
        for _ in 0..per / bs {
            let batch: Vec<_> = (0..bs)
                .map(|_| PushRequest {
                    job_id: 0,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 3,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: vec![7u8; payload],
                })
                .collect();
            match c.call(&Request::PushBatch(batch)).unwrap() {
                Response::PushBatch(_) => {}
                r => panic!("{r:?}"),
            }
        }
        0
    });
    let (el, mut lat, total) = run(clients, addr, move |_, c, lat| {
        let mut n = 0;
        loop {
            let t = Instant::now();
            match c
                .call(&Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 600_000,
                    max,
                    wait_ms: 0,
                })
                .unwrap()
            {
                Response::ClaimBatch(js) => {
                    lat.push(t.elapsed().as_micros() as u64);
                    if js.is_empty() {
                        break;
                    }
                    n += js.len();
                }
                r => panic!("{r:?}"),
            }
        }
        n
    });
    println!(
        "AB {name} jobs_per_s={:.0} p50_us={} p99_us={} calls={} jobs={} elapsed_s={:.3}",
        total as f64 / el,
        pct(&mut lat, 0.5),
        pct(&mut lat, 0.99),
        lat.len(),
        total,
        el
    );
}

#[test]
fn c22_perf() {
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
    let big = env_usize("AB_BIG_JOBS", 4000);
    let d = std::env::temp_dir().join(format!("c22perf-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&d).unwrap();
    let mut cf = Config::default();
    cf.server.tcp_addr = Some("127.0.0.1:0".into());
    cf.engine.shards = shards;
    cf.storage.durability = mode;
    if mode != Durability::Memory {
        cf.storage.data_dir = Some(d.join("data").to_string_lossy().into());
    }
    let s = Server::start(cf).unwrap();
    let addr = s.tcp_addr().unwrap();
    println!(
        "AB env mode={mode:?} shards={shards} clients={clients} jobs={jobs} big={big} os={}",
        std::env::consts::OS
    );
    phase("claim_batch256_small", addr, clients, jobs, 8, 256);
    phase("claim_batch100_64k", addr, clients, big, 65536, 100);
    s.shutdown();
}
