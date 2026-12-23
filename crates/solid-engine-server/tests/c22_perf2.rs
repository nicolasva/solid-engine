//! C2.2 F4: targeted measurement of sufficient duration, compilable identically on C2.1 and C2.2.
//! Rounds push -> ClaimBatch (timed, p50/p99 per call) -> AckBatch (untimed), up to AB_SECS of cumulative claim time.
//! Disk volume is bounded by AB_MAXR rounds. Variables: AB_MODE, AB_SHARDS(4), AB_CLIENTS(8), AB_SECS(4), AB_MAXR(40).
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

type Out = (usize, Vec<u64>, Vec<Vec<Reservation>>, u64);

fn run(
    clients: usize,
    addr: std::net::SocketAddr,
    f: impl Fn(usize, &mut Client<TcpStream>) -> Out + Send + Sync + 'static,
) -> (f64, Vec<Out>) {
    let f = std::sync::Arc::new(f);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(clients + 1));
    let hs: Vec<_> = (0..clients)
        .map(|t| {
            let (f, b) = (f.clone(), barrier.clone());
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                b.wait();
                f(t, &mut c)
            })
        })
        .collect();
    barrier.wait();
    let t0 = Instant::now();
    let outs: Vec<Out> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    (t0.elapsed().as_secs_f64(), outs)
}

struct Scenario {
    name: &'static str,
    round_jobs: usize,
    payload: usize,
    max: u32,
    secs: f64,
    maxr: usize,
}

fn scenario(addr: std::net::SocketAddr, clients: usize, sc: Scenario) {
    let Scenario {
        name,
        round_jobs,
        payload,
        max,
        secs,
        maxr,
    } = sc;
    let per = round_jobs / clients;
    let bs = if payload > 1024 { 16 } else { 100 };
    let (mut claim_s, mut total, mut calls, mut rounds, mut lat, mut bytes) =
        (0.0f64, 0usize, 0usize, 0usize, Vec::<u64>::new(), 0u64);
    while claim_s < secs && rounds < maxr {
        run(clients, addr, move |_, c| {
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
            (0, vec![], vec![], 0)
        });
        let (el, outs) = run(clients, addr, move |_, c| {
            let (mut n, mut lat, mut held, mut b) = (0, vec![], vec![], 0u64);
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
                        b += js.iter().map(|j| j.payload.len() as u64).sum::<u64>();
                        held.push(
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
            (n, lat, held, b)
        });
        claim_s += el;
        rounds += 1;
        let mut held_all = vec![];
        for (n, l, h, b) in outs {
            total += n;
            calls += l.len();
            lat.extend(l);
            bytes += b;
            held_all.push(h);
        }
        // untimed ACK: frees state and bounds memory.
        let mut hs = vec![];
        for (i, h) in held_all.into_iter().enumerate() {
            hs.push(std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                for r in h {
                    match c.call(&Request::AckBatch(r)).unwrap() {
                        Response::AckBatch(_) => {}
                        x => panic!("{i} {x:?}"),
                    }
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
    }
    println!(
        "PF {name} jobs_per_s={:.0} mb_per_s={:.1} p50_us={} p99_us={} calls={} jobs={total} rounds={rounds} claim_s={claim_s:.3}",
        total as f64 / claim_s,
        bytes as f64 / claim_s / 1e6,
        pct(&mut lat, 0.5),
        pct(&mut lat, 0.99),
        calls
    );
}

#[test]
fn c22_perf2() {
    let mode = match std::env::var("AB_MODE").unwrap_or("memory".into()).as_str() {
        "balanced" => Durability::Balanced,
        "strict" => Durability::Strict,
        _ => Durability::Memory,
    };
    let (shards, clients, secs, maxr) = (
        env_usize("AB_SHARDS", 4),
        env_usize("AB_CLIENTS", 8),
        env_usize("AB_SECS", 4) as f64,
        env_usize("AB_MAXR", 40),
    );
    let d = std::env::temp_dir().join(format!("c22perf2-{}-{}", std::process::id(), now_ms()));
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
        "PF env mode={mode:?} shards={shards} clients={clients} secs={secs} maxr={maxr} os={}",
        std::env::consts::OS
    );
    let only = std::env::var("AB_ONLY").unwrap_or_default();
    if only.is_empty() || only == "small" {
        scenario(
            addr,
            clients,
            Scenario {
                name: "claim_batch256_small",
                round_jobs: 100_000,
                payload: 8,
                max: 256,
                secs,
                maxr,
            },
        );
    }
    if only.is_empty() || only == "64k" {
        scenario(
            addr,
            clients,
            Scenario {
                name: "claim_batch100_64k",
                round_jobs: 800,
                payload: 65536,
                max: 100,
                secs,
                maxr,
            },
        );
    }
    s.shutdown();
    let _ = std::fs::remove_dir_all(&d);
}
