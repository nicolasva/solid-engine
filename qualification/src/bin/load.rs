//! External load generator: the same executable drives every released server over TCP and reads the server's own counters
//! (CPU, instructions, cycles, memory, bytes written) from the operating system. One line of `key=value` per run.
//!
//!   load --server BIN --dir D --mode memory|balanced|strict --scenario cycle|admission|drain|recover [--shards 4] [--secs 4] [--warm 1]
//!        [--producers P] [--consumers C] [--batch B] [--window W] [--payload N] [--backlog N] [--snapshot-every N]
//!        [--activated 1]        the data directory is first divided into partitions
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_qualification::{activate, reservation, usage, Args, Server};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Shared {
    stop: AtomicBool,
    /// Measurement window open.
    on: AtomicBool,
    pushed: AtomicU64,
    acked: AtomicU64,
    refused: AtomicU64,
    refused_claims: AtomicU64,
    refused_acks: AtomicU64,
    ids: AtomicU64,
}

/// Sorted latencies (ns) to p50/p95/p99/p99.9 in microseconds.
fn pct(name: &str, v: &mut [u32]) -> String {
    v.sort_unstable();
    let q = |p: f64| {
        if v.is_empty() {
            0.0
        } else {
            v[((v.len() as f64 * p) as usize).min(v.len() - 1)] as f64 / 100.0
        }
    };
    let quantiles = [("p50", 0.5), ("p95", 0.95), ("p99", 0.99), ("p999", 0.999)];
    let mut out = format!("{name}_n={}", v.len());
    for (label, p) in quantiles {
        out += &format!(" {name}_{label}_us={:.1}", q(p));
    }
    out
}
/// Units of 10 ns: a u32 covers 42 s.
fn lat(t: Instant) -> u32 {
    (t.elapsed().as_nanos() / 10).min(u32::MAX as u128) as u32
}

fn id_of(n: u64) -> u128 {
    // Spreads the shards like a UUID while remaining reproducible.
    let mut z = n.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    (((z ^ (z >> 27)) as u128) << 64) | n as u128
}

fn producer(
    mut c: Client<TcpStream>,
    sh: &Shared,
    batch: usize,
    window: usize,
    payload: usize,
    cap: u64,
) -> Vec<u32> {
    let mut l = vec![];
    let mut q = std::collections::VecDeque::with_capacity(window);
    while !sh.stop.load(Relaxed) {
        // Closed loop on the backlog: consumers set the pace once `cap` jobs are outstanding.
        while q.len() < window
            && (cap == 0 || sh.pushed.load(Relaxed) < sh.acked.load(Relaxed) + cap)
        {
            let first = sh.ids.fetch_add(batch as u64, Relaxed);
            let p = |i: u64| PushRequest {
                job_id: id_of(first + i),
                channel_id: 1,
                priority: 0,
                max_attempts: 3,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![7; payload],
            };
            let r = if batch == 1 {
                Request::PushJob(p(0))
            } else {
                Request::PushBatch((0..batch as u64).map(p).collect())
            };
            let t = Instant::now();
            c.send(&r).unwrap();
            q.push_back(t);
        }
        let Some(t) = q.pop_front() else {
            std::thread::sleep(Duration::from_micros(50));
            continue;
        };
        let ok = match c.recv().unwrap().1 {
            Response::Push(_) => 1,
            Response::PushBatch(v) => v.iter().filter(|x| x.is_ok()).count() as u64,
            _ => 0,
        };
        sh.pushed.fetch_add(ok, Relaxed);
        sh.refused.fetch_add(batch as u64 - ok, Relaxed);
        if sh.on.load(Relaxed) {
            l.push(lat(t));
        }
    }
    l
}

/// A request refused as `Overloaded` is not executed: it is sent again, and its latency includes the refusals. No other error is expected.
fn consumer(mut c: Client<TcpStream>, sh: &Shared, batch: u32) -> (Vec<u32>, Vec<u32>) {
    let (mut lc, mut la) = (vec![], vec![]);
    while !sh.stop.load(Relaxed) {
        let t = Instant::now();
        let v = loop {
            match c
                .call(&Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 60_000,
                    max: batch,
                    wait_ms: 20,
                })
                .unwrap()
            {
                Response::ClaimBatch(v) => break v,
                // The place of a finished wait is given back a little later (docs/PROTOCOL.md).
                Response::Error(e) if e.code == ErrorCode::Overloaded => {
                    sh.refused_claims.fetch_add(1, Relaxed);
                    std::thread::sleep(Duration::from_micros(300));
                }
                x => panic!("{x:?}"),
            }
        };
        if v.is_empty() {
            continue;
        }
        let (on, d) = (sh.on.load(Relaxed), lat(t));
        let (n, mut left) = (v.len() as u64, v);
        let t = Instant::now();
        loop {
            let mut rs: Vec<_> = left.iter().map(reservation).collect();
            let r = if rs.len() == 1 {
                Request::AckJob(rs.pop().unwrap())
            } else {
                Request::AckBatch(rs)
            };
            match c.call(&r).unwrap() {
                Response::Ack => break,
                Response::AckBatch(answers) => {
                    let mut answers = answers.into_iter();
                    left.retain(|_| match answers.next().unwrap() {
                        None => false,
                        Some(e) if e.code == ErrorCode::Overloaded => true,
                        Some(e) => panic!("{e:?}"),
                    });
                }
                Response::Error(e) if e.code == ErrorCode::Overloaded => {}
                x => panic!("{x:?}"),
            }
            if left.is_empty() {
                break;
            }
            sh.refused_acks.fetch_add(left.len() as u64, Relaxed);
            std::thread::sleep(Duration::from_micros(300));
        }
        sh.acked.fetch_add(n, Relaxed);
        if on {
            lc.push(d);
            la.push(lat(t));
        }
    }
    (lc, la)
}

fn prefill(s: &Server, sh: &Arc<Shared>, n: u64, payload: usize) {
    std::thread::scope(|sc| {
        for k in 0..8u64 {
            let mut c = s.client();
            let share = n / 8 / 250 + (k == 0) as u64;
            let sh = sh.clone();
            sc.spawn(move || {
                for _ in 0..share {
                    let first = sh.ids.fetch_add(250, Relaxed);
                    let v = (0..250)
                        .map(|i| PushRequest {
                            job_id: id_of(first + i),
                            channel_id: 1,
                            priority: 0,
                            max_attempts: 3,
                            delay_ms: 0,
                            partition_key: vec![],
                            payload: vec![7; payload],
                        })
                        .collect();
                    match c.call(&Request::PushBatch(v)).unwrap() {
                        Response::PushBatch(v) => assert!(v.iter().all(|x| x.is_ok())),
                        x => panic!("{x:?}"),
                    }
                    sh.pushed.fetch_add(250, Relaxed);
                }
            });
        }
    });
}

fn main() {
    let a = Args(std::env::args().skip(1).collect());
    let (dir, bin, mode, sc) = (
        PathBuf::from(a.required("dir")),
        a.required("server").to_string(),
        a.get("mode").unwrap_or("memory").to_string(),
        a.get("scenario").unwrap_or("cycle").to_string(),
    );
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (shards, secs, warm) = (a.num("shards", 4), a.num("secs", 4), a.num("warm", 1));
    let (batch, payload, backlog) = (
        a.num("batch", 1),
        a.num("payload", 128) as usize,
        a.num("backlog", 0),
    );
    let cfg = dir.join("engine.toml");
    let data = if mode == "memory" {
        String::new()
    } else {
        format!("data_dir = \"{}\"\n", dir.join("data").display())
    };
    let config = format!(
        "[engine]\n\
         shards = {shards}\n\
         [server]\n\
         tcp_addr = \"127.0.0.1:0\"\n\
         [storage]\n\
         durability = \"{mode}\"\n\
         {data}snapshot_every_records = {}\n\
         [limits]\n\
         max_jobs_per_shard = 8000000\n",
        a.num("snapshot-every", 0)
    );
    std::fs::write(&cfg, config).unwrap();
    let sh = Arc::new(Shared {
        stop: AtomicBool::new(false),
        on: AtomicBool::new(false),
        pushed: 0.into(),
        acked: 0.into(),
        refused: 0.into(),
        refused_claims: 0.into(),
        refused_acks: 0.into(),
        ids: 1.into(),
    });
    if a.num("activated", 0) == 1 {
        Server::start(&bin, &cfg).unwrap().kill();
        activate(&bin, &cfg, &dir.join("data"), &mut 0).unwrap();
    }
    let mut s = Server::start(&bin, &cfg).unwrap();
    let mut out = format!(
        "scenario={sc} mode={mode} shards={shards} batch={batch} payload={payload} \
         backlog={backlog}"
    );
    if sc == "recover" {
        prefill(&s, &sh, backlog, payload);
        // One third completed, so that the state holds ready jobs and terminal traces.
        let mut c = s.client();
        let mut done = 0;
        while done < backlog / 3 {
            let Response::ClaimBatch(v) = c
                .call(&Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 60_000,
                    max: 250,
                    wait_ms: 0,
                })
                .unwrap()
            else {
                panic!()
            };
            let rs: Vec<_> = v.iter().map(reservation).collect();
            done += rs.len() as u64;
            c.call(&Request::AckBatch(rs)).unwrap();
        }
        std::thread::sleep(Duration::from_millis(300));
        s.kill();
        let t = Instant::now();
        s = Server::start(&bin, &cfg).unwrap();
        let ms = t.elapsed().as_secs_f64() * 1e3;
        let u = usage(s.child.id());
        let Response::Stats(st) = s
            .client()
            .call(&Request::GetQueueStats { channel_id: None })
            .unwrap()
        else {
            panic!()
        };
        println!(
            "{out} recovery_ms={ms:.1} cpu_ms={:.1} instructions={} cycles={} \
             footprint_mb={:.1} rss_mb={:.1} ready={} completed={}",
            u.cpu_ns as f64 / 1e6,
            u.instructions,
            u.cycles,
            u.memory as f64 / 1e6,
            u.resident as f64 / 1e6,
            st.ready,
            st.completed
        );
        s.kill();
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    let (prod, cons, window) = (
        a.num("producers", 1),
        a.num("consumers", 1),
        a.num("window", 1) as usize,
    );
    let drain = sc == "drain";
    // `cycle`: `backlog` jobs outstanding (sustained queue). `drain`: consumers only, on `backlog` jobs. `admission`: producers only.
    if backlog > 0 {
        prefill(&s, &sh, backlog, payload);
    }
    let cap = if sc == "admission" {
        0
    } else {
        backlog + prod * batch * window as u64 * 4 + cons * batch * 4
    };
    let ps: Vec<_> = (0..if drain { 0 } else { prod })
        .map(|_| (s.client(), sh.clone()))
        .map(|(c, sh)| {
            std::thread::spawn(move || producer(c, &sh, batch as usize, window, payload, cap))
        })
        .collect();
    let pid = s.child.id();
    let mut start = (
        usage(pid),
        Instant::now(),
        sh.pushed.load(Relaxed),
        sh.acked.load(Relaxed),
    );
    sh.on.store(drain, Relaxed);
    let cs: Vec<_> = (0..if sc == "admission" { 0 } else { cons })
        .map(|_| (s.client(), sh.clone()))
        .map(|(c, sh)| std::thread::spawn(move || consumer(c, &sh, batch as u32)))
        .collect();
    if !drain {
        std::thread::sleep(Duration::from_millis(warm * 1000));
        start = (
            usage(pid),
            Instant::now(),
            sh.pushed.load(Relaxed),
            sh.acked.load(Relaxed),
        );
        sh.on.store(true, Relaxed);
    }
    let (u0, t0, p0, a0) = start;
    if drain {
        while sh.acked.load(Relaxed) < backlog && t0.elapsed() < Duration::from_secs(60) {
            std::thread::sleep(Duration::from_micros(500));
        }
    } else {
        std::thread::sleep(Duration::from_millis(secs * 1000));
    }
    let (u1, dt, p1, a1) = (
        usage(pid),
        t0.elapsed().as_secs_f64(),
        sh.pushed.load(Relaxed),
        sh.acked.load(Relaxed),
    );
    sh.on.store(false, Relaxed);
    sh.stop.store(true, Relaxed);
    let mut lp: Vec<u32> = ps.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let (mut lc, mut la) = (vec![], vec![]);
    for h in cs {
        let (x, y) = h.join().unwrap();
        lc.extend(x);
        la.extend(y);
    }
    let (pushed, acked) = (p1 - p0, a1 - a0);
    // Jobs completed, except for the admission scenario (jobs admitted): the two rates are never mixed.
    let jobs = if sc == "admission" { pushed } else { acked }.max(1) as f64;
    out += &format!(
        " producers={prod} consumers={cons} window={window} secs={dt:.2} jobs_per_s={:.0} \
         pushed_per_s={:.0} refused={} refused_claims={} refused_acks={} cpu_us_per_job={:.3} sys_us_per_job={:.3} \
         instr_per_job={:.0} cycles_per_job={:.0} cpu_cores={:.2} footprint_mb={:.1} \
         rss_mb={:.1} max_footprint_mb={:.1} written_b_per_job={:.1} {} {} {}",
        jobs / dt,
        pushed as f64 / dt,
        sh.refused.load(Relaxed),
        sh.refused_claims.load(Relaxed),
        sh.refused_acks.load(Relaxed),
        (u1.cpu_ns - u0.cpu_ns) as f64 / 1e3 / jobs,
        (u1.system_ns - u0.system_ns) as f64 / 1e3 / jobs,
        (u1.instructions - u0.instructions) as f64 / jobs,
        (u1.cycles - u0.cycles) as f64 / jobs,
        (u1.cpu_ns - u0.cpu_ns) as f64 / 1e9 / dt,
        u1.memory as f64 / 1e6,
        u1.resident as f64 / 1e6,
        u1.peak_memory as f64 / 1e6,
        (u1.written - u0.written) as f64 / jobs,
        pct("push", &mut lp),
        pct("claim", &mut lc),
        pct("ack", &mut la)
    );
    println!("{out}");
    s.kill();
    let _ = std::fs::remove_dir_all(&dir);
}
