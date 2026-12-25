//! C2.2 B1: cause of the ClaimBatch gain. Compiles identically on C2.1 and C2.2.
//! Measures, during the reservation phase only: calls, jobs, effective batch size, WAL records, WAL messages,
//! fsync (requires SOLID_ENGINE_DISPATCH_TRACE=1), allocations and allocated bytes (process-wide counting allocator).
//! Variables: AB_MODE (balanced), AB_SHARDS (4), AB_CLIENTS (8), AB_JOBS (100000).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::alloc::{GlobalAlloc, Layout, System};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
// SAFETY: every call goes to the system allocator with the same arguments; the counters do not allocate.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        BYTES.fetch_add(l.size() as u64, Relaxed);
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        BYTES.fetch_add(n as u64, Relaxed);
        System.realloc(p, l, n)
    }
}
#[global_allocator]
static A: Counting = Counting;

fn env_usize(k: &str, d: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn field(s: &str, k: &str) -> u64 {
    s.split_whitespace()
        .find_map(|w| {
            w.strip_prefix(k)
                .and_then(|v| v.strip_prefix('='))
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

fn run<T: Send + 'static>(
    clients: usize,
    addr: std::net::SocketAddr,
    f: impl Fn(usize, &mut Client<TcpStream>) -> T + Send + Sync + 'static,
) -> (f64, Vec<T>) {
    let f = std::sync::Arc::new(f);
    let b = std::sync::Arc::new(std::sync::Barrier::new(clients + 1));
    let hs: Vec<_> = (0..clients)
        .map(|t| {
            let (f, b) = (f.clone(), b.clone());
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                b.wait();
                f(t, &mut c)
            })
        })
        .collect();
    b.wait();
    let t0 = Instant::now();
    let r: Vec<T> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    (t0.elapsed().as_secs_f64(), r)
}

#[test]
fn c22_cause() {
    let mode = match std::env::var("AB_MODE")
        .unwrap_or("balanced".into())
        .as_str()
    {
        "strict" => Durability::Strict,
        "memory" => Durability::Memory,
        _ => Durability::Balanced,
    };
    let (shards, clients, jobs) = (
        env_usize("AB_SHARDS", 4),
        env_usize("AB_CLIENTS", 8),
        env_usize("AB_JOBS", 100_000),
    );
    let d = std::env::temp_dir().join(format!("c22cause-{}-{}", std::process::id(), now_ms()));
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
    let per = jobs / clients;
    run(clients, addr, move |_, c| {
        for b in 0..per / 100 {
            let batch: Vec<_> = (0..100)
                .map(|i| PushRequest {
                    job_id: 0,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 3,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: ((b * 100 + i) as u64).to_le_bytes().to_vec(),
                })
                .collect();
            match c.call(&Request::PushBatch(batch)).unwrap() {
                Response::PushBatch(_) => {}
                r => panic!("{r:?}"),
            }
        }
    });
    std::thread::sleep(std::time::Duration::from_millis(300));
    let w0 = solid_engine_server::engine::wal_trace::report();
    let (a0, b0) = (ALLOCS.load(Relaxed), BYTES.load(Relaxed));
    let (el, res) = run(clients, addr, move |_, c| {
        let (mut calls, mut n, mut maxb, mut acked) = (0u64, 0u64, 0usize, 0u64);
        let mut held: Vec<Vec<Reservation>> = vec![];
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
                Response::ClaimBatch(js) => {
                    if js.is_empty() {
                        break;
                    }
                    calls += 1;
                    n += js.len() as u64;
                    maxb = maxb.max(js.len());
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
        for h in held {
            match c.call(&Request::AckBatch(h)).unwrap() {
                Response::AckBatch(rs) => acked += rs.iter().filter(|r| r.is_none()).count() as u64,
                r => panic!("{r:?}"),
            }
        }
        (calls, n, maxb, acked)
    });
    let (a1, b1) = (ALLOCS.load(Relaxed), BYTES.load(Relaxed));
    let w1 = solid_engine_server::engine::wal_trace::report();
    let calls: u64 = res.iter().map(|r| r.0).sum();
    let n: u64 = res.iter().map(|r| r.1).sum();
    let acked: u64 = res.iter().map(|r| r.3).sum();
    let maxb = res.iter().map(|r| r.2).max().unwrap();
    let dl = |k: &str| field(&w1, k).saturating_sub(field(&w0, k));
    println!(
        "CAUSE mode={mode:?} claim_calls={calls} reserved={n} acked={acked} avg_batch={:.2} max_batch={maxb} wal_syncs={} wal_records={} wal_msgs={} allocs={} alloc_bytes={} allocs_per_job={:.2} bytes_per_job={:.0} elapsed_s={el:.3}",
        n as f64 / calls.max(1) as f64,
        dl("wal_syncs"),
        dl("wal_records"),
        dl("wal_msgs"),
        a1 - a0,
        b1 - b0,
        (a1 - a0) as f64 / n.max(1) as f64,
        (b1 - b0) as f64 / n.max(1) as f64
    );
    println!("CAUSE wal_trace_end {w1}");
    s.shutdown();
}
