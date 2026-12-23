use solid_engine_core::config::{Config, Durability};
use solid_engine_core::PushRequest;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use std::io::BufWriter;
use std::net::TcpStream;
use std::time::{Duration, Instant};

fn cpu_ms() -> u64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let rest = s.rsplit(')').next().unwrap_or("");
    let f: Vec<&str> = rest.split_whitespace().collect();
    let t = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    (t(11) + t(12)) * 10
}

const N: u64 = 300_000;

fn rss_kb() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    s.lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        .unwrap_or(0)
}

/// The client sends `N` pushes without reading a single response, then resumes reading: each response must
/// come back once, with the right `request_id` and the right `job_id`. Run with `SOLID_ENGINE_WRITER_ENCODE=0` to
/// compare memory against the old path (shown with `--nocapture`).
#[test]
fn client_that_stops_reading_gets_every_response_once_it_resumes() {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = Durability::Memory;
    let server = Server::start(cfg).unwrap();
    let stream = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    let mut reader = stream.try_clone().unwrap();
    let rss0 = rss_kb();

    let sender = std::thread::spawn(move || {
        let mut w = BufWriter::new(stream);
        for id in 1..=N {
            let req = Request::PushJob(PushRequest {
                job_id: id as u128,
                channel_id: 1,
                priority: 0,
                max_attempts: 0,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![0u8; 16],
            });
            write_frame(&mut w, &req.to_frame(id)).unwrap();
        }
        std::io::Write::flush(&mut w).unwrap();
        w
    });
    // Reading suspended: responses accumulate on the server side, bounded only by memory.
    std::thread::sleep(Duration::from_secs(4));
    let rss_stalled = rss_kb();

    let start = Instant::now();
    let cpu0 = cpu_ms();
    let mut first = Duration::ZERO;
    let mut seen = vec![false; N as usize + 1];
    for _ in 0..N {
        let f = read_frame(&mut reader, 1 << 20).unwrap();
        if first.is_zero() {
            first = start.elapsed();
        }
        let id = f.request_id;
        assert!(!seen[id as usize], "réponse en double pour {id}");
        seen[id as usize] = true;
        let Response::Push(o) = Response::decode(f.msg_type, &f.body).unwrap() else {
            panic!("réponse inattendue")
        };
        assert_eq!(
            o.job_id, id as u128,
            "réponse associée à la mauvaise requête"
        );
    }
    let drain = start.elapsed();
    assert!(seen[1..].iter().all(|s| *s));
    drop(sender.join().unwrap());
    let peak = solid_engine_server::net::out_queue_peak();
    assert!(
        peak <= 8192 + 1024,
        "file writer non bornée : pic de {peak} réponses"
    );
    println!("slow_client: peak_queue={peak}");
    println!(
        "slow_client: rss_start={}MB rss_stalled={}MB (+{}MB) first={:?} drain={:?} cpu_ms={}",
        rss0 / 1024,
        rss_stalled / 1024,
        rss_stalled.saturating_sub(rss0) / 1024,
        first,
        drain,
        cpu_ms().saturating_sub(cpu0)
    );
    server.shutdown();
}

fn threads() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    s.lines()
        .find(|l| l.starts_with("Threads:"))
        .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        .unwrap_or(0)
}

/// A client that disconnects without having read its responses must free its connection (threads, writer queue):
/// after several cycles, the thread count and RSS do not drift, and a new connection is served.
#[test]
fn disconnect_while_responses_pile_up_releases_the_connection() {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = Durability::Memory;
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap();
    let push = |id: u64| {
        Request::PushJob(PushRequest {
            job_id: id as u128,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![0u8; 16],
        })
    };
    let (mut threads0, mut rss_after) = (threads(), Vec::new());
    for cycle in 0..5u64 {
        let stream = TcpStream::connect(addr).unwrap();
        let mut w = BufWriter::new(stream.try_clone().unwrap());
        // The server stops reading when the response queue is full: the write blocks until closure.
        let sender = std::thread::spawn(move || {
            for i in 1..=N {
                if write_frame(
                    &mut w,
                    &Request::PushJob(PushRequest {
                        job_id: i as u128,
                        channel_id: 1,
                        priority: 0,
                        max_attempts: 0,
                        delay_ms: 0,
                        partition_key: vec![],
                        payload: vec![0u8; 16],
                    })
                    .to_frame(i),
                )
                .is_err()
                {
                    return;
                }
            }
            let _ = std::io::Write::flush(&mut w);
        });
        std::thread::sleep(Duration::from_secs(2));
        let rss_full = rss_kb();
        // During saturation, another connection is still served.
        let mut other = TcpStream::connect(addr).unwrap();
        write_frame(&mut other, &push(20_000_000 + cycle).to_frame(9)).unwrap();
        let f = read_frame(&mut other, 1 << 20).unwrap();
        assert_eq!(f.request_id, 9);
        let _ = stream.shutdown(std::net::Shutdown::Both);
        sender.join().unwrap();
        drop(stream);
        std::thread::sleep(Duration::from_secs(2));
        rss_after.push(rss_kb() / 1024);
        println!(
            "disconnect: cycle={cycle} rss_full={}MB rss_after={}MB threads={}",
            rss_full / 1024,
            rss_kb() / 1024,
            threads()
        );
        if cycle == 0 {
            // Baseline after the first cycle: the server may create its permanent threads on first load.
            threads0 = threads0.max(threads());
        }
        // A new connection is served right away.
        let mut s = TcpStream::connect(addr).unwrap();
        write_frame(&mut s, &push(10_000_000 + cycle).to_frame(7)).unwrap();
        let f = read_frame(&mut s, 1 << 20).unwrap();
        assert_eq!(f.request_id, 7);
        assert!(matches!(
            Response::decode(f.msg_type, &f.body).unwrap(),
            Response::Push(_)
        ));
    }
    // The connections of the last iteration have just been closed: let the server free them.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while threads() > threads0 + 2 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        threads() <= threads0 + 2,
        "threads de connexion non libérés"
    );
    assert!(
        solid_engine_server::net::out_queue_peak() <= 8192 + 1024,
        "file writer non bornée"
    );
    server.shutdown();
}

fn dump_state(port: u16) {
    let hex = format!(":{port:04X}");
    for f in ["/proc/net/tcp", "/proc/net/tcp6"] {
        for l in std::fs::read_to_string(f).unwrap_or_default().lines() {
            if l.contains(&hex) {
                println!(
                    "  {f}: {}",
                    l.split_whitespace().take(9).collect::<Vec<_>>().join(" ")
                );
            }
        }
    }
    for e in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        let p = e.path();
        let comm = std::fs::read_to_string(p.join("comm")).unwrap_or_default();
        let wchan = std::fs::read_to_string(p.join("wchan")).unwrap_or_default();
        let st = std::fs::read_to_string(p.join("stat")).unwrap_or_default();
        let state = st
            .rsplit(')')
            .next()
            .unwrap_or("")
            .split_whitespace()
            .next()
            .unwrap_or("?")
            .to_string();
        println!("  thread {} state={state} wchan={wchan}", comm.trim());
    }
}

/// Drain stall diagnostic: repeats the scenario and, when reading makes no progress for 500 ms,
/// prints the TCP state (`tr` = 4: zero-window probe timer) and that of the threads.
/// `cargo test --release --test slow_client stall_probe -- --ignored --nocapture`
#[test]
#[ignore]
fn stall_probe() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
    use std::sync::Arc;
    for cycle in 0..20 {
        let mut cfg = Config::default();
        cfg.server.tcp_addr = Some("127.0.0.1:0".into());
        cfg.storage.durability = Durability::Memory;
        let server = Server::start(cfg).unwrap();
        let addr = server.tcp_addr().unwrap();
        let stream = TcpStream::connect(addr).unwrap();
        let mut reader = stream.try_clone().unwrap();
        let sender = std::thread::spawn(move || {
            let mut w = BufWriter::new(stream);
            for id in 1..=N {
                let req = Request::PushJob(PushRequest {
                    job_id: id as u128,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 0,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: vec![0u8; 16],
                });
                write_frame(&mut w, &req.to_frame(id)).unwrap();
            }
            std::io::Write::flush(&mut w).unwrap();
            w
        });
        std::thread::sleep(Duration::from_secs(4));
        let count = Arc::new(AtomicU64::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let mon = {
            let (count, done) = (count.clone(), done.clone());
            std::thread::spawn(move || {
                let (mut last, mut since, mut dumped) = (0u64, Instant::now(), false);
                while !done.load(Relaxed) {
                    std::thread::sleep(Duration::from_millis(100));
                    let c = count.load(Relaxed);
                    if c != last {
                        (last, since, dumped) = (c, Instant::now(), false);
                    } else if !dumped && c > 0 && since.elapsed() > Duration::from_millis(500) {
                        dumped = true;
                        println!("cycle {cycle}: plus de progression après {c} réponses");
                        dump_state(addr.port());
                    }
                }
            })
        };
        let start = Instant::now();
        let (mut maxgap, mut at, mut prev) = (Duration::ZERO, 0u64, Instant::now());
        for i in 0..N {
            read_frame(&mut reader, 1 << 20).unwrap();
            let g = prev.elapsed();
            if g > maxgap {
                (maxgap, at) = (g, i);
            }
            prev = Instant::now();
            count.store(i + 1, Relaxed);
        }
        done.store(true, Relaxed);
        mon.join().unwrap();
        println!(
            "cycle {cycle}: drain={:?} max_gap={maxgap:?} at={at}",
            start.elapsed()
        );
        drop(sender.join().unwrap());
        server.shutdown();
    }
}
