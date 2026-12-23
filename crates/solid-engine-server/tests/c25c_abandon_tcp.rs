//! C2.5-c4 / D495 : abandoning responses by a client that closes without reading (classic, reactor, direct depending on the environment).
//! Effects oracle: a second connection reads each job. The abandon counters are reported; their value depends on kernel
//! synchronization (non-deterministic) and is therefore NOT asserted: only the absence of business-effect loss is.
//! `cargo test --release -p solid-engine-server --test c25c_abandon_tcp -- --nocapture`
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{write_frame, Request, Response};
use solid_engine_server::net::{OUT_ABANDONED_PARTIAL, OUT_ABANDONED_QUEUED, OUT_ABANDONED_ZERO};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

#[test]
fn c25c_client_closing_without_reading_keeps_effects() {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    if let Some(n) = std::env::var("C25_SHARDS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        cfg.engine.shards = n;
    } else if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok() {
        cfg.engine.shards = 2;
    }
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    const N: u128 = 3000;
    let mut s = TcpStream::connect(&addr).unwrap();
    // The first 100 responses are read: these jobs are admitted and executed (oracle). The rest is sent without reading, then the
    // connection is closed: the admission of the rest is unknown (the kernel may discard unread bytes), so it is only reported.
    const READ: u128 = 100;
    let mut sent = 0u128;
    for i in 0..N {
        if i == READ {
            for _ in 0..READ {
                solid_engine_protocol::read_frame(&mut s, 1 << 20).expect("réponse");
            }
        }
        let p = PushRequest {
            job_id: 500_000 + i,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![7; 512],
        };
        if write_frame(&mut s, &Request::PushJob(p).to_frame(i as u64 + 1)).is_err() {
            break;
        }
        sent += 1;
    }
    drop(s);
    let mut c = Client::new(TcpStream::connect(&addr).unwrap());
    let t = Instant::now();
    let mut present = 0u128;
    while t.elapsed() < Duration::from_secs(10) {
        present = (0..sent)
            .filter(|i| {
                matches!(
                    c.call(&Request::GetJob {
                        job_id: 500_000 + i
                    }),
                    Ok(Response::Job(_))
                )
            })
            .count() as u128;
        if present >= sent.min(N) - 20 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    println!(
        "C25C-ABANDON reactors={:?} direct={} envoyés={sent} présents={present} abandons queued={} zero={} partial={}",
        std::env::var("SOLID_ENGINE_REACTORS").ok(),
        std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok(),
        OUT_ABANDONED_QUEUED.load(SeqCst),
        OUT_ABANDONED_ZERO.load(SeqCst),
        OUT_ABANDONED_PARTIAL.load(SeqCst)
    );
    let first = (0..READ)
        .filter(|i| {
            matches!(
                c.call(&Request::GetJob {
                    job_id: 500_000 + i
                }),
                Ok(Response::Job(_))
            )
        })
        .count() as u128;
    assert_eq!(
        first, READ,
        "un effet dont la réponse a été reçue a disparu"
    );
    drop(c);
    server.shutdown();
}
