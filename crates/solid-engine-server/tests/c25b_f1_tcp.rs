//! C2.5-b: F-1 witness over TCP, identical for the three paths (the path is chosen by the environment:
//! classic by default; reactor: SOLID_ENGINE_REACTORS=1 (Linux); direct: + SOLID_ENGINE_REACTOR_DIRECT=1 with 2 shards).
//! Registration barrier: a Ping on the same connection answers after decoding the waiting claim.
//! Disconnection barrier: socket close then elapse of a delay (observation, NOT an ordering proof; the classic
//! deterministic witness is `net::c25_witness::c25_f1_wait_survives_connection_handler`).
//! `cargo test --release -p solid-engine-server --test c25b_f1_tcp -- --nocapture`
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::time::{Duration, Instant};

fn state_of(c: &mut Client<TcpStream>, id: u128) -> Option<JobState> {
    match c.call(&Request::GetJob { job_id: id }).unwrap() {
        Response::Job(v) => Some(v.state),
        _ => None,
    }
}

fn thread_census() -> String {
    let mut m = std::collections::BTreeMap::<String, usize>::new();
    if let Ok(rd) = std::fs::read_dir("/proc/self/task") {
        for e in rd.flatten() {
            let n = std::fs::read_to_string(e.path().join("comm"))
                .unwrap_or_default()
                .trim()
                .to_string();
            *m.entry(n).or_default() += 1;
        }
    }
    format!("{m:?}")
}

#[test]
fn c25_f1_disconnected_waiter_tcp() {
    run(false);
}

/// D458: `ClaimBatch` wait executed by the classic connection thread (`net::handle` path).
#[test]
fn c25_f1_disconnected_batch_waiter_tcp() {
    run(true);
}

fn run(batch: bool) {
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
    let shards = cfg.engine.shards;
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    let mut gone = TcpStream::connect(&addr).unwrap();
    if batch {
        write_frame(
            &mut gone,
            &Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 400,
                max: 4,
                wait_ms: 20_000,
            }
            .to_frame(1),
        )
        .unwrap();
        // No Ping barrier: a synchronous path would not answer before the wait ends.
        std::thread::sleep(Duration::from_millis(300));
    } else {
        write_frame(
            &mut gone,
            &Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 400,
                wait_ms: 20_000,
            }
            .to_frame(1),
        )
        .unwrap();
        write_frame(&mut gone, &Request::Ping.to_frame(2)).unwrap();
        gone.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let f = read_frame(&mut gone, 1 << 20).unwrap();
        assert_eq!(
            Response::decode(f.msg_type, &f.body).unwrap(),
            Response::Pong
        );
    }
    let census_before = thread_census();
    drop(gone);
    std::thread::sleep(Duration::from_millis(500));
    let mut c = Client::connect_tcp(&addr).unwrap();
    c.call(&Request::PushJob(PushRequest {
        job_id: 41,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    }))
    .unwrap();
    let t = Instant::now();
    let mut ghost = false;
    while t.elapsed() < Duration::from_millis(300) {
        if state_of(&mut c, 41) == Some(JobState::Claimed) {
            ghost = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    println!(
        "C25-F1-CENSUS before_close={census_before} after_push={}",
        thread_census()
    );
    println!(
        "C25-F1-TCP batch={batch} shards={} reactors={:?} direct={} ghost_reservation_after_disconnect={ghost}",
        shards,
        std::env::var("SOLID_ENGINE_REACTORS").ok(),
        std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok()
    );
    server.shutdown();
}
