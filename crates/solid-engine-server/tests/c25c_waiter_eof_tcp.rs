//! C2.5-c4 / D481: disconnected wait with a CAUSAL disconnection barrier. The client does `shutdown(Write)` (EOF on the server side) then reads
//! until the server's EOF: the server closes the connection after handling the EOF (gate cancellation, waiters removed,
//! `inflight` refunded). The `PushJob` is issued only AFTER this EOF: a later reservation would be a phantom with no ordering ambiguity.
//! Path chosen by the environment (classic; SOLID_ENGINE_REACTORS=1; + SOLID_ENGINE_REACTOR_DIRECT=1 with 2 shards).
//! Effect oracle: `GetJob` (Claimed state = reservation). The 300 ms window only serves to detect a late reservation.
//! `cargo test --release -p solid-engine-server --test c25c_waiter_eof_tcp -- --nocapture --test-threads=1`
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

#[test]
fn c25c_waiter_released_by_eof_before_push_single() {
    run(false);
}

#[test]
fn c25c_waiter_released_by_eof_before_push_batch() {
    run(true);
}

fn run(batch: bool) {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok() {
        cfg.engine.shards = 2;
    }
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
            Response::Pong,
            "barrière d'enregistrement"
        );
    }
    gone.shutdown(std::net::Shutdown::Write).unwrap();
    gone.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let t0 = Instant::now();
    // Possible responses tolerated; the server EOF is the barrier.
    let mut eof = false;
    while t0.elapsed() < Duration::from_secs(10) {
        if read_frame(&mut gone, 1 << 20).is_err() {
            eof = true;
            break;
        }
    }
    let eof_ms = t0.elapsed().as_millis();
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
        "C25C-D481 batch={batch} reactors={:?} direct={} eof_observe={eof} eof_ms={eof_ms} ghost_reservation={ghost}",
        std::env::var("SOLID_ENGINE_REACTORS").ok(),
        std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok()
    );
    assert!(eof, "EOF serveur non observé : barrière causale absente");
    assert!(!ghost, "réservation fantôme après déconnexion");
    server.shutdown();
}
