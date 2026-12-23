//! C2.5-d / HG-1, HG-3: Hyperlane subscription of a closed connection. CAUSAL barrier: the client does `shutdown(Write)` then reads until
//! server EOF; the `PushJob` is emitted only AFTER this EOF. A later reservation by the dispatcher would be a new reservation after
//! closure (outside the gate before the fix). Effect oracle: `GetJob` (Claimed state). The 400 ms window only detects a late reservation.
//! Path chosen by the environment (classic; SOLID_ENGINE_REACTORS=1; + SOLID_ENGINE_REACTOR_DIRECT=1 with 2 shards).
//! `cargo test --release -p solid-engine-server --test c25d_subscription_eof_tcp -- --nocapture --test-threads=1`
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

fn push(c: &mut Client<TcpStream>, id: u128) {
    c.call(&Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    }))
    .unwrap();
}

#[test]
fn c25d_subscription_closed_before_push_never_reserves() {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok() {
        cfg.engine.shards = 2;
    }
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    // Positive control: a live subscription does reserve a job pushed after its registration.
    {
        let mut live = TcpStream::connect(&addr).unwrap();
        write_frame(
            &mut live,
            &Request::Subscribe {
                channel_id: 1,
                lease_ms: 60_000,
                credits: 64,
            }
            .to_frame(1),
        )
        .unwrap();
        live.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let f = read_frame(&mut live, 1 << 20).unwrap();
        assert_eq!(
            Response::decode(f.msg_type, &f.body).unwrap(),
            Response::Subscribed
        );
        let mut c = Client::connect_tcp(&addr).unwrap();
        push(&mut c, 50);
        let f = read_frame(&mut live, 1 << 20).expect("Dispatch reçu par l'abonnement vivant");
        assert!(matches!(
            Response::decode(f.msg_type, &f.body).unwrap(),
            Response::Dispatch(_)
        ));
        assert_eq!(state_of(&mut c, 50), Some(JobState::Claimed));
    }
    std::thread::sleep(Duration::from_millis(300));
    let mut sub = TcpStream::connect(&addr).unwrap();
    write_frame(
        &mut sub,
        &Request::Subscribe {
            channel_id: 1,
            lease_ms: 60_000,
            credits: 64,
        }
        .to_frame(1),
    )
    .unwrap();
    sub.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let f = read_frame(&mut sub, 1 << 20).unwrap();
    assert_eq!(
        Response::decode(f.msg_type, &f.body).unwrap(),
        Response::Subscribed,
        "abonnement enregistré"
    );
    // Lets the dispatcher enter its wait (or the reactor its turn) before closing.
    std::thread::sleep(Duration::from_millis(20));
    sub.shutdown(std::net::Shutdown::Write).unwrap();
    sub.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let t0 = Instant::now();
    let mut eof = false;
    while t0.elapsed() < Duration::from_secs(10) {
        if read_frame(&mut sub, 1 << 20).is_err() {
            eof = true;
            break;
        }
    }
    let mut c = Client::connect_tcp(&addr).unwrap();
    let ids = [51u128, 52, 53, 54];
    for id in ids {
        push(&mut c, id);
    }
    let t = Instant::now();
    let mut ghost = 0;
    while t.elapsed() < Duration::from_millis(400) {
        ghost = ids
            .iter()
            .filter(|id| state_of(&mut c, **id) == Some(JobState::Claimed))
            .count();
        if ghost > 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    println!(
        "C25D-HG1 reactors={:?} direct={} eof_observe={eof} ghost_reservations={ghost}",
        std::env::var("SOLID_ENGINE_REACTORS").ok(),
        std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok()
    );
    assert!(eof, "EOF serveur non observé : barrière causale absente");
    assert_eq!(ghost, 0, "réservation après fermeture de l'abonnement");
    server.shutdown();
}
