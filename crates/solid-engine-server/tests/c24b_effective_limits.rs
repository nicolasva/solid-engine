//! C2.4-b R5 (D46): the limits announced by `GetCapabilities` are the limits the server really applies.
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{cap, Request, Response};
use solid_engine_server::Server;

fn start() -> (Server, Client<std::net::TcpStream>) {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    (server, Client::connect_tcp(&addr).unwrap())
}

fn push_req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: b"x".to_vec(),
    }
}

fn announced(c: &mut Client<std::net::TcpStream>, id: u16) -> u64 {
    match c.call(&Request::GetCapabilities).unwrap() {
        Response::Capabilities(caps) => caps.entries.iter().find(|e| e.id == id).unwrap().value,
        other => panic!("{other:?}"),
    }
}

fn push_n(c: &mut Client<std::net::TcpStream>, range: std::ops::Range<u128>) -> Response {
    c.call(&Request::PushBatch(range.map(push_req).collect()))
        .unwrap()
}

#[test]
fn claim_batch_returns_the_announced_1024_not_the_256_of_the_group_commit() {
    let (server, mut c) = start();
    assert_eq!(announced(&mut c, cap::MAX_CLAIM_BATCH), 1024);
    for k in 0..5u128 {
        match push_n(&mut c, 1 + k * 256..1 + (k + 1) * 256) {
            Response::PushBatch(v) => assert!(v.iter().all(|r| r.is_ok())),
            other => panic!("{other:?}"),
        }
    }
    let claimed = |c: &mut Client<std::net::TcpStream>, max| match c
        .call(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 30_000,
            max,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::ClaimBatch(v) => v.len(),
        other => panic!("{other:?}"),
    };
    assert_eq!(
        claimed(&mut c, 2000),
        1024,
        "1280 ready jobs, 2000 requested: the effective ceiling"
    );
    assert_eq!(
        claimed(&mut c, 2000),
        256,
        "the rest, not a multiple of 256"
    );
    server.shutdown();
}

#[test]
fn push_batch_of_256_is_accepted_and_257_is_refused_as_a_whole() {
    let (server, mut c) = start();
    assert_eq!(announced(&mut c, cap::MAX_PUSH_BATCH), 256);
    match push_n(&mut c, 1..257) {
        Response::PushBatch(v) => assert!(v.iter().all(|r| r.is_ok())),
        other => panic!("{other:?}"),
    }
    let refused = push_n(&mut c, 1000..1257);
    assert!(matches!(refused, Response::Error(_)), "{refused:?}");
    let stats = c
        .call(&Request::GetQueueStats {
            channel_id: Some(1),
        })
        .unwrap();
    assert!(
        format!("{stats:?}").contains("ready: 256"),
        "nothing of the refused batch was applied: {stats:?}"
    );
    server.shutdown();
}

#[test]
fn ack_batch_above_the_announced_1024_is_refused_as_a_whole() {
    let (server, mut c) = start();
    assert_eq!(announced(&mut c, cap::MAX_ACK_BATCH), 1024);
    let reservations = (1..=1025u128)
        .map(|i| Reservation {
            job_id: i,
            reservation_id: 1,
            fencing_token: 1,
        })
        .collect();
    let r = c.call(&Request::AckBatch(reservations)).unwrap();
    assert!(matches!(r, Response::Error(_)), "{r:?}");
    server.shutdown();
}
