//! C2.4-c3-e: Exact frames over TCP (portable path `net::handle`). Exact is advertised (c3-g); these witnesses
//! qualify only the behavior of these frames, not a negotiated capability.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{msg, read_frame, write_frame, Frame, Request, Response};
use solid_engine_server::Server;

fn start() -> (Server, Client<std::net::TcpStream>) {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    let server = Server::start(cfg).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap().to_string()).unwrap();
    bind(&mut c);
    (server, c)
}
/// Explicit binding of the connection to the instance (R12-1): token read from `GetCapabilities`.
fn bind(c: &mut Client<std::net::TcpStream>) {
    let Response::Capabilities(caps) = c.call(&Request::GetCapabilities).unwrap() else {
        panic!()
    };
    assert_eq!(
        c.call(&Request::BindExactInstance {
            instance: caps.instance
        })
        .unwrap(),
        Response::Bound
    );
}
fn job(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 2,
        delay_ms: 0,
        partition_key: vec![],
        payload: b"x".to_vec(),
    }
}
fn create(c: &mut Client<std::net::TcpStream>, name: &str) -> (ChannelRef, bool) {
    match c
        .call(&Request::CreateChannel { name: name.into() })
        .unwrap()
    {
        Response::Channel { channel, created } => (channel, created),
        other => panic!("{other:?}"),
    }
}
fn err(r: Response) -> ErrorCode {
    match r {
        Response::Error(e) => e.code,
        other => panic!("erreur attendue : {other:?}"),
    }
}

#[test]
fn resolve_never_creates_and_create_is_idempotent() {
    let (server, mut c) = start();
    assert_eq!(
        err(c
            .call(&Request::ResolveChannel {
                name: "billing".into()
            })
            .unwrap()),
        ErrorCode::NotFound
    );
    assert_eq!(
        err(c
            .call(&Request::ResolveChannel {
                name: "billing".into()
            })
            .unwrap()),
        ErrorCode::NotFound,
        "la résolution n'a rien créé"
    );
    let (r1, created) = create(&mut c, "billing");
    assert!(created);
    assert_eq!(create(&mut c, "billing"), (r1, false));
    assert_eq!(
        c.call(&Request::ResolveChannel {
            name: "billing".into()
        })
        .unwrap(),
        Response::Channel {
            channel: r1,
            created: false
        }
    );
    assert_eq!(
        err(c.call(&Request::CreateChannel { name: "".into() }).unwrap()),
        ErrorCode::BadRequest
    );
    server.shutdown();
}

#[test]
fn exact_push_claim_ack_roundtrip_and_isolation_from_legacy() {
    let (server, mut c) = start();
    let (ex, _) = create(&mut c, "orders");
    let Response::Push(o) = c
        .call(&Request::PushJobExact {
            channel: ex,
            req: job(1),
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(o.job_id, 1);
    // a Legacy job with the same numeric channel id (1) does not get mixed up
    assert!(matches!(
        c.call(&Request::PushJob(PushRequest {
            channel_id: 1,
            ..job(2)
        }))
        .unwrap(),
        Response::Push(_)
    ));
    let Response::Claim(Some(j)) = c
        .call(&Request::ClaimNextJobExact {
            channel: ex,
            lease_ms: 5000,
            wait_ms: 0,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(j.job_id, 1);
    assert_eq!(
        c.call(&Request::ClaimNextJobExact {
            channel: ex,
            lease_ms: 5000,
            wait_ms: 0
        })
        .unwrap(),
        Response::Claim(None)
    );
    let Response::Claim(Some(l)) = c
        .call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 5000,
            wait_ms: 0,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(l.job_id, 2, "le claim Legacy ne rend jamais un job Exact");
    // the ACK relies on the reservation identity, Legacy frame unchanged
    let res = Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    };
    assert_eq!(c.call(&Request::AckJob(res)).unwrap(), Response::Ack);
    server.shutdown();
}

#[test]
fn exact_batches_and_unpublished_reference_refused_before_mutation() {
    let (server, mut c) = start();
    let (ex, _) = create(&mut c, "b");
    let Response::PushBatch(rs) = c
        .call(&Request::PushBatchExact {
            channel: ex,
            reqs: (1..=5).map(job).collect(),
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(rs.len(), 5);
    assert!(rs.iter().all(|r| r.is_ok()));
    let ghost = ChannelRef::exact(77).unwrap();
    assert_eq!(
        err(c
            .call(&Request::PushJobExact {
                channel: ghost,
                req: job(9)
            })
            .unwrap()),
        ErrorCode::BadRequest
    );
    assert_eq!(
        err(c
            .call(&Request::PushBatchExact {
                channel: ghost,
                reqs: vec![job(10)]
            })
            .unwrap()),
        ErrorCode::BadRequest
    );
    assert_eq!(
        err(c
            .call(&Request::ClaimBatchExact {
                channel: ghost,
                lease_ms: 1000,
                max: 5,
                wait_ms: 0
            })
            .unwrap()),
        ErrorCode::BadRequest
    );
    assert_eq!(
        err(c
            .call(&Request::ClaimNextJobExact {
                channel: ghost,
                lease_ms: 1000,
                wait_ms: 0
            })
            .unwrap()),
        ErrorCode::BadRequest
    );
    assert_eq!(
        err(c.call(&Request::GetJob { job_id: 9 }).unwrap()),
        ErrorCode::NotFound,
        "aucune mutation avec une identité non publiée"
    );
    assert_eq!(
        err(c.call(&Request::GetJob { job_id: 10 }).unwrap()),
        ErrorCode::NotFound
    );
    let Response::ClaimBatch(js) = c
        .call(&Request::ClaimBatchExact {
            channel: ex,
            lease_ms: 1000,
            max: 100,
            wait_ms: 0,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(js.len(), 5);
    server.shutdown();
}

#[test]
fn legacy_reference_inside_an_exact_frame_is_rejected_without_effect() {
    let (server, mut c) = start();
    // CLAIM_NEXT_JOB_EXACT frame carrying a Legacy reference (id 1): refused at decoding, never reinterpreted
    let mut body = 1u32.to_le_bytes().to_vec();
    body.extend([0u8; 8]);
    let f = Frame {
        msg_type: msg::CLAIM_NEXT_JOB_EXACT,
        flags: 0,
        request_id: 7,
        body,
    };
    let mut s = std::net::TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    write_frame(&mut s, &f).unwrap();
    let resp = read_frame(&mut s, 1 << 20).unwrap();
    assert_eq!(resp.msg_type, msg::ERROR);
    // the server stays healthy
    assert_eq!(c.call(&Request::Ping).unwrap(), Response::Pong);
    server.shutdown();
}

#[test]
fn exact_is_announced_with_its_session_contract() {
    let (server, mut c) = start();
    let Response::Capabilities(caps) = c.call(&Request::GetCapabilities).unwrap() else {
        panic!()
    };
    let get = |id| caps.entries.iter().find(|e| e.id == id).unwrap();
    assert_eq!(
        get(solid_engine_protocol::cap::CHANNEL_IDENTITY_MODES).value,
        0b11
    );
    assert_eq!(
        (
            get(solid_engine_protocol::cap::EXACT_SESSION_BIND).status,
            get(solid_engine_protocol::cap::EXACT_SESSION_BIND).value
        ),
        (solid_engine_protocol::cap::STATUS_SUPPORTED, 1)
    );
    assert_ne!(caps.instance, 0);
    // D235 consistency: DISPATCH advertised <=> SubscribeExact served on this path (Linux reactors do not advertise DISPATCH).
    let (ch, _) = create(&mut c, "cap");
    let r = c
        .call(&Request::SubscribeExact {
            channel: ch,
            lease_ms: 1000,
            credits: 1,
        })
        .unwrap();
    if get(solid_engine_protocol::cap::DISPATCH).value == 1 {
        assert_eq!(r, Response::Subscribed);
    } else {
        assert_eq!(err(r), ErrorCode::BadRequest);
    }
    server.shutdown();
}
