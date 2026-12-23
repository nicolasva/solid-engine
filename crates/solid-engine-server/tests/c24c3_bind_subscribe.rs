//! C2.4-c3-g: Exact session binding (R12-1, D225–D228) and Exact Subscribe/Dispatch (D230–D231).
//! Server guarantees: no Exact frame before a binding valid for the current instance; a refusal mutates nothing and invalidates
//! the binding. Client obligation: keep the association (reference, name, instance) — the binding does not prove the provenance
//! of each `ChannelRef` presented after a valid binding (D226).
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::{msg, read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::time::Duration;

fn start() -> Server {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    Server::start(cfg).unwrap()
}
fn conn(server: &Server) -> TcpStream {
    TcpStream::connect(server.tcp_addr().unwrap()).unwrap()
}
fn call(s: &mut TcpStream, req: &Request) -> Response {
    write_frame(s, &req.to_frame(5)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let f = read_frame(s, 1 << 24).unwrap();
    Response::decode(f.msg_type, &f.body).unwrap()
}
fn token(s: &mut TcpStream) -> u128 {
    let Response::Capabilities(c) = call(s, &Request::GetCapabilities) else {
        panic!()
    };
    c.instance
}
fn bind(s: &mut TcpStream, instance: u128) -> Response {
    call(s, &Request::BindExactInstance { instance })
}
fn bound(server: &Server) -> TcpStream {
    let mut s = conn(server);
    let t = token(&mut s);
    assert_eq!(bind(&mut s, t), Response::Bound);
    s
}
fn msg_of(r: Response) -> (ErrorCode, String) {
    match r {
        Response::Error(e) => (e.code, e.message),
        other => panic!("erreur attendue : {other:?}"),
    }
}
fn job(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: b"p".to_vec(),
    }
}
fn create(s: &mut TcpStream, name: &str) -> ChannelRef {
    let Response::Channel { channel, .. } = call(s, &Request::CreateChannel { name: name.into() })
    else {
        panic!()
    };
    channel
}

#[test]
fn every_exact_frame_is_refused_before_binding_without_any_effect() {
    let server = start();
    let mut s = conn(&server);
    let ghost = ChannelRef::exact(1).unwrap();
    let frames = [
        Request::ResolveChannel { name: "x".into() },
        Request::CreateChannel { name: "x".into() },
        Request::PushJobExact {
            channel: ghost,
            req: job(1),
        },
        Request::PushBatchExact {
            channel: ghost,
            reqs: vec![job(1)],
        },
        Request::ClaimNextJobExact {
            channel: ghost,
            lease_ms: 1000,
            wait_ms: 0,
        },
        Request::ClaimBatchExact {
            channel: ghost,
            lease_ms: 1000,
            max: 1,
            wait_ms: 0,
        },
        Request::GetJobExact {
            channel: ghost,
            job_id: 1,
        },
        Request::CancelJobExact {
            channel: ghost,
            job_id: 1,
        },
        Request::GetQueueStatsExact { channel: ghost },
        Request::SubscribeExact {
            channel: ghost,
            lease_ms: 1000,
            credits: 1,
        },
    ];
    for f in &frames {
        let (code, m) = msg_of(call(&mut s, f));
        assert_eq!(code, ErrorCode::BadRequest);
        assert!(m.starts_with("exact session not bound"), "{f:?}: {m}");
    }
    // Legacy intact without a binding
    assert!(matches!(
        call(
            &mut s,
            &Request::PushJob(PushRequest {
                channel_id: 1,
                ..job(7)
            })
        ),
        Response::Push(_)
    ));
    // nothing was created: a bound connection sees no channel "x"
    let mut b = bound(&server);
    assert_eq!(
        msg_of(call(&mut b, &Request::ResolveChannel { name: "x".into() })).0,
        ErrorCode::NotFound
    );
    server.shutdown();
}

#[test]
fn foreign_zero_or_stale_instance_is_refused_and_invalidates_the_binding() {
    let server = start();
    let mut s = conn(&server);
    let t = token(&mut s);
    assert_ne!(t, 0);
    for bad in [t ^ 1, 0u128, u128::MAX] {
        if bad == t {
            continue;
        }
        let (code, m) = msg_of(bind(&mut s, bad));
        assert_eq!(code, ErrorCode::BadRequest);
        assert!(m.starts_with("instance mismatch"), "{m}");
        assert!(
            msg_of(call(&mut s, &Request::CreateChannel { name: "n".into() }))
                .1
                .starts_with("exact session not bound")
        );
    }
    assert_eq!(bind(&mut s, t), Response::Bound);
    let _ = create(&mut s, "n");
    // a refused binding invalidates the existing binding: no mutation goes through afterwards
    assert!(matches!(bind(&mut s, t ^ 1), Response::Error(_)));
    assert!(
        msg_of(call(&mut s, &Request::CreateChannel { name: "m".into() }))
            .1
            .starts_with("exact session not bound")
    );
    let mut b = bound(&server);
    assert_eq!(
        msg_of(call(&mut b, &Request::ResolveChannel { name: "m".into() })).0,
        ErrorCode::NotFound
    );
    server.shutdown();
}

#[test]
fn reconnection_requires_a_new_binding() {
    let server = start();
    let mut a = bound(&server);
    let ch = create(&mut a, "q");
    drop(a);
    let mut s = conn(&server);
    let (_, m) = msg_of(call(&mut s, &Request::GetQueueStatsExact { channel: ch }));
    assert!(m.starts_with("exact session not bound"));
    server.shutdown();
}

#[test]
fn two_servers_give_the_same_numeric_id_to_different_names_and_a_foreign_token_is_refused() {
    let (a, b) = (start(), start());
    let (mut ca, mut cb) = (bound(&a), bound(&b));
    let (ra, rb) = (create(&mut ca, "payments"), create(&mut cb, "emails"));
    assert_eq!(
        ra, rb,
        "même identifiant numérique pour deux noms différents : le risque de R12-1"
    );
    // a client bound to B with A's token is refused: it cannot use the reference coming from A
    let mut s = conn(&b);
    let ta = token(&mut conn(&a));
    assert!(msg_of(bind(&mut s, ta)).1.starts_with("instance mismatch"));
    assert!(msg_of(call(
        &mut s,
        &Request::PushJobExact {
            channel: ra,
            req: job(1)
        }
    ))
    .1
    .starts_with("exact session not bound"));
    let Response::Stats(st) = call(&mut cb, &Request::GetQueueStatsExact { channel: rb }) else {
        panic!()
    };
    assert_eq!(st.ready, 0, "aucune mutation dans le channel de B");
    a.shutdown();
    b.shutdown();
}

#[test]
fn restart_and_other_data_dir_change_the_instance_token() {
    let mut tokens = Vec::new();
    for i in 0..3 {
        let server = start(); // Memory: numeric identifiers are reassigned from 1
        let mut s = conn(&server);
        tokens.push(token(&mut s));
        let mut b = bound(&server);
        assert_eq!(
            create(&mut b, &format!("n{i}")),
            ChannelRef::exact(1).unwrap()
        );
        server.shutdown();
    }
    tokens.sort();
    tokens.dedup();
    assert_eq!(
        tokens.len(),
        3,
        "un jeton par ouverture de moteur, y compris dans le même processus"
    );
    // a different data directory is another opening: different token, binding with the old token refused
    let dir = std::env::temp_dir().join(format!("c3-bind-{}", std::process::id()));
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = solid_engine_core::config::Durability::Balanced;
    cfg.storage.data_dir = Some(dir.to_string_lossy().into());
    let server = Server::start(cfg).unwrap();
    let mut s = conn(&server);
    assert!(msg_of(bind(&mut s, tokens[0]))
        .1
        .starts_with("instance mismatch"));
    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

fn dispatched(s: &mut TcpStream, rid_expected: u64, n: usize) -> Vec<ClaimedJob> {
    let mut out = Vec::new();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    while out.len() < n {
        let f = read_frame(s, 1 << 24).unwrap();
        assert_eq!(f.msg_type, msg::DISPATCH | msg::RESPONSE_BIT);
        assert_eq!(f.request_id, rid_expected);
        let Response::Dispatch(js) = Response::decode(f.msg_type, &f.body).unwrap() else {
            panic!()
        };
        out.extend(js);
    }
    out
}

#[test]
fn subscribe_exact_dispatches_only_its_channel_within_credits() {
    let server = start();
    let mut c = bound(&server);
    let (ex, other) = (create(&mut c, "a"), create(&mut c, "b"));
    for i in 1..=4u128 {
        assert!(matches!(
            call(
                &mut c,
                &Request::PushJobExact {
                    channel: ex,
                    req: job(i)
                }
            ),
            Response::Push(_)
        ));
    }
    assert!(matches!(
        call(
            &mut c,
            &Request::PushJobExact {
                channel: other,
                req: job(100)
            }
        ),
        Response::Push(_)
    ));
    // a Legacy job on channel_id 1: must never reach an Exact subscription (same numeric value)
    assert!(matches!(
        call(
            &mut c,
            &Request::PushJob(PushRequest {
                channel_id: 1,
                ..job(200)
            })
        ),
        Response::Push(_)
    ));
    let mut s = bound(&server);
    // unpublished reference: refusal, no subscription or credit consumed
    let ghost = ChannelRef::exact(99).unwrap();
    assert_eq!(
        msg_of(call(
            &mut s,
            &Request::SubscribeExact {
                channel: ghost,
                lease_ms: 60_000,
                credits: 5
            }
        ))
        .0,
        ErrorCode::BadRequest
    );
    write_frame(&mut s, &Request::Credit { credits: 1 }.to_frame(6)).unwrap();
    let f = read_frame(&mut s, 1 << 20).unwrap();
    assert_eq!(
        msg_of(Response::decode(f.msg_type, &f.body).unwrap()).1,
        "not subscribed"
    );
    assert_eq!(
        call(
            &mut s,
            &Request::SubscribeExact {
                channel: ex,
                lease_ms: 60_000,
                credits: 2
            }
        ),
        Response::Subscribed
    );
    let first = dispatched(&mut s, 5, 2);
    assert_eq!(first.len(), 2, "pas plus de jobs que de crédits");
    s.set_read_timeout(Some(Duration::from_millis(400)))
        .unwrap();
    assert!(
        read_frame(&mut s, 1 << 20).is_err(),
        "aucun job au-delà des crédits"
    );
    write_frame(&mut s, &Request::Credit { credits: 10 }.to_frame(6)).unwrap();
    let rest = dispatched(&mut s, 5, 2);
    let mut ids: Vec<u128> = first.iter().chain(rest.iter()).map(|j| j.job_id).collect();
    ids.sort();
    assert_eq!(ids, vec![1, 2, 3, 4], "uniquement le channel Exact abonné");
    for j in first.iter().chain(rest.iter()) {
        let res = Reservation {
            job_id: j.job_id,
            reservation_id: j.reservation_id,
            fencing_token: j.fencing_token,
        };
        assert_eq!(call(&mut c, &Request::AckJob(res)), Response::Ack);
    }
    // the other Exact channel and the Legacy one are intact
    let Response::Stats(st) = call(&mut c, &Request::GetQueueStatsExact { channel: other }) else {
        panic!()
    };
    assert_eq!(st.ready, 1);
    assert!(matches!(
        call(&mut c, &Request::GetJob { job_id: 200 }),
        Response::Job(_)
    ));
    server.shutdown();
}

#[test]
fn legacy_subscription_never_receives_exact_jobs_and_double_subscribe_is_refused() {
    let server = start();
    let mut c = bound(&server);
    let ex = create(&mut c, "a");
    assert!(matches!(
        call(
            &mut c,
            &Request::PushJobExact {
                channel: ex,
                req: job(1)
            }
        ),
        Response::Push(_)
    ));
    assert!(matches!(
        call(
            &mut c,
            &Request::PushJob(PushRequest {
                channel_id: 1,
                ..job(2)
            })
        ),
        Response::Push(_)
    ));
    let mut l = conn(&server);
    assert_eq!(
        call(
            &mut l,
            &Request::Subscribe {
                channel_id: 1,
                lease_ms: 60_000,
                credits: 10
            }
        ),
        Response::Subscribed
    );
    let got = dispatched(&mut l, 5, 1);
    assert_eq!(
        got[0].job_id, 2,
        "l'abonné Legacy ne reçoit jamais le job Exact de même id numérique"
    );
    l.set_read_timeout(Some(Duration::from_millis(400)))
        .unwrap();
    assert!(read_frame(&mut l, 1 << 20).is_err());
    let mut s = bound(&server);
    assert_eq!(
        call(
            &mut s,
            &Request::SubscribeExact {
                channel: ex,
                lease_ms: 60_000,
                credits: 1
            }
        ),
        Response::Subscribed
    );
    assert_eq!(
        dispatched(&mut s, 5, 1)[0].job_id,
        1,
        "l'abonné Exact reçoit son job, avec un crédit"
    );
    assert_eq!(
        msg_of(call(
            &mut s,
            &Request::SubscribeExact {
                channel: ex,
                lease_ms: 60_000,
                credits: 1
            }
        ))
        .1,
        "already subscribed"
    );
    server.shutdown();
}
