//! C2.4-b: `GetCapabilities` (type 18) on the classic connection loop: pure read, after Auth, nothing unimplemented advertised.
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{cap, msg, Capabilities, Request, Response};
use solid_engine_server::Server;

fn start(tweak: impl FnOnce(&mut Config)) -> (Server, String) {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    tweak(&mut cfg);
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    (server, addr)
}

fn caps(c: &mut Client<std::net::TcpStream>) -> Capabilities {
    match c.call(&Request::GetCapabilities).unwrap() {
        Response::Capabilities(c) => c,
        other => panic!("{other:?}"),
    }
}

fn get(c: &Capabilities, id: u16) -> (u8, u64) {
    let e = c
        .entries
        .iter()
        .find(|e| e.id == id)
        .unwrap_or_else(|| panic!("capacité {id} absente"));
    (e.status, e.value)
}

#[test]
fn announces_the_real_limits_and_nothing_unimplemented() {
    let (server, addr) = start(|c| {
        c.limits.max_payload_bytes = 8 << 20;
        c.limits.claim_response_max_bytes = 9 << 20;
    });
    let mut c = Client::connect_tcp(&addr).unwrap();
    let a = caps(&mut c);
    assert_eq!(a.proto_version, 1);
    assert_eq!(get(&a, cap::MAX_PAYLOAD), (cap::STATUS_SUPPORTED, 8 << 20));
    assert_eq!(
        get(&a, cap::MAX_REQUEST_BODY).1,
        (8 << 20) + 4096,
        "borne du corps, pas la constante historique du SDK"
    );
    assert_eq!(get(&a, cap::MAX_RESPONSE_BODY).1, 9 << 20);
    assert_eq!(get(&a, cap::MAX_PUSH_BATCH).1, 256);
    assert_eq!(get(&a, cap::MAX_CLAIM_BATCH).1, 1024);
    assert_eq!(get(&a, cap::MAX_ACK_BATCH).1, 1024);
    assert_eq!(
        get(&a, cap::CHANNEL_IDENTITY_MODES).1,
        0b11,
        "Legacy + Exact (liaison de session obligatoire)"
    );
    assert_eq!(get(&a, cap::EXACT_SESSION_BIND), (cap::STATUS_SUPPORTED, 1));
    assert_eq!(get(&a, cap::ENRICHED_OPS).0, cap::STATUS_UNSUPPORTED);
    assert_eq!(get(&a, cap::DISPATCH).0, cap::STATUS_SUPPORTED);
    server.shutdown();
    // Default configuration: the 4 MiB batch floor applies on this path.
    let (server, addr) = start(|_| {});
    let mut c = Client::connect_tcp(&addr).unwrap();
    assert_eq!(get(&caps(&mut c), cap::MAX_REQUEST_BODY).1, 4 << 20);
    server.shutdown();
}

#[test]
fn is_a_pure_repeatable_read_with_a_stable_instance_token() {
    let (server, addr) = start(|_| {});
    let mut c = Client::connect_tcp(&addr).unwrap();
    let before = c
        .call(&Request::GetQueueStats { channel_id: None })
        .unwrap();
    let a = caps(&mut c);
    let b = caps(&mut c);
    let mut other = Client::connect_tcp(&addr).unwrap();
    let d = caps(&mut other);
    assert_eq!(a, b);
    assert_eq!(
        a.instance, d.instance,
        "même instance, même jeton sur une autre connexion"
    );
    assert_ne!(a.instance, 0);
    assert_eq!(
        c.call(&Request::GetQueueStats { channel_id: None })
            .unwrap(),
        before,
        "aucun effet sur l'état"
    );
    assert_eq!(Request::GetCapabilities.encode_body().len(), 0);
    assert_eq!(Request::GetCapabilities.msg_type(), msg::GET_CAPABILITIES);
    server.shutdown();
}

#[test]
fn requires_authentication_first() {
    let (server, addr) = start(|c| c.server.auth_token = Some("s3cret".into()));
    let mut c = Client::connect_tcp(&addr).unwrap();
    assert!(
        matches!(c.call(&Request::GetCapabilities), Ok(Response::Error(e)) if e.code == ErrorCode::Unauthorized)
    );
    assert!(
        c.call(&Request::Ping).is_err(),
        "connexion fermée, rien n'a fuité"
    );
    let mut c = Client::connect_tcp(&addr).unwrap();
    assert_eq!(c.authenticate(b"s3cret").unwrap(), Response::Authed);
    assert!(matches!(
        c.call(&Request::GetCapabilities).unwrap(),
        Response::Capabilities(_)
    ));
    server.shutdown();
}

#[test]
fn the_17_historical_types_are_unchanged() {
    let names = [
        msg::PING,
        msg::AUTH,
        msg::PUSH_BATCH,
        msg::SUBSCRIBE,
        msg::CREDIT,
        msg::DISPATCH,
    ];
    assert_eq!(names, [1, 11, 17, 14, 15, 16]);
    assert_eq!(msg::GET_CAPABILITIES, 18);
    assert!(
        Request::decode(19, &[]).is_err(),
        "un type encore inconnu reste refusé"
    );
    assert!(
        Request::decode(msg::GET_CAPABILITIES, &[0]).is_err(),
        "un corps non vide est refusé"
    );
    let body = Response::Capabilities(Capabilities {
        proto_version: 1,
        instance: 7,
        entries: vec![],
    })
    .encode_body();
    assert!(Response::decode(
        msg::GET_CAPABILITIES | msg::RESPONSE_BIT,
        &body[..body.len() - 1]
    )
    .is_err());
}
