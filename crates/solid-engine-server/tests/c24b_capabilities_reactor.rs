//! C2.4-b: `GetCapabilities` on the epoll reactor (Linux). Separate file: `SOLID_ENGINE_REACTORS` is read at startup.
#![cfg(target_os = "linux")]
use solid_engine_core::config::Config;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{cap, Request, Response};
use solid_engine_server::Server;

#[test]
fn reactor_path_announces_its_own_limits() {
    std::env::set_var("SOLID_ENGINE_REACTORS", "2");
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.limits.max_payload_bytes = 8 << 20;
    cfg.limits.claim_response_max_bytes = 9 << 20;
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    let mut c = Client::connect_tcp(&addr).unwrap();
    let Response::Capabilities(a) = c.call(&Request::GetCapabilities).unwrap() else {
        panic!()
    };
    let get = |id| {
        a.entries
            .iter()
            .find(|e| e.id == id)
            .map(|e| (e.status, e.value))
            .unwrap()
    };
    assert_eq!(
        get(cap::MAX_REQUEST_BODY).1,
        (8 << 20) + 4096,
        "pas de plancher de 4 Mio sur ce chemin : borne propre au réacteur"
    );
    assert_eq!(
        get(cap::DISPATCH).0,
        cap::STATUS_UNSUPPORTED,
        "le réacteur refuse Subscribe"
    );
    server.shutdown();
}
