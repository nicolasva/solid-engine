//! C2.2 B3 : a permanent representability refusal in Dispatch must not produce an unbounded busy loop.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client as Cli;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;

type Client = Cli<std::net::TcpStream>;
const SH: usize = 4;

fn cfg(d: &std::path::Path, max_payload: usize, cap: usize) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = SH;
    c.limits.max_payload_bytes = max_payload;
    c.limits.claim_response_max_bytes = cap;
    c.storage.durability = Durability::Balanced;
    c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
    c
}

fn key_for(shard: usize) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for(1, k, SH) == shard)
        .unwrap()
}

fn push(id: u128, ch: u16, shard: usize, len: usize) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: key_for(shard),
        payload: vec![9; len],
    })
}

fn conn(s: &Server) -> Client {
    Client::connect_tcp(s.tcp_addr().unwrap()).unwrap()
}

#[test]
fn b3_dispatch_refusal_is_bounded() {
    let d = std::env::temp_dir().join(format!("c22b3-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&d).unwrap();
    // Seed: under a wide config.
    let s = Server::start(cfg(&d, 4096, 8 << 20)).unwrap();
    let mut c = conn(&s);
    let mut id = 1u128;
    let p =
        |req: Request, c: &mut Client| assert!(matches!(c.call(&req).unwrap(), Response::Push(_)));
    // Channel 1, shard 0: oversized head followed by 4 small jobs.
    p(push(id, 1, 0, 3000), &mut c);
    for _ in 0..4 {
        id += 1;
        p(push(id, 1, 0, 10), &mut c);
    }
    // Channel 2, shard 1: 5 normal jobs (other queue, other shard).
    for _ in 0..5 {
        id += 1;
        p(push(id, 2, 1, 10), &mut c);
    }
    // Channel 4, shard 2: 3 small, one large, one small (partial frame then refusal).
    for len in [10, 10, 10, 3000, 10] {
        id += 1;
        p(push(id, 4, 2, len), &mut c);
    }
    s.shutdown();

    // Since WD6, a recovered state in which a job exceeds `max_payload_bytes` is rejected at open:
    // the representability refusal in Dispatch can no longer occur at runtime.
    let e = Server::start(cfg(&d, 100, 200))
        .err()
        .expect("ouverture refusée (WD6)");
    assert!(
        e.to_string()
            .contains("recovered state incompatible with the current configuration"),
        "{e}"
    );
}
