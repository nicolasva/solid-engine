//! C2.2 F3: ClaimNextJob on the largest recoverable payload (unbudgeted: bounded by construction).
//! Output: `CN <key>=<value>`. Memory: zero disk volume.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client as Cli;
use solid_engine_protocol::{msg, Request, Response};
use solid_engine_server::Server;

type Client = Cli<std::net::TcpStream>;
const CLIENT_LIMIT: usize = 64 << 20; // MAX_RESPONSE_BYTES of the Rust client (frame body)

fn cfg(max_payload: usize, cap: usize) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = 2;
    c.limits.max_payload_bytes = max_payload;
    c.limits.claim_response_max_bytes = cap;
    c.storage.durability = Durability::Memory;
    c
}

#[test]
fn claim_next_job_largest_recoverable_payload() {
    let max_cap = 32usize << 20;
    let max_payload = max_cap - CLAIM_BODY_HEADER_BYTES - CLAIMED_JOB_FIXED_BYTES; // largest payload accepted by validation
                                                                                   // The per-connection output budget must cover the Claim ceiling (32 MiB) + frame margin.
    std::env::set_var("SOLID_ENGINE_OUT_BYTES", (max_cap + (1 << 20)).to_string());
    // One byte more: configuration refused at startup.
    assert!(
        Server::start(cfg(max_payload + 1, max_cap)).is_err(),
        "validation : max_payload + 53 > 32 MiB accepté"
    );
    assert!(
        Server::start(cfg(max_payload, max_cap + 1)).is_err(),
        "plafond > 32 MiB accepté"
    );
    let s = Server::start(cfg(max_payload, max_cap)).unwrap();
    let mut c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
    let r = Request::PushJob(PushRequest {
        job_id: 1,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![1],
        payload: vec![7; max_payload],
    });
    assert!(matches!(c.call(&r).unwrap(), Response::Push(_)));
    // One byte more on push: refused.
    let r2 = Request::PushJob(PushRequest {
        job_id: 2,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![1],
        payload: vec![7; max_payload + 1],
    });
    println!(
        "CN push_plus_un={:?}",
        c.call(&r2)
            .map(|x| format!("{x:?}").chars().take(60).collect::<String>())
            .map_err(|e| e.to_string())
    );
    let got = c
        .call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 0,
        })
        .expect("le client Rust doit recevoir la réponse");
    let Response::Claim(Some(j)) = got else {
        panic!("job attendu")
    };
    assert_eq!(j.payload.len(), max_payload);
    let body = Response::Claim(Some(j))
        .to_frame(msg::CLAIM_NEXT_JOB, 1)
        .body
        .len();
    let expected = 1 + CLAIMED_JOB_FIXED_BYTES + max_payload;
    println!("CN max_payload={max_payload} body={body} expected={expected} client_limit={CLIENT_LIMIT} marge={}", CLIENT_LIMIT - body);
    assert_eq!(body, expected);
    assert!(body <= max_cap && body <= CLIENT_LIMIT);
    // Same job via ClaimBatch (budgeted): body = 4 + 48 + payload <= ceiling.
    let r3 = Request::PushJob(PushRequest {
        job_id: 3,
        channel_id: 2,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![1],
        payload: vec![7; max_payload],
    });
    assert!(matches!(c.call(&r3).unwrap(), Response::Push(_)));
    let b = c
        .call(&Request::ClaimBatch {
            channel_id: 2,
            lease_ms: 60_000,
            max: 4,
            wait_ms: 0,
        })
        .unwrap();
    let Response::ClaimBatch(v) = b else { panic!() };
    let bb = Response::ClaimBatch(v)
        .to_frame(msg::CLAIM_BATCH, 1)
        .body
        .len();
    println!("CN batch_body={bb} plafond={max_cap}");
    assert_eq!(bb, max_cap);
    s.shutdown();
}
