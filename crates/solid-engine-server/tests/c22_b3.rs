//! C2.2 B3 : un refus permanent de représentabilité en Dispatch ne doit pas produire de boucle active non bornée.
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
    (0u32..).map(|i| i.to_le_bytes().to_vec()).find(|k| shard_for(1, k, SH) == shard).unwrap()
}

fn push(id: u128, ch: u16, shard: usize, len: usize) -> Request {
    Request::PushJob(PushRequest { job_id: id, channel_id: ch, priority: 0, max_attempts: 5, delay_ms: 0, partition_key: key_for(shard), payload: vec![9; len] })
}

fn conn(s: &Server) -> Client {
    Client::connect_tcp(s.tcp_addr().unwrap()).unwrap()
}

#[test]
fn b3_dispatch_refusal_is_bounded() {
    let d = std::env::temp_dir().join(format!("c22b3-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&d).unwrap();
    // Graine : sous config large.
    let s = Server::start(cfg(&d, 4096, 8 << 20)).unwrap();
    let mut c = conn(&s);
    let mut id = 1u128;
    let p = |req: Request, c: &mut Client| assert!(matches!(c.call(&req).unwrap(), Response::Push(_)));
    // Canal 1, shard 0 : tête trop volumineuse suivie de 4 petits jobs.
    p(push(id, 1, 0, 3000), &mut c);
    for _ in 0..4 {
        id += 1;
        p(push(id, 1, 0, 10), &mut c);
    }
    // Canal 2, shard 1 : 5 jobs normaux (autre file, autre shard).
    for _ in 0..5 {
        id += 1;
        p(push(id, 2, 1, 10), &mut c);
    }
    // Canal 4, shard 2 : 3 petits, un gros, un petit (trame partielle puis refus).
    for len in [10, 10, 10, 3000, 10] {
        id += 1;
        p(push(id, 4, 2, len), &mut c);
    }
    s.shutdown();

    // Depuis WD6, un état récupéré dont un job dépasse `max_payload_bytes` est refusé à l'ouverture :
    // le refus de représentabilité en Dispatch ne peut plus se produire à l'exécution.
    let e = Server::start(cfg(&d, 100, 200)).err().expect("ouverture refusée (WD6)");
    assert!(e.to_string().contains("recovered state incompatible with the current configuration"), "{e}");
}
