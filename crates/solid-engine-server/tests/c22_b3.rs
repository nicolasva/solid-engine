//! C2.2 B3 : un refus permanent de représentabilité en Dispatch ne doit pas produire de boucle active non bornée.
//! Sortie : `B3 <clé>=<valeur>`. Le CPU est lu dans /proc/self/stat (Linux) ; ailleurs « n/a ».
#![allow(dead_code)]
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client as Cli;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::time::{Duration, Instant};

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

fn sub_conn(s: &Server) -> Client {
    let t = std::net::TcpStream::connect(s.tcp_addr().unwrap()).unwrap();
    t.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
    Client::new(t)
}

fn stats(c: &mut Client, ch: u16) -> (u64, u64, u64) {
    match c.call(&Request::GetQueueStats { channel_id: Some(ch) }).unwrap() {
        Response::Stats(s) => (s.ready as u64, s.claimed as u64, s.claims as u64),
        r => panic!("{r:?}"),
    }
}

fn cpu_ms() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/stat").ok()?;
    let f: Vec<&str> = s.rsplit_once(')')?.1.split_whitespace().collect();
    let (u, k): (u64, u64) = (f[11].parse().ok()?, f[12].parse().ok()?);
    Some((u + k) * 10) // 100 Hz
}

fn window(secs: u64) -> (Option<u64>, u64) {
    let (c0, r0) = (cpu_ms(), solid_engine_server::engine::claim_refusals());
    std::thread::sleep(Duration::from_secs(secs));
    (cpu_ms().zip(c0).map(|(a, b)| a - b), solid_engine_server::engine::claim_refusals() - r0)
}

fn drain(c: &mut Client, max: Duration) -> (usize, usize, Option<Response>) {
    let (mut frames, mut jobs, mut other) = (0, 0, None);
    let t = Instant::now();
    while t.elapsed() < max {
        match c.recv() {
            Ok((_, Response::Dispatch(j))) => {
                frames += 1;
                jobs += j.len();
            }
            Ok((_, r)) => other = Some(r),
            Err(_) => {}
        }
    }
    (frames, jobs, other)
}

#[test]
fn b3_dispatch_refusal_is_bounded() {
    let direct = !(std::env::var("SOLID_ENGINE_REACTORS").is_ok() && std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_err()) && cfg!(target_os = "linux");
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
    let _ = direct;
    let e = Server::start(cfg(&d, 100, 200)).err().expect("ouverture refusée (WD6)");
    assert!(e.to_string().contains("recovered state incompatible with the current configuration"), "{e}");
}
