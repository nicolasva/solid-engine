//! C2.2 B3 : un refus permanent de représentabilité en Dispatch ne doit pas produire de boucle active non bornée.
//! Sortie : `B3 <clé>=<valeur>`. Le CPU est lu dans /proc/self/stat (Linux) ; ailleurs « n/a ».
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
    let mut p = |req: Request, c: &mut Client| assert!(matches!(c.call(&req).unwrap(), Response::Push(_)));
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

    let s = Server::start(cfg(&d, 100, 200)).unwrap();
    let mut obs = conn(&s);
    let idle = window(3);
    println!("B3 idle cpu_ms={:?} refusals={}", idle.0, idle.1);

    // Témoin : abonnement avec crédit sur un canal vide (coût de base du réacteur avec abonné affamé).
    let mut empty = sub_conn(&s);
    empty.send(&Request::Subscribe { channel_id: 3, lease_ms: 60_000, credits: 5 }).unwrap();
    let base = window(3);
    println!("B3 empty_channel_sub cpu_ms={:?} refusals={}", base.0, base.1);

    // Refus permanent : tête de canal 1 trop volumineuse, crédit 5.
    let before = stats(&mut obs, 1);
    let mut blocked = sub_conn(&s);
    blocked.send(&Request::Subscribe { channel_id: 1, lease_ms: 60_000, credits: 5 }).unwrap();
    let (frames0, jobs0, other0) = drain(&mut blocked, Duration::from_millis(500));
    let w = window(5);
    let after = stats(&mut obs, 1);
    println!("B3 blocked_head direct={direct} cpu_ms={:?} refusals_in_5s={} frames={frames0} jobs={jobs0} first_other={other0:?} state_before={before:?} state_after={after:?}", w.0, w.1);
    assert_eq!((after.0, after.1, after.2), (before.0, 0, 0), "réservation ou Claim attribuable au refus");
    assert_eq!(jobs0, 0);

    // Autre file et autre shard : progression pendant le refus.
    let mut other = sub_conn(&s);
    other.send(&Request::Subscribe { channel_id: 2, lease_ms: 60_000, credits: 5 }).unwrap();
    let (_, got2, o2) = drain(&mut other, Duration::from_secs(2));
    println!("B3 other_queue_progress jobs={got2} extra={o2:?}");
    if direct {
        assert_eq!(got2, 5, "la file du shard 1 doit progresser");
    }

    // Trame partielle : 3 petits servis, puis refus sur le gros ; le petit derrière le gros reste en attente.
    let mut part = sub_conn(&s);
    part.send(&Request::Subscribe { channel_id: 4, lease_ms: 60_000, credits: 5 }).unwrap();
    let (fr, jb, ot) = drain(&mut part, Duration::from_secs(2));
    let sp = stats(&mut obs, 4);
    println!("B3 partial_frame frames={fr} jobs={jb} extra={ot:?} state(ready,claimed,claims)={sp:?}");
    if direct {
        assert_eq!(jb, 3);
        assert_eq!((sp.0, sp.1), (2, 3));
    }
    let w2 = window(3);
    let sp2 = stats(&mut obs, 4);
    println!("B3 partial_after cpu_ms={:?} refusals_in_3s={} state={sp2:?}", w2.0, w2.1);
    assert_eq!(sp2, sp, "aucune réservation répétée après le refus");
    s.shutdown();
}
