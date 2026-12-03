//! C2.2 B2 : qualification des fanouts parallèles (`try_claim_fanout` / HYPER_FANOUT, `try_claim_dispatch_fanout` / CLAIM_FANOUT).
//! Sortie : `FAN <scénario> <clé>=<valeur>`. Appels directs à l'API de l'Engine (les fanouts sont activés par variable d'environnement
//! côté serveur ; ici l'API publique est exercée sans dépendre de l'environnement).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client as Cli;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

type Client = Cli<std::net::TcpStream>;
const SH: usize = 4;

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("c22fan-{tag}-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(d: Option<&Path>, max_payload: usize, cap: usize) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = SH;
    c.limits.max_payload_bytes = max_payload;
    c.limits.claim_response_max_bytes = cap;
    match d {
        Some(d) => {
            c.storage.durability = Durability::Balanced;
            c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
        }
        None => c.storage.durability = Durability::Memory,
    }
    c
}

fn key_for(shard: usize) -> Vec<u8> {
    (0u32..).map(|i| i.to_le_bytes().to_vec()).find(|k| shard_for(1, k, SH) == shard).unwrap()
}

fn push(id: u128, shard: usize, len: usize) -> Request {
    Request::PushJob(PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 5, delay_ms: 0, partition_key: key_for(shard), payload: vec![9; len] })
}

fn conn(s: &Server) -> Client {
    Client::connect_tcp(s.tcp_addr().unwrap()).unwrap()
}

fn stats(c: &mut Client) -> Stats {
    match c.call(&Request::GetQueueStats { channel_id: Some(1) }).unwrap() {
        Response::Stats(s) => s,
        r => panic!("{r:?}"),
    }
}

fn cost(j: &[ClaimedJob]) -> usize {
    CLAIM_BODY_HEADER_BYTES + j.iter().map(|x| claimed_job_cost(x.payload.len()).unwrap()).sum::<usize>()
}

#[test]
fn fan_hyper_claim_fanout() {
    const CAP: usize = 1400; // part locale = 1396 / 4 = 349
    // F1 : un seul job de 500 o (coût 548 > 349 mais <= 1396) : doit être réservé, pas refusé comme « trop gros ».
    let s = Server::start(cfg(None, 600, CAP)).unwrap();
    let e = s.engine().clone();
    let mut c = conn(&s);
    assert!(matches!(c.call(&push(1, 0, 500)).unwrap(), Response::Push(_)));
    let got = e.try_claim_fanout(1, 60_000, 8).expect("budget local insuffisant confondu avec PayloadTooLarge");
    println!("FAN F1 claimed={} cost={}", got.len(), cost(&got));
    assert_eq!(got.len(), 1);
    s.shutdown();

    // F2 : charges mixtes, tous les shards ; conservation, aucun doublon, aucun blocage permanent.
    let s = Server::start(cfg(None, 600, CAP)).unwrap();
    let e = s.engine().clone();
    let mut c = conn(&s);
    let mut id = 1u128;
    let mut total = 0;
    for sh in 0..SH {
        for k in 0..12 {
            let len = [10, 500, 120, 300][(k + sh) % 4];
            assert!(matches!(c.call(&push(id, sh, len)).unwrap(), Response::Push(_)));
            id += 1;
            total += 1;
        }
    }
    let (mut seen, mut rounds, mut maxc, mut parts) = (HashSet::new(), 0, 0, 0);
    loop {
        let got = e.try_claim_fanout(1, 60_000, 40).unwrap();
        if got.is_empty() {
            break;
        }
        rounds += 1;
        let c = cost(&got);
        maxc = maxc.max(c);
        assert!(c <= CAP, "réponse de {c} octets > {CAP}");
        if got.len() < 40 {
            parts += 1;
        }
        for j in got {
            assert!(seen.insert(j.job_id), "doublon {}", j.job_id);
        }
        assert!(rounds < 1000, "boucle");
    }
    println!("FAN F2 jobs={total} claimed={} rounds={rounds} partial_rounds={parts} max_body={maxc} cap={CAP}", seen.len());
    assert_eq!(seen.len(), total, "un job est resté bloqué");
    s.shutdown();

    // F3 : concurrence (8 threads), mêmes invariants.
    let s = Server::start(cfg(None, 600, CAP)).unwrap();
    let e = s.engine().clone();
    let mut c = conn(&s);
    let mut id = 1u128;
    for sh in 0..SH {
        for k in 0..60 {
            assert!(matches!(c.call(&push(id, sh, [10, 500, 120, 300][(k + sh) % 4])).unwrap(), Response::Push(_)));
            id += 1;
        }
    }
    let hs: Vec<_> = (0..8)
        .map(|_| {
            let e = e.clone();
            std::thread::spawn(move || {
                let mut mine = vec![];
                loop {
                    let got = e.try_claim_fanout(1, 60_000, 40).unwrap();
                    if got.is_empty() {
                        break;
                    }
                    assert!(cost(&got) <= CAP);
                    mine.extend(got.into_iter().map(|j| j.job_id));
                }
                mine
            })
        })
        .collect();
    let all: Vec<u128> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let uniq: HashSet<_> = all.iter().collect();
    println!("FAN F3 claimed={} unique={}", all.len(), uniq.len());
    assert_eq!((all.len(), uniq.len()), (240, 240));
    s.shutdown();

    // F4 : shards vides, aucune réservation.
    let s = Server::start(cfg(None, 600, CAP)).unwrap();
    assert!(s.engine().try_claim_fanout(1, 60_000, 8).unwrap().is_empty());
    s.shutdown();

    // F5 : job intrinsèquement trop gros (config rétrécie après coup) : PayloadTooLarge, aucun effet, puis progression une fois élargi.
    let d = dir("f5");
    let s = Server::start(cfg(Some(&d), 4096, 8 << 20)).unwrap();
    let mut c = conn(&s);
    assert!(matches!(c.call(&push(1, 0, 3000)).unwrap(), Response::Push(_)));
    s.shutdown();
    let s = Server::start(cfg(Some(&d), 100, 200)).unwrap();
    let mut c = conn(&s);
    let before = stats(&mut c);
    let err = s.engine().try_claim_fanout(1, 60_000, 8).unwrap_err();
    let after = stats(&mut c);
    println!("FAN F5 err={:?} before={:?} after={:?}", err.code, (before.ready, before.claimed, before.claims), (after.ready, after.claimed, after.claims));
    assert_eq!(err.code, ErrorCode::PayloadTooLarge);
    assert_eq!((after.ready, after.claimed, after.claims), (before.ready, 0, 0));
    s.shutdown();
}

#[test]
fn fan_dispatch_fanout() {
    const CAP: usize = 700;
    let s = Server::start(cfg(None, 600, CAP)).unwrap();
    let e = s.engine().clone();
    let mut c = conn(&s);
    let mut id = 1u128;
    for sh in 0..SH {
        for _ in 0..6 {
            assert!(matches!(c.call(&push(id, sh, 300)).unwrap(), Response::Push(_)));
            id += 1;
        }
    }
    let (mut n, mut maxlen) = (0usize, 0usize);
    loop {
        let bodies = e.try_claim_dispatch_fanout(1, 60_000, 16).unwrap();
        if bodies.is_empty() {
            break;
        }
        for b in &bodies {
            maxlen = maxlen.max(b.len());
            assert!(b.len() <= CAP, "trame Dispatch de {} octets > {CAP}", b.len());
            n += b.count();
        }
    }
    println!("FAN D1 dispatched={n} max_frame={maxlen} cap={CAP}");
    assert_eq!(n, 24);
    s.shutdown();

    // D2 : tête trop volumineuse (intrinsèque) : refus sans réservation.
    let d = dir("d2");
    let s = Server::start(cfg(Some(&d), 4096, 8 << 20)).unwrap();
    let mut c = conn(&s);
    assert!(matches!(c.call(&push(1, 0, 3000)).unwrap(), Response::Push(_)));
    s.shutdown();
    let s = Server::start(cfg(Some(&d), 100, 200)).unwrap();
    let mut c = conn(&s);
    let r = s.engine().try_claim_dispatch_fanout(1, 60_000, 16);
    let st = stats(&mut c);
    println!("FAN D2 result_is_err={} state={:?}", r.is_err(), (st.ready, st.claimed, st.claims));
    assert_eq!((st.ready, st.claimed, st.claims), (1, 0, 0));
    s.shutdown();
}

/// F2 : point d'entrée public `claim_stream` avec SOLID_ENGINE_HYPER_FANOUT (variable lue à chaque appel) : même borne.
#[test]
fn fan_claim_stream_hyper_entry_point() {
    const CAP: usize = 1400;
    std::env::set_var("SOLID_ENGINE_HYPER_FANOUT", "1");
    let s = Server::start(cfg(None, 600, CAP)).unwrap();
    let e = s.engine().clone();
    let mut c = conn(&s);
    let mut id = 1u128;
    for sh in 0..SH {
        for k in 0..10 {
            assert!(matches!(c.call(&push(id, sh, [10, 500, 120, 300][(k + sh) % 4])).unwrap(), Response::Push(_)));
            id += 1;
        }
    }
    let (mut n, mut maxc) = (0, 0);
    loop {
        let got = e.claim_stream(1, 60_000, 40, 50).unwrap();
        if got.is_empty() {
            break;
        }
        maxc = maxc.max(cost(&got));
        assert!(cost(&got) <= CAP);
        n += got.len();
    }
    std::env::remove_var("SOLID_ENGINE_HYPER_FANOUT");
    println!("FAN S1 claimed={n} max_body={maxc} cap={CAP}");
    assert_eq!(n, 40);
    s.shutdown();
}
