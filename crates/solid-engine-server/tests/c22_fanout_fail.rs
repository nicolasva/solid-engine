//! C2.2 F1 : fanout avec un shard indisponible (reactor direct mort par panique injectée). Linux, SOLID_ENGINE_REACTORS=1 et SOLID_ENGINE_REACTOR_DIRECT=1.
//! Sortie : `FF <scénario> <clé>=<valeur>`.
#![cfg(target_os = "linux")]
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client as Cli;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::{fault, mailbox_close_counters};
use solid_engine_server::Server;
use std::collections::HashSet;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

type Client = Cli<std::net::TcpStream>;
const SH: usize = 4;
const CAP: usize = 1400;
const BUDGET: usize = CAP - CLAIM_BODY_HEADER_BYTES;

fn cfg(d: &std::path::Path) -> Config {
    std::env::set_var("SOLID_ENGINE_REACTORS", "1");
    std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = SH;
    c.limits.max_payload_bytes = 1100;
    c.limits.claim_response_max_bytes = CAP;
    c.storage.durability = Durability::Balanced;
    c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
    c
}

fn key_for(shard: usize) -> Vec<u8> {
    (0u32..).map(|i| i.to_le_bytes().to_vec()).find(|k| shard_for(1, k, SH) == shard).unwrap()
}

fn push(c: &mut Client, id: u128, shard: usize, len: usize) {
    let r = Request::PushJob(PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 5, delay_ms: 0, partition_key: key_for(shard), payload: vec![9; len] });
    assert!(matches!(c.call(&r).unwrap(), Response::Push(_)));
}

fn cost(j: &[ClaimedJob]) -> usize {
    CLAIM_BODY_HEADER_BYTES + j.iter().map(|x| claimed_job_cost(x.payload.len()).unwrap()).sum::<usize>()
}

fn rig(tag: &str, layout: &[(usize, &[usize])], dead: usize) -> (Server, std::path::PathBuf) {
    let d = std::env::temp_dir().join(format!("c22ff-{tag}-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&d).unwrap();
    let mut wide = cfg(&d);
    wide.limits.max_payload_bytes = 4096;
    wide.limits.claim_response_max_bytes = 8 << 20;
    let s = Server::start(wide).unwrap();
    let mut c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
    let mut id = 1u128;
    for (sh, lens) in layout {
        for l in *lens {
            push(&mut c, id, *sh, *l);
            id += 1;
        }
    }
    s.shutdown();
    let s = Server::start(cfg(&d)).unwrap();
    fault::REACTOR_PANIC_NEEDS_CMD.store(false, SeqCst);
    let before = mailbox_close_counters()[0];
    fault::REACTOR_PANIC_SHARD.store(dead, SeqCst);
    let t = Instant::now();
    while mailbox_close_counters()[0] <= before {
        assert!(t.elapsed() < Duration::from_secs(15), "reactor jamais mort");
        std::thread::sleep(Duration::from_millis(5));
    }
    (s, d)
}

fn show(r: &solid_engine_core::Result<Vec<ClaimedJob>>) -> String {
    match r {
        Ok(j) => format!("ok n={} body={}", j.len(), cost(j)),
        Err(e) => format!("err {:?}", e.code),
    }
}

#[test]
fn ff_dead_shard_scenarios() {
    // FF1 : s0 mort ; s1..s3 sains avec jobs représentables : résultat partiel valide, aucune erreur.
    let (s, _) = rig("a", &[(0, &[10, 10]), (1, &[10, 10, 10]), (2, &[10, 10, 10]), (3, &[10, 10, 10])], 0);
    let r = s.engine().try_claim_fanout(1, 60_000, 8);
    println!("FF FF1 {}", show(&r));
    let j = r.expect("partiel valide attendu");
    assert!(!j.is_empty() && cost(&j) <= CAP);
    let ids: HashSet<_> = j.iter().map(|x| x.job_id).collect();
    assert_eq!(ids.len(), j.len());
    s.shutdown();

    // FF2 : s0 mort ; seul job : 500 o sur s1 (> part locale 349, <= budget total) : réservé, pas de faux PayloadTooLarge.
    let (s, _) = rig("b", &[(0, &[10]), (1, &[500])], 0);
    let r = s.engine().try_claim_fanout(1, 60_000, 8);
    println!("FF FF2 {}", show(&r));
    let j = r.expect("job représentable sur shard sain");
    assert_eq!(j.len(), 1);
    s.shutdown();

    // FF3 : s0 mort ; job intrinsèquement trop gros (3000 o > budget total) sur s1 : jamais Ok(vide) ni réservation.
    let (s, _) = rig("c", &[(0, &[10]), (1, &[3000])], 0);
    let r = s.engine().try_claim_fanout(1, 60_000, 8);
    println!("FF FF3 {}", show(&r));
    assert!(r.is_err(), "erreur technique ou PayloadTooLarge attendue");
    s.shutdown();

    // FF3b : s0 mort, autres shards vides : jamais « file vide » certaine.
    let (s, _) = rig("c2", &[(0, &[10])], 0);
    let r = s.engine().try_claim_fanout(1, 60_000, 8);
    println!("FF FF3b {}", show(&r));
    assert!(r.is_err(), "faux « aucun job » alors qu'un shard est KO");
    s.shutdown();

    // FF4 : s0 mort ; s1 : 1 job de 300, s2 : 1 job de 1001 (coût 1049 > budget résiduel 1048).
    // Repli après réservation effective : budget résiduel seul ; le gros job ne doit pas être réservé.
    let (s, _) = rig("d", &[(0, &[10]), (1, &[300]), (2, &[1001])], 0);
    let e = s.engine();
    let r = e.try_claim_fanout(1, 60_000, 8);
    println!("FF FF4 {}", show(&r));
    let j = r.expect("partiel légitime");
    assert!(cost(&j) <= CAP, "dépassement {}", cost(&j));
    assert!(j.iter().all(|x| x.payload.len() != 1001), "réservation hors budget résiduel");
    s.shutdown();

    // FF4b : même disposition, job de 1000 (coût 1048 == budget résiduel) : réservé, corps exactement au plafond.
    let (s, _) = rig("d2", &[(0, &[10]), (1, &[300]), (2, &[1000])], 0);
    let r = s.engine().try_claim_fanout(1, 60_000, 8);
    println!("FF FF4b {}", show(&r));
    let j = r.expect("ok");
    assert_eq!((j.len(), cost(&j)), (2, CAP));
    s.shutdown();

    // FF5 : s0 mort ; s1 : 1 job de 300 ; s2 : 1 job de 500 : réservés ensemble (348 + 548 <= 1396).
    let (s, _) = rig("e", &[(0, &[10]), (1, &[300]), (2, &[500])], 0);
    let r = s.engine().try_claim_fanout(1, 60_000, 8);
    println!("FF FF5 {}", show(&r));
    let j = r.expect("ok");
    assert!(cost(&j) <= CAP);
    assert_eq!(j.len(), 2);
    s.shutdown();
}
