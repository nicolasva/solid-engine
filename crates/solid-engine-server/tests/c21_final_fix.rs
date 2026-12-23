//! C2.1 final fixes: ENGINE_GEN (matrix, publication interruptions, multishard migration), non-operational
//! `recover_shard`. Facts printed as `C21F <witness> <key>=<value>`. Feature `snapshot-fault-injection`.

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MIGRATE: &str = "SOLID_ENGINE_INCARNATION_MIGRATE";

fn out(w: &str, k: &str, v: impl std::fmt::Debug) {
    println!("C21F {w} {k}={v:?}");
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("c21f-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn data(d: &Path) -> PathBuf {
    d.join("data")
}

fn cfg(d: &Path, shards: usize) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = shards;
    c.storage.durability = Durability::Balanced;
    c.storage.data_dir = Some(data(d).to_string_lossy().into());
    c
}

fn start(d: &Path, shards: usize) -> std::result::Result<Server, String> {
    Server::start(cfg(d, shards)).map_err(|e| e.to_string())
}

fn inc_path(d: &Path, s: usize) -> PathBuf {
    data(d).join(format!("shard-{s}")).join("INCARNATION")
}

fn gen_path(d: &Path) -> PathBuf {
    data(d).join("ENGINE_GEN")
}

fn read_inc(d: &Path, s: usize) -> Option<u32> {
    solid_engine_storage::incarnation::decode(s as u16, &std::fs::read(inc_path(d, s)).ok()?).ok()
}

fn gen_valid(d: &Path, shards: usize) -> bool {
    std::fs::read(gen_path(d))
        .is_ok_and(|b| solid_engine_storage::engine_gen::decode(shards as u32, &b).is_ok())
}

fn pr(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    }
}

/// Initializes a directory (startup + 1 explicit push per shard + clean shutdown).
fn make(d: &Path, shards: usize) {
    let s = start(d, shards).unwrap();
    let mut c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
    for i in 1..=(shards as u128 * 4) {
        match c.call(&Request::PushJob(pr(i))).unwrap() {
            Response::Push(_) => {}
            r => panic!("{r:?}"),
        }
    }
    drop(c);
    s.shutdown();
}

fn refused(r: std::result::Result<Server, String>, what: &str) -> String {
    match r {
        Err(e) => {
            out(what, "refus", e.chars().take(120).collect::<String>());
            e
        }
        Ok(s) => {
            s.shutdown();
            panic!("{what}: ouverture acceptée à tort");
        }
    }
}

#[test]
fn c21f_engine_gen_matrix() {
    std::env::remove_var(MIGRATE);
    std::env::remove_var("SOLID_ENGINE_TEST_GEN_FAULT");

    // (1) first init then normal reopen
    let d = dir("m1");
    make(&d, 1);
    assert!(
        gen_valid(&d, 1) && read_inc(&d, 0) == Some(1),
        "première init : ENGINE_GEN valide, INCARNATION=1"
    );
    start(&d, 1).unwrap().shutdown();
    assert_eq!(read_inc(&d, 0), Some(2), "réouverture normale");
    assert!(gen_valid(&d, 1));

    // (2) ENGINE_GEN present, INCARNATION absent: refusal, even with MIGRATE=1, nothing recreated
    std::fs::remove_file(inc_path(&d, 0)).unwrap();
    refused(start(&d, 1), "m2.sans_env");
    std::env::set_var(MIGRATE, "1");
    refused(start(&d, 1), "m2.MIGRATE=1");
    std::env::remove_var(MIGRATE);
    assert!(
        !inc_path(&d, 0).exists(),
        "aucune réinitialisation silencieuse"
    );
    assert!(gen_valid(&d, 1), "ENGINE_GEN conservé");

    // (3) ENGINE_GEN corrupted: refusal (even with MIGRATE=1), bytes preserved
    let d = dir("m3");
    make(&d, 1);
    let mut b = std::fs::read(gen_path(&d)).unwrap();
    b[17] ^= 0xFF;
    std::fs::write(gen_path(&d), &b).unwrap();
    refused(start(&d, 1), "m3.sans_env");
    std::env::set_var(MIGRATE, "1");
    refused(start(&d, 1), "m3.MIGRATE=1");
    std::env::remove_var(MIGRATE);
    assert_eq!(std::fs::read(gen_path(&d)).unwrap(), b, "octets conservés");
    assert_eq!(read_inc(&d, 0), Some(1));

    // (4) ENGINE_GEN absent, all INCARNATION present: refusal by default, finalization with MIGRATE=1 without decrease
    let d = dir("m4");
    make(&d, 3);
    std::fs::remove_file(gen_path(&d)).unwrap();
    let before: Vec<_> = (0..3).map(|s| read_inc(&d, s).unwrap()).collect();
    refused(start(&d, 3), "m4.sans_env");
    assert!(!gen_path(&d).exists(), "refus sans écriture");
    std::env::set_var(MIGRATE, "1");
    start(&d, 3).unwrap().shutdown();
    std::env::remove_var(MIGRATE);
    let after: Vec<_> = (0..3).map(|s| read_inc(&d, s).unwrap()).collect();
    out("m4", "inc(avant, après)", (&before, &after));
    assert!(gen_valid(&d, 3));
    assert!(
        before.iter().zip(&after).all(|(b, a)| a > b),
        "incarnations jamais diminuées ni réinitialisées"
    );

    // (5) partial multishard migration: ENGINE_GEN absent, one INCARNATION missing
    let d = dir("m5");
    make(&d, 3);
    std::fs::remove_file(gen_path(&d)).unwrap();
    std::fs::remove_file(inc_path(&d, 1)).unwrap();
    let before: Vec<_> = [0usize, 2]
        .iter()
        .map(|s| read_inc(&d, *s).unwrap())
        .collect();
    refused(start(&d, 3), "m5.sans_env");
    assert!(
        !gen_path(&d).exists() && !inc_path(&d, 1).exists(),
        "refus sans écriture"
    );
    std::env::set_var(MIGRATE, "1");
    let r = start(&d, 3);
    std::env::remove_var(MIGRATE);
    // shard 1 has a non-empty state with no visible token, possibly incarnation-1 tokens: refusal or migration
    // G3 (D1345/D1367): MIGRATE=1 no longer bypasses the INCARNATION refusal of a historical shard: refusal expected, nothing recreated.
    match r {
        Ok(s) => {
            s.shutdown();
            panic!("G3 : migration d'un shard historique sans INCARNATION acceptée via MIGRATE=1");
        }
        Err(e) => {
            out(
                "m5",
                "reprise",
                format!("refus {}", e.chars().take(100).collect::<String>()),
            );
            assert!(!gen_path(&d).exists(), "pas d'ENGINE_GEN après un refus");
            assert!(
                !inc_path(&d, 1).exists(),
                "INCARNATION du shard 1 non fabriqué"
            );
            let after: Vec<_> = [0usize, 2]
                .iter()
                .map(|s| read_inc(&d, *s).unwrap())
                .collect();
            assert!(
                before.iter().zip(&after).all(|(b, a)| a >= b),
                "présents jamais diminués"
            );
        }
    }

    // (6) ENGINE_GEN absent + one corrupted INCARNATION: refusal even with MIGRATE=1
    let d = dir("m6");
    make(&d, 3);
    std::fs::remove_file(gen_path(&d)).unwrap();
    let mut b = std::fs::read(inc_path(&d, 2)).unwrap();
    b[17] ^= 0xFF;
    std::fs::write(inc_path(&d, 2), &b).unwrap();
    std::env::set_var(MIGRATE, "1");
    refused(start(&d, 3), "m6.MIGRATE=1");
    std::env::remove_var(MIGRATE);
    assert_eq!(std::fs::read(inc_path(&d, 2)).unwrap(), b);
    assert!(!gen_path(&d).exists());

    // (7) historical migration: no marker, non-empty state
    let d = dir("m7");
    make(&d, 1);
    std::fs::remove_file(gen_path(&d)).unwrap();
    std::fs::remove_file(inc_path(&d, 0)).unwrap();
    refused(start(&d, 1), "m7.sans_env");
    std::env::set_var(MIGRATE, "1");
    let r = start(&d, 1);
    std::env::remove_var(MIGRATE);
    out(
        "m7",
        "MIGRATE=1",
        r.as_ref()
            .map(|_| "accepté")
            .map_err(|e| e.chars().take(80).collect::<String>()),
    );
    if let Ok(s) = r {
        s.shutdown();
        assert!(
            gen_valid(&d, 1) && read_inc(&d, 0).is_some(),
            "ENGINE_GEN publié avec la migration"
        );
        // reusing the setting: no destructive effect
        std::env::set_var(MIGRATE, "1");
        std::fs::remove_file(inc_path(&d, 0)).unwrap();
        refused(start(&d, 1), "m7.reutilisation");
        std::env::remove_var(MIGRATE);
    }
}

/// Publication sync failure (in-process): no server, no admission.
#[test]
fn c21f_engine_gen_sync_failure_closes_before_admission() {
    std::env::remove_var(MIGRATE);
    for point in ["write", "sync_file", "rename", "sync_dir"] {
        let d = dir(&format!("sf-{point}"));
        std::env::set_var("SOLID_ENGINE_TEST_GEN_FAULT", format!("{point}:err"));
        let r = start(&d, 1);
        std::env::remove_var("SOLID_ENGINE_TEST_GEN_FAULT");
        let e = refused(r, &format!("sf.{point}"));
        assert!(e.contains("injected ENGINE_GEN fault"), "{e}");
        out(
            &format!("sf.{point}"),
            "(gen_file, inc)",
            (gen_path(&d).exists(), read_inc(&d, 0)),
        );
        // resume: without MIGRATE, valid INCARNATION + ENGINE_GEN absent => refusal; if the rename took place, valid ENGINE_GEN => open
        let r2 = start(&d, 1);
        match (point, r2) {
            ("write" | "sync_file" | "rename", Ok(s)) => {
                s.shutdown();
                panic!("{point}: ENGINE_GEN absent + INCARNATION présent doit être refusé sans MIGRATE");
            }
            ("write" | "sync_file" | "rename", Err(_)) => {}
            (_, Ok(s)) => s.shutdown(),
            (_, Err(e)) => panic!("{point}: {e}"),
        }
    }
}

fn spawn(d: &Path, shards: usize, port: u16, envs: &[(&str, &str)]) -> std::process::Child {
    let toml = format!(
        "[server]\ntcp_addr = \"127.0.0.1:{port}\"\n[engine]\nshards = {shards}\n[storage]\ndurability = \"balanced\"\ndata_dir = \"{}\"\nsync_interval_ms = 10\n",
        data(d).display()
    );
    let f = d.join("cfg.toml");
    std::fs::write(&f, toml).unwrap();
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
    cmd.args(["--config", f.to_str().unwrap()]).stderr(
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(d.join("stderr.log"))
            .unwrap(),
    );
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.spawn().unwrap()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Waits for the process to exit; false if it is listening (the process is then killed).
fn exits_without_listening(mut ch: std::process::Child, port: u16) -> bool {
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(15) {
        if ch.try_wait().unwrap().is_some() {
            return true;
        }
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            let _ = ch.kill();
            let _ = ch.wait();
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let _ = ch.kill();
    let _ = ch.wait();
    false
}

/// Crash during the publication of ENGINE_GEN at first initialization: never listening before the end,
/// then conservative and explicit behavior.
#[test]
fn c21f_engine_gen_crash_during_first_init() {
    std::env::remove_var(MIGRATE);
    for point in ["write", "sync_file", "rename", "sync_dir", "after_sync_dir"] {
        let d = dir(&format!("cr-{point}"));
        std::fs::create_dir_all(data(&d)).unwrap();
        let port = free_port();
        let ch = spawn(
            &d,
            2,
            port,
            &[("SOLID_ENGINE_TEST_GEN_FAULT", &format!("{point}:crash"))],
        );
        assert!(
            exits_without_listening(ch, port),
            "{point}: crash attendu avant toute écoute"
        );
        let incs: Vec<_> = (0..2).map(|s| read_inc(&d, s)).collect();
        out(
            &format!("cr.{point}"),
            "(INCARNATION, ENGINE_GEN_valide)",
            (&incs, gen_valid(&d, 2)),
        );
        assert!(
            incs.iter().all(|i| *i == Some(1)),
            "INCARNATION publiés avant ENGINE_GEN"
        );
        // resume without setting
        let plain = start(&d, 2);
        let reopened = plain.is_ok();
        out(
            &format!("cr.{point}"),
            "reprise_sans_MIGRATE",
            if reopened {
                "ouvert".into()
            } else {
                plain
                    .as_ref()
                    .err()
                    .cloned()
                    .unwrap_or_default()
                    .chars()
                    .take(90)
                    .collect::<String>()
            },
        );
        if let Ok(s) = plain {
            s.shutdown();
            assert!(gen_valid(&d, 2));
            assert!(
                matches!(point, "sync_dir" | "after_sync_dir"),
                "{point}: ouverture sans reprise manuelle uniquement si ENGINE_GEN est déjà publié"
            );
        } else {
            assert!(matches!(point, "write" | "sync_file" | "rename"), "{point}");
            assert!(!gen_valid(&d, 2));
            // explicit manual resume: success, no incarnation decreased
            let before: Vec<_> = (0..2).map(|s| read_inc(&d, s).unwrap()).collect();
            std::env::set_var(MIGRATE, "1");
            let r = start(&d, 2);
            std::env::remove_var(MIGRATE);
            r.unwrap().shutdown();
            assert!(gen_valid(&d, 2));
            let after: Vec<_> = (0..2).map(|s| read_inc(&d, s).unwrap()).collect();
            assert!(before.iter().zip(&after).all(|(b, a)| a > b));
        }
    }
}

/// Crash during the establishment of INCARNATIONs (first multishard init): partial state handled conservatively.
#[test]
fn c21f_crash_during_incarnation_publication_multishard() {
    std::env::remove_var(MIGRATE);
    for point in ["rename", "sync_dir"] {
        let d = dir(&format!("ci-{point}"));
        std::fs::create_dir_all(data(&d)).unwrap();
        let port = free_port();
        let ch = spawn(
            &d,
            3,
            port,
            &[("SOLID_ENGINE_TEST_INC_FAULT", &format!("{point}:crash"))],
        );
        assert!(
            exits_without_listening(ch, port),
            "{point}: crash attendu avant toute écoute"
        );
        let present = (0..3).filter(|s| read_inc(&d, *s).is_some()).count();
        out(&format!("ci.{point}"), "INCARNATION_presents", present);
        assert!(
            !gen_path(&d).exists(),
            "ENGINE_GEN jamais publié avant les INCARNATION"
        );
        let plain = start(&d, 3);
        match (present, plain) {
            (0, Ok(s)) => s.shutdown(),
            (0, Err(e)) => panic!("aucun INCARNATION : première init attendue ({e})"),
            (_, Ok(s)) => {
                s.shutdown();
                panic!("état partiel accepté sans reprise manuelle");
            }
            (_, Err(_)) => {
                std::env::set_var(MIGRATE, "1");
                let r = start(&d, 3);
                std::env::remove_var(MIGRATE);
                r.unwrap().shutdown();
                assert!(gen_valid(&d, 3));
            }
        }
    }
}

/// Public `recover_shard`: rebuilt state non-operational (incarnation-0 witness replayed); legitimate explicit transition.
#[test]
fn c21f_recover_shard_is_not_operational_until_incarnation_set() {
    let d = dir("rs");
    let (mut shard, mut wal) =
        solid_engine_storage::recover_shard(&d, 0, Arc::new(Config::default())).unwrap();
    assert_eq!(shard.incarnation(), 0);
    // pure reconstruction and pushes allowed
    shard.push(pr(7), now_ms()).unwrap();
    let log_before = shard.take_log();
    wal.append(&log_before).unwrap();
    let probe = Reservation {
        job_id: 7,
        reservation_id: 1,
        fencing_token: 1,
    };
    let refus = |e: EngineError| (e.code, e.message.to_string());
    let c = shard.claim(1, 60_000, now_ms()).map(|_| ()).unwrap_err();
    assert_eq!(
        refus(c),
        (ErrorCode::Internal, "shard_not_operational".into())
    );
    assert!(shard.ack(probe, now_ms()).is_err());
    assert!(shard.nack(probe, NackKind::Fail, now_ms()).is_err());
    assert!(shard.extend_lease(probe, 1000, now_ms()).is_err());
    assert!(
        shard.take_log().is_empty(),
        "aucun enregistrement WAL pour une opération refusée"
    );
    let stats = shard.stats(None, now_ms());
    out("rs", "claims_apres_refus", stats.claims);
    assert_eq!(stats.claims, 0);
    assert!(!d.join("INCARNATION").exists());
    // explicit transition: legitimate current reservation
    shard.set_incarnation(1);
    let t = shard
        .claim(1, 60_000, now_ms())
        .unwrap()
        .expect("claim après admission");
    assert_eq!(t.fencing_token >> 32, 1);
    shard
        .ack(
            Reservation {
                job_id: t.job_id,
                reservation_id: t.reservation_id,
                fencing_token: t.fencing_token,
            },
            now_ms(),
        )
        .unwrap();
}

/// multishard generate_id via TCP (local or remote direct path depending on the mode): concurrent
/// automatic identifiers, never a duplicate, all distinct, PushBatch included.
#[test]
fn c21f_auto_ids_multishard_tcp() {
    let d = dir("automs");
    let s = Server::start(cfg(&d, 4)).unwrap();
    let addr = s.tcp_addr().unwrap();
    let hs: Vec<_> = (0..4)
        .map(|_| {
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                let mk = || PushRequest {
                    job_id: 0,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 3,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: vec![1],
                };
                let mut ids = Vec::new();
                for _ in 0..500 {
                    match c.call(&Request::PushJob(mk())).unwrap() {
                        Response::Push(o) => {
                            assert!(!o.duplicate);
                            ids.push(o.job_id);
                        }
                        r => panic!("{r:?}"),
                    }
                }
                match c
                    .call(&Request::PushBatch((0..100).map(|_| mk()).collect()))
                    .unwrap()
                {
                    Response::PushBatch(rs) => {
                        for r in rs {
                            let o = r.unwrap();
                            assert!(!o.duplicate);
                            ids.push(o.job_id);
                        }
                    }
                    r => panic!("{r:?}"),
                }
                ids
            })
        })
        .collect();
    let mut all = std::collections::HashSet::new();
    for h in hs {
        for id in h.join().unwrap() {
            assert!(all.insert(id), "identifiant en double");
        }
    }
    out("AUTOMS", "ids_distincts", all.len());
    assert_eq!(all.len(), 2400);
    s.shutdown();
}
