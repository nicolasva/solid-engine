//! C2.1 final addendum: ordering oracle (A), Q-C10 torn tail (D), INCARNATION migration (B), `recover_shard` (C).
//! Facts printed as `C21X <witness> <key>=<value>`. Feature `snapshot-fault-injection`. No modification of `src/`.

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

type C = Client<TcpStream>;

fn out(w: &str, k: &str, v: impl std::fmt::Debug) {
    println!("C21X {w} {k}={v:?}");
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("c21x-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(d: &Path, mode: Durability, retention_ms: Option<u64>) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = 1;
    c.storage.durability = mode;
    c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
    if let Some(r) = retention_ms {
        c.jobs.completed_retention_ms = r;
    }
    c
}

fn conn(s: &Server) -> C {
    Client::connect_tcp(s.tcp_addr().unwrap()).unwrap()
}

fn pr(id: u128, payload: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: vec![],
        payload: payload.to_vec(),
    }
}

fn push(c: &mut C, p: PushRequest) -> PushOutcome {
    match c.call(&Request::PushJob(p)).unwrap() {
        Response::Push(o) => o,
        r => panic!("{r:?}"),
    }
}

fn claim(c: &mut C) -> Option<ClaimedJob> {
    match c
        .call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::Claim(j) => j,
        r => panic!("{r:?}"),
    }
}

fn res(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

fn ack(c: &mut C, j: &ClaimedJob) -> String {
    match c.call(&Request::AckJob(res(j))).unwrap() {
        Response::Error(e) => format!("{:?}", e.code),
        Response::Ack => "OK".into(),
        r => format!("?{r:?}"),
    }
}

fn shard_dir(d: &Path) -> PathBuf {
    d.join("data").join("shard-0")
}

fn inc_path(d: &Path) -> PathBuf {
    shard_dir(d).join("INCARNATION")
}

fn read_inc(d: &Path) -> Option<u32> {
    let b = std::fs::read(inc_path(d)).ok()?;
    solid_engine_storage::incarnation::decode(0, &b).ok()
}

fn wal_last(d: &Path) -> PathBuf {
    let mut v: Vec<_> = std::fs::read_dir(shard_dir(d))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
        .collect();
    v.sort();
    v.pop().unwrap()
}

fn start(d: &Path, mode: Durability, ret: Option<u64>) -> std::result::Result<Server, String> {
    Server::start(cfg(d, mode, ret)).map_err(|e| e.to_string())
}

fn crc32(d: &[u8]) -> u32 {
    let mut c = !0u32;
    for b in d {
        c ^= *b as u32;
        for _ in 0..8 {
            c = if c & 1 != 0 {
                (c >> 1) ^ 0xEDB8_8320
            } else {
                c >> 1
            };
        }
    }
    !c
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn(d: &Path, port: u16) -> std::process::Child {
    let toml = format!(
        "[server]\ntcp_addr = \"127.0.0.1:{port}\"\n[engine]\nshards = 1\n[storage]\ndurability = \"balanced\"\ndata_dir = \"{}\"\nsync_interval_ms = 10\n",
        d.join("data").display()
    );
    let f = d.join("cfg.toml");
    std::fs::write(&f, toml).unwrap();
    std::process::Command::new(env!("CARGO_BIN_EXE_solid-engine-server"))
        .args(["--config", f.to_str().unwrap()])
        .stderr(
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(d.join("stderr.log"))
                .unwrap(),
        )
        .spawn()
        .unwrap()
}

/// A: independent ordering oracle by fine sampling (WAL size + TCP connection), decoding the appended bytes.
#[test]
fn c21x_a_recovery_write_precedes_admissions() {
    let d = dir("a");
    {
        let s = start(&d, Durability::Balanced, None).unwrap();
        let mut c = conn(&s);
        push(&mut c, pr(7, b"gen1"));
        claim(&mut c).unwrap();
        drop(c);
        s.shutdown();
    }
    let last = wal_last(&d);
    let before = std::fs::read(&last).unwrap();
    let inc0 = read_inc(&d).unwrap();
    let port = free_port();
    let mut ch = spawn(&d, port);
    let t0 = Instant::now();
    let mut series: Vec<(u128, u64, Option<u32>, bool)> = vec![];
    let mut first_listen = None;
    while t0.elapsed() < Duration::from_secs(15) {
        let len = std::fs::metadata(&last).map(|m| m.len()).unwrap_or(0);
        let inc = read_inc(&d);
        let l = TcpStream::connect_timeout(
            &format!("127.0.0.1:{port}").parse().unwrap(),
            Duration::from_millis(50),
        )
        .is_ok();
        if series
            .last()
            .is_none_or(|s| (s.1, s.2, s.3) != (len, inc, l))
        {
            series.push((t0.elapsed().as_micros(), len, inc, l));
        }
        if l {
            first_listen = Some((len, inc));
            break;
        }
        std::thread::sleep(Duration::from_micros(100));
    }
    out("A", "series(us, wal_len, inc, listening)", &series);
    let after = std::fs::read(&last).unwrap();
    let _ = ch.kill();
    let _ = ch.wait();
    let (len_at_listen, inc_at_listen) = first_listen.expect("serveur non démarré");
    out("A", "wal_len_before_restart", before.len());
    out(
        "A",
        "at_first_listening(wal_len, inc)",
        (len_at_listen, inc_at_listen),
    );
    let added = &after[before.len()..];
    out("A", "added_bytes", added.len());
    out(
        "A",
        "added_hex",
        added.iter().map(|b| format!("{b:02x}")).collect::<String>(),
    );
    // frame: len u32 | version | type | shard u16 | seq u64 | job_id u128 | payload | crc32
    let plen = u32::from_le_bytes(added[0..4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(added[added.len() - 4..].try_into().unwrap());
    out(
        "A",
        "frame(payload_len, version, type, seq, job_id_low, crc_ok)",
        (
            plen,
            added[4],
            added[5],
            u64::from_le_bytes(added[8..16].try_into().unwrap()),
            added[16],
            crc32(&added[..added.len() - 4]) == crc,
        ),
    );
    assert_eq!(
        inc_at_listen,
        Some(inc0 + 1),
        "INCARNATION publié avant ouverture"
    );
    assert_eq!(
        len_at_listen as usize,
        before.len() + added.len(),
        "écriture de récupération complète avant la première admission"
    );
    assert_eq!(added.len(), 52, "une trame unique de 52 octets");
    assert_eq!(crc32(&added[..added.len() - 4]), crc, "trame valide");
}

/// D: torn WAL tail => refusal, INCARNATION unchanged, bytes preserved (Q-C10, P2-c behavior).
#[test]
fn c21x_d_torn_tail_refused_before_incarnation() {
    let d = dir("d");
    {
        let s = start(&d, Durability::Balanced, None).unwrap();
        let mut c = conn(&s);
        push(&mut c, pr(7, b"gen1"));
        drop(c);
        s.shutdown();
    }
    let last = wal_last(&d);
    let mut b = std::fs::read(&last).unwrap();
    b.extend_from_slice(&[9, 0, 0, 0, 1, 2, 3]);
    std::fs::write(&last, &b).unwrap();
    let inc0 = read_inc(&d);
    let e = start(&d, Durability::Balanced, None).err();
    out("D", "start_error", &e);
    out("D", "inc(before, after)", (inc0, read_inc(&d)));
    assert!(e.is_some(), "ouverture refusée");
    assert_eq!(read_inc(&d), inc0, "INCARNATION non avancé");
    assert_eq!(std::fs::read(&last).unwrap(), b, "octets conservés");
}

/// B: migration matrix. The facts are printed; the assertions only cover what is guaranteed.
#[test]
fn c21x_b_migration_matrix() {
    // a single test: the process environment is modified sequentially
    std::env::remove_var("SOLID_ENGINE_INCARNATION_MIGRATE");
    for scen in [
        "push_only",
        "claim_unacked",
        "claim_ack_retained",
        "claim_ack_purged",
    ] {
        let d = dir(&format!("b-{scen}"));
        let ret = if scen == "claim_ack_purged" {
            Some(1)
        } else {
            None
        };
        {
            let s = start(&d, Durability::Balanced, ret).unwrap();
            let mut c = conn(&s);
            push(&mut c, pr(7, b"gen1"));
            if scen != "push_only" {
                let t = claim(&mut c).unwrap();
                if scen.starts_with("claim_ack") {
                    assert_eq!(ack(&mut c, &t), "OK");
                }
            }
            drop(c);
            s.shutdown();
        }
        if scen == "claim_ack_purged" {
            std::thread::sleep(Duration::from_millis(50));
            // a restart lets retention purge the terminated entry
            let s = start(&d, Durability::Balanced, ret).unwrap();
            std::thread::sleep(Duration::from_millis(1500));
            s.shutdown();
        }
        let inc_before = read_inc(&d);
        std::fs::remove_file(inc_path(&d)).unwrap();
        let w = format!("B.{scen}");
        let r_no_env = start(&d, Durability::Balanced, ret).err();
        out(&w, "inc_before", inc_before);
        out(
            &w,
            "deleted_file.no_env",
            r_no_env
                .as_ref()
                .map(|e| e.chars().take(110).collect::<String>()),
        );
        let file_after_refusal = inc_path(&d).exists();
        out(&w, "file_recreated_by_refusal", file_after_refusal);
        std::env::set_var("SOLID_ENGINE_INCARNATION_MIGRATE", "1");
        let r_env = start(&d, Durability::Balanced, ret);
        // G3 (D1345): the attested migration is refused; old version archived in g3b2_r1_qual/tests_src.
        match r_env {
            Err(e) => out(
                &w,
                "deleted_file.env1",
                format!("REFUS {}", e.chars().take(110).collect::<String>()),
            ),
            Ok(s) => {
                s.shutdown();
                panic!("G3 (D1345) : MIGRATE=1 ne doit plus permettre la migration INCARNATION");
            }
        }
        std::env::remove_var("SOLID_ENGINE_INCARNATION_MIGRATE");
        if scen == "claim_unacked" {
            assert!(r_no_env.is_some(), "token visible sans fichier : refus");
        }
    }
}

/// C: public `recover_shard` (without incarnation). After the final C2.1 fix, the Claim is refused (see
/// `c21_final_fix.rs`): the witness records the refusal instead of the historical assignment of an incarnation-0 token.
#[test]
fn c21x_c_recover_shard_without_incarnation() {
    let d = dir("c");
    let cfg = Arc::new(Config::default());
    let (mut shard, _wal) = solid_engine_storage::recover_shard(&d, 0, cfg).unwrap();
    out("C", "incarnation", shard.incarnation());
    shard.push(pr(7, b"x"), now_ms()).unwrap();
    let t = shard.claim(1, 60_000, now_ms());
    out(
        "C",
        "claim",
        t.as_ref()
            .map(|t| t.as_ref().map(|t| t.fencing_token))
            .map_err(|e| e.message.clone()),
    );
    assert!(t.is_err(), "Claim en incarnation 0 refusé");
    out(
        "C",
        "INCARNATION_file_exists",
        d.join("INCARNATION").exists(),
    );
}
