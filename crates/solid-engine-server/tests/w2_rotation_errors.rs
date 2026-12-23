//! AN-C-WAL-02 : injected rotation errors (returned, no abort) in a 2-shard server.
//! A single segment creation (the 3rd of the process: 2 initial + 1st rotation) fails, depending on the boundary and the errno.
//! Observations: ACK after the error, automatic reopening, isolation of the 2nd shard, recovery after SIGKILL.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

static SERIAL: Mutex<()> = Mutex::new(());
const ROT: [(&str, &str); 2] = [
    ("SOLID_ENGINE_WAL_ROTATE_BYTES", "1500"),
    ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "3000"),
];

fn push_req(id: u128, ch: u32) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: ch as u16,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![9; 32],
    })
}

fn fresh_dir(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("se-w2e-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn spawn(dir: &Path, mode: &str, envs: &[(&str, String)]) -> (Child, PathBuf) {
    let sock = dir.join("e.sock");
    let toml = dir.join("engine.toml");
    std::fs::write(
        &toml,
        format!(
            "[engine]\nshards = 2\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n[storage]\ndurability = \"{mode}\"\ndata_dir = \"{}\"\nsnapshot_every_records = 20\n",
            sock.display(),
            dir.join("data").display()
        ),
    )
    .unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
    cmd.arg("--config").arg(&toml).stderr(Stdio::null());
    for (k, v) in ROT {
        cmd.env(k, v);
    }
    for (k, v) in envs {
        cmd.env(k, v);
    }
    (cmd.spawn().unwrap(), sock)
}

fn connect(sock: &Path) -> Client<std::os::unix::net::UnixStream> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(c) = Client::connect_unix(sock) {
            return c;
        }
        assert!(Instant::now() < deadline, "serveur non démarré");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn inventory(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut m = BTreeMap::new();
    for s in 0..2 {
        let Ok(rd) = std::fs::read_dir(dir.join("data").join(format!("shard-{s}"))) else {
            continue;
        };
        for e in rd {
            let e = e.unwrap();
            m.insert(
                format!("{s}/{}", e.file_name().to_string_lossy()),
                std::fs::read(e.path()).unwrap_or_default(),
            );
        }
    }
    m
}

fn recover(dir: &Path, mode: Durability, ids: &[(u128, u32)], tag: &str) -> Vec<u128> {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 2;
    cfg.storage.durability = mode;
    cfg.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 20;
    let server =
        Server::start(cfg).unwrap_or_else(|e| panic!("{tag}: la récupération échoue : {e:?}"));
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let present = ids
        .iter()
        .filter(|(id, _)| {
            matches!(
                c.call(&Request::GetJob { job_id: *id }).unwrap(),
                Response::Job(_)
            )
        })
        .map(|(id, _)| *id)
        .collect();
    server.shutdown();
    present
}

fn one(mode_s: &str, mode: Durability, n: u8, errno: u32) -> String {
    let tag = format!("{mode_s} frontière {n} errno {errno}");
    let dir = fresh_dir(&format!("{mode_s}-{n}-{errno}"));
    let envs = [
        ("SOLID_ENGINE_TEST_ROTATION_FAIL_AT", n.to_string()),
        ("SOLID_ENGINE_TEST_ROTATION_FAIL_ERRNO", errno.to_string()),
        ("SOLID_ENGINE_TEST_ROTATION_FAIL_NTH", "3".to_string()),
    ];
    let (mut child, sock) = spawn(&dir, mode_s, &envs);
    let mut c = connect(&sock);
    let mut log: Vec<(u128, u32, bool)> = vec![];
    let mut id = 1u128;
    let mut alive = true;
    let mut first_err: Option<String> = None;
    let mut errs: BTreeMap<String, usize> = BTreeMap::new();
    for round in 0..600 {
        let ch = 1 + (round % 4) as u32;
        match c.call(&push_req(id, ch)) {
            Ok(Response::Push(_)) => log.push((id, ch, true)),
            Ok(r) => {
                let m = format!("{r:?}").chars().take(110).collect::<String>();
                *errs.entry(m).or_insert(0usize) += 1;
                if first_err.is_none() {
                    first_err = Some(format!("{r:?}"));
                }
                log.push((id, ch, false))
            }
            Err(_) => {
                alive = false;
                break;
            }
        }
        id += 1;
    }
    std::thread::sleep(Duration::from_millis(1000));
    let exited = child.try_wait().unwrap().is_some();
    let mut tail_ok = 0;
    let mut tail_err = 0;
    if !exited && alive {
        for round in 0..40 {
            let ch = 1 + (round % 4) as u32;
            match c.call(&push_req(id, ch)) {
                Ok(Response::Push(_)) => {
                    log.push((id, ch, true));
                    tail_ok += 1;
                }
                Ok(_) => {
                    log.push((id, ch, false));
                    tail_err += 1;
                }
                Err(_) => break,
            }
            id += 1;
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    let inv = inventory(&dir);
    for (name, b) in &inv {
        if name.contains("wal-") && name.ends_with(".log") {
            assert!(
                b.len() >= 8 && &b[..8] == b"SEWAL\0\0\x01",
                "{tag}: définitif {name} sans en-tête complet"
            );
        }
    }
    let first_fail = log.iter().position(|(_, _, ok)| !ok);
    // Routing inferred from the timeline (alternating blocks of 256 ids): class = (id >> 8) & 1.
    let class = |id: u128| ((id >> 8) & 1) as u8;
    let (mut reopen, mut healthy_after) = (0usize, 0usize);
    if let Some(p) = first_fail {
        let cf = class(log[p].0);
        for (i, _, ok) in &log[p..] {
            if *ok {
                if class(*i) == cf {
                    reopen += 1;
                } else {
                    healthy_after += 1;
                }
            }
        }
    }
    let failing = first_fail.map(|p| class(log[p].0));
    let _ = ();
    std::env::set_var(ROT[0].0, ROT[0].1);
    std::env::set_var(ROT[1].0, ROT[1].1);
    let ids: Vec<(u128, u32)> = log.iter().map(|(i, c, _)| (*i, *c)).collect();
    let present = recover(&dir, mode, &ids, &tag);
    std::env::remove_var(ROT[0].0);
    std::env::remove_var(ROT[1].0);
    let acked: Vec<u128> = log
        .iter()
        .filter(|(_, _, ok)| *ok)
        .map(|(i, _, _)| *i)
        .collect();
    let lost: Vec<u128> = acked
        .iter()
        .filter(|i| !present.contains(i))
        .cloned()
        .collect();
    let mut tl: Vec<(bool, usize)> = vec![];
    for (_, _, ok) in &log {
        match tl.last_mut() {
            Some((o, n)) if o == ok => *n += 1,
            _ => tl.push((*ok, 1)),
        }
    }
    let tl: String = tl
        .iter()
        .take(12)
        .map(|(o, n)| format!("{}{n}", if *o { 'A' } else { 'E' }))
        .collect::<Vec<_>>()
        .join(",");
    let init = inv.keys().filter(|k| k.ends_with(".log.init")).count();
    if mode == Durability::Strict {
        assert_eq!(
            reopen, 0,
            "{tag}: réouverture automatique d'admissions du shard en échec"
        );
        assert!(healthy_after > 0, "{tag}: le shard sain doit continuer");
        assert!(
            lost.is_empty(),
            "{tag}: ACK strict perdu : {} (ex. {:?})",
            lost.len(),
            &lost[..lost.len().min(5)]
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
    format!(
        "W2E {tag} | serveur_vivant_après={} acks={} erreurs={} première_erreur_rang={:?} première_réponse_erreur={:?} classe_en_échec={:?} acks_après_erreur_même_classe={} acks_après_erreur_autre_classe={} queue_ok={tail_ok} queue_err={tail_err} ack_perdus_après_kill={} init_restants={init} chronologie={tl} messages_erreur={errs:?}",
        !exited && alive,
        acked.len(),
        log.len() - acked.len(),
        first_fail,
        first_err.map(|e| e.chars().take(120).collect::<String>()),
        failing,
        reopen,
        healthy_after,
        lost.len()
    )
}

fn campaign(mode_s: &str, mode: Durability) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for n in [5u8, 6, 7, 11, 12, 8, 13] {
        for errno in [28u32, 5, 0] {
            println!("{}", one(mode_s, mode, n, errno));
        }
    }
}

#[test]
fn w2_rotation_errors_strict() {
    campaign("strict", Durability::Strict);
}

#[test]
fn w2_rotation_errors_balanced() {
    campaign("balanced", Durability::Balanced);
}
