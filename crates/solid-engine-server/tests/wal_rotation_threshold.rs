//! E9-B6G: threshold-based WAL rotation (experimental). In strict mode, every Push acknowledged before a hard stop
//! (SIGKILL or abort at rotation boundaries) must be present after recovery, with no sequence gap.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

static SERIAL: Mutex<()> = Mutex::new(());

fn push_req(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![9; 32],
    })
}

fn fresh_dir(tag: &str) -> std::path::PathBuf {
    let dir =
        std::env::temp_dir().join(format!("se-rot-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn spawn(dir: &Path, envs: &[(&str, &str)]) -> (Child, std::path::PathBuf) {
    let sock = dir.join("e.sock");
    let toml = dir.join("engine.toml");
    std::fs::write(
        &toml,
        format!(
            "[engine]\nshards = 1\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n[storage]\ndurability = \"strict\"\ndata_dir = \"{}\"\nsnapshot_every_records = 20\n",
            sock.display(),
            dir.join("data").display()
        ),
    )
    .unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
    cmd.arg("--config").arg(&toml).stderr(Stdio::null());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let child = cmd.spawn().unwrap();
    (child, sock)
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

/// Recovers the directory in this process; returns the number of jobs present after checking the 1..=k prefix.
fn recover(dir: &Path, max: u128, tag: &str) -> u128 {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 20;
    let server =
        Server::start(cfg).unwrap_or_else(|e| panic!("{tag}: la récupération échoue : {e:?}"));
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    let (mut present, mut gap) = (0u128, None);
    for id in 1..=max {
        if matches!(
            c.call(&Request::GetJob { job_id: id }).unwrap(),
            Response::Job(_)
        ) {
            assert!(
                gap.is_none(),
                "{tag}: job {id} présent après le trou {gap:?}"
            );
            present += 1;
        } else if gap.is_none() {
            gap = Some(id);
        }
    }
    assert!(
        matches!(
            c.call(&push_req(max + 1_000_000)).unwrap(),
            Response::Push(_)
        ),
        "{tag}: push après récupération"
    );
    server.shutdown();
    present
}

const ROT: [(&str, &str); 2] = [
    ("SOLID_ENGINE_WAL_ROTATE_BYTES", "1500"),
    ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "3000"),
];

#[test]
fn strict_abort_at_rotation_boundaries_loses_no_acked_push() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for worker in ["0", "1"] {
        for boundary in ["7", "8"] {
            let dir = fresh_dir(&format!("abort{boundary}w{worker}"));
            let mut envs = ROT.to_vec();
            envs.extend([
                ("SOLID_ENGINE_SNAPSHOT_WORKER", worker),
                ("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT", boundary),
                ("SOLID_ENGINE_TEST_ROTATION_CRASH_NTH", "4"),
            ]);
            let (mut child, sock) = spawn(&dir, &envs);
            let mut c = connect(&sock);
            let mut acked = 0u128;
            while acked < 3000 {
                if !matches!(c.call(&push_req(acked + 1)), Ok(Response::Push(_))) {
                    break;
                }
                acked += 1;
            }
            std::thread::sleep(Duration::from_millis(300));
            assert!(
                child.try_wait().unwrap().is_some(),
                "frontière {boundary} worker {worker} : processus non arrêté (acked={acked})"
            );
            let _ = child.wait();
            let tag = format!("abort@{boundary} worker={worker}");
            std::env::set_var(ROT[0].0, ROT[0].1);
            std::env::set_var(ROT[1].0, ROT[1].1);
            let present = recover(&dir, acked + 50, &tag);
            std::env::remove_var(ROT[0].0);
            std::env::remove_var(ROT[1].0);
            assert!(
                present >= acked,
                "{tag}: ACK strict perdu (acked={acked}, présents={present})"
            );
            println!("{tag}: acked={acked} présents={present}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

#[test]
fn strict_sigkill_with_threshold_matches_between_worker_off_and_on() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for (label, rot) in [("historique", false), ("seuil", true)] {
        let mut present_by_worker = vec![];
        for worker in ["0", "1"] {
            let dir = fresh_dir(&format!("kill-{label}-{worker}"));
            let mut envs = vec![("SOLID_ENGINE_SNAPSHOT_WORKER", worker)];
            if rot {
                envs.extend(ROT);
            }
            let (mut child, sock) = spawn(&dir, &envs);
            let mut c = connect(&sock);
            for id in 1..=1500u128 {
                assert!(
                    matches!(c.call(&push_req(id)), Ok(Response::Push(_))),
                    "{label} worker={worker}: push {id}"
                );
            }
            child.kill().unwrap();
            let _ = child.wait();
            let present = recover(&dir, 1500, &format!("{label} worker={worker}"));
            assert_eq!(present, 1500, "{label} worker={worker}");
            present_by_worker.push(present);
            let _ = std::fs::remove_dir_all(&dir);
        }
        assert_eq!(
            present_by_worker[0], present_by_worker[1],
            "{label}: état récupéré identique worker OFF/ON"
        );
    }
}
