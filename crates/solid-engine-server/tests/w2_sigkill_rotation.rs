//! AN-C-WAL-02: server SIGKILL synchronized on segment creation boundaries (pause + marker, then kill).
//! `W2_RUNS` (default 20) runs per mode; boundaries 5,6,7,11,12,8,13 are cycled through.
//! SIGKILL is not a power cut: only process loss is exercised.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

static SERIAL: Mutex<()> = Mutex::new(());
const BOUNDARIES: [u8; 7] = [5, 6, 7, 11, 12, 8, 13];
const ROT: [(&str, &str); 2] = [
    ("SOLID_ENGINE_WAL_ROTATE_BYTES", "1500"),
    ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "3000"),
];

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

fn fresh_dir(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("se-w2k-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn spawn(dir: &Path, mode: &str, envs: &[(&str, String)]) -> (Child, PathBuf) {
    let sock = dir.join("e.sock");
    let _ = std::fs::remove_file(&sock);
    let toml = dir.join("engine.toml");
    std::fs::write(
        &toml,
        format!(
            "[engine]\nshards = 1\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n[storage]\ndurability = \"{mode}\"\ndata_dir = \"{}\"\nsnapshot_every_records = 20\n",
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

fn connect(sock: &Path, child: &mut Child) -> Option<Client<std::os::unix::net::UnixStream>> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(c) = Client::connect_unix(sock) {
            return Some(c);
        }
        if child.try_wait().unwrap().is_some() {
            return None;
        }
        assert!(Instant::now() < deadline, "serveur non démarré");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Independent physical inventory: name -> (dev, ino, nlink, bytes). Includes `.init` files.
fn inventory(dir: &Path) -> BTreeMap<String, (u64, u64, u64, Vec<u8>)> {
    let mut m = BTreeMap::new();
    let Ok(rd) = std::fs::read_dir(dir.join("data").join("shard-0")) else {
        return m;
    };
    for e in rd {
        let e = e.unwrap();
        let md = std::fs::symlink_metadata(e.path()).unwrap();
        m.insert(
            e.file_name().to_string_lossy().into(),
            (
                md.dev(),
                md.ino(),
                md.nlink(),
                std::fs::read(e.path()).unwrap_or_default(),
            ),
        );
    }
    m
}

fn is_final(n: &str) -> bool {
    n.starts_with("wal-") && n.ends_with(".log")
}

fn recover(dir: &Path, mode: Durability, max: u128, tag: &str) -> u128 {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = mode;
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

struct Outcome {
    acked: u128,
    present: u128,
    second_reached: bool,
    tmp_left: usize,
    finals: usize,
}

fn one_run(mode_s: &str, mode: Durability, boundary: u8, run: usize) -> Outcome {
    let tag = format!("{mode_s} frontière {boundary} run {run}");
    let dir = fresh_dir(&format!("{mode_s}-{boundary}-{run}"));
    let marker = dir.join("pause.marker");
    let envs = [
        ("SOLID_ENGINE_TEST_ROTATION_PAUSE_AT", boundary.to_string()),
        (
            "SOLID_ENGINE_TEST_ROTATION_PAUSE_FILE",
            marker.display().to_string(),
        ),
        ("SOLID_ENGINE_TEST_ROTATION_CRASH_NTH", "2".to_string()),
    ];
    let (mut child, sock) = spawn(&dir, mode_s, &envs);
    let mut c = connect(&sock, &mut child).expect("serveur démarré");
    let acked = Arc::new(AtomicU64::new(0));
    let a2 = acked.clone();
    let pusher = std::thread::spawn(move || {
        let mut id = 1u128;
        while id < 100_000 {
            if !matches!(c.call(&push_req(id)), Ok(Response::Push(_))) {
                break;
            }
            a2.store(id as u64, Ordering::SeqCst);
            id += 1;
        }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    // The marker is created, then written: wait for its content.
    while std::fs::read_to_string(&marker).map_or(true, |s| s.is_empty()) {
        assert!(
            Instant::now() < deadline,
            "{tag}: frontière non atteinte (aucun marqueur)"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        std::fs::read_to_string(&marker).unwrap().trim(),
        boundary.to_string(),
        "{tag}: marqueur"
    );
    std::thread::sleep(Duration::from_millis(150));
    let before = inventory(&dir);
    child.kill().unwrap();
    let st = child.wait().unwrap();
    assert_eq!(st.signal(), Some(9), "{tag}: SIGKILL");
    let _ = pusher.join();
    let acked = acked.load(Ordering::SeqCst) as u128;
    // Expected state at the boundary: the newly created temporary / final file
    let (init_names, final_names): (Vec<_>, Vec<_>) = (
        before
            .keys()
            .filter(|n| n.ends_with(".log.init"))
            .cloned()
            .collect(),
        before.keys().filter(|n| is_final(n)).cloned().collect(),
    );
    match boundary {
        5 => assert!(init_names.is_empty(), "{tag}: état à 5"),
        6 => assert!(
            init_names.len() == 1 && before[&init_names[0]].3.is_empty(),
            "{tag}: état à 6 {init_names:?}"
        ),
        7 | 11 => assert!(
            init_names.len() == 1 && before[&init_names[0]].3.len() == 8,
            "{tag}: état à {boundary}"
        ),
        12 => {
            assert_eq!(init_names.len(), 1, "{tag}");
            let twin = final_names
                .iter()
                .filter(|f| before[*f].1 == before[&init_names[0]].1)
                .count();
            assert_eq!(twin, 1, "{tag}: jumeau (même inode)");
        }
        _ => assert!(init_names.is_empty(), "{tag}: état à {boundary}"),
    }
    for f in &final_names {
        let b = &before[f].3;
        assert!(
            b.len() >= 8 && &b[..8] == b"SEWAL\0\0\x01",
            "{tag}: définitif {f} sans en-tête complet"
        );
    }
    // Second interruption during recovery (applicable only if recovery reaches the boundary).
    let mut second_reached = false;
    if run.is_multiple_of(2) {
        let envs2 = [
            ("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT", boundary.to_string()),
            ("SOLID_ENGINE_TEST_ROTATION_CRASH_NTH", "1".to_string()),
        ];
        let (mut ch2, sock2) = spawn(&dir, mode_s, &envs2);
        let c2 = connect(&sock2, &mut ch2);
        drop(c2);
        std::thread::sleep(Duration::from_millis(300));
        match ch2.try_wait().unwrap() {
            Some(s) => second_reached = s.signal() == Some(6),
            None => {
                ch2.kill().unwrap();
                let _ = ch2.wait();
            }
        }
    }
    std::env::set_var(ROT[0].0, ROT[0].1);
    std::env::set_var(ROT[1].0, ROT[1].1);
    let max = acked + 200;
    let present = recover(&dir, mode, max, &tag);
    std::env::remove_var(ROT[0].0);
    std::env::remove_var(ROT[1].0);
    let after = inventory(&dir);
    // No overwrite: every pre-existing final file kept (same inode) is a byte-for-byte prefix.
    for f in &final_names {
        if let Some(a) = after.get(f) {
            assert_eq!(a.1, before[f].1, "{tag}: inode de {f} modifié");
            assert!(
                a.3.starts_with(&before[f].3),
                "{tag}: octets de {f} réécrits"
            );
        }
    }
    for (n, v) in &after {
        if is_final(n) {
            assert!(
                v.3.len() >= 8 && &v.3[..8] == b"SEWAL\0\0\x01",
                "{tag}: définitif {n} incomplet après récupération"
            );
        }
    }
    let finals = after.keys().filter(|n| is_final(n)).count();
    // Credits reconstruction: segment_facts = final names (`.init` is never counted)
    let copy = fresh_dir(&format!("copy-{mode_s}-{boundary}-{run}"));
    for (n, v) in &after {
        if !n.ends_with(".sock") {
            std::fs::create_dir_all(&copy).unwrap();
            std::fs::write(copy.join(n), &v.3).unwrap();
        }
    }
    let (_s, wal) = solid_engine_storage::recover_shard(&copy, 0, Arc::new(Config::default()))
        .unwrap_or_else(|e| panic!("{tag}: copie : {e:?}"));
    let facts = wal.segment_facts().unwrap().len();
    let copy_finals = std::fs::read_dir(&copy)
        .unwrap()
        .filter(|e| is_final(&e.as_ref().unwrap().file_name().to_string_lossy()))
        .count();
    assert_eq!(
        facts, copy_finals,
        "{tag}: crédits reconstruits = segments définitifs"
    );
    drop(wal);
    if mode == Durability::Strict {
        assert!(
            present >= acked,
            "{tag}: ACK strict perdu (acked={acked}, présents={present})"
        );
    }
    let tmp_left = after.keys().filter(|n| n.ends_with(".log.init")).count();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&copy);
    Outcome {
        acked,
        present,
        second_reached,
        tmp_left,
        finals,
    }
}

fn campaign(mode_s: &str, mode: Durability) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let runs: usize = std::env::var("W2_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    for run in 0..runs {
        let b = BOUNDARIES[run % BOUNDARIES.len()];
        let o = one_run(mode_s, mode, b, run);
        println!(
            "W2K mode={mode_s} run={run} frontière={b} acked={} présents={} perte_ack={} seconde_interruption_atteinte={} init_restants={} définitifs={}",
            o.acked,
            o.present,
            o.acked.saturating_sub(o.present),
            o.second_reached,
            o.tmp_left,
            o.finals
        );
    }
}

#[test]
fn w2_sigkill_at_creation_boundaries_strict() {
    campaign("strict", Durability::Strict);
}

#[test]
fn w2_sigkill_at_creation_boundaries_balanced() {
    campaign("balanced", Durability::Balanced);
}
