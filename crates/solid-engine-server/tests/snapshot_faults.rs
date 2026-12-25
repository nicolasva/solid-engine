//! camp34 phase 1B: faults around snapshots through the real server (TCP, shards, shared writer).
//! Dedicated file: injection flags are process-global. In Strict, every acknowledged Push
//! must be found after restart; a refused Push may or may not exist.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::{HOLD_SYNC, INJECT_IO_ERROR, SNAPSHOT_DELAY_MS, SYNC_BLOCKED};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

fn config(dir: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 2;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 20;
    cfg
}

fn job(id: u128) -> Request {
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

fn push(c: &mut Client<std::net::TcpStream>, id: u128) -> bool {
    matches!(c.call(&job(id)), Ok(Response::Push(_)))
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            walk(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn files(dir: &Path) -> Vec<PathBuf> {
    let mut v = vec![];
    walk(&dir.join("data"), &mut v);
    v
}

fn assert_all_present(dir: &Path, acked: &[u128], tag: &str) {
    let server = Server::start(config(dir))
        .unwrap_or_else(|e| panic!("{tag}: la récupération échoue : {e:?}"));
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
    for id in acked {
        assert!(
            matches!(
                c.call(&Request::GetJob { job_id: *id }).unwrap(),
                Response::Job(_)
            ),
            "{tag}: job acquitté {id} perdu"
        );
    }
    server.shutdown();
}

#[test]
fn snapshot_faults_keep_acked_jobs() {
    let dir = std::env::temp_dir().join(format!(
        "solid-engine-snapfault-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut acked: Vec<u128> = vec![];
    let mut next = 1u128;

    // 1. frequent nominal snapshots
    {
        let server = Server::start(config(&dir)).unwrap();
        let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
        for _ in 0..300 {
            assert!(push(&mut c, next), "push nominal {next}");
            acked.push(next);
            next += 1;
        }
        server.shutdown();
    }
    let snaps = files(&dir)
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "snap"))
        .count();
    assert!(snaps >= 1, "aucun snapshot publié");
    assert_all_present(&dir, &acked, "nominal");

    // 2. I/O error (write, fsync) during the snapshot phase, with slow snapshots
    {
        let server = Server::start(config(&dir)).unwrap();
        let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
        SNAPSHOT_DELAY_MS.store(30, Ordering::SeqCst);
        let mut refused = 0;
        for i in 0..200 {
            if i == 60 {
                INJECT_IO_ERROR.store(true, Ordering::SeqCst);
            }
            if push(&mut c, next) {
                acked.push(next);
            } else {
                refused += 1;
            }
            next += 1;
        }
        INJECT_IO_ERROR.store(false, Ordering::SeqCst);
        SNAPSHOT_DELAY_MS.store(0, Ordering::SeqCst);
        assert!(
            refused > 0,
            "l'erreur injectée n'a jamais été propagée au client"
        );
        server.shutdown();
    }
    assert_all_present(&dir, &acked, "après erreur d'I/O");

    // 3. shutdown during a slow snapshot
    {
        let server = Server::start(config(&dir)).unwrap();
        let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
        SNAPSHOT_DELAY_MS.store(200, Ordering::SeqCst);
        for _ in 0..60 {
            if push(&mut c, next) {
                acked.push(next);
            }
            next += 1;
        }
        server.shutdown();
        SNAPSHOT_DELAY_MS.store(0, Ordering::SeqCst);
    }
    assert_all_present(&dir, &acked, "arrêt pendant snapshot lent");

    // 4. interrupted snapshot: truncated temporary file and unpublished truncated final snapshot
    let mut cut = 0;
    for p in files(&dir) {
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        if name.starts_with("snap-") && name.ends_with(".snap") {
            let data = std::fs::read(&p).unwrap();
            let tmp = p.with_file_name(format!("snap-{:020}.snap.tmp", u64::MAX / 2 + cut));
            std::fs::write(tmp, &data[..data.len() / 2]).unwrap();
            cut += 1;
        }
    }
    assert!(cut > 0);
    assert_all_present(&dir, &acked, "snapshot interrompu (.tmp tronqué)");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The writer fails in the middle of a turn of the shard (SE-READ-01). A client that has received the failure asks for its job, and the same
/// turn takes this read: the memory still holds the job, but must not answer.
#[test]
fn a_read_taken_in_the_turn_of_the_failure_is_refused() {
    let dir = std::env::temp_dir().join(format!(
        "solid-engine-turn-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let mut cfg = config(&dir);
    cfg.engine.shards = 1;
    let server = Server::start(cfg).unwrap();
    let [mut a, mut b] = [(); 2].map(|_| Client::connect_tcp(server.tcp_addr().unwrap()).unwrap());
    let refused = |c: &mut Client<std::net::TcpStream>| {
        let (_, r) = c.recv().unwrap();
        assert!(
            matches!(&r, Response::Error(e) if e.code == ErrorCode::Internal),
            "réponse venue de la mémoire après l'échec : {r:?}"
        );
    };
    HOLD_SYNC.store(1, Ordering::SeqCst);
    a.send(&job(1)).unwrap();
    while SYNC_BLOCKED.load(Ordering::SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    // The shard starts a turn, and stays in it.
    let turn = server.engine().stall_shard(0);
    turn.wait_started();
    INJECT_IO_ERROR.store(true, Ordering::SeqCst);
    HOLD_SYNC.store(0, Ordering::SeqCst);
    refused(&mut a);
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
    a.send(&Request::GetJob { job_id: 1 }).unwrap();
    b.send(&Request::GetQueueStats { channel_id: None })
        .unwrap();
    // Both reads must be in the mailbox when the turn goes on.
    std::thread::sleep(Duration::from_millis(200));
    turn.release();
    refused(&mut a);
    refused(&mut b);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
