//! E9-H3 C2-T13 : observable semantics of the asynchronous writer (audit + characterization, engine unmodified).
//! Process-global blocking points (HOLD_SYNC, INJECT_IO_ERROR): sequential scenarios in a single test.
//! `cargo test --release -p solid-engine-server --test c2_t13_writer_semantics -- --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::{HOLD_SYNC, INJECT_IO_ERROR, SYNC_BLOCKED};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

fn cfg(mode: Durability, dir: &std::path::Path) -> Config {
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(dir.to_string_lossy().into());
    cfg
}

fn start(mode: Durability, tag: &str) -> (Server, TcpStream, PathBuf) {
    let dir = std::env::temp_dir().join(format!("se-c2t13-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = Server::start(cfg(mode, &dir)).unwrap();
    let s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    (server, s, dir)
}

fn push(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    })
}

fn send(s: &mut TcpStream, rid: u64, req: &Request) {
    write_frame(s, &req.to_frame(rid)).unwrap();
}

fn recv(s: &mut TcpStream, wait: Duration) -> Option<(u64, Response)> {
    s.set_read_timeout(Some(wait)).unwrap();
    let f = read_frame(s, 1 << 20).ok()?;
    Some((f.request_id, Response::decode(f.msg_type, &f.body).unwrap()))
}

fn wait_blocked() {
    let deadline = Instant::now() + Duration::from_secs(5);
    while SYNC_BLOCKED.load(SeqCst) & 1 == 0 {
        assert!(
            Instant::now() < deadline,
            "le writer n'a pas atteint le fsync"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn wal_len(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir.join("shard-0"))
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
        .map(|e| e.metadata().unwrap().len())
        .sum()
}

const SILENCE: Duration = Duration::from_millis(300);
const PATIENCE: Duration = Duration::from_secs(5);

#[test]
fn c2_t13_writer_semantics() {
    // A. strict: a read sees a mutation whose fsync has not completed (visibility before durability);
    //    the write's ACK, however, stays held back.
    {
        let (server, mut w, dir) = start(Durability::Strict, "a");
        let mut r = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
        HOLD_SYNC.store(1, SeqCst);
        send(&mut w, 1, &push(1));
        wait_blocked();
        let written = wal_len(&dir);
        send(&mut r, 1, &Request::GetJob { job_id: 1 });
        let seen = recv(&mut r, PATIENCE);
        let ack_held = recv(&mut w, SILENCE).is_none();
        println!(
            "C2T13 A strict, fsync retenu : octets WAL déjà écrits={written} (>8 : write_all effectué) ; GetJob = {} ; ACK du push retenu={ack_held}",
            match &seen {
                Some((_, Response::Job(j))) => format!("visible, état {:?}", j.state),
                other => format!("{other:?}"),
            }
        );
        assert!(ack_held, "ACK strict envoyé avant fsync");
        HOLD_SYNC.store(0, SeqCst);
        assert!(matches!(
            recv(&mut w, PATIENCE),
            Some((_, Response::Push(_)))
        ));
        server.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // B. balanced: the ACK is sent while the fsync is held back (consistent with the balanced contract).
    {
        let (server, mut w, dir) = start(Durability::Balanced, "b");
        HOLD_SYNC.store(1, SeqCst);
        send(&mut w, 1, &push(1));
        let acked = recv(&mut w, PATIENCE);
        let blocked = SYNC_BLOCKED.load(SeqCst) & 1 != 0;
        println!(
            "C2T13 B balanced, fsync retenu : ACK reçu avant fsync={} (writer bloqué dans fsync au moment de l'ACK={blocked})",
            matches!(acked, Some((_, Response::Push(_))))
        );
        assert!(matches!(acked, Some((_, Response::Push(_)))));
        HOLD_SYNC.store(0, SeqCst);
        server.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // C. strict, failing fsync: the 20 clients receive Internal; what does the WAL contain at restart?
    //    (error ≠ not applied: the outcome is indeterminate for the client)
    {
        let (server, mut s, dir) = start(Durability::Strict, "c");
        HOLD_SYNC.store(1, SeqCst);
        for i in 1..=20u64 {
            send(&mut s, i, &push(i as u128));
        }
        wait_blocked();
        let before = wal_len(&dir);
        INJECT_IO_ERROR.store(true, SeqCst);
        HOLD_SYNC.store(0, SeqCst);
        let mut errors = 0;
        for _ in 0..20 {
            let (_, r) = recv(&mut s, PATIENCE).expect("réponse après échec");
            assert!(
                matches!(&r, Response::Error(e) if e.code == ErrorCode::Internal),
                "faux succès : {r:?}"
            );
            errors += 1;
        }
        INJECT_IO_ERROR.store(false, SeqCst);
        server.shutdown();
        let (server, mut s2, _) = {
            let srv = Server::start(cfg(Durability::Strict, &dir)).unwrap();
            let c = TcpStream::connect(srv.tcp_addr().unwrap()).unwrap();
            (srv, c, ())
        };
        let mut present = 0;
        for i in 1..=20u64 {
            send(&mut s2, i, &Request::GetJob { job_id: i as u128 });
            if let Some((_, Response::Job(_))) = recv(&mut s2, PATIENCE) {
                present += 1;
            }
        }
        println!(
            "C2T13 C strict, fsync en échec : {errors}/20 réponses Internal ; octets WAL écrits avant l'échec={before} ; jobs présents après redémarrage={present}/20 (erreur renvoyée mais mutation conservée = résultat indéterminé)"
        );
        server.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
