//! C2.5-c4 / D507: connection established before `Server::shutdown()`. The contractual closing point is `Engine::shutdown` (flag
//! `shutting_down` set first, then shards stopped). The causal order is that of the calls: the response of the first `PushJob`
//! (connection established and admitted) precedes `shutdown()`, whose return precedes the second operation. No timeout is
//! used as ordering. Business effect observed independently: engine restart on the same directory (strict durability).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request};
use solid_engine_server::{Engine, Server};
use std::net::TcpStream;
use std::time::Duration;

#[test]
fn c25c_connection_survivor_after_shutdown_admits_nothing() {
    let dir = std::env::temp_dir().join(format!("c25c_surv_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(dir.to_string_lossy().into_owned());
    if let Some(n) = std::env::var("C25_SHARDS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        cfg.engine.shards = n;
    } else if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok() {
        cfg.engine.shards = 2;
    }
    let server = Server::start(cfg.clone()).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    let push = |id: u128| {
        Request::PushJob(PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        })
    };
    let mut s = TcpStream::connect(&addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write_frame(&mut s, &push(1).to_frame(1)).unwrap();
    let first = read_frame(&mut s, 1 << 20).expect("réponse avant fermeture");
    assert_eq!(first.request_id, 1);
    server.shutdown();
    // Operation newly attempted after shutdown() returns.
    let write = write_frame(&mut s, &push(2).to_frame(2));
    let outcome = match write {
        Err(e) => format!("écriture refusée: {e}"),
        Ok(()) => match read_frame(&mut s, 1 << 20) {
            Ok(f) => format!("réponse type={} id={}", f.msg_type, f.request_id),
            Err(e) => format!("pas de réponse: {e:?}"),
        },
    };
    let mut fresh = TcpStream::connect(&addr);
    let fresh_out = match fresh.as_mut() {
        Ok(f) => {
            f.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let _ = write_frame(f, &push(3).to_frame(1));
            format!(
                "acceptée, lecture: {}",
                read_frame(f, 1 << 20)
                    .map(|x| format!("type={}", x.msg_type))
                    .unwrap_or_else(|e| format!("{e:?}"))
            )
        }
        Err(e) => format!("refusée: {e}"),
    };
    // Oracle: the restarted engine must serve its shards itself (without a reactor), hence outside direct mode.
    // SAFETY: only the standard library reads the environment here, under its own lock.
    unsafe {
        std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
        std::env::remove_var("SOLID_ENGINE_REACTORS");
    }
    let e = Engine::start(cfg).unwrap();
    // `Ok` = present; `NotFound` = proven absent; any other error = oracle unavailable (never read as an absence).
    let present = |id: u128| match e.get(id) {
        Ok(_) => true,
        Err(x) if x.code == ErrorCode::NotFound => false,
        Err(x) => panic!("oracle indisponible pour job{id}: {x:?}"),
    };
    println!("C25C-SURVIVOR survivante[{outcome}] nouvelle[{fresh_out}] présents job1={} job2={} job3={}", present(1), present(2), present(3));
    assert!(present(1), "job admis et répondu avant fermeture perdu");
    assert!(
        !present(2),
        "opération admise après la fermeture contractuelle"
    );
    assert!(
        !present(3),
        "opération admise sur une nouvelle connexion après la fermeture"
    );
    e.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
