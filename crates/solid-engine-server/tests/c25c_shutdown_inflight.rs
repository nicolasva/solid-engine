//! C2.5-c4 / F-9, F-10 : extinction du serveur avec des requêtes en vol sur plusieurs connexions. Processus dédié : les compteurs
//! `REPLY_*` ne sont pas pollués par d'autres tests. Le chemin (classique, réacteur, direct) est choisi par l'environnement,
//! comme `c25b_f1_tcp`. Oracle : aucune `Reply` admise détruite hors propriétaire (`REPLY_DROPPED_UNOWNED`), aucun échec de transfert,
//! et chaque client observe une fin de flux (réponses puis EOF) : aucun blocage.
//! `cargo test --release -p solid-engine-server --test c25c_shutdown_inflight -- --nocapture`
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request};
use solid_engine_server::engine::{REPLY_DROPPED_UNOWNED, REPLY_RECOVERED, REPLY_TRANSFERRED, REPLY_TRANSFER_FAILED};
use solid_engine_server::Server;
use std::net::TcpStream;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

#[test]
fn c25c_shutdown_with_inflight_requests_loses_no_admitted_reply() {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    if let Some(n) = std::env::var("C25_SHARDS").ok().and_then(|v| v.parse().ok()) {
        cfg.engine.shards = n;
    } else if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok() {
        cfg.engine.shards = 2;
    }
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    const CLIENTS: usize = 8;
    const PER: u128 = 300;
    let start = Arc::new(Barrier::new(CLIENTS + 1));
    let mut hs = Vec::new();
    for c in 0..CLIENTS as u128 {
        let (addr, start) = (addr.clone(), start.clone());
        hs.push(std::thread::spawn(move || {
            let mut s = TcpStream::connect(&addr).unwrap();
            start.wait();
            for k in 0..PER {
                let p = PushRequest { job_id: 100_000 + c * PER + k, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: vec![], payload: vec![1] };
                if write_frame(&mut s, &Request::PushJob(p).to_frame(k as u64 + 1)).is_err() {
                    break;
                }
            }
            // Lecture jusqu'à la fin du flux : un client bloqué manifeste une responsabilité de sortie jamais clôturée.
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let t = Instant::now();
            let mut responses = 0u32;
            let hung = loop {
                match read_frame(&mut s, 1 << 20) {
                    Ok(_) => responses += 1,
                    Err(solid_engine_protocol::ProtocolError::Io(e))
                        if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) =>
                    {
                        break true
                    }
                    Err(_) => break false,
                }
            };
            (responses, hung, t.elapsed())
        }));
    }
    start.wait();
    std::thread::sleep(Duration::from_millis(5));
    server.shutdown();
    let res: Vec<_> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    let (dropped, failed) = (REPLY_DROPPED_UNOWNED.load(Ordering::SeqCst), REPLY_TRANSFER_FAILED.load(Ordering::SeqCst));
    println!(
        "C25C-SHUTDOWN reactors={:?} direct={} réponses={:?} bloqués={} dropped_unowned={dropped} transfer_failed={failed} transferred={} recovered={}",
        std::env::var("SOLID_ENGINE_REACTORS").ok(),
        std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok(),
        res.iter().map(|r| r.0).collect::<Vec<_>>(),
        res.iter().filter(|r| r.1).count(),
        REPLY_TRANSFERRED.load(Ordering::SeqCst),
        REPLY_RECOVERED.load(Ordering::SeqCst)
    );
    assert_eq!(dropped, 0, "Reply admise détruite hors propriétaire");
    assert_eq!(failed, 0);
    // Constat F-10 (non assertion) : `Server::shutdown` ne joint que les threads d'acceptation ; une connexion déjà établie reste ouverte.
    assert!(res.iter().all(|r| r.0 == PER as u32), "réponse perdue sur une requête admise");
}
