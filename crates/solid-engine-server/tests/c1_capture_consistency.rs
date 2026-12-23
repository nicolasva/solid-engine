//! E9-H3-C1-S3: capture consistency. For each snapshot observed during a concurrent load
//! (push / claim / ack from several clients), the "snapshot S + WAL after S" state must be identical
//! to the "full WAL from 0" state. A snapshot whose state does not match its sequence (state ahead
//! or behind) would produce a divergence (double application or missing record).
//! The WAL is never truncated here (very high threshold rotation); snapshots, deleted over the
//! generations, are archived by hard link (1 ms sampling: only those observed are verified).
//! Pilotage : SOLID_ENGINE_SNAPSHOT_WORKER (0/1), SE_TEST_STRICT (0/1), S3_CLIENTS, S3_OPS.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::recover_shard_at;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::Arc;

fn envn(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn config(dir: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = if envn("SE_TEST_STRICT", 0) == 1 {
        Durability::Strict
    } else {
        Durability::Balanced
    };
    cfg.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 25;
    cfg
}

fn push_req(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![9; 24],
    })
}

fn copy_files(from: &Path, to: &Path, keep: impl Fn(&str) -> bool) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        if e.file_type().unwrap().is_file() && keep(&n) {
            std::fs::copy(e.path(), to.join(&n)).unwrap();
        }
    }
}

#[test]
fn snapshot_state_matches_wal_prefix_under_concurrent_load() {
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", (1u64 << 30).to_string());
    std::env::set_var(
        "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
        (2u64 << 30).to_string(),
    );
    let dir: PathBuf =
        std::env::temp_dir().join(format!("se-s3-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = config(&dir);
    let sd = dir.join("data").join("shard-0");
    let arch = dir.join("arch");
    std::fs::create_dir_all(&arch).unwrap();

    let server = Server::start(cfg.clone()).unwrap();
    let addr = server.tcp_addr().unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let archiver = {
        let (done, sd, arch) = (done.clone(), sd.clone(), arch.clone());
        std::thread::spawn(move || loop {
            let last = done.load(SeqCst);
            if let Ok(rd) = std::fs::read_dir(&sd) {
                for e in rd.flatten() {
                    let n = e.file_name().to_string_lossy().into_owned();
                    if n.ends_with(".snap") {
                        let _ = std::fs::hard_link(e.path(), arch.join(&n));
                    }
                }
            }
            if last {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        })
    };
    let (clients, ops) = (envn("S3_CLIENTS", 4) as u128, envn("S3_OPS", 1500) as u128);
    let handles: Vec<_> = (0..clients)
        .map(|t| {
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                for k in 0..ops {
                    let id = t * 1_000_000 + k + 1;
                    assert!(matches!(c.call(&push_req(id)).unwrap(), Response::Push(_)));
                    if k % 3 == 2 {
                        if let Response::ClaimBatch(jobs) = c
                            .call(&Request::ClaimBatch {
                                channel_id: 1,
                                lease_ms: 60_000,
                                max: 2,
                                wait_ms: 0,
                            })
                            .unwrap()
                        {
                            // One job acknowledged, the other left reserved: varied states in the snapshots.
                            let rs: Vec<Reservation> = jobs
                                .iter()
                                .take(1)
                                .map(|j| Reservation {
                                    job_id: j.job_id,
                                    reservation_id: j.reservation_id,
                                    fencing_token: j.fencing_token,
                                })
                                .collect();
                            if !rs.is_empty() {
                                assert!(matches!(
                                    c.call(&Request::AckBatch(rs)).unwrap(),
                                    Response::AckBatch(_)
                                ));
                            }
                        }
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    std::thread::sleep(std::time::Duration::from_millis(300));
    server.shutdown();
    done.store(true, SeqCst);
    archiver.join().unwrap();

    let mut snaps: Vec<u64> = std::fs::read_dir(&arch)
        .unwrap()
        .flatten()
        .filter_map(|e| {
            e.file_name()
                .to_string_lossy()
                .strip_prefix("snap-")?
                .strip_suffix(".snap")?
                .parse()
                .ok()
        })
        .collect();
    snaps.sort();
    let wal_only = dir.join("wal_only");
    copy_files(&sd, &wal_only, |n| n.starts_with("wal-"));
    let now = now_ms() + 10_000;
    let cmp_ids: Vec<u128> = (0..clients)
        .flat_map(|t| (1..=ops).map(move |k| t * 1_000_000 + k))
        .collect();
    let view = |d: &Path| -> std::result::Result<Vec<String>, String> {
        let (mut shard, _w) =
            recover_shard_at(d, 0, Arc::new(cfg.clone()), now).map_err(|e| format!("{e:?}"))?;
        let mut v: Vec<String> = cmp_ids
            .iter()
            .map(|id| format!("{id}:{:?}", shard.get(*id, now).map(|x| format!("{x:?}"))))
            .collect();
        v.push(format!("stats:{:?}", shard.stats(None, now)));
        Ok(v)
    };
    let reference = view(&wal_only).expect("récupération du WAL complet");
    assert_eq!(
        view(&wal_only).unwrap(),
        reference,
        "la comparaison doit être déterministe"
    );
    let non_empty = reference.iter().filter(|l| !l.contains("Err")).count();
    println!(
        "S3 snapshots archivés={} jobs présents={non_empty}",
        snaps.len()
    );
    assert!(
        snaps.len() >= 5,
        "trop peu de snapshots observés : {}",
        snaps.len()
    );
    let mut bad = Vec::new();
    for s in &snaps {
        let d = dir.join(format!("chk-{s}"));
        copy_files(&sd, &d, |n| n.starts_with("wal-"));
        std::fs::copy(
            arch.join(format!("snap-{s:020}.snap")),
            d.join(format!("snap-{s:020}.snap")),
        )
        .unwrap();
        match view(&d) {
            Ok(v) if v == reference => {}
            Ok(v) => bad.push(format!(
                "snap {s}: divergence ({} lignes différentes)",
                v.iter().zip(&reference).filter(|(a, b)| a != b).count()
            )),
            Err(e) => bad.push(format!("snap {s}: {e}")),
        }
        let _ = std::fs::remove_dir_all(&d);
    }
    // Negative witness: previous snapshot body under the header of a more recent sequence (CRC recomputed)
    // must be detected by the comparison, otherwise the test proves nothing.
    let (older, newer) = (snaps[snaps.len() / 2 - 1], snaps[snaps.len() / 2]);
    let body = std::fs::read(arch.join(format!("snap-{older:020}.snap"))).unwrap();
    let mut forged = body[..body.len() - 4].to_vec();
    forged[10..18].copy_from_slice(&newer.to_le_bytes());
    let crc = crc32fast::hash(&forged);
    forged.extend_from_slice(&crc.to_le_bytes());
    let d = dir.join("chk-forged");
    copy_files(&sd, &d, |n| n.starts_with("wal-"));
    std::fs::write(d.join(format!("snap-{newer:020}.snap")), forged).unwrap();
    let forged_view = view(&d);
    assert!(
        forged_view.as_ref().map_or(true, |v| *v != reference),
        "témoin négatif non détecté"
    );
    println!("S3 témoin négatif détecté (snapshot {older} sous en-tête {newer})");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        bad.is_empty(),
        "{} snapshot(s) incohérent(s) sur {}: {:?}",
        bad.len(),
        snaps.len(),
        &bad[..bad.len().min(5)]
    );
}
