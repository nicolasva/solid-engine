//! E9-H3 C1 S4-B5: multishard recovery (4 shards, strict) with a large WAL, skip S4-B OFF/ON.
//! Campaign (ignored by default): SOLID_ENGINE_SNAPSHOT_WORKER=0|1 (read once per process),
//! S4B5_PUSHERS, S4B5_REPS, S4B5_SNAP (cadence), S4B5_MIN_OLD (minimum old segments per shard).
//! The skip is driven by SOLID_ENGINE_TEST_WAL_SKIP (bench only), re-read on each recovery.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const SHARDS: usize = 4;

fn envn(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn config(dir: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = SHARDS;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(dir.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = envn("S4B5_SNAP", 4000);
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
        payload: vec![9; 32],
    })
}

type State = BTreeMap<u128, String>;

fn views(c: &mut Client<std::net::TcpStream>, max: u128) -> State {
    let mut out = State::new();
    for id in 1..=max {
        if let Response::Job(v) = c.call(&Request::GetJob { job_id: id }).unwrap() {
            out.insert(
                id,
                format!(
                    "{:?}/{}/{}/{}",
                    v.state, v.attempts, v.channel_id, v.payload_length
                ),
            );
        }
    }
    out
}

fn list(dir: &Path, prefix: &str, suffix: &str) -> Vec<(u64, PathBuf)> {
    let mut v: Vec<(u64, PathBuf)> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| {
            let p = e.unwrap().path();
            let n = p.file_name()?.to_string_lossy().into_owned();
            Some((
                n.strip_prefix(prefix)?.strip_suffix(suffix)?.parse().ok()?,
                p,
            ))
        })
        .collect();
    v.sort();
    v
}

fn shard_dir(root: &Path, s: usize) -> PathBuf {
    root.join("data").join(format!("shard-{s}"))
}

/// Segments entirely older than the most recent snapshot (bound = first of the successor - 1).
fn old_segments(sd: &Path) -> Vec<PathBuf> {
    let sel = list(sd, "snap-", ".snap").last().map_or(0, |s| s.0);
    let w = list(sd, "wal-", ".log");
    (0..w.len().saturating_sub(1))
        .filter(|&i| w[i + 1].0 - 1 <= sel)
        .map(|i| w[i].1.clone())
        .collect()
}

fn flip(path: &Path, off: usize) {
    let mut d = std::fs::read(path).unwrap();
    d[off] ^= 0xFF;
    std::fs::write(path, d).unwrap();
}

// Payload of the first record: magic (8) + header (32) + 5.
fn corrupt_old(sd: &Path, n: usize) {
    for p in old_segments(sd).iter().take(n) {
        flip(p, 8 + 32 + 5);
    }
}

fn corrupt_latest_snapshot(sd: &Path) {
    flip(&list(sd, "snap-", ".snap").last().unwrap().1, 30);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to.join(e.file_name()));
        } else if e.file_name() != "LOCK" {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

fn pct(v: &mut [u32], p: f64) -> u32 {
    v.sort();
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
}

#[test]
#[ignore]
fn s4b5_multishard_recovery_skip_off_vs_on() {
    std::env::set_var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS", "2");
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "8192");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "16384");
    let worker = std::env::var("SOLID_ENGINE_SNAPSHOT_WORKER").unwrap_or_default();
    let root = std::env::temp_dir().join(format!("se-s4b5-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let (pushers, min_old, reps) = (
        envn("S4B5_PUSHERS", 16),
        envn("S4B5_MIN_OLD", 16) as usize,
        envn("S4B5_REPS", 3),
    );

    // Setup: concurrent pushes until >= 2 snapshots and >= min_old old segments on each shard.
    let server = Server::start(config(&root)).unwrap();
    let addr = server.tcp_addr().unwrap();
    let mut next: u128 = 1;
    let mut lats: Vec<u32> = Vec::new();
    let t0 = Instant::now();
    let ready = |root: &Path| {
        (0..SHARDS).all(|s| {
            let sd = shard_dir(root, s);
            list(&sd, "snap-", ".snap").len() >= 2 && old_segments(&sd).len() >= min_old
        })
    };
    loop {
        let (from, chunk) = (next, 4000u128);
        let hs: Vec<_> = (0..pushers as u128)
            .map(|t| {
                std::thread::spawn(move || {
                    let mut c = Client::connect_tcp(addr).unwrap();
                    let mut l = Vec::new();
                    let mut id = from + t;
                    while id < from + chunk {
                        let s = Instant::now();
                        assert!(matches!(c.call(&push_req(id)).unwrap(), Response::Push(_)));
                        l.push(s.elapsed().as_micros() as u32);
                        id += pushers as u128;
                    }
                    l
                })
            })
            .collect();
        for h in hs {
            lats.extend(h.join().unwrap());
        }
        next += chunk;
        std::thread::sleep(Duration::from_millis(400));
        if ready(&root) || next > 400_000 {
            break;
        }
    }
    // WAL tail after the last snapshot.
    let tail_from = next;
    {
        let mut c = Client::connect_tcp(addr).unwrap();
        for id in tail_from..tail_from + 1500 {
            assert!(matches!(c.call(&push_req(id)).unwrap(), Response::Push(_)));
        }
    }
    next += 1500;
    let total = next - 1;
    std::thread::sleep(Duration::from_millis(600));
    let mut c = Client::connect_tcp(addr).unwrap();
    let before = views(&mut c, total);
    drop(c);
    server.shutdown();
    let build_s = t0.elapsed().as_secs_f64();
    let (mut l2, n) = (lats.clone(), lats.len());
    eprintln!(
        "C1S S4B5 build worker={worker} pushs={total} acquittés_mesurés={n} durée={build_s:.1}s push_us p50={} p99={} p999={}",
        pct(&mut l2, 0.5),
        pct(&mut l2, 0.99),
        pct(&mut l2, 0.999)
    );
    for s in 0..SHARDS {
        let sd = shard_dir(&root, s);
        eprintln!(
            "C1S S4B5 shard-{s}: snapshots={:?} segments={} anciens_ignorables={}",
            list(&sd, "snap-", ".snap")
                .iter()
                .map(|x| x.0)
                .collect::<Vec<_>>(),
            list(&sd, "wal-", ".log").len(),
            old_segments(&sd).len()
        );
        assert!(
            list(&sd, "snap-", ".snap").len() >= 2 && old_segments(&sd).len() >= min_old,
            "fixture insuffisante shard {s}"
        );
    }
    assert_eq!(
        before.len() as u128,
        total,
        "tous les ACK strict présents avant l'arrêt"
    );

    type Mutator = fn(&Path);
    let variants: Vec<(&str, Mutator, &str)> = vec![
        ("V0 propre", |_| {}, "ok/ok"),
        (
            "V1 8 anciens corrompus, shard 0",
            |r| corrupt_old(&shard_dir(r, 0), 8),
            "échec/ok",
        ),
        (
            "V2 8 anciens corrompus, 4 shards",
            |r| (0..SHARDS).for_each(|s| corrupt_old(&shard_dir(r, s), 8)),
            "échec/ok",
        ),
        (
            "V3 shard 0 anciens corrompus + shard 1 dernier snapshot invalide (repli)",
            |r| {
                corrupt_old(&shard_dir(r, 0), 8);
                corrupt_latest_snapshot(&shard_dir(r, 1));
            },
            "échec/ok",
        ),
        (
            "V4 shard 1 dernier snapshot invalide + segment ancien nécessaire au repli corrompu",
            |r| {
                corrupt_latest_snapshot(&shard_dir(r, 1));
                corrupt_old(&shard_dir(r, 1), 1);
            },
            "échec/échec",
        ),
    ];
    for (name, mutate, expect) in variants {
        let mut ms: [Vec<f64>; 2] = [vec![], vec![]];
        let mut outcome = [String::new(), String::new()];
        for rep in 0..reps {
            for skip in if rep % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let work = root.join(format!("work-{skip}"));
                let _ = std::fs::remove_dir_all(&work);
                copy_dir(&root.join("data"), &work.join("data"));
                mutate(&work);
                std::env::set_var("SOLID_ENGINE_TEST_WAL_SKIP", if skip { "1" } else { "0" });
                eprintln!("C1S S4B5 TRIAL {name} skip={} rep={rep}", skip as u8);
                let t = Instant::now();
                let r = Server::start(config(&work));
                let dt = t.elapsed().as_secs_f64() * 1000.0;
                outcome[skip as usize] = match r {
                    Ok(server) => {
                        let mut c = Client::connect_tcp(server.tcp_addr().unwrap()).unwrap();
                        let after = views(&mut c, total);
                        let exact = after == before;
                        assert!(matches!(
                            c.call(&push_req(total + 1_000_000)).unwrap(),
                            Response::Push(_)
                        ));
                        server.shutdown();
                        ms[skip as usize].push(dt);
                        if exact {
                            "ok exact".into()
                        } else {
                            format!("ok INEXACT ({} sur {})", after.len(), before.len())
                        }
                    }
                    Err(e) => format!(
                        "échec explicite: {}",
                        format!("{e:?}").chars().take(90).collect::<String>()
                    ),
                };
                let _ = std::fs::remove_dir_all(&work);
            }
        }
        let med = |v: &mut Vec<f64>| {
            if v.is_empty() {
                f64::NAN
            } else {
                v.sort_by(|a, b| a.partial_cmp(b).unwrap());
                v[v.len() / 2]
            }
        };
        eprintln!(
            "C1S S4B5 RESULT [{name}] worker={worker} OFF: {} (start médiane {:.0} ms) | ON: {} (start médiane {:.0} ms) | attendu {expect}",
            outcome[0], med(&mut ms[0]), outcome[1], med(&mut ms[1])
        );
        let ok = |s: &str| s.starts_with("ok exact");
        let (e0, e1) = expect.split_once('/').unwrap();
        assert_eq!(
            ok(&outcome[0]),
            e0 == "ok",
            "{name} skip OFF : {}",
            outcome[0]
        );
        assert_eq!(
            ok(&outcome[1]),
            e1 == "ok",
            "{name} skip ON : {}",
            outcome[1]
        );
        assert!(
            !outcome.iter().any(|o| o.contains("INEXACT")),
            "{name} : récupération silencieusement inexacte"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}
