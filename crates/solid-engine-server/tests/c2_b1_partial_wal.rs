//! C2-F case B, campaign B1: partial WAL write (real ENOSPC on a disposable tmpfs, engine unmodified).
//! Question: can an operation that received Internal be found after restart, and can an operation
//! confirmed in strict mode disappear? The WAL is inspected byte by byte (valid prefix, partial tail).
//! Ignored by default; requires `SE_T7_DIR` and `SE_ISO_SMALL` on tmpfs <= 64 MiB (Linux container).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

type C = Client<std::net::TcpStream>;

fn stat_fs(dir: &Path, fmt: &str) -> String {
    let o = Command::new("stat")
        .args(["-f", "-c", fmt])
        .arg(dir)
        .output()
        .expect("stat");
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn guard(dir: &Path) {
    let v = stat_fs(dir, "%T %b %S");
    let p: Vec<&str> = v.split_whitespace().collect();
    assert!(
        p.len() == 3 && p[0] == "tmpfs",
        "REFUS : {dir:?} n'est pas un tmpfs ({v})"
    );
    let total = p[1].parse::<u64>().unwrap() * p[2].parse::<u64>().unwrap();
    assert!(total <= 64 << 20, "REFUS : tmpfs trop grand ({total} o)");
}

fn free_bytes(dir: &Path) -> u64 {
    let v = stat_fs(dir, "%f %S");
    let p: Vec<u64> = v.split_whitespace().map(|x| x.parse().unwrap()).collect();
    p[0] * p[1]
}

fn ballast(dir: &Path, leave: u64) {
    let _ = std::fs::remove_file(dir.join("ballast"));
    let free = free_bytes(dir);
    if free > leave + 4096 {
        let n = ((free - leave) / 4096 * 4096) as usize;
        std::fs::write(dir.join("ballast"), vec![0u8; n]).unwrap();
    }
}

fn cfg(root: &Path) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 1_000_000;
    cfg.jobs.completed_retention_ms = 3_600_000;
    cfg
}

fn preq(id: u128, payload: usize) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![9; payload],
    }
}

/// Contents of s0's WAL: valid complete records (seq, type, job) and invalid tail bytes.
struct Wal {
    recs: Vec<(u64, u8, u128)>,
    tail: usize,
    size: u64,
}

fn scan(dir: &Path) -> Wal {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with("wal-"))
        .collect();
    names.sort();
    let (mut recs, mut tail, mut size) = (vec![], 0, 0u64);
    for (i, n) in names.iter().enumerate() {
        let data = std::fs::read(dir.join(n)).unwrap();
        size += data.len() as u64;
        let mut off = 8.min(data.len());
        let last = i + 1 == names.len();
        while off < data.len() {
            let rest = &data[off..];
            let ok = rest.len() >= 32 && {
                let len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
                let total = 32 + len + 4;
                rest.len() >= total
                    && u32::from_le_bytes(rest[total - 4..total].try_into().unwrap())
                        == crc32fast::hash(&rest[..total - 4])
            };
            if !ok {
                assert!(last, "segment non terminal corrompu ({n} @ {off})");
                tail = rest.len();
                break;
            }
            let len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
            recs.push((
                u64::from_le_bytes(rest[8..16].try_into().unwrap()),
                rest[5],
                u128::from_le_bytes(rest[16..32].try_into().unwrap()),
            ));
            off += 32 + len + 4;
        }
    }
    Wal { recs, tail, size }
}

fn pushed(w: &Wal) -> BTreeSet<u128> {
    w.recs.iter().filter(|r| r.1 == 1).map(|r| r.2).collect()
}

fn present(c: &mut C, id: u128) -> bool {
    matches!(
        c.call(&Request::GetJob { job_id: id }),
        Ok(Response::Job(_))
    )
}

#[derive(Default, Clone, Copy, PartialEq)]
enum Out {
    #[default]
    Confirmed,
    Refused,
}

fn push_batch(c: &mut C, ids: &[u128], pl: usize, single: bool) -> Vec<Out> {
    let ok = |r: &std::result::Result<Response, _>| matches!(r, Ok(Response::Push(_)));
    if single {
        let r = c.call(&Request::PushJob(preq(ids[0], pl)));
        return vec![if ok(&r) { Out::Confirmed } else { Out::Refused }];
    }
    match c.call(&Request::PushBatch(
        ids.iter().map(|i| preq(*i, pl)).collect(),
    )) {
        Ok(Response::PushBatch(v)) => v
            .iter()
            .map(|x| {
                if x.is_ok() {
                    Out::Confirmed
                } else {
                    Out::Refused
                }
            })
            .collect(),
        _ => vec![Out::Refused; ids.len()],
    }
}

struct Report {
    tag: String,
    tail_before: usize,
    batch_present: usize,
    batch_refused: usize,
    failures: Vec<String>,
}

fn scenario(base: &Path, small: &Path, nb: usize, pl: usize, leave: u64) -> Report {
    let tag = format!("nb={nb} pl={pl} leave={leave}");
    let root = base.join("b1");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("data")).unwrap();
    guard(small);
    let _ = std::fs::remove_file(small.join("ballast"));
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
    std::fs::create_dir_all(small.join("shard-0")).unwrap();
    std::os::unix::fs::symlink(small.join("shard-0"), root.join("data/shard-0")).unwrap();
    let shard_dir = small.join("shard-0");
    let mut fails = vec![];
    let mut fail = |m: String| fails.push(format!("{tag} : {m}"));

    let srv = Server::start(cfg(&root)).expect("start");
    ballast(small, leave);
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let mut outcome: BTreeMap<u128, Out> = BTreeMap::new();
    let mut next = 1u128;
    let mut last_batch: Vec<u128> = vec![];
    loop {
        let ids: Vec<u128> = (0..nb as u128).map(|i| next + i).collect();
        next += nb as u128;
        let outs = push_batch(&mut c, &ids, pl, nb == 1);
        for (id, o) in ids.iter().zip(&outs) {
            outcome.insert(*id, *o);
        }
        if outs.contains(&Out::Refused) {
            last_batch = ids;
            break;
        }
        assert!(next < 200_000, "pas de saturation");
    }
    // After the failure: a new write must remain refused.
    let probe = next;
    let after = push_batch(&mut c, &[probe], 10, true)[0];
    outcome.insert(probe, after);
    if after == Out::Confirmed {
        fail("push confirmé après fail-stop".into());
    }
    drop(c);
    srv.shutdown();

    let confirmed: Vec<u128> = outcome
        .iter()
        .filter(|(_, o)| **o == Out::Confirmed)
        .map(|(i, _)| *i)
        .collect();
    let unconfirmed: Vec<u128> = outcome
        .iter()
        .filter(|(_, o)| **o == Out::Refused)
        .map(|(i, _)| *i)
        .collect();
    let w0 = scan(&shard_dir);
    let p0 = pushed(&w0);
    let batch_present = last_batch
        .iter()
        .filter(|i| outcome[i] == Out::Refused && p0.contains(i))
        .count();
    let batch_refused = last_batch
        .iter()
        .filter(|i| outcome[i] == Out::Refused)
        .count();
    // I-conf: everything confirmed is in the WAL's valid prefix.
    for id in &confirmed {
        if !p0.contains(id) {
            fail(format!("job confirmé {id} absent du WAL"));
        }
    }
    // I-dup: strictly increasing and contiguous seqs, no job pushed twice.
    if w0.recs.windows(2).any(|p| p[1].0 != p[0].0 + 1) {
        fail("seq non contiguës dans le WAL".into());
    }
    if p0.len() != w0.recs.iter().filter(|r| r.1 == 1).count() {
        fail("push dupliqué dans le WAL".into());
    }
    println!(
        "C2B1 [{tag}] avant redémarrage : {} records valides, queue invalide {} o, taille {} ; confirmés {} ; refusés {} (dans le WAL : {}) ; lot final : {} refusés, {} présents",
        w0.recs.len(),
        w0.tail,
        w0.size,
        confirmed.len(),
        unconfirmed.len(),
        unconfirmed.iter().filter(|i| p0.contains(i)).count(),
        batch_refused,
        batch_present
    );

    // Restart 1 with space: the partial tail is handled, nothing confirmed disappears.
    let _ = std::fs::remove_file(small.join("ballast"));
    let mut states: Vec<BTreeSet<u128>> = vec![];
    for round in 1..=2 {
        let srv = Server::start(cfg(&root)).expect("restart");
        let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
        let live: BTreeSet<u128> = outcome
            .keys()
            .copied()
            .filter(|i| present(&mut c, *i))
            .collect();
        for id in &confirmed {
            if !live.contains(id) {
                fail(format!("redémarrage {round} : job confirmé {id} perdu"));
            }
        }
        for id in outcome.keys() {
            if live.contains(id) != (p0.contains(id) || (round == 2 && *id == next + 1)) {
                fail(format!(
                    "redémarrage {round} : job {id} {} alors que le WAL valide dit le contraire",
                    if live.contains(id) {
                        "présent"
                    } else {
                        "absent"
                    }
                ));
            }
        }
        if round == 1 {
            let extra = next + 1;
            if !matches!(
                c.call(&Request::PushJob(preq(extra, 10))),
                Ok(Response::Push(_))
            ) {
                fail("push refusé après redémarrage avec espace libre".into());
            }
            outcome.insert(extra, Out::Confirmed);
        }
        drop(c);
        srv.shutdown();
        let w = scan(&shard_dir);
        if w.tail != 0 {
            fail(format!(
                "redémarrage {round} : queue invalide de {} o encore présente",
                w.tail
            ));
        }
        if !w.recs.starts_with(&w0.recs) {
            fail(format!(
                "redémarrage {round} : le préfixe valide du WAL a changé"
            ));
        }
        println!("C2B1 [{tag}] redémarrage {round} : {} records, queue {} o, {} jobs vivants parmi {} connus", w.recs.len(), w.tail, live.len(), outcome.len());
        states.push(live);
    }
    if states[0]
        != states[1]
            .iter()
            .copied()
            .filter(|i| *i != next + 1)
            .collect::<BTreeSet<_>>()
    {
        fail("état différent entre les deux redémarrages (idempotence)".into());
    }
    Report {
        tag,
        tail_before: w0.tail,
        batch_present,
        batch_refused,
        failures: fails,
    }
}

#[test]
#[ignore]
fn c2_b1_partial_wal() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let mut reports = vec![];
    for &nb in &[1usize, 5, 20] {
        for &pl in &[37usize, 300, 1000, 2500] {
            reports.push(scenario(&base, &small, nb, pl, 20_000));
        }
    }
    let partial = reports.iter().filter(|r| r.tail_before > 0).count();
    let clean_with_present = reports
        .iter()
        .filter(|r| r.tail_before == 0 && r.batch_present > 0)
        .count();
    let clean_none = reports
        .iter()
        .filter(|r| r.tail_before == 0 && r.batch_present == 0)
        .count();
    let batch_mixed = reports
        .iter()
        .filter(|r| r.batch_refused > 1 && r.batch_present > 0 && r.batch_present < r.batch_refused)
        .count();
    println!("C2B1 BILAN : {} scénarios ; queue partielle observée {partial} (B1.2) ; queue nulle avec refusés présents {clean_with_present} (B1.3) ; queue nulle sans refusé présent {clean_none} (B1.1) ; lots à préfixe partiel {batch_mixed} (B1.4)", reports.len());
    let all: Vec<&String> = reports.iter().flat_map(|r| &r.failures).collect();
    for f in &all {
        println!("C2B1 ÉCHEC {f}");
    }
    println!(
        "C2B1 conclusif B1.2 (écriture partielle réellement produite) : {}",
        if partial > 0 {
            "OUI"
        } else {
            "NON (aucune queue partielle produite)"
        }
    );
    assert!(all.is_empty(), "{} invariants violés", all.len());
    let _ = &reports[0].tag;
}
