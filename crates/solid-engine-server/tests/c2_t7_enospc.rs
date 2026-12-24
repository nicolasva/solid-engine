//! E9-H3 C2-T7: real ENOSPC on a disposable tmpfs (Linux container). Engine unmodified, no dm-error.
//! REFUSES to run outside a size-limited tmpfs: `SE_T7_DIR` variable required, type `tmpfs` and
//! size <= 64 MiB checked with `stat -f`. Results on stdout only (never written to the full volume).
//! Central criterion: every operation confirmed in strict mode is found again after recovery.
mod full_disk;
#[path = "full_disk/mount.rs"]
mod mount;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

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
    println!(
        "C2T7 garde : {dir:?} tmpfs, taille totale {total} o ({} MiB)",
        total >> 20
    );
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

fn cfg(root: &Path, shards: usize, snapshot_every: u64) -> Config {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = shards;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = snapshot_every;
    cfg.jobs.completed_retention_ms = 3_600_000;
    cfg
}

/// Restart after a full disk, with the operator procedure for the incomplete records.
fn restart(root: &Path, shards: usize) -> Server {
    full_disk::start_after_full_disk(&root.join("data"), shards, || {
        Server::start(cfg(root, shards, 300)).map_err(|e| e.to_string())
    })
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

#[derive(Clone, Copy)]
enum Mode {
    Single(usize),
    Batch(usize, usize),
}

#[derive(Default)]
struct Outcome {
    confirmed: Vec<u128>,
    attempted: Vec<u128>,
    errs: Vec<String>,
    disconnects: usize,
}

fn client_loop(
    addr: std::net::SocketAddr,
    first: u128,
    step: u128,
    mode: Mode,
    out: Arc<Mutex<Outcome>>,
) {
    let mut c: C = Client::connect_tcp(addr).unwrap();
    let mut id = first;
    for _ in 0..200_000 {
        let (req, ids): (Request, Vec<u128>) = match mode {
            Mode::Single(p) => (Request::PushJob(preq(id, p)), vec![id]),
            Mode::Batch(n, p) => {
                let ids: Vec<u128> = (0..n as u128).map(|k| id + k * step).collect();
                (
                    Request::PushBatch(ids.iter().map(|i| preq(*i, p)).collect()),
                    ids,
                )
            }
        };
        id += step * ids.len() as u128;
        out.lock().unwrap().attempted.extend(&ids);
        match c.call(&req) {
            Ok(Response::Push(_)) => out.lock().unwrap().confirmed.extend(&ids),
            Ok(Response::PushBatch(v)) => {
                let mut o = out.lock().unwrap();
                for (i, r) in ids.iter().zip(v) {
                    match r {
                        Ok(_) => o.confirmed.push(*i),
                        Err(e) => o.errs.push(e.message.clone()),
                    }
                }
                if o.errs.len() >= ids.len() {
                    return;
                }
            }
            Ok(Response::Error(e)) => {
                out.lock()
                    .unwrap()
                    .errs
                    .push(format!("{:?}: {}", e.code, e.message));
                return;
            }
            Ok(_) => {}
            Err(_) => {
                out.lock().unwrap().disconnects += 1;
                return;
            }
        }
    }
}

#[derive(Default, Debug)]
struct WalShape {
    segs: usize,
    bytes: u64,
    records: u64,
    torn_bytes: u64,
    header_only_segments: usize,
    short_segments: usize,
}

fn wal_shape(root: &Path, shards: usize) -> WalShape {
    let mut w = WalShape::default();
    for sh in 0..shards {
        let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) else {
            continue;
        };
        for e in rd
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
        {
            let d = std::fs::read(e.path()).unwrap();
            w.segs += 1;
            w.bytes += d.len() as u64;
            if d.len() < 8 {
                w.short_segments += 1;
                w.torn_bytes += d.len() as u64;
                continue;
            }
            if d.len() == 8 {
                w.header_only_segments += 1;
            }
            let mut off = 8usize;
            while off + 36 <= d.len() {
                let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                if off + 36 + len > d.len() {
                    break;
                }
                off += 36 + len;
                w.records += 1;
            }
            w.torn_bytes += (d.len() - off) as u64;
        }
    }
    w
}

fn listing(root: &Path, shards: usize) -> String {
    let mut v = vec![];
    for sh in 0..shards {
        if let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) {
            let mut f: Vec<_> = rd
                .flatten()
                .map(|e| {
                    (
                        e.file_name().to_string_lossy().to_string(),
                        e.metadata().map(|m| m.len()).unwrap_or(0),
                    )
                })
                .collect();
            f.sort();
            let shown: Vec<String> = f.iter().map(|(n, l)| format!("{n}={l}")).collect();
            v.push(format!("shard-{sh}: [{}]", shown.join(", ")));
        }
    }
    v.join(" ; ")
}

/// (Job responses, NotFound, other errors by code, unconfirmed ones present)
struct Check {
    found: usize,
    not_found: usize,
    other: std::collections::BTreeMap<String, usize>,
    extra: usize,
}

fn verify(
    root: &Path,
    shards: usize,
    snap: u64,
    o: &Outcome,
) -> std::result::Result<Check, String> {
    let srv = Server::start(cfg(root, shards, snap)).map_err(|e| e.to_string())?;
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let mut k = Check {
        found: 0,
        not_found: 0,
        other: Default::default(),
        extra: 0,
    };
    for id in &o.confirmed {
        match c.call(&Request::GetJob { job_id: *id }) {
            Ok(Response::Job(_)) => k.found += 1,
            Ok(Response::Error(e)) if e.code == ErrorCode::NotFound => k.not_found += 1,
            Ok(Response::Error(e)) => *k.other.entry(format!("{:?}", e.code)).or_default() += 1,
            other => {
                *k.other
                    .entry(format!("{other:?}").chars().take(30).collect())
                    .or_default() += 1
            }
        }
    }
    let cs: std::collections::HashSet<_> = o.confirmed.iter().collect();
    k.extra = o
        .attempted
        .iter()
        .filter(|i| {
            !cs.contains(i)
                && matches!(
                    c.call(&Request::GetJob { job_id: **i }),
                    Ok(Response::Job(_))
                )
        })
        .count();
    drop(c);
    srv.shutdown();
    Ok(k)
}

static FAILS: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Case {
    name: &'static str,
    shards: usize,
    clients: usize,
    mode: Mode,
    leave: Option<u64>,
    rotate: Option<(u64, u64)>,
    snap: u64,
}

fn run(base: &Path, c: &Case) -> std::result::Result<(), String> {
    match c.rotate {
        Some((r, h)) => {
            std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", r.to_string());
            std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", h.to_string());
        }
        None => {
            std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
            std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
        }
    }
    let root = base.join(c.name);
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    if let Some(l) = c.leave {
        ballast(base, l);
    }
    let free0 = free_bytes(base);
    let srv = Server::start(cfg(&root, c.shards, c.snap))
        .map_err(|e| format!("démarrage initial : {e}"))?;
    let out = Arc::new(Mutex::new(Outcome::default()));
    let addr = srv.tcp_addr().unwrap();
    let hs: Vec<_> = (0..c.clients)
        .map(|k| {
            let o = out.clone();
            let mode = c.mode;
            let n = c.clients as u128;
            std::thread::spawn(move || client_loop(addr, 1 + k as u128, n, mode, o))
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let o = std::mem::take(&mut *out.lock().unwrap());
    let free_end = free_bytes(base);
    let w1 = wal_shape(&root, c.shards);
    // Server state after fail-stop: read and write
    let mut probe = Client::connect_tcp(addr).unwrap();
    let after_get = match probe.call(&Request::GetJob {
        job_id: o.confirmed.first().copied().unwrap_or(1),
    }) {
        Ok(Response::Error(e)) => format!("Error({:?})", e.code),
        Ok(Response::Job(_)) => "Job(visible)".into(),
        Ok(_) => "autre".into(),
        Err(_) => "déconnecté".into(),
    };
    let after_push = match probe.call(&Request::PushJob(preq(u128::MAX - 1, 8))) {
        Ok(Response::Error(e)) => format!("Error({:?})", e.code),
        Ok(Response::Push(_)) => "ACCEPTÉ".into(),
        Ok(_) => "autre".into(),
        Err(_) => "déconnecté".into(),
    };
    drop(probe);
    srv.shutdown();
    let w2 = wal_shape(&root, c.shards);
    if std::env::var("SE_T7_LIST").is_ok() {
        println!(
            "C2T7 {:<6} fichiers après arrêt : {}",
            c.name,
            listing(&root, c.shards)
        );
    }
    let mut kinds = std::collections::BTreeMap::<String, usize>::new();
    for e in &o.errs {
        let k = if e.contains("sync") {
            "sync"
        } else if e.contains("write") {
            "write"
        } else {
            "autre"
        };
        *kinds.entry(k.to_string()).or_default() += 1;
    }
    println!(
        "C2T7 {:<6} libre au départ={free0} fin={free_end} | tentées={} confirmées={} erreurs={} {kinds:?} déconnexions={} | 1er message : {}",
        c.name,
        o.attempted.len(),
        o.confirmed.len(),
        o.errs.len(),
        o.disconnects,
        o.errs.first().map(|s| s.as_str()).unwrap_or("-")
    );
    println!(
        "C2T7 {:<6} WAL avant arrêt : segments={} octets={} records valides={} queue incomplète={} o segments en-tête seul={} courts={} ; après arrêt : octets={} ; shard après fail-stop : GetJob={after_get}, nouveau push={after_push}",
        c.name, w1.segs, w1.bytes, w1.records, w1.torn_bytes, w1.header_only_segments, w1.short_segments, w2.bytes
    );
    // Restarts 1 and 2 on the volume as-is (full), then after freeing space.
    let report = |label: &str, r: std::result::Result<Check, String>| match r {
        Ok(k) => {
            let w = wal_shape(&root, c.shards);
            println!(
                "C2T7 {:<6} {label} : démarrage OK ; confirmées retrouvées={} NotFound={} autres erreurs={:?} ; non confirmées présentes={} ; WAL octets={} records={} queue={}",
                c.name, k.found, k.not_found, k.other, k.extra, w.bytes, w.records, w.torn_bytes
            );
            if k.not_found > 0 {
                println!(
                    "C2T7 {:<6} BLOQUANT : {} opérations confirmées perdues",
                    c.name, k.not_found
                );
                FAILS.lock().unwrap().push(c.name.to_string());
            }
            Some(k)
        }
        Err(e) => {
            println!(
                "C2T7 {:<6} {label} : démarrage REFUSÉ explicitement : {e}",
                c.name
            );
            None
        }
    };
    let mut all_found = false;
    for n in 1..=2 {
        let r = verify(&root, c.shards, c.snap, &o);
        if let Some(k) = report(&format!("redémarrage {n} (volume saturé)"), r) {
            all_found |= k.found == o.confirmed.len();
        }
        if std::env::var("SE_T7_LIST").is_ok() {
            println!("C2T7 {:<6} fichiers : {}", c.name, listing(&root, c.shards));
        }
    }
    if !all_found {
        // Operator frees space: ballast, then orphan snapshot .tmp files.
        let _ = std::fs::remove_file(base.join("ballast"));
        let mut freed = 0u64;
        for sh in 0..c.shards {
            if let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) {
                for e in rd
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
                {
                    freed += e.metadata().map(|m| m.len()).unwrap_or(0);
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        println!(
            "C2T7 {:<6} espace libéré par l'opérateur : fichiers .tmp={freed} o",
            c.name
        );
        let r = verify(&root, c.shards, c.snap, &o);
        let _ = report(
            "redémarrage après libération d'espace (snapshots actifs)",
            r,
        );
        // Data integrity only: same volume, snapshot cadence disabled by configuration.
        let r = verify(&root, c.shards, 0, &o);
        if let Some(k) = report("redémarrage, snapshots désactivés (intégrité)", r) {
            if k.found != o.confirmed.len() {
                println!(
                    "C2T7 {:<6} NON RÉSOLU : retrouvées {} sur {}",
                    c.name,
                    k.found,
                    o.confirmed.len()
                );
                FAILS.lock().unwrap().push(format!("{}-integrity", c.name));
            }
        }
    }
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_file(base.join("ballast"));
    Ok(())
}

#[test]
#[ignore]
fn c2_t7_enospc() {
    let base =
        PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR (tmpfs jetable) obligatoire"));
    guard(&base);
    let only = std::env::var("SE_T7_ONLY").ok();
    let cases = vec![
        Case {
            name: "A",
            shards: 1,
            clients: 1,
            mode: Mode::Single(100),
            leave: None,
            rotate: None,
            snap: 0,
        },
        Case {
            name: "B",
            shards: 1,
            clients: 1,
            mode: Mode::Batch(64, 1000),
            leave: None,
            rotate: None,
            snap: 0,
        },
        Case {
            name: "C1",
            shards: 1,
            clients: 1,
            mode: Mode::Single(100),
            leave: Some(60 << 10),
            rotate: Some((16 << 10, 32 << 10)),
            snap: 0,
        },
        Case {
            name: "C2",
            shards: 1,
            clients: 1,
            mode: Mode::Single(100),
            leave: Some(90 << 10),
            rotate: Some((16 << 10, 32 << 10)),
            snap: 0,
        },
        Case {
            name: "C3",
            shards: 1,
            clients: 1,
            mode: Mode::Single(100),
            leave: Some(130 << 10),
            rotate: Some((16 << 10, 32 << 10)),
            snap: 0,
        },
        Case {
            name: "G",
            shards: 4,
            clients: 4,
            mode: Mode::Single(100),
            leave: None,
            rotate: None,
            snap: 0,
        },
        Case {
            name: "G-rot",
            shards: 4,
            clients: 4,
            mode: Mode::Single(100),
            leave: None,
            rotate: Some((16 << 10, 32 << 10)),
            snap: 0,
        },
        Case {
            name: "F",
            shards: 1,
            clients: 1,
            mode: Mode::Single(100),
            leave: None,
            rotate: Some((32 << 10, 64 << 10)),
            snap: 300,
        },
        Case {
            name: "F4",
            shards: 4,
            clients: 4,
            mode: Mode::Single(100),
            leave: None,
            rotate: Some((32 << 10, 64 << 10)),
            snap: 300,
        },
    ];
    for c in &cases {
        if only
            .as_deref()
            .is_some_and(|o| !o.split(',').any(|x| x == c.name))
        {
            continue;
        }
        guard(&base);
        if let Err(e) = run(&base, c) {
            println!("C2T7 {} : ERREUR DU TEST : {e}", c.name);
        }
    }
    let f = FAILS.lock().unwrap();
    assert!(
        f.is_empty(),
        "BLOQUANT : opérations confirmées perdues dans {f:?}"
    );
}

// ---------------------------------------------------------------------------------------------------------------
// T7-H: snapshot.tmp lifecycle, free-space threshold and restart. Fixtures copied from a second
// disposable tmpfs (`SE_T7_KEEP`); the engine is not modified.
// ---------------------------------------------------------------------------------------------------------------

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap().flatten() {
        let to = dst.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), to).unwrap();
        }
    }
}

fn state(base: &Path, root: &Path, shards: usize) -> String {
    let mut v = vec![];
    for sh in 0..shards {
        let (mut tmp, mut snap, mut ns, mut wal) = (0u64, 0u64, 0, 0u64);
        if let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().to_string();
                let l = e.metadata().map(|m| m.len()).unwrap_or(0);
                if n.ends_with(".tmp") {
                    tmp += l;
                } else if n.starts_with("snap-") {
                    snap += l;
                    ns += 1;
                } else if n.starts_with("wal-") {
                    wal += l;
                }
            }
        }
        v.push(format!("s{sh}[tmp={tmp} snap={snap}({ns}) wal={wal}]"));
    }
    format!("libre={} {}", free_bytes(base), v.join(" "))
}

/// Starts, waits, queries all confirmed jobs per shard, records file state, stops.
fn start_probe(
    base: &Path,
    root: &Path,
    shards: usize,
    snap: u64,
    o: &Outcome,
    label: &str,
    name: &str,
) -> usize {
    let srv = match Server::start(cfg(root, shards, snap)) {
        Ok(s) => s,
        Err(e) => {
            println!(
                "C2T7H {name:<4} {label} : démarrage REFUSÉ : {e} | {}",
                state(base, root, shards)
            );
            return 0;
        }
    };
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let mut per = vec![(0usize, 0usize, 0usize); shards]; // (found, Internal, NotFound/other)
    for id in &o.confirmed {
        let sh = shard_for(1, &id.to_le_bytes(), shards);
        match c.call(&Request::GetJob { job_id: *id }) {
            Ok(Response::Job(_)) => per[sh].0 += 1,
            Ok(Response::Error(e)) if e.code == ErrorCode::Internal => per[sh].1 += 1,
            _ => per[sh].2 += 1,
        }
    }
    let during = state(base, root, shards);
    drop(c);
    srv.shutdown();
    let found: usize = per.iter().map(|p| p.0).sum();
    let lost: usize = per.iter().map(|p| p.2).sum();
    println!(
        "C2T7H {name:<4} {label} : démarrage OK ; retrouvées={found}/{} perdues(NotFound/autre)={lost} ; par shard (ok,Internal,perdu)={per:?}\nC2T7H {name:<4}   fichiers pendant : {during}\nC2T7H {name:<4}   fichiers après arrêt : {}",
        o.confirmed.len(),
        state(base, root, shards)
    );
    if lost > 0 {
        FAILS.lock().unwrap().push(format!("H-{name}-{label}"));
    }
    found
}

fn gen_fixture(base: &Path, keep: &Path, name: &str, shards: usize) -> Outcome {
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", (32u64 << 10).to_string());
    std::env::set_var(
        "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
        (64u64 << 10).to_string(),
    );
    let root = base.join("gen");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    ballast(base, 8 << 20); // same free space as T7's 8 MiB tmpfs
    let srv = Server::start(cfg(&root, shards, 300)).unwrap();
    let out = Arc::new(Mutex::new(Outcome::default()));
    let addr = srv.tcp_addr().unwrap();
    let hs: Vec<_> = (0..shards)
        .map(|k| {
            let o = out.clone();
            let n = shards as u128;
            std::thread::spawn(move || client_loop(addr, 1 + k as u128, n, Mode::Single(100), o))
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    srv.shutdown();
    let o = std::mem::take(&mut *out.lock().unwrap());
    let dst = keep.join(name);
    let _ = std::fs::remove_dir_all(&dst);
    copy_dir(&root.join("data"), &dst);
    println!(
        "C2T7H {name:<4} fixture : confirmées={} erreurs={} 1er msg={} | {}",
        o.confirmed.len(),
        o.errs.len(),
        o.errs.first().map(|s| s.as_str()).unwrap_or("-"),
        state(base, &root, shards)
    );
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_file(base.join("ballast"));
    o
}

fn prepare(base: &Path, keep: &Path, name: &str, remove_tmp: bool, leave: u64) -> PathBuf {
    let _ = std::fs::remove_file(base.join("ballast"));
    let root = base.join("work");
    let _ = std::fs::remove_dir_all(&root);
    copy_dir(&keep.join(name), &root.join("data"));
    if remove_tmp {
        for sh in std::fs::read_dir(root.join("data"))
            .unwrap()
            .flatten()
            .filter(|e| e.path().is_dir())
        {
            for e in std::fs::read_dir(sh.path()).unwrap().flatten() {
                if e.file_name().to_string_lossy().ends_with(".tmp") {
                    std::fs::remove_file(e.path()).unwrap();
                }
            }
        }
    }
    ballast(base, leave);
    root
}

#[test]
#[ignore]
fn c2_t7h_snapshot_restart() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    let keep = PathBuf::from(std::env::var("SE_T7_KEEP").expect("SE_T7_KEEP"));
    guard(&base);
    guard(&keep);
    let only = std::env::var("SE_T7_ONLY").ok();
    for (name, shards) in [("F", 1usize), ("F4", 4)] {
        if only
            .as_deref()
            .is_some_and(|o| !o.split(',').any(|x| x == name))
        {
            continue;
        }
        let o = gen_fixture(&base, &keep, name, shards);
        let snap_total: u64 = (0..shards)
            .flat_map(|s| {
                std::fs::read_dir(keep.join(name).join(format!("shard-{s}")))
                    .unwrap()
                    .flatten()
            })
            .filter(|e| e.file_name().to_string_lossy().ends_with(".snap"))
            .map(|e| e.metadata().unwrap().len())
            .sum();
        let tmp_total: u64 = (0..shards)
            .flat_map(|s| {
                std::fs::read_dir(keep.join(name).join(format!("shard-{s}")))
                    .unwrap()
                    .flatten()
            })
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .map(|e| e.metadata().unwrap().len())
            .sum();
        println!("C2T7H {name:<4} fixture : snapshots={snap_total} o, .tmp={tmp_total} o");
        // H1: as-is (full volume, .tmp present), 3 successive restarts, snapshots enabled.
        let root = prepare(&base, &keep, name, false, 0);
        println!(
            "C2T7H {name:<4} H1 avant redémarrage : {}",
            state(&base, &root, shards)
        );
        for n in 1..=3 {
            start_probe(
                &base,
                &root,
                shards,
                300,
                &o,
                &format!("H1 redémarrage {n}"),
                name,
            );
        }
        // H3: same copies, snapshots disabled; then .tmp removed by the operator at equivalent free space.
        let root = prepare(&base, &keep, name, false, 0);
        start_probe(&base, &root, shards, 0, &o, "H3 snapshots désactivés", name);
        let root = prepare(&base, &keep, name, true, tmp_total);
        println!(
            "C2T7H {name:<4} H3 .tmp retiré (libre = celui que le moteur récupère) : {}",
            state(&base, &root, shards)
        );
        start_probe(
            &base,
            &root,
            shards,
            300,
            &o,
            "H3 .tmp retiré, snapshots actifs",
            name,
        );
        // H2: free-space sweep at restart (.tmp removed), 1 restart each then a second one.
        let s = snap_total.max(1);
        for (lbl, t) in [
            ("0", 0u64),
            ("S/2", s / 2),
            ("S-64Ko", s.saturating_sub(64 << 10)),
            ("S", s),
            ("S+64Ko", s + (64 << 10)),
            ("S+256Ko", s + (256 << 10)),
            ("2S", 2 * s),
            ("4S", 4 * s),
        ] {
            let root = prepare(&base, &keep, name, true, t);
            let before = state(&base, &root, shards);
            let a = start_probe(
                &base,
                &root,
                shards,
                300,
                &o,
                &format!("H2 libre={lbl} ({t} o) redémarrage 1 [{before}]"),
                name,
            );
            if a < o.confirmed.len() {
                start_probe(
                    &base,
                    &root,
                    shards,
                    300,
                    &o,
                    &format!("H2 libre={lbl} redémarrage 2"),
                    name,
                );
            }
        }
        let _ = std::fs::remove_dir_all(base.join("work"));
        let _ = std::fs::remove_file(base.join("ballast"));
    }
    let f = FAILS.lock().unwrap();
    assert!(f.is_empty(), "BLOQUANT : confirmées perdues {f:?}");
}

// ---------------------------------------------------------------------------------------------------------------
// F8: visibility, availability and consistency after fail-stop (A/B: fsync error injection; C-H: real ENOSPC).
// ---------------------------------------------------------------------------------------------------------------
use solid_engine_protocol::{read_frame, write_frame};
use solid_engine_storage::{HOLD_SYNC, INJECT_IO_ERROR, SYNC_BLOCKED};
use std::net::TcpStream;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

fn show<E: std::fmt::Debug>(r: &std::result::Result<Response, E>) -> String {
    let s = match r {
        Ok(Response::Error(e)) => format!("Error({:?}: {})", e.code, e.message),
        Ok(x) => format!("{x:?}"),
        Err(e) => format!("E/S: {e:?}"),
    };
    s.chars().take(150).collect()
}

fn raw_send(s: &mut TcpStream, rid: u64, req: &Request) {
    write_frame(s, &req.to_frame(rid)).unwrap();
}

fn raw_recv(s: &mut TcpStream, wait: Duration) -> Option<Response> {
    s.set_read_timeout(Some(wait)).unwrap();
    let f = read_frame(s, 1 << 20).ok()?;
    Some(Response::decode(f.msg_type, &f.body).unwrap())
}

fn shown(r: Option<Response>) -> String {
    match r {
        None => "(rien : réponse retenue)".into(),
        Some(x) => show::<()>(&Ok(x)),
    }
}

fn wait_blocked() {
    let d = Instant::now() + Duration::from_secs(5);
    while SYNC_BLOCKED.load(SeqCst) & 1 == 0 {
        assert!(Instant::now() < d, "writer non bloqué");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn get(c: &mut C, id: u128) -> String {
    show(&c.call(&Request::GetJob { job_id: id }))
}

fn matrix(tag: &str, c: &mut C, ids: &[(&str, u128)], new_id: u128) {
    for (l, id) in ids {
        println!("C2F8 {tag} GetJob({l}) = {}", get(c, *id));
    }
    println!(
        "C2F8 {tag} Stats = {}",
        show(&c.call(&Request::GetQueueStats {
            channel_id: Some(1)
        }))
    );
    println!(
        "C2F8 {tag} Claim = {}",
        show(&c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 30_000,
            wait_ms: 0
        }))
    );
    println!(
        "C2F8 {tag} Push(nouveau {new_id}) = {}",
        show(&c.call(&Request::PushJob(preq(new_id, 8))))
    );
    println!("C2F8 {tag} GetJob(nouveau) = {}", get(c, new_id));
}

fn f8_ab(base: &Path) {
    // A: fsync held then released without error; B: fsync held then injected failure.
    for (tag, fault) in [("A", false), ("B", true)] {
        let root = base.join(format!("f8{tag}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let srv = Server::start(cfg(&root, 1, 0)).unwrap();
        let addr = srv.tcp_addr().unwrap();
        let mut c: C = Client::connect_tcp(addr).unwrap();
        println!(
            "C2F8 {tag} push 100 confirmé : {}",
            show(&c.call(&Request::PushJob(preq(100, 8))))
        );
        HOLD_SYNC.store(1, SeqCst);
        let mut w = TcpStream::connect(addr).unwrap();
        raw_send(&mut w, 1, &Request::PushJob(preq(1, 8)));
        wait_blocked();
        println!(
            "C2F8 {tag} [fsync retenu, push 1 non ACKé] GetJob(1) = {}",
            get(&mut c, 1)
        );
        println!(
            "C2F8 {tag} [fsync retenu] Stats = {}",
            show(&c.call(&Request::GetQueueStats {
                channel_id: Some(1)
            }))
        );
        let mut cl = TcpStream::connect(addr).unwrap();
        raw_send(
            &mut cl,
            1,
            &Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 30_000,
                wait_ms: 0,
            },
        );
        println!(
            "C2F8 {tag} [fsync retenu] réponse du Claim = {}",
            shown(raw_recv(&mut cl, Duration::from_millis(300)))
        );
        println!(
            "C2F8 {tag} [fsync retenu] ACK du push 1 = {}",
            shown(raw_recv(&mut w, Duration::from_millis(300)))
        );
        if fault {
            INJECT_IO_ERROR.store(true, SeqCst);
        }
        HOLD_SYNC.store(0, SeqCst);
        println!(
            "C2F8 {tag} [libéré] ACK du push 1 = {}",
            shown(raw_recv(&mut w, Duration::from_secs(5)))
        );
        println!(
            "C2F8 {tag} [libéré] réponse du Claim = {}",
            shown(raw_recv(&mut cl, Duration::from_secs(5)))
        );
        matrix(
            &format!("{tag} après"),
            &mut c,
            &[("100 confirmé", 100), ("1 non confirmé", 1)],
            2,
        );
        INJECT_IO_ERROR.store(false, SeqCst);
        drop((c, w, cl));
        srv.shutdown();
        let srv = Server::start(cfg(&root, 1, 0)).unwrap();
        let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
        println!("C2F8 {tag} redémarrage : GetJob(100)={}", get(&mut c, 100));
        println!("C2F8 {tag} redémarrage : GetJob(1)={}", get(&mut c, 1));
        println!("C2F8 {tag} redémarrage : GetJob(2)={}", get(&mut c, 2));
        println!(
            "C2F8 {tag} redémarrage : Stats={}",
            show(&c.call(&Request::GetQueueStats {
                channel_id: Some(1)
            }))
        );
        drop(c);
        srv.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }
}

fn id_for_shard(k: usize, shards: usize, from: u128) -> u128 {
    (from..)
        .find(|i| shard_for(1, &i.to_le_bytes(), shards) == k)
        .unwrap()
}

fn timeline(
    base: &Path,
    root: &Path,
    shards: usize,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> std::thread::JoinHandle<Vec<String>> {
    let (base, root) = (base.to_path_buf(), root.to_path_buf());
    std::thread::spawn(move || {
        let t0 = Instant::now();
        let (mut last, mut out) = (String::new(), vec![]);
        while !stop.load(SeqCst) {
            let s = state(&base, &root, shards);
            let s = s
                .split_once(' ')
                .map(|x| x.1.to_string())
                .unwrap_or_default();
            if s != last {
                out.push(format!("t+{:>5}ms {s}", t0.elapsed().as_millis()));
                last = s;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        out
    })
}

fn f8_enospc(base: &Path, keep: &Path) {
    let shards = 4;
    let o = gen_fixture(base, keep, "F8", shards);
    let by_shard = |k: usize| {
        o.confirmed
            .iter()
            .copied()
            .find(|i| shard_for(1, &i.to_le_bytes(), shards) == k)
            .unwrap()
    };
    let new_ids: Vec<u128> = (0..shards)
        .map(|k| id_for_shard(k, shards, 50_000_000 + 1000 * k as u128))
        .collect();

    // C/D/E/H: restart at 0 bytes free, per-shard readout, file timeline.
    let root = prepare(base, keep, "F8", false, 0);
    println!(
        "C2F8 C avant redémarrage : {} | {}",
        state(base, &root, shards),
        listing(&root, shards)
    );
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tl = timeline(base, &root, shards, stop.clone());
    // Without a free byte the start can be refused (the new incarnation must be durable first): the space is then freed.
    let srv = Server::start(cfg(&root, shards, 300)).unwrap_or_else(|refusal| {
        println!("C2F8 C démarrage sans espace refusé : {refusal}");
        let _ = std::fs::remove_file(base.join("ballast"));
        restart(&root, shards)
    });
    println!("C2F8 C Server::start = OK (processus démarré)");
    std::thread::sleep(Duration::from_millis(1500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    for k in 0..shards {
        println!(
            "C2F8 C shard {k} GetJob(confirmé {}) = {}",
            by_shard(k),
            get(&mut c, by_shard(k))
        );
    }
    println!(
        "C2F8 C Stats(canal 1) = {}",
        show(&c.call(&Request::GetQueueStats {
            channel_id: Some(1)
        }))
    );
    println!(
        "C2F8 C Claim(canal 1) = {}",
        show(&c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 30_000,
            wait_ms: 0
        }))
    );
    let mut accepted = vec![];
    for (k, &id) in new_ids.iter().enumerate().take(shards) {
        let r = c.call(&Request::PushJob(preq(id, 8)));
        if matches!(r, Ok(Response::Push(_))) {
            accepted.push(id);
        }
        println!("C2F8 D shard {k} Push({}) = {}", id, show(&r));
    }
    // F: space freed without restart.
    let _ = std::fs::remove_file(base.join("ballast"));
    println!(
        "C2F8 F espace libéré sans redémarrage : libre={}",
        free_bytes(base)
    );
    std::thread::sleep(Duration::from_millis(1000));
    for k in 0..shards {
        let id = id_for_shard(k, shards, 60_000_000 + 1000 * k as u128);
        let r = c.call(&Request::PushJob(preq(id, 8)));
        println!(
            "C2F8 F shard {k} Push({id}) après libération = {}",
            show(&r)
        );
        println!(
            "C2F8 F shard {k} GetJob(confirmé) après libération = {}",
            get(&mut c, by_shard(k))
        );
    }
    drop(c);
    stop.store(true, SeqCst);
    for l in tl.join().unwrap() {
        println!("C2F8 H chronologie fichiers : {l}");
    }
    srv.shutdown();
    println!("C2F8 F après arrêt : {}", listing(&root, shards));
    // Restart with space: everything must be found, including pushes accepted by healthy shards.
    let srv = restart(&root, shards);
    std::thread::sleep(Duration::from_millis(1500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let found = o
        .confirmed
        .iter()
        .filter(|i| {
            matches!(
                c.call(&Request::GetJob { job_id: **i }),
                Ok(Response::Job(_))
            )
        })
        .count();
    let acc = accepted
        .iter()
        .filter(|i| {
            matches!(
                c.call(&Request::GetJob { job_id: **i }),
                Ok(Response::Job(_))
            )
        })
        .count();
    let rej: Vec<u128> = new_ids
        .iter()
        .copied()
        .filter(|i| !accepted.contains(i))
        .collect();
    let rej_present = rej
        .iter()
        .filter(|i| {
            matches!(
                c.call(&Request::GetJob { job_id: **i }),
                Ok(Response::Job(_))
            )
        })
        .count();
    println!(
        "C2F8 E redémarrage avec espace : confirmées retrouvées={found}/{} ; push acceptés sur shards sains retrouvés={acc}/{} ; push refusés (Internal) présents={rej_present}/{}",
        o.confirmed.len(), accepted.len(), rej.len()
    );
    if found != o.confirmed.len() || acc != accepted.len() {
        FAILS.lock().unwrap().push("F8-E".into());
    }
    drop(c);
    srv.shutdown();

    // G: repeated restarts without space.
    let root = prepare(base, keep, "F8", false, 0);
    for n in 1..=3 {
        start_probe(
            base,
            &root,
            shards,
            300,
            &o,
            &format!("G redémarrage {n}"),
            "F8",
        );
    }
    let _ = std::fs::remove_dir_all(base.join("work"));
    let _ = std::fs::remove_file(base.join("ballast"));
}

#[test]
#[ignore]
fn c2_f8_failstop() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    let keep = PathBuf::from(std::env::var("SE_T7_KEEP").expect("SE_T7_KEEP"));
    guard(&base);
    guard(&keep);
    f8_ab(&base);
    f8_enospc(&base, &keep);
    let f = FAILS.lock().unwrap();
    assert!(f.is_empty(), "BLOQUANT {f:?}");
}

// F8-H: containment of a failing shard. shard-0 is on a small separate tmpfs (SE_ISO_SMALL);
// the other shards stay on SE_T7_DIR (free space).
//
// Contract while a shard has failed: push, claim and acknowledgment continue on the healthy shards. Lookups and
// cancellations by identifier, and the statistics, need the answer of every shard: they return `Internal` for every
// job, never a wrong `NotFound`, and change nothing. A restart gives every confirmed job back.
fn is_job(s: &str) -> bool {
    s.starts_with("Job(")
}

#[test]
#[ignore]
fn c2_f8h_isolation() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    guard(&base);
    guard(&small);
    let shards = 4;
    let root = base.join("iso");
    mount::create(&root, &[(0, small.clone())]);
    ballast(&small, 400_000);

    let srv = Server::start(cfg(&root, shards, 300)).expect("Server::start");
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let ok = |c: &mut C, id: u128| {
        matches!(
            c.call(&Request::PushJob(preq(id, 600))),
            Ok(Response::Push(_))
        )
    };
    let healthy: Vec<u128> = (1..shards)
        .map(|k| id_for_shard(k, shards, 1_000 + 100 * k as u128))
        .collect();
    for id in &healthy {
        assert!(ok(&mut c, *id), "push sain refusé");
    }
    let mut s0_ids = Vec::new();
    let mut next = 10_000u128;
    loop {
        let id = id_for_shard(0, shards, next);
        next = id + 1;
        if !ok(&mut c, id) {
            break;
        }
        s0_ids.push(id);
        assert!(s0_ids.len() < 100_000, "shard-0 n'a pas saturé");
    }
    println!(
        "C2F8H shard-0 saturé après {} pushes confirmés ; libre small = {} o",
        s0_ids.len(),
        free_bytes(&small)
    );
    wait_failed(&mut c, id_for_shard(0, shards, next));

    let (s1, s2, s3) = (healthy[0], healthy[1], healthy[2]);
    let mut bad = Vec::new();
    let mut check = |name: &str, got: String, pass: bool| {
        println!(
            "C2F8H {name} : {} | {got}",
            if pass { "OK" } else { "VIOLÉ" }
        );
        if !pass {
            bad.push(name.to_string());
        }
    };
    for (n, id) in [
        ("I1 GetJob job confirmé s1", s1),
        ("I1 GetJob job confirmé s2", s2),
        ("I1 GetJob job confirmé s3", s3),
        ("I1 GetJob job confirmé s0", s0_ids[0]),
        ("I3 GetJob inconnu", 9_999_999_999),
    ] {
        let g = get(&mut c, id);
        check(n, g.clone(), g.contains("Internal"));
    }
    for (n, id) in [
        ("I2 CancelJob job de s3", s3),
        ("I3 CancelJob inconnu", 9_999_999_999),
    ] {
        let r = show(&c.call(&Request::CancelJob { job_id: id }));
        check(n, r.clone(), r.contains("Internal"));
    }
    let r = show(&c.call(&Request::GetQueueStats {
        channel_id: Some(1),
    }));
    check("I3 Stats", r.clone(), r.contains("Internal"));
    let late = id_for_shard(1, shards, 5_000);
    check("I2 PushJob sur s1", late.to_string(), push_ok(&mut c, late));
    let r = c.call(&Request::ClaimNextJob {
        channel_id: 1,
        lease_ms: 600_000,
        wait_ms: 0,
    });
    let Ok(Response::Claim(Some(claimed))) = r else {
        panic!("Claim sans job alors que trois shards sains en ont : {r:?}")
    };
    check(
        "I2 Claim d'un shard sain",
        claimed.job_id.to_string(),
        healthy.contains(&claimed.job_id) || claimed.job_id == late,
    );
    let ack = c.call(&Request::AckJob(Reservation {
        job_id: claimed.job_id,
        reservation_id: claimed.reservation_id,
        fencing_token: claimed.fencing_token,
    }));
    check(
        "I2 Ack sur un shard sain",
        show(&ack),
        ack.is_ok_and(|r| !matches!(r, Response::Error(_))),
    );
    srv.shutdown();

    // I4: the space is freed; a full restart is required (fail-stop is sticky).
    let _ = std::fs::remove_file(small.join("ballast"));
    let srv = restart(&root, shards);
    std::thread::sleep(Duration::from_millis(500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    for id in healthy.iter().chain(&s0_ids).chain([&late]) {
        let g = get(&mut c, *id);
        let expected = if *id == claimed.job_id {
            "Completed"
        } else {
            "Ready"
        };
        check(
            &format!("I4 GetJob {id} après redémarrage"),
            g.clone(),
            is_job(&g) && g.contains(expected),
        );
    }
    let st = show(&c.call(&Request::GetQueueStats {
        channel_id: Some(1),
    }));
    check(
        "I4 Stats après redémarrage",
        st.clone(),
        st.starts_with("Stats"),
    );
    srv.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
    assert!(bad.is_empty(), "INVARIANTS VIOLÉS : {bad:?}");
}

// Mount: the shards listed in `bad` point to a separate tmpfs (one per shard) that can be filled up.
fn iso_start(base: &Path, smalls: &[(usize, PathBuf)], shards: usize) -> (PathBuf, Server) {
    let root = base.join("iso2");
    for (_, s) in smalls {
        guard(s);
        let _ = std::fs::remove_file(s.join("ballast"));
    }
    mount::create(&root, smalls);
    let srv = Server::start(cfg(&root, shards, 300)).expect("Server::start");
    (root, srv)
}

/// A shard learns the failure of its writer while it handles its next command: that one can still be answered. Waits until the
/// failure is known; `shard_id` is any identifier of the failed shard.
fn wait_failed(c: &mut C, shard_id: u128) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while push_ok(c, shard_id) || !get(c, shard_id).contains("Internal") {
        assert!(Instant::now() < deadline, "panne non signalée");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn push_ok(c: &mut C, id: u128) -> bool {
    matches!(
        c.call(&Request::PushJob(preq(id, 600))),
        Ok(Response::Push(_))
    )
}

fn saturate(c: &mut C, k: usize, shards: usize, from: u128) -> usize {
    let (mut n, mut next) = (0, from);
    loop {
        let id = id_for_shard(k, shards, next);
        next = id + 1;
        if !push_ok(c, id) {
            return n;
        }
        n += 1;
        assert!(n < 100_000, "shard {k} n'a pas saturé");
    }
}

// Test A: successive failures s0 then s2.
#[test]
#[ignore]
fn c2_f8h_successive_failures() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let sm0 = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let sm2 = PathBuf::from(std::env::var("SE_ISO_SMALL2").expect("SE_ISO_SMALL2"));
    let shards = 4;
    let (root, srv) = iso_start(&base, &[(0, sm0.clone()), (2, sm2.clone())], shards);
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let j = |k: usize| id_for_shard(k, shards, 1_000 + 100 * k as u128);
    for k in 1..shards {
        assert!(push_ok(&mut c, j(k)));
    }
    let mut bad: Vec<String> = Vec::new();
    let mut chk = |name: &str, got: String, pass: bool| {
        println!(
            "C2F8H-A {name} : {} | {}",
            if pass { "OK" } else { "VIOLÉ" },
            got.chars().take(110).collect::<String>()
        );
        if !pass {
            bad.push(name.into());
        }
    };
    ballast(&sm0, 400_000);
    let n0 = saturate(&mut c, 0, shards, 10_000);
    wait_failed(&mut c, id_for_shard(0, shards, 90_000));
    println!("C2F8H-A 1. s0 saturé après {n0} pushes");
    let g = get(&mut c, j(2));
    chk(
        "2. GetJob s2 (s0 en échec) -> Internal",
        g.clone(),
        g.contains("Internal"),
    );
    ballast(&sm2, 400_000);
    let n2 = saturate(&mut c, 2, shards, 20_000);
    wait_failed(&mut c, id_for_shard(2, shards, 90_000));
    println!("C2F8H-A 3. s2 saturé après {n2} pushes");
    let g = get(&mut c, j(3));
    chk(
        "4. GetJob s3 (s0 et s2 en échec) -> Internal",
        g.clone(),
        g.contains("Internal"),
    );
    let more = [1usize, 3].map(|k| id_for_shard(k, shards, 30_000 + 100 * k as u128));
    for id in more {
        chk(
            "4b. PushJob sur un shard sain",
            id.to_string(),
            push_ok(&mut c, id),
        );
    }
    let g = get(&mut c, j(2));
    chk(
        "5. GetJob job confirmé de s2 -> Internal",
        g.clone(),
        g.contains("Internal"),
    );
    let g = get(&mut c, 9_999_999_999);
    chk(
        "6. GetJob inconnu -> Internal",
        g.clone(),
        g.contains("Internal") && !g.contains("NotFound"),
    );
    let r = show(&c.call(&Request::CancelJob { job_id: j(3) }));
    chk(
        "7. CancelJob s3 (s0 et s2 en échec) -> Internal",
        r.clone(),
        r.contains("Internal"),
    );
    let r = show(&c.call(&Request::CancelJob { job_id: j(2) }));
    chk(
        "8. CancelJob job de s2 en échec -> Internal",
        r.clone(),
        r.contains("Internal"),
    );
    srv.shutdown();
    for small in [&sm0, &sm2] {
        let _ = std::fs::remove_file(small.join("ballast"));
    }
    let srv = restart(&root, shards);
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    for id in (1..shards).map(j).chain(more) {
        let g = get(&mut c, id);
        chk(
            "9. GetJob après redémarrage, aucun Cancel exécuté",
            g.clone(),
            is_job(&g) && g.contains("Ready"),
        );
    }
    srv.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(sm0.join("shard-0"));
    let _ = std::fs::remove_dir_all(sm2.join("shard-2"));
    assert!(bad.is_empty(), "INVARIANTS VIOLÉS : {bad:?}");
}

/// `CancelJob` of the same job by two simultaneous clients.
fn double_cancel(addr: std::net::SocketAddr, id: u128) -> Vec<String> {
    let barrier = std::sync::Barrier::new(2);
    let cancel = || {
        let mut c: C = Client::connect_tcp(addr).unwrap();
        barrier.wait();
        show(&c.call(&Request::CancelJob { job_id: id }))
    };
    std::thread::scope(|s| {
        let h = [s.spawn(cancel), s.spawn(cancel)];
        h.map(|h| h.join().unwrap()).into()
    })
}

// Test B: concurrent cancellations of the same job while s0 is failing (refused, without effect), then after the restart.
#[test]
#[ignore]
fn c2_f8h_concurrent_cancel() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let sm0 = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let shards = 4;
    let (root, srv) = iso_start(&base, &[(0, sm0.clone())], shards);
    let addr = srv.tcp_addr().unwrap();
    let mut c: C = Client::connect_tcp(addr).unwrap();
    let rounds = 40u128;
    let mut ids: Vec<(usize, u128)> = Vec::new();
    for r in 0..rounds {
        for k in 1..shards {
            let id = id_for_shard(k, shards, 1_000 + 1_000 * r + 100 * k as u128);
            assert!(push_ok(&mut c, id));
            ids.push((k, id));
        }
    }
    ballast(&sm0, 400_000);
    saturate(&mut c, 0, shards, 100_000);
    wait_failed(&mut c, id_for_shard(0, shards, 900_000));
    let mut bad: Vec<String> = Vec::new();
    // Half of s3's jobs are cancelled by two simultaneous clients; the others remain intact.
    let targets: Vec<u128> = ids
        .iter()
        .filter(|(k, _)| *k == 3)
        .map(|(_, id)| *id)
        .step_by(2)
        .collect();
    for id in &targets {
        let rs = double_cancel(addr, *id);
        if !rs.iter().all(|r| r.contains("Internal")) {
            bad.push(format!("Cancel de {id} pendant la panne : {rs:?}"));
        }
    }
    drop(c);
    srv.shutdown();
    let _ = std::fs::remove_file(sm0.join("ballast"));
    let srv = restart(&root, shards);
    let addr = srv.tcp_addr().unwrap();
    let mut c: C = Client::connect_tcp(addr).unwrap();
    let mut expect_state = |c: &mut C, when: &str, id: u128, state: &str| {
        let g = get(c, id);
        if !(is_job(&g) && g.contains(state)) {
            bad.push(format!("{when} : job {id} attendu {state} : {g}"));
        }
    };
    for (_, id) in &ids {
        expect_state(&mut c, "après redémarrage", *id, "Ready");
    }
    let mut refused = Vec::new();
    for id in &targets {
        let rs = double_cancel(addr, *id);
        if !rs.iter().any(|r| r.starts_with("Cancel")) {
            refused.push(format!("aucun Cancel OK pour {id}: {rs:?}"));
        }
        expect_state(&mut c, "après annulation", *id, "Cancelled");
    }
    for (_, id) in ids.iter().filter(|(_, id)| !targets.contains(id)) {
        expect_state(&mut c, "témoin", *id, "Ready");
    }
    bad.extend(refused);
    println!(
        "C2F8H-B {} annulations doubles sur s3, {} jobs témoins ; violations : {}",
        targets.len(),
        ids.len() - targets.len(),
        bad.len()
    );
    srv.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(sm0.join("shard-0"));
    assert!(
        bad.is_empty(),
        "INVARIANTS VIOLÉS : {:?}",
        &bad[..bad.len().min(5)]
    );
}

// F8-I1..I4 (memory model, no network): what a Shard does when Claim + tick keep being applied to it
// with nothing being journaled (what apply_cmd does after fail-stop). No disk.
#[test]
fn c2_f8i_memory_model_claims_without_delivery() {
    use solid_engine_core::shard::Shard;
    let mut cfg = Config::default();
    cfg.jobs.retry.jitter = 0.0;
    for max_attempts in [1u32, 3, 5] {
        let mut s = Shard::new(0, Arc::new(cfg.clone()));
        let mut now = 1_000u64;
        s.push(
            PushRequest {
                job_id: 1,
                channel_id: 1,
                priority: 0,
                max_attempts,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1],
            },
            now,
        )
        .unwrap();
        let mut cycles = 0;
        loop {
            now += 1;
            // The result is discarded: the client never gets the job (Internal response).
            let claimed = s.claim(1, 100, now).unwrap();
            if claimed.is_none() {
                now += 3_600_000;
                s.tick(now);
                if s.get(1, now).unwrap().state == JobState::Dead || cycles > 50 {
                    break;
                }
                continue;
            }
            cycles += 1;
            now += 101;
            s.tick(now);
            if s.get(1, now).unwrap().state == JobState::Dead {
                break;
            }
        }
        let v = s.get(1, now).unwrap();
        println!("C2F8I I1-I4 modèle mémoire max_attempts={max_attempts} : {cycles} claims jetés -> état {:?}, attempts {}", v.state, v.attempts);
        assert_eq!(
            v.state,
            JobState::Dead,
            "le job atteint Dead sans livraison"
        );
    }
}

fn st(g: &str) -> String {
    let f = |k: &str| {
        g.split(k)
            .nth(1)
            .map(|r| r.split([',', ' ']).next().unwrap_or("?").to_string())
            .unwrap_or_else(|| g.chars().take(40).collect())
    };
    if g.starts_with("Job(") {
        format!("{}/a{}", f("state: "), f("attempts: "))
    } else {
        f("Error(")
    }
}

// F8-I (server, tmpfs): mutations applied to a fail-stopped shard, then state after restart.
#[test]
#[ignore]
fn c2_f8i_mutations_after_failstop() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let shards = 2;
    let (root, srv) = iso_start(&base, &[(0, small.clone())], shards);
    ballast(&small, 40_000);
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let pushm = |c: &mut C, id: u128, max: u32| {
        matches!(
            c.call(&Request::PushJob(PushRequest {
                job_id: id,
                channel_id: 1,
                priority: 0,
                max_attempts: max,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![7; 200]
            })),
            Ok(Response::Push(_))
        )
    };
    let a_ids: Vec<u128> = (0..20)
        .map(|i| id_for_shard(0, shards, 100 + 10 * i))
        .collect();
    let b_ids: Vec<u128> = (0..100)
        .map(|i| id_for_shard(1, shards, 10_000 + 10 * i))
        .collect();
    for id in &a_ids {
        assert!(pushm(&mut c, *id, 1), "push A");
    }
    for id in &b_ids {
        assert!(pushm(&mut c, *id, 5), "push B");
    }
    // C: an s0 job durably reserved BEFORE the failure, long lease.
    let mut held = None;
    for _ in 0..50 {
        if let Ok(Response::Claim(Some(j))) = c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        }) {
            if a_ids.contains(&j.job_id) {
                held = Some(j);
                break;
            }
        }
    }
    let held = held.expect("aucun job de s0 réservé");
    println!(
        "C2F8I C réservé avant panne : job {} (shard 0), attempts {}",
        held.job_id, held.attempts
    );
    // Failure: fill s0.
    let mut s_ids = Vec::new();
    let mut next = 1_000_000u128;
    loop {
        let id = id_for_shard(0, shards, next);
        next = id + 1;
        if !pushm(&mut c, id, 1) {
            break;
        }
        s_ids.push(id);
        assert!(s_ids.len() < 50_000, "s0 n'a pas saturé");
    }
    std::thread::sleep(Duration::from_millis(400));
    println!(
        "C2F8I panne de s0 après {} pushes de remplissage ; libre = {} o",
        s_ids.len(),
        free_bytes(&small)
    );

    // I5: push after failure.
    let p0 = id_for_shard(0, shards, 9_000_000);
    let p1 = id_for_shard(1, shards, 9_000_000);
    let r0 = pushm(&mut c, p0, 1);
    let r1 = pushm(&mut c, p1, 5);
    println!("C2F8I I5 push après panne : s0 accepté={r0} (Internal attendu), s1 accepté={r1}");
    // I6: ack of the job reserved before the failure.
    let ack = show(&c.call(&Request::AckJob(Reservation {
        job_id: held.job_id,
        reservation_id: held.reservation_id,
        fencing_token: held.fencing_token,
    })));
    println!("C2F8I I6 ack après panne : {ack}");
    // I1/I2/I8: Claim storm, short lease.
    let (mut got_b, mut got_a, mut none, mut internal) = (0, 0, 0, 0);
    for n_call in 0..400 {
        match c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 100,
            wait_ms: 0,
        }) {
            Ok(Response::Claim(Some(j))) => {
                if shard_for(1, &j.job_id.to_le_bytes(), shards) == 1 {
                    got_b += 1
                } else {
                    got_a += 1;
                    println!(
                        "C2F8I job de s0 rendu après panne : {} (appel {n_call})",
                        j.job_id
                    );
                }
            }
            Ok(Response::Claim(None)) => none += 1,
            Ok(Response::Error(e)) if e.code == ErrorCode::Internal => internal += 1,
            other => println!("C2F8I autre réponse : {}", show(&other)),
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    println!("C2F8I I1/I2/I8 400 claims : jobs de s1 rendus={got_b} jobs de s0 rendus={got_a} aucun={none} Internal={internal}");
    std::thread::sleep(Duration::from_millis(500));
    srv.shutdown();

    // I7: restart after space is freed.
    let _ = std::fs::remove_file(small.join("ballast"));
    for e in std::fs::read_dir(small.join("shard-0")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "tmp") {
            let _ = std::fs::remove_file(p);
        }
    }
    let srv = restart(&root, shards);
    std::thread::sleep(Duration::from_millis(800));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let mut hist = std::collections::BTreeMap::<String, u32>::new();
    for id in &a_ids {
        *hist
            .entry(format!("A {}", st(&get(&mut c, *id))))
            .or_default() += 1;
    }
    for id in &s_ids {
        *hist
            .entry(format!("S {}", st(&get(&mut c, *id))))
            .or_default() += 1;
    }
    for id in &b_ids {
        *hist
            .entry(format!("B {}", st(&get(&mut c, *id))))
            .or_default() += 1;
    }
    for (k, v) in &hist {
        println!("C2F8I I7 après redémarrage : {k} x{v}");
    }
    println!(
        "C2F8I I7 job réservé avant panne ({}) : {}",
        held.job_id,
        st(&get(&mut c, held.job_id))
    );
    println!(
        "C2F8I I5 push après panne : s0 -> {} ; s1 -> {}",
        st(&get(&mut c, p0)),
        st(&get(&mut c, p1))
    );
    srv.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
}

// C2-R (preparation, engine unchanged): ClaimNextJob / ClaimBatch with s0 in fail-stop.
// Deliberately fails until the aggregation at the 5 sites is fixed (phase 2).
#[test]
#[ignore]
fn c2_r_claim_routing_with_failed_shard() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let shards = 4;
    let (root, srv) = iso_start(&base, &[(0, small.clone())], shards);
    ballast(&small, 40_000);
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let n = saturate(&mut c, 0, shards, 1_000_000);
    std::thread::sleep(Duration::from_millis(400));
    let claim = |c: &mut C| {
        c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        })
    };
    let kind = |r: &std::result::Result<Response, _>| match r {
        Ok(Response::Claim(Some(_))) => "job",
        Ok(Response::Claim(None)) => "none",
        Ok(Response::Error(e)) if e.code == ErrorCode::Internal => "internal",
        _ => "autre",
    };

    // Phase 1 (C4/C9): only s0's jobs exist (all inaccessible) -> never "no job"; never an s0 job.
    let mut p1 = std::collections::BTreeMap::<&str, u32>::new();
    for _ in 0..40 {
        let r = claim(&mut c);
        if let Ok(Response::Claim(Some(j))) = &r {
            assert_ne!(
                shard_for(1, &j.job_id.to_le_bytes(), shards),
                0,
                "job de s0 livré"
            );
        }
        *p1.entry(kind(&r)).or_default() += 1;
    }
    println!("C2R phase 1 (s0 KO, autres vides), 40 ClaimNextJob : {p1:?}");

    // Phase 2 (C1): 10 jobs on each of s1..s3.
    let healthy: Vec<u128> = (1..shards)
        .flat_map(|k| {
            (0..10).map(move |i| id_for_shard(k, shards, 5_000 + 1_000 * k as u128 + 10 * i))
        })
        .collect();
    for id in &healthy {
        assert!(push_ok(&mut c, *id), "push sain refusé");
    }
    let mut p2 = std::collections::BTreeMap::<&str, u32>::new();
    let mut seen = std::collections::HashSet::new();
    for _ in 0..30 {
        let r = claim(&mut c);
        if let Ok(Response::Claim(Some(j))) = &r {
            assert!(seen.insert(j.job_id), "double livraison de {}", j.job_id);
            assert_ne!(
                shard_for(1, &j.job_id.to_le_bytes(), shards),
                0,
                "job de s0 livré"
            );
        }
        *p2.entry(kind(&r)).or_default() += 1;
    }
    println!(
        "C2R phase 2 (s0 KO, s1..s3 ont 30 jobs), 30 ClaimNextJob : {p2:?} (s0 avait {n} jobs)"
    );

    // ClaimBatch (C6/C7): phase 2 exhausted the healthy jobs; add 20 before the batch.
    for k in 1..shards {
        for i in 0..7 {
            assert!(push_ok(
                &mut c,
                id_for_shard(k, shards, 8_000_000 + 1_000 * k as u128 + 10 * i)
            ));
        }
    }
    let b = c.call(&Request::ClaimBatch {
        channel_id: 1,
        lease_ms: 600_000,
        max: 100,
        wait_ms: 0,
    });
    let batch = match &b {
        Ok(Response::ClaimBatch(v)) => format!("{} jobs", v.len()),
        other => show(other),
    };
    println!("C2R ClaimBatch(100) avec s0 KO : {batch}");
    let batch_ok = matches!(&b, Ok(Response::ClaimBatch(v)) if !v.is_empty());
    srv.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));

    assert_eq!(
        p1.get("none").copied().unwrap_or(0),
        0,
        "faux « aucun job » alors que s0 est KO"
    );
    assert_eq!(
        p1.get("job").copied().unwrap_or(0),
        0,
        "phase 1 : aucun job attendu"
    );
    assert_eq!(
        p2.get("internal").copied().unwrap_or(0),
        0,
        "phase 2 : Internal alors que des shards sains ont des jobs"
    );
    assert_eq!(
        p2.get("job").copied().unwrap_or(0),
        30,
        "phase 2 : 30 jobs attendus"
    );
    assert!(batch_ok, "ClaimBatch : jobs sains non rendus ({batch})");
}

// ---- C2-R: full matrix at Engine level (the 5 public synchronous paths) ----
use solid_engine_server::Engine;

type Got = std::result::Result<(usize, Vec<u128>), ErrorCode>;
type SiteFn = Box<dyn Fn(&Arc<Engine>) -> Got>;
type Site = (&'static str, SiteFn);

fn sites(big: usize) -> Vec<Site> {
    let lease = 600_000;
    vec![
        (
            "try_claim",
            Box::new(move |e| match e.try_claim(1, lease) {
                Ok(Some(j)) => Ok((1, vec![j.job_id])),
                Ok(None) => Ok((0, vec![])),
                Err(x) => Err(x.code),
            }),
        ),
        (
            "try_claim_many(4)",
            Box::new(move |e| match e.try_claim_many(1, lease, 4) {
                Ok(v) => Ok((v.len(), v.iter().map(|j| j.job_id).collect())),
                Err(x) => Err(x.code),
            }),
        ),
        (
            "try_claim_fanout",
            Box::new(move |e| match e.try_claim_fanout(1, lease, big) {
                Ok(v) => Ok((v.len(), v.iter().map(|j| j.job_id).collect())),
                Err(x) => Err(x.code),
            }),
        ),
        (
            "try_claim_dispatch(4)",
            Box::new(move |e| match e.try_claim_dispatch(1, lease, 4) {
                Ok(b) => Ok((b.iter().map(|x| x.count()).sum(), vec![])),
                Err(x) => Err(x.code),
            }),
        ),
        (
            "try_claim_dispatch_fanout",
            Box::new(move |e| match e.try_claim_dispatch_fanout(1, lease, big) {
                Ok(b) => Ok((b.iter().map(|x| x.count()).sum(), vec![])),
                Err(x) => Err(x.code),
            }),
        ),
    ]
}

fn iso_engine(
    base: &Path,
    smalls: &[(usize, PathBuf)],
    shards: usize,
    mailbox: usize,
) -> (PathBuf, Arc<Engine>) {
    let root = base.join("iso3");
    for (_, s) in smalls {
        guard(s);
        let _ = std::fs::remove_file(s.join("ballast"));
    }
    mount::create(&root, smalls);
    let mut c = cfg(&root, shards, 300);
    c.engine.mailbox_capacity = mailbox;
    (root, Engine::start(c).expect("Engine::start"))
}

fn saturate_engine(e: &Arc<Engine>, k: usize, shards: usize, from: u128) -> usize {
    let (mut n, mut next) = (0, from);
    loop {
        let id = id_for_shard(k, shards, next);
        next = id + 1;
        if e.push(preq(id, 600)).is_err() {
            return n;
        }
        n += 1;
        assert!(n < 100_000, "shard {k} n'a pas saturé");
    }
}

#[derive(Default, Debug)]
struct Tally {
    jobs: usize,
    ok_jobs: u32,
    ok_empty: u32,
    internal: u32,
    overloaded: u32,
    other: u32,
}

fn tally(t: &mut Tally, g: Got, seen: &mut std::collections::HashSet<u128>, dup: &mut u32) {
    match g {
        Ok((0, _)) => t.ok_empty += 1,
        Ok((n, ids)) => {
            t.ok_jobs += 1;
            t.jobs += n;
            for i in ids {
                if !seen.insert(i) {
                    *dup += 1;
                }
            }
        }
        Err(ErrorCode::Internal) => t.internal += 1,
        Err(ErrorCode::Overloaded) => t.overloaded += 1,
        Err(_) => t.other += 1,
    }
}

// Full C2-R: s0 in fail-stop, s1..s3 healthy. Deliberately fails on S2 before the fix.
#[test]
#[ignore]
fn c2_r_matrix_with_failed_shard() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let shards = 4;
    let (root, e) = iso_engine(&base, &[(0, small.clone())], shards, 2);
    ballast(&small, 40_000);
    let mut failures: Vec<String> = Vec::new();

    // Reservations obtained BEFORE the failure: r0 on s0, r1 on s1.
    let (p0, p1) = (id_for_shard(0, shards, 500), id_for_shard(1, shards, 600));
    e.push(preq(p0, 100)).unwrap();
    let r0 = e.try_claim(1, 600_000).unwrap().expect("claim s0");
    e.push(preq(p1, 100)).unwrap();
    let r1 = e.try_claim(1, 600_000).unwrap().expect("claim s1");
    assert_eq!((r0.job_id, r1.job_id), (p0, p1));
    let n = saturate_engine(&e, 0, shards, 1_000_000);
    std::thread::sleep(Duration::from_millis(400));
    println!("C2R matrice : s0 saturé après {n} pushes");

    // S5: ack/fencing after failure.
    let a1 = e.ack(Reservation {
        job_id: r1.job_id,
        reservation_id: r1.reservation_id,
        fencing_token: r1.fencing_token,
    });
    let a1b = e.ack(Reservation {
        job_id: r1.job_id,
        reservation_id: r1.reservation_id,
        fencing_token: r1.fencing_token,
    });
    let a0 = e.ack(Reservation {
        job_id: r0.job_id,
        reservation_id: r0.reservation_id,
        fencing_token: r0.fencing_token,
    });
    println!(
        "C2R S5 ack job s1 (shard sain) : {:?} ; second ack : {:?} ; ack job s0 : {:?}",
        a1.as_ref().map(|_| "Ok").map_err(|x| x.code),
        a1b.as_ref().map(|_| "Ok").map_err(|x| x.code),
        a0.as_ref().map(|_| "Ok").map_err(|x| x.code)
    );
    if a1.is_err() {
        failures.push("S5 : ack d'un job réservé sur shard sain refusé".into());
    }
    if a1b.is_ok() {
        failures.push("S5 : second ack accepté".into());
    }
    if a0.is_ok() {
        failures.push("S5 : ack accepté par le shard en échec".into());
    }

    // S1 (C4): s1..s3 empty -> always Internal, never "no job".
    for (name, f) in sites(16) {
        let (mut t, mut seen, mut dup) = (Tally::default(), std::collections::HashSet::new(), 0);
        for _ in 0..20 {
            tally(&mut t, f(&e), &mut seen, &mut dup);
        }
        println!("C2R S1 {name:28} 20 appels : {t:?}");
        if t.internal != 20 {
            failures.push(format!("S1 {name} : attendu 20 Internal, obtenu {t:?}"));
        }
    }

    // S2 (C1/C6): s1..s3 have jobs; s0 down. No Internal expected after the fix.
    let (mut pushed, mut by_id) = (Vec::new(), std::collections::HashSet::new());
    let (mut delivered, mut next) = (0usize, 100_000u128);
    for (name, f) in sites(16) {
        for i in 0..240 {
            let id = id_for_shard(1 + (i % 3), shards, next);
            next = id + 1;
            e.push(preq(id, 100)).unwrap();
            pushed.push(id);
        }
        let (mut t, mut seen, mut dup) = (Tally::default(), std::collections::HashSet::new(), 0);
        for _ in 0..12 {
            tally(&mut t, f(&e), &mut seen, &mut dup);
        }
        delivered += t.jobs;
        println!("C2R S2 {name:28} 12 appels : {t:?} doublons={dup}");
        if t.internal > 0 || t.ok_empty > 0 || dup > 0 {
            failures.push(format!("S2 {name} : {t:?} doublons={dup}"));
        }
        if seen
            .iter()
            .any(|i| shard_for(1, &i.to_le_bytes(), shards) == 0)
        {
            failures.push(format!("S2 {name} : job de s0 livré"));
        }
        by_id.extend(seen);
    }

    // S4: Overloaded (shard s1 flooded, mailbox=2) mixed with Internal (s0); characterization, no assertion.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut flood = Vec::new();
    for t in 0..6u128 {
        let (e, stop) = (e.clone(), stop.clone());
        flood.push(std::thread::spawn(move || {
            let (mut next, mut pushed) = (50_000_000 + t * 10_000_000, Vec::new());
            for _ in 0..2_000 {
                if stop.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let id = id_for_shard(1, 4, next);
                next = id + 1;
                if e.push(preq(id, 50)).is_ok() {
                    pushed.push(id);
                }
            }
            pushed
        }));
    }
    let mut nx = 900_000u128;
    for i in 0..1500 {
        let id = id_for_shard(2 + (i % 2), shards, nx);
        nx = id + 1;
        if e.push(preq(id, 50)).is_ok() {
            pushed.push(id);
        }
    }
    for (name, f) in sites(16) {
        let (mut t, mut seen, mut dup) = (Tally::default(), std::collections::HashSet::new(), 0);
        for _ in 0..60 {
            tally(&mut t, f(&e), &mut seen, &mut dup);
        }
        delivered += t.jobs;
        by_id.extend(seen);
        println!("C2R S4 (s0 KO + s1 inondé) {name:28} 60 appels : {t:?}");
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for h in flood {
        pushed.extend(h.join().unwrap());
    }
    e.shutdown();
    drop(e);
    let _ = std::fs::remove_file(small.join("ballast"));

    // Invariant: every reserved job was delivered (no job reserved then lost). It is checked after a restart, because the
    // lookups need every shard: the reservations are then released, but each one has left its attempt.
    let e = full_disk::start_after_full_disk(&root.join("data"), shards, || {
        Engine::start(cfg(&root, shards, 300))
    });
    let reserved: std::collections::HashSet<u128> = pushed
        .iter()
        .copied()
        .filter(|id| e.get(*id).unwrap().attempts == 1)
        .collect();
    println!(
        "C2R invariant : livrés={delivered} réservés={} parmi {} jobs",
        reserved.len(),
        pushed.len()
    );
    if reserved.len() != delivered || !by_id.is_subset(&reserved) {
        failures.push(format!(
            "invariant : livrés {delivered} != réservés {}",
            reserved.len()
        ));
    }
    e.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
    assert!(
        failures.is_empty(),
        "C2-R : {} écarts :\n{}",
        failures.len(),
        failures.join("\n")
    );
}

// C9: all shards in fail-stop -> never "no job", never a job.
#[test]
#[ignore]
fn c2_r_all_shards_failed() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let s0 = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let s1 = PathBuf::from(std::env::var("SE_ISO_SMALL2").expect("SE_ISO_SMALL2"));
    let shards = 2;
    let (root, e) = iso_engine(&base, &[(0, s0.clone()), (1, s1.clone())], shards, 2);
    ballast(&s0, 40_000);
    ballast(&s1, 40_000);
    let n0 = saturate_engine(&e, 0, shards, 1_000_000);
    let n1 = saturate_engine(&e, 1, shards, 2_000_000);
    std::thread::sleep(Duration::from_millis(400));
    println!("C2R C9 : s0 saturé ({n0} jobs), s1 saturé ({n1} jobs)");
    let mut bad = Vec::new();
    for (name, f) in sites(8) {
        let (mut t, mut seen, mut dup) = (Tally::default(), std::collections::HashSet::new(), 0);
        for _ in 0..20 {
            tally(&mut t, f(&e), &mut seen, &mut dup);
        }
        println!("C2R C9 {name:28} 20 appels : {t:?}");
        if t.internal != 20 {
            bad.push(format!("{name}: {t:?}"));
        }
    }
    e.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(s0.join("shard-0"));
    let _ = std::fs::remove_dir_all(s1.join("shard-1"));
    assert!(bad.is_empty(), "C9 : {bad:?}");
}

// ---- Deterministic C8: Overloaded (shard fsync held + full mailbox) versus Internal (ENOSPC) ----
fn async_site(start: usize) -> SiteFn {
    Box::new(move |e: &Arc<Engine>| {
        let (tx, rx) = std::sync::mpsc::channel();
        e.try_claim_async_from(1, 600_000, start, move |r| {
            let _ = tx.send(r);
        });
        match rx
            .recv_timeout(Duration::from_secs(5))
            .expect("callback try_claim_async_from perdu")
        {
            Ok(Some(j)) => Ok((1, vec![j.job_id])),
            Ok(None) => Ok((0, vec![])),
            Err(x) => Err(x.code),
        }
    })
}

fn all_sites(big: usize) -> Vec<Site> {
    let mut v = sites(big);
    v.push(("claim_step(start=0)", async_site(0)));
    v.push(("claim_step(start=1)", async_site(1)));
    v
}

fn push_n(e: &Arc<Engine>, shard: usize, shards: usize, n: usize, next: &mut u128) {
    for _ in 0..n {
        let id = id_for_shard(shard, shards, *next);
        *next = id + 1;
        e.push(preq(id, 50)).unwrap();
    }
}

fn phase(
    label: &str,
    prep: Option<usize>,
    want: &dyn Fn(&Tally) -> bool,
    why: &str,
    e: &Arc<Engine>,
    next: &mut u128,
    failures: &mut Vec<String>,
) {
    let calls = 8;
    for (name, f) in all_sites(8) {
        if let Some(k) = prep {
            push_n(e, k, 2, 150, next);
        }
        let (mut t, mut seen, mut dup) = (Tally::default(), std::collections::HashSet::new(), 0);
        for _ in 0..calls {
            tally(&mut t, f(e), &mut seen, &mut dup);
        }
        let ok = want(&t) && dup == 0;
        println!(
            "C2R C8 {label:28} {name:26} {} {t:?}",
            if ok { "OK   " } else { "ÉCART" }
        );
        if !ok {
            failures.push(format!("{label} / {name} : attendu {why}, obtenu {t:?}"));
        }
    }
}

const N: u32 = 8;

// Internal only: s0 in ENOSPC, s1 healthy.
#[test]
#[ignore]
fn c2_r_c8_internal() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let (root, e) = iso_engine(&base, &[(0, small.clone())], 2, 2);
    ballast(&small, 40_000);
    let (mut failures, mut next) = (Vec::new(), 100_000u128);
    phase(
        "vide/vide",
        None,
        &|t| t.ok_empty == N,
        "aucun job",
        &e,
        &mut next,
        &mut failures,
    );
    let sat = saturate_engine(&e, 0, 2, 1_000_000);
    std::thread::sleep(Duration::from_millis(400));
    println!("C2R C8 : s0 saturé après {sat} pushes");
    phase(
        "s0 Internal / s1 vide",
        None,
        &|t| t.internal == N,
        "Internal",
        &e,
        &mut next,
        &mut failures,
    );
    phase(
        "s0 Internal / s1 jobs",
        Some(1),
        &|t| t.ok_jobs == N,
        "des jobs",
        &e,
        &mut next,
        &mut failures,
    );
    e.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
    assert!(
        failures.is_empty(),
        "C8 : {} écarts :\n{}",
        failures.len(),
        failures.join("\n")
    );
}

fn dir_bytes(d: &Path) -> u64 {
    std::fs::read_dir(d)
        .map(|r| {
            r.filter_map(|e| e.ok())
                .filter_map(|e| e.metadata().ok())
                .filter(|m| m.is_file())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

// Reads (Get -> Internal after failure) wake the shard loop without mutating it, which forces mem_stats to be printed.
fn settle(c: &mut C, id: u128, ms: u64) {
    let end = Instant::now() + Duration::from_millis(ms);
    while Instant::now() < end {
        let _ = c.call(&Request::GetJob { job_id: id });
        std::thread::sleep(Duration::from_millis(100));
    }
}

// C2-F (characterization, engine unchanged): transitions triggered by time (tick) and by commands
// after fail-stop of s0. Independent observation: `mem_stats shard=0` lines (SOLID_ENGINE_MEM_STATS=1,
// SOLID_ENGINE_MEM_STATS_MS=100) and shard file sizes; filter the output on `C2FF|mem_stats shard=0`.
#[test]
#[ignore]
fn c2_ff_tick_after_failstop() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let shards = 2;
    let (root, srv) = iso_start(&base, &[(0, small.clone())], shards);
    ballast(&small, 40_000);
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let pushr = |c: &mut C, id: u128, max: u32, delay: u64| {
        matches!(
            c.call(&Request::PushJob(PushRequest {
                job_id: id,
                channel_id: 1,
                priority: 0,
                max_attempts: max,
                delay_ms: delay,
                partition_key: vec![],
                payload: vec![7; 200]
            })),
            Ok(Response::Push(_))
        )
    };
    let ids: Vec<u128> = (0..12)
        .map(|i| id_for_shard(0, shards, 100 + 10 * i))
        .collect();
    for (i, id) in ids.iter().enumerate() {
        assert!(pushr(&mut c, *id, if i < 6 { 1 } else { 5 }, 0));
    }
    let sched = id_for_shard(0, shards, 5_000);
    assert!(pushr(&mut c, sched, 5, 3_500));
    let mut held = Vec::new();
    for n in 0..12 {
        let lease = if n < 10 { 3_000 } else { 600_000 };
        match c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: lease,
            wait_ms: 0,
        }) {
            Ok(Response::Claim(Some(j))) => held.push((j, lease)),
            other => panic!("claim {n} : {}", show(&other)),
        }
    }
    let longs: Vec<_> = held
        .iter()
        .filter(|(_, l)| *l == 600_000)
        .map(|(j, _)| j.clone())
        .collect();
    println!("C2FF phase 0 : 12 jobs réservés sur s0 (10 bail 3 s, 2 bail 600 s), 1 job planifié (échéance +3,5 s)");
    let mut next = 1_000_000u128;
    let mut filled = 0;
    loop {
        let id = id_for_shard(0, shards, next);
        next = id + 1;
        if !pushr(&mut c, id, 1, 0) {
            break;
        }
        filled += 1;
        assert!(filled < 50_000, "s0 n'a pas saturé");
    }
    let probe = ids[0];
    settle(&mut c, probe, 400);
    println!(
        "C2FF phase 1 : panne de s0 après {filled} pushes de remplissage ; Get = {}",
        st(&get(&mut c, probe))
    );
    let wal0 = dir_bytes(&small.join("shard-0"));
    println!("C2FF phase 1 baseline : octets fichiers shard-0 = {wal0}");
    settle(&mut c, probe, 300);
    println!("C2FF phase 2 : attente de l'expiration des baux et de l'échéance planifiée (4,5 s)");
    settle(&mut c, probe, 4_500);
    println!(
        "C2FF phase 2 fin : octets shard-0 = {} (baseline {wal0}) ; Get({probe}) = {}",
        dir_bytes(&small.join("shard-0")),
        st(&get(&mut c, probe))
    );
    let res = |j: &ClaimedJob| Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    };
    println!(
        "C2FF phase 3 : ack du job à bail long -> {}",
        show(&c.call(&Request::AckJob(res(&longs[0]))))
    );
    settle(&mut c, probe, 400);
    println!(
        "C2FF phase 3 : nack(Fail) du second -> {}",
        show(&c.call(&Request::NackJob {
            reservation: res(&longs[1]),
            kind: NackKind::Fail
        }))
    );
    settle(&mut c, probe, 400);
    println!(
        "C2FF phase 3 fin : octets shard-0 = {} (baseline {wal0})",
        dir_bytes(&small.join("shard-0"))
    );
    srv.shutdown();

    let _ = std::fs::remove_file(small.join("ballast"));
    for e in std::fs::read_dir(small.join("shard-0")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "tmp") {
            let _ = std::fs::remove_file(p);
        }
    }
    let srv = restart(&root, shards);
    std::thread::sleep(Duration::from_millis(800));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let mut hist = std::collections::BTreeMap::<String, u32>::new();
    for (j, l) in &held {
        let tag = if *l == 600_000 {
            "bail long"
        } else {
            "bail 3 s"
        };
        *hist
            .entry(format!("{tag} {}", st(&get(&mut c, j.job_id))))
            .or_default() += 1;
    }
    *hist
        .entry(format!("planifié {}", st(&get(&mut c, sched))))
        .or_default() += 1;
    for (k, v) in &hist {
        println!("C2FF restart : {k} x{v}");
    }
    println!(
        "C2FF restart : ack/nack long -> {} / {}",
        st(&get(&mut c, longs[0].job_id)),
        st(&get(&mut c, longs[1].job_id))
    );
    srv.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
}

fn cpu_ms() -> u64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap();
    let f: Vec<&str> = s.rsplit(')').next().unwrap().split_whitespace().collect();
    (f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()) * 10
}

fn is_internal(r: &std::result::Result<Response, impl std::fmt::Debug>) -> bool {
    matches!(r, Ok(Response::Error(e)) if e.code == ErrorCode::Internal)
}

// C2-F (non-regression, F1-F10): commands, tick and timers after fail-stop of s0.
// Responses and CPU are checked here; state immobility (done_entries/active_jobs of s0) is checked by
// files/c2fg_check.py on the mem_stats/mem_report lines (SOLID_ENGINE_MEM_STATS=1, _MS=100) and the `C2FG` markers.
// SE_FG_SHARDS=1|2 (default 2); direct mode: SOLID_ENGINE_REACTORS=<shards> SOLID_ENGINE_REACTOR_DIRECT=1.
#[test]
#[ignore]
fn c2_fg_after_failstop() {
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR"));
    guard(&base);
    let small = PathBuf::from(std::env::var("SE_ISO_SMALL").expect("SE_ISO_SMALL"));
    let shards: usize = std::env::var("SE_FG_SHARDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2);
    let mode = if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok() {
        "direct"
    } else {
        "classique"
    };
    println!("C2FG CONFIG mode={mode} shards={shards}");
    let (root, srv) = iso_start(&base, &[(0, small.clone())], shards);
    ballast(&small, 40_000);
    let addr = srv.tcp_addr().unwrap();
    let mut c: C = Client::connect_tcp(addr).unwrap();
    let pushr = |c: &mut C, id: u128, max: u32, delay: u64| {
        matches!(
            c.call(&Request::PushJob(PushRequest {
                job_id: id,
                channel_id: 1,
                priority: 0,
                max_attempts: max,
                delay_ms: delay,
                partition_key: vec![],
                payload: vec![7; 200]
            })),
            Ok(Response::Push(_))
        )
    };
    let ids: Vec<u128> = (0..15)
        .map(|i| id_for_shard(0, shards, 100 + 10 * i))
        .collect();
    for (i, id) in ids.iter().enumerate() {
        assert!(pushr(&mut c, *id, if i < 10 { 1 } else { 5 }, 0));
    }
    let sched = id_for_shard(0, shards, 5_000);
    assert!(pushr(&mut c, sched, 5, 3_500));
    let mut held = Vec::new();
    for n in 0..15 {
        let lease = if n < 10 { 3_000 } else { 600_000 };
        match c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: lease,
            wait_ms: 0,
        }) {
            Ok(Response::Claim(Some(j))) => held.push((j, lease)),
            other => panic!("claim {n} : {}", show(&other)),
        }
    }
    let longs: Vec<ClaimedJob> = held
        .iter()
        .filter(|(_, l)| *l == 600_000)
        .map(|(j, _)| j.clone())
        .collect();
    let res = |j: &ClaimedJob| Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    };
    // Healthy ready jobs on s1: must remain served despite s0's failure (C2-R guarantee).
    let mut s1_ids = Vec::new();
    if shards > 1 {
        for i in 0..60 {
            let id = id_for_shard(1, shards, 20_000 + 10 * i);
            assert!(pushr(&mut c, id, 5, 0));
            s1_ids.push(id);
        }
    }
    let mut next = 1_000_000u128;
    let mut fill = Vec::new();
    loop {
        let id = id_for_shard(0, shards, next);
        next = id + 1;
        if !pushr(&mut c, id, 1, 0) {
            break;
        }
        fill.push(id);
        assert!(fill.len() < 50_000, "s0 n'a pas saturé");
    }
    let probe = ids[0];
    settle(&mut c, probe, 400);
    let mut failures: Vec<String> = Vec::new();
    let mut expect = |tag: &str, ok: bool, what: String| {
        println!("C2FG {tag} {} : {what}", if ok { "OK" } else { "ECHEC" });
        if !ok {
            failures.push(format!("{tag} : {what}"));
        }
    };
    expect(
        "F0 panne détectée",
        is_internal(&c.call(&Request::GetJob { job_id: probe })),
        "Get = Internal".into(),
    );
    let wal0 = dir_bytes(&small.join("shard-0"));
    println!("C2FG DETECT wal_bytes={wal0}");
    settle(&mut c, probe, 400);

    // F3-F7: direct commands on s0 before the short leases expire.
    let r = c.call(&Request::ExtendLease {
        reservation: res(&longs[2]),
        lease_ms: 700_000,
    });
    expect("F5 extend", is_internal(&r), show(&r));
    let r = c.call(&Request::AckJob(res(&longs[0])));
    expect("F3 ack", is_internal(&r), show(&r));
    let r = c.call(&Request::NackJob {
        reservation: res(&longs[1]),
        kind: NackKind::Fail,
    });
    expect("F4 nack", is_internal(&r), show(&r));
    let p0 = id_for_shard(0, shards, 9_000_000);
    let r = c.call(&Request::PushJob(PushRequest {
        job_id: p0,
        channel_id: 1,
        priority: 0,
        max_attempts: 1,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 20],
    }));
    expect("F6 push s0", is_internal(&r), show(&r));
    let r = c.call(&Request::CancelJob { job_id: fill[0] });
    expect("F6 cancel", is_internal(&r), show(&r));
    let r = c.call(&Request::AckBatch(vec![res(&longs[3]), res(&longs[4])]));
    let all = is_internal(&r)
        || matches!(&r, Ok(Response::AckBatch(v)) if v.iter().all(|e| matches!(e, Some(e) if e.code == ErrorCode::Internal)));
    expect("F7 ackbatch", all, show(&r));
    if shards > 1 {
        let mut from_s0 = 0;
        let mut served = 0;
        let (mut internal, mut empty, mut other, mut served_at, mut delivered) =
            (0, 0, 0, Vec::new(), Vec::new());
        for k in 1..=30 {
            match c.call(&Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 600_000,
                wait_ms: 0,
            }) {
                Ok(Response::Claim(Some(j))) => {
                    served += 1;
                    served_at.push(k);
                    delivered.push(j.job_id);
                    if shard_for(1, &j.job_id.to_le_bytes(), shards) == 0 {
                        from_s0 += 1;
                    }
                }
                Ok(Response::Claim(None)) => empty += 1,
                r if is_internal(&r) => internal += 1,
                _ => other += 1,
            }
        }
        // H4: s1 jobs in Claimed state (healthy read) compared to the jobs delivered to the client.
        let claimed_s1 = s1_ids
            .iter()
            .filter(|id| get(&mut c, **id).contains("Claimed"))
            .count();
        println!("C2FG F6 détail claims : servis={served} (appels {served_at:?}) Internal={internal} vide={empty} autre={other} ; Claimed sur s1={claimed_s1} livrés={}", delivered.len());
        expect(
            "F6 claim (disponibilité C2-R)",
            served == 30 && from_s0 == 0,
            format!("30 claims -> {served} servis, {from_s0} issus de s0"),
        );
        let r = c.call(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 600_000,
            max: 20,
            wait_ms: 0,
        });
        let ok = matches!(&r, Ok(Response::ClaimBatch(v)) if !v.is_empty() && v.iter().all(|j| shard_for(1, &j.job_id.to_le_bytes(), shards) != 0));
        expect("F6 claimbatch (disponibilité C2-R)", ok, show(&r));
    } else {
        let r = c.call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        });
        expect("F6 claim s0 seul", is_internal(&r), show(&r));
        let r = c.call(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 600_000,
            max: 20,
            wait_ms: 0,
        });
        expect("F6 claimbatch s0 seul", is_internal(&r), show(&r));
    }
    let r = c.call(&Request::GetQueueStats {
        channel_id: Some(1),
    });
    expect("F6 stats", is_internal(&r), show(&r));
    println!("C2FG MUTATIONS_FAITES");

    // F9: 50 pipelined pushes on s0; all must receive a response (no command left hanging).
    let mut w = TcpStream::connect(addr).unwrap();
    for k in 0..50u64 {
        let id = id_for_shard(0, shards, 8_000_000 + 10 * k as u128);
        raw_send(
            &mut w,
            k + 1,
            &Request::PushJob(PushRequest {
                job_id: id,
                channel_id: 1,
                priority: 0,
                max_attempts: 1,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![7; 20],
            }),
        );
    }
    let (mut got, mut int) = (0, 0);
    while let Some(r) = raw_recv(&mut w, Duration::from_secs(2)) {
        got += 1;
        if matches!(&r, Response::Error(e) if e.code == ErrorCode::Internal) {
            int += 1;
        }
        if got == 50 {
            break;
        }
    }
    expect(
        "F9 callbacks",
        got == 50 && int == 50,
        format!("{got}/50 réponses, {int} Internal"),
    );

    // F1/F2: short leases and scheduled deadline passed; reads that wake the loop.
    println!("C2FG ATTENTE_EXPIRATION");
    settle(&mut c, probe, 4_500);
    println!(
        "C2FG EXPIRATION_FAITE wal_bytes={}",
        dir_bytes(&small.join("shard-0"))
    );
    expect(
        "F1 WAL inchangé",
        dir_bytes(&small.join("shard-0")) == wal0,
        format!("{} o (baseline {wal0})", dir_bytes(&small.join("shard-0"))),
    );

    // F8: no traffic, deadlines already passed; the process CPU must stay low.
    let (t0, c0) = (Instant::now(), cpu_ms());
    std::thread::sleep(Duration::from_secs(3));
    let used = cpu_ms() - c0;
    println!(
        "C2FG CPU idle 3 s : {used} ms de CPU (mesure {:?})",
        t0.elapsed()
    );
    let max_cpu: u64 = std::env::var("SE_FG_MAX_CPU_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(750);
    expect(
        "F8 pas de boucle active",
        used <= max_cpu,
        format!("{used} ms <= {max_cpu} ms"),
    );
    drop((w, c));
    srv.shutdown();

    // F10: restart; nothing that was refused must be durable.
    let _ = std::fs::remove_file(small.join("ballast"));
    for e in std::fs::read_dir(small.join("shard-0")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "tmp") {
            let _ = std::fs::remove_file(p);
        }
    }
    let srv = restart(&root, shards);
    std::thread::sleep(Duration::from_millis(800));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let s = |c: &mut C, id: u128| st(&get(c, id));
    let (a, n, e) = (
        s(&mut c, longs[0].job_id),
        s(&mut c, longs[1].job_id),
        s(&mut c, longs[3].job_id),
    );
    expect(
        "F10 ack/nack/ackbatch non durables",
        !a.starts_with("Done") && !n.starts_with("Dead") && !e.starts_with("Done"),
        format!("ack={a} nack={n} ackbatch={e}"),
    );
    let (cx, p) = (s(&mut c, fill[0]), s(&mut c, p0));
    expect(
        "F10 cancel/push non durables",
        !cx.starts_with("Cancel") && !p.starts_with("Ready"),
        format!("cancel={cx} push={p}"),
    );
    println!(
        "C2FG F10 informatif : planifié={} baux courts={:?}",
        s(&mut c, sched),
        held.iter()
            .take(10)
            .map(|(j, _)| s(&mut c, j.job_id))
            .collect::<Vec<_>>()
    );
    srv.shutdown();
    mount::remove(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
    println!(
        "C2FG BILAN : {} échec(s) de réponse/CPU : {:?}",
        failures.len(),
        failures
    );
    assert!(failures.is_empty(), "{failures:?}");
}
