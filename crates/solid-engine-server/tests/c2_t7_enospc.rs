//! E9-H3 C2-T7 : ENOSPC réel sur un tmpfs jetable (conteneur Linux). Moteur non modifié, sans dm-error.
//! REFUSE de s'exécuter hors d'un tmpfs de taille limitée : variable `SE_T7_DIR` obligatoire, type `tmpfs` et
//! taille <= 64 MiB vérifiés avec `stat -f`. Résultats sur stdout uniquement (jamais écrits sur le volume saturé).
//! Critère central : toute opération confirmée en strict est retrouvée après récupération.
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
    let o = Command::new("stat").args(["-f", "-c", fmt]).arg(dir).output().expect("stat");
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn guard(dir: &Path) {
    let v = stat_fs(dir, "%T %b %S");
    let p: Vec<&str> = v.split_whitespace().collect();
    assert!(p.len() == 3 && p[0] == "tmpfs", "REFUS : {dir:?} n'est pas un tmpfs ({v})");
    let total = p[1].parse::<u64>().unwrap() * p[2].parse::<u64>().unwrap();
    assert!(total <= 64 << 20, "REFUS : tmpfs trop grand ({total} o)");
    println!("C2T7 garde : {dir:?} tmpfs, taille totale {total} o ({} MiB)", total >> 20);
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

fn preq(id: u128, payload: usize) -> PushRequest {
    PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: vec![], payload: vec![9; payload] }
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

fn client_loop(addr: std::net::SocketAddr, first: u128, step: u128, mode: Mode, out: Arc<Mutex<Outcome>>) {
    let mut c: C = Client::connect_tcp(addr).unwrap();
    let mut id = first;
    for _ in 0..200_000 {
        let (req, ids): (Request, Vec<u128>) = match mode {
            Mode::Single(p) => (Request::PushJob(preq(id, p)), vec![id]),
            Mode::Batch(n, p) => {
                let ids: Vec<u128> = (0..n as u128).map(|k| id + k * step).collect();
                (Request::PushBatch(ids.iter().map(|i| preq(*i, p)).collect()), ids)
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
                out.lock().unwrap().errs.push(format!("{:?}: {}", e.code, e.message));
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
        let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) else { continue };
        for e in rd.flatten().filter(|e| e.file_name().to_string_lossy().starts_with("wal-")) {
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
            let mut f: Vec<_> = rd.flatten().map(|e| (e.file_name().to_string_lossy().to_string(), e.metadata().map(|m| m.len()).unwrap_or(0))).collect();
            f.sort();
            let shown: Vec<String> = f.iter().map(|(n, l)| format!("{n}={l}")).collect();
            v.push(format!("shard-{sh}: [{}]", shown.join(", ")));
        }
    }
    v.join(" ; ")
}

/// (réponses Job, NotFound, autres erreurs par code, non confirmées présentes)
struct Check {
    found: usize,
    not_found: usize,
    other: std::collections::BTreeMap<String, usize>,
    extra: usize,
}

fn verify(root: &Path, shards: usize, snap: u64, o: &Outcome) -> std::result::Result<Check, String> {
    let srv = Server::start(cfg(root, shards, snap)).map_err(|e| e.to_string())?;
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let mut k = Check { found: 0, not_found: 0, other: Default::default(), extra: 0 };
    for id in &o.confirmed {
        match c.call(&Request::GetJob { job_id: *id }) {
            Ok(Response::Job(_)) => k.found += 1,
            Ok(Response::Error(e)) if e.code == ErrorCode::NotFound => k.not_found += 1,
            Ok(Response::Error(e)) => *k.other.entry(format!("{:?}", e.code)).or_default() += 1,
            other => *k.other.entry(format!("{other:?}").chars().take(30).collect()).or_default() += 1,
        }
    }
    let cs: std::collections::HashSet<_> = o.confirmed.iter().collect();
    k.extra = o.attempted.iter().filter(|i| !cs.contains(i) && matches!(c.call(&Request::GetJob { job_id: **i }), Ok(Response::Job(_)))).count();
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
    let srv = Server::start(cfg(&root, c.shards, c.snap)).map_err(|e| format!("démarrage initial : {e}"))?;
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
    // État du serveur après fail-stop : lecture et écriture
    let mut probe = Client::connect_tcp(addr).unwrap();
    let after_get = match probe.call(&Request::GetJob { job_id: o.confirmed.first().copied().unwrap_or(1) }) {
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
        println!("C2T7 {:<6} fichiers après arrêt : {}", c.name, listing(&root, c.shards));
    }
    let mut kinds = std::collections::BTreeMap::<String, usize>::new();
    for e in &o.errs {
        let k = if e.contains("sync") { "sync" } else if e.contains("write") { "write" } else { "autre" };
        *kinds.entry(format!("{k}")).or_default() += 1;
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
    // Redémarrages 1 et 2 sur le volume tel quel (saturé), puis après libération d'espace.
    let report = |label: &str, r: std::result::Result<Check, String>| match r {
        Ok(k) => {
            let w = wal_shape(&root, c.shards);
            println!(
                "C2T7 {:<6} {label} : démarrage OK ; confirmées retrouvées={} NotFound={} autres erreurs={:?} ; non confirmées présentes={} ; WAL octets={} records={} queue={}",
                c.name, k.found, k.not_found, k.other, k.extra, w.bytes, w.records, w.torn_bytes
            );
            if k.not_found > 0 {
                println!("C2T7 {:<6} BLOQUANT : {} opérations confirmées perdues", c.name, k.not_found);
                FAILS.lock().unwrap().push(c.name.to_string());
            }
            Some(k)
        }
        Err(e) => {
            println!("C2T7 {:<6} {label} : démarrage REFUSÉ explicitement : {e}", c.name);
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
        // Libération d'espace par l'opérateur : ballast puis fichiers .tmp orphelins de snapshots.
        let _ = std::fs::remove_file(base.join("ballast"));
        let mut freed = 0u64;
        for sh in 0..c.shards {
            if let Ok(rd) = std::fs::read_dir(root.join("data").join(format!("shard-{sh}"))) {
                for e in rd.flatten().filter(|e| e.file_name().to_string_lossy().ends_with(".tmp")) {
                    freed += e.metadata().map(|m| m.len()).unwrap_or(0);
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        println!("C2T7 {:<6} espace libéré par l'opérateur : fichiers .tmp={freed} o", c.name);
        let r = verify(&root, c.shards, c.snap, &o);
        let _ = report("redémarrage après libération d'espace (snapshots actifs)", r);
        // Intégrité des données seule : même volume, cadence de snapshot coupée par configuration.
        let r = verify(&root, c.shards, 0, &o);
        if let Some(k) = report("redémarrage, snapshots désactivés (intégrité)", r) {
            if k.found != o.confirmed.len() {
                println!("C2T7 {:<6} NON RÉSOLU : retrouvées {} sur {}", c.name, k.found, o.confirmed.len());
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
    let base = PathBuf::from(std::env::var("SE_T7_DIR").expect("SE_T7_DIR (tmpfs jetable) obligatoire"));
    guard(&base);
    let only = std::env::var("SE_T7_ONLY").ok();
    let cases = vec![
        Case { name: "A", shards: 1, clients: 1, mode: Mode::Single(100), leave: None, rotate: None, snap: 0 },
        Case { name: "B", shards: 1, clients: 1, mode: Mode::Batch(64, 1000), leave: None, rotate: None, snap: 0 },
        Case { name: "C1", shards: 1, clients: 1, mode: Mode::Single(100), leave: Some(60 << 10), rotate: Some((16 << 10, 32 << 10)), snap: 0 },
        Case { name: "C2", shards: 1, clients: 1, mode: Mode::Single(100), leave: Some(90 << 10), rotate: Some((16 << 10, 32 << 10)), snap: 0 },
        Case { name: "C3", shards: 1, clients: 1, mode: Mode::Single(100), leave: Some(130 << 10), rotate: Some((16 << 10, 32 << 10)), snap: 0 },
        Case { name: "G", shards: 4, clients: 4, mode: Mode::Single(100), leave: None, rotate: None, snap: 0 },
        Case { name: "G-rot", shards: 4, clients: 4, mode: Mode::Single(100), leave: None, rotate: Some((16 << 10, 32 << 10)), snap: 0 },
        Case { name: "F", shards: 1, clients: 1, mode: Mode::Single(100), leave: None, rotate: Some((32 << 10, 64 << 10)), snap: 300 },
        Case { name: "F4", shards: 4, clients: 4, mode: Mode::Single(100), leave: None, rotate: Some((32 << 10, 64 << 10)), snap: 300 },
    ];
    for c in &cases {
        if only.as_deref().is_some_and(|o| !o.split(',').any(|x| x == c.name)) {
            continue;
        }
        guard(&base);
        if let Err(e) = run(&base, c) {
            println!("C2T7 {} : ERREUR DU TEST : {e}", c.name);
        }
    }
    let f = FAILS.lock().unwrap();
    assert!(f.is_empty(), "BLOQUANT : opérations confirmées perdues dans {f:?}");
}

// ---------------------------------------------------------------------------------------------------------------
// T7-H : cycle de vie de snapshot.tmp, seuil d'espace libre et redémarrage. Fixtures copiées depuis un second
// tmpfs jetable (`SE_T7_KEEP`) ; le moteur n'est pas modifié.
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

/// Démarre, attend, interroge tous les jobs confirmés par shard, relève l'état des fichiers, arrête.
fn start_probe(base: &Path, root: &Path, shards: usize, snap: u64, o: &Outcome, label: &str, name: &str) -> usize {
    let srv = match Server::start(cfg(root, shards, snap)) {
        Ok(s) => s,
        Err(e) => {
            println!("C2T7H {name:<4} {label} : démarrage REFUSÉ : {e} | {}", state(base, root, shards));
            return 0;
        }
    };
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let mut per = vec![(0usize, 0usize, 0usize); shards]; // (trouvés, Internal, NotFound/autre)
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
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", (64u64 << 10).to_string());
    let root = base.join("gen");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    ballast(base, 8 << 20); // même espace libre que le tmpfs de 8 MiB de T7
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
        for sh in std::fs::read_dir(root.join("data")).unwrap().flatten().filter(|e| e.path().is_dir()) {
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
        if only.as_deref().is_some_and(|o| !o.split(',').any(|x| x == name)) {
            continue;
        }
        let o = gen_fixture(&base, &keep, name, shards);
        let snap_total: u64 = (0..shards)
            .flat_map(|s| std::fs::read_dir(keep.join(name).join(format!("shard-{s}"))).unwrap().flatten())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".snap"))
            .map(|e| e.metadata().unwrap().len())
            .sum();
        let tmp_total: u64 = (0..shards)
            .flat_map(|s| std::fs::read_dir(keep.join(name).join(format!("shard-{s}"))).unwrap().flatten())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .map(|e| e.metadata().unwrap().len())
            .sum();
        println!("C2T7H {name:<4} fixture : snapshots={snap_total} o, .tmp={tmp_total} o");
        // H1 : tel quel (volume saturé, .tmp présent), 3 redémarrages successifs, snapshots actifs.
        let root = prepare(&base, &keep, name, false, 0);
        println!("C2T7H {name:<4} H1 avant redémarrage : {}", state(&base, &root, shards));
        for n in 1..=3 {
            start_probe(&base, &root, shards, 300, &o, &format!("H1 redémarrage {n}"), name);
        }
        // H3 : mêmes copies, snapshots désactivés ; puis .tmp retiré par l'opérateur à espace libre équivalent.
        let root = prepare(&base, &keep, name, false, 0);
        start_probe(&base, &root, shards, 0, &o, "H3 snapshots désactivés", name);
        let root = prepare(&base, &keep, name, true, tmp_total);
        println!("C2T7H {name:<4} H3 .tmp retiré (libre = celui que le moteur récupère) : {}", state(&base, &root, shards));
        start_probe(&base, &root, shards, 300, &o, "H3 .tmp retiré, snapshots actifs", name);
        // H2 : balayage de l'espace libre au redémarrage (.tmp retiré), 1 redémarrage chacun puis un second.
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
            let a = start_probe(&base, &root, shards, 300, &o, &format!("H2 libre={lbl} ({t} o) redémarrage 1 [{before}]"), name);
            if a < o.confirmed.len() {
                start_probe(&base, &root, shards, 300, &o, &format!("H2 libre={lbl} redémarrage 2"), name);
            }
        }
        let _ = std::fs::remove_dir_all(base.join("work"));
        let _ = std::fs::remove_file(base.join("ballast"));
    }
    let f = FAILS.lock().unwrap();
    assert!(f.is_empty(), "BLOQUANT : confirmées perdues {f:?}");
}

// ---------------------------------------------------------------------------------------------------------------
// F8 : visibilité, disponibilité et cohérence après fail-stop (A/B : injection d'erreur fsync ; C-H : ENOSPC réel).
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
    println!("C2F8 {tag} Stats = {}", show(&c.call(&Request::GetQueueStats { channel_id: Some(1) })));
    println!("C2F8 {tag} Claim = {}", show(&c.call(&Request::ClaimNextJob { channel_id: 1, lease_ms: 30_000, wait_ms: 0 })));
    println!("C2F8 {tag} Push(nouveau {new_id}) = {}", show(&c.call(&Request::PushJob(preq(new_id, 8)))));
    println!("C2F8 {tag} GetJob(nouveau) = {}", get(c, new_id));
}

fn f8_ab(base: &Path) {
    // A : fsync retenu puis libéré sans erreur ; B : fsync retenu puis échec injecté.
    for (tag, fault) in [("A", false), ("B", true)] {
        let root = base.join(format!("f8{tag}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let srv = Server::start(cfg(&root, 1, 0)).unwrap();
        let addr = srv.tcp_addr().unwrap();
        let mut c: C = Client::connect_tcp(addr).unwrap();
        println!("C2F8 {tag} push 100 confirmé : {}", show(&c.call(&Request::PushJob(preq(100, 8)))));
        HOLD_SYNC.store(1, SeqCst);
        let mut w = TcpStream::connect(addr).unwrap();
        raw_send(&mut w, 1, &Request::PushJob(preq(1, 8)));
        wait_blocked();
        println!("C2F8 {tag} [fsync retenu, push 1 non ACKé] GetJob(1) = {}", get(&mut c, 1));
        println!("C2F8 {tag} [fsync retenu] Stats = {}", show(&c.call(&Request::GetQueueStats { channel_id: Some(1) })));
        let mut cl = TcpStream::connect(addr).unwrap();
        raw_send(&mut cl, 1, &Request::ClaimNextJob { channel_id: 1, lease_ms: 30_000, wait_ms: 0 });
        println!("C2F8 {tag} [fsync retenu] réponse du Claim = {}", shown(raw_recv(&mut cl, Duration::from_millis(300))));
        println!("C2F8 {tag} [fsync retenu] ACK du push 1 = {}", shown(raw_recv(&mut w, Duration::from_millis(300))));
        if fault {
            INJECT_IO_ERROR.store(true, SeqCst);
        }
        HOLD_SYNC.store(0, SeqCst);
        println!("C2F8 {tag} [libéré] ACK du push 1 = {}", shown(raw_recv(&mut w, Duration::from_secs(5))));
        println!("C2F8 {tag} [libéré] réponse du Claim = {}", shown(raw_recv(&mut cl, Duration::from_secs(5))));
        matrix(&format!("{tag} après"), &mut c, &[("100 confirmé", 100), ("1 non confirmé", 1)], 2);
        INJECT_IO_ERROR.store(false, SeqCst);
        drop((c, w, cl));
        srv.shutdown();
        let srv = Server::start(cfg(&root, 1, 0)).unwrap();
        let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
        println!("C2F8 {tag} redémarrage : GetJob(100)={}", get(&mut c, 100));
        println!("C2F8 {tag} redémarrage : GetJob(1)={}", get(&mut c, 1));
        println!("C2F8 {tag} redémarrage : GetJob(2)={}", get(&mut c, 2));
        println!("C2F8 {tag} redémarrage : Stats={}", show(&c.call(&Request::GetQueueStats { channel_id: Some(1) })));
        drop(c);
        srv.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }
}

fn id_for_shard(k: usize, shards: usize, from: u128) -> u128 {
    (from..).find(|i| shard_for(1, &i.to_le_bytes(), shards) == k).unwrap()
}

fn timeline(base: &Path, root: &Path, shards: usize, stop: Arc<std::sync::atomic::AtomicBool>) -> std::thread::JoinHandle<Vec<String>> {
    let (base, root) = (base.to_path_buf(), root.to_path_buf());
    std::thread::spawn(move || {
        let t0 = Instant::now();
        let (mut last, mut out) = (String::new(), vec![]);
        while !stop.load(SeqCst) {
            let s = state(&base, &root, shards);
            let s = s.split_once(' ').map(|x| x.1.to_string()).unwrap_or_default();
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
    let by_shard = |k: usize| o.confirmed.iter().copied().find(|i| shard_for(1, &i.to_le_bytes(), shards) == k).unwrap();
    let new_ids: Vec<u128> = (0..shards).map(|k| id_for_shard(k, shards, 50_000_000 + 1000 * k as u128)).collect();

    // C/D/E/H : redémarrage à 0 octet libre, relevé par shard, chronologie des fichiers.
    let root = prepare(base, keep, "F8", false, 0);
    println!("C2F8 C avant redémarrage : {} | {}", state(base, &root, shards), listing(&root, shards));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tl = timeline(base, &root, shards, stop.clone());
    let srv = Server::start(cfg(&root, shards, 300)).expect("Server::start");
    println!("C2F8 C Server::start = OK (processus démarré)");
    std::thread::sleep(Duration::from_millis(1500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    for k in 0..shards {
        println!("C2F8 C shard {k} GetJob(confirmé {}) = {}", by_shard(k), get(&mut c, by_shard(k)));
    }
    println!("C2F8 C Stats(canal 1) = {}", show(&c.call(&Request::GetQueueStats { channel_id: Some(1) })));
    println!("C2F8 C Claim(canal 1) = {}", show(&c.call(&Request::ClaimNextJob { channel_id: 1, lease_ms: 30_000, wait_ms: 0 })));
    let mut accepted = vec![];
    for k in 0..shards {
        let r = c.call(&Request::PushJob(preq(new_ids[k], 8)));
        if matches!(r, Ok(Response::Push(_))) {
            accepted.push(new_ids[k]);
        }
        println!("C2F8 D shard {k} Push({}) = {}", new_ids[k], show(&r));
    }
    // F : libération d'espace sans redémarrage.
    let _ = std::fs::remove_file(base.join("ballast"));
    println!("C2F8 F espace libéré sans redémarrage : libre={}", free_bytes(base));
    std::thread::sleep(Duration::from_millis(1000));
    for k in 0..shards {
        let id = id_for_shard(k, shards, 60_000_000 + 1000 * k as u128);
        let r = c.call(&Request::PushJob(preq(id, 8)));
        println!("C2F8 F shard {k} Push({id}) après libération = {}", show(&r));
        println!("C2F8 F shard {k} GetJob(confirmé) après libération = {}", get(&mut c, by_shard(k)));
    }
    drop(c);
    stop.store(true, SeqCst);
    for l in tl.join().unwrap() {
        println!("C2F8 H chronologie fichiers : {l}");
    }
    srv.shutdown();
    println!("C2F8 F après arrêt : {}", listing(&root, shards));
    // Redémarrage avec espace : tout doit être retrouvé, dont les push acceptés par les shards sains.
    let srv = Server::start(cfg(&root, shards, 300)).expect("restart");
    std::thread::sleep(Duration::from_millis(1500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let found = o.confirmed.iter().filter(|i| matches!(c.call(&Request::GetJob { job_id: **i }), Ok(Response::Job(_)))).count();
    let acc = accepted.iter().filter(|i| matches!(c.call(&Request::GetJob { job_id: **i }), Ok(Response::Job(_)))).count();
    let rej: Vec<u128> = new_ids.iter().copied().filter(|i| !accepted.contains(i)).collect();
    let rej_present = rej.iter().filter(|i| matches!(c.call(&Request::GetJob { job_id: **i }), Ok(Response::Job(_)))).count();
    println!(
        "C2F8 E redémarrage avec espace : confirmées retrouvées={found}/{} ; push acceptés sur shards sains retrouvés={acc}/{} ; push refusés (Internal) présents={rej_present}/{}",
        o.confirmed.len(), accepted.len(), rej.len()
    );
    if found != o.confirmed.len() || acc != accepted.len() {
        FAILS.lock().unwrap().push("F8-E".into());
    }
    drop(c);
    srv.shutdown();

    // G : redémarrages répétés sans espace.
    let root = prepare(base, keep, "F8", false, 0);
    for n in 1..=3 {
        start_probe(base, &root, shards, 300, &o, &format!("G redémarrage {n}"), "F8");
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

// F8-H : confinement d'un shard en échec. shard-0 est un lien symbolique vers un petit tmpfs
// distinct (SE_ISO_SMALL) ; les autres shards restent sur SE_T7_DIR (espace libre).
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
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
    std::fs::create_dir_all(root.join("data")).unwrap();
    std::fs::create_dir_all(small.join("shard-0")).unwrap();
    std::os::unix::fs::symlink(small.join("shard-0"), root.join("data/shard-0")).unwrap();

    let srv = Server::start(cfg(&root, shards, 300)).expect("Server::start");
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let ok = |c: &mut C, id: u128| matches!(c.call(&Request::PushJob(preq(id, 600))), Ok(Response::Push(_)));
    let healthy: Vec<u128> = (1..shards).map(|k| id_for_shard(k, shards, 1_000 + 100 * k as u128)).collect();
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
    println!("C2F8H shard-0 saturé après {} pushes confirmés ; libre small = {} o", s0_ids.len(), free_bytes(&small));
    std::thread::sleep(Duration::from_millis(500));

    let (s1, s2, s3) = (healthy[0], healthy[1], healthy[2]);
    let mut bad = Vec::new();
    let mut check = |name: &str, got: String, pass: bool| {
        println!("C2F8H {name} : {} | {got}", if pass { "OK" } else { "VIOLÉ" });
        if !pass {
            bad.push(name.to_string());
        }
    };
    for (n, id) in [("I1 GetJob job confirmé s1", s1), ("I1 GetJob job confirmé s2", s2), ("I1 GetJob job confirmé s3", s3)] {
        let g = get(&mut c, id);
        check(n, g.clone(), is_job(&g));
    }
    let g = get(&mut c, s0_ids[0]);
    println!("C2F8H I1' GetJob job du shard-0 en échec (Internal attendu) : {g}");
    let r = show(&c.call(&Request::CancelJob { job_id: s3 }));
    check("I2 CancelJob job de s3", r.clone(), r.starts_with("Cancel"));
    let g = get(&mut c, 9_999_999_999);
    check("I3 GetJob inconnu sans faux NotFound", g.clone(), !g.contains("NotFound"));
    let r = show(&c.call(&Request::CancelJob { job_id: 9_999_999_999 }));
    check("I3 CancelJob inconnu sans faux NotFound", r.clone(), !r.contains("NotFound"));
    println!("C2F8H Stats (observation, strict ou partiel à définir) : {}", show(&c.call(&Request::GetQueueStats { channel_id: Some(1) })));
    println!("C2F8H Claim (shard sain attendu) : {}", show(&c.call(&Request::ClaimNextJob { channel_id: 1, lease_ms: 30_000, wait_ms: 0 })));
    srv.shutdown();

    // I4 : réparation de shard-0 (espace libéré) ; un redémarrage complet est nécessaire (le fail-stop est collant).
    for e in std::fs::read_dir(small.join("shard-0")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "tmp") {
            let _ = std::fs::remove_file(p);
        }
    }
    let srv = Server::start(cfg(&root, shards, 300)).expect("restart");
    std::thread::sleep(Duration::from_millis(500));
    let mut c: C = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
    let g = get(&mut c, s2);
    check("I4 GetJob s2 après réparation s0", g.clone(), is_job(&g));
    let g = get(&mut c, s0_ids[0]);
    println!("C2F8H I4' GetJob job du shard-0 après redémarrage (espace libre = {}) : {g}", free_bytes(&small));
    let st = show(&c.call(&Request::GetQueueStats { channel_id: Some(1) }));
    println!("C2F8H I4 Stats après redémarrage : {st}");
    srv.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(small.join("shard-0"));
    assert!(bad.is_empty(), "INVARIANTS VIOLÉS : {bad:?}");
}

// Montage : les shards listés dans `bad` pointent vers un tmpfs distinct (un par shard) qu'on peut saturer.
fn iso_start(base: &Path, smalls: &[(usize, PathBuf)], shards: usize) -> (PathBuf, Server) {
    let root = base.join("iso2");
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("data")).unwrap();
    for (k, s) in smalls {
        guard(s);
        let _ = std::fs::remove_dir_all(s.join(format!("shard-{k}")));
        std::fs::create_dir_all(s.join(format!("shard-{k}"))).unwrap();
        std::os::unix::fs::symlink(s.join(format!("shard-{k}")), root.join(format!("data/shard-{k}"))).unwrap();
    }
    let srv = Server::start(cfg(&root, shards, 300)).expect("Server::start");
    (root, srv)
}

fn push_ok(c: &mut C, id: u128) -> bool {
    matches!(c.call(&Request::PushJob(preq(id, 600))), Ok(Response::Push(_)))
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

// Test A : défaillances successives s0 puis s2.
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
        println!("C2F8H-A {name} : {} | {}", if pass { "OK" } else { "VIOLÉ" }, got.chars().take(110).collect::<String>());
        if !pass {
            bad.push(name.into());
        }
    };
    let n0 = saturate(&mut c, 0, shards, 10_000);
    std::thread::sleep(Duration::from_millis(500));
    println!("C2F8H-A 1. s0 saturé après {n0} pushes");
    let g = get(&mut c, j(2));
    chk("2. GetJob s2 (s0 en échec)", g.clone(), is_job(&g));
    let n2 = saturate(&mut c, 2, shards, 20_000);
    std::thread::sleep(Duration::from_millis(500));
    println!("C2F8H-A 3. s2 saturé après {n2} pushes");
    let g = get(&mut c, j(3));
    chk("4. GetJob s3 (s0 et s2 en échec)", g.clone(), is_job(&g));
    let g = get(&mut c, j(1));
    chk("4b. GetJob s1", g.clone(), is_job(&g));
    let g = get(&mut c, j(2));
    chk("5. GetJob job confirmé de s2 -> Internal", g.clone(), g.contains("Internal"));
    let g = get(&mut c, 9_999_999_999);
    chk("6. GetJob inconnu -> Internal", g.clone(), g.contains("Internal") && !g.contains("NotFound"));
    let r = show(&c.call(&Request::CancelJob { job_id: j(3) }));
    chk("7. CancelJob s3 (s0 et s2 en échec)", r.clone(), r.starts_with("Cancel"));
    let r = show(&c.call(&Request::CancelJob { job_id: j(2) }));
    chk("8. CancelJob job de s2 en échec -> Internal", r.clone(), r.contains("Internal"));
    srv.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(sm0.join("shard-0"));
    let _ = std::fs::remove_dir_all(sm2.join("shard-2"));
    assert!(bad.is_empty(), "INVARIANTS VIOLÉS : {bad:?}");
}

// Test B : annulations concurrentes du même job pendant que s0 est en échec.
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
    saturate(&mut c, 0, shards, 100_000);
    std::thread::sleep(Duration::from_millis(500));
    let mut bad: Vec<String> = Vec::new();
    let mut outcomes = std::collections::BTreeMap::<String, u32>::new();
    // Une moitié des jobs de s3 est annulée par deux clients simultanés ; les autres restent intacts.
    let targets: Vec<u128> = ids.iter().filter(|(k, _)| *k == 3).map(|(_, id)| *id).step_by(2).collect();
    for id in &targets {
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let hs: Vec<_> = (0..2)
            .map(|_| {
                let (b, id) = (barrier.clone(), *id);
                std::thread::spawn(move || {
                    let mut c: C = Client::connect_tcp(addr).unwrap();
                    b.wait();
                    show(&c.call(&Request::CancelJob { job_id: id }))
                })
            })
            .collect();
        let rs: Vec<String> = hs.into_iter().map(|h| h.join().unwrap()).collect();
        let oks = rs.iter().filter(|r| r.starts_with("Cancel")).count();
        for r in &rs {
            *outcomes.entry(r.chars().take(70).collect()).or_default() += 1;
        }
        if oks == 0 {
            bad.push(format!("aucun Cancel OK pour {id}: {rs:?}"));
        }
        let g = get(&mut c, *id);
        if !(is_job(&g) && g.contains("Cancel")) {
            bad.push(format!("job {id} non annulé : {g}"));
        }
    }
    for (n, o) in &outcomes {
        println!("C2F8H-B réponses : {n} x{o}");
    }
    for (k, id) in &ids {
        if *k == 3 && targets.contains(id) {
            continue;
        }
        let g = get(&mut c, *id);
        if !(is_job(&g) && g.contains("Ready")) {
            bad.push(format!("job {id} (shard {k}) modifié ou illisible : {g}"));
        }
    }
    println!("C2F8H-B {} annulations doubles sur s3, {} jobs témoins ; violations : {}", targets.len(), ids.len() - targets.len(), bad.len());
    srv.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(sm0.join("shard-0"));
    assert!(bad.is_empty(), "INVARIANTS VIOLÉS : {:?}", &bad[..bad.len().min(5)]);
}
