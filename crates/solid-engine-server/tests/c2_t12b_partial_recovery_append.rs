//! E9-H3 C2-T12-b: recovery after interruption of phase B of `finish_recovery`.
//! Disposable WAL fixtures built by copying/truncating files (no real crash, no simulated fsync,
//! no ENOSPC, no dm-error). The engine is not modified.
//! Classes: EXACT (startup Ok, states == reference, 1 transition per job, 2nd restart = 0 bytes),
//!          ERROR (startup refused, files unchanged, reproducible error),
//!          DIVERGENT (startup Ok but different state) = NO GO.
//! `cargo test --release -p solid-engine-server --test c2_t12b_partial_recovery_append -- --ignored --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

type C = Client<std::net::TcpStream>;
type Map = BTreeMap<u128, (JobState, u32)>;

fn preq(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: if id.is_multiple_of(10) { 1 } else { 5 },
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 32],
    }
}

fn start_dir(root: &Path, shards: usize) -> std::io::Result<(Server, C)> {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = shards;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(root.join("data").to_string_lossy().into());
    cfg.storage.snapshot_every_records = 0;
    cfg.jobs.completed_retention_ms = 3_600_000;
    cfg.jobs.retry.jitter = 0.0;
    cfg.jobs.retry.base_delay_ms = 3_600_000;
    cfg.jobs.retry.max_delay_ms = 3_600_000;
    let s = Server::start(cfg)?;
    let c = Client::connect_tcp(s.tcp_addr().unwrap())?;
    Ok((s, c))
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let t = to.join(e.file_name());
        if e.path().is_dir() {
            copy_dir(&e.path(), &t);
        } else {
            std::fs::copy(e.path(), &t).unwrap();
        }
    }
}

fn shard_dir(root: &Path, sh: usize) -> PathBuf {
    root.join("data").join(format!("shard-{sh}"))
}

fn wal_files(root: &Path, sh: usize) -> Vec<PathBuf> {
    let mut v: Vec<_> = std::fs::read_dir(shard_dir(root, sh))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
        .collect();
    v.sort();
    v
}

/// Bytes of all WAL segments of a shard, to compare "unchanged".
fn shard_bytes(root: &Path, sh: usize) -> Vec<Vec<u8>> {
    wal_files(root, sh)
        .iter()
        .map(|p| std::fs::read(p).unwrap())
        .collect()
}

/// (number of Retry, number of Dead, WAL bytes) over all shards.
fn count(root: &Path, shards: usize) -> (u64, u64, u64) {
    let (mut r, mut d, mut b) = (0, 0, 0);
    for sh in 0..shards {
        for p in wal_files(root, sh) {
            let data = std::fs::read(&p).unwrap();
            b += data.len() as u64;
            let mut off = 8usize;
            while off + 36 <= data.len() {
                let len = u32::from_le_bytes(data[off..off + 4].try_into().unwrap()) as usize;
                match data[off + 5] {
                    5 => r += 1,
                    6 => d += 1,
                    _ => {}
                }
                off += 36 + len;
            }
        }
    }
    (r, d, b)
}

fn fill(c: &mut C, jobs: u128) -> usize {
    let mut id = 1u128;
    while id <= jobs {
        let hi = (id + 255).min(jobs + 1);
        let batch: Vec<_> = (id..hi).map(preq).collect();
        assert!(matches!(
            c.call(&Request::PushBatch(batch)),
            Ok(Response::PushBatch(_))
        ));
        id = hi;
    }
    let mut claimed = 0;
    loop {
        match c
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 3_600_000,
                max: 256,
                wait_ms: 0,
            })
            .unwrap()
        {
            Response::ClaimBatch(v) if !v.is_empty() => claimed += v.len(),
            _ => return claimed,
        }
    }
}

fn states(c: &mut C, jobs: u128) -> Map {
    let mut m = Map::new();
    for id in 1..=jobs {
        if let Ok(Response::Job(j)) = c.call(&Request::GetJob { job_id: id }) {
            m.insert(id, (j.state, j.attempts));
        }
    }
    m
}

/// Segment containing phase B of a shard: (path, start offset of phase B, record ends).
fn phase_b(pre: &Path, post: &Path, sh: usize) -> (PathBuf, usize, Vec<usize>) {
    let last = wal_files(post, sh).pop().unwrap();
    let data = std::fs::read(&last).unwrap();
    let pre_len = std::fs::read(
        pre.join("data")
            .join(format!("shard-{sh}"))
            .join(last.file_name().unwrap()),
    )
    .map(|d| d.len())
    .unwrap_or(8);
    let mut ends = vec![];
    let mut off = pre_len;
    while off + 36 <= data.len() {
        let len = u32::from_le_bytes(data[off..off + 4].try_into().unwrap()) as usize;
        off += 36 + len;
        ends.push(off);
    }
    assert_eq!(
        off,
        data.len(),
        "phase B alignée sur des frontières de records"
    );
    (last, pre_len, ends)
}

#[derive(Debug, PartialEq)]
enum Class {
    Exact,
    Erreur(String),
    Divergent(String),
}

/// Starts on `dir`, classifies, then checks the second restart. `intact`: shards whose files must remain identical.
fn verify(
    dir: &Path,
    shards: usize,
    jobs: u128,
    reference: &Map,
    expect_rd: (u64, u64),
    intact: &[(usize, Vec<Vec<u8>>)],
) -> Class {
    let before: Vec<_> = (0..shards).map(|s| shard_bytes(dir, s)).collect();
    let (srv, mut c) = match start_dir(dir, shards) {
        Ok(x) => x,
        Err(e) => {
            let after: Vec<_> = (0..shards).map(|s| shard_bytes(dir, s)).collect();
            if before != after {
                return Class::Divergent("démarrage refusé mais fichiers modifiés".into());
            }
            // reproducibility
            let again = start_dir(dir, shards).err().map(|e| e.to_string());
            if again.as_deref() != Some(&e.to_string()) {
                return Class::Divergent(format!("erreur non reproductible : {e} / {again:?}"));
            }
            return Class::Erreur(e.to_string());
        }
    };
    let m = states(&mut c, jobs);
    drop(c);
    srv.shutdown();
    if &m != reference {
        let diff = m
            .iter()
            .filter(|(k, v)| reference.get(k) != Some(v))
            .count()
            + reference.keys().filter(|k| !m.contains_key(k)).count();
        return Class::Divergent(format!(
            "{diff} jobs différents de la référence (récupérés={}, ref={})",
            m.len(),
            reference.len()
        ));
    }
    let (r, d, b) = count(dir, shards);
    if (r, d) != expect_rd {
        return Class::Divergent(format!(
            "transitions Retry={r} Dead={d}, attendu {expect_rd:?}"
        ));
    }
    for (sh, bytes) in intact {
        if &shard_bytes(dir, *sh) != bytes {
            return Class::Divergent(format!("shard {sh} intact mais fichiers modifiés"));
        }
    }
    let (srv, mut c) = match start_dir(dir, shards) {
        Ok(x) => x,
        Err(e) => return Class::Divergent(format!("second redémarrage refusé : {e}")),
    };
    let m2 = states(&mut c, jobs);
    drop(c);
    srv.shutdown();
    let (_, _, b2) = count(dir, shards);
    if b2 != b || &m2 != reference {
        return Class::Divergent(format!(
            "second redémarrage : octets {b} → {b2}, états égaux={}",
            &m2 == reference
        ));
    }
    Class::Exact
}

struct Fixture {
    root: PathBuf,
    pre: PathBuf,
    post: PathBuf,
    reference: Map,
    expect_rd: (u64, u64),
    jobs: u128,
    shards: usize,
    phase_bytes: u64,
}

fn build(tag: &str, shards: usize, jobs: u128, rotate: Option<(u64, u64)>) -> Fixture {
    match rotate {
        Some((r, h)) => {
            std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", r.to_string());
            std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", h.to_string());
        }
        None => {
            std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
            std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
        }
    }
    let root = std::env::temp_dir().join(format!("se-c2t12b-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let base = root.join("base");
    let (srv, mut c) = start_dir(&base, shards).unwrap();
    let claimed = fill(&mut c, jobs);
    assert_eq!(claimed as u128, jobs);
    drop(c);
    srv.shutdown();
    let pre = root.join("pre");
    copy_dir(&base, &pre);
    // Undisturbed recovery = reference; its WAL is the "complete phase B" fixture.
    let (srv, mut c) = start_dir(&base, shards).unwrap();
    let reference = states(&mut c, jobs);
    drop(c);
    srv.shutdown();
    let post = root.join("post");
    copy_dir(&base, &post);
    let dead = (jobs / 10) as u64;
    let expect_rd = (jobs as u64 - dead, dead);
    let (r, d, b_pre) = count(&pre, shards);
    assert_eq!((r, d), (0, 0));
    let (r2, d2, b_post) = count(&post, shards);
    assert_eq!(
        (r2, d2),
        expect_rd,
        "référence : une transition par job Claimed"
    );
    assert!(reference.values().all(|(s, _)| *s != JobState::Claimed));
    Fixture {
        root,
        pre,
        post,
        reference,
        expect_rd,
        jobs,
        shards,
        phase_bytes: b_post - b_pre,
    }
}

fn variant_dir(f: &Fixture, n: &str) -> PathBuf {
    let d = f.root.join(format!("v-{n}"));
    let _ = std::fs::remove_dir_all(&d);
    copy_dir(&f.post, &d);
    d
}

fn truncate(path: &Path, len: usize) {
    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.set_len(len as u64).unwrap();
}

fn report(tag: &str, name: &str, got: &Class, expected: &str) {
    let (label, detail) = match got {
        Class::Exact => ("EXACT", String::new()),
        Class::Erreur(e) => ("ERREUR", e.clone()),
        Class::Divergent(e) => ("DIVERGENT", e.clone()),
    };
    println!("C2T12b {tag} {name:<44} → {label:<9} (attendu : {expected}) {detail}");
}

fn check(
    f: &Fixture,
    tag: &str,
    name: &str,
    dir: &Path,
    shard: usize,
    expected: &str,
    fails: &mut Vec<String>,
) -> Class {
    let intact: Vec<_> = (0..f.shards)
        .filter(|s| shard != usize::MAX && *s != shard)
        .map(|s| (s, shard_bytes(dir, s)))
        .collect();
    let got = verify(dir, f.shards, f.jobs, &f.reference, f.expect_rd, &intact);
    report(tag, name, &got, expected);
    if matches!(got, Class::Divergent(_)) {
        fails.push(format!("{tag} {name}"));
    }
    let _ = std::fs::remove_dir_all(dir);
    got
}

fn scenario(
    tag: &str,
    shards: usize,
    jobs: u128,
    rotate: Option<(u64, u64)>,
    target: usize,
    fails: &mut Vec<String>,
) {
    let f = build(tag, shards, jobs, rotate);
    let (seg, start, ends) = phase_b(&f.pre, &f.post, target);
    let n = ends.len();
    let seg_name = seg.file_name().unwrap().to_owned();
    println!(
        "C2T12b {tag} fixture : shards={shards} jobs={jobs} phase B totale={} o ; shard cible {target} : {n} records, segment {:?}, début phase B à {start} (segments neufs si = 8)",
        f.phase_bytes, seg_name
    );
    let at = |d: &Path| {
        d.join("data")
            .join(format!("shard-{target}"))
            .join(&seg_name)
    };
    let rec_start = |k: usize| if k == 0 { start } else { ends[k - 1] };

    // T12-b1: interruption before the append (WAL = pre).
    let d = f.root.join("v-b1");
    let _ = std::fs::remove_dir_all(&d);
    copy_dir(&f.pre, &d);
    check(
        &f,
        tag,
        "b1  avant append (WAL=pre)",
        &d,
        usize::MAX,
        "EXACT",
        fails,
    );

    // T12-b2: partial append.
    let cuts: Vec<(String, usize, &str)> = vec![
        (
            "b2a coupe dans l'en-tête du 1er record (+10)".into(),
            rec_start(0) + 10,
            "EXACT",
        ),
        (
            "b2b coupe dans le payload du 1er record (+34)".into(),
            rec_start(0) + 34,
            "EXACT",
        ),
        (
            "b2c frontière exacte, 0 record".into(),
            rec_start(0),
            "EXACT",
        ),
        ("b2c frontière exacte, k=1".into(), rec_start(1), "EXACT"),
        (
            format!("b2c frontière exacte, k={}", n / 2),
            rec_start(n / 2),
            "EXACT",
        ),
        (
            format!("b2c frontière exacte, k={}", n - 1),
            rec_start(n - 1),
            "EXACT",
        ),
        (
            "b2d record complet + en-tête partiel (+20)".into(),
            rec_start(1) + 20,
            "EXACT",
        ),
        (
            format!("b2d {} records + payload partiel (+34)", n / 2),
            rec_start(n / 2) + 34,
            "EXACT",
        ),
        (
            "b2e dernier record amputé d'1 octet (CRC)".into(),
            ends[n - 1] - 1,
            "EXACT",
        ),
        (
            "b3  phase B complète (tous les octets)".into(),
            ends[n - 1],
            "EXACT",
        ),
    ];
    for (name, cut, exp) in cuts {
        let d = variant_dir(
            &f,
            &(name.split_whitespace().next().unwrap().to_owned() + &cut.to_string()),
        );
        truncate(&at(&d), cut);
        check(&f, tag, &name, &d, target, exp, fails);
    }

    // Corruptions: CRC of the last record (end of file = treated as incomplete tail), middle of phase B, zeros.
    let d = variant_dir(&f, "flip-last");
    let mut data = std::fs::read(at(&d)).unwrap();
    let l = data.len();
    data[l - 1] ^= 0xFF;
    std::fs::write(at(&d), data).unwrap();
    check(
        &f,
        tag,
        "b2f CRC du dernier record altéré (fin de fichier)",
        &d,
        target,
        "EXACT",
        fails,
    );

    if n >= 3 {
        let d = variant_dir(&f, "flip-mid");
        let mut data = std::fs::read(at(&d)).unwrap();
        data[rec_start(1) + 40] ^= 0xFF;
        std::fs::write(at(&d), data).unwrap();
        check(
            &f,
            tag,
            "b2g octet altéré au milieu (records valides après)",
            &d,
            target,
            "ERREUR",
            fails,
        );
    }

    for (zeros, exp) in [(36usize, "EXACT"), (100, "ERREUR")] {
        let d = variant_dir(&f, &format!("zeros{zeros}"));
        truncate(&at(&d), rec_start(n / 2));
        let mut data = std::fs::read(at(&d)).unwrap();
        data.extend(std::iter::repeat_n(0u8, zeros));
        std::fs::write(at(&d), data).unwrap();
        check(
            &f,
            tag,
            &format!("b2h {} records puis {zeros} octets nuls", n / 2),
            &d,
            target,
            exp,
            fails,
        );
    }
    let _ = std::fs::remove_dir_all(&f.root);
}

#[test]
#[ignore]
fn c2_t12b_partial_recovery_append() {
    let mut fails = vec![];
    // 1 shard, 400 Claimed jobs (360 Retry + 40 Dead).
    scenario("S1", 1, 400, None, 0, &mut fails);
    // 1 shard, fine rotation: phase B is in a dedicated segment (8 B segment header).
    scenario("R1", 1, 400, Some((4 * 1024, 8 * 1024)), 0, &mut fails);
    // 4 shards, a single shard (2) receives the partial append; the others must remain identical.
    scenario("S4", 4, 2_000, None, 2, &mut fails);
    assert!(
        fails.is_empty(),
        "NO GO : récupération déclarée réussie avec divergence ou erreur non propre : {fails:?}"
    );
}
