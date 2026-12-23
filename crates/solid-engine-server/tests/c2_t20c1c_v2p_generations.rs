//! C2-T20-C1c-V2-P: semantics of `retain_generations=2` and progression over 2-3 snapshots (real storage, engine unchanged).
//! `cargo test --release -p solid-engine-server --test c2_t20c1c_v2p_generations -- --nocapture --test-threads=1`
use solid_engine_core::config::Config;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_storage::{recover_shard_at, Wal};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const T0: u64 = 1_000_000;

struct Tmp(PathBuf);
impl Tmp {
    fn new(tag: &str) -> Tmp {
        let p = std::env::temp_dir().join(format!("se-v2p-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Tmp(p)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn push(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 32],
    }
}

fn ls(dir: &Path, prefix: &str) -> Vec<(String, u64)> {
    let mut v: Vec<(String, u64)> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(prefix))
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                e.metadata().unwrap().len(),
            )
        })
        .collect();
    v.sort();
    v
}

fn wal_bytes(d: &Path) -> u64 {
    ls(d, "wal-").iter().map(|x| x.1).sum()
}

fn fill(sh: &mut Shard, wal: &mut Wal, from: u128, n: u128) {
    for i in from..from + n {
        sh.push(push(i), T0).unwrap();
        wal.append(&sh.take_log()).unwrap();
    }
    wal.sync().unwrap();
}

/// Engine snapshot: returns (seq, WAL bytes freed) or None if already covered (same seq).
fn snap(sh: &Shard, wal: &mut Wal, d: &Path) -> Option<(u64, u64)> {
    let before = wal_bytes(d);
    let state = sh.encode_snapshot();
    let job = wal.snapshot_begin(wal.last_seq()).unwrap()?;
    job.publish(&state).unwrap();
    wal.snapshot_finish(job.seq).unwrap();
    Some((job.seq, before - wal_bytes(d).min(before)))
}

fn clone_dir(src: &Path, tag: &str) -> Tmp {
    let t = Tmp::new(tag);
    for e in fs::read_dir(src).unwrap().flatten() {
        fs::copy(e.path(), t.0.join(e.file_name())).unwrap();
    }
    t
}

fn recovered_last_seq(d: &Path) -> u64 {
    recover_shard_at(d, 0, cfg(), T0).unwrap().1.last_seq()
}

/// Three successive snapshots, same seq: the 2nd and 3rd are refused by `snapshot_begin` (no new generation).
/// With new records, the deletion boundary advances one snapshot at a time (bound = previous snapshot).
#[test]
fn v2p_same_seq_is_not_a_generation_and_boundary_advances_one_distinct_snapshot_at_a_time() {
    let t = Tmp::new("main");
    let (mut sh, mut wal) = recover_shard_at(&t.0, 0, cfg(), T0).unwrap();
    wal.set_rotation(1_500, 3_000);
    wal.set_retain_generations(2);

    fill(&mut sh, &mut wal, 1, 60);
    let (s1, f1) = snap(&sh, &mut wal, &t.0).unwrap();
    println!(
        "S1 seq={s1} libéré {f1} o ; segments {:?} ; snaps {:?}",
        ls(&t.0, "wal-").len(),
        ls(&t.0, "snap-").len()
    );
    fill(&mut sh, &mut wal, 100, 60);
    println!(
        "reclaim_bound avant S2 = {:?} (snapshot_seq={})",
        wal.reclaim_bound(),
        wal.durable_snapshot_seq()
    );
    let (s2, f2) = snap(&sh, &mut wal, &t.0).unwrap();
    println!("S2 seq={s2} libéré {f2} o");
    assert!(s2 > s1);
    assert_eq!(
        f2, 0,
        "S2 : borne = S1, déjà purgée jusqu'à S1 → rien de nouveau"
    );

    // same seq: refused, no disk effect
    let (w0, n0) = (wal_bytes(&t.0), ls(&t.0, "snap-"));
    for k in 0..3 {
        assert!(
            snap(&sh, &mut wal, &t.0).is_none(),
            "re-snapshot au même seq #{k}"
        );
    }
    assert_eq!(
        (wal_bytes(&t.0), ls(&t.0, "snap-")),
        (w0, n0),
        "aucun effet disque"
    );
    assert_eq!(
        ls(&t.0, "snap-").len(),
        2,
        "exactement deux générations (S1, S2)"
    );

    // a single new record enables S3: bound = S2 → purge up to S2
    fill(&mut sh, &mut wal, 1000, 1);
    println!("reclaim_bound avant S3 = {:?}", wal.reclaim_bound());
    let (s3, f3) = snap(&sh, &mut wal, &t.0).unwrap();
    println!(
        "S3 seq={s3} libéré {f3} o ; segments restants {} ; snaps {:?}",
        ls(&t.0, "wal-").len(),
        ls(&t.0, "snap-")
    );
    assert!(
        s3 == s2 + 1 && f3 > 0,
        "S3 (1 record neuf) libère les segments couverts par S2"
    );
    assert_eq!(ls(&t.0, "snap-").len(), 2, "générations S2, S3");

    // restart: normal selection, then fallback to S2 if S3 is corrupted
    let a = clone_dir(&t.0, "a");
    assert_eq!(recovered_last_seq(&a.0), s3);
    let b = clone_dir(&t.0, "b");
    let newest = ls(&b.0, "snap-").pop().unwrap().0;
    let mut data = fs::read(b.0.join(&newest)).unwrap();
    let mid = data.len() / 2;
    data[mid] ^= 0xFF;
    fs::write(b.0.join(&newest), data).unwrap();
    assert_eq!(recovered_last_seq(&b.0), s3, "repli sur S2 + WAL complet");
}

/// Zero new records: no snapshot sequence can free more after S2 (S3 is impossible).
#[test]
fn v2p_without_new_records_no_snapshot_sequence_frees_more() {
    let t = Tmp::new("zero");
    let (mut sh, mut wal) = recover_shard_at(&t.0, 0, cfg(), T0).unwrap();
    wal.set_rotation(1_500, 3_000);
    wal.set_retain_generations(2);
    fill(&mut sh, &mut wal, 1, 60);
    snap(&sh, &mut wal, &t.0).unwrap();
    fill(&mut sh, &mut wal, 100, 60);
    snap(&sh, &mut wal, &t.0).unwrap();
    let w = wal_bytes(&t.0);
    for _ in 0..5 {
        assert!(snap(&sh, &mut wal, &t.0).is_none());
    }
    assert_eq!(wal_bytes(&t.0), w);
}
