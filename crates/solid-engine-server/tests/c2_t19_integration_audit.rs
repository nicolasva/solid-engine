//! E9-H3 C2-T19: integration hypotheses confronted with real storage (disposable fixtures, engine unchanged).
//! Q1 rotations by `append`; Q2 physical residue of a failed snapshot publication; Q3 physical peak with 1 or 2 generations.
//! `cargo test --release -p solid-engine-server --test c2_t19_integration_audit -- --nocapture --test-threads=1`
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
        let p = std::env::temp_dir().join(format!("se-c2t19-{tag}-{}", std::process::id()));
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

fn ls(dir: &Path, prefix: &str, suffix: &str) -> Vec<(String, u64)> {
    let mut v: Vec<(String, u64)> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with(prefix) && n.ends_with(suffix)
        })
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

fn total(dir: &Path) -> u64 {
    fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.metadata().unwrap().len())
        .sum()
}

fn fill(sh: &mut Shard, wal: &mut Wal, from: u128, n: u128) {
    for i in from..from + n {
        sh.push(push(i), T0).unwrap();
        wal.append(&sh.take_log()).unwrap();
    }
    wal.sync().unwrap();
}

#[test]
fn t19_q1_at_most_one_rotation_per_append() {
    let t = Tmp::new("q1");
    let (mut sh, mut wal) = recover_shard_at(&t.0, 0, cfg(), T0).unwrap();
    wal.set_rotation(300, 300);
    let mut worst = 0;
    let mut id = 1u128;
    for batch in [1u128, 3, 7, 40, 2, 100] {
        let before = ls(&t.0, "wal-", ".log").len();
        for _ in 0..batch {
            sh.push(push(id), T0).unwrap();
            id += 1;
        }
        let recs = sh.take_log();
        let n: u64 = recs.iter().map(|r| r.wire_len()).sum();
        wal.append(&recs).unwrap();
        let delta = ls(&t.0, "wal-", ".log").len() - before;
        worst = worst.max(delta);
        println!("T19-Q1 append de {batch} records ({n} o, plafond de segment 300) : +{delta} segment(s)");
        assert!(delta <= 1);
    }
    println!("T19-Q1 maximum observé : {worst} rotation par append, y compris lot plus grand que le plafond (écrit seul dans un segment neuf)");
}

#[test]
fn t19_q2_failed_publish_leaves_physical_tmp_until_recovery() {
    let t = Tmp::new("q2");
    let (mut sh, mut wal) = recover_shard_at(&t.0, 0, cfg(), T0).unwrap();
    fill(&mut sh, &mut wal, 1, 30);
    let state = sh.encode_snapshot();
    let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
    // A directory with the final name makes the rename fail after the .tmp write and sync.
    fs::create_dir(t.0.join(format!("snap-{:020}.snap", job.seq))).unwrap();
    let before = total(&t.0);
    let r = job.publish(&state);
    let tmps = ls(&t.0, "snap-", ".tmp");
    println!(
        "T19-Q2 publication échouée ({}) : .tmp restants {tmps:?} ; état {} o ; total disque {before} -> {} o (résidu = taille du snapshot + 30 o d'en-tête/CRC)",
        r.is_err(),
        state.len(),
        total(&t.0)
    );
    assert!(r.is_err() && tmps.len() == 1);
    assert_eq!(tmps[0].1, state.len() as u64 + 30);
    drop((sh, wal));
    fs::remove_dir(t.0.join(format!("snap-{:020}.snap", job.seq))).unwrap();
    let (_s2, _w2) = recover_shard_at(&t.0, 0, cfg(), T0 + 1).unwrap();
    println!(
        "T19-Q2 après recovery : .tmp restants {:?} (supprimés au démarrage)",
        ls(&t.0, "snap-", ".tmp")
    );
    assert!(ls(&t.0, "snap-", ".tmp").is_empty());
}

fn cycles(gens: u8) -> (u64, u64, u64, usize) {
    let t = Tmp::new(&format!("q3-{gens}"));
    let (mut sh, mut wal) = recover_shard_at(&t.0, 0, cfg(), T0).unwrap();
    wal.set_rotation(1_500, 3_000);
    wal.set_retain_generations(gens);
    let (mut peak, mut steady, mut state_len) = (0, 0, 0);
    let mut max_files = 0;
    for c in 0..6u128 {
        fill(&mut sh, &mut wal, 1 + c * 40, 40);
        let state = sh.encode_snapshot();
        state_len = state.len() as u64;
        let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
        job.publish(&state).unwrap();
        peak = peak.max(total(&t.0));
        wal.snapshot_finish(job.seq).unwrap();
        steady = total(&t.0);
        max_files =
            max_files.max(ls(&t.0, "wal-", ".log").len() + ls(&t.0, "snap-", ".snap").len());
    }
    (peak, steady, state_len, max_files)
}

#[test]
fn t19_q3_physical_peak_one_vs_two_generations() {
    let (p1, s1, st, f1) = cycles(1);
    let (p2, s2, _, f2) = cycles(2);
    println!("T19-Q3 état vivant final {st} o (+30 d'en-tête par snapshot)");
    println!("T19-Q3 1 génération : pic (snapshot publié, avant suppression) {p1} o, après finish {s1} o, fichiers max {f1}");
    println!("T19-Q3 2 générations : pic {p2} o, après finish {s2} o, fichiers max {f2} ; surcoût du pic = +{} o ({:.0} %)", p2 - p1, (p2 as f64 / p1 as f64 - 1.0) * 100.0);
    assert!(p2 > p1 && s2 > s1, "2 générations : plus d'octets présents");
    assert!(p1 >= s1);
}
