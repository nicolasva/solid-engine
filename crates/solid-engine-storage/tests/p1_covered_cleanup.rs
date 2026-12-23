//! V3-B P1: on recovery, a durable snapshot completes the cleanup of the segments it covers (shutdown occurring
//! between its durability and `remove_covered`). No record written, no new snapshot.
use solid_engine_core::config::Config;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_storage::*;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

static SERIAL: Mutex<()> = Mutex::new(());

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        let p =
            std::env::temp_dir().join(format!("se-p1-{tag}-{}-{}", std::process::id(), now_ms()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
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
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: id.to_le_bytes().to_vec(),
    }
}

fn files(dir: &Path, prefix: &str) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with(prefix))
        .collect();
    v.sort();
    v
}

fn ready(dir: &Path) -> (u64, u64) {
    let (mut shard, wal) = recover_shard(dir, 0, cfg()).unwrap();
    (shard.stats(Some(1), now_ms()).ready as u64, wal.last_seq())
}

/// Reproduces K4/K5: durable snapshot at `last_seq`, all old segments still present.
/// `extra`: records added after the snapshot (in the next segment, or the same one without rotation).
fn crash_state(tag: &str, rotation: (u64, u64), n: u128, extra: u128) -> (Dir, Vec<String>) {
    let d = Dir::new(tag);
    let (mut shard, mut wal) = recover_shard(&d.0, 0, cfg()).unwrap();
    wal.set_rotation(rotation.0, rotation.1);
    let persist = |shard: &mut Shard, wal: &mut Wal, id| {
        shard.push(push(id), now_ms()).unwrap();
        wal.append(&shard.take_log()).unwrap();
        wal.sync().unwrap();
    };
    for id in 1..=n {
        persist(&mut shard, &mut wal, id);
    }
    let before = Dir::new(&format!("{tag}-before"));
    for e in std::fs::read_dir(&d.0).unwrap() {
        let e = e.unwrap();
        if e.file_name().to_str().unwrap().starts_with("wal-") {
            std::fs::copy(e.path(), before.0.join(e.file_name())).unwrap();
        }
    }
    wal.snapshot(&shard.encode_snapshot()).unwrap();
    for id in n + 1..=n + extra {
        persist(&mut shard, &mut wal, id);
    }
    drop((shard, wal));
    for name in files(&before.0, "wal-") {
        let dst = d.0.join(&name);
        if !dst.exists() {
            std::fs::copy(before.0.join(&name), dst).unwrap();
        }
    }
    let present = files(&d.0, "wal-");
    (d, present)
}

const SMALL: (u64, u64) = (200, 400);

#[test]
fn p1a_covered_segments_are_removed_without_any_new_record() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, before) = crash_state("a", SMALL, 30, 0);
    assert!(before.len() > 3, "{before:?}");
    assert_eq!(files(&d.0, "snap-").len(), 1);
    let (n, last) = ready(&d.0);
    assert_eq!(
        (n, last),
        (30, 30),
        "aucun record écrit par la récupération"
    );
    let after = files(&d.0, "wal-");
    assert!(after.len() < before.len(), "{before:?} -> {after:?}");
    assert_eq!(files(&d.0, "snap-").len(), 1, "le snapshot est conservé");
}

#[test]
fn p1g_cleanup_is_idempotent_across_restarts() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, _) = crash_state("g", SMALL, 30, 0);
    assert_eq!(ready(&d.0), (30, 30));
    let once = files(&d.0, "wal-");
    for _ in 0..3 {
        assert_eq!(ready(&d.0), (30, 30));
        assert_eq!(files(&d.0, "wal-"), once);
    }
}

#[test]
fn p1e_without_snapshot_nothing_is_removed() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, before) = crash_state("e", SMALL, 30, 0);
    for s in files(&d.0, "snap-") {
        std::fs::remove_file(d.0.join(s)).unwrap();
    }
    assert_eq!(ready(&d.0), (30, 30));
    assert_eq!(files(&d.0, "wal-"), before);
}

#[test]
fn p1e_rejected_snapshot_removes_nothing() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, before) = crash_state("e2", SMALL, 30, 0);
    let snap = d.0.join(files(&d.0, "snap-").pop().unwrap());
    let mut data = std::fs::read(&snap).unwrap();
    let mid = data.len() / 2;
    data[mid] ^= 0xff;
    std::fs::write(&snap, data).unwrap();
    assert_eq!(ready(&d.0), (30, 30), "repli sur le WAL complet");
    assert_eq!(
        files(&d.0, "wal-"),
        before,
        "snapshot écarté : aucune suppression"
    );
}

#[test]
fn p1f_segment_straddling_the_boundary_is_kept() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Without threshold rotation: a single segment contains records before and after the snapshot.
    let (d, before) = crash_state("f", (1 << 20, 2 << 20), 10, 6);
    assert_eq!(before.len(), 1, "{before:?}");
    assert_eq!(ready(&d.0), (16, 16));
    assert_eq!(files(&d.0, "wal-"), before);
}

#[test]
fn p1_records_after_the_snapshot_survive_cleanup() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, _) = crash_state("after", SMALL, 30, 9);
    assert_eq!(ready(&d.0), (39, 39));
    assert_eq!(ready(&d.0), (39, 39));
}

#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn p1b_failure_during_unlinks_is_recovered_exactly_and_completed_later() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, before) = crash_state("b", SMALL, 30, 0);
    set_remove_fail_nth(3);
    assert_eq!(ready(&d.0), (30, 30));
    set_remove_fail_nth(0);
    let partial = files(&d.0, "wal-");
    assert!(
        partial.len() < before.len() && partial.len() > 2,
        "{before:?} -> {partial:?}"
    );
    assert_eq!(ready(&d.0), (30, 30));
    assert!(
        files(&d.0, "wal-").len() < partial.len(),
        "le redémarrage suivant achève le nettoyage"
    );
}

#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn p1c_dir_sync_failure_after_unlinks_does_not_break_recovery() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, _) = crash_state("c", SMALL, 30, 0);
    DIR_SYNC_FAIL.store(true, std::sync::atomic::Ordering::SeqCst);
    let r = ready(&d.0);
    DIR_SYNC_FAIL.store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(r, (30, 30));
    let after = files(&d.0, "wal-");
    assert_eq!(ready(&d.0), (30, 30));
    assert_eq!(
        files(&d.0, "wal-"),
        after,
        "aucune suppression supplémentaire ni restauration"
    );
}

const RETAIN: &str = "SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS";

/// Two snapshot generations (S1 at 20, S2 at 30), all segments still present (shutdown before any cleanup).
fn two_generation_state(tag: &str) -> (Dir, Vec<String>) {
    std::env::set_var(RETAIN, "2");
    let d = Dir::new(tag);
    let all = Dir::new(&format!("{tag}-all"));
    let keep = |from: &Path, to: &Path| {
        for e in std::fs::read_dir(from).unwrap() {
            let e = e.unwrap();
            if e.file_name().to_str().unwrap().starts_with("wal-") {
                std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
            }
        }
    };
    let (mut shard, mut wal) = recover_shard(&d.0, 0, cfg()).unwrap();
    wal.set_rotation(SMALL.0, SMALL.1);
    for id in 1..=30u128 {
        shard.push(push(id), now_ms()).unwrap();
        wal.append(&shard.take_log()).unwrap();
        wal.sync().unwrap();
        keep(&d.0, &all.0);
        if id == 20 || id == 30 {
            wal.snapshot(&shard.encode_snapshot()).unwrap();
        }
    }
    drop((shard, wal));
    keep(&all.0, &d.0); // copies only overwrite identical segments; restores the deleted ones
    (d, files(&all.0, "wal-"))
}

#[test]
fn p1_two_generations_never_remove_retained_segments() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (d, segs) = two_generation_state("two");
    assert_eq!(files(&d.0, "snap-").len(), 2, "deux générations");
    assert!(segs.len() > 3, "{segs:?}");
    assert_eq!(files(&d.0, "wal-"), segs);
    for _ in 0..2 {
        assert_eq!(ready(&d.0), (30, 30));
        assert_eq!(
            files(&d.0, "wal-"),
            segs,
            "rétention à deux générations : aucun segment supprimé"
        );
        assert_eq!(files(&d.0, "snap-").len(), 2);
    }
    // A single valid generation remains (S2 lost, or S1 lost): still no deletion.
    for lost in [0usize, 1] {
        let c = Dir::new(&format!("two-lost{lost}"));
        for e in std::fs::read_dir(&d.0).unwrap() {
            let e = e.unwrap();
            std::fs::copy(e.path(), c.0.join(e.file_name())).ok();
        }
        let snaps = files(&c.0, "snap-");
        std::fs::remove_file(c.0.join(&snaps[if lost == 0 { 1 } else { 0 }])).unwrap();
        assert_eq!(ready(&c.0), (30, 30), "lost={lost}");
        assert_eq!(files(&c.0, "wal-"), segs, "lost={lost}");
    }
    // Witness: the same tree in 1-generation mode is indeed cleaned (the test discriminates).
    std::env::set_var(RETAIN, "1");
    let c = Dir::new("two-ctrl");
    for e in std::fs::read_dir(&d.0).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), c.0.join(e.file_name())).ok();
    }
    assert_eq!(ready(&c.0), (30, 30));
    assert!(files(&c.0, "wal-").len() < segs.len());
    std::env::remove_var(RETAIN);
}
