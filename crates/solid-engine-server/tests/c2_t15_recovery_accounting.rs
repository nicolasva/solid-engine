//! E9-H3 C2-T15: what remains physically present after recovery, rebuilt obligations, reduced cap.
//! A (real engine via the storage API, throwaway fixtures, engine unchanged): truncation of the torn tail, truncated non-
//! final segment, incomplete rotation header, obsolete segments not deleted, `finish_recovery` writes
//! (bytes, rotation), idempotence of the 2nd restart. C (standalone model): cap reduced between two startups.
//! `cargo test --release -p solid-engine-server --test c2_t15_recovery_accounting -- --nocapture --test-threads=1`
use solid_engine_core::config::Config;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_storage::{recover_shard_at, Wal};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const T0: u64 = 1_000_000;
const MAGIC_LEN: u64 = 8;

struct Tmp(PathBuf);
impl Tmp {
    fn new(tag: &str) -> Tmp {
        let p = std::env::temp_dir().join(format!("se-c2t15-{tag}-{}", std::process::id()));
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

fn files(dir: &Path, prefix: &str) -> Vec<(String, u64)> {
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

fn wal_total(dir: &Path) -> u64 {
    files(dir, "wal-").iter().map(|f| f.1).sum()
}

fn last_wal(dir: &Path) -> PathBuf {
    dir.join(&files(dir, "wal-").last().unwrap().0)
}

fn push(id: u128, max_attempts: u32) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 32],
    }
}

/// Writes `n` jobs of which `claimed` are reserved; returns the last seq written. `rotate`: (rotate, hard) during construction.
fn build(
    dir: &Path,
    n: u128,
    claimed: usize,
    max_attempts: u32,
    rotate: Option<(u64, u64)>,
) -> u64 {
    let (mut sh, mut wal) = recover_shard_at(dir, 0, cfg(), T0).unwrap();
    // C2.1 final: a rebuilt state is only operational after an explicit transition (fixture, without INCARNATION file).
    sh.set_incarnation(1);
    if let Some((r, h)) = rotate {
        wal.set_rotation(r, h);
    }
    for i in 1..=n {
        sh.push(push(i, max_attempts), T0).unwrap();
        wal.append(&sh.take_log()).unwrap();
    }
    for _ in 0..claimed {
        sh.claim(1, 600_000, T0).unwrap().unwrap();
        wal.append(&sh.take_log()).unwrap();
    }
    wal.sync().unwrap();
    wal.last_seq()
}

fn recover(dir: &Path) -> std::result::Result<(Shard, Wal), String> {
    recover_shard_at(dir, 0, cfg(), T0 + 1_000).map_err(|e| format!("{e:?}"))
}

fn stats(sh: &mut Shard) -> (u64, u64, u64, u64) {
    let s = sh.stats(Some(1), T0 + 1_000);
    (s.ready, s.claimed, s.scheduled, s.dead)
}

#[test]
fn t15_a1_clean_recovery_writes_one_transition_per_claimed_job() {
    for (ma, per_job, kind) in [(3u32, 52u64, "Retry"), (1, 44, "Dead")] {
        let t = Tmp::new("a1");
        build(&t.0, 10, 4, ma, None);
        let before = wal_total(&t.0);
        let (mut sh, wal) = recover(&t.0).unwrap();
        let after = wal_total(&t.0);
        let st = stats(&mut sh);
        drop((sh, wal));
        let (mut sh2, wal2) = recover(&t.0).unwrap();
        let again = wal_total(&t.0);
        println!(
            "T15-A1 4 jobs Claimed (max_attempts={ma}) : WAL {before} -> {after} o (+{} = 4 x {kind} {per_job}) ; (ready,claimed,scheduled,dead)={st:?} ; 2e redémarrage : +{} o",
            after - before,
            again - after
        );
        assert_eq!(
            after - before,
            4 * per_job,
            "une transition par job Claimed"
        );
        assert!(per_job <= 52, "couvert par le crédit de lease D7 (52)");
        assert_eq!(stats(&mut sh2).1, 0);
        assert_eq!(again, after, "le 2e redémarrage n'écrit rien");
        drop(wal2);
    }
}

#[test]
fn t15_a2_torn_tail_is_refused_and_bytes_are_preserved() {
    // Q-C10 option A: an incomplete tail without proof of non-necessity is refused, nothing is truncated.
    let t = Tmp::new("a2");
    build(&t.0, 10, 4, 3, None);
    let full = wal_total(&t.0);
    let seg = last_wal(&t.0);
    fs::OpenOptions::new()
        .write(true)
        .open(&seg)
        .unwrap()
        .set_len(full - 5)
        .unwrap();
    let before = fs::read(&seg).unwrap();
    assert!(recover(&t.0).is_err(), "queue incomplète acceptée");
    assert_eq!(
        fs::read(&seg).unwrap(),
        before,
        "octets modifiés par le refus"
    );
}

#[test]
fn t15_a3_torn_segment_header_and_empty_rotated_segment() {
    for (name, magic_bytes) in [
        ("vide (0 o)", 0usize),
        ("en-tête partiel (4 o)", 4),
        ("en-tête complet (8 o)", 8),
    ] {
        let t = Tmp::new("a3");
        let last = build(&t.0, 6, 2, 3, None);
        let before = wal_total(&t.0);
        let seg = t.0.join(format!("wal-{:020}.log", last + 1));
        fs::write(&seg, &b"SEWAL\0\0\x01"[..magic_bytes]).ok();
        let probe = files(&t.0, "wal-");
        if magic_bytes < 8 {
            // Q-C10: interrupted created segment and truncated segment are indistinguishable; refusal, bytes intact.
            assert!(recover(&t.0).is_err(), "{name} : accepté");
            assert_eq!(
                fs::read(&seg).unwrap(),
                b"SEWAL\0\0\x01"[..magic_bytes].to_vec(),
                "{name} : octets modifiés"
            );
            continue;
        }
        let (sh, wal) = recover(&t.0).unwrap();
        let after = files(&t.0, "wal-");
        println!("T15-A3 {name} : segments avant {probe:?} ; après recovery {after:?} ; total {before} -> {} o", wal_total(&t.0));
        drop((sh, wal));
    }
}

#[test]
fn t15_a4_corrupt_non_final_segment_refuses_start_and_leaves_files_untouched() {
    let t = Tmp::new("a4");
    build(&t.0, 40, 0, 3, Some((300, 300)));
    let segs = files(&t.0, "wal-");
    assert!(segs.len() >= 3, "fixture : plusieurs segments ({segs:?})");
    let first = t.0.join(&segs[0].0);
    fs::OpenOptions::new()
        .write(true)
        .open(&first)
        .unwrap()
        .set_len(segs[0].1 - 5)
        .unwrap();
    let before = files(&t.0, "wal-");
    let r = recover(&t.0);
    let after = files(&t.0, "wal-");
    println!(
        "T15-A4 segment non final tronqué de 5 o : démarrage {} ; fichiers inchangés={}",
        if r.is_err() { "REFUSÉ" } else { "ACCEPTÉ" },
        before == after
    );
    assert!(r.is_err());
    assert_eq!(before, after);
}

#[test]
fn t15_a5_obsolete_segments_stay_on_disk_after_recovery() {
    let t = Tmp::new("a5");
    let (mut sh, mut wal) = recover_shard_at(&t.0, 0, cfg(), T0).unwrap();
    wal.set_rotation(300, 300);
    for i in 1..=40 {
        sh.push(push(i, 3), T0).unwrap();
        wal.append(&sh.take_log()).unwrap();
    }
    wal.sync().unwrap();
    let bak = Tmp::new("a5bak");
    for (n, _) in files(&t.0, "wal-") {
        fs::copy(t.0.join(&n), bak.0.join(&n)).unwrap();
    }
    wal.snapshot(&sh.encode_snapshot()).unwrap();
    let removed: Vec<(String, u64)> = files(&bak.0, "wal-")
        .into_iter()
        .filter(|(n, _)| !t.0.join(n).exists())
        .collect();
    // An unlink that did not complete (crash between publication and cleanup): the covered segments come back.
    for (n, _) in &removed {
        fs::copy(bak.0.join(n), t.0.join(n)).unwrap();
    }
    drop((sh, wal));
    let snap = files(&t.0, "snap-");
    let obsolete: u64 = removed.iter().map(|r| r.1).sum();
    let before = wal_total(&t.0);
    let (sh, wal) = recover(&t.0).unwrap();
    let after = files(&t.0, "wal-");
    let still = removed.iter().filter(|(n, _)| t.0.join(n).exists()).count();
    println!(
        "T15-A5 snapshot {snap:?} ; {} segments couverts ({obsolete} o) rétablis ; après recovery : {still}/{} encore présents, WAL total {before} -> {} o",
        removed.len(),
        removed.len(),
        wal_total(&t.0)
    );
    assert!(
        !removed.is_empty(),
        "fixture : le snapshot doit avoir supprimé des segments"
    );
    assert_eq!(
        still, 0,
        "la recovery supprime désormais les segments couverts par le snapshot"
    );
    let _ = (after, sh, wal);
}

#[test]
fn t15_a6_recovery_append_can_rotate_and_costs_an_unfunded_header() {
    let t = Tmp::new("a6");
    build(&t.0, 10, 4, 3, None);
    let before = files(&t.0, "wal-");
    let size = before.last().unwrap().1;
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", (size + 10).to_string());
    std::env::set_var(
        "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES",
        (size + 10).to_string(),
    );
    let r = recover(&t.0);
    std::env::remove_var("SOLID_ENGINE_WAL_ROTATE_BYTES");
    std::env::remove_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES");
    let (sh, wal) = r.unwrap();
    let after = files(&t.0, "wal-");
    let delta: u64 =
        after.iter().map(|f| f.1).sum::<u64>() - before.iter().map(|f| f.1).sum::<u64>();
    println!("T15-A6 plafond de segment juste au-dessus de {size} o : {} -> {} segments ; delta total {delta} o = 4x52 + {} o d'en-tête", before.len(), after.len(), delta - 4 * 52);
    assert_eq!(
        after.len(),
        before.len() + 1,
        "l'écriture de recovery a déclenché une rotation"
    );
    assert_eq!(
        delta,
        4 * 52 + MAGIC_LEN,
        "la rotation de recovery ajoute 8 o non couverts par les 52 o de lease"
    );
    drop((sh, wal));
}

/// T15-C: cap reduced between two startups. Standalone model (D7: claim = 60 + 52 credit; ack = 44 taken from the credit).
#[derive(Clone, Debug)]
struct Disk {
    l: u64,
    p: u64,        // bytes present (WAL + snapshot)
    obsolete: u64, // part of p reclaimable by a snapshot
    o: u64,        // lease credits of Claimed jobs
    ready: u64,
    claimed: u64,
    snap: u64, // size of a new snapshot
    snap_reserve: u64,
}

impl Disk {
    fn u(&self) -> u64 {
        self.p + self.o
    }
    fn claim(&mut self) -> bool {
        if self.ready == 0 || self.u() + 112 > self.l {
            return false;
        }
        self.ready -= 1;
        self.claimed += 1;
        self.p += 60;
        self.o += 52;
        true
    }
    fn ack(&mut self) -> bool {
        if self.claimed == 0 {
            return false;
        }
        self.claimed -= 1;
        self.o -= 52;
        self.p += 44;
        true
    }
    fn snapshot(&mut self) -> bool {
        if self.obsolete == 0 || self.u() + self.snap > self.l + self.snap_reserve {
            return false;
        }
        self.p = self.p + self.snap - self.obsolete;
        self.obsolete = 0;
        true
    }
    /// Work loop: returns (jobs finished, Ready jobs remaining).
    fn drain(&mut self) -> (u64, u64) {
        let mut done = 0;
        loop {
            let mut progress = false;
            if self.claim() {
                progress = true;
            }
            if self.ack() {
                done += 1;
                progress = true;
            }
            if self.snapshot() {
                progress = true;
            }
            if !progress {
                return (done, self.ready);
            }
        }
    }
}

#[test]
fn t15_c_reduced_cap_between_restarts() {
    // Before: P + O = 120 (of which 30 obsolete), 10 Ready. Restart with L = 100: recovery writes nothing net (Retry 52 <= credit 52).
    let base = Disk {
        l: 100,
        p: 120,
        obsolete: 30,
        o: 0,
        ready: 10,
        claimed: 0,
        snap: 15,
        snap_reserve: 0,
    };
    println!(
        "T15-C départ : U={} > L={} (reconstruit sans rien libérer ni supprimer)",
        base.u(),
        base.l
    );
    let mut strict = base.clone();
    let (done, left) = strict.drain();
    println!("T15-C politique « refuser les admissions consommatrices » sans réserve de snapshot : {done} jobs terminés, {left} Ready bloqués, U={}", strict.u());
    assert!(
        left > 0,
        "interblocage : snapshot refusé (U+S > L), claims refusés (U+112 > L)"
    );

    let mut reserve = Disk {
        snap_reserve: 20,
        ..base.clone()
    };
    let (done, left) = reserve.drain();
    println!("T15-C avec réserve de snapshot de 20 o : snapshot admis (U transitoire jusqu'à {}), {done} jobs terminés, {left} Ready restants, U={} > L={}", base.u() + 15, reserve.u(), reserve.l);
    assert!(left > 0, "la réserve récupère 30 o obsolètes mais ne peut pas rendre U <= L si l'état vivant dépasse L");

    let floor = reserve.u() + 112;
    let mut ok = Disk {
        l: floor + 10 * 100,
        snap_reserve: 20,
        ..base.clone()
    };
    let (done, left) = ok.drain();
    println!("T15-C plafond relevé à {} (état vivant reconstruit + marge) : {done} jobs terminés, {left} Ready restants", ok.l);
    assert_eq!(left, 0);
}
