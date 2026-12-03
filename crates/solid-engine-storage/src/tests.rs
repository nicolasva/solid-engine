use super::*;
use solid_engine_core::*;

/// C2.1 : `recover_shard` rend un état non opérationnel ; ces tests de format exercent des transitions worker sur un
/// shard reconstruit : transition explicite vers l'incarnation 1 (sans fichier, hors moteur).
fn recover_shard(dir: &Path, id: u16, cfg: Arc<Config>) -> std::result::Result<(Shard, Wal), StorageError> {
    let (mut shard, wal) = super::recover_shard(dir, id, cfg)?;
    shard.set_incarnation(1);
    Ok((shard, wal))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("solid-engine-{tag}-{}-{}", std::process::id(), now_ms()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempDir {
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
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: id.to_le_bytes().to_vec(),
    }
}

fn persist(shard: &mut Shard, wal: &mut Wal) {
    wal.append(&shard.take_log()).unwrap();
    wal.sync().unwrap();
}

fn segment_path(dir: &Path) -> PathBuf {
    list(dir, "wal-", ".log").unwrap().pop().unwrap().1
}

fn reservation(c: &ClaimedJob) -> Reservation {
    Reservation { job_id: c.job_id, reservation_id: c.reservation_id, fencing_token: c.fencing_token }
}

#[test]
fn record_wire_len_matches_bytes_written() {
    let t = TempDir::new("wirelen");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    shard.push(push(1), now_ms()).unwrap();
    shard.push(push(2), now_ms()).unwrap();
    let c = shard.claim(1, 60_000, now_ms()).unwrap().unwrap();
    shard.ack(reservation(&c), now_ms()).unwrap();
    let mut records = shard.take_log();
    records.push(Record::Retry { job_id: 9, at: 1, scheduled_at: 2 });
    records.push(Record::Extend { job_id: 9, lease_deadline: 3 });
    records.push(Record::Dead { job_id: 9, at: 4 });
    records.push(Record::Cancel { job_id: 9, at: 5 });
    let before = fs::metadata(segment_path(&t.0)).unwrap().len();
    wal.append(&records).unwrap();
    wal.sync().unwrap();
    let after = fs::metadata(segment_path(&t.0)).unwrap().len();
    assert_eq!(after - before, records.iter().map(|r| r.wire_len()).sum::<u64>());
}

#[test]
fn replay_restores_jobs_and_invalidates_old_reservations() {
    let t = TempDir::new("replay");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=3 {
        shard.push(push(id), now_ms()).unwrap();
    }
    let old = shard.claim(1, 60_000, now_ms()).unwrap().unwrap();
    let done = shard.claim(1, 60_000, now_ms()).unwrap().unwrap();
    shard.ack(reservation(&done), now_ms()).unwrap();
    persist(&mut shard, &mut wal);
    drop((shard, wal)); // crash : rien d'autre n'est écrit

    // Redémarrages répétés : l'état reste stable.
    for _ in 0..3 {
        let (mut shard, _wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        let stats = shard.stats(Some(1), now_ms());
        assert_eq!((stats.ready, stats.claimed, stats.completed), (2, 0, 1));
        assert_eq!(shard.get(done.job_id, now_ms()).unwrap().state, JobState::Completed);
    }

    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    // L'ancien worker ne peut plus acquitter ; la nouvelle réservation a un token supérieur.
    assert_eq!(shard.ack(reservation(&old), now_ms()).unwrap_err().code, ErrorCode::StaleReservation);
    let mut seen = Vec::new();
    while let Some(c) = shard.claim(1, 60_000, now_ms()).unwrap() {
        if c.job_id == old.job_id {
            assert!(c.fencing_token > old.fencing_token);
        }
        seen.push(c.job_id);
    }
    seen.sort();
    assert_eq!(seen, vec![1, 3]);
    persist(&mut shard, &mut wal);
}

/// Q-C10 option A : toute queue douteuse est refusée et le WAL reste octet pour octet intact.
#[test]
fn doubtful_tail_is_refused_and_bytes_are_preserved() {
    let mutations: [(&str, fn(&mut Vec<u8>)); 4] = [
        ("truncated", |d| d.truncate(d.len() - 5)),
        ("short_header", |d| d.truncate(d.len() - 79 + 10)),
        ("final_crc", |d| {
            let n = d.len();
            d[n - 1] ^= 0xFF;
        }),
        ("final_len", |d| {
            let off = d.len() - 79;
            d[off] += 5;
        }),
    ];
    for (name, mutate) in mutations {
        let t = TempDir::new(name);
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        shard.push(push(1), now_ms()).unwrap();
        shard.push(push(2), now_ms()).unwrap();
        persist(&mut shard, &mut wal);
        drop((shard, wal));
        let seg = segment_path(&t.0);
        let mut data = fs::read(&seg).unwrap();
        mutate(&mut data);
        fs::write(&seg, &data).unwrap();
        assert!(matches!(recover_shard(&t.0, 0, cfg()), Err(StorageError::Corrupt(_))), "{name}");
        assert_eq!(fs::read(&seg).unwrap(), data, "{name}: octets modifiés");
    }
}

#[test]
fn mid_log_corruption_is_an_explicit_error() {
    let t = TempDir::new("corrupt");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=3 {
        shard.push(push(id), now_ms()).unwrap();
    }
    persist(&mut shard, &mut wal);
    drop((shard, wal));

    let seg = segment_path(&t.0);
    let mut data = fs::read(&seg).unwrap();
    data[SEGMENT_MAGIC.len() + RECORD_HEADER_LEN + 2] ^= 0xFF; // payload du premier enregistrement
    fs::write(&seg, data).unwrap();
    assert!(matches!(recover_shard(&t.0, 0, cfg()), Err(StorageError::Corrupt(_))));
}

#[test]
fn snapshot_truncates_wal_and_recovery_combines_both() {
    let t = TempDir::new("snapshot");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=5 {
        shard.push(push(id), now_ms()).unwrap();
    }
    let c = shard.claim(1, 60_000, now_ms()).unwrap().unwrap();
    persist(&mut shard, &mut wal);
    wal.snapshot(&shard.encode_snapshot()).unwrap();
    assert_eq!(wal.records_since_snapshot(), 0);
    assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), 1);

    shard.ack(reservation(&c), now_ms()).unwrap();
    shard.push(push(6), now_ms()).unwrap();
    persist(&mut shard, &mut wal);
    drop((shard, wal));

    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    let s = shard.stats(Some(1), now_ms());
    assert_eq!((s.ready, s.completed), (5, 1));
    // FIFO préservé à travers snapshot + WAL.
    assert_eq!(shard.claim(1, 1000, now_ms()).unwrap().unwrap().job_id, 2);
    persist(&mut shard, &mut wal);
}

#[test]
fn corrupt_snapshot_without_wal_history_is_an_error() {
    let t = TempDir::new("badsnap");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    shard.push(push(1), now_ms()).unwrap();
    persist(&mut shard, &mut wal);
    wal.snapshot(&shard.encode_snapshot()).unwrap();
    drop((shard, wal));

    let snap = list(&t.0, "snap-", ".snap").unwrap().pop().unwrap().1;
    let mut data = fs::read(&snap).unwrap();
    let mid = data.len() / 2;
    data[mid] ^= 0xFF;
    fs::write(&snap, data).unwrap();
    assert!(matches!(recover_shard(&t.0, 0, cfg()), Err(StorageError::Corrupt(_))));
}

fn copy_files(from: &Path, to: &Path) {
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_file() && e.file_name() != "LOCK" {
            fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

// Un arrêt brutal peut survenir entre les étapes de `Wal::snapshot` : publication du snapshot, création du
// nouveau segment, suppression de l'ancien. Chaque état intermédiaire doit se récupérer sans perte ni doublon.
#[test]
fn crash_between_snapshot_steps_recovers_exactly() {
    let t = TempDir::new("snapcrash");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=5 {
        shard.push(push(id), now_ms()).unwrap();
    }
    let c = shard.claim(1, 60_000, now_ms()).unwrap().unwrap();
    persist(&mut shard, &mut wal);
    let before = TempDir::new("snapcrash-before");
    copy_files(&t.0, &before.0);
    wal.snapshot(&shard.encode_snapshot()).unwrap();
    shard.ack(reservation(&c), now_ms()).unwrap();
    persist(&mut shard, &mut wal);
    drop((shard, wal));
    let old_segment = list(&before.0, "wal-", ".log").unwrap().pop().unwrap();
    let snap_seq = list(&t.0, "snap-", ".snap").unwrap().pop().unwrap().0;

    // 1. snapshot publié, ancien segment encore présent, nouveau segment absent.
    // 2. snapshot publié, ancien et nouveau segments présents.
    for (tag, keep_new) in [("published", false), ("rotated", true)] {
        let d = TempDir::new(tag);
        fs::copy(list(&t.0, "snap-", ".snap").unwrap().pop().unwrap().1, d.0.join(snapshot_name(snap_seq))).unwrap();
        fs::copy(&old_segment.1, d.0.join(segment_name(old_segment.0))).unwrap();
        let new_segment = list(&t.0, "wal-", ".log").unwrap().pop().unwrap();
        if keep_new {
            fs::copy(&new_segment.1, d.0.join(segment_name(new_segment.0))).unwrap();
        }
        let (mut shard, mut wal) = recover_shard(&d.0, 0, cfg()).unwrap();
        // Le nouveau segment contient l'ACK posté après le snapshot.
        let ready = if keep_new { 4 } else { 5 };
        assert_eq!(shard.stats(Some(1), now_ms()).ready, ready, "{tag}");
        shard.push(push(9), now_ms()).unwrap();
        persist(&mut shard, &mut wal);
        drop((shard, wal));
        let (mut shard, _) = recover_shard(&d.0, 0, cfg()).unwrap();
        assert_eq!(shard.stats(Some(1), now_ms()).ready, ready + 1, "{tag}");
    }
}

#[test]
fn incomplete_snapshot_file_is_ignored() {
    let t = TempDir::new("tmpsnap");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    shard.push(push(1), now_ms()).unwrap();
    persist(&mut shard, &mut wal);
    drop((shard, wal));
    fs::write(t.0.join("snap-00000000000000000001.snap.tmp"), b"partial").unwrap();
    let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 1);
}

#[test]
fn data_dir_is_locked_and_pinned_to_shard_count() {
    let t = TempDir::new("lock");
    let lock = lock_data_dir(&t.0, 4).unwrap();
    assert!(lock_data_dir(&t.0, 4).is_err());
    drop(lock);
    assert!(matches!(lock_data_dir(&t.0, 8), Err(StorageError::Corrupt(_))));
    lock_data_dir(&t.0, 4).unwrap();
}

#[test]
fn snapshot_file_layout_is_header_state_crc() {
    let t = TempDir::new("snap-layout");
    let (mut shard, mut wal) = recover_shard(&t.0, 3, cfg()).unwrap();
    for id in 1..=4 {
        shard.push(push(id), now_ms()).unwrap();
    }
    persist(&mut shard, &mut wal);
    let state = shard.encode_snapshot();
    wal.snapshot(&state).unwrap();
    let (seq, path) = list(&t.0, "snap-", ".snap").unwrap().pop().unwrap();
    let data = fs::read(path).unwrap();
    let mut expect = Vec::new();
    expect.extend_from_slice(SNAPSHOT_MAGIC);
    expect.extend_from_slice(&3u16.to_le_bytes());
    expect.extend_from_slice(&seq.to_le_bytes());
    expect.extend_from_slice(&(state.len() as u64).to_le_bytes());
    expect.extend_from_slice(&state);
    let crc = crc32fast::hash(&expect);
    expect.extend_from_slice(&crc.to_le_bytes());
    assert_eq!(data, expect);
}

#[test]
fn deferred_snapshot_does_not_cover_records_appended_after_its_state() {
    let t = TempDir::new("snapdeferred");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=5 {
        shard.push(push(id), now_ms()).unwrap();
    }
    persist(&mut shard, &mut wal);
    let (state, upto) = (shard.encode_snapshot(), wal.last_seq());
    // Records écrits entre l'encodage de l'état et le démarrage de la publication.
    for id in 6..=8 {
        shard.push(push(id), now_ms()).unwrap();
    }
    persist(&mut shard, &mut wal);
    let job = wal.snapshot_begin(upto).unwrap().unwrap();
    assert_eq!(job.seq, upto);
    job.publish(&state).unwrap();
    wal.snapshot_finish(upto).unwrap();
    drop((shard, wal));

    let (mut shard, _wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 8);
}

// --- E9-B6G : rotation WAL par seuil (expérimental, désactivée par défaut) ---

fn snapshot_cycle(shard: &mut Shard, wal: &mut Wal) {
    let upto = wal.last_seq();
    let state = shard.encode_snapshot();
    if let Some(job) = wal.snapshot_begin(upto).unwrap() {
        job.publish(&state).unwrap();
        wal.snapshot_finish(job.seq).unwrap();
    }
}

fn push_persist(shard: &mut Shard, wal: &mut Wal, id: u128) {
    shard.push(push(id), now_ms()).unwrap();
    persist(shard, wal);
}

fn segment_sizes(dir: &Path) -> Vec<u64> {
    list(dir, "wal-", ".log").unwrap().iter().map(|(_, p)| fs::metadata(p).unwrap().len()).collect()
}

#[test]
fn threshold_rotation_keeps_one_segment_across_snapshots_and_recovers() {
    let t = TempDir::new("rot-multi");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    wal.set_rotation(1 << 20, 2 << 20);
    for id in 1..=30 {
        push_persist(&mut shard, &mut wal, id);
        snapshot_cycle(&mut shard, &mut wal);
    }
    assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), 1, "aucune rotation sous le seuil");
    assert_eq!(list(&t.0, "snap-", ".snap").unwrap().len(), 1);
    push_persist(&mut shard, &mut wal, 31);
    drop((shard, wal));
    let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 31);
}

#[test]
fn threshold_rotation_keeps_sequences_continuous() {
    let t = TempDir::new("rot-cont");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    wal.set_rotation(1500, 3000);
    for id in 1..=200 {
        push_persist(&mut shard, &mut wal, id);
        if id % 5 == 0 {
            snapshot_cycle(&mut shard, &mut wal);
        }
    }
    let segs = list(&t.0, "wal-", ".log").unwrap();
    assert!(segs.len() <= 3, "rétention bornée : {} segments", segs.len());
    drop((shard, wal));
    let (mut shard, wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 200);
    assert!(wal.last_seq() >= 200);
}

#[test]
fn hard_rotation_without_snapshots_bounds_segments() {
    let t = TempDir::new("rot-hard");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    wal.set_rotation(1000, 1500);
    for id in 1..=100 {
        push_persist(&mut shard, &mut wal, id);
        assert!(wal.active_segment_bytes() <= 1500);
    }
    let sizes = segment_sizes(&t.0);
    assert!(sizes.len() >= 3);
    assert!(sizes.iter().all(|s| *s <= 1500), "{sizes:?}");
    drop((shard, wal));
    let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 100);
}

#[test]
fn batch_larger_than_hard_limit_is_written_alone() {
    let t = TempDir::new("rot-oversize");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    wal.set_rotation(200, 300);
    push_persist(&mut shard, &mut wal, 1);
    let before = WAL_OVERSIZE_BATCHES.load(std::sync::atomic::Ordering::Relaxed);
    for id in 2..=21 {
        shard.push(push(id), now_ms()).unwrap();
    }
    persist(&mut shard, &mut wal);
    assert!(WAL_OVERSIZE_BATCHES.load(std::sync::atomic::Ordering::Relaxed) > before);
    assert!(wal.active_segment_bytes() > 300);
    push_persist(&mut shard, &mut wal, 22);
    let sizes = segment_sizes(&t.0);
    assert_eq!(sizes.len(), 3, "{sizes:?}: petit lot, lot oversize seul, lot suivant");
    drop((shard, wal));
    let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 22);
}

#[test]
fn restart_with_active_segment_above_threshold_neither_truncates_nor_loops() {
    let t = TempDir::new("rot-restart");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=100 {
        push_persist(&mut shard, &mut wal, id);
    }
    let big = wal.active_segment_bytes();
    drop((shard, wal));
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(wal.active_segment_bytes(), big, "aucune troncature de données valides");
    wal.set_rotation(500, 1000);
    assert!(wal.active_segment_bytes() > 1000);
    for id in 101..=104 {
        push_persist(&mut shard, &mut wal, id);
    }
    assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), 2, "une seule rotation, pas de boucle");
    let active_first = list(&t.0, "wal-", ".log").unwrap().pop().unwrap().0;
    snapshot_cycle(&mut shard, &mut wal);
    let segs = list(&t.0, "wal-", ".log").unwrap();
    assert_eq!(segs.len(), 1, "l'ancien segment, couvert par le snapshot, est supprimé");
    assert_eq!(segs[0].0, active_first, "le segment actif est conservé, sans rotation");
    drop((shard, wal));
    let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 104);
}

#[test]
fn synchronous_snapshot_uses_same_threshold_and_cleanup_rules() {
    let t = TempDir::new("rot-sync");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    wal.set_rotation(1 << 20, 2 << 20);
    for id in 1..=5 {
        push_persist(&mut shard, &mut wal, id);
        wal.snapshot(&shard.encode_snapshot()).unwrap();
    }
    assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), 1);
    wal.set_rotation(200, 400);
    for id in 6..=40 {
        push_persist(&mut shard, &mut wal, id);
        wal.snapshot(&shard.encode_snapshot()).unwrap();
    }
    assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), 1, "segments couverts supprimés, jamais l'actif");
    push_persist(&mut shard, &mut wal, 41);
    drop((shard, wal));
    let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 41);
}

#[test]
fn legacy_mode_rotates_at_every_snapshot() {
    let t = TempDir::new("rot-legacy");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    let before = WAL_ROTATIONS_SNAPSHOT.load(std::sync::atomic::Ordering::Relaxed);
    for id in 1..=10 {
        push_persist(&mut shard, &mut wal, id);
        snapshot_cycle(&mut shard, &mut wal);
    }
    assert!(WAL_ROTATIONS_SNAPSHOT.load(std::sync::atomic::Ordering::Relaxed) >= before + 10);
    assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), 1);
}

#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn hard_rotation_failure_is_terminal_and_leaves_recoverable_state() {
    for at in [7u8, 8] {
        let t = TempDir::new(&format!("rot-fail{at}"));
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(300, 600);
        let mut acked = 0u128;
        for id in 1..=3 {
            push_persist(&mut shard, &mut wal, id);
            acked = id;
        }
        set_rotation_fail_at(at);
        let mut failed = false;
        for id in 4..=40 {
            shard.push(push(id), now_ms()).unwrap();
            if wal.append(&shard.take_log()).is_err() {
                failed = true;
                break;
            }
            wal.sync().unwrap();
            acked = id;
        }
        set_rotation_fail_at(0);
        assert!(failed, "la rotation de sécurité doit échouer au point {at}");
        drop((shard, wal));
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        assert_eq!(shard.stats(Some(1), now_ms()).ready as u128, acked, "point {at} : seuls les lots acquittés sont présents");
        push_persist(&mut shard, &mut wal, 1000);
        drop((shard, wal));
        let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
        assert_eq!(shard.stats(Some(1), now_ms()).ready as u128, acked + 1, "point {at}");
    }
}

#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn snapshot_finish_rotation_failure_keeps_old_segment_and_covered_wal() {
    let t = TempDir::new("rot-finish-fail");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=5 {
        push_persist(&mut shard, &mut wal, id);
    }
    let upto = wal.last_seq();
    let state = shard.encode_snapshot();
    let job = wal.snapshot_begin(upto).unwrap().unwrap();
    job.publish(&state).unwrap();
    push_persist(&mut shard, &mut wal, 6);
    set_rotation_fail_at(8);
    assert!(wal.snapshot_finish(job.seq).is_err());
    set_rotation_fail_at(0);
    drop((shard, wal));
    let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, 6);
}

#[test]
fn normal_open_refuses_a_diagnostic_data_dir() {
    let t = TempDir::new("diag-marker");
    fs::write(t.0.join(DIAG_MARKER), b"").unwrap();
    assert!(lock_data_dir(&t.0, 1).is_err(), "le répertoire diagnostique ne doit jamais être réutilisé");
}

#[cfg(feature = "diag-publish")]
mod diag_publish {
    use super::*;
    use crate::diagpub::set_thread_mode;

    fn run(mode: u8, cap: Option<u64>, cycles: u128) -> (TempDir, std::io::Result<()>) {
        let t = TempDir::new(&format!("diag-{mode}-{}", cap.is_some()));
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(2048, 4096);
        set_thread_mode(Some(mode), cap);
        let mut res: std::io::Result<()> = Ok(());
        for i in 1..=cycles {
            push_persist(&mut shard, &mut wal, i);
            let upto = wal.last_seq();
            let state = shard.encode_snapshot();
            if let Some(job) = wal.snapshot_begin(upto).unwrap() {
                job.publish(&state).unwrap();
                if let Err(e) = wal.snapshot_finish(job.seq) {
                    res = Err(e);
                    break;
                }
            }
        }
        set_thread_mode(None, None);
        (t, res)
    }

    #[test]
    fn diagnostic_modes_never_remove_wal_segments() {
        for mode in [DIAG_NO_CLEANUP, DIAG_SKIP_FILE_SYNC, DIAG_SKIP_SYNC, DIAG_SKIP_ALL] {
            let (t, res) = run(mode, None, 150);
            res.unwrap();
            let segs = list(&t.0, "wal-", ".log").unwrap();
            assert!(segs.len() > 5, "mode {mode} : rotations attendues, {} segments", segs.len());
            assert_eq!(segs[0].0, 1, "mode {mode} : le premier segment doit subsister");
            let snaps = list(&t.0, "snap-", ".snap").unwrap();
            if mode == DIAG_SKIP_ALL {
                assert!(snaps.is_empty(), "mode C : aucun fichier snapshot");
                assert!(!fs::read_dir(&t.0).unwrap().any(|e| e.unwrap().path().extension().is_some_and(|x| x == "tmp")));
            } else {
                assert!(snaps.len() <= 2, "mode {mode} : seuls les anciens snapshots sont remplacés");
            }
        }
    }

    #[test]
    fn diagnostic_wal_cap_stops_the_shard() {
        let (t, res) = run(DIAG_NO_CLEANUP, Some(8192), 150);
        assert!(res.is_err(), "le plafond WAL doit arrêter le shard");
        assert_eq!(list(&t.0, "wal-", ".log").unwrap()[0].0, 1);
    }

    #[test]
    fn diagnostic_dir_preparation_requires_empty_dir_and_leaves_a_refusing_marker() {
        let t = TempDir::new("diag-prep");
        diag_prepare_dir(&t.0).unwrap();
        assert!(t.0.join(DIAG_MARKER).exists());
        assert!(diag_prepare_dir(&t.0).is_err(), "répertoire non vide refusé");
        assert!(lock_data_dir(&t.0, 1).is_err(), "ouverture normale refusée");
    }
}

// E9-H3 / C1 : tests de frontière pour deux générations de snapshots. Ils ne modifient pas le moteur :
// la règle de rétention candidate (segment i supprimé ssi `first(i+1) <= seq_ancienne+1`) est appliquée par
// le test sur de vrais segments, et la politique actuelle (une génération) est caractérisée.
mod c1_boundary {
    use super::*;

    const TOTAL: u128 = 60;

    struct Fixture {
        dir: TempDir,
        s1: u64,
        s2: u64,
    }

    // Deux snapshots publiés sans `snapshot_finish` : aucun nettoyage, tous les segments subsistent.
    // S1 est pris au milieu d'un segment (celui-ci contient des records de part et d'autre de S1).
    fn fixture(tag: &str) -> Fixture {
        let t = TempDir::new(tag);
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        let mut s1 = 0;
        let mut s2 = 0;
        for id in 1..=TOTAL {
            push_persist(&mut shard, &mut wal, id);
            if s1 == 0 && list(&t.0, "wal-", ".log").unwrap().len() >= 3 && wal.active_segment_bytes() > 100 {
                let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
                job.publish(&shard.encode_snapshot()).unwrap();
                s1 = job.seq;
            }
            if s1 != 0 && s2 == 0 && id >= 40 && list(&t.0, "wal-", ".log").unwrap().len() >= 6 {
                let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
                job.publish(&shard.encode_snapshot()).unwrap();
                s2 = job.seq;
            }
        }
        assert!(s1 != 0 && s2 > s1, "fixture : deux générations attendues");
        drop((shard, wal));
        Fixture { dir: t, s1, s2 }
    }

    fn straddles(dir: &Path, seq: u64) -> bool {
        let segs = list(dir, "wal-", ".log").unwrap();
        segs.windows(2).any(|p| p[0].0 <= seq && seq + 1 < p[1].0) || segs.last().is_some_and(|l| l.0 <= seq)
    }

    // Segments supprimables pour conserver la chaîne depuis `oldest` : first(i+1) <= oldest+1.
    fn removable(dir: &Path, oldest: u64) -> Vec<PathBuf> {
        let segs = list(dir, "wal-", ".log").unwrap();
        segs.windows(2).filter(|p| p[1].0 <= oldest + 1).map(|p| p[0].1.clone()).collect()
    }

    fn ready_after_recovery(dir: &Path) -> std::result::Result<u64, crate::StorageError> {
        recover_shard(dir, 0, cfg()).map(|(mut s, _)| s.stats(Some(1), now_ms()).ready)
    }

    fn clone_dir(from: &Path, tag: &str) -> TempDir {
        let d = TempDir::new(tag);
        copy_files(from, &d.0);
        d
    }

    #[test]
    fn retention_rule_keeps_the_oldest_generation_recoverable() {
        let f = fixture("c1-gens");
        assert!(straddles(&f.dir.0, f.s1), "un segment doit chevaucher la frontière de S1");
        let d = clone_dir(&f.dir.0, "c1-gens-run");
        let del = removable(&d.0, f.s1);
        assert!(!del.is_empty(), "la règle doit supprimer des segments anciens");
        for p in &del {
            fs::remove_file(p).unwrap();
        }
        assert_eq!(ready_after_recovery(&clone_dir(&d.0, "c1-a").0).unwrap(), TOTAL as u64);
        // Génération récente corrompue : repli sur S1 et rejeu jusqu'à la fin du WAL.
        let c = clone_dir(&d.0, "c1-b");
        let mut data = fs::read(c.0.join(snapshot_name(f.s2))).unwrap();
        let mid = data.len() / 2;
        data[mid] ^= 0xFF;
        fs::write(c.0.join(snapshot_name(f.s2)), data).unwrap();
        assert_eq!(ready_after_recovery(&c.0).unwrap(), TOTAL as u64);
        // Génération récente absente (nom visible mais entrée de répertoire perdue) : même résultat.
        let c = clone_dir(&d.0, "c1-c");
        fs::remove_file(c.0.join(snapshot_name(f.s2))).unwrap();
        assert_eq!(ready_after_recovery(&c.0).unwrap(), TOTAL as u64);
        // Contre-épreuve : supprimer en plus le segment qui chevauche S1 casse la chaîne.
        let c = clone_dir(&d.0, "c1-d");
        fs::remove_file(c.0.join(snapshot_name(f.s2))).unwrap();
        let straddling = list(&c.0, "wal-", ".log").unwrap().into_iter().rev().find(|(first, _)| *first <= f.s1).unwrap();
        fs::remove_file(straddling.1).unwrap();
        assert!(ready_after_recovery(&c.0).is_err(), "sans le segment chevauchant, S1 n'est plus récupérable");
    }

    #[test]
    fn crash_during_cleanup_leaves_a_complete_chain_at_every_prefix() {
        let f = fixture("c1-cleanup");
        for oldest in [f.s1, f.s2] {
            let del = removable(&f.dir.0, oldest);
            for k in 0..=del.len() {
                let d = clone_dir(&f.dir.0, "c1-prefix");
                for p in del.iter().take(k) {
                    fs::remove_file(d.0.join(p.file_name().unwrap())).unwrap();
                }
                assert_eq!(ready_after_recovery(&d.0).unwrap(), TOTAL as u64, "oldest={oldest} préfixe={k}");
            }
        }
    }

    // Caractérise la politique actuelle : une seule génération, donc pas de repli si elle s'altère.
    #[test]
    fn current_policy_has_no_fallback_generation() {
        let t = TempDir::new("c1-current");
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        for id in 1..=TOTAL {
            push_persist(&mut shard, &mut wal, id);
            if id % 20 == 0 {
                snapshot_cycle(&mut shard, &mut wal);
            }
        }
        drop((shard, wal));
        assert_eq!(list(&t.0, "snap-", ".snap").unwrap().len(), 1);
        let (_, newest) = list(&t.0, "snap-", ".snap").unwrap().pop().unwrap();
        let mut data = fs::read(&newest).unwrap();
        let mid = data.len() / 2;
        data[mid] ^= 0xFF;
        fs::write(&newest, data).unwrap();
        assert!(matches!(recover_shard(&t.0, 0, cfg()), Err(StorageError::Corrupt(_))));
    }

    // Pas de nettoyage avant snapshot_finish : un snapshot publié mais jamais confirmé durable laisse tout en place.
    #[test]
    fn nothing_is_removed_before_snapshot_finish() {
        let t = TempDir::new("c1-prefinish");
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        for id in 1..=TOTAL {
            push_persist(&mut shard, &mut wal, id);
        }
        let before = list(&t.0, "wal-", ".log").unwrap().len();
        let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
        job.publish(&shard.encode_snapshot()).unwrap();
        assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), before);
        // Le nom du snapshot n'est pas durable : sans lui, le WAL complet suffit.
        fs::remove_file(t.0.join(snapshot_name(job.seq))).unwrap();
        drop((shard, wal));
        assert_eq!(ready_after_recovery(&t.0).unwrap(), TOTAL as u64);
    }

    // Échec à chaque frontière de publication : l'état précédent reste récupérable, rien n'est supprimé.
    // La frontière 4 (après rename, avant sync_dir) modélise un échec de sync_dir : nom visible, non durable.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    fn publish_failure_at_each_boundary_keeps_previous_state() {
        for at in 1..=4u8 {
            let t = TempDir::new(&format!("c1-pubfail{at}"));
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(600, 900);
            for id in 1..=20 {
                push_persist(&mut shard, &mut wal, id);
            }
            snapshot_cycle(&mut shard, &mut wal);
            for id in 21..=TOTAL {
                push_persist(&mut shard, &mut wal, id);
            }
            let segs_before = list(&t.0, "wal-", ".log").unwrap();
            let snap_before = list(&t.0, "snap-", ".snap").unwrap();
            let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
            set_local_snapshot_fail_at(at);
            let res = job.publish(&shard.encode_snapshot());
            set_local_snapshot_fail_at(0);
            assert!(res.is_err(), "frontière {at}");
            assert_eq!(list(&t.0, "wal-", ".log").unwrap(), segs_before, "frontière {at} : aucun segment supprimé");
            let visible = list(&t.0, "snap-", ".snap").unwrap();
            assert_eq!(visible.len(), snap_before.len() + usize::from(at == 4), "frontière {at}");
            drop((shard, wal));
            assert_eq!(ready_after_recovery(&clone_dir(&t.0, "c1-pf-a").0).unwrap(), TOTAL as u64, "frontière {at}");
            if at == 4 {
                let c = clone_dir(&t.0, "c1-pf-b");
                fs::remove_file(c.0.join(snapshot_name(job.seq))).unwrap();
                assert_eq!(ready_after_recovery(&c.0).unwrap(), TOTAL as u64, "frontière 4, nom perdu");
            }
        }
    }

    // F1 : échec de `sync_dir` (frontière 9) : last_durable_seq inchangé, aucune suppression, récupération exacte,
    // avec ou sans le nom du snapshot visible.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    fn f1_sync_dir_failure_keeps_durable_seq_and_wal() {
        let t = TempDir::new("c1-f1");
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        for id in 1..=20 {
            push_persist(&mut shard, &mut wal, id);
        }
        snapshot_cycle(&mut shard, &mut wal);
        let durable = wal.durable_snapshot_seq();
        assert!(durable > 0);
        for id in 21..=TOTAL {
            push_persist(&mut shard, &mut wal, id);
        }
        let segs = list(&t.0, "wal-", ".log").unwrap();
        let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
        set_local_snapshot_fail_at(9);
        let res = job.publish(&shard.encode_snapshot());
        set_local_snapshot_fail_at(0);
        assert!(res.is_err());
        // Le worker n'appelle pas snapshot_finish après un échec de publish.
        assert_eq!(wal.durable_snapshot_seq(), durable);
        assert_eq!(list(&t.0, "wal-", ".log").unwrap(), segs, "aucune suppression fondée sur le nouveau snapshot");
        assert!(t.0.join(snapshot_name(durable)).exists(), "ancien snapshot conservé");
        assert!(t.0.join(snapshot_name(job.seq)).exists(), "nom visible mais non confirmé");
        drop((shard, wal));
        assert_eq!(ready_after_recovery(&clone_dir(&t.0, "c1-f1-a").0).unwrap(), TOTAL as u64);
        let c = clone_dir(&t.0, "c1-f1-b");
        fs::remove_file(c.0.join(snapshot_name(job.seq))).unwrap();
        assert_eq!(ready_after_recovery(&c.0).unwrap(), TOTAL as u64);
    }

    // F2 : échec de suppression avant/après une première suppression réussie, à chaque rang possible.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    fn f2_remove_failure_is_reported_recoverable_and_retryable() {
        for nth in 1..=4u32 {
            let t = TempDir::new(&format!("c1-f2-{nth}"));
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(600, 900);
            for id in 1..=TOTAL {
                push_persist(&mut shard, &mut wal, id);
            }
            snapshot_cycle(&mut shard, &mut wal);
            for id in TOTAL + 1..=TOTAL + 20 {
                push_persist(&mut shard, &mut wal, id);
            }
            let total = (TOTAL + 20) as u64;
            let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
            job.publish(&shard.encode_snapshot()).unwrap();
            let removals = removable(&t.0, job.seq).len() as u32 + 1; // segments couverts + ancien snapshot
            assert!(removals >= 3, "fixture : {removals} suppressions possibles");
            if nth > removals {
                continue;
            }
            set_remove_fail_nth(nth);
            assert!(wal.snapshot_finish(job.seq).is_err(), "nth={nth} : l'erreur remonte");
            set_remove_fail_nth(0);
            assert!(t.0.join(snapshot_name(job.seq)).exists(), "nth={nth} : snapshot durable conservé");
            assert_eq!(ready_after_recovery(&clone_dir(&t.0, "c1-f2-a").0).unwrap(), total, "nth={nth} : état intermédiaire");
            // Nettoyage réessayable au snapshot suivant.
            push_persist(&mut shard, &mut wal, 1000);
            snapshot_cycle(&mut shard, &mut wal);
            assert_eq!(list(&t.0, "snap-", ".snap").unwrap().len(), 1, "nth={nth} : nettoyage rattrapé");
            drop((shard, wal));
            assert_eq!(ready_after_recovery(&t.0).unwrap(), total + 1, "nth={nth}");
        }
    }

    // Cycles complets avec 2 générations : exactement 2 snapshots, jamais de segment nécessaire à la génération
    // la plus ancienne supprimé ; corruption du plus récent après nettoyage : repli sur l'ancien.
    #[test]
    fn c1_two_generations_cycle_keeps_two_and_falls_back_after_corruption() {
        let t = TempDir::new("c1-impl");
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        wal.set_retain_generations(2);
        for id in 1..=120 {
            push_persist(&mut shard, &mut wal, id);
            if id % 10 == 0 {
                snapshot_cycle(&mut shard, &mut wal);
                let n = list(&t.0, "snap-", ".snap").unwrap().len();
                assert_eq!(n, (id as usize / 10).min(2), "id={id}");
                assert_eq!(ready_after_recovery(&clone_dir(&t.0, "c1-impl-a").0).unwrap(), id as u64);
            }
        }
        drop((shard, wal));
        let snaps = list(&t.0, "snap-", ".snap").unwrap();
        assert_eq!(snaps.len(), 2);
        let mut data = fs::read(&snaps[1].1).unwrap();
        let mid = data.len() / 2;
        data[mid] ^= 0xFF;
        fs::write(&snaps[1].1, data).unwrap();
        assert_eq!(ready_after_recovery(&clone_dir(&t.0, "c1-impl-b").0).unwrap(), 120);
        // Le segment qui contient la frontière de la génération ancienne est conservé.
        let oldest = snaps[0].0;
        let first_needed = list(&t.0, "wal-", ".log").unwrap()[0].0;
        assert!(first_needed <= oldest + 1, "chaîne WAL depuis la génération ancienne : premier segment {first_needed}, S1={oldest}");
    }

    // Même scénario avec une génération par défaut : comportement historique inchangé (un seul snapshot).
    #[test]
    fn c1_default_policy_still_keeps_one_snapshot() {
        let t = TempDir::new("c1-default");
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        for id in 1..=60 {
            push_persist(&mut shard, &mut wal, id);
            if id % 10 == 0 {
                snapshot_cycle(&mut shard, &mut wal);
            }
        }
        assert_eq!(list(&t.0, "snap-", ".snap").unwrap().len(), 1);
    }

    // Un snapshot publié mais non confirmé (seq > snapshot durable) n'est jamais supprimé ni ne déclenche de nettoyage.
    #[test]
    fn c1_unconfirmed_newer_snapshot_is_untouched_by_cleanup() {
        let t = TempDir::new("c1-unconf");
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        wal.set_retain_generations(2);
        for id in 1..=30 {
            push_persist(&mut shard, &mut wal, id);
            if id % 10 == 0 {
                snapshot_cycle(&mut shard, &mut wal);
            }
        }
        for id in 31..=40 {
            push_persist(&mut shard, &mut wal, id);
        }
        let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
        job.publish(&shard.encode_snapshot()).unwrap();
        let unconfirmed = job.seq;
        // Un nettoyage tardif pour une génération plus ancienne ne touche pas au snapshot non confirmé.
        let confirmed = wal.durable_snapshot_seq();
        wal.snapshot_finish(confirmed).ok();
        assert!(t.0.join(snapshot_name(unconfirmed)).exists());
    }

    // Matrice des rangs F2 pour 1 ou 2 générations : on augmente nth jusqu'au succès ; chaque rang < succès est atteint.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    fn f2_all_ranks_are_reached_for_both_policies() {
        for gens in [1u8, 2] {
            let t = TempDir::new(&format!("c1-f2all-{gens}"));
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(600, 900);
            wal.set_retain_generations(gens);
            for id in 1..=TOTAL {
                push_persist(&mut shard, &mut wal, id);
                if id % 15 == 0 {
                    snapshot_cycle(&mut shard, &mut wal);
                }
            }
            for id in TOTAL + 1..=TOTAL + 30 {
                push_persist(&mut shard, &mut wal, id);
            }
            let total = (TOTAL + 30) as u64;
            let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
            job.publish(&shard.encode_snapshot()).unwrap();
            let mut nth = 1;
            loop {
                set_remove_fail_nth(nth);
                let r = wal.snapshot_finish(job.seq);
                set_remove_fail_nth(0);
                // État intermédiaire récupérable après chaque rang (crash après nth-1 suppressions).
                assert_eq!(ready_after_recovery(&clone_dir(&t.0, "c1-f2all-r").0).unwrap(), total, "gens={gens} nth={nth}");
                assert!(t.0.join(snapshot_name(job.seq)).exists());
                if r.is_ok() {
                    break;
                }
                nth += 1;
                assert!(nth < 50);
            }
            assert!(nth >= 3, "gens={gens} : au moins deux rangs d'échec atteints (nth={nth})");
            let snaps = list(&t.0, "snap-", ".snap").unwrap();
            assert_eq!(snaps.len(), gens as usize);
            // Variante corruption du snapshot récent après nettoyage complet (2 générations).
            if gens == 2 {
                let c = clone_dir(&t.0, "c1-f2all-c");
                let mut data = fs::read(c.0.join(snapshot_name(job.seq))).unwrap();
                let mid = data.len() / 2;
                data[mid] ^= 0xFF;
                fs::write(c.0.join(snapshot_name(job.seq)), data).unwrap();
                assert_eq!(ready_after_recovery(&c.0).unwrap(), total);
            }
            println!("gens={gens} : rangs d'échec atteints = {}", nth - 1);
        }
    }
}

// C1-S1 : sélection du snapshot à la récupération après une publication non confirmée (échec de `sync_dir`).
// La sélection actuelle prend le snapshot visible le plus récent dont le CRC est valide ; la durabilité confirmée
// n'est pas persistée. Ces tests caractérisent le comportement réel. L'état attendu vient des ids poussés
// (modèle indépendant du snapshot choisi), pas d'une relecture du moteur.
#[cfg(feature = "snapshot-fault-injection")]
mod c1_selection {
    use super::*;

    struct Outcome {
        selected: u64,
        ready: u64,
        exact: bool,
    }

    fn candidates(dir: &Path) -> (Vec<u64>, Vec<u64>) {
        let s = list(dir, "snap-", ".snap").unwrap().into_iter().map(|x| x.0).collect();
        let w = list(dir, "wal-", ".log").unwrap().into_iter().map(|x| x.0).collect();
        (s, w)
    }

    // Récupère le répertoire et rapporte la génération choisie ; `total` = ids 1..=total attendus Ready.
    fn recover_report(tag: &str, dir: &Path, total: u128) -> std::result::Result<Outcome, StorageError> {
        let (snaps, segs) = candidates(dir);
        let r = recover_shard(dir, 0, cfg());
        match &r {
            Ok((_, wal)) => println!("C1S {tag}: snapshots={snaps:?} wal_first={segs:?} sélectionné={}", wal.durable_snapshot_seq()),
            Err(e) => println!("C1S {tag}: snapshots={snaps:?} wal_first={segs:?} échec explicite: {e:?}"),
        }
        let (mut shard, wal) = r?;
        let now = now_ms();
        let exact = (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok(Outcome { selected: wal.durable_snapshot_seq(), ready: shard.stats(Some(1), now).ready, exact })
    }

    fn clone_dir(from: &Path, tag: &str) -> TempDir {
        let d = TempDir::new(tag);
        copy_files(from, &d.0);
        d
    }

    struct Fx {
        dir: TempDir,
        s1: u64,
        s2: u64,
        s3: u64,
        total: u128,
    }

    // S1 (20) et S2 (40) durables avec nettoyage à 2 générations ; 20 records de plus, puis S3 (60) renommé mais `sync_dir`
    // en échec ; 10 records de queue acquittés ensuite. Le WAL reste conservé jusqu'au dernier record.
    fn fixture(tag: &str) -> Fx {
        let t = TempDir::new(tag);
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        wal.set_retain_generations(2);
        let mut seqs = vec![];
        for id in 1..=60u128 {
            push_persist(&mut shard, &mut wal, id);
            if id == 20 || id == 40 {
                snapshot_cycle(&mut shard, &mut wal);
                seqs.push(wal.durable_snapshot_seq());
            }
        }
        let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
        set_local_snapshot_fail_at(9);
        assert!(job.publish(&shard.encode_snapshot()).is_err());
        set_local_snapshot_fail_at(0);
        for id in 61..=70u128 {
            push_persist(&mut shard, &mut wal, id);
        }
        assert_eq!(wal.durable_snapshot_seq(), seqs[1], "S3 non confirmé : last_durable inchangé");
        drop((shard, wal));
        Fx { dir: t, s1: seqs[0], s2: seqs[1], s3: job.seq, total: 70 }
    }

    // Segments dont la totalité est antérieure à `oldest` : le WAL nécessaire à la génération `oldest` est conservé.
    fn removable(dir: &Path, oldest: u64) -> Vec<PathBuf> {
        let segs = list(dir, "wal-", ".log").unwrap();
        segs.windows(2).filter(|p| p[1].0 <= oldest + 1).map(|p| p[0].1.clone()).collect()
    }

    #[test]
    fn t1_t2_visible_or_absent_unconfirmed_snapshot_recovers_exactly() {
        let f = fixture("c1s-t12");
        assert!(f.s1 < f.s2 && f.s2 < f.s3);
        let o = recover_report("T1 S3 présent, CRC valide, WAL complet", &clone_dir(&f.dir.0, "c1s-t1").0, f.total).unwrap();
        assert!(o.exact && o.ready == f.total as u64);
        assert_eq!(o.selected, f.s3, "T1 : le snapshot visible valide est sélectionné (la confirmation n'est pas persistée)");
        let c = clone_dir(&f.dir.0, "c1s-t2");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        let o = recover_report("T2 S3 absent, WAL complet", &c.0, f.total).unwrap();
        assert!(o.exact && o.ready == f.total as u64);
        assert_eq!(o.selected, f.s2);
    }

    #[test]
    fn t3_invalid_unconfirmed_snapshot_falls_back_to_s2() {
        let f = fixture("c1s-t3");
        for (what, edit) in [
            ("tronqué", 0u8),
            ("CRC invalide", 1),
            ("en-tête corrompu", 2),
            ("vide", 3),
        ] {
            let c = clone_dir(&f.dir.0, "c1s-t3c");
            let p = c.0.join(snapshot_name(f.s3));
            let mut data = fs::read(&p).unwrap();
            match edit {
                0 => data.truncate(data.len() / 2),
                1 => {
                    let n = data.len();
                    data[n - 1] ^= 0xFF;
                }
                2 => data[0] ^= 0xFF,
                _ => data.clear(),
            }
            fs::write(&p, data).unwrap();
            let o = recover_report(&format!("T3 S3 {what}"), &c.0, f.total).unwrap();
            assert!(o.exact && o.ready == f.total as u64, "T3 {what}");
            assert_eq!(o.selected, f.s2, "T3 {what} : repli sur S2");
        }
    }

    #[test]
    fn t4_wal_of_s2_incomplete_depends_on_whether_a_complete_chain_exists() {
        let f = fixture("c1s-t4");
        // S3 valide : la chaîne S3 + WAL suffit, même si le WAL propre à S2 (et S1) est incomplet.
        let c = clone_dir(&f.dir.0, "c1s-t4a");
        let del = removable(&c.0, f.s3);
        assert!(!del.is_empty(), "fixture : des segments antérieurs à S3 doivent exister");
        for p in &del {
            fs::remove_file(p).unwrap();
        }
        let o = recover_report("T4a S3 valide, WAL antérieur à S3 supprimé", &c.0, f.total).unwrap();
        assert!(o.exact && o.ready == f.total as u64);
        assert_eq!(o.selected, f.s3);
        // S3 invalide et WAL de S2 incomplet : aucune chaîne complète, échec explicite (jamais un état partiel).
        let c = clone_dir(&f.dir.0, "c1s-t4b");
        for p in removable(&c.0, f.s3) {
            fs::remove_file(p).unwrap();
        }
        let p = c.0.join(snapshot_name(f.s3));
        let mut data = fs::read(&p).unwrap();
        let n = data.len();
        data[n - 1] ^= 0xFF;
        fs::write(&p, data).unwrap();
        let e = recover_report("T4b S3 invalide, WAL de S2 incomplet", &c.0, f.total).err().expect("échec explicite attendu");
        assert!(matches!(&e, StorageError::Corrupt(m) if m.contains("sequence gap") || m.contains("WAL starts at sequence")), "{e:?}");
        // S3 absent, même WAL incomplet : même verdict.
        let c = clone_dir(&f.dir.0, "c1s-t4c");
        for p in removable(&c.0, f.s3) {
            fs::remove_file(p).unwrap();
        }
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        assert!(recover_report("T4c S3 absent, WAL de S2 incomplet", &c.0, f.total).is_err());
    }

    #[test]
    fn t5_s4_published_after_failed_s3_cleans_and_recovers_exactly() {
        for gens in [1u8, 2] {
            let f = fixture(&format!("c1s-t5-{gens}"));
            let d = clone_dir(&f.dir.0, "c1s-t5");
            let (mut shard, mut wal) = recover_shard(&d.0, 0, cfg()).unwrap();
            wal.set_rotation(600, 900);
            wal.set_retain_generations(gens);
            assert_eq!(wal.durable_snapshot_seq(), f.s3, "au redémarrage S3 visible est la base");
            for id in 71..=90u128 {
                push_persist(&mut shard, &mut wal, id);
            }
            snapshot_cycle(&mut shard, &mut wal);
            let s4 = wal.durable_snapshot_seq();
            drop((shard, wal));
            let (snaps, segs) = candidates(&d.0);
            println!("C1S T5 gens={gens}: S1={} S2={} S3={} S4={s4} -> snapshots={snaps:?} wal_first={segs:?}", f.s1, f.s2, f.s3);
            let expect: Vec<u64> = if gens >= 2 { vec![f.s3, s4] } else { vec![s4] };
            assert_eq!(snaps, expect, "T5 gens={gens}");
            let oldest = expect[0];
            assert!(segs[0] <= oldest + 1, "T5 gens={gens} : le WAL doit couvrir la plus ancienne génération conservée");
            let o = recover_report(&format!("T5 gens={gens} nominal"), &clone_dir(&d.0, "c1s-t5a").0, 90).unwrap();
            assert!(o.exact && o.ready == 90 && o.selected == s4);
            if gens >= 2 {
                let c = clone_dir(&d.0, "c1s-t5b");
                let p = c.0.join(snapshot_name(s4));
                let mut data = fs::read(&p).unwrap();
                let n = data.len();
                data[n / 2] ^= 0xFF;
                fs::write(&p, data).unwrap();
                let o = recover_report("T5 gens=2 S4 corrompu -> repli sur S3", &c.0, 90).unwrap();
                assert!(o.exact && o.ready == 90 && o.selected == f.s3);
            }
        }
    }

    #[test]
    fn t6_successive_unconfirmed_snapshots_never_trigger_cleanup_and_recover_exactly() {
        TEST_RETAIN.with(|c| c.set(Some(2)));
        let f = fixture("c1s-t6");
        let d = clone_dir(&f.dir.0, "c1s-t6d");
        let (snaps0, wal0) = candidates(&d.0);
        let mut total = f.total;
        for cycle in 1..=3 {
            let (mut shard, mut wal) = recover_shard(&d.0, 0, cfg()).unwrap();
            wal.set_rotation(600, 900);
            wal.set_retain_generations(2);
            for id in total + 1..=total + 10 {
                push_persist(&mut shard, &mut wal, id);
            }
            total += 10;
            let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
            set_local_snapshot_fail_at(9);
            assert!(job.publish(&shard.encode_snapshot()).is_err());
            set_local_snapshot_fail_at(0);
            drop((shard, wal));
            let (s, w) = candidates(&d.0);
            println!("C1S T6 cycle={cycle}: snapshots={s:?} wal_first={w:?} total={total}");
            assert!(snaps0.iter().all(|x| s.contains(x)), "T6 cycle {cycle}: snapshot supprimé");
            assert!(wal0.iter().all(|x| w.contains(x)), "T6 cycle {cycle}: segment supprimé");
            assert_eq!(s.len(), snaps0.len() + cycle, "un snapshot non confirmé de plus par redémarrage");
        }
        let o = recover_report("T6 final nominal", &clone_dir(&d.0, "c1s-t6a").0, total).unwrap();
        assert!(o.exact && o.ready == total as u64);
        // Perte successive des entrées non confirmées, de la plus récente à la plus ancienne, jusqu'à S2.
        let (all, _) = candidates(&d.0);
        for k in 1..=3 {
            let c = clone_dir(&d.0, "c1s-t6b");
            for s in all.iter().rev().take(k) {
                fs::remove_file(c.0.join(snapshot_name(*s))).unwrap();
            }
            let o = recover_report(&format!("T6 {k} snapshot(s) non confirmé(s) perdu(s)"), &c.0, total).unwrap();
            assert!(o.exact && o.ready == total as u64);
            assert_eq!(o.selected, all[all.len() - 1 - k]);
        }
        // Publication durable ensuite : nettoyage ordonné, récupération exacte.
        let (mut shard, mut wal) = recover_shard(&d.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        wal.set_retain_generations(2);
        for id in total + 1..=total + 10 {
            push_persist(&mut shard, &mut wal, id);
        }
        total += 10;
        snapshot_cycle(&mut shard, &mut wal);
        let s_last = wal.durable_snapshot_seq();
        drop((shard, wal));
        let (s, w) = candidates(&d.0);
        println!("C1S T6 après publication durable: snapshots={s:?} wal_first={w:?}");
        assert_eq!(s.len(), 2, "deux générations après nettoyage");
        assert_eq!(*s.last().unwrap(), s_last);
        assert!(w[0] <= s[0] + 1);
        let o = recover_report("T6 après nettoyage", &clone_dir(&d.0, "c1s-t6c").0, total).unwrap();
        assert!(o.exact && o.ready == total as u64);
    }

    // Fabrique un snapshot valide (CRC recalculé) avec l'en-tête `seq` et le corps fournis.
    fn craft_snapshot(path: &Path, seq: u64, body: &[u8]) {
        let mut b = Vec::new();
        b.extend_from_slice(SNAPSHOT_MAGIC);
        b.extend_from_slice(&0u16.to_le_bytes());
        b.extend_from_slice(&seq.to_le_bytes());
        b.extend_from_slice(&(body.len() as u64).to_le_bytes());
        b.extend_from_slice(body);
        let crc = crc32fast::hash(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        fs::write(path, b).unwrap();
    }

    fn snap_body(dir: &Path, seq: u64) -> Vec<u8> {
        read_snapshot(&dir.join(snapshot_name(seq)), 0).unwrap().1
    }

    // S2 – cas A : une anomalie du WAL après S2 est aussi une anomalie après S1 (journal linéaire par shard) :
    // les deux générations échouent à l'identique, aucun repli ne peut aider.
    #[test]
    fn s2_a_wal_anomaly_after_s2_is_shared_by_s1_chain() {
        let f = fixture("c1s2-a");
        let segs = list(&f.dir.0, "wal-", ".log").unwrap();
        let mid = segs.iter().find(|x| x.0 > f.s2).unwrap().1.clone();
        for (what, sel) in [("S3 présent", 0), ("S3 absent (S2 sélectionné)", 1), ("S2+S3 absents (S1 sélectionné)", 2)] {
            for kind in ["segment supprimé", "record corrompu"] {
                let c = clone_dir(&f.dir.0, "c1s2-ac");
                let m = c.0.join(mid.file_name().unwrap());
                if kind == "segment supprimé" {
                    fs::remove_file(&m).unwrap();
                } else {
                    let mut d = fs::read(&m).unwrap();
                    let n = d.len() / 2;
                    d[n] ^= 0xFF;
                    fs::write(&m, d).unwrap();
                }
                if sel >= 1 {
                    fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
                }
                if sel >= 2 {
                    fs::remove_file(c.0.join(snapshot_name(f.s2))).unwrap();
                }
                let r = recover_report(&format!("S2-A {kind} / {what}"), &c.0, f.total);
                // Segment antérieur à S3 supprimé : S3 + WAL suffit (T4a) ; tout autre cas casse la chaîne.
                if sel == 0 && kind == "segment supprimé" {
                    let o = r.unwrap();
                    assert!(o.exact && o.selected == f.s3);
                } else {
                    assert!(r.is_err(), "{kind} / {what} : une chaîne incomplète doit échouer, pas être reconstruite");
                }
            }
        }
    }

    // S2 – cas B1 : S2 valide (CRC recalculé) mais corps non décodable. Pas de repli sur S1 (échec explicite) ;
    // la chaîne S1 + WAL, elle, est exacte dès que S2 est écarté.
    #[test]
    fn s2_b1_undecodable_s2_body_does_not_fall_back() {
        let f = fixture("c1s2-b1");
        let c = clone_dir(&f.dir.0, "c1s2-b1c");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &[0xAB; 64]);
        let r = recover_report("S2-B1 S2 CRC valide, corps indécodable", &c.0, f.total);
        println!("C1S S2-B1 résultat sans repli: err={}", r.is_err());
        assert!(r.is_err(), "caractérisation actuelle : pas de repli sur S1");
        fs::remove_file(c.0.join(snapshot_name(f.s2))).unwrap();
        let o = recover_report("S2-B1 chaîne S1 + WAL seule", &c.0, f.total).unwrap();
        assert!(o.exact && o.selected == f.s1);
    }

    // S2 – cas B2 : S2 valide, d'en-tête cohérent mais contenant l'état de S1 (défaut logiciel hypothétique).
    // Le CRC ne détecte rien ; on caractérise si la récupération est silencieusement fausse.
    #[test]
    fn s2_b2_stale_body_under_s2_header_is_characterized() {
        let f = fixture("c1s2-b2");
        let c = clone_dir(&f.dir.0, "c1s2-b2c");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        let stale = snap_body(&c.0, f.s1);
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &stale);
        match recover_report("S2-B2 S2 d'en-tête cohérent, corps de S1", &c.0, f.total) {
            Ok(o) => println!("C1S S2-B2 récupération acceptée: exact={} ready={} (attendu {})", o.exact, o.ready, f.total),
            Err(e) => println!("C1S S2-B2 échec explicite: {e:?}"),
        }
    }

    // S4-A : repli après échec de décodage (recover_shard_with, decode_fallback=true).
    fn recover_fb(tag: &str, dir: &Path, fallback: bool, total: u128) -> std::result::Result<Outcome, StorageError> {
        let (snaps, segs) = candidates(dir);
        let r = recover_shard_with(dir, 0, cfg(), now_ms(), fallback, false);
        match &r {
            Ok((_, wal)) => println!("C1S {tag}: fallback={fallback} snapshots={snaps:?} wal_first={segs:?} sélectionné={}", wal.durable_snapshot_seq()),
            Err(e) => println!("C1S {tag}: fallback={fallback} snapshots={snaps:?} wal_first={segs:?} échec: {e:?}"),
        }
        let (mut shard, wal) = r?;
        let now = now_ms();
        let exact = (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok(Outcome { selected: wal.durable_snapshot_seq(), ready: shard.stats(Some(1), now).ready, exact })
    }

    #[test]
    fn s4a_decode_failure_falls_back_to_previous_generation_only_when_enabled() {
        let f = fixture("c1s4a");
        // S3 et S2 indécodables (CRC valide) : repli jusqu'à S1, chaîne WAL complète depuis 21.
        let c = clone_dir(&f.dir.0, "c1s4a-c");
        craft_snapshot(&c.0.join(snapshot_name(f.s3)), f.s3, &[0xAB; 64]);
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &[0xCD; 64]);
        assert!(recover_fb("S4A défaut (désactivé)", &clone_dir(&c.0, "c1s4a-d").0, false, f.total).is_err());
        let o = recover_fb("S4A repli S3,S2 indécodables -> S1", &clone_dir(&c.0, "c1s4a-e").0, true, f.total).unwrap();
        assert!(o.exact && o.ready == f.total as u64 && o.selected == f.s1);
        // S2 seul indécodable, S3 supprimé : repli sur S1.
        let c = clone_dir(&f.dir.0, "c1s4a-f");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &[0xAB; 64]);
        let o = recover_fb("S4A repli S2 indécodable -> S1", &c.0, true, f.total).unwrap();
        assert!(o.exact && o.selected == f.s1);
        // Snapshots valides : le repli activé ne change rien.
        let o = recover_fb("S4A repli activé, S3 valide", &clone_dir(&f.dir.0, "c1s4a-g").0, true, f.total).unwrap();
        assert!(o.exact && o.selected == f.s3);
    }

    #[test]
    fn s4a_fallback_never_hides_an_incomplete_chain_or_io_errors() {
        let f = fixture("c1s4a-neg");
        // Génération de repli sans chaîne WAL complète : échec explicite avec le diagnostic du snapshot écarté.
        let c = clone_dir(&f.dir.0, "c1s4a-n1");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &[0xAB; 64]);
        let first = list(&c.0, "wal-", ".log").unwrap()[0].1.clone();
        fs::remove_file(first).unwrap();
        let e = recover_fb("S4A repli sans chaîne WAL de S1", &c.0, true, f.total).err().expect("échec attendu");
        let m = format!("{e:?}");
        assert!((m.contains("WAL starts at sequence") || m.contains("sequence gap")) && m.contains("snapshot state"), "{m}");
        // Toutes les générations indécodables et WAL partiel : échec avec les deux diagnostics.
        let c = clone_dir(&f.dir.0, "c1s4a-n2");
        for s in [f.s1, f.s2, f.s3] {
            craft_snapshot(&c.0.join(snapshot_name(s)), s, &[0xEE; 64]);
        }
        fs::remove_file(list(&c.0, "wal-", ".log").unwrap()[0].1.clone()).unwrap();
        let m = format!("{:?}", recover_fb("S4A toutes générations indécodables", &c.0, true, f.total).err().expect("échec"));
        assert_eq!(m.matches("snapshot state").count(), 3, "{m}");
        // Erreur d'I/O (le « snapshot » est un répertoire) : aucun repli.
        let c = clone_dir(&f.dir.0, "c1s4a-n3");
        let p = c.0.join(snapshot_name(f.s3));
        fs::remove_file(&p).unwrap();
        fs::create_dir(&p).unwrap();
        let e = recover_fb("S4A erreur I/O sans repli", &c.0, true, f.total).err().expect("échec");
        assert!(matches!(e, StorageError::Io(_)), "{e:?}");
    }

    // ---- S4-B1 : caractérisation du parcours des segments WAL (aucune modification du moteur) ----

    // (seq de départ du nom, seq du 1er record, seq du dernier record, nombre, offsets (seq, offset)).
    struct SegInfo {
        path: PathBuf,
        name_first: u64,
        first_rec: u64,
        last_rec: u64,
        offsets: Vec<(u64, usize)>,
    }

    fn seg_infos(dir: &Path) -> Vec<SegInfo> {
        list(dir, "wal-", ".log")
            .unwrap()
            .into_iter()
            .map(|(name_first, path)| {
                let d = fs::read(&path).unwrap();
                let mut off = SEGMENT_MAGIC.len();
                let mut offsets = vec![];
                while off + RECORD_HEADER_LEN <= d.len() {
                    let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                    let seq = u64::from_le_bytes(d[off + 8..off + 16].try_into().unwrap());
                    offsets.push((seq, off));
                    off += RECORD_HEADER_LEN + len + CRC_LEN;
                }
                SegInfo { path, name_first, first_rec: offsets[0].0, last_rec: offsets.last().unwrap().0, offsets }
            })
            .collect()
    }

    fn flip(path: &Path, offset: usize) {
        let mut d = fs::read(path).unwrap();
        d[offset] ^= 0xFF;
        fs::write(path, d).unwrap();
    }

    fn class(i: &SegInfo, boundary: u64) -> &'static str {
        if i.last_rec <= boundary {
            "antérieur"
        } else if i.first_rec <= boundary {
            "chevauchant"
        } else {
            "postérieur"
        }
    }

    #[test]
    fn s4b1_audit_segment_bounds_are_derivable_from_names_and_contiguity() {
        let f = fixture("c1s4b-audit");
        let infos = seg_infos(&f.dir.0);
        for (k, i) in infos.iter().enumerate() {
            let succ = infos.get(k + 1).map(|n| n.name_first);
            println!(
                "C1S S4B audit {}: nom={} 1er_record={} dernier_record={} borne_haute_par_successeur={:?} vs S3={} -> {}",
                i.path.file_name().unwrap().to_string_lossy(),
                i.name_first,
                i.first_rec,
                i.last_rec,
                succ.map(|x| x - 1),
                f.s3,
                class(i, f.s3)
            );
            // Métadonnées disponibles : le nom donne la borne basse ; la borne haute = successeur - 1 (sauf dernier segment).
            assert_eq!(i.name_first, i.first_rec, "le nom du segment reflète le premier record (écrit à la rotation)");
            if let Some(n) = succ {
                assert_eq!(i.last_rec + 1, n, "continuité entre segments");
            }
        }
        // Le dernier segment n'a aucune borne haute externe ; l'en-tête n'a que la magie (8 octets), sans bornes.
        assert_eq!(SEGMENT_MAGIC.len(), 8);
        assert!(infos.iter().any(|i| class(i, f.s3) == "chevauchant"), "la fixture doit contenir un segment chevauchant");
    }

    // Tentative de récupération et diagnostic ; `Ok(selected)` ou `Err(message)`.
    fn try_recover(tag: &str, dir: &Path, total: u128) -> std::result::Result<(u64, bool), String> {
        match recover_report(tag, dir, total) {
            Ok(o) => Ok((o.selected, o.exact && o.ready == total as u64)),
            Err(e) => Err(format!("{e:?}")),
        }
    }

    #[test]
    fn s4b1_characterize_wal_corruption_and_loss_with_s3_selected() {
        let f = fixture("c1s4b");
        let infos = seg_infos(&f.dir.0);
        let by = |c: &str| infos.iter().filter(|i| class(i, f.s3) == c).collect::<Vec<_>>();
        let (ant, chev, post) = (by("antérieur"), by("chevauchant"), by("postérieur"));
        let name = |i: &SegInfo| i.path.file_name().unwrap().to_owned();
        let off_of = |i: &SegInfo, pred: &dyn Fn(u64) -> bool| i.offsets.iter().find(|o| pred(o.0)).unwrap().1;

        // B1 : corruption d'un segment entièrement antérieur (un record au milieu).
        for i in &ant {
            let c = clone_dir(&f.dir.0, "c1s4b-b1");
            flip(&c.0.join(name(i)), i.offsets[i.offsets.len() / 2].1 + 12);
            let r = try_recover(&format!("B1 segment antérieur {} corrompu", i.name_first), &c.0, f.total);
            println!("C1S S4B B1 actuel={:?} | après évolution attendu: exact depuis S3", r.as_ref().map(|x| x.1));
            assert!(r.is_err(), "comportement actuel : le segment antérieur est parsé strictement");
        }
        // B5 : plusieurs segments antérieurs corrompus.
        let c = clone_dir(&f.dir.0, "c1s4b-b5");
        for i in &ant {
            flip(&c.0.join(name(i)), i.offsets[0].1 + 12);
        }
        assert!(try_recover("B5 tous les segments antérieurs corrompus", &c.0, f.total).is_err());

        // B2a : record du segment chevauchant situé AVANT la frontière (seq <= S3) ; B2b : APRÈS la frontière (seq > S3).
        let ch = chev[0];
        let c = clone_dir(&f.dir.0, "c1s4b-b2a");
        flip(&c.0.join(name(ch)), off_of(ch, &|s| s <= f.s3) + 12);
        let ra = try_recover("B2a chevauchant, record <= S3 corrompu", &c.0, f.total);
        let c = clone_dir(&f.dir.0, "c1s4b-b2b");
        flip(&c.0.join(name(ch)), off_of(ch, &|s| s > f.s3) + 12);
        let rb = try_recover("B2b chevauchant, record > S3 corrompu", &c.0, f.total);
        println!("C1S S4B B2a actuel_err={} (attendu après évolution: ambigu, échec recommandé) | B2b actuel_err={} (échec obligatoire)", ra.is_err(), rb.is_err());
        assert!(ra.is_err() && rb.is_err());

        // B3 : S3 invalide (repli S2) + segment ancien corrompu : S2 exige lui aussi le WAL ≥ 41.
        let c = clone_dir(&f.dir.0, "c1s4b-b3");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        flip(&c.0.join(name(ant[0])), ant[0].offsets[0].1 + 12);
        let r3 = try_recover("B3 S3 absent et segment 21 corrompu (S2 n'en dépend pas)", &c.0, f.total);
        println!("C1S S4B B3 actuel_err={} (après évolution : exact depuis S2 car 21..32 antérieurs à S2)", r3.is_err());
        let c = clone_dir(&f.dir.0, "c1s4b-b3b");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        let needed = infos.iter().find(|i| i.first_rec <= f.s2 + 1 && i.last_rec > f.s2).unwrap();
        flip(&c.0.join(name(needed)), needed.offsets.iter().find(|o| o.0 > f.s2).unwrap().1 + 12);
        assert!(try_recover("B3b S3 absent, record nécessaire à S2 corrompu", &c.0, f.total).is_err());

        // B4 : segment manquant après S3 -> discontinuité ; dernier segment manquant -> perte de queue indétectable.
        let c = clone_dir(&f.dir.0, "c1s4b-b4");
        fs::remove_file(c.0.join(name(chev[0]))).unwrap();
        assert!(try_recover("B4 segment chevauchant manquant", &c.0, f.total).is_err());
        let c = clone_dir(&f.dir.0, "c1s4b-b4b");
        fs::remove_file(c.0.join(name(post.last().unwrap()))).unwrap();
        let rt = try_recover("B4b dernier segment manquant (perte de queue)", &c.0, f.total);
        println!("C1S S4B B4b récupération={:?} : une suppression de la queue du WAL n'est PAS détectable (hors modèle de pannes)", rt.as_ref().map(|x| x.1));
        assert!(matches!(rt, Ok((_, false))) || rt.is_err());

        // B6 : S3 absent, S2 sélectionné ; le segment 32 (couvre <= S2) corrompu : parsé quand même aujourd'hui.
        let c = clone_dir(&f.dir.0, "c1s4b-b6");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        let seg32 = infos.iter().find(|i| i.last_rec <= f.s2).unwrap();
        flip(&c.0.join(name(seg32)), seg32.offsets[0].1 + 12);
        println!("C1S S4B B6 actuel_err={}", try_recover("B6 S2 sélectionné, segment antérieur à S2 corrompu", &c.0, f.total).is_err());
    }

    // Le nom d'un segment n'est pas vérifié contre son premier record : seul l'ordre des noms et la continuité des seq
    // lus comptent. Une borne tirée du seul nom doit donc être recoupée avec le contenu (premier record).
    #[test]
    fn s4b1_segment_name_is_not_verified_against_content() {
        let f = fixture("c1s4b-name");
        let infos = seg_infos(&f.dir.0);
        let last = infos.last().unwrap();
        let c = clone_dir(&f.dir.0, "c1s4b-name-c");
        fs::rename(c.0.join(last.path.file_name().unwrap()), c.0.join(segment_name(last.first_rec + 1000))).unwrap();
        let r = try_recover("NOM segment 63 renommé 1063 (contenu inchangé)", &c.0, f.total);
        println!("C1S S4B NOM récupération={:?} : le nom n'est pas contrôlé", r.as_ref().map(|x| x.1));
        assert!(matches!(r, Ok((_, true))), "{r:?}");
    }

    // ---- S4-B2 : prototype de classification (tests uniquement) et tests adversariaux B7–B12 ----

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Class {
        Skippable,
        Required,
        Unknown,
    }

    // Premier record lu par son seul en-tête (sans CRC) : seq. `None` si le segment est illisible.
    fn first_seq_of(path: &Path) -> Option<u64> {
        let d = fs::read(path).ok()?;
        if d.len() < SEGMENT_MAGIC.len() + RECORD_HEADER_LEN || &d[..8] != SEGMENT_MAGIC {
            return None;
        }
        Some(u64::from_le_bytes(d[8 + 8..8 + 16].try_into().unwrap()))
    }

    // Parcours des longueurs, sans CRC ni décodage : (premier, dernier) si le découpage est exact et les seq consécutives.
    fn walk_bounds(path: &Path) -> Option<(u64, u64)> {
        let d = fs::read(path).ok()?;
        if d.len() < SEGMENT_MAGIC.len() || &d[..8] != SEGMENT_MAGIC {
            return None;
        }
        let (mut off, mut first, mut prev) = (SEGMENT_MAGIC.len(), None, 0u64);
        while off < d.len() {
            if off + RECORD_HEADER_LEN > d.len() {
                return None;
            }
            let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
            let seq = u64::from_le_bytes(d[off + 8..off + 16].try_into().unwrap());
            if first.is_none() {
                first = Some(seq);
            } else if seq != prev + 1 {
                return None;
            }
            prev = seq;
            off += RECORD_HEADER_LEN + len + CRC_LEN;
            if off > d.len() {
                return None;
            }
        }
        first.map(|f| (f, prev))
    }

    // Règle : l'incertitude ne conduit jamais à ignorer. `walk` ajoute la preuve du dernier seq (parcours des longueurs).
    fn classify(dir: &Path, sel: u64, walk: bool) -> Vec<(u64, Class)> {
        let segs = list(dir, "wal-", ".log").unwrap();
        segs.iter()
            .enumerate()
            .map(|(i, (first, path))| {
                let Some((succ_first, succ_path)) = segs.get(i + 1).map(|(f, p)| (*f, p)) else {
                    return (*first, Class::Required);
                };
                if succ_first - 1 > sel {
                    return (*first, Class::Required);
                }
                let ok = first_seq_of(path) == Some(*first)
                    && first_seq_of(succ_path) == Some(succ_first)
                    && (!walk || walk_bounds(path) == Some((*first, succ_first - 1)));
                (*first, if ok { Class::Skippable } else { Class::Unknown })
            })
            .collect()
    }

    // Récupération prototype : sélection comme le moteur, segments Skippable non lus, les autres validés strictement.
    fn proto_recover(dir: &Path, walk: bool, total: u128) -> std::result::Result<(u64, bool), String> {
        let mut chosen: Option<(u64, Shard)> = None;
        for (_, p) in list(dir, "snap-", ".snap").unwrap().into_iter().rev() {
            if let Ok((seq, data)) = read_snapshot(&p, 0) {
                if let Ok(sh) = Shard::from_snapshot(0, cfg(), &data) {
                    chosen = Some((seq, sh));
                    break;
                }
            }
        }
        let (sel, mut shard) = chosen.unwrap_or_else(|| (0, Shard::new(0, cfg())));
        let plan = classify(dir, sel, walk);
        let segs = list(dir, "wal-", ".log").unwrap();
        let mut expected = sel + 1;
        let max_payload = cfg().limits.max_payload_bytes + 4096;
        for (i, (first, path)) in segs.iter().enumerate() {
            if plan[i].1 == Class::Skippable {
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let parsed = parse_segment(&fs::read(path).unwrap(), 0, i + 1 == segs.len(), max_payload, &name).map_err(|e| format!("{e:?}"))?;
            for (seq, rec) in &parsed.records {
                if *seq < expected {
                    continue;
                }
                if *seq != expected {
                    return Err(format!("{name}: sequence gap (expected {expected}, found {seq}) first={first}"));
                }
                shard.apply(rec).unwrap();
                expected += 1;
            }
        }
        let now = now_ms();
        let exact = (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok((sel, exact))
    }

    fn plan_str(dir: &Path, sel: u64, walk: bool) -> String {
        classify(dir, sel, walk).iter().map(|(f, c)| format!("{f}:{c:?}")).collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn s4b2_classification_on_valid_fixture_matches_boundaries() {
        let f = fixture("c1s4b2-ok");
        for walk in [false, true] {
            let p = classify(&f.dir.0, f.s3, walk);
            println!("C1S S4B2 sel=S3({}) walk={walk}: {}", f.s3, plan_str(&f.dir.0, f.s3, walk));
            assert_eq!(p.iter().map(|x| x.1).collect::<Vec<_>>(), [Class::Skippable, Class::Skippable, Class::Skippable, Class::Required, Class::Required]);
            let p = classify(&f.dir.0, f.s2, walk);
            println!("C1S S4B2 sel=S2({}) walk={walk}: {}", f.s2, plan_str(&f.dir.0, f.s2, walk));
            assert_eq!(p.iter().map(|x| x.1).collect::<Vec<_>>(), [Class::Skippable, Class::Skippable, Class::Required, Class::Required, Class::Required]);
            assert_eq!(proto_recover(&f.dir.0, walk, f.total).unwrap(), (f.s3, true));
        }
    }

    // B1/B5/B3/B6/B12 avec le prototype : les segments inutiles corrompus n'empêchent plus la récupération ;
    // un segment nécessaire corrompu l'empêche toujours ; le repli S3 -> S2 recalcule l'ensemble.
    #[test]
    fn s4b2_b12_prototype_tolerates_unneeded_corruption_and_recomputes_on_fallback() {
        let f = fixture("c1s4b2-b12");
        let infos = seg_infos(&f.dir.0);
        let nm = |i: &SegInfo| i.path.file_name().unwrap().to_owned();
        for walk in [false, true] {
            let c = clone_dir(&f.dir.0, "c1s4b2-a");
            for i in infos.iter().filter(|i| i.last_rec <= f.s3) {
                flip(&c.0.join(nm(i)), i.offsets[i.offsets.len() / 2].1 + 33);
            }
            assert_eq!(proto_recover(&c.0, walk, f.total).unwrap(), (f.s3, true), "B1/B5 walk={walk}");
            // Segment chevauchant ou postérieur corrompu : échec.
            for i in infos.iter().filter(|i| i.last_rec > f.s3) {
                let c = clone_dir(&f.dir.0, "c1s4b2-b");
                flip(&c.0.join(nm(i)), i.offsets[0].1 + 12);
                assert!(proto_recover(&c.0, walk, f.total).is_err(), "B2 {} walk={walk}", i.name_first);
            }
            // B12 : S3 corrompu -> S2 ; segments <= S2 (21, 32) corrompus : exact ; segment 41 (nécessaire à S2) corrompu : échec.
            let c = clone_dir(&f.dir.0, "c1s4b2-c");
            flip(&c.0.join(snapshot_name(f.s3)), 30);
            for i in infos.iter().filter(|i| i.last_rec <= f.s2) {
                flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
            }
            println!("C1S S4B2 B12 walk={walk} plan S2: {}", plan_str(&c.0, f.s2, walk));
            assert_eq!(proto_recover(&c.0, walk, f.total).unwrap(), (f.s2, true), "B12 walk={walk}");
            let n41 = infos.iter().find(|i| i.name_first == 41).unwrap();
            flip(&c.0.join(nm(n41)), n41.offsets[0].1 + 33);
            assert!(proto_recover(&c.0, walk, f.total).is_err(), "B12 segment 41 nécessaire à S2");
        }
    }

    // B7/B8/B9 : noms incohérents -> jamais Skippable (Unknown ou Required).
    #[test]
    fn s4b2_b7_b8_b9_inconsistent_names_are_never_skippable() {
        let f = fixture("c1s4b2-names");
        let rename = |tag: &str, from: u64, to: u64| {
            let c = clone_dir(&f.dir.0, tag);
            fs::rename(c.0.join(segment_name(from)), c.0.join(segment_name(to))).unwrap();
            c
        };
        for walk in [false, true] {
            // B7 : nom du segment ancien (41) modifié.
            for to in [35u64, 45, 50] {
                let c = rename("c1s4b2-b7", 41, to);
                let p = classify(&c.0, f.s3, walk);
                println!("C1S S4B2 B7 41->{to} walk={walk}: {}", plan_str(&c.0, f.s3, walk));
                assert!(p.iter().find(|x| x.0 == to).unwrap().1 != Class::Skippable);
            }
            // B8 : nom du successeur (52) modifié : vers le haut (borne plus lâche) et vers le bas (incohérent).
            for to in [70u64, 55, 50, 30] {
                let c = rename("c1s4b2-b8", 52, to);
                let p = classify(&c.0, f.s3, walk);
                println!("C1S S4B2 B8 52->{to} walk={walk}: {}", plan_str(&c.0, f.s3, walk));
                let pred = p.iter().find(|x| x.0 == 41);
                if let Some(pred) = pred {
                    assert!(pred.1 != Class::Skippable, "le prédécesseur de 52->{to} ne doit pas être ignoré");
                }
            }
            // B9 : seq du premier record du successeur corrompu (en-tête) : classification conservatrice.
            let c = clone_dir(&f.dir.0, "c1s4b2-b9");
            let infos = seg_infos(&c.0);
            let s52 = infos.iter().find(|i| i.name_first == 52).unwrap();
            flip(&s52.path, s52.offsets[0].1 + 8);
            let p = classify(&c.0, f.s3, walk);
            println!("C1S S4B2 B9 walk={walk}: {}", plan_str(&c.0, f.s3, walk));
            assert!(p.iter().find(|x| x.0 == 41).unwrap().1 != Class::Skippable);
            assert!(proto_recover(&c.0, walk, f.total).is_err(), "le segment 52 reste validé strictement");
        }
    }

    // B10 (témoin négatif) : segment « ancien » contenant des records au-delà de sa borne annoncée (violation de l'invariant
    // d'écriture, fabriquée). Sans preuve du dernier seq, la classification de base se trompe (échec explicite sur
    // discontinuité, jamais silencieux) ; avec le parcours des longueurs, le segment reste Unknown et la récupération est exacte.
    #[test]
    fn s4b2_b10_segment_with_records_beyond_its_announced_bound() {
        let f = fixture("c1s4b2-b10");
        let infos = seg_infos(&f.dir.0);
        let c = clone_dir(&f.dir.0, "c1s4b2-b10c");
        let (a, b) = (infos.iter().find(|i| i.name_first == 41).unwrap(), infos.iter().find(|i| i.name_first == 52).unwrap());
        let (da, db) = (fs::read(&a.path).unwrap(), fs::read(&b.path).unwrap());
        // A = 41..62 sous le nom 41 ; le segment 52 est réduit à 52..60 : les records 61 et 62 n'existent plus que dans A.
        let cut = b.offsets.iter().find(|o| o.0 == 61).unwrap().1;
        let mut merged = da.clone();
        merged.extend_from_slice(&db[SEGMENT_MAGIC.len()..]);
        fs::write(c.0.join(a.path.file_name().unwrap()), merged).unwrap();
        fs::write(c.0.join(b.path.file_name().unwrap()), &db[..cut]).unwrap();
        let strict = try_recover("B10 contenu au-delà de la borne (moteur actuel, tout validé)", &c.0, f.total);
        let basic = proto_recover(&c.0, false, f.total);
        let walked = proto_recover(&c.0, true, f.total);
        println!("C1S S4B2 B10 plan basic: {} | walk: {}", plan_str(&c.0, f.s3, false), plan_str(&c.0, f.s3, true));
        println!("C1S S4B2 B10 moteur_actuel={strict:?} basic={basic:?} walk={walked:?}");
        assert!(matches!(strict, Ok((_, true))));
        assert!(basic.is_err(), "la classification de base ignore A à tort : discontinuité détectée, jamais d'état silencieusement faux");
        assert_eq!(walked, Ok((f.s3, true)));
    }

    // B11 : rotation interrompue (frontière 7 : magie écrite, avant fsync ; 8 : avant sync du répertoire).
    #[test]
    fn s4b2_b11_interrupted_rotation_recovers_exactly() {
        for boundary_n in [7u8, 8] {
            let t = TempDir::new("c1s4b2-b11");
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(600, 900);
            let mut acked = 0u128;
            for id in 1..=20u128 {
                push_persist(&mut shard, &mut wal, id);
                acked = id;
            }
            snapshot_cycle(&mut shard, &mut wal);
            crate::set_rotation_fail_at(boundary_n);
            for id in 21..=200u128 {
                shard.push(push(id), now_ms()).unwrap();
                let recs = shard.take_log();
                if wal.append(&recs).is_err() {
                    break;
                }
                let _ = wal.sync();
                acked = id;
            }
            crate::set_rotation_fail_at(0);
            assert!(acked < 200, "la rotation injectée aurait dû échouer");
            drop((shard, wal));
            let segs = list(&t.0, "wal-", ".log").unwrap();
            println!("C1S S4B2 B11 frontière={boundary_n}: acquittés={acked} segments={:?}", segs.iter().map(|s| s.0).collect::<Vec<_>>());
            let o = recover_report(&format!("B11 frontière {boundary_n}"), &clone_dir(&t.0, "c1s4b2-b11c").0, acked).unwrap();
            assert!(o.exact);
            for walk in [false, true] {
                println!("C1S S4B2 B11 plan walk={walk}: {}", plan_str(&t.0, o.selected, walk));
                assert_eq!(proto_recover(&t.0, walk, acked).unwrap().1, true);
            }
        }
    }

    // ---- S4-B3 : récupération de production (skip_unneeded) ----

    fn recover_skip(dir: &Path, total: u128) -> std::result::Result<(u64, bool), String> {
        let (mut shard, wal) = recover_shard_with(dir, 0, cfg(), now_ms(), true, true).map_err(|e| format!("{e:?}"))?;
        let now = now_ms();
        let exact = (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok((wal.durable_snapshot_seq(), exact))
    }

    fn bytes_of(dir: &Path) -> Vec<(u64, Vec<u8>)> {
        list(dir, "wal-", ".log").unwrap().into_iter().map(|(f, p)| (f, fs::read(p).unwrap())).collect()
    }

    // Invariant de réouverture : après redémarrage, seul le dernier segment est rouvert en append ; les autres restent
    // octet pour octet identiques, et la classification walk reste exacte sur la chaîne obtenue.
    #[test]
    fn s4b3_reopen_appends_only_to_last_segment_and_bounds_stay_exact() {
        let t = TempDir::new("c1s4b3-reopen");
        {
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(500, 700);
            for id in 1..=40u128 {
                push_persist(&mut shard, &mut wal, id);
            }
        }
        let mut total = 40u128;
        for round in 0..3 {
            let before = bytes_of(&t.0);
            assert!(before.len() >= 2, "plusieurs segments attendus");
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(500, 700);
            for id in total + 1..=total + 25 {
                push_persist(&mut shard, &mut wal, id);
            }
            total += 25;
            drop((shard, wal));
            let after = bytes_of(&t.0);
            let last_before = before.len() - 1;
            for (i, (f, d)) in before.iter().enumerate() {
                let (f2, d2) = &after[i];
                assert_eq!(f, f2);
                if i < last_before {
                    assert_eq!(d, d2, "round {round} : segment {f} modifié alors qu'il n'était plus le dernier");
                } else {
                    assert!(d2.starts_with(d), "round {round} : le dernier segment ne peut que croître");
                }
            }
            let sel = u64::MAX;
            for walk in [false, true] {
                let plan = classify(&t.0, sel, walk);
                println!("C1S S4B3 reopen round={round} walk={walk}: {}", plan_str(&t.0, sel, walk));
                assert_eq!(plan.last().unwrap().1, Class::Required);
                if walk {
                    assert!(plan[..plan.len() - 1].iter().all(|x| x.1 == Class::Skippable), "toutes les bornes issues des successeurs doivent être prouvées");
                }
            }
            assert_eq!(proto_recover(&t.0, true, total).unwrap().1, true);
        }
    }

    // Production : segments anciens inutiles corrompus (payload, structure cohérente) ignorés ; nécessaires : échec.
    #[test]
    fn s4b3_production_skips_unneeded_and_never_hides_needed_corruption() {
        let f = fixture("c1s4b3");
        let infos = seg_infos(&f.dir.0);
        let nm = |i: &SegInfo| i.path.file_name().unwrap().to_owned();
        // Référence : sans skip, tout segment antérieur corrompu bloque (comportement S4-B1 conservé).
        let c = clone_dir(&f.dir.0, "c1s4b3-ref");
        for i in infos.iter().filter(|i| i.last_rec <= f.s3) {
            flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
        }
        assert!(recover_fb("S4B3 réf. sans skip", &c.0, true, f.total).is_err());
        assert_eq!(recover_skip(&c.0, f.total).unwrap(), (f.s3, true), "B1/B5");
        // Contenu modifié, structure cohérente (payload, puis job_id d'en-tête, puis CRC) : ignoré.
        for off in [33usize, 20, 8 + RECORD_HEADER_LEN + 0] {
            let c = clone_dir(&f.dir.0, "c1s4b3-struct");
            let i = infos.iter().find(|i| i.name_first == 41).unwrap();
            flip(&c.0.join(nm(i)), i.offsets[1].1 + off);
            assert_eq!(recover_skip(&c.0, f.total).unwrap(), (f.s3, true), "structure cohérente, contenu modifié, off={off}");
        }
        // B2 : chevauchant / postérieur corrompu : échec explicite.
        for i in infos.iter().filter(|i| i.last_rec > f.s3) {
            let c = clone_dir(&f.dir.0, "c1s4b3-b2");
            flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
            assert!(recover_skip(&c.0, f.total).is_err(), "B2 {}", i.name_first);
        }
        // B4 : segment nécessaire manquant : discontinuité.
        let c = clone_dir(&f.dir.0, "c1s4b3-b4");
        fs::remove_file(c.0.join(segment_name(52))).unwrap();
        assert!(recover_skip(&c.0, f.total).is_err(), "B4");
        // B7/B8 : noms modifiés : jamais exact par erreur ; ici la récupération reste exacte (contenu intact).
        for (from, to) in [(41u64, 35u64), (41, 45), (41, 50), (52, 70), (52, 55), (52, 50), (52, 30)] {
            let c = clone_dir(&f.dir.0, "c1s4b3-names");
            fs::rename(c.0.join(segment_name(from)), c.0.join(segment_name(to))).unwrap();
            let r = recover_skip(&c.0, f.total);
            println!("C1S S4B3 B7/B8 {from}->{to}: {r:?}");
            assert!(matches!(r, Ok((_, true)) | Err(_)), "jamais un état silencieusement faux");
        }
        // B9 : premier record du successeur corrompu : 41 devient Unknown, 52 reste validé.
        let c = clone_dir(&f.dir.0, "c1s4b3-b9");
        let s52 = infos.iter().find(|i| i.name_first == 52).unwrap();
        flip(&c.0.join(nm(s52)), s52.offsets[0].1 + 8);
        assert!(recover_skip(&c.0, f.total).is_err(), "B9");
        // B10 : record au-delà de la borne annoncée : exact (41 Unknown, validé strictement).
        let c = clone_dir(&f.dir.0, "c1s4b3-b10");
        let (a, b) = (infos.iter().find(|i| i.name_first == 41).unwrap(), infos.iter().find(|i| i.name_first == 52).unwrap());
        let (da, db) = (fs::read(&a.path).unwrap(), fs::read(&b.path).unwrap());
        let cut = b.offsets.iter().find(|o| o.0 == 61).unwrap().1;
        let mut merged = da.clone();
        merged.extend_from_slice(&db[SEGMENT_MAGIC.len()..]);
        fs::write(c.0.join(nm(a)), merged).unwrap();
        fs::write(c.0.join(nm(b)), &db[..cut]).unwrap();
        assert_eq!(recover_skip(&c.0, f.total).unwrap(), (f.s3, true), "B10");
        // B12 : S3 invalide, repli S2 ; segments <= S2 corrompus ignorés ; 41 (nécessaire à S2) corrompu : échec.
        let c = clone_dir(&f.dir.0, "c1s4b3-b12");
        flip(&c.0.join(snapshot_name(f.s3)), 30);
        for i in infos.iter().filter(|i| i.last_rec <= f.s2) {
            flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
        }
        assert_eq!(recover_skip(&c.0, f.total).unwrap(), (f.s2, true), "B12");
        let n41 = infos.iter().find(|i| i.name_first == 41).unwrap();
        flip(&c.0.join(nm(n41)), n41.offsets[0].1 + 33);
        assert!(recover_skip(&c.0, f.total).is_err(), "B12 41 nécessaire");
        // Sans corruption : même résultat que le moteur actuel.
        assert_eq!(recover_skip(&f.dir.0, f.total).unwrap(), (f.s3, true));
    }

    // Un en-tête de longueur absurde ne provoque ni dépassement ni lecture incontrôlée : Unknown.
    #[test]
    fn s4b3_walk_is_bounds_safe() {
        let mut d = SEGMENT_MAGIC.to_vec();
        let mut hdr = [0u8; RECORD_HEADER_LEN];
        hdr[0..4].copy_from_slice(&u32::MAX.to_le_bytes());
        hdr[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        d.extend_from_slice(&hdr);
        assert_eq!(walk_segment_bounds(&d, 0, 1 << 20), None);
        hdr[0..4].copy_from_slice(&0u32.to_le_bytes());
        let mut d = SEGMENT_MAGIC.to_vec();
        for _ in 0..2 {
            d.extend_from_slice(&hdr);
            d.extend_from_slice(&[0u8; CRC_LEN]);
        }
        assert_eq!(walk_segment_bounds(&d, 0, 1 << 20), None, "u64::MAX + 1 : pas de dépassement, séquences non consécutives");
        assert_eq!(walk_segment_bounds(&SEGMENT_MAGIC[..4], 0, 1 << 20), None);
    }

    // ---- S4-B4 : récupération sur WAL volumineux (>= 32 segments), skip OFF/ON. Lancer en release :
    // cargo test --release -p solid-engine-storage --features snapshot-fault-injection --lib s4b4 -- --ignored --nocapture
    #[test]
    #[ignore]
    fn s4b4_recovery_time_on_large_wal_skip_off_vs_on() {
        let seg_bytes: u64 = std::env::var("S4B4_SEG_BYTES").ok().and_then(|v| v.parse().ok()).unwrap_or(1 << 20);
        let min_segs: usize = std::env::var("S4B4_SEGS").ok().and_then(|v| v.parse().ok()).unwrap_or(40);
        let payload: usize = std::env::var("S4B4_PAYLOAD").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        let reps: usize = std::env::var("S4B4_REPS").ok().and_then(|v| v.parse().ok()).unwrap_or(5);
        let t = TempDir::new("c1s4b4");
        let mut total = 0u128;
        {
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(seg_bytes, seg_bytes + seg_bytes / 4);
            wal.set_retain_generations(2);
            let mut batch = |shard: &mut Shard, wal: &mut Wal, n: u128, total: &mut u128| {
                for _ in 0..n {
                    *total += 1;
                    let mut req = push(*total);
                    if payload > 0 {
                        req.payload = vec![0xAB; payload];
                    }
                    shard.push(req, now_ms()).unwrap();
                    if *total % 500 == 0 {
                        persist(shard, wal);
                    }
                }
                persist(shard, wal);
            };
            batch(&mut shard, &mut wal, 1000, &mut total);
            snapshot_cycle(&mut shard, &mut wal);
            while list(&t.0, "wal-", ".log").unwrap().len() < min_segs {
                batch(&mut shard, &mut wal, 5000, &mut total);
            }
            snapshot_cycle(&mut shard, &mut wal);
            batch(&mut shard, &mut wal, 2000, &mut total);
        }
        let segs = list(&t.0, "wal-", ".log").unwrap();
        let wal_mb: u64 = segs.iter().map(|(_, p)| fs::metadata(p).unwrap().len()).sum::<u64>() >> 20;
        let snaps = list(&t.0, "snap-", ".snap").unwrap();
        println!("C1S S4B4 fixture: segments={} wal_mb={wal_mb} snapshots={:?} jobs={total}", segs.len(), snaps.iter().map(|s| s.0).collect::<Vec<_>>());
        assert!(segs.len() >= 32);
        let infos = seg_infos(&t.0);
        let sel = snaps.last().unwrap().0;
        let old: Vec<_> = infos.iter().filter(|i| i.last_rec <= sel).collect();
        println!("C1S S4B4 segments entièrement antérieurs au snapshot sélectionné ({sel}): {}", old.len());
        for variant in ["propre", "8 anciens corrompus"] {
            let src = if variant == "propre" {
                clone_dir(&t.0, "c1s4b4v")
            } else {
                let c = clone_dir(&t.0, "c1s4b4v");
                for i in old.iter().take(8) {
                    flip(&c.0.join(i.path.file_name().unwrap()), i.offsets[i.offsets.len() / 2].1 + 33);
                }
                c
            };
            let mut res: [Vec<f64>; 2] = [vec![], vec![]];
            let mut outcome = ["".to_string(), "".to_string()];
            for rep in 0..reps {
                for skip in if rep % 2 == 0 { [false, true] } else { [true, false] } {
                    let d = clone_dir(&src.0, "c1s4b4r");
                    let t0 = Instant::now();
                    let r = recover_shard_with(&d.0, 0, cfg(), now_ms(), true, skip);
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    outcome[skip as usize] = match r {
                        Ok((mut sh, w)) => {
                            let now = now_ms();
                            let exact = (1..=total).all(|id| sh.get(id, now).is_ok()) && sh.get(total + 1, now).is_err();
                            format!("ok sel={} exact={exact}", w.durable_snapshot_seq())
                        }
                        Err(e) => format!("échec {}", format!("{e:?}").chars().take(70).collect::<String>()),
                    };
                    res[skip as usize].push(ms);
                }
            }
            for skip in [false, true] {
                let v = &mut res[skip as usize];
                v.sort_by(|a, b| a.partial_cmp(b).unwrap());
                println!("C1S S4B4 {variant} skip={}: médiane={:.1} ms min={:.1} max={:.1} (n={}) -> {}", skip as u8, v[v.len() / 2], v[0], v[v.len() - 1], v.len(), outcome[skip as usize]);
            }
        }
    }

    // AN-C-WAL-03 : un dernier segment valide tronqué à moins de 8 octets est refusé sans aucune modification
    // (la branche de réparation `valid_len < MAGIC.len()` n'est jamais atteinte : `parse_segment` ne rend jamais `torn`).
    #[test]
    fn wal03_last_segment_truncated_below_magic_is_refused_untouched() {
        let f = fixture("wal03");
        for keep in [0usize, 3, 7] {
            let c = clone_dir(&f.dir.0, "wal03-run");
            let segs = list(&c.0, "wal-", ".log").unwrap();
            let last = c.0.join(segment_name(segs.last().unwrap().0));
            let full = fs::read(&last).unwrap();
            assert!(full.len() > 8);
            fs::write(&last, &full[..keep]).unwrap();
            let before = fs::read(&last).unwrap();
            let names_before: Vec<_> = list(&c.0, "wal-", ".log").unwrap();
            let r = recover_shard_with(&c.0, 0, cfg(), now_ms(), true, false);
            assert!(r.is_err(), "keep={keep} : la récupération doit être refusée");
            assert_eq!(fs::read(&last).unwrap(), before, "keep={keep} : octets inchangés");
            assert_eq!(list(&c.0, "wal-", ".log").unwrap(), names_before, "keep={keep} : aucun segment supprimé ni créé");
            println!("WAL03 keep={keep} refus={:?}", r.err().map(|e| format!("{e:?}")));
        }
    }
}
