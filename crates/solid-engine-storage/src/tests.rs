use super::*;
use solid_engine_core::config::Config;
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_snapshot::format::{name as snapshot_name, MAGIC as SNAPSHOT_MAGIC};
#[cfg(feature = "snapshot-fault-injection")]
use solid_snapshot::publication::set_local_snapshot_fail_at;
#[cfg(feature = "snapshot-fault-injection")]
use solid_wal::fault::set_rotation_fail_at;
use solid_wal::record::HEADER_LEN as RECORD_HEADER_LEN;
use solid_wal::rotation::{WAL_OVERSIZE_BATCHES, WAL_ROTATIONS_SNAPSHOT};
use solid_wal::segment::{list_numbered as list, name as segment_name, MAGIC as SEGMENT_MAGIC};
use std::path::PathBuf;

/// C2.1: `recover_shard` returns a non-operational state; these format tests exercise worker transitions on a
/// rebuilt shard: explicit transition to incarnation 1 (without a file, outside the engine).
fn recover_shard(
    dir: &Path,
    id: u16,
    cfg: Arc<Config>,
) -> std::result::Result<(Shard, Wal), StorageError> {
    let (mut shard, wal) = super::recover_shard(dir, id, cfg)?;
    shard.set_incarnation(1);
    Ok((shard, wal))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "solid-engine-{tag}-{}-{}",
            std::process::id(),
            now_ms()
        ));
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
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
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
    records.push(Record::Retry {
        job_id: 9,
        at: 1,
        scheduled_at: 2,
    });
    records.push(Record::Extend {
        job_id: 9,
        lease_deadline: 3,
    });
    records.push(Record::Dead { job_id: 9, at: 4 });
    records.push(Record::Cancel { job_id: 9, at: 5 });
    let before = fs::metadata(segment_path(&t.0)).unwrap().len();
    wal.append(&records).unwrap();
    wal.sync().unwrap();
    let after = fs::metadata(segment_path(&t.0)).unwrap().len();
    assert_eq!(
        after - before,
        records.iter().map(|r| r.wire_len()).sum::<u64>()
    );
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
    drop((shard, wal)); // crash: nothing else is written

    // Repeated restarts: the state stays stable.
    for _ in 0..3 {
        let (mut shard, _wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        let stats = shard.stats(Some(1), now_ms());
        assert_eq!((stats.ready, stats.claimed, stats.completed), (2, 0, 1));
        assert_eq!(
            shard.get(done.job_id, now_ms()).unwrap().state,
            JobState::Completed
        );
    }

    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    // The old worker can no longer acknowledge; the new reservation has a higher token.
    assert_eq!(
        shard.ack(reservation(&old), now_ms()).unwrap_err().code,
        ErrorCode::StaleReservation
    );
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

type WalMutation = fn(&mut Vec<u8>);

/// Q-C10 option A: any doubtful tail is refused and the WAL stays byte-for-byte intact.
#[test]
fn doubtful_tail_is_refused_and_bytes_are_preserved() {
    let mutations: [(&str, WalMutation); 4] = [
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
        assert!(
            matches!(recover_shard(&t.0, 0, cfg()), Err(StorageError::Corrupt(_))),
            "{name}"
        );
        assert_eq!(fs::read(&seg).unwrap(), data, "{name}: octets modifiés");
    }
}

/// Journal of 12 pushes of 1,500 bytes, and its length once each of them is complete.
fn journal_of_large_pushes(t: &TempDir) -> (Vec<u8>, Vec<u64>) {
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    let complete = (1..=12)
        .map(|id| {
            let payload = vec![id as u8; 1500];
            shard
                .push(
                    PushRequest {
                        payload,
                        ..push(id)
                    },
                    now_ms(),
                )
                .unwrap();
            persist(&mut shard, &mut wal);
            fs::metadata(segment_path(&t.0)).unwrap().len()
        })
        .collect();
    (fs::read(segment_path(&t.0)).unwrap(), complete)
}

/// Bytes removed from a journal and kept beside it, in a file whose name does not begin like the one of a segment.
fn kept_bytes(t: &TempDir) -> Vec<Vec<u8>> {
    let entries = fs::read_dir(&t.0).unwrap().map(|e| e.unwrap());
    let kept = entries.filter(|e| e.file_name().to_string_lossy().starts_with("cut-wal-"));
    kept.map(|e| fs::read(e.path()).unwrap()).collect()
}

/// A signal ends a `write` between two pages: the unfinished record is removed, its bytes are kept, and everything that was complete
/// is there at each following start.
#[test]
fn a_record_cut_by_a_signal_is_removed_and_kept() {
    let t = TempDir::new("cut");
    let (data, complete) = journal_of_large_pushes(&t);
    let mut cuts = 0;
    for end in (4096..data.len()).step_by(4096) {
        fs::write(segment_path(&t.0), &data[..end]).unwrap();
        let jobs = complete.iter().filter(|len| **len <= end as u64).count();
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        assert_eq!(shard.stats(Some(1), now_ms()).ready, jobs as u64);
        let left = &data[complete[jobs - 1] as usize..end];
        assert!(kept_bytes(&t).iter().any(|kept| kept == left), "{end}");
        shard.push(push(100), now_ms()).unwrap();
        persist(&mut shard, &mut wal);
        drop((shard, wal));

        let files = kept_bytes(&t).len();
        let (mut shard, _wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        assert_eq!(shard.stats(Some(1), now_ms()).ready, jobs as u64 + 1);
        assert_eq!(kept_bytes(&t).len(), files, "{end}: nothing left to remove");
        cuts += 1;
    }
    assert_eq!(cuts, 4);
}

/// The same bytes stay refused, and untouched, wherever they cannot be the last record of the whole history.
#[test]
fn a_cut_record_elsewhere_than_at_the_end_of_the_history_is_refused() {
    let journal = TempDir::new("cut-journal");
    let (data, complete) = journal_of_large_pushes(&journal);
    let next = complete.iter().filter(|len| **len <= 8192).count() as u64 + 1;
    let refused = |t: &TempDir, segment: PathBuf, what: &str| {
        let before = fs::read(&segment).unwrap();
        assert!(
            matches!(recover_shard(&t.0, 0, cfg()), Err(StorageError::Corrupt(_))),
            "{what}"
        );
        assert_eq!(fs::read(&segment).unwrap(), before, "{what}");
        assert!(kept_bytes(t).is_empty(), "{what}");
    };

    // Followed by another segment.
    let t = TempDir::new("cut-middle");
    let first = t.0.join(segment_name(1));
    fs::write(&first, &data[..8192]).unwrap();
    solid_wal::segment::create(&t.0, next, None).unwrap();
    refused(&t, first, "segment suivi d'un autre");

    // Already covered by the snapshot.
    let t = TempDir::new("cut-covered");
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    for id in 1..=12 {
        shard.push(push(id), now_ms()).unwrap();
    }
    persist(&mut shard, &mut wal);
    wal.snapshot(&shard.encode_snapshot()).unwrap();
    drop((shard, wal));
    for (_, path) in list(&t.0, "wal-", ".log").unwrap() {
        fs::remove_file(path).unwrap();
    }
    let segment = t.0.join(segment_name(1));
    fs::write(&segment, &data[..8192]).unwrap();
    refused(&t, segment, "enregistrement couvert par le snapshot");

    // After a gap: records 4 to 9 are missing.
    let t = TempDir::new("cut-gap");
    fs::write(t.0.join(segment_name(1)), &data[..complete[2] as usize]).unwrap();
    let file = solid_wal::segment::create(&t.0, 10, None).unwrap();
    let mut writer = solid_wal::Writer::new(&t.0, 0, file, 10, SEGMENT_MAGIC.len() as u64, 10);
    let mut batch = writer.batch().unwrap();
    batch.push(solid_engine_core::record::RECORD_VERSION, 1, 10, &[0; 9000]);
    batch.commit().unwrap();
    let segment = t.0.join(segment_name(10));
    let bytes = fs::read(&segment).unwrap();
    fs::write(&segment, &bytes[..4096]).unwrap();
    refused(&t, segment, "trou avant l'enregistrement");
}

/// The name of the last segment tells which record comes next, even when it is still empty.
#[test]
fn missing_records_before_an_empty_segment_are_an_explicit_error() {
    let t = TempDir::new("gap-empty");
    let (_, complete) = journal_of_large_pushes(&t);
    let next = complete.len() as u64 + 1;
    let empty = |first| solid_wal::segment::create(&t.0, first, None).unwrap();
    // State left by a crash just after a rotation: nothing is missing.
    empty(next);
    let (mut shard, wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(shard.stats(Some(1), now_ms()).ready, complete.len() as u64);
    drop((shard, wal));
    // One record is missing.
    fs::remove_file(t.0.join(segment_name(next))).unwrap();
    empty(next + 1);
    let refusal = recover_shard(&t.0, 0, cfg()).err().unwrap().to_string();
    assert!(refusal.contains("sequence gap"), "{refusal}");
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
    data[SEGMENT_MAGIC.len() + RECORD_HEADER_LEN + 2] ^= 0xFF; // payload of the first record
    fs::write(&seg, data).unwrap();
    assert!(matches!(
        recover_shard(&t.0, 0, cfg()),
        Err(StorageError::Corrupt(_))
    ));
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
    // FIFO preserved across snapshot + WAL.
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
    assert!(matches!(
        recover_shard(&t.0, 0, cfg()),
        Err(StorageError::Corrupt(_))
    ));
}

fn copy_files(from: &Path, to: &Path) {
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_file() && e.file_name() != "LOCK" {
            fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

// An abrupt stop can occur between the steps of `Wal::snapshot`: snapshot publication, creation of the
// new segment, deletion of the old one. Each intermediate state must recover without loss or duplicate.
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

    // 1. snapshot published, old segment still present, new segment absent.
    // 2. snapshot published, old and new segments present.
    for (tag, keep_new) in [("published", false), ("rotated", true)] {
        let d = TempDir::new(tag);
        fs::copy(
            list(&t.0, "snap-", ".snap").unwrap().pop().unwrap().1,
            d.0.join(snapshot_name(snap_seq)),
        )
        .unwrap();
        fs::copy(&old_segment.1, d.0.join(segment_name(old_segment.0))).unwrap();
        let new_segment = list(&t.0, "wal-", ".log").unwrap().pop().unwrap();
        if keep_new {
            fs::copy(&new_segment.1, d.0.join(segment_name(new_segment.0))).unwrap();
        }
        let (mut shard, mut wal) = recover_shard(&d.0, 0, cfg()).unwrap();
        // The new segment contains the ACK posted after the snapshot.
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
    assert!(matches!(
        lock_data_dir(&t.0, 8),
        Err(StorageError::Corrupt(_))
    ));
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
    // Records written between the state encoding and the start of publication.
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

// --- E9-B6G: WAL rotation by threshold (experimental, disabled by default) ---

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
    list(dir, "wal-", ".log")
        .unwrap()
        .iter()
        .map(|(_, p)| fs::metadata(p).unwrap().len())
        .collect()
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
    assert_eq!(
        list(&t.0, "wal-", ".log").unwrap().len(),
        1,
        "aucune rotation sous le seuil"
    );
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
    assert!(
        segs.len() <= 3,
        "rétention bornée : {} segments",
        segs.len()
    );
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
    assert_eq!(
        sizes.len(),
        3,
        "{sizes:?}: petit lot, lot oversize seul, lot suivant"
    );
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
    assert_eq!(
        wal.active_segment_bytes(),
        big,
        "aucune troncature de données valides"
    );
    wal.set_rotation(500, 1000);
    assert!(wal.active_segment_bytes() > 1000);
    for id in 101..=104 {
        push_persist(&mut shard, &mut wal, id);
    }
    assert_eq!(
        list(&t.0, "wal-", ".log").unwrap().len(),
        2,
        "une seule rotation, pas de boucle"
    );
    let active_first = list(&t.0, "wal-", ".log").unwrap().pop().unwrap().0;
    snapshot_cycle(&mut shard, &mut wal);
    let segs = list(&t.0, "wal-", ".log").unwrap();
    assert_eq!(
        segs.len(),
        1,
        "l'ancien segment, couvert par le snapshot, est supprimé"
    );
    assert_eq!(
        segs[0].0, active_first,
        "le segment actif est conservé, sans rotation"
    );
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
    assert_eq!(
        list(&t.0, "wal-", ".log").unwrap().len(),
        1,
        "segments couverts supprimés, jamais l'actif"
    );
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
        assert_eq!(
            shard.stats(Some(1), now_ms()).ready as u128,
            acked,
            "point {at} : seuls les lots acquittés sont présents"
        );
        push_persist(&mut shard, &mut wal, 1000);
        drop((shard, wal));
        let (mut shard, _) = recover_shard(&t.0, 0, cfg()).unwrap();
        assert_eq!(
            shard.stats(Some(1), now_ms()).ready as u128,
            acked + 1,
            "point {at}"
        );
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
    assert!(
        lock_data_dir(&t.0, 1).is_err(),
        "le répertoire diagnostique ne doit jamais être réutilisé"
    );
}

#[cfg(feature = "diag-publish")]
mod diag_publish {
    use super::*;
    use solid_snapshot::publication::{
        set_thread_mode, DIAG_NO_CLEANUP, DIAG_SKIP_ALL, DIAG_SKIP_FILE_SYNC, DIAG_SKIP_SYNC,
    };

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
        for mode in [
            DIAG_NO_CLEANUP,
            DIAG_SKIP_FILE_SYNC,
            DIAG_SKIP_SYNC,
            DIAG_SKIP_ALL,
        ] {
            let (t, res) = run(mode, None, 150);
            res.unwrap();
            let segs = list(&t.0, "wal-", ".log").unwrap();
            assert!(
                segs.len() > 5,
                "mode {mode} : rotations attendues, {} segments",
                segs.len()
            );
            assert_eq!(
                segs[0].0, 1,
                "mode {mode} : le premier segment doit subsister"
            );
            let snaps = list(&t.0, "snap-", ".snap").unwrap();
            if mode == DIAG_SKIP_ALL {
                assert!(snaps.is_empty(), "mode C : aucun fichier snapshot");
                assert!(!fs::read_dir(&t.0).unwrap().any(|e| e
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "tmp")));
            } else {
                assert!(
                    snaps.len() <= 2,
                    "mode {mode} : seuls les anciens snapshots sont remplacés"
                );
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
        assert!(
            diag_prepare_dir(&t.0).is_err(),
            "répertoire non vide refusé"
        );
        assert!(lock_data_dir(&t.0, 1).is_err(), "ouverture normale refusée");
    }
}

// E9-H3 / C1: boundary tests for two snapshot generations. They do not modify the engine:
// the candidate retention rule (segment i deleted iff `first(i+1) <= old_seq+1`) is applied by
// the test on real segments, and the current policy (one generation) is characterized.
mod c1_boundary {
    use super::*;

    const TOTAL: u128 = 60;

    struct Fixture {
        dir: TempDir,
        s1: u64,
        s2: u64,
    }

    // Two snapshots published without `snapshot_finish`: no cleanup, all segments remain.
    // S1 is taken in the middle of a segment (which contains records on both sides of S1).
    fn fixture(tag: &str) -> Fixture {
        let t = TempDir::new(tag);
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(600, 900);
        let mut s1 = 0;
        let mut s2 = 0;
        for id in 1..=TOTAL {
            push_persist(&mut shard, &mut wal, id);
            if s1 == 0
                && list(&t.0, "wal-", ".log").unwrap().len() >= 3
                && wal.active_segment_bytes() > 100
            {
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
        segs.windows(2).any(|p| p[0].0 <= seq && seq + 1 < p[1].0)
            || segs.last().is_some_and(|l| l.0 <= seq)
    }

    // Deletable segments to keep the chain from `oldest`: first(i+1) <= oldest+1.
    fn removable(dir: &Path, oldest: u64) -> Vec<PathBuf> {
        let segs = list(dir, "wal-", ".log").unwrap();
        segs.windows(2)
            .filter(|p| p[1].0 <= oldest + 1)
            .map(|p| p[0].1.clone())
            .collect()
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
        assert!(
            straddles(&f.dir.0, f.s1),
            "un segment doit chevaucher la frontière de S1"
        );
        let d = clone_dir(&f.dir.0, "c1-gens-run");
        let del = removable(&d.0, f.s1);
        assert!(
            !del.is_empty(),
            "la règle doit supprimer des segments anciens"
        );
        for p in &del {
            fs::remove_file(p).unwrap();
        }
        assert_eq!(
            ready_after_recovery(&clone_dir(&d.0, "c1-a").0).unwrap(),
            TOTAL as u64
        );
        // Recent generation corrupted: fall back to S1 and replay to the end of the WAL.
        let c = clone_dir(&d.0, "c1-b");
        let mut data = fs::read(c.0.join(snapshot_name(f.s2))).unwrap();
        let mid = data.len() / 2;
        data[mid] ^= 0xFF;
        fs::write(c.0.join(snapshot_name(f.s2)), data).unwrap();
        assert_eq!(ready_after_recovery(&c.0).unwrap(), TOTAL as u64);
        // Recent generation absent (name visible but directory entry lost): same result.
        let c = clone_dir(&d.0, "c1-c");
        fs::remove_file(c.0.join(snapshot_name(f.s2))).unwrap();
        assert_eq!(ready_after_recovery(&c.0).unwrap(), TOTAL as u64);
        // Counter-test: additionally deleting the segment that overlaps S1 breaks the chain.
        let c = clone_dir(&d.0, "c1-d");
        fs::remove_file(c.0.join(snapshot_name(f.s2))).unwrap();
        let straddling = list(&c.0, "wal-", ".log")
            .unwrap()
            .into_iter()
            .rev()
            .find(|(first, _)| *first <= f.s1)
            .unwrap();
        fs::remove_file(straddling.1).unwrap();
        assert!(
            ready_after_recovery(&c.0).is_err(),
            "sans le segment chevauchant, S1 n'est plus récupérable"
        );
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
                assert_eq!(
                    ready_after_recovery(&d.0).unwrap(),
                    TOTAL as u64,
                    "oldest={oldest} préfixe={k}"
                );
            }
        }
    }

    // Characterizes the current policy: a single generation, hence no fallback if it is altered.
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
        assert!(matches!(
            recover_shard(&t.0, 0, cfg()),
            Err(StorageError::Corrupt(_))
        ));
    }

    // No cleanup before snapshot_finish: a published snapshot never confirmed durable leaves everything in place.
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
        // The snapshot name is not durable: without it, the full WAL suffices.
        fs::remove_file(t.0.join(snapshot_name(job.seq))).unwrap();
        drop((shard, wal));
        assert_eq!(ready_after_recovery(&t.0).unwrap(), TOTAL as u64);
    }

    // Failure at each publication boundary: the previous state stays recoverable, nothing is deleted.
    // Boundary 4 (after rename, before sync_dir) models a sync_dir failure: name visible, not durable.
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
            assert_eq!(
                list(&t.0, "wal-", ".log").unwrap(),
                segs_before,
                "frontière {at} : aucun segment supprimé"
            );
            let visible = list(&t.0, "snap-", ".snap").unwrap();
            assert_eq!(
                visible.len(),
                snap_before.len() + usize::from(at == 4),
                "frontière {at}"
            );
            drop((shard, wal));
            assert_eq!(
                ready_after_recovery(&clone_dir(&t.0, "c1-pf-a").0).unwrap(),
                TOTAL as u64,
                "frontière {at}"
            );
            if at == 4 {
                let c = clone_dir(&t.0, "c1-pf-b");
                fs::remove_file(c.0.join(snapshot_name(job.seq))).unwrap();
                assert_eq!(
                    ready_after_recovery(&c.0).unwrap(),
                    TOTAL as u64,
                    "frontière 4, nom perdu"
                );
            }
        }
    }

    // F1: `sync_dir` failure (boundary 9): last_durable_seq unchanged, no deletion, exact recovery,
    // with or without the snapshot name visible.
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
        // The worker does not call snapshot_finish after a publish failure.
        assert_eq!(wal.durable_snapshot_seq(), durable);
        assert_eq!(
            list(&t.0, "wal-", ".log").unwrap(),
            segs,
            "aucune suppression fondée sur le nouveau snapshot"
        );
        assert!(
            t.0.join(snapshot_name(durable)).exists(),
            "ancien snapshot conservé"
        );
        assert!(
            t.0.join(snapshot_name(job.seq)).exists(),
            "nom visible mais non confirmé"
        );
        drop((shard, wal));
        assert_eq!(
            ready_after_recovery(&clone_dir(&t.0, "c1-f1-a").0).unwrap(),
            TOTAL as u64
        );
        let c = clone_dir(&t.0, "c1-f1-b");
        fs::remove_file(c.0.join(snapshot_name(job.seq))).unwrap();
        assert_eq!(ready_after_recovery(&c.0).unwrap(), TOTAL as u64);
    }

    // F2: deletion failure before/after a first successful deletion, at each possible rank.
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
            let removals = removable(&t.0, job.seq).len() as u32 + 1; // covered segments + old snapshot
            assert!(removals >= 3, "fixture : {removals} suppressions possibles");
            if nth > removals {
                continue;
            }
            set_remove_fail_nth(nth);
            assert!(
                wal.snapshot_finish(job.seq).is_err(),
                "nth={nth} : l'erreur remonte"
            );
            set_remove_fail_nth(0);
            assert!(
                t.0.join(snapshot_name(job.seq)).exists(),
                "nth={nth} : snapshot durable conservé"
            );
            assert_eq!(
                ready_after_recovery(&clone_dir(&t.0, "c1-f2-a").0).unwrap(),
                total,
                "nth={nth} : état intermédiaire"
            );
            // Cleanup retryable at the next snapshot.
            push_persist(&mut shard, &mut wal, 1000);
            snapshot_cycle(&mut shard, &mut wal);
            assert_eq!(
                list(&t.0, "snap-", ".snap").unwrap().len(),
                1,
                "nth={nth} : nettoyage rattrapé"
            );
            drop((shard, wal));
            assert_eq!(ready_after_recovery(&t.0).unwrap(), total + 1, "nth={nth}");
        }
    }

    // Full cycles with 2 generations: exactly 2 snapshots, never a segment needed by the oldest generation
    // deleted; corruption of the most recent after cleanup: fall back to the older one.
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
                assert_eq!(
                    ready_after_recovery(&clone_dir(&t.0, "c1-impl-a").0).unwrap(),
                    id as u64
                );
            }
        }
        drop((shard, wal));
        let snaps = list(&t.0, "snap-", ".snap").unwrap();
        assert_eq!(snaps.len(), 2);
        let mut data = fs::read(&snaps[1].1).unwrap();
        let mid = data.len() / 2;
        data[mid] ^= 0xFF;
        fs::write(&snaps[1].1, data).unwrap();
        assert_eq!(
            ready_after_recovery(&clone_dir(&t.0, "c1-impl-b").0).unwrap(),
            120
        );
        // The segment containing the boundary of the old generation is kept.
        let oldest = snaps[0].0;
        let first_needed = list(&t.0, "wal-", ".log").unwrap()[0].0;
        assert!(first_needed <= oldest + 1, "chaîne WAL depuis la génération ancienne : premier segment {first_needed}, S1={oldest}");
    }

    // Same scenario with the default generation: historical behavior unchanged (a single snapshot).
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

    // A published but unconfirmed snapshot (seq > durable snapshot) is never deleted nor does it trigger cleanup.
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
        // A late cleanup for an older generation does not touch the unconfirmed snapshot.
        let confirmed = wal.durable_snapshot_seq();
        wal.snapshot_finish(confirmed).ok();
        assert!(t.0.join(snapshot_name(unconfirmed)).exists());
    }

    // F2 rank matrix for 1 or 2 generations: nth is increased until success; each rank < success is reached.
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
                // Recoverable intermediate state after each rank (crash after nth-1 deletions).
                assert_eq!(
                    ready_after_recovery(&clone_dir(&t.0, "c1-f2all-r").0).unwrap(),
                    total,
                    "gens={gens} nth={nth}"
                );
                assert!(t.0.join(snapshot_name(job.seq)).exists());
                if r.is_ok() {
                    break;
                }
                nth += 1;
                assert!(nth < 50);
            }
            assert!(
                nth >= 3,
                "gens={gens} : au moins deux rangs d'échec atteints (nth={nth})"
            );
            let snaps = list(&t.0, "snap-", ".snap").unwrap();
            assert_eq!(snaps.len(), gens as usize);
            // Variant: corruption of the recent snapshot after full cleanup (2 generations).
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

// C1-S1: snapshot selection at recovery after an unconfirmed publication (`sync_dir` failure).
// The current selection takes the most recent visible snapshot whose CRC is valid; confirmed durability
// is not persisted. These tests characterize the real behavior. The expected state comes from the pushed ids
// (model independent of the chosen snapshot), not from re-reading the engine.
#[cfg(feature = "snapshot-fault-injection")]
mod c1_selection {
    use super::*;
    use crate::recovery::{parse_segment, recover_shard_with, Entry, TEST_RETAIN};
    use solid_snapshot::reader::read as read_snapshot;
    use solid_wal::checksum::CRC_LEN;
    use solid_wal::reader::walk_segment_bounds;
    use std::time::Instant;

    struct Outcome {
        selected: u64,
        ready: u64,
        exact: bool,
    }

    fn candidates(dir: &Path) -> (Vec<u64>, Vec<u64>) {
        let s = list(dir, "snap-", ".snap")
            .unwrap()
            .into_iter()
            .map(|x| x.0)
            .collect();
        let w = list(dir, "wal-", ".log")
            .unwrap()
            .into_iter()
            .map(|x| x.0)
            .collect();
        (s, w)
    }

    // Recovers the directory and reports the chosen generation; `total` = ids 1..=total expected Ready.
    fn recover_report(
        tag: &str,
        dir: &Path,
        total: u128,
    ) -> std::result::Result<Outcome, StorageError> {
        let (snaps, segs) = candidates(dir);
        let r = recover_shard(dir, 0, cfg());
        match &r {
            Ok((_, wal)) => println!(
                "C1S {tag}: snapshots={snaps:?} wal_first={segs:?} sélectionné={}",
                wal.durable_snapshot_seq()
            ),
            Err(e) => {
                println!("C1S {tag}: snapshots={snaps:?} wal_first={segs:?} échec explicite: {e:?}")
            }
        }
        let (mut shard, wal) = r?;
        let now = now_ms();
        let exact =
            (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok(Outcome {
            selected: wal.durable_snapshot_seq(),
            ready: shard.stats(Some(1), now).ready,
            exact,
        })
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

    // S1 (20) and S2 (40) durable with 2-generation cleanup; 20 more records, then S3 (60) renamed but `sync_dir`
    // failing; 10 tail records acknowledged afterwards. The WAL stays kept up to the last record.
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
        assert_eq!(
            wal.durable_snapshot_seq(),
            seqs[1],
            "S3 non confirmé : last_durable inchangé"
        );
        drop((shard, wal));
        Fx {
            dir: t,
            s1: seqs[0],
            s2: seqs[1],
            s3: job.seq,
            total: 70,
        }
    }

    // Segments entirely older than `oldest`: the WAL needed by generation `oldest` is kept.
    fn removable(dir: &Path, oldest: u64) -> Vec<PathBuf> {
        let segs = list(dir, "wal-", ".log").unwrap();
        segs.windows(2)
            .filter(|p| p[1].0 <= oldest + 1)
            .map(|p| p[0].1.clone())
            .collect()
    }

    #[test]
    fn t1_t2_visible_or_absent_unconfirmed_snapshot_recovers_exactly() {
        let f = fixture("c1s-t12");
        assert!(f.s1 < f.s2 && f.s2 < f.s3);
        let o = recover_report(
            "T1 S3 présent, CRC valide, WAL complet",
            &clone_dir(&f.dir.0, "c1s-t1").0,
            f.total,
        )
        .unwrap();
        assert!(o.exact && o.ready == f.total as u64);
        assert_eq!(
            o.selected, f.s3,
            "T1 : le snapshot visible valide est sélectionné (la confirmation n'est pas persistée)"
        );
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
        // S3 valid: the S3 + WAL chain suffices, even if the WAL specific to S2 (and S1) is incomplete.
        let c = clone_dir(&f.dir.0, "c1s-t4a");
        let del = removable(&c.0, f.s3);
        assert!(
            !del.is_empty(),
            "fixture : des segments antérieurs à S3 doivent exister"
        );
        for p in &del {
            fs::remove_file(p).unwrap();
        }
        let o =
            recover_report("T4a S3 valide, WAL antérieur à S3 supprimé", &c.0, f.total).unwrap();
        assert!(o.exact && o.ready == f.total as u64);
        assert_eq!(o.selected, f.s3);
        // S3 invalid and S2's WAL incomplete: no complete chain, explicit failure (never a partial state).
        let c = clone_dir(&f.dir.0, "c1s-t4b");
        for p in removable(&c.0, f.s3) {
            fs::remove_file(p).unwrap();
        }
        let p = c.0.join(snapshot_name(f.s3));
        let mut data = fs::read(&p).unwrap();
        let n = data.len();
        data[n - 1] ^= 0xFF;
        fs::write(&p, data).unwrap();
        let e = recover_report("T4b S3 invalide, WAL de S2 incomplet", &c.0, f.total)
            .err()
            .expect("échec explicite attendu");
        assert!(
            matches!(&e, StorageError::Corrupt(m) if m.contains("sequence gap") || m.contains("WAL starts at sequence")),
            "{e:?}"
        );
        // S3 absent, same incomplete WAL: same verdict.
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
            assert_eq!(
                wal.durable_snapshot_seq(),
                f.s3,
                "au redémarrage S3 visible est la base"
            );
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
            assert!(
                segs[0] <= oldest + 1,
                "T5 gens={gens} : le WAL doit couvrir la plus ancienne génération conservée"
            );
            let o = recover_report(
                &format!("T5 gens={gens} nominal"),
                &clone_dir(&d.0, "c1s-t5a").0,
                90,
            )
            .unwrap();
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
            assert!(
                snaps0.iter().all(|x| s.contains(x)),
                "T6 cycle {cycle}: snapshot supprimé"
            );
            assert!(
                wal0.iter().all(|x| w.contains(x)),
                "T6 cycle {cycle}: segment supprimé"
            );
            assert_eq!(
                s.len(),
                snaps0.len() + cycle,
                "un snapshot non confirmé de plus par redémarrage"
            );
        }
        let o = recover_report("T6 final nominal", &clone_dir(&d.0, "c1s-t6a").0, total).unwrap();
        assert!(o.exact && o.ready == total as u64);
        // Successive loss of the unconfirmed entries, from the most recent to the oldest, down to S2.
        let (all, _) = candidates(&d.0);
        for k in 1..=3 {
            let c = clone_dir(&d.0, "c1s-t6b");
            for s in all.iter().rev().take(k) {
                fs::remove_file(c.0.join(snapshot_name(*s))).unwrap();
            }
            let o = recover_report(
                &format!("T6 {k} snapshot(s) non confirmé(s) perdu(s)"),
                &c.0,
                total,
            )
            .unwrap();
            assert!(o.exact && o.ready == total as u64);
            assert_eq!(o.selected, all[all.len() - 1 - k]);
        }
        // Durable publication afterwards: ordered cleanup, exact recovery.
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

    // Builds a valid snapshot (CRC recomputed) with the given `seq` header and body.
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

    // S2 – case A: a WAL anomaly after S2 is also an anomaly after S1 (linear journal per shard):
    // both generations fail identically, no fallback can help.
    #[test]
    fn s2_a_wal_anomaly_after_s2_is_shared_by_s1_chain() {
        let f = fixture("c1s2-a");
        let segs = list(&f.dir.0, "wal-", ".log").unwrap();
        let mid = segs.iter().find(|x| x.0 > f.s2).unwrap().1.clone();
        for (what, sel) in [
            ("S3 présent", 0),
            ("S3 absent (S2 sélectionné)", 1),
            ("S2+S3 absents (S1 sélectionné)", 2),
        ] {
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
                // Segment older than S3 deleted: S3 + WAL suffices (T4a); any other case breaks the chain.
                if sel == 0 && kind == "segment supprimé" {
                    let o = r.unwrap();
                    assert!(o.exact && o.selected == f.s3);
                } else {
                    assert!(r.is_err(), "{kind} / {what} : une chaîne incomplète doit échouer, pas être reconstruite");
                }
            }
        }
    }

    // S2 – case B1: S2 valid (CRC recomputed) but body not decodable. No fallback to S1 (explicit failure);
    // the S1 + WAL chain, for its part, is exact as soon as S2 is discarded.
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

    // S2 – case B2: S2 valid, with a consistent header but containing S1's state (hypothetical software defect).
    // The CRC detects nothing; we characterize whether recovery is silently wrong.
    #[test]
    fn s2_b2_stale_body_under_s2_header_is_characterized() {
        let f = fixture("c1s2-b2");
        let c = clone_dir(&f.dir.0, "c1s2-b2c");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        let stale = snap_body(&c.0, f.s1);
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &stale);
        match recover_report("S2-B2 S2 d'en-tête cohérent, corps de S1", &c.0, f.total) {
            Ok(o) => println!(
                "C1S S2-B2 récupération acceptée: exact={} ready={} (attendu {})",
                o.exact, o.ready, f.total
            ),
            Err(e) => println!("C1S S2-B2 échec explicite: {e:?}"),
        }
    }

    // S4-A: fallback after decode failure (recover_shard_with, decode_fallback=true).
    fn recover_fb(
        tag: &str,
        dir: &Path,
        fallback: bool,
        total: u128,
    ) -> std::result::Result<Outcome, StorageError> {
        let (snaps, segs) = candidates(dir);
        let r = recover_shard_with(dir, 0, cfg(), now_ms(), fallback, false);
        match &r {
            Ok((_, wal)) => println!("C1S {tag}: fallback={fallback} snapshots={snaps:?} wal_first={segs:?} sélectionné={}", wal.durable_snapshot_seq()),
            Err(e) => println!("C1S {tag}: fallback={fallback} snapshots={snaps:?} wal_first={segs:?} échec: {e:?}"),
        }
        let (mut shard, wal) = r?;
        let now = now_ms();
        let exact =
            (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok(Outcome {
            selected: wal.durable_snapshot_seq(),
            ready: shard.stats(Some(1), now).ready,
            exact,
        })
    }

    #[test]
    fn s4a_decode_failure_falls_back_to_previous_generation_only_when_enabled() {
        let f = fixture("c1s4a");
        // S3 and S2 undecodable (valid CRC): fallback down to S1, complete WAL chain from 21.
        let c = clone_dir(&f.dir.0, "c1s4a-c");
        craft_snapshot(&c.0.join(snapshot_name(f.s3)), f.s3, &[0xAB; 64]);
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &[0xCD; 64]);
        assert!(recover_fb(
            "S4A défaut (désactivé)",
            &clone_dir(&c.0, "c1s4a-d").0,
            false,
            f.total
        )
        .is_err());
        let o = recover_fb(
            "S4A repli S3,S2 indécodables -> S1",
            &clone_dir(&c.0, "c1s4a-e").0,
            true,
            f.total,
        )
        .unwrap();
        assert!(o.exact && o.ready == f.total as u64 && o.selected == f.s1);
        // S2 alone undecodable, S3 deleted: fallback to S1.
        let c = clone_dir(&f.dir.0, "c1s4a-f");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &[0xAB; 64]);
        let o = recover_fb("S4A repli S2 indécodable -> S1", &c.0, true, f.total).unwrap();
        assert!(o.exact && o.selected == f.s1);
        // Valid snapshots: the enabled fallback changes nothing.
        let o = recover_fb(
            "S4A repli activé, S3 valide",
            &clone_dir(&f.dir.0, "c1s4a-g").0,
            true,
            f.total,
        )
        .unwrap();
        assert!(o.exact && o.selected == f.s3);
    }

    #[test]
    fn s4a_fallback_never_hides_an_incomplete_chain_or_io_errors() {
        let f = fixture("c1s4a-neg");
        // Fallback generation without a complete WAL chain: explicit failure with the discarded snapshot's diagnostic.
        let c = clone_dir(&f.dir.0, "c1s4a-n1");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        craft_snapshot(&c.0.join(snapshot_name(f.s2)), f.s2, &[0xAB; 64]);
        let first = list(&c.0, "wal-", ".log").unwrap()[0].1.clone();
        fs::remove_file(first).unwrap();
        let e = recover_fb("S4A repli sans chaîne WAL de S1", &c.0, true, f.total)
            .err()
            .expect("échec attendu");
        let m = format!("{e:?}");
        assert!(
            (m.contains("WAL starts at sequence") || m.contains("sequence gap"))
                && m.contains("snapshot state"),
            "{m}"
        );
        // All generations undecodable and partial WAL: failure with both diagnostics.
        let c = clone_dir(&f.dir.0, "c1s4a-n2");
        for s in [f.s1, f.s2, f.s3] {
            craft_snapshot(&c.0.join(snapshot_name(s)), s, &[0xEE; 64]);
        }
        fs::remove_file(list(&c.0, "wal-", ".log").unwrap()[0].1.clone()).unwrap();
        let m = format!(
            "{:?}",
            recover_fb("S4A toutes générations indécodables", &c.0, true, f.total)
                .err()
                .expect("échec")
        );
        assert_eq!(m.matches("snapshot state").count(), 3, "{m}");
        // I/O error (the "snapshot" is a directory): no fallback.
        let c = clone_dir(&f.dir.0, "c1s4a-n3");
        let p = c.0.join(snapshot_name(f.s3));
        fs::remove_file(&p).unwrap();
        fs::create_dir(&p).unwrap();
        let e = recover_fb("S4A erreur I/O sans repli", &c.0, true, f.total)
            .err()
            .expect("échec");
        assert!(matches!(e, StorageError::Io(_)), "{e:?}");
    }

    // ---- S4-B1: characterization of the WAL segment walk (no engine modification) ----

    // (starting seq of the name, seq of the 1st record, seq of the last record, count, offsets (seq, offset)).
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
                SegInfo {
                    path,
                    name_first,
                    first_rec: offsets[0].0,
                    last_rec: offsets.last().unwrap().0,
                    offsets,
                }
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
            // Available metadata: the name gives the lower bound; the upper bound = successor - 1 (except for the last segment).
            assert_eq!(
                i.name_first, i.first_rec,
                "le nom du segment reflète le premier record (écrit à la rotation)"
            );
            if let Some(n) = succ {
                assert_eq!(i.last_rec + 1, n, "continuité entre segments");
            }
        }
        // The last segment has no external upper bound; the header has only the magic (8 bytes), without bounds.
        assert_eq!(SEGMENT_MAGIC.len(), 8);
        assert!(
            infos.iter().any(|i| class(i, f.s3) == "chevauchant"),
            "la fixture doit contenir un segment chevauchant"
        );
    }

    // Recovery attempt and diagnostic; `Ok(selected)` or `Err(message)`.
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
        let by = |c: &str| {
            infos
                .iter()
                .filter(|i| class(i, f.s3) == c)
                .collect::<Vec<_>>()
        };
        let (ant, chev, post) = (by("antérieur"), by("chevauchant"), by("postérieur"));
        let name = |i: &SegInfo| i.path.file_name().unwrap().to_owned();
        let off_of = |i: &SegInfo, pred: &dyn Fn(u64) -> bool| {
            i.offsets.iter().find(|o| pred(o.0)).unwrap().1
        };

        // B1: corruption of an entirely older segment (a record in the middle).
        for i in &ant {
            let c = clone_dir(&f.dir.0, "c1s4b-b1");
            flip(&c.0.join(name(i)), i.offsets[i.offsets.len() / 2].1 + 12);
            let r = try_recover(
                &format!("B1 segment antérieur {} corrompu", i.name_first),
                &c.0,
                f.total,
            );
            println!(
                "C1S S4B B1 actuel={:?} | après évolution attendu: exact depuis S3",
                r.as_ref().map(|x| x.1)
            );
            assert!(
                r.is_err(),
                "comportement actuel : le segment antérieur est parsé strictement"
            );
        }
        // B5: several older segments corrupted.
        let c = clone_dir(&f.dir.0, "c1s4b-b5");
        for i in &ant {
            flip(&c.0.join(name(i)), i.offsets[0].1 + 12);
        }
        assert!(try_recover("B5 tous les segments antérieurs corrompus", &c.0, f.total).is_err());

        // B2a: record of the overlapping segment located BEFORE the boundary (seq <= S3); B2b: AFTER the boundary (seq > S3).
        let ch = chev[0];
        let c = clone_dir(&f.dir.0, "c1s4b-b2a");
        flip(&c.0.join(name(ch)), off_of(ch, &|s| s <= f.s3) + 12);
        let ra = try_recover("B2a chevauchant, record <= S3 corrompu", &c.0, f.total);
        let c = clone_dir(&f.dir.0, "c1s4b-b2b");
        flip(&c.0.join(name(ch)), off_of(ch, &|s| s > f.s3) + 12);
        let rb = try_recover("B2b chevauchant, record > S3 corrompu", &c.0, f.total);
        println!("C1S S4B B2a actuel_err={} (attendu après évolution: ambigu, échec recommandé) | B2b actuel_err={} (échec obligatoire)", ra.is_err(), rb.is_err());
        assert!(ra.is_err() && rb.is_err());

        // B3: S3 invalid (fallback S2) + corrupted old segment: S2 also requires the WAL ≥ 41.
        let c = clone_dir(&f.dir.0, "c1s4b-b3");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        flip(&c.0.join(name(ant[0])), ant[0].offsets[0].1 + 12);
        let r3 = try_recover(
            "B3 S3 absent et segment 21 corrompu (S2 n'en dépend pas)",
            &c.0,
            f.total,
        );
        println!("C1S S4B B3 actuel_err={} (après évolution : exact depuis S2 car 21..32 antérieurs à S2)", r3.is_err());
        let c = clone_dir(&f.dir.0, "c1s4b-b3b");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        let needed = infos
            .iter()
            .find(|i| i.first_rec <= f.s2 + 1 && i.last_rec > f.s2)
            .unwrap();
        flip(
            &c.0.join(name(needed)),
            needed.offsets.iter().find(|o| o.0 > f.s2).unwrap().1 + 12,
        );
        assert!(try_recover(
            "B3b S3 absent, record nécessaire à S2 corrompu",
            &c.0,
            f.total
        )
        .is_err());

        // B4: missing segment after S3 -> discontinuity; missing last segment -> undetectable tail loss.
        let c = clone_dir(&f.dir.0, "c1s4b-b4");
        fs::remove_file(c.0.join(name(chev[0]))).unwrap();
        assert!(try_recover("B4 segment chevauchant manquant", &c.0, f.total).is_err());
        let c = clone_dir(&f.dir.0, "c1s4b-b4b");
        fs::remove_file(c.0.join(name(post.last().unwrap()))).unwrap();
        let rt = try_recover(
            "B4b dernier segment manquant (perte de queue)",
            &c.0,
            f.total,
        );
        println!("C1S S4B B4b récupération={:?} : une suppression de la queue du WAL n'est PAS détectable (hors modèle de pannes)", rt.as_ref().map(|x| x.1));
        assert!(matches!(rt, Ok((_, false))) || rt.is_err());

        // B6: S3 absent, S2 selected; segment 32 (covers <= S2) corrupted: still parsed today.
        let c = clone_dir(&f.dir.0, "c1s4b-b6");
        fs::remove_file(c.0.join(snapshot_name(f.s3))).unwrap();
        let seg32 = infos.iter().find(|i| i.last_rec <= f.s2).unwrap();
        flip(&c.0.join(name(seg32)), seg32.offsets[0].1 + 12);
        println!(
            "C1S S4B B6 actuel_err={}",
            try_recover(
                "B6 S2 sélectionné, segment antérieur à S2 corrompu",
                &c.0,
                f.total
            )
            .is_err()
        );
    }

    // A segment's name is not checked against its first record: only the order of names and the continuity of the seq
    // values read matter. A bound derived from the name alone must therefore be cross-checked with the content (first record).
    #[test]
    fn s4b1_segment_name_is_not_verified_against_content() {
        let f = fixture("c1s4b-name");
        let infos = seg_infos(&f.dir.0);
        let last = infos.last().unwrap();
        let c = clone_dir(&f.dir.0, "c1s4b-name-c");
        fs::rename(
            c.0.join(last.path.file_name().unwrap()),
            c.0.join(segment_name(last.first_rec + 1000)),
        )
        .unwrap();
        let r = try_recover(
            "NOM segment 63 renommé 1063 (contenu inchangé)",
            &c.0,
            f.total,
        );
        println!(
            "C1S S4B NOM récupération={:?} : le nom n'est pas contrôlé",
            r.as_ref().map(|x| x.1)
        );
        assert!(matches!(r, Ok((_, true))), "{r:?}");
    }

    // ---- S4-B2: classification prototype (tests only) and adversarial tests B7–B12 ----

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Class {
        Skippable,
        Required,
        Unknown,
    }

    // First record read from its header alone (no CRC): seq. `None` if the segment is unreadable.
    fn first_seq_of(path: &Path) -> Option<u64> {
        let d = fs::read(path).ok()?;
        if d.len() < SEGMENT_MAGIC.len() + RECORD_HEADER_LEN || &d[..8] != SEGMENT_MAGIC {
            return None;
        }
        Some(u64::from_le_bytes(d[8 + 8..8 + 16].try_into().unwrap()))
    }

    // Walk of the lengths, without CRC or decoding: (first, last) if the split is exact and the seq values consecutive.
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

    // Rule: uncertainty never leads to skipping. `walk` adds the proof of the last seq (walk of the lengths).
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

    // Prototype recovery: selection like the engine, Skippable segments not read, the others strictly validated.
    fn proto_recover(
        dir: &Path,
        walk: bool,
        total: u128,
    ) -> std::result::Result<(u64, bool), String> {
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
            let data = fs::read(path).unwrap();
            let parsed =
                parse_segment(&data, None, 0, max_payload, &name).map_err(|e| format!("{e:?}"))?;
            for (seq, _, entry) in &parsed {
                if *seq < expected {
                    continue;
                }
                if *seq != expected {
                    return Err(format!(
                        "{name}: sequence gap (expected {expected}, found {seq}) first={first}"
                    ));
                }
                match entry {
                    Entry::Job(rec) => shard.apply(rec).unwrap(),
                    Entry::Migration(step) => panic!("{step:?} in an ordinary directory"),
                }
                expected += 1;
            }
        }
        let now = now_ms();
        let exact =
            (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok((sel, exact))
    }

    fn plan_str(dir: &Path, sel: u64, walk: bool) -> String {
        classify(dir, sel, walk)
            .iter()
            .map(|(f, c)| format!("{f}:{c:?}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn s4b2_classification_on_valid_fixture_matches_boundaries() {
        let f = fixture("c1s4b2-ok");
        for walk in [false, true] {
            let p = classify(&f.dir.0, f.s3, walk);
            println!(
                "C1S S4B2 sel=S3({}) walk={walk}: {}",
                f.s3,
                plan_str(&f.dir.0, f.s3, walk)
            );
            assert_eq!(
                p.iter().map(|x| x.1).collect::<Vec<_>>(),
                [
                    Class::Skippable,
                    Class::Skippable,
                    Class::Skippable,
                    Class::Required,
                    Class::Required
                ]
            );
            let p = classify(&f.dir.0, f.s2, walk);
            println!(
                "C1S S4B2 sel=S2({}) walk={walk}: {}",
                f.s2,
                plan_str(&f.dir.0, f.s2, walk)
            );
            assert_eq!(
                p.iter().map(|x| x.1).collect::<Vec<_>>(),
                [
                    Class::Skippable,
                    Class::Skippable,
                    Class::Required,
                    Class::Required,
                    Class::Required
                ]
            );
            assert_eq!(
                proto_recover(&f.dir.0, walk, f.total).unwrap(),
                (f.s3, true)
            );
        }
    }

    // B1/B5/B3/B6/B12 with the prototype: useless corrupted segments no longer prevent recovery;
    // a corrupted necessary segment still prevents it; the S3 -> S2 fallback recomputes the set.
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
            assert_eq!(
                proto_recover(&c.0, walk, f.total).unwrap(),
                (f.s3, true),
                "B1/B5 walk={walk}"
            );
            // Overlapping or later segment corrupted: failure.
            for i in infos.iter().filter(|i| i.last_rec > f.s3) {
                let c = clone_dir(&f.dir.0, "c1s4b2-b");
                flip(&c.0.join(nm(i)), i.offsets[0].1 + 12);
                assert!(
                    proto_recover(&c.0, walk, f.total).is_err(),
                    "B2 {} walk={walk}",
                    i.name_first
                );
            }
            // B12: S3 corrupted -> S2; segments <= S2 (21, 32) corrupted: exact; segment 41 (needed by S2) corrupted: failure.
            let c = clone_dir(&f.dir.0, "c1s4b2-c");
            flip(&c.0.join(snapshot_name(f.s3)), 30);
            for i in infos.iter().filter(|i| i.last_rec <= f.s2) {
                flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
            }
            println!(
                "C1S S4B2 B12 walk={walk} plan S2: {}",
                plan_str(&c.0, f.s2, walk)
            );
            assert_eq!(
                proto_recover(&c.0, walk, f.total).unwrap(),
                (f.s2, true),
                "B12 walk={walk}"
            );
            let n41 = infos.iter().find(|i| i.name_first == 41).unwrap();
            flip(&c.0.join(nm(n41)), n41.offsets[0].1 + 33);
            assert!(
                proto_recover(&c.0, walk, f.total).is_err(),
                "B12 segment 41 nécessaire à S2"
            );
        }
    }

    // B7/B8/B9: inconsistent names -> never Skippable (Unknown or Required).
    #[test]
    fn s4b2_b7_b8_b9_inconsistent_names_are_never_skippable() {
        let f = fixture("c1s4b2-names");
        let rename = |tag: &str, from: u64, to: u64| {
            let c = clone_dir(&f.dir.0, tag);
            fs::rename(c.0.join(segment_name(from)), c.0.join(segment_name(to))).unwrap();
            c
        };
        for walk in [false, true] {
            // B7: name of the old segment (41) modified.
            for to in [35u64, 45, 50] {
                let c = rename("c1s4b2-b7", 41, to);
                let p = classify(&c.0, f.s3, walk);
                println!(
                    "C1S S4B2 B7 41->{to} walk={walk}: {}",
                    plan_str(&c.0, f.s3, walk)
                );
                assert!(p.iter().find(|x| x.0 == to).unwrap().1 != Class::Skippable);
            }
            // B8: name of the successor (52) modified: upwards (looser bound) and downwards (inconsistent).
            for to in [70u64, 55, 50, 30] {
                let c = rename("c1s4b2-b8", 52, to);
                let p = classify(&c.0, f.s3, walk);
                println!(
                    "C1S S4B2 B8 52->{to} walk={walk}: {}",
                    plan_str(&c.0, f.s3, walk)
                );
                let pred = p.iter().find(|x| x.0 == 41);
                if let Some(pred) = pred {
                    assert!(
                        pred.1 != Class::Skippable,
                        "le prédécesseur de 52->{to} ne doit pas être ignoré"
                    );
                }
            }
            // B9: seq of the successor's first record corrupted (header): conservative classification.
            let c = clone_dir(&f.dir.0, "c1s4b2-b9");
            let infos = seg_infos(&c.0);
            let s52 = infos.iter().find(|i| i.name_first == 52).unwrap();
            flip(&s52.path, s52.offsets[0].1 + 8);
            let p = classify(&c.0, f.s3, walk);
            println!("C1S S4B2 B9 walk={walk}: {}", plan_str(&c.0, f.s3, walk));
            assert!(p.iter().find(|x| x.0 == 41).unwrap().1 != Class::Skippable);
            assert!(
                proto_recover(&c.0, walk, f.total).is_err(),
                "le segment 52 reste validé strictement"
            );
        }
    }

    // B10 (negative witness): "old" segment containing records beyond its announced bound (violation of the write
    // invariant, fabricated). Without proof of the last seq, the base classification is wrong (explicit failure on
    // discontinuity, never silent); with the walk of the lengths, the segment stays Unknown and recovery is exact.
    #[test]
    fn s4b2_b10_segment_with_records_beyond_its_announced_bound() {
        let f = fixture("c1s4b2-b10");
        let infos = seg_infos(&f.dir.0);
        let c = clone_dir(&f.dir.0, "c1s4b2-b10c");
        let (a, b) = (
            infos.iter().find(|i| i.name_first == 41).unwrap(),
            infos.iter().find(|i| i.name_first == 52).unwrap(),
        );
        let (da, db) = (fs::read(&a.path).unwrap(), fs::read(&b.path).unwrap());
        // A = 41..62 under name 41; segment 52 is reduced to 52..60: records 61 and 62 now exist only in A.
        let cut = b.offsets.iter().find(|o| o.0 == 61).unwrap().1;
        let mut merged = da.clone();
        merged.extend_from_slice(&db[SEGMENT_MAGIC.len()..]);
        fs::write(c.0.join(a.path.file_name().unwrap()), merged).unwrap();
        fs::write(c.0.join(b.path.file_name().unwrap()), &db[..cut]).unwrap();
        let strict = try_recover(
            "B10 contenu au-delà de la borne (moteur actuel, tout validé)",
            &c.0,
            f.total,
        );
        let basic = proto_recover(&c.0, false, f.total);
        let walked = proto_recover(&c.0, true, f.total);
        println!(
            "C1S S4B2 B10 plan basic: {} | walk: {}",
            plan_str(&c.0, f.s3, false),
            plan_str(&c.0, f.s3, true)
        );
        println!("C1S S4B2 B10 moteur_actuel={strict:?} basic={basic:?} walk={walked:?}");
        assert!(matches!(strict, Ok((_, true))));
        assert!(basic.is_err(), "la classification de base ignore A à tort : discontinuité détectée, jamais d'état silencieusement faux");
        assert_eq!(walked, Ok((f.s3, true)));
    }

    // B11: interrupted rotation (boundary 7: magic written, before fsync; 8: before directory sync).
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
            set_rotation_fail_at(boundary_n);
            for id in 21..=200u128 {
                shard.push(push(id), now_ms()).unwrap();
                let recs = shard.take_log();
                if wal.append(&recs).is_err() {
                    break;
                }
                let _ = wal.sync();
                acked = id;
            }
            set_rotation_fail_at(0);
            assert!(acked < 200, "la rotation injectée aurait dû échouer");
            drop((shard, wal));
            let segs = list(&t.0, "wal-", ".log").unwrap();
            println!(
                "C1S S4B2 B11 frontière={boundary_n}: acquittés={acked} segments={:?}",
                segs.iter().map(|s| s.0).collect::<Vec<_>>()
            );
            let o = recover_report(
                &format!("B11 frontière {boundary_n}"),
                &clone_dir(&t.0, "c1s4b2-b11c").0,
                acked,
            )
            .unwrap();
            assert!(o.exact);
            for walk in [false, true] {
                println!(
                    "C1S S4B2 B11 plan walk={walk}: {}",
                    plan_str(&t.0, o.selected, walk)
                );
                assert!(proto_recover(&t.0, walk, acked).unwrap().1);
            }
        }
    }

    // ---- S4-B3: production recovery (skip_unneeded) ----

    fn recover_skip(dir: &Path, total: u128) -> std::result::Result<(u64, bool), String> {
        let (mut shard, wal) = recover_shard_with(dir, 0, cfg(), now_ms(), true, true)
            .map_err(|e| format!("{e:?}"))?;
        let now = now_ms();
        let exact =
            (1..=total).all(|id| shard.get(id, now).is_ok()) && shard.get(total + 1, now).is_err();
        Ok((wal.durable_snapshot_seq(), exact))
    }

    fn bytes_of(dir: &Path) -> Vec<(u64, Vec<u8>)> {
        list(dir, "wal-", ".log")
            .unwrap()
            .into_iter()
            .map(|(f, p)| (f, fs::read(p).unwrap()))
            .collect()
    }

    // Reopening invariant: after restart, only the last segment is reopened for append; the others stay
    // byte-for-byte identical, and the walk classification stays exact on the resulting chain.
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
                    assert_eq!(
                        d, d2,
                        "round {round} : segment {f} modifié alors qu'il n'était plus le dernier"
                    );
                } else {
                    assert!(
                        d2.starts_with(d),
                        "round {round} : le dernier segment ne peut que croître"
                    );
                }
            }
            let sel = u64::MAX;
            for walk in [false, true] {
                let plan = classify(&t.0, sel, walk);
                println!(
                    "C1S S4B3 reopen round={round} walk={walk}: {}",
                    plan_str(&t.0, sel, walk)
                );
                assert_eq!(plan.last().unwrap().1, Class::Required);
                if walk {
                    assert!(
                        plan[..plan.len() - 1]
                            .iter()
                            .all(|x| x.1 == Class::Skippable),
                        "toutes les bornes issues des successeurs doivent être prouvées"
                    );
                }
            }
            assert!(proto_recover(&t.0, true, total).unwrap().1);
        }
    }

    // Production: useless old corrupted segments (payload, consistent structure) ignored; necessary ones: failure.
    #[test]
    fn s4b3_production_skips_unneeded_and_never_hides_needed_corruption() {
        let f = fixture("c1s4b3");
        let infos = seg_infos(&f.dir.0);
        let nm = |i: &SegInfo| i.path.file_name().unwrap().to_owned();
        // Reference: without skip, any corrupted older segment blocks (S4-B1 behavior kept).
        let c = clone_dir(&f.dir.0, "c1s4b3-ref");
        for i in infos.iter().filter(|i| i.last_rec <= f.s3) {
            flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
        }
        assert!(recover_fb("S4B3 réf. sans skip", &c.0, true, f.total).is_err());
        assert_eq!(recover_skip(&c.0, f.total).unwrap(), (f.s3, true), "B1/B5");
        // Content modified, consistent structure (payload, then header job_id, then CRC): ignored.
        for off in [33usize, 20, 8 + RECORD_HEADER_LEN] {
            let c = clone_dir(&f.dir.0, "c1s4b3-struct");
            let i = infos.iter().find(|i| i.name_first == 41).unwrap();
            flip(&c.0.join(nm(i)), i.offsets[1].1 + off);
            assert_eq!(
                recover_skip(&c.0, f.total).unwrap(),
                (f.s3, true),
                "structure cohérente, contenu modifié, off={off}"
            );
        }
        // B2: overlapping / later segment corrupted: explicit failure.
        for i in infos.iter().filter(|i| i.last_rec > f.s3) {
            let c = clone_dir(&f.dir.0, "c1s4b3-b2");
            flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
            assert!(recover_skip(&c.0, f.total).is_err(), "B2 {}", i.name_first);
        }
        // B4: necessary segment missing: discontinuity.
        let c = clone_dir(&f.dir.0, "c1s4b3-b4");
        fs::remove_file(c.0.join(segment_name(52))).unwrap();
        assert!(recover_skip(&c.0, f.total).is_err(), "B4");
        // B7/B8: names modified: never wrongly exact; here recovery stays exact (content intact).
        for (from, to) in [
            (41u64, 35u64),
            (41, 45),
            (41, 50),
            (52, 70),
            (52, 55),
            (52, 50),
            (52, 30),
        ] {
            let c = clone_dir(&f.dir.0, "c1s4b3-names");
            fs::rename(c.0.join(segment_name(from)), c.0.join(segment_name(to))).unwrap();
            let r = recover_skip(&c.0, f.total);
            println!("C1S S4B3 B7/B8 {from}->{to}: {r:?}");
            assert!(
                matches!(r, Ok((_, true)) | Err(_)),
                "jamais un état silencieusement faux"
            );
        }
        // B9: successor's first record corrupted: 41 becomes Unknown, 52 stays validated.
        let c = clone_dir(&f.dir.0, "c1s4b3-b9");
        let s52 = infos.iter().find(|i| i.name_first == 52).unwrap();
        flip(&c.0.join(nm(s52)), s52.offsets[0].1 + 8);
        assert!(recover_skip(&c.0, f.total).is_err(), "B9");
        // B10: record beyond the announced bound: exact (41 Unknown, strictly validated).
        let c = clone_dir(&f.dir.0, "c1s4b3-b10");
        let (a, b) = (
            infos.iter().find(|i| i.name_first == 41).unwrap(),
            infos.iter().find(|i| i.name_first == 52).unwrap(),
        );
        let (da, db) = (fs::read(&a.path).unwrap(), fs::read(&b.path).unwrap());
        let cut = b.offsets.iter().find(|o| o.0 == 61).unwrap().1;
        let mut merged = da.clone();
        merged.extend_from_slice(&db[SEGMENT_MAGIC.len()..]);
        fs::write(c.0.join(nm(a)), merged).unwrap();
        fs::write(c.0.join(nm(b)), &db[..cut]).unwrap();
        assert_eq!(recover_skip(&c.0, f.total).unwrap(), (f.s3, true), "B10");
        // B12: S3 invalid, fallback S2; segments <= S2 corrupted ignored; 41 (needed by S2) corrupted: failure.
        let c = clone_dir(&f.dir.0, "c1s4b3-b12");
        flip(&c.0.join(snapshot_name(f.s3)), 30);
        for i in infos.iter().filter(|i| i.last_rec <= f.s2) {
            flip(&c.0.join(nm(i)), i.offsets[0].1 + 33);
        }
        assert_eq!(recover_skip(&c.0, f.total).unwrap(), (f.s2, true), "B12");
        let n41 = infos.iter().find(|i| i.name_first == 41).unwrap();
        flip(&c.0.join(nm(n41)), n41.offsets[0].1 + 33);
        assert!(recover_skip(&c.0, f.total).is_err(), "B12 41 nécessaire");
        // Without corruption: same result as the current engine.
        assert_eq!(recover_skip(&f.dir.0, f.total).unwrap(), (f.s3, true));
    }

    // An absurd length header causes neither overflow nor uncontrolled read: Unknown.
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
        assert_eq!(
            walk_segment_bounds(&d, 0, 1 << 20),
            None,
            "u64::MAX + 1 : pas de dépassement, séquences non consécutives"
        );
        assert_eq!(walk_segment_bounds(&SEGMENT_MAGIC[..4], 0, 1 << 20), None);
    }

    // ---- S4-B4: recovery on a large WAL (>= 32 segments), skip OFF/ON. Run in release:
    // cargo test --release -p solid-engine-storage --features snapshot-fault-injection --lib s4b4 -- --ignored --nocapture
    #[test]
    #[ignore]
    fn s4b4_recovery_time_on_large_wal_skip_off_vs_on() {
        let seg_bytes: u64 = std::env::var("S4B4_SEG_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1 << 20);
        let min_segs: usize = std::env::var("S4B4_SEGS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(40);
        let payload: usize = std::env::var("S4B4_PAYLOAD")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let reps: usize = std::env::var("S4B4_REPS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5);
        let t = TempDir::new("c1s4b4");
        let mut total = 0u128;
        {
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(seg_bytes, seg_bytes + seg_bytes / 4);
            wal.set_retain_generations(2);
            let batch = |shard: &mut Shard, wal: &mut Wal, n: u128, total: &mut u128| {
                for _ in 0..n {
                    *total += 1;
                    let mut req = push(*total);
                    if payload > 0 {
                        req.payload = vec![0xAB; payload];
                    }
                    shard.push(req, now_ms()).unwrap();
                    if total.is_multiple_of(500) {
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
        let wal_mb: u64 = segs
            .iter()
            .map(|(_, p)| fs::metadata(p).unwrap().len())
            .sum::<u64>()
            >> 20;
        let snaps = list(&t.0, "snap-", ".snap").unwrap();
        println!(
            "C1S S4B4 fixture: segments={} wal_mb={wal_mb} snapshots={:?} jobs={total}",
            segs.len(),
            snaps.iter().map(|s| s.0).collect::<Vec<_>>()
        );
        assert!(segs.len() >= 32);
        let infos = seg_infos(&t.0);
        let sel = snaps.last().unwrap().0;
        let old: Vec<_> = infos.iter().filter(|i| i.last_rec <= sel).collect();
        println!(
            "C1S S4B4 segments entièrement antérieurs au snapshot sélectionné ({sel}): {}",
            old.len()
        );
        for variant in ["propre", "8 anciens corrompus"] {
            let src = if variant == "propre" {
                clone_dir(&t.0, "c1s4b4v")
            } else {
                let c = clone_dir(&t.0, "c1s4b4v");
                for i in old.iter().take(8) {
                    flip(
                        &c.0.join(i.path.file_name().unwrap()),
                        i.offsets[i.offsets.len() / 2].1 + 33,
                    );
                }
                c
            };
            let mut res: [Vec<f64>; 2] = [vec![], vec![]];
            let mut outcome = ["".to_string(), "".to_string()];
            for rep in 0..reps {
                for skip in if rep % 2 == 0 {
                    [false, true]
                } else {
                    [true, false]
                } {
                    let d = clone_dir(&src.0, "c1s4b4r");
                    let t0 = Instant::now();
                    let r = recover_shard_with(&d.0, 0, cfg(), now_ms(), true, skip);
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    outcome[skip as usize] = match r {
                        Ok((mut sh, w)) => {
                            let now = now_ms();
                            let exact = (1..=total).all(|id| sh.get(id, now).is_ok())
                                && sh.get(total + 1, now).is_err();
                            format!("ok sel={} exact={exact}", w.durable_snapshot_seq())
                        }
                        Err(e) => format!(
                            "échec {}",
                            format!("{e:?}").chars().take(70).collect::<String>()
                        ),
                    };
                    res[skip as usize].push(ms);
                }
            }
            for skip in [false, true] {
                let v = &mut res[skip as usize];
                v.sort_by(|a, b| a.partial_cmp(b).unwrap());
                println!(
                    "C1S S4B4 {variant} skip={}: médiane={:.1} ms min={:.1} max={:.1} (n={}) -> {}",
                    skip as u8,
                    v[v.len() / 2],
                    v[0],
                    v[v.len() - 1],
                    v.len(),
                    outcome[skip as usize]
                );
            }
        }
    }

    // AN-C-WAL-03: a valid last segment truncated to fewer than 8 bytes is refused without any modification
    // (recovery has no repair branch: `parse_segment` refuses a segment shorter than its header).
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
            assert!(
                r.is_err(),
                "keep={keep} : la récupération doit être refusée"
            );
            assert_eq!(
                fs::read(&last).unwrap(),
                before,
                "keep={keep} : octets inchangés"
            );
            assert_eq!(
                list(&c.0, "wal-", ".log").unwrap(),
                names_before,
                "keep={keep} : aucun segment supprimé ni créé"
            );
            println!(
                "WAL03 keep={keep} refus={:?}",
                r.err().map(|e| format!("{e:?}"))
            );
        }
    }
}
