//! On-disk formats shared by the crates of the workspace: the WAL segments written by `solid-wal` (records encoded by
//! `solid-engine-core`) and the snapshots published by `solid-snapshot` keep their documented byte layout, and
//! `solid-engine-storage` recovers a shard directory produced directly with these libraries. The same holds for the files of a directory
//! divided into partitions.

use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::Config;
use solid_engine_core::partition::{Partition, Partitions};
use solid_engine_core::record::{Record, RECORD_VERSION};
use solid_engine_core::shard::{AutoPush, Shard};
use solid_engine_core::{now_ms, JobState, PushRequest, Reservation};
use solid_engine_storage::{
    incarnation, migration, open_data_dir, recover_shard, recover_shard_durable_in, routes,
    ExactValidator, Wal,
};
use solid_snapshot::SnapshotJob;
use solid_wal::{segment, DirSyncClock, Writer};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const SHARD: u16 = 3;
const SHARDS: usize = 4;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("solid-engine-formats-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cfg() -> Arc<Config> {
    Arc::new(Config::default())
}

fn job(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![id as u8; 3],
    }
}

/// Pushes the jobs `ids` on `shard` and returns the records it logged.
fn push_logged(shard: &mut Shard, ids: &[u128]) -> Vec<Record> {
    shard.set_logging(true);
    for &id in ids {
        shard.push(job(id), now_ms()).unwrap();
    }
    shard.take_log()
}

fn assert_jobs_present(shard: &mut Shard, ids: &[u128]) {
    let now = now_ms();
    for &id in ids {
        assert!(
            shard.get(id, now).is_ok(),
            "job {id} missing after recovery"
        );
    }
    assert!(shard.get(9_999, now).is_err());
}

/// Writes the first segment of the shard whose directory is `dir`. Each record is its type, its job and its payload.
fn write_segment(shard: u16, dir: &Path, records: &[(u8, u128, Vec<u8>)]) {
    let file = segment::create(dir, 1, None).unwrap();
    let mut writer = Writer::new(dir, shard, file, 1, segment::MAGIC.len() as u64, 1);
    let mut batch = writer.batch().unwrap();
    for (record_type, job_id, payload) in records {
        batch.push(RECORD_VERSION, *record_type, *job_id, payload);
    }
    batch.commit().unwrap();
    writer.sync().unwrap();
}

/// `wal-<first_seq:020>.log` = magic, then per record:
/// `payload_length u32 | version u8 | record_type u8 | shard_id u16 | seq u64 | job_id u128 | payload | crc32 u32`.
fn assert_segment(shard: u16, dir: &Path, records: &[(u8, u128, Vec<u8>)]) {
    let mut expected = b"SEWAL\0\0\x01".to_vec();
    for (seq, (record_type, job_id, payload)) in (1u64..).zip(records) {
        let start = expected.len();
        expected.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        expected.push(RECORD_VERSION);
        expected.push(*record_type);
        expected.extend_from_slice(&shard.to_le_bytes());
        expected.extend_from_slice(&seq.to_le_bytes());
        expected.extend_from_slice(&job_id.to_le_bytes());
        expected.extend_from_slice(payload);
        let crc = crc32fast::hash(&expected[start..]);
        expected.extend_from_slice(&crc.to_le_bytes());
    }
    assert_eq!(
        fs::read(dir.join("wal-00000000000000000001.log")).unwrap(),
        expected
    );
}

#[test]
fn wal_segment_keeps_its_layout_and_is_replayed_by_storage() {
    let t = TempDir::new("wal");
    let ids = [11, 12];
    let records: Vec<_> = push_logged(&mut Shard::new(SHARD, cfg()), &ids)
        .iter()
        .map(|rec| (rec.record_type(), rec.job_id(), rec.encode_payload()))
        .collect();
    write_segment(SHARD, &t.0, &records);
    assert_segment(SHARD, &t.0, &records);

    let (mut shard, wal) = recover_shard(&t.0, SHARD, cfg()).unwrap();
    assert!(wal.last_seq() >= records.len() as u64);
    assert_jobs_present(&mut shard, &ids);
}

#[test]
fn snapshot_keeps_its_layout_and_is_restored_by_storage() {
    let t = TempDir::new("snap");
    let ids = [21, 22, 23];
    let mut shard = Shard::new(SHARD, cfg());
    let seq = push_logged(&mut shard, &ids).len() as u64;
    let state = shard.encode_snapshot();
    SnapshotJob::new(t.0.clone(), SHARD, seq, Arc::new(DirSyncClock::new()))
        .publish(&state)
        .unwrap();

    // `snap-<seq:020>.snap` = `magic | shard_id u16 | seq u64 | state_len u64 | state | crc32 u32`
    // (the checksum covers everything before it).
    let mut expected = b"SESNAP\0\x02".to_vec();
    expected.extend_from_slice(&SHARD.to_le_bytes());
    expected.extend_from_slice(&seq.to_le_bytes());
    expected.extend_from_slice(&(state.len() as u64).to_le_bytes());
    expected.extend_from_slice(&state);
    let crc = crc32fast::hash(&expected);
    expected.extend_from_slice(&crc.to_le_bytes());
    assert_eq!(
        fs::read(t.0.join(format!("snap-{seq:020}.snap"))).unwrap(),
        expected
    );

    let (mut restored, wal) = recover_shard(&t.0, SHARD, cfg()).unwrap();
    assert_eq!(wal.durable_snapshot_seq(), seq);
    assert_jobs_present(&mut restored, &ids);
}

/// Data directory of four shards divided into partitions, as an activation leaves it. Shard 0 has started more often than the others.
fn divided(tag: &str) -> TempDir {
    let t = TempDir::new(tag);
    // `ROUTES` = `magic | version u32 | shards u32 | partitions u32 | crc32 u32`.
    let mut file = b"SERTE001".to_vec();
    for n in [1u32, 4, 1024] {
        file.extend_from_slice(&n.to_le_bytes());
    }
    let crc = crc32fast::hash(&file);
    file.extend_from_slice(&crc.to_le_bytes());
    let nothing_moved = routes::Table::new(Partitions::for_shards(SHARDS).unwrap());
    assert_eq!(routes::encode(&nothing_moved), file);
    fs::write(t.0.join("ROUTES"), file).unwrap();
    let meta = "format=1\nshards=4\nrequires=routes-1\n";
    fs::write(t.0.join("META"), meta).unwrap();
    for (shard, started) in [(0, 9), (1, 2), (2, 2), (SHARD, 2)] {
        let dir = t.0.join(format!("shard-{shard}"));
        fs::create_dir(&dir).unwrap();
        let file = incarnation::encode(shard, started);
        fs::write(dir.join("INCARNATION"), file).unwrap();
    }
    t
}

fn recover_divided(root: &Path) -> (Shard, Wal) {
    let (lock, routes) = open_data_dir(root, SHARDS).unwrap();
    recover_shard_durable_in(
        &lock.authority(),
        routes.as_ref(),
        &root.join("shard-3"),
        SHARD,
        cfg(),
        Arc::new(|_| true),
    )
    .unwrap()
}

/// Job 31 was pushed, then cancelled, before the division. Jobs 32 (channel 1) and 33 (exact channel 5) were pushed after it.
#[test]
fn divided_directory_keeps_its_layout_and_is_recovered_by_storage() {
    let now = now_ms();
    let partitions = Partitions::for_shards(SHARDS).unwrap();
    // Partitions 3, 7, 11... belong to shard 3.
    let owned = |n: u32| -> Partition { partitions.get(n).unwrap() };
    let mut older = Shard::new(SHARD, cfg());
    older.set_logging(true);
    older.push(job(31), now).unwrap();
    older.cancel(31, now).unwrap();
    let older = older.take_batch();

    let mut shard = Shard::new_in(Some(partitions), SHARD, cfg());
    for rec in older.records() {
        shard.apply_in(None, rec).unwrap();
    }
    shard.set_logging(true);
    let exact = ChannelRef::exact(5).unwrap();
    for (id, channel, partition) in [(32, ChannelRef::legacy(1), 7), (33, exact, 1023)] {
        let pushed = shard.push_in(Some(owned(partition)), channel, job(id), false, now);
        assert!(matches!(pushed, Ok(AutoPush::Done(_))));
    }
    let records: Vec<_> = older
        .encoded()
        .chain(shard.take_batch().encoded())
        .collect();

    // Types 9 and 10 = `partition u32`, then the payload of a type 1 (`channel u16`) or of a type 8 (`channel u32`, bit 31 set):
    // `channel | priority u8 | max_attempts u32 | created_at u64 | scheduled_at u64 | length u32 | bytes`.
    let max_attempts = cfg().jobs.default_max_attempts;
    let push = |channel: &[u8], id: u8| {
        let mut b = channel.to_vec();
        b.push(0);
        b.extend_from_slice(&max_attempts.to_le_bytes());
        b.extend_from_slice(&now.to_le_bytes());
        b.extend_from_slice(&now.to_le_bytes());
        b.extend_from_slice(&3u32.to_le_bytes());
        b.extend_from_slice(&[id; 3]);
        b
    };
    let expected = [
        (1, 31, push(&[1, 0], 31)),
        (7, 31, now.to_le_bytes().to_vec()),
        (9, 32, push(&[7, 0, 0, 0, 1, 0], 32)),
        (10, 33, push(&[0xFF, 3, 0, 0, 5, 0, 0, 0x80], 33)),
    ];
    assert_eq!(records, expected);

    let assert_recovered = |root: &Path| {
        let (mut shard, _wal) = recover_divided(root);
        assert_eq!(shard.incarnation(), 10);
        assert_jobs_present(&mut shard, &[31, 32]);
        assert_eq!(shard.get_ref(33, now).unwrap().channel, exact);
        assert_eq!(shard.get(31, now).unwrap().state, JobState::Cancelled);
        assert_eq!(shard.partition_of(31), None);
        assert_eq!(shard.partition_of(32), Some(owned(7)));
        assert_eq!(shard.partition_of(33), Some(owned(1023)));
    };
    let t = divided("divided-wal");
    write_segment(SHARD, &t.0.join("shard-3"), &records);
    assert_segment(SHARD, &t.0.join("shard-3"), &records);
    assert_recovered(&t.0);

    // State of a snapshot = `marker u64 | partitions u32 | partitions that have moved u32 | next reservation u64 | last rank u64 | jobs u64`,
    // then per job: `job_id u128 | channel u32 | partition u32 | state u8 | priority u8 | attempts u32 | max_attempts u32 | token u64 |
    // reservation u64 | lease u64 | scheduled_at u64 | created_at u64 | rank u64 | end of retention u64 | length u32 | length u32 | bytes`.
    let state = shard.encode_snapshot();
    let mut header = 0xFF00_0000_0000_0004u64.to_le_bytes().to_vec();
    header.extend_from_slice(&1024u32.to_le_bytes());
    header.extend_from_slice(&0u32.to_le_bytes());
    for n in [1u64, 4, 3] {
        header.extend_from_slice(&n.to_le_bytes());
    }
    let in_snapshot = |id: u8, channel: u32, partition: u32, state: u8, rank: u64, purge: u64| {
        let mut b = (id as u128).to_le_bytes().to_vec();
        b.extend_from_slice(&channel.to_le_bytes());
        b.extend_from_slice(&partition.to_le_bytes());
        b.extend_from_slice(&[state, 0]);
        b.extend_from_slice(&0u32.to_le_bytes());
        b.extend_from_slice(&max_attempts.to_le_bytes());
        for n in [0, 0, 0, now, now, rank, purge] {
            b.extend_from_slice(&n.to_le_bytes());
        }
        let payload = if purge == 0 { vec![id; 3] } else { vec![] };
        b.extend_from_slice(&3u32.to_le_bytes());
        b.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        b.extend_from_slice(&payload);
        b
    };
    let purge = now + cfg().jobs.completed_retention_ms;
    let trace = in_snapshot(31, 1, u32::MAX, 5, 0, purge);
    let (a, b) = (
        in_snapshot(32, 1, 7, 0, 3, 0),
        in_snapshot(33, 0x8000_0005, 1023, 0, 4, 0),
    );
    // The active jobs are written in any order.
    let jobs = if state.ends_with(&b) { [a, b] } else { [b, a] };
    assert_eq!(state, [header, trace, jobs.concat()].concat());

    let t = divided("divided-snap");
    let dir = t.0.join("shard-3");
    SnapshotJob::new(dir, SHARD, 4, Arc::new(DirSyncClock::new()))
        .publish(&state)
        .unwrap();
    assert_recovered(&t.0);
}

/// Partition 4 goes from shard 0 to shard 3 with the job 41, which waits, and the trace of the job 42. Every byte is written here by hand:
/// `ROUTES`, then the journals of both shards.
#[test]
fn a_migration_keeps_its_layout_and_is_finished_by_storage() {
    let now = now_ms();
    let max_attempts = cfg().jobs.default_max_attempts;
    let partitions = Partitions::for_shards(SHARDS).unwrap();
    let group = [partitions.get(4).unwrap()];
    // A record of `ROUTES` = `length u32 | crc32 u32 | content | crc32 u32`. The content of an intent is
    // `1 | migration u64 | source u32 | target u32 | number of partitions u32 | partitions u32`, the one of a commit `2 | migration u64`.
    let in_routes = |content: &[u8]| {
        let mut b = (content.len() as u32).to_le_bytes().to_vec();
        b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
        b.extend_from_slice(content);
        b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
        b
    };
    let intent = [
        &[1, 1, 0, 0, 0, 0, 0, 0, 0][..],
        &[0, 0, 0, 0, 3, 0, 0, 0],
        &[1, 0, 0, 0, 4, 0, 0, 0],
    ];
    let last = |kind: u8| in_routes(&[kind, 1, 0, 0, 0, 0, 0, 0, 0]);
    let (intent, commit, done) = (in_routes(&intent.concat()), last(2), last(3));

    // An entry of the image = a job of a snapshot. The trace comes first: a completed job, without its payload.
    let entry = |id: u8, state: u8, attempts: u32, token: u64, rank: u64, purge: u64| {
        let mut b = (id as u128).to_le_bytes().to_vec();
        b.extend_from_slice(&[1, 0, 0, 0, 4, 0, 0, 0, state, 0]);
        b.extend_from_slice(&attempts.to_le_bytes());
        b.extend_from_slice(&max_attempts.to_le_bytes());
        for n in [token, 0, 0, now, now, rank, purge] {
            b.extend_from_slice(&n.to_le_bytes());
        }
        let payload = if purge == 0 { vec![id; 3] } else { vec![] };
        b.extend_from_slice(&3u32.to_le_bytes());
        b.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        b.extend_from_slice(&payload);
        b
    };
    let purge = now + cfg().jobs.completed_retention_ms;
    // The token is the one of a first claim. The job 41 has the third rank, after the push and the claim of the other one.
    let image = [
        (42, entry(42, 2, 1, 1, 0, purge)),
        (41, entry(41, 0, 0, 0, 3, 0)),
    ];
    let mut source = Shard::new_in(Some(partitions), 0, cfg());
    source.set_logging(true);
    for id in [42, 41] {
        let pushed = source.push_in(Some(group[0]), ChannelRef::legacy(1), job(id), false, now);
        assert!(matches!(pushed, Ok(AutoPush::Done(_))));
        if id == 42 {
            let claimed = source.claim(1, 1000, now).unwrap().unwrap();
            let r = Reservation {
                job_id: id,
                reservation_id: claimed.reservation_id,
                fencing_token: claimed.fencing_token,
            };
            source.ack(r, now).unwrap();
        }
    }
    assert_eq!(source.image(&group).unwrap(), image);

    // Types 11 to 15: the image (its source u16, its entries, then their number u64, their crc32 u32 and its date u64), the activation, and
    // the release in the other shard. All but the entries have the migration as identifier.
    let entries = [&image[0].1[..], &image[1].1].concat();
    let mut end = 2u64.to_le_bytes().to_vec();
    end.extend_from_slice(&crc32fast::hash(&entries).to_le_bytes());
    end.extend_from_slice(&now.to_le_bytes());
    let target = vec![
        (11, 1, vec![0, 0]),
        (12, 42, image[0].1.clone()),
        (12, 41, image[1].1.clone()),
        (13, 1, end),
        (14, 1, vec![]),
    ];
    let mut source: Vec<_> = source.take_batch().encoded().collect();
    source.push((15, 1, vec![]));

    // The whole migration, then without the last step of each file: the start adds them.
    for missing in [0, 1] {
        let t = divided(&format!("migration-{missing}"));
        let head = fs::read(t.0.join("ROUTES")).unwrap();
        let file = [&head[..], &intent, &commit, &done].concat();
        let known = &file[..file.len() - missing * done.len()];
        fs::write(t.0.join("ROUTES"), known).unwrap();
        for (shard, records) in [(0, &source), (SHARD, &target)] {
            let dir = t.0.join(format!("shard-{shard}"));
            write_segment(shard, &dir, &records[..records.len() - missing]);
        }
        let (lock, mut routes) = open_data_dir(&t.0, SHARDS).unwrap();
        let known: ExactValidator = Arc::new(|_| true);
        migration::finish(routes.as_mut().unwrap(), &cfg(), &known).unwrap();
        assert_eq!(fs::read(t.0.join("ROUTES")).unwrap(), file);
        for (shard, records) in [(0, &source), (SHARD, &target)] {
            assert_segment(shard, &t.0.join(format!("shard-{shard}")), records);
        }
        let open = |shard: u16| {
            let dir = t.0.join(format!("shard-{shard}"));
            let auth = lock.authority();
            let opened =
                recover_shard_durable_in(&auth, routes.as_ref(), &dir, shard, cfg(), known.clone());
            opened.unwrap().0
        };
        let mut target = open(SHARD);
        assert!(open(0).is_empty());
        let state = |shard: &mut Shard, id| shard.get(id, now).unwrap().state;
        assert_eq!(state(&mut target, 41), JobState::Ready);
        assert_eq!(state(&mut target, 42), JobState::Completed);
        assert_eq!(target.partition_of(41), Some(group[0]));
    }
}
