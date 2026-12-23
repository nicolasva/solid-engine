//! On-disk formats shared by the crates of the workspace: the WAL segments written by `solid-wal` (records encoded by
//! `solid-engine-core`) and the snapshots published by `solid-snapshot` keep their documented byte layout, and
//! `solid-engine-storage` recovers a shard directory produced directly with these libraries.

use solid_engine_core::config::Config;
use solid_engine_core::record::{Record, RECORD_VERSION};
use solid_engine_core::shard::Shard;
use solid_engine_core::{now_ms, PushRequest};
use solid_engine_storage::recover_shard;
use solid_snapshot::SnapshotJob;
use solid_wal::{segment, DirSyncClock, Writer};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

const SHARD: u16 = 3;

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

/// Pushes the jobs `ids` on `shard` and returns the records it logged.
fn push_logged(shard: &mut Shard, ids: &[u128]) -> Vec<Record> {
    shard.set_logging(true);
    for &id in ids {
        let req = PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![id as u8; 3],
        };
        shard.push(req, now_ms()).unwrap();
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

#[test]
fn wal_segment_keeps_its_layout_and_is_replayed_by_storage() {
    let t = TempDir::new("wal");
    let ids = [11, 12];
    let records = push_logged(&mut Shard::new(SHARD, cfg()), &ids);
    let file = segment::create(&t.0, 1, None).unwrap();
    let mut writer = Writer::new(&t.0, SHARD, file, 1, segment::MAGIC.len() as u64, 1);
    let mut batch = writer.batch().unwrap();
    for rec in &records {
        batch.push(
            RECORD_VERSION,
            rec.record_type(),
            rec.job_id(),
            &rec.encode_payload(),
        );
    }
    batch.commit().unwrap();
    writer.sync().unwrap();
    drop(writer);

    // `wal-<first_seq:020>.log` = magic, then per record:
    // `payload_length u32 | version u8 | record_type u8 | shard_id u16 | seq u64 | job_id u128 | payload | crc32 u32`.
    let mut expected = b"SEWAL\0\0\x01".to_vec();
    for (seq, rec) in (1u64..).zip(&records) {
        let payload = rec.encode_payload();
        let start = expected.len();
        expected.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        expected.push(RECORD_VERSION);
        expected.push(rec.record_type());
        expected.extend_from_slice(&SHARD.to_le_bytes());
        expected.extend_from_slice(&seq.to_le_bytes());
        expected.extend_from_slice(&rec.job_id().to_le_bytes());
        expected.extend_from_slice(&payload);
        let crc = crc32fast::hash(&expected[start..]);
        expected.extend_from_slice(&crc.to_le_bytes());
    }
    assert_eq!(
        fs::read(t.0.join("wal-00000000000000000001.log")).unwrap(),
        expected
    );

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
