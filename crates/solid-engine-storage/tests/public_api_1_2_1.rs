//! Public items of solid-engine-storage 1.2.1 whose code now lives in `solid-wal`: a user of the crate keeps the same
//! paths and the same behavior.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::{NackKind, PushRequest};
use solid_engine_storage::dirsync::DirSyncClock;
use solid_engine_storage::{
    recover_shard, Wal, WAL_OVERSIZE_BATCHES, WAL_ROTATIONS_HARD, WAL_ROTATIONS_SNAPSHOT,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("se-api121-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &Path) -> (Shard, Wal) {
    let mut c = Config::default();
    c.storage.durability = Durability::Strict;
    let (mut shard, wal) = recover_shard(dir, 0, Arc::new(c)).unwrap();
    shard.set_incarnation(1);
    (shard, wal)
}

fn push(id: u128, payload: usize) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 1,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; payload],
    }
}

#[test]
fn directory_clock_proves_only_the_captured_removals() {
    let clock = DirSyncClock::new();
    clock.publish(1);
    let captured = clock.capture();
    clock.publish(2);
    clock.confirm_synced(captured);
    assert_eq!((clock.synced(), clock.published()), (1, 2));
    assert_eq!(DirSyncClock::default().synced(), 0);
}

#[test]
fn has_unsynced_follows_append_and_sync() {
    let d = Dir::new("unsynced");
    let (mut shard, mut wal) = open(&d.0);
    assert!(!wal.has_unsynced());
    shard.push(push(1, 8), 1_000).unwrap();
    wal.append(&shard.take_log()).unwrap();
    assert!(wal.has_unsynced());
    wal.sync().unwrap();
    assert!(!wal.has_unsynced());
}

/// One rotation of each origin, and one batch larger than the ceiling, move the counter that names them.
#[test]
fn rotation_counters_count_each_origin() {
    let d = Dir::new("rotations");
    let read = |c: &AtomicU64| c.load(Relaxed);
    let (snapshot, hard, oversize) = (
        read(&WAL_ROTATIONS_SNAPSHOT),
        read(&WAL_ROTATIONS_HARD),
        read(&WAL_OVERSIZE_BATCHES),
    );
    let (mut shard, mut wal) = open(&d.0);
    wal.set_rotation(256, 512);
    for id in 1..=3 {
        shard.push(push(id, 200), 1_000).unwrap();
        wal.append(&shard.take_log()).unwrap();
    }
    assert!(read(&WAL_ROTATIONS_HARD) > hard, "ceiling reached");
    shard.push(push(4, 2_000), 1_000).unwrap();
    wal.append(&shard.take_log()).unwrap();
    assert!(read(&WAL_OVERSIZE_BATCHES) > oversize, "oversized batch");
    let job = shard.claim(1, 0, 1_000).unwrap().unwrap();
    let reservation = solid_engine_core::Reservation {
        job_id: job.job_id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    };
    shard.nack(reservation, NackKind::Fail, 1_000).unwrap();
    wal.append(&shard.take_log()).unwrap();
    wal.set_rotation(0, 0); // without a threshold, every snapshot rotates
    wal.snapshot(&shard.encode_snapshot()).unwrap();
    assert!(read(&WAL_ROTATIONS_SNAPSHOT) > snapshot, "snapshot");
}

/// Validation hook of the `snapshot-fault-injection` feature.
#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn thread_local_directory_sync_failure_is_still_exposed() {
    use solid_engine_storage::DIR_SYNC_FAIL_LOCAL;
    DIR_SYNC_FAIL_LOCAL.with(|armed| assert!(!armed.get()));
}
