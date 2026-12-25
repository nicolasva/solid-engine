//! With the rotation by size, the first write of a recovery can open a new segment. The records that a killed process left in
//! the previous one must be durable before: otherwise a power cut makes a hole in the history, and the engine refuses to start.
use solid_engine_core::config::Config;
use solid_engine_core::{now_ms, PushRequest};
use solid_engine_storage::levelc::{self, Ev};
use solid_engine_storage::recover_shard;
use std::sync::Arc;

#[test]
fn the_inherited_segment_is_synchronized_before_the_recovery_opens_another_one() {
    std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", "4096");
    std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "4096");
    let dir = std::env::temp_dir().join(format!("se-recovery-rotation-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = Arc::new(Config::default());
    {
        let (mut shard, mut wal) = recover_shard(&dir, 0, cfg.clone()).unwrap();
        shard.set_incarnation(1);
        shard.set_logging(true);
        let job = PushRequest {
            job_id: 7,
            channel_id: 1,
            priority: 0,
            max_attempts: 3,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1; 4096],
        };
        shard.push(job, now_ms()).unwrap();
        // One reservation: the recovery has a record to write.
        assert!(shard.claim(1, 60_000, now_ms()).unwrap().is_some());
        // Written and never synchronized: the process is killed here.
        wal.append(&shard.take_log()).unwrap();
        assert_eq!(wal.last_seq(), 2);
    }

    levelc::record_only();
    let (_shard, wal) = recover_shard(&dir, 0, cfg).unwrap();
    let events: Vec<Ev> = levelc::events().into_iter().map(|e| e.ev).collect();
    assert_eq!(wal.rotations().append, 1, "the recovery opened a segment");
    let durable = |e: &Ev| {
        matches!(
            e,
            Ev::SyncRet {
                upto: 2,
                performed: true,
                ok: true
            }
        )
    };
    let written = |e: &Ev| matches!(e, Ev::AppendRet { first_seq: 3, .. });
    let (durable, written) = (
        events.iter().position(durable),
        events.iter().position(written),
    );
    assert!(
        durable.is_some() && durable < written,
        "inherited records not synchronized: {events:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
