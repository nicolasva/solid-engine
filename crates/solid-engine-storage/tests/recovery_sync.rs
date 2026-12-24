//! A killed process can leave records that were written but never synchronized. The engine answers from them after its restart (for
//! example "duplicate" to a client that sends its job again): they must be durable before the recovery returns, otherwise a power
//! cut could remove what `strict` has just confirmed.
use solid_engine_core::config::Config;
use solid_engine_core::{now_ms, PushRequest};
use solid_engine_storage::{recover_shard, HOLD_SYNC, SYNC_BLOCKED};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::{Duration, Instant};

const JOB: u128 = 7;

#[test]
fn inherited_records_are_synchronized_before_the_recovery_returns() {
    let dir = std::env::temp_dir().join(format!("se-recovery-sync-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = Arc::new(Config::default());
    {
        let (mut shard, mut wal) = recover_shard(&dir, 0, cfg.clone()).unwrap();
        shard.set_incarnation(1);
        shard.set_logging(true);
        let job = PushRequest {
            job_id: JOB,
            channel_id: 1,
            priority: 0,
            max_attempts: 3,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1; 16],
        };
        shard.push(job, now_ms()).unwrap();
        // Written and never synchronized: the process is killed here.
        wal.append(&shard.take_log()).unwrap();
    }

    HOLD_SYNC.store(1, SeqCst);
    let recovery = {
        let dir = dir.clone();
        std::thread::spawn(move || recover_shard(&dir, 0, cfg).unwrap())
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while SYNC_BLOCKED.load(SeqCst) & 1 == 0 {
        assert!(
            !recovery.is_finished() && Instant::now() < deadline,
            "recovery without synchronization of the inherited records"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(!recovery.is_finished());
    HOLD_SYNC.store(0, SeqCst);

    let (mut shard, _wal) = recovery.join().unwrap();
    assert!(shard.get(JOB, now_ms()).is_ok());
    let _ = std::fs::remove_dir_all(&dir);
}
