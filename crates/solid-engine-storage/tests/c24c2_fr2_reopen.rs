//! C2.4-c2 / F-R2 (D109) : real persistence witness. On-disk WAL, `sync`, reopen via `recover_shard_at` with a controlled time
//! (never the system clock). This is not a physical qualification of the storage.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::*;
use solid_engine_storage::{recover_shard_at, Wal};
use std::path::PathBuf;
use std::sync::Arc;

const X: u128 = 7;
const RET: u64 = 100;
const T0: u64 = 1_700_000_000_000;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Strict;
    c.jobs.completed_retention_ms = RET;
    c.jobs.dead_retention_ms = RET;
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn req(ch: u16, tag: u8) -> PushRequest {
    PushRequest {
        job_id: X,
        channel_id: ch,
        priority: 0,
        max_attempts: 2,
        delay_ms: 0,
        partition_key: b"k".to_vec(),
        payload: vec![tag; 5],
    }
}

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn flush(wal: &mut Wal, recs: Vec<Record>) {
    if !recs.is_empty() {
        wal.append(&recs).unwrap();
        wal.sync().unwrap();
    }
}

/// A (channel `ch_a`) finished, trace purged, clock moved back below `purge_at`, B (channel `ch_b`) created and journaled, then reopen.
fn scenario(ch_a: u16, ch_b: u16, tag: &str) {
    let dir = Dir(std::env::temp_dir().join(format!("se-fr2-reopen-{tag}-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();

    let (mut s, mut wal) = recover_shard_at(&dir.0, 0, cfg(), T0).unwrap();
    s.set_incarnation(1);
    s.set_logging(true);
    s.push(req(ch_a, 1), T0).unwrap();
    let c = s.claim(ch_a, 150, T0 + 1).unwrap().unwrap();
    s.ack(
        Reservation {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
        },
        T0 + 10,
    )
    .unwrap();
    let purge_at = T0 + 10 + RET;
    s.tick(purge_at + 5); // live purge of A's trace
    assert!(s.get(X, purge_at + 5).is_err(), "trace purgée");
    // Wall clock moved back below `purge_at`.
    let back = T0 + 20;
    let b = s.push(req(ch_b, 2), back).unwrap();
    assert!(!b.duplicate);
    flush(&mut wal, s.take_log());
    let live_b = s.get(X, purge_at + 5).unwrap();
    drop(wal);

    // Reopen, clock still moved back and then advanced: same identity and same content, no replay error.
    for now in [back, purge_at, purge_at + 1000] {
        let (mut r, _w) = recover_shard_at(&dir.0, 0, cfg(), now)
            .expect("le rejeu accepte la création datée par la borne");
        r.set_incarnation(1);
        let v = r.get(X, now).unwrap();
        assert_eq!(
            (v.channel_id, v.payload_length, v.created_at),
            (ch_b, live_b.payload_length, live_b.created_at)
        );
        assert!(
            v.created_at >= purge_at,
            "borne : created_at >= purge_at de la trace purgée"
        );
    }
}

#[test]
fn fr2_reopen_after_clock_regression_same_channel() {
    scenario(1, 1, "same");
}

#[test]
fn fr2_reopen_after_clock_regression_other_channel() {
    scenario(1, 2, "other");
}
