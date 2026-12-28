//! SE-REPLAY-01 on real files: a shard whose journal uses an identifier again after the purge of its first job opens with any other retention, with
//! and without a snapshot between the two jobs. The clock is virtual.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_storage::{recover_shard_at, Wal};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const X: u128 = 7;
const T0: u64 = 1_700_000_000_000;
const DAY: u64 = 86_400_000;

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy, Debug)]
enum End {
    Completed,
    Dead,
    Cancelled,
}

/// One life of the shard, with its own retention for each kind of trace.
struct Life {
    shard: Shard,
    wal: Wal,
    retention: u64,
}

impl Life {
    fn start(dir: &Path, number: u32, retention: u64, now: u64) -> Self {
        let mut c = Config::default();
        c.engine.shards = 1;
        c.storage.durability = Durability::Strict;
        c.jobs.completed_retention_ms = retention;
        c.jobs.dead_retention_ms = retention;
        let (mut shard, wal) = recover_shard_at(dir, 0, Arc::new(c), now)
            .unwrap_or_else(|e| panic!("life {number}, retention of {retention} ms: {e}"));
        shard.set_incarnation(number);
        Self {
            shard,
            wal,
            retention,
        }
    }

    fn push(&mut self, tag: u8, now: u64) {
        let pushed = self.shard.push(
            PushRequest {
                job_id: X,
                channel_id: tag as u16,
                priority: 0,
                max_attempts: 9,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![tag; 5],
            },
            now,
        );
        assert!(!pushed.unwrap().duplicate);
        self.write();
    }

    /// The only job of the shard is the one of `tag`. Returns its reservation.
    fn claim(&mut self, tag: u8, now: u64) -> Reservation {
        for other in (1..=3).filter(|other| *other != tag) {
            let nothing = self.shard.claim(other as u16, 60_000, now).unwrap();
            assert!(nothing.is_none(), "the job {other} comes back");
        }
        let c = self.shard.claim(tag as u16, 60_000, now).unwrap().unwrap();
        assert_eq!((c.job_id, &c.payload[..]), (X, &[tag; 5][..]));
        self.write();
        Reservation {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
        }
    }

    /// Ends the job at `now`. Returns the first moment at which its trace is purged.
    fn end(&mut self, how: End, job: Reservation, now: u64) -> u64 {
        match how {
            End::Completed => self.shard.ack(job, now).unwrap(),
            End::Dead => self.shard.nack(job, NackKind::Fail, now).unwrap(),
            // A claimed job cannot be cancelled: it is given back first.
            End::Cancelled => {
                let back = NackKind::Retry { delay_ms: Some(0) };
                self.shard.nack(job, back, now).unwrap();
                self.shard.cancel(X, now).unwrap();
            }
        }
        self.write();
        now + self.retention
    }

    fn purge(&mut self, now: u64) {
        self.shard.tick(now);
        assert!(self.shard.get(X, now).is_err(), "the trace is purged");
    }

    fn write(&mut self) {
        self.wal.append_batch(&self.shard.take_batch()).unwrap();
        self.wal.sync().unwrap();
    }

    fn snapshot(&mut self) {
        self.wal.snapshot(&self.shard.encode_snapshot()).unwrap();
    }
}

/// `snapshot`: step of the first life after which it writes a snapshot, if any.
fn lives(how: End, snapshot: Option<usize>) {
    let name = format!("se-retention-{how:?}-{snapshot:?}-{}", std::process::id());
    let dir = Dir(std::env::temp_dir().join(name));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();

    let mut life = Life::start(&dir.0, 1, 100, T0);
    let after = |life: &mut Life, step: usize| {
        if snapshot == Some(step) {
            life.snapshot();
        }
    };
    life.push(1, T0);
    after(&mut life, 1);
    let first = life.claim(1, T0 + 1);
    after(&mut life, 2);
    let purged = life.end(how, first, T0 + 2);
    after(&mut life, 3);
    life.purge(purged);
    after(&mut life, 4);
    life.push(2, purged);
    after(&mut life, 5);
    life.claim(2, purged + 1);
    after(&mut life, 6);
    drop(life);

    // The second job is there with each retention, and only it.
    let mut now = purged + 2;
    for (number, retention) in [(2, 3_600_000), (3, 0), (4, 365 * DAY), (5, 100)] {
        let mut life = Life::start(&dir.0, number, retention, now);
        life.claim(2, now);
        now += 1;
    }
    // It ends in a life without retention, and the identifier is used a third time.
    let mut life = Life::start(&dir.0, 6, 0, now);
    let second = life.claim(2, now);
    let purged = life.end(how, second, now);
    life.purge(purged);
    life.push(3, purged);
    drop(life);
    for (number, retention) in [(7, 365 * DAY), (8, 100), (9, 3_600_000)] {
        let mut life = Life::start(&dir.0, number, retention, now);
        life.claim(3, now);
        life.snapshot();
    }
}

#[test]
fn a_shard_opens_with_any_retention_after_an_identifier_is_used_again() {
    // One thread for each case: the time goes into the synchronization of the files.
    std::thread::scope(|scope| {
        for how in [End::Completed, End::Dead, End::Cancelled] {
            for snapshot in [None, Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)] {
                scope.spawn(move || lives(how, snapshot));
            }
        }
    });
}
