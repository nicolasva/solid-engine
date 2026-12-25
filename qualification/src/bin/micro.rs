//! Cost of the persistence operations without a server: one line of `key=value`, in nanoseconds per record or per job.
//!
//!   micro DIR
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::PushRequest;
use solid_engine_storage::{recover_shard_at, Wal};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

/// Virtual date of the first operation: a run does not depend on the clock.
const T0: u64 = 1_760_000_000_000;
const JOBS: u64 = 400_000;
/// Records written by one group commit.
const GROUP: u64 = 64;

fn config() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Strict;
    c.limits.max_jobs_per_shard = 10_000_000;
    Arc::new(c)
}

fn push(n: u64) -> PushRequest {
    PushRequest {
        job_id: (n.wrapping_mul(0x9E37_79B9_7F4A_7C15) as u128) << 64 | n as u128,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 128],
    }
}

/// Same sequence as the server: recovery, then the incarnation of the process.
fn open(shard_directory: &Path, now: u64) -> (Shard, Wal) {
    let (mut shard, wal) = recover_shard_at(shard_directory, 0, config(), now).unwrap();
    shard.set_incarnation((now - T0) as u32 + 1);
    (shard, wal)
}

fn fresh(directory: &Path) -> (Shard, Wal) {
    let _ = std::fs::remove_dir_all(directory);
    std::fs::create_dir_all(directory).unwrap();
    let (mut shard, wal) = open(&directory.join("shard-0"), T0);
    shard.set_logging(true);
    (shard, wal)
}

fn time<R>(name: &str, f: impl FnOnce() -> R) -> R {
    let start = Instant::now();
    let result = f();
    let ns = start.elapsed().as_nanos() as f64 / JOBS as f64;
    print!("{name}_ns={ns:.1} ");
    result
}

fn main() {
    let directory = PathBuf::from(std::env::args().nth(1).expect("micro DIR"));
    let shard_directory = directory.join("shard-0");

    // Encoding, checksum and write of the groups; one synchronization at the end.
    let (mut shard, mut wal) = fresh(&directory);
    let mut groups = vec![];
    for i in 0..JOBS {
        shard.push(push(i), T0).unwrap();
        if i % GROUP == GROUP - 1 {
            groups.push(shard.take_log());
        }
    }
    time("wal_append", || {
        groups.iter().for_each(|g| wal.append(g).unwrap())
    });
    wal.sync().unwrap();
    drop((shard, wal));

    let (shard, mut wal) = time("wal_replay", || open(&shard_directory, T0 + 1));
    let state = time("snapshot_encode", || shard.encode_snapshot());
    time("snapshot_publish", || wal.snapshot(&state).unwrap());
    drop((shard, wal));
    let (mut shard, wal) = time("snapshot_load", || open(&shard_directory, T0 + 2));
    assert_eq!(shard.stats(None, T0 + 2).ready, JOBS);
    drop((shard, wal));

    // Durable group commit: one group and one synchronization.
    let (mut shard, mut wal) = fresh(&directory);
    let mut commits: Vec<u64> = (0..150)
        .map(|g| {
            for i in 0..GROUP {
                shard.push(push(g * GROUP + i), T0).unwrap();
            }
            let records = shard.take_log();
            let start = Instant::now();
            wal.append(&records).unwrap();
            wal.sync().unwrap();
            start.elapsed().as_nanos() as u64
        })
        .collect();
    commits.sort_unstable();
    let us = |i: usize| commits[i] as f64 / 1e3;
    println!("commit_p50_us={:.1} commit_p99_us={:.1}", us(75), us(148));
    drop((shard, wal));
    std::fs::remove_dir_all(&directory).unwrap();
}
