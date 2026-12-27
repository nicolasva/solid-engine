//! The operations of an ordinary directory without a server, one stage after the other. The program ends after the stage N, and prints its name
//! and its number of jobs: the difference between the instructions of two runs is what one stage costs (see `instructions.py`).
//!
//!   cost DIR N
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::{PushRequest, Reservation};
use solid_engine_storage::recover_shard_at;
use std::path::Path;
use std::sync::Arc;

/// Virtual date of the operations: a run does not depend on the clock.
const T0: u64 = 1_760_000_000_000;
const JOBS: u64 = 38_400;
/// Records written by one group commit.
const GROUP: u64 = 64;
/// A snapshot is written this number of times. Once would be too short: 200 instructions for a job, when the random keys of the hash tables
/// change the count of the stages before it by up to 10.
const WRITES: u64 = 20;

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
        channel_id: (n % 4) as u16,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 128],
    }
}

fn snapshot(shard: &Shard) -> Vec<u8> {
    for _ in 1..WRITES {
        std::hint::black_box(shard.encode_snapshot());
    }
    shard.encode_snapshot()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let [_, directory, last] = &args[..] else {
        panic!("cost DIR N");
    };
    let (directory, last) = (Path::new(directory), last.parse::<u32>().unwrap());
    let mut stage = 0;
    let mut end_of = |name: &str, times: u64| {
        if stage == last {
            println!("jobs={} stage={name}", times * JOBS);
            std::process::exit(0);
        }
        stage += 1;
    };

    let _ = std::fs::remove_dir_all(directory);
    std::fs::create_dir_all(directory).unwrap();
    let shard_directory = directory.join("shard-0");
    let (mut shard, mut wal) = recover_shard_at(&shard_directory, 0, config(), T0).unwrap();
    shard.set_incarnation(1);
    shard.set_logging(true);
    let requests: Vec<PushRequest> = (0..JOBS).map(push).collect();
    let mut groups = Vec::with_capacity(2 * (JOBS / GROUP) as usize);
    let mut held = Vec::with_capacity(JOBS as usize);
    end_of("start", 1);

    for (i, request) in requests.into_iter().enumerate() {
        shard.push(request, T0).unwrap();
        if i as u64 % GROUP == GROUP - 1 {
            groups.push(shard.take_log());
        }
    }
    end_of("push", 1);
    groups.drain(..).for_each(|g| wal.append(&g).unwrap());
    end_of("journal of a push", 1);
    let jobs = snapshot(&shard);
    end_of("snapshot, write a job", WRITES);
    std::mem::forget(Shard::from_snapshot(0, config(), &jobs).unwrap());
    end_of("snapshot, read a job", 1);

    for i in 0..JOBS {
        let job = shard.claim((i % 4) as u16, 30_000, T0).unwrap().unwrap();
        held.push(Reservation {
            job_id: job.job_id,
            reservation_id: job.reservation_id,
            fencing_token: job.fencing_token,
        });
        if i % GROUP == GROUP - 1 {
            groups.push(shard.take_log());
        }
    }
    end_of("claim", 1);
    for group in held.chunks(GROUP as usize) {
        group.iter().for_each(|r| shard.ack(*r, T0).unwrap());
        groups.push(shard.take_log());
    }
    end_of("ack", 1);
    groups.drain(..).for_each(|g| wal.append(&g).unwrap());
    end_of("journal of a claim and an ack", 1);
    let traces = snapshot(&shard);
    end_of("snapshot, write a finished job", WRITES);
    std::mem::forget(Shard::from_snapshot(0, config(), &traces).unwrap());
    end_of("snapshot, read a finished job", 1);

    wal.sync().unwrap();
    drop(wal);
    end_of("stop", 1);
    let (mut shard, _wal) = recover_shard_at(&shard_directory, 0, config(), T0 + 1).unwrap();
    end_of("start, read a push, a claim and an ack", 1);
    assert_eq!(shard.stats(None, T0).completed, JOBS);
}
