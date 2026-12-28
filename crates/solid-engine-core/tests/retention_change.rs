//! SE-REPLAY-01: the retention of the traces is a setting of each start, and a purge is not journaled. A journal written with one retention
//! must be read with any other one, also when it uses an identifier again after the purge of its first job. The clock is virtual.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

const X: u128 = 7;
const T0: u64 = 1_700_000_000_000;

fn config(completed: u64, dead: u64) -> Arc<Config> {
    let mut c = Config::default();
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = completed;
    c.jobs.dead_retention_ms = dead;
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn request(id: u128, channel: u16, tag: u8) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: channel,
        priority: 0,
        // A restart never ends a claimed job.
        max_attempts: 1_000,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![tag; 5],
    }
}

fn reservation(c: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
}

fn terminal(state: JobState) -> bool {
    matches!(
        state,
        JobState::Completed | JobState::Dead | JobState::Cancelled
    )
}

/// How the first job of an identifier ends.
#[derive(Clone, Copy, Debug)]
enum End {
    Completed,
    Dead,
    Cancelled,
}

/// Creates X on the channel 1 at `T0`, ends it at `T0 + 2`, and creates it again on the channel 2 as soon as its trace is purged. Returns the shard
/// and its journal, cut after the end of the first job.
fn reuse(end: End, written: &Arc<Config>) -> (Shard, Vec<Record>, Vec<Record>) {
    let mut live = Shard::new(0, written.clone());
    live.set_logging(true);
    live.set_incarnation(1);
    live.push(request(X, 1, 0xA), T0).unwrap();
    if let End::Cancelled = end {
        live.cancel(X, T0 + 2).unwrap();
    } else {
        let c = live.claim(1, 1000, T0 + 1).unwrap().unwrap();
        match end {
            End::Completed => live.ack(reservation(&c), T0 + 2).unwrap(),
            _ => live.nack(reservation(&c), NackKind::Fail, T0 + 2).unwrap(),
        }
    }
    let first = live.take_log();
    let retention = match end {
        End::Dead => written.jobs.dead_retention_ms,
        _ => written.jobs.completed_retention_ms,
    };
    let purged = T0 + 2 + retention;
    if retention > 0 {
        let early = live.push(request(X, 2, 0xB), purged - 1);
        assert!(early.is_err(), "the trace is still there");
    }
    live.tick(purged + 1000);
    let again = live.push(request(X, 2, 0xB), purged + 1000).unwrap();
    assert!(!again.duplicate);
    let second = live.take_log();
    (live, first, second)
}

#[test]
fn an_identifier_used_again_is_replayed_with_any_retention() {
    for end in [End::Completed, End::Dead, End::Cancelled] {
        for written in [0, 100, 60_000] {
            let (mut live, first, second) = reuse(end, &config(written, written));
            let now = T0 + 2 + written + 1000;
            let expected = live.get(X, now).unwrap();
            for read in [0, 1, 99, 101, 60_000, 3_600_000, 365 * 86_400_000] {
                for other in [0, 10_000_000] {
                    let read = match end {
                        End::Dead => config(other, read),
                        _ => config(read, other),
                    };
                    let mut s = Shard::new(0, read.clone());
                    for r in first.iter().chain(&second) {
                        let done = s.apply(r);
                        assert_eq!(done, Ok(()), "{end:?}, written with {written}: {r:?}");
                    }
                    // The same journal cut by a snapshot between the two jobs: the trace comes from the snapshot, with its own date.
                    let mut before = Shard::new(0, config(written, written));
                    first.iter().for_each(|r| before.apply(r).unwrap());
                    let blob = before.encode_snapshot();
                    let mut from_snapshot = Shard::from_snapshot(0, read, &blob).unwrap();
                    for r in &second {
                        assert_eq!(from_snapshot.apply(r), Ok(()));
                    }
                    for mut s in [s, from_snapshot] {
                        s.set_incarnation(2);
                        s.finish_recovery(now);
                        assert_eq!(s.get(X, now).unwrap(), expected);
                        let c = s.claim(2, 1000, now).unwrap().expect("the second job");
                        assert_eq!((c.job_id, &c.payload[..]), (X, &[0xB; 5][..]));
                        s.ack(reservation(&c), now).unwrap();
                        // One job, given once: nothing of the first one comes back.
                        assert!(s.claim(1, 1000, now).unwrap().is_none());
                        assert!(s.claim(2, 1000, now).unwrap().is_none());
                    }
                }
            }
        }
    }
}

struct Random(u64);
impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn retention(&mut self) -> u64 {
        [0, 40, 100, 1_000, 60_000, 86_400_000][self.below(6) as usize]
    }
}

#[derive(Default, Debug)]
struct Seen {
    from_snapshot: u32,
    reused: u32,
    before_the_end: u32,
    longer: u32,
}

/// Several lives of one shard. Each start reads the whole journal, or any snapshot and what follows it, with its own retentions. The clock goes back
/// from time to time, also between two lives.
fn lives(seed: u64, seen: &mut Seen) {
    let mut rng = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut journal: Vec<Record> = Vec::new();
    let mut snapshots: Vec<(Vec<u8>, usize)> = Vec::new();
    let mut before: Vec<Option<JobView>> = vec![None; 4];
    // Date of the end of the last job of each identifier, if it is over.
    let mut ended: [Option<u64>; 4] = [None; 4];
    let (mut now, mut last) = (T0, (0, 0));
    for life in 1..=8 {
        if rng.below(3) == 0 {
            now -= rng.below(5_000);
        }
        let retention = (rng.retention(), rng.retention());
        seen.longer += u32::from(retention.0 > last.0 || retention.1 > last.1);
        last = retention;
        let cfg = config(retention.0, retention.1);
        let chosen = snapshots.get(rng.below(snapshots.len() as u64 + 1) as usize);
        seen.from_snapshot += u32::from(chosen.is_some());
        let (mut s, from) = match chosen {
            Some((blob, at)) => (Shard::from_snapshot(0, cfg, blob).unwrap(), *at),
            None => (Shard::new(0, cfg), 0),
        };
        for (n, r) in journal.iter().enumerate().skip(from) {
            let done = s.apply(r);
            assert_eq!(done, Ok(()), "seed {seed}, life {life}, record {n}: {r:?}");
        }
        s.set_logging(true);
        s.set_incarnation(life);
        s.finish_recovery(now);
        for id in 1..=4u128 {
            // The jobs that were not finished are all there, with their content; the finished ones do not come back.
            let (old, new) = (before[id as usize - 1], s.get(id, now).ok());
            match (old, new) {
                (Some(a), Some(b)) => {
                    let identity = |v: &JobView| (v.channel_id, v.created_at, v.payload_length);
                    assert_eq!(identity(&a), identity(&b), "seed {seed}, life {life}");
                    assert!(!terminal(a.state) || a.state == b.state, "seed {seed}");
                }
                (a, b) => assert!(
                    a.or(b).is_none_or(|v| terminal(v.state)),
                    "seed {seed}, life {life}, job {id}: {a:?} then {b:?}"
                ),
            }
        }
        journal.extend(s.take_log());
        let mut held: Vec<Reservation> = Vec::new();
        for _ in 0..40 {
            now = match rng.below(8) {
                0 => now - rng.below(200),
                _ => now + rng.below(150),
            };
            let id = 1 + rng.below(4) as u128;
            let channel = 1 + rng.below(3) as u16;
            match rng.below(8) {
                0 | 1 => {
                    let r = request(id, channel, channel as u8);
                    if s.push(r, now).is_ok_and(|o| !o.duplicate) {
                        if let Some(end) = ended[id as usize - 1].take() {
                            let created_at = s.get(id, now).unwrap().created_at;
                            seen.reused += 1;
                            seen.before_the_end += u32::from(created_at < end);
                        }
                    }
                }
                2 | 3 => held.extend(s.claim(channel, 500, now).unwrap().iter().map(reservation)),
                4 | 5 if !held.is_empty() => {
                    let r = held.swap_remove(rng.below(held.len() as u64) as usize);
                    let done = match rng.below(3) {
                        0 => s.nack(r, NackKind::Fail, now),
                        1 => {
                            let _ = s.nack(r, NackKind::Retry { delay_ms: Some(30) }, now);
                            continue;
                        }
                        _ => s.ack(r, now),
                    };
                    if done.is_ok() {
                        ended[r.job_id as usize - 1] = Some(now);
                    }
                }
                6 if s.cancel(id, now).is_ok() => ended[id as usize - 1] = Some(now),
                _ => s.tick(now),
            }
            if rng.below(60) == 0 {
                journal.extend(s.take_log());
                snapshots.push((s.encode_snapshot(), journal.len()));
            }
        }
        before = (1..=4).map(|id| s.get(id, now).ok()).collect();
        journal.extend(s.take_log());
    }
}

#[test]
fn a_shard_starts_again_whatever_its_retentions_become() {
    let mut seen = Seen::default();
    for seed in 1..=1_500 {
        lives(seed, &mut seen);
    }
    println!("{seen:?}");
    assert!(seen.reused > 15_000 && seen.before_the_end > 50);
    assert!(seen.longer > 6_000 && seen.from_snapshot > 5_000);
}
