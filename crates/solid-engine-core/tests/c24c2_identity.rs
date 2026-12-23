//! C2.4-c2 / D86: MODEL witness (deterministic pseudo-random sequences) of the precondition "`job_id` alone identifies the target of
//! records 2 to 7" at shard level. It is neither a formal proof nor a physical qualification: it samples a space
//! of operations (small id space, 3 channels, short retention, reuse after purge, full replay, replay from a snapshot).
//! A divergence between live state and replayed state, or a job present under two channels / both active and terminal, would fail the test.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

const IDS: u64 = 4;
const CHANNELS: u16 = 3;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = 100;
    c.jobs.dead_retention_ms = 100;
    c.jobs.retry.jitter = 0.0; // reproducibility: the backoff jitter is random
    Arc::new(c)
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn push_req(id: u128, ch: u16, rng: &mut Rng) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts: 2,
        delay_ms: rng.below(3) * 20,
        partition_key: b"k".to_vec(),
        payload: vec![ch as u8; 4],
    }
}

fn views(s: &mut Shard, now: u64) -> Vec<Option<JobView>> {
    (1..=IDS as u128).map(|id| s.get(id, now).ok()).collect()
}

/// Equality of observable states. Purging a terminal trace is not journaled and the order of retention slices may delay it
/// (documented in `Shard::tick`): a terminal trace may therefore exist on one side only. Every non-terminal state must be identical.
fn same(a: &[Option<JobView>], b: &[Option<JobView>]) -> bool {
    let terminal = |v: &JobView| {
        matches!(
            v.state,
            JobState::Completed | JobState::Dead | JobState::Cancelled
        )
    };
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| match (x, y) {
            (Some(x), Some(y)) => x == y,
            (None, None) => true,
            (Some(t), None) | (None, Some(t)) => terminal(t),
        })
}

/// Backward mode: time-dependent states (Scheduled/Ready/Claimed) depend on the tick history, not on F-R2.
/// We compare identity (job_id, channel, created_at, priority, size) (absence is tolerated only for a terminal trace).
fn same_identity(a: &[Option<JobView>], b: &[Option<JobView>]) -> bool {
    let terminal = |v: &JobView| {
        matches!(
            v.state,
            JobState::Completed | JobState::Dead | JobState::Cancelled
        )
    };
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| match (x, y) {
            (Some(x), Some(y)) => {
                (
                    x.job_id,
                    x.channel_id,
                    x.created_at,
                    x.priority,
                    x.payload_length,
                ) == (
                    y.job_id,
                    y.channel_id,
                    y.created_at,
                    y.priority,
                    y.payload_length,
                )
            }
            (None, None) => true,
            (Some(t), None) | (None, Some(t)) => terminal(t),
        })
}

#[derive(Default)]
struct Tally {
    reuse_other_channel: u32,
    reuse_same_channel: u32,
    stale_rejected: u32,
    conflicts: u32,
    replays: u32,
    snapshot_replays: u32,
    prefix_crashes: u32,
    regressions: u32,
}

fn run(seed: u64, tally: &mut Tally, regress: bool) {
    let c = cfg();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut live = Shard::new(0, c.clone());
    live.set_logging(true);
    live.set_incarnation(1);
    let mut log: Vec<Record> = Vec::new();
    let mut tokens: Vec<Reservation> = Vec::new();
    let mut last_channel: [Option<u16>; IDS as usize] = [None; IDS as usize];
    let mut now = 1000u64;
    let snap_at = rng.below(150) as usize;
    let mut snapshot: Option<(Vec<u8>, usize, u64)> = None;
    // Simulated crash after the step: (WAL length, live views, instant).
    let mut marks: Vec<(usize, Vec<Option<JobView>>, u64, u64)> = Vec::new();
    // Highest time seen: the Scheduled -> Ready transition comes from a tick and depends on the maximum time, not on the current rewound time.
    let mut maxnow = now;
    for step in 0..150 {
        if regress && rng.below(4) == 0 {
            // F-R2: wall clock moved backward (up to 200 ms), including below the deadline of an already purged trace.
            now = now.saturating_sub(rng.below(200));
            tally.regressions += 1;
        } else {
            now += rng.below(120);
        }
        match rng.below(7) {
            0 | 1 => {
                let id = 1 + rng.below(IDS) as u128;
                let ch = 1 + rng.below(CHANNELS as u64) as u16;
                match live.push(push_req(id, ch, &mut rng), now) {
                    Ok(o) if !o.duplicate => {
                        let slot = &mut last_channel[(id - 1) as usize];
                        match slot.replace(ch) {
                            Some(prev) if prev != ch => tally.reuse_other_channel += 1,
                            Some(_) => tally.reuse_same_channel += 1,
                            None => {}
                        }
                    }
                    Ok(_) => {}
                    Err(_) => tally.conflicts += 1,
                }
            }
            2 => {
                let ch = 1 + rng.below(CHANNELS as u64) as u16;
                if let Ok(Some(cl)) = live.claim(ch, 150, now) {
                    tokens.push(Reservation {
                        job_id: cl.job_id,
                        reservation_id: cl.reservation_id,
                        fencing_token: cl.fencing_token,
                    });
                }
            }
            3 | 4 => {
                if !tokens.is_empty() {
                    let r = tokens[rng.below(tokens.len() as u64) as usize];
                    let out = match rng.below(3) {
                        0 => live.ack(r, now).map(|_| ()),
                        1 => live.nack(
                            r,
                            NackKind::Retry {
                                delay_ms: Some(rng.below(3) * 20),
                            },
                            now,
                        ),
                        _ => live.extend_lease(r, 150, now).map(|_| ()),
                    };
                    if out.is_err() {
                        tally.stale_rejected += 1;
                    }
                }
            }
            5 => {
                let _ = live.cancel(1 + rng.below(IDS) as u128, now);
            }
            _ => live.tick(now),
        }
        log.extend(live.take_log());
        maxnow = maxnow.max(now);
        if step == snap_at {
            snapshot = Some((live.encode_snapshot(), log.len(), now));
        }
        // Structural invariant: an id is visible in only ONE channel (get is unique per id).
        for id in 1..=IDS as u128 {
            if let Ok(v) = live.get(id, now) {
                assert_eq!(v.job_id, id);
            }
        }
        log.extend(live.take_log());
        if step % 5 == 0 {
            let v = views(&mut live, now);
            log.extend(live.take_log());
            marks.push((log.len(), v, now, maxnow));
        }
    }
    live.tick(maxnow + 1000);
    log.extend(live.take_log());
    let end = maxnow + 1000;
    let expected = views(&mut live, end);

    for (len, live_views, at, mx) in &marks {
        let mut p = Shard::new(0, c.clone());
        for r in &log[..*len] {
            p.apply(r)
                .unwrap_or_else(|e| panic!("seed {seed}: rejeu du préfixe {len} refusé : {e}"));
        }
        p.tick(*mx);
        let got = views(&mut p, *at);
        assert!((if regress { same_identity(&got, live_views) } else { same(&got, live_views) }), "seed {seed}: crash après {len} records à {at} : état rejoué différent\n rejoué {got:?}\n vivant {live_views:?}");
        tally.prefix_crashes += 1;
    }

    let mut replay = Shard::new(0, c.clone());
    for (i, r) in log.iter().enumerate() {
        replay
            .apply(r)
            .unwrap_or_else(|e| panic!("seed {seed}: rejeu refusé au record {i} ({r:?}) : {e}"));
    }
    replay.tick(end);
    let got = views(&mut replay, end);
    assert!(same(&got, &expected), "seed {seed}: état rejoué (WAL complet) différent de l'état vivant\n rejoué {got:?}\n vivant {expected:?}");
    tally.replays += 1;

    if let Some((data, pos, _)) = snapshot {
        let mut from_snap = Shard::from_snapshot(0, c, &data).expect("snapshot relu");
        for (i, r) in log[pos..].iter().enumerate() {
            from_snap.apply(r).unwrap_or_else(|e| {
                panic!(
                    "seed {seed}: rejeu depuis snapshot refusé (record {}) : {e}",
                    pos + i
                )
            });
        }
        from_snap.tick(end);
        let got = views(&mut from_snap, end);
        assert!(same(&got, &expected), "seed {seed}: état snapshot + suffixe différent de l'état vivant\n rejoué {got:?}\n vivant {expected:?}");
        tally.snapshot_replays += 1;
    }
}

#[test]
fn d86_replay_by_job_id_alone_reproduces_the_live_state() {
    let mut t = Tally::default();
    for seed in 1..=2000 {
        run(seed, &mut t, false);
    }
    println!(
        "D86 modèle: seeds=2000 rejeux={} rejeux_snapshot={} réutilisations(autre channel)={} réutilisations(même channel)={} réservations périmées refusées={} conflits d'id refusés={} crashs de préfixe={}",
        t.replays, t.snapshot_replays, t.reuse_other_channel, t.reuse_same_channel, t.stale_rejected, t.conflicts, t.prefix_crashes
    );
    assert!(
        t.reuse_other_channel > 50 && t.reuse_same_channel > 50,
        "la réutilisation après purge doit être exercée"
    );
    assert!(
        t.stale_rejected > 50 && t.conflicts > 50,
        "les chemins de refus doivent être exercés"
    );
}

/// A record 2 to 7 of a purged incarnation, replayed AFTER a new Push of the same id, would act on the new incarnation: the live engine
/// never produces it (stale token refused); this witness shows why WAL order is a precondition and that replay does not repair it.
#[test]
fn d86_late_record_of_purged_incarnation_would_hit_the_new_one_so_order_is_a_precondition() {
    let c = cfg();
    let mut s = Shard::new(0, c);
    let push = |ch: u16| Record::Push {
        job_id: 9,
        channel_id: ch,
        priority: 0,
        max_attempts: 2,
        created_at: 5000,
        scheduled_at: 5000,
        payload: vec![ch as u8],
    };
    s.apply(&push(2)).unwrap();
    s.apply(&Record::Cancel {
        job_id: 9,
        at: 5001,
    })
    .unwrap(); // "old" incarnation of id 9: a late Cancel without channel identity
    assert_eq!(s.get(9, 5002).unwrap().state, JobState::Cancelled);
    let mut t = Shard::new(0, cfg());
    t.apply(&push(1)).unwrap();
    t.apply(&Record::Cancel {
        job_id: 9,
        at: 5001,
    })
    .unwrap();
    assert_eq!(
        t.get(9, 5002).unwrap().channel_id,
        1,
        "le record ne porte aucun channel : il vise l'incarnation courante de l'id"
    );
}

/// F-R2: same model with random clock rewinds. Without the `purge_hw` bound, replay refuses a Push that the live engine accepted.
#[test]
fn d86_model_with_wall_clock_regressions() {
    let mut t = Tally::default();
    for seed in 1..=2000 {
        run(seed, &mut t, true);
    }
    println!(
        "F-R2 modèle: seeds=2000 reculs={} rejeux={} rejeux_snapshot={} réutilisations(autre)={} réutilisations(même)={} crashs de préfixe={}",
        t.regressions, t.replays, t.snapshot_replays, t.reuse_other_channel, t.reuse_same_channel, t.prefix_crashes
    );
    assert!(t.regressions > 5000 && t.reuse_other_channel > 50 && t.reuse_same_channel > 50);
}
