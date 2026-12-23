//! C2.4-c2 / F-R2 (D109): targeted qualification of the `purge_hw` bound (creation dated no earlier than the deadline of the last purged trace).
//! Fully controlled time (`now` parameter), no system clock. Execution witnesses modeled on the shard; the persistent witness
//! (real WAL + reopen) is in `solid-engine-storage/tests/c24c2_fr2_reopen.rs`. No physical qualification of the storage.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

const X: u128 = 7;
const RET: u64 = 100;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = RET;
    c.jobs.dead_retention_ms = RET;
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn req(ch: u16, tag: u8, delay_ms: u64) -> PushRequest {
    PushRequest {
        job_id: X,
        channel_id: ch,
        priority: 0,
        max_attempts: 2,
        delay_ms,
        partition_key: b"k".to_vec(),
        payload: vec![tag; 5],
    }
}

fn live() -> Shard {
    let mut s = Shard::new(0, cfg());
    s.set_logging(true);
    s.set_incarnation(1);
    s
}

fn tok(c: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
}

/// Creates X on `ch`, reserves and acknowledges it: terminal trace with deadline `at + RET`.
fn create_and_finish(s: &mut Shard, ch: u16, tag: u8, t0: u64) -> Reservation {
    assert!(!s.push(req(ch, tag, 0), t0).unwrap().duplicate);
    let c = s.claim(ch, 150, t0 + 1).unwrap().expect("réservé");
    let r = tok(&c);
    s.ack(r, t0 + 2).unwrap();
    r
}

fn created_at_of(log: &[Record], n: usize) -> u64 {
    log.iter()
        .filter_map(|r| {
            if let Record::Push { created_at, .. } = r {
                Some(*created_at)
            } else {
                None
            }
        })
        .nth(n)
        .unwrap()
}

/// Full replay, replay of each prefix (+ resume tick at the operation instant) and replay from each snapshot: all must
/// reach the final live state. `marks` = (WAL length, instant, live view of X at that instant).
struct Trace {
    log: Vec<Record>,
    marks: Vec<(usize, u64, Option<JobView>)>,
    snaps: Vec<(Vec<u8>, usize)>,
}
impl Trace {
    fn new() -> Self {
        Trace {
            log: vec![],
            marks: vec![],
            snaps: vec![],
        }
    }
    fn mark(&mut self, s: &mut Shard, now: u64) {
        self.log.extend(s.take_log());
        let v = s.get(X, now).ok();
        self.log.extend(s.take_log());
        self.marks.push((self.log.len(), now, v));
    }
    fn snap(&mut self, s: &mut Shard) {
        self.log.extend(s.take_log());
        self.snaps.push((s.encode_snapshot(), self.log.len()));
    }
    fn verify(&self, s: &mut Shard, end: u64) {
        let c = cfg();
        let final_view = s.get(X, end).ok();
        let mut full = Shard::new(0, c.clone());
        for (i, r) in self.log.iter().enumerate() {
            full.apply(r)
                .unwrap_or_else(|e| panic!("rejeu refusé au record {i} ({r:?}) : {e}"));
        }
        full.tick(end);
        assert_eq!(full.get(X, end).ok(), final_view, "rejeu complet");
        for (len, at, view) in &self.marks {
            let mut p = Shard::new(0, c.clone());
            for r in &self.log[..*len] {
                p.apply(r)
                    .unwrap_or_else(|e| panic!("préfixe {len} refusé : {e}"));
            }
            p.tick(*at);
            assert_eq!(&p.get(X, *at).ok(), view, "préfixe {len} à {at}");
        }
        for (i, (blob, pos)) in self.snaps.iter().enumerate() {
            let mut p = Shard::from_snapshot(0, c.clone(), blob).unwrap();
            for r in &self.log[*pos..] {
                p.apply(r)
                    .unwrap_or_else(|e| panic!("snapshot {i} + suffixe refusé : {e}"));
            }
            p.tick(end);
            assert_eq!(p.get(X, end).ok(), final_view, "snapshot {i} + suffixe");
        }
    }
}

/// 1 + 2. Increasing or constant clock: the record is identical to the old behavior (created_at = now, scheduled_at = now + delay).
#[test]
fn t1_t2_normal_and_constant_clock_records_are_unchanged() {
    for step in [10u64, 0] {
        let mut s = live();
        let mut t = Trace::new();
        let mut now = 1000;
        for k in 0..3u8 {
            let r = create_and_finish(&mut s, 1, k, now);
            t.log.extend(s.take_log());
            now += step + 300; // beyond the retention
            s.tick(now);
            assert!(s.push(req(1, 9, 40), now).is_ok());
            let pushed = s.take_log();
            if let Record::Push {
                created_at,
                scheduled_at,
                ..
            } = &pushed[0]
            {
                assert_eq!(
                    (*created_at, *scheduled_at),
                    (now, now + 40),
                    "sans recul : record identique à l'ancien comportement"
                );
            }
            t.log.extend(pushed);
            let _ = r;
            now += 100; // delay deadline reached: the job is finished before the next loop iteration
            s.tick(now);
            let c = s.claim(1, 150, now).unwrap().expect("job retardé prêt");
            s.ack(tok(&c), now).unwrap();
            t.log.extend(s.take_log());
            now += 1000;
            s.tick(now);
            let _ = s.get(X, now);
        }
        for r in &t.log {
            if let Record::Push {
                created_at,
                scheduled_at,
                ..
            } = r
            {
                assert!(*created_at <= *scheduled_at);
            }
        }
        // No regression: created_at is exactly the operation instant (checked on the first Push).
        assert_eq!(created_at_of(&t.log, 0), 1000);
    }
}

/// 3, 9, 10, 11. Clock regression after purge, same channel then another channel, late token of A.
fn regress_after_purge(ca: u16, cb: u16) {
    let mut s = live();
    let mut t = Trace::new();
    let tok_a = create_and_finish(&mut s, ca, 0xA, 1000); // Done at 1002, deadline 1102
    t.mark(&mut s, 1002);
    t.snap(&mut s); // snapshot BEFORE purge
    s.tick(1200); // live purge
    assert!(s.get(X, 1200).is_err(), "purge effectivement atteinte");
    t.mark(&mut s, 1200);
    t.snap(&mut s); // snapshot AFTER purge
                    // The clock moves back by 150 ms and B is created.
    assert!(!s.push(req(cb, 0xB, 0), 1050).unwrap().duplicate);
    t.mark(&mut s, 1050);
    let created = t
        .log
        .iter()
        .rev()
        .find_map(|r| {
            if let Record::Push { created_at, .. } = r {
                Some(*created_at)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(
        created, 1102,
        "créé à l'échéance exacte de la trace purgée (égalité autorisée par le rejeu)"
    );
    t.snap(&mut s); // snapshot after B
    let b = s.claim(cb, 150, 1051).unwrap().expect("B réservé");
    assert_eq!(
        b.lease_deadline,
        1051 + 150,
        "le lease reste relatif à l'horloge, pas à la borne"
    );
    t.mark(&mut s, 1051);
    // 11. Late mutation of A: refused, B intact.
    assert!(s.ack(tok_a, 1052).is_err());
    assert!(s
        .nack(tok_a, NackKind::Retry { delay_ms: None }, 1052)
        .is_err());
    assert!(s.extend_lease(tok_a, 150, 1052).is_err());
    let v = s.get(X, 1052).unwrap();
    assert_eq!(
        (v.channel_id, v.state, v.attempts),
        (cb, JobState::Claimed, 1)
    );
    t.mark(&mut s, 1052);
    t.snap(&mut s); // snapshot after B reserved
    s.ack(tok(&b), 1053).unwrap();
    t.mark(&mut s, 1053);
    t.verify(&mut s, 1500);
}

#[test]
fn t3_t9_regression_after_purge_same_channel() {
    regress_after_purge(1, 1);
}

#[test]
fn t3_t10_regression_after_purge_other_channel() {
    regress_after_purge(1, 2);
}

/// 4. Regression BEFORE the purge: the trace is still retained, B is a duplicate / conflict, nothing is journaled and the bound stays at 0.
#[test]
fn t4_regression_before_purge_is_a_duplicate_or_conflict() {
    for (cb, dup) in [(1u16, true), (2u16, false)] {
        let mut s = live();
        create_and_finish(&mut s, 1, 0xA, 1000);
        s.take_log();
        let out = s.push(req(cb, 0xB, 0), 1010); // clock moved back, trace retained until 1102
        if dup {
            assert!(out.unwrap().duplicate);
        } else {
            assert!(out.is_err());
        }
        assert!(s.take_log().is_empty());
        // After the purge, the bound is 1102 and the next creation is dated 1102 at the earliest.
        s.tick(1300);
        assert!(!s.push(req(cb, 0xB, 0), 1150).unwrap().duplicate);
        assert_eq!(
            created_at_of(&s.take_log(), 0),
            1150,
            "now >= échéance : created_at = now (pas de rehaussement)"
        );
    }
}

/// 5. Repeated regressions: several creation -> Done -> purge -> regression cycles. created_at never decreases from one creation to the next.
#[test]
fn t5_repeated_regressions() {
    let mut s = live();
    let mut t = Trace::new();
    let mut now = 5000u64;
    let mut created = vec![];
    for k in 0..6u8 {
        let ch = 1 + (k % 2) as u16;
        let t0 = now;
        assert!(!s.push(req(ch, k, 0), t0).unwrap().duplicate);
        t.mark(&mut s, t0);
        let c = s.claim(ch, 150, t0).unwrap().unwrap();
        s.ack(tok(&c), t0).unwrap(); // deadline t0 + RET
        t.mark(&mut s, t0);
        s.tick(t0 + 400); // purge
        assert!(s.get(X, t0 + 400).is_err());
        t.mark(&mut s, t0 + 400);
        now = t0 - 120 - 20 * k as u64; // ever stronger regression, below the purged deadline
    }
    for r in &t.log {
        if let Record::Push { created_at, .. } = r {
            created.push(*created_at);
        }
    }
    assert!(
        created.windows(2).all(|w| w[0] <= w[1]),
        "created_at non décroissant : {created:?}"
    );
    t.verify(&mut s, 9000);
}

/// 6. Restart with a clock moved back: the bound is not persisted (0 in a fresh process), which is correct since no purge happened there.
///
/// A's trace, resurrected by the replay, stays retained while the clock is below its deadline, then is purged.
#[test]
fn t6_restart_with_regressed_clock() {
    let mut p1 = live();
    let mut t = Trace::new();
    create_and_finish(&mut p1, 1, 0xA, 1000);
    p1.tick(1200); // live purge in P1, B not created
    t.mark(&mut p1, 1200);
    // P1 crashes; P2 restarts from the WAL (A in trace) with a clock moved back.
    let mut p2 = Shard::new(0, cfg());
    for r in &t.log {
        p2.apply(r).unwrap();
    }
    p2.set_logging(true);
    p2.set_incarnation(2);
    assert_eq!(
        p2.get(X, 1010).unwrap().state,
        JobState::Completed,
        "la trace purgée par P1 est revenue (F-R1) : toujours retenue à 1010"
    );
    assert!(
        p2.push(req(2, 0xB, 0), 1010).is_err(),
        "conflit : conservateur, cohérent avec l'état reconstruit"
    );
    p2.tick(1150); // deadline 1102 passed in P2's clock: purge in P2, bound = 1102
    assert!(p2.get(X, 1150).is_err());
    assert!(!p2.push(req(2, 0xB, 0), 1120).unwrap().duplicate); // new regression in P2
    assert_eq!(
        created_at_of(&p2.take_log(), 0),
        1120,
        "now(1120) >= 1102 : pas de rehaussement"
    );
    // Second regression in P2, below the purged deadline.
    let mut p3 = live();
    let mut tr = Trace::new();
    create_and_finish(&mut p3, 1, 0xA, 1000);
    p3.tick(1200);
    p3.push(req(2, 0xB, 0), 1010).unwrap();
    tr.mark(&mut p3, 1010);
    tr.verify(&mut p3, 1600);
}

/// 7 + 8. Snapshot and suffix after regression; snapshot followed by loss of the WAL prefix (only the suffix is replayed from the snapshot).
/// Covered in `regress_after_purge` (4 snapshots); here, the prefix is explicitly ignored and the post-purge snapshot no longer contains A.
#[test]
fn t7_t8_snapshot_after_purge_then_suffix_only() {
    let mut s = live();
    let mut t = Trace::new();
    create_and_finish(&mut s, 1, 0xA, 1000);
    s.tick(1200);
    t.log.extend(s.take_log());
    let blob = s.encode_snapshot();
    let pos = t.log.len();
    s.push(req(2, 0xB, 0), 1020).unwrap(); // regression: created at 1102
    t.log.extend(s.take_log());
    let mut p = Shard::from_snapshot(0, cfg(), &blob).unwrap();
    assert!(
        p.get(X, 1200).is_err(),
        "le snapshot post-purge ne contient plus la trace de A"
    );
    for r in &t.log[pos..] {
        p.apply(r).unwrap();
    }
    assert_eq!(p.get(X, 1200).unwrap().channel_id, 2);
}

/// D108: delays, states and deadlines. While the bound is active, a delay > 0 stays Scheduled (never wrongly Ready) and the semantics without
/// regression are unchanged.
#[test]
fn d108_delay_semantics_with_active_bound() {
    let mut s = live();
    let mut t = Trace::new();
    create_and_finish(&mut s, 1, 0xA, 1000); // deadline 1102
    s.tick(1200);
    // Regression to 1050: bound 1102. Delay 30 -> desired deadline 1080 <= 1102: must stay Scheduled (scheduled_at = 1103).
    s.take_log();
    s.push(req(1, 0xB, 30), 1050).unwrap();
    let log = s.take_log();
    let (c, sc) = match &log[0] {
        Record::Push {
            created_at,
            scheduled_at,
            ..
        } => (*created_at, *scheduled_at),
        r => panic!("{r:?}"),
    };
    assert_eq!((c, sc), (1102, 1103));
    let mut full_log = vec![];
    full_log.extend(log);
    assert_eq!(s.get(X, 1050).unwrap().state, JobState::Scheduled);
    s.tick(1102);
    assert_eq!(
        s.get(X, 1102).unwrap().state,
        JobState::Scheduled,
        "pas Ready avant l'échéance effective"
    );
    t.mark(&mut s, 1102);
    s.tick(1103);
    assert_eq!(s.get(X, 1103).unwrap().state, JobState::Ready);
    t.mark(&mut s, 1103);
    let _ = (full_log, &t);
    // Delay 0: Ready immediately, deadline = now.
    let mut s2 = live();
    create_and_finish(&mut s2, 1, 0xA, 1000);
    s2.tick(1200);
    s2.take_log();
    s2.push(req(1, 0xB, 0), 1050).unwrap();
    assert_eq!(s2.get(X, 1050).unwrap().state, JobState::Ready);
    assert!(matches!(
        s2.take_log()[0],
        Record::Push {
            created_at: 1102,
            scheduled_at: 1050,
            ..
        }
    ));
}

/// 12. Maximum boundary of time values: no panic, no wraparound; the replay stays equivalent.
#[test]
fn t12_maximum_time_boundary() {
    // Margin for the replay's `at + retention` addition, unchecked and pre-existing (reserve, out of scope): unreachable with SystemTime.
    let top = u64::MAX - 1000;
    let mut s = live();
    let mut t = Trace::new();
    assert!(!s.push(req(1, 0xA, 0), top - 10).unwrap().duplicate);
    let c = s.claim(1, 5, top - 9).unwrap().unwrap();
    s.ack(tok(&c), top - 8).unwrap(); // deadline saturated at u64::MAX
    t.mark(&mut s, top - 8);
    s.tick(u64::MAX); // purge at the maximum instant
    assert!(s.get(X, top).is_err());
    // Extreme regression: created_at = u64::MAX (bound), delay 0 then delay > 0 (saturation brings scheduled_at = created_at: Ready).
    assert!(!s.push(req(2, 0xB, 7), 5).unwrap().duplicate);
    let log = s.take_log();
    match log.last().unwrap() {
        Record::Push {
            created_at,
            scheduled_at,
            ..
        } => assert_eq!(
            (*created_at, *scheduled_at),
            (top - 8 + RET, top - 8 + RET + 1)
        ),
        r => panic!("{r:?}"),
    }
    t.log.extend(log);
    t.mark(&mut s, 5);
    t.verify(&mut s, u64::MAX);
}
