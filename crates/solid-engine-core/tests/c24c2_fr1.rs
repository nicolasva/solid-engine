//! C2.4-c2 / D97: DETERMINISTIC witnesses of F-R1 (the purge of a terminal trace is not journaled).
//! Scenario: creation A (id X) -> Done -> purge -> creation B (same X, same or other channel) -> crash/recovery.
//! Each scenario is legally reachable through the shard's public API (no injection) except the two tests marked "ARTIFICIAL".
//! These are execution witnesses on the shard model (no disk, no physical crash).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

const X: u128 = 7;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = 100;
    c.jobs.dead_retention_ms = 100;
    c.jobs.retry.jitter = 0.0; // reproducibility: the backoff jitter is random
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

struct Run {
    live: Shard,
    log: Vec<Record>,
    /// (log length, live view of X) after each operation.
    marks: Vec<(usize, Option<JobView>, u64)>,
    /// (blob, log length) taken at named instants.
    snaps: Vec<(&'static str, Vec<u8>, usize)>,
    purged_observed: bool,
    stale_refused: bool,
}

impl Run {
    fn mark(&mut self, now: u64) {
        self.log.extend(self.live.take_log());
        let v = self.live.get(X, now).ok();
        self.log.extend(self.live.take_log());
        self.marks.push((self.log.len(), v, now));
    }
    fn snap(&mut self, name: &'static str) {
        self.log.extend(self.live.take_log());
        self.snaps
            .push((name, self.live.encode_snapshot(), self.log.len()));
    }
}

/// A (channel `ca`) -> claim -> ack -> [purge] -> B (channel `cb`) -> claim -> stale token of A refused -> ack B.
fn scenario(ca: u16, cb: u16) -> Run {
    let mut r = Run {
        live: Shard::new(0, cfg()),
        log: vec![],
        marks: vec![],
        snaps: vec![],
        purged_observed: false,
        stale_refused: false,
    };
    r.live.set_logging(true);
    r.live.set_incarnation(1);
    assert!(!r.live.push(req(ca, 0xA), 1000).unwrap().duplicate);
    r.mark(1000);
    let a = r.live.claim(ca, 150, 1001).unwrap().expect("A réservé");
    let tok_a = Reservation {
        job_id: a.job_id,
        reservation_id: a.reservation_id,
        fencing_token: a.fencing_token,
    };
    r.mark(1001);
    r.live.ack(tok_a, 1002).unwrap();
    r.mark(1002);
    assert_eq!(r.live.get(X, 1002).unwrap().state, JobState::Completed);
    r.snap("S0 après Done(A), avant purge");
    // As long as the trace is retained, a reuse is a duplicate (same channel) or a conflict (other channel): never a creation.
    let early = r.live.push(req(cb, 0xB), 1050);
    if ca == cb {
        assert!(
            early.unwrap().duplicate,
            "trace retenue : doublon, pas une création"
        );
    } else {
        assert!(early.is_err(), "trace retenue : conflit d'id");
    }
    assert!(
        r.live.take_log().is_empty(),
        "un doublon/conflit n'écrit aucun record"
    );
    // Purge (not journaled) at the first tick past the deadline.
    r.live.tick(1202);
    r.purged_observed = r.live.get(X, 1202).is_err();
    r.mark(1202);
    r.snap("S1 après purge, avant B");
    let out = r.live.push(req(cb, 0xB), 1300).unwrap();
    assert!(!out.duplicate, "B est une vraie nouvelle création");
    r.mark(1300);
    let b = r.live.claim(cb, 150, 1301).unwrap().expect("B réservé");
    assert_ne!(b.reservation_id, a.reservation_id);
    // A new creation's fencing_token restarts from `incarnation << 32`: it may legitimately equal A's. It is the
    // `reservation_id` counter (monotonic per shard) that distinguishes tokens; `validate` compares both fields.
    assert_eq!(b.fencing_token, a.fencing_token);
    r.mark(1301);
    // Late mutation of A (legally attemptable by an old worker): refused, B unchanged.
    r.stale_refused = r.live.ack(tok_a, 1302).is_err()
        && r.live
            .nack(tok_a, NackKind::Retry { delay_ms: None }, 1302)
            .is_err();
    r.mark(1302);
    let v = r.live.get(X, 1302).unwrap();
    assert_eq!((v.channel_id, v.state), (cb, JobState::Claimed));
    r.snap("S2 B réservé");
    r.live
        .ack(
            Reservation {
                job_id: b.job_id,
                reservation_id: b.reservation_id,
                fencing_token: b.fencing_token,
            },
            1303,
        )
        .unwrap();
    r.mark(1303);
    r.snap("S3 B terminé");
    r
}

fn views_equal(a: &Option<JobView>, b: &Option<JobView>) -> bool {
    a == b
}

fn check(ca: u16, cb: u16) {
    let mut r = scenario(ca, cb);
    assert!(
        r.purged_observed,
        "la purge non journalisée doit être effectivement atteinte avant B"
    );
    assert!(
        r.stale_refused,
        "le jeton périmé de A doit être refusé côté vivant"
    );
    let c = cfg();
    let end = r.marks.last().unwrap().2;
    let live_end = r.marks.last().unwrap().1;
    let created = r.live.get(X, end).unwrap();
    assert_eq!(
        created.channel_id, cb,
        "l'état final vivant est bien celui de B"
    );

    // 1. Full replay.
    let mut full = Shard::new(0, c.clone());
    for (i, rec) in r.log.iter().enumerate() {
        full.apply(rec)
            .unwrap_or_else(|e| panic!("rejeu refusé au record {i} ({rec:?}) : {e}"));
    }
    full.tick(end);
    assert!(
        views_equal(&full.get(X, end).ok(), &live_end),
        "rejeu complet : identité/état de B"
    );

    // 2. Crash after each operation (WAL prefix): after a tick at the operation's instant, the state is exactly the live one.
    //    Between the live purge and the creation of B, raw replay may keep A's trace (F-R1): the recovery tick purges it.
    let mut tolerated = 0;
    for (len, live_view, at) in &r.marks {
        let mut p = Shard::new(0, c.clone());
        for rec in &r.log[..*len] {
            p.apply(rec).unwrap();
        }
        let raw = p.get(X, *at).ok();
        if !views_equal(&raw, live_view) {
            tolerated += 1;
            let t = raw.expect("seule une trace terminale de A peut subsister côté rejeu");
            assert!(
                matches!(t.state, JobState::Completed) && t.channel_id == ca,
                "écart toléré = trace de A, jamais B/autre chose : {t:?}"
            );
        }
        p.tick(*at);
        assert!(
            views_equal(&p.get(X, *at).ok(), live_view),
            "préfixe {len} à {at} : état différent après le tick de reprise"
        );
    }
    assert!(
        tolerated <= 1,
        "au plus l'instant de purge diffère (trace de A conservée)"
    );

    // 3. Snapshot (before and after the purge, with B, B finished) + suffix.
    for (name, blob, pos) in &r.snaps {
        let mut s = Shard::from_snapshot(0, c.clone(), blob)
            .unwrap_or_else(|e| panic!("{name}: snapshot illisible : {e}"));
        for rec in &r.log[*pos..] {
            s.apply(rec)
                .unwrap_or_else(|e| panic!("{name}: suffixe refusé : {e}"));
        }
        s.tick(end);
        assert!(
            views_equal(&s.get(X, end).ok(), &live_end),
            "{name}: snapshot + suffixe diffère du vivant"
        );
    }
}

#[test]
fn fr1_reuse_after_purge_same_channel() {
    check(1, 1);
}

#[test]
fn fr1_reuse_after_purge_other_channel() {
    check(1, 2);
}

/// SE-REPLAY-01: no date makes a Push of B wrong after the trace of A. The live engine writes both of these journals, which begin like the one of
/// `scenario`. B is dated before the deadline of A's trace: the retention was shorter. B is dated before the end of A: the clock has gone back before
/// a start from a snapshot written after the purge. The replay gives B alone, with nothing of A.
#[test]
fn fr1_push_dated_before_the_purge_or_the_end_is_replayed() {
    let finished = || {
        let mut c = Config::clone(&cfg());
        c.jobs.completed_retention_ms = 40;
        let mut s = Shard::new(0, Arc::new(c));
        s.set_logging(true);
        s.set_incarnation(1);
        s.push(req(1, 0xA), 1000).unwrap();
        let a = s.claim(1, 150, 1001).unwrap().expect("A réservé");
        let tok_a = Reservation {
            job_id: a.job_id,
            reservation_id: a.reservation_id,
            fencing_token: a.fencing_token,
        };
        s.ack(tok_a, 1002).unwrap();
        s.tick(1050);
        s
    };
    let mut shorter = finished();
    assert!(!shorter.push(req(2, 0xB), 1050).unwrap().duplicate);
    let log = shorter.take_log();
    let mut journals = vec![(shorter, log, 1050)];

    let mut before = finished();
    let mut log = before.take_log();
    let blob = before.encode_snapshot();
    let mut restarted = Shard::from_snapshot(0, cfg(), &blob).unwrap();
    restarted.set_logging(true);
    restarted.set_incarnation(2);
    restarted.finish_recovery(1001);
    assert!(!restarted.push(req(2, 0xB), 1001).unwrap().duplicate);
    log.extend(restarted.take_log());
    journals.push((restarted, log, 1001));

    let expected = scenario(1, 2).log;
    for (mut live, log, date) in journals {
        assert_eq!(log[..3], expected[..3], "the same records of A");
        let mut s = Shard::new(0, cfg());
        for rec in &log {
            s.apply(rec).unwrap();
        }
        let b = s.get(X, date).unwrap();
        assert_eq!(b, live.get(X, date).unwrap());
        assert_eq!((b.channel_id, b.created_at, b.attempts), (2, date, 0));
        assert_eq!(s.sizes()[0], 1);
    }
}

/// ARTIFICIAL. A record 2 to 7 from an earlier incarnation replayed after B targets B (the record only carries job_id): the WAL order is a
/// precondition, which the live engine guarantees by refusing stale tokens (checked in `check`, `stale_refused`).
#[test]
fn fr1_artificial_late_record_of_a_hits_b_so_order_is_a_precondition() {
    let r = scenario(1, 2);
    let c = cfg();
    let mut s = Shard::new(0, c);
    let upto_b = r.marks.iter().find(|m| m.2 == 1301).unwrap().0;
    for rec in &r.log[..upto_b] {
        s.apply(rec).unwrap();
    }
    assert_eq!(s.get(X, 1301).unwrap().state, JobState::Claimed);
    s.apply(&Record::Ack {
        job_id: X,
        at: 1301,
    })
    .unwrap(); // "Ack of A" replayed out of order
    assert_eq!(
        s.get(X, 1301).unwrap().state,
        JobState::Completed,
        "agit sur B : d'où la précondition d'ordre"
    );
}

/// ARTIFICIAL (not reachable: the live engine refuses an active job of another channel via `id_conflict`). A second Push with the same id, same
/// created_at and payload but a DIFFERENT channel, replayed onto the active job, must be neither absorbed as a duplicate nor merged: refusal with no mutation.
#[test]
fn fr1_artificial_push_of_other_channel_on_active_job_is_refused() {
    let mut s = Shard::new(0, cfg());
    let push = |ch: u16| Record::Push {
        job_id: X,
        channel_id: ch,
        priority: 0,
        max_attempts: 2,
        created_at: 1000,
        scheduled_at: 1000,
        payload: vec![0xA; 5],
    };
    s.apply(&push(1)).unwrap();
    assert!(s.apply(&push(1)).is_ok(), "répétition identique : acceptée");
    let e = s.apply(&push(2)).unwrap_err();
    assert!(e.contains("replay_conflict"), "{e}");
    assert_eq!(
        s.get(X, 1001).unwrap().channel_id,
        1,
        "l'identité du job actif est inchangée"
    );
}

/// REAL (reachable: `now` comes from `SystemTime`, with no monotonicity guard). Finding F-R2 (commit 6f93622: replay REFUSED this Push).
/// After the `purge_hw` fix, the live engine dates B from the purged trace's deadline and replay accepts it. See `c24c2_fr2.rs` for the
/// full qualification.
#[test]
fn fr2_wall_clock_regression_after_purge_now_replays() {
    let mut live = Shard::new(0, cfg());
    live.set_logging(true);
    live.set_incarnation(1);
    live.push(req(1, 0xA), 1000).unwrap();
    let a = live.claim(1, 150, 1001).unwrap().unwrap();
    live.ack(
        Reservation {
            job_id: a.job_id,
            reservation_id: a.reservation_id,
            fencing_token: a.fencing_token,
        },
        1002,
    )
    .unwrap();
    live.tick(1200); // A's trace purged (deadline 1102)
    assert!(live.get(X, 1200).is_err());
    let out = live.push(req(2, 0xB), 1050).unwrap(); // the clock went back 150 ms
    assert!(!out.duplicate);
    let log = live.take_log();
    let mut replay = Shard::new(0, cfg());
    for r in &log {
        replay
            .apply(r)
            .unwrap_or_else(|e| panic!("le rejeu doit accepter : {e}"));
    }
    assert_eq!(replay.get(X, 1200).unwrap().channel_id, 2);
}
