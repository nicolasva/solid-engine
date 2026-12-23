//! C2.4-c2 / D92, D117: record type 8 (explicit encoding), Legacy/Exact identity, all creations going through the F-R2 bound.
//! Controlled time. Witnesses modeled on the shard; no physical qualification.
use solid_engine_core::channel_ref::ChannelRef;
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
fn req(tag: u8) -> PushRequest {
    PushRequest {
        job_id: X,
        channel_id: 0,
        priority: 2,
        max_attempts: 2,
        delay_ms: 0,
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
fn ex(n: u32) -> ChannelRef {
    ChannelRef::exact(n).unwrap()
}
fn finish(s: &mut Shard, ch: ChannelRef, now: u64) {
    let c = s.claim_ref(ch, 150, now + 1).unwrap().unwrap();
    s.ack(tok(&c), now + 2).unwrap();
}
fn view(s: &mut Shard, now: u64) -> String {
    format!("{:?}", s.get_ref(X, now).ok())
}

#[test]
fn record_type_8_wire_layout_is_explicit_and_type_1_is_unchanged() {
    let e = Record::PushExact {
        job_id: X,
        channel: ex(0x0102_0304),
        priority: 9,
        max_attempts: 5,
        created_at: 0x11,
        scheduled_at: 0x22,
        payload: vec![0xAB, 0xCD],
    };
    let p = e.encode_payload();
    assert_eq!(e.record_type(), 8);
    // u32 LE of the ChannelRef (bit 31 = 1), priority, max_attempts u32 LE, two u64 LE, then the payload prefixed by its length.
    assert_eq!(&p[..4], &(0x8102_0304u32).to_le_bytes());
    assert_eq!(p[4], 9);
    assert_eq!(&p[5..9], &5u32.to_le_bytes());
    assert_eq!(&p[9..17], &0x11u64.to_le_bytes());
    assert_eq!(&p[17..25], &0x22u64.to_le_bytes());
    assert_eq!(Record::decode(8, X, &p).unwrap(), e);
    assert_eq!(
        p.len(),
        29 + 2,
        "taille normative : 25 octets fixes + longueur u32 + payload"
    );
    let l = Record::Push {
        job_id: X,
        channel_id: 3,
        priority: 9,
        max_attempts: 5,
        created_at: 0x11,
        scheduled_at: 0x22,
        payload: vec![0xAB, 0xCD],
    };
    assert_eq!(l.record_type(), 1);
    assert_eq!(
        &l.encode_payload()[..2],
        &3u16.to_le_bytes(),
        "type 1 : channel u16, inchangé"
    );
    assert_eq!(Record::decode(1, X, &l.encode_payload()).unwrap(), l);
}

#[test]
fn record_type_8_refuses_invalid_references() {
    let mut p = Record::PushExact {
        job_id: X,
        channel: ex(1),
        priority: 0,
        max_attempts: 1,
        created_at: 1,
        scheduled_at: 1,
        payload: vec![],
    }
    .encode_payload();
    for bad in [0x8000_0000u32, 0x0000_0005, 0x0001_0000, 0x4000_0001] {
        p[..4].copy_from_slice(&bad.to_le_bytes());
        assert!(
            Record::decode(8, X, &p).is_err(),
            "{bad:#x} doit être refusé"
        );
    }
    p[..4].copy_from_slice(&0x8000_0001u32.to_le_bytes());
    assert!(
        Record::decode(8, X, &p[..p.len() - 1]).is_err(),
        "troncature"
    );
    let mut longer = p.clone();
    longer.push(0);
    assert!(
        Record::decode(8, X, &longer).is_err(),
        "octets excédentaires"
    );
}

#[test]
fn legacy_and_exact_identities_are_disjoint_for_one_job_id() {
    let mut s = live();
    assert!(!s.push_ref(ex(5), req(1), 1000).unwrap().duplicate);
    // same job_id, same reference: duplicate; other reference (same numeric value 5 in Legacy): conflict
    assert!(s.push_ref(ex(5), req(1), 1001).unwrap().duplicate);
    assert!(s.push_ref(ChannelRef::legacy(5), req(1), 1001).is_err());
    assert!(s.push_ref(ex(6), req(1), 1001).is_err());
    // an Exact job is never reserved by a Legacy claim of the same number
    assert!(s
        .claim_ref(ChannelRef::legacy(5), 150, 1002)
        .unwrap()
        .is_none());
    assert!(s.claim_ref(ex(5), 150, 1002).unwrap().is_some());
}

/// Full replay, prefixes (with resume tick) and snapshot + suffix: state identical to the live one.
fn replay_all(
    log: &[Record],
    snaps: &[(Vec<u8>, usize)],
    marks: &[(usize, u64, String)],
    s: &mut Shard,
    end: u64,
) {
    let c = cfg();
    let mut full = Shard::new(0, c.clone());
    for (i, r) in log.iter().enumerate() {
        full.apply(r)
            .unwrap_or_else(|e| panic!("rejeu refusé au record {i} ({r:?}) : {e}"));
    }
    full.tick(end);
    assert_eq!(view(&mut full, end), view(s, end));
    for (len, at, v) in marks {
        let mut p = Shard::new(0, c.clone());
        for r in &log[..*len] {
            p.apply(r)
                .unwrap_or_else(|e| panic!("préfixe {len} refusé : {e}"));
        }
        p.tick(*at);
        assert_eq!(&view(&mut p, *at), v, "préfixe {len}");
    }
    for (i, (blob, pos)) in snaps.iter().enumerate() {
        let mut p = Shard::from_snapshot(0, c.clone(), blob).unwrap();
        for r in &log[*pos..] {
            p.apply(r)
                .unwrap_or_else(|e| panic!("snapshot {i} + suffixe refusé : {e}"));
        }
        p.tick(end);
        assert_eq!(view(&mut p, end), view(s, end), "snapshot {i}");
    }
}

/// F-R2 on the Exact path: A (Legacy or Exact) finished and purged, clock moved back below `purge_at`, B (Legacy or Exact) created.
fn regress(a: ChannelRef, b: ChannelRef) {
    let mut s = live();
    let (mut log, mut snaps, mut marks) = (vec![], vec![], vec![]);
    s.push_ref(a, req(1), 1000).unwrap();
    finish(&mut s, a, 1000);
    log.extend(s.take_log());
    snaps.push((s.encode_snapshot(), log.len())); // snapshot before purge (terminal trace)
    let purge_at = 1002 + RET;
    s.tick(purge_at + 3);
    assert!(s.get_ref(X, purge_at + 3).is_err(), "trace purgée");
    let back = 1010; // moved back below purge_at
    s.push_ref(b, req(2), back).unwrap();
    log.extend(s.take_log());
    let pushed = log.iter().rev().find_map(|r| match r {
        Record::Push { created_at, .. } | Record::PushExact { created_at, .. } => Some(*created_at),
        _ => None,
    });
    assert_eq!(
        pushed,
        Some(purge_at),
        "tous les chemins de création portent la borne F-R2 (created_at = purge_at)"
    );
    marks.push((log.len(), back, view(&mut s, back)));
    snaps.push((s.encode_snapshot(), log.len())); // snapshot after the creation of B
    finish(&mut s, b, back);
    log.extend(s.take_log());
    marks.push((log.len(), back + 3, view(&mut s, back + 3)));
    replay_all(&log, &snaps, &marks, &mut s, purge_at + 500);
}

#[test]
fn fr2_regression_holds_on_every_creation_path() {
    regress(ChannelRef::legacy(1), ex(1));
    regress(ex(1), ChannelRef::legacy(1));
    regress(ex(1), ex(1));
    regress(ex(1), ex(2));
    regress(ChannelRef::legacy(1), ChannelRef::legacy(2));
}

#[test]
fn reuse_after_purge_preserves_b_and_refuses_stale_reservation_of_a() {
    let mut s = live();
    s.push_ref(ex(1), req(1), 1000).unwrap();
    let ca = s.claim_ref(ex(1), 150, 1001).unwrap().unwrap();
    let ra = tok(&ca);
    s.ack(ra, 1002).unwrap();
    s.tick(1002 + RET + 1);
    s.push_ref(ChannelRef::legacy(1), req(2), 1002 + RET + 2)
        .unwrap();
    let cb = s
        .claim_ref(ChannelRef::legacy(1), 150, 1002 + RET + 3)
        .unwrap()
        .unwrap();
    let before = view(&mut s, 1002 + RET + 4);
    assert!(
        s.ack(ra, 1002 + RET + 4).is_err(),
        "réservation de A refusée sur B"
    );
    assert!(s.extend_lease(ra, 100, 1002 + RET + 4).is_err());
    assert_eq!(view(&mut s, 1002 + RET + 4), before, "B inchangé");
    s.ack(tok(&cb), 1002 + RET + 5).unwrap();
}
