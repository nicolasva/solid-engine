//! G3-a2 (D1124–D1127): witnesses WI-1 to WI-7 of the restriction of the incarnation API (`IncarnationGrant`).
//! Additive: no historical test modified. This file is compiled with the `test-support` feature (dev-dependency of the crate).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::incarnation::{GrantError, IncarnationGrant};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    Arc::new(c)
}

fn req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; 8],
    }
}

fn durable_grant(shard: u16, inc: u32) -> IncarnationGrant {
    IncarnationGrant::for_test_durable(shard, inc).unwrap()
}

/// WI-1: a second establishment is refused and the incarnation stays unchanged.
#[test]
fn wi1_second_establishment_refused() {
    let mut s = Shard::new(2, cfg());
    s.establish_incarnation(durable_grant(2, 5)).unwrap();
    assert_eq!(
        s.establish_incarnation(durable_grant(2, 9)),
        Err(GrantError::AlreadyEstablished)
    );
    assert_eq!(s.incarnation(), 5);
    // Decrease: refused too.
    assert_eq!(
        s.establish_incarnation(durable_grant(2, 1)),
        Err(GrantError::AlreadyEstablished)
    );
    assert_eq!(s.incarnation(), 5);
}

/// WI-2: incarnation 0 cannot be issued.
#[test]
fn wi2_zero_unissuable() {
    assert_eq!(
        IncarnationGrant::for_test_durable(0, 0).unwrap_err(),
        GrantError::Zero
    );
}

/// WI-3: establishment refused after the first fencing token is issued (admissions open); state unchanged.
#[test]
fn wi3_refused_after_admissions_open() {
    let mut s = Shard::new(0, cfg());
    // Historical shard (incarnation 0, operational): a reservation issues a fencing token.
    s.push(req(1), 1000).unwrap();
    let r = s.claim(1, 1000, 1000).unwrap();
    assert!(r.is_some());
    assert_eq!(
        s.establish_incarnation(durable_grant(0, 3)),
        Err(GrantError::AdmissionsOpen)
    );
    assert_eq!(s.incarnation(), 0);
}

/// WI-3b: establishment before any admission: accepted, then the tokens carry the incarnation.
#[test]
fn wi3b_before_admissions_accepted() {
    let mut s = Shard::new(0, cfg());
    s.establish_incarnation(durable_grant(0, 3)).unwrap();
    s.push(req(1), 1000).unwrap();
    let c = s.claim(1, 1000, 1000).unwrap().unwrap();
    assert_eq!(incarnation::token_incarnation(c.fencing_token), 3);
}

/// WI-4 (binding to the shard): token issued for another shard refused.
#[test]
fn wi4_shard_binding() {
    let mut s = Shard::new(1, cfg());
    assert_eq!(
        s.establish_incarnation(durable_grant(2, 4)),
        Err(GrantError::ShardMismatch)
    );
    assert_eq!(s.incarnation(), 0);
}

/// WI-4b: Memory: crate-local token, non-zero, valid base, a single incarnation per shard.
#[test]
fn wi4b_memory_grant() {
    let (g, base) = IncarnationGrant::memory(0).unwrap();
    assert!(g.incarnation() >= 1 && !g.is_durable());
    assert!((1..(1 << 47)).contains(&base));
    let mut s = Shard::new(0, cfg());
    s.establish_incarnation(g).unwrap();
}

/// WI-6: AD-5 unchanged: a rebuilt non-operational shard refuses claim as long as nothing is established.
#[test]
fn wi6_recovered_only_refuses_until_established() {
    let mut s = Shard::new(0, cfg());
    s.mark_recovered_only(); // incarnation 0: rebuilt
    s.push(req(1), 1000).unwrap();
    assert!(s.claim(1, 1000, 1000).is_err());
    s.establish_incarnation(durable_grant(0, 1)).unwrap();
    assert!(s.claim(1, 1000, 1000).unwrap().is_some());
}

/// WI-7 (discriminating negative control): the historical API `set_incarnation` (reserved to `test-support`) accepts the
/// decrease 5 → 1; the production API refuses it (WI-1). The witness would fail if WI-1 accepted the decrease.
#[test]
fn wi7_legacy_api_accepts_downgrade_production_api_does_not() {
    let mut legacy = Shard::new(0, cfg());
    legacy.set_incarnation(5);
    legacy.set_incarnation(1);
    assert_eq!(
        legacy.incarnation(),
        1,
        "témoin : l'ancienne API permet la baisse"
    );
    let mut prod = Shard::new(0, cfg());
    prod.establish_incarnation(durable_grant(0, 5)).unwrap();
    assert!(prod.establish_incarnation(durable_grant(0, 1)).is_err());
    assert_eq!(prod.incarnation(), 5);
}
