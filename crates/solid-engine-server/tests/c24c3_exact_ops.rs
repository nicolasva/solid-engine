//! C2.4-c3 / c3-c: internal Exact operations (Push, ClaimMany) via `Engine::push_ref` / `try_claim_many_ref`. Logic and persistence
//! on test directories; no Exact network frame exists yet.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Engine;
use std::path::PathBuf;

fn cfg(root: Option<&PathBuf>, shards: usize, mode: Durability) -> Config {
    let mut c = Config::default();
    c.engine.shards = shards;
    c.storage.durability = mode;
    c.storage.data_dir = root.map(|r| r.to_string_lossy().into());
    c
}
fn tmp(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-c3ops-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}
fn req(id: u128, key: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 2,
        delay_ms: 0,
        partition_key: key.to_vec(),
        payload: vec![7; 4],
    }
}
const BIG: usize = 1 << 20;

#[test]
fn exact_and_legacy_with_same_numeric_id_are_isolated_across_shards() {
    let e = Engine::start(cfg(None, 4, Durability::Memory)).unwrap();
    let ex = e.resolve_channel("billing", true).unwrap(); // Exact(1)
    let lg = ChannelRef::legacy(1);
    for i in 1..=40u128 {
        e.push_ref(ex, req(i, b"")).unwrap();
        e.push_ref(lg, req(1000 + i, b"")).unwrap();
    }
    let got = e.try_claim_many_ref(ex, 1000, 100, BIG).unwrap();
    assert_eq!(got.len(), 40);
    assert!(
        got.iter().all(|j| (1..=40).contains(&j.job_id)),
        "aucun job Legacy sur un claim Exact"
    );
    let leg = e.try_claim_many_ref(lg, 1000, 100, BIG).unwrap();
    assert_eq!(leg.len(), 40);
    assert!(
        leg.iter().all(|j| j.job_id > 1000),
        "aucun job Exact sur un claim Legacy"
    );
    let legacy_api = e.try_claim_many_within(1, 1000, 10, BIG).unwrap();
    assert!(
        legacy_api.is_empty(),
        "l'API Legacy n'atteint jamais l'identité Exact"
    );
    // the ACK relies on the full reservation identity, without a channel
    for j in &got {
        e.ack(Reservation {
            job_id: j.job_id,
            reservation_id: j.reservation_id,
            fencing_token: j.fencing_token,
        })
        .unwrap();
    }
    e.shutdown();
}

#[test]
fn unpublished_exact_reference_is_refused_without_effect() {
    let e = Engine::start(cfg(None, 2, Durability::Memory)).unwrap();
    let _ = e.resolve_channel("a", true).unwrap();
    let ghost = ChannelRef::exact(2).unwrap();
    assert_eq!(
        e.push_ref(ghost, req(1, b"k")).unwrap_err().code,
        ErrorCode::BadRequest
    );
    assert_eq!(
        e.try_claim_many_ref(ghost, 1000, 10, BIG).unwrap_err().code,
        ErrorCode::BadRequest
    );
    assert!(e.get(1).is_err(), "aucun job créé");
    // once published, the identifier becomes usable
    let b = e.resolve_channel("b", true).unwrap();
    assert_eq!(b, ghost);
    e.push_ref(ghost, req(1, b"k")).unwrap();
    e.shutdown();
}

#[test]
fn auto_id_duplicate_and_conflict_rules_hold_for_exact() {
    let e = Engine::start(cfg(None, 2, Durability::Memory)).unwrap();
    let a = e.resolve_channel("a", true).unwrap();
    let o = e.push_ref(a, req(0, b"")).unwrap();
    assert!(o.job_id != 0 && !o.duplicate);
    let d = e.push_ref(a, req(5, b"k")).unwrap();
    assert!(!d.duplicate);
    assert!(
        e.push_ref(a, req(5, b"k")).unwrap().duplicate,
        "même id, même channel : doublon"
    );
    e.shutdown();
    // Shard-local id uniqueness (D2-local, no global index): the cross-channel conflict is detected only on the same shard.
    let e = Engine::start(cfg(None, 1, Durability::Memory)).unwrap();
    let (a, b) = (
        e.resolve_channel("a", true).unwrap(),
        e.resolve_channel("b", true).unwrap(),
    );
    e.push_ref(a, req(5, b"k")).unwrap();
    assert!(
        e.push_ref(b, req(5, b"k")).is_err(),
        "même shard, même id, autre channel : conflit sans effet"
    );
    assert!(e.try_claim_many_ref(b, 1000, 10, BIG).unwrap().is_empty());
    e.shutdown();
}

#[test]
fn exact_jobs_survive_restart_in_strict_mode() {
    let root = tmp("strict");
    let e = Engine::start(cfg(Some(&root), 2, Durability::Strict)).unwrap();
    let ch = e.resolve_channel("billing", true).unwrap();
    for i in 1..=6u128 {
        e.push_ref(ch, req(i, b"")).unwrap();
    }
    e.shutdown();
    drop(e);
    let e2 = Engine::start(cfg(Some(&root), 2, Durability::Strict)).unwrap();
    assert_eq!(e2.resolve_channel("billing", false).unwrap(), ch);
    let got = e2.try_claim_many_ref(ch, 1000, 10, BIG).unwrap();
    assert_eq!(
        got.len(),
        6,
        "les jobs Exact durables sont rejoués et réservables"
    );
    assert!(e2
        .try_claim_many_within(1, 1000, 10, BIG)
        .unwrap()
        .is_empty());
    e2.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn legacy_ref_goes_through_the_historical_path() {
    let e = Engine::start(cfg(None, 2, Durability::Memory)).unwrap();
    let lg = ChannelRef::legacy(9);
    e.push_ref(lg, req(1, b"k")).unwrap();
    let got = e.try_claim_many_within(9, 1000, 5, BIG).unwrap();
    assert_eq!(got.len(), 1);
    e.shutdown();
}

/// D194: an Exact directory created with N shards is refused with a different number of shards; no job is moved or mutated.
#[test]
fn exact_directory_is_refused_with_a_different_shard_count() {
    let root = tmp("shardcfg");
    let e = Engine::start(cfg(Some(&root), 4, Durability::Strict)).unwrap();
    let ch = e.resolve_channel("billing", true).unwrap();
    for i in 1..=8u128 {
        e.push_ref(ch, req(i, b"")).unwrap();
    }
    e.shutdown();
    drop(e);
    assert!(
        Engine::start(cfg(Some(&root), 2, Durability::Strict)).is_err(),
        "configuration de shards incompatible refusée"
    );
    let e = Engine::start(cfg(Some(&root), 4, Durability::Strict)).unwrap();
    assert_eq!(
        e.try_claim_many_ref(ch, 1000, 100, BIG).unwrap().len(),
        8,
        "données intactes après le refus"
    );
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}
