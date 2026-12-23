//! C2.4-c3 / D130, D133, D134 : routing by reference. Legacy unchanged; Exact stable; placement collision without identity merging.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

#[test]
fn legacy_routing_is_bit_identical_to_shard_for() {
    for id in [0u16, 1, 2, 77, 65535] {
        for key in [&b""[..], b"k", b"partition-42"] {
            for n in [1usize, 2, 3, 8, 16] {
                assert_eq!(
                    shard_for_ref(ChannelRef::legacy(id), key, n),
                    shard_for(id, key, n)
                );
            }
        }
    }
}

#[test]
fn exact_routing_is_deterministic_in_range_and_not_the_legacy_placement() {
    let n = 8;
    let mut differs = 0;
    for id in 1..=200u32 {
        let r = ChannelRef::exact(id).unwrap();
        let s = shard_for_ref(r, b"k", n);
        assert!(s < n);
        assert_eq!(s, shard_for_ref(r, b"k", n));
        if s != shard_for(id as u16, b"k", n) {
            differs += 1;
        }
    }
    assert!(differs > 0, "espaces de placement séparés");
    // frozen values: any change to the hash changes the placement of existing data
    let got: Vec<usize> = (1..=6u32)
        .map(|i| shard_for_ref(ChannelRef::exact(i).unwrap(), b"key", 16))
        .collect();
    assert_eq!(
        got, FROZEN_EXACT_PLACEMENT,
        "placement Exact modifié : {got:?}"
    );
}
const FROZEN_EXACT_PLACEMENT: [usize; 6] = [4, 5, 6, 7, 0, 1];

#[test]
fn placement_collision_never_merges_identities() {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    let mut s = Shard::new(0, Arc::new(c));
    s.set_incarnation(1);
    let (x, y, l) = (
        ChannelRef::exact(1).unwrap(),
        ChannelRef::exact(2).unwrap(),
        ChannelRef::legacy(1),
    );
    let req = |id: u128| PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 2,
        delay_ms: 0,
        partition_key: b"k".to_vec(),
        payload: vec![1],
    };
    let t = 1_700_000_000_000;
    s.push_ref(x, req(1), t).unwrap();
    s.push_ref(y, req(2), t).unwrap();
    s.push_ref(l, req(3), t).unwrap();
    assert_eq!(s.get_ref(1, t).unwrap().channel, x);
    assert_eq!(s.get_ref(2, t).unwrap().channel, y);
    assert_eq!(s.get_ref(3, t).unwrap().channel, l);
    let c = s.claim_ref(y, 100, t).unwrap().unwrap();
    assert_eq!(
        c.job_id, 2,
        "un claim sur Exact(2) ne rend jamais un job Exact(1) ni Legacy(1)"
    );
    assert!(s.claim_ref(y, 100, t).unwrap().is_none());
}
