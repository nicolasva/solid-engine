//! C2.4-c3 / D229 (R12-7) : témoin ciblé du contrôle de channel de `cancel_if_inner`. Le contrôle est redondant avec le jeton de
//! naissance pour toute `ObservationRef` produite par `observe_ref` (naissance unique par incarnation, channel immuable) ; il reste
//! une défense en profondeur contre une observation forgée ou corrompue. Ce test forge une observation dont la naissance est exacte
//! mais dont le channel est faux : le shard doit refuser sans muter.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

#[test]
fn forged_channel_with_the_right_birth_is_refused_without_mutation() {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    let mut shard = Shard::new(0, Arc::new(c));
    let (a, b) = (ChannelRef::exact(1).unwrap(), ChannelRef::exact(2).unwrap());
    let req = PushRequest { job_id: 7, channel_id: 0, priority: 0, max_attempts: 2, delay_ms: 0, partition_key: vec![], payload: vec![] };
    shard.push_ref(a, req, 1_000).unwrap();
    let mut obs = shard.observe_ref(a, 7, 1_000).unwrap();
    assert_ne!(obs.birth, 0);
    obs.view.channel = b;
    let e = shard.cancel_if_ref(&obs, 1_001).unwrap_err();
    assert!(e.message.contains("recreated or replaced"), "{e:?}");
    let still = shard.observe_ref(a, 7, 1_002).unwrap();
    assert_eq!(still.view.state, JobState::Ready, "aucune mutation");
    // l'observation légitime, elle, annule
    shard.cancel_if_ref(&still, 1_003).unwrap();
}
