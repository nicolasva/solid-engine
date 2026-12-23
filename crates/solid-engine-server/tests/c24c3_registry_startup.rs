//! C2.4-c3 / D128: the server wires the validated CHANNELS registry into each shard's recovery.
//! Logic witnesses on test directories; no physical qualification.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Engine;
use solid_engine_storage::channels::{ChannelRegistry, Resolved};
use solid_engine_storage::{lock_data_dir, recover_shard_durable_exact, ExactValidator};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn tmp(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-c3reg-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(root: &Path) -> Config {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Strict;
    c.storage.data_dir = Some(root.to_string_lossy().into());
    c
}

fn req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 2,
        delay_ms: 0,
        partition_key: b"k".to_vec(),
        payload: vec![1; 5],
    }
}

/// Writes a shard-0 WAL containing PushExact to channels 1 and `extra`, with a registry publishing `published` names.
fn build(root: &Path, published: &[&str], extra: u32) {
    let lock = lock_data_dir(root, 1).unwrap();
    let reg = Arc::new(ChannelRegistry::open(&lock, root, 1, 100).unwrap());
    let mut first = None;
    for n in published {
        let (Resolved::Created(r) | Resolved::Existing(r)) = reg.resolve_or_create(n).unwrap();
        first.get_or_insert(r);
    }
    let ids = [1u32, extra];
    let v: ExactValidator =
        Arc::new(move |c| ids.iter().any(|&i| ChannelRef::exact(i).unwrap() == c));
    let (mut s, mut w) = recover_shard_durable_exact(
        &lock.authority(),
        &root.join("shard-0"),
        0,
        Arc::new(cfg(root)),
        v,
    )
    .unwrap();
    s.set_logging(true);
    s.push_ref(first.unwrap(), req(1), now_ms()).unwrap();
    s.push_ref(ChannelRef::exact(extra).unwrap(), req(2), now_ms())
        .unwrap();
    let recs = s.take_log();
    w.append(&recs).unwrap();
    w.sync().unwrap();
    drop(w);
    solid_engine_storage::engine_gen::publish(root, 1).unwrap();
}

#[test]
fn server_recovers_exact_wal_when_every_reference_is_published() {
    let root = tmp("ok");
    build(&root, &["a", "b"], 2);
    let e =
        Engine::start(cfg(&root)).expect("toutes les références sont publiées : démarrage accepté");
    assert_eq!(e.channel_registry().unwrap().len(), 2);
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn server_refuses_wal_referencing_an_unpublished_channel() {
    let root = tmp("unpub");
    build(&root, &["a"], 2);
    let err = Engine::start(cfg(&root))
        .err()
        .expect("référence Exact 2 non publiée : refus");
    assert!(err.contains("absente du registre CHANNELS"), "{err}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn legacy_directory_keeps_working_without_registry_marker() {
    let root = tmp("legacy");
    let e = Engine::start(cfg(&root)).expect("usage legacy inchangé");
    assert_eq!(e.channel_registry().unwrap().len(), 0);
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn resolve_channel_is_durable_bijective_and_survives_restart() {
    let root = tmp("resolve");
    let e = Engine::start(cfg(&root)).unwrap();
    assert!(
        e.resolve_channel("billing", false).is_err(),
        "résolution seule : jamais de création"
    );
    let a = e.resolve_channel("billing", true).unwrap();
    let b = e.resolve_channel("emails", true).unwrap();
    assert_ne!(a, b);
    assert_eq!(e.resolve_channel("billing", true).unwrap(), a, "idempotent");
    assert_eq!(e.resolve_channel("billing", false).unwrap(), a);
    assert!(e.resolve_channel("", true).is_err(), "nom invalide refusé");
    e.shutdown();
    drop(e);
    let e2 = Engine::start(cfg(&root)).unwrap();
    assert_eq!(e2.resolve_channel("billing", false).unwrap(), a);
    assert_eq!(e2.resolve_channel("emails", false).unwrap(), b);
    let c = e2.resolve_channel("third", true).unwrap();
    assert!(c != a && c != b, "aucun identifiant réutilisé");
    e2.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn memory_mode_has_volatile_registry_without_files() {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.storage.data_dir = None;
    let e = Engine::start(c).unwrap();
    let a = e.resolve_channel("x", true).unwrap();
    let b = e.resolve_channel("y", true).unwrap();
    assert!(
        a != b
            && e.resolve_channel("x", true).unwrap() == a
            && e.resolve_channel("z", false).is_err()
    );
    let reg = e.channel_registry().unwrap();
    assert!(
        reg.is_published(a)
            && reg.is_published(b)
            && !reg.is_published(ChannelRef::exact(3).unwrap())
            && !reg.is_published(ChannelRef::legacy(1))
    );
    e.shutdown();
}

/// D174/D175: every observable identifier (lookup or creation return) is already published for lock-free validation.
#[test]
fn published_mark_is_never_behind_an_observable_reference() {
    let reg = Arc::new(ChannelRegistry::in_memory(10_000));
    let mut hs = vec![];
    for t in 0..4 {
        let r = reg.clone();
        hs.push(std::thread::spawn(move || {
            for i in 0..500 {
                let name = format!("c{}", (i * 4 + t) % 700);
                let got = match r.resolve_or_create(&name).unwrap() {
                    Resolved::Created(x) | Resolved::Existing(x) => x,
                };
                assert!(r.is_published(got), "référence rendue mais non publiée");
                let seen = r.lookup(&format!("c{}", (i + t) % 700));
                if let Some(x) = seen {
                    assert!(r.is_published(x));
                }
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    assert_eq!(reg.len(), 700);
    assert!(!reg.is_published(ChannelRef::exact(701).unwrap()));
}
