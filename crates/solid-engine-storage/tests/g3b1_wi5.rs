//! WI-5 (D1152): durable proof → token emission → establishment → admission relation, with sync failure injection.
//! Balanced and Strict. The injection points are those of the establishment protocol (write, sync_file, rename, sync_dir, after_sync_dir).
//! The injection environment variable is process-global: a single, sequential test in this binary.
#![cfg(feature = "snapshot-fault-injection")]
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_storage::recover_shard_durable;
use std::sync::Arc;

fn cfg(d: Durability) -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = d;
    Arc::new(c)
}

fn req() -> PushRequest {
    PushRequest {
        job_id: 1,
        channel_id: 1,
        priority: 0,
        max_attempts: 2,
        delay_ms: 0,
        partition_key: b"k".to_vec(),
        payload: vec![1; 4],
    }
}

#[test]
fn wi5_no_exploitable_authority_without_durable_proof() {
    for dur in [Durability::Strict, Durability::Balanced] {
        for point in ["write", "sync_file", "rename", "sync_dir", "after_sync_dir"] {
            let root = std::env::temp_dir().join(format!(
                "g3b1_wi5_{:?}_{point}_{}",
                dur,
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&root);
            let dir = root.join("shard-0");
            std::fs::create_dir_all(&dir).unwrap();
            let auth = solid_engine_core::incarnation::DirAuthority::acquire(&root).unwrap();

            // 1. injected failure: no authority emitted, no shard (hence no admission) returned.
            std::env::set_var("SOLID_ENGINE_TEST_INC_FAULT", format!("{point}:err"));
            let r = recover_shard_durable(&auth, &dir, 0, cfg(dur));
            std::env::remove_var("SOLID_ENGINE_TEST_INC_FAULT");
            assert!(r.is_err(), "{dur:?}/{point} : l'établissement doit échouer");
            if matches!(point, "write" | "sync_file") {
                assert!(
                    !dir.join("INCARNATION").exists(),
                    "{dur:?}/{point} : aucune preuve publiée avant rename"
                );
            }
            drop(r);

            // 2. without injection: proof → token (+1) → establishment → admission with tokens carrying the incarnation.
            let (mut shard, _wal) =
                recover_shard_durable(&auth, &dir, 0, cfg(dur)).expect("réouverture sans faute");
            let inc = shard.incarnation();
            assert!(inc >= 1);
            let on_disk = solid_engine_storage::incarnation::decode(
                0,
                &std::fs::read(dir.join("INCARNATION")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                on_disk, inc,
                "l'incarnation du shard est exactement celle de la preuve durable"
            );
            assert!(
                dir.join("INCARNATION").exists(),
                "la preuve durable existe avant l'admission"
            );
            let now = solid_engine_core::now_ms();
            shard.push(req(), now).unwrap();
            let c = shard.claim(1, 1000, now).unwrap().unwrap();
            assert_eq!(incarnation::token_incarnation(c.fencing_token), inc);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
