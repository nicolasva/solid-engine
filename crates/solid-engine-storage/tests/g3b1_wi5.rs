//! WI-5 (D1152) : relation preuve durable → émission du jeton → établissement → admission, avec injection d'échec de synchronisation.
//! Balanced et Strict. Les points d'injection sont ceux du protocole d'établissement (write, sync_file, rename, sync_dir, after_sync_dir).
//! La variable d'environnement d'injection est globale au processus : un seul test, séquentiel, dans ce binaire.
#![cfg(feature = "snapshot-fault-injection")]
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::incarnation::DURABLE_GRANTS_ISSUED;
use solid_engine_core::*;
use solid_engine_storage::recover_shard_durable;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const T0: u64 = 1_700_000_000_000;

fn cfg(d: Durability) -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = d;
    Arc::new(c)
}

fn req() -> PushRequest {
    PushRequest { job_id: 1, channel_id: 1, priority: 0, max_attempts: 2, delay_ms: 0, partition_key: b"k".to_vec(), payload: vec![1; 4] }
}

#[test]
fn wi5_no_exploitable_authority_without_durable_proof() {
    for dur in [Durability::Strict, Durability::Balanced] {
        for point in ["write", "sync_file", "rename", "sync_dir", "after_sync_dir"] {
            let dir = std::env::temp_dir().join(format!("g3b1_wi5_{:?}_{point}_{}", dur, std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let before = DURABLE_GRANTS_ISSUED.load(Ordering::SeqCst);

            // 1. échec injecté : aucune autorité émise, aucun shard (donc aucune admission) retourné.
            std::env::set_var("SOLID_ENGINE_TEST_INC_FAULT", format!("{point}:err"));
            let r = recover_shard_durable(&dir, 0, cfg(dur));
            std::env::remove_var("SOLID_ENGINE_TEST_INC_FAULT");
            assert!(r.is_err(), "{dur:?}/{point} : l'établissement doit échouer");
            assert_eq!(DURABLE_GRANTS_ISSUED.load(Ordering::SeqCst), before, "{dur:?}/{point} : AUCUNE autorité durable ne doit être émise");
            if matches!(point, "write" | "sync_file") {
                assert!(!dir.join("INCARNATION").exists(), "{dur:?}/{point} : aucune preuve publiée avant rename");
            }
            drop(r);

            // 2. sans injection : preuve → jeton (+1) → établissement → admission avec jetons portant l'incarnation.
            let (mut shard, _wal) = recover_shard_durable(&dir, 0, cfg(dur)).expect("réouverture sans faute");
            assert_eq!(DURABLE_GRANTS_ISSUED.load(Ordering::SeqCst), before + 1, "{dur:?}/{point} : exactement une autorité émise");
            let inc = shard.incarnation();
            assert!(inc >= 1);
            assert!(dir.join("INCARNATION").exists(), "la preuve durable existe avant l'admission");
            let now = solid_engine_core::now_ms();
            shard.push(req(), now).unwrap();
            let c = shard.claim(1, 1000, now).unwrap().unwrap();
            assert_eq!(incarnation::token_incarnation(c.fencing_token), inc);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
