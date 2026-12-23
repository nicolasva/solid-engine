//! D1339: public semantics of `recover_shard` (non-durable) under Memory / Balanced / Strict configuration.
//! Prints the admissions matrix; identical on reference 0942afdc and the candidate except for documented deviations.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::{NackKind, PushRequest, Reservation};
use solid_engine_storage::recover_shard;
use std::sync::Arc;

#[test]
fn recover_shard_non_durable_admission_matrix() {
    for dur in [Durability::Memory, Durability::Balanced, Durability::Strict] {
        let dir =
            std::env::temp_dir().join(format!("g3b2r1_rs_contract_{dur:?}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut c = Config::default();
        c.engine.shards = 1;
        c.storage.durability = dur;
        let (mut s, _w) = recover_shard(&dir, 0, Arc::new(c)).unwrap();
        let now = solid_engine_core::now_ms();
        let push = s.push(
            PushRequest {
                job_id: 1,
                channel_id: 1,
                priority: 0,
                max_attempts: 3,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1],
            },
            now,
        );
        let claim = s.claim(1, 1000, now);
        let cancel = s.cancel(1, now);
        println!(
            "MATRICE {dur:?} : push={} claim={} cancel={}",
            push.as_ref()
                .map(|_| "ok".to_string())
                .unwrap_or_else(|e| e.message.to_string()),
            claim
                .as_ref()
                .map(|_| "ok".to_string())
                .unwrap_or_else(|e| e.message.to_string()),
            cancel
                .as_ref()
                .map(|_| "ok".to_string())
                .unwrap_or_else(|e| e.message.to_string())
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// D1353/D1369: revised contract (deliberate G3 compatibility break). `recover_shard` returns a recovery shard:
/// durable (Balanced/Strict) = NO external business mutation (Push, Claim, Ack, Nack, Extend, Cancel refused, state unchanged);
/// Memory = Push and Cancel unchanged (accepted), Claim/Ack/Nack/Extend refused (`shard_not_operational`).
#[test]
fn recover_shard_contract_g3() {
    for dur in [Durability::Memory, Durability::Balanced, Durability::Strict] {
        let dir = std::env::temp_dir().join(format!("g3b2r1_rs_g3_{dur:?}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut c = Config::default();
        c.engine.shards = 1;
        c.storage.durability = dur;
        let (mut s, _w) = recover_shard(&dir, 0, Arc::new(c)).unwrap();
        let now = solid_engine_core::now_ms();
        let r = Reservation {
            job_id: 1,
            reservation_id: 1,
            fencing_token: 1,
        };
        let msg = |e: solid_engine_core::EngineError| e.message.to_string();
        let push = s.push(
            PushRequest {
                job_id: 1,
                channel_id: 1,
                priority: 0,
                max_attempts: 3,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1],
            },
            now,
        );
        let claim = s.claim(1, 1000, now).map(|_| ()).map_err(msg);
        let ack = s.ack(r, now).map_err(msg);
        let nack = s
            .nack(r, NackKind::Retry { delay_ms: None }, now)
            .map_err(msg);
        let ext = s.extend_lease(r, 1000, now).map(|_| ()).map_err(msg);
        let cancel = s.cancel(1, now);
        for (op, v) in [
            ("claim", &claim),
            ("ack", &ack),
            ("nack", &nack),
            ("extend", &ext),
        ] {
            assert_eq!(
                v.as_ref().unwrap_err(),
                "shard_not_operational",
                "{dur:?} {op}"
            );
        }
        if dur == Durability::Memory {
            assert!(
                push.is_ok() && cancel.is_ok(),
                "Memory inchangé : Push et Cancel acceptés"
            );
        } else {
            assert_eq!(
                push.unwrap_err().message,
                "shard_not_established",
                "{dur:?} push"
            );
            assert_eq!(
                cancel.unwrap_err().message,
                "shard_not_established",
                "{dur:?} cancel"
            );
            s.set_logging(true);
            assert!(
                s.take_log().is_empty(),
                "{dur:?} : aucun enregistrement produit par les refus"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
