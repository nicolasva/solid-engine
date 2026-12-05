//! P4-c2 / WD6 (D866, D867, D890) : `ClaimNextJob` applique le plafond de réponse de `ClaimBatch`, avant toute mutation.
//! Oracle indépendant du mécanisme testé : image de snapshot (compteurs de réservation, fencing, états, FIFO) et journal
//! de records avant/après le refus, plus `stats`.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

const CAP: usize = 1000;

/// Config volontairement non validée : le plafond est petit, `max_payload_bytes` ne l'est pas, de façon à rendre
/// représentable un job trop gros pour la réponse (état que la récupération refuse désormais).
fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.jobs.retry.jitter = 0.0;
    c.limits.claim_response_max_bytes = CAP;
    c.limits.max_payload_bytes = 1 << 20;
    Arc::new(c)
}

fn req(id: u128, len: usize) -> PushRequest {
    PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 0, delay_ms: 0, partition_key: vec![], payload: vec![id as u8; len] }
}

fn is_too_large(e: &EngineError) -> bool {
    e.code == ErrorCode::PayloadTooLarge && e.message == CLAIM_TOO_LARGE_MSG
}

/// Frontière exacte : la réponse encodée vaut `4 + 48 + payload` ; elle tient si et seulement si elle est <= CAP.
#[test]
fn claim_next_job_boundary_is_exact_and_refusal_has_no_effect() {
    let fits = CAP - CLAIM_BODY_HEADER_BYTES - CLAIMED_JOB_FIXED_BYTES;
    for (delta, ok) in [(-1i64, true), (0, true), (1, false)] {
        let len = (fits as i64 + delta) as usize;
        let mut s = Shard::new(0, cfg());
        s.set_incarnation(1);
        s.push(req(1, len), 10).unwrap();
        s.take_log();
        let (snap, st) = (s.encode_snapshot(), s.stats(Some(1), 10));
        let r = s.claim(1, 1000, 20);
        if ok {
            let c = r.unwrap().expect("tient dans le plafond");
            assert_eq!(c.payload.len(), len);
            assert!(CLAIM_BODY_HEADER_BYTES + CLAIMED_JOB_FIXED_BYTES + c.payload.len() <= CAP);
            continue;
        }
        let e = r.expect_err("limite + 1 : refus explicite, pas un faux vide");
        assert!(is_too_large(&e), "{e:?}");
        assert!(e.is_not_executed(), "preuve d'absence d'effet attendue : {e:?}");
        assert!(s.take_log().is_empty(), "aucun record (lease, fencing) écrit");
        assert_eq!(s.encode_snapshot(), snap, "état du shard inchangé : état, réservation, fencing, séquence");
        let st2 = s.stats(Some(1), 10);
        assert_eq!((st2.ready, st2.claimed), (st.ready, st.claimed));
        // refus répétable et idempotent, sans consommer de compteur
        assert!(is_too_large(&s.claim(1, 1000, 30).unwrap_err()));
        assert_eq!(s.encode_snapshot(), snap);
    }
}

/// Un job représentable derrière un job trop gros n'est pas contourné (FIFO, comme ClaimBatch) et le refus ne devient
/// jamais un faux vide.
#[test]
fn oversized_head_is_never_reported_as_empty() {
    let mut s = Shard::new(0, cfg());
    s.set_incarnation(1);
    s.push(req(1, CAP), 10).unwrap();
    s.push(req(2, 10), 10).unwrap();
    s.take_log();
    for t in 20..25 {
        let r = s.claim(1, 1000, t);
        assert!(matches!(&r, Err(e) if is_too_large(e)), "{r:?}");
    }
    assert!(s.take_log().is_empty());
}
