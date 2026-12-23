//! P4-c2 / WD6 (D891): invariant S(real encoded response) <= R(capacity reserved by `claim_reserve`), measured on the
//! bytes actually produced by the protocol encoder (full frame: header + body + CRC), not by the formula.
use super::*;
use solid_engine_protocol::{append_frame, DispatchBody};

fn cfg_of(max_payload: usize, cap: usize) -> Config {
    let mut c = Config::default();
    c.limits.max_payload_bytes = max_payload;
    c.limits.claim_response_max_bytes = cap;
    assert!(
        c.validate().is_ok(),
        "configuration d'essai valide : {max_payload} {cap}"
    );
    c
}

fn job(len: usize) -> ClaimedJob {
    ClaimedJob {
        job_id: u128::MAX,
        reservation_id: u64::MAX,
        fencing_token: u64::MAX,
        lease_deadline: u64::MAX,
        attempts: u32::MAX,
        payload: vec![0xAB; len],
    }
}

fn wire(f: &Frame) -> usize {
    let mut v = Vec::new();
    append_frame(&mut v, f);
    v.len()
}

const CONFIGS: [(usize, usize); 5] = [
    (0, 52),
    (1, 4096),
    (4096, 4148),
    (1 << 20, 4 << 20),
    (1 << 20, 1 << 20 | 52),
];

#[test]
fn single_claim_actual_wire_size_never_exceeds_reservation() {
    for (maxp, cap) in CONFIGS {
        let cfg = cfg_of(maxp, cap);
        for req in [
            Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 1,
                wait_ms: 0,
            },
            Request::ClaimNextJobExact {
                channel: solid_engine_core::channel_ref::ChannelRef::legacy(1),
                lease_ms: 1,
                wait_ms: 0,
            },
        ] {
            let r = claim_reserve(&cfg, &req);
            for len in [0, 1, maxp.saturating_sub(1), maxp]
                .into_iter()
                .filter(|l| *l <= maxp)
            {
                let resp = Response::Claim(Some(job(len)));
                let s = wire(&resp.to_frame(req.msg_type(), u64::MAX));
                assert!(s <= r, "cfg=({maxp},{cap}) len={len} : S={s} > R={r}");
                assert!(s <= resp_cost(&resp), "resp_cost sous-estime : S={s}");
                if len == maxp {
                    assert!(r - s <= 4, "réservation exacte à 4 octets près (marge du compteur de corps) : R={r} S={s}");
                }
            }
            // ceiling refusal / no job: the error response also fits in the reservation
            for e in [
                EngineError::not_executed(ErrorCode::PayloadTooLarge, CLAIM_TOO_LARGE_MSG),
                EngineError::new(ErrorCode::Internal, "x"),
            ] {
                let s = wire(&Response::Error(e).to_frame(req.msg_type(), 1));
                assert!(s <= r || r == 0, "erreur S={s} R={r}");
            }
            assert!(wire(&Response::Claim(None).to_frame(req.msg_type(), 1)) <= r);
        }
    }
}

#[test]
fn batch_and_dispatch_actual_wire_size_never_exceeds_reservation() {
    for (maxp, cap) in CONFIGS {
        let cfg = cfg_of(maxp, cap);
        let budget = cap - CLAIM_BODY_HEADER_BYTES;
        for max in [1u32, 2, 7, 1000, u32::MAX] {
            let req = Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 1,
                max,
                wait_ms: 0,
            };
            let r = claim_reserve(&cfg, &req);
            for len in [0, 1, maxp.saturating_sub(1), maxp]
                .into_iter()
                .filter(|l| *l <= maxp)
            {
                // largest number of jobs that the request and the ceiling allow
                let n = (max.min(MAX_BATCH) as usize).min(budget / (CLAIMED_JOB_FIXED_BYTES + len));
                if n == 0 {
                    continue;
                }
                let jobs: Vec<ClaimedJob> = (0..n).map(|_| job(len)).collect();
                let s = wire(&Response::ClaimBatch(jobs.clone()).to_frame(msg::CLAIM_BATCH, 1));
                assert!(
                    s <= r,
                    "batch cfg=({maxp},{cap}) max={max} len={len} n={n} : S={s} > R={r}"
                );
                let mut d = DispatchBody::new();
                for j in &jobs {
                    let m = ClaimMeta {
                        job_id: j.job_id,
                        reservation_id: j.reservation_id,
                        fencing_token: j.fencing_token,
                        lease_deadline: j.lease_deadline,
                        attempts: j.attempts,
                    };
                    d.push(&m, &j.payload);
                }
                let s = wire(&d.into_frame(1));
                assert!(
                    s <= r,
                    "dispatch cfg=({maxp},{cap}) max={max} len={len} n={n} : S={s} > R={r}"
                );
            }
        }
    }
}

/// 32 MiB boundary: the reservation never exceeds the ceiling + frame, without arithmetic overflow.
#[test]
fn reservation_at_32mib_boundary_is_bounded() {
    let cap = solid_engine_core::config::MAX_CLAIM_RESPONSE_MAX_BYTES;
    let cfg = cfg_of(cap - CLAIM_BODY_HEADER_BYTES - CLAIMED_JOB_FIXED_BYTES, cap);
    let frame = solid_engine_protocol::HEADER_LEN + 4;
    let one = claim_reserve(
        &cfg,
        &Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 1,
            wait_ms: 0,
        },
    );
    assert!(one <= cap + frame + 1, "R={one}");
    assert_eq!(one, cap - CLAIM_BODY_HEADER_BYTES + frame + 1);
    let batch = claim_reserve(
        &cfg,
        &Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 1,
            max: u32::MAX,
            wait_ms: 0,
        },
    );
    assert_eq!(batch, cap + frame);
    let len = cap - CLAIM_BODY_HEADER_BYTES - CLAIMED_JOB_FIXED_BYTES;
    let s = wire(&Response::Claim(Some(job(len))).to_frame(msg::CLAIM_NEXT_JOB, 1));
    assert!(s <= one, "S={s} R={one}");
}

/// D904: a capacity still held is never reassigned; it becomes available again only on release.
#[test]
fn held_capacity_is_not_reallocated_until_released() {
    let q = Arc::new(OutQueue {
        depth: std::sync::atomic::AtomicUsize::new(0),
        bytes: std::sync::atomic::AtomicUsize::new(0),
        byte_limit: 3 * 16_457,
        closed: std::sync::atomic::AtomicBool::new(false),
        limit: 8192,
        mu: Mutex::new(()),
        cv: Condvar::new(),
        need: Default::default(),
        stats: Default::default(),
    });
    let out = Out(std::sync::mpsc::channel().0, q.clone());
    let a = out.try_reserve_up_to(16_457, 16_457).expect("1");
    let b = out.try_reserve_up_to(16_457, 16_457).expect("2");
    let c = out.try_reserve_up_to(16_457, 16_457).expect("3");
    assert!(
        out.try_reserve_up_to(16_457, 16_457).is_none(),
        "capacité détenue réattribuée"
    );
    assert!(
        !q.try_reserve(1) || {
            q.release(1);
            false
        },
        "aucun octet libre tant que tout est détenu"
    );
    drop(b);
    let d = out
        .try_reserve_up_to(16_457, 16_457)
        .expect("restituée puis réattribuée");
    assert!(out.try_reserve_up_to(16_457, 16_457).is_none());
    drop((a, c, d));
    assert_eq!(
        q.bytes.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "toute capacité restituée"
    );
}
