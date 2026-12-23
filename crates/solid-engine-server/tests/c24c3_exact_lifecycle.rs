//! C2.4-c3-f: Exact lifecycle. Ack/AckBatch/Nack/Extend reuse the historical operations (full reservation
//! identity, without channel); Exact Get/Cancel/Stats are bounded to the `(channel, job_id)` scope.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::{Engine, Server};

fn engine(shards: usize) -> std::sync::Arc<Engine> {
    let mut c = Config::default();
    c.engine.shards = shards;
    c.storage.durability = Durability::Memory;
    Engine::start(c).unwrap()
}
fn req(id: u128, key: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: key.to_vec(),
        payload: vec![1],
    }
}
fn res(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}
/// Two partition keys that place the channel on two different shards.
fn two_keys(ch: ChannelRef, shards: usize) -> (Vec<u8>, Vec<u8>) {
    let a = b"k0".to_vec();
    for i in 1..200u32 {
        let b = format!("k{i}").into_bytes();
        if shard_for_ref(ch, &a, shards) != shard_for_ref(ch, &b, shards) {
            return (a, b);
        }
    }
    panic!("aucune clé sur un autre shard");
}
const BIG: usize = 1 << 20;

#[test]
fn get_and_cancel_are_scoped_to_the_exact_channel() {
    let e = engine(4);
    let a = e.resolve_channel("a", true).unwrap();
    let b = e.resolve_channel("b", true).unwrap();
    e.push_ref(a, req(5, b"")).unwrap();
    assert_eq!(e.get_ref(a, 5).unwrap().channel, a);
    assert_eq!(
        e.get_ref(b, 5).unwrap_err().code,
        ErrorCode::NotFound,
        "le job d'un autre channel n'est jamais retourné"
    );
    assert_eq!(e.cancel_ref(b, 5).unwrap_err().code, ErrorCode::NotFound);
    assert_eq!(
        e.get_ref(a, 5).unwrap().state,
        JobState::Ready,
        "aucune mutation par le mauvais channel"
    );
    // the Legacy API does not reach an Exact job (explicit error, never the job, never a mutation)
    assert!(e.get(5).is_err());
    assert!(e.cancel(5).is_err());
    assert_eq!(e.get_ref(a, 5).unwrap().state, JobState::Ready);
    e.cancel_ref(a, 5).unwrap();
    assert_eq!(e.get_ref(a, 5).unwrap().state, JobState::Cancelled);
    assert_eq!(
        e.cancel_ref(a, 5).unwrap_err().code,
        ErrorCode::InvalidState
    );
    assert_eq!(e.get_ref(a, 404).unwrap_err().code, ErrorCode::NotFound);
    let ghost = ChannelRef::exact(9).unwrap();
    assert_eq!(
        e.get_ref(ghost, 5).unwrap_err().code,
        ErrorCode::BadRequest,
        "référence non publiée refusée avant toute lecture"
    );
    assert_eq!(
        e.cancel_ref(ghost, 5).unwrap_err().code,
        ErrorCode::BadRequest
    );
    e.shutdown();
}

#[test]
fn same_job_id_in_the_same_exact_channel_on_two_shards_is_ambiguous_and_never_mutated() {
    let e = engine(4);
    let a = e.resolve_channel("a", true).unwrap();
    let (k1, k2) = two_keys(a, 4);
    e.push_ref(a, req(9, &k1)).unwrap();
    e.push_ref(a, req(9, &k2)).unwrap(); // uniqueness is local to the shard (D165/D195)
    for err in [
        e.get_ref(a, 9).unwrap_err(),
        e.cancel_ref(a, 9).unwrap_err(),
    ] {
        assert!(err.message.starts_with("ambiguous:"), "{err:?}");
        assert_ne!(err.code, ErrorCode::NotFound);
    }
    assert_eq!(
        e.stats_ref(a).unwrap().ready,
        2,
        "aucun des deux jobs n'a été annulé"
    );
    e.shutdown();
}

#[test]
fn same_job_id_in_two_exact_channels_is_resolved_by_scope() {
    let e = engine(4);
    let a = e.resolve_channel("a", true).unwrap();
    let b = e.resolve_channel("b", true).unwrap();
    let (ka, _) = two_keys(a, 4);
    // same id, placed on two different shards if possible; the channel scope removes the ambiguity
    let kb = (0..300u32)
        .map(|i| format!("z{i}").into_bytes())
        .find(|k| shard_for_ref(b, k, 4) != shard_for_ref(a, &ka, 4))
        .unwrap();
    e.push_ref(a, req(7, &ka)).unwrap();
    e.push_ref(b, req(7, &kb)).unwrap();
    assert_eq!(e.get_ref(a, 7).unwrap().channel, a);
    assert_eq!(e.get_ref(b, 7).unwrap().channel, b);
    e.cancel_ref(b, 7).unwrap();
    assert_eq!(e.get_ref(a, 7).unwrap().state, JobState::Ready);
    assert_eq!(e.get_ref(b, 7).unwrap().state, JobState::Cancelled);
    e.shutdown();
}

#[test]
fn stats_ref_counts_only_its_channel() {
    let e = engine(2);
    let a = e.resolve_channel("a", true).unwrap();
    let b = e.resolve_channel("b", true).unwrap();
    for i in 1..=6u128 {
        e.push_ref(a, req(i, b"")).unwrap();
    }
    for i in 11..=13u128 {
        e.push_ref(b, req(i, b"")).unwrap();
    }
    e.push_ref(ChannelRef::legacy(1), req(100, b"")).unwrap();
    assert_eq!(e.stats_ref(a).unwrap().ready, 6);
    assert_eq!(e.stats_ref(b).unwrap().ready, 3);
    assert_eq!(
        e.stats(Some(1)).unwrap().ready,
        1,
        "les stats Legacy n'incluent pas les channels Exact"
    );
    assert_eq!(
        e.stats_ref(ChannelRef::exact(50).unwrap())
            .unwrap_err()
            .code,
        ErrorCode::BadRequest
    );
    e.shutdown();
}

#[test]
fn reservation_operations_are_channel_independent_and_reject_stale_or_forged_identities() {
    let e = engine(4);
    let a = e.resolve_channel("a", true).unwrap();
    let lg = ChannelRef::legacy(1);
    for i in 1..=4u128 {
        e.push_ref(a, req(i, b"")).unwrap();
        e.push_ref(lg, req(100 + i, b"")).unwrap();
    }
    let ex = e.try_claim_many_ref(a, 60_000, 10, BIG).unwrap();
    let lc = e.try_claim_many_ref(lg, 60_000, 10, BIG).unwrap();
    assert_eq!((ex.len(), lc.len()), (4, 4));
    // valid Extend; token of another job (fencing alone) refused
    assert!(e.extend_lease(res(&ex[0]), 120_000).is_ok());
    let forged = Reservation {
        job_id: ex[1].job_id,
        reservation_id: ex[1].reservation_id,
        fencing_token: ex[0].fencing_token,
    };
    assert!(e.extend_lease(forged, 1000).is_err());
    let wrong_job = Reservation {
        job_id: ex[2].job_id,
        reservation_id: ex[1].reservation_id,
        fencing_token: ex[1].fencing_token,
    };
    assert!(
        e.ack(wrong_job).is_err(),
        "job_id et reservation_id doivent désigner la même réservation"
    );
    // Nack Retry: the job becomes claimable again by its Exact channel only, with a new reservation
    e.nack(res(&ex[0]), NackKind::Retry { delay_ms: Some(0) })
        .unwrap();
    let again = e.try_claim_many_within(1, 60_000, 10, BIG).unwrap();
    assert!(
        again.iter().all(|j| j.job_id > 100),
        "Legacy ne récupère jamais un job Exact"
    );
    let re = e.try_claim_many_ref(a, 60_000, 10, BIG).unwrap();
    assert_eq!(re.len(), 1);
    assert_eq!(re[0].job_id, ex[0].job_id);
    assert!(
        e.ack(res(&ex[0])).is_err(),
        "réservation obsolète après re-claim"
    );
    assert!(e.extend_lease(res(&ex[0]), 1000).is_err());
    assert!(e.nack(res(&ex[0]), NackKind::Fail).is_err());
    assert_eq!(
        e.get_ref(a, ex[0].job_id).unwrap().state,
        JobState::Claimed,
        "aucune mutation par la réservation obsolète"
    );
    // mixed Legacy/Exact AckBatch with a stale reservation: individual results
    let out = e.ack_many(vec![res(&ex[1]), res(&lc[0]), res(&ex[0]), res(&re[0])]);
    assert!(out[0].is_none() && out[1].is_none() && out[3].is_none());
    assert!(
        out[2].is_some(),
        "l'élément obsolète est refusé sans bloquer les autres"
    );
    e.shutdown();
}

#[test]
fn get_cancel_stats_exact_over_tcp() {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    let server = Server::start(cfg).unwrap();
    let mut c = Client::connect_tcp(server.tcp_addr().unwrap().to_string()).unwrap();
    let Response::Capabilities(caps) = c.call(&Request::GetCapabilities).unwrap() else {
        panic!()
    };
    assert_eq!(
        c.call(&Request::BindExactInstance {
            instance: caps.instance
        })
        .unwrap(),
        Response::Bound
    );
    let Response::Channel { channel: ex, .. } = c
        .call(&Request::CreateChannel { name: "n".into() })
        .unwrap()
    else {
        panic!()
    };
    let Response::Channel { channel: other, .. } = c
        .call(&Request::CreateChannel { name: "o".into() })
        .unwrap()
    else {
        panic!()
    };
    assert!(matches!(
        c.call(&Request::PushJobExact {
            channel: ex,
            req: req(1, b"")
        })
        .unwrap(),
        Response::Push(_)
    ));
    let Response::JobExact(v) = c
        .call(&Request::GetJobExact {
            channel: ex,
            job_id: 1,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!((v.job_id, v.channel, v.state), (1, ex, JobState::Ready));
    let Response::Error(e) = c
        .call(&Request::GetJobExact {
            channel: other,
            job_id: 1,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(e.code, ErrorCode::NotFound);
    let Response::Stats(s) = c
        .call(&Request::GetQueueStatsExact { channel: ex })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(s.ready, 1);
    let Response::Error(e) = c
        .call(&Request::CancelJobExact {
            channel: other,
            job_id: 1,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(e.code, ErrorCode::NotFound);
    assert_eq!(
        c.call(&Request::CancelJobExact {
            channel: ex,
            job_id: 1
        })
        .unwrap(),
        Response::Cancel
    );
    let Response::JobExact(v) = c
        .call(&Request::GetJobExact {
            channel: ex,
            job_id: 1,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(v.state, JobState::Cancelled);
    server.shutdown();
}
