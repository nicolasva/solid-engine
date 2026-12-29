//! G3-b2-R1 / D1302 (D1382–D1386): real TCP qualification of the SPSC integration. Linux only (epoll reactors; outside Linux
//! `SOLID_ENGINE_SPSC=1` is ignored). Run with `--test-threads=1` (environment and logs are process-global):
//! `G3B2_TCP_MODE=on|off cargo test -p solid-engine-server --features spsc-test-hooks --test g3b2_r1_tcp_spsc -- --test-threads=1 --nocapture`
#![cfg(target_os = "linux")]
mod g3b2_tcp_common;
use g3b2_tcp_common::*;
use solid_engine_core::config::Durability;
use solid_engine_core::*;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::{spsc_hooks as h, spsc_stats};
use std::time::{Duration, Instant};

fn rsv(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

/// D1383: each of the five eligible commands, individually, via TCP.
#[test]
fn d1383_five_eligible_commands_take_the_expected_path() {
    let _g = serial();
    let on = spsc_on();
    let server = start(1, Durability::Memory, None);
    let before = spsc_stats::snapshot();
    let mut c = Conn::new(&server);
    let id = 5001u128;

    let (r, t0, t1) = c.call(1, &Request::PushJob(pr(id, 1, b"")));
    let Response::Push(out) = r else {
        panic!("{r:?}")
    };
    assert_eq!(out.job_id, id);
    println!("D1383 {}", assert_path("PushJob", K_PUSH, id, t0, t1, on));

    let (r, t0, t1) = c.call(
        2,
        &Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 0,
        },
    );
    let Response::Claim(Some(job)) = r else {
        panic!("{r:?}")
    };
    assert_eq!(
        (
            job.job_id,
            job.fencing_token > 0,
            job.attempts,
            job.payload.len()
        ),
        (id, true, 1, 12)
    );
    println!(
        "D1383 {}",
        assert_path("ClaimNextJob(premier)", K_CLAIM, 1, t0, t1, on)
    );

    let (r, t0, t1) = c.call(
        3,
        &Request::ExtendLease {
            reservation: rsv(&job),
            lease_ms: 120_000,
        },
    );
    let Response::ExtendLease { lease_deadline } = r else {
        panic!("{r:?}")
    };
    assert!(
        lease_deadline > job.lease_deadline,
        "le bail est effectivement prolongé"
    );
    println!(
        "D1383 {}",
        assert_path("ExtendLease", K_EXTEND, id, t0, t1, on)
    );

    let (r, t0, t1) = c.call(
        4,
        &Request::NackJob {
            reservation: rsv(&job),
            kind: NackKind::Retry { delay_ms: Some(0) },
        },
    );
    assert_eq!(r, Response::Nack);
    println!("D1383 {}", assert_path("NackJob", K_NACK, id, t0, t1, on));

    let (r, _, _) = c.call(
        5,
        &Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 0,
        },
    );
    let Response::Claim(Some(job2)) = r else {
        panic!("{r:?}")
    };
    assert_eq!((job2.job_id, job2.attempts), (id, 2));
    assert!(
        job2.fencing_token > job.fencing_token,
        "nouveau fencing token après Nack"
    );
    let (r, t0, t1) = c.call(6, &Request::AckJob(rsv(&job2)));
    assert_eq!(r, Response::Ack);
    println!("D1383 {}", assert_path("AckJob", K_ACK, id, t0, t1, on));

    // Final business result and old reservation refused.
    let (r, ..) = c.admitted(7, &Request::GetJob { job_id: id });
    let Response::Job(v) = r else { panic!("{r:?}") };
    assert_eq!((v.state, v.attempts), (JobState::Completed, 2));
    let (r, ..) = c.call(8, &Request::AckJob(rsv(&job)));
    assert!(
        matches!(r, Response::Error(ref e) if e.code == ErrorCode::StaleReservation),
        "{r:?}"
    );

    let d = spsc_stats::snapshot();
    let lanes = d[0] - before[0];
    println!(
        "D1383 mode={} commandes_SPSC={lanes} commandes_MPSC={}",
        if on { "ON" } else { "OFF" },
        d[1] - before[1]
    );
    // 5 isolated commands + Claim no. 2 + stale Ack (refused by the shard) = 7 eligible commands.
    assert_eq!(
        lanes,
        if on { 7 } else { 0 },
        "le trafic éligible passe par SPSC si et seulement si SPSC est activé"
    );
    server.shutdown();
}

/// D1384: non-eligible commands stay MPSC (no publication into a lane).
#[test]
fn d1384_non_eligible_commands_stay_mpsc() {
    let _g = serial();
    let on = spsc_on();
    let server = start(1, Durability::Memory, None);
    let mut c = Conn::new(&server);
    let mut rid = 100;
    let mut run = |c: &mut Conn, req: Request, kind: u8, id: u128, expect_shard_cmd: bool| {
        rid += 1;
        let (r, t0, t1) = c.call(rid, &req);
        let evs = window(kind, id, t0, t1);
        let lane = stage(&evs, STAGE_PUB_LANE).len();
        let mbx = stage(&evs, STAGE_PUB_MAILBOX).len();
        println!(
            "D1384 {req:?} -> {:?} lane={lane} mailbox={mbx}",
            std::mem::discriminant(&r)
        );
        assert_eq!(
            lane, 0,
            "aucune publication SPSC pour une commande non éligible : {evs:?}"
        );
        if expect_shard_cmd {
            assert!(mbx >= 1, "chemin MPSC démontré : {evs:?}");
        }
        r
    };
    c.call(1, &Request::PushJob(pr(6001, 1, b"")));
    assert!(matches!(
        run(&mut c, Request::GetJob { job_id: 6001 }, K_GET, 6001, true),
        Response::Job(_)
    ));
    c.call(2, &Request::PushJob(pr(6002, 1, b"")));
    assert_eq!(
        run(
            &mut c,
            Request::CancelJob { job_id: 6002 },
            K_CANCEL,
            6002,
            true
        ),
        Response::Cancel
    );
    assert!(matches!(
        run(
            &mut c,
            Request::GetQueueStats { channel_id: None },
            K_STATS,
            0,
            true
        ),
        Response::Stats(_)
    ));
    assert!(matches!(
        run(
            &mut c,
            Request::PushBatch(vec![pr(6101, 1, b""), pr(6102, 1, b"")]),
            K_PUSH_BATCH,
            0,
            true
        ),
        Response::PushBatch(_)
    ));
    let r = run(
        &mut c,
        Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 60_000,
            max: 10,
            wait_ms: 0,
        },
        K_CLAIM_BATCH,
        0,
        true,
    );
    let Response::ClaimBatch(js) = r else {
        panic!("{r:?}")
    };
    assert_eq!(
        js.len(),
        3,
        "6001 + 6101 + 6102 réservés par ClaimBatch (MPSC)"
    );
    let resv: Vec<Reservation> = js.iter().map(rsv).collect();
    assert!(matches!(
        run(&mut c, Request::AckBatch(resv), h::K_ACK_BATCH, 0, true),
        Response::AckBatch(_)
    ));
    // Control commands: processed without publication into a lane.
    assert_eq!(run(&mut c, Request::Ping, 0, 0, false), Response::Pong);
    assert!(matches!(
        run(&mut c, Request::GetCapabilities, 0, 0, false),
        Response::Capabilities(_)
    ));

    // Continuation of a pending Claim: only the first Claim is eligible; the continuation no longer publishes into the lane.
    let mut waiter = Conn::new(&server);
    let t0 = waiter.send(
        900,
        &Request::ClaimNextJob {
            channel_id: 7,
            lease_ms: 60_000,
            wait_ms: 3000,
        },
    );
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        waiter.recv(Duration::from_millis(50)).is_none(),
        "le Claim attend un job"
    );
    let (r, ..) = c.call(901, &Request::PushJob(pr(7001, 7, b"")));
    assert!(matches!(r, Response::Push(_)));
    let (rid_w, r, t1) = waiter
        .recv(Duration::from_secs(10))
        .expect("le waiter reçoit le job poussé");
    assert_eq!(rid_w, 900);
    let Response::Claim(Some(j)) = r else {
        panic!("{r:?}")
    };
    assert_eq!(j.job_id, 7001);
    let evs = window(K_CLAIM, 7, t0, t1);
    let lane = stage(&evs, STAGE_PUB_LANE).len();
    let mbx = stage(&evs, STAGE_PUB_MAILBOX).len();
    let app_lane = stage(&evs, STAGE_APPLY)
        .iter()
        .filter(|e| e.src == h::SRC_LANE)
        .count();
    println!("D1384 Claim+continuation: publications lane={lane} mailbox={mbx} applications_lane={app_lane} événements={}", evs.len());
    assert_eq!(
        lane,
        if on { 1 } else { 0 },
        "seul le premier Claim est publié dans la lane"
    );
    assert_eq!(
        app_lane,
        if on { 1 } else { 0 },
        "aucune continuation appliquée depuis la lane"
    );

    // D1461: distinguished phases. Request identity = queue 7 exclusive to this waiter + exact window [t0, t1] (rid 900).
    // Phase 1 (first Claim, empty): publication, consumption, application on the eligible path.
    // Phase 2 (continuation after waiting): mailbox publication, mailbox application, response authorization.
    let mut evs = evs;
    evs.sort_by_key(|e| e.seq);
    for e in &evs {
        println!(
            "D1461 rid=900 canal=7 seq={} stage={} src={} kind={}",
            e.seq, e.stage, e.src, e.kind
        );
    }
    let first = |st: u8, src: u8| {
        evs.iter()
            .find(|e| e.stage == st && e.src == src)
            .map(|e| e.seq)
    };
    let mbx_pub = stage(&evs, STAGE_PUB_MAILBOX);
    assert!(
        !mbx_pub.is_empty(),
        "la continuation publie dans la mailbox (MPSC) : {evs:?}"
    );
    let mbx_app = first(STAGE_APPLY, h::SRC_MAILBOX)
        .expect("la continuation est appliquée depuis la mailbox");
    let last_auth = evs
        .iter()
        .filter(|e| e.stage == STAGE_AUTH)
        .map(|e| e.seq)
        .max()
        .expect("autorisation de la réponse");
    if on {
        let (p1, a1) = (first(STAGE_PUB_LANE, 0), first(STAGE_APPLY, h::SRC_LANE));
        let (p1, a1) = (
            p1.expect("premier Claim publié lane"),
            a1.expect("premier Claim appliqué lane"),
        );
        let p2 = mbx_pub.iter().map(|e| e.seq).min().unwrap();
        assert!(
            t0 < p1 && p1 < a1,
            "phase 1 : publication lane puis application lane"
        );
        assert!(a1 < p2, "phase 2 postérieure à l'application du premier Claim (job 7001 non encore poussé ou balayage suivant)");
        assert!(
            p2 < mbx_app && mbx_app < last_auth && last_auth < t1,
            "phase 2 : pub mailbox < application mailbox < autorisation < réception"
        );
        assert_eq!(
            stage(&evs, STAGE_PUB_LANE).len(),
            1,
            "une seule publication lane pour cette requête, jamais la continuation"
        );
    }
    server.shutdown();
}

fn pipelined(c: &mut Conn, reqs: Vec<(u64, Request)>) -> Vec<(u64, Response, u64)> {
    let n = reqs.len();
    for (rid, r) in &reqs {
        c.send(*rid, r);
    }
    let mut out: Vec<_> = (0..n)
        .map(|_| c.recv(Duration::from_secs(10)).expect("réponse pipelinée"))
        .collect();
    out.sort_by_key(|(rid, ..)| *rid);
    out
}

/// Whether a request was refused with `Overloaded`: it was not executed (see `Conn::admitted`), and its group says nothing about the order. The
/// caller goes on with other jobs, after a short wait.
fn refused(answers: &[(u64, Response, u64)]) -> bool {
    let refused = answers
        .iter()
        .any(|(_, r, _)| matches!(r, Response::Error(e) if e.code == ErrorCode::Overloaded));
    if refused {
        std::thread::sleep(Duration::from_millis(1));
    }
    refused
}

fn app_seq(kind: u8, id: u128, t0: u64, t1: u64) -> u64 {
    let a = stage(&window(kind, id, t0, t1), STAGE_APPLY);
    assert_eq!(a.len(), 1, "application unique de ({kind},{id})");
    a[0].seq
}

/// D1385: W-ORD causal dependencies, pipelined requests (sent without waiting for the previous response) on the same connection.
#[test]
fn d1385_word_pipelined_dependencies() {
    let _g = serial();
    let on = spsc_on();
    let server = start(1, Durability::Memory, None);
    let mut c = Conn::new(&server);
    let n = 200u64;
    let (
        mut v_get,
        mut v_cancel,
        mut v_batch,
        mut v_rev,
        mut v_order,
        mut inv_pipelined,
        mut incoherent,
    ) = (0, 0, 0, 0, 0, 0, 0);
    let (mut turns, mut complete) = (0..20_000u64, 0);
    while complete < n {
        let i = turns.next().expect("toujours refusée");
        let ch = 100 + i as u16;
        let t0 = h::tick();
        let base = 10_000 + (i as u128) * 10;
        // SPSC -> MPSC: Push then Get, Push then Cancel, Push then ClaimBatch.
        let r = pipelined(
            &mut c,
            vec![
                (1, Request::PushJob(pr(base, ch, b""))),
                (2, Request::GetJob { job_id: base }),
            ],
        );
        if refused(&r) {
            continue;
        }
        v_get += !matches!(r[1].1, Response::Job(_)) as u32;
        let r = pipelined(
            &mut c,
            vec![
                (3, Request::PushJob(pr(base + 1, ch, b""))),
                (4, Request::CancelJob { job_id: base + 1 }),
            ],
        );
        if refused(&r) {
            continue;
        }
        v_cancel += (r[1].1 != Response::Cancel) as u32;
        let r = pipelined(
            &mut c,
            vec![
                (5, Request::PushJob(pr(base + 2, ch, b""))),
                (
                    6,
                    Request::ClaimBatch {
                        channel_id: ch,
                        lease_ms: 60_000,
                        max: 10,
                        wait_ms: 0,
                    },
                ),
            ],
        );
        match &r[1].1 {
            Response::ClaimBatch(js) if js.iter().any(|j| j.job_id == base + 2) => {}
            _ => v_batch += 1,
        }
        let t1 = h::tick();
        // Actual order of application on the shard (journal), independent of the responses.
        let (ap, ag) = (app_seq(K_PUSH, base, t0, t1), app_seq(K_GET, base, t0, t1));
        let (ap1, ac1) = (
            app_seq(K_PUSH, base + 1, t0, t1),
            app_seq(K_CANCEL, base + 1, t0, t1),
        );
        v_order += (ap > ag) as u32 + (ap1 > ac1) as u32;

        // PIPELINED MPSC -> SPSC: Cancel (rare request, executed on a temporary thread outside the reactor) then Push.
        // No execution-order guarantee exists at this level, SPSC enabled or not (baseline measurement). We only require
        // consistency between the observed application order and the returned results (no loss, no contradictory response).
        let (ta, id3) = (h::tick(), base + 3);
        let r = pipelined(
            &mut c,
            vec![
                (7, Request::CancelJob { job_id: id3 }),
                (8, Request::PushJob(pr(id3, ch, b""))),
                (9, Request::GetJob { job_id: id3 }),
            ],
        );
        if refused(&r) {
            continue;
        }
        let tb = h::tick();
        let (ac, ap3) = (app_seq(K_CANCEL, id3, ta, tb), app_seq(K_PUSH, id3, ta, tb));
        let push_first = ap3 < ac;
        inv_pipelined += push_first as u32;
        let cancel_ok = r[0].1 == Response::Cancel;
        let cancel_nf = matches!(r[0].1, Response::Error(ref e) if e.code == ErrorCode::NotFound);
        incoherent += (!(matches!(r[1].1, Response::Push(_))
            && ((push_first && cancel_ok) || (!push_first && cancel_nf))))
            as u32;

        // MPSC -> SPSC sent AFTER the Cancel response: the order is then imposed by client causality.
        let id4 = base + 4;
        let (r, ..) = c.admitted(10, &Request::CancelJob { job_id: id4 });
        v_rev += (!matches!(r, Response::Error(ref e) if e.code == ErrorCode::NotFound)) as u32;
        let (r, ..) = c.call(11, &Request::PushJob(pr(id4, ch, b"")));
        v_rev += (!matches!(r, Response::Push(_))) as u32;
        let (r, ..) = c.admitted(12, &Request::GetJob { job_id: id4 });
        v_rev += (!matches!(r, Response::Job(ref v) if v.state == JobState::Ready)) as u32;
        complete += 1;
    }
    println!("D1385 mode={} n={n} suivant={turns:?} push->get={v_get} push->cancel={v_cancel} push->claimbatch={v_batch} mpsc->spsc(après réponse)={v_rev} ordre_application={v_order} pipeline_cancel_puis_push_inversés(base, non garanti)={inv_pipelined} incohérences={incoherent} stats={:?}", if on { "ON" } else { "OFF" }, spsc_stats::snapshot());
    assert_eq!(
        (v_get, v_cancel, v_batch, v_rev, v_order, incoherent),
        (0, 0, 0, 0, 0, 0)
    );
    server.shutdown();
}

/// D1408 / R-G3B2-REACTOR-ORDER-1: DISTINCT (negative) characterization witness of the pipelined Cancel-then-Push inversion on the
/// same connection. Predates SPSC (reproduced with SPSC OFF); not qualified as a regression, not qualified as conformant.
/// Four orders are measured separately: TCP send/receive (client send order, single TCP stream), submission
/// (publication to the shard), application (shard journal), responses (arrival order at the client).
/// The witness fails if the response contradicts the observed application order; it requires the anomaly to manifest
/// (negative) as long as the reactor is not fixed after arbitration: a fix will have to update it explicitly.
#[test]
fn d1408_r_g3b2_reactor_order_1_characterization() {
    let _g = serial();
    let on = spsc_on();
    let server = start(1, Durability::Memory, None);
    let mut c = Conn::new(&server);
    let n = 200u64;
    let (mut sub_inv, mut app_inv, mut resp_inv, mut incoherent) = (0, 0, 0, 0);
    let (mut turns, mut complete) = (0..20_000u64, 0);
    while complete < n {
        let i = turns.next().expect("toujours refusée");
        let ch = 400 + i as u16;
        let id = 70_000 + i as u128;
        let t0 = h::tick();
        c.send(1, &Request::CancelJob { job_id: id });
        c.send(2, &Request::PushJob(pr(id, ch, b"")));
        let mut answers = [(); 2].map(|()| c.recv(Duration::from_secs(10)).expect("réponse"));
        if refused(&answers) {
            continue;
        }
        let push_answered_first = answers[0].0 == 2;
        answers.sort_by_key(|(rid, ..)| *rid);
        let [(_, cancel_r, _), (_, push_r, _)] = &answers;
        let t1 = h::tick();
        let evs = window(K_CANCEL, id, t0, t1)
            .into_iter()
            .chain(window(K_PUSH, id, t0, t1))
            .collect::<Vec<_>>();
        let sub = |kind: u8| {
            evs.iter()
                .filter(|e| {
                    e.kind == kind && (e.stage == STAGE_PUB_LANE || e.stage == STAGE_PUB_MAILBOX)
                })
                .map(|e| e.seq)
                .min()
                .expect("soumission")
        };
        let app = |kind: u8| {
            evs.iter()
                .filter(|e| e.kind == kind && e.stage == STAGE_APPLY)
                .map(|e| e.seq)
                .min()
                .expect("application")
        };
        let (push_sub_first, push_app_first) =
            (sub(K_PUSH) < sub(K_CANCEL), app(K_PUSH) < app(K_CANCEL));
        sub_inv += push_sub_first as u32;
        app_inv += push_app_first as u32;
        resp_inv += push_answered_first as u32;
        let cancel_ok = *cancel_r == Response::Cancel;
        let cancel_nf = matches!(cancel_r, Response::Error(e) if e.code == ErrorCode::NotFound);
        incoherent += (!(matches!(push_r, Response::Push(_))
            && ((push_app_first && cancel_ok) || (!push_app_first && cancel_nf))))
            as u32;
        complete += 1;
    }
    println!(
        "D1408 R-G3B2-REACTOR-ORDER-1 mode={} n={n} émission_client=Cancel→Push soumission_inversée(Push avant Cancel)={sub_inv} application_inversée={app_inv} réponses_Push_avant_Cancel={resp_inv} incohérences_réponse_vs_application={incoherent}",
        if on { "ON" } else { "OFF" }
    );
    assert_eq!(
        incoherent, 0,
        "une réponse contredit l'ordre d'application réel"
    );
    assert!(sub_inv >= 1 && app_inv >= 1, "témoin négatif : l'inversion historique doit se manifester (sinon le reactor a changé : arbitrage)");
    server.shutdown();
}

/// D1385: dependencies sent AFTER receiving the response (Claim -> Ack / Nack / Extend), D2 internal to the shard.
#[test]
fn d1385_word_response_gated_claim_then_ack_nack_extend() {
    let _g = serial();
    let on = spsc_on();
    let server = start(1, Durability::Memory, None);
    let mut c = Conn::new(&server);
    let mut viol = 0;
    for i in 0..300u64 {
        let id = 50_000 + i as u128;
        c.call(1, &Request::PushJob(pr(id, 3, b"")));
        let (r, t0, _) = c.call(
            2,
            &Request::ClaimNextJob {
                channel_id: 3,
                lease_ms: 60_000,
                wait_ms: 0,
            },
        );
        let Response::Claim(Some(j)) = r else {
            panic!("{r:?}")
        };
        let (kind, req) = match i % 3 {
            0 => (K_ACK, Request::AckJob(rsv(&j))),
            1 => (
                K_NACK,
                Request::NackJob {
                    reservation: rsv(&j),
                    kind: NackKind::Fail,
                },
            ),
            _ => (
                K_EXTEND,
                Request::ExtendLease {
                    reservation: rsv(&j),
                    lease_ms: 90_000,
                },
            ),
        };
        let (r, _, t1) = c.call(3, &req);
        viol += matches!(r, Response::Error(_)) as u32;
        let claim_app = app_seq(K_CLAIM, 3, t0, t1);
        let dep_app = app_seq(kind, id, t0, t1);
        viol += (claim_app > dep_app) as u32;
        if kind == K_EXTEND {
            c.call(4, &Request::AckJob(rsv(&j)));
        }
    }
    println!(
        "D1385 mode={} claim->(ack|nack|extend) violations={viol}",
        if on { "ON" } else { "OFF" }
    );
    assert_eq!(viol, 0);
    server.shutdown();
}

/// D1385/D1386: independence — no global order is required between two connections; each connection keeps its own order.
#[test]
fn d1385_independent_producers_each_keep_their_own_order() {
    let _g = serial();
    let on = spsc_on();
    let server = start(2, Durability::Memory, None);
    let addr = server.tcp_addr().unwrap();
    let viol = std::sync::atomic::AtomicU32::new(0);
    std::thread::scope(|sc| {
        for k in 0..4u128 {
            let viol = &viol;
            sc.spawn(move || {
                let mut c = Conn {
                    s: std::net::TcpStream::connect(addr).unwrap(),
                };
                for i in 0..150u128 {
                    let id = 1_000_000 + k * 1000 + i;
                    let r = pipelined(
                        &mut c,
                        vec![
                            (1, Request::PushJob(pr(id, 9, &id.to_le_bytes()))),
                            (2, Request::GetJob { job_id: id }),
                        ],
                    );
                    if !matches!(r[1].1, Response::Job(_)) {
                        viol.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
            });
        }
    });
    let v = viol.load(std::sync::atomic::Ordering::SeqCst);
    println!(
        "D1385 mode={} 4 connexions x 150 push->get sur 2 shards : violations={v} stats={:?}",
        if on { "ON" } else { "OFF" },
        spsc_stats::snapshot()
    );
    assert_eq!(v, 0);
    server.shutdown();
}

fn wait_event(kind: u8, id: u128, st: u8, after: u64) -> u64 {
    let end = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(e) = h::events()
            .into_iter()
            .find(|e| e.kind == kind && e.id == id && e.stage == st && e.seq > after)
        {
            return e.seq;
        }
        assert!(
            std::time::Instant::now() < end,
            "événement attendu non observé (kind={kind}, id={id}, stage={st})"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn first(kind: u8, id: u128, st: u8, after: u64) -> u64 {
    h::events()
        .into_iter()
        .find(|e| e.kind == kind && e.id == id && e.stage == st && e.seq > after)
        .map_or(u64::MAX, |e| e.seq)
}

/// D1387 / D1392: deterministic window (shard suspended between the lane snapshot and the mailbox read), reached via real TCP.
/// W1 (D2, MPSC -> SPSC, target `mut_spsc_late_snapshot`): Cancel(X) published (mailbox) THEN Push(X) published (lane), same connection.
/// W2 (D2, SPSC -> MPSC, target `mut_spsc_no_barrier`): Push(Y) published (lane) THEN Get(Y) published (mailbox), same connection.
/// The publication order is established by the event journal (not by the responses, impossible during the suspension).
#[test]
fn d1387_d1392_tcp_window_d2_witness() {
    let _g = serial();
    if !spsc_on() {
        println!("D1387 mode=OFF : fenêtre propre à SPSC, non applicable");
        return;
    }
    let server = start(1, Durability::Memory, None);
    let (x, y, neutral) = (4242u128, 4343u128, 7u128);
    let mut a = Conn::new(&server);
    let mut b = Conn::new(&server);

    h::arm();
    a.send(1, &Request::CancelJob { job_id: neutral });
    // When the shard was already past the window as it was armed, it answers and goes back to sleep: another request wakes it up.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !h::reached() {
        assert!(Instant::now() < deadline, "fenêtre non atteinte");
        if a.recv(Duration::from_millis(5)).is_some() {
            a.send(1, &Request::CancelJob { job_id: neutral });
        }
    }

    // W1
    let t = b.send(10, &Request::CancelJob { job_id: x });
    let p_cancel = wait_event(K_CANCEL, x, STAGE_PUB_MAILBOX, t);
    b.send(11, &Request::PushJob(pr(x, 1, b"")));
    let p_push = wait_event(K_PUSH, x, STAGE_PUB_LANE, p_cancel);
    // W2
    b.send(12, &Request::PushJob(pr(y, 2, b"")));
    let p_pushy = wait_event(K_PUSH, y, STAGE_PUB_LANE, p_push);
    b.send(13, &Request::GetJob { job_id: y });
    let p_get = wait_event(K_GET, y, STAGE_PUB_MAILBOX, p_pushy);
    println!("D1387 publications : Cancel(X)={p_cancel} < Push(X)={p_push} ; Push(Y)={p_pushy} < Get(Y)={p_get} ; le shard est suspendu (aucune application)");
    assert!(
        first(K_CANCEL, x, STAGE_APPLY, t) == u64::MAX
            && first(K_PUSH, x, STAGE_APPLY, t) == u64::MAX,
        "aucune application pendant la suspension"
    );
    h::release();

    let mut res = std::collections::HashMap::new();
    for _ in 0..4 {
        let (rid, r, _) = b.recv(Duration::from_secs(10)).expect("réponse");
        res.insert(rid, r);
    }
    let (rn, _, _) = a.recv(Duration::from_secs(10)).unwrap();
    assert_eq!(rn, 1);
    let (ac, ap) = (
        first(K_CANCEL, x, STAGE_APPLY, t),
        first(K_PUSH, x, STAGE_APPLY, t),
    );
    let (apy, ag) = (
        first(K_PUSH, y, STAGE_APPLY, t),
        first(K_GET, y, STAGE_APPLY, t),
    );
    let w1 = ac < ap
        && matches!(res[&10], Response::Error(ref e) if e.code == ErrorCode::NotFound)
        && matches!(res[&11], Response::Push(_));
    let w2 = apy < ag && matches!(res[&13], Response::Job(_));
    println!(
        "D1387 W1 (MPSC->SPSC) : application Cancel={ac} Push={ap} cancel={:?} => {}",
        res[&10],
        if w1 { "CONFORME" } else { "VIOLATION D2" }
    );
    println!(
        "D1387 W2 (SPSC->MPSC) : application Push={apy} Get={ag} get={:?} => {}",
        res[&13],
        if w2 { "CONFORME" } else { "VIOLATION D2" }
    );
    assert!(
        w1,
        "VIOLATION D2 (W1) : Push(X) SPSC appliqué avant Cancel(X) MPSC publié antérieurement"
    );
    assert!(
        w2,
        "VIOLATION D2 (W2) : Get(Y) MPSC appliqué avant Push(Y) SPSC publié antérieurement"
    );
    drop((a, b));
    server.shutdown();
}

/// Events of (kind, identity) strictly between `t0` and `t1`.
fn window(kind: u8, id: u128, t0: u64, t1: u64) -> Vec<Event> {
    h::events()
        .into_iter()
        .filter(|e| e.kind == kind && e.id == id && e.seq > t0 && e.seq < t1)
        .collect()
}

fn stage(evs: &[Event], st: u8) -> Vec<Event> {
    evs.iter().copied().filter(|e| e.stage == st).collect()
}

/// Expected path of an isolated eligible command: publication -> (consumption) -> application -> authorization -> client receipt.
/// Returns a (logged) description or panics with the witness detail.
fn assert_path(name: &str, kind: u8, id: u128, t0: u64, t1: u64, eligible_on: bool) -> String {
    let evs = window(kind, id, t0, t1);
    let lane = stage(&evs, STAGE_PUB_LANE);
    let mbx = stage(&evs, STAGE_PUB_MAILBOX);
    let con = stage(&evs, STAGE_CONSUME);
    let app = stage(&evs, STAGE_APPLY);
    let aut = stage(&evs, STAGE_AUTH);
    let ctx = format!("{name}: événements {evs:?}");
    assert_eq!(app.len(), 1, "application unique : {ctx}");
    assert_eq!(aut.len(), 1, "autorisation de réponse unique : {ctx}");
    let (pub_seq, via) = if eligible_on {
        assert_eq!(
            (lane.len(), mbx.len()),
            (1, 0),
            "publication par la lane uniquement : {ctx}"
        );
        assert_eq!(app[0].src, h::SRC_LANE, "appliquée depuis la lane : {ctx}");
        (lane[0].seq, "SPSC")
    } else {
        assert_eq!(
            (lane.len(), mbx.len()),
            (0, 1),
            "publication par la mailbox uniquement : {ctx}"
        );
        assert_eq!(
            app[0].src,
            h::SRC_MAILBOX,
            "appliquée depuis la mailbox : {ctx}"
        );
        (mbx[0].seq, "MPSC")
    };
    assert!(
        t0 < pub_seq && pub_seq < app[0].seq && app[0].seq < aut[0].seq && aut[0].seq < t1,
        "ordre publication < application < autorisation < réception : {ctx}"
    );
    if let Some(c) = con.first() {
        assert!(
            pub_seq < c.seq && c.seq < app[0].seq,
            "consommation physique entre publication et application : {ctx}"
        );
    }
    format!("{name}: voie={via} pub={pub_seq} consommation={} application={} autorisation={} reception_client={t1}", con.first().map_or("(drainée par barrière)".to_string(), |c| c.seq.to_string()), app[0].seq, aut[0].seq)
}
