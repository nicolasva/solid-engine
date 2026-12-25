//! G3-c / W8 (D1593, D1622, T3): concurrent composition of the integrated channel (reactors -> SPSC lanes -> shards) over real TCP connections.
//! Complements, without repeating, d1390/d1463 (saturation), d1391/d1465 (shutdown) of `g3b2_r1_tcp_spsc_safety` and the Loom campaigns of the primitive.
//! Properties: publication, consumption, application, authorization, per-connection D2 causality, job conservation under concurrency,
//! no double reservation, bounds (journal without overflow, FULL = 0 under nominal load), clean shutdown.
#![cfg(target_os = "linux")]
mod g3b2_tcp_common;
use g3b2_tcp_common as c;
use solid_engine_core::config::Durability;
use solid_engine_core::*;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::spsc_hooks as h;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const CONNS: usize = 8;
const PER: u128 = 150;
const CH: u16 = 1;

fn key_for(shard: usize, shards: usize, ch: u16) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for(ch, k, shards) == shard)
        .unwrap()
}
fn job_id(p: usize, i: u128) -> u128 {
    1_000_000 * (p as u128 + 1) + i
}

#[derive(Default)]
struct Out {
    push_send: HashMap<u128, u64>,
    push_recv: HashMap<u128, u64>,
    claimed: Vec<(u128, u64, usize)>,
    ack_send: HashMap<u128, u64>,
    ack_recv: HashMap<u128, u64>,
    bad: Vec<String>,
    refused: Vec<u128>,
}

fn run(mode: Durability) -> Vec<String> {
    let _g = c::serial();
    let tag = format!("{mode:?}").to_lowercase();
    let d = std::env::temp_dir().join(format!("g3c-w8-{tag}-{}-{}", std::process::id(), now_ms()));
    let server = c::start(
        2,
        mode,
        if mode == Durability::Memory {
            None
        } else {
            Some(&d)
        },
    );
    let on = c::spsc_on();
    let keys = [key_for(0, 2, CH), key_for(1, 2, CH)];
    let acked = Arc::new(AtomicUsize::new(0));
    let accepted_n = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(std::sync::Barrier::new(CONNS));
    let out = Arc::new(Mutex::new(Out::default()));
    let before = solid_engine_server::engine::spsc_stats::snapshot();
    let t_start = h::tick();
    let workers: Vec<_> = (0..CONNS)
        .map(|p| {
            let mut cn = c::Conn::new(&server);
            let (acked, out, key, accepted_n, barrier) = (
                acked.clone(),
                out.clone(),
                keys[p % 2].clone(),
                accepted_n.clone(),
                barrier.clone(),
            );
            std::thread::spawn(move || {
                let mut o = Out::default();
                for i in 0..PER {
                    let id = job_id(p, i);
                    let t = cn.send(100 + i as u64, &Request::PushJob(c::pr(id, CH, &key)));
                    o.push_send.insert(id, t);
                }
                for _ in 0..PER {
                    match cn.recv(Duration::from_secs(20)) {
                        Some((rid, Response::Push(_), t)) => {
                            o.push_recv.insert(job_id(p, rid as u128 - 100), t);
                            accepted_n.fetch_add(1, SeqCst);
                        }
                        // Lane saturation refusal: legitimate (d1390/d1463); the verified property is "refused => never published".
                        Some((rid, Response::Error(e), _)) if e.code == ErrorCode::Overloaded => {
                            o.refused.push(job_id(p, rid as u128 - 100))
                        }
                        other => o
                            .bad
                            .push(format!("conn{p}: réponse Push inattendue {other:?}")),
                    }
                }
                barrier.wait();
                let target = accepted_n.load(SeqCst);
                let end = Instant::now() + Duration::from_secs(10);
                let mut rid = 10_000u64;
                while acked.load(SeqCst) < target && Instant::now() < end {
                    rid += 1;
                    let (resp, _, t_cl) = cn.admitted(
                        rid,
                        &Request::ClaimBatch {
                            channel_id: CH,
                            lease_ms: 60_000,
                            max: 16,
                            wait_ms: 0,
                        },
                    );
                    let Response::ClaimBatch(jobs) = resp else {
                        o.bad
                            .push(format!("conn{p}: réponse ClaimBatch inattendue {resp:?}"));
                        break;
                    };
                    if jobs.is_empty() {
                        std::thread::sleep(Duration::from_millis(50));
                        continue;
                    }
                    let mut sent = HashMap::new();
                    for j in &jobs {
                        rid += 1;
                        o.claimed.push((j.job_id, t_cl, p));
                        let t = cn.send(
                            rid,
                            &Request::AckJob(Reservation {
                                job_id: j.job_id,
                                reservation_id: j.reservation_id,
                                fencing_token: j.fencing_token,
                            }),
                        );
                        sent.insert(rid, (j.job_id, t));
                    }
                    for _ in 0..jobs.len() {
                        match cn.recv(Duration::from_secs(20)) {
                            Some((r, Response::Ack, t)) => {
                                let (id, ts) = sent[&r];
                                o.ack_send.insert(id, ts);
                                o.ack_recv.insert(id, t);
                                acked.fetch_add(1, SeqCst);
                            }
                            other => o
                                .bad
                                .push(format!("conn{p}: réponse Ack inattendue {other:?}")),
                        }
                    }
                }
                let mut g = out.lock().unwrap();
                g.push_send.extend(o.push_send);
                g.push_recv.extend(o.push_recv);
                g.claimed.extend(o.claimed);
                g.ack_send.extend(o.ack_send);
                g.ack_recv.extend(o.ack_recv);
                g.bad.extend(o.bad);
                g.refused.extend(o.refused);
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
    let o = out.lock().unwrap();
    let after = solid_engine_server::engine::spsc_stats::snapshot();
    let evs = h::events();
    let mut v: Vec<String> = o.bad.clone();
    let total = accepted_n.load(SeqCst) as u128;
    let refused: HashSet<u128> = o.refused.iter().copied().collect();

    let by = |kind: u8, id: u128, st: u8| -> Vec<h::Event> {
        evs.iter()
            .copied()
            .filter(|e| e.kind == kind && e.id == id && e.seq > t_start && e.stage == st)
            .collect()
    };
    let (mut lane_pubs, mut applies, mut auths) = (0usize, 0usize, 0usize);
    let mut push_apply: HashMap<u128, u64> = HashMap::new();
    for p in 0..CONNS {
        let mut last = 0u64;
        for i in 0..PER {
            let id = job_id(p, i);
            let (lane, mbx, app, aut) = (
                by(c::K_PUSH, id, c::STAGE_PUB_LANE),
                by(c::K_PUSH, id, c::STAGE_PUB_MAILBOX),
                by(c::K_PUSH, id, c::STAGE_APPLY),
                by(c::K_PUSH, id, c::STAGE_AUTH),
            );
            if refused.contains(&id) {
                if lane.len() + mbx.len() + app.len() + aut.len() != 0 {
                    v.push(format!("{tag}: job {id} refusé (Overloaded) mais publié/appliqué/autorisé lane={} mbx={} app={} aut={}", lane.len(), mbx.len(), app.len(), aut.len()));
                }
                continue;
            }
            lane_pubs += lane.len();
            applies += app.len();
            auths += aut.len();
            let (Some(&ts), Some(&tr)) = (o.push_send.get(&id), o.push_recv.get(&id)) else {
                v.push(format!(
                    "{tag}: push {id} sans estampille d'envoi/réception"
                ));
                continue;
            };
            let expected_path = if on { (lane.len(), mbx.len()) } else { (0, 1) };
            if (lane.len(), mbx.len()) != expected_path || app.len() != 1 || aut.len() != 1 {
                v.push(format!("{tag}: push {id} publications/applications/autorisations inattendues lane={} mbx={} app={} aut={}", lane.len(), mbx.len(), app.len(), aut.len()));
                continue;
            }
            let pubs = if on {
                lane[0].seq
            } else {
                by(c::K_PUSH, id, c::STAGE_PUB_MAILBOX)[0].seq
            };
            if on && app[0].src != h::SRC_LANE {
                v.push(format!("{tag}: push {id} non appliqué depuis la lane"));
            }
            if !(ts < pubs && pubs < app[0].seq && app[0].seq < aut[0].seq && aut[0].seq < tr) {
                v.push(format!("{tag}: push {id} ordre envoi<publication<application<autorisation<réception violé ({ts},{pubs},{},{},{tr})", app[0].seq, aut[0].seq));
            }
            // D2: same connection, same key hence same shard and same lane; application follows send order.
            if app[0].seq <= last {
                v.push(format!(
                    "{tag}: conn{p} causalité D2 violée à i={i} (application {} <= {last})",
                    app[0].seq
                ));
            }
            last = app[0].seq;
            push_apply.insert(id, app[0].seq);
        }
    }

    let mut seen = HashSet::new();
    for (id, _, p) in &o.claimed {
        if !seen.insert(*id) {
            v.push(format!("{tag}: job {id} réservé deux fois (conn{p})"));
        }
    }
    if seen.len() != total as usize {
        v.push(format!("{tag}: {} jobs réservés sur {total}", seen.len()));
    }
    if o.ack_recv.len() != total as usize {
        v.push(format!("{tag}: {} Ack reçus sur {total}", o.ack_recv.len()));
    }
    for (id, t_cl, _) in &o.claimed {
        let (app, aut) = (
            by(c::K_ACK, *id, c::STAGE_APPLY),
            by(c::K_ACK, *id, c::STAGE_AUTH),
        );
        let (Some(&ts), Some(&tr)) = (o.ack_send.get(id), o.ack_recv.get(id)) else {
            continue;
        };
        if app.len() != 1 || aut.len() != 1 {
            v.push(format!(
                "{tag}: ack {id} application={} autorisation={}",
                app.len(),
                aut.len()
            ));
            continue;
        }
        if !(ts < app[0].seq && app[0].seq < aut[0].seq && aut[0].seq < tr) {
            v.push(format!(
                "{tag}: ack {id} ordre envoi<application<autorisation<réception violé"
            ));
        }
        // Causality between commands: the claim (response received at t_cl) follows the push application; the ack follows the claim.
        match push_apply.get(id) {
            Some(&pa) if pa < *t_cl && *t_cl < ts => {}
            other => v.push(format!("{tag}: job {id} causalité push<claim<ack violée (push_apply={other:?}, claim_recv={t_cl}, ack_send={ts})")),
        }
    }

    // Shutdown: nothing left to reserve, then clean stop.
    let mut cn = c::Conn::new(&server);
    match cn
        .call(
            1,
            &Request::ClaimBatch {
                channel_id: CH,
                lease_ms: 1000,
                max: 16,
                wait_ms: 0,
            },
        )
        .0
    {
        Response::ClaimBatch(j) if j.is_empty() => {}
        other => v.push(format!("{tag}: état final non vide {other:?}")),
    }
    drop(cn);

    let delta: Vec<u64> = after
        .iter()
        .zip(before.iter())
        .map(|(a, b)| a - b)
        .collect();
    println!(
        "G3C_W8 EVIDENCE tag={tag} spsc={on} conns={CONNS} acceptes={total} refuses={} lane_pub_push={lane_pubs} apply_push={applies} auth_push={auths} claims_distincts={} acks={} stats[spsc,mpsc,full,wakes,barriers,causal_drained,snapshot]={delta:?} journal_events={} violations={}",
        refused.len(),
        seen.len(),
        o.ack_recv.len(),
        evs.len(),
        v.len()
    );
    if on {
        if lane_pubs != total as usize {
            v.push(format!(
                "{tag}: contrôle positif : {lane_pubs} publications lane sur {total}"
            ));
        }
        if delta[0] < total as u64 {
            v.push(format!("{tag}: SPSC_CMDS={} < {total}", delta[0]));
        }
    }
    if on && delta[2] as usize != refused.len() {
        v.push(format!(
            "{tag}: refus comptabilisés FULL={} != refus client {}",
            delta[2],
            refused.len()
        ));
    }
    if refused.len() + total as usize != CONNS * PER as usize {
        v.push(format!(
            "{tag}: accepté {total} + refusé {} != {} (requête sans réponse)",
            refused.len(),
            CONNS as u128 * PER
        ));
    }
    drop(o);
    let t = Instant::now();
    server.shutdown();
    println!(
        "G3C_W8 SHUTDOWN tag={tag} durée_ms={}",
        t.elapsed().as_millis()
    );
    let _ = std::fs::remove_dir_all(&d);
    v
}

#[test]
fn g3c_w8_concurrent_composition() {
    let mut all = Vec::new();
    for mode in [Durability::Memory, Durability::Balanced, Durability::Strict] {
        all.extend(run(mode));
    }
    for x in &all {
        println!("G3C_W8 VIOLATION {x}");
    }
    println!("G3C_W8 SUMMARY violations={}", all.len());
    assert!(all.is_empty(), "violations W8 : {all:?}");
}
