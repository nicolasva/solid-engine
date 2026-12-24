//! G3-b2: targeted witnesses of the experimental SPSC integration (D1181, D1192). Run with `--test-threads=1`:
//! counters and environment are process-global.
//! `cargo test -p solid-engine-server --features spsc-test-hooks,snapshot-fault-injection --test g3b2_spsc -- --test-threads=1`

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::engine::{spsc_stats, SpscOpts};
use solid_engine_server::Engine;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

static LOCK: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn cfg(shards: usize) -> Config {
    let mut c = Config::default();
    c.engine.shards = shards;
    c.storage.durability = Durability::Memory;
    c.storage.data_dir = None;
    c
}

fn pr(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 16],
    }
}

fn pr_key(id: u128, key: &[u8]) -> PushRequest {
    PushRequest {
        partition_key: key.to_vec(),
        ..pr(id)
    }
}

fn start(shards: usize, producers: usize, slots: usize) -> Arc<Engine> {
    let e = Engine::start_experimental_spsc(cfg(shards), SpscOpts { producers, slots }).unwrap();
    assert!(e.install_lane_producers(0), "lanes du producteur 0");
    e
}

fn delta(before: [u64; 7]) -> [u64; 7] {
    let now = spsc_stats::snapshot();
    let mut d = [0; 7];
    for i in 0..7 {
        d[i] = now[i] - before[i];
    }
    d
}

fn push_async_tx(e: &Engine, req: PushRequest, tx: &Sender<(u128, Result<PushOutcome>)>) {
    let (id, tx) = (req.job_id, tx.clone());
    e.push_async(req, move |r| {
        let _ = tx.send((id, r));
    });
}

fn recv_all(
    rx: &Receiver<(u128, Result<PushOutcome>)>,
    n: usize,
) -> Vec<(u128, Result<PushOutcome>)> {
    (0..n)
        .map(|_| {
            rx.recv_timeout(Duration::from_secs(10))
                .expect("réponse attendue (aucune perte de responsabilité)")
        })
        .collect()
}

// ------------------------------------------------------------------ activation

#[test]
fn t01_default_is_off() {
    let _g = serial();
    let before = spsc_stats::snapshot();
    let e = Engine::start(cfg(1)).unwrap();
    assert!(!e.install_lane_producers(0), "aucune lane par défaut");
    for i in 1..=50u128 {
        e.push(pr(i)).unwrap();
    }
    assert_eq!(e.get(7).unwrap().state, JobState::Ready);
    assert_eq!(
        delta(before),
        [0; 7],
        "aucun compteur SPSC/MPSC-routé quand désactivé"
    );
    e.shutdown();
}

#[test]
fn t02_on_full_cycle_push_claim_ack() {
    let _g = serial();
    let e = start(2, 1, 256);
    let before = spsc_stats::snapshot();
    for i in 1..=200u128 {
        e.push(pr_key(i, &[(i % 2) as u8])).unwrap();
    }
    let mut seen = 0;
    while let Some(c) = e.claim(1, 5_000, 0).unwrap() {
        e.ack(Reservation {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
        })
        .unwrap();
        seen += 1;
    }
    assert_eq!(seen, 200);
    let d = delta(before);
    assert!(d[0] >= 600, "push+claim+ack passent par les lanes: {d:?}");
    e.shutdown();
}

// ------------------------------------------------------------------ real W-ORD

/// Push -> Get and Push -> Cancel, submitted WITHOUT waiting for the Push response (pipelining).
#[test]
fn t03_word_push_then_get_and_cancel_pipelined() {
    let _g = serial();
    let e = start(1, 1, 256);
    let (tx, rx) = channel();
    let n = 3000u128;
    let (mut get_viol, mut cancel_viol) = (0, 0);
    for i in 1..=n {
        push_async_tx(&e, pr(i), &tx);
        if e.get(i).is_err() {
            get_viol += 1;
        }
        let j = n + i;
        push_async_tx(&e, pr(j), &tx);
        if e.cancel(j).is_err() {
            cancel_viol += 1;
        }
    }
    let r = recv_all(&rx, 2 * n as usize);
    assert!(r.iter().all(|(_, r)| r.is_ok()));
    eprintln!(
        "W-ORD push->get violations={get_viol} push->cancel violations={cancel_viol} stats={:?}",
        spsc_stats::snapshot()
    );
    assert_eq!((get_viol, cancel_viol), (0, 0));
    e.shutdown();
}

/// Push -> ClaimBatch pipelined: the batch must contain the jobs published before.
#[test]
fn t04_word_push_then_claim_batch() {
    let _g = serial();
    let e = start(1, 1, 256);
    let (tx, rx) = channel();
    let mut viol = 0;
    for round in 0..300u128 {
        let ids: Vec<u128> = (0..5).map(|k| round * 10 + k + 1).collect();
        for &i in &ids {
            push_async_tx(&e, pr(i), &tx);
        }
        let got = e.claim_batch_wait(1, 5_000, 5, 0).unwrap();
        if got.len() != 5 {
            viol += 1;
        }
        for c in got {
            e.ack(Reservation {
                job_id: c.job_id,
                reservation_id: c.reservation_id,
                fencing_token: c.fencing_token,
            })
            .unwrap();
        }
    }
    let _ = recv_all(&rx, 1500);
    assert_eq!(viol, 0, "Push->ClaimBatch");
    e.shutdown();
}

/// Temporary thread (gated_wait): the boundary is set by the reactor before the spawn.
#[test]
fn t05_word_push_then_temp_thread_with_fence() {
    let _g = serial();
    let e = start(1, 1, 256);
    let (tx, rx) = channel();
    let mut viol = 0;
    for i in 1..=500u128 {
        push_async_tx(&e, pr(i), &tx);
        e.lane_fence().unwrap();
        let e2 = e.clone();
        if std::thread::spawn(move || e2.get(i).is_err())
            .join()
            .unwrap()
        {
            viol += 1;
        }
    }
    let _ = recv_all(&rx, 500);
    assert_eq!(viol, 0);
    e.shutdown();
}

/// Claim -> Ack/Extend (same lane, FIFO) and Ack -> Get (SPSC -> MPSC).
#[test]
fn t06_word_claim_ack_extend_then_get() {
    let _g = serial();
    let e = start(1, 1, 256);
    for i in 1..=200u128 {
        e.push(pr(i)).unwrap();
    }
    let (mut stale_viol, mut state_viol) = (0, 0);
    for _ in 0..100 {
        let c = e.claim(1, 5_000, 0).unwrap().unwrap();
        let r = Reservation {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
        };
        let (atx, arx) = channel();
        let (etx, erx) = channel();
        e.ack_async(r, move |x| atx.send(x).unwrap());
        e.extend_lease_async(r, 1000, move |x| etx.send(x).unwrap());
        if e.get(c.job_id)
            .map(|v| v.state != JobState::Completed)
            .unwrap_or(true)
        {
            state_viol += 1;
        }
        assert!(arx.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
        if erx.recv_timeout(Duration::from_secs(5)).unwrap().is_ok() {
            stale_viol += 1;
        }
    }
    assert_eq!((stale_viol, state_viol), (0, 0));
    e.shutdown();
}

/// Earlier MPSC -> dependent SPSC: Cancel(X) submitted BEFORE Push(X) must see NotFound (historical order).
#[test]
fn t07_word_mpsc_then_spsc_reverse() {
    let _g = serial();
    let e = start(1, 1, 256);
    let (ctx, crx) = channel();
    let (ptx, prx) = channel();
    let n = 4000u128;
    for i in 1..=n {
        let ctx = ctx.clone();
        e.test_cancel_async(0, i, move |r| ctx.send((i, r)).unwrap());
        push_async_tx(&e, pr(i), &ptx);
    }
    let cancels: Vec<_> = (0..n)
        .map(|_| crx.recv_timeout(Duration::from_secs(10)).unwrap())
        .collect();
    let viol = cancels.iter().filter(|(_, r)| r.is_ok()).count();
    let _ = recv_all(&prx, n as usize);
    eprintln!(
        "W-ORD mpsc->spsc violations={viol} stats={:?}",
        spsc_stats::snapshot()
    );
    assert_eq!(
        viol, 0,
        "un Cancel envoyé avant le Push ne doit jamais l'annuler"
    );
    e.shutdown();
}

// ------------------------------------------------------------------ saturation, fairness, independent producer

#[test]
fn t08_saturation_refuses_without_loss_and_control_progresses() {
    let _g = serial();
    let e = start(1, 1, 256);
    let before = spsc_stats::snapshot();
    let stall = e.stall_shard(0);
    stall.wait_started();
    let (tx, rx) = channel();
    for i in 1..=300u128 {
        push_async_tx(&e, pr(i), &tx);
    }
    // The 44 refusals are immediate: non-admission, returned by value.
    let refused: Vec<_> = (0..44)
        .map(|_| {
            rx.recv_timeout(Duration::from_secs(5))
                .expect("refus immédiat")
        })
        .collect();
    assert!(refused.iter().all(|(_, r)| r
        .as_ref()
        .err()
        .is_some_and(|e| e.is_not_executed() && e.code == ErrorCode::Overloaded)));
    // Control command (MPSC) submitted during saturation: it progresses as soon as capacity is freed.
    let (ctx, crx) = channel();
    e.test_cancel_async(0, 999_999, move |r| ctx.send(r).unwrap());
    stall.release();
    let accepted = recv_all(&rx, 256);
    assert!(accepted.iter().all(|(_, r)| r.is_ok()));
    assert!(
        crx.recv_timeout(Duration::from_secs(5)).unwrap().is_err(),
        "contrôle appliqué (NotFound)"
    );
    let refused_ids: std::collections::HashSet<u128> = refused.iter().map(|(i, _)| *i).collect();
    for i in 1..=300u128 {
        assert_eq!(
            e.get(i).is_ok(),
            !refused_ids.contains(&i),
            "job {i} : présent ssi accepté"
        );
    }
    assert_eq!(delta(before)[2], 44, "compteur Full");
    e.shutdown();
}

#[test]
fn t09_isolation_between_shards_and_independent_producer() {
    let _g = serial();
    let e = Engine::start_experimental_spsc(
        cfg(2),
        SpscOpts {
            producers: 2,
            slots: 256,
        },
    )
    .unwrap();
    assert!(e.install_lane_producers(0));
    let key = |shard: usize| {
        (0u8..=255)
            .map(|b| vec![b])
            .find(|k| shard_for(1, k, 2) == shard)
            .unwrap()
    };
    let (k0, k1) = (key(0), key(1));
    let stall = e.stall_shard(0);
    stall.wait_started();
    let (tx, rx) = channel();
    for i in 1..=300u128 {
        push_async_tx(&e, pr_key(i, &k0), &tx);
    }
    let refused = (0..44)
        .filter(|_| rx.recv_timeout(Duration::from_secs(5)).unwrap().1.is_err())
        .count();
    assert_eq!(refused, 44);
    // Shard 1: no influence from shard 0's saturation.
    for i in 1000..1020u128 {
        e.push(pr_key(i, &k1)).unwrap();
    }
    // Independent producer (own lane) on shard 0 saturated for producer 0: its lane is free.
    let e2 = e.clone();
    let other = std::thread::spawn(move || {
        assert!(e2.install_lane_producers(1));
        let (tx, rx) = channel();
        for i in 2000..2005u128 {
            push_async_tx(&e2, pr_key(i, &[k0_byte(&e2)]), &tx);
        }
        rx
    });
    fn k0_byte(_: &Engine) -> u8 {
        (0u8..=255).find(|b| shard_for(1, &[*b], 2) == 0).unwrap()
    }
    let rx2 = other.join().unwrap();
    stall.release();
    for (_, r) in recv_all(&rx2, 5) {
        assert!(r.is_ok(), "le producteur indépendant n'est pas refusé");
    }
    let _ = recv_all(&rx, 256);
    e.shutdown();
}

// ------------------------------------------------------------------ wakeup

#[test]
fn t10_wakeup_liveness_after_idle() {
    let _g = serial();
    let e = start(1, 1, 256);
    let before = spsc_stats::snapshot();
    let (tx, rx) = channel();
    for i in 1..=300u128 {
        std::thread::sleep(Duration::from_millis(2));
        push_async_tx(&e, pr(i), &tx);
        let (_, r) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("réveil perdu : aucune réponse");
        assert!(r.is_ok());
    }
    let d = delta(before);
    eprintln!("réveils={} publications={}", d[3], d[0]);
    assert!(d[3] > 0, "au moins un jeton de réveil émis");
    e.shutdown();
}

// ------------------------------------------------------------------ shutdown and restitution

#[test]
fn t11_shutdown_refuses_unconsumed_commands_by_value() {
    let _g = serial();
    let e = start(1, 1, 256);
    let stall = e.stall_shard(0);
    stall.wait_started();
    let (tx, rx) = channel();
    for i in 1..=10u128 {
        push_async_tx(&e, pr(i), &tx);
    }
    let s2 = stall.clone();
    let rel = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        s2.release();
    });
    e.shutdown();
    rel.join().unwrap();
    for (id, r) in recv_all(&rx, 10) {
        let err = r.expect_err(&format!(
            "job {id} publié non consommé : jamais exécuté après arrêt"
        ));
        assert!(
            err.is_not_executed(),
            "refus par valeur, non-exécution prouvée"
        );
    }
    // Sealed lane: no more publication, immediate refusal.
    push_async_tx(&e, pr(99), &tx);
    let (_, r) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(r.unwrap_err().is_not_executed());
}

// ------------------------------------------------------------------ direct mode (W9) and capacity

#[test]
fn t12_direct_mode_excluded_and_capacity_refused_before_admission() {
    let _g = serial();
    assert!(
        Engine::start_experimental_spsc(
            cfg(1),
            SpscOpts {
                producers: 257,
                slots: 256
            }
        )
        .is_err(),
        "257 lanes > 256"
    );
    assert!(
        Engine::start_experimental_spsc(
            cfg(1),
            SpscOpts {
                producers: 1,
                slots: 300
            }
        )
        .is_err(),
        "300 slots interdits"
    );
    assert!(Engine::start_experimental_spsc(
        cfg(1),
        SpscOpts {
            producers: 0,
            slots: 256
        }
    )
    .is_err());
    assert!(
        Engine::start_experimental_spsc(
            cfg(4),
            SpscOpts {
                producers: 128,
                slots: 1024
            }
        )
        .is_err(),
        "512 lanes"
    );
    let (b, cmd) = Engine::spsc_plan_bytes(128, 1, 256).unwrap();
    eprintln!("Cmd={cmd} octets ; 128 lanes x 256 slots = {b} octets");
    let (b2, _) = Engine::spsc_plan_bytes(16, 16, 1024).unwrap();
    eprintln!("256 lanes x 1024 slots = {b2} octets");
    assert!(b2 <= 32 * 1024 * 1024);
    // The direct mode exists only on Linux: elsewhere the variable has no effect.
    std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
    let r = Engine::start_experimental_spsc(
        cfg(1),
        SpscOpts {
            producers: 1,
            slots: 256,
        },
    );
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    assert_eq!(
        r.is_err(),
        cfg!(target_os = "linux"),
        "mode direct exclu de SPSC"
    );
}
