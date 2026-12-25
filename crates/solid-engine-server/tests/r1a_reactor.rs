//! R1-A (Linux, shard-owning reactors): atomic closing of mailboxes and interaction with pressure.
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test r1a_reactor -- --test-threads=1`
#![cfg(target_os = "linux")]
mod v3c1_common;
use solid_engine_server::engine::{fault, mailbox_close_counters};
use solid_engine_server::Engine;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};
use v3c1_common::*;

const B: usize = 1;

fn rig_w(tag: &str) -> (Arc<Engine>, std::path::PathBuf, u64, usize) {
    // Read only once by the engine: same value for all tests of this binary.
    std::env::set_var("SOLID_ENGINE_SNAPSHOT_WORKER", "1");
    fault::REACTOR_PANIC_NEEDS_CMD.store(true, SeqCst);
    rig_mode(tag, true)
}

fn arm(needs_cmd: bool) {
    fault::REACTOR_PANIC_NEEDS_CMD.store(needs_cmd, SeqCst);
    fault::REACTOR_PANIC_SHARD.store(B, SeqCst);
}

fn wait_panics(before: u64) {
    wait("reactor B mort et mailbox drainée", 10, || {
        mailbox_close_counters()[0] > before
    });
}

fn finish(e: Arc<Engine>, root: std::path::PathBuf) {
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    env_off();
}

/// A `PressureWake` accepted (`Sent`) then drained by `close_and_drain`: the `Wanted` cycle does not stay blocked.
#[test]
fn r1a_wake_accepted_then_drained_aborts_the_cycle_without_timeout() {
    let (e, root, _cap, big) = rig_w("r1w");
    let c0 = mailbox_close_counters();
    arm(true);
    let t = Instant::now();
    assert!(
        e.push(req(1000, 0, big)).is_err(),
        "A refusé : demande un réveil vers B"
    );
    wait_panics(c0[0]);
    let c1 = mailbox_close_counters();
    assert!(
        c1[1] > c0[1],
        "le PressureWake était dans la mailbox drainée"
    );
    let d = diag(&e);
    assert_eq!(
        (d.pressure_wake_sent, d.pressure_wake_applied),
        (1, 0),
        "réveil accepté, jamais exécuté"
    );
    wait("jeton du cycle abandonné libéré", 5, || {
        diag(&e).pressure_token == 0
    });
    let d = diag(&e);
    assert_eq!(
        (
            d.pressure_token_acquired,
            d.pressure_token_released,
            d.pressure_wanted_timeout
        ),
        (1, 1, 0)
    );
    // Another healthy donor is selected and C is admitted, without waiting for a timeout.
    healthy_donor_serves_c_ex(&e, 2, false);
    assert!(t.elapsed() < Duration::from_secs(20));
    finish(e, root);
}

/// P2 in integration: reactor dead while the snapshot worker publishes; the token stays held until the disk work finishes.
#[test]
fn r1a_p2_reactor_death_while_worker_publishes_keeps_the_ticket() {
    use solid_engine_storage::{SNAPSHOT_HELD, SNAPSHOT_HOLD_AT};
    let (e, root, _cap, big) = rig_w("r1p2");
    // The worker stops in the middle of its publication. The wake applied is not enough: if the reactor dies before the writer
    // has given the job to the worker, nothing will be written and the token is rightly returned at once.
    SNAPSHOT_HELD.store(false, SeqCst);
    SNAPSHOT_HOLD_AT.store(2, SeqCst);
    let c0 = mailbox_close_counters();
    assert!(e.push(req(1000, 0, big)).is_err());
    wait("worker de B figé pendant sa publication", 10, || {
        SNAPSHOT_HELD.load(SeqCst)
    });
    assert_eq!(diag(&e).pressure_wake_applied, 1);
    arm(true);
    assert!(e.push(req(2000, B, 8)).is_err(), "B mort : refus");
    wait_panics(c0[0]);
    std::thread::sleep(Duration::from_millis(300));
    let d = diag(&e);
    assert!(
        d.pressure_token != 0 && d.pressure_token_released == 0,
        "jeton conservé pendant l'écriture du worker"
    );
    SNAPSHOT_HOLD_AT.store(0, SeqCst);
    wait("jeton libéré après le worker", 15, || {
        diag(&e).pressure_token == 0
    });
    let d = diag(&e);
    assert_eq!(
        (
            d.pressure_token_acquired,
            d.pressure_token_released,
            d.pressure_wanted_timeout
        ),
        (1, 1, 0)
    );
    healthy_donor_serves_c_ex(&e, 2, false);
    finish(e, root);
}

#[test]
fn r1a_panic_with_empty_mailbox_closes_the_shard() {
    let (e, root, _cap, _big) = rig_w("r1e");
    let c0 = mailbox_close_counters();
    arm(false);
    wait_panics(c0[0]);
    assert_eq!(
        mailbox_close_counters()[1],
        c0[1],
        "mailbox vide : rien à drainer"
    );
    let t = Instant::now();
    let err = e.push(req(1, B, 8)).expect_err("B mort");
    assert!(t.elapsed() < Duration::from_secs(2) && format!("{err:?}").contains("ShuttingDown"));
    e.push(req(2, 0, 8)).expect("A sain");
    finish(e, root);
}

/// All commands queued at the time of the panic receive a response (without the `catch_unwind` boundary: they stay orphaned).
#[test]
fn r1a_panic_refuses_every_queued_command() {
    let (e, root, _cap, _big) = rig_w("r1q");
    let (tx, rx) = mpsc::channel();
    arm(true);
    for i in 0..50u128 {
        let tx = tx.clone();
        e.push_async(req(5000 + i, B, 8), move |r| {
            let _ = tx.send(r.is_err());
        });
    }
    let mut n = 0;
    while n < 50 {
        assert!(
            rx.recv_timeout(Duration::from_secs(10))
                .expect("réponse manquante (commande orpheline)"),
            "refus attendu"
        );
        n += 1;
    }
    finish(e, root);
}

/// During the reactor's destruction (after `SealOnDrop`), the mailbox already refuses synchronously.
#[test]
fn r1a_mailbox_is_sealed_while_the_reactor_is_still_being_destroyed() {
    let (e, root, _cap, _big) = rig_w("r1d");
    let sealed = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(AtomicBool::new(false));
    let (e2, s2, n2) = (e.clone(), sealed.clone(), seen.clone());
    *fault::REACTOR_DROP_HOOK.lock().unwrap() = Some(Box::new(move |idx| {
        if idx != B || n2.swap(true, SeqCst) {
            return;
        }
        let in_hook = Arc::new(AtomicBool::new(true));
        let (h, s) = (in_hook.clone(), s2.clone());
        e2.push_async(req(7777, B, 8), move |r| {
            if h.load(SeqCst) && r.is_err() {
                s.store(true, SeqCst);
            }
        });
        in_hook.store(false, SeqCst);
    }));
    let c0 = mailbox_close_counters();
    arm(true);
    let _ = e.push(req(1, B, 8));
    wait_panics(c0[0]);
    *fault::REACTOR_DROP_HOOK.lock().unwrap() = None;
    assert!(seen.load(SeqCst), "hook de destruction non appelé");
    assert!(
        sealed.load(SeqCst),
        "mailbox encore ouverte pendant la destruction du reactor"
    );
    finish(e, root);
}

/// Normal shutdown with commands still submitted: each command receives a response.
#[test]
fn r1a_normal_shutdown_leaves_no_orphan_reply() {
    let (e, root, _cap, _big) = rig_w("r1s");
    let (sent, got) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let (e2, s2, g2) = (e.clone(), sent.clone(), got.clone());
    let h = std::thread::spawn(move || {
        for i in 0..20_000u128 {
            let g = g2.clone();
            s2.fetch_add(1, SeqCst);
            e2.push_async(req(100_000 + i, (i % 3) as usize, 8), move |_| {
                g.fetch_add(1, SeqCst);
            });
        }
    });
    std::thread::sleep(Duration::from_millis(3));
    e.shutdown();
    h.join().unwrap();
    wait("toutes les réponses reçues", 10, || {
        got.load(SeqCst) == sent.load(SeqCst)
    });
    let _ = std::fs::remove_dir_all(&root);
    env_off();
}
