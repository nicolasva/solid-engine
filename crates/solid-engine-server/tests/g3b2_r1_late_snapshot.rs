//! G3-b2-R1 (D1203, D1243): deterministic witness of the "lanes snapshot / mailbox read" window.
//! Not executed at the time of writing. To be run twice, with `--test-threads=1`:
//!   compliant: `cargo test -p solid-engine-server --features spsc-test-hooks --test g3b2_r1_late_snapshot -- --test-threads=1`
//!   mutant   : same with `--features spsc-test-hooks,mut_spsc_late_snapshot` (violation expected if the mutant is non-compliant).
//!
//! Distinguished stages: publication (producer call, `spsc_stats` counters), physical consumption (counters), application
//! (`spsc_hooks` journal, on the shard thread), response authorization (callbacks).

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::engine::{spsc_hooks, spsc_stats, SpscOpts};
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

const X: u128 = 4242;
const NEUTRAL: u128 = 7;

fn cfg() -> Config {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.storage.data_dir = None;
    c
}

#[test]
fn w_late_snapshot_cancel_before_push_same_shard() {
    let e = solid_engine_server::Engine::start_experimental_spsc(
        cfg(),
        SpscOpts {
            producers: 1,
            slots: 256,
        },
    )
    .unwrap();
    assert!(e.install_lane_producers(0));

    // Preconditions: X absent; M then S emitted from the same producer thread to the same shard (a single instance).
    assert_eq!(
        e.get(X).unwrap_err().code,
        ErrorCode::NotFound,
        "X doit être initialement absent"
    );

    spsc_hooks::arm();
    let (ntx, nrx) = channel();
    let deadline = Instant::now() + Duration::from_secs(10);
    // Neutral MPSC wake-up: brings the shard to the window. When the shard was already past the window as it was armed, it
    // answers and goes back to sleep: another wake-up is needed.
    let neutral = || {
        let ntx = ntx.clone();
        e.test_cancel_async(0, NEUTRAL, move |r| ntx.send(r).unwrap());
    };
    neutral();
    while !spsc_hooks::reached() {
        assert!(Instant::now() < deadline, "fenêtre non atteinte");
        if let Ok(r) = nrx.recv_timeout(Duration::from_millis(1)) {
            assert_eq!(r.unwrap_err().code, ErrorCode::NotFound);
            neutral();
        }
    }
    let before = spsc_stats::snapshot();

    let (ctx, crx) = channel();
    e.test_cancel_async(0, X, move |r| ctx.send(r).unwrap()); // M: published (MPSC) during the suspension
    let (ptx, prx) = channel();
    e.push_async(
        PushRequest {
            job_id: X,
            channel_id: 1,
            priority: 0,
            max_attempts: 3,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![7; 16],
        },
        move |r| ptx.send(r).unwrap(),
    ); // S: published (SPSC) after M
    let published = spsc_stats::snapshot();
    assert!(
        published[0] > before[0],
        "précondition : S doit avoir été publiée sur une lane SPSC"
    );
    assert!(
        published[1] > before[1],
        "précondition : M doit avoir été publiée en MPSC"
    );

    spsc_hooks::release();
    let neutral = nrx.recv_timeout(Duration::from_secs(10)).unwrap();
    let cancel = crx.recv_timeout(Duration::from_secs(10)).unwrap();
    let push = prx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(neutral.unwrap_err().code, ErrorCode::NotFound);
    assert!(push.is_ok());

    let j = spsc_hooks::journal();
    assert_eq!(
        spsc_hooks::OVERFLOW.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "journal borné : aucun débordement attendu"
    );
    let pos = |src, kind| {
        j.iter()
            .position(|&(s, k, id)| s == src && k == kind && id == X)
    };
    let m = pos(spsc_hooks::SRC_MAILBOX, spsc_hooks::KIND_CANCEL)
        .expect("M appliquée depuis la mailbox");
    let s = pos(spsc_hooks::SRC_LANE, spsc_hooks::KIND_PUSH).expect("S appliquée depuis la lane");
    eprintln!(
        "journal={j:?} cancel={cancel:?} stats={:?}",
        spsc_stats::snapshot()
    );

    // Independent oracle: application order (journal), result of M, final state of X.
    assert!(
        m < s,
        "VIOLATION D2 : S (SPSC) appliquée avant M (MPSC) qui la précède causalement"
    );
    assert_eq!(
        cancel.unwrap_err().code,
        ErrorCode::NotFound,
        "M (Cancel X) ne doit rien annuler : X n'existait pas encore"
    );
    assert!(e.get(X).is_ok(), "X doit exister après S");
    e.shutdown();
}
