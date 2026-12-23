//! V3-C1-C1 (experimental snapshot worker enabled): failed `snapshot_begin` (L1) and failed send to the worker (L2)
//! finalize the `InFlight` cycle although no job started (no snapshot file published).
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1c_v3c1_worker -- --nocapture --test-threads=1`
mod v3c1_common;
use solid_engine_server::engine::fault;
use solid_engine_server::Engine;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use v3c1_common::*;

fn snap_files(root: &std::path::Path) -> usize {
    (0..SHARDS)
        .flat_map(|s| std::fs::read_dir(root.join(format!("shard-{s}"))).unwrap())
        .filter(|f| {
            f.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".snap")
        })
        .count()
}

fn scenario(tag: &str, hook: &AtomicBool) {
    scenario_ex(tag, hook, false)
}

/// `published`: the snapshot file was published before the panic (result lost, cycle still a failure).
fn scenario_ex(tag: &str, hook: &AtomicBool, published: bool) {
    // Read only once by the engine: set before the first engine creation in the process.
    std::env::set_var("SOLID_ENGINE_SNAPSHOT_WORKER", "1");
    let (e, root, cap, big) = rig(tag);
    let d0 = diag(&e);
    let snaps0 = snap_files(&root);
    hook.store(true, SeqCst);
    assert!(e.push(req(1000, 0, big)).is_err(), "A refusé");
    let mut id = 1001u128;
    wait("cycle de B finalisé", 15, || {
        let _ = e.push(req(id, 0, big));
        id += 1;
        diag(&e).pressure_failed >= 1
    });
    wait("jeton libéré", 5, || diag(&e).pressure_token == 0);
    let d1 = diag(&e);
    assert!(!hook.load(SeqCst), "injection consommée");
    assert_eq!(
        (d1.pressure_token_acquired, d1.pressure_token_released),
        (1, 1)
    );
    assert_eq!(
        (d1.pressure_failed, d1.capacity_snapshots_completed),
        (1, 0)
    );
    assert_eq!(d1.released_bytes, d0.released_bytes, "aucune restitution");
    assert_eq!(
        d1.pressure_wanted_timeout, 0,
        "libéré par finish, jamais par timeout"
    );
    if !published {
        assert_eq!(
            snap_files(&root),
            snaps0,
            "aucun snapshot publié par le cycle échoué"
        );
    }

    healthy_donor_serves_c_ex(&e, 2, true);
    e.shutdown();
    let e = start(&root, cap);
    assert_eq!(jobs_present(&e), 43, "jobs acquittés conservés");
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    env_off();
}

#[test]
fn l1_snapshot_begin_failure_finalizes_the_cycle() {
    scenario("l1", &fault::SNAPSHOT_BEGIN_FAIL);
}

#[test]
fn l2_worker_send_failure_finalizes_the_cycle() {
    scenario("l2", &fault::WORKER_SEND_FAIL);
}

#[test]
fn l4_worker_mode_writer_already_failed_finalizes_the_cycle() {
    scenario("l4w", &fault::FAIL_ON_SNAPSHOT_MSG);
}

// L7: snapshot worker panic. `catch_unwind` converts it to `SnapDone(Err)`; the writer finalizes (failure) and the shard becomes terminal.
#[test]
fn l7_worker_panic_in_publish_finalizes_the_cycle() {
    scenario("l7a", &fault::WORKER_PANIC_IN_PUBLISH);
}

#[test]
fn l7_worker_panic_after_publish_finalizes_the_cycle() {
    scenario_ex("l7b", &fault::WORKER_PANIC_AFTER_PUBLISH, true);
}

/// L5 (worker): the writer dies right after handing the job to the worker. The ticket is moved into the job: the writer
/// can no longer finalize it. As long as the worker publishes (I/O frozen at boundary 2), the token stays taken; it is
/// released only once `publish` finishes (`SnapDone` no longer has a recipient: `Drop` of the ticket in the worker).
#[test]
fn l5_writer_panic_while_worker_publishes_keeps_the_token_until_the_worker_is_done() {
    use solid_engine_storage::{SNAPSHOT_HELD, SNAPSHOT_HOLD_AT};
    std::env::set_var("SOLID_ENGINE_SNAPSHOT_WORKER", "1");
    let (e, root, cap, big) = rig("l5w");
    SNAPSHOT_HELD.store(false, SeqCst);
    SNAPSHOT_HOLD_AT.store(2, SeqCst);
    fault::WRITER_PANIC_AFTER_WORKER_SEND.store(true, SeqCst);
    assert!(e.push(req(1000, 0, big)).is_err(), "A refusé");
    let mut id = 1001u128;
    wait("worker figé à la frontière 2", 15, || {
        let _ = e.push(req(id, 0, big));
        id += 1;
        SNAPSHOT_HELD.load(SeqCst)
    });
    wait("panique du writer", 5, || {
        !fault::WRITER_PANIC_AFTER_WORKER_SEND.load(SeqCst)
    });
    // Worker blocked: the token must stay taken, no finalization, no timeout.
    for _ in 0..100 {
        std::thread::sleep(std::time::Duration::from_millis(10));
        let d = diag(&e);
        assert_ne!(
            d.pressure_token, 0,
            "jeton libéré alors que le worker publie encore"
        );
        assert_eq!(
            (
                d.pressure_failed,
                d.pressure_token_released,
                d.pressure_wanted_timeout
            ),
            (0, 0, 0)
        );
    }
    SNAPSHOT_HOLD_AT.store(0, SeqCst);
    wait("jeton libéré après la fin du worker", 10, || {
        diag(&e).pressure_token == 0
    });
    let d = diag(&e);
    assert_eq!(
        (d.pressure_token_acquired, d.pressure_token_released),
        (1, 1)
    );
    assert_eq!((d.pressure_failed, d.capacity_snapshots_completed), (1, 0));
    assert_eq!(
        d.pressure_wanted_timeout, 0,
        "libéré par le ticket, jamais par timeout"
    );
    healthy_donor_serves_c_ex(&e, 2, true);
    e.shutdown();
    let e = start(&root, cap);
    assert_eq!(jobs_present(&e), 43, "jobs acquittés conservés");
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    env_off();
}

/// SnapDone received by the writer which dies before taking its ticket: destroying the message finalizes the cycle.
#[test]
fn l5_snapdone_received_but_not_consumed_finalizes_the_cycle() {
    scenario_ex("l5sd", &fault::WRITER_PANIC_ON_SNAPDONE, true);
}

/// SnapDone queued (worker finished) while the delayed writer dies without ever consuming it: destroying the
/// `Receiver` destroys the message and its ticket. The snapshot is published on disk, but neither `snapshot_finish` nor unlink.
#[test]
fn l5_snapdone_queued_when_the_writer_dies_finalizes_the_cycle() {
    fault::WRITER_PANIC_AFTER_WORKER_SEND_DELAY_MS.store(1000, SeqCst);
    scenario_ex("l5sq", &fault::WRITER_PANIC_AFTER_WORKER_SEND, true);
    fault::WRITER_PANIC_AFTER_WORKER_SEND_DELAY_MS.store(0, SeqCst);
}

/// Fresh engine: B (shard 1) receives 30 jobs (largest `reclaimable`), then `settle`. Returns (engine, directory, capacity, `big`).
fn rig(tag: &str) -> (Arc<Engine>, std::path::PathBuf, u64, usize) {
    rig_mode(tag, false)
}

fn jobs_present(e: &Engine) -> u64 {
    let s = e.stats(Some(1)).unwrap();
    s.ready + s.claimed + s.scheduled
}
