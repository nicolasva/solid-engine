//! V3-C1-C1 (worker de snapshot expérimental activé) : `snapshot_begin` en échec (L1) et envoi au worker en échec (L2)
//! finalisent le cycle `InFlight` alors qu'aucun job n'a démarré (aucun fichier snapshot publié).
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1c_v3c1_worker -- --nocapture --test-threads=1`
mod v3c1_common;
use solid_engine_server::engine::fault;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use v3c1_common::*;

fn snap_files(root: &std::path::Path) -> usize {
    (0..SHARDS)
        .flat_map(|s| std::fs::read_dir(root.join(format!("shard-{s}"))).unwrap())
        .filter(|f| f.as_ref().unwrap().file_name().to_string_lossy().ends_with(".snap"))
        .count()
}

fn scenario(tag: &str, hook: &AtomicBool) {
    scenario_ex(tag, hook, false)
}

/// `published` : le fichier snapshot a été publié avant la panique (résultat perdu, cycle tout de même en échec).
fn scenario_ex(tag: &str, hook: &AtomicBool, published: bool) {
    // Lu une seule fois par le moteur : défini avant la première création de moteur du processus.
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
    assert_eq!((d1.pressure_token_acquired, d1.pressure_token_released), (1, 1));
    assert_eq!((d1.pressure_failed, d1.capacity_snapshots_completed), (1, 0));
    assert_eq!(d1.released_bytes, d0.released_bytes, "aucune restitution");
    assert_eq!(d1.pressure_wanted_timeout, 0, "libéré par finish, jamais par timeout");
    if !published {
        assert_eq!(snap_files(&root), snaps0, "aucun snapshot publié par le cycle échoué");
    }

    healthy_donor_serves_c(&e, 2);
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

// L7 : panique du snapshot worker. `catch_unwind` la convertit en `SnapDone(Err)` ; le writer finalise (échec) et le shard devient terminal.
#[test]
fn l7_worker_panic_in_publish_finalizes_the_cycle() {
    scenario("l7a", &fault::WORKER_PANIC_IN_PUBLISH);
}

#[test]
fn l7_worker_panic_after_publish_finalizes_the_cycle() {
    scenario_ex("l7b", &fault::WORKER_PANIC_AFTER_PUBLISH, true);
}
