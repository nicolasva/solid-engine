//! V3-C1-C1/C2 (writer par défaut, sans worker de snapshot) :
//! - L4 : le writer est déjà en échec quand le message `Snapshot` d'un cycle `InFlight` arrive : le cycle doit être
//!   finalisé (jeton libéré) alors qu'aucun snapshot n'a démarré ;
//! - C1-2 : un échec fail-stop observé seulement côté shard (writer mort) publie `terminal` : le donneur n'est plus choisi.
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1c_v3c1_finalize -- --nocapture --test-threads=1`
mod v3c1_common;
use solid_engine_server::engine::fault;
use solid_engine_server::Engine;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use v3c1_common::*;

fn l4(direct: bool) {
    let (e, root, cap, big) = rig_mode(if direct { "l4d" } else { "l4" }, direct);
    let d0 = diag(&e);
    fault::FAIL_ON_SNAPSHOT_MSG.store(true, SeqCst);
    assert!(e.push(req(1000, 0, big)).is_err(), "A refusé");
    let mut id = 1001u128;
    wait("cycle de B finalisé", 15, || {
        let _ = e.push(req(id, 0, big)); // refus coalescés tant que le cycle est en vol
        id += 1;
        diag(&e).pressure_failed >= 1
    });
    wait("jeton libéré", 5, || diag(&e).pressure_token == 0);
    let d1 = diag(&e);
    assert_eq!((d1.pressure_token_acquired, d1.pressure_token_released), (1, 1));
    assert_eq!((d1.pressure_failed, d1.capacity_snapshots_completed), (1, 0), "aucun snapshot n'a eu lieu");
    assert_eq!(d1.released_bytes, d0.released_bytes, "aucune restitution");
    assert_eq!(d1.pressure_wanted_timeout, 0, "libéré par finish, jamais par timeout");

    healthy_donor_serves_c_ex(&e, 2, true);
    assert_eq!(diag(&e).pressure_failed, 1);
    e.shutdown();

    // Les jobs acquittés (B : 30, A : 12, C : 1) survivent au redémarrage.
    let e = reopen(&root, cap);
    assert_eq!(jobs_present(&e), 43);
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    env_off();
}

/// C1-2 : le writer de B meurt (panique) : l'échec n'est connu que du shard (`WAL writer stopped`), pas de `fail()` du writer.
/// Sans publication côté shard, B (plus gros `reclaimable`) resterait sélectionnable et chaque cycle expirerait en T2.
fn c12(direct: bool) {
    let (e, root, cap, _big) = rig_mode(if direct { "c12d" } else { "c12" }, direct);
    fault::PANIC_AT_APPEND.store(1, SeqCst);
    let (tx, rx) = std::sync::mpsc::channel();
    let e2 = e.clone();
    std::thread::spawn(move || {
        let _ = tx.send(e2.push(req(9997, 1, 8)).is_err());
    });
    assert!(rx.recv_timeout(std::time::Duration::from_secs(10)).expect("Push sur B sans réponse"), "B en échec");
    assert_eq!(fault::PANIC_AT_APPEND.load(SeqCst), usize::MAX, "panique injectée");

    healthy_donor_serves_c_ex(&e, 1, true);
    let d = diag(&e);
    assert_eq!((d.pressure_failed, d.pressure_donor_terminal), (0, 0), "B n'a jamais été sélectionné");
    e.shutdown();

    let e = reopen(&root, cap);
    assert_eq!(jobs_present(&e), 43, "jobs acquittés conservés (le Push non acquitté de B n'existe pas)");
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    env_off();
}

/// L5 (sans worker) : le writer meurt en détenant le ticket. Le writer est le seul acteur disque : le unwind prouve la
/// quiescence ; `Drop` publie `terminal` puis finalise le cycle (jeton libéré par `finish`, jamais par timeout).
/// `hook` : L5 (`WRITER_PANIC_ON_SNAPSHOT_MSG`) ou L6 (`SHARD_PANIC_AFTER_BEGIN` : le shard meurt entre `begin` et l'envoi).
fn l5(tag: &str, hook: &std::sync::atomic::AtomicBool, direct: bool, reactor_dead: bool) {
    let (e, root, cap, big) = rig_mode(tag, direct);
    hook.store(true, SeqCst);
    assert!(e.push(req(1000, 0, big)).is_err(), "A refusé");
    let mut id = 1001u128;
    wait("cycle de B finalisé", 15, || {
        let _ = e.push(req(id, 0, big));
        id += 1;
        diag(&e).pressure_failed >= 1
    });
    wait("jeton libéré", 5, || diag(&e).pressure_token == 0);
    let d = diag(&e);
    assert!(!hook.load(SeqCst), "panique injectée");
    assert_eq!((d.pressure_token_acquired, d.pressure_token_released), (1, 1));
    assert_eq!((d.pressure_failed, d.capacity_snapshots_completed), (1, 0));
    assert_eq!(d.pressure_wanted_timeout, 0, "libéré par finish, jamais par timeout");
    // Reactor propriétaire mort (L6 direct) : un push vers B ne répond jamais (panique de reactor, hors périmètre C1-3B).
    healthy_donor_serves_c_ex(&e, 2, !reactor_dead);
    e.shutdown();
    let e = reopen(&root, cap);
    assert_eq!(jobs_present(&e), 43, "jobs acquittés conservés");
    e.shutdown();
    let _ = std::fs::remove_dir_all(&root);
    env_off();
}

#[test]
fn l5_writer_panic_holding_the_ticket_finalizes_the_cycle() {
    l5("l5", &fault::WRITER_PANIC_ON_SNAPSHOT_MSG, false, false);
}

#[test]
fn l6_shard_panic_between_begin_and_send_finalizes_the_cycle() {
    l5("l6", &fault::SHARD_PANIC_AFTER_BEGIN, false, false);
}

#[test]
fn l4_writer_already_failed_when_snapshot_arrives_releases_the_token() {
    l4(false);
}

#[test]
fn shard_side_failure_publishes_terminal_so_a_healthy_donor_is_chosen() {
    c12(false);
}

/// Mêmes scénarios avec un reactor propriétaire de chaque shard (`REACTOR_DIRECT`, Linux) : aucun thread de shard, `flush`
/// est appelé depuis `direct_flush`.
#[cfg(target_os = "linux")]
#[test]
fn l4_releases_the_token_with_reactor_owned_shards() {
    l4(true);
}

#[cfg(target_os = "linux")]
#[test]
fn shard_side_failure_publishes_terminal_with_reactor_owned_shards() {
    c12(true);
}

#[cfg(target_os = "linux")]
#[test]
fn l5_writer_panic_with_reactor_owned_shards() {
    l5("l5d", &fault::WRITER_PANIC_ON_SNAPSHOT_MSG, true, false);
}

#[cfg(target_os = "linux")]
#[test]
fn l6_shard_panic_between_begin_and_send_with_reactor_owned_shards() {
    l5("l6d", &fault::SHARD_PANIC_AFTER_BEGIN, true, true);
}

/// Redémarrage : le mode direct (reactor propriétaire des shards) n'est pas conservé.
fn reopen(root: &std::path::Path, cap: u64) -> Arc<Engine> {
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    start(root, cap)
}

fn jobs_present(e: &Engine) -> u64 {
    let s = e.stats(Some(1)).unwrap();
    s.ready + s.claimed + s.scheduled
}
