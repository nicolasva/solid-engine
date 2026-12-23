//! C1c-V3-B1/B2 (experimental, non-default): donor selection and `PressureWake` wake-up, at the controller level.
//! Only the public API is used; the wake emitter is simulated (journal + imposed result).
use solid_engine_core::capacity::{
    push_cost, select_donor, CapacityController, DonorView, ShardPressure, WakeResult,
};
use std::sync::atomic::{AtomicU8, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

const SENT: u8 = 0;
const FULL: u8 = 1;
const GONE: u8 = 2;

struct Rig {
    c: Arc<CapacityController>,
    p: Vec<Arc<ShardPressure>>,
    log: Arc<Mutex<Vec<(u16, u64)>>>,
    mode: Arc<AtomicU8>,
}

fn rig(shards: u16, multi: bool, reclaimable: &[u64]) -> Rig {
    let c = CapacityController::new(1_000_000);
    c.set_explicit_sync(true);
    c.set_pressure(true);
    c.set_pressure_multi(multi);
    let log = Arc::new(Mutex::new(Vec::new()));
    let mode = Arc::new(AtomicU8::new(SENT));
    let mut p = Vec::new();
    for s in 0..shards {
        let h = c.pressure_handle(s);
        h.publish_seqs(10, 5);
        h.publish_reclaimable(reclaimable[s as usize]);
        p.push(h);
        let (l, m) = (log.clone(), mode.clone());
        c.register_wake_sender(
            s,
            Box::new(move |epoch| {
                l.lock().unwrap().push((s, epoch));
                match m.load(SeqCst) {
                    FULL => WakeResult::Full,
                    GONE => WakeResult::Gone,
                    _ => WakeResult::Sent,
                }
            }),
        );
    }
    c.add_initial(1_000_000); // saturated capacity: every Push is refused, deficit = cost of the Push
    Rig { c, p, log, mode }
}

const LEN: usize = 100;

fn need() -> u64 {
    push_cost(LEN)
}

fn view(shard: u16, ready: bool, new_record: bool, reclaimable: u64) -> DonorView {
    DonorView {
        shard,
        ready,
        new_record,
        reclaimable,
    }
}

#[test]
fn b1_select_donor_is_argmax_among_eligible_with_stable_ties() {
    let v = [
        view(0, true, true, 100),
        view(1, true, true, 500),
        view(2, true, true, 300),
    ];
    assert_eq!(select_donor(&v, 200), Some(1));
    assert_eq!(select_donor(&v, 600), None, "aucun donneur suffisant");
    assert_eq!(select_donor(&v, 0), None, "rien à récupérer");
    let tie = [view(2, true, true, 500), view(1, true, true, 500)];
    assert_eq!(
        select_donor(&tie, 100),
        Some(1),
        "égalité : plus petit shard"
    );
    let excl = [
        view(0, false, true, 900),
        view(1, true, false, 900),
        view(2, true, true, 400),
    ];
    assert_eq!(
        select_donor(&excl, 100),
        Some(2),
        "non prêt ou sans record neuf : exclus"
    );
    assert_eq!(
        select_donor(&[view(0, true, true, 50)], 100),
        None,
        "reclaimable < need"
    );
}

#[test]
fn b1_refusal_on_a_selects_b_when_only_b_can_donate() {
    let r = rig(2, true, &[0, 10_000]);
    r.c.on_refusal(0, LEN);
    assert!(r.p[1].wanted() && !r.p[0].wanted());
    let d = r.c.diag();
    assert_eq!(
        (d.pressure_foreign_requests, d.capacity_snapshot_requests),
        (1, 1)
    );
    assert_eq!(r.log.lock().unwrap().len(), 1);
    assert_eq!(r.log.lock().unwrap()[0].0, 1, "le réveil part vers B");
}

#[test]
fn b1_largest_reclaimable_wins_and_single_donor() {
    let r = rig(3, true, &[1_000, 5_000, 3_000]);
    r.c.on_refusal(0, LEN);
    assert_eq!(
        (r.p[0].wanted(), r.p[1].wanted(), r.p[2].wanted()),
        (false, true, false)
    );
    assert_eq!(r.c.diag().capacity_snapshot_requests, 1);
}

#[test]
fn b1_no_sufficient_donor_is_counted_and_nothing_is_woken() {
    let r = rig(2, true, &[need() - 1, need() - 1]);
    r.c.on_refusal(0, LEN);
    let d = r.c.diag();
    assert_eq!(
        (d.pressure_insufficient, d.capacity_snapshot_requests),
        (1, 0)
    );
    assert!(r.log.lock().unwrap().is_empty() && !r.p[0].wanted() && !r.p[1].wanted());
}

#[test]
fn b1_donor_is_the_refused_shard_needs_no_wake() {
    let r = rig(2, true, &[10_000, 0]);
    r.c.on_refusal(0, LEN);
    assert!(r.p[0].wanted());
    let d = r.c.diag();
    assert_eq!(
        (d.pressure_foreign_requests, d.capacity_snapshot_requests),
        (0, 1)
    );
    assert!(
        r.log.lock().unwrap().is_empty(),
        "le thread courant est celui du donneur"
    );
}

#[test]
fn b1_multi_off_keeps_the_local_decision() {
    let r = rig(2, false, &[0, 10_000]);
    r.c.on_refusal(0, LEN);
    let d = r.c.diag();
    assert_eq!(
        (
            d.pressure_insufficient,
            d.capacity_snapshot_requests,
            d.pressure_foreign_requests
        ),
        (1, 0, 0)
    );
    assert!(!r.p[1].wanted() && r.log.lock().unwrap().is_empty());
}

#[test]
fn b2_a_storm_of_refusals_posts_a_single_wake() {
    let r = rig(2, true, &[0, 10_000]);
    for _ in 0..100 {
        r.c.on_refusal(0, LEN);
    }
    let d = r.c.diag();
    assert_eq!(
        r.log.lock().unwrap().len(),
        1,
        "au plus un réveil par cycle"
    );
    assert_eq!(
        (
            d.capacity_snapshot_requests,
            d.pressure_wake_sent,
            d.pressure_coalesced
        ),
        (1, 1, 99)
    );
}

#[test]
fn b2_full_counts_as_delivered_and_keeps_the_cycle() {
    let r = rig(2, true, &[0, 10_000]);
    r.mode.store(FULL, SeqCst);
    r.c.on_refusal(0, LEN);
    let d = r.c.diag();
    assert!(
        r.p[1].wanted(),
        "file pleine : le shard va tourner, le cycle reste demandé"
    );
    assert_eq!((d.pressure_wake_full, d.pressure_wake_gone), (1, 0));
}

#[test]
fn b2_gone_aborts_the_cycle_and_a_later_refusal_can_select_again() {
    let r = rig(2, true, &[0, 10_000]);
    r.mode.store(GONE, SeqCst);
    r.c.on_refusal(0, LEN);
    assert!(!r.p[1].wanted(), "shard parti : retour à Idle");
    assert_eq!(r.c.diag().pressure_wake_gone, 1);
    r.mode.store(SENT, SeqCst);
    r.c.on_refusal(0, LEN);
    assert!(r.p[1].wanted(), "un cycle suivant est sélectionnable");
    assert_eq!(r.log.lock().unwrap().len(), 2);
}

#[test]
fn b2_missing_sender_is_treated_as_gone() {
    let c = CapacityController::new(1_000_000);
    c.set_explicit_sync(true);
    c.set_pressure(true);
    c.set_pressure_multi(true);
    for s in 0..2u16 {
        let h = c.pressure_handle(s);
        h.publish_seqs(10, 5);
        h.publish_reclaimable(if s == 1 { 10_000 } else { 0 });
    }
    c.add_initial(1_000_000);
    c.on_refusal(0, LEN);
    assert!(!c.pressure_handle(1).wanted());
    assert_eq!(c.diag().pressure_wake_gone, 1);
}

#[test]
fn b2_a_stale_wake_is_recognised_and_never_starts_anything() {
    let r = rig(2, true, &[0, 10_000]);
    r.c.on_refusal(0, LEN);
    let epoch = r.log.lock().unwrap()[0].1;
    r.c.on_wake_applied(&r.p[1], epoch);
    assert_eq!(r.c.diag().pressure_wake_stale, 0, "réveil courant");
    // B starts then ends the cycle; an old wake-up arrives afterwards.
    let id = r.p[1].begin(&r.c).expect("Wanted -> InFlight");
    assert!(r.p[1].inflight_cycle().is_some());
    r.c.on_wake_applied(&r.p[1], epoch);
    assert_eq!(
        r.c.diag().pressure_wake_stale,
        0,
        "même epoch, cycle InFlight : toujours le cycle courant"
    );
    r.p[1].finish(&r.c, id, true);
    r.c.on_wake_applied(&r.p[1], epoch);
    assert_eq!(
        r.c.diag().pressure_wake_stale,
        1,
        "cycle terminé : réveil tardif"
    );
    r.c.on_wake_applied(&r.p[1], epoch + 99);
    assert_eq!(r.c.diag().pressure_wake_stale, 2, "epoch inconnu");
    assert!(
        !r.p[1].wanted() && r.p[1].inflight_cycle().is_none(),
        "un réveil ne démarre jamais de snapshot"
    );
}

/// R1-A P2: `Gone` (dead reactor) received while the cycle is InFlight releases nothing: the token stays held.
#[test]
fn r1a_p2_gone_on_inflight_cycle_never_releases_the_ticket() {
    let r = rig(2, true, &[0, 10_000]);
    r.c.on_refusal(0, LEN);
    let epoch = r.log.lock().unwrap()[0].1;
    let id = r.p[1].begin(&r.c).expect("Wanted -> InFlight");
    assert!(
        !r.p[1].abort_cycle(&r.c, epoch),
        "InFlight : abandon refusé"
    );
    assert_eq!(r.p[1].inflight_cycle(), Some(id));
    let d = r.c.diag();
    assert_eq!(
        (d.pressure_token_acquired, d.pressure_token_released),
        (1, 0)
    );
    r.p[1].finish(&r.c, id, true);
    assert_eq!(
        r.c.diag().pressure_token_released,
        1,
        "libéré par finish seulement"
    );
}

/// R1-A P3: a late `Gone` from an old cycle does not modify the next cycle.
#[test]
fn r1a_p3_late_gone_of_an_old_cycle_does_not_touch_the_next_cycle() {
    let r = rig(2, true, &[0, 10_000]);
    r.c.on_refusal(0, LEN);
    let old = r.log.lock().unwrap()[0].1;
    assert!(r.p[1].abort_cycle(&r.c, old), "P1 : Wanted abandonné");
    assert!(!r.p[1].wanted());
    r.c.on_refusal(0, LEN);
    assert!(r.p[1].wanted(), "autre cycle demandé");
    assert!(!r.p[1].abort_cycle(&r.c, old), "ancien epoch ignoré");
    assert!(r.p[1].wanted(), "cycle suivant intact");
    let id = r.p[1].begin(&r.c).expect("le cycle suivant démarre");
    assert!(!r.p[1].abort_cycle(&r.c, old));
    assert_eq!(r.p[1].inflight_cycle(), Some(id));
}
