//! C1b-V3-A multi-shard: a sync request under capacity refusal is routed to the shards that hold
//! `pending_sync` (capacity is global, only the owning writer can return it). Only the public API is used.
use solid_engine_core::capacity::{CapacityController, Ledger, SyncGuard, SyncProof, SyncState};
use std::sync::{Arc, Mutex};

type Stash = Arc<Mutex<Vec<SyncGuard>>>;

fn setup(limit: u64) -> (Arc<CapacityController>, Ledger, Ledger, Stash, Stash) {
    let c = CapacityController::new(limit);
    c.set_explicit_sync(true);
    let (a, b) = (Ledger::new(c.clone(), 0, 7), Ledger::new(c.clone(), 1, 7));
    let (sa, sb): (Stash, Stash) = (
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(Mutex::new(Vec::new())),
    );
    for (id, s) in [(0u16, sa.clone()), (1u16, sb.clone())] {
        c.register_sync_sender(
            id,
            Box::new(move |g| {
                s.lock().unwrap().push(g);
                true
            }),
        );
    }
    (c, a, b, sa, sb)
}

fn make_pending(c: &CapacityController, l: &mut Ledger, first_seq: u64, ino: u64, len: u64) {
    c.add_initial(len);
    l.on_open_segment(first_seq, Some((1, ino)), len);
    l.on_unlinked(first_seq, 1, Some((1, ino)), Some(len));
}

fn serve(c: &CapacityController, stash: &Stash, shard: u16, ledgers: &mut [&mut Ledger]) -> u64 {
    // Mimics the writer of `shard`: it only produces a proof (gen 7, stamp 1) for itself.
    let guards: Vec<SyncGuard> = stash.lock().unwrap().drain(..).collect();
    let mut released = 0;
    for g in guards {
        for l in ledgers.iter_mut() {
            let toks = l.release_due(&SyncProof::new(7, shard, 1));
            released += toks.iter().map(|t| t.bytes()).sum::<u64>();
            l.apply(toks);
        }
        g.finish(false);
    }
    let _ = c;
    released
}

fn lens(a: &Stash, b: &Stash) -> (usize, usize) {
    (a.lock().unwrap().len(), b.lock().unwrap().len())
}

fn consistent(c: &CapacityController) {
    let sum: u64 = c.pending_by_shard().iter().map(|(_, b)| b).sum();
    assert_eq!(
        sum,
        c.diag().pending_sync_bytes,
        "pending global = somme des pending par shard"
    );
}

#[test]
fn a1_pending_only_on_b_request_goes_to_b() {
    let (c, mut a, mut b, sa, sb) = setup(10_000);
    c.add_initial(4_000);
    make_pending(&c, &mut b, 1, 1, 6_000);
    assert_eq!(c.pending_by_shard(), vec![(0, 0), (1, 6_000)]);
    assert!(!c.try_reserve(32));

    c.on_refusal(0, 32); // the refused Push is on A
    let d1 = c.diag();
    assert_eq!(d1.refused_recoverable_by_sync, 1);
    assert_eq!(
        lens(&sa, &sb),
        (0, 1),
        "A n'a pas de pending : seul B est sollicité"
    );
    assert_eq!(d1.sync_requests_foreign, 1);

    // A6: the proof of another shard returns nothing (stale_proof), even when presented to B's ledger.
    let toks = b.release_due(&SyncProof::new(7, 0, 1));
    assert!(toks.is_empty());
    assert_eq!(c.diag().stale_proof, 1);

    let freed = serve(&c, &sb, 1, &mut [&mut a, &mut b]);
    let d2 = c.diag();
    assert_eq!((freed, d2.used, d2.pending_sync_bytes), (6_000, 4_000, 0));
    assert!(c.try_reserve(32), "admis après la synchronisation de B");
    assert_eq!(d2.double_release_rejected, 0);
    consistent(&c);
}

#[test]
fn a2_pending_split_all_donors_requested_deficit_covered() {
    let (c, mut a, mut b, sa, sb) = setup(10_000);
    c.add_initial(6_000);
    make_pending(&c, &mut a, 1, 1, 2_000);
    make_pending(&c, &mut b, 1, 2, 2_000);
    c.add_initial(3_000 - 100); // deficit > 2 000 (a single donor is not enough), < 4 000
    c.on_refusal(0, 32);
    assert_eq!(lens(&sa, &sb), (1, 1), "les deux donneurs sont sollicités");
    let fa = serve(&c, &sa, 0, &mut [&mut a, &mut b]);
    let fb = serve(&c, &sb, 1, &mut [&mut a, &mut b]);
    assert_eq!((fa, fb), (2_000, 2_000));
    assert!(c.try_reserve(32));
    assert_eq!(c.diag().double_release_rejected, 0);
    consistent(&c);
}

#[test]
fn a3_try_send_failure_does_not_block_other_donors_nor_the_gate() {
    let c = CapacityController::new(10_000);
    c.set_explicit_sync(true);
    let (mut a, mut b) = (Ledger::new(c.clone(), 0, 7), Ledger::new(c.clone(), 1, 7));
    let sb: Stash = Arc::new(Mutex::new(Vec::new()));
    c.register_sync_sender(0, Box::new(|_g| false)); // A's queue is full: the guard is abandoned
    let sb2 = sb.clone();
    c.register_sync_sender(
        1,
        Box::new(move |g| {
            sb2.lock().unwrap().push(g);
            true
        }),
    );
    c.add_initial(4_000);
    make_pending(&c, &mut a, 1, 1, 3_000);
    make_pending(&c, &mut b, 1, 2, 3_000);
    c.on_refusal(0, 32);
    let d = c.diag();
    assert_eq!(d.explicit_send_failures, 1);
    assert_eq!(
        sb.lock().unwrap().len(),
        1,
        "B reste sollicité malgré l'échec de A"
    );
    assert_eq!(
        c.sync_state(0),
        SyncState::Idle,
        "single-flight de A libéré sans backoff"
    );
    // New refusal: A is tried again (no blocking), B is coalesced (already in flight).
    c.on_refusal(0, 32);
    let d = c.diag();
    assert_eq!(
        (
            d.explicit_send_failures,
            d.sync_coalesced,
            d.sync_backoff_skips
        ),
        (2, 1, 0)
    );
    assert_eq!(sb.lock().unwrap().len(), 1);
}

#[test]
fn a4_backoff_is_per_shard_and_expires() {
    let (c, mut a, mut b, sa, sb) = setup(10_000);
    c.add_initial(4_000);
    make_pending(&c, &mut a, 1, 1, 3_000);
    make_pending(&c, &mut b, 1, 2, 3_000);
    c.on_refusal(0, 32);
    assert_eq!(lens(&sa, &sb), (1, 1));
    // B's writer fails (backoff); A's succeeds.
    let gb: Vec<_> = sb.lock().unwrap().drain(..).collect();
    gb.into_iter().for_each(|g| g.finish(true));
    sa.lock().unwrap().drain(..).for_each(|g| g.finish(false));
    c.on_refusal(0, 32);
    assert_eq!(
        lens(&sa, &sb),
        (1, 0),
        "A relancé, B différé par son backoff"
    );
    assert_eq!(c.diag().sync_backoff_skips, 1);
    sa.lock().unwrap().drain(..).for_each(|g| g.finish(false));
    std::thread::sleep(std::time::Duration::from_millis(60));
    c.on_refusal(0, 32);
    assert_eq!(
        lens(&sa, &sb),
        (1, 1),
        "après 50 ms, B est de nouveau sollicité"
    );
}

#[test]
fn a5_single_shard_unchanged() {
    let c = CapacityController::new(10_000);
    c.set_explicit_sync(true);
    let mut a = Ledger::new(c.clone(), 0, 7);
    let sa: Stash = Arc::new(Mutex::new(Vec::new()));
    let s = sa.clone();
    c.register_sync_sender(
        0,
        Box::new(move |g| {
            s.lock().unwrap().push(g);
            true
        }),
    );
    c.add_initial(4_000);
    make_pending(&c, &mut a, 1, 1, 6_000);
    c.on_refusal(0, 32);
    let d = c.diag();
    assert_eq!(
        (
            sa.lock().unwrap().len(),
            d.explicit_sync_requests,
            d.sync_requests_foreign
        ),
        (1, 1, 0)
    );
}

#[test]
fn a6_concurrent_refusals_never_double_release() {
    let (c, mut a, mut b, sa, sb) = setup(10_000);
    c.add_initial(4_000);
    make_pending(&c, &mut b, 1, 1, 6_000);
    let hs: Vec<_> = (0..8)
        .map(|i| {
            let c = c.clone();
            std::thread::spawn(move || {
                for _ in 0..200 {
                    c.on_refusal((i % 2) as u16, 32);
                }
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    assert_eq!(
        lens(&sa, &sb),
        (0, 1),
        "single-flight : une seule demande en vol vers B"
    );
    let freed = serve(&c, &sb, 1, &mut [&mut a, &mut b]);
    let again = serve(&c, &sb, 1, &mut [&mut a, &mut b]);
    let d = c.diag();
    assert_eq!((freed, again, d.used), (6_000, 0, 4_000));
    assert_eq!(d.double_release_rejected, 0);
    consistent(&c);
}

#[test]
fn a7_global_pending_equals_sum_over_cycles() {
    let (c, mut a, mut b, _sa, _sb) = setup(1_000_000);
    for cycle in 0..50u64 {
        make_pending(&c, &mut a, cycle * 2 + 1, cycle * 2 + 1, 100 + cycle);
        make_pending(&c, &mut b, cycle * 2 + 1, 1000 + cycle, 50 + cycle);
        consistent(&c);
        if cycle % 3 == 0 {
            let toks = a.release_due(&SyncProof::new(7, 0, 1));
            a.apply(toks);
            consistent(&c);
        }
    }
    let toks = b.release_due(&SyncProof::new(7, 1, 1));
    b.apply(toks);
    let toks = a.release_due(&SyncProof::new(7, 0, 1));
    a.apply(toks);
    consistent(&c);
    assert_eq!(c.diag().pending_sync_bytes, 0);
}
