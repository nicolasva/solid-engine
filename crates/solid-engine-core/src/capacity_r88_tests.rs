//! R8-8 (D150): single arbitration `begin` / `abort_cycle` of the V3-B3 donor cycle. Token possession is read from the
//! `global_token` word itself and from the shard state, never inferred from the acquired/returned counters of the mechanism under test.
use super::*;

fn ctl() -> Arc<CapacityController> {
    let c = CapacityController::new(1_000_000);
    c.set_explicit_sync(true);
    c.set_pressure(true);
    c.set_pressure_multi(true);
    c
}
fn shard(c: &Arc<CapacityController>, id: u16) -> Arc<ShardPressure> {
    let p = c.pressure_handle(id);
    p.publish_seqs(10, 5);
    p.publish_reclaimable(50_000);
    p
}
fn held(c: &CapacityController, donor: u16, epoch: u64) -> bool {
    c.global_token() == token_value(donor, epoch)
}
fn state(p: &ShardPressure) -> u8 {
    p.state.load(SeqCst)
}

/// 1. abort wins before begin.
#[test]
fn s1_abort_before_begin() {
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p.abort_cycle(&c, e));
    assert!(p.begin(&c).is_none());
    assert_eq!(
        (c.global_token(), state(&p), p.inflight_cycle()),
        (0, P_IDLE, None)
    );
    assert!(
        !p.abort_cycle(&c, e),
        "abandon rejoué : sans effet, pas de double restitution"
    );
}

/// 2. begin wins before abort.
#[test]
fn s2_begin_before_abort() {
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    let id = p.begin(&c).unwrap();
    assert!(!p.abort_cycle(&c, e));
    assert!(
        held(&c, 1, e) && p.inflight_cycle() == Some(id),
        "InFlight conserve le jeton"
    );
    p.finish(&c, id, true);
    assert_eq!(c.global_token(), 0);
}

/// 4. abort won the arbitration but the return is delayed: begin loses, the token stays held (K=1), no other donor obtains it, then the return completes exactly once.
#[test]
fn s4_abort_won_release_delayed() {
    let c = ctl();
    let (p1, p0) = (shard(&c, 1), shard(&c, 0));
    let e = c.start_cycle(1, &p1, 100, 100).unwrap();
    assert!(p1
        .wanted_epoch
        .compare_exchange(e, ARB_DECIDED, SeqCst, SeqCst)
        .is_ok()); // abort: arbitration won
    assert!(
        p1.begin(&c).is_none(),
        "begin perd, même avant la fin de l'abandon"
    );
    assert!(
        c.start_cycle(0, &p0, 100, 100).is_none(),
        "jeton encore détenu : K=1"
    );
    assert!(held(&c, 1, e));
    let _ = p1.state.compare_exchange(P_WANTED, P_IDLE, SeqCst, SeqCst); // abort: continuation
    p1.release_token_of(&c, e);
    assert_eq!(c.global_token(), 0);
    p1.release_token_of(&c, e);
    assert_eq!(c.global_token(), 0, "seconde restitution sans effet");
    assert!(c.start_cycle(0, &p0, 100, 100).is_some());
}

/// 5. begin won the arbitration but the InFlight state is not yet published: abort loses, the token is not returned.
#[test]
fn s5_begin_won_inflight_publication_delayed() {
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p
        .wanted_epoch
        .compare_exchange(e, ARB_DECIDED, SeqCst, SeqCst)
        .is_ok()); // begin: arbitration won
    assert!(!p.abort_cycle(&c, e));
    assert!(held(&c, 1, e) && state(&p) == P_WANTED);
    // shard shutdown during the window: a cycle whose begin won the arbitration is never abandoned (nor is the token returned)
    p.mark_terminal(&c);
    assert!(
        held(&c, 1, e) && state(&p) == P_WANTED,
        "mark_terminal ne touche pas un cycle déjà décidé"
    );
    assert!(p
        .state
        .compare_exchange(P_WANTED, P_INFLIGHT, SeqCst, SeqCst)
        .is_ok()); // begin: continuation
    assert!(held(&c, 1, e));
}

/// 6. transition failing after arbitration (inconsistent state injected): token returned exactly once, nothing more.
#[test]
fn s6_state_transition_fails_after_arbitration() {
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    p.state.store(P_INFLIGHT, SeqCst); // injection: abort's Wanted -> Idle CAS will fail
    assert!(p.abort_cycle(&c, e));
    assert_eq!(c.global_token(), 0, "responsabilité du jeton non perdue");
    assert!(!p.abort_cycle(&c, e));
    assert_eq!(
        state(&p),
        P_INFLIGHT,
        "l'état d'un cycle non Wanted n'est pas touché"
    );
}

/// 7. reuse after abandonment; 9/10. late calls from an old generation.
#[test]
fn s7_s9_s10_reuse_after_abort_and_stale_generation_calls() {
    let c = ctl();
    let p = shard(&c, 1);
    let e1 = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p.abort_cycle(&c, e1));
    let e2 = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(e2 > e1);
    assert!(
        !p.abort_cycle(&c, e1),
        "abort tardif (e1) sans effet sur e2"
    );
    assert!(
        p.wanted_epoch
            .compare_exchange(e1, ARB_DECIDED, SeqCst, SeqCst)
            .is_err(),
        "begin tardif (e1) : CAS d'arbitrage perdu"
    );
    assert!(held(&c, 1, e2) && p.wanted());
    assert!(
        !c.release_token(token_value(1, e1)),
        "restitution tardive rejetée"
    );
    assert!(held(&c, 1, e2));
    assert!(p.begin(&c).is_some());
    assert!(held(&c, 1, e2));
}

/// 8. reuse after normal termination.
#[test]
fn s8_reuse_after_normal_termination() {
    let c = ctl();
    let p = shard(&c, 1);
    let e1 = c.start_cycle(1, &p, 100, 100).unwrap();
    let id = p.begin(&c).unwrap();
    p.finish(&c, id, true);
    assert_eq!(c.global_token(), 0);
    let e2 = loop {
        if let Some(e) = c.start_cycle(1, &p, 100, 100) {
            break e;
        }
        std::thread::yield_now();
    };
    assert!(e2 > e1);
    assert!(!p.abort_cycle(&c, e1));
    let id2 = p.begin(&c).unwrap();
    assert!(id2 > id && held(&c, 1, e2));
}

/// 11. deux donneurs, K = 1.
#[test]
fn s11_two_donors_k1() {
    let c = ctl();
    let (p0, p1) = (shard(&c, 0), shard(&c, 1));
    let e0 = c.start_cycle(0, &p0, 100, 100).unwrap();
    assert!(c.start_cycle(1, &p1, 100, 100).is_none());
    assert!(p0.begin(&c).is_some());
    assert!(
        c.start_cycle(1, &p1, 100, 100).is_none(),
        "InFlight conserve le jeton : K=1"
    );
    assert!(held(&c, 0, e0));
}

/// 12. non-donor cycle: historical behavior (no arbiter, begin starts; a stale DECIDED is cleared).
#[test]
fn s12_non_donor_cycle_unchanged() {
    let c = CapacityController::new(1_000_000);
    let p = c.pressure_handle(0);
    p.request(&c);
    assert!(p.wanted() && p.wanted_epoch.load(SeqCst) == 0);
    let id = p.begin(&c).unwrap();
    p.finish(&c, id, true);
    assert_eq!(c.global_token(), 0);
    // after a donor decision, a non-donor cycle still starts
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p.abort_cycle(&c, e));
    assert_eq!(p.wanted_epoch.load(SeqCst), ARB_DECIDED);
    p.request(&c);
    assert_eq!(
        p.wanted_epoch.load(SeqCst),
        0,
        "décision périmée effacée par le publieur non-donneur"
    );
    assert!(p.begin(&c).is_some());
    assert_eq!(c.global_token(), 0, "aucun jeton impliqué");
}

/// 3. real concurrency (barrier): exactly one winner AND consistent possession, read from the token word.
#[test]
fn s3_concurrent_begin_abort_exactly_one_winner() {
    let (mut b, mut a) = (0u32, 0u32);
    for round in 0..4000u64 {
        let c = ctl();
        let p = shard(&c, 1);
        let e = c.start_cycle(1, &p, 100, 100).unwrap();
        let bar = Arc::new(std::sync::Barrier::new(2));
        let (p1, c1, b1) = (p.clone(), c.clone(), bar.clone());
        let t1 = std::thread::spawn(move || {
            b1.wait();
            p1.begin(&c1)
        });
        let (p2, c2) = (p.clone(), c.clone());
        let t2 = std::thread::spawn(move || {
            bar.wait();
            p2.abort_cycle(&c2, e)
        });
        let (began, aborted) = (t1.join().unwrap(), t2.join().unwrap());
        assert!(
            began.is_some() ^ aborted,
            "tour {round} : ({began:?}, {aborted})"
        );
        if let Some(id) = began {
            b += 1;
            assert!(
                held(&c, 1, e) && state(&p) == P_INFLIGHT && p.inflight_cycle() == Some(id),
                "tour {round} : begin gagnant, jeton conservé"
            );
            p.finish(&c, id, true);
        } else {
            a += 1;
            assert!(
                c.global_token() == 0 && state(&p) == P_IDLE && p.inflight_cycle().is_none(),
                "tour {round} : abandon, jeton rendu"
            );
        }
        assert_eq!(c.global_token(), 0);
    }
    println!("s3 : begin {b}, abort {a}");
}

// ---- D158: old `begin` call, suspended at a precise point, resumed after the cycle is reused ----
fn set_hook(step: u8, f: impl FnOnce() + 'static) {
    let mut f = Some(f);
    BEGIN_HOOK.with(|c| {
        *c.borrow_mut() = Some(Box::new(move |s| {
            if s == step {
                if let Some(f) = f.take() {
                    f()
                }
            }
        }))
    });
}
fn clear_hook() {
    BEGIN_HOOK.with(|c| *c.borrow_mut() = None);
}

/// g1: `begin` observed `Wanted(A)`, A is abandoned, B is published in two steps (epoch written, `Wanted` not yet).
/// The old `begin` must not consume B's arbitration; B remains startable after its publication ends.
#[test]
fn g1_stale_begin_cannot_consume_partially_published_cycle() {
    let c = ctl();
    let p = shard(&c, 1);
    let a = c.start_cycle(1, &p, 100, 100).unwrap();
    let (c2, p2) = (c.clone(), p.clone());
    let b = a + 1;
    set_hook(2, move || {
        assert!(p2.abort_cycle(&c2, a));
        assert_eq!(c2.global_token(), 0);
        assert_eq!(c2.wake_epoch.fetch_add(1, SeqCst) + 1, b);
        assert!(c2
            .global_token
            .compare_exchange(0, token_value(1, b), SeqCst, SeqCst)
            .is_ok());
        p2.token_epoch.store(b, SeqCst);
        p2.wanted_epoch.store(b, SeqCst); // partial publication: state still Idle
    });
    assert!(p.begin(&c).is_none());
    clear_hook();
    assert_eq!(
        p.wanted_epoch.load(SeqCst),
        b,
        "l'arbitrage de B n'a pas été consommé"
    );
    assert!(
        p.state
            .compare_exchange(P_IDLE, P_WANTED, SeqCst, SeqCst)
            .is_ok(),
        "fin de la publication de B"
    );
    let id = p.begin(&c).expect("B démarre normalement");
    assert!(held(&c, 1, b) && p.inflight_cycle() == Some(id));
    p.finish(&c, id, true);
    assert_eq!(c.global_token(), 0);
}

/// g2: `begin` reads epoch = 0 (no cycle), then a donor fully publishes B. Without re-reading the epoch, `begin` would start
/// B without arbitration and a concurrent abandonment would return the token of an InFlight cycle (R8-8).
#[test]
fn g2_zero_epoch_read_before_donor_publication_does_not_skip_arbitration() {
    let c = ctl();
    let p = shard(&c, 1);
    let (c2, p2) = (c.clone(), p.clone());
    set_hook(1, move || {
        c2.start_cycle(1, &p2, 100, 100).unwrap();
    });
    assert!(
        p.begin(&c).is_none(),
        "epoch périmé : appel perdu, cycle B intact"
    );
    clear_hook();
    let e = p.wanted_epoch.load(SeqCst);
    assert!(e != 0 && e != ARB_DECIDED && held(&c, 1, e) && state(&p) == P_WANTED);
    let id = p.begin(&c).unwrap();
    assert!(!p.abort_cycle(&c, e) && held(&c, 1, e) && p.inflight_cycle() == Some(id));
    p.finish(&c, id, true);
    assert_eq!(c.global_token(), 0);
}

/// g3: full reuse (A abandoned, B published) between the observation of `Wanted` and the re-read of the epoch.
#[test]
fn g3_stale_begin_after_full_reuse_is_lost() {
    let c = ctl();
    let p = shard(&c, 1);
    let a = c.start_cycle(1, &p, 100, 100).unwrap();
    let (c2, p2) = (c.clone(), p.clone());
    set_hook(2, move || {
        assert!(p2.abort_cycle(&c2, a));
        c2.start_cycle(1, &p2, 100, 100).unwrap();
    });
    assert!(p.begin(&c).is_none());
    clear_hook();
    let b = p.wanted_epoch.load(SeqCst);
    assert!(b > a && b != ARB_DECIDED && held(&c, 1, b) && state(&p) == P_WANTED);
    assert!(
        !p.abort_cycle(&c, a),
        "abandon d'une ancienne génération : sans effet"
    );
    assert!(held(&c, 1, b));
}

/// g4: epoch domain. `ARB_DECIDED` is never assigned; exhaustion refuses outright, without a token.
#[test]
fn g4_epoch_domain_excludes_arb_decided_and_exhaustion_is_refused() {
    let c = ctl();
    let p = shard(&c, 1);
    const { assert!(ARB_DECIDED > TOKEN_EPOCH_MASK) };
    c.wake_epoch.store(TOKEN_EPOCH_MASK - 1, SeqCst);
    let last = c.start_cycle(1, &p, 100, 100).unwrap();
    assert_eq!(last, TOKEN_EPOCH_MASK);
    assert!(p.abort_cycle(&c, last));
    assert!(
        c.start_cycle(1, &p, 100, 100).is_none(),
        "epoch > masque : refusé"
    );
    assert_eq!(c.global_token(), 0);
    c.wake_epoch.store(u64::MAX - 1, SeqCst);
    assert!(
        c.start_cycle(1, &p, 100, 100).is_none(),
        "epoch = u64::MAX (ARB_DECIDED) : refusé"
    );
    assert_eq!((c.global_token(), state(&p)), (0, P_IDLE));
    assert!(
        !p.abort_cycle(&c, ARB_DECIDED),
        "abort refuse ARB_DECIDED comme epoch"
    );
}
