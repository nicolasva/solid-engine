//! R8-8 (D150) : arbitrage unique `begin` / `abort_cycle` du cycle donneur V3-B3. La possession du jeton est lue sur le mot
//! `global_token` lui-même et sur l'état du shard, jamais déduite des compteurs acquis/rendus du mécanisme testé.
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

/// 1. abort gagne avant begin.
#[test]
fn s1_abort_before_begin() {
    let (c, p) = (ctl(), ());
    let _ = p;
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p.abort_cycle(&c, e));
    assert!(p.begin(&c).is_none());
    assert_eq!((c.global_token(), state(&p), p.inflight_cycle()), (0, P_IDLE, None));
    assert!(!p.abort_cycle(&c, e), "abandon rejoué : sans effet, pas de double restitution");
}

/// 2. begin gagne avant abort.
#[test]
fn s2_begin_before_abort() {
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    let id = p.begin(&c).unwrap();
    assert!(!p.abort_cycle(&c, e));
    assert!(held(&c, 1, e) && p.inflight_cycle() == Some(id), "InFlight conserve le jeton");
    p.finish(&c, id, true);
    assert_eq!(c.global_token(), 0);
}

/// 4. abort a gagné l'arbitrage mais la restitution est retardée : begin perd, le jeton reste détenu (K=1), aucun autre
/// donneur ne l'obtient, puis la restitution se termine une seule fois.
#[test]
fn s4_abort_won_release_delayed() {
    let c = ctl();
    let (p1, p0) = (shard(&c, 1), shard(&c, 0));
    let e = c.start_cycle(1, &p1, 100, 100).unwrap();
    assert!(p1.wanted_epoch.compare_exchange(e, ARB_DECIDED, SeqCst, SeqCst).is_ok()); // abort : arbitrage gagné
    assert!(p1.begin(&c).is_none(), "begin perd, même avant la fin de l'abandon");
    assert!(c.start_cycle(0, &p0, 100, 100).is_none(), "jeton encore détenu : K=1");
    assert!(held(&c, 1, e));
    let _ = p1.state.compare_exchange(P_WANTED, P_IDLE, SeqCst, SeqCst); // abort : suite
    p1.release_token_of(&c, e);
    assert_eq!(c.global_token(), 0);
    p1.release_token_of(&c, e);
    assert_eq!(c.global_token(), 0, "seconde restitution sans effet");
    assert!(c.start_cycle(0, &p0, 100, 100).is_some());
}

/// 5. begin a gagné l'arbitrage mais l'état InFlight n'est pas encore publié : abort perd, le jeton n'est pas rendu.
#[test]
fn s5_begin_won_inflight_publication_delayed() {
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p.wanted_epoch.compare_exchange(e, ARB_DECIDED, SeqCst, SeqCst).is_ok()); // begin : arbitrage gagné
    assert!(!p.abort_cycle(&c, e));
    assert!(held(&c, 1, e) && state(&p) == P_WANTED);
    // arrêt du shard pendant la fenêtre : un cycle dont begin a gagné l'arbitrage n'est jamais abandonné (ni jeton rendu)
    p.mark_terminal(&c);
    assert!(held(&c, 1, e) && state(&p) == P_WANTED, "mark_terminal ne touche pas un cycle déjà décidé");
    assert!(p.state.compare_exchange(P_WANTED, P_INFLIGHT, SeqCst, SeqCst).is_ok()); // begin : suite
    assert!(held(&c, 1, e));
}

/// 6. transition en échec après arbitrage (état incohérent injecté) : jeton rendu exactement une fois, rien de plus.
#[test]
fn s6_state_transition_fails_after_arbitration() {
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    p.state.store(P_INFLIGHT, SeqCst); // injection : le CAS Wanted -> Idle d'abort échouera
    assert!(p.abort_cycle(&c, e));
    assert_eq!(c.global_token(), 0, "responsabilité du jeton non perdue");
    assert!(!p.abort_cycle(&c, e));
    assert_eq!(state(&p), P_INFLIGHT, "l'état d'un cycle non Wanted n'est pas touché");
}

/// 7. réutilisation après abandon ; 9/10. appels tardifs d'une ancienne génération.
#[test]
fn s7_s9_s10_reuse_after_abort_and_stale_generation_calls() {
    let c = ctl();
    let p = shard(&c, 1);
    let e1 = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p.abort_cycle(&c, e1));
    let e2 = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(e2 > e1);
    assert!(!p.abort_cycle(&c, e1), "abort tardif (e1) sans effet sur e2");
    assert!(p.wanted_epoch.compare_exchange(e1, ARB_DECIDED, SeqCst, SeqCst).is_err(), "begin tardif (e1) : CAS d'arbitrage perdu");
    assert!(held(&c, 1, e2) && p.wanted());
    assert!(!c.release_token(token_value(1, e1)), "restitution tardive rejetée");
    assert!(held(&c, 1, e2));
    assert!(p.begin(&c).is_some());
    assert!(held(&c, 1, e2));
}

/// 8. réutilisation après terminaison normale.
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
    assert!(c.start_cycle(1, &p1, 100, 100).is_none(), "InFlight conserve le jeton : K=1");
    assert!(held(&c, 0, e0));
}

/// 12. cycle non-donneur : comportement historique (aucun arbitre, begin démarre ; un DECIDED périmé est effacé).
#[test]
fn s12_non_donor_cycle_unchanged() {
    let c = CapacityController::new(1_000_000);
    let p = c.pressure_handle(0);
    p.request(&c);
    assert!(p.wanted() && p.wanted_epoch.load(SeqCst) == 0);
    let id = p.begin(&c).unwrap();
    p.finish(&c, id, true);
    assert_eq!(c.global_token(), 0);
    // après une décision donneur, un cycle non-donneur démarre toujours
    let c = ctl();
    let p = shard(&c, 1);
    let e = c.start_cycle(1, &p, 100, 100).unwrap();
    assert!(p.abort_cycle(&c, e));
    assert_eq!(p.wanted_epoch.load(SeqCst), ARB_DECIDED);
    p.request(&c);
    assert_eq!(p.wanted_epoch.load(SeqCst), 0, "décision périmée effacée par le publieur non-donneur");
    assert!(p.begin(&c).is_some());
    assert_eq!(c.global_token(), 0, "aucun jeton impliqué");
}

/// 3. concurrence réelle (barrière) : exactement un gagnant ET possession cohérente, lue sur le mot du jeton.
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
        assert!(began.is_some() ^ aborted, "tour {round} : ({began:?}, {aborted})");
        if let Some(id) = began {
            b += 1;
            assert!(held(&c, 1, e) && state(&p) == P_INFLIGHT && p.inflight_cycle() == Some(id), "tour {round} : begin gagnant, jeton conservé");
            p.finish(&c, id, true);
        } else {
            a += 1;
            assert!(c.global_token() == 0 && state(&p) == P_IDLE && p.inflight_cycle().is_none(), "tour {round} : abandon, jeton rendu");
        }
        assert_eq!(c.global_token(), 0);
    }
    println!("s3 : begin {b}, abort {a}");
}
