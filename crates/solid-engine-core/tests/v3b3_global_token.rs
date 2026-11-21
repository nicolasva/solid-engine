//! C1c-V3-B3 (expérimental, hors défaut) : jeton global K=1. Tests T1-T7 au niveau du contrôleur, synchronisés par
//! barrières (aucun `sleep` ne décide d'un résultat ; les seuils de temporisation sont réglés à 0 ou très grands).
use solid_engine_core::capacity::{push_cost, token_value, CapacityController, ShardPressure, WakeResult};
use std::sync::atomic::{AtomicU8, Ordering::SeqCst};
use std::sync::{Arc, Barrier, Mutex};

const SENT: u8 = 0;
const GONE: u8 = 2;
const LEN: usize = 100;

struct Rig {
    c: Arc<CapacityController>,
    p: Vec<Arc<ShardPressure>>,
    log: Arc<Mutex<Vec<(u16, u64)>>>,
    mode: Arc<AtomicU8>,
}

fn rig(shards: u16, reclaimable: &[u64]) -> Rig {
    let c = CapacityController::new(1_000_000);
    c.set_explicit_sync(true);
    c.set_pressure(true);
    c.set_pressure_multi(true);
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
                if m.load(SeqCst) == GONE {
                    WakeResult::Gone
                } else {
                    WakeResult::Sent
                }
            }),
        );
    }
    c.add_initial(1_000_000);
    Rig { c, p, log, mode }
}

fn token_of(r: &Rig) -> u64 {
    r.c.global_token()
}

#[test]
fn t1_hundred_concurrent_refusals_yield_one_global_token() {
    let r = rig(3, &[0, 50_000, 40_000]);
    let barrier = Arc::new(Barrier::new(100));
    let hs: Vec<_> = (0..100)
        .map(|_| {
            let (c, b) = (r.c.clone(), barrier.clone());
            std::thread::spawn(move || {
                b.wait();
                c.on_refusal(0, LEN);
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    let d = r.c.diag();
    assert_eq!(d.pressure_token_acquired, 1, "un seul cycle global");
    assert_eq!(d.capacity_snapshot_requests, 1);
    assert_eq!(r.log.lock().unwrap().len(), 1, "un seul PressureWake (hors renvoi)");
    assert_eq!(r.p.iter().filter(|p| p.wanted()).count(), 1, "un seul shard Wanted");
    assert_ne!(token_of(&r), 0);
    assert_eq!(d.pressure_token_released, 0);
}

#[test]
fn t2_begin_versus_abort_has_exactly_one_winner() {
    let (mut wins_begin, mut wins_abort) = (0u32, 0u32);
    for round in 0..3000u64 {
        // Un rig neuf par tour : le back-off d'un finish sans octets rendus ne doit pas fausser la boucle.
        let r = rig(2, &[0, 50_000]);
        let ep = r.c.start_cycle(1, &r.p[1], need(), need()).expect("cycle démarré");
        let barrier = Arc::new(Barrier::new(2));
        let (p, c, b) = (r.p[1].clone(), r.c.clone(), barrier.clone());
        let begin = std::thread::spawn(move || {
            b.wait();
            p.begin(&c)
        });
        let (p, c, b) = (r.p[1].clone(), r.c.clone(), barrier);
        let abort = std::thread::spawn(move || {
            b.wait();
            p.abort_cycle(&c, ep)
        });
        let (began, aborted) = (begin.join().unwrap(), abort.join().unwrap());
        assert!(began.is_some() ^ aborted, "tour {round} : exactement un gagnant ({began:?}, {aborted})");
        if began.is_some() {
            wins_begin += 1;
        } else {
            wins_abort += 1;
        }
        if let Some(id) = began {
            assert!(r.p[1].inflight_cycle().is_some(), "begin gagnant : InFlight");
            assert_eq!(token_of(&r), token_value(1, ep), "InFlight : jeton conservé");
            r.p[1].finish(&r.c, id, true);
        }
        assert!(!r.p[1].wanted(), "aucun Wanted ne survit");
        assert_eq!(token_of(&r), 0, "tour {round} : jeton libre en fin de cycle");
        let d = r.c.diag();
        assert_eq!(d.pressure_token_acquired, d.pressure_token_released, "chaque acquisition libérée exactement une fois");
    }
    println!("T2 : begin gagne {wins_begin}, abandon gagne {wins_abort}");
}

#[test]
fn t3_stale_finish_or_release_never_touches_a_newer_token() {
    let r = rig(2, &[0, 50_000]);
    let e1 = r.c.start_cycle(1, &r.p[1], need(), need()).unwrap();
    let id1 = r.p[1].begin(&r.c).unwrap();
    r.p[1].finish(&r.c, id1, true);
    assert_eq!(token_of(&r), 0);
    // Cooldown échu : on force le retour à Idle en consommant le délai.
    let e2 = loop {
        if let Some(e) = r.c.start_cycle(1, &r.p[1], need(), need()) {
            break e;
        }
        std::thread::yield_now();
    };
    assert!(e2 > e1);
    let before = r.c.diag().pressure_token_release_rejected;
    r.p[1].finish(&r.c, id1, true); // ancien identifiant : sans effet
    assert!(!r.c.release_token(token_value(1, e1)), "libération d'un ancien epoch rejetée");
    assert!(!r.c.release_token(token_value(0, e2)), "autre donneur rejeté");
    assert_eq!(token_of(&r), token_value(1, e2), "jeton récent préservé");
    assert!(r.p[1].wanted(), "Wanted récent préservé");
    assert_eq!(r.c.diag().pressure_token_release_rejected, before + 2);
    assert!(!r.p[1].abort_cycle(&r.c, e1), "abandon d'un ancien epoch sans effet");
    assert!(r.p[1].wanted());
}

fn need() -> u64 {
    push_cost(LEN)
}

#[test]
fn t4_gone_and_publish_failure_release_the_token() {
    let r = rig(2, &[0, 50_000]);
    r.mode.store(GONE, SeqCst);
    r.c.on_refusal(0, LEN);
    let d = r.c.diag();
    assert_eq!((d.pressure_wake_gone, d.pressure_token_acquired, d.pressure_token_released), (1, 1, 1));
    assert_eq!(token_of(&r), 0);
    assert!(!r.p[1].wanted(), "aucun Wanted ne survit à l'abandon du jeton");
    // Publication impossible (donneur déjà Wanted par un autre chemin simulé : cycle actif sur le même shard).
    r.mode.store(SENT, SeqCst);
    let e = r.c.start_cycle(1, &r.p[1], need(), need()).unwrap();
    let r2 = r.c.start_cycle(1, &r.p[1], need(), need());
    assert!(r2.is_none(), "jeton déjà tenu : coalescé");
    assert_eq!(token_of(&r), token_value(1, e));
    // Échec de publication : jeton libre mais donneur non Idle -> le jeton est rendu.
    assert!(r.p[1].abort_cycle(&r.c, e));
    let ep = r.c.start_cycle(1, &r.p[1], need(), need()).unwrap();
    let id = r.p[1].begin(&r.c).unwrap();
    r.p[1].finish(&r.c, id, false); // échec : Cooldown non échu
    assert_eq!(token_of(&r), 0);
    let before = r.c.diag();
    assert!(r.c.start_cycle(1, &r.p[1], need(), need()).is_none(), "Cooldown non échu : publication refusée");
    let d = r.c.diag();
    assert_eq!(d.pressure_publish_failed, before.pressure_publish_failed + 1);
    assert_eq!(token_of(&r), 0, "jeton rendu après échec de publication");
    assert_eq!(d.pressure_token_acquired, d.pressure_token_released);
    let _ = ep;
}

#[test]
fn t5_slow_inflight_is_diagnosed_but_never_released() {
    let r = rig(2, &[0, 50_000]);
    r.c.set_pressure_timeouts(0, 0, 1); // renvoi et abandon immédiats, InFlight signalé dès 1 µs
    r.c.on_refusal(0, LEN);
    let id = r.p[1].begin(&r.c).expect("begin");
    let tok = token_of(&r);
    assert_ne!(tok, 0);
    for _ in 0..50 {
        r.c.on_refusal(0, LEN);
    }
    let d = r.c.diag();
    assert_eq!(d.pressure_inflight_stalled, 1, "diagnostic une seule fois par cycle");
    assert_eq!(d.pressure_wanted_timeout, 0, "aucun abandon sur InFlight");
    assert_eq!(token_of(&r), tok, "jeton conservé");
    assert_eq!(d.pressure_token_acquired, 1);
    assert!(r.p[1].inflight_cycle().is_some());
    r.p[1].finish(&r.c, id, true);
    assert_eq!(token_of(&r), 0);
}

#[test]
fn t6_finish_ok_or_failed_releases_exactly_once() {
    for ok in [true, false] {
        let r = rig(2, &[0, 50_000]);
        r.c.on_refusal(0, LEN);
        let id = r.p[1].begin(&r.c).unwrap();
        r.p[1].finish(&r.c, id, ok);
        r.p[1].finish(&r.c, id, ok); // doublon : sans effet
        let d = r.c.diag();
        assert_eq!((d.pressure_token_acquired, d.pressure_token_released), (1, 1), "ok={ok}");
        assert_eq!(d.pressure_token_release_rejected, 0, "aucune double libération tentée, ok={ok}");
        assert_eq!(token_of(&r), 0);
    }
}

#[test]
fn t7_stale_wanted_is_abandoned_then_a_new_cycle_can_start() {
    let r = rig(3, &[0, 50_000, 40_000]);
    r.c.set_pressure_timeouts(u64::MAX, 0, u64::MAX); // abandon dès le prochain refus
    r.c.on_refusal(0, LEN);
    assert!(r.p[1].wanted());
    let tok1 = token_of(&r);
    r.c.on_refusal(0, LEN); // Wanted périmé : abandonné, puis nouveau cycle
    let d = r.c.diag();
    assert_eq!(d.pressure_wanted_timeout, 1);
    assert_eq!(d.pressure_token_acquired, 2, "un nouveau cycle a démarré");
    assert_eq!(d.pressure_token_released, 1);
    assert_ne!(token_of(&r), 0);
    assert_ne!(token_of(&r), tok1);
    assert_eq!(r.p.iter().filter(|p| p.wanted()).count(), 1, "toujours un seul Wanted");
}

#[test]
fn t7b_resend_is_once_per_cycle_and_same_epoch() {
    let r = rig(2, &[0, 50_000]);
    r.c.set_pressure_timeouts(0, u64::MAX, u64::MAX);
    r.c.on_refusal(0, LEN);
    for _ in 0..10 {
        r.c.on_refusal(0, LEN);
    }
    let log = r.log.lock().unwrap();
    assert_eq!(log.len(), 2, "émission initiale + un seul renvoi");
    assert_eq!(log[0], log[1], "même donneur, même epoch");
    assert_eq!(r.c.diag().pressure_wake_resent, 1);
}

#[test]
fn p4_donor_with_stale_estimate_is_dropped_before_begin() {
    let r = rig(2, &[0, 50_000]);
    r.c.on_refusal(0, LEN);
    assert!(r.p[1].wanted());
    r.p[1].publish_reclaimable(0); // l'estimation a été invalidée entre sélection et exécution
    assert!(!r.p[1].wanted_valid(&r.c), "demande périmée : pas de snapshot");
    let d = r.c.diag();
    assert_eq!(d.pressure_donor_stale, 1);
    assert_eq!(token_of(&r), 0);
    assert!(!r.p[1].wanted());
    assert!(r.p[1].begin(&r.c).is_none(), "begin perdu : aucun snapshot sans ticket");
}

#[test]
fn token_bounds_never_alias_or_collide_with_free() {
    let max_e = (1u64 << 48) - 1;
    assert_ne!(token_value(0, 1), 0, "donneur 0, epoch 1 != libre");
    assert_eq!(token_value(0xFFFE, max_e), u64::MAX, "bornes hautes exactes");
    assert_ne!(token_value(0, max_e), token_value(1, max_e));
    assert!(std::panic::catch_unwind(|| token_value(0xFFFF, 1)).is_err(), "donneur 0xFFFF refusé");
    assert!(std::panic::catch_unwind(|| token_value(0, 1 << 48)).is_err(), "epoch 2^48 refusé");
    assert!(std::panic::catch_unwind(|| token_value(0, 0)).is_err(), "epoch 0 refusé");
}

/// F1 : un donneur terminal au plus grand `reclaimable` est exclu ; le donneur sain est sélectionné.
#[test]
fn f1_terminal_donor_with_largest_reclaimable_is_excluded() {
    let r = rig(3, &[0, 50_000, 40_000]);
    r.p[1].mark_terminal(&r.c);
    r.c.on_refusal(0, LEN);
    assert!(r.p[2].wanted() && !r.p[1].wanted());
    assert_eq!(token_of(&r), token_value(2, r.c.diag().pressure_token_acquired));
}

/// F2 : le donneur devient terminal après sélection, avant `begin` : abandon sans snapshot, jeton libéré une fois.
/// Course sur `publish_wanted` (terminal déjà publié) et sur `Wanted` déjà publié.
#[test]
fn f2_terminal_after_selection_before_begin_aborts_and_releases() {
    let r = rig(3, &[0, 50_000, 40_000]);
    r.c.on_refusal(0, LEN);
    assert!(r.p[1].wanted());
    r.p[1].mark_terminal(&r.c);
    let d = r.c.diag();
    assert_eq!((d.pressure_token_acquired, d.pressure_token_released, d.pressure_donor_terminal), (1, 1, 1));
    assert_eq!(token_of(&r), 0);
    assert!(r.p[1].begin(&r.c).is_none(), "aucun snapshot après l'abandon");
    // Terminal publié entre la sélection et `publish_wanted` : refus net, jeton rendu.
    let r = rig(2, &[0, 50_000]);
    r.p[1].mark_terminal(&r.c);
    assert!(r.c.start_cycle(1, &r.p[1], need(), need()).is_none());
    let d = r.c.diag();
    assert_eq!((d.pressure_token_acquired, d.pressure_token_released, d.pressure_publish_failed), (1, 1, 1));
    assert_eq!(token_of(&r), 0);
}

/// F3 : terminal pendant `InFlight` : aucune libération prématurée ; seul `finish` rend le jeton.
#[test]
fn f3_terminal_during_inflight_keeps_the_token_until_finish() {
    let r = rig(2, &[0, 50_000]);
    r.c.on_refusal(0, LEN);
    let id = r.p[1].begin(&r.c).unwrap();
    r.p[1].mark_terminal(&r.c);
    let d = r.c.diag();
    assert_eq!((d.pressure_token_released, d.pressure_donor_terminal), (0, 0));
    assert_ne!(token_of(&r), 0);
    r.c.on_refusal(0, LEN); // un refus ultérieur ne libère pas un InFlight
    assert_ne!(token_of(&r), 0);
    r.p[1].finish(&r.c, id, false);
    assert_eq!(token_of(&r), 0);
    assert_eq!(r.c.diag().pressure_token_released, 1);
}

/// F4 : tous les donneurs sont terminaux : refus stable, aucun cycle ni jeton.
#[test]
fn f4_all_donors_terminal_never_starts_a_cycle() {
    let r = rig(3, &[50_000, 50_000, 40_000]);
    r.p.iter().for_each(|p| p.mark_terminal(&r.c));
    for _ in 0..1000 {
        r.c.on_refusal(0, LEN);
    }
    let d = r.c.diag();
    assert_eq!((d.pressure_token_acquired, d.pressure_token_released, d.capacity_snapshot_requests), (0, 0, 0));
    assert_eq!(d.pressure_insufficient, 1000);
    assert_eq!(token_of(&r), 0);
    assert!(r.log.lock().unwrap().is_empty());
}
