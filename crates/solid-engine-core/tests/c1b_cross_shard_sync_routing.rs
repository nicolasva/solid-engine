//! C1b multi-shards : routage de `request_sync` quand le `pending_sync` appartient à un autre shard.
//! Ces tests CARACTÉRISENT LE COMPORTEMENT ACTUEL, qui est un défaut de progression connu : la demande de synchronisation
//! part vers le shard refusé, jamais vers le shard qui détient le pending. Les assertions marquées « ACTUEL » devront être
//! inversées par le correctif (voir la proposition C1b-V3-A) ; le contrôle « sync de B » reste valable après correction.
//! Seule l'API publique du contrôleur et du ledger est utilisée.
use solid_engine_core::capacity::{CapacityController, Ledger, SyncGuard, SyncProof, SyncState};
use std::sync::{Arc, Mutex};

type Stash = Arc<Mutex<Vec<SyncGuard>>>;

fn setup(limit: u64) -> (Arc<CapacityController>, Ledger, Ledger, Stash, Stash) {
    let c = CapacityController::new(limit);
    c.set_explicit_sync(true);
    let (a, b) = (Ledger::new(c.clone(), 0, 7), Ledger::new(c.clone(), 1, 7));
    let (sa, sb): (Stash, Stash) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
    for (id, s) in [(0u16, sa.clone()), (1u16, sb.clone())] {
        c.register_sync_sender(id, Box::new(move |g| {
            s.lock().unwrap().push(g);
            true
        }));
    }
    (c, a, b, sa, sb)
}

fn make_pending(c: &CapacityController, l: &mut Ledger, first_seq: u64, ino: u64, len: u64) {
    c.add_initial(len);
    l.on_open_segment(first_seq, Some((1, ino)), len);
    l.on_unlinked(first_seq, 1, Some((1, ino)), Some(len));
}

fn serve(c: &CapacityController, stash: &Stash, shard: u16, ledgers: &mut [&mut Ledger]) -> u64 {
    // Imite le writer de `shard` : il ne produit une preuve (gen 7, stamp 1) que pour lui-même.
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

#[test]
fn v3_pending_only_on_b_refusal_on_a() {
    // used = limit (saturé) ; 6 000 o en attente de sync, tous dans le shard B (1) ; rien dans A (0).
    let (c, mut a, mut b, sa, sb) = setup(10_000);
    c.add_initial(4_000); // octets non récupérables
    make_pending(&c, &mut b, 1, 1, 6_000);
    let d0 = c.diag();
    assert_eq!((d0.used, d0.pending_sync_bytes), (10_000, 6_000));
    assert!(!c.try_reserve(32));

    c.on_refusal(0, 32); // le Push refusé est sur A
    let d1 = c.diag();
    println!("après refus sur A : requêtes={} sa={} sb={} état A={:?} état B={:?}", d1.explicit_sync_requests, sa.lock().unwrap().len(), sb.lock().unwrap().len(), c.sync_state(0), c.sync_state(1));
    assert_eq!(d1.refused_recoverable_by_sync, 1, "le refus est jugé récupérable sur le pending GLOBAL");
    assert_eq!((sa.lock().unwrap().len(), sb.lock().unwrap().len()), (1, 0), "ACTUEL (défaut) : la demande part vers A, pas vers B");
    assert_eq!((c.sync_state(0), c.sync_state(1)), (SyncState::Requested { request_id: 1 }, SyncState::Idle));

    // Le writer de A sert la demande : sa preuve (shard 0) ne peut pas libérer les crédits de B.
    let freed = serve(&c, &sa, 0, &mut [&mut a, &mut b]);
    let d2 = c.diag();
    println!("après sync de A : libéré={freed} used={} pending={} stale_proof={}", d2.used, d2.pending_sync_bytes, d2.stale_proof);
    assert_eq!((freed, d2.used, d2.pending_sync_bytes), (0, 10_000, 6_000), "ACTUEL (défaut) : rien n'est restitué");
    assert!(!c.try_reserve(32), "ACTUEL (défaut) : toujours refusé");
    assert_eq!(d2.double_release_rejected, 0);

    // Contrôle : une demande vers B restitue bien (pas un défaut de durabilité, uniquement de routage).
    c.on_refusal(1, 32);
    assert_eq!((sa.lock().unwrap().len(), sb.lock().unwrap().len()), (0, 1));
    let freed = serve(&c, &sb, 1, &mut [&mut a, &mut b]);
    let d3 = c.diag();
    println!("après sync de B : libéré={freed} used={} pending={}", d3.used, d3.pending_sync_bytes);
    assert_eq!((freed, d3.used, d3.pending_sync_bytes), (6_000, 4_000, 0));
    assert!(c.try_reserve(32), "admis après la synchronisation de B");
}

#[test]
fn v3_pending_split_between_shards_never_covered_by_one_sync() {
    // Déficit 3 000 ; pending A = 2 000, pending B = 2 000 : la somme (4 000) couvre, chacun seul non.
    let (c, mut a, mut b, sa, sb) = setup(10_000);
    c.add_initial(6_000);
    make_pending(&c, &mut a, 1, 1, 2_000);
    make_pending(&c, &mut b, 1, 2, 2_000);
    // deficit = used + cost - limit : on fait monter used pour que le déficit dépasse 2 000 mais pas 4 000.
    c.add_initial(3_000 - 100);
    let d = c.diag();
    println!("used={} pending={}", d.used, d.pending_sync_bytes);

    c.on_refusal(0, 32);
    let d1 = c.diag();
    assert_eq!(d1.refused_recoverable_by_sync, 1, "jugé récupérable sur la somme des shards");
    assert_eq!((sa.lock().unwrap().len(), sb.lock().unwrap().len()), (1, 0));
    let freed = serve(&c, &sa, 0, &mut [&mut a, &mut b]);
    let d2 = c.diag();
    println!("après sync de A seul : libéré={freed} used={} pending={}", d2.used, d2.pending_sync_bytes);
    assert_eq!(freed, 2_000, "ACTUEL : A ne restitue que ses propres crédits");
    assert!(!c.try_reserve(32), "ACTUEL (défaut) : le déficit n'est pas couvert, B jamais sollicité");
    assert_eq!(d2.pending_sync_bytes, 2_000);
}
