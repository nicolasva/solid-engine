//! C2.4-c2 / F-R2 (D109) : qualification ciblée de la borne `purge_hw` (création datée au plus tôt de l'échéance de la dernière trace purgée).
//! Temps entièrement contrôlé (paramètre `now`), aucune horloge système. Témoins d'exécution sur le modèle du shard ; le témoin persistant
//! (WAL réel + réouverture) est dans `solid-engine-storage/tests/c24c2_fr2_reopen.rs`. Aucune qualification physique du stockage.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

const X: u128 = 7;
const RET: u64 = 100;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = RET;
    c.jobs.dead_retention_ms = RET;
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn req(ch: u16, tag: u8, delay_ms: u64) -> PushRequest {
    PushRequest { job_id: X, channel_id: ch, priority: 0, max_attempts: 2, delay_ms, partition_key: b"k".to_vec(), payload: vec![tag; 5] }
}

fn live() -> Shard {
    let mut s = Shard::new(0, cfg());
    s.set_logging(true);
    s.set_incarnation(1);
    s
}

fn tok(c: &ClaimedJob) -> Reservation {
    Reservation { job_id: c.job_id, reservation_id: c.reservation_id, fencing_token: c.fencing_token }
}

/// Crée X sur `ch`, le réserve et l'acquitte : trace terminale d'échéance `at + RET`.
fn create_and_finish(s: &mut Shard, ch: u16, tag: u8, t0: u64) -> Reservation {
    assert!(!s.push(req(ch, tag, 0), t0).unwrap().duplicate);
    let c = s.claim(ch, 150, t0 + 1).unwrap().expect("réservé");
    let r = tok(&c);
    s.ack(r, t0 + 2).unwrap();
    r
}

fn created_at_of(log: &[Record], n: usize) -> u64 {
    log.iter().filter_map(|r| if let Record::Push { created_at, .. } = r { Some(*created_at) } else { None }).nth(n).unwrap()
}

/// Rejeu complet, rejeu de chaque préfixe (+ tick de reprise à l'instant de l'opération) et rejeu depuis chaque snapshot : tous doivent
/// aboutir à l'état vivant final. `marks` = (longueur du WAL, instant, vue vivante de X à cet instant).
struct Trace {
    log: Vec<Record>,
    marks: Vec<(usize, u64, Option<JobView>)>,
    snaps: Vec<(Vec<u8>, usize)>,
}
impl Trace {
    fn new() -> Self {
        Trace { log: vec![], marks: vec![], snaps: vec![] }
    }
    fn mark(&mut self, s: &mut Shard, now: u64) {
        self.log.extend(s.take_log());
        let v = s.get(X, now).ok();
        self.log.extend(s.take_log());
        self.marks.push((self.log.len(), now, v));
    }
    fn snap(&mut self, s: &mut Shard) {
        self.log.extend(s.take_log());
        self.snaps.push((s.encode_snapshot(), self.log.len()));
    }
    fn verify(&self, s: &mut Shard, end: u64) {
        let c = cfg();
        let final_view = s.get(X, end).ok();
        let mut full = Shard::new(0, c.clone());
        for (i, r) in self.log.iter().enumerate() {
            full.apply(r).unwrap_or_else(|e| panic!("rejeu refusé au record {i} ({r:?}) : {e}"));
        }
        full.tick(end);
        assert_eq!(full.get(X, end).ok(), final_view, "rejeu complet");
        for (len, at, view) in &self.marks {
            let mut p = Shard::new(0, c.clone());
            for r in &self.log[..*len] {
                p.apply(r).unwrap_or_else(|e| panic!("préfixe {len} refusé : {e}"));
            }
            p.tick(*at);
            assert_eq!(&p.get(X, *at).ok(), view, "préfixe {len} à {at}");
        }
        for (i, (blob, pos)) in self.snaps.iter().enumerate() {
            let mut p = Shard::from_snapshot(0, c.clone(), blob).unwrap();
            for r in &self.log[*pos..] {
                p.apply(r).unwrap_or_else(|e| panic!("snapshot {i} + suffixe refusé : {e}"));
            }
            p.tick(end);
            assert_eq!(p.get(X, end).ok(), final_view, "snapshot {i} + suffixe");
        }
    }
}

/// 1 + 2. Horloge croissante ou constante : le record est identique à l'ancien comportement (created_at = now, scheduled_at = now + délai).
#[test]
fn t1_t2_normal_and_constant_clock_records_are_unchanged() {
    for step in [10u64, 0] {
        let mut s = live();
        let mut t = Trace::new();
        let mut now = 1000;
        for k in 0..3u8 {
            let r = create_and_finish(&mut s, 1, k, now);
            t.log.extend(s.take_log());
            now += step + 300; // au-delà de la rétention
            s.tick(now);
            assert!(s.push(req(1, 9, 40), now).is_ok());
            let pushed = s.take_log();
            if let Record::Push { created_at, scheduled_at, .. } = &pushed[0] {
                assert_eq!((*created_at, *scheduled_at), (now, now + 40), "sans recul : record identique à l'ancien comportement");
            }
            t.log.extend(pushed);
            let _ = r;
            now += 100; // échéance du délai atteinte : le job est terminé avant la boucle suivante
            s.tick(now);
            let c = s.claim(1, 150, now).unwrap().expect("job retardé prêt");
            s.ack(tok(&c), now).unwrap();
            t.log.extend(s.take_log());
            now += 1000;
            s.tick(now);
            let _ = s.get(X, now);
        }
        for r in &t.log {
            if let Record::Push { created_at, scheduled_at, .. } = r {
                assert!(*created_at <= *scheduled_at);
            }
        }
        // Aucun recul : created_at vaut exactement l'instant de l'opération (vérifié sur le premier Push).
        assert_eq!(created_at_of(&t.log, 0), 1000);
    }
}

/// 3, 9, 10, 11. Recul après purge, même channel puis autre channel, jeton tardif de A.
fn regress_after_purge(ca: u16, cb: u16) {
    let mut s = live();
    let mut t = Trace::new();
    let tok_a = create_and_finish(&mut s, ca, 0xA, 1000); // Done à 1002, échéance 1102
    t.mark(&mut s, 1002);
    t.snap(&mut s); // snapshot AVANT purge
    s.tick(1200); // purge vivante
    assert!(s.get(X, 1200).is_err(), "purge effectivement atteinte");
    t.mark(&mut s, 1200);
    t.snap(&mut s); // snapshot APRÈS purge
    // L'horloge recule de 150 ms et B est créé.
    assert!(!s.push(req(cb, 0xB, 0), 1050).unwrap().duplicate);
    t.mark(&mut s, 1050);
    let created = t.log.iter().rev().find_map(|r| if let Record::Push { created_at, .. } = r { Some(*created_at) } else { None }).unwrap();
    assert_eq!(created, 1102, "créé à l'échéance exacte de la trace purgée (égalité autorisée par le rejeu)");
    t.snap(&mut s); // snapshot après B
    let b = s.claim(cb, 150, 1051).unwrap().expect("B réservé");
    assert_eq!(b.lease_deadline, 1051 + 150, "le lease reste relatif à l'horloge, pas à la borne");
    t.mark(&mut s, 1051);
    // 11. Mutation tardive de A : refusée, B intact.
    assert!(s.ack(tok_a, 1052).is_err());
    assert!(s.nack(tok_a, NackKind::Retry { delay_ms: None }, 1052).is_err());
    assert!(s.extend_lease(tok_a, 150, 1052).is_err());
    let v = s.get(X, 1052).unwrap();
    assert_eq!((v.channel_id, v.state, v.attempts), (cb, JobState::Claimed, 1));
    t.mark(&mut s, 1052);
    t.snap(&mut s); // snapshot après B réservé
    s.ack(tok(&b), 1053).unwrap();
    t.mark(&mut s, 1053);
    t.verify(&mut s, 1500);
}

#[test]
fn t3_t9_regression_after_purge_same_channel() {
    regress_after_purge(1, 1);
}

#[test]
fn t3_t10_regression_after_purge_other_channel() {
    regress_after_purge(1, 2);
}

/// 4. Recul AVANT la purge : la trace est encore retenue, B est un doublon / conflit, rien n'est journalisé et la borne reste à 0.
#[test]
fn t4_regression_before_purge_is_a_duplicate_or_conflict() {
    for (cb, dup) in [(1u16, true), (2u16, false)] {
        let mut s = live();
        create_and_finish(&mut s, 1, 0xA, 1000);
        s.take_log();
        let out = s.push(req(cb, 0xB, 0), 1010); // horloge reculée, trace retenue jusqu'à 1102
        if dup {
            assert!(out.unwrap().duplicate);
        } else {
            assert!(out.is_err());
        }
        assert!(s.take_log().is_empty());
        // Après la purge, la borne vaut 1102 et la création suivante est datée 1102 au plus tôt.
        s.tick(1300);
        assert!(!s.push(req(cb, 0xB, 0), 1150).unwrap().duplicate);
        assert_eq!(created_at_of(&s.take_log(), 0), 1150, "now >= échéance : created_at = now (pas de rehaussement)");
    }
}

/// 5. Reculs répétés : plusieurs cycles création -> Done -> purge -> recul. created_at ne diminue jamais d'une création à la suivante.
#[test]
fn t5_repeated_regressions() {
    let mut s = live();
    let mut t = Trace::new();
    let mut now = 5000u64;
    let mut created = vec![];
    for k in 0..6u8 {
        let ch = 1 + (k % 2) as u16;
        let t0 = now;
        assert!(!s.push(req(ch, k, 0), t0).unwrap().duplicate);
        t.mark(&mut s, t0);
        let c = s.claim(ch, 150, t0).unwrap().unwrap();
        s.ack(tok(&c), t0).unwrap(); // échéance t0 + RET
        t.mark(&mut s, t0);
        s.tick(t0 + 400); // purge
        assert!(s.get(X, t0 + 400).is_err());
        t.mark(&mut s, t0 + 400);
        now = t0 - 120 - 20 * k as u64; // recul de plus en plus fort, sous l'échéance purgée
    }
    for r in &t.log {
        if let Record::Push { created_at, .. } = r {
            created.push(*created_at);
        }
    }
    assert!(created.windows(2).all(|w| w[0] <= w[1]), "created_at non décroissant : {created:?}");
    t.verify(&mut s, 9000);
}

/// 6. Redémarrage avec horloge reculée : la borne n'est pas persistée (0 dans un processus neuf), ce qui est exact car aucune purge n'y a eu lieu.
/// La trace de A, ressuscitée par le rejeu, reste retenue tant que l'horloge est sous son échéance, puis est purgée.
#[test]
fn t6_restart_with_regressed_clock() {
    let mut p1 = live();
    let mut t = Trace::new();
    create_and_finish(&mut p1, 1, 0xA, 1000);
    p1.tick(1200); // purge vivante dans P1, B non créé
    t.mark(&mut p1, 1200);
    // Crash de P1 ; P2 repart du WAL (A en trace) avec une horloge reculée.
    let mut p2 = Shard::new(0, cfg());
    for r in &t.log {
        p2.apply(r).unwrap();
    }
    p2.set_logging(true);
    p2.set_incarnation(2);
    assert_eq!(p2.get(X, 1010).unwrap().state, JobState::Completed, "la trace purgée par P1 est revenue (F-R1) : toujours retenue à 1010");
    assert!(p2.push(req(2, 0xB, 0), 1010).is_err(), "conflit : conservateur, cohérent avec l'état reconstruit");
    p2.tick(1150); // échéance 1102 passée dans l'horloge de P2 : purge dans P2, borne = 1102
    assert!(p2.get(X, 1150).is_err());
    assert!(!p2.push(req(2, 0xB, 0), 1120).unwrap().duplicate); // nouveau recul dans P2
    assert_eq!(created_at_of(&p2.take_log(), 0), 1120, "now(1120) >= 1102 : pas de rehaussement");
    // Deuxième recul dans P2, sous l'échéance purgée.
    let mut p3 = live();
    let mut tr = Trace::new();
    create_and_finish(&mut p3, 1, 0xA, 1000);
    p3.tick(1200);
    p3.push(req(2, 0xB, 0), 1010).unwrap();
    tr.mark(&mut p3, 1010);
    tr.verify(&mut p3, 1600);
}

/// 7 + 8. Snapshot et suffixe après recul ; snapshot suivi de la perte du préfixe du WAL (le suffixe seul est rejoué depuis le snapshot).
/// Couvert dans `regress_after_purge` (4 snapshots) ; ici, le préfixe est explicitement ignoré et le snapshot post-purge ne contient plus A.
#[test]
fn t7_t8_snapshot_after_purge_then_suffix_only() {
    let mut s = live();
    let mut t = Trace::new();
    create_and_finish(&mut s, 1, 0xA, 1000);
    s.tick(1200);
    t.log.extend(s.take_log());
    let blob = s.encode_snapshot();
    let pos = t.log.len();
    s.push(req(2, 0xB, 0), 1020).unwrap(); // recul : créé à 1102
    t.log.extend(s.take_log());
    let mut p = Shard::from_snapshot(0, cfg(), &blob).unwrap();
    assert!(p.get(X, 1200).is_err(), "le snapshot post-purge ne contient plus la trace de A");
    for r in &t.log[pos..] {
        p.apply(r).unwrap();
    }
    assert_eq!(p.get(X, 1200).unwrap().channel_id, 2);
}

/// D108 : délais, états et échéances. Pendant que la borne est active, un délai > 0 reste Scheduled (jamais Ready à tort) et la sémantique sans
/// recul est inchangée.
#[test]
fn d108_delay_semantics_with_active_bound() {
    let mut s = live();
    let mut t = Trace::new();
    create_and_finish(&mut s, 1, 0xA, 1000); // échéance 1102
    s.tick(1200);
    // Recul à 1050 : borne 1102. Délai 30 -> échéance voulue 1080 <= 1102 : doit rester Scheduled (scheduled_at = 1103).
    s.take_log();
    s.push(req(1, 0xB, 30), 1050).unwrap();
    let log = s.take_log();
    let (c, sc) = match &log[0] {
        Record::Push { created_at, scheduled_at, .. } => (*created_at, *scheduled_at),
        r => panic!("{r:?}"),
    };
    assert_eq!((c, sc), (1102, 1103));
    let mut full_log = vec![];
    full_log.extend(log);
    assert_eq!(s.get(X, 1050).unwrap().state, JobState::Scheduled);
    s.tick(1102);
    assert_eq!(s.get(X, 1102).unwrap().state, JobState::Scheduled, "pas Ready avant l'échéance effective");
    t.mark(&mut s, 1102);
    s.tick(1103);
    assert_eq!(s.get(X, 1103).unwrap().state, JobState::Ready);
    t.mark(&mut s, 1103);
    let _ = (full_log, &t);
    // Délai 0 : Ready immédiatement, échéance = now.
    let mut s2 = live();
    create_and_finish(&mut s2, 1, 0xA, 1000);
    s2.tick(1200);
    s2.take_log();
    s2.push(req(1, 0xB, 0), 1050).unwrap();
    assert_eq!(s2.get(X, 1050).unwrap().state, JobState::Ready);
    assert!(matches!(s2.take_log()[0], Record::Push { created_at: 1102, scheduled_at: 1050, .. }));
}

/// 12. Frontière maximale des valeurs temporelles : aucune panique, aucun enroulement ; le rejeu reste équivalent.
#[test]
fn t12_maximum_time_boundary() {
    // Marge pour l'addition `at + retention` du rejeu, non vérifiée et préexistante (réserve, hors périmètre) : inatteignable avec SystemTime.
    let top = u64::MAX - 1000;
    let mut s = live();
    let mut t = Trace::new();
    assert!(!s.push(req(1, 0xA, 0), top - 10).unwrap().duplicate);
    let c = s.claim(1, 5, top - 9).unwrap().unwrap();
    s.ack(tok(&c), top - 8).unwrap(); // échéance saturée à u64::MAX
    t.mark(&mut s, top - 8);
    s.tick(u64::MAX); // purge à l'instant maximal
    assert!(s.get(X, top).is_err());
    // Recul extrême : created_at = u64::MAX (borne), délai 0 puis délai > 0 (la saturation ramène scheduled_at = created_at : Ready).
    assert!(!s.push(req(2, 0xB, 7), 5).unwrap().duplicate);
    let log = s.take_log();
    match log.last().unwrap() {
        Record::Push { created_at, scheduled_at, .. } => assert_eq!((*created_at, *scheduled_at), (top - 8 + RET, top - 8 + RET + 1)),
        r => panic!("{r:?}"),
    }
    t.log.extend(log);
    t.mark(&mut s, 5);
    t.verify(&mut s, u64::MAX);
}
