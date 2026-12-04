//! C2.4-c2 / D97 : témoins DÉTERMINISTES de F-R1 (la purge d'une trace terminale n'est pas journalisée).
//! Scénario : création A (id X) -> Done -> purge -> création B (même X, même channel ou autre) -> crash/récupération.
//! Chaque scénario est légalement atteignable par l'API publique du shard (aucune injection) sauf les deux tests marqués « ARTIFICIEL ».
//! Ce sont des témoins d'exécution sur le modèle du shard (pas de disque, pas de crash physique).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::sync::Arc;

const X: u128 = 7;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = 100;
    c.jobs.dead_retention_ms = 100;
    c.jobs.retry.jitter = 0.0; // reproductibilité : le jitter de backoff est aléatoire
    Arc::new(c)
}

fn req(ch: u16, tag: u8) -> PushRequest {
    PushRequest { job_id: X, channel_id: ch, priority: 0, max_attempts: 2, delay_ms: 0, partition_key: b"k".to_vec(), payload: vec![tag; 5] }
}

struct Run {
    live: Shard,
    log: Vec<Record>,
    /// (longueur du log, vue vivante de X) après chaque opération.
    marks: Vec<(usize, Option<JobView>, u64)>,
    /// (blob, longueur du log) pris à des instants nommés.
    snaps: Vec<(&'static str, Vec<u8>, usize)>,
    purged_observed: bool,
    stale_refused: bool,
}

impl Run {
    fn mark(&mut self, now: u64) {
        self.log.extend(self.live.take_log());
        let v = self.live.get(X, now).ok();
        self.log.extend(self.live.take_log());
        self.marks.push((self.log.len(), v, now));
    }
    fn snap(&mut self, name: &'static str) {
        self.log.extend(self.live.take_log());
        self.snaps.push((name, self.live.encode_snapshot(), self.log.len()));
    }
}

/// A (channel `ca`) -> claim -> ack -> [purge] -> B (channel `cb`) -> claim -> jeton périmé de A refusé -> ack B.
fn scenario(ca: u16, cb: u16) -> Run {
    let mut r = Run { live: Shard::new(0, cfg()), log: vec![], marks: vec![], snaps: vec![], purged_observed: false, stale_refused: false };
    r.live.set_logging(true);
    r.live.set_incarnation(1);
    assert!(!r.live.push(req(ca, 0xA), 1000).unwrap().duplicate);
    r.mark(1000);
    let a = r.live.claim(ca, 150, 1001).unwrap().expect("A réservé");
    let tok_a = Reservation { job_id: a.job_id, reservation_id: a.reservation_id, fencing_token: a.fencing_token };
    r.mark(1001);
    r.live.ack(tok_a, 1002).unwrap();
    r.mark(1002);
    assert_eq!(r.live.get(X, 1002).unwrap().state, JobState::Completed);
    r.snap("S0 après Done(A), avant purge");
    // Tant que la trace est retenue, une réutilisation est un doublon (même channel) ou un conflit (autre channel) : jamais une création.
    let early = r.live.push(req(cb, 0xB), 1050);
    if ca == cb {
        assert!(early.unwrap().duplicate, "trace retenue : doublon, pas une création");
    } else {
        assert!(early.is_err(), "trace retenue : conflit d'id");
    }
    assert!(r.live.take_log().is_empty(), "un doublon/conflit n'écrit aucun record");
    // Purge (non journalisée) au premier tick passé l'échéance.
    r.live.tick(1202);
    r.purged_observed = r.live.get(X, 1202).is_err();
    r.mark(1202);
    r.snap("S1 après purge, avant B");
    let out = r.live.push(req(cb, 0xB), 1300).unwrap();
    assert!(!out.duplicate, "B est une vraie nouvelle création");
    r.mark(1300);
    let b = r.live.claim(cb, 150, 1301).unwrap().expect("B réservé");
    assert_ne!(b.reservation_id, a.reservation_id);
    // Le fencing_token d'une nouvelle création repart de `incarnation << 32` : il peut légitimement être égal à celui de A. C'est le compteur
    // `reservation_id` (monotone par shard) qui distingue les jetons ; `validate` compare les deux champs.
    assert_eq!(b.fencing_token, a.fencing_token);
    r.mark(1301);
    // Mutation tardive de A (légalement tentable par un ancien worker) : refusée, B inchangé.
    r.stale_refused = r.live.ack(tok_a, 1302).is_err() && r.live.nack(tok_a, NackKind::Retry { delay_ms: None }, 1302).is_err();
    r.mark(1302);
    let v = r.live.get(X, 1302).unwrap();
    assert_eq!((v.channel_id, v.state), (cb, JobState::Claimed));
    r.snap("S2 B réservé");
    r.live.ack(Reservation { job_id: b.job_id, reservation_id: b.reservation_id, fencing_token: b.fencing_token }, 1303).unwrap();
    r.mark(1303);
    r.snap("S3 B terminé");
    r
}

fn views_equal(a: &Option<JobView>, b: &Option<JobView>) -> bool {
    a == b
}

fn check(ca: u16, cb: u16) {
    let mut r = scenario(ca, cb);
    assert!(r.purged_observed, "la purge non journalisée doit être effectivement atteinte avant B");
    assert!(r.stale_refused, "le jeton périmé de A doit être refusé côté vivant");
    let c = cfg();
    let end = r.marks.last().unwrap().2;
    let live_end = r.marks.last().unwrap().1;
    let created = r.live.get(X, end).unwrap();
    assert_eq!(created.channel_id, cb, "l'état final vivant est bien celui de B");

    // 1. Rejeu complet.
    let mut full = Shard::new(0, c.clone());
    for (i, rec) in r.log.iter().enumerate() {
        full.apply(rec).unwrap_or_else(|e| panic!("rejeu refusé au record {i} ({rec:?}) : {e}"));
    }
    full.tick(end);
    assert!(views_equal(&full.get(X, end).ok(), &live_end), "rejeu complet : identité/état de B");

    // 2. Crash après chaque opération (préfixe du WAL) : après tick à l'instant de l'opération, l'état est exactement celui du vivant.
    //    Entre la purge vivante et la création B, le rejeu brut peut garder la trace de A (F-R1) : le tick de reprise la purge.
    let mut tolerated = 0;
    for (len, live_view, at) in &r.marks {
        let mut p = Shard::new(0, c.clone());
        for rec in &r.log[..*len] {
            p.apply(rec).unwrap();
        }
        let raw = p.get(X, *at).ok();
        if !views_equal(&raw, live_view) {
            tolerated += 1;
            let t = raw.expect("seule une trace terminale de A peut subsister côté rejeu");
            assert!(matches!(t.state, JobState::Completed) && t.channel_id == ca, "écart toléré = trace de A, jamais B/autre chose : {t:?}");
        }
        p.tick(*at);
        assert!(views_equal(&p.get(X, *at).ok(), live_view), "préfixe {len} à {at} : état différent après le tick de reprise");
    }
    assert!(tolerated <= 1, "au plus l'instant de purge diffère (trace de A conservée)");

    // 3. Snapshot (avant et après la purge, avec B, B terminé) + suffixe.
    for (name, blob, pos) in &r.snaps {
        let mut s = Shard::from_snapshot(0, c.clone(), blob).unwrap_or_else(|e| panic!("{name}: snapshot illisible : {e}"));
        for rec in &r.log[*pos..] {
            s.apply(rec).unwrap_or_else(|e| panic!("{name}: suffixe refusé : {e}"));
        }
        s.tick(end);
        assert!(views_equal(&s.get(X, end).ok(), &live_end), "{name}: snapshot + suffixe diffère du vivant");
    }
}

#[test]
fn fr1_reuse_after_purge_same_channel() {
    check(1, 1);
}

#[test]
fn fr1_reuse_after_purge_other_channel() {
    check(1, 2);
}

/// ARTIFICIEL (non atteignable : le vivant ne produit jamais ce record). Un Push de B daté AVANT l'échéance de la trace de A doit être refusé
/// au rejeu sans aucune mutation (aucune fusion, aucun écrasement de A).
#[test]
fn fr1_artificial_push_before_retention_is_refused_without_mutation() {
    let r = scenario(1, 2);
    let c = cfg();
    let mut s = Shard::new(0, c);
    for rec in &r.log[..3] {
        s.apply(rec).unwrap(); // Push A, Claim A, Ack A
    }
    let before = s.get(X, 1002).unwrap();
    let forged = Record::Push { job_id: X, channel_id: 2, priority: 0, max_attempts: 2, created_at: 1050, scheduled_at: 1050, payload: vec![0xB; 5] };
    let e = s.apply(&forged).unwrap_err();
    assert!(e.contains("replay_conflict"), "{e}");
    assert_eq!(s.get(X, 1002).unwrap(), before, "A inchangé");
}

/// ARTIFICIEL. Un record 2 à 7 d'une incarnation antérieure rejoué après B vise B (le record ne porte que job_id) : l'ordre du WAL est une
/// précondition, que le vivant garantit par le refus des jetons périmés (vérifié dans `check`, `stale_refused`).
#[test]
fn fr1_artificial_late_record_of_a_hits_b_so_order_is_a_precondition() {
    let r = scenario(1, 2);
    let c = cfg();
    let mut s = Shard::new(0, c);
    let upto_b = r.marks.iter().find(|m| m.2 == 1301).unwrap().0;
    for rec in &r.log[..upto_b] {
        s.apply(rec).unwrap();
    }
    assert_eq!(s.get(X, 1301).unwrap().state, JobState::Claimed);
    s.apply(&Record::Ack { job_id: X, at: 1301 }).unwrap(); // « Ack de A » rejoué hors ordre
    assert_eq!(s.get(X, 1301).unwrap().state, JobState::Completed, "agit sur B : d'où la précondition d'ordre");
}

/// ARTIFICIEL (non atteignable : le vivant refuse un job actif d'un autre channel par `id_conflict`). Un second Push de même id, mêmes
/// created_at et payload mais d'un AUTRE channel, rejoué sur le job actif, ne doit être ni absorbé comme doublon ni fusionné : refus sans mutation.
#[test]
fn fr1_artificial_push_of_other_channel_on_active_job_is_refused() {
    let mut s = Shard::new(0, cfg());
    let push = |ch: u16| Record::Push { job_id: X, channel_id: ch, priority: 0, max_attempts: 2, created_at: 1000, scheduled_at: 1000, payload: vec![0xA; 5] };
    s.apply(&push(1)).unwrap();
    assert!(s.apply(&push(1)).is_ok(), "répétition identique : acceptée");
    let e = s.apply(&push(2)).unwrap_err();
    assert!(e.contains("replay_conflict"), "{e}");
    assert_eq!(s.get(X, 1001).unwrap().channel_id, 1, "l'identité du job actif est inchangée");
}

/// RÉEL (atteignable : `now` provient de `SystemTime`, sans garde de monotonie). Constat F-R2 : après un recul de l'horloge murale suivant la purge
/// vivante d'une trace, le vivant accepte B (la trace n'existe plus) mais B est daté AVANT l'échéance de A, et le rejeu le refuse (`replay_conflict`).
/// Direction fail-closed (aucune confusion d'identité) mais rejeu impossible = indisponibilité à la récupération. Ce témoin FIGE le comportement
/// observé ; il devra être inversé si une correction est arbitrée.
#[test]
fn fr2_wall_clock_regression_after_purge_makes_replay_refuse_a_legitimate_push() {
    let mut live = Shard::new(0, cfg());
    live.set_logging(true);
    live.set_incarnation(1);
    live.push(req(1, 0xA), 1000).unwrap();
    let a = live.claim(1, 150, 1001).unwrap().unwrap();
    live.ack(Reservation { job_id: a.job_id, reservation_id: a.reservation_id, fencing_token: a.fencing_token }, 1002).unwrap();
    live.tick(1200); // trace de A purgée (échéance 1102)
    assert!(live.get(X, 1200).is_err());
    let out = live.push(req(2, 0xB), 1050).unwrap(); // l'horloge a reculé de 150 ms
    assert!(!out.duplicate, "le vivant accepte B : la trace de A n'existe plus");
    let log = live.take_log();
    let mut replay = Shard::new(0, cfg());
    let refused = log.iter().find_map(|r| replay.apply(r).err());
    let e = refused.expect("constat F-R2 : le rejeu refuse ce Push");
    assert!(e.contains("replay_conflict") && e.contains("retained until 1102 > 1050"), "{e}");
}
