//! C2.3 D2 : témoins exécutables de C-1, C-2/C-3, C-4, C-5, C-6 sur le HEAD e5f5ad5 (aucun correctif).
//! Chaque test affiche `C23 <témoin> ...` et ASSERTE le comportement actuel (anormal) : il doit être inversé après correction.
//! Catégories : [API] atteignable par API normale ; [PANNE] atteignable après panne (WAL produit par le moteur) ;
//! [ART] WAL construit artificiellement ; [LECTURE] établi par lecture seulement.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_server::Server;
use std::sync::Arc;

const SH: usize = 2;

fn cfg(retention_ms: u64) -> Config {
    let mut c = Config::default();
    c.engine.shards = SH;
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = retention_ms;
    c
}

fn req(id: u128, ch: u16, pk: &[u8]) -> PushRequest {
    PushRequest { job_id: id, channel_id: ch, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: pk.to_vec(), payload: vec![ch as u8; 8] }
}

/// Clé de partition k telle que shard_for(ch, k) == target.
fn key_on(ch: u16, target: usize) -> Vec<u8> {
    (0u32..).map(|i| i.to_le_bytes().to_vec()).find(|k| shard_for(ch, k, SH) == target).unwrap()
}

/// [API] C-1 sur job actif : même id, channel différent, même shard.
#[test]
fn w_c1_cross_channel_active() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let k1 = key_on(1, 0);
    let k2 = key_on(2, 0);
    let a = e.push(req(77, 1, &k1)).unwrap();
    let b = e.push(req(77, 2, &k2));
    let v = e.get(77).unwrap();
    let claimed2 = e.try_claim(2, 1000).unwrap();
    println!("C23 C1-actif a.dup={} b={:?} get.channel={} claim(ch2)={:?}", a.duplicate, b.as_ref().map(|o| o.duplicate).map_err(|x| (x.code, x.message.clone())), v.channel_id, claimed2.map(|c| c.job_id));
    // Après D2-locale : conflit explicite, aucune mutation (le job ch1 est intact).
    assert!(!a.duplicate && b.as_ref().is_err_and(|x| x.message == solid_engine_core::shard::ID_CONFLICT_MSG));
    assert_eq!(v.channel_id, 1);
    s.shutdown();
}

/// [API] C-1 sur entrée `done` : l'id d'un job terminé (ch1) bloque un push ch2 pendant la rétention.
#[test]
fn w_c1_cross_channel_done() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let k1 = key_on(1, 0);
    let k2 = key_on(2, 0);
    e.push(req(78, 1, &k1)).unwrap();
    let c = e.try_claim(1, 1000).unwrap().unwrap();
    e.ack(Reservation { job_id: c.job_id, reservation_id: c.reservation_id, fencing_token: c.fencing_token }).unwrap();
    let b = e.push(req(78, 2, &k2));
    println!("C23 C1-done b={:?} claim(ch2)={:?}", b.as_ref().map(|o| o.duplicate).map_err(|x| x.message.clone()), e.try_claim(2, 1000).unwrap().map(|c| c.job_id));
    assert!(b.is_err_and(|x| x.message == solid_engine_core::shard::ID_CONFLICT_MSG));
    // Même channel après done : déduplication historique.
    assert!(e.push(req(78, 1, &k1)).unwrap().duplicate);
    s.shutdown();
}

/// [API] Contrôle : même id, même channel, même shard = déduplication historique (doit rester).
#[test]
fn w_dedup_same_channel() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let k = key_on(1, 0);
    assert!(!e.push(req(79, 1, &k)).unwrap().duplicate);
    assert!(e.push(req(79, 1, &k)).unwrap().duplicate);
    s.shutdown();
}

/// [API] C-2/C-3 : même id sur deux shards ; Get renvoie le premier ; Cancel mute celui du plus petit shard, sans signal d'ambiguïté.
#[test]
fn w_c3_homonyms_two_shards() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let (k0, k1) = (key_on(1, 0), key_on(1, 1));
    e.push(req(90, 1, &k1)).unwrap(); // poussé d'abord sur le shard 1
    e.push(req(90, 1, &k0)).unwrap(); // puis sur le shard 0
    let g = e.get(90);
    let c = e.cancel(90);
    // État par shard : on réclame les jobs restants (ch1) pour savoir lequel a été annulé.
    let left = e.try_claim(1, 1000).unwrap().map(|c| c.job_id);
    println!("C23 C3 get={:?} cancel={:?} restant_claimable={:?} (ambiguïté non signalée)", g.as_ref().map(|v| v.state), c, left);
    assert!(g.is_ok() && c.is_ok(), "témoin : Get et Cancel réussissent malgré deux homonymes");
    s.shutdown();
}

/// [API, interleaving modélisé séquentiellement] C-4 : un Cancel d'identité observée atteint un job recréé.
/// Observation : job A (id 91, ch1). Intercalaire : A annulé, purgé, puis id 91 recréé (job B). Cancel(91) annule B.
#[test]
fn w_c4_cancel_hits_recreated_job() {
    let s = Server::start(cfg(30)).unwrap();
    let e = s.engine();
    let k = key_on(1, 0);
    e.push(req(91, 1, &k)).unwrap();
    let seen = e.get(91).unwrap(); // « observation » de A
    e.cancel(91).unwrap(); // A disparaît (intercalaire)
    std::thread::sleep(std::time::Duration::from_millis(80));
    let _ = e.get(91); // tick : purge de la trace
    let b = e.push(req(91, 1, &k)).unwrap();
    let rejected = e.cancel(91); // le Cancel « de A » atteint B
    let after = e.get(91).unwrap();
    println!("C23 C4 seen.created_at={} recréé.dup={} cancel={:?} état_final={:?} created_at={}", seen.created_at, b.duplicate, rejected, after.state, after.created_at);
    assert!(!b.duplicate && rejected.is_ok() && after.created_at != seen.created_at);
    s.shutdown();
}

/// [PANNE] C-6 avec un WAL produit par le moteur : réutilisation légitime d'un id après purge, puis rejeu.
/// Le rejeu n'appelle pas `tick` entre Ack et le 2e Push : l'entrée done et le job actif coexistent jusqu'à `finish_recovery`.
#[test]
fn w_c6_replay_legit_reuse() {
    let mut c = cfg(30);
    c.storage.durability = Durability::Memory;
    let c = Arc::new(c);
    let mut live = Shard::new(0, c.clone());
    live.set_logging(true);
    live.set_incarnation(1);
    let t0 = 1_000_000u64;
    live.push(req(5, 1, b"k"), t0).unwrap();
    let cl = live.claim(1, 1000, t0 + 1).unwrap().unwrap();
    live.ack(Reservation { job_id: 5, reservation_id: cl.reservation_id, fencing_token: cl.fencing_token }, t0 + 2).unwrap();
    live.tick(t0 + 500); // purge (rétention 30 ms)
    assert!(!live.push(req(5, 1, b"k"), t0 + 501).unwrap().duplicate, "réutilisation légitime après rétention");
    let log = live.take_log();
    println!("C23 C6 wal={:?}", log.iter().map(|r| r.record_type()).collect::<Vec<_>>());
    let mut rep = Shard::new(0, c.clone());
    for r in &log {
        rep.apply(r);
    }
    let before = rep.sizes()[0];
    let v_pre = rep.get(5, t0 + 501).unwrap(); // lecture avant finish_recovery (tick à t0+501 : done déjà purgé)
    rep.set_incarnation(2);
    rep.finish_recovery(t0 + 1000);
    let v = rep.get(5, t0 + 1000).unwrap();
    println!("C23 C6 entrées(jobs+done)_avant_finish={before} état_get_t0+501={:?} état_final={:?}", v_pre.state, v.state);
    // Résultat attendu d'un moteur cohérent : un seul job Ready/Retry-able (réutilisation), pas d'état Completed hérité.
    assert!(v.state != JobState::Completed, "témoin inverse : si Completed, l'identité active a été masquée par done");
}

/// [ART] C-6 : WAL artificiel avec deux Push homonymes actifs de channels différents. NE démontre PAS un défaut du moteur nominal.
#[test]
fn w_c6_artificial_overwrite() {
    let mut rep = Shard::new(0, Arc::new(cfg(60_000)));
    let p = |ch| Record::Push { job_id: 6, channel_id: ch, priority: 0, max_attempts: 3, created_at: 10, scheduled_at: 10, payload: vec![ch as u8] };
    rep.apply(&p(1));
    rep.apply(&p(2));
    let v = rep.get(6, 11).unwrap();
    println!("C23 C6-ART channel_final={} (le job ch1 a disparu sans erreur)", v.channel_id);
    assert_eq!(v.channel_id, 2);
}

/// [API/lecture] C-5 : différence absence certaine / observé / incomplet. Un shard sain contient l'id : Ok malgré un shard indisponible
/// n'est pas distinguable d'un résultat unique certain. Requiert Linux direct (REACTOR_PANIC_SHARD) : ignoré ici.
#[test]
#[ignore = "Linux direct (SOLID_ENGINE_REACTORS=1 SOLID_ENGINE_REACTOR_DIRECT=1)"]
fn w_c5_unavailable_shard() {
    use solid_engine_server::engine::{fault, mailbox_close_counters};
    use std::sync::atomic::Ordering::SeqCst;
    if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_err() {
        println!("C23 C5 non exécuté (hors Linux direct)");
        return;
    }
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    e.push(req(95, 1, &key_on(1, 1))).unwrap();
    fault::REACTOR_PANIC_NEEDS_CMD.store(false, SeqCst);
    let before = mailbox_close_counters()[0];
    fault::REACTOR_PANIC_SHARD.store(0, SeqCst);
    let t = std::time::Instant::now();
    while mailbox_close_counters()[0] <= before {
        assert!(t.elapsed().as_secs() < 15);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let found = e.get(95).map(|v| v.job_id);
    let absent = e.get(96).map(|v| v.job_id);
    println!("C23 C5 present={:?} absent={:?}", found, absent.as_ref().map_err(|x| x.code));
    assert!(found.is_ok(), "témoin : succès « certain » malgré shard 0 indisponible");
    assert!(absent.is_err() && absent.unwrap_err().code != ErrorCode::NotFound, "absent : erreur technique, pas NotFound (correct)");
    s.shutdown();
}

/// [API] PushBatch : résultats individuels (nouveau, doublon légitime, conflit), succès partiel, ordre conservé.
#[test]
fn q_pushbatch_partial_conflicts() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let (k1, k2) = (key_on(1, 0), key_on(2, 0));
    e.push(req(120, 1, &k1)).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    e.push_many_async(vec![req(121, 1, &k1), req(120, 2, &k2), req(120, 1, &k1), req(122, 2, &k2)], move |r| tx.send(r).unwrap());
    let r = rx.recv().unwrap();
    let show: Vec<String> = r.iter().map(|x| match x { Ok(o) => format!("ok dup={}", o.duplicate), Err(e) => format!("err {:?}", e.code) }).collect();
    println!("C23 PB {show:?}");
    assert!(matches!(&r[0], Ok(o) if !o.duplicate));
    assert!(matches!(&r[1], Err(x) if x.message == solid_engine_core::shard::ID_CONFLICT_MSG));
    assert!(matches!(&r[2], Ok(o) if o.duplicate));
    assert!(matches!(&r[3], Ok(o) if !o.duplicate));
    s.shutdown();
}

/// [API] Auto-id : jamais de IdConflict (C2.1 : régénération).
#[test]
fn q_auto_id_unaffected() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    for ch in 1..=3u16 {
        let o = e.push(req(0, ch, &key_on(ch, 0))).unwrap();
        assert!(!o.duplicate && o.job_id != 0);
    }
    s.shutdown();
}
