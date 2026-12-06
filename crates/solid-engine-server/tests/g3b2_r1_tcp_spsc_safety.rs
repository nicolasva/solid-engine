//! G3-b2-R1 / D1302 : AD4, AD5, saturation et extinction sur de vraies connexions TCP (Linux, réacteurs epoll).
//! `G3B2_TCP_MODE=on` (défaut) : SPSC activé au démarrage ; `off` : MPSC seul (comparaison). Les points de blocage WAL sont globaux : tests sérialisés.
#![cfg(target_os = "linux")]
mod g3b2_tcp_common;
use g3b2_tcp_common as c;
use solid_engine_core::config::Durability;
use solid_engine_core::*;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::spsc_hooks as h;
use solid_engine_storage::{HOLD_SYNC, INJECT_IO_ERROR, SYNC_BLOCKED};
use std::collections::HashMap;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

const SILENCE: Duration = Duration::from_millis(400);

fn on() -> bool {
    c::spsc_on()
}
fn dir(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("g3b2-tcp-{tag}-{}-{}", std::process::id(), now_ms()))
}
fn wait_blocked(shard: u16) {
    let end = Instant::now() + Duration::from_secs(5);
    while SYNC_BLOCKED.load(SeqCst) & (1 << shard) == 0 {
        assert!(Instant::now() < end, "le writer du shard {shard} n'a pas atteint le fsync (activation non démontrée)");
        std::thread::sleep(Duration::from_millis(1));
    }
}
/// Fichiers réguliers du répertoire de données (segments WAL compris), récursivement.
fn wal_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.push(p);
            }
        }
    }
    out
}
fn ev(kind: u8, id: u128, t0: u64, st: u8) -> Vec<h::Event> {
    h::events().into_iter().filter(|e| e.kind == kind && e.id == id && e.seq > t0 && e.stage == st).collect()
}
fn rsv(j: &ClaimedJob) -> Reservation {
    Reservation { job_id: j.job_id, reservation_id: j.reservation_id, fencing_token: j.fencing_token }
}
fn is_err(r: &Response) -> bool {
    matches!(r, Response::Error(_))
}

/// AD4 + AD5 pour un mode de durabilité ; le premier ClaimNextJob passe par SPSC lorsqu'il est activé.
fn ad4_ad5(mode: Durability) {
    let durable = mode != Durability::Memory;
    let tag = format!("{mode:?}").to_lowercase();
    let d = dir(&tag);
    let server = c::start(1, mode, Some(&d));
    let mut cn = c::Conn::new(&server);
    let (job, ch) = (7001u128, 1u16);
    assert!(matches!(cn.call(1, &Request::PushJob(c::pr(job, ch, b""))).0, Response::Push(_)));

    if durable {
        HOLD_SYNC.store(1, SeqCst);
    }
    let t0 = cn.send(2, &Request::ClaimNextJob { channel_id: ch, lease_ms: 60_000, wait_ms: 0 });
    if durable {
        wait_blocked(0);
        assert!(cn.recv(SILENCE).is_none(), "AD4 {tag} : réservation reçue avant la preuve durable");
        let (lane, mbx) = (ev(c::K_CLAIM, ch as u128, t0, c::STAGE_PUB_LANE).len(), ev(c::K_CLAIM, ch as u128, t0, c::STAGE_PUB_MAILBOX).len());
        let app = ev(c::K_CLAIM, ch as u128, t0, c::STAGE_APPLY);
        let aut = ev(c::K_CLAIM, ch as u128, t0, c::STAGE_AUTH);
        assert_eq!((lane, mbx), if on() { (1, 0) } else { (0, 1) }, "AD4 {tag} : voie de publication");
        assert_eq!(app.len(), 1, "AD4 {tag} : le claim est appliqué avant la synchronisation");
        assert!(aut.is_empty(), "AD4 {tag} : réponse autorisée avant la synchronisation");
        HOLD_SYNC.store(0, SeqCst);
    }
    let (rid, resp, t1) = cn.recv(Duration::from_secs(10)).expect("réponse après libération");
    assert_eq!(rid, 2);
    let Response::Claim(Some(j)) = resp else { panic!("AD4 {tag} : {resp:?}") };
    assert_eq!(j.job_id, job, "identité exacte du job");
    let (app, aut) = (ev(c::K_CLAIM, ch as u128, t0, c::STAGE_APPLY), ev(c::K_CLAIM, ch as u128, t0, c::STAGE_AUTH));
    assert_eq!((app.len(), aut.len()), (1, 1));
    assert!(app[0].seq < aut[0].seq && aut[0].seq < t1, "AD4 {tag} : application < autorisation < réception");
    assert_eq!(app[0].src, if on() { h::SRC_LANE } else { h::SRC_MAILBOX });
    println!("AD4 {tag} mode={} : silence {}ms puis réponse ; job={} reservation={} application={} autorisation={} reception={t1}", if on() { "SPSC" } else { "MPSC" }, SILENCE.as_millis(), j.job_id, j.reservation_id, app[0].seq, aut[0].seq);
    let old = rsv(&j);

    if durable {
        // D1413 : corrélation de l'identité exacte de la réservation autorisée avec son enregistrement WAL (job, réservation, fencing,
        // échéance de bail). La présence dans les segments est établie par relecture binaire ; elle ne prouve pas à elle seule le fsync,
        // établi par ailleurs par le silence client pendant la retenue (HOLD_SYNC) puis l'ordre application < autorisation < réception.
        let payload = solid_engine_core::record::Record::Claim { job_id: j.job_id, reservation_id: j.reservation_id, fencing_token: j.fencing_token, lease_deadline: j.lease_deadline }.encode_payload();
        let found = wal_files(&d).iter().filter(|f| std::fs::read(f).is_ok_and(|b| b.windows(payload.len()).any(|w| w == payload.as_slice()))).count();
        println!("AD4 {tag} WAL : enregistrement Claim exact (job={}, reservation={}, fencing={}, échéance={}) présent dans {found} segment(s)", j.job_id, j.reservation_id, j.fencing_token, j.lease_deadline);
        assert_eq!(found, 1, "AD4 {tag} : l'enregistrement de la réservation autorisée doit figurer exactement dans un segment WAL");
    }
    if !durable {
        // Memory : contrat volatil intra-incarnation uniquement (aucune continuité inter-redémarrage garantie).
        assert!(matches!(cn.call(3, &Request::ExtendLease { reservation: old, lease_ms: 60_000 }).0, Response::ExtendLease { .. }));
        assert!(matches!(cn.call(4, &Request::AckJob(old)).0, Response::Ack));
        for (rid, r) in [(5, Request::AckJob(old)), (6, Request::NackJob { reservation: old, kind: NackKind::Retry { delay_ms: None } }), (7, Request::ExtendLease { reservation: old, lease_ms: 1 })] {
            assert!(is_err(&cn.call(rid, &r).0), "AD5 memory : réservation consommée acceptée ({r:?})");
        }
        println!("AD5 memory : réservation périmée intra-incarnation refusée (Ack/Nack/Extend) ; aucune garantie inter-redémarrage revendiquée");
        drop(cn);
        server.shutdown();
        return;
    }
    drop(cn);
    server.shutdown();

    // AD5 : redémarrage normal ; l'ancienne réservation ne doit plus rien pouvoir muter.
    let server = c::start(1, mode, Some(&d));
    let mut cn = c::Conn::new(&server);
    let view = |cn: &mut c::Conn, rid| match cn.call(rid, &Request::GetJob { job_id: job }).0 {
        Response::Job(v) => (v.state, v.attempts),
        other => panic!("{other:?}"),
    };
    let before = view(&mut cn, 10);
    assert_eq!(before, (JobState::Ready, 1), "le claim était journalisé (attempts=1) ; la réservation est invalidée au redémarrage");
    for (rid, kind, r) in [(11, c::K_ACK, Request::AckJob(old)), (12, c::K_NACK, Request::NackJob { reservation: old, kind: NackKind::Retry { delay_ms: None } }), (13, c::K_EXTEND, Request::ExtendLease { reservation: old, lease_ms: 60_000 })] {
        let t0 = cn.send(rid, &r);
        let (_, resp, t1) = cn.recv(Duration::from_secs(10)).unwrap();
        assert!(is_err(&resp), "AD5 {tag} : ancienne réservation acceptée ({r:?}) -> {resp:?}");
        let (lane, mbx) = (ev(kind, job, t0, c::STAGE_PUB_LANE).len(), ev(kind, job, t0, c::STAGE_PUB_MAILBOX).len());
        assert_eq!((lane, mbx), if on() { (1, 0) } else { (0, 1) }, "AD5 {tag} : voie");
        assert_eq!(ev(kind, job, t0, c::STAGE_APPLY).len(), 1);
        // AUTH autorise l'envoi de la réponse (ici : l'erreur) ; l'absence de mutation est vérifiée par la relecture du job.
        assert_eq!(ev(kind, job, t0, c::STAGE_AUTH).len(), 1);
        // D1413 : état métier inchangé après CHAQUE ancienne opération (relecture immédiate, pas seulement à la fin).
        assert_eq!(view(&mut cn, 20 + rid), before, "AD5 {tag} : l'ancienne opération {r:?} a muté l'état métier");
        println!("AD5 {tag} {r:?} -> {resp:?} (voie={}, t1={t1})", if on() { "SPSC" } else { "MPSC" });
    }
    assert_eq!(view(&mut cn, 14), before, "AD5 {tag} : aucune mutation métier injustifiée");
    let Response::Claim(Some(j2)) = cn.call(15, &Request::ClaimNextJob { channel_id: ch, lease_ms: 60_000, wait_ms: 0 }).0 else { panic!() };
    assert!(j2.fencing_token > old.fencing_token && j2.reservation_id != old.reservation_id, "AD5 {tag} : jeton strictement croissant, réservation distincte");
    assert!(matches!(cn.call(16, &Request::AckJob(rsv(&j2))).0, Response::Ack));
    println!("AD5 {tag} : nouvelle réservation fencing {} > ancienne {} ; Ack courant accepté", j2.fencing_token, old.fencing_token);
    drop(cn);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&d);
}

/// AD4 : erreur de synchronisation pendant le retard d'un claim SPSC ; aucune réservation exploitable ne doit être rendue.
fn ad4_sync_error(mode: Durability) {
    let tag = format!("{mode:?}_sync_error").to_lowercase();
    let d = dir(&tag);
    let server = c::start(1, mode, Some(&d));
    let mut cn = c::Conn::new(&server);
    assert!(matches!(cn.call(1, &Request::PushJob(c::pr(7101, 1, b""))).0, Response::Push(_)));
    HOLD_SYNC.store(1, SeqCst);
    let t0 = cn.send(2, &Request::ClaimNextJob { channel_id: 1, lease_ms: 60_000, wait_ms: 0 });
    wait_blocked(0);
    assert!(cn.recv(SILENCE).is_none());
    INJECT_IO_ERROR.store(true, SeqCst);
    HOLD_SYNC.store(0, SeqCst);
    let r = cn.recv(Duration::from_secs(10));
    INJECT_IO_ERROR.store(false, SeqCst);
    match r {
        Some((_, Response::Claim(Some(j)), _)) => panic!("AD4 {tag} : réservation {j:?} rendue malgré l'échec de synchronisation"),
        Some((_, Response::Error(e), _)) => println!("AD4 {tag} : erreur {:?} (effet public non exposé) ; autorisations={}", e.code, ev(c::K_CLAIM, 1, t0, c::STAGE_AUTH).len()),
        other => println!("AD4 {tag} : {other:?} (aucune réservation rendue)"),
    }
    assert!(ev(c::K_CLAIM, 1, t0, c::STAGE_AUTH).is_empty(), "AD4 {tag} : autorisation de réponse malgré l'échec");
    drop(cn);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn d1388_d1389_ad4_ad5_via_tcp() {
    let _g = c::serial();
    for m in [Durability::Memory, Durability::Balanced, Durability::Strict] {
        ad4_ad5(m);
    }
    for m in [Durability::Balanced, Durability::Strict] {
        ad4_sync_error(m);
    }
}

fn key_for(shard: usize, shards: usize, ch: u16) -> Vec<u8> {
    (0u32..).map(|i| i.to_le_bytes().to_vec()).find(|k| shard_for(ch, k, shards) == shard).unwrap()
}

/// D1390 : producteurs concurrents saturants sur le shard 0 retenu au fsync, avec un producteur indépendant sur le shard 1.
/// La saturation de lane via TCP dépend de l'arrêt du thread de shard : la mesure rapporte honnêtement si elle a été atteinte.
#[test]
fn d1390_saturation_and_isolation() {
    let _g = c::serial();
    let d = dir("sat");
    let server = c::start(2, Durability::Strict, Some(&d));
    let (k0, k1, ch) = (key_for(0, 2, 1), key_for(1, 2, 1), 1u16);
    let producers = 16usize;
    let per = 400u128;
    let mut conns: Vec<c::Conn> = (0..producers).map(|_| c::Conn::new(&server)).collect();
    let mut other = c::Conn::new(&server);
    HOLD_SYNC.store(1, SeqCst);
    let t0 = h::tick();
    let senders: Vec<_> = conns
        .iter()
        .enumerate()
        .map(|(p, cn)| {
            let mut tx = cn.s.try_clone().unwrap();
            let k = k0.clone();
            std::thread::spawn(move || {
                for i in 0..per {
                    let mut r = c::pr(1_000_000 * (p as u128 + 1) + i, ch, &k);
                    r.payload = vec![7; 32 * 1024];
                    if solid_engine_protocol::write_frame(&mut tx, &Request::PushJob(r).to_frame(100 + i as u64)).is_err() {
                        break;
                    }
                }
            })
        })
        .collect();
    wait_blocked(0);
    std::thread::sleep(Duration::from_millis(500));
    let t = Instant::now();
    let (r, ..) = other.call(5, &Request::PushJob(c::pr(30_000, ch, &k1)));
    let indep = (matches!(r, Response::Push(_)), t.elapsed());
    let held = solid_engine_server::engine::spsc_stats::snapshot();
    HOLD_SYNC.store(0, SeqCst);
    let mut got: HashMap<u128, Response> = HashMap::new();
    for (p, cn) in conns.iter_mut().enumerate() {
        while let Some((rid, r, _)) = cn.recv(Duration::from_secs(20)) {
            got.insert(1_000_000 * (p as u128 + 1) + (rid as u128 - 100), r);
            if got.len() >= (p + 1) * per as usize {
                break;
            }
        }
    }
    for s in senders {
        s.join().unwrap();
    }
    let evs = h::events();
    let pubs = |id: u128| evs.iter().filter(|e| e.kind == c::K_PUSH && e.id == id && e.seq > t0 && (e.stage == c::STAGE_PUB_LANE || e.stage == c::STAGE_PUB_MAILBOX)).count();
    let (mut ok, mut refused, mut other_err, mut double, mut refused_published, mut ok_unpublished, mut missing) = (0, 0, 0, 0, 0, 0, 0);
    for p in 0..producers as u128 {
        for i in 0..per {
            let id = 1_000_000 * (p + 1) + i;
            let np = pubs(id);
            double += (np > 1) as u32;
            match got.get(&id) {
                Some(Response::Push(_)) => {
                    ok += 1;
                    ok_unpublished += (np != 1) as u32;
                }
                Some(Response::Error(e)) if e.code == ErrorCode::Overloaded => {
                    refused += 1;
                    refused_published += (np != 0) as u32;
                }
                Some(_) => other_err += 1,
                None => missing += 1,
            }
        }
    }
    println!(
        "D1390 mode={} producteurs={producers} requêtes={} ok={ok} refusées(Overloaded)={refused} autres={other_err} sans_réponse={missing} double_publication={double} refus_publiés={refused_published} ok_sans_publication_unique={ok_unpublished} stats_pendant_retenue[spsc,mpsc,full,wakes,barrières,drainages,instantané]={held:?} indépendant(shard1)={indep:?}",
        if on() { "ON" } else { "OFF" },
        producers as u128 * per
    );
    assert_eq!((double, refused_published, ok_unpublished, other_err, missing), (0, 0, 0, 0, 0), "perte de responsabilité, double publication ou incohérence");
    assert!(indep.0, "un producteur indépendant doit progresser pendant la saturation du shard 0");
    drop(conns);
    drop(other);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&d);
}

/// D1463 (D1411/D1412) : saturation réelle d'une lane via TCP. Le consommateur du shard 0 est suspendu (hook de test) ;
/// capacités nominales (256) et admission réseau (256 par connexion) inchangées.
#[test]
fn d1463_real_lane_saturation_via_tcp() {
    let _g = c::serial();
    let server = c::start(2, Durability::Memory, None);
    let (k0, k1, ch) = (key_for(0, 2, 1), key_for(1, 2, 1), 1u16);
    let (conns_n, per) = (8usize, 200u128);
    let mut conns: Vec<c::Conn> = (0..conns_n).map(|_| c::Conn::new(&server)).collect();
    let mut other = c::Conn::new(&server);
    h::events_clear();
    h::consumer_hold(0, true);
    // Requête d'éveil : elle sort le shard de son attente ; le tour suivant se suspend au portail.
    let (r, ..) = conns[0].call(1, &Request::PushJob(c::pr(900_000, ch, &k0)));
    assert!(matches!(r, Response::Push(_)));
    h::consumer_wait_held(0);
    let full0 = solid_engine_server::engine::spsc_stats::snapshot()[2];
    let t0 = h::tick();
    let id_of = |p: usize, i: u128| 1_000_000 * (p as u128 + 1) + i;
    for (p, cn) in conns.iter_mut().enumerate() {
        for i in 0..per {
            cn.send(100 + i as u64, &Request::PushJob(c::pr(id_of(p, i), ch, &k0)));
        }
    }
    // Les refus (Overloaded) sont rendus pendant que le shard est suspendu ; les requêtes admises restent en attente.
    let mut got: HashMap<u128, Response> = HashMap::new();
    for (p, cn) in conns.iter_mut().enumerate() {
        while let Some((rid, r, _)) = cn.recv(Duration::from_millis(400)) {
            got.insert(id_of(p, rid as u128 - 100), r);
        }
    }
    let t = Instant::now();
    let (r, ..) = other.call(5, &Request::PushJob(c::pr(30_000, ch, &k1)));
    let indep = (matches!(r, Response::Push(_)), t.elapsed());
    let full1 = solid_engine_server::engine::spsc_stats::snapshot()[2];
    let held_evs: Vec<h::Event> = h::events().into_iter().filter(|e| e.seq > t0 && e.kind == c::K_PUSH && e.id >= 1_000_000 && e.id < 9_000_000).collect();
    let count = |evs: &[h::Event], st: u8| evs.iter().filter(|e| e.stage == st).count();
    let (pub_lane, consumed, applied, full_ev, pub_mbx) =
        (count(&held_evs, c::STAGE_PUB_LANE), count(&held_evs, c::STAGE_CONSUME), count(&held_evs, c::STAGE_APPLY), count(&held_evs, h::STAGE_FULL), count(&held_evs, c::STAGE_PUB_MAILBOX));
    let refused_pre: usize = got.values().filter(|r| matches!(r, Response::Error(e) if e.code == ErrorCode::Overloaded)).count();
    println!(
        "D1463 mode={} envoyées={} publications_lane={pub_lane} consommées={consumed} appliquées={applied} événements_Full={full_ev} publications_mailbox={pub_mbx} refus_Overloaded_reçus={refused_pre} Full_compteur={} occupation(pub-cons)={} indépendant(shard1)={indep:?}",
        if on() { "ON" } else { "OFF" },
        conns_n as u128 * per,
        full1 - full0,
        pub_lane as i64 - consumed as i64
    );
    if on() {
        // Saturation démontrée : aucune consommation, occupation bornée par 2 lanes de 256, au moins un refus avant publication.
        assert_eq!((consumed, applied), (0, 0), "consommateur réellement suspendu");
        assert!((256..=512).contains(&pub_lane), "occupation lane hors bornes nominales : {pub_lane}");
        assert!(full_ev >= 1 && full_ev as u64 == full1 - full0, "Full manifesté et cohérent avec le compteur");
        assert_eq!(pub_lane + full_ev, conns_n * per as usize, "chaque requête admise est soit publiée, soit refusée avant publication");
        assert_eq!(refused_pre, full_ev, "chaque Full est rendu en Overloaded");
    }
    assert!(indep.0, "un producteur indépendant (shard 1) progresse pendant la saturation du shard 0");
    h::consumer_hold(0, false);
    for (p, cn) in conns.iter_mut().enumerate() {
        let want = per as usize - got.keys().filter(|id| **id >= id_of(p, 0) && **id < id_of(p, 0) + per).count();
        for _ in 0..want {
            let (rid, r, _) = cn.recv(Duration::from_secs(20)).expect("réponse après reprise");
            got.insert(id_of(p, rid as u128 - 100), r);
        }
    }
    let evs: Vec<h::Event> = h::events().into_iter().filter(|e| e.seq > t0 && e.kind == c::K_PUSH && e.id >= 1_000_000 && e.id < 9_000_000).collect();
    let n = |id: u128, st: u8| evs.iter().filter(|e| e.id == id && e.stage == st).count();
    let (mut ok, mut refused, mut bad) = (0, 0, 0);
    for p in 0..conns_n {
        for i in 0..per {
            let id = id_of(p, i);
            let published = n(id, c::STAGE_PUB_LANE) + n(id, c::STAGE_PUB_MAILBOX);
            match got.get(&id) {
                Some(Response::Push(_)) => {
                    ok += 1;
                    bad += (published != 1 || n(id, c::STAGE_APPLY) != 1) as u32;
                }
                Some(Response::Error(e)) if e.code == ErrorCode::Overloaded => {
                    refused += 1;
                    // Refus avant publication : ni publication (lane ou mailbox : pas de repli), ni application, ni job.
                    bad += (published != 0 || n(id, c::STAGE_APPLY) != 0) as u32;
                    let (g, ..) = other.call(7000 + refused as u64, &Request::GetJob { job_id: id });
                    bad += !matches!(g, Response::Error(ref e) if e.code == ErrorCode::NotFound) as u32;
                }
                other_resp => {
                    println!("D1463 réponse inattendue id={id} {other_resp:?}");
                    bad += 1;
                }
            }
        }
    }
    // Reprise : une nouvelle requête est de nouveau publiée dans la lane et appliquée.
    let t1 = h::tick();
    let (r, ..) = conns[0].call(9000, &Request::PushJob(c::pr(950_000, ch, &k0)));
    assert!(matches!(r, Response::Push(_)), "reprise après libération : {r:?}");
    let after = ev(c::K_PUSH, 950_000, t1, c::STAGE_PUB_LANE).len();
    println!("D1463 après reprise: ok={ok} refusés={refused} anomalies={bad} publications_lane_reprise={after}");
    assert_eq!(bad, 0, "perte, double publication, application d'un refusé ou repli interdit");
    if on() {
        assert_eq!(after, 1, "la lane libérée est de nouveau utilisée");
        assert_eq!(ok, pub_lane, "toutes les requêtes publiées sont appliquées et acquittées exactement une fois");
    }
    drop(conns);
    drop(other);
    server.shutdown();
}

/// D1391 : extinction du serveur avec des requêtes publiées et un writer retenu ; classement par relecture après redémarrage.
#[test]
fn d1391_shutdown_with_published_requests() {
    shutdown_case(false);
}

/// D1465 : extinction avec des requêtes PUBLIÉES dans la lane mais NON APPLIQUÉES (consommateur suspendu, writer libre).
#[test]
fn d1465_shutdown_with_published_not_applied() {
    shutdown_case(true);
}

fn shutdown_case(hold_consumer: bool) {
    let _g = c::serial();
    let d = dir("shut");
    let server = c::start(1, Durability::Strict, Some(&d));
    let mut cn = c::Conn::new(&server);
    let n = 40u128;
    if hold_consumer {
        h::consumer_hold(0, true);
        let (r, ..) = cn.call(1, &Request::PushJob(c::pr(39_999, 1, b"")));
        assert!(matches!(r, Response::Push(_)));
        h::consumer_wait_held(0);
    } else {
        HOLD_SYNC.store(1, SeqCst);
    }
    let t0 = h::tick();
    for i in 0..n {
        cn.send(100 + i as u64, &Request::PushJob(c::pr(40_000 + i, 1, b"")));
    }
    if !hold_consumer {
        wait_blocked(0);
    }
    std::thread::sleep(Duration::from_millis(200));
    let published: Vec<u128> = (0..n).map(|i| 40_000 + i).filter(|id| h::events().iter().any(|e| e.kind == c::K_PUSH && e.id == *id && e.seq > t0 && (e.stage == c::STAGE_PUB_LANE || e.stage == c::STAGE_PUB_MAILBOX))).collect();
    let applied: Vec<u128> = (0..n).map(|i| 40_000 + i).filter(|id| h::events().iter().any(|e| e.kind == c::K_PUSH && e.id == *id && e.seq > t0 && e.stage == c::STAGE_APPLY)).collect();
    if hold_consumer && on() {
        assert_eq!((published.len(), applied.len()), (n as usize, 0), "publiées mais non appliquées avant l'extinction");
    }
    let rel = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        if hold_consumer {
            h::consumer_hold(0, false);
        } else {
            HOLD_SYNC.store(0, SeqCst);
        }
    });
    server.shutdown();
    rel.join().unwrap();
    let mut resp: HashMap<u128, Response> = HashMap::new();
    while let Some((rid, r, _)) = cn.recv(Duration::from_millis(500)) {
        resp.insert(40_000 + (rid as u128 - 100), r);
    }
    drop(cn);

    let server = c::start(1, Durability::Strict, Some(&d));
    let mut v = c::Conn::new(&server);
    let (mut ok_present, mut ok_absent, mut err_notexec_present, mut err_other, mut lost_present, mut lost_absent) = (0, 0, 0, 0, 0, 0);
    for i in 0..n {
        let id = 40_000 + i;
        let present = matches!(v.call(1, &Request::GetJob { job_id: id }).0, Response::Job(_));
        match resp.get(&id) {
            Some(Response::Push(_)) => {
                if present {
                    ok_present += 1
                } else {
                    ok_absent += 1
                }
            }
            Some(Response::Error(e)) => {
                if present && matches!(e.code, ErrorCode::Overloaded | ErrorCode::ShuttingDown) {
                    err_notexec_present += 1
                } else {
                    err_other += 1
                }
            }
            _ => {
                if present {
                    lost_present += 1
                } else {
                    lost_absent += 1
                }
            }
        }
    }
    println!(
        "D1391 variante={} mode={} requêtes={n} publiées={} appliquées_avant_extinction={} réponses_reçues={} ok&présent={ok_present} ok&ABSENT={ok_absent} erreur_non_exécutée&présent={err_notexec_present} autres_erreurs={err_other} sans_réponse&présent(exécuté, réponse perdue)={lost_present} sans_réponse&absent(non exécuté, établi par relecture)={lost_absent}",
        if hold_consumer { "consommateur_suspendu(D1465)" } else { "writer_retenu" },
        if on() { "ON" } else { "OFF" },
        published.len(),
        applied.len(),
        resp.len()
    );
    assert_eq!(ok_absent, 0, "une réponse de succès Strict n'a pas survécu au redémarrage");
    assert_eq!(err_notexec_present, 0, "un refus non exécuté a pourtant été exécuté");
    drop(v);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&d);
}
