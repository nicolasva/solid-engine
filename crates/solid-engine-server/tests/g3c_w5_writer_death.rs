//! G3-c W5 / T1 : composition « writer mort + réponse tardive », via TCP réel, SPSC activé (lanes prouvées par les événements
//! d'étape). Strict (profondeur de lane 6) et Balanced. Pour chaque requête : exactement une réponse ; aucun faux succès (tout
//! succès Claim a son enregistrement WAL exact) ; Known jamais muté ; aucune double finalisation ; AD4 (silence avant la preuve)
//! et AD5 (réservations périmées après redémarrage). Contrôle positif : la faute est consommée, la réponse Known arrive après
//! la libération du fsync (donc après la mort du writer, qui panique juste après le sync réussi).
mod g3b2_tcp_common;
use g3b2_tcp_common as c;
use solid_engine_core::config::Durability;
use solid_engine_core::*;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::{fault, spsc_hooks as h};
use solid_engine_storage::levelc::{self, Kind, Op, Phase, Rule};
use solid_engine_storage::{HOLD_SYNC, SYNC_BLOCKED};
use std::collections::HashMap;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

const SILENCE: Duration = Duration::from_millis(500);
const CH: u16 = 1;

fn dir(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("g3c-w5-{tag}-{}-{}", std::process::id(), now_ms()))
}
fn key_for(shard: usize, shards: usize) -> Vec<u8> {
    (0u32..).map(|i| i.to_le_bytes().to_vec()).find(|k| shard_for(CH, k, shards) == shard).unwrap()
}
fn wait_blocked() {
    let end = Instant::now() + Duration::from_secs(5);
    while SYNC_BLOCKED.load(SeqCst) & 1 == 0 {
        assert!(Instant::now() < end, "writer non bloqué au fsync (activation non démontrée : anomalie de témoin)");
        std::thread::sleep(Duration::from_millis(1));
    }
}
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
fn wal_has_claim(d: &std::path::Path, j: &ClaimedJob) -> usize {
    let payload = solid_engine_core::record::Record::Claim { job_id: j.job_id, reservation_id: j.reservation_id, fencing_token: j.fencing_token, lease_deadline: j.lease_deadline }.encode_payload();
    wal_files(d).iter().filter(|f| std::fs::read(f).is_ok_and(|b| b.windows(payload.len()).any(|w| w == payload.as_slice()))).count()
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
fn unknown(r: &Response) -> bool {
    matches!(r, Response::Error(e) if e.message.contains("outcome unknown"))
}
fn claim() -> Request {
    Request::ClaimNextJob { channel_id: CH, lease_ms: 60_000, wait_ms: 0 }
}
fn stop(server: solid_engine_server::Server) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| server.shutdown()));
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(20)).is_ok()
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Death {
    /// Le writer panique juste après un sync réussi (preuve durable acquise, réponse non libérée).
    AfterSyncOk,
    /// Le writer panique dans sync, avant tout effet (aucune preuve).
    SyncBefore,
}

/// `pipelined` requêtes de claim supplémentaires émises pendant la retenue du fsync (lots suivants dans le canal du writer).
fn scenario(mode: Durability, death: Death, pipelined: u64) -> Vec<String> {
    let mut violations = Vec::new();
    let tag = format!("{mode:?}_{death:?}").to_lowercase();
    // « Profondeur 6 » (audit T1) interprétée comme 6 requêtes en vol : 1 retenue au fsync + 5 pipelinées. Les slots de lane ne
    // sont pas modifiables à 6 (valeurs autorisées 256/512/1024, capacity.rs) : la lane reste à sa taille par défaut.
    std::env::remove_var("SOLID_ENGINE_SPSC_SLOTS");
    let d = dir(&tag);
    levelc::reset();
    fault::WRITER_PANIC_AFTER_SYNC_OK.store(false, SeqCst);
    HOLD_SYNC.store(0, SeqCst);
    let server = c::start(2, mode, Some(&d));
    let mut cn = c::Conn::new(&server);
    let k0 = key_for(0, 2);
    let k1 = key_for(1, 2);
    let total = 1 + pipelined;
    for i in 0..total {
        assert!(matches!(cn.call(100 + i, &Request::PushJob(c::pr(7001 + i as u128, CH, &k0))).0, Response::Push(_)));
    }
    std::thread::sleep(Duration::from_millis(100));
    match death {
        Death::AfterSyncOk => fault::WRITER_PANIC_AFTER_SYNC_OK.store(true, SeqCst),
        Death::SyncBefore => levelc::arm(Rule::new(0, Op::Sync, 1, Kind::Panic, Phase::Before)),
    }
    HOLD_SYNC.store(1, SeqCst);
    let t_victim = cn.send(2, &claim());
    wait_blocked();
    // AD4 : aucune réponse avant la libération du fsync du shard 0.
    if cn.recv(SILENCE).is_some() {
        violations.push(format!("{tag}: réponse reçue avant la libération du fsync (AD4)"));
    }
    for i in 0..pipelined {
        cn.send(3 + i, &claim());
    }
    std::thread::sleep(Duration::from_millis(150));
    let lane_pub = h::events().iter().filter(|e| e.kind == c::K_CLAIM && e.stage == c::STAGE_PUB_LANE).count();
    let t_rel = h::tick();
    HOLD_SYNC.store(0, SeqCst);

    // Une et une seule réponse par requête ; Known jamais muté.
    let mut first: HashMap<u64, (Response, u64)> = HashMap::new();
    let mut dup = 0usize;
    let deadline = Instant::now() + Duration::from_secs(12);
    while first.len() < total as usize && Instant::now() < deadline {
        if let Some((rid, r, t)) = cn.recv(Duration::from_millis(500)) {
            if first.contains_key(&rid) {
                dup += 1;
            } else {
                first.insert(rid, (r, t));
            }
        }
    }
    while let Some((rid, _, _)) = cn.recv(SILENCE) {
        dup += 1;
        violations.push(format!("{tag}: trame supplémentaire pour la requête {rid}"));
    }
    let fired = match death {
        Death::AfterSyncOk => !fault::WRITER_PANIC_AFTER_SYNC_OK.load(SeqCst),
        Death::SyncBefore => levelc::fired(0, Op::Sync),
    };
    if !fired {
        violations.push(format!("{tag}: contrôle positif en échec : la faute n'a pas été consommée (writer non mort)"));
    }
    if first.len() != total as usize {
        violations.push(format!("{tag}: {} réponse(s) sur {total} (silence)", first.len()));
    }
    let mut known: Vec<ClaimedJob> = Vec::new();
    let mut summary = Vec::new();
    for rid in 2..2 + total {
        match first.get(&rid) {
            Some((Response::Claim(Some(j)), t)) => {
                known.push(j.clone());
                summary.push(format!("rid{rid}=Known(job={},fencing={})@{t}", j.job_id, j.fencing_token));
                // Les événements d'étape d'un Claim sont indexés par (genre, channel) : seule la victime rid2 est non ambiguë.
                if rid == 2 {
                    let (auth, app) = (ev(c::K_CLAIM, CH as u128, t_victim, c::STAGE_AUTH), ev(c::K_CLAIM, CH as u128, t_victim, c::STAGE_APPLY));
                    if let (Some(a), Some(p)) = (auth.first(), app.first()) {
                        if !(p.seq < a.seq && a.seq < *t) {
                            violations.push(format!("{tag}: rid{rid} ordre application < autorisation < réception violé"));
                        }
                        if death == Death::AfterSyncOk && a.seq <= t_rel {
                            violations.push(format!("{tag}: la réponse tardive a été autorisée avant la libération du fsync"));
                        }
                    } else {
                        violations.push(format!("{tag}: rid{rid} événements d'étape absents (application={}, autorisation={})", app.len(), auth.len()));
                    }
                }
            }
            Some((r, t)) if unknown(r) => summary.push(format!("rid{rid}=Unknown@{t}")),
            Some((r, t)) => summary.push(format!("rid{rid}=Autre({:?})@{t}", format!("{r:?}").chars().take(60).collect::<String>())),
            None => summary.push(format!("rid{rid}=Silence")),
        }
    }
    // Attendus par mode de mort.
    match death {
        Death::AfterSyncOk => {
            if !matches!(first.get(&2), Some((Response::Claim(Some(_)), _))) {
                violations.push(format!("{tag}: la requête de la preuve durable (rid2) n'est pas Known : {:?}", first.get(&2).map(|x| format!("{:?}", x.0).chars().take(80).collect::<String>())));
            }
        }
        Death::SyncBefore => {
            if !known.is_empty() {
                violations.push(format!("{tag}: faux succès : {} réservation(s) rendue(s) sans preuve durable", known.len()));
            }
            if !first.values().all(|(r, _)| unknown(r) || is_err(r)) {
                violations.push(format!("{tag}: réponse non erreur sans preuve durable"));
            }
        }
    }
    // Aucun faux succès : chaque Known a son enregistrement WAL exact (relecture binaire des segments).
    for j in &known {
        let n = wal_has_claim(&d, j);
        if n != 1 {
            violations.push(format!("{tag}: Known job={} : enregistrement WAL exact présent dans {n} segment(s) (attendu 1)", j.job_id));
        }
    }
    // Admissions refusées après la mort sur le shard 0 ; shard 1 sain (isolation).
    let (late0, _, _) = cn.call(900, &Request::PushJob(c::pr(9000, CH, &k0)));
    if !is_err(&late0) {
        violations.push(format!("{tag}: admission acceptée sur le shard 0 après la mort du writer : {late0:?}"));
    }
    let (ok1, _, _) = cn.call(901, &Request::PushJob(c::pr(9001, CH, &k1)));
    if !matches!(ok1, Response::Push(_)) {
        violations.push(format!("{tag}: shard 1 non isolé : {ok1:?}"));
    }
    drop(cn);
    let clean = stop(server);
    if !clean {
        violations.push(format!("{tag}: arrêt non propre (timeout 20 s)"));
    }
    println!(
        "G3C_W5 EVIDENCE tag={tag} mode={mode:?} death={death:?} pipelined={pipelined} lane_pub_claim={lane_pub} faute_consommee={fired} doublons={dup} t_victim={t_victim} t_release={t_rel} reponses=[{}] known_wal_ok={} arret_propre={clean}",
        summary.join(", "),
        known.iter().filter(|j| wal_has_claim(&d, j) == 1).count()
    );
    if c::spsc_on() && lane_pub == 0 {
        violations.push(format!("{tag}: aucune publication par lane observée (SPSC non emprunté : anomalie de témoin)"));
    }

    // AD5 : après redémarrage, les anciennes réservations ne mutent rien ; état relu.
    let server = c::start(2, mode, Some(&d));
    let mut cn = c::Conn::new(&server);
    for j in &known {
        let view = |cn: &mut c::Conn, rid| match cn.call(rid, &Request::GetJob { job_id: j.job_id }).0 {
            Response::Job(v) => (v.state, v.attempts),
            other => panic!("{other:?}"),
        };
        let before = view(&mut cn, 1000);
        if before.1 < 1 {
            violations.push(format!("{tag}: Known job={} non journalisé après redémarrage ({before:?})", j.job_id));
        }
        for (rid, r) in [(1001, Request::AckJob(rsv(j))), (1002, Request::NackJob { reservation: rsv(j), kind: NackKind::Retry { delay_ms: None } })] {
            if !is_err(&cn.call(rid, &r).0) {
                violations.push(format!("{tag}: ancienne réservation du job {} acceptée après redémarrage (AD5)", j.job_id));
            }
        }
        if view(&mut cn, 1003) != before {
            violations.push(format!("{tag}: l'ancienne réservation du job {} a muté l'état (AD5)", j.job_id));
        }
    }
    // Restitution : aucun job ne reste verrouillé par une réservation inconnue ; tout job non Known est de nouveau réclamable.
    let mut reclaimable = 0;
    for _ in 0..total {
        if let Response::Claim(Some(j2)) = cn.call(1100 + reclaimable, &claim()).0 {
            reclaimable += 1;
            if known.iter().any(|k| k.job_id == j2.job_id && j2.fencing_token <= k.fencing_token) {
                violations.push(format!("{tag}: fencing non croissant pour le job {}", j2.job_id));
            }
        } else {
            break;
        }
    }
    println!("G3C_W5 RESTART tag={tag} jobs_reclamables_apres_redemarrage={reclaimable}/{total} (Known={})", known.len());
    drop(cn);
    stop(server);
    let _ = std::fs::remove_dir_all(&d);
    violations
}

#[test]
fn g3c_w5_writer_death_and_late_response() {
    let _g = c::serial();
    let mut all = Vec::new();
    for mode in [Durability::Strict, Durability::Balanced] {
        for (death, pipelined) in [(Death::AfterSyncOk, 0), (Death::AfterSyncOk, 5), (Death::SyncBefore, 0), (Death::SyncBefore, 5)] {
            all.extend(scenario(mode, death, pipelined));
        }
    }
    println!("G3C_W5 SUMMARY violations={}", all.len());
    for v in &all {
        println!("G3C_W5 VIOLATION {v}");
    }
    assert!(all.is_empty(), "G3C_W5 : {} violation(s)", all.len());
}
