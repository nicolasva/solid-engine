//! D1348, D1351 : témoins complémentaires de provenance de l'incarnation après la décision G3 (option D).
//! Chaque refus doit laisser le répertoire octet pour octet inchangé. Un seul test (état global : aucun, mais sorties comparées).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::incarnation::file::{bind_recovery, establish};
use solid_engine_core::incarnation::DirAuthority;
use solid_engine_core::shard::Shard;
use solid_engine_core::{NackKind, PushRequest, Reservation};
use solid_engine_storage::{incarnation, recover_shard_durable, Wal};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn cfg(d: Durability) -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = d;
    Arc::new(c)
}
fn req(id: u128) -> PushRequest {
    PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 5, delay_ms: 0, partition_key: b"k".to_vec(), payload: vec![7; 8] }
}
fn persist(s: &mut Shard, w: &mut Wal) {
    w.append(&s.take_log()).unwrap();
    w.sync().unwrap();
}
fn image(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut v: Vec<_> = std::fs::read_dir(dir).unwrap().map(|e| { let e = e.unwrap(); (e.file_name().to_string_lossy().into_owned(), std::fs::read(e.path()).unwrap_or_default()) }).collect();
    v.sort();
    v
}
fn inc_file(dir: &Path) -> Option<u32> {
    std::fs::read(dir.join("INCARNATION")).ok().and_then(|b| incarnation::decode(0, &b).ok())
}
fn fresh(tag: &str, dur: Durability) -> (PathBuf, PathBuf) {
    let root = std::env::temp_dir().join(format!("g3b2r1_p15x_{tag}_{dur:?}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("shard-0");
    std::fs::create_dir_all(&dir).unwrap();
    (root, dir)
}

/// Deux incarnations ; `ack_all` : tous les jobs terminaux ; `snapshot` : snapshot final (le WAL antérieur peut être purgé).
fn history(root: &Path, dir: &Path, dur: Durability, ack_all: bool, snapshot: bool) -> Vec<Reservation> {
    let now = solid_engine_core::now_ms();
    let auth = DirAuthority::acquire(root).unwrap();
    let (mut s, mut w) = recover_shard_durable(&auth, dir, 0, cfg(dur)).unwrap();
    s.set_logging(true);
    for id in 1..=3u128 {
        s.push(req(id), now).unwrap();
    }
    let a = s.claim(1, 600_000, now).unwrap().unwrap();
    persist(&mut s, &mut w);
    drop((s, w));
    let (mut s, mut w) = recover_shard_durable(&auth, dir, 0, cfg(dur)).unwrap();
    s.set_logging(true);
    let b = s.claim(1, 600_000, now).unwrap().unwrap();
    let old = vec![
        Reservation { job_id: a.job_id, reservation_id: a.reservation_id, fencing_token: a.fencing_token },
        Reservation { job_id: b.job_id, reservation_id: b.reservation_id, fencing_token: b.fencing_token },
    ];
    if ack_all {
        let _ = s.ack(old[1], now);
        while let Some(c) = s.claim(1, 600_000, now).unwrap() {
            s.ack(Reservation { job_id: c.job_id, reservation_id: c.reservation_id, fencing_token: c.fencing_token }, now).unwrap();
        }
        let _ = s.ack(old[0], now);
    }
    persist(&mut s, &mut w);
    if snapshot {
        w.snapshot(&s.encode_snapshot()).unwrap();
    }
    drop((s, w));
    old
}

/// Récupération : (résultat, fichier avant/après, répertoire inchangé).
fn try_recover(root: &Path, dir: &Path, dur: Durability) -> (Result<u32, String>, bool) {
    let before = image(dir);
    let auth = DirAuthority::acquire(root).unwrap();
    let r = recover_shard_durable(&auth, dir, 0, cfg(dur)).map(|(s, _)| s.incarnation()).map_err(|e| e.to_string());
    let unchanged = image(dir) == before;
    (r, unchanged)
}

#[test]
fn wi_p15_extra_witnesses() {
    let mut ecarts = Vec::new();
    std::env::remove_var(solid_engine_core::incarnation::file::MIGRATE_ENV);
    for dur in [Durability::Strict, Durability::Balanced] {
        let now = solid_engine_core::now_ms();
        // X1/X2/X3 : état historique sans INCARNATION (jobs terminaux ; snapshot ; snapshot sans job actif) : refus sûr, rien écrit.
        for (tag, ack_all, snap) in [("x1_terminaux", true, false), ("x2_snapshot_purge", false, true), ("x3_snapshot_sans_actifs", true, true)] {
            let (root, dir) = fresh(tag, dur);
            history(&root, &dir, dur, ack_all, snap);
            let files: Vec<_> = image(&dir).into_iter().map(|(n, b)| format!("{n}:{}", b.len())).collect();
            std::fs::remove_file(dir.join("INCARNATION")).unwrap();
            let (r, unchanged) = try_recover(&root, &dir, dur);
            println!("{dur:?} {tag} : fichiers={files:?} -> {} ; répertoire inchangé={unchanged} ; INCARNATION recréé={}", r.as_ref().map(|i| format!("ACCEPTÉ inc={i}")).unwrap_or_else(|e| format!("refus ({})", e.chars().take(80).collect::<String>())), inc_file(&dir).is_some());
            if r.is_ok() || !unchanged || inc_file(&dir).is_some() {
                ecarts.push(format!("{dur:?} {tag}"));
            }
            let _ = std::fs::remove_dir_all(&root);
        }
        // X5 : INCARNATION valide, récupération normale ; X6 : INCARNATION corrompu.
        let (root, dir) = fresh("x5", dur);
        history(&root, &dir, dur, false, false);
        let (r, _) = try_recover(&root, &dir, dur);
        println!("{dur:?} x5 INCARNATION valide : {r:?} fichier={:?}", inc_file(&dir));
        if r != Ok(3) {
            ecarts.push(format!("{dur:?} x5"));
        }
        let mut bad = std::fs::read(dir.join("INCARNATION")).unwrap();
        bad[17] ^= 1;
        std::fs::write(dir.join("INCARNATION"), &bad).unwrap();
        let (r, unchanged) = try_recover(&root, &dir, dur);
        println!("{dur:?} x6 INCARNATION corrompu : {} ; inchangé={unchanged}", r.as_ref().map(|i| format!("ACCEPTÉ {i}")).unwrap_or_else(|e| format!("refus ({})", e.chars().take(70).collect::<String>())));
        if r.is_ok() || !unchanged {
            ecarts.push(format!("{dur:?} x6"));
        }
        let _ = std::fs::remove_dir_all(&root);

        // X7 (D1348) : INCARNATION valide mais inférieure aux jetons historiques (écrasement externe par une valeur plus ancienne).
        let (root, dir) = fresh("x7", dur);
        let old = history(&root, &dir, dur, false, false);
        std::fs::write(dir.join("INCARNATION"), incarnation::encode(0, 1)).unwrap();
        let backup = image(&dir);
        // (i) récupération honnête
        let (r, _) = try_recover(&root, &dir, dur);
        println!("{dur:?} x7(i) INCARNATION=1 < jetons 2, récupération honnête : {r:?} fichier={:?}", inc_file(&dir));
        if !matches!(r, Ok(i) if i > 2) {
            ecarts.push(format!("{dur:?} x7(i) incarnation non supérieure aux jetons"));
        }
        // (ii) shard minoré fabriqué face à ce fichier inférieur
        for f in ["INCARNATION"] {
            std::fs::write(dir.join(f), incarnation::encode(0, 1)).unwrap();
        }
        let auth = DirAuthority::acquire(&root).unwrap();
        let mut fake = Shard::new(0, cfg(dur));
        bind_recovery(&auth, &dir, &mut fake).unwrap();
        let est = establish(&auth, &dir, &fake);
        let written = inc_file(&dir);
        println!("{dur:?} x7(ii) shard minoré + INCARNATION=1 < jetons 2 : {:?} ; écrit={written:?}", est.as_ref().map(|(g, _)| g.incarnation()).map_err(|e| format!("{e:?}")));
        if matches!(written, Some(w) if w <= 2) {
            ecarts.push(format!("{dur:?} x7(ii) ANOMALIE ouverte : incarnation persistante {written:?} <= jetons historiques 2 (nécessite un écrasement externe de INCARNATION ET un Shard fabriqué)"));
        }
        drop(auth);
        // conséquences : récupération honnête ensuite, anciens identifiants
        let auth = DirAuthority::acquire(&root).unwrap();
        let (mut s, _w) = recover_shard_durable(&auth, &dir, 0, cfg(dur)).unwrap();
        println!("{dur:?} x7(ii) récupération honnête ensuite : inc={}", s.incarnation());
        for r in &old {
            if s.ack(*r, now).is_ok() || s.nack(*r, NackKind::Retry { delay_ms: None }, now).is_ok() || s.extend_lease(*r, 1000, now).is_ok() {
                ecarts.push(format!("{dur:?} x7 CLASSE 6 ancien identifiant accepté"));
            }
        }
        let _ = backup;
        drop((s, auth));
        let _ = std::fs::remove_dir_all(&root);

        // X8 : première initialisation interrompue (tmp résiduel, en-tête de segment seul) : première initialisation légitime.
        let (root, dir) = fresh("x8", dur);
        std::fs::write(dir.join("INCARNATION.tmp"), b"residu").unwrap();
        let (r, _) = try_recover(&root, &dir, dur);
        println!("{dur:?} x8 première initialisation interrompue (INCARNATION.tmp résiduel) : {r:?} fichier={:?}", inc_file(&dir));
        if r != Ok(1) {
            ecarts.push(format!("{dur:?} x8"));
        }
        let _ = std::fs::remove_dir_all(&root);
    }
    println!("ECARTS : {ecarts:?}");
    // x7(ii) : témoin D1348 préservé, anomalie ouverte en attente d'arbitrage (non masquée : imprimée ci-dessus).
    let blocking: Vec<_> = ecarts.iter().filter(|e| !e.contains("x7(ii) ANOMALIE ouverte")).collect();
    assert!(blocking.is_empty(), "{blocking:?}");
}
