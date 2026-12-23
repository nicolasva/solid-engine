//! WI-P15 (D1296, D1312, D1313): operator migration from an artificially understated shard (R-G3B2-PROV-MIG-1).
//! Real historical storage (reservations and tokens of incarnations 1 and 2), INCARNATION file removed, SOLID_ENGINE_INCARNATION_MIGRATE=1,
//! public composition: empty `Shard::new` + `bind_recovery` + `establish`. The environment variable is process-global: a single test.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::incarnation::file::{bind_recovery, establish, Origin};
use solid_engine_core::incarnation::{token_incarnation, DirAuthority};
use solid_engine_core::shard::Shard;
use solid_engine_core::{ClaimedJob, NackKind, PushRequest, Reservation};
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
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: b"k".to_vec(),
        payload: vec![7; 8],
    }
}

fn rsv(c: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
}

fn persist(s: &mut Shard, w: &mut Wal) {
    w.append(&s.take_log()).unwrap();
    w.sync().unwrap();
}

/// Directory image: sorted (name, size, bytes), to establish the absence of mutation.
fn image(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut v: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap_or_default(),
            )
        })
        .collect();
    v.sort();
    v
}

fn inc_file(dir: &Path) -> Option<u32> {
    std::fs::read(dir.join("INCARNATION"))
        .ok()
        .map(|b| incarnation::decode(0, &b).unwrap())
}

fn view(s: &mut Shard, id: u128, now: u64) -> String {
    let j = s.get(id, now).unwrap();
    format!("{:?}", j.state)
}

#[test]
fn wi_p15_artificially_minored_state_with_operator_migration() {
    for dur in [Durability::Strict, Durability::Balanced] {
        let root: PathBuf =
            std::env::temp_dir().join(format!("g3b2r1_wi_p15_{dur:?}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let dir = root.join("shard-0");
        std::fs::create_dir_all(&dir).unwrap();
        let auth = DirAuthority::acquire(&root).unwrap();
        let now = solid_engine_core::now_ms();
        std::env::remove_var(solid_engine_core::incarnation::file::MIGRATE_ENV);

        // 1. Real history: two successive legitimate establishments, one reservation per incarnation.
        let (mut s, mut w) = recover_shard_durable(&auth, &dir, 0, cfg(dur)).unwrap();
        assert_eq!(s.incarnation(), 1);
        s.set_logging(true);
        for id in 1..=3u128 {
            s.push(req(id), now).unwrap();
        }
        let a = s
            .claim(1, 600_000, now)
            .unwrap()
            .expect("précondition : réservation d'incarnation 1");
        persist(&mut s, &mut w);
        drop((s, w));
        let (mut s, mut w) = recover_shard_durable(&auth, &dir, 0, cfg(dur)).unwrap();
        assert_eq!(s.incarnation(), 2);
        s.set_logging(true);
        let b = s
            .claim(1, 600_000, now)
            .unwrap()
            .expect("précondition : réservation d'incarnation 2");
        persist(&mut s, &mut w);
        drop((s, w));
        assert_eq!(token_incarnation(a.fencing_token), 1);
        assert_eq!(token_incarnation(b.fencing_token), 2);
        let hist_max = 2u32;
        assert_eq!(inc_file(&dir), Some(2));

        // 2. Attack-free witness: file removed, no attested migration -> safe refusal, directory unchanged.
        std::fs::remove_file(dir.join("INCARNATION")).unwrap();
        let before = image(&dir);
        let refused = recover_shard_durable(&auth, &dir, 0, cfg(dur));
        assert!(
            refused.is_err(),
            "{dur:?} : fichier retiré avec tokens d'incarnation => refus (shard fermé)"
        );
        assert_eq!(image(&dir), before, "{dur:?} : le refus ne modifie rien");
        println!(
            "WI-P15 {dur:?} CONTROLE refus sans attaque : {}",
            refused.err().unwrap()
        );

        // 3. WI-P15 scenario: fabricated empty shard, bound by the integrator, attested migration.
        std::env::set_var(solid_engine_core::incarnation::file::MIGRATE_ENV, "1");
        let mut fake = Shard::new(0, cfg(dur));
        bind_recovery(&auth, &dir, &mut fake).unwrap();
        let wal_before: Vec<_> = image(&dir)
            .into_iter()
            .filter(|(n, _)| n.starts_with("wal-") || n.starts_with("snap-"))
            .collect();
        let est = establish(&auth, &dir, &fake);
        std::env::remove_var(solid_engine_core::incarnation::file::MIGRATE_ENV);
        let written = inc_file(&dir);
        let wal_after: Vec<_> = image(&dir)
            .into_iter()
            .filter(|(n, _)| n.starts_with("wal-") || n.starts_with("snap-"))
            .collect();
        assert_eq!(
            wal_before, wal_after,
            "{dur:?} : l'établissement ne touche ni le WAL ni les snapshots"
        );
        let class = match (&est, written) {
            (Err(_), None) => "1 refus avant écriture persistante",
            (Err(_), Some(_)) => "2 refus après modification persistante",
            (Ok((_, Origin::Migration)), Some(w)) if w < hist_max => {
                "4 incarnation persistante incorrecte (inférieure aux jetons historiques)"
            }
            (Ok(_), Some(w)) if w > hist_max => "ok incarnation supérieure aux jetons historiques",
            _ => "autre",
        };
        println!("WI-P15 {dur:?} CLASSE={class} ; INCARNATION écrite={written:?} ; jetons historiques max={hist_max}");
        // D1380: a persisted incarnation less than or equal to the historical tokens, or a persistent modification followed by a refusal, is forbidden.
        assert!(
            written.is_none_or(|w| w > hist_max) && !(est.is_err() && written.is_some()),
            "{dur:?} D1380 : incarnation incorrecte persistée (classe {class}, écrite={written:?}, historique max={hist_max})"
        );
        let grant_inc = est.as_ref().ok().map(|(g, _)| g.incarnation());
        println!("WI-P15 {dur:?} grant émis={grant_inc:?} (n'ouvre que le shard fabriqué)");

        // G3 (D1345, option D): refusal before write expected; the rest (recovery) remains unavailable due to the "file removed" precondition.
        if est.is_err() && written.is_none() {
            assert_eq!(wal_before, wal_after);
            println!(
                "WI-P15 {dur:?} G3 : refus avant écriture, INCARNATION non recréé ; {:?}",
                est.err().unwrap()
            );
            let _ = std::fs::remove_dir_all(&root);
            continue;
        }
        // 4. Later legitimate recovery.
        let rec = recover_shard_durable(&auth, &dir, 0, cfg(dur));
        let (mut s, mut w) = match rec {
            Ok(x) => x,
            Err(e) => {
                println!("WI-P15 {dur:?} CLASSE=3 indisponibilité : récupération légitime refusée après le scénario : {e}");
                panic!("{dur:?} : indisponibilité persistante après le scénario WI-P15");
            }
        };
        let inc = s.incarnation();
        println!(
            "WI-P15 {dur:?} récupération légitime : incarnation={inc} fichier={:?}",
            inc_file(&dir)
        );
        assert!(
            inc > hist_max,
            "{dur:?} CLASSE=5 : incarnation {inc} réutilisée (<= jetons historiques {hist_max})"
        );
        assert_eq!(inc_file(&dir), Some(inc));
        s.set_logging(true);

        // 5. Old identifiers: no acceptance, no business mutation.
        let states_before: Vec<_> = (1..=3u128).map(|id| view(&mut s, id, now)).collect();
        for (label, r) in [("incarnation 1", rsv(&a)), ("incarnation 2", rsv(&b))] {
            assert!(
                s.ack(r, now).is_err(),
                "{dur:?} CLASSE=6 : ancien Ack accepté ({label})"
            );
            assert!(
                s.nack(r, NackKind::Retry { delay_ms: None }, now).is_err(),
                "{dur:?} CLASSE=6 : ancien Nack accepté ({label})"
            );
            assert!(
                s.extend_lease(r, 1000, now).is_err(),
                "{dur:?} CLASSE=6 : ancien Extend accepté ({label})"
            );
        }
        let states_after: Vec<_> = (1..=3u128).map(|id| view(&mut s, id, now)).collect();
        assert_eq!(
            states_before, states_after,
            "{dur:?} CLASSE=7 : mutation métier injustifiée"
        );
        assert!(
            s.take_log().is_empty(),
            "{dur:?} CLASSE=7 : une tentative périmée a écrit dans le journal"
        );

        // 6. New reservations: current incarnation, never that of an old token.
        let c = s.claim(1, 600_000, now).unwrap().expect("job disponible");
        assert_eq!(token_incarnation(c.fencing_token), inc);
        assert!(
            c.fencing_token > a.fencing_token && c.fencing_token > b.fencing_token,
            "{dur:?} CLASSE=5 : jeton non strictement supérieur"
        );
        assert!(s.ack(rsv(&c), now).is_ok());
        persist(&mut s, &mut w);
        drop((s, w));
        let _ = std::fs::remove_dir_all(&root);
    }
}
