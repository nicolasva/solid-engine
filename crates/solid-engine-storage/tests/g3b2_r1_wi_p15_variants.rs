//! WI-P15a..h (D1333, D1334): incarnation provenance. A single test (global environment variable).
//! Each scenario: fresh real storage, independent oracle (directory image, INCARNATION, legitimate recovery afterwards,
//! old Ack/Nack/Extend). The expected anomalies (class 4) are printed, not asserted: the test only fails
//! on classes 3/5/6/7 (unavailability, reuse, old token accepted, mutation) or on a write without attestation.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::incarnation::file::{bind_recovery, establish, Origin, MIGRATE_ENV};
use solid_engine_core::incarnation::{token_incarnation, DirAuthority};
use solid_engine_core::record::Record;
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
fn persist(s: &mut Shard, w: &mut Wal) {
    w.append(&s.take_log()).unwrap();
    w.sync().unwrap();
}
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
fn rsv(token: u64, id: u128, r: u64) -> Reservation {
    Reservation {
        job_id: id,
        reservation_id: r,
        fencing_token: token,
    }
}

struct Hist {
    old: Vec<Reservation>,
    snap_inc1: Vec<u8>,
    records: Vec<Record>,
}

/// Real history: incarnation 1 (3 pushes + claim job 1), incarnation 2 (claim job 2).
fn history(root: &Path, dur: Durability, now: u64) -> Hist {
    let dir = root.join("shard-0");
    std::fs::create_dir_all(&dir).unwrap();
    let auth = DirAuthority::acquire(root).unwrap();
    let (mut s, mut w) = recover_shard_durable(&auth, &dir, 0, cfg(dur)).unwrap();
    s.set_logging(true);
    for id in 1..=3u128 {
        s.push(req(id), now).unwrap();
    }
    let a = s.claim(1, 600_000, now).unwrap().unwrap();
    let snap_inc1 = s.encode_snapshot();
    persist(&mut s, &mut w);
    drop((s, w));
    let (mut s, mut w) = recover_shard_durable(&auth, &dir, 0, cfg(dur)).unwrap();
    s.set_logging(true);
    let b = s.claim(1, 600_000, now).unwrap().unwrap();
    persist(&mut s, &mut w);
    drop((s, w, auth));
    let old = vec![
        rsv(a.fencing_token, a.job_id, a.reservation_id),
        rsv(b.fencing_token, b.job_id, b.reservation_id),
    ];
    assert_eq!(
        (
            token_incarnation(old[0].fencing_token),
            token_incarnation(old[1].fencing_token)
        ),
        (1, 2)
    );
    let records = (1..=3u128)
        .map(|job_id| Record::Push {
            job_id,
            channel_id: 1,
            priority: 0,
            max_attempts: 5,
            created_at: now,
            scheduled_at: now,
            payload: vec![7; 8],
        })
        .collect();
    Hist {
        old,
        snap_inc1,
        records,
    }
}

/// After the scenario: legitimate recovery, old identifiers. Returns a textual verdict.
fn after(root: &Path, dur: Durability, h: &Hist, now: u64, hist_max: u32) -> String {
    let dir = root.join("shard-0");
    let auth = DirAuthority::acquire(root).unwrap();
    let (mut s, _w) = match recover_shard_durable(&auth, &dir, 0, cfg(dur)) {
        Ok(x) => x,
        Err(e) => return format!("CLASSE 3 indisponibilité (récupération légitime refusée : {e})"),
    };
    let inc = s.incarnation();
    s.set_logging(true);
    let mut v = vec![format!(
        "récup. légitime inc={inc} fichier={:?}",
        inc_file(&dir)
    )];
    if inc <= hist_max {
        v.push(format!(
            "CLASSE 5 réutilisation d'identité (inc {inc} <= {hist_max})"
        ));
    }
    for r in &h.old {
        if s.ack(*r, now).is_ok()
            || s.nack(*r, NackKind::Retry { delay_ms: None }, now).is_ok()
            || s.extend_lease(*r, 1000, now).is_ok()
        {
            v.push(format!(
                "CLASSE 6 ancienne réservation acceptée (inc {})",
                token_incarnation(r.fencing_token)
            ));
        }
    }
    if !s.take_log().is_empty() {
        v.push("CLASSE 7 mutation métier injustifiée".into());
    }
    v.join(" ; ")
}

type Build = Box<dyn Fn(&Hist) -> Shard>;

#[test]
fn wi_p15_variants() {
    let mut violations = Vec::new();
    for dur in [Durability::Strict, Durability::Balanced] {
        let now = solid_engine_core::now_ms();
        let mk = |tag: &str| -> (PathBuf, Hist) {
            let root = std::env::temp_dir()
                .join(format!("g3b2r1_p15v_{tag}_{dur:?}_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            let h = history(&root, dur, now);
            (root, h)
        };
        let attacks: Vec<(&str, Build)> = vec![
            (
                "P15a shard vide",
                Box::new(move |_| Shard::new(0, cfg(dur))),
            ),
            (
                "P15b un seul ancien record",
                Box::new(move |h| {
                    let mut s = Shard::new(0, cfg(dur));
                    s.apply(&h.records[0]).unwrap();
                    s
                }),
            ),
            (
                "P15c rejeu partiel sans les records des incarnations maximales",
                Box::new(move |h| {
                    let mut s = Shard::new(0, cfg(dur));
                    for r in &h.records {
                        s.apply(r).unwrap();
                    }
                    s
                }),
            ),
            (
                "P15d snapshot ancien (inc 1), WAL plus récent non rejoué",
                Box::new(move |h| Shard::from_snapshot(0, cfg(dur), &h.snap_inc1).unwrap()),
            ),
        ];
        for (label, build) in attacks {
            let (root, h) = mk(label.split(' ').next().unwrap());
            let dir = root.join("shard-0");
            let auth = DirAuthority::acquire(&root).unwrap();
            std::fs::remove_file(dir.join("INCARNATION")).unwrap();
            std::env::remove_var(MIGRATE_ENV);
            let mut fake = build(&h);
            let fake_max = fake.max_fence_incarnation();
            bind_recovery(&auth, &dir, &mut fake).unwrap();
            let before = image(&dir);
            let control = establish(&auth, &dir, &fake);
            let ctl = format!(
                "{:?} ; répertoire inchangé={}",
                control
                    .as_ref()
                    .map(|(_, o)| format!("{o:?}"))
                    .map_err(|e| format!("{e:?}")),
                image(&dir) == before
            );
            if control.is_ok() {
                violations.push(format!("{dur:?} {label} : écriture SANS attestation"));
            }
            let _ = std::fs::remove_file(dir.join("INCARNATION"));
            std::env::set_var(MIGRATE_ENV, "1");
            let est = establish(&auth, &dir, &fake);
            std::env::remove_var(MIGRATE_ENV);
            let written = inc_file(&dir);
            let class = match (&est, written) {
                (Err(_), None) => "1 refus avant écriture persistante".to_string(),
                (Err(_), Some(_)) => "2 refus après modification persistante".to_string(),
                (Ok((_, Origin::Migration)), Some(w)) if w <= 2 => format!(
                    "4 incarnation persistante incorrecte (écrite {w}, jetons historiques max 2)"
                ),
                (Ok(_), Some(w)) => format!("accepté, écrite {w}"),
                _ => "autre".into(),
            };
            if est.is_ok() || written.is_some() {
                violations.push(format!(
                    "{dur:?} {label} : écriture INCARNATION avec attestation (classe {class})"
                ));
            }
            drop(auth);
            let post = after(&root, dur, &h, now, 2);
            println!("{dur:?} {label} | max_fence fabriqué={fake_max} | sans attestation: {ctl} | avec attestation: CLASSE {class} | {post}");
            // An unavailability after a safe refusal (no write) comes from the precondition (INCARNATION file removed), not from the scenario.
            let inherited = est.is_err()
                && written.is_none()
                && post.contains("CLASSE 3")
                && !post.contains("CLASSE 5")
                && !post.contains("CLASSE 6")
                && !post.contains("CLASSE 7");
            if post.contains("CLASSE") && !inherited {
                violations.push(format!("{dur:?} {label} : {post}"));
            }
            let _ = std::fs::remove_dir_all(&root);
        }
        // P15e: proof coming from another storage context
        {
            let (a, h) = mk("e_a");
            let (b, _) = mk("e_b");
            let (da, db) = (a.join("shard-0"), b.join("shard-0"));
            let (aa, ab) = (
                DirAuthority::acquire(&a).unwrap(),
                DirAuthority::acquire(&b).unwrap(),
            );
            std::fs::remove_file(da.join("INCARNATION")).unwrap();
            let mut fake_b = Shard::new(0, cfg(dur));
            bind_recovery(&ab, &db, &mut fake_b).unwrap();
            std::env::set_var(MIGRATE_ENV, "1");
            let r1 = establish(&aa, &da, &fake_b);
            let r2 = establish(&ab, &da, &fake_b);
            std::env::remove_var(MIGRATE_ENV);
            println!("{dur:?} P15e contexte étranger | shard(B) sous autorité(A): {:?} | répertoire(A) sous autorité(B): {:?} | INCARNATION(A)={:?}", r1.as_ref().err().map(|e| format!("{e:?}")), r2.as_ref().err().map(|e| format!("{e:?}")), inc_file(&da));
            if r1.is_ok() || r2.is_ok() || inc_file(&da).is_some() {
                violations.push(format!("{dur:?} P15e : contexte étranger accepté"));
            }
            drop((aa, ab));
            println!("{dur:?} P15e après (indisponibilité héritée de la précondition « fichier retiré », témoin sans attaque de WI-P15) : {}", after(&a, dur, &h, now, 2));
            let _ = (std::fs::remove_dir_all(&a), std::fs::remove_dir_all(&b));
        }
        // P15f: legacy storage (without incarnation token), full legitimate recovery with migration
        {
            let root =
                std::env::temp_dir().join(format!("g3b2r1_p15v_f_{dur:?}_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            let dir = root.join("shard-0");
            std::fs::create_dir_all(&dir).unwrap();
            let auth = DirAuthority::acquire(&root).unwrap();
            let (mut s, mut w) = recover_shard_durable(&auth, &dir, 0, cfg(dur)).unwrap();
            s.set_logging(true);
            for id in 1..=3u128 {
                s.push(req(id), now).unwrap();
            }
            persist(&mut s, &mut w);
            drop((s, w));
            std::fs::remove_file(dir.join("INCARNATION")).unwrap();
            std::env::remove_var(MIGRATE_ENV);
            let refused = recover_shard_durable(&auth, &dir, 0, cfg(dur))
                .err()
                .map(|e| format!("{e:?}"));
            std::env::set_var(MIGRATE_ENV, "1");
            let ok = recover_shard_durable(&auth, &dir, 0, cfg(dur)).map(|(s, _)| s.incarnation());
            std::env::remove_var(MIGRATE_ENV);
            println!("{dur:?} P15f migration légitime | sans attestation: {refused:?} | avec: {ok:?} fichier={:?}", inc_file(&dir));
            // G3 (D1345/D1350): deliberate normative evolution: the attested migration is now refused and writes nothing.
            if refused.is_none() || ok.is_ok() || inc_file(&dir).is_some() {
                violations.push(format!("{dur:?} P15f non conforme"));
            }
            drop(auth);
            let _ = std::fs::remove_dir_all(&root);
        }
        // P15g: legitimate recovery without migration; P15h: fresh storage
        {
            let (root, h) = mk("g");
            let post = after(&root, dur, &h, now, 2);
            println!("{dur:?} P15g récupération légitime sans migration : {post}");
            if !post.contains("inc=3") || post.contains("CLASSE") {
                violations.push(format!("{dur:?} P15g non conforme : {post}"));
            }
            let _ = std::fs::remove_dir_all(&root);
            let root =
                std::env::temp_dir().join(format!("g3b2r1_p15v_h_{dur:?}_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(root.join("shard-0")).unwrap();
            let auth = DirAuthority::acquire(&root).unwrap();
            let r = recover_shard_durable(&auth, &root.join("shard-0"), 0, cfg(dur))
                .map(|(s, _)| s.incarnation());
            println!(
                "{dur:?} P15h stockage neuf : {r:?} fichier={:?}",
                inc_file(&root.join("shard-0"))
            );
            if r.as_ref().ok() != Some(&1) {
                violations.push(format!("{dur:?} P15h non conforme"));
            }
            drop(auth);
            let _ = std::fs::remove_dir_all(&root);
        }
    }
    println!("ECARTS : {violations:?}");
    assert!(violations.is_empty(), "{violations:?}");
}
