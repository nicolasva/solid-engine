//! C2.4-c1: targeted witnesses of the CHANNELS registry and the META marker (D68). Injected faults do not qualify physical storage.

use super::*;
use crate::testfault::arm;
use crate::{lock_data_dir, meta};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static N: AtomicU64 = AtomicU64::new(0);

struct Dir(PathBuf);
impl Dir {
    fn new() -> Dir {
        let p = std::env::temp_dir().join(format!(
            "c24c1-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&p);
        Dir(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        arm(None);
        let _ = fs::remove_dir_all(&self.0);
    }
}

const SHARDS: usize = 2;

fn open(d: &Dir) -> Result<ChannelRegistry, ChannelError> {
    open_q(d, DEFAULT_QUOTA)
}
fn open_q(d: &Dir, quota: u32) -> Result<ChannelRegistry, ChannelError> {
    let lock = lock_data_dir(d.path(), SHARDS)?;
    ChannelRegistry::open_with(&lock, d.path(), SHARDS, quota)
}
fn id_of(r: Resolved) -> u32 {
    match r.channel().kind() {
        solid_engine_core::channel_ref::ChannelKind::Exact(i) => i,
        k => panic!("{k:?}"),
    }
}
fn meta_text(d: &Dir) -> String {
    fs::read_to_string(d.path().join("META")).unwrap()
}
fn chan_bytes(d: &Dir) -> Vec<u8> {
    fs::read(d.path().join(FILE)).unwrap()
}

#[test]
fn legacy_use_writes_nothing() {
    let d = Dir::new();
    let reg = open(&d).unwrap();
    assert!(reg.is_empty());
    assert_eq!(meta_text(&d), meta::legacy_content(SHARDS));
    assert!(!d.path().join(FILE).exists());
    drop(reg);
    // an invalid lookup or resolution does not write anything either
    let reg = open(&d).unwrap();
    assert!(reg.lookup("x").is_none());
    assert!(reg.resolve_or_create("").is_err());
    assert!(!d.path().join(FILE).exists());
    assert_eq!(meta_text(&d), meta::legacy_content(SHARDS));
}

#[test]
fn historical_homonyms_get_distinct_identities_and_survive_restart() {
    let d = Dir::new();
    {
        let reg = open(&d).unwrap();
        let a = reg.resolve_or_create("q222").unwrap();
        let b = reg.resolve_or_create("q270").unwrap();
        assert_eq!((id_of(a), id_of(b)), (1, 2));
        assert_ne!(a.channel(), b.channel());
        // distinct from a Legacy of comparable numeric value
        assert_ne!(a.channel(), ChannelRef::legacy(1));
        assert_eq!(
            reg.resolve_or_create("q222").unwrap(),
            Resolved::Existing(a.channel())
        );
        assert_eq!(meta_text(&d), meta::exact_content(SHARDS));
    }
    let reg = open(&d).unwrap();
    assert_eq!(reg.len(), 2);
    assert_eq!(reg.lookup("q222"), Some(ChannelRef::exact(1).unwrap()));
    assert_eq!(reg.lookup("q270"), Some(ChannelRef::exact(2).unwrap()));
    assert_eq!(
        reg.name_of(ChannelRef::exact(2).unwrap()).as_deref(),
        Some("q270")
    );
    assert_eq!(reg.name_of(ChannelRef::legacy(2)), None);
    assert_eq!(id_of(reg.resolve_or_create("q300").unwrap()), 3);
}

#[test]
fn concurrent_creation_same_name_yields_one_identity() {
    let d = Dir::new();
    let reg = Arc::new(open(&d).unwrap());
    let hs: Vec<_> = (0..8)
        .map(|_| {
            let r = reg.clone();
            std::thread::spawn(move || r.resolve_or_create("same").unwrap())
        })
        .collect();
    let rs: Vec<Resolved> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(
        rs.iter()
            .filter(|r| matches!(r, Resolved::Created(_)))
            .count(),
        1
    );
    assert!(rs.iter().all(|r| id_of(*r) == 1));
    assert_eq!(reg.len(), 1);
    assert_eq!(
        chan_bytes(&d).len(),
        HEADER_LEN + encode_record(1, "same").len()
    );
}

#[test]
fn concurrent_creation_different_names_yields_contiguous_unique_ids() {
    let d = Dir::new();
    let reg = Arc::new(open(&d).unwrap());
    let hs: Vec<_> = (0..16)
        .map(|i| {
            let r = reg.clone();
            std::thread::spawn(move || id_of(r.resolve_or_create(&format!("n{i}")).unwrap()))
        })
        .collect();
    let mut ids: Vec<u32> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    ids.sort();
    assert_eq!(ids, (1..=16).collect::<Vec<_>>());
    drop(reg);
    let reg = open(&d).unwrap();
    assert_eq!(reg.len(), 16);
    for i in 0..16 {
        let r = reg.lookup(&format!("n{i}")).unwrap();
        assert_eq!(reg.name_of(r).unwrap(), format!("n{i}"));
    }
}

#[test]
fn invalid_names_are_refused_before_any_write() {
    let d = Dir::new();
    let reg = open(&d).unwrap();
    for n in ["", "a\u{200D}b", "a\nb", "a\u{2028}", &"a".repeat(256)] {
        assert!(
            matches!(reg.resolve_or_create(n), Err(ChannelError::Name(_))),
            "{n:?}"
        );
    }
    assert!(!d.path().join(FILE).exists());
    assert_eq!(meta_text(&d), meta::legacy_content(SHARDS));
    assert_eq!(id_of(reg.resolve_or_create(&"a".repeat(255)).unwrap()), 1);
    // NFC and NFD: two distinct identities
    assert_eq!(id_of(reg.resolve_or_create("é").unwrap()), 2);
    assert_eq!(id_of(reg.resolve_or_create("e\u{301}").unwrap()), 3);
    assert_eq!(id_of(reg.resolve_or_create("Q").unwrap()), 4);
    assert_eq!(id_of(reg.resolve_or_create("q").unwrap()), 5);
    // a published name resolves without revalidation or writing
    let before = chan_bytes(&d);
    assert!(matches!(
        reg.resolve_or_create("é").unwrap(),
        Resolved::Existing(_)
    ));
    assert_eq!(chan_bytes(&d), before);
}

#[test]
fn quota_is_checked_before_assignment_and_never_shrinks_existing_identities() {
    let d = Dir::new();
    {
        let reg = open_q(&d, 3).unwrap();
        for n in ["a", "b", "c"] {
            reg.resolve_or_create(n).unwrap();
        }
        let before = chan_bytes(&d);
        assert!(matches!(
            reg.resolve_or_create("d"),
            Err(ChannelError::QuotaExhausted { quota: 3 })
        ));
        assert_eq!(chan_bytes(&d), before);
        assert!(matches!(
            reg.resolve_or_create("a").unwrap(),
            Resolved::Existing(_)
        ));
    }
    let reg = open_q(&d, 2).unwrap(); // quota lowered: nothing is deleted
    assert_eq!(reg.len(), 3);
    assert!(reg.resolve_or_create("e").is_err());
    assert_eq!(ChannelRegistry::in_memory(u32::MAX).quota(), EXACT_MAX);
}

#[test]
fn id_space_exhaustion_is_explicit_without_wraparound() {
    let reg = ChannelRegistry::in_memory(EXACT_MAX);
    reg.writer.lock().unwrap().next = EXACT_MAX - 1;
    assert_eq!(id_of(reg.resolve_or_create("a").unwrap()), EXACT_MAX - 1);
    assert_eq!(id_of(reg.resolve_or_create("b").unwrap()), EXACT_MAX);
    assert!(matches!(
        reg.resolve_or_create("c"),
        Err(ChannelError::IdSpaceExhausted)
    ));
    assert!(matches!(
        reg.resolve_or_create("d"),
        Err(ChannelError::IdSpaceExhausted)
    ));
    assert_eq!(
        reg.lookup("a"),
        Some(ChannelRef::exact(EXACT_MAX - 1).unwrap())
    );
    assert_eq!(reg.lookup("c"), None);
}

#[test]
fn memory_mode_needs_no_disk_and_ids_are_not_stable_across_instances() {
    let a = ChannelRegistry::in_memory(10);
    let b = ChannelRegistry::in_memory(10);
    assert_eq!(id_of(a.resolve_or_create("x").unwrap()), 1);
    assert_eq!(id_of(b.resolve_or_create("y").unwrap()), 1);
    assert!(a.lookup("y").is_none());
}

#[test]
fn lookup_does_not_wait_for_a_creation_in_progress() {
    let reg = Arc::new(ChannelRegistry::in_memory(10));
    reg.resolve_or_create("known").unwrap();
    let guard = reg.writer.lock().unwrap(); // simulates a creation blocked in an fsync
    let r = reg.clone();
    let h = std::thread::spawn(move || (r.lookup("known"), r.resolve_or_create("known").unwrap()));
    let (l, res) = h.join().unwrap();
    assert!(l.is_some() && matches!(res, Resolved::Existing(_)));
    drop(guard);
}

/// All faults at the persistence boundaries: closure, never recycling, conservative recovery.
#[test]
fn faults_at_every_persistence_boundary() {
    let points: [(&str, bool); 11] = [
        // (point, is identity 1 durable after the failure?)
        ("meta_write", false),
        ("meta_sync", false),
        ("meta_rename", false),
        ("meta_dirsync", false),
        ("hdr_write", false),
        ("hdr_sync", false),
        ("hdr_rename", false),
        ("hdr_dirsync", false),
        ("rec_write", false),
        ("rec_partial", false),
        ("after_sync", true),
    ];
    for (point, durable) in points {
        let d = Dir::new();
        {
            let reg = open(&d).unwrap();
            arm(Some(point));
            let err = reg.resolve_or_create("victim");
            arm(None);
            assert!(err.is_err(), "{point}");
            assert!(
                reg.lookup("victim").is_none(),
                "{point}: jamais publiée avant la preuve de persistance"
            );
            // closed: no reuse of an uncertain assignment in this process
            assert!(
                matches!(reg.resolve_or_create("other"), Err(ChannelError::Closed(_))),
                "{point}"
            );
            assert!(
                matches!(
                    reg.resolve_or_create("victim"),
                    Err(ChannelError::Closed(_))
                ),
                "{point}"
            );
        }
        // restart: state determined by what is durable only
        let meta_marked = meta_text(&d) == meta::exact_content(SHARDS);
        let have_file = d.path().join(FILE).exists();
        let reg = match open(&d) {
            Ok(r) => r,
            Err(e) => {
                // Marker persisted without CHANNELS: definitive fail-closed refusal, never an invented mapping or attestation.
                assert!(
                    meta_marked && !have_file && !durable,
                    "{point}: refus inattendu {e}"
                );
                assert!(e.to_string().contains("absent"), "{point}");
                assert!(open(&d).is_err(), "{point}: refus stable");
                continue;
            }
        };
        match (reg.lookup("victim"), durable) {
            (Some(r), true) => assert_eq!(
                r,
                ChannelRef::exact(1).unwrap(),
                "{point}: identité durable conservée"
            ),
            (None, false) => {}
            other => panic!("{point}: {other:?}"),
        }
        let next = id_of(reg.resolve_or_create("fresh").unwrap());
        assert_eq!(
            next,
            if durable { 2 } else { 1 },
            "{point}: aucune réutilisation de l'id d'une identité durable, aucun trou"
        );
    }
}

#[test]
fn torn_tail_at_every_cut_keeps_evidence_and_confirmed_identities() {
    let full = encode_record(3, "third-name");
    for cut in 1..full.len() {
        let d = Dir::new();
        {
            let reg = open(&d).unwrap();
            reg.resolve_or_create("first").unwrap();
            reg.resolve_or_create("second").unwrap();
        }
        let good = chan_bytes(&d);
        let mut f = OpenOptions::new()
            .append(true)
            .open(d.path().join(FILE))
            .unwrap();
        f.write_all(&full[..cut]).unwrap();
        drop(f);
        let reg = open(&d).unwrap_or_else(|e| panic!("cut {cut}: {e}"));
        assert_eq!(reg.len(), 2, "cut {cut}");
        assert_eq!(
            chan_bytes(&d),
            good,
            "cut {cut}: queue supprimée, enregistrements confirmés intacts"
        );
        let ev: Vec<_> = fs::read_dir(d.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("CHANNELS.evidence-")
            })
            .collect();
        assert_eq!(ev.len(), 1, "cut {cut}: preuve conservée");
        assert_eq!(fs::read(ev[0].path()).unwrap().len(), good.len() + cut);
        assert_eq!(id_of(reg.resolve_or_create("third-name").unwrap()), 3);
    }
}

#[test]
fn any_single_byte_corruption_is_refused() {
    let d = Dir::new();
    {
        let reg = open(&d).unwrap();
        for n in ["alpha", "beta", "gamma"] {
            reg.resolve_or_create(n).unwrap();
        }
    }
    let good = chan_bytes(&d);
    for i in 0..good.len() {
        let mut bad = good.clone();
        bad[i] ^= 0x01;
        assert!(parse(&bad).is_err(), "octet {i} : corruption non détectée");
    }
    assert!(parse(&good).is_ok());
    assert!(parse(&good[..HEADER_LEN - 1]).is_err() && parse(&[]).is_err());
}

#[test]
fn missing_duplicate_and_reordered_records_are_refused() {
    let hdr = encode_header();
    let rec = |id, n: &str| encode_record(id, n);
    let join = |parts: &[Vec<u8>]| {
        let mut v = hdr.to_vec();
        for p in parts {
            v.extend(p);
        }
        v
    };
    assert!(parse(&join(&[rec(1, "a"), rec(2, "b")])).is_ok());
    assert!(
        parse(&join(&[rec(1, "a"), rec(3, "c")])).is_err(),
        "enregistrement 2 manquant"
    );
    assert!(parse(&join(&[rec(2, "b")])).is_err(), "id 1 manquant");
    assert!(
        parse(&join(&[rec(1, "a"), rec(2, "a")])).is_err(),
        "nom attribué deux fois"
    );
    assert!(
        parse(&join(&[rec(1, "a"), rec(1, "b")])).is_err(),
        "id dupliqué"
    );
    assert!(
        parse(&join(&[rec(1, "a\u{200D}")])).is_err(),
        "nom interdit"
    );
    assert!(parse(&join(&[rec(0, "a")])).is_err());
}

#[test]
fn missing_or_orphan_registry_is_refused_not_reconstructed() {
    // marker without file
    let d = Dir::new();
    {
        let reg = open(&d).unwrap();
        reg.resolve_or_create("a").unwrap();
    }
    fs::remove_file(d.path().join(FILE)).unwrap();
    let e = open(&d).err().expect("refus").to_string();
    assert!(e.contains("absent"), "{e}");
    // file without marker
    let d2 = Dir::new();
    {
        let reg = open(&d2).unwrap();
        reg.resolve_or_create("a").unwrap();
    }
    fs::write(d2.path().join("META"), meta::legacy_content(SHARDS)).unwrap();
    assert!(open(&d2)
        .err()
        .expect("refus")
        .to_string()
        .contains("ambigu"));
    // corrupted file: kept as is
    let d3 = Dir::new();
    {
        let reg = open(&d3).unwrap();
        reg.resolve_or_create("a").unwrap();
    }
    let mut b = chan_bytes(&d3);
    let n = b.len();
    b[n - 1] ^= 1;
    fs::write(d3.path().join(FILE), &b).unwrap();
    assert!(open(&d3).is_err());
    assert_eq!(chan_bytes(&d3), b, "aucune réparation ni suppression");
}

#[test]
fn meta_is_created_only_once_its_content_is_synchronized() {
    let d = Dir::new();
    for point in ["meta_write", "meta_sync", "meta_rename"] {
        arm(Some(point));
        assert!(lock_data_dir(d.path(), SHARDS).is_err(), "{point}");
        arm(None);
        assert!(!d.path().join("META").exists(), "{point}");
    }
    let _lock = lock_data_dir(d.path(), SHARDS).unwrap();
    assert_eq!(meta_text(&d), "format=1\nshards=2\n");
    assert!(!d.path().join(meta::TMP).exists());
}

#[test]
fn meta_marker_is_strict_idempotent_and_never_removed() {
    let d = Dir::new();
    let lock = lock_data_dir(d.path(), SHARDS).unwrap();
    assert_eq!(
        meta::read_state(d.path(), SHARDS).unwrap(),
        meta::MetaState::Legacy
    );
    meta::install_exact_marker(d.path(), SHARDS).unwrap();
    meta::install_exact_marker(d.path(), SHARDS).unwrap();
    assert_eq!(
        meta_text(&d),
        "format=1\nshards=2\nrequires=channels-exact-1\n"
    );
    assert!(!d.path().join(meta::TMP).exists());
    drop(lock);
    // the engine accepts its marker and refuses any other content (incomplete, unknown, wrong shard count)
    assert!(lock_data_dir(d.path(), SHARDS).is_ok());
    for bad in [
        "format=1\nshards=2\nrequires=channels-exact-2\n",
        "format=1\nshards=2\nrequires=\n",
        "format=1\nshards=2\nrequires=channels-exact-1",
        "format=2\nshards=2\n",
        "format=1\nshards=3\nrequires=channels-exact-1\n",
    ] {
        fs::write(d.path().join("META"), bad).unwrap();
        assert!(lock_data_dir(d.path(), SHARDS).is_err(), "{bad:?}");
        assert!(meta::read_state(d.path(), SHARDS).is_err(), "{bad:?}");
    }
}

#[test]
fn residual_meta_tmp_is_never_a_proof() {
    let d = Dir::new();
    let reg = open(&d).unwrap();
    fs::write(d.path().join(meta::TMP), "garbage").unwrap();
    assert_eq!(id_of(reg.resolve_or_create("a").unwrap()), 1);
    assert_eq!(meta_text(&d), meta::exact_content(SHARDS));
}

// ---- D85: software witness of the contract "sync of the record before publication" (independent of business state) ----

#[test]
fn d85_record_sync_runs_once_and_before_publication() {
    let d = Dir::new();
    let reg = Arc::new(open(&d).unwrap());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (r2, s2) = (reg.clone(), seen.clone());
    crate::testfault::set_sync_hook(Some(Box::new(move || {
        s2.lock().unwrap().push(r2.lookup("alpha"))
    })));
    let r = reg.resolve_or_create("alpha").unwrap();
    assert_eq!(
        crate::testfault::sync_calls(),
        1,
        "exactement une sync pour l'attribution"
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![None],
        "rien de publié au moment de la sync"
    );
    assert_eq!(reg.lookup("alpha"), Some(r.channel()));
    // an already assigned name syncs nothing
    reg.resolve_or_create("alpha").unwrap();
    assert_eq!(crate::testfault::sync_calls(), 1);
    crate::testfault::set_sync_hook(None);
}

#[test]
fn d85_blocked_sync_blocks_confirmation_and_publication() {
    let d = Dir::new();
    let reg = Arc::new(open(&d).unwrap());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (r2, done2) = (reg.clone(), done.clone());
    let t = std::thread::spawn(move || {
        crate::testfault::set_sync_hook(Some(Box::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })));
        let r = r2.resolve_or_create("beta");
        done2.store(true, Ordering::SeqCst);
        crate::testfault::set_sync_hook(None);
        r
    });
    entered_rx.recv().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(150));
    assert!(
        !done.load(Ordering::SeqCst),
        "pas de confirmation pendant la sync"
    );
    assert_eq!(
        reg.lookup("beta"),
        None,
        "pas de publication pendant la sync"
    );
    release_tx.send(()).unwrap();
    let r = t.join().unwrap().unwrap();
    assert_eq!(reg.lookup("beta"), Some(r.channel()));
}

#[test]
fn d85_failed_sync_prevents_publication_and_closes_creation() {
    let d = Dir::new();
    let reg = open(&d).unwrap();
    arm(Some("sync_fail"));
    assert!(reg.resolve_or_create("gamma").is_err());
    arm(None);
    assert_eq!(crate::testfault::sync_calls(), 1);
    assert_eq!(reg.lookup("gamma"), None);
    assert!(matches!(
        reg.resolve_or_create("gamma"),
        Err(ChannelError::Closed(_))
    ));
    assert_eq!(reg.lookup("gamma"), None);
}

fn exact(n: u32) -> ChannelRef {
    ChannelRef::exact(n).unwrap()
}

/// D189/D190: `is_published(id)` is true exactly for the prefix 1..=P of identities whose mapping is published, including after a
/// persistence error (no gap crossed, no future identity made usable, restart included).
#[test]
fn published_counter_is_a_contiguous_prefix_after_persistence_errors() {
    for point in ["rec_write", "rec_partial", "sync_fail", "after_sync"] {
        let d = Dir::new();
        // sync_fail: record written but not confirmed; it may reappear at restart (never reassigned to another name).
        let durable_after = point == "after_sync" || point == "sync_fail";
        {
            let reg = open(&d).unwrap();
            assert_eq!(id_of(reg.resolve_or_create("a").unwrap()), 1);
            arm(Some(point));
            assert!(reg.resolve_or_create("b").is_err(), "{point}");
            arm(None);
            assert!(reg.is_published(exact(1)), "{point}");
            for id in [2, 3, 100, 1 << 30] {
                assert!(
                    !reg.is_published(exact(id)),
                    "{point}: id {id} jamais publié, fût-il durable"
                );
            }
            assert!(
                !reg.is_published(ChannelRef::legacy(1)),
                "{point}: Legacy n'est jamais une identité Exact publiée"
            );
            assert!(
                matches!(reg.resolve_or_create("c"), Err(ChannelError::Closed(_))),
                "{point}: pas de création après incertitude"
            );
            assert!(
                !reg.is_published(exact(2)),
                "{point}: la création refusée ne franchit aucun trou"
            );
            assert_eq!(reg.name_of(exact(1)).as_deref(), Some("a"));
        }
        let reg = open(&d).unwrap();
        let count = if durable_after { 2 } else { 1 };
        for id in 1..=count {
            assert!(reg.is_published(exact(id)), "{point}: id {id}");
            assert!(
                reg.name_of(exact(id)).is_some(),
                "{point}: tout id publié porte un mapping"
            );
        }
        assert!(!reg.is_published(exact(count + 1)), "{point}");
    }
}

/// During a blocked sync, the identity in progress is neither published nor usable; it becomes so upon confirmation.
#[test]
fn published_counter_does_not_move_during_blocked_sync() {
    let d = Dir::new();
    let reg = Arc::new(open(&d).unwrap());
    id_of(reg.resolve_or_create("a").unwrap());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let r2 = reg.clone();
    let t = std::thread::spawn(move || {
        crate::testfault::set_sync_hook(Some(Box::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })));
        let r = r2.resolve_or_create("b");
        crate::testfault::set_sync_hook(None);
        r
    });
    entered_rx.recv().unwrap();
    assert!(reg.is_published(exact(1)));
    assert!(!reg.is_published(exact(2)), "non publiée pendant la sync");
    release_tx.send(()).unwrap();
    assert_eq!(t.join().unwrap().unwrap().channel(), exact(2));
    assert!(reg.is_published(exact(2)));
}

/// Under concurrent creations, every observer sees `is_published(id)` ⇒ readable mapping (name present), and P ends equal to the number created.
#[test]
fn published_implies_mapping_readable_under_concurrent_creation() {
    let d = Dir::new();
    let reg = Arc::new(open(&d).unwrap());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let obs: Vec<_> = (0..3)
        .map(|_| {
            let (r, s) = (reg.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut seen = 0u32;
                while !s.load(Ordering::Relaxed) {
                    for id in 1..=seen + 2 {
                        let published = r.is_published(exact(id));
                        if published {
                            assert!(
                                r.name_of(exact(id)).is_some(),
                                "id {id} publié sans mapping"
                            );
                            seen = seen.max(id);
                        } else {
                            assert!(
                                !r.is_published(exact(id + 1)) || r.is_published(exact(id)),
                                "préfixe rompu"
                            );
                            break;
                        }
                    }
                }
            })
        })
        .collect();
    let ws: Vec<_> = (0..4)
        .map(|t| {
            let r = reg.clone();
            std::thread::spawn(move || {
                for i in 0..25 {
                    r.resolve_or_create(&format!("c{t}-{i}")).unwrap();
                }
            })
        })
        .collect();
    ws.into_iter().for_each(|h| h.join().unwrap());
    stop.store(true, Ordering::Relaxed);
    obs.into_iter().for_each(|h| h.join().unwrap());
    assert!(reg.is_published(exact(100)) && !reg.is_published(exact(101)));
}
