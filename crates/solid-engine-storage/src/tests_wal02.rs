//! AN-C-WAL-02: publication of WAL segments (exclusive creation of the temporary file, `hard_link` without overwrite).
//! `W2_REPS=<n>` repeats each scenario n times (default 1). The "abort" scenarios relaunch this test binary
//! (`current_exe`) with a crash boundary: a SIGABRT shutdown proves the boundary was reached.
use super::*;
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_wal::segment::{
    create as create_segment, ident_of, init_name as segment_init_name, list_numbered as list,
    name as segment_name, nlink_of, MAGIC as SEGMENT_MAGIC,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

fn reps() -> usize {
    std::env::var("W2_REPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

struct Tmp(PathBuf);

impl Tmp {
    fn new(tag: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "se-w2-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: id.to_le_bytes().to_vec(),
    }
}

/// Three durable jobs in the first segment; returns the first sequence of the next segment.
fn seed(dir: &Path) -> u64 {
    let (mut shard, mut wal) = recover_shard(dir, 0, cfg()).unwrap();
    for id in 1..=3u128 {
        shard.push(req(id), now_ms()).unwrap();
        wal.append(&shard.take_log()).unwrap();
        wal.sync().unwrap();
    }
    wal.last_seq() + 1
}

fn ready_after_recovery(dir: &Path) -> u128 {
    let (mut shard, _wal) = recover_shard(dir, 0, cfg()).unwrap();
    shard.stats(Some(1), now_ms()).ready as u128
}

fn copy_dir(from: &Path) -> Tmp {
    let t = Tmp::new("copy");
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        fs::copy(e.path(), t.0.join(e.file_name())).unwrap();
    }
    t
}

struct St {
    tmp: Option<Vec<u8>>,
    fin: Option<Vec<u8>>,
    same_inode: bool,
    nlink: u64,
}

fn state(dir: &Path, first: u64) -> St {
    let (t, f) = (
        dir.join(segment_init_name(first)),
        dir.join(segment_name(first)),
    );
    let md = |p: &Path| fs::symlink_metadata(p).ok();
    let (mt, mf) = (md(&t), md(&f));
    St {
        tmp: fs::read(&t).ok(),
        fin: fs::read(&f).ok(),
        same_inode: matches!((&mt, &mf), (Some(a), Some(b)) if ident_of(a) == ident_of(b)),
        nlink: mt.as_ref().or(mf.as_ref()).map(nlink_of).unwrap_or(0),
    }
}

/// Expected disk state after an interruption (injected error or abort) at boundary `n`.
#[cfg(feature = "snapshot-fault-injection")]
fn check_state(dir: &Path, first: u64, n: u8, ctx: &str) {
    let s = state(dir, first);
    let (t, f): (Option<usize>, Option<usize>) = match n {
        5 => (None, None),
        6 => (Some(0), None),
        7 | 11 => (Some(8), None),
        12 => (Some(8), Some(8)),
        8 | 13 => (None, Some(8)),
        _ => unreachable!(),
    };
    assert_eq!(s.tmp.as_ref().map(|b| b.len()), t, "{ctx}: temporaire");
    assert_eq!(
        s.fin.as_ref().map(|b| b.len()),
        f,
        "{ctx}: segment définitif"
    );
    if let Some(b) = &s.fin {
        assert_eq!(
            &b[..],
            &SEGMENT_MAGIC[..],
            "{ctx}: jamais de définitif à en-tête incomplet"
        );
    }
    if n == 12 {
        assert!(
            s.same_inode && s.nlink == 2,
            "{ctx}: jumeau = même inode, 2 liens"
        );
    }
}

/// Recovery succeeds, keeps the 3 durable jobs and the temporary files, accepts a write, replays exactly.
fn assert_recovers(dir: &Path, first: u64, ctx: &str) {
    let before = state(dir, first);
    assert_eq!(ready_after_recovery(dir), 3, "{ctx}: jobs durables");
    let (mut shard, mut wal) = recover_shard(dir, 0, cfg()).unwrap();
    shard.push(req(100), now_ms()).unwrap();
    wal.append(&shard.take_log()).unwrap();
    wal.sync().unwrap();
    drop((shard, wal));
    assert_eq!(
        ready_after_recovery(dir),
        4,
        "{ctx}: écriture après récupération"
    );
    let after = state(dir, first);
    assert_eq!(
        before.tmp.is_some(),
        after.tmp.is_some(),
        "{ctx}: la récupération ne supprime pas le temporaire"
    );
    if !before.same_inode {
        assert_eq!(
            before.tmp, after.tmp,
            "{ctx}: la récupération ne touche pas au temporaire"
        );
    } else {
        assert_eq!(after.nlink, 2, "{ctx}: jumeau conservé (même inode)");
    }
    for (_, p) in list(dir, "wal-", ".log").unwrap() {
        assert!(
            fs::metadata(p).unwrap().len() >= 8,
            "{ctx}: aucun segment définitif incomplet"
        );
    }
}

#[test]
fn wal02_create_publishes_complete_header_without_twin() {
    for _ in 0..reps() {
        let t = Tmp::new("ok");
        let first = seed(&t.0);
        drop(create_segment(&t.0, first, None).unwrap());
        let s = state(&t.0, first);
        assert_eq!(s.fin.as_deref(), Some(&SEGMENT_MAGIC[..]));
        assert!(s.tmp.is_none());
        assert_eq!(s.nlink, 1);
        assert_recovers(&t.0, first, "publication nominale");
    }
}

#[test]
fn wal02_collision_never_overwrites_existing_segment() {
    for content in [
        &b"SEWAL\0\0\x01payload-a-conserver"[..],
        &SEGMENT_MAGIC[..],
        &b""[..],
        &b"SEW"[..],
    ] {
        let t = Tmp::new("coll");
        let first = seed(&t.0);
        let fin = t.0.join(segment_name(first));
        fs::write(&fin, content).unwrap();
        let ino = ident_of(&fs::metadata(&fin).unwrap());
        let e = create_segment(&t.0, first, None).expect_err("collision refusée");
        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(
            fs::read(&fin).unwrap(),
            content,
            "octets du segment existant conservés"
        );
        assert_eq!(
            ident_of(&fs::metadata(&fin).unwrap()),
            ino,
            "identité conservée"
        );
        assert!(
            !t.0.join(segment_init_name(first)).exists(),
            "temporaire de cet appel supprimé (EEXIST = aucun effet)"
        );
    }
}

#[test]
fn wal02_residual_prefix_temp_is_not_a_segment_not_purged_and_reclaimed_by_same_generation() {
    for prefix_len in 0..=8usize {
        let t = Tmp::new("resid");
        let first = seed(&t.0);
        let tmp = t.0.join(segment_init_name(first));
        fs::write(&tmp, &SEGMENT_MAGIC[..prefix_len]).unwrap();
        assert_recovers(&t.0, first, "résiduel préfixe");
        assert!(tmp.exists(), "la récupération conserve le temporaire");
        drop(create_segment(&t.0, first, None).unwrap());
        let s = state(&t.0, first);
        assert!(s.tmp.is_none());
        assert_eq!(s.fin.as_deref(), Some(&SEGMENT_MAGIC[..]));
    }
}

#[test]
fn wal02_init_suffix_is_excluded_from_every_discovery_path() {
    let t = Tmp::new("disc");
    let first = seed(&t.0);
    fs::write(t.0.join(segment_init_name(first)), SEGMENT_MAGIC).unwrap();
    fs::write(t.0.join(segment_init_name(first + 50)), b"xx").unwrap();
    assert_eq!(list(&t.0, "wal-", ".log").unwrap().len(), 1, "list()");
    let (_s, wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(
        wal.segment_facts().unwrap().len(),
        1,
        "segment_facts (crédits)"
    );
    drop(wal);
    assert!(
        t.0.join(segment_init_name(first)).exists()
            && t.0.join(segment_init_name(first + 50)).exists(),
        "purge .tmp"
    );
}

#[test]
fn wal02_unproven_temps_are_kept_and_creation_refused() {
    let cases: [(&str, Vec<u8>); 3] = [
        ("long", b"SEWAL\0\0\x01x".to_vec()),
        ("foreign", b"not-a-header".to_vec()),
        ("wrong-prefix", b"SEWAX".to_vec()),
    ];
    for (tag, bytes) in cases {
        let t = Tmp::new("unp");
        let first = seed(&t.0);
        let tmp = t.0.join(segment_init_name(first));
        fs::write(&tmp, &bytes).unwrap();
        let e = create_segment(&t.0, first, None)
            .err()
            .unwrap_or_else(|| panic!("{tag}: refus attendu"));
        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists, "{tag}");
        assert_eq!(fs::read(&tmp).unwrap(), bytes, "{tag}: conservé");
        assert!(!t.0.join(segment_name(first)).exists(), "{tag}");
    }
}

#[test]
fn wal02_temp_with_definitive_segment_or_second_link_or_symlink_is_kept() {
    // (a) existing final segment + prefix temporary file: ambiguity
    let t = Tmp::new("amb");
    let first = seed(&t.0);
    fs::write(t.0.join(segment_init_name(first)), b"SEW").unwrap();
    fs::write(t.0.join(segment_name(first)), SEGMENT_MAGIC).unwrap();
    assert!(create_segment(&t.0, first, None).is_err());
    assert_eq!(
        fs::read(t.0.join(segment_init_name(first))).unwrap(),
        b"SEW"
    );
    assert_eq!(
        fs::read(t.0.join(segment_name(first))).unwrap(),
        SEGMENT_MAGIC
    );
    // (b) foreign physical alias (nlink = 2) without a final segment
    let t = Tmp::new("alias");
    let first = seed(&t.0);
    let tmp = t.0.join(segment_init_name(first));
    fs::write(&tmp, b"SEW").unwrap();
    fs::hard_link(&tmp, t.0.join("foreign-alias")).unwrap();
    assert!(create_segment(&t.0, first, None).is_err());
    assert_eq!(fs::read(&tmp).unwrap(), b"SEW");
    // (c) lien symbolique
    #[cfg(unix)]
    {
        let t = Tmp::new("sym");
        let first = seed(&t.0);
        let target = t.0.join("target-file");
        fs::write(&target, b"SEW").unwrap();
        std::os::unix::fs::symlink(&target, t.0.join(segment_init_name(first))).unwrap();
        assert!(create_segment(&t.0, first, None).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"SEW", "cible du lien intacte");
        assert!(fs::symlink_metadata(t.0.join(segment_init_name(first)))
            .unwrap()
            .file_type()
            .is_symlink());
    }
}

#[test]
fn wal02_twin_of_published_segment_is_conserved_by_recovery() {
    let t = Tmp::new("twin");
    let first = seed(&t.0);
    let (tmp, fin) = (
        t.0.join(segment_init_name(first)),
        t.0.join(segment_name(first)),
    );
    fs::write(&tmp, SEGMENT_MAGIC).unwrap();
    fs::hard_link(&tmp, &fin).unwrap();
    let before = ident_of(&fs::metadata(&fin).unwrap());
    assert_recovers(&t.0, first, "jumeau");
    assert!(
        tmp.exists(),
        "jumeau conservé (nettoyage non démontrable en récupération)"
    );
    assert_eq!(ident_of(&fs::metadata(&fin).unwrap()), before);
    // credits count only the final name
    let (_s, wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert_eq!(wal.segment_facts().unwrap().len(), 2);
}

/// The second name is kept as long as the segment exists, and disappears with it; a file that is not a twin is kept.
#[test]
fn wal02_twin_disappears_with_its_covered_segment() {
    let t = Tmp::new("twin-purge");
    seed(&t.0);
    let (twin, fin) = (t.0.join(segment_init_name(1)), t.0.join(segment_name(1)));
    fs::hard_link(&fin, &twin).unwrap();
    let other = t.0.join(segment_init_name(2));
    fs::write(&other, b"SEW").unwrap();
    let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
    assert!(twin.exists(), "kept by recovery");
    shard.push(req(100), now_ms()).unwrap();
    wal.append(&shard.take_log()).unwrap();
    wal.snapshot(&shard.encode_snapshot()).unwrap();
    assert!(!fin.exists(), "covered segment removed");
    assert!(!twin.exists(), "its second name too");
    assert!(other.exists());
}

#[test]
fn wal02_invalid_definitive_segment_is_still_refused_untouched() {
    for keep in [0usize, 3, 7] {
        let t = Tmp::new("qc10");
        let first = seed(&t.0);
        let fin = t.0.join(segment_name(first));
        fs::write(&fin, &SEGMENT_MAGIC[..keep]).unwrap();
        fs::write(t.0.join(segment_init_name(first)), SEGMENT_MAGIC).unwrap();
        let c = copy_dir(&t.0);
        let r = recover_shard(&t.0, 0, cfg());
        assert!(
            matches!(r, Err(StorageError::Corrupt(_))),
            "keep={keep}: Q-C10"
        );
        for e in fs::read_dir(&c.0).unwrap() {
            let name = e.unwrap().file_name();
            assert_eq!(
                fs::read(c.0.join(&name)).unwrap(),
                fs::read(t.0.join(&name)).unwrap(),
                "{name:?}: octets inchangés"
            );
        }
    }
}

#[test]
fn wal02_partial_header_temp_states_recover_and_are_reclaimed() {
    for _ in 0..reps() {
        for len in 1..=7usize {
            let t = Tmp::new("part");
            let first = seed(&t.0);
            fs::write(t.0.join(segment_init_name(first)), &SEGMENT_MAGIC[..len]).unwrap();
            assert_recovers(&t.0, first, &format!("en-tête partiel {len}"));
        }
    }
}

#[cfg(feature = "snapshot-fault-injection")]
mod fi {
    use super::*;
    use solid_wal::fault::{
        set_rotation_fail_at, set_rotation_fail_errno, take_create_trace, DIR_SYNC_FAIL_LOCAL,
    };
    use std::process::Command;

    #[test]
    fn create_segment_operation_order_is_exact() {
        let t = Tmp::new("order");
        let first = seed(&t.0);
        let _ = take_create_trace();
        drop(create_segment(&t.0, first, None).unwrap());
        assert_eq!(
            take_create_trace(),
            [
                "create_tmp",
                "write_header",
                "sync_file",
                "link",
                "unlink",
                "sync_dir",
                "ok"
            ]
        );
    }

    #[test]
    fn rotation_performs_exactly_three_sync_calls_one_link_one_unlink() {
        let t = Tmp::new("rot3");
        let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
        wal.set_rotation(300, 600);
        let mut rotations = 0;
        for id in 1..=60u128 {
            let _ = take_create_trace();
            shard.push(req(id), now_ms()).unwrap();
            wal.append(&shard.take_log()).unwrap();
            wal.sync().unwrap();
            let tr = take_create_trace();
            if !tr.is_empty() {
                rotations += 1;
                assert_eq!(
                    tr,
                    [
                        "sync_prev",
                        "create_tmp",
                        "write_header",
                        "sync_file",
                        "link",
                        "unlink",
                        "sync_dir",
                        "ok"
                    ]
                );
                assert_eq!(
                    tr.iter().filter(|o| o.starts_with("sync")).count(),
                    3,
                    "3 syncs par rotation, comme avant correction"
                );
            }
        }
        assert!(
            rotations >= 2,
            "au moins deux rotations exercées ({rotations})"
        );
        drop((shard, wal));
        assert_eq!(ready_after_recovery(&t.0), 60);
    }

    #[test]
    fn injected_errors_at_every_boundary() {
        let cases: [(u8, i32); 12] = [
            (5, 0),
            (6, 28),
            (6, 5),
            (7, 28),
            (7, 5),
            (7, 0),
            (11, 5),
            (11, 0),
            (12, 0),
            (12, 5),
            (8, 0),
            (13, 0),
        ];
        for rep in 0..reps() {
            for (n, errno) in cases {
                let ctx = format!("rep {rep} frontière {n} errno {errno}");
                let t = Tmp::new("inj");
                let first = seed(&t.0);
                set_rotation_fail_at(n);
                set_rotation_fail_errno(errno);
                let r = create_segment(&t.0, first, None);
                set_rotation_fail_at(0);
                set_rotation_fail_errno(0);
                let e = r.err().unwrap_or_else(|| panic!("{ctx}: erreur attendue"));
                if errno != 0 {
                    assert_eq!(e.raw_os_error(), Some(errno), "{ctx}");
                }
                check_state(&t.0, first, n, &ctx);
                assert_recovers(&copy_dir(&t.0).0, first, &ctx);
                let fin_before = state(&t.0, first);
                let retry = create_segment(&t.0, first, None);
                match n {
                    5 | 6 | 7 | 11 => {
                        drop(retry.unwrap_or_else(|e| panic!("{ctx}: retry {e}")));
                        let s = state(&t.0, first);
                        assert!(
                            s.tmp.is_none() && s.fin.as_deref() == Some(&SEGMENT_MAGIC[..]),
                            "{ctx}: retry"
                        );
                    }
                    _ => {
                        let e = retry
                            .err()
                            .unwrap_or_else(|| panic!("{ctx}: retry refusé attendu"));
                        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists, "{ctx}");
                        let s = state(&t.0, first);
                        assert_eq!(s.fin, fin_before.fin, "{ctx}: définitif inchangé");
                        if n == 12 {
                            assert!(s.tmp.is_some() && s.same_inode, "{ctx}: jumeau préservé");
                        } else {
                            assert!(s.tmp.is_none(), "{ctx}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn dir_sync_failure_keeps_published_segment_and_refuses_retry() {
        for _ in 0..reps() {
            let t = Tmp::new("dsf");
            let (mut shard, mut wal) = recover_shard(&t.0, 0, cfg()).unwrap();
            wal.set_rotation(300, 600);
            let mut acked = 0u128;
            DIR_SYNC_FAIL_LOCAL.with(|c| c.set(true));
            let mut failed = false;
            for id in 1..=80u128 {
                shard.push(req(id), now_ms()).unwrap();
                if wal.append(&shard.take_log()).is_err() {
                    failed = true;
                    break;
                }
                wal.sync().unwrap();
                acked = id;
            }
            DIR_SYNC_FAIL_LOCAL.with(|c| c.set(false));
            assert!(failed, "sync_dir injecté doit faire échouer la rotation");
            drop((shard, wal));
            let finals = list(&t.0, "wal-", ".log").unwrap();
            assert_eq!(
                finals.len(),
                2,
                "segment publié non attesté conservé : {finals:?}"
            );
            assert!(
                fs::read_dir(&t.0).unwrap().all(|e| !e
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".init")),
                "aucun temporaire"
            );
            assert_eq!(fs::read(&finals[1].1).unwrap(), SEGMENT_MAGIC);
            assert_eq!(
                ready_after_recovery(&t.0),
                acked,
                "seuls les lots acquittés"
            );
        }
    }

    fn child_status(test: &str, envs: &[(&str, String)]) -> std::process::ExitStatus {
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", test, "--test-threads=1", "--nocapture"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        cmd.status().unwrap()
    }

    #[cfg(unix)]
    fn aborted(st: &std::process::ExitStatus) -> bool {
        use std::os::unix::process::ExitStatusExt;
        st.signal() == Some(6)
    }
    #[cfg(not(unix))]
    fn aborted(st: &std::process::ExitStatus) -> bool {
        !st.success()
    }

    #[test]
    fn wal02_child_create() {
        let (Ok(dir), Ok(first)) = (
            std::env::var("W2_CHILD_DIR"),
            std::env::var("W2_CHILD_FIRST"),
        ) else {
            return;
        };
        drop(create_segment(
            Path::new(&dir),
            first.parse().unwrap(),
            None,
        ));
    }

    #[test]
    fn wal02_child_recover() {
        let Ok(dir) = std::env::var("W2_CHILD_RDIR") else {
            return;
        };
        drop(recover_shard(Path::new(&dir), 0, cfg()));
    }

    #[test]
    fn wal02_child_first_write() {
        let (Ok(dir), Ok(ack)) = (
            std::env::var("W2_CHILD_WDIR"),
            std::env::var("W2_CHILD_ACK"),
        ) else {
            return;
        };
        let (mut shard, mut wal) = recover_shard(Path::new(&dir), 0, cfg()).unwrap();
        wal.set_rotation(300, 600);
        for id in 1..=200u128 {
            shard.push(req(id), now_ms()).unwrap();
            wal.append(&shard.take_log()).unwrap();
            wal.sync().unwrap();
            if list(Path::new(&dir), "wal-", ".log").unwrap().len() > 1 {
                fs::write(&ack, id.to_string()).unwrap();
                std::process::abort();
            }
        }
    }

    #[test]
    fn process_abort_at_every_boundary() {
        for rep in 0..reps() {
            for n in [5u8, 6, 7, 11, 12, 8, 13] {
                let ctx = format!("rep {rep} abort frontière {n}");
                let t = Tmp::new("abort");
                let first = seed(&t.0);
                let st = child_status(
                    "tests_wal02::fi::wal02_child_create",
                    &[
                        ("W2_CHILD_DIR", t.0.display().to_string()),
                        ("W2_CHILD_FIRST", first.to_string()),
                        ("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT", n.to_string()),
                    ],
                );
                assert!(aborted(&st), "{ctx}: frontière non atteinte ({st:?})");
                check_state(&t.0, first, n, &ctx);
                assert_recovers(&t.0, first, &ctx);
            }
        }
    }

    #[test]
    fn second_interruption_during_recovery_converges() {
        for rep in 0..reps() {
            for (n1, n2) in [(11u8, 7u8), (7, 11), (6, 12), (11, 12)] {
                let ctx =
                    format!("rep {rep} interruption {n1} puis récupération interrompue à {n2}");
                let t = Tmp::new("rec2");
                for (i, n) in [n1, n2].into_iter().enumerate() {
                    let st = child_status(
                        "tests_wal02::fi::wal02_child_recover",
                        &[
                            ("W2_CHILD_RDIR", t.0.display().to_string()),
                            ("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT", n.to_string()),
                        ],
                    );
                    assert!(aborted(&st), "{ctx}: interruption {} non atteinte", i + 1);
                }
                let (mut shard, _wal) = recover_shard(&t.0, 0, cfg()).expect(&ctx);
                assert_eq!(shard.stats(Some(1), now_ms()).ready, 0, "{ctx}");
                for (_, p) in list(&t.0, "wal-", ".log").unwrap() {
                    assert_eq!(
                        fs::read(p).unwrap(),
                        SEGMENT_MAGIC,
                        "{ctx}: en-tête complet"
                    );
                }
            }
        }
    }

    #[test]
    fn first_wal_write_after_publication_survives_abort() {
        for rep in 0..reps() {
            let t = Tmp::new("fw");
            let ack = t.0.join("ack.txt");
            let st = child_status(
                "tests_wal02::fi::wal02_child_first_write",
                &[
                    ("W2_CHILD_WDIR", t.0.display().to_string()),
                    ("W2_CHILD_ACK", ack.display().to_string()),
                ],
            );
            assert!(aborted(&st), "rep {rep}: abort attendu ({st:?})");
            let acked: u128 = fs::read_to_string(&ack).unwrap().trim().parse().unwrap();
            fs::remove_file(&ack).unwrap();
            assert_eq!(
                ready_after_recovery(&t.0),
                acked,
                "rep {rep}: tous les lots acquittés"
            );
        }
    }
}
