//! C2-T20-C1P: `Wal::rotations()` (additive getter): the counters match the segments actually created,
//! by origin (append / snapshot_finish), and do not move on an append error.
//! `cargo test --release -p solid-engine-server --test c2_t20c1p_wal_rotations -- --nocapture --test-threads=1`
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_server::wal_observer::files;
use solid_engine_storage::{recover_shard_at, INJECT_IO_ERROR};
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;

fn wal_names(dir: &std::path::Path) -> HashSet<String> {
    files(dir)
        .into_keys()
        .filter(|n| n.starts_with("wal-"))
        .collect()
}

#[test]
fn rotations_match_created_segments_by_origin() {
    let root = std::env::temp_dir().join(format!("se-t20c1p-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let mut cfg = Config::default();
    cfg.jobs.retry.jitter = 0.0;
    let (mut sh, mut wal) = recover_shard_at(&root, 0, Arc::new(cfg), 1_000_000).unwrap();
    wal.set_rotation(1_200, 1_200);
    let dir = root.clone();
    let start = wal_names(&dir);
    let r0 = wal.rotations();
    assert_eq!(
        (r0.append, r0.snapshot),
        (0, 0),
        "la création initiale n'est pas une rotation"
    );

    let mut per_call_delta = 0;
    for i in 1..=60u128 {
        sh.push(
            PushRequest {
                job_id: i,
                channel_id: 1,
                priority: 0,
                max_attempts: 0,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1; 32],
            },
            1_000_000,
        )
        .unwrap();
        let (names_before, r_before) = (wal_names(&dir), wal.rotations());
        wal.append(&sh.take_log()).unwrap();
        let d = wal.rotations().append - r_before.append;
        let created = wal_names(&dir).difference(&names_before).count() as u64;
        assert_eq!(
            d, created,
            "append {i} : delta de compteur = segments créés par cet append"
        );
        assert!(d <= 1, "au plus une rotation par append (T19 Q1)");
        per_call_delta += d;
    }
    let created_total = wal_names(&dir).difference(&start).count() as u64;
    println!("rotations append {per_call_delta}, segments créés {created_total}");
    assert!(per_call_delta >= 3);
    assert_eq!(wal.rotations().append, created_total);
    assert_eq!(wal.rotations().snapshot, 0);

    // An append error (injected before any write) does not change the counters.
    sh.push(
        PushRequest {
            job_id: 100,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1; 32],
        },
        1_000_000,
    )
    .unwrap();
    let recs = sh.take_log();
    let before = (wal.rotations(), wal_names(&dir));
    INJECT_IO_ERROR.store(true, Ordering::SeqCst);
    assert!(wal.append(&recs).is_err());
    INJECT_IO_ERROR.store(false, Ordering::SeqCst);
    assert_eq!((wal.rotations(), wal_names(&dir)), before);
    wal.append(&recs).unwrap();

    // snapshot_finish: counted in `snapshot`, never in `append`.
    wal.sync().unwrap();
    wal.set_rotation(0, 0); // historical: rotation on every finalized snapshot
    let state = sh.encode_snapshot();
    let job = wal.snapshot_begin(wal.last_seq()).unwrap().unwrap();
    let seq = job.seq;
    job.publish(&state).unwrap();
    let (r_a, names_a) = (wal.rotations(), wal_names(&dir));
    wal.snapshot_finish(seq).unwrap();
    let r_b = wal.rotations();
    let created = wal_names(&dir).difference(&names_a).count() as u64;
    println!(
        "snapshot_finish : rotation snapshot +{} (segments créés {created})",
        r_b.snapshot - r_a.snapshot
    );
    assert_eq!(
        r_b.append, r_a.append,
        "snapshot_finish n'incrémente pas `append`"
    );
    assert_eq!(r_b.snapshot - r_a.snapshot, created);
    assert_eq!(created, 1, "une rotation de snapshot a bien eu lieu");
    let _ = std::fs::remove_dir_all(&root);
}
