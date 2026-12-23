//! C1b-A: `loom` model of the `DirSyncClock` proof protocol (publish after unlink, capture before sync_dir).
//! Run: `RUSTFLAGS="--cfg loom" cargo test --release -p solid-wal --test loom_dirsync`.
//! Validates only the model's synchronization properties, not filesystem durability.
#![cfg(loom)]

use loom::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use loom::sync::Arc;
use loom::thread;
use solid_wal::DirSyncClock;

/// Effect of the unlink (visible to the filesystem): written Relaxed, the only ordering comes from the clock.
struct Fs(AtomicBool);

#[test]
fn published_before_capture_is_covered_after_successful_sync() {
    loom::model(|| {
        let (clk, fs) = (
            Arc::new(DirSyncClock::new()),
            Arc::new(Fs(AtomicBool::new(false))),
        );
        let (c2, f2) = (clk.clone(), fs.clone());
        let writer = thread::spawn(move || {
            f2.0.store(true, Ordering::Relaxed); // unlink_1 done
            c2.publish(1); // publish_1, APRÈS l'unlink
        });
        let captured = clk.capture(); // read_s
        let unlink_visible_at_sync_start = fs.0.load(Ordering::Relaxed); // start of sync_dir
        clk.confirm_synced(captured);
        writer.join().unwrap();
        if clk.synced() >= 1 {
            // A covered stamp implies the unlink preceded the start of sync_dir.
            assert!(unlink_visible_at_sync_start);
        }
        assert!(clk.synced() <= clk.published());
    });
}

#[test]
fn published_after_capture_is_never_covered() {
    loom::model(|| {
        let clk = Arc::new(DirSyncClock::new());
        let c2 = clk.clone();
        let writer = thread::spawn(move || c2.publish(1));
        let captured = clk.capture();
        clk.confirm_synced(captured);
        writer.join().unwrap();
        // If the capture did not see the publication, no coverage; otherwise it is complete.
        assert_eq!(clk.synced(), captured);
        assert!(captured == 0 || captured == 1);
    });
}

#[test]
fn inverted_syncs_never_regress_synced() {
    loom::model(|| {
        let clk = Arc::new(DirSyncClock::new());
        let seen = Arc::new(AtomicU64::new(0));
        clk.publish(1);
        let (c1, c2) = (clk.clone(), clk.clone());
        // A captures 1 then publishes late; B captures 2 and finishes first.
        let a = thread::spawn(move || {
            let s = c1.capture();
            c1.confirm_synced(s);
        });
        let (c3, s3) = (clk.clone(), seen.clone());
        let b = thread::spawn(move || {
            c2.publish(2);
            let s = c2.capture();
            c2.confirm_synced(s);
            s3.store(c2.synced(), Ordering::Relaxed);
        });
        let before = c3.synced();
        a.join().unwrap();
        b.join().unwrap();
        // `synced` never regresses and is at least what B published.
        assert!(clk.synced() >= before && clk.synced() >= seen.load(Ordering::Relaxed));
        assert_eq!(clk.synced(), 2);
    });
}

/// Negative control: stamp published BEFORE the unlink. The model must reveal the dangerous ordering
/// (stamp covered while the unlink was not yet effective at the start of sync_dir).
#[test]
fn negative_control_publish_before_unlink_is_detected() {
    let r = std::panic::catch_unwind(|| {
        loom::model(|| {
            let (clk, fs) = (
                Arc::new(DirSyncClock::new()),
                Arc::new(Fs(AtomicBool::new(false))),
            );
            let (c2, f2) = (clk.clone(), fs.clone());
            let writer = thread::spawn(move || {
                c2.publish(1); // WRONG: published before the unlink
                f2.0.store(true, Ordering::Relaxed);
            });
            let captured = clk.capture();
            let visible = fs.0.load(Ordering::Relaxed);
            writer.join().unwrap();
            if captured >= 1 {
                assert!(visible, "stamp publié avant l'unlink : couverture à tort");
            }
        });
    });
    assert!(
        r.is_err(),
        "loom aurait dû trouver l'ordonnancement dangereux"
    );
}
