//! Snapshot publication off the writer thread (camp35-E): temporary file, `sync_all`, atomic `rename`, then directory
//! synchronization stamped by the WAL proof clock.
//!
//! Validation hooks (`fault-injection`: boundaries, delay) and diagnostic variants (`diag-publish`: durability NOT
//! guaranteed) are compiled only with their features; without them, each hook is an inlined no-op and no environment
//! variable is read.

use crate::writer::{self, TmpSnapshot};
use solid_wal::sync::sync_dir_stamped;
use solid_wal::{trace, DirSyncClock};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

/// Snapshot publication off the writer thread (camp35-E). The writer keeps the WAL boundary (`seq`),
/// rotation and segment removal; the worker only touches the snapshot file.
pub struct SnapshotJob {
    dir: PathBuf,
    shard_id: u16,
    pub seq: u64,
    /// Proof clock of the originating WAL (same directory): the worker's `sync_dir` can serve as proof.
    clock: Arc<DirSyncClock>,
}

impl SnapshotJob {
    /// Publication of snapshot `seq` of shard `shard_id` in `dir`, whose segments are stamped by `clock`.
    pub fn new(dir: PathBuf, shard_id: u16, seq: u64, clock: Arc<DirSyncClock>) -> Self {
        Self {
            dir,
            shard_id,
            seq,
            clock,
        }
    }

    /// Atomically writes `snap-{seq}.snap` (tmp, sync_all, rename, directory sync).
    pub fn publish(&self, state: &[u8]) -> io::Result<()> {
        let delay = snapshot_delay_ms();
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
        let span = trace::Span::start(trace::PUB_TOTAL);
        let mut lap = trace::Lap::start();
        boundary(1)?;
        let enc = writer::encode(self.shard_id, self.seq, state);
        let diag = diag_mode();
        if diag == DIAG_SKIP_ALL {
            // Logical boundaries kept: only the physical publication is omitted (diagnostic result,
            // never a durable publication; no WAL segment is removed in this mode).
            lap.lap(trace::PUB_WRITE);
            span.finish();
            return Ok(());
        }
        let tmp = TmpSnapshot::write(&self.dir, self.seq, &enc, state)?;
        lap.lap(trace::PUB_WRITE);
        boundary(2)?;
        let sev = trace::sev_start();
        if diag != DIAG_SKIP_FILE_SYNC && diag != DIAG_SKIP_SYNC {
            tmp.sync()?;
        }
        trace::sev_end(0, self.shard_id, sev);
        lap.lap(trace::PUB_SYNC);
        boundary(3)?;
        tmp.rename()?;
        lap.lap(trace::PUB_RENAME);
        boundary(4)?;
        // Boundary 9: failure of the `sync_dir` itself (name visible, directory entry not confirmed).
        boundary(9)?;
        let sev = trace::sev_start();
        if diag != DIAG_SKIP_SYNC {
            sync_dir_stamped(&self.dir, &self.clock)?;
        }
        trace::sev_end(1, self.shard_id, sev);
        lap.lap(trace::PUB_DIRSYNC);
        span.finish();
        Ok(())
    }
}

/// Tests: delay (ms) added to each snapshot write, to simulate a slow disk.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Multi-shard SIGKILL tests: stop (not abrupt termination) at the given boundary; `SNAPSHOT_HELD` signals arrival.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_HOLD_AT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Tests (camp35-E, `snapshot_begin`/`publish`/`snapshot_finish` path): boundary (1..=6) where an I/O error is injected.
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_FAIL_AT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

// Per-thread variant of `SNAPSHOT_FAIL_AT`: safe with tests run in parallel.
#[cfg(feature = "fault-injection")]
thread_local! {
    static LOCAL_FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub fn set_local_snapshot_fail_at(n: u8) {
    LOCAL_FAIL_AT.with(|c| c.set(n));
}

/// Snapshot publication boundaries: 1 before creating the .tmp, 2 after writing, 3 after sync_all,
/// 4 after rename, 5 before segment rotation, 6 after rotation and before cleanup (9 and 10: see the callers).
/// With the `fault-injection` feature, `SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT=n` abruptly terminates the
/// process (equivalent to a SIGKILL) at boundary n. Without the feature, it is a no-op: no environment
/// variable is read.
#[cfg(feature = "fault-injection")]
pub fn boundary(n: u8) -> io::Result<()> {
    use std::sync::atomic::Ordering::SeqCst;
    // SIGKILL tests: the calling thread stops at boundary `n` while `SNAPSHOT_HOLD_AT == n`.
    if SNAPSHOT_HOLD_AT.load(SeqCst) == n {
        SNAPSHOT_HELD.store(true, SeqCst);
        while SNAPSHOT_HOLD_AT.load(SeqCst) == n {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    static CRASH: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
    let crash = *CRASH.get_or_init(|| {
        std::env::var("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    });
    if crash == n {
        std::process::abort();
    }
    if LOCAL_FAIL_AT.with(|c| c.get()) == n
        || SNAPSHOT_FAIL_AT.load(std::sync::atomic::Ordering::SeqCst) == n
    {
        return Err(io::Error::other(format!(
            "injected snapshot failure at boundary {n}"
        )));
    }
    Ok(())
}

/// Snapshot publication boundary (validation hook): no-op without the `fault-injection` feature.
#[cfg(not(feature = "fault-injection"))]
#[inline(always)]
pub fn boundary(_n: u8) -> io::Result<()> {
    Ok(())
}

/// Snapshot delay (ms) imposed by `SOLID_ENGINE_TEST_SNAPSHOT_DELAY_MS` (`fault-injection` feature).
#[cfg(feature = "fault-injection")]
fn env_snapshot_delay_ms() -> u64 {
    static ENV_DELAY: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *ENV_DELAY.get_or_init(|| {
        std::env::var("SOLID_ENGINE_TEST_SNAPSHOT_DELAY_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    })
}

/// Effective snapshot delay: maximum of `SNAPSHOT_DELAY_MS` and the test environment variable.
#[cfg(feature = "fault-injection")]
pub fn snapshot_delay_ms() -> u64 {
    SNAPSHOT_DELAY_MS
        .load(std::sync::atomic::Ordering::Relaxed)
        .max(env_snapshot_delay_ms())
}

/// Snapshot delay (validation hook): always 0 without the `fault-injection` feature.
#[cfg(not(feature = "fault-injection"))]
#[inline(always)]
pub fn snapshot_delay_ms() -> u64 {
    0
}

/// Diagnostic snapshot publication modes (feature `diag-publish`, never in production).
#[cfg(feature = "diag-publish")]
pub const DIAG_NO_CLEANUP: u8 = 1; // normal publication, no WAL segment removal
pub const DIAG_SKIP_FILE_SYNC: u8 = 2; // without `sync_all` of the .tmp
pub const DIAG_SKIP_SYNC: u8 = 3; // without `sync_all` nor `sync_dir`
pub const DIAG_SKIP_ALL: u8 = 4; // no physical write (header and CRC computed)

#[cfg(feature = "diag-publish")]
mod diagpub {
    use std::cell::Cell;
    thread_local! {
        static OVERRIDE: Cell<Option<u8>> = const { Cell::new(None) };
        static CAP: Cell<Option<u64>> = const { Cell::new(None) };
    }
    pub fn set_thread_mode(m: Option<u8>, cap: Option<u64>) {
        OVERRIDE.with(|c| c.set(m));
        CAP.with(|c| c.set(cap));
    }
    pub fn mode() -> u8 {
        if let Some(m) = OVERRIDE.with(|c| c.get()) {
            return m;
        }
        static M: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
        *M.get_or_init(
            || match std::env::var("SOLID_ENGINE_DIAG_PUBLISH").as_deref() {
                Ok("no_cleanup") => super::DIAG_NO_CLEANUP,
                Ok("skip_file_sync") => super::DIAG_SKIP_FILE_SYNC,
                Ok("skip_sync") => super::DIAG_SKIP_SYNC,
                Ok("skip_all") => super::DIAG_SKIP_ALL,
                _ => 0,
            },
        )
    }
    pub fn wal_cap_bytes() -> u64 {
        if let Some(c) = CAP.with(|c| c.get()) {
            return c;
        }
        std::env::var("SOLID_ENGINE_DIAG_WAL_CAP_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(512 << 20)
    }
}

/// Tests: diagnostic mode and WAL cap of the current thread (`None`: environment).
#[cfg(feature = "diag-publish")]
#[doc(hidden)]
pub use diagpub::set_thread_mode;

/// WAL volume cap of a diagnostic run (`SOLID_ENGINE_DIAG_WAL_CAP_BYTES`, default 512 MiB): WAL segments are never
/// removed in diagnostic mode, the shard stops beyond it.
#[cfg(feature = "diag-publish")]
pub use diagpub::wal_cap_bytes;

/// Current diagnostic publication mode (`SOLID_ENGINE_DIAG_PUBLISH`), 0 = normal publication.
#[cfg(feature = "diag-publish")]
pub fn diag_mode() -> u8 {
    diagpub::mode()
}

/// Diagnostic publication mode: always 0 (normal publication) without the `diag-publish` feature.
#[cfg(not(feature = "diag-publish"))]
#[inline(always)]
pub fn diag_mode() -> u8 {
    0
}
