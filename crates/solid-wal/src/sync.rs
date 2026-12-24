//! Synchronization: `fsync` of the active segment, directory synchronization and its proof clock.
//!
//! C1b-A: durability proof clock for segment deletions (`DirSyncClock`).
//! Contract: an unlink with stamp `k` is covered by a successful `sync_dir` only if
//! `unlink_k ≺ publish(k) ≺ capture() >= k ≺ start of sync_dir`. The sole publisher is the owner of `&mut Writer`
//! (unlinks are serialized: numeric order is effective order). `publish` is a `store(Release)` done AFTER the
//! unlink succeeds; `capture` is a `load(Acquire)` done BEFORE `sync_dir`; `confirm_synced` only publishes the
//! value captured before its own `sync_dir` (never a re-read), via `fetch_max` (monotonic, insensitive to
//! the inversion of two syncs). The model is verified by `loom` (`--cfg loom`, tests/loom_dirsync.rs).

use crate::fault;
#[cfg(feature = "levelc-fault")]
use crate::fault::levelc;
use crate::trace;
use crate::writer::Writer;
#[cfg(loom)]
use loom::sync::atomic::{AtomicU64, Ordering};
use std::fs::File;
use std::io;
use std::path::Path;
#[cfg(not(loom))]
use std::sync::atomic::{AtomicU64, Ordering};

pub struct DirSyncClock {
    published: AtomicU64,
    synced: AtomicU64,
}

impl Default for DirSyncClock {
    fn default() -> Self {
        Self::new()
    }
}

impl DirSyncClock {
    pub fn new() -> Self {
        Self {
            published: AtomicU64::new(0),
            synced: AtomicU64::new(0),
        }
    }

    /// To be called only after the unlink of rank `stamp` succeeded, by the sole owner of unlinks.
    pub fn publish(&self, stamp: u64) {
        self.published.store(stamp, Ordering::Release);
    }

    /// To be called before starting `sync_dir`.
    pub fn capture(&self) -> u64 {
        self.published.load(Ordering::Acquire)
    }

    /// To be called only after a successful `sync_dir`, with the `capture` value taken before it.
    pub fn confirm_synced(&self, captured: u64) {
        self.synced.fetch_max(captured, Ordering::Release);
    }

    /// Largest stamp whose coverage a successful `sync_dir` has proven.
    pub fn synced(&self) -> u64 {
        self.synced.load(Ordering::Acquire)
    }

    /// Last published stamp (diagnostic; `synced() <= published()`).
    pub fn published(&self) -> u64 {
        self.published.load(Ordering::Acquire)
    }
}

/// Makes the entries of `dir` durable.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// `sync_dir` that proves coverage of the already published unlinks: capture BEFORE, publication AFTER success.
pub fn sync_dir_stamped(dir: &Path, clock: &DirSyncClock) -> io::Result<()> {
    let captured = clock.capture();
    #[cfg(feature = "fs-fault-injection")]
    if fault::DIR_SYNC_FAIL.load(std::sync::atomic::Ordering::SeqCst)
        || fault::DIR_SYNC_FAIL_LOCAL.with(|c| c.get())
    {
        return Err(io::Error::other("injected sync_dir failure"));
    }
    sync_dir(dir)?;
    clock.confirm_synced(captured);
    Ok(())
}

impl Writer {
    /// True if records were written since the last successful `sync`.
    pub fn has_unsynced(&self) -> bool {
        self.unsynced
    }

    /// `sync_data` of the active segment, only if records were written since the previous one.
    pub fn sync(&mut self) -> io::Result<()> {
        fault::hold_sync(self.shard_id);
        fault::injected()?;
        #[cfg(feature = "levelc-fault")]
        let upto = self.next_seq - 1;
        #[cfg(feature = "levelc-fault")]
        if self.unsynced {
            let hit = levelc::hit(self.shard_id, levelc::Op::Sync);
            levelc::record(self.shard_id, levelc::Ev::SyncCall { upto });
            if let Some((kind, phase)) = hit {
                levelc::record(
                    self.shard_id,
                    levelc::Ev::Fault {
                        op: levelc::Op::Sync,
                        kind,
                        phase,
                    },
                );
                if phase == levelc::Phase::AfterFull {
                    let _ = self.file.sync_data();
                }
                levelc::record(
                    self.shard_id,
                    levelc::Ev::SyncRet {
                        upto,
                        performed: phase == levelc::Phase::AfterFull,
                        ok: false,
                    },
                );
                return Err(levelc::error(kind));
            }
            let r = self.file.sync_data();
            levelc::record(
                self.shard_id,
                levelc::Ev::SyncRet {
                    upto,
                    performed: true,
                    ok: r.is_ok(),
                },
            );
            r?;
            self.unsynced = false;
            return Ok(());
        }
        if self.unsynced {
            let sev = trace::sev_start();
            self.file.sync_data()?;
            trace::sev_end(2, self.shard_id, sev);
            self.unsynced = false;
        }
        Ok(())
    }

    /// C1b-B: explicit `sync_dir` on the segments directory, only if unlinks remain that are not covered by
    /// a proof (`published > synced`). Capture BEFORE, publication of the captured stamp AFTER success. `Ok(false)`: no I/O.
    pub fn sync_dir_barrier(&self) -> io::Result<bool> {
        if self.clock.published() <= self.clock.synced() {
            return Ok(false);
        }
        #[cfg(feature = "fs-fault-injection")]
        if fault::EXPLICIT_BARRIER_FAIL
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |n| n.checked_sub(1),
            )
            .is_ok()
        {
            return Err(io::Error::other("injected explicit barrier failure"));
        }
        sync_dir_stamped(&self.dir, &self.clock)?;
        Ok(true)
    }
}
