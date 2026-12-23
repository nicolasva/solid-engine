//! C1b-A: durability proof clock for segment deletions (`DirSyncClock`).
//!
//! Contract: an unlink with stamp `k` is covered by a successful `sync_dir` only if
//! `unlink_k ≺ publish(k) ≺ capture() >= k ≺ start of sync_dir`. The sole publisher is the owner of `&mut Wal`
//! (unlinks are serialized: numeric order is effective order). `publish` is a `store(Release)` done AFTER the
//! unlink succeeds; `capture` is a `load(Acquire)` done BEFORE `sync_dir`; `confirm_synced` only publishes the
//! value captured before its own `sync_dir` (never a re-read), via `fetch_max` (monotonic, insensitive to
//! the inversion of two syncs). The model is verified by `loom` (`--cfg loom`, tests/loom_dirsync.rs).

#[cfg(loom)]
use loom::sync::atomic::{AtomicU64, Ordering};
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
        Self { published: AtomicU64::new(0), synced: AtomicU64::new(0) }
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
