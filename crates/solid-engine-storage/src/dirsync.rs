//! C1b-A : horloge de preuve de durabilité des suppressions de segments (`DirSyncClock`).
//!
//! Contrat : un unlink de stamp `k` est couvert par un `sync_dir` réussi seulement si
//! `unlink_k ≺ publish(k) ≺ capture() >= k ≺ début de sync_dir`. L'unique publieur est le propriétaire de `&mut Wal`
//! (unlinks sérialisés : l'ordre numérique est l'ordre effectif). `publish` est un `store(Release)` fait APRÈS le
//! succès de l'unlink ; `capture` est un `load(Acquire)` fait AVANT `sync_dir` ; `confirm_synced` ne publie que la
//! valeur capturée avant son propre `sync_dir` (jamais une relecture), en `fetch_max` (monotone, insensible à
//! l'inversion de deux synchronisations). Le modèle est vérifié par `loom` (`--cfg loom`, tests/loom_dirsync.rs).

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

    /// À appeler uniquement après le succès de l'unlink de rang `stamp`, par l'unique propriétaire des unlinks.
    pub fn publish(&self, stamp: u64) {
        self.published.store(stamp, Ordering::Release);
    }

    /// À appeler avant de démarrer `sync_dir`.
    pub fn capture(&self) -> u64 {
        self.published.load(Ordering::Acquire)
    }

    /// À appeler seulement après un `sync_dir` réussi, avec la valeur de `capture` prise avant celui-ci.
    pub fn confirm_synced(&self, captured: u64) {
        self.synced.fetch_max(captured, Ordering::Release);
    }

    /// Plus grand stamp dont un `sync_dir` réussi a prouvé la couverture.
    pub fn synced(&self) -> u64 {
        self.synced.load(Ordering::Acquire)
    }

    /// Dernier stamp publié (diagnostic ; `synced() <= published()`).
    pub fn published(&self) -> u64 {
        self.published.load(Ordering::Acquire)
    }
}
