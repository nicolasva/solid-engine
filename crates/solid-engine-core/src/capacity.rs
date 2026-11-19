//! C2-T20-C1 EXPERIMENTAL (Push-only, désactivé par défaut) : contrôle partiel de l'admission des Push.
//!
//! Ce contrôleur ne garantit PAS un plafond WAL global : Claim, Ack, Nack, Extend, tick et la recovery écrivent
//! sans réservation. `used` ne compte que les octets WAL initiaux (au démarrage) et les Push admis. Le diagnostic
//! expose la part non couverte (`uncovered`) ; aucune propriété `used >= octets WAL` n'est promise.
//!
//! Règle d'or : `used` ne décroît que lorsque le coût physique exact d'une écriture est confirmé (marge de rotation
//! non consommée). Une erreur, un message perdu ou un `Credit` abandonné ne restitue jamais rien : la marge est gelée.
//! Les octets déjà comptés ne sont jamais rendus avant C1b (suppression effective de segments).

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;

/// Octets d'en-tête d'un segment, financés par chaque réservation susceptible de provoquer une rotation.
pub const ROTATION_MARGIN: u64 = 8;
/// Octets fixes d'un record Push sur disque (36 d'en-tête et CRC + 27 de champs), hors payload.
pub const PUSH_FIXED: u64 = 63;

/// Coût réservé d'un Push : record exact + marge de rotation (Z = 0).
pub fn push_cost(payload_len: usize) -> u64 {
    PUSH_FIXED + payload_len as u64 + ROTATION_MARGIN
}

pub struct CapacityController {
    limit: u64,
    used: AtomicU64,
    initial: AtomicU64,
    frozen: AtomicU64,
    refunded: AtomicU64,
    rotation_consumed: AtomicU64,
    refused: AtomicU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Diag {
    pub limit: u64,
    pub used: u64,
    /// Octets WAL présents à l'ouverture, hors Push contrôlés.
    pub initial: u64,
    /// U_Push : capacité attribuée aux Push contrôlés (`used - initial`).
    pub u_push: u64,
    /// Marges de rotation gelées (erreur, message perdu, crédit abandonné) : jamais restituées.
    pub frozen_margin: u64,
    pub refunded_margin: u64,
    pub rotation_consumed: u64,
    pub refused: u64,
}

impl Diag {
    /// Part des octets WAL physiques non couverte par `used` (écritures non financées en mode Push-only).
    pub fn uncovered(&self, p_wal: u64) -> u64 {
        p_wal.saturating_sub(self.used)
    }
}

impl CapacityController {
    pub fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicU64::new(0),
            initial: AtomicU64::new(0),
            frozen: AtomicU64::new(0),
            refunded: AtomicU64::new(0),
            rotation_consumed: AtomicU64::new(0),
            refused: AtomicU64::new(0),
        })
    }

    /// Octets WAL déjà présents à l'ouverture d'un shard (après recovery). Peut dépasser le plafond : aucune troncature,
    /// tous les Push sont alors refusés.
    pub fn add_initial(&self, bytes: u64) {
        self.initial.fetch_add(bytes, SeqCst);
        self.used.fetch_add(bytes, SeqCst);
    }

    /// Réservation atomique (compare-and-swap) : tout ou rien. `false` = refus, aucune réservation conservée.
    pub fn try_reserve(&self, payload_len: usize) -> bool {
        let cost = push_cost(payload_len);
        let mut cur = self.used.load(SeqCst);
        loop {
            match cur.checked_add(cost) {
                Some(n) if n <= self.limit => match self.used.compare_exchange_weak(cur, n, SeqCst, SeqCst) {
                    Ok(_) => return true,
                    Err(v) => cur = v,
                },
                _ => {
                    self.refused.fetch_add(1, SeqCst);
                    return false;
                }
            }
        }
    }

    pub fn diag(&self) -> Diag {
        let (used, initial) = (self.used.load(SeqCst), self.initial.load(SeqCst));
        Diag {
            limit: self.limit,
            used,
            initial,
            u_push: used.saturating_sub(initial),
            frozen_margin: self.frozen.load(SeqCst),
            refunded_margin: self.refunded.load(SeqCst),
            rotation_consumed: self.rotation_consumed.load(SeqCst),
            refused: self.refused.load(SeqCst),
        }
    }
}

/// Crédit de `n` Push admis, rattaché au lot de records qui les contient. Non copiable, consommé par valeur :
/// `confirm` ne peut s'exécuter qu'une fois. Abandonné sans `confirm` (erreur d'écriture, envoi impossible, shard en
/// échec), il gèle ses marges : aucune restitution.
#[must_use]
pub struct Credit {
    ctl: Arc<CapacityController>,
    n: u64,
}

impl Credit {
    pub fn new(ctl: Arc<CapacityController>, n: u64) -> Option<Self> {
        (n > 0).then_some(Self { ctl, n })
    }

    pub fn tickets(&self) -> u64 {
        self.n
    }

    /// À appeler seulement quand le coût physique de l'append est établi. `rotated` : l'append de ce lot a créé un
    /// segment (au plus un). Cette rotation consomme une marge de 8 o ; les autres sont restituées.
    pub fn confirm(mut self, rotated: bool) {
        let n = std::mem::take(&mut self.n);
        let consumed = if rotated { ROTATION_MARGIN } else { 0 };
        let refund = n * ROTATION_MARGIN - consumed;
        self.ctl.used.fetch_sub(refund, SeqCst);
        self.ctl.refunded.fetch_add(refund, SeqCst);
        self.ctl.rotation_consumed.fetch_add(consumed, SeqCst);
    }

    /// Gel explicite (équivalent à l'abandon).
    pub fn freeze(self) {}
}

impl Drop for Credit {
    fn drop(&mut self) {
        if self.n > 0 {
            self.ctl.frozen.fetch_add(self.n * ROTATION_MARGIN, SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cost_matches_record_wire_len() {
        let rec = crate::record::Record::Push {
            job_id: 1,
            channel_id: 1,
            priority: 0,
            max_attempts: 1,
            created_at: 0,
            scheduled_at: 0,
            payload: vec![0; 32],
        };
        assert_eq!(rec.wire_len(), 95);
        assert_eq!(push_cost(32), rec.wire_len() + ROTATION_MARGIN);
        assert_eq!(push_cost(32), 103);
    }

    #[test]
    fn exact_cap_and_refusal_keep_nothing() {
        let c = CapacityController::new(206);
        assert!(c.try_reserve(32) && c.try_reserve(32));
        assert!(!c.try_reserve(0));
        let d = c.diag();
        assert_eq!((d.used, d.refused), (206, 1));
    }

    #[test]
    fn confirm_refunds_unused_margins_once_and_drop_freezes() {
        let c = CapacityController::new(10_000);
        for _ in 0..3 {
            assert!(c.try_reserve(32));
        }
        assert_eq!(c.diag().used, 309);
        Credit::new(c.clone(), 3).unwrap().confirm(true);
        assert_eq!(c.diag().used, 293);
        assert!(c.try_reserve(32));
        drop(Credit::new(c.clone(), 1).unwrap());
        let d = c.diag();
        assert_eq!((d.used, d.frozen_margin, d.refunded_margin, d.rotation_consumed), (396, 8, 16, 8));
    }
}
