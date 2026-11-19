//! C2-T20-C1 EXPERIMENTAL (Push-only, désactivé par défaut) : contrôle partiel de l'admission des Push.
//!
//! Ce contrôleur ne garantit PAS un plafond WAL global : Claim, Ack, Nack, Extend, tick et la recovery écrivent
//! sans réservation. `used` ne compte que les octets WAL initiaux (au démarrage) et les Push admis. Le diagnostic
//! expose la part non couverte (`uncovered`) ; aucune propriété `used >= octets WAL` n'est promise.
//!
//! Règle d'or : `used` ne décroît que lorsque le coût physique exact d'une écriture est confirmé (marge de rotation
//! non consommée). Une erreur, un message perdu ou un `Credit` abandonné ne restitue jamais rien : la marge est gelée.
//! C1b-A : les octets comptés ne sont rendus qu'après suppression d'un segment WAL dont la durabilité est prouvée
//! par un `sync_dir` postérieur (`SyncProof`), et seulement à hauteur du montant `credited` du segment (registre
//! `Ledger`, possédé par le thread writer). Portée de `gen` : compteur du processus, jamais persisté ; aucun jeton,
//! preuve ou registre ne survit à un redémarrage, tout est reconstruit depuis les fichiers.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Instant;

fn mono_epoch() -> Instant {
    static E: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *E.get_or_init(Instant::now)
}

fn mono_us() -> u64 {
    mono_epoch().elapsed().as_micros() as u64
}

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
    /// C1b-A : somme des `credited` des segments encore vivants (registre des writers).
    credited_live: AtomicU64,
    released: AtomicU64,
    release_rejected: AtomicU64,
    double_release_rejected: AtomicU64,
    pending_sync: AtomicU64,
    quarantined: AtomicU64,
    sync_proofs: AtomicU64,
    stale_proofs: AtomicU64,
    illegal_transitions: AtomicU64,
    /// Génération de registre enregistrée par shard ; un jeton d'une autre génération est rejeté.
    gens: Mutex<HashMap<u16, u64>>,
    /// Âge (µs) du plus ancien crédit en attente de synchronisation, par shard (dernière mesure du writer).
    /// Par shard : (instant monotone de la plus ancienne entrée en attente, nombre d'entrées).
    oldest_pending_us: Mutex<HashMap<u16, (u64, u64)>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Diag {
    pub credited_live: u64,
    /// Octets effectivement recyclés après suppression durable de segments.
    pub released_bytes: u64,
    pub release_rejected: u64,
    pub double_release_rejected: u64,
    /// Crédits de segments supprimés, en attente d'un `sync_dir` postérieur.
    pub pending_sync_bytes: u64,
    /// Âge, calculé à la lecture, de la plus ancienne entrée en attente (0 si aucune : voir `pending_segments`).
    pub oldest_pending_sync_age_us: u64,
    /// Nombre de segments supprimés en attente de preuve (distingue « aucun » d'un âge nul).
    pub pending_segments: u64,
    /// Crédits conservés faute de preuve suffisante (identité indisponible ou incohérente).
    pub quarantined_bytes: u64,
    pub sync_proof_count: u64,
    pub stale_proof: u64,
    pub illegal_transition: u64,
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
        mono_epoch();
        Arc::new(Self {
            limit,
            used: AtomicU64::new(0),
            initial: AtomicU64::new(0),
            frozen: AtomicU64::new(0),
            refunded: AtomicU64::new(0),
            rotation_consumed: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            credited_live: AtomicU64::new(0),
            released: AtomicU64::new(0),
            release_rejected: AtomicU64::new(0),
            double_release_rejected: AtomicU64::new(0),
            pending_sync: AtomicU64::new(0),
            quarantined: AtomicU64::new(0),
            sync_proofs: AtomicU64::new(0),
            stale_proofs: AtomicU64::new(0),
            illegal_transitions: AtomicU64::new(0),
            gens: Mutex::new(HashMap::new()),
            oldest_pending_us: Mutex::new(HashMap::new()),
        })
    }

    /// Restitue au budget le montant `credited` d'un segment dont la suppression est prouvée durable. Refuse
    /// (sans rien modifier) un jeton d'une autre génération, ou qui dépasserait `credited_live` ou `used`.
    pub fn release(&self, t: ReleaseToken) -> Result<u64, ReleaseRejected> {
        if self.gens.lock().unwrap().get(&t.shard) != Some(&t.gen) {
            self.release_rejected.fetch_add(1, SeqCst);
            return Err(ReleaseRejected::StaleGeneration);
        }
        if self.credited_live.fetch_update(SeqCst, SeqCst, |c| c.checked_sub(t.bytes)).is_err() {
            self.double_release_rejected.fetch_add(1, SeqCst);
            return Err(ReleaseRejected::ExceedsCredited);
        }
        if self.used.fetch_update(SeqCst, SeqCst, |u| u.checked_sub(t.bytes)).is_err() {
            self.credited_live.fetch_add(t.bytes, SeqCst);
            self.release_rejected.fetch_add(1, SeqCst);
            return Err(ReleaseRejected::ExceedsUsed);
        }
        self.released.fetch_add(t.bytes, SeqCst);
        Ok(t.bytes)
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
        // Un seul verrou, pris et relâché avant la construction du `Diag`.
        let (pend_age, pend_n) = {
            let now = mono_us();
            let m = self.oldest_pending_us.lock().unwrap();
            (m.values().map(|(since, _)| now.saturating_sub(*since)).max().unwrap_or(0), m.values().map(|(_, n)| *n).sum::<u64>())
        };
        Diag {
            limit: self.limit,
            used,
            initial,
            u_push: used.saturating_sub(initial),
            frozen_margin: self.frozen.load(SeqCst),
            refunded_margin: self.refunded.load(SeqCst),
            rotation_consumed: self.rotation_consumed.load(SeqCst),
            refused: self.refused.load(SeqCst),
            credited_live: self.credited_live.load(SeqCst),
            released_bytes: self.released.load(SeqCst),
            release_rejected: self.release_rejected.load(SeqCst),
            double_release_rejected: self.double_release_rejected.load(SeqCst),
            pending_sync_bytes: self.pending_sync.load(SeqCst),
            oldest_pending_sync_age_us: pend_age,
            pending_segments: pend_n,
            quarantined_bytes: self.quarantined.load(SeqCst),
            sync_proof_count: self.sync_proofs.load(SeqCst),
            stale_proof: self.stale_proofs.load(SeqCst),
            illegal_transition: self.illegal_transitions.load(SeqCst),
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
    /// Octets exacts des records Push du lot (hors marges).
    push_bytes: u64,
}

/// Coût physique confirmé d'un append : à créditer au segment actif (`push_bytes` + `consumed`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Confirmed {
    pub push_bytes: u64,
    /// En-tête du nouveau segment (8 o) si l'append a provoqué une rotation.
    pub consumed: u64,
}

impl Credit {
    pub fn new(ctl: Arc<CapacityController>, n: u64, push_bytes: u64) -> Option<Self> {
        (n > 0).then_some(Self { ctl, n, push_bytes })
    }

    pub fn tickets(&self) -> u64 {
        self.n
    }

    /// À appeler seulement quand le coût physique de l'append est établi. `rotated` : l'append de ce lot a créé un
    /// segment (au plus un). Cette rotation consomme une marge de 8 o ; les autres sont restituées.
    pub fn confirm(mut self, rotated: bool) -> Confirmed {
        let n = std::mem::take(&mut self.n);
        let consumed = if rotated { ROTATION_MARGIN } else { 0 };
        let refund = n * ROTATION_MARGIN - consumed;
        self.ctl.used.fetch_sub(refund, SeqCst);
        self.ctl.refunded.fetch_add(refund, SeqCst);
        self.ctl.rotation_consumed.fetch_add(consumed, SeqCst);
        Confirmed { push_bytes: self.push_bytes, consumed }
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

/// Rejet d'une restitution : le crédit reste conservé, rien n'est modifié.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseRejected {
    StaleGeneration,
    ExceedsCredited,
    ExceedsUsed,
}

/// Preuve qu'un `sync_dir` réussi a commencé après la publication des unlinks de stamp <= `stamp`. Non copiable.
/// Produite par `Wal::sync_proof` ; liée à l'incarnation (`gen`) et au shard.
#[derive(Debug)]
pub struct SyncProof {
    gen: u64,
    shard: u16,
    stamp: u64,
}

impl SyncProof {
    pub fn new(gen: u64, shard: u16, stamp: u64) -> Self {
        Self { gen, shard, stamp }
    }
}

/// Droit de restituer `bytes` (le `credited` d'un segment supprimé durablement). Non copiable, constructeur privé,
/// consommé par `CapacityController::release`.
#[must_use]
#[derive(Debug)]
pub struct ReleaseToken {
    shard: u16,
    gen: u64,
    bytes: u64,
}

impl ReleaseToken {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Jeton forgé pour les tests négatifs (double remboursement volontaire).
    #[doc(hidden)]
    pub fn forged_for_test(shard: u16, gen: u64, bytes: u64) -> Self {
        Self { shard, gen, bytes }
    }
}

/// Identité physique (dev, ino) ; `None` si indisponible.
pub type Ident = Option<(u64, u64)>;

#[derive(Debug)]
enum SegState {
    Live,
    PendingSync { stamp: u64, since: Instant },
    Quarantined,
}

#[derive(Debug)]
struct Entry {
    ident: Ident,
    /// Octets de ce segment effectivement comptés dans `used` (jamais `metadata.len()`).
    credited: u64,
    state: SegState,
}

/// Registre par segment, possédé exclusivement par le thread writer. Clé = incarnation (compteur jamais réutilisé) ;
/// `by_first` ne désigne que l'incarnation vivante d'un `first_seq`.
pub struct Ledger {
    ctl: Arc<CapacityController>,
    shard: u16,
    gen: u64,
    entries: BTreeMap<u64, Entry>,
    by_first: BTreeMap<u64, u64>,
    next_inc: u64,
    last_stamp_seen: u64,
}

impl Ledger {
    pub fn new(ctl: Arc<CapacityController>, shard: u16, gen: u64) -> Self {
        ctl.gens.lock().unwrap().insert(shard, gen);
        Self { ctl, shard, gen, entries: BTreeMap::new(), by_first: BTreeMap::new(), next_inc: 0, last_stamp_seen: 0 }
    }

    fn insert(&mut self, first_seq: u64, ident: Ident, credited: u64) {
        if let Some(old) = self.by_first.remove(&first_seq) {
            // Même `first_seq` recréé alors que l'ancienne incarnation n'a pas été vue supprimée : conservateur.
            if let Some(e) = self.entries.get_mut(&old) {
                if matches!(e.state, SegState::Live) {
                    e.state = SegState::Quarantined;
                    self.ctl.quarantined.fetch_add(e.credited, SeqCst);
                }
            }
        }
        let inc = self.next_inc;
        self.next_inc += 1;
        self.entries.insert(inc, Entry { ident, credited, state: SegState::Live });
        self.by_first.insert(first_seq, inc);
        if credited > 0 {
            self.ctl.credited_live.fetch_add(credited, SeqCst);
        }
    }

    /// Segment existant à l'ouverture : ses `len` octets sont déjà dans `initial` (donc dans `used`).
    pub fn on_open_segment(&mut self, first_seq: u64, ident: Ident, len: u64) {
        self.insert(first_seq, ident, len);
    }

    /// Segment créé en cours de route : aucun octet crédité (en-tête et écritures non financées sont hors registre).
    pub fn on_created(&mut self, first_seq: u64, ident: Ident) {
        self.insert(first_seq, ident, 0);
    }

    /// Coût confirmé d'un append, attribué au segment actif qui l'a reçu.
    pub fn on_confirmed(&mut self, active_first_seq: u64, c: Confirmed) {
        let add = c.push_bytes + c.consumed;
        if add == 0 {
            return;
        }
        if !self.by_first.contains_key(&active_first_seq) {
            // Ne devrait pas arriver (Created drainé avant) : le crédit n'est jamais perdu, mais non restituable.
            self.insert(active_first_seq, None, 0);
        }
        let inc = self.by_first[&active_first_seq];
        let e = self.entries.get_mut(&inc).unwrap();
        e.credited += add;
        self.ctl.credited_live.fetch_add(add, SeqCst);
    }

    /// Unlink réussi du segment `first_seq`, de stamp `stamp`. `ident` et `len` viennent d'un `stat` pris juste
    /// avant l'unlink. Toute incohérence met le segment en quarantaine (aucune restitution).
    pub fn on_unlinked(&mut self, first_seq: u64, stamp: u64, ident: Ident, len: Option<u64>) {
        let Some(&inc) = self.by_first.get(&first_seq) else {
            self.ctl.illegal_transitions.fetch_add(1, SeqCst);
            return;
        };
        let e = self.entries.get_mut(&inc).unwrap();
        if !matches!(e.state, SegState::Live) {
            self.ctl.illegal_transitions.fetch_add(1, SeqCst);
            return;
        }
        self.by_first.remove(&first_seq);
        let verified = e.ident.is_some() && e.ident == ident && len.is_some_and(|l| l >= e.credited);
        if verified {
            e.state = SegState::PendingSync { stamp, since: Instant::now() };
            self.ctl.pending_sync.fetch_add(e.credited, SeqCst);
        } else {
            e.state = SegState::Quarantined;
            self.ctl.quarantined.fetch_add(e.credited, SeqCst);
        }
        self.publish_oldest();
    }

    /// Jetons des segments supprimés dont le stamp est couvert par la preuve. Une preuve d'une autre génération
    /// ou d'un autre shard est rejetée.
    pub fn release_due(&mut self, proof: &SyncProof) -> Vec<ReleaseToken> {
        if proof.gen != self.gen || proof.shard != self.shard {
            self.ctl.stale_proofs.fetch_add(1, SeqCst);
            return Vec::new();
        }
        if proof.stamp > self.last_stamp_seen {
            self.last_stamp_seen = proof.stamp;
            self.ctl.sync_proofs.fetch_add(1, SeqCst);
        }
        let due: Vec<u64> = self
            .entries
            .iter()
            .filter(|(_, e)| matches!(e.state, SegState::PendingSync { stamp, .. } if stamp <= proof.stamp))
            .map(|(i, _)| *i)
            .collect();
        let mut out = Vec::with_capacity(due.len());
        for i in due {
            let e = self.entries.remove(&i).unwrap();
            self.ctl.pending_sync.fetch_sub(e.credited, SeqCst);
            if e.credited > 0 {
                out.push(ReleaseToken { shard: self.shard, gen: self.gen, bytes: e.credited });
            }
        }
        self.publish_oldest();
        out
    }

    pub fn has_pending(&self) -> bool {
        self.entries.values().any(|e| matches!(e.state, SegState::PendingSync { .. }))
    }

    fn publish_oldest(&self) {
        let mut pending = self.entries.values().filter_map(|e| match e.state {
            SegState::PendingSync { since, .. } => Some(since),
            _ => None,
        });
        let first = pending.next();
        let (oldest, n) = pending.fold((first, first.is_some() as u64), |(o, n), s| (o.map(|o| o.min(s)), n + 1));
        let mut m = self.ctl.oldest_pending_us.lock().unwrap();
        match oldest {
            Some(since) => m.insert(self.shard, (since.saturating_duration_since(mono_epoch()).as_micros() as u64, n)),
            None => m.remove(&self.shard),
        };
    }

    /// Somme des `credited` de toutes les entrées du registre (invariants de test).
    pub fn credited_total(&self) -> u64 {
        self.entries.values().map(|e| e.credited).sum()
    }

    /// Libère `tokens` via le contrôleur ; un rejet conserve le crédit (aucune restitution implicite).
    pub fn apply(&self, tokens: Vec<ReleaseToken>) {
        for t in tokens {
            let _ = self.ctl.release(t);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger(limit: u64) -> (Arc<CapacityController>, Ledger) {
        let c = CapacityController::new(limit);
        let l = Ledger::new(c.clone(), 0, 7);
        (c, l)
    }

    #[test]
    fn release_returns_credited_not_reserved_example_309_293() {
        let (c, mut l) = ledger(10_000);
        for _ in 0..3 {
            assert!(c.try_reserve(32));
        }
        l.on_created(10, Some((1, 10)));
        let conf = Credit::new(c.clone(), 3, 285).unwrap().confirm(true);
        l.on_confirmed(10, conf);
        assert_eq!((c.diag().used, c.diag().credited_live), (293, 293));
        l.on_unlinked(10, 1, Some((1, 10)), Some(293));
        assert!(l.release_due(&SyncProof::new(7, 0, 0)).is_empty());
        assert_eq!(c.diag().used, 293);
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        assert_eq!(t.iter().map(|t| t.bytes()).sum::<u64>(), 293);
        l.apply(t);
        assert_eq!((c.diag().used, c.diag().released_bytes, c.diag().credited_live), (0, 293, 0));
    }

    #[test]
    fn pending_age_is_computed_at_read_and_cleared_on_release() {
        let (c, mut l) = ledger(10_000);
        c.add_initial(100);
        l.on_open_segment(1, Some((1, 1)), 100);
        assert_eq!((c.diag().pending_segments, c.diag().oldest_pending_sync_age_us), (0, 0));
        l.on_unlinked(1, 1, Some((1, 1)), Some(100));
        let (a, n) = (c.diag().oldest_pending_sync_age_us, c.diag().pending_segments);
        std::thread::sleep(std::time::Duration::from_millis(30));
        let b = c.diag().oldest_pending_sync_age_us;
        assert_eq!(n, 1);
        assert!(b >= a + 25_000, "l'âge croît à la lecture sans événement du writer ({a} -> {b})");
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        l.apply(t);
        assert_eq!((c.diag().pending_segments, c.diag().oldest_pending_sync_age_us), (0, 0));
    }

    #[test]
    fn mixed_segment_releases_only_credited_part() {
        let (c, mut l) = ledger(10_000);
        l.on_created(5, Some((1, 5)));
        for _ in 0..5 {
            assert!(c.try_reserve(37)); // 100 + 8
        }
        let conf = Credit::new(c.clone(), 5, 500).unwrap().confirm(false);
        l.on_confirmed(5, conf);
        // 200 octets non financés (Claim/Ack) sont dans le fichier mais jamais dans le registre.
        l.on_unlinked(5, 1, Some((1, 5)), Some(700));
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        assert_eq!(t.iter().map(|t| t.bytes()).sum::<u64>(), 500);
        l.apply(t);
        assert_eq!(c.diag().used, 0);
        // Notification et preuve répétées : rien de plus.
        l.on_unlinked(5, 1, Some((1, 5)), Some(700));
        assert!(l.release_due(&SyncProof::new(7, 0, 9)).is_empty());
        assert_eq!((c.diag().released_bytes, c.diag().illegal_transition), (500, 1));
    }

    #[test]
    fn forged_double_release_is_rejected() {
        let (c, mut l) = ledger(10_000);
        c.add_initial(150);
        l.on_open_segment(1, Some((1, 1)), 100);
        l.on_open_segment(2, Some((1, 2)), 50);
        l.on_unlinked(1, 1, Some((1, 1)), Some(100));
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        l.apply(t);
        assert_eq!(c.diag().used, 50);
        // Le segment 2 garde 50 crédités : un jeton forgé de 100 les dépasserait.
        assert_eq!(c.release(ReleaseToken::forged_for_test(0, 7, 100)), Err(ReleaseRejected::ExceedsCredited));
        let d = c.diag();
        assert_eq!((d.used, d.credited_live, d.double_release_rejected), (50, 50, 1));
    }

    #[test]
    fn stale_generation_and_wrong_shard_proofs_and_tokens_are_rejected() {
        let (c, mut l) = ledger(10_000);
        c.add_initial(100);
        l.on_open_segment(1, Some((1, 1)), 100);
        l.on_unlinked(1, 1, Some((1, 1)), Some(100));
        assert!(l.release_due(&SyncProof::new(6, 0, 1)).is_empty());
        assert!(l.release_due(&SyncProof::new(7, 1, 1)).is_empty());
        assert_eq!((c.diag().stale_proof, c.diag().used), (2, 100));
        assert_eq!(c.release(ReleaseToken::forged_for_test(0, 6, 100)), Err(ReleaseRejected::StaleGeneration));
        assert_eq!(c.diag().used, 100);
    }

    #[test]
    fn identity_mismatch_or_missing_quarantines_without_release() {
        let (c, mut l) = ledger(10_000);
        c.add_initial(300);
        l.on_open_segment(1, Some((1, 1)), 100);
        l.on_open_segment(2, None, 100);
        l.on_open_segment(3, Some((1, 3)), 100);
        l.on_unlinked(1, 1, Some((1, 99)), Some(100));
        l.on_unlinked(2, 2, None, Some(100));
        l.on_unlinked(3, 3, Some((1, 3)), Some(50)); // plus petit que le crédité
        assert!(l.release_due(&SyncProof::new(7, 0, 9)).is_empty());
        let d = c.diag();
        assert_eq!((d.used, d.quarantined_bytes, d.released_bytes), (300, 300, 0));
    }

    #[test]
    fn recreated_first_seq_never_merges_incarnations() {
        let (c, mut l) = ledger(10_000);
        c.add_initial(100);
        l.on_open_segment(4, Some((1, 4)), 100);
        l.on_created(4, Some((1, 44))); // recréé sans unlink observé : l'ancienne incarnation est mise en quarantaine
        l.on_unlinked(4, 1, Some((1, 44)), Some(8));
        assert!(l.release_due(&SyncProof::new(7, 0, 1)).is_empty());
        let d = c.diag();
        assert_eq!((d.used, d.quarantined_bytes, d.released_bytes), (100, 100, 0));
    }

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
        Credit::new(c.clone(), 3, 285).unwrap().confirm(true);
        assert_eq!(c.diag().used, 293);
        assert!(c.try_reserve(32));
        drop(Credit::new(c.clone(), 1, 95).unwrap());
        let d = c.diag();
        assert_eq!((d.used, d.frozen_margin, d.refunded_margin, d.rotation_consumed), (396, 8, 16, 8));
    }
}
