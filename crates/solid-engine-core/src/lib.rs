//! Types partagés et logique d'un shard de SolidEngine (sans I/O, sans threads).

pub mod capacity;
pub mod channel_name;
mod channel_name_data;
pub mod channel_ref;
pub mod config;
mod done_table;
pub mod incarnation;
pub mod record;
pub mod shard;

use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum JobState {
    Ready = 0,
    Claimed = 1,
    Completed = 2,
    Scheduled = 3,
    Dead = 4,
    Cancelled = 5,
}

impl JobState {
    pub fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            0 => Self::Ready,
            1 => Self::Claimed,
            2 => Self::Completed,
            3 => Self::Scheduled,
            4 => Self::Dead,
            5 => Self::Cancelled,
            _ => return None,
        })
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Dead | Self::Cancelled)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum ErrorCode {
    BadRequest = 1,
    NotFound = 2,
    StaleReservation = 3,
    InvalidState = 4,
    Overloaded = 5,
    PayloadTooLarge = 6,
    Internal = 7,
    ShuttingDown = 8,
    Unauthorized = 9,
}

impl ErrorCode {
    pub fn from_u16(v: u16) -> Self {
        match v {
            1 => Self::BadRequest,
            2 => Self::NotFound,
            3 => Self::StaleReservation,
            4 => Self::InvalidState,
            5 => Self::Overloaded,
            6 => Self::PayloadTooLarge,
            8 => Self::ShuttingDown,
            9 => Self::Unauthorized,
            _ => Self::Internal,
        }
    }

    /// Comme `from_u16`, mais sans repli : `None` pour une valeur que cette version ne connaît pas.
    pub fn try_from_u16(v: u16) -> Option<Self> {
        Some(match v {
            1 => Self::BadRequest,
            2 => Self::NotFound,
            3 => Self::StaleReservation,
            4 => Self::InvalidState,
            5 => Self::Overloaded,
            6 => Self::PayloadTooLarge,
            7 => Self::Internal,
            8 => Self::ShuttingDown,
            9 => Self::Unauthorized,
            _ => return None,
        })
    }
}

/// Effet connu d'une erreur sur l'état du moteur (C2.5-c, D382). Information interne : jamais encodée sur le fil, jamais
/// déduite du texte du message. `NotExecuted` exige une preuve du producteur ; tout le reste est `Indeterminate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    NotExecuted,
    Indeterminate,
}

#[derive(Clone, Debug, Eq)]
pub struct EngineError {
    pub code: ErrorCode,
    pub message: String,
    pub effect: Effect,
}

/// L'égalité porte sur l'erreur publique (code, message) : l'effet est une annotation interne.
impl PartialEq for EngineError {
    fn eq(&self, other: &Self) -> bool {
        self.code == other.code && self.message == other.message
    }
}

impl EngineError {
    /// Erreur sans preuve de non-exécution : effet `Indeterminate`.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self { code, message: message.into(), effect: Effect::Indeterminate }
    }

    /// Erreur dont le producteur établit qu'aucun effet n'a eu lieu.
    pub fn not_executed(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(code, message).into_not_executed()
    }

    pub fn into_not_executed(mut self) -> Self {
        self.effect = Effect::NotExecuted;
        self
    }

    pub fn is_not_executed(&self) -> bool {
        self.effect == Effect::NotExecuted
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for EngineError {}

pub type Result<T> = std::result::Result<T, EngineError>;

/// C2.3 : erreurs d'identité, distinctes dans le moteur. Sur le fil (arbitrage D2, provisoire) : `BadRequest` + préfixe
/// de message stable, sans nouveau code numérique ; jamais NotFound, `duplicate=true` ni preuve de non-exécution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityError {
    /// Identifiant déjà utilisé dans ce shard par un autre channel.
    IdConflict,
    /// Au moins deux shards contiennent l'identifiant : aucune mutation.
    Ambiguous,
    /// L'identité locale observée n'est plus la même (disparition, recréation, autre incarnation).
    IdentityChanged,
}

impl IdentityError {
    pub fn prefix(self) -> &'static str {
        match self {
            Self::IdConflict => "id_conflict:",
            Self::Ambiguous => "ambiguous:",
            Self::IdentityChanged => "identity_changed:",
        }
    }

    /// Adaptateur réseau provisoire.
    pub fn into_engine_error(self, detail: &str) -> EngineError {
        EngineError::new(ErrorCode::BadRequest, format!("{} {detail}", self.prefix()))
    }

    pub fn of(e: &EngineError) -> Option<Self> {
        if e.code != ErrorCode::BadRequest {
            return None;
        }
        [Self::IdConflict, Self::Ambiguous, Self::IdentityChanged].into_iter().find(|k| e.message.starts_with(k.prefix()))
    }
}

/// Jeton de naissance observé : `birth` est un compteur local u64 attribué par le shard propriétaire (jamais persisté, jamais
/// réutilisé dans une incarnation) ; `incarnation` lie le jeton à l'ouverture du shard qui l'a émis. 0 = trace terminale.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observation {
    pub view: JobView,
    pub incarnation: u32,
    pub birth: u64,
}

/// Observation d'un job dans le périmètre d'une identité de channel Exact (même rôle que `Observation`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservationRef {
    pub view: JobViewRef,
    pub incarnation: u32,
    pub birth: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushRequest {
    /// 0 = identifiant à générer par le moteur.
    pub job_id: u128,
    pub channel_id: u16,
    pub priority: u8,
    /// 0 = valeur par défaut de la configuration.
    pub max_attempts: u32,
    pub delay_ms: u64,
    /// Vide = routage par `job_id`.
    pub partition_key: Vec<u8>,
    pub payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PushOutcome {
    pub job_id: u128,
    /// Le job existait déjà (push idempotent rejoué).
    pub duplicate: bool,
}

/// Réservation d'un job, sans son payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimMeta {
    pub job_id: u128,
    pub reservation_id: u64,
    pub fencing_token: u64,
    pub lease_deadline: u64,
    pub attempts: u32,
}

/// Octets fixes d'un job réservé dans le corps d'une réponse `ClaimBatch`/`Dispatch` :
/// job_id 16 + reservation_id 8 + fencing_token 8 + lease_deadline 8 + attempts 4 + longueur du payload 4.
pub const CLAIMED_JOB_FIXED_BYTES: usize = 48;
/// Compteur de jobs en tête du corps d'une réponse `ClaimBatch`/`Dispatch`.
pub const CLAIM_BODY_HEADER_BYTES: usize = 4;

/// Coût encodé canonique d'un job réservé (corps de trame, hors en-tête et CRC) ; `None` si débordement.
/// Message du refus « la réponse ne peut pas représenter le job » (non exécuté, job intact).
pub const CLAIM_TOO_LARGE_MSG: &str = "claim_response_too_large";

pub fn claimed_job_cost(payload_len: usize) -> Option<usize> {
    CLAIMED_JOB_FIXED_BYTES.checked_add(payload_len)
}

/// Issue d'une tentative de réservation sous budget d'octets.
#[derive(Debug, PartialEq, Eq)]
pub enum ClaimStep<R> {
    Claimed(R),
    /// Aucun job prêt.
    Empty,
    /// Le prochain job ne tient pas dans le budget : aucun effet, il reste en tête de file.
    OverBudget,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimedJob {
    pub job_id: u128,
    pub reservation_id: u64,
    pub fencing_token: u64,
    pub lease_deadline: u64,
    pub attempts: u32,
    pub payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reservation {
    pub job_id: u128,
    pub reservation_id: u64,
    pub fencing_token: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NackKind {
    /// Nouvelle tentative ; `None` applique la politique de backoff.
    Retry { delay_ms: Option<u64> },
    /// Échec définitif : le job passe en `Dead`.
    Fail,
}

/// Vue d'un job avec sa référence de channel complète (Legacy ou Exact). `JobView` reste la vue Legacy publiée.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobViewRef {
    pub job_id: u128,
    pub channel: crate::channel_ref::ChannelRef,
    pub state: JobState,
    pub priority: u8,
    pub attempts: u32,
    pub max_attempts: u32,
    pub fencing_token: u64,
    pub lease_deadline: u64,
    pub scheduled_at: u64,
    pub created_at: u64,
    pub payload_length: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobView {
    pub job_id: u128,
    pub channel_id: u16,
    pub state: JobState,
    pub priority: u8,
    pub attempts: u32,
    pub max_attempts: u32,
    pub fencing_token: u64,
    pub lease_deadline: u64,
    pub scheduled_at: u64,
    pub created_at: u64,
    pub payload_length: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub ready: u64,
    pub claimed: u64,
    pub scheduled: u64,
    pub completed: u64,
    pub dead: u64,
    pub cancelled: u64,
    pub pushed: u64,
    pub claims: u64,
    pub acks: u64,
    pub nacks: u64,
    pub lease_expirations: u64,
}

impl Stats {
    pub fn add(&mut self, o: &Stats) {
        self.ready += o.ready;
        self.claimed += o.claimed;
        self.scheduled += o.scheduled;
        self.completed += o.completed;
        self.dead += o.dead;
        self.cancelled += o.cancelled;
        self.pushed += o.pushed;
        self.claims += o.claims;
        self.acks += o.acks;
        self.nacks += o.nacks;
        self.lease_expirations += o.lease_expirations;
    }
}

/// Millisecondes depuis l'époque UNIX (UTC).
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Hash FNV-1a stable, utilisé pour le routage des shards.
pub fn stable_hash(channel_id: u16, key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in channel_id.to_le_bytes().iter().chain(key) {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// `shard_id = hash(channel_id, partition_key) % shard_count`
pub fn shard_for(channel_id: u16, partition_key: &[u8], shard_count: usize) -> usize {
    (stable_hash(channel_id, partition_key) % shard_count as u64) as usize
}

/// C2.4-c3 / D130 : routage par référence. Legacy : strictement `shard_for` (placement historique inchangé). Exact : hash FNV-1a
/// séparé par domaine (octet de tag, identifiant 31 bits, clé) ; deux identités distinctes peuvent partager un shard (collision de
/// placement) sans jamais fusionner : l'identité reste portée par la `ChannelRef` stockée avec le job, pas par le shard.
pub fn shard_for_ref(channel: channel_ref::ChannelRef, partition_key: &[u8], shard_count: usize) -> usize {
    match channel.kind() {
        channel_ref::ChannelKind::Legacy(id) => shard_for(id, partition_key, shard_count),
        channel_ref::ChannelKind::Exact(id) => {
            let mut h: u64 = 0xcbf29ce484222325;
            for b in [0xE1u8].iter().chain(id.to_le_bytes().iter()).chain(partition_key) {
                h ^= *b as u64;
                h = h.wrapping_mul(0x100000001b3);
            }
            (h % shard_count as u64) as usize
        }
    }
}

/// Nombre maximal de shards adressables (`shard_id` tient dans un `u16`).
pub const MAX_SHARDS: usize = 1 << 16;

/// Table de compteurs indexée par shard, allouée à la demande : une entrée n'existe (et ne coûte de mémoire) que pour
/// les shards effectivement utilisés. Lecture sans verrou (un chargement `Acquire`) ; l'entrée est créée au premier
/// accès par `compare_exchange` (`AcqRel`/`Acquire`) : si deux threads courent, un seul pointeur est publié et
/// l'allocation perdante, jamais visible d'un autre thread, est libérée aussitôt. Une entrée publiée n'est ni
/// déplacée ni libérée avant la table elle-même. Destinée à des `static` (jamais libérés) ; `T: Send + Sync` est exigé
/// parce que les entrées sont partagées entre threads.
pub struct PerShard<T: 'static> {
    slots: [std::sync::atomic::AtomicPtr<T>; MAX_SHARDS],
}

impl<T: Default + Send + Sync + 'static> PerShard<T> {
    pub const fn new() -> Self {
        Self { slots: [const { std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()) }; MAX_SHARDS] }
    }

    /// Entrée du shard, créée au besoin. Panique seulement si `shard >= MAX_SHARDS`.
    #[inline]
    pub fn get(&self, shard: usize) -> &T {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        let slot = &self.slots[shard];
        let p = slot.load(Acquire);
        if !p.is_null() {
            // SAFETY: le pointeur vient de `Box::into_raw` et n'est jamais libéré ni remplacé.
            return unsafe { &*p };
        }
        let fresh = Box::into_raw(Box::new(T::default()));
        match slot.compare_exchange(std::ptr::null_mut(), fresh, AcqRel, Acquire) {
            // SAFETY: idem ; `fresh` est désormais publié.
            Ok(_) => unsafe { &*fresh },
            Err(existing) => {
                // SAFETY: `fresh` n'a pas été publié, on en est l'unique propriétaire.
                drop(unsafe { Box::from_raw(fresh) });
                unsafe { &*existing }
            }
        }
    }

    /// Entrée du shard si elle existe déjà (pas d'allocation) ; `None` aussi hors bornes.
    #[inline]
    pub fn peek(&self, shard: usize) -> Option<&T> {
        let p = self.slots.get(shard)?.load(std::sync::atomic::Ordering::Acquire);
        // SAFETY: voir `get`.
        (!p.is_null()).then(|| unsafe { &*p })
    }
}

impl<T: Default + Send + Sync + 'static> Default for PerShard<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: 'static> Drop for PerShard<T> {
    /// Les références rendues par `get`/`peek` empruntent la table : aucune n'existe quand on arrive ici.
    fn drop(&mut self) {
        for slot in &mut self.slots {
            let p = *slot.get_mut();
            if !p.is_null() {
                // SAFETY: pointeur issu de `Box::into_raw`, publié une seule fois et jamais libéré avant.
                drop(unsafe { Box::from_raw(p) });
            }
        }
    }
}
