//! Shared types and logic of a SolidEngine shard (no I/O, no threads).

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

    /// Like `from_u16`, but without fallback: `None` for a value this version does not know.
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

/// Known effect of an error on the engine state (C2.5-c, D382). Internal information: never encoded on the wire, never
/// inferred from the message text. `NotExecuted` requires proof from the producer; everything else is `Indeterminate`.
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

/// Equality covers the public error (code, message): the effect is an internal annotation.
impl PartialEq for EngineError {
    fn eq(&self, other: &Self) -> bool {
        self.code == other.code && self.message == other.message
    }
}

impl EngineError {
    /// Error without proof of non-execution: `Indeterminate` effect.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self { code, message: message.into(), effect: Effect::Indeterminate }
    }

    /// Error for which the producer establishes that no effect took place.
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

/// C2.3: identity errors, distinct in the engine. On the wire (arbitration D2, provisional): `BadRequest` + stable message
/// prefix, no new numeric code; never NotFound, `duplicate=true` nor proof of non-execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityError {
    /// Identifier already used in this shard by another channel.
    IdConflict,
    /// Au moins deux shards contiennent l'identifiant : aucune mutation.
    Ambiguous,
    /// The observed local identity is no longer the same (disappearance, recreation, other incarnation).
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

    /// Provisional network adapter.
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

/// Observed birth token: `birth` is a local u64 counter assigned by the owning shard (never persisted, never
/// reused within an incarnation); `incarnation` binds the token to the opening of the shard that issued it. 0 = terminal trace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observation {
    pub view: JobView,
    pub incarnation: u32,
    pub birth: u64,
}

/// Observation of a job within the scope of an Exact channel identity (same role as `Observation`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservationRef {
    pub view: JobViewRef,
    pub incarnation: u32,
    pub birth: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushRequest {
    /// 0 = identifier to be generated by the engine.
    pub job_id: u128,
    pub channel_id: u16,
    pub priority: u8,
    /// 0 = default value from the configuration.
    pub max_attempts: u32,
    pub delay_ms: u64,
    /// Empty = routing by `job_id`.
    pub partition_key: Vec<u8>,
    pub payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PushOutcome {
    pub job_id: u128,
    /// The job already existed (idempotent push replayed).
    pub duplicate: bool,
}

/// Reservation of a job, without its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimMeta {
    pub job_id: u128,
    pub reservation_id: u64,
    pub fencing_token: u64,
    pub lease_deadline: u64,
    pub attempts: u32,
}

/// Fixed bytes of a reserved job in the body of a `ClaimBatch`/`Dispatch` response:
/// job_id 16 + reservation_id 8 + fencing_token 8 + lease_deadline 8 + attempts 4 + payload length 4.
pub const CLAIMED_JOB_FIXED_BYTES: usize = 48;
/// Job counter at the head of a `ClaimBatch`/`Dispatch` response body.
pub const CLAIM_BODY_HEADER_BYTES: usize = 4;

/// Canonical encoded cost of a reserved job (frame body, excluding header and CRC); `None` on overflow.
/// Message of the refusal "the response cannot represent the job" (not executed, job intact).
pub const CLAIM_TOO_LARGE_MSG: &str = "claim_response_too_large";

pub fn claimed_job_cost(payload_len: usize) -> Option<usize> {
    CLAIMED_JOB_FIXED_BYTES.checked_add(payload_len)
}

/// Outcome of a reservation attempt under a byte budget.
#[derive(Debug, PartialEq, Eq)]
pub enum ClaimStep<R> {
    Claimed(R),
    /// No ready job.
    Empty,
    /// The next job does not fit in the budget: no effect, it stays at the head of the queue.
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
    /// Retry; `None` applies the backoff policy.
    Retry { delay_ms: Option<u64> },
    /// Permanent failure: the job goes to `Dead`.
    Fail,
}

/// View of a job with its full channel reference (Legacy or Exact). `JobView` remains the published Legacy view.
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

/// Milliseconds since the UNIX epoch (UTC).
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Stable FNV-1a hash, used for shard routing.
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

/// C2.4-c3 / D130: routing by reference. Legacy: strictly `shard_for` (historical placement unchanged). Exact: FNV-1a hash
/// separated by domain (tag byte, 31-bit identifier, key); two distinct identities may share a shard (placement collision)
/// without ever merging: identity remains carried by the `ChannelRef` stored with the job, not by the shard.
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

/// Maximum number of addressable shards (`shard_id` fits in a `u16`).
pub const MAX_SHARDS: usize = 1 << 16;

/// Per-shard counter table, allocated on demand: an entry exists (and costs memory) only for
/// shards actually used. Lock-free read (one `Acquire` load); the entry is created on first
/// access by `compare_exchange` (`AcqRel`/`Acquire`): if two threads race, only one pointer is published and
/// the losing allocation, never visible to another thread, is freed immediately. A published entry is neither
/// moved nor freed before the table itself. Intended for `static`s (never freed); `T: Send + Sync` is required
/// because entries are shared between threads.
pub struct PerShard<T: 'static> {
    slots: [std::sync::atomic::AtomicPtr<T>; MAX_SHARDS],
}

impl<T: Default + Send + Sync + 'static> PerShard<T> {
    pub const fn new() -> Self {
        Self { slots: [const { std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()) }; MAX_SHARDS] }
    }

    /// Shard entry, created if needed. Panics only if `shard >= MAX_SHARDS`.
    #[inline]
    pub fn get(&self, shard: usize) -> &T {
        use std::sync::atomic::Ordering::{AcqRel, Acquire};
        let slot = &self.slots[shard];
        let p = slot.load(Acquire);
        if !p.is_null() {
            // SAFETY: the pointer comes from `Box::into_raw` and is never freed nor replaced.
            return unsafe { &*p };
        }
        let fresh = Box::into_raw(Box::new(T::default()));
        match slot.compare_exchange(std::ptr::null_mut(), fresh, AcqRel, Acquire) {
            // SAFETY: same; `fresh` is now published.
            Ok(_) => unsafe { &*fresh },
            Err(existing) => {
                // SAFETY: `fresh` was not published, we are its sole owner.
                drop(unsafe { Box::from_raw(fresh) });
                unsafe { &*existing }
            }
        }
    }

    /// Shard entry if it already exists (no allocation); `None` also when out of bounds.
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
    /// References returned by `get`/`peek` borrow the table: none exists when we get here.
    fn drop(&mut self) {
        for slot in &mut self.slots {
            let p = *slot.get_mut();
            if !p.is_null() {
                // SAFETY: pointer from `Box::into_raw`, published only once and never freed before.
                drop(unsafe { Box::from_raw(p) });
            }
        }
    }
}
