use crate::channel_ref::ChannelRef;
use crate::config::{BackoffStrategy, Config};
use crate::done_table::DoneTable;
use crate::outbox::HELD;
use crate::partition::{HeldPartitions, Partition, Partitions};
use crate::record::{LogBatch, Rd, Record, Wr};
use crate::*;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::sync::Arc;

/// Marker of the V3 (Exact) snapshot format: most significant byte 0xFF, never produced by the historical format (next_reservation <= 2^48).
pub const SNAPSHOT_V3_SENTINEL: u64 = 0xFF00_0000_0000_0003;
/// Marker of the V4 snapshot format, the one of an activated directory: V3, with the partition of each job.
pub const SNAPSHOT_V4_SENTINEL: u64 = 0xFF00_0000_0000_0004;

const STATES: usize = 6;
const RETENTION_SLOT_SHIFT: u32 = 7;
use crate::incarnation::{next_fence, RESERVATION_MASK};

mod image;
mod outbox;

pub const AUTO_ID_ATTEMPTS: usize = 16;

/// Internal outcome of a push with an automatic identifier; `Collision` proves the total absence of effect.
pub enum AutoPush {
    Done(PushOutcome),
    Collision(PushRequest),
}

struct Job {
    id: u128,
    channel: ChannelRef,
    /// Activated directory only; `None` if the job was created before the activation.
    partition: Option<Partition>,
    state: JobState,
    priority: u8,
    attempts: u32,
    max_attempts: u32,
    fencing_token: u64,
    reservation_id: u64,
    lease_deadline: u64,
    scheduled_at: u64,
    created_at: u64,
    /// C2.3 (M1): local birth token (>= 1), immutable during the job's life, not persisted.
    birth: u64,
    /// Invalidates stale entries of the queues and heaps (lazy deletion).
    seq: u64,
    /// Original length, kept after the payload of a terminal job is released.
    payload_len: u32,
    payload: Vec<u8>,
}

/// Trace of a terminal job (deduplication, `get`, fencing): no payload, lease or reservation.
#[derive(Clone, Copy)]
pub(crate) struct Done {
    pub(crate) fencing_token: u64,
    pub(crate) purge_at: u64,
    /// `created_at` and `scheduled_at` stored as an offset (ms) below `purge_at`; `WIDE` refers to `Shard::wide`.
    pub(crate) created_off: u32,
    pub(crate) scheduled_off: u32,
    pub(crate) attempts: u32,
    pub(crate) max_attempts: u32,
    pub(crate) payload_len: u32,
    pub(crate) channel: ChannelRef,
    pub(crate) partition: Option<Partition>,
    pub(crate) state: JobState,
    pub(crate) priority: u8,
}

const WIDE: u32 = u32::MAX;

impl Job {
    fn channel_id(&self) -> ChannelRef {
        self.channel
    }
}

impl Done {
    pub(crate) fn channel_id(&self) -> ChannelRef {
        self.channel
    }
}

impl Done {
    #[cfg(any(feature = "dense-done", test))]
    pub(crate) const EMPTY: Done = Done {
        fencing_token: 0,
        purge_at: 0,
        created_off: 0,
        scheduled_off: 0,
        attempts: 0,
        max_attempts: 0,
        payload_len: 0,
        channel: ChannelRef::legacy(0),
        partition: None,
        state: JobState::Ready,
        priority: 0,
    };
}

/// Key aligned on 8 bytes: a `u128` forces 16 and bloats the `done` table slot (56 B instead of 64).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "slot64", repr(align(16)))]
pub(crate) struct Id(pub(crate) [u64; 2]);

impl Id {
    fn new(v: u128) -> Self {
        Id([v as u64, (v >> 64) as u64])
    }
    fn get(self) -> u128 {
        self.0[0] as u128 | (self.0[1] as u128) << 64
    }
}

fn offset_below(purge_at: u64, t: u64) -> Option<u32> {
    purge_at
        .checked_sub(t)
        .filter(|d| *d < WIDE as u64)
        .map(|d| d as u32)
}

impl Done {
    /// Also returns the exact timestamps when either does not fit in a u32 offset (rare: > 49 days or after `purge_at`).
    fn from_job(j: &Job, purge_at: u64) -> (Self, Option<(u64, u64)>) {
        let offs = offset_below(purge_at, j.created_at).zip(offset_below(purge_at, j.scheduled_at));
        let (created_off, scheduled_off) = offs.unwrap_or((WIDE, WIDE));
        let d = Done {
            fencing_token: j.fencing_token,
            purge_at,
            created_off,
            scheduled_off,
            attempts: j.attempts,
            max_attempts: j.max_attempts,
            payload_len: j.payload_len,
            channel: j.channel,
            partition: j.partition,
            state: j.state,
            priority: j.priority,
        };
        (d, offs.is_none().then_some((j.created_at, j.scheduled_at)))
    }
}

/// Form of the jobs and of the traces in a snapshot. A trace is written as a job without payload.
#[derive(Clone, Copy)]
enum Form {
    /// Historical form: Legacy channels only (u16).
    Legacy,
    /// Any channel (u32).
    V3,
    /// Any channel (u32), then the partition (u32, `u32::MAX` when it is not known).
    V4(Partitions),
}

impl Form {
    /// Size of an entry without its payload.
    fn entry_len(self) -> usize {
        match self {
            Self::Legacy => 92,
            Self::V3 => 94,
            Self::V4(_) => 98,
        }
    }

    /// `purge_at` is 0 for an active job.
    // `write` and `read` serve for each job and each trace of a snapshot: as calls, they cost 10 to 30 % more instructions.
    #[inline(always)]
    fn write(self, w: &mut Wr, j: &Job, purge_at: u64) {
        w.u128(j.id);
        match self {
            Self::Legacy => w.u16(j.channel.legacy_id().expect("no Exact channel below V3")),
            Self::V3 => w.u32(j.channel.to_wire()),
            Self::V4(_) => w.u32s([j.channel.to_wire(), Partitions::encode(j.partition)]),
        }
        w.u8(j.state as u8);
        w.u8(j.priority);
        w.u32s([j.attempts, j.max_attempts]);
        w.u64s([
            j.fencing_token,
            j.reservation_id,
            j.lease_deadline,
            j.scheduled_at,
            j.created_at,
            j.seq,
            purge_at,
        ]);
        w.u32(j.payload_len);
        w.bytes(&j.payload);
    }

    /// The job, and `purge_at`.
    #[inline(always)]
    fn read(self, r: &mut Rd) -> std::result::Result<(Job, u64), String> {
        let id = r.u128()?;
        let channel = match self {
            Self::Legacy => ChannelRef::legacy(r.u16()?),
            _ => ChannelRef::from_wire(r.u32()?).map_err(|e| format!("snapshot v3: {e}"))?,
        };
        let partition = match self {
            Self::V4(partitions) => partitions.decode(r.u32()?)?,
            _ => None,
        };
        let state = crate::record::state_from(r.u8()?)?;
        let (priority, attempts, max_attempts) = (r.u8()?, r.u32()?, r.u32()?);
        let (fencing_token, reservation_id, lease_deadline) = (r.u64()?, r.u64()?, r.u64()?);
        let (scheduled_at, created_at) = (r.u64()?, r.u64()?);
        let (seq, purge_at, payload_len) = (r.u64()?, r.u64()?, r.u32()?);
        let job = Job {
            id,
            channel,
            partition,
            state,
            priority,
            attempts,
            max_attempts,
            fencing_token,
            reservation_id,
            lease_deadline,
            scheduled_at,
            created_at,
            birth: 0,
            seq,
            payload_len,
            payload: r.bytes()?,
        };
        Ok((job, purge_at))
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct MemReport {
    pub active_jobs: usize,
    pub active_capacity: usize,
    pub done_entries: usize,
    pub done_capacity: usize,
    pub done_entry_size: usize,
    pub done_slot_size: usize,
    pub done_table_bytes: usize,
    pub retention_slices: usize,
    pub retention_entries: usize,
    pub retention_capacity: usize,
    pub retention_bytes: usize,
    pub done_rehashes: u64,
    pub done_rehash_max_us: u64,
    pub done_rehash_total_us: u64,
    pub done_max_probe: u32,
    pub done_shrinks: u64,
    pub done_shrink_max_us: u64,
}

/// What a shard still holds from before the activation of its directory. No partition is known for these jobs: as long as one remains,
/// no partition can leave the shard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unpartitioned {
    pub jobs: usize,
    pub traces: usize,
    /// Earliest date (ms UTC) at which nothing remains, if each job is executed as soon as it is due; 0 when nothing remains.
    pub until: u64,
}

#[derive(Default)]
struct Queue {
    ready: BTreeMap<u8, VecDeque<(u128, u64)>>,
}

const LEASES_COMPACT_MIN: usize = 4096;

type Deadline = Reverse<(u64, u128, u64)>;

/// Exclusive state of a shard. A single thread modifies it: no internal lock.
/// All methods receive `now` (ms UTC) to stay deterministic.
pub struct Shard {
    id: u16,
    cfg: Arc<Config>,
    /// Activated directory only; `None` in every other one.
    held: Option<HeldPartitions>,
    jobs: HashMap<u128, Job>,
    done: DoneTable,
    last_tick: u64,
    /// F-R2: greatest `purge_at` deadline of a terminal trace purged BY THIS PROCESS (the purge is not journaled). A Push created after
    /// a purge carries `created_at >= purge_hw`: the replay of the servers up to 1.4.1, which keep the trace until that Push, would refuse an
    /// earlier date. Local memory of the shard owner, never persisted.
    purge_hw: u64,
    shrink_pending: bool,
    shrink_finished: bool,
    /// Exact timestamps of the rare finished jobs whose offset from `purge_at` does not fit in a u32.
    wide: HashMap<Id, (u64, u64)>,
    queues: HashMap<ChannelRef, Queue>,
    counts: HashMap<ChannelRef, [u64; STATES]>,
    scheduled: BinaryHeap<Deadline>,
    leases: BinaryHeap<Deadline>,
    /// Identifiers of terminal jobs per deadline slice (`purge_at >> RETENTION_SLOT_SHIFT`), in insertion order.
    retention: BTreeMap<u64, VecDeque<u128>>,
    retention_len: usize,
    /// Size of the lease heap beyond which it is compacted (ACKs leave stale entries).
    leases_compact_at: usize,
    next_seq: u64,
    /// Next birth token (u64, never wrapped: exhaustion = creations refused).
    next_birth: u64,
    next_reservation: u64,
    /// AD-5: shard incarnation (0 = historical/tests; the engine only opens a shard with an incarnation >= 1).
    incarnation: u32,
    /// C2.1: false for a shard coming from `recover_shard` (reconstructed state, no established incarnation): worker
    /// operations are refused before any effect until `set_incarnation`.
    recovered_only: bool,
    /// G3-b2-R1: true for a shard configured Balanced or Strict as long as no incarnation is established: admissions
    /// (push) are refused. Distinct from `recovered_only` so as not to change the behavior of "reconstructed state" shards.
    durable_unestablished: bool,
    /// G3-b2-R1: identity of this object (never 0) and recovery context (authority, canonical directory) to which it is bound.
    instance: u64,
    recovery_ctx: Option<Box<(u64, std::path::PathBuf)>>,
    /// True as soon as a fencing token has been issued: the incarnation can no longer be established (G3-a2).
    fence_issued: bool,
    rng: u64,
    counters: Stats,
    became_ready: bool,
    duplicate_answered: bool,
    logging: bool,
    log: LogBatch,
    /// C1 experimental: Push-only capacity controller (None = behavior unchanged) and Pushes admitted in the current batch.
    capacity: Option<Arc<crate::capacity::CapacityController>>,
    pressure: Option<Arc<crate::capacity::ShardPressure>>,
    tickets: Tickets,
    /// Jobs of the sources; `None` in an engine without any source.
    outbox: Option<Box<outbox::Outbox>>,
}

/// Pushes admitted in the current batch, not yet transferred to a `Credit`. If they are dropped before `take_credit`, the abandoned
/// rotation margin is recorded as frozen (diagnostic only: neither `used` nor any return).
struct Tickets {
    n: u64,
    bytes: u64,
    ctl: Option<Arc<crate::capacity::CapacityController>>,
}

impl Drop for Tickets {
    fn drop(&mut self) {
        if self.n > 0 {
            if let Some(c) = &self.ctl {
                c.note_abandoned_tickets(self.n);
            }
        }
    }
}

enum Popped {
    Id(u128),
    Empty,
    OverBudget,
}

/// Identities of `Shard` objects: process counter incremented at construction (never on the command path).
static NEXT_SHARD_INSTANCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

struct PushedJob {
    job_id: u128,
    channel: ChannelRef,
    partition: Option<Partition>,
    priority: u8,
    max_attempts: u32,
    created_at: u64,
    scheduled_at: u64,
    payload: Vec<u8>,
}

impl PushedJob {
    /// The partition is not in the record: it goes beside it.
    fn into_record(self) -> Record {
        match self.channel.legacy_id() {
            Some(channel_id) => Record::Push {
                job_id: self.job_id,
                channel_id,
                priority: self.priority,
                max_attempts: self.max_attempts,
                created_at: self.created_at,
                scheduled_at: self.scheduled_at,
                payload: self.payload,
            },
            None => Record::PushExact {
                job_id: self.job_id,
                channel: self.channel,
                priority: self.priority,
                max_attempts: self.max_attempts,
                created_at: self.created_at,
                scheduled_at: self.scheduled_at,
                payload: self.payload,
            },
        }
    }
}

impl Shard {
    pub fn id(&self) -> u16 {
        self.id
    }

    pub fn new(id: u16, cfg: Arc<Config>) -> Self {
        Self::new_in(None, id, cfg)
    }

    /// Shard of an activated directory when `partitions` is given.
    pub fn new_in(partitions: Option<Partitions>, id: u16, cfg: Arc<Config>) -> Self {
        let durable_unestablished = cfg.storage.durability != crate::config::Durability::Memory;
        Self {
            id,
            cfg,
            held: partitions.map(|all| HeldPartitions::initial(all, id as usize)),
            jobs: HashMap::new(),
            done: DoneTable::default(),
            last_tick: 0,
            purge_hw: 0,
            shrink_pending: false,
            shrink_finished: false,
            wide: HashMap::new(),
            queues: HashMap::new(),
            counts: HashMap::new(),
            scheduled: BinaryHeap::new(),
            leases: BinaryHeap::new(),
            retention: BTreeMap::new(),
            retention_len: 0,
            leases_compact_at: LEASES_COMPACT_MIN,
            next_seq: 1,
            next_birth: 1,
            next_reservation: 1,
            incarnation: 0,
            recovered_only: false,
            durable_unestablished,
            instance: NEXT_SHARD_INSTANCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            recovery_ctx: None,
            fence_issued: false,
            rng: 0x9E37_79B9_7F4A_7C15 ^ ((id as u64 + 1) << 32) ^ now_ms(),
            counters: Stats::default(),
            became_ready: false,
            duplicate_answered: false,
            logging: false,
            log: LogBatch::default(),
            capacity: None,
            pressure: None,
            tickets: Tickets {
                n: 0,
                bytes: 0,
                ctl: None,
            },
            outbox: None,
        }
    }

    pub(crate) fn instance(&self) -> u64 {
        self.instance
    }

    pub(crate) fn recovery_context(&self) -> Option<(u64, &std::path::Path)> {
        self.recovery_ctx.as_deref().map(|(a, p)| (*a, p.as_path()))
    }

    /// Single binding to the recovery context (see `incarnation::file::bind_recovery`).
    pub(crate) fn bind_recovery_context(
        &mut self,
        authority: u64,
        canon: std::path::PathBuf,
    ) -> std::result::Result<(), crate::incarnation::file::EstablishError> {
        if self.recovery_ctx.is_some() {
            return Err(crate::incarnation::file::EstablishError::Corrupt(format!(
                "shard {}: contexte de récupération déjà lié",
                self.id
            )));
        }
        self.recovery_ctx = Some(Box::new((authority, canon)));
        Ok(())
    }

    /// AD-5 (G3-a2): establishes the incarnation by consuming an `IncarnationGrant` bound to this shard. Single 0 → n transition:
    /// refused if the shard already has an incarnation or if a fencing token has already been issued (admissions open).
    pub fn establish_incarnation(
        &mut self,
        grant: crate::incarnation::IncarnationGrant,
    ) -> std::result::Result<(), crate::incarnation::GrantError> {
        use crate::incarnation::GrantError;
        if grant.shard() != self.id {
            return Err(GrantError::ShardMismatch);
        }
        if grant.incarnation() == 0 {
            return Err(GrantError::Zero);
        }
        // G3-b2-R1: a durable grant is only accepted by the Shard object whose state was observed and by the authority
        // to which it was bound; the test grant (instance 0) only exists under `test`/`test-support`.
        if grant.is_durable()
            && !(cfg!(any(test, feature = "test-support")) && grant.instance() == 0)
        {
            if grant.instance() != self.instance {
                return Err(GrantError::ForeignShardInstance);
            }
            if self.recovery_ctx.as_deref().map(|c| c.0) != Some(grant.authority()) {
                return Err(GrantError::ForeignAuthority);
            }
        }
        if !grant.is_durable() && self.cfg.storage.durability != crate::config::Durability::Memory {
            return Err(GrantError::NotDurable);
        }
        if self.incarnation != 0 {
            return Err(GrantError::AlreadyEstablished);
        }
        if self.fence_issued {
            return Err(GrantError::AdmissionsOpen);
        }
        if grant.incarnation() <= self.max_fence_incarnation() {
            return Err(GrantError::NotAboveState);
        }
        self.incarnation = grant.incarnation();
        self.recovered_only = false;
        self.durable_unestablished = false;
        Ok(())
    }

    /// Historical (tests only, `test-support` feature absent from ordinary builds): sets the incarnation without a token.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_incarnation(&mut self, inc: u32) {
        assert!(inc >= 1, "incarnation 0 réservée aux tokens historiques");
        self.incarnation = inc;
        self.recovered_only = false;
        self.durable_unestablished = false;
    }

    /// C2.1: marks the shard as a mere reconstructed state (non-operational) as long as no incarnation is set.
    pub fn mark_recovered_only(&mut self) {
        self.recovered_only = self.incarnation == 0;
    }

    fn require_operational(&self) -> Result<()> {
        if self.recovered_only {
            return Err(EngineError::not_executed(
                ErrorCode::Internal,
                "shard_not_operational",
            ));
        }
        self.require_established()
    }

    /// G3-b2-R1: refuses any external business command (push, claim, ack, nack, extend, cancel) on a durable shard whose
    /// incarnation is not established. Does not cover internal recovery operations (`apply`, `finish_recovery`, `tick`),
    /// which issue neither a fencing token nor a new admission.
    fn require_established(&self) -> Result<()> {
        if self.durable_unestablished {
            return Err(EngineError::not_executed(
                ErrorCode::Internal,
                "shard_not_established",
            ));
        }
        Ok(())
    }

    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }

    /// Memory: random base of the reservation counter, in [1, 2^47). Refused if the shard has already allocated or
    /// recovered a reservation.
    pub fn seed_reservation_counter(&mut self, base: u64) {
        assert!(self.next_reservation == 1 && (1..(1 << 47)).contains(&base));
        self.next_reservation = base;
    }

    /// Greatest incarnation observed in tokens (active and terminal jobs): used for durable establishment.
    pub fn max_fence_incarnation(&self) -> u32 {
        let active = self
            .jobs
            .values()
            .map(|j| crate::incarnation::token_incarnation(j.fencing_token))
            .max()
            .unwrap_or(0);
        let done = self
            .done
            .iter()
            .map(|(_, d)| crate::incarnation::token_incarnation(d.fencing_token))
            .max()
            .unwrap_or(0);
        active.max(done)
    }

    /// Division of an activated directory.
    pub fn partitions(&self) -> Option<Partitions> {
        self.held.as_ref().map(HeldPartitions::partitions)
    }

    /// Partitions of an activated directory that this shard holds.
    pub fn held_partitions(&self) -> Option<&HeldPartitions> {
        self.held.as_ref()
    }

    fn holds(&self, partition: Partition) -> bool {
        self.held.as_ref().is_some_and(|h| h.contains(partition))
    }

    /// Partition of a job or of its trace, when it is known.
    pub fn partition_of(&self, job_id: u128) -> Option<Partition> {
        match self.jobs.get(&job_id) {
            Some(j) => j.partition,
            None => self.done.get(&Id::new(job_id))?.partition,
        }
    }

    /// Jobs and traces created before the activation. Reads the whole shard: not for the normal path.
    pub fn unpartitioned(&self, now: u64) -> Unpartitioned {
        let jobs = &self.cfg.jobs;
        let retention = jobs.completed_retention_ms.min(jobs.dead_retention_ms);
        let mut found = Unpartitioned::default();
        for j in self.jobs.values().filter(|j| j.partition.is_none()) {
            found.jobs += 1;
            let end = j.scheduled_at.max(now).saturating_add(retention);
            found.until = found.until.max(end);
        }
        for (_, d) in self.done.iter().filter(|(_, d)| d.partition.is_none()) {
            found.traces += 1;
            found.until = found.until.max(d.purge_at);
        }
        found
    }

    /// True if the shard contains no job (recovered or not).
    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty() && self.done.len() == 0
    }

    /// Enables emission of WAL records (disabled in memory mode and during replay).
    pub fn set_logging(&mut self, on: bool) {
        self.logging = on;
    }

    /// Records produced since the last call, in application order. The partitions of an activated directory are lost: see `take_batch`.
    pub fn take_log(&mut self) -> Vec<Record> {
        self.take_batch().into_records()
    }

    /// Like `take_log`, in the form that the WAL of any directory accepts.
    pub fn take_batch(&mut self) -> LogBatch {
        std::mem::take(&mut self.log)
    }

    pub fn set_capacity(&mut self, c: Option<Arc<crate::capacity::CapacityController>>) {
        self.pressure = c
            .as_ref()
            .filter(|c| c.pressure_enabled())
            .map(|c| c.pressure_handle(self.id));
        self.tickets.ctl = c.clone();
        self.capacity = c;
    }

    pub fn capacity_ctl(&self) -> Option<&Arc<crate::capacity::CapacityController>> {
        self.capacity.as_ref()
    }

    /// C1c: controller and pressure state of the shard, only if the under-pressure snapshot is active.
    pub fn pressure(
        &self,
    ) -> Option<(
        &Arc<crate::capacity::CapacityController>,
        &Arc<crate::capacity::ShardPressure>,
    )> {
        self.capacity.as_ref().zip(self.pressure.as_ref())
    }

    /// Credit of the Pushes admitted in the batch returned by `take_batch`: to be called right after, with no mutation in between.
    pub fn take_credit(&mut self) -> Option<crate::capacity::Credit> {
        let n = std::mem::take(&mut self.tickets.n);
        let bytes = std::mem::take(&mut self.tickets.bytes);
        self.capacity
            .as_ref()
            .and_then(|c| crate::capacity::Credit::new(c.clone(), n, bytes))
    }

    /// Applies a mutation and journals it: a single path for live and replay.
    fn commit(&mut self, rec: Record) {
        self.commit_in(None, rec)
    }

    fn commit_in(&mut self, partition: Option<Partition>, rec: Record) {
        if !self.logging {
            // Nothing to journal: the payload moves into the job without a copy.
            if let Record::Push {
                job_id,
                channel_id,
                priority,
                max_attempts,
                created_at,
                scheduled_at,
                payload,
            } = rec
            {
                self.insert_pushed(PushedJob {
                    job_id,
                    channel: ChannelRef::legacy(channel_id),
                    partition,
                    priority,
                    max_attempts,
                    created_at,
                    scheduled_at,
                    payload,
                });
            } else if let Record::PushExact {
                job_id,
                channel,
                priority,
                max_attempts,
                created_at,
                scheduled_at,
                payload,
            } = rec
            {
                self.insert_pushed(PushedJob {
                    job_id,
                    channel,
                    partition,
                    priority,
                    max_attempts,
                    created_at,
                    scheduled_at,
                    payload,
                });
            } else {
                self.apply_unchecked(partition, &rec);
            }
            return;
        }
        self.apply_unchecked(partition, &rec);
        self.log.push(rec, partition);
    }

    fn insert_pushed(&mut self, pushed: PushedJob) {
        let PushedJob {
            job_id,
            channel,
            partition,
            priority,
            max_attempts,
            created_at,
            scheduled_at,
            payload,
        } = pushed;
        let birth = self
            .alloc_birth()
            .expect("birth_counter_exhausted : refusé en amont par admit_push");
        let job = Job {
            id: job_id,
            channel,
            partition,
            state: JobState::Ready,
            priority,
            attempts: 0,
            max_attempts,
            fencing_token: 0,
            reservation_id: 0,
            lease_deadline: 0,
            scheduled_at,
            created_at,
            birth,
            seq: 0,
            payload_len: payload.len() as u32,
            payload,
        };
        self.bump(channel, JobState::Ready, 1);
        self.jobs.insert(job_id, job);
        if scheduled_at > created_at {
            self.schedule(job_id, scheduled_at);
        } else {
            self.make_ready(job_id);
        }
    }

    /// Allocates a birth token: checked arithmetic, never wraps around or reuses.
    fn alloc_birth(&mut self) -> std::result::Result<u64, String> {
        let birth = self.next_birth;
        self.next_birth = birth
            .checked_add(1)
            .ok_or_else(|| "birth_counter_exhausted".to_string())?;
        Ok(birth)
    }

    /// Prepares exhaustion: true if one more creation is possible.
    fn can_alloc_birth(&self) -> bool {
        self.next_birth.checked_add(1).is_some()
    }

    #[cfg(any(test, feature = "test-state-hooks"))]
    #[doc(hidden)]
    pub fn force_next_birth(&mut self, v: u64) {
        self.next_birth = v;
    }

    #[doc(hidden)]
    pub fn size_of_job() -> usize {
        std::mem::size_of::<Job>()
    }

    fn drop_done(&mut self, id: u128) {
        if let Some(d) = self.done.remove(&Id::new(id)) {
            if d.created_off == WIDE {
                self.wide.remove(&Id::new(id));
            }
            let c = &mut self.counts.entry(d.channel_id()).or_insert([0; STATES])[d.state as usize];
            *c = c.wrapping_add_signed(-1);
        }
    }

    /// Replays a record (recovery). A Push whose identifier is the one of an active job is refused without any mutation (never a silent
    /// overwrite), except the identical repetition of a Push, which is ignored. The trace of a finished job gives its identifier back.
    pub fn apply(&mut self, rec: &Record) -> std::result::Result<(), String> {
        self.apply_in(None, rec)
    }

    /// Like `apply`, for a push read with its partition. In an activated directory, a push without one was written before the activation.
    pub fn apply_in(
        &mut self,
        partition: Option<Partition>,
        rec: &Record,
    ) -> std::result::Result<(), String> {
        if let Some(p) = partition.filter(|p| !self.holds(*p)) {
            return Err(format!("{p:?} does not belong to shard {}", self.id));
        }
        let push = match rec {
            Record::Push {
                job_id,
                channel_id,
                created_at,
                payload,
                ..
            } => Some((
                *job_id,
                ChannelRef::legacy(*channel_id),
                *created_at,
                payload,
            )),
            Record::PushExact {
                job_id,
                channel,
                created_at,
                payload,
                ..
            } => Some((*job_id, *channel, *created_at, payload)),
            _ => None,
        };
        if let Some((job_id, channel, created_at, payload)) = push {
            if let Some(j) = self.jobs.get(&job_id) {
                if j.channel_id() == channel
                    && j.partition == partition
                    && j.created_at == created_at
                    && j.payload == *payload
                {
                    return Ok(());
                }
                return Err(format!(
                    "replay_conflict: Push job_id={job_id:#x} channel {:?} on an active job of channel {:?}",
                    channel.kind(),
                    j.channel_id().kind()
                ));
            }
            if !self.can_alloc_birth() {
                return Err("birth_counter_exhausted".into());
            }
            // The engine writes a push only when its identifier is free. A trace found here was therefore purged before this record, and only the
            // order of the journal says so: a purge is not journaled, the retention can change at each start, and the clock can go back.
            self.drop_done(job_id);
        }
        self.apply_unchecked(partition, rec);
        Ok(())
    }

    fn apply_unchecked(&mut self, partition: Option<Partition>, rec: &Record) {
        match rec {
            Record::Push {
                job_id,
                channel_id,
                priority,
                max_attempts,
                created_at,
                scheduled_at,
                payload,
            } => {
                self.insert_pushed(PushedJob {
                    job_id: *job_id,
                    channel: ChannelRef::legacy(*channel_id),
                    partition,
                    priority: *priority,
                    max_attempts: *max_attempts,
                    created_at: *created_at,
                    scheduled_at: *scheduled_at,
                    payload: payload.clone(),
                });
            }
            Record::PushExact {
                job_id,
                channel,
                priority,
                max_attempts,
                created_at,
                scheduled_at,
                payload,
            } => {
                self.insert_pushed(PushedJob {
                    job_id: *job_id,
                    channel: *channel,
                    partition,
                    priority: *priority,
                    max_attempts: *max_attempts,
                    created_at: *created_at,
                    scheduled_at: *scheduled_at,
                    payload: payload.clone(),
                });
            }
            Record::Claim {
                job_id,
                reservation_id,
                fencing_token,
                lease_deadline,
            } => {
                let Some(job) = self.jobs.get_mut(job_id) else {
                    return;
                };
                job.attempts += 1;
                job.fencing_token = *fencing_token;
                job.reservation_id = *reservation_id;
                job.lease_deadline = *lease_deadline;
                self.next_reservation = self
                    .next_reservation
                    .max((reservation_id & RESERVATION_MASK) + 1);
                self.set_state(*job_id, JobState::Claimed);
                self.leases
                    .push(Reverse((*lease_deadline, *job_id, *fencing_token)));
            }
            Record::Extend {
                job_id,
                lease_deadline,
            } => {
                let Some(job) = self.jobs.get_mut(job_id) else {
                    return;
                };
                job.lease_deadline = job.lease_deadline.max(*lease_deadline);
                let (deadline, fence) = (job.lease_deadline, job.fencing_token);
                self.leases.push(Reverse((deadline, *job_id, fence)));
            }
            Record::Ack { job_id, at } => {
                if self.jobs.contains_key(job_id) {
                    self.set_state(*job_id, JobState::Completed);
                    self.finish(*job_id, at + self.cfg.jobs.completed_retention_ms);
                }
            }
            Record::Retry {
                job_id,
                at,
                scheduled_at,
            } => {
                let Some(job) = self.jobs.get_mut(job_id) else {
                    return;
                };
                job.lease_deadline = 0;
                job.scheduled_at = *scheduled_at;
                if scheduled_at <= at {
                    self.make_ready(*job_id);
                } else {
                    self.schedule(*job_id, *scheduled_at);
                }
            }
            Record::Dead { job_id, at } => {
                if let Some(job) = self.jobs.get_mut(job_id) {
                    job.lease_deadline = 0;
                    self.set_state(*job_id, JobState::Dead);
                    self.finish(*job_id, at + self.cfg.jobs.dead_retention_ms);
                }
            }
            Record::Cancel { job_id, at } => {
                if self.jobs.contains_key(job_id) {
                    self.set_state(*job_id, JobState::Cancelled);
                    self.finish(*job_id, at + self.cfg.jobs.completed_retention_ms);
                }
            }
        }
    }

    /// End of recovery: reservations of the previous incarnation are invalidated
    /// (journaled) before any new allocation, then jobs are rescheduled.
    pub fn finish_recovery(&mut self, now: u64) {
        let claimed: Vec<u128> = self
            .jobs
            .values()
            .filter(|j| j.state == JobState::Claimed)
            .map(|j| j.id)
            .collect();
        for id in claimed {
            self.retry_or_die(id, Some(0), now);
        }
        self.tick(now);
    }

    /// Next deadline (ms UTC) to process, so as to sleep without polling.
    /// Sizes of internal structures, to diagnose memory:
    /// (jobs, table capacity, retention, leases, scheduled, ready queue entries).
    pub fn sizes(&self) -> [usize; 6] {
        let ready = self
            .queues
            .values()
            .map(|q| q.ready.values().map(|d| d.len()).sum::<usize>())
            .sum();
        [
            self.jobs.len() + self.done.len(),
            self.jobs.capacity() + self.done.capacity(),
            self.retention_len,
            self.leases.len(),
            self.scheduled.len(),
            ready,
        ]
    }

    /// Estimated memory breakdown of terminal jobs and retention (diagnostic).
    pub fn mem_report(&self) -> MemReport {
        let slot = std::mem::size_of::<(Id, Done)>();
        MemReport {
            active_jobs: self.jobs.len(),
            active_capacity: self.jobs.capacity(),
            done_entries: self.done.len(),
            done_capacity: self.done.capacity(),
            done_entry_size: std::mem::size_of::<Done>(),
            done_slot_size: slot,
            done_table_bytes: self.done.table_bytes(),
            done_rehashes: self.done.stats().rehashes,
            done_rehash_max_us: self.done.stats().rehash_max_us,
            done_rehash_total_us: self.done.stats().rehash_total_us,
            done_max_probe: self.done.stats().max_probe,
            done_shrinks: self.done.stats().shrinks,
            done_shrink_max_us: self.done.stats().shrink_max_us,
            retention_slices: self.retention.len(),
            retention_entries: self.retention_len,
            retention_capacity: self.retention.values().map(|q| q.capacity()).sum(),
            retention_bytes: self
                .retention
                .values()
                .map(|q| q.capacity() * 16)
                .sum::<usize>()
                + self.retention.len() * (std::mem::size_of::<VecDeque<u128>>() + 8),
        }
    }

    pub fn next_deadline(&self) -> Option<u64> {
        [
            self.scheduled.peek().map(|Reverse((t, _, _))| *t),
            self.leases.peek().map(|Reverse((t, _, _))| *t),
            self.retention
                .first_key_value()
                .and_then(|(_, q)| q.front())
                .and_then(|id| self.done.get(&Id::new(*id)))
                .map(|d| d.purge_at),
            // Shrinking the `done` table advances one sub-table per tick: we must wake up to finish it.
            self.shrink_pending.then_some(self.last_tick + 1),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// True (and reset) if at least one job became available since the last call.
    pub fn take_ready_flag(&mut self) -> bool {
        std::mem::take(&mut self.became_ready)
    }

    /// True (and reset) if a push has been answered `duplicate: true` since the last call, or if a relay has been answered. These are the only
    /// answers that write nothing and confirm something: a push of an earlier turn, for example, whose record may still be on its way to the disk.
    pub fn take_duplicate_answered(&mut self) -> bool {
        std::mem::take(&mut self.duplicate_answered)
    }

    pub fn tick(&mut self, now: u64) {
        self.last_tick = now;
        while let Some(&Reverse((t, id, seq))) = self.scheduled.peek() {
            if t > now {
                break;
            }
            self.scheduled.pop();
            if self
                .jobs
                .get(&id)
                .is_some_and(|j| j.state == JobState::Scheduled && j.seq == seq)
            {
                self.make_ready(id);
            }
        }
        while let Some(&Reverse((t, id, fence))) = self.leases.peek() {
            if t > now {
                break;
            }
            self.leases.pop();
            let valid = self.jobs.get(&id).is_some_and(|j| {
                j.state == JobState::Claimed && j.lease_deadline == t && j.fencing_token == fence
            });
            if valid {
                self.counters.lease_expirations += 1;
                self.retry_or_die(id, None, now);
            }
        }
        // Slices follow insertion order: an out-of-order deadline may delay a purge
        // (by at most one slice), never advance it.
        while let Some(mut slot) = self.retention.first_entry() {
            let slice = *slot.key();
            let q = slot.get_mut();
            while let Some(&id) = q.front() {
                let purge_at = self.done.get(&Id::new(id)).map(|d| d.purge_at);
                // Entry left by a trace that the replay replaced (identifier reused after its purge): the current
                // trace has its own entry in a later slice, and must neither be removed nor block this one.
                let replaced = purge_at.is_some_and(|t| t >> RETENTION_SLOT_SHIFT != slice);
                if !replaced && purge_at.is_some_and(|t| t > now) {
                    break;
                }
                q.pop_front();
                self.retention_len -= 1;
                if replaced || self.outbox.as_mut().is_some_and(|o| o.postpone(id)) {
                    continue;
                }
                if let Some(d) = self.done.remove(&Id::new(id)) {
                    self.purge_hw = self.purge_hw.max(d.purge_at);
                    if d.created_off == WIDE {
                        self.wide.remove(&Id::new(id));
                    }
                    let c = &mut self.counts.entry(d.channel_id()).or_insert([0; STATES])
                        [d.state as usize];
                    *c = c.wrapping_add_signed(-1);
                }
            }
            if !q.is_empty() {
                break;
            }
            slot.remove();
        }
        if self.leases.len() > self.leases_compact_at {
            self.compact_leases();
        }
        // The table never shrinks by itself: it is reduced when the capacity gap becomes large
        // (rare, so the rehash cost is amortized).
        if self.jobs.capacity() > 4 * self.jobs.len() + 1024 {
            self.jobs.shrink_to(self.jobs.len() * 2 + 1024);
        }
        let was_pending = self.shrink_pending;
        self.shrink_pending = self.done.capacity() > 4 * self.done.len() + 1024
            && self.done.shrink_to(self.done.len() * 2 + 1024);
        self.shrink_finished |= was_pending && !self.shrink_pending;
    }

    /// Forgets a trace whose retention is over.
    fn purge(&mut self, id: u128) {
        if let Some(d) = self.done.get(&Id::new(id)) {
            self.purge_hw = self.purge_hw.max(d.purge_at);
            self.drop_done(id);
        }
    }

    fn compact_leases(&mut self) {
        let jobs = &self.jobs;
        self.leases.retain(|Reverse((t, id, fence))| {
            jobs.get(id).is_some_and(|j| {
                j.state == JobState::Claimed && j.lease_deadline == *t && j.fencing_token == *fence
            })
        });
        self.leases.shrink_to_fit();
        self.leases_compact_at = 2 * self.leases.len() + LEASES_COMPACT_MIN;
    }

    /// True (and reset) when the `done` table shrink has just finished: a good time to give free memory back to the OS.
    pub fn take_shrink_finished(&mut self) -> bool {
        std::mem::take(&mut self.shrink_finished)
    }

    pub fn push(&mut self, req: PushRequest, now: u64) -> Result<PushOutcome> {
        self.push_ref(ChannelRef::legacy(req.channel_id), req, now)
    }

    /// Push to any channel reference (Legacy or Exact). `req.channel_id` is ignored: `channel` is authoritative.
    /// An Exact reference produces a type 8 record; the caller guarantees it comes from the durable CHANNELS registry.
    pub fn push_ref(
        &mut self,
        channel: ChannelRef,
        req: PushRequest,
        now: u64,
    ) -> Result<PushOutcome> {
        self.push_ref_in(None, channel, req, now)
    }

    fn push_ref_in(
        &mut self,
        partition: Option<Partition>,
        channel: ChannelRef,
        req: PushRequest,
        now: u64,
    ) -> Result<PushOutcome> {
        self.start_push(channel, &req, now)?;
        let id = if req.job_id == 0 {
            self.generate_id(now)
        } else {
            req.job_id
        };
        // C2.3 D2-local: a known id (active or retained trace) is only a duplicate within the same channel; otherwise conflict, no effect.
        let known = match self.jobs.get(&id) {
            Some(j) => Some(j.channel_id()),
            None => self.done.get(&Id::new(id)).map(|d| d.channel_id()),
        };
        if let Some(ch) = known {
            if ch != channel {
                return Err(id_conflict());
            }
            self.duplicate_answered = true;
            return Ok(PushOutcome {
                job_id: id,
                duplicate: true,
            });
        }
        self.admit_push(partition, channel, req, id, now)
    }

    /// Marked push: for an automatic identifier (`auto`), an already known identifier is never a duplicate: no
    /// insertion takes place and the request is returned (`Collision`), detection and insertion in the same shard turn.
    pub fn push_marked(&mut self, req: PushRequest, auto: bool, now: u64) -> Result<AutoPush> {
        if !auto {
            return self.push(req, now).map(AutoPush::Done);
        }
        let channel = ChannelRef::legacy(req.channel_id);
        self.start_push(channel, &req, now)?;
        let id = req.job_id;
        if id == 0 || self.jobs.contains_key(&id) || self.done.contains_key(&Id::new(id)) {
            return Ok(AutoPush::Collision(req));
        }
        self.admit_push(None, channel, req, id, now)
            .map(AutoPush::Done)
    }

    /// C2.4-c3: like `push_marked`, for any reference (`req.channel_id` ignored). An already known automatic identifier
    /// is never a duplicate: no insertion, the request is returned (`Collision`).
    pub fn push_ref_marked(
        &mut self,
        channel: ChannelRef,
        req: PushRequest,
        auto: bool,
        now: u64,
    ) -> Result<AutoPush> {
        self.push_in(None, channel, req, auto, now)
    }

    /// Like `push_ref_marked`, for any directory: `partition` is the one of the key, given if and only if the directory is activated.
    pub fn push_in(
        &mut self,
        partition: Option<Partition>,
        channel: ChannelRef,
        req: PushRequest,
        auto: bool,
        now: u64,
    ) -> Result<AutoPush> {
        if !auto {
            return self
                .push_ref_in(partition, channel, req, now)
                .map(AutoPush::Done);
        }
        self.start_push(channel, &req, now)?;
        let id = req.job_id;
        if id == 0 || self.jobs.contains_key(&id) || self.done.contains_key(&Id::new(id)) {
            return Ok(AutoPush::Collision(req));
        }
        self.admit_push(partition, channel, req, id, now)
            .map(AutoPush::Done)
    }

    /// Push of a job without an identifier: `next` supplies candidate identifiers (None = exhausted). An already known candidate
    /// (active or terminal) is discarded, never declared a duplicate; at most `AUTO_ID_ATTEMPTS` candidates are tried.
    pub fn push_auto(
        &mut self,
        req: PushRequest,
        now: u64,
        mut next: impl FnMut() -> Option<u128>,
    ) -> Result<PushOutcome> {
        let channel = ChannelRef::legacy(req.channel_id);
        self.start_push(channel, &req, now)?;
        for _ in 0..AUTO_ID_ATTEMPTS {
            let Some(id) = next() else {
                return Err(EngineError::new(
                    ErrorCode::Internal,
                    "auto_id_counter_exhausted",
                ));
            };
            if id == 0 || self.jobs.contains_key(&id) || self.done.contains_key(&Id::new(id)) {
                continue;
            }
            return self.admit_push(None, channel, req, id, now);
        }
        Err(EngineError::new(ErrorCode::Internal, "auto_id_collisions"))
    }

    /// What every push of a client begins with.
    // This and `check_creation` serve for each push: as calls, they cost it 50 more instructions, 2 %.
    #[inline(always)]
    fn start_push(&mut self, channel: ChannelRef, req: &PushRequest, now: u64) -> Result<()> {
        self.tick(now);
        if self.outbox.as_ref().is_some_and(|o| o.has(channel)) {
            return Err(EngineError::not_executed(
                ErrorCode::BadRequest,
                "channel_of_a_source: its jobs only come from its outbox",
            ));
        }
        if req.payload.len() > self.cfg.limits.max_payload_bytes {
            return Err(EngineError::new(
                ErrorCode::PayloadTooLarge,
                "payload exceeds max_payload_bytes",
            ));
        }
        Ok(())
    }

    /// Refuses a job that this shard cannot create.
    #[inline]
    fn check_creation(&self, partition: Option<Partition>) -> Result<()> {
        let routed = match partition {
            Some(p) => self.holds(p),
            None => self.held.is_none(),
        };
        if !routed {
            return Err(EngineError::not_executed(
                ErrorCode::Internal,
                "partition_not_owned",
            ));
        }
        if !self.can_alloc_birth() {
            return Err(EngineError::new(
                ErrorCode::Internal,
                "birth_counter_exhausted",
            ));
        }
        Ok(())
    }

    fn attempts_or_default(&self, max_attempts: u32) -> u32 {
        if max_attempts == 0 {
            self.cfg.jobs.default_max_attempts
        } else {
            max_attempts
        }
    }

    fn admit_push(
        &mut self,
        partition: Option<Partition>,
        channel: ChannelRef,
        req: PushRequest,
        id: u128,
        now: u64,
    ) -> Result<PushOutcome> {
        self.require_established()?;
        self.check_creation(partition)?;
        // The Exact record (type 8) is 2 bytes longer and a partition takes 4 bytes: the capacity reservation stays exact.
        let extra = 2 * channel.is_exact() as usize + 4 * partition.is_some() as usize;
        if self.jobs.len() + self.done.len() >= self.cfg.limits.max_jobs_per_shard {
            return Err(EngineError::new(
                ErrorCode::Overloaded,
                "shard job limit reached",
            ));
        }
        if self.logging {
            if let Some(c) = &self.capacity {
                // Reservation before any mutation; `commit` is infallible: no rollback to plan for.
                if !c.try_reserve(req.payload.len() + extra) {
                    c.on_refusal(self.id, req.payload.len() + extra);
                    return Err(EngineError::new(
                        ErrorCode::Overloaded,
                        "wal_capacity_exhausted",
                    ));
                }
                self.tickets.n += 1;
                self.tickets.bytes +=
                    crate::capacity::PUSH_FIXED + (req.payload.len() + extra) as u64;
            }
        }
        self.counters.pushed += 1;
        // F-R2: only the creation date is bounded (never the clock, nor leases, retries or retentions). Without a clock step back
        // (`created_at == now`) the record is identical to the old one. Otherwise the intended deadline is kept, except for a delay > 0 which must
        // stay strictly after `created_at`: the Scheduled/Ready state is derived from `scheduled_at > created_at` on replay.
        let created_at = now.max(self.purge_hw);
        let due = now.saturating_add(req.delay_ms);
        let scheduled_at = if created_at == now || req.delay_ms == 0 {
            due
        } else {
            due.max(created_at.saturating_add(1))
        };
        let pushed = PushedJob {
            job_id: id,
            channel,
            partition,
            priority: req.priority,
            max_attempts: self.attempts_or_default(req.max_attempts),
            created_at,
            scheduled_at,
            payload: req.payload,
        };
        self.commit_in(partition, pushed.into_record());
        Ok(PushOutcome {
            job_id: id,
            duplicate: false,
        })
    }

    /// Cap (bytes) on the body of a `ClaimBatch` response or a `Dispatch` frame.
    pub fn claim_response_max_bytes(&self) -> usize {
        self.cfg.limits.claim_response_max_bytes
    }

    pub fn claim(
        &mut self,
        channel_id: u16,
        lease_ms: u32,
        now: u64,
    ) -> Result<Option<ClaimedJob>> {
        self.claim_ref(ChannelRef::legacy(channel_id), lease_ms, now)
    }

    pub fn claim_ref(
        &mut self,
        channel: ChannelRef,
        lease_ms: u32,
        now: u64,
    ) -> Result<Option<ClaimedJob>> {
        self.claim_ref_with(channel, lease_ms, now, |c, payload| ClaimedJob {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
            lease_deadline: c.lease_deadline,
            attempts: c.attempts,
            payload: payload.to_vec(),
        })
    }

    /// Like `claim`, but `f` reads the payload in place: no copy or allocation for the caller.
    pub fn claim_with<R>(
        &mut self,
        channel_id: u16,
        lease_ms: u32,
        now: u64,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<Option<R>> {
        self.claim_ref_with(ChannelRef::legacy(channel_id), lease_ms, now, f)
    }

    pub fn claim_ref_with<R>(
        &mut self,
        channel: ChannelRef,
        lease_ms: u32,
        now: u64,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<Option<R>> {
        // P4-c2 (D866/D867): same cap as ClaimBatch, checked before any mutation, within the owner's turn.
        // A job that cannot be represented stays intact (refusal not executed), never a false empty.
        let budget = self
            .cfg
            .limits
            .claim_response_max_bytes
            .saturating_sub(crate::CLAIM_BODY_HEADER_BYTES);
        match self.claim_ref_budgeted(channel, lease_ms, now, budget, f)? {
            ClaimStep::Claimed(r) => Ok(Some(r)),
            ClaimStep::Empty => Ok(None),
            ClaimStep::OverBudget => Err(EngineError::not_executed(
                ErrorCode::PayloadTooLarge,
                CLAIM_TOO_LARGE_MSG,
            )),
        }
    }

    /// Like `claim_with`, under an encoded-byte budget (`claimed_job_cost`). Selection, budget check
    /// and reservation happen in the same turn; a refusal (`OverBudget`) has no claim effect.
    pub fn claim_budgeted<R>(
        &mut self,
        channel_id: u16,
        lease_ms: u32,
        now: u64,
        budget: usize,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<ClaimStep<R>> {
        self.claim_ref_budgeted(ChannelRef::legacy(channel_id), lease_ms, now, budget, f)
    }

    pub fn claim_ref_budgeted<R>(
        &mut self,
        channel: ChannelRef,
        lease_ms: u32,
        now: u64,
        budget: usize,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<ClaimStep<R>> {
        self.require_operational()?;
        self.tick(now);
        if self.outbox.as_ref().is_some_and(|o| !o.is_open(channel)) {
            return Ok(ClaimStep::Empty);
        }
        let lease_ms = if lease_ms == 0 {
            self.cfg.jobs.default_lease_ms
        } else {
            lease_ms
        }
        .min(self.cfg.jobs.max_lease_ms);
        // Refusal before any effect: the reservation counter never wraps.
        if self.next_reservation > RESERVATION_MASK {
            return Err(EngineError::not_executed(
                ErrorCode::Internal,
                "reservation_counter_exhausted",
            ));
        }
        let id = match self.pop_ready_within(channel, budget) {
            Popped::Id(id) => id,
            Popped::Empty => return Ok(ClaimStep::Empty),
            Popped::OverBudget => return Ok(ClaimStep::OverBudget),
        };

        let Ok(fencing_token) = next_fence(self.jobs[&id].fencing_token, self.incarnation) else {
            // The job becomes ready again with no record or state change: no reservation is created.
            self.make_ready(id);
            return Err(EngineError::not_executed(
                ErrorCode::Internal,
                "fencing_epoch_exhausted",
            ));
        };
        self.fence_issued = true;
        let reservation_id = ((self.id as u64) << 48) | self.next_reservation;
        let lease_deadline = now + lease_ms as u64;
        self.commit(Record::Claim {
            job_id: id,
            reservation_id,
            fencing_token,
            lease_deadline,
        });
        let job = &self.jobs[&id];
        let meta = ClaimMeta {
            job_id: id,
            reservation_id,
            fencing_token,
            lease_deadline,
            attempts: job.attempts,
        };
        let out = f(&meta, &job.payload);
        self.counters.claims += 1;
        if let Some(outbox) = &mut self.outbox {
            outbox.given(channel);
        }
        Ok(ClaimStep::Claimed(out))
    }

    pub fn ack(&mut self, r: Reservation, now: u64) -> Result<()> {
        self.require_operational()?;
        self.tick(now);
        self.validate(&r)?;
        self.commit(Record::Ack {
            job_id: r.job_id,
            at: now,
        });
        self.counters.acks += 1;
        Ok(())
    }

    pub fn nack(&mut self, r: Reservation, kind: NackKind, now: u64) -> Result<()> {
        self.require_operational()?;
        self.tick(now);
        self.validate(&r)?;
        self.counters.nacks += 1;
        match kind {
            NackKind::Fail => self.kill(r.job_id, now),
            NackKind::Retry { delay_ms } => self.retry_or_die(r.job_id, delay_ms, now),
        }
        Ok(())
    }

    /// Renews the lease; returns the new deadline. Never shortens a lease.
    pub fn extend_lease(&mut self, r: Reservation, lease_ms: u32, now: u64) -> Result<u64> {
        self.require_operational()?;
        self.tick(now);
        self.validate(&r)?;
        let lease_ms = if lease_ms == 0 {
            self.cfg.jobs.default_lease_ms
        } else {
            lease_ms
        }
        .min(self.cfg.jobs.max_lease_ms);
        let deadline = self.jobs[&r.job_id]
            .lease_deadline
            .max(now + lease_ms as u64);
        self.commit(Record::Extend {
            job_id: r.job_id,
            lease_deadline: deadline,
        });
        Ok(deadline)
    }

    /// Legacy view. An Exact job is not representable (`channel_id` is a u16): explicit refusal, never truncation.
    pub fn get(&mut self, job_id: u128, now: u64) -> Result<JobView> {
        let v = self.get_ref(job_id, now)?;
        let channel_id = v.channel.legacy_id().ok_or_else(|| {
            EngineError::new(
                ErrorCode::InvalidState,
                "exact channel job is not addressable through the legacy view",
            )
        })?;
        Ok(JobView {
            job_id: v.job_id,
            channel_id,
            state: v.state,
            priority: v.priority,
            attempts: v.attempts,
            max_attempts: v.max_attempts,
            fencing_token: v.fencing_token,
            lease_deadline: v.lease_deadline,
            scheduled_at: v.scheduled_at,
            created_at: v.created_at,
            payload_length: v.payload_length,
        })
    }

    pub fn get_ref(&mut self, job_id: u128, now: u64) -> Result<JobViewRef> {
        self.tick(now);
        if let Some(d) = self.done.get(&Id::new(job_id)) {
            let (created_at, scheduled_at) = self.done_times(Id::new(job_id), d);
            return Ok(JobViewRef {
                job_id,
                channel: d.channel_id(),
                state: d.state,
                priority: d.priority,
                attempts: d.attempts,
                max_attempts: d.max_attempts,
                fencing_token: d.fencing_token,
                lease_deadline: 0,
                scheduled_at,
                created_at,
                payload_length: d.payload_len,
            });
        }
        let j = self.visible(job_id).ok_or_else(not_found)?;
        Ok(JobViewRef {
            job_id: j.id,
            channel: j.channel_id(),
            state: j.state,
            priority: j.priority,
            attempts: j.attempts,
            max_attempts: j.max_attempts,
            fencing_token: j.fencing_token,
            lease_deadline: j.lease_deadline,
            scheduled_at: j.scheduled_at,
            created_at: j.created_at,
            payload_length: j.payload_len,
        })
    }

    pub fn cancel(&mut self, job_id: u128, now: u64) -> Result<()> {
        self.require_established()?;
        self.tick(now);
        let state = match self.visible(job_id) {
            Some(j) => j.state,
            None => self.done.get(&Id::new(job_id)).ok_or_else(not_found)?.state,
        };
        if !matches!(state, JobState::Ready | JobState::Scheduled) {
            return Err(EngineError::new(
                ErrorCode::InvalidState,
                format!("cannot cancel a {state:?} job"),
            ));
        }
        self.commit(Record::Cancel { job_id, at: now });
        Ok(())
    }

    /// Side-effect-free read that also reports the birth token (0 for a terminal trace).
    pub fn observe(&mut self, job_id: u128, now: u64) -> Result<Observation> {
        let view = self.get(job_id, now)?;
        let birth = if self.done.contains_key(&Id::new(job_id)) {
            0
        } else {
            self.jobs.get(&job_id).map_or(0, |j| j.birth)
        };
        Ok(Observation {
            view,
            incarnation: self.incarnation,
            birth,
        })
    }

    /// Cancellation conditioned on the observed identity: comparison and mutation in the same shard turn. A stale
    /// token (other incarnation, other birth, other channel, vanished job) never mutates.
    pub fn cancel_if(&mut self, obs: &Observation, now: u64) -> Result<()> {
        self.cancel_if_inner(
            obs.view.job_id,
            obs.incarnation,
            obs.birth,
            ChannelRef::legacy(obs.view.channel_id),
            now,
        )
    }

    /// Read of the job within the `(channel, job_id)` scope: a job of another channel is treated as absent from this scope.
    pub fn observe_ref(
        &mut self,
        channel: ChannelRef,
        job_id: u128,
        now: u64,
    ) -> Result<ObservationRef> {
        let view = self.get_ref(job_id, now)?;
        if view.channel != channel {
            return Err(not_found());
        }
        let birth = if self.done.contains_key(&Id::new(job_id)) {
            0
        } else {
            self.jobs.get(&job_id).map_or(0, |j| j.birth)
        };
        Ok(ObservationRef {
            view,
            incarnation: self.incarnation,
            birth,
        })
    }

    pub fn cancel_if_ref(&mut self, obs: &ObservationRef, now: u64) -> Result<()> {
        self.cancel_if_inner(
            obs.view.job_id,
            obs.incarnation,
            obs.birth,
            obs.view.channel,
            now,
        )
    }

    fn cancel_if_inner(
        &mut self,
        job_id: u128,
        incarnation: u32,
        birth: u64,
        channel: ChannelRef,
        now: u64,
    ) -> Result<()> {
        self.require_established()?;
        self.tick(now);
        let changed = |why: &str| IdentityError::IdentityChanged.into_engine_error(why);
        if incarnation != self.incarnation {
            return Err(changed("shard incarnation differs from the observation"));
        }
        let state = match self.visible(job_id) {
            Some(j) => {
                if birth == 0 || j.birth != birth || j.channel_id() != channel {
                    return Err(changed(
                        "job was recreated or replaced since the observation",
                    ));
                }
                j.state
            }
            None => match self.done.get(&Id::new(job_id)) {
                Some(d) => d.state,
                None if birth == 0 => return Err(not_found()),
                None => return Err(changed("observed job no longer exists")),
            },
        };
        if !matches!(state, JobState::Ready | JobState::Scheduled) {
            return Err(EngineError::new(
                ErrorCode::InvalidState,
                format!("cannot cancel a {state:?} job"),
            ));
        }
        self.commit(Record::Cancel { job_id, at: now });
        Ok(())
    }

    pub fn stats(&mut self, channel_id: Option<u16>, now: u64) -> Stats {
        self.stats_ref(channel_id.map(ChannelRef::legacy), now)
    }

    /// `None` aggregates all channels, Legacy and Exact.
    pub fn stats_ref(&mut self, channel_id: Option<ChannelRef>, now: u64) -> Stats {
        self.tick(now);
        let mut s = self.counters;
        let mut add = |c: &[u64; STATES]| {
            s.ready += c[JobState::Ready as usize];
            s.claimed += c[JobState::Claimed as usize];
            s.completed += c[JobState::Completed as usize];
            s.scheduled += c[JobState::Scheduled as usize];
            s.dead += c[JobState::Dead as usize];
            s.cancelled += c[JobState::Cancelled as usize];
        };
        match channel_id {
            Some(ch) => self.counts.get(&ch).into_iter().for_each(&mut add),
            None => self.counts.values().for_each(&mut add),
        }
        if let Some(outbox) = &self.outbox {
            s.scheduled -= outbox.held_in(channel_id);
        }
        s
    }

    /// Complete shard state (jobs, active reservations, fencing tokens, deadlines).
    /// The cumulative `Stats` counters are not persisted.
    ///
    /// C2.4-c2 / D88: a shard without any Exact job produces exactly the historical format (byte for byte). As soon as an Exact job exists
    /// (active or terminal trace), the blob is a distinct V3 format: it starts with `SNAPSHOT_V3_SENTINEL` (most significant byte 0xFF, impossible
    /// for a `next_reservation` <= 2^48) and each channel reference is written there in 4 bytes (`ChannelRef::to_wire`).
    ///
    /// An activated directory always uses V4: `SNAPSHOT_V4_SENTINEL`, the partitions that have moved (`HeldPartitions::write`), then V3 with
    /// the partition of each job after its channel (u32, `u32::MAX` when it is not known).
    pub fn encode_snapshot(&self) -> Vec<u8> {
        let (form, header) = match &self.held {
            Some(held) => (Form::V4(held.partitions()), 32 + held.len_encoded()),
            None if self.has_exact() => (Form::V3, 32),
            None => (Form::Legacy, 24),
        };
        let count = self.jobs.len() + self.done.len();
        let payloads: usize = self.jobs.values().map(|j| j.payload.len()).sum();
        let expected = header + form.entry_len() * count + payloads;
        let mut w = Wr(Vec::with_capacity(expected));
        if let Some(held) = &self.held {
            w.u64(SNAPSHOT_V4_SENTINEL);
            held.write(&mut w);
        } else if matches!(form, Form::V3) {
            w.u64(SNAPSHOT_V3_SENTINEL);
        }
        w.u64(self.next_reservation);
        w.u64(self.next_seq);
        w.u64(count as u64);
        for (id, d) in self.done.iter() {
            form.write(&mut w, &self.trace(id, d), d.purge_at);
        }
        for j in self.jobs.values() {
            form.write(&mut w, j, 0);
        }
        debug_assert_eq!(w.0.len(), expected);
        w.0
    }

    /// Trace in the form of a job, for a snapshot.
    fn trace(&self, id: Id, d: &Done) -> Job {
        let (created_at, scheduled_at) = self.done_times(id, d);
        Job {
            id: id.get(),
            channel: d.channel,
            partition: d.partition,
            state: d.state,
            priority: d.priority,
            attempts: d.attempts,
            max_attempts: d.max_attempts,
            fencing_token: d.fencing_token,
            reservation_id: 0,
            lease_deadline: 0,
            scheduled_at,
            created_at,
            birth: 0,
            seq: 0,
            payload_len: d.payload_len,
            payload: Vec::new(),
        }
    }

    /// True if the blob is in V3 format (4-byte channel references, Exact possible).
    pub fn snapshot_blob_is_v3(data: &[u8]) -> bool {
        Self::snapshot_starts_with(data, SNAPSHOT_V3_SENTINEL)
    }

    fn snapshot_starts_with(data: &[u8], sentinel: u64) -> bool {
        data.starts_with(&sentinel.to_le_bytes())
    }

    /// Largest payload held by an active job (Ready, Scheduled, Claimed): `(job_id, bytes)`.
    /// Used to check the compatibility of a recovered state with the current limits (no content exposed).
    pub fn largest_job_payload(&self) -> Option<(u128, usize)> {
        self.jobs
            .iter()
            .map(|(id, j)| (*id, j.payload.len()))
            .max_by_key(|(id, n)| (*n, std::cmp::Reverse(*id)))
    }

    /// True if at least one job (active or terminal trace) carries an Exact reference.
    pub fn has_exact(&self) -> bool {
        self.counts
            .iter()
            .any(|(c, n)| c.is_exact() && n.iter().any(|&x| x != 0))
    }

    /// Exact references carried by at least one job, without duplicates, sorted.
    pub fn exact_channels(&self) -> Vec<ChannelRef> {
        let mut v: Vec<_> = self
            .counts
            .iter()
            .filter(|(c, n)| c.is_exact() && n.iter().any(|&x| x != 0))
            .map(|(c, _)| *c)
            .collect();
        v.sort();
        v
    }

    pub fn from_snapshot(
        id: u16,
        cfg: Arc<Config>,
        data: &[u8],
    ) -> std::result::Result<Self, String> {
        Self::from_snapshot_in(None, id, cfg, data)
    }

    /// Like `from_snapshot`, for a shard of an activated directory when `partitions` is given. It reads V4, and the formats of the snapshots
    /// made before the activation: their jobs have no known partition.
    pub fn from_snapshot_in(
        partitions: Option<Partitions>,
        id: u16,
        cfg: Arc<Config>,
        data: &[u8],
    ) -> std::result::Result<Self, String> {
        let mut shard = Self::new_in(partitions, id, cfg);
        let mut r = Rd(data);
        // The forms older than V4 were written before the activation of the directory.
        let mut form = Form::Legacy;
        if Self::snapshot_blob_is_v3(data) {
            r.u64()?;
            form = Form::V3;
        } else if Self::snapshot_starts_with(data, SNAPSHOT_V4_SENTINEL) {
            r.u64()?;
            let all = partitions.ok_or("snapshot v4: this directory has no partitions")?;
            let held = HeldPartitions::read(all, id as usize, &mut r);
            shard.held = Some(held.map_err(|e| format!("snapshot v4: {e}"))?);
            form = Form::V4(all);
        }
        shard.next_reservation = r.u64()?;
        shard.next_seq = r.u64()?;
        let n = r.u64()?;
        let mut jobs = Vec::new();
        for _ in 0..n {
            let (j, purge_at) = form.read(&mut r)?;
            if let Some(p) = j.partition.filter(|p| !shard.holds(*p)) {
                return Err(format!("snapshot v4: {p:?} does not belong to shard {id}"));
            }
            jobs.push((j, purge_at));
        }
        r.finish()?;
        // FIFO order is restored thanks to the sequence number.
        jobs.sort_by_key(|(j, _)| j.seq);
        shard.insert_entries(jobs)?;
        Ok(shard)
    }

    /// Adds jobs and traces that the shard does not have, with their `purge_at`. The jobs are in the order of their `seq`.
    fn insert_entries(&mut self, entries: Vec<(Job, u64)>) -> std::result::Result<(), String> {
        let mut expiring = Vec::new();
        for (mut j, purge_at) in entries {
            let (id, seq, ch, prio) = (j.id, j.seq, j.channel_id(), j.priority);
            self.bump(ch, j.state, 1);
            match j.state {
                JobState::Ready => self
                    .queues
                    .entry(ch)
                    .or_default()
                    .ready
                    .entry(prio)
                    .or_default()
                    .push_back((id, seq)),
                JobState::Scheduled => self.wake_at(j.scheduled_at, id, seq),
                JobState::Claimed => {
                    self.leases
                        .push(Reverse((j.lease_deadline, id, j.fencing_token)))
                }
                _ => {
                    self.insert_done(id, &j, purge_at);
                    expiring.push((purge_at, id));
                    continue;
                }
            }
            j.birth = self.alloc_birth()?;
            self.jobs.insert(id, j);
        }
        expiring.sort_unstable();
        for (purge_at, id) in expiring {
            self.expire_at(id, purge_at);
        }
        Ok(())
    }

    fn validate(&self, r: &Reservation) -> Result<()> {
        let Some(j) = self.jobs.get(&r.job_id) else {
            let finished = self.done.contains_key(&Id::new(r.job_id));
            return Err(if finished || self.may_have_left(r) {
                stale()
            } else {
                not_found()
            });
        };
        if j.state != JobState::Claimed
            || j.reservation_id != r.reservation_id
            || j.fencing_token != r.fencing_token
        {
            return Err(stale());
        }
        Ok(())
    }

    fn retry_or_die(&mut self, id: u128, delay_ms: Option<u64>, now: u64) {
        let (attempts, max, channel) = {
            let j = &self.jobs[&id];
            (j.attempts, j.max_attempts, j.channel)
        };
        if attempts >= max {
            self.kill(id, now);
            return;
        }
        let delay = delay_ms.unwrap_or_else(|| self.backoff(attempts));
        let mut scheduled_at = now.saturating_add(delay);
        if self.outbox.as_ref().is_some_and(|o| o.has(channel)) {
            // The worker chooses the delay: the job must not look like a held one.
            scheduled_at = scheduled_at.min(HELD - 1);
        }
        self.commit(Record::Retry {
            job_id: id,
            at: now,
            scheduled_at,
        });
    }

    fn kill(&mut self, id: u128, now: u64) {
        self.commit(Record::Dead {
            job_id: id,
            at: now,
        });
    }

    fn insert_done(&mut self, id: u128, j: &Job, purge_at: u64) {
        let (d, wide) = Done::from_job(j, purge_at);
        if let Some(t) = wide {
            self.wide.insert(Id::new(id), t);
        }
        self.done.insert(Id::new(id), d);
    }

    fn done_times(&self, id: Id, d: &Done) -> (u64, u64) {
        if d.created_off == WIDE {
            return self.wide[&id];
        }
        (
            d.purge_at - d.created_off as u64,
            d.purge_at - d.scheduled_off as u64,
        )
    }

    fn expire_at(&mut self, id: u128, purge_at: u64) {
        self.retention
            .entry(purge_at >> RETENTION_SLOT_SHIFT)
            .or_default()
            .push_back(id);
        self.retention_len += 1;
    }

    fn finish(&mut self, id: u128, purge_at: u64) {
        // The terminal job leaves the active jobs table: only the trace (deduplication, fencing) is kept.
        let j = self.jobs.remove(&id).unwrap();
        self.insert_done(id, &j, purge_at);
        self.expire_at(id, purge_at);
        if let Some(outbox) = &mut self.outbox {
            outbox.ended(id, j.channel, j.state);
        }
    }

    /// `attempt` = number of attempts already made (>= 1).
    fn backoff(&mut self, attempt: u32) -> u64 {
        let r = &self.cfg.jobs.retry;
        let raw = match r.strategy {
            BackoffStrategy::Immediate => return 0,
            BackoffStrategy::Fixed => r.base_delay_ms,
            BackoffStrategy::Exponential => r
                .base_delay_ms
                .saturating_mul(1u64 << (attempt.saturating_sub(1)).min(32)),
        };
        let delay = raw.min(r.max_delay_ms);
        let jitter = r.jitter;
        let frac = (self.next_rand() >> 11) as f64 / (1u64 << 53) as f64;
        (delay as f64 * (1.0 - jitter * frac)) as u64
    }

    fn schedule(&mut self, id: u128, at: u64) {
        let seq = self.bump_seq();
        self.set_state(id, JobState::Scheduled);
        self.jobs.get_mut(&id).unwrap().seq = seq;
        self.wake_at(at, id, seq);
    }

    /// A held job is never due: it must not leave an entry for ever in the heap when it is released.
    fn wake_at(&mut self, at: u64, id: u128, seq: u64) {
        if at < HELD {
            self.scheduled.push(Reverse((at, id, seq)));
        }
    }

    fn make_ready(&mut self, id: u128) {
        let seq = self.bump_seq();
        self.set_state(id, JobState::Ready);
        let job = self.jobs.get_mut(&id).unwrap();
        job.seq = seq;
        let (ch, prio) = (job.channel_id(), job.priority);
        self.queues
            .entry(ch)
            .or_default()
            .ready
            .entry(prio)
            .or_default()
            .push_back((id, seq));
        self.became_ready = true;
    }

    /// Removes the next ready job if its encoded cost fits in `budget`. The head is examined only
    /// once: if it does not fit (or if its cost overflows), it stays in place, with no effect.
    fn pop_ready_within(&mut self, channel: ChannelRef, budget: usize) -> Popped {
        let Some(queue) = self.queues.get_mut(&channel) else {
            return Popped::Empty;
        };
        loop {
            let Some(mut entry) = queue.ready.last_entry() else {
                return Popped::Empty;
            };
            let Some(&(id, seq)) = entry.get().front() else {
                entry.remove();
                continue;
            };
            match self.jobs.get(&id) {
                Some(j) if j.state == JobState::Ready && j.seq == seq => {
                    if budget != usize::MAX
                        && !claimed_job_cost(j.payload.len()).is_some_and(|c| c <= budget)
                    {
                        return Popped::OverBudget;
                    }
                }
                _ => {
                    entry.get_mut().pop_front();
                    if entry.get().is_empty() {
                        entry.remove();
                    }
                    continue;
                }
            }
            entry.get_mut().pop_front();
            if entry.get().is_empty() {
                entry.remove();
            }
            return Popped::Id(id);
        }
    }

    fn set_state(&mut self, id: u128, new: JobState) {
        let job = self.jobs.get_mut(&id).unwrap();
        let (ch, old) = (job.channel_id(), job.state);
        job.state = new;
        self.bump(ch, old, -1);
        self.bump(ch, new, 1);
    }

    fn bump(&mut self, ch: ChannelRef, state: JobState, delta: i64) {
        let c = &mut self.counts.entry(ch).or_insert([0; STATES])[state as usize];
        *c = c.wrapping_add_signed(delta);
    }

    fn bump_seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    fn next_rand(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    fn generate_id(&mut self, now: u64) -> u128 {
        loop {
            let id = ((self.next_rand() as u128) << 64) | (self.next_rand() ^ now) as u128;
            if id != 0 && !self.jobs.contains_key(&id) && !self.done.contains_key(&Id::new(id)) {
                return id;
            }
        }
    }
}

fn stale() -> EngineError {
    EngineError::new(
        ErrorCode::StaleReservation,
        "reservation is no longer active",
    )
}

/// Provisional encoding (D7 trade-off): no new code on the wire; `BadRequest` with a stable message prefix.
pub const ID_CONFLICT_MSG: &str =
    "id_conflict: job_id already used in this shard by another channel";

fn id_conflict() -> EngineError {
    debug_assert!(ID_CONFLICT_MSG.starts_with(IdentityError::IdConflict.prefix()));
    EngineError::new(ErrorCode::BadRequest, ID_CONFLICT_MSG)
}

fn not_found() -> EngineError {
    EngineError::new(ErrorCode::NotFound, "job not found")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BackoffStrategy;

    /// C2.4-c1 / D67: sizes of the real types (`--nocapture`). This is not an RSS measurement.
    #[test]
    fn real_type_sizes_with_channel_ref() {
        use std::mem::{align_of, size_of};
        let slot = Shard::new(0, Arc::new(Config::default()))
            .mem_report()
            .done_slot_size;
        println!(
            "SIZES Job={} (align {}) Done={} (align {}) (Id,Done)={} done_slot_size={} ready_key(u128,u64)={} ChannelRef={} queues_key(u16)={}",
            size_of::<Job>(), align_of::<Job>(), size_of::<Done>(), align_of::<Done>(), size_of::<(Id, Done)>(), slot,
            size_of::<(u128, u64)>(), size_of::<ChannelRef>(), size_of::<u16>()
        );
        assert!(
            size_of::<Job>() <= 128 && size_of::<Done>() <= 48,
            "régression de taille par rapport aux références mesurées en R5"
        );
    }

    fn shard_with(f: impl FnOnce(&mut Config)) -> Shard {
        let mut cfg = Config::default();
        cfg.jobs.retry.jitter = 0.0;
        f(&mut cfg);
        Shard::new(0, Arc::new(cfg))
    }

    fn push(id: u128, prio: u8, delay: u64) -> PushRequest {
        PushRequest {
            job_id: id,
            channel_id: 1,
            priority: prio,
            max_attempts: 0,
            delay_ms: delay,
            partition_key: vec![],
            payload: id.to_le_bytes().to_vec(),
        }
    }

    fn res(c: &ClaimedJob) -> Reservation {
        Reservation {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
        }
    }

    #[test]
    fn fifo_with_priorities() {
        let mut s = shard_with(|_| {});
        for (id, p) in [(1, 0), (2, 0), (3, 9)] {
            s.push(push(id, p, 0), 0).unwrap();
        }
        let order: Vec<u128> = (0..3)
            .map(|_| s.claim(1, 0, 0).unwrap().unwrap().job_id)
            .collect();
        assert_eq!(order, vec![3, 1, 2]);
        assert!(s.claim(1, 0, 0).unwrap().is_none());
    }

    #[test]
    fn push_is_idempotent() {
        let mut s = shard_with(|_| {});
        assert!(!s.push(push(7, 0, 0), 0).unwrap().duplicate);
        assert!(s.push(push(7, 0, 0), 0).unwrap().duplicate);
        assert_eq!(s.stats(Some(1), 0).ready, 1);
    }

    #[test]
    fn stale_fencing_token_is_rejected_after_expiry() {
        let mut s = shard_with(|c| c.jobs.retry.strategy = BackoffStrategy::Immediate);
        s.push(push(1, 0, 0), 0).unwrap();
        let old = s.claim(1, 1000, 0).unwrap().unwrap();
        // The lease expires: the job is re-assigned with a higher token.
        let new = s.claim(1, 1000, 1000).unwrap().unwrap();
        assert!(new.fencing_token > old.fencing_token);
        assert_eq!(
            s.ack(res(&old), 1001).unwrap_err().code,
            ErrorCode::StaleReservation
        );
        s.ack(res(&new), 1001).unwrap();
        assert_eq!(s.get(1, 1001).unwrap().state, JobState::Completed);
        assert_eq!(s.stats(None, 1001).lease_expirations, 1);
    }

    #[test]
    fn extend_lease_prevents_expiry() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 1000, 0).unwrap().unwrap();
        assert_eq!(s.extend_lease(res(&c), 5000, 900).unwrap(), 5900);
        assert_eq!(s.get(1, 2000).unwrap().state, JobState::Claimed);
        s.ack(res(&c), 2000).unwrap();
    }

    #[test]
    fn scheduled_job_becomes_ready_at_deadline() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 500), 0).unwrap();
        assert_eq!(s.next_deadline(), Some(500));
        assert!(s.claim(1, 0, 499).unwrap().is_none());
        assert!(s.claim(1, 0, 500).unwrap().is_some());
    }

    #[test]
    fn nack_applies_exponential_backoff_then_dies() {
        let mut s = shard_with(|c| {
            c.jobs.retry.base_delay_ms = 100;
            c.jobs.default_max_attempts = 3;
        });
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        s.nack(res(&c), NackKind::Retry { delay_ms: None }, 0)
            .unwrap();
        assert_eq!(s.get(1, 0).unwrap().scheduled_at, 100);
        assert!(s.claim(1, 0, 99).unwrap().is_none());
        let c = s.claim(1, 0, 100).unwrap().unwrap();
        s.nack(res(&c), NackKind::Retry { delay_ms: None }, 100)
            .unwrap();
        assert_eq!(s.get(1, 100).unwrap().scheduled_at, 300);
        let c = s.claim(1, 0, 300).unwrap().unwrap();
        s.nack(res(&c), NackKind::Retry { delay_ms: None }, 300)
            .unwrap();
        assert_eq!(s.get(1, 300).unwrap().state, JobState::Dead);
        assert_eq!(s.stats(None, 300).dead, 1);
    }

    #[test]
    fn cancel_only_before_claim() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        s.push(push(2, 0, 0), 0).unwrap();
        s.cancel(1, 0).unwrap();
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        assert_eq!(c.job_id, 2);
        assert_eq!(s.cancel(2, 0).unwrap_err().code, ErrorCode::InvalidState);
        assert!(s.claim(1, 0, 0).unwrap().is_none());
    }

    #[test]
    fn limits_and_retention() {
        let mut s = shard_with(|c| {
            c.limits.max_jobs_per_shard = 1;
            c.limits.max_payload_bytes = 4;
            c.jobs.completed_retention_ms = 10;
        });
        let mut big = push(1, 0, 0);
        big.payload = vec![0; 5];
        assert_eq!(s.push(big, 0).unwrap_err().code, ErrorCode::PayloadTooLarge);
        let mut small = push(1, 0, 0);
        small.payload = vec![];
        s.push(small, 0).unwrap();
        let mut second = push(2, 0, 0);
        second.payload = vec![];
        assert_eq!(s.push(second, 0).unwrap_err().code, ErrorCode::Overloaded);
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        s.ack(res(&c), 0).unwrap();
        assert_eq!(s.get(1, 9).unwrap().state, JobState::Completed);
        assert_eq!(s.get(1, 10).unwrap_err().code, ErrorCode::NotFound);
    }

    /// After a large purge, the `done` table keeps shrinking without activity: `next_deadline` wakes the shard
    /// until `tick` has nothing left to shrink.
    #[test]
    fn done_table_shrinks_completely_after_large_purge() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        for id in 1..=100_000u128 {
            s.push(push(id, 0, 0), 0).unwrap();
            let c = s.claim(1, 0, 0).unwrap().unwrap();
            s.ack(res(&c), 0).unwrap();
        }
        let full = s.done.capacity();
        assert!(full >= 100_000);
        let mut now = 1000;
        let mut wakes = 0;
        s.tick(now);
        while s.shrink_pending {
            assert_eq!(s.next_deadline(), Some(now + 1));
            now += 1;
            s.tick(now);
            wakes += 1;
            assert!(wakes < 1000, "la réduction ne converge pas");
        }
        assert!(s.take_shrink_finished());
        assert!(!s.take_shrink_finished());
        assert_eq!(s.done.len(), 0);
        assert!(
            s.done.capacity() <= 4 * 1024,
            "capacité résiduelle {} (avant : {full})",
            s.done.capacity()
        );
    }

    /// An identifier reused after the purge of its first trace, then replayed: the entry of the replaced trace must not
    /// block the purge of the later slices, nor remove the current trace early.
    #[test]
    fn identifier_reused_after_purge_does_not_block_retention_after_replay() {
        let mut live = shard_with(|c| {
            c.jobs.completed_retention_ms = 1000;
            c.jobs.dead_retention_ms = 100_000;
        });
        live.set_logging(true);
        let mut records = vec![];
        for (id, at, dead) in [(1u128, 0, false), (1, 2000, true), (2, 2100, false)] {
            live.tick(at);
            assert!(!live.push(push(id, 0, 0), at).unwrap().duplicate);
            let c = live.claim(1, 0, at).unwrap().unwrap();
            if dead {
                live.nack(res(&c), NackKind::Fail, at).unwrap();
            } else {
                live.ack(res(&c), at).unwrap();
            }
            records.extend(live.take_log());
        }
        assert_eq!(records.len(), 9, "push, claim, end, three times");
        let mut s = Shard::new(0, live.cfg.clone());
        for r in &records {
            s.apply(r).unwrap();
        }
        s.finish_recovery(2200);
        for sh in [&mut live, &mut s] {
            sh.tick(50_000);
            assert_eq!(sh.done.len(), 1, "only the failed job is still retained");
            assert_eq!(sh.retention_len, 1);
            assert_eq!(sh.get(1, 50_000).unwrap().state, JobState::Dead);
            sh.tick(102_000);
            assert_eq!((sh.done.len(), sh.retention_len), (0, 0));
            assert!(sh.retention.is_empty());
        }
    }

    #[test]
    fn restored_terminal_job_expires_at_its_exact_deadline() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        for id in 1..=3 {
            s.push(push(id, 0, 0), 100 * id as u64).unwrap();
            let c = s.claim(1, 0, 100 * id as u64).unwrap().unwrap();
            s.ack(res(&c), 100 * id as u64).unwrap();
        }
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        for id in 1..=3u128 {
            let due = 100 * id as u64 + 1000;
            assert_eq!(
                r.get(id, due - 1).unwrap().state,
                JobState::Completed,
                "job {id} purgé trop tôt"
            );
            if id == 1 {
                assert_eq!(r.get(1, due).unwrap_err().code, ErrorCode::NotFound);
            }
        }
        assert_eq!(r.get(2, 1200).unwrap_err().code, ErrorCode::NotFound);
        assert_eq!(r.get(3, 1300).unwrap_err().code, ErrorCode::NotFound);
    }

    #[test]
    fn terminal_job_keeps_payload_length_but_not_payload() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        let len = s.get(1, 0).unwrap().payload_length;
        assert!(len > 0);
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        s.ack(res(&c), 0).unwrap();
        assert_eq!(s.get(1, 1).unwrap().payload_length, len);
        assert!(!s.jobs.contains_key(&1));
        let restored = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        assert_eq!(restored.done.get(&Id::new(1)).unwrap().payload_len, len);
    }

    /// Size guard. Reference 56 bytes up to C2.4-b; 64 with 32-bit `ChannelRef` (D60: +8 B overhead accepted, measured).
    #[test]
    fn done_slot_is_64_bytes_with_channel_ref() {
        assert_eq!(std::mem::size_of::<(Id, Done)>(), 64);
    }

    #[test]
    fn offsets_switch_to_wide_exactly_at_u32_max() {
        assert_eq!(
            offset_below(10_000_000_000, 10_000_000_000 - (WIDE as u64 - 1)),
            Some(WIDE - 1)
        );
        assert_eq!(
            offset_below(10_000_000_000, 10_000_000_000 - WIDE as u64),
            None
        );
        assert_eq!(offset_below(5, 6), None);
        assert_eq!(offset_below(5, 5), Some(0));
    }

    #[test]
    fn schedule_after_purge_deadline_stays_exact_through_snapshot_and_purge() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        // Cancelled before its deadline, which falls after `purge_at`.
        s.push(push(2, 0, 10_000_000), 5).unwrap();
        s.cancel(2, 5).unwrap();
        assert_eq!(s.wide.len(), 1);
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        for sh in [&mut s, &mut r] {
            let v = sh.get(2, 6).unwrap();
            assert_eq!((v.created_at, v.scheduled_at), (5, 10_000_005));
        }
        assert_eq!(r.wide.len(), 1);
        assert_eq!(r.get(2, 1005).unwrap_err().code, ErrorCode::NotFound);
        assert!(r.wide.is_empty());
    }

    #[test]
    fn job_completed_more_than_u32_ms_after_creation_stays_exact() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        let late = 60 * 24 * 3600 * 1000u64;
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 0, late).unwrap().unwrap();
        s.ack(res(&c), late).unwrap();
        assert_eq!(s.wide.len(), 1);
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        for sh in [&mut s, &mut r] {
            let v = sh.get(1, late + 1).unwrap();
            assert_eq!((v.created_at, v.scheduled_at), (0, 0));
        }
        assert_eq!(r.get(1, late + 1000).unwrap_err().code, ErrorCode::NotFound);
        assert!(r.wide.is_empty());
    }

    // ---- C2.1: incarnation, counters, automatic identifiers ----

    #[test]
    fn c21_old_reservation_rejected_across_incarnations_without_mutation() {
        // Two "startups" without a Claim record: same job, same reservation counter, different incarnations.
        for op in 0..4 {
            let mut old = shard_with(|_| {});
            old.set_incarnation(1);
            old.push(push(7, 0, 0), 0).unwrap();
            let t1 = old.claim(1, 60_000, 0).unwrap().unwrap();
            let mut new = shard_with(|_| {});
            new.set_incarnation(2);
            new.push(push(7, 0, 0), 0).unwrap();
            let t2 = new.claim(1, 60_000, 0).unwrap().unwrap();
            assert_eq!(
                t1.reservation_id, t2.reservation_id,
                "précondition : même réservation (compteur identique)"
            );
            assert_ne!(t1.fencing_token, t2.fencing_token);
            assert_eq!(t2.fencing_token >> 32, 2);
            let before = new.get(7, 1).unwrap();
            let r = match op {
                0 => new.ack(res(&t1), 1),
                1 => new.nack(res(&t1), NackKind::Retry { delay_ms: Some(0) }, 1),
                2 => new.nack(res(&t1), NackKind::Fail, 1),
                _ => new.extend_lease(res(&t1), 120_000, 1).map(|_| ()),
            };
            assert_eq!(r.unwrap_err().code, ErrorCode::StaleReservation);
            let after = new.get(7, 1).unwrap();
            assert_eq!(
                (before.state, before.attempts, before.fencing_token),
                (after.state, after.attempts, after.fencing_token)
            );
            assert_eq!(before.state, JobState::Claimed);
            new.ack(res(&t2), 2).unwrap();
        }
    }

    #[test]
    fn c21_fence_and_reservation_exhaustion_refuse_before_effect() {
        let mut s = shard_with(|c| c.jobs.default_max_attempts = u32::MAX);
        s.set_incarnation(1);
        s.push(push(1, 0, 0), 0).unwrap();
        // last token of the incarnation: usable; the next is refused before any effect
        s.jobs.get_mut(&1).unwrap().fencing_token = (1 << 32) + 0xFFFF_FFFE;
        let c = s.claim(1, 10, 0).unwrap().unwrap();
        assert_eq!(c.fencing_token, (1 << 32) + 0xFFFF_FFFF);
        s.nack(res(&c), NackKind::Retry { delay_ms: Some(0) }, 1)
            .unwrap();
        s.set_logging(true);
        let _ = s.take_log();
        let attempts = s.get(1, 2).unwrap().attempts;
        let e = s.claim(1, 10, 2).unwrap_err();
        assert_eq!(
            (e.code, e.message.as_str()),
            (ErrorCode::Internal, "fencing_epoch_exhausted")
        );
        assert!(s.take_log().is_empty(), "aucun record");
        let v = s.get(1, 2).unwrap();
        assert_eq!(
            (v.state, v.attempts, v.fencing_token),
            (JobState::Ready, attempts, (1 << 32) + 0xFFFF_FFFF)
        );
        // reservation counter: last usable, then refusal without wrap
        let mut s = shard_with(|_| {});
        s.set_incarnation(1);
        s.push(push(1, 0, 0), 0).unwrap();
        s.push(push(2, 0, 0), 0).unwrap();
        s.next_reservation = RESERVATION_MASK;
        let c = s.claim(1, 10, 0).unwrap().unwrap();
        assert_eq!(c.reservation_id & RESERVATION_MASK, RESERVATION_MASK);
        let e = s.claim(1, 10, 0).unwrap_err();
        assert_eq!(e.message, "reservation_counter_exhausted");
        assert_eq!(s.get(2, 0).unwrap().state, JobState::Ready);
    }

    #[test]
    fn c21_auto_id_never_reported_as_duplicate() {
        let mut s = shard_with(|_| {});
        s.push(push(10, 0, 0), 0).unwrap();
        s.push(push(11, 0, 0), 0).unwrap();
        let c = s.claim(1, 10, 0).unwrap().unwrap();
        s.ack(res(&c), 0).unwrap(); // a terminal id stays known (done table)
        let known = [10u128, 11];
        let mut n = 9u128;
        let out = s
            .push_auto(push(0, 0, 0), 0, || {
                n += 1;
                Some(n)
            })
            .unwrap();
        assert!(
            !out.duplicate && !known.contains(&out.job_id) && out.job_id == 12,
            "ids 10 et 11 écartés"
        );
        // generator exhaustion and attempt bounds
        let e = s.push_auto(push(0, 0, 0), 0, || None).unwrap_err();
        assert_eq!(e.message, "auto_id_counter_exhausted");
        let e = s.push_auto(push(0, 0, 0), 0, || Some(10)).unwrap_err();
        assert_eq!(e.message, "auto_id_collisions");
        assert_eq!(s.stats(Some(1), 0).pushed, 3);
        // an explicit duplicate keeps its behavior
        assert!(s.push(push(11, 0, 0), 0).unwrap().duplicate);
    }

    #[test]
    fn c21_historical_tokens_and_snapshot_roundtrip() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 10, 0).unwrap().unwrap(); // incarnation 0: historical token (< 2^32)
        assert!(c.fencing_token < 1 << 32);
        assert_eq!(s.max_fence_incarnation(), 0);
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        r.set_incarnation(3);
        r.finish_recovery(1_000_000);
        let c2 = r.claim(1, 10, 1_000_000).unwrap().unwrap();
        assert_eq!(
            c2.fencing_token,
            3 << 32,
            "token historique dominé par la nouvelle incarnation"
        );
        assert_eq!(r.max_fence_incarnation(), 3);
        assert_eq!(
            r.ack(res(&c), 1_000_001).unwrap_err().code,
            ErrorCode::StaleReservation
        );
    }
}
