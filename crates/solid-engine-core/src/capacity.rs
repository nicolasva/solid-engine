//! C2-T20-C1 EXPERIMENTAL (Push-only, disabled by default): partial control of Push admission.
//!
//! This controller does NOT guarantee a global WAL ceiling: Claim, Ack, Nack, Extend, tick and recovery write
//! without reservation. `used` counts only the initial WAL bytes (at startup) and the admitted Pushes. The diagnostics
//! expose the uncovered part (`uncovered`); no `used >= WAL bytes` property is promised.
//!
//! Golden rule: `used` decreases only when the exact physical cost of a write is confirmed (unconsumed rotation
//! margin). An error, a lost message or an abandoned `Credit` never refunds anything: the margin is frozen.
//! C1b-A: counted bytes are refunded only after deletion of a WAL segment whose durability is proven
//! by a later `sync_dir` (`SyncProof`), and only up to the segment's `credited` amount (`Ledger` registry,
//! owned by the writer thread). Scope of `gen`: process counter, never persisted; no token,
//! proof or registry survives a restart, everything is rebuilt from the files.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Instant;

fn mono_epoch() -> Instant {
    static E: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *E.get_or_init(Instant::now)
}

fn mono_us() -> u64 {
    mono_epoch().elapsed().as_micros() as u64
}

/// Header bytes of a segment, funded by each reservation likely to cause a rotation.
pub const ROTATION_MARGIN: u64 = 8;
/// Fixed bytes of a Push record on disk (36 of header and CRC + 27 of fields), excluding payload.
pub const PUSH_FIXED: u64 = 63;

/// Reserved cost of a Push: exact record + rotation margin (Z = 0).
pub fn push_cost(payload_len: usize) -> u64 {
    PUSH_FIXED + payload_len as u64 + ROTATION_MARGIN
}

/// Non-blocking sender of a `DirSync` request to the writer; returns false if the message could not be posted.
pub type SyncSender = Box<dyn Fn(SyncGuard) -> bool + Send + Sync>;

/// Result of a `PressureWake` wake-up: `Full` = the shard's queue is not empty, so it will run a loop iteration
/// (and its `flush`) after `Wanted` is armed; `Gone` = shard stopped or disconnected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeResult {
    Sent,
    Full,
    Gone,
}

/// Non-blocking sender of a `PressureWake(epoch)` to a shard's thread.
pub type WakeSender = Box<dyn Fn(u64) -> WakeResult + Send + Sync>;

/// View of a shard for donor selection (V3-B1): reads published atomics, estimate only.
#[derive(Clone, Copy, Debug)]
pub struct DonorView {
    pub shard: u16,
    /// `Idle` state (or expired `Cooldown`): a snapshot can be requested.
    pub ready: bool,
    /// `last_seq > snap_seq`: a snapshot has something to capture.
    pub new_record: bool,
    pub reclaimable: u64,
}

/// V3-B1: donor = argmax `reclaimable` among ready shards, with a fresh record and `reclaimable ≥ need`. Tie: smallest
/// shard number. Pure function; the estimate may be stale, it only serves to choose, never to refund.
pub fn select_donor(views: &[DonorView], need: u64) -> Option<u16> {
    if need == 0 {
        return None;
    }
    views
        .iter()
        .filter(|v| v.ready && v.new_record && v.reclaimable >= need)
        .max_by(|a, b| {
            a.reclaimable
                .cmp(&b.reclaimable)
                .then(b.shard.cmp(&a.shard))
        })
        .map(|v| v.shard)
}

/// State of a shard's sync request: at most one in flight, identified by `request_id`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncState {
    Idle,
    Requested { request_id: u64 },
}

struct Gate {
    state: SyncState,
    next_id: u64,
    /// Monotonic instant (µs since the process epoch) before which no new request is posted.
    next_allowed_us: u64,
}

/// Experimental back-off after a failed explicit `sync_dir`.
const SYNC_BACKOFF_US: u64 = 50_000;

/// Guard of the in-flight request: owned by the `DirSync` message, hence by the path that processes it. `finish` or `Drop`
/// (message abandoned, send failed, writer stopped) reset the state to Idle, but only if `request_id` is still the
/// current request: an old guard never erases a more recent request.
#[must_use]
pub struct SyncGuard {
    ctl: Arc<CapacityController>,
    shard: u16,
    request_id: u64,
    finished: bool,
}

impl SyncGuard {
    pub fn request_id(&self) -> u64 {
        self.request_id
    }

    /// End of processing: `backoff` after a `sync_dir` failure.
    pub fn finish(mut self, backoff: bool) {
        self.release(backoff);
        self.finished = true;
    }

    fn release(&self, backoff: bool) {
        let mut gates = self.ctl.gates.lock().unwrap();
        if let Some(g) = gates.get_mut(&self.shard) {
            if g.state
                == (SyncState::Requested {
                    request_id: self.request_id,
                })
            {
                g.state = SyncState::Idle;
                if backoff {
                    g.next_allowed_us = mono_us() + SYNC_BACKOFF_US;
                }
            }
        }
    }
}

impl Drop for SyncGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.release(false);
        }
    }
}

const P_IDLE: u8 = 0;
const P_WANTED: u8 = 1;
const P_INFLIGHT: u8 = 2;
const P_COOLDOWN: u8 = 3;
/// R_2: S2 finished without refund, waiting for a fresh record (non-blocking: plain atomic reads).
const P_WAITING: u8 = 4;
const PLAN_NONE: u8 = 0;
const PLAN_S2: u8 = 1;
const PLAN_S3: u8 = 2;
/// Back-off of a cycle without progress: 50 ms doubled on each consecutive failure, capped at 2 s.
const PRESSURE_BACKOFF_BASE_US: u64 = 50_000;
const PRESSURE_BACKOFF_MAX_US: u64 = 2_000_000;
/// V3-B3 (experimental, tunable in tests): wake-up resent after 200 ms in `Wanted`, `Wanted` abandoned after 2 s,
/// `InFlight` snapshot reported (never abandoned) after 2 s.
const WAKE_RESEND_US: u64 = 200_000;
const WANTED_ABANDON_US: u64 = 2_000_000;
const INFLIGHT_STALL_US: u64 = 2_000_000;
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub static PUBLISH_HOLD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub static PUBLISH_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
const TOKEN_EPOCH_MASK: u64 = (1 << 48) - 1;
/// R8-8: terminal value of `wanted_epoch` = `begin`/`abort_cycle` arbitration settled for the current cycle. Outside the domain
/// of epochs (> TOKEN_EPOCH_MASK), so never confused with an epoch; never reset to 0 by the winner (0 = "no
/// donor cycle", the only meaning that allows `begin` not to arbitrate). Overwritten only by a new publisher (Idle).
const ARB_DECIDED: u64 = u64::MAX;

#[cfg(test)]
type BeginHookFn = Box<dyn FnMut(u8)>;
#[cfg(test)]
thread_local! {
    pub(crate) static BEGIN_HOOK: std::cell::RefCell<Option<BeginHookFn>> = const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
fn begin_hook(step: u8) {
    if let Some(mut f) = BEGIN_HOOK.with(|c| c.borrow_mut().take()) {
        f(step);
        BEGIN_HOOK.with(|c| *c.borrow_mut() = Some(f));
    }
}

/// Global token K=1: (donor + 1) in the high 16 bits, cycle epoch in the low 48 bits; 0 = free.
/// Bounds: donor ≤ 0xFFFE (donor + 1 fits in 16 bits, 0 stays reserved), epoch ≤ 2^48 − 1: never a silent truncation
/// (panic rather than a token designating another cycle).
pub fn token_value(donor: u16, epoch: u64) -> u64 {
    assert!(donor < u16::MAX, "donneur hors bornes du jeton");
    assert!(
        epoch != 0 && epoch <= TOKEN_EPOCH_MASK,
        "epoch hors bornes du jeton"
    );
    ((donor as u64 + 1) << 48) | epoch
}

fn token_donor(tok: u64) -> u16 {
    ((tok >> 48) - 1) as u16
}

fn token_epoch_of(tok: u64) -> u64 {
    tok & TOKEN_EPOCH_MASK
}

/// State of a shard for snapshot under capacity pressure (C1c, disabled by default): `Idle -> Wanted ->
/// InFlight -> (Idle | Cooldown) -> Idle`. Lock-free reads on the shard thread; transitions are
/// compare-and-swap, hence at most one cycle per shard. Values published by the writer are used only to
/// decide on a request: they never decrement `used`.
pub struct ShardPressure {
    state: AtomicU8,
    cycle: AtomicU64,
    streak: AtomicU64,
    cooldown_until_us: AtomicU64,
    wanted_since_us: AtomicU64,
    released_at_begin: AtomicU64,
    /// Credits of the segments a snapshot would make deletable (conservative writer estimate).
    reclaimable: AtomicU64,
    last_seq: AtomicU64,
    snap_seq: AtomicU64,
    /// R_2: deletable credits after two additional snapshots (S2 then S3), active segment excluded.
    reclaimable2: AtomicU64,
    plan: AtomicU8,
    /// A refusal occurred while waiting: the deficit persists, S3 is useful.
    waiting_refused: AtomicBool,
    /// Plan finished without recovery: no new plan until `last_seq` has exceeded `block_seq`.
    has_block: AtomicBool,
    block_seq: AtomicU64,
    /// V3-B: identifier of the last cycle requested by another shard (an old wake-up is recognized and has no effect).
    epoch: AtomicU64,
    id: u16,
    /// V3-B3: epoch of the `Wanted` cycle not yet taken (0 = none). `begin` and abandon arbitrate it by CAS on this single
    /// epoch: only one of the two wins, and an obsolete actor can never touch a more recent cycle (no ABA).
    wanted_epoch: AtomicU64,
    /// V3-B3: epoch of the global token held by this shard (0 = none); releasing it is a CAS on (shard, epoch).
    token_epoch: AtomicU64,
    requested_need: AtomicU64,
    requested_cost: AtomicU64,
    inflight_since_us: AtomicU64,
    resent: AtomicBool,
    stalled: AtomicBool,
    /// Definitive writer failure (fail-stop): the shard can no longer serve as donor. Never reset to false.
    terminal: AtomicBool,
}

impl ShardPressure {
    fn new(id: u16) -> Self {
        Self {
            id,
            wanted_epoch: AtomicU64::new(0),
            token_epoch: AtomicU64::new(0),
            requested_need: AtomicU64::new(0),
            requested_cost: AtomicU64::new(0),
            inflight_since_us: AtomicU64::new(0),
            resent: AtomicBool::new(false),
            stalled: AtomicBool::new(false),
            terminal: AtomicBool::new(false),
            state: AtomicU8::new(P_IDLE),
            cycle: AtomicU64::new(0),
            streak: AtomicU64::new(0),
            cooldown_until_us: AtomicU64::new(0),
            wanted_since_us: AtomicU64::new(0),
            released_at_begin: AtomicU64::new(0),
            reclaimable: AtomicU64::new(0),
            last_seq: AtomicU64::new(0),
            snap_seq: AtomicU64::new(0),
            reclaimable2: AtomicU64::new(0),
            plan: AtomicU8::new(PLAN_NONE),
            waiting_refused: AtomicBool::new(false),
            has_block: AtomicBool::new(false),
            block_seq: AtomicU64::new(0),
            epoch: AtomicU64::new(0),
        }
    }

    /// Shard thread: S3 is ready (S2 finished, refusal observed since, fresh record published by the writer).
    pub fn s3_ready(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        self.state.load(SeqCst) == P_WAITING
            && self.waiting_refused.load(SeqCst)
            && self.last_seq.load(Relaxed) > self.snap_seq.load(Relaxed)
    }

    /// Shard thread: `Waiting -> InFlight` for S3.
    pub fn begin_s3(&self, ctl: &CapacityController) -> Option<u64> {
        self.state
            .compare_exchange(P_WAITING, P_INFLIGHT, SeqCst, SeqCst)
            .ok()?;
        self.released_at_begin
            .store(ctl.p_released.load(SeqCst), SeqCst);
        ctl.p_s3_started.fetch_add(1, SeqCst);
        Some(self.cycle.fetch_add(1, SeqCst) + 1)
    }

    /// R_2 plan waiting for a fresh record: the shard must wake up periodically (without any other command).
    pub fn waiting(&self) -> bool {
        self.state.load(SeqCst) == P_WAITING
    }

    pub fn publish_reclaimable2(&self, bytes: u64) {
        self.reclaimable2.store(bytes, SeqCst);
    }

    /// R_2 plan: starts S2 (`Wanted` state) unless a previous plan finished without recovery and no
    /// fresh record has appeared since.
    fn request_plan(&self, ctl: &CapacityController) {
        use std::sync::atomic::Ordering::Relaxed;
        if self.has_block.load(SeqCst) && self.last_seq.load(Relaxed) <= self.block_seq.load(SeqCst)
        {
            ctl.p_plan_block_skips.fetch_add(1, SeqCst);
            return;
        }
        if self.state.load(SeqCst) == P_COOLDOWN && mono_us() >= self.cooldown_until_us.load(SeqCst)
        {
            let _ = self
                .state
                .compare_exchange(P_COOLDOWN, P_IDLE, SeqCst, SeqCst);
        }
        match self.state.load(SeqCst) {
            P_IDLE => {
                let _ = self
                    .wanted_epoch
                    .compare_exchange(ARB_DECIDED, 0, SeqCst, SeqCst);
                self.plan.store(PLAN_S2, SeqCst);
                self.wanted_since_us.store(mono_us(), SeqCst);
                if self
                    .state
                    .compare_exchange(P_IDLE, P_WANTED, SeqCst, SeqCst)
                    .is_ok()
                {
                    self.has_block.store(false, SeqCst);
                    ctl.p_requests.fetch_add(1, SeqCst);
                    ctl.p_plans_started.fetch_add(1, SeqCst);
                } else {
                    ctl.p_coalesced.fetch_add(1, SeqCst);
                }
            }
            P_COOLDOWN => {
                ctl.p_cooldown_skips.fetch_add(1, SeqCst);
            }
            _ => {
                ctl.p_coalesced.fetch_add(1, SeqCst);
            }
        }
    }

    /// Shard thread: a snapshot is requested and not yet taken over.
    pub fn wanted(&self) -> bool {
        self.state.load(std::sync::atomic::Ordering::Acquire) == P_WANTED
    }

    /// Shard thread, just before sending the snapshot: `Wanted -> InFlight`. Returns the cycle identifier.
    /// Donor cycle (V3-B3): `begin` must first win the CAS on `wanted_epoch`, the single arbiter against abandon.
    pub fn begin(&self, ctl: &CapacityController) -> Option<u64> {
        // Linearization point (R8-8): CAS(E -> ARB_DECIDED). `ARB_DECIDED` (abandon or begin already won): lost.
        // 0 (non-donor cycle, no arbiter): the only case without arbitration.
        // Read epoch, state, re-read epoch (D158): an identical epoch before and after observing `Wanted` designates the
        // observed cycle (epochs never reused; a new epoch is published only in `Idle`). A divergence = stale call.
        let e = self.wanted_epoch.load(SeqCst);
        #[cfg(test)]
        begin_hook(1);
        if self.state.load(SeqCst) != P_WANTED {
            return None;
        }
        #[cfg(test)]
        begin_hook(2);
        if self.wanted_epoch.load(SeqCst) != e || e == ARB_DECIDED {
            return None;
        }
        if e != 0 {
            self.wanted_epoch
                .compare_exchange(e, ARB_DECIDED, SeqCst, SeqCst)
                .ok()?;
        }
        if self
            .state
            .compare_exchange(P_WANTED, P_INFLIGHT, SeqCst, SeqCst)
            .is_err()
        {
            // Arbitration won but the cycle is no longer `Wanted`: responsibility for this epoch's token falls to this path.
            self.release_token_of(ctl, e);
            return None;
        }
        self.inflight_since_us.store(mono_us(), SeqCst);
        self.released_at_begin
            .store(ctl.p_released.load(SeqCst), SeqCst);
        Some(self.cycle.fetch_add(1, SeqCst) + 1)
    }

    /// Writer thread: cycle in flight on arrival of a snapshot message.
    pub fn inflight_cycle(&self) -> Option<u64> {
        (self.state.load(SeqCst) == P_INFLIGHT).then(|| self.cycle.load(SeqCst))
    }

    /// Diagnostics: age (µs) of the `InFlight` snapshot, if there is one.
    fn inflight_age_us(&self) -> Option<u64> {
        (self.state.load(SeqCst) == P_INFLIGHT)
            .then(|| mono_us().saturating_sub(self.inflight_since_us.load(SeqCst)))
    }

    /// End of cycle `id` (idempotent: a stale or already finished identifier has no effect). `ok` false = snapshot
    /// failed or without effect. With no bytes refunded to the cycle, exponential back-off; otherwise immediate return to Idle.
    pub fn finish(&self, ctl: &CapacityController, id: u64, ok: bool) {
        if !self.finish_cycle(ctl, id, ok) {
            return;
        }
        // The global token is returned last, once the final local state is published: no new cycle can start
        // on this shard before this release. CAS on (shard, epoch): a more recent token is never touched.
        let te = self.token_epoch.swap(0, SeqCst);
        if te != 0 {
            ctl.release_token(token_value(self.id, te));
        }
    }

    fn finish_cycle(&self, ctl: &CapacityController, id: u64, ok: bool) -> bool {
        if self.cycle.load(SeqCst) != id
            || self
                .state
                .compare_exchange(P_INFLIGHT, P_COOLDOWN, SeqCst, SeqCst)
                .is_err()
        {
            return false;
        }
        let released = ctl
            .p_released
            .load(SeqCst)
            .saturating_sub(self.released_at_begin.load(SeqCst));
        if ok {
            ctl.p_completed.fetch_add(1, SeqCst);
        } else {
            ctl.p_failed.fetch_add(1, SeqCst);
        }
        if ok && released > 0 {
            let us = mono_us().saturating_sub(self.wanted_since_us.load(SeqCst));
            ctl.p_cycle_us_total.fetch_add(us, SeqCst);
            ctl.p_cycle_us_last.store(us, SeqCst);
            self.streak.store(0, SeqCst);
            if self.plan.swap(PLAN_NONE, SeqCst) != PLAN_NONE {
                ctl.p_plans_completed.fetch_add(1, SeqCst);
            }
            self.state.store(P_IDLE, SeqCst);
            return true;
        }
        if ok {
            ctl.p_no_progress.fetch_add(1, SeqCst);
        }
        match self.plan.load(SeqCst) {
            PLAN_S2 if ok => {
                // S2 refunded nothing (bound = previous snapshot): wait for a fresh record, without back-off.
                self.plan.store(PLAN_S3, SeqCst);
                self.waiting_refused.store(false, SeqCst);
                self.state.store(P_WAITING, SeqCst);
                return true;
            }
            PLAN_NONE => {}
            _ => {
                // S3 without recovery, or a step failed: structural block for this deficit.
                self.plan.store(PLAN_NONE, SeqCst);
                self.block_seq.store(
                    self.last_seq.load(std::sync::atomic::Ordering::Relaxed),
                    SeqCst,
                );
                self.has_block.store(true, SeqCst);
                ctl.p_plans_blocked.fetch_add(1, SeqCst);
            }
        }
        let n = self.streak.fetch_add(1, SeqCst).min(6);
        let delay = (PRESSURE_BACKOFF_BASE_US << n).min(PRESSURE_BACKOFF_MAX_US);
        self.cooldown_until_us.store(mono_us() + delay, SeqCst);
        self.state.store(P_COOLDOWN, SeqCst);
        true
    }

    /// Writer thread: values published to decide on a request.
    pub fn publish_seqs(&self, last_seq: u64, snap_seq: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.last_seq.store(last_seq, Relaxed);
        self.snap_seq.store(snap_seq, Relaxed);
    }

    pub fn publish_reclaimable(&self, bytes: u64) {
        self.reclaimable.store(bytes, SeqCst);
    }

    /// V3-B: ready to receive a request (Idle, or expired Cooldown).
    fn donor_ready(&self) -> bool {
        match self.state.load(SeqCst) {
            P_IDLE => true,
            P_COOLDOWN => mono_us() >= self.cooldown_until_us.load(SeqCst),
            _ => false,
        }
    }

    fn view(&self, shard: u16) -> DonorView {
        use std::sync::atomic::Ordering::Relaxed;
        DonorView {
            shard,
            ready: self.donor_ready() && !self.terminal.load(SeqCst),
            new_record: self.last_seq.load(Relaxed) > self.snap_seq.load(Relaxed),
            reclaimable: self.reclaimable.load(SeqCst),
        }
    }

    /// V3-B3: publishes `Wanted` for cycle `epoch`, the global token already acquired by the caller (sole writer).
    /// False if the shard is not `Idle` (unexpired Cooldown, R_2 cycle…): the caller must then return the token.
    fn publish_wanted(&self, epoch: u64, need: u64, cost: u64) -> bool {
        if self.terminal.load(SeqCst) {
            return false;
        }
        if self.state.load(SeqCst) == P_COOLDOWN && mono_us() >= self.cooldown_until_us.load(SeqCst)
        {
            let _ = self
                .state
                .compare_exchange(P_COOLDOWN, P_IDLE, SeqCst, SeqCst);
        }
        if self.state.load(SeqCst) != P_IDLE {
            return false;
        }
        self.wanted_since_us.store(mono_us(), SeqCst);
        self.requested_need.store(need, SeqCst);
        self.requested_cost.store(cost, SeqCst);
        self.resent.store(false, SeqCst);
        self.stalled.store(false, SeqCst);
        self.epoch.store(epoch, SeqCst);
        self.token_epoch.store(epoch, SeqCst);
        // Published before `Wanted`: `begin` can only see `Wanted` with the cycle's epoch.
        self.wanted_epoch.store(epoch, SeqCst);
        if self
            .state
            .compare_exchange(P_IDLE, P_WANTED, SeqCst, SeqCst)
            .is_ok()
        {
            return true;
        }
        self.wanted_epoch.store(0, SeqCst);
        self.token_epoch.store(0, SeqCst);
        false
    }

    /// Abandon of cycle `epoch` still `Wanted`, then return of the global token (in this order: no local `Wanted`
    /// survives the token's release). Arbitrated against `begin` by the CAS on `wanted_epoch`: only one wins, and an
    /// old epoch has no effect. Returns true if this call abandoned the cycle.
    pub fn abort_cycle(&self, ctl: &CapacityController, epoch: u64) -> bool {
        if epoch == 0
            || epoch > TOKEN_EPOCH_MASK
            || self
                .wanted_epoch
                .compare_exchange(epoch, ARB_DECIDED, SeqCst, SeqCst)
                .is_err()
        {
            return false;
        }
        let _ = self
            .state
            .compare_exchange(P_WANTED, P_IDLE, SeqCst, SeqCst);
        self.release_token_of(ctl, epoch);
        true
    }

    /// Returns the token of cycle `epoch` if it is still held by this shard (exact CAS on the epoch: at most once).
    fn release_token_of(&self, ctl: &CapacityController, epoch: u64) {
        if epoch != 0
            && self
                .token_epoch
                .compare_exchange(epoch, 0, SeqCst, SeqCst)
                .is_ok()
        {
            ctl.release_token(token_value(self.id, epoch));
        }
    }

    pub fn is_terminal(&self) -> bool {
        self.terminal.load(SeqCst)
    }

    /// Publishes the shard's definitive failure (observable without later activity). A cycle still `Wanted` is abandoned and
    /// its token returned (CAS against `begin`). An `InFlight` cycle is never touched: its end remains that of `finish`.
    pub fn mark_terminal(&self, ctl: &CapacityController) {
        self.terminal.store(true, SeqCst);
        self.abort_terminal(ctl);
    }

    fn abort_terminal(&self, ctl: &CapacityController) {
        if self.state.load(SeqCst) == P_WANTED
            && self.abort_cycle(ctl, self.wanted_epoch.load(SeqCst))
        {
            ctl.p_donor_terminal.fetch_add(1, SeqCst);
        }
    }

    /// Shard thread, before `begin`: a donor cycle whose request has become moot is abandoned (no
    /// snapshot started): capacity already free, stale `reclaimable`, or no fresh record. False = do not start.
    pub fn wanted_valid(&self, ctl: &CapacityController) -> bool {
        if self.state.load(SeqCst) != P_WANTED {
            return false;
        }
        if self.terminal.load(SeqCst) {
            self.abort_terminal(ctl);
            return false;
        }
        let epoch = self.wanted_epoch.load(SeqCst);
        if epoch == ARB_DECIDED {
            return false; // arbitration already settled: do not start a decided cycle
        }
        let cost = self.requested_cost.load(SeqCst);
        if epoch == 0 || cost == 0 {
            return true;
        }
        use std::sync::atomic::Ordering::Relaxed;
        let why = if ctl.limit.saturating_sub(ctl.used.load(SeqCst)) >= cost {
            Some(&ctl.p_donor_unneeded)
        } else if self.reclaimable.load(SeqCst) < self.requested_need.load(SeqCst) {
            Some(&ctl.p_donor_stale)
        } else if self.last_seq.load(Relaxed) <= self.snap_seq.load(Relaxed) {
            Some(&ctl.p_donor_no_record)
        } else {
            None
        };
        match why {
            Some(counter) => {
                if self.abort_cycle(ctl, epoch) {
                    counter.fetch_add(1, SeqCst);
                }
                false
            }
            None => true,
        }
    }

    /// Shard thread: a `PressureWake(epoch)` is processed; true if the epoch is still the current one and the cycle alive
    /// (`Wanted`, or already `InFlight`: the same turn's `flush` may have started the snapshot before the wake-up was applied).
    pub fn wake_is_current(&self, epoch: u64) -> bool {
        self.epoch.load(SeqCst) == epoch && matches!(self.state.load(SeqCst), P_WANTED | P_INFLIGHT)
    }

    fn request(&self, ctl: &CapacityController) {
        if self.state.load(SeqCst) == P_COOLDOWN && mono_us() >= self.cooldown_until_us.load(SeqCst)
        {
            let _ = self
                .state
                .compare_exchange(P_COOLDOWN, P_IDLE, SeqCst, SeqCst);
        }
        match self.state.load(SeqCst) {
            P_IDLE => {
                let _ = self
                    .wanted_epoch
                    .compare_exchange(ARB_DECIDED, 0, SeqCst, SeqCst);
                self.wanted_since_us.store(mono_us(), SeqCst);
                if self
                    .state
                    .compare_exchange(P_IDLE, P_WANTED, SeqCst, SeqCst)
                    .is_ok()
                {
                    ctl.p_requests.fetch_add(1, SeqCst);
                } else {
                    ctl.p_coalesced.fetch_add(1, SeqCst);
                }
            }
            P_COOLDOWN => {
                ctl.p_cooldown_skips.fetch_add(1, SeqCst);
            }
            _ => {
                ctl.p_coalesced.fetch_add(1, SeqCst);
            }
        }
    }
}

pub struct CapacityController {
    limit: u64,
    used: AtomicU64,
    initial: AtomicU64,
    frozen: AtomicU64,
    refunded: AtomicU64,
    rotation_consumed: AtomicU64,
    refused: AtomicU64,
    /// C1b-A: sum of `credited` of the still-live segments (writers' registry).
    credited_live: AtomicU64,
    released: AtomicU64,
    release_rejected: AtomicU64,
    double_release_rejected: AtomicU64,
    pending_sync: AtomicU64,
    /// C1b-V3-A: `pending_sync` broken down by shard (written only by the owning ledger; read only on refusal).
    pending_by_shard: Mutex<HashMap<u16, Arc<AtomicU64>>>,
    /// Sync requests addressed to a shard other than the one that suffered the refusal.
    sync_requests_foreign: AtomicU64,
    quarantined: AtomicU64,
    sync_proofs: AtomicU64,
    stale_proofs: AtomicU64,
    illegal_transitions: AtomicU64,
    /// Registry generation recorded per shard; a token of another generation is rejected.
    gens: Mutex<HashMap<u16, u64>>,
    /// Age (µs) of the oldest credit awaiting synchronization, per shard (writer's last measurement).
    /// Per shard: (monotonic instant of the oldest pending entry, number of entries).
    oldest_pending_us: Mutex<HashMap<u16, (u64, u64)>>,
    /// C1b-B (disabled by default): explicit `sync_dir` under capacity pressure, never outside the flag.
    explicit: std::sync::atomic::AtomicBool,
    gates: Mutex<HashMap<u16, Gate>>,
    senders: Mutex<HashMap<u16, Arc<SyncSender>>>,
    sync_requests: AtomicU64,
    sync_coalesced: AtomicU64,
    sync_backoff_skips: AtomicU64,
    explicit_syncs: AtomicU64,
    explicit_sync_failures: AtomicU64,
    sync_skipped: AtomicU64,
    explicit_send_failures: AtomicU64,
    refused_with_pending: AtomicU64,
    refused_dead_pending: AtomicU64,
    refused_recoverable: AtomicU64,
    refused_after_sync: AtomicU64,
    barrier_epoch: AtomicU64,
    last_refusal_epoch: AtomicU64,
    /// C1c (disabled by default): snapshot under pressure; requires the refund and the explicit `sync_dir`.
    pressure: std::sync::atomic::AtomicBool,
    pressure_shards: Mutex<HashMap<u16, Arc<ShardPressure>>>,
    /// V3-B (experimental, non-default): donor chosen among all shards, woken by `PressureWake`.
    pressure_multi: AtomicBool,
    /// Tests only (feature `test-hooks`): the wake-up is not posted, to demonstrate it is necessary.
    #[cfg(feature = "test-hooks")]
    wake_suppressed: AtomicBool,
    p_wake_suppressed: AtomicU64,
    wake_epoch: AtomicU64,
    /// V3-B3: global token K=1 = `token_value(donor, epoch)`, 0 = free. Read only on refusal; never on an admitted Push.
    global_token: AtomicU64,
    wake_resend_us: AtomicU64,
    wanted_abandon_us: AtomicU64,
    inflight_stall_us: AtomicU64,
    p_token_acquired: AtomicU64,
    p_token_released: AtomicU64,
    p_token_release_rejected: AtomicU64,
    p_publish_failed: AtomicU64,
    p_wake_resent: AtomicU64,
    p_wanted_timeout: AtomicU64,
    p_inflight_stalled: AtomicU64,
    p_donor_unneeded: AtomicU64,
    p_donor_stale: AtomicU64,
    p_donor_terminal: AtomicU64,
    p_donor_no_record: AtomicU64,
    wakers: Mutex<HashMap<u16, Arc<WakeSender>>>,
    p_foreign_requests: AtomicU64,
    p_wake_sent: AtomicU64,
    p_wake_full: AtomicU64,
    p_wake_gone: AtomicU64,
    p_wake_applied: AtomicU64,
    p_wake_stale: AtomicU64,
    p_requests: AtomicU64,
    p_coalesced: AtomicU64,
    p_cooldown_skips: AtomicU64,
    p_no_new_records: AtomicU64,
    p_insufficient: AtomicU64,
    p_completed: AtomicU64,
    p_failed: AtomicU64,
    p_no_progress: AtomicU64,
    p_plans_started: AtomicU64,
    p_s3_started: AtomicU64,
    p_plans_completed: AtomicU64,
    p_plans_blocked: AtomicU64,
    p_plan_block_skips: AtomicU64,
    p_unlinked: AtomicU64,
    p_released: AtomicU64,
    p_cycle_us_total: AtomicU64,
    p_cycle_us_last: AtomicU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Diag {
    pub credited_live: u64,
    /// Bytes actually recycled after durable deletion of segments.
    pub released_bytes: u64,
    pub release_rejected: u64,
    pub double_release_rejected: u64,
    /// Credits of deleted segments, awaiting a later `sync_dir`.
    pub pending_sync_bytes: u64,
    /// Age, computed at read time, of the oldest pending entry (0 if none: see `pending_segments`).
    pub oldest_pending_sync_age_us: u64,
    /// Number of deleted segments awaiting proof (distinguishes "none" from a zero age).
    pub pending_segments: u64,
    /// Credits kept for lack of sufficient proof (identity unavailable or inconsistent).
    pub quarantined_bytes: u64,
    pub sync_proof_count: u64,
    pub stale_proof: u64,
    pub illegal_transition: u64,
    /// C1b-B: explicit `sync_dir` requests accepted (single-flight), refused because already in flight, or held by the back-off.
    pub explicit_sync_requests: u64,
    pub sync_coalesced: u64,
    pub sync_backoff_skips: u64,
    /// Explicit `sync_dir` actually executed / failed / avoided (nothing to synchronize) / sends impossible.
    pub explicit_syncs: u64,
    pub explicit_sync_failures: u64,
    pub sync_skipped: u64,
    pub explicit_send_failures: u64,
    pub sync_requests_foreign: u64,
    /// Attribution of refusals: with pending credits; recoverable (pending ≥ deficit); still exhausted after a barrier.
    pub refused_with_pending: u64,
    /// E-3: refusals where the pending of terminal shards was excluded from the `recoverable` computation.
    pub refused_dead_pending: u64,
    pub refused_recoverable_by_sync: u64,
    pub refused_still_exhausted_after_sync: u64,
    /// C1c: refusals that requested a snapshot, coalesced refusals (cycle already requested or in flight), ignored by the back-off,
    /// ineligible refusals (no record since the last snapshot / insufficient recoverable).
    pub capacity_snapshot_requests: u64,
    pub pressure_coalesced: u64,
    /// V3-B: requests addressed to a shard other than the one that suffered the refusal; wake-ups posted / queue full / shard gone /
    /// processed / processed but stale (old epoch or cycle no longer `Wanted`).
    pub pressure_foreign_requests: u64,
    pub pressure_wake_sent: u64,
    pub pressure_wake_full: u64,
    pub pressure_wake_gone: u64,
    pub pressure_wake_applied: u64,
    pub pressure_wake_stale: u64,
    /// Wake-ups deliberately not posted by the test hook (distinct from a real `Full`).
    pub pressure_wake_suppressed: u64,
    /// V3-B3: global token (0 = free), acquisitions/releases, rejected releases (obsolete token), publication failures.
    pub pressure_token: u64,
    pub pressure_token_acquired: u64,
    pub pressure_token_released: u64,
    pub pressure_token_release_rejected: u64,
    pub pressure_publish_failed: u64,
    /// Wake-ups resent (T1), `Wanted` abandoned after T2, donors abandoned before `begin` (capacity free, stale estimate,
    /// no fresh record).
    pub pressure_wake_resent: u64,
    pub pressure_wanted_timeout: u64,
    pub pressure_donor_unneeded: u64,
    pub pressure_donor_stale: u64,
    /// `Wanted` cycles abandoned because the donor is definitively failed.
    pub pressure_donor_terminal: u64,
    pub pressure_donor_no_record: u64,
    /// Diagnostics only: age of the `InFlight` snapshot holding the token, and number of cycles judged stuck. No abandon.
    pub pressure_inflight_age_ms: u64,
    pub pressure_inflight_stalled: u64,
    pub pressure_cooldown_skips: u64,
    pub pressure_no_new_records: u64,
    pub pressure_insufficient: u64,
    /// Pressure-triggered snapshots completed; failed or without effect; completed with no byte refunded.
    pub capacity_snapshots_completed: u64,
    pub pressure_failed: u64,
    pub pressure_no_progress: u64,
    pub pressure_plans_started: u64,
    pub pressure_s3_started: u64,
    pub pressure_plans_completed: u64,
    pub pressure_plans_blocked: u64,
    pub pressure_plan_block_skips: u64,
    /// Credits of the segments deleted by these snapshots (awaiting proof) then bytes actually refunded.
    pub pressure_unlinked_bytes: u64,
    pub capacity_snapshot_released_bytes: u64,
    /// Duration refusal -> refund of the last productive cycle, and sum over all productive cycles (µs).
    pub pressure_cycle_last_us: u64,
    pub pressure_cycle_total_us: u64,
    pub limit: u64,
    pub used: u64,
    /// WAL bytes present at opening, excluding controlled Pushes.
    pub initial: u64,
    /// U_Push: capacity allocated to controlled Pushes (`used - initial`).
    pub u_push: u64,
    /// Frozen rotation margins (error, lost message, abandoned credit): never refunded.
    pub frozen_margin: u64,
    pub refunded_margin: u64,
    pub rotation_consumed: u64,
    pub refused: u64,
}

impl Diag {
    /// Part of the physical WAL bytes not covered by `used` (unfunded writes in Push-only mode).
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
            pending_by_shard: Mutex::new(HashMap::new()),
            sync_requests_foreign: AtomicU64::new(0),
            quarantined: AtomicU64::new(0),
            sync_proofs: AtomicU64::new(0),
            stale_proofs: AtomicU64::new(0),
            illegal_transitions: AtomicU64::new(0),
            gens: Mutex::new(HashMap::new()),
            oldest_pending_us: Mutex::new(HashMap::new()),
            explicit: std::sync::atomic::AtomicBool::new(
                std::env::var("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC").is_ok_and(|v| v == "1"),
            ),
            gates: Mutex::new(HashMap::new()),
            senders: Mutex::new(HashMap::new()),
            sync_requests: AtomicU64::new(0),
            sync_coalesced: AtomicU64::new(0),
            sync_backoff_skips: AtomicU64::new(0),
            explicit_syncs: AtomicU64::new(0),
            explicit_sync_failures: AtomicU64::new(0),
            sync_skipped: AtomicU64::new(0),
            explicit_send_failures: AtomicU64::new(0),
            refused_with_pending: AtomicU64::new(0),
            refused_dead_pending: AtomicU64::new(0),
            refused_recoverable: AtomicU64::new(0),
            refused_after_sync: AtomicU64::new(0),
            barrier_epoch: AtomicU64::new(0),
            last_refusal_epoch: AtomicU64::new(0),
            pressure: std::sync::atomic::AtomicBool::new(
                std::env::var("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT")
                    .is_ok_and(|v| v == "1"),
            ),
            pressure_shards: Mutex::new(HashMap::new()),
            pressure_multi: AtomicBool::new(false),
            #[cfg(feature = "test-hooks")]
            wake_suppressed: AtomicBool::new(false),
            p_wake_suppressed: AtomicU64::new(0),
            wake_epoch: AtomicU64::new(0),
            global_token: AtomicU64::new(0),
            wake_resend_us: AtomicU64::new(WAKE_RESEND_US),
            wanted_abandon_us: AtomicU64::new(WANTED_ABANDON_US),
            inflight_stall_us: AtomicU64::new(INFLIGHT_STALL_US),
            p_token_acquired: AtomicU64::new(0),
            p_token_released: AtomicU64::new(0),
            p_token_release_rejected: AtomicU64::new(0),
            p_publish_failed: AtomicU64::new(0),
            p_wake_resent: AtomicU64::new(0),
            p_wanted_timeout: AtomicU64::new(0),
            p_inflight_stalled: AtomicU64::new(0),
            p_donor_unneeded: AtomicU64::new(0),
            p_donor_stale: AtomicU64::new(0),
            p_donor_terminal: AtomicU64::new(0),
            p_donor_no_record: AtomicU64::new(0),
            wakers: Mutex::new(HashMap::new()),
            p_foreign_requests: AtomicU64::new(0),
            p_wake_sent: AtomicU64::new(0),
            p_wake_full: AtomicU64::new(0),
            p_wake_gone: AtomicU64::new(0),
            p_wake_applied: AtomicU64::new(0),
            p_wake_stale: AtomicU64::new(0),
            p_requests: AtomicU64::new(0),
            p_coalesced: AtomicU64::new(0),
            p_cooldown_skips: AtomicU64::new(0),
            p_no_new_records: AtomicU64::new(0),
            p_insufficient: AtomicU64::new(0),
            p_completed: AtomicU64::new(0),
            p_failed: AtomicU64::new(0),
            p_no_progress: AtomicU64::new(0),
            p_plans_started: AtomicU64::new(0),
            p_s3_started: AtomicU64::new(0),
            p_plans_completed: AtomicU64::new(0),
            p_plans_blocked: AtomicU64::new(0),
            p_plan_block_skips: AtomicU64::new(0),
            p_unlinked: AtomicU64::new(0),
            p_released: AtomicU64::new(0),
            p_cycle_us_total: AtomicU64::new(0),
            p_cycle_us_last: AtomicU64::new(0),
        })
    }

    /// Refunds to the budget the `credited` amount of a segment whose deletion is proven durable. Refuses
    /// (without modifying anything) a token of another generation, or one that would exceed `credited_live` or `used`.
    pub fn release(&self, t: ReleaseToken) -> Result<u64, ReleaseRejected> {
        if self.gens.lock().unwrap().get(&t.shard) != Some(&t.gen) {
            self.release_rejected.fetch_add(1, SeqCst);
            return Err(ReleaseRejected::StaleGeneration);
        }
        if self
            .credited_live
            .try_update(SeqCst, SeqCst, |c| c.checked_sub(t.bytes))
            .is_err()
        {
            self.double_release_rejected.fetch_add(1, SeqCst);
            return Err(ReleaseRejected::ExceedsCredited);
        }
        if self
            .used
            .try_update(SeqCst, SeqCst, |u| u.checked_sub(t.bytes))
            .is_err()
        {
            self.credited_live.fetch_add(t.bytes, SeqCst);
            self.release_rejected.fetch_add(1, SeqCst);
            return Err(ReleaseRejected::ExceedsUsed);
        }
        self.released.fetch_add(t.bytes, SeqCst);
        Ok(t.bytes)
    }

    /// WAL bytes already present when a shard is opened (after recovery). May exceed the ceiling: no truncation,
    /// all Pushes are then refused.
    pub fn add_initial(&self, bytes: u64) {
        self.initial.fetch_add(bytes, SeqCst);
        self.used.fetch_add(bytes, SeqCst);
    }

    /// Atomic reservation (compare-and-swap): all or nothing. `false` = refusal, no reservation kept.
    pub fn try_reserve(&self, payload_len: usize) -> bool {
        let cost = push_cost(payload_len);
        let mut cur = self.used.load(SeqCst);
        loop {
            match cur.checked_add(cost) {
                Some(n) if n <= self.limit => {
                    match self.used.compare_exchange_weak(cur, n, SeqCst, SeqCst) {
                        Ok(_) => return true,
                        Err(v) => cur = v,
                    }
                }
                _ => {
                    self.refused.fetch_add(1, SeqCst);
                    return false;
                }
            }
        }
    }

    /// Called by the shard on a capacity refusal (already decided, before any mutation): attributes the refusal, then, only if
    /// the pending credits cover the deficit, asks the writer for an explicit `sync_dir`. No I/O, no waiting.
    pub fn on_refusal(self: &Arc<Self>, shard: u16, payload_len: usize) {
        let mut pending = self.pending_sync.load(SeqCst);
        if pending > 0 {
            // E-3: a terminal shard's pending remains an accounting obligation, but is no longer a promise of progress.
            let dead = self.terminal_pending();
            if dead > 0 {
                self.refused_dead_pending.fetch_add(1, SeqCst);
                pending = pending.saturating_sub(dead);
            }
        }
        let deficit = (self.used.load(SeqCst) + push_cost(payload_len)).saturating_sub(self.limit);
        let recoverable = pending > 0 && pending >= deficit;
        if pending > 0 {
            self.refused_with_pending.fetch_add(1, SeqCst);
        }
        if recoverable {
            self.refused_recoverable.fetch_add(1, SeqCst);
        }
        let epoch = self.barrier_epoch.load(SeqCst);
        if self.last_refusal_epoch.swap(epoch, SeqCst) != epoch && !recoverable {
            self.refused_after_sync.fetch_add(1, SeqCst);
        }
        if recoverable && self.explicit.load(SeqCst) {
            self.request_sync_donors(shard);
        } else if !recoverable && self.pressure.load(SeqCst) && self.explicit.load(SeqCst) {
            self.consider_pressure(shard, pending, deficit, push_cost(payload_len));
        }
    }

    /// C1c: the refusal is not recoverable by the pending credits alone. Requests a snapshot only if the state
    /// published by the writer justifies it: records have been written since the last snapshot, and the segments it
    /// would make deletable (R_unlink), added to the pending, cover the deficit. No I/O, no waiting.
    fn consider_pressure(&self, shard: u16, pending: u64, deficit: u64, cost: u64) {
        if self.pressure_multi.load(SeqCst) {
            return self.consider_pressure_multi(shard, pending, deficit, cost);
        }
        let Some(p) = self.pressure_shards.lock().unwrap().get(&shard).cloned() else {
            return;
        };
        use std::sync::atomic::Ordering::Relaxed;
        if p.waiting() {
            p.waiting_refused.store(true, SeqCst);
            self.p_coalesced.fetch_add(1, SeqCst);
            return;
        }
        if p.last_seq.load(Relaxed) <= p.snap_seq.load(Relaxed) {
            self.p_no_new_records.fetch_add(1, SeqCst);
            return;
        }
        let need = deficit.saturating_sub(pending);
        if p.reclaimable.load(SeqCst) >= need {
            p.request(self);
        } else if p.reclaimable2.load(SeqCst) >= need {
            p.request_plan(self);
        } else {
            self.p_insufficient.fetch_add(1, SeqCst);
        }
    }

    /// V3-B1/B2/B3, refusal path only: chooses a donor among all shards (`select_donor`), acquires the
    /// global token K=1, sets `Wanted` on it and wakes it. No inter-shard R_2 (V3-C): only R_1 (`reclaimable ≥ need`).
    fn consider_pressure_multi(&self, refused: u16, pending: u64, deficit: u64, cost: u64) {
        let need = deficit.saturating_sub(pending);
        let shards: Vec<(u16, Arc<ShardPressure>)> = {
            let g = self.pressure_shards.lock().unwrap();
            g.iter().map(|(s, p)| (*s, p.clone())).collect()
        };
        let tok = self.global_token.load(SeqCst);
        if tok != 0 && !self.check_token(tok, &shards) {
            self.p_coalesced.fetch_add(1, SeqCst);
            return;
        }
        let views: Vec<DonorView> = shards.iter().map(|(s, p)| p.view(*s)).collect();
        let Some(donor) = select_donor(&views, need) else {
            if views.iter().all(|v| !v.new_record) {
                self.p_no_new_records.fetch_add(1, SeqCst);
            } else {
                self.p_insufficient.fetch_add(1, SeqCst);
            }
            return;
        };
        let p = &shards.iter().find(|(s, _)| *s == donor).unwrap().1;
        let Some(epoch) = self.start_cycle(donor, p, need, cost) else {
            return;
        };
        if donor == refused {
            return; // the current thread is the donor's: its `flush` follows this Push
        }
        self.p_foreign_requests.fetch_add(1, SeqCst);
        self.wake_donor(donor, p, epoch);
    }

    /// Acquires the global token (CAS 0 → (donor, epoch)) then publishes `Wanted` on the donor. If publication fails,
    /// the token is returned immediately (exact CAS). Returns the epoch of the cycle started by this call.
    #[doc(hidden)]
    pub fn start_cycle(&self, donor: u16, p: &ShardPressure, need: u64, cost: u64) -> Option<u64> {
        let epoch = self.wake_epoch.fetch_add(1, SeqCst) + 1;
        if epoch > TOKEN_EPOCH_MASK || donor == u16::MAX {
            self.p_publish_failed.fetch_add(1, SeqCst); // epoch exhaustion: clean refusal, never an ambiguous token
            return None;
        }
        let tok = token_value(donor, epoch);
        if self
            .global_token
            .compare_exchange(0, tok, SeqCst, SeqCst)
            .is_err()
        {
            self.p_coalesced.fetch_add(1, SeqCst);
            return None;
        }
        self.p_token_acquired.fetch_add(1, SeqCst);
        #[cfg(feature = "test-hooks")]
        if PUBLISH_HOLD.load(SeqCst) {
            PUBLISH_HELD.store(true, SeqCst); // SIGKILL K1 tests: token acquired, `Wanted` not yet published
            while PUBLISH_HOLD.load(SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        if !p.publish_wanted(epoch, need, cost) {
            self.p_publish_failed.fetch_add(1, SeqCst);
            self.release_token(tok);
            return None;
        }
        self.p_requests.fetch_add(1, SeqCst);
        Some(epoch)
    }

    /// Releases token `tok` only if it is still the current token: an obsolete release (old epoch, other
    /// donor) is rejected and counted, without touching a more recent token.
    #[doc(hidden)]
    pub fn release_token(&self, tok: u64) -> bool {
        let ok = self
            .global_token
            .compare_exchange(tok, 0, SeqCst, SeqCst)
            .is_ok();
        if ok {
            self.p_token_released.fetch_add(1, SeqCst);
        } else {
            self.p_token_release_rejected.fetch_add(1, SeqCst);
        }
        ok
    }

    #[doc(hidden)]
    pub fn global_token(&self) -> u64 {
        self.global_token.load(SeqCst)
    }

    /// Check on the token holder, on the occasion of a refusal (no watchdog thread). `Wanted`: wake-up resent
    /// after T1, abandon after T2 (CAS against `begin`: only one wins). `InFlight`: diagnostics only, never abandon
    /// (the snapshot may still write or delete segments). Returns true if the token has just been released.
    fn check_token(&self, tok: u64, shards: &[(u16, Arc<ShardPressure>)]) -> bool {
        let (donor, epoch) = (token_donor(tok), token_epoch_of(tok));
        let Some((_, p)) = shards.iter().find(|(s, _)| *s == donor) else {
            return false;
        };
        let now = mono_us();
        match p.state.load(SeqCst) {
            P_WANTED if p.epoch.load(SeqCst) == epoch => {
                let age = now.saturating_sub(p.wanted_since_us.load(SeqCst));
                if age >= self.wanted_abandon_us.load(SeqCst) {
                    if p.abort_cycle(self, epoch) {
                        self.p_wanted_timeout.fetch_add(1, SeqCst);
                        return true;
                    }
                } else if age >= self.wake_resend_us.load(SeqCst) && !p.resent.swap(true, SeqCst) {
                    self.p_wake_resent.fetch_add(1, SeqCst);
                    self.wake_donor(donor, p, epoch);
                }
            }
            P_INFLIGHT
                if p.inflight_age_us()
                    .is_some_and(|a| a >= self.inflight_stall_us.load(SeqCst))
                    && !p.stalled.swap(true, SeqCst) =>
            {
                self.p_inflight_stalled.fetch_add(1, SeqCst);
            }
            _ => {}
        }
        false
    }

    /// Protocol delays (µs): wake-up resend, `Wanted` abandon, slow `InFlight` report.
    #[doc(hidden)]
    pub fn set_pressure_timeouts(&self, resend_us: u64, abandon_us: u64, stall_us: u64) {
        self.wake_resend_us.store(resend_us, SeqCst);
        self.wanted_abandon_us.store(abandon_us, SeqCst);
        self.inflight_stall_us.store(stall_us, SeqCst);
    }

    /// Posts `PressureWake(epoch)` to the donor. `Full` counts as delivery: the queue is not empty, so the thread will run a
    /// loop iteration then `flush` after `Wanted` is armed. `Gone` (or no sender): the cycle is abandoned and the
    /// token returned.
    fn wake_donor(&self, donor: u16, p: &ShardPressure, epoch: u64) {
        let sender = self.wakers.lock().unwrap().get(&donor).cloned();
        #[cfg(feature = "test-hooks")]
        if self.wake_suppressed.load(SeqCst) {
            self.p_wake_suppressed.fetch_add(1, SeqCst);
            return;
        }
        let result = sender.map_or(WakeResult::Gone, |f| f(epoch));
        match result {
            WakeResult::Sent => self.p_wake_sent.fetch_add(1, SeqCst),
            WakeResult::Full => self.p_wake_full.fetch_add(1, SeqCst),
            WakeResult::Gone => {
                p.abort_cycle(self, epoch);
                self.p_wake_gone.fetch_add(1, SeqCst)
            }
        };
    }

    /// Shard thread: a `PressureWake(epoch)` has been processed (no effect on the shard; accounting only).
    pub fn on_wake_applied(&self, p: &ShardPressure, epoch: u64) {
        self.p_wake_applied.fetch_add(1, SeqCst);
        if !p.wake_is_current(epoch) {
            self.p_wake_stale.fetch_add(1, SeqCst);
        }
    }

    pub fn register_wake_sender(&self, shard: u16, f: WakeSender) {
        self.wakers.lock().unwrap().insert(shard, Arc::new(f));
    }

    #[cfg(feature = "test-hooks")]
    pub fn set_wake_suppressed(&self, on: bool) {
        self.wake_suppressed.store(on, SeqCst);
    }

    #[doc(hidden)]
    pub fn set_pressure_multi(&self, on: bool) {
        self.pressure_multi.store(on, SeqCst);
    }

    pub fn pressure_multi_enabled(&self) -> bool {
        self.pressure_multi.load(SeqCst)
    }

    pub fn pressure_enabled(&self) -> bool {
        self.pressure.load(SeqCst)
    }

    #[doc(hidden)]
    pub fn set_pressure(&self, on: bool) {
        self.pressure.store(on, SeqCst);
    }

    /// Is the shard in definitive failure? Read-only access to the published flag; false if no handle exists.
    fn is_terminal_shard(&self, shard: u16) -> bool {
        self.pressure_shards
            .lock()
            .unwrap()
            .get(&shard)
            .is_some_and(|p| p.is_terminal())
    }

    /// Accounting pending of terminal shards (kept in `pending_sync`, but with no promise of progress).
    /// Refusal path only; the two locks are never nested.
    fn terminal_pending(&self) -> u64 {
        let v: Vec<(u16, u64)> = self
            .pending_by_shard
            .lock()
            .unwrap()
            .iter()
            .map(|(s, b)| (*s, b.load(SeqCst)))
            .filter(|(_, b)| *b > 0)
            .collect();
        v.into_iter()
            .filter(|(s, _)| self.is_terminal_shard(*s))
            .map(|(_, b)| b)
            .sum()
    }

    /// Publishes the shard's definitive failure, independently of pressure being enabled (the handle is created on demand).
    pub fn mark_shard_terminal(&self, shard: u16) {
        self.pressure_handle(shard).mark_terminal(self);
    }

    /// C-2 (diagnostics): tickets destroyed before `take_credit`; same freeze accounting as `Credit::drop`.
    pub(crate) fn note_abandoned_tickets(&self, n: u64) {
        self.frozen.fetch_add(n * ROTATION_MARGIN, SeqCst);
    }

    /// Pressure state of a shard (created on demand).
    pub fn pressure_handle(&self, shard: u16) -> Arc<ShardPressure> {
        self.pressure_shards
            .lock()
            .unwrap()
            .entry(shard)
            .or_insert_with(|| Arc::new(ShardPressure::new(shard)))
            .clone()
    }

    /// C1b-V3-A: capacity is global, pending is held per shard and only the owning writer can
    /// refund it. Solicits all shards with pending (descending), one by one, without early stop: a request
    /// may fail or produce no valid proof. Refusal path only; single-flight and backoff per shard.
    fn request_sync_donors(self: &Arc<Self>, refused: u16) {
        let mut donors: Vec<(u16, u64)> = self
            .pending_by_shard
            .lock()
            .unwrap()
            .iter()
            .map(|(s, b)| (*s, b.load(SeqCst)))
            .filter(|(_, b)| *b > 0)
            .collect();
        // E-3: a terminal shard can no longer produce proof; it is not solicited (its pending remains due).
        donors.retain(|(s, _)| !self.is_terminal_shard(*s));
        donors.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        if donors.is_empty() {
            // Per-shard counter lagging behind the global one: previous behavior.
            self.request_sync(refused);
            return;
        }
        for (s, _) in donors {
            if s != refused {
                self.sync_requests_foreign.fetch_add(1, SeqCst);
            }
            self.request_sync(s);
        }
    }

    /// Pending observed per shard (diagnostics and tests).
    pub fn pending_by_shard(&self) -> Vec<(u16, u64)> {
        let mut v: Vec<_> = self
            .pending_by_shard
            .lock()
            .unwrap()
            .iter()
            .map(|(s, b)| (*s, b.load(SeqCst)))
            .collect();
        v.sort();
        v
    }

    fn request_sync(self: &Arc<Self>, shard: u16) {
        let Some(sender) = self.senders.lock().unwrap().get(&shard).cloned() else {
            return;
        };
        let guard = {
            let mut gates = self.gates.lock().unwrap();
            let gate = gates.entry(shard).or_insert(Gate {
                state: SyncState::Idle,
                next_id: 0,
                next_allowed_us: 0,
            });
            if matches!(gate.state, SyncState::Requested { .. }) {
                self.sync_coalesced.fetch_add(1, SeqCst);
                return;
            }
            if mono_us() < gate.next_allowed_us {
                self.sync_backoff_skips.fetch_add(1, SeqCst);
                return;
            }
            gate.next_id += 1;
            gate.state = SyncState::Requested {
                request_id: gate.next_id,
            };
            SyncGuard {
                ctl: self.clone(),
                shard,
                request_id: gate.next_id,
                finished: false,
            }
        };
        self.sync_requests.fetch_add(1, SeqCst);
        // If the send fails, the message (hence the guard) is abandoned: back to Idle via `Drop`, without back-off.
        if !sender(guard) {
            self.explicit_send_failures.fetch_add(1, SeqCst);
        }
    }

    /// Registers the shard writer's non-blocking sender (`try_send`). To be cleared at shutdown on the caller side.
    pub fn register_sync_sender(&self, shard: u16, f: SyncSender) {
        self.senders.lock().unwrap().insert(shard, Arc::new(f));
    }

    pub fn explicit_sync_enabled(&self) -> bool {
        self.explicit.load(SeqCst)
    }

    #[cfg(any(test, feature = "test-state-hooks"))]
    #[doc(hidden)]
    pub fn set_explicit_sync(&self, on: bool) {
        self.explicit.store(on, SeqCst);
    }

    pub fn sync_state(&self, shard: u16) -> SyncState {
        self.gates
            .lock()
            .unwrap()
            .get(&shard)
            .map_or(SyncState::Idle, |g| g.state)
    }

    #[cfg(any(test, feature = "test-state-hooks"))]
    #[doc(hidden)]
    pub fn force_idle_for_test(&self, shard: u16) {
        if let Some(g) = self.gates.lock().unwrap().get_mut(&shard) {
            g.state = SyncState::Idle;
        }
    }

    pub fn diag(&self) -> Diag {
        let (used, initial) = (self.used.load(SeqCst), self.initial.load(SeqCst));
        // A single lock, taken and released before building the `Diag`.
        let (pend_age, pend_n) = {
            let now = mono_us();
            let m = self.oldest_pending_us.lock().unwrap();
            (
                m.values()
                    .map(|(since, _)| now.saturating_sub(*since))
                    .max()
                    .unwrap_or(0),
                m.values().map(|(_, n)| *n).sum::<u64>(),
            )
        };
        let tok = self.global_token.load(SeqCst);
        let inflight_age_ms = (tok != 0)
            .then(|| {
                self.pressure_shards
                    .lock()
                    .unwrap()
                    .get(&token_donor(tok))
                    .cloned()
            })
            .flatten()
            .and_then(|p| p.inflight_age_us())
            .map_or(0, |us| us / 1000);
        Diag {
            explicit_sync_requests: self.sync_requests.load(SeqCst),
            sync_coalesced: self.sync_coalesced.load(SeqCst),
            sync_backoff_skips: self.sync_backoff_skips.load(SeqCst),
            explicit_syncs: self.explicit_syncs.load(SeqCst),
            explicit_sync_failures: self.explicit_sync_failures.load(SeqCst),
            sync_skipped: self.sync_skipped.load(SeqCst),
            explicit_send_failures: self.explicit_send_failures.load(SeqCst),
            sync_requests_foreign: self.sync_requests_foreign.load(SeqCst),
            refused_with_pending: self.refused_with_pending.load(SeqCst),
            refused_dead_pending: self.refused_dead_pending.load(SeqCst),
            refused_recoverable_by_sync: self.refused_recoverable.load(SeqCst),
            refused_still_exhausted_after_sync: self.refused_after_sync.load(SeqCst),
            capacity_snapshot_requests: self.p_requests.load(SeqCst),
            pressure_coalesced: self.p_coalesced.load(SeqCst),
            pressure_foreign_requests: self.p_foreign_requests.load(SeqCst),
            pressure_wake_sent: self.p_wake_sent.load(SeqCst),
            pressure_wake_full: self.p_wake_full.load(SeqCst),
            pressure_wake_gone: self.p_wake_gone.load(SeqCst),
            pressure_wake_applied: self.p_wake_applied.load(SeqCst),
            pressure_wake_stale: self.p_wake_stale.load(SeqCst),
            pressure_wake_suppressed: self.p_wake_suppressed.load(SeqCst),
            pressure_token: tok,
            pressure_token_acquired: self.p_token_acquired.load(SeqCst),
            pressure_token_released: self.p_token_released.load(SeqCst),
            pressure_token_release_rejected: self.p_token_release_rejected.load(SeqCst),
            pressure_publish_failed: self.p_publish_failed.load(SeqCst),
            pressure_wake_resent: self.p_wake_resent.load(SeqCst),
            pressure_wanted_timeout: self.p_wanted_timeout.load(SeqCst),
            pressure_donor_unneeded: self.p_donor_unneeded.load(SeqCst),
            pressure_donor_stale: self.p_donor_stale.load(SeqCst),
            pressure_donor_terminal: self.p_donor_terminal.load(SeqCst),
            pressure_donor_no_record: self.p_donor_no_record.load(SeqCst),
            pressure_inflight_age_ms: inflight_age_ms,
            pressure_inflight_stalled: self.p_inflight_stalled.load(SeqCst),
            pressure_cooldown_skips: self.p_cooldown_skips.load(SeqCst),
            pressure_no_new_records: self.p_no_new_records.load(SeqCst),
            pressure_insufficient: self.p_insufficient.load(SeqCst),
            capacity_snapshots_completed: self.p_completed.load(SeqCst),
            pressure_failed: self.p_failed.load(SeqCst),
            pressure_no_progress: self.p_no_progress.load(SeqCst),
            pressure_plans_started: self.p_plans_started.load(SeqCst),
            pressure_s3_started: self.p_s3_started.load(SeqCst),
            pressure_plans_completed: self.p_plans_completed.load(SeqCst),
            pressure_plans_blocked: self.p_plans_blocked.load(SeqCst),
            pressure_plan_block_skips: self.p_plan_block_skips.load(SeqCst),
            pressure_unlinked_bytes: self.p_unlinked.load(SeqCst),
            capacity_snapshot_released_bytes: self.p_released.load(SeqCst),
            pressure_cycle_last_us: self.p_cycle_us_last.load(SeqCst),
            pressure_cycle_total_us: self.p_cycle_us_total.load(SeqCst),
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

/// Credit for `n` admitted Pushes, attached to the batch of records containing them. Not copyable, consumed by value:
/// `confirm` can run only once. Abandoned without `confirm` (write error, send impossible, shard
/// failed), it freezes its margins: no refund.
#[must_use]
pub struct Credit {
    ctl: Arc<CapacityController>,
    n: u64,
    /// Exact bytes of the batch's Push records (excluding margins).
    push_bytes: u64,
}

/// Confirmed physical cost of an append: to be credited to the active segment (`push_bytes` + `consumed`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Confirmed {
    pub push_bytes: u64,
    /// Header of the new segment (8 B) if the append caused a rotation.
    pub consumed: u64,
}

impl Credit {
    pub fn new(ctl: Arc<CapacityController>, n: u64, push_bytes: u64) -> Option<Self> {
        (n > 0).then_some(Self { ctl, n, push_bytes })
    }

    pub fn tickets(&self) -> u64 {
        self.n
    }

    /// To be called only when the physical cost of the append is established. `rotated`: this batch's append created a
    /// segment (at most one). This rotation consumes one 8 B margin; the others are refunded.
    pub fn confirm(mut self, rotated: bool) -> Confirmed {
        let n = std::mem::take(&mut self.n);
        let consumed = if rotated { ROTATION_MARGIN } else { 0 };
        let refund = n * ROTATION_MARGIN - consumed;
        self.ctl.used.fetch_sub(refund, SeqCst);
        self.ctl.refunded.fetch_add(refund, SeqCst);
        self.ctl.rotation_consumed.fetch_add(consumed, SeqCst);
        Confirmed {
            push_bytes: self.push_bytes,
            consumed,
        }
    }

    /// Explicit freeze (equivalent to abandon).
    pub fn freeze(self) {}
}

impl Drop for Credit {
    fn drop(&mut self) {
        if self.n > 0 {
            self.ctl.frozen.fetch_add(self.n * ROTATION_MARGIN, SeqCst);
        }
    }
}

/// Rejection of a refund: the credit stays kept, nothing is modified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseRejected {
    StaleGeneration,
    ExceedsCredited,
    ExceedsUsed,
}

/// Proof that a successful `sync_dir` started after the publication of the unlinks with stamp <= `stamp`. Not copyable.
/// Produced by `Wal::sync_proof`; bound to the incarnation (`gen`) and the shard.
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

/// Right to refund `bytes` (the `credited` of a durably deleted segment). Not copyable, private constructor,
/// consumed by `CapacityController::release`.
#[must_use]
#[derive(Debug)]
pub struct ReleaseToken {
    shard: u16,
    gen: u64,
    bytes: u64,
    /// Segment deleted by a pressure snapshot: the refund is attributed to the cycle (C1c).
    pressure: bool,
}

impl ReleaseToken {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Token forged for negative tests (deliberate double refund). C-3: absent from the ordinary build;
    /// available only with the `test-hooks` feature (not enabled by default) or `cfg(test)`.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn forged_for_test(shard: u16, gen: u64, bytes: u64) -> Self {
        Self {
            shard,
            gen,
            bytes,
            pressure: false,
        }
    }
}

/// Physical identity (dev, ino); `None` if unavailable.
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
    /// Bytes of this segment actually counted in `used` (never `metadata.len()`).
    credited: u64,
    state: SegState,
    by_pressure: bool,
}

/// Per-segment registry, owned exclusively by the writer thread. Key = incarnation (never-reused counter);
/// `by_first` designates only the live incarnation of a `first_seq`.
pub struct Ledger {
    ctl: Arc<CapacityController>,
    shard: u16,
    gen: u64,
    entries: BTreeMap<u64, Entry>,
    by_first: BTreeMap<u64, u64>,
    next_inc: u64,
    last_stamp_seen: u64,
    /// True while recording the unlinks of a pressure snapshot (attribution of refunds).
    attribute_pressure: bool,
    pressure: Arc<ShardPressure>,
    pending: Arc<AtomicU64>,
    published_snap_seq: Option<u64>,
}

impl Ledger {
    pub fn new(ctl: Arc<CapacityController>, shard: u16, gen: u64) -> Self {
        ctl.gens.lock().unwrap().insert(shard, gen);
        let pressure = ctl.pressure_handle(shard);
        let pending = ctl
            .pending_by_shard
            .lock()
            .unwrap()
            .entry(shard)
            .or_default()
            .clone();
        Self {
            ctl,
            shard,
            gen,
            entries: BTreeMap::new(),
            by_first: BTreeMap::new(),
            next_inc: 0,
            last_stamp_seen: 0,
            attribute_pressure: false,
            pressure,
            pending,
            published_snap_seq: None,
        }
    }

    fn insert(&mut self, first_seq: u64, ident: Ident, credited: u64) {
        if let Some(old) = self.by_first.remove(&first_seq) {
            // Same `first_seq` recreated while the old incarnation was not seen deleted: conservative.
            if let Some(e) = self.entries.get_mut(&old) {
                if matches!(e.state, SegState::Live) {
                    e.state = SegState::Quarantined;
                    self.ctl.quarantined.fetch_add(e.credited, SeqCst);
                }
            }
        }
        let inc = self.next_inc;
        self.next_inc += 1;
        self.entries.insert(
            inc,
            Entry {
                ident,
                credited,
                state: SegState::Live,
                by_pressure: false,
            },
        );
        self.by_first.insert(first_seq, inc);
        if credited > 0 {
            self.ctl.credited_live.fetch_add(credited, SeqCst);
        }
    }

    /// Segment existing at opening: its `len` bytes are already in `initial` (hence in `used`).
    pub fn on_open_segment(&mut self, first_seq: u64, ident: Ident, len: u64) {
        self.insert(first_seq, ident, len);
    }

    /// Segment created along the way: no byte credited (header and unfunded writes are outside the registry).
    pub fn on_created(&mut self, first_seq: u64, ident: Ident) {
        self.insert(first_seq, ident, 0);
    }

    /// Confirmed cost of an append, attributed to the active segment that received it.
    pub fn on_confirmed(&mut self, active_first_seq: u64, c: Confirmed) {
        let add = c.push_bytes + c.consumed;
        if add == 0 {
            return;
        }
        if !self.by_first.contains_key(&active_first_seq) {
            // Should not happen (Created drained before): the credit is never lost, but not refundable.
            self.insert(active_first_seq, None, 0);
        }
        let inc = self.by_first[&active_first_seq];
        let e = self.entries.get_mut(&inc).unwrap();
        e.credited += add;
        self.ctl.credited_live.fetch_add(add, SeqCst);
    }

    /// Successful unlink of segment `first_seq`, with stamp `stamp`. `ident` and `len` come from a `stat` taken just
    /// before the unlink. Any inconsistency puts the segment in quarantine (no refund).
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
        let verified =
            e.ident.is_some() && e.ident == ident && len.is_some_and(|l| l >= e.credited);
        if verified {
            e.state = SegState::PendingSync {
                stamp,
                since: Instant::now(),
            };
            self.ctl.pending_sync.fetch_add(e.credited, SeqCst);
            self.pending.fetch_add(e.credited, SeqCst);
            if self.attribute_pressure {
                e.by_pressure = true;
                self.ctl.p_unlinked.fetch_add(e.credited, SeqCst);
            }
        } else {
            e.state = SegState::Quarantined;
            self.ctl.quarantined.fetch_add(e.credited, SeqCst);
        }
        self.publish_oldest();
    }

    /// Tokens of deleted segments whose stamp is covered by the proof. A proof from another generation
    /// or another shard is rejected.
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
            self.pending.fetch_sub(e.credited, SeqCst);
            if e.credited > 0 {
                out.push(ReleaseToken {
                    shard: self.shard,
                    gen: self.gen,
                    bytes: e.credited,
                    pressure: e.by_pressure,
                });
            }
        }
        self.publish_oldest();
        out
    }

    /// Result of a `DirSync` processed by the writer: `did_io` false = nothing to synchronize (proof already acquired).
    pub fn note_explicit_done(&self, did_io: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        if did_io {
            self.ctl.explicit_syncs.fetch_add(1, SeqCst);
            self.ctl.barrier_epoch.fetch_add(1, SeqCst);
        } else {
            self.ctl.sync_skipped.fetch_add(1, SeqCst);
        }
    }

    pub fn note_explicit_failed(&self) {
        self.ctl
            .explicit_sync_failures
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn note_explicit_skipped(&self) {
        self.ctl
            .sync_skipped
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Writer: unlinks recorded while `on` is true come from a pressure snapshot.
    pub fn set_pressure_attribution(&mut self, on: bool) {
        self.attribute_pressure = on;
    }

    /// Credits of the live non-active segments that `remove_covered` would delete with bound `bound`: segment `i`
    /// is deletable iff the next one exists and `first(i+1) <= bound + 1`. The active (last) segment is never
    /// counted; an unknown identity would be quarantined at unlink, so it is not counted either.
    fn reclaimable_bytes(&self, bound: u64) -> u64 {
        let firsts: Vec<(&u64, &u64)> = self.by_first.iter().collect();
        firsts
            .windows(2)
            .filter(|w| *w[1].0 <= bound + 1)
            .filter_map(|w| self.entries.get(w[0].1))
            .filter(|e| matches!(e.state, SegState::Live) && e.ident.is_some())
            .map(|e| e.credited)
            .sum()
    }

    /// Writer, after a batch or an event: publishes the sequences (always) and R_unlink (only if the registry
    /// changed or the snapshot bound moved). `bound`: see `Wal::reclaim_bound`; `None` = nothing deletable.
    pub fn publish_pressure(
        &mut self,
        last_seq: u64,
        snap_seq: u64,
        bound: Option<u64>,
        bound2: Option<u64>,
        registry_changed: bool,
    ) {
        if !self.ctl.pressure_enabled() {
            return;
        }
        self.pressure.publish_seqs(last_seq, snap_seq);
        if registry_changed || self.published_snap_seq != Some(snap_seq) {
            self.published_snap_seq = Some(snap_seq);
            self.pressure
                .publish_reclaimable(bound.map_or(0, |b| self.reclaimable_bytes(b)));
            self.pressure
                .publish_reclaimable2(bound2.map_or(0, |b| self.reclaimable_bytes(b)));
        }
    }

    pub fn pressure(&self) -> &Arc<ShardPressure> {
        &self.pressure
    }

    pub fn controller(&self) -> &Arc<CapacityController> {
        &self.ctl
    }

    pub fn has_pending(&self) -> bool {
        self.entries
            .values()
            .any(|e| matches!(e.state, SegState::PendingSync { .. }))
    }

    fn publish_oldest(&self) {
        let mut pending = self.entries.values().filter_map(|e| match e.state {
            SegState::PendingSync { since, .. } => Some(since),
            _ => None,
        });
        let first = pending.next();
        let (oldest, n) = pending.fold((first, first.is_some() as u64), |(o, n), s| {
            (o.map(|o| o.min(s)), n + 1)
        });
        let mut m = self.ctl.oldest_pending_us.lock().unwrap();
        match oldest {
            Some(since) => m.insert(
                self.shard,
                (
                    since.saturating_duration_since(mono_epoch()).as_micros() as u64,
                    n,
                ),
            ),
            None => m.remove(&self.shard),
        };
    }

    /// Sum of `credited` over all registry entries (test invariants).
    pub fn credited_total(&self) -> u64 {
        self.entries.values().map(|e| e.credited).sum()
    }

    /// Releases `tokens` via the controller; a rejection keeps the credit (no implicit refund).
    pub fn apply(&self, tokens: Vec<ReleaseToken>) {
        for t in tokens {
            let pressure = t.pressure;
            if let Ok(b) = self.ctl.release(t) {
                if pressure {
                    self.ctl.p_released.fetch_add(b, SeqCst);
                }
            }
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
        assert_eq!(
            (
                c.diag().used,
                c.diag().released_bytes,
                c.diag().credited_live
            ),
            (0, 293, 0)
        );
    }

    #[test]
    fn pending_age_is_computed_at_read_and_cleared_on_release() {
        let (c, mut l) = ledger(10_000);
        c.add_initial(100);
        l.on_open_segment(1, Some((1, 1)), 100);
        assert_eq!(
            (
                c.diag().pending_segments,
                c.diag().oldest_pending_sync_age_us
            ),
            (0, 0)
        );
        l.on_unlinked(1, 1, Some((1, 1)), Some(100));
        let (a, n) = (
            c.diag().oldest_pending_sync_age_us,
            c.diag().pending_segments,
        );
        std::thread::sleep(std::time::Duration::from_millis(30));
        let b = c.diag().oldest_pending_sync_age_us;
        assert_eq!(n, 1);
        assert!(
            b >= a + 25_000,
            "l'âge croît à la lecture sans événement du writer ({a} -> {b})"
        );
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        l.apply(t);
        assert_eq!(
            (
                c.diag().pending_segments,
                c.diag().oldest_pending_sync_age_us
            ),
            (0, 0)
        );
    }

    fn pending_ledger() -> (Arc<CapacityController>, Ledger, Arc<Mutex<Vec<SyncGuard>>>) {
        let (c, mut l) = ledger(10_000);
        c.set_explicit_sync(true);
        c.add_initial(100);
        l.on_open_segment(1, Some((1, 1)), 100);
        l.on_unlinked(1, 1, Some((1, 1)), Some(100));
        let stash = Arc::new(Mutex::new(Vec::new()));
        let s2 = stash.clone();
        c.register_sync_sender(
            0,
            Box::new(move |g| {
                s2.lock().unwrap().push(g);
                true
            }),
        );
        (c, l, stash)
    }

    #[test]
    fn single_flight_coalesces_a_storm_of_refusals() {
        let (c, _l, stash) = pending_ledger();
        for _ in 0..1000 {
            c.on_refusal(0, 32);
        }
        let d = c.diag();
        assert_eq!(
            (
                stash.lock().unwrap().len(),
                d.explicit_sync_requests,
                d.sync_coalesced
            ),
            (1, 1, 999)
        );
        assert_eq!(d.refused_recoverable_by_sync, 1000);
    }

    #[test]
    fn no_request_without_recoverable_pending_or_without_flag() {
        let (c, _l, stash) = pending_ledger();
        c.set_explicit_sync(false);
        c.on_refusal(0, 32);
        assert!(stash.lock().unwrap().is_empty());
        let (c2, _l2) = ledger(10_000); // no pending
        c2.set_explicit_sync(true);
        c2.on_refusal(0, 32);
        assert_eq!(c2.diag().explicit_sync_requests, 0);
        // pending insufficient to cover the deficit: no useless I/O.
        let (c3, _l3, stash3) = pending_ledger();
        c3.add_initial(20_000); // used >> limit: deficit > pending
        c3.on_refusal(0, 32);
        assert!(stash3.lock().unwrap().is_empty());
        assert_eq!(c3.diag().refused_with_pending, 1);
        assert_eq!(c3.diag().refused_recoverable_by_sync, 0);
    }

    #[test]
    fn send_failure_and_abandoned_message_return_to_idle_without_backoff() {
        let (c, _l, _stash) = pending_ledger();
        c.register_sync_sender(0, Box::new(|_g| false)); // message (hence guard) abandoned
        c.on_refusal(0, 32);
        assert_eq!(
            (c.sync_state(0), c.diag().explicit_send_failures),
            (SyncState::Idle, 1)
        );
        c.on_refusal(0, 32); // immediate new request: no back-off after a mere send failure
        assert_eq!(
            (c.diag().explicit_sync_requests, c.diag().sync_backoff_skips),
            (2, 0)
        );
    }

    #[test]
    fn failed_sync_backs_off_then_allows_a_new_request() {
        let (c, _l, stash) = pending_ledger();
        c.on_refusal(0, 32);
        let g = stash.lock().unwrap().pop().unwrap();
        g.finish(true);
        assert_eq!(c.sync_state(0), SyncState::Idle);
        c.on_refusal(0, 32);
        assert_eq!(
            (stash.lock().unwrap().len(), c.diag().sync_backoff_skips),
            (0, 1)
        );
        std::thread::sleep(std::time::Duration::from_millis(60));
        c.on_refusal(0, 32);
        assert_eq!(stash.lock().unwrap().len(), 1);
    }

    #[test]
    fn stale_guard_never_clears_a_newer_request() {
        let (c, _l, stash) = pending_ledger();
        c.on_refusal(0, 32);
        let old = stash.lock().unwrap().pop().unwrap();
        assert_eq!(
            c.sync_state(0),
            SyncState::Requested {
                request_id: old.request_id()
            }
        );
        c.force_idle_for_test(0);
        c.on_refusal(0, 32);
        let newer = stash.lock().unwrap().pop().unwrap();
        assert!(newer.request_id() > old.request_id());
        drop(old); // old guard: must not erase anything
        assert_eq!(
            c.sync_state(0),
            SyncState::Requested {
                request_id: newer.request_id()
            }
        );
        newer.finish(false);
        assert_eq!(c.sync_state(0), SyncState::Idle);
    }

    #[test]
    fn diag_age_and_count_are_one_snapshot() {
        let (c, mut l) = ledger(1 << 30);
        let c2 = c.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s2 = stop.clone();
        let reader = std::thread::spawn(move || {
            while !s2.load(std::sync::atomic::Ordering::Relaxed) {
                let d = c2.diag();
                assert!(
                    !(d.oldest_pending_sync_age_us > 0 && d.pending_segments == 0),
                    "âge sans segment"
                );
            }
        });
        for i in 1..=2000u64 {
            c.add_initial(10);
            l.on_open_segment(i, Some((1, i)), 10);
            l.on_unlinked(i, i, Some((1, i)), Some(10));
            let t = l.release_due(&SyncProof::new(7, 0, i));
            l.apply(t);
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        reader.join().unwrap();
        assert_eq!(c.diag().pending_segments, 0);
    }

    /// `DirSync` message still queued when the writer stops: destroying the queue releases the single-flight.
    #[test]
    fn queued_message_destroyed_at_writer_shutdown_returns_to_idle() {
        let (c, _l, _stash) = pending_ledger();
        let (tx, rx) = std::sync::mpsc::sync_channel::<SyncGuard>(8);
        c.register_sync_sender(0, Box::new(move |g| tx.try_send(g).is_ok()));
        let before = c.diag();
        c.on_refusal(0, 32); // A is posted, never processed
        let a_id = match c.sync_state(0) {
            SyncState::Requested { request_id } => request_id,
            s => panic!("attendu Requested, obtenu {s:?}"),
        };
        c.on_refusal(0, 32); // coalesced while A is queued
        assert_eq!(
            c.diag().explicit_sync_requests - before.explicit_sync_requests,
            1
        );
        drop(rx); // the writer stops: the queue and message A are destroyed
        assert_eq!(c.sync_state(0), SyncState::Idle);
        let d = c.diag();
        assert_eq!(
            (d.explicit_syncs, d.explicit_sync_failures, d.released_bytes),
            (0, 0, before.released_bytes)
        );
        assert_eq!(
            d.pending_sync_bytes, before.pending_sync_bytes,
            "aucun crédit restitué"
        );
        assert_eq!(c.diag().sync_backoff_skips, 0, "destruction sans back-off");
        // New request B (replacement sender), then late destruction of an old guard A': B intact.
        let stash = Arc::new(Mutex::new(Vec::new()));
        let s2 = stash.clone();
        c.register_sync_sender(
            0,
            Box::new(move |g| {
                s2.lock().unwrap().push(g);
                true
            }),
        );
        c.on_refusal(0, 32);
        let b = stash.lock().unwrap().pop().unwrap();
        assert!(b.request_id() > a_id);
        let old = SyncGuard {
            ctl: c.clone(),
            shard: 0,
            request_id: a_id,
            finished: false,
        };
        drop(old);
        assert_eq!(
            c.sync_state(0),
            SyncState::Requested {
                request_id: b.request_id()
            }
        );
        drop(b);
        assert_eq!(c.sync_state(0), SyncState::Idle);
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
        // 200 unfunded bytes (Claim/Ack) are in the file but never in the registry.
        l.on_unlinked(5, 1, Some((1, 5)), Some(700));
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        assert_eq!(t.iter().map(|t| t.bytes()).sum::<u64>(), 500);
        l.apply(t);
        assert_eq!(c.diag().used, 0);
        // Repeated notification and proof: nothing more.
        l.on_unlinked(5, 1, Some((1, 5)), Some(700));
        assert!(l.release_due(&SyncProof::new(7, 0, 9)).is_empty());
        assert_eq!(
            (c.diag().released_bytes, c.diag().illegal_transition),
            (500, 1)
        );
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
        // Segment 2 keeps 50 credited: a forged token of 100 would exceed them.
        assert_eq!(
            c.release(ReleaseToken::forged_for_test(0, 7, 100)),
            Err(ReleaseRejected::ExceedsCredited)
        );
        let d = c.diag();
        assert_eq!(
            (d.used, d.credited_live, d.double_release_rejected),
            (50, 50, 1)
        );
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
        assert_eq!(
            c.release(ReleaseToken::forged_for_test(0, 6, 100)),
            Err(ReleaseRejected::StaleGeneration)
        );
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
        l.on_unlinked(3, 3, Some((1, 3)), Some(50)); // smaller than the credited amount
        assert!(l.release_due(&SyncProof::new(7, 0, 9)).is_empty());
        let d = c.diag();
        assert_eq!(
            (d.used, d.quarantined_bytes, d.released_bytes),
            (300, 300, 0)
        );
    }

    #[test]
    fn recreated_first_seq_never_merges_incarnations() {
        let (c, mut l) = ledger(10_000);
        c.add_initial(100);
        l.on_open_segment(4, Some((1, 4)), 100);
        l.on_created(4, Some((1, 44))); // recreated without an observed unlink: the old incarnation is quarantined
        l.on_unlinked(4, 1, Some((1, 44)), Some(8));
        assert!(l.release_due(&SyncProof::new(7, 0, 1)).is_empty());
        let d = c.diag();
        assert_eq!(
            (d.used, d.quarantined_bytes, d.released_bytes),
            (100, 100, 0)
        );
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
        assert_eq!(
            (
                d.used,
                d.frozen_margin,
                d.refunded_margin,
                d.rotation_consumed
            ),
            (396, 8, 16, 8)
        );
    }

    fn pressure_ledger() -> (Arc<CapacityController>, Ledger) {
        let (c, mut l) = ledger(1000);
        c.set_pressure(true);
        c.set_explicit_sync(true);
        c.add_initial(950);
        l.on_open_segment(1, Some((1, 1)), 400);
        l.on_open_segment(11, Some((1, 2)), 400);
        l.on_open_segment(21, Some((1, 3)), 150);
        (c, l)
    }

    #[test]
    fn pressure_request_needs_new_records_and_enough_reclaimable() {
        let (c, mut l) = pressure_ledger();
        // Deficit 53; no record since the last snapshot: nothing to gain.
        l.publish_pressure(30, 30, Some(30), Some(30), true);
        c.on_refusal(0, 32);
        assert_eq!(
            (
                c.diag().pressure_no_new_records,
                c.diag().capacity_snapshot_requests
            ),
            (1, 0)
        );
        // The active segment (21) is never counted: 400 + 400 reclaimable, well beyond 53.
        l.publish_pressure(40, 30, Some(40), Some(40), true);
        c.on_refusal(0, 32);
        c.on_refusal(0, 32);
        let d = c.diag();
        assert_eq!(
            (
                d.capacity_snapshot_requests,
                d.pressure_coalesced,
                d.pressure_insufficient
            ),
            (1, 1, 0)
        );
        assert!(l.pressure().wanted());
        // Low bound (two-generation retention): only the first segment is covered; 400 >= 53 remains sufficient,
        // but a deficit larger than the reclaimable amount is refused.
        l.publish_pressure(40, 30, Some(10), Some(10), true);
        assert_eq!(l.pressure().begin(&c), Some(1));
        l.pressure().finish(&c, 1, true);
        std::thread::sleep(std::time::Duration::from_millis(60));
        c.on_refusal(0, 500); // deficit 553 > 400 + pending 0
        assert_eq!(c.diag().pressure_insufficient, 1);
        assert!(!l.pressure().wanted());
    }

    #[test]
    fn pressure_cycle_backs_off_without_progress_and_ignores_stale_finish() {
        let (c, mut l) = pressure_ledger();
        l.publish_pressure(40, 30, Some(40), Some(40), true);
        c.on_refusal(0, 32);
        let p = l.pressure().clone();
        assert_eq!(p.begin(&c), Some(1));
        assert_eq!(p.inflight_cycle(), Some(1));
        p.finish(&c, 99, true); // unknown cycle: no effect
        assert_eq!(p.inflight_cycle(), Some(1));
        p.finish(&c, 1, true); // finished with no byte refunded: cooldown
        p.finish(&c, 1, true); // double finish: no effect
        let d = c.diag();
        assert_eq!(
            (
                d.capacity_snapshots_completed,
                d.pressure_no_progress,
                d.capacity_snapshot_released_bytes
            ),
            (1, 1, 0)
        );
        c.on_refusal(0, 32);
        assert_eq!(
            (
                c.diag().pressure_cooldown_skips,
                c.diag().capacity_snapshot_requests
            ),
            (1, 1)
        );
        std::thread::sleep(std::time::Duration::from_millis(60));
        c.on_refusal(0, 32);
        assert_eq!(c.diag().capacity_snapshot_requests, 2, "le cooldown expire");
    }

    #[test]
    fn pressure_release_is_attributed_only_after_proof() {
        let (c, mut l) = pressure_ledger();
        l.publish_pressure(40, 30, Some(40), Some(40), true);
        c.on_refusal(0, 32);
        let p = l.pressure().clone();
        let id = p.begin(&c).unwrap();
        l.set_pressure_attribution(true);
        l.on_unlinked(1, 1, Some((1, 1)), Some(400));
        l.set_pressure_attribution(false);
        assert_eq!(
            (
                c.diag().pressure_unlinked_bytes,
                c.diag().used,
                c.diag().capacity_snapshot_released_bytes
            ),
            (400, 950, 0)
        );
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        l.apply(t);
        p.finish(&c, id, true);
        let d = c.diag();
        assert_eq!((d.used, d.capacity_snapshot_released_bytes), (550, 400));
        // Immediate return to Idle after a recovery.
        c.on_refusal(0, 32);
        assert_eq!(c.diag().pressure_cooldown_skips, 0);
    }

    fn plan_started() -> (Arc<CapacityController>, Ledger, Arc<ShardPressure>, u64) {
        let (c, mut l) = pressure_ledger();
        // R_1 = 400 (low bound), R_2 = 800: a deficit of 453 is covered only by the plan.
        l.publish_pressure(40, 30, Some(10), Some(40), true);
        c.on_refusal(0, 400);
        let p = l.pressure().clone();
        assert_eq!(
            (
                c.diag().pressure_plans_started,
                c.diag().capacity_snapshot_requests
            ),
            (1, 1)
        );
        let id = p.begin(&c).unwrap();
        (c, l, p, id)
    }

    #[test]
    fn r2_plan_waits_for_new_record_then_runs_s3_once() {
        let (c, mut l, p, id) = plan_started();
        p.finish(&c, id, true); // S2: nothing refunded -> wait (neither cooldown nor new plan)
        l.publish_pressure(40, 40, Some(40), Some(40), true); // the writer publishes S2's seq
        assert!(!p.s3_ready(), "aucun refus observé depuis S2");
        for _ in 0..1000 {
            c.on_refusal(0, 400);
        }
        let d = c.diag();
        assert_eq!(
            (
                d.pressure_plans_started,
                d.capacity_snapshot_requests,
                d.pressure_cooldown_skips
            ),
            (1, 1, 0),
            "un seul plan actif"
        );
        assert!(
            !p.s3_ready(),
            "aucun record neuf : last_seq == snapshot_seq"
        );
        l.publish_pressure(41, 40, Some(40), Some(40), false);
        assert!(p.s3_ready());
        let id3 = p.begin_s3(&c).unwrap();
        assert!(p.begin_s3(&c).is_none() && !p.s3_ready());
        l.set_pressure_attribution(true);
        l.on_unlinked(1, 1, Some((1, 1)), Some(400));
        l.set_pressure_attribution(false);
        assert_eq!(
            c.diag().capacity_snapshot_released_bytes,
            0,
            "aucune restitution avant la preuve"
        );
        let t = l.release_due(&SyncProof::new(7, 0, 1));
        l.apply(t);
        p.finish(&c, id3, true);
        let d = c.diag();
        assert_eq!(
            (
                d.pressure_s3_started,
                d.pressure_plans_completed,
                d.pressure_plans_blocked,
                d.capacity_snapshot_released_bytes
            ),
            (1, 1, 0, 400)
        );
        c.on_refusal(0, 400);
        assert_eq!(
            c.diag().pressure_cooldown_skips,
            0,
            "retour immédiat à Idle après récupération"
        );
    }

    #[test]
    fn r2_failed_s2_never_starts_s3_and_blocks_same_deficit() {
        let (c, mut l, p, id) = plan_started();
        p.finish(&c, id, false);
        let d = c.diag();
        assert_eq!(
            (
                d.pressure_failed,
                d.pressure_plans_blocked,
                d.pressure_s3_started
            ),
            (1, 1, 0)
        );
        l.publish_pressure(41, 30, Some(10), Some(40), false);
        assert!(!p.s3_ready());
        std::thread::sleep(std::time::Duration::from_millis(60));
        c.on_refusal(0, 400);
        let d = c.diag();
        assert_eq!(
            (d.pressure_plans_started, d.pressure_plan_block_skips),
            (2, 0),
            "last_seq a changé : nouveau plan permis"
        );
    }

    #[test]
    fn r2_s3_without_recovery_is_structural_block_until_new_record() {
        let (c, mut l, p, id) = plan_started();
        p.finish(&c, id, true);
        c.on_refusal(0, 400);
        l.publish_pressure(41, 40, Some(40), Some(40), true);
        let id3 = p.begin_s3(&c).unwrap();
        p.finish(&c, id3, true); // S3 succeeded but no credit refunded
        let d = c.diag();
        assert_eq!(
            (
                d.pressure_plans_blocked,
                d.pressure_plans_completed,
                d.pressure_no_progress
            ),
            (1, 0, 2)
        );
        std::thread::sleep(std::time::Duration::from_millis(120));
        l.publish_pressure(41, 41, Some(10), Some(41), true);
        c.on_refusal(0, 400);
        let d = c.diag();
        assert_eq!(
            (d.pressure_plans_started, d.pressure_plan_block_skips),
            (1, 0),
            "R_1/R_2 inchangés sans record neuf"
        );
        l.publish_pressure(42, 41, Some(10), Some(42), true);
        c.on_refusal(0, 400);
        assert_eq!(
            c.diag().pressure_plans_started,
            2,
            "un record neuf autorise un nouveau plan"
        );
    }
}

#[cfg(test)]
#[path = "capacity_r88_tests.rs"]
mod r88_tests;
