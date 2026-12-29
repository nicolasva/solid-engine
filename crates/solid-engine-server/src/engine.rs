//! Engine runtime: one thread per shard (shared-nothing), bounded mailboxes,
//! command routing and event-driven wakeup of waiting workers.

use crate::wal_observer;
use solid_engine_core::capacity::CapacityController;
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::partition::Partition;
use solid_engine_core::record::LogBatch;
use solid_engine_core::shard::{AutoPush, Shard, AUTO_ID_ATTEMPTS};
use solid_engine_core::*;
use solid_engine_storage::{migration, routes, DataDirLock, ExactValidator, Wal};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Reply channel of a command: a callback invoked exactly once by the thread that
/// releases the reply (shard or WAL writer). It must stay short and never block.
///
/// Guard C-2.3 (option B): when destroyed without `send`, a `Reply` NEVER calls its callback (Drop). It transfers its finalizer
/// to the recovery bin of the current thread (see `Recovery`), finalized outside Drop, outside unwind and outside any lock.
pub struct Reply<T: 'static>(Option<Box<dyn Callback<T>>>);

/// Finalizer erased over `T`: only the error path is usable by recovery.
trait Fail: Send {
    fn fail(self: Box<Self>, e: EngineError);
}

trait Callback<T>: Fail {
    fn call(self: Box<Self>, r: Result<T>);
}

struct Cb<T, F>(F, std::marker::PhantomData<fn(T)>);

impl<T, F: FnOnce(Result<T>) + Send> Fail for Cb<T, F> {
    fn fail(self: Box<Self>, e: EngineError) {
        (self.0)(Err(e));
    }
}

impl<T, F: FnOnce(Result<T>) + Send> Callback<T> for Cb<T, F> {
    fn call(self: Box<Self>, r: Result<T>) {
        (self.0)(r);
    }
}

impl<T: 'static> Reply<T> {
    fn send(mut self, result: Result<T>) -> std::result::Result<(), ()> {
        if let Some(cb) = self.0.take() {
            cb.call(result);
        }
        Ok(())
    }
}

impl<T: Send + 'static> Reply<T> {
    fn new(f: impl FnOnce(Result<T>) + Send + 'static) -> Self {
        Self(Some(Box::new(Cb(f, std::marker::PhantomData))))
    }
}

impl<T: 'static> Drop for Reply<T> {
    /// Pure transfer, with no callback, lock or atomic on the nominal path (`None`: one branch).
    fn drop(&mut self) {
        if let Some(cb) = self.0.take() {
            transfer_reply(cb);
        }
    }
}

struct Recovery {
    armed: bool,
    items: Vec<Box<dyn Fail>>,
}

thread_local! {
    /// Recovery bin of the current thread: armed only by an owning thread (shard, reactor). Thread-local:
    /// no global registry, no lock.
    static RECOVERY: std::cell::RefCell<Recovery> = const { std::cell::RefCell::new(Recovery { armed: false, items: Vec::new() }) };
}

/// Oracles C-2.3-B.
pub static REPLY_TRANSFERRED: AtomicU64 = AtomicU64::new(0);
pub static REPLY_RECOVERED: AtomicU64 = AtomicU64::new(0);
/// Armed `Reply` destroyed outside an owning thread: no recovery possible (channel disconnection only).
pub static REPLY_DROPPED_UNOWNED: AtomicU64 = AtomicU64::new(0);
pub static REPLY_TRANSFER_FAILED: AtomicU64 = AtomicU64::new(0);

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn reserve_one(
    items: &mut Vec<Box<dyn Fail>>,
) -> std::result::Result<(), std::collections::TryReserveError> {
    items.try_reserve(1)
}

/// Deterministic injection of a reservation failure (Q-OOM validation, never a real OOM); absent from ordinary binaries.
#[cfg(feature = "snapshot-fault-injection")]
fn reserve_one(
    items: &mut Vec<Box<dyn Fail>>,
) -> std::result::Result<(), std::collections::TryReserveError> {
    use std::io::Write;
    if fault::FAIL_TRANSFER_RESERVE.load(Ordering::SeqCst) {
        let _ = std::io::stderr()
            .write_all(b"Q-OOM injection active: try_reserve(1) failure simulated\n");
        // Real `try_reserve` error obtained without allocating: requested capacity is impossible.
        return Vec::<u8>::new().try_reserve(usize::MAX);
    }
    items.try_reserve(1)
}

fn transfer_reply<T: 'static>(cb: Box<dyn Callback<T>>) {
    let f: Box<dyn Fail> = cb;
    let left = RECOVERY.try_with(|c| match c.try_borrow_mut() {
        Ok(mut r) if r.armed => match reserve_one(&mut r.items) {
            Ok(()) => {
                r.items.push(f);
                REPLY_TRANSFERRED.fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(_) => {
                // Fail-stop (Q-OOM): the responsibility can no longer be kept; destroying it silently would be a loss.
                // Stops the entire PROCESS (healthy shards included), without allocation or callback; exception limited to this case.
                REPLY_TRANSFER_FAILED.fetch_add(1, Ordering::SeqCst);
                std::process::abort()
            }
        },
        _ => {
            REPLY_DROPPED_UNOWNED.fetch_add(1, Ordering::Relaxed);
            Some(f)
        }
    });
    // Bin unavailable (thread at end of life): destruction, channel disconnection as before, never a call here.
    if let Ok(Some(f)) = left {
        drop(f);
    } else if left.is_err() {
        REPLY_DROPPED_UNOWNED.fetch_add(1, Ordering::Relaxed);
    }
}

fn arm_recovery() {
    RECOVERY.with(|c| c.borrow_mut().armed = true);
}

/// Finalizes (Unknown) everything the thread received by transfer, until empty (reentrant transfers included). To be called outside
/// unwind, outside Drop, outside any lock, AFTER `drop(rx)` (std destroys the channel buffer in `drop(rx)`).
fn drain_recovery(unknown: &EngineError) {
    loop {
        let items = RECOVERY.with(|c| std::mem::take(&mut c.borrow_mut().items));
        if items.is_empty() {
            return;
        }
        for f in items {
            if IN_RESPONSIBLE_DROP.with(|c| c.get()) {
                CALLBACK_FROM_DROP.fetch_add(1, Ordering::SeqCst);
            }
            if std::thread::panicking() {
                CALLBACK_WHILE_PANICKING.fetch_add(1, Ordering::SeqCst);
            }
            REPLY_RECOVERED.fetch_add(1, Ordering::SeqCst);
            let e = unknown.clone();
            if let Err(payload) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || f.fail(e)))
            {
                WRITER_CALLBACK_PANICS.fetch_add(1, Ordering::Relaxed);
                let _ =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
            }
        }
    }
}

/// Final drain then disarm: no further transfer will be recovered on this thread.
fn disarm_recovery(unknown: &EngineError) {
    drain_recovery(unknown);
    RECOVERY.with(|c| c.borrow_mut().armed = false);
}

/// What the router knows of a push, for the shard that receives it.
#[derive(Clone, Copy)]
pub(crate) struct PushMark {
    /// Identifier generated by the engine (never an explicit duplicate).
    pub(crate) auto: bool,
    /// Partition of the key, if the data directory is divided into partitions.
    partition: Option<Partition>,
}

pub(crate) enum Cmd {
    Push(PushRequest, PushMark, Reply<AutoPush>),
    PushMany(Vec<(PushRequest, PushMark)>, Reply<Vec<Result<AutoPush>>>),
    /// C2.4-c3: push to an Exact reference (already validated as published by the engine before sending). Distinct variant: no
    /// change to the Legacy path.
    PushManyRef(
        solid_engine_core::channel_ref::ChannelRef,
        Vec<(PushRequest, PushMark)>,
        Reply<Vec<Result<AutoPush>>>,
    ),
    PushRef(
        solid_engine_core::channel_ref::ChannelRef,
        PushRequest,
        PushMark,
        Reply<AutoPush>,
    ),
    ClaimManyRef {
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Vec<ClaimedJob>>,
    },
    Claim {
        channel_id: u16,
        lease_ms: u32,
        /// Cancellation gate of the requesting connection: arbitrated within the shard's turn, before the reservation.
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Option<ClaimedJob>>,
    },
    /// `budget`: encoded bytes available for the jobs of this reply (`claimed_job_cost`).
    ClaimMany {
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Vec<ClaimedJob>>,
    },
    /// Like `ClaimMany`, but delivers already-encoded `Dispatch` frames (payload copied only once).
    ClaimDispatch {
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        /// Maximum body bytes for the whole round (P4-c): `usize::MAX` = unbounded (internal calls with no network output).
        budget: usize,
        sent: Instant,
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Vec<solid_engine_protocol::DispatchBody>>,
    },
    AckMany(Vec<Reservation>, Reply<Vec<Option<EngineError>>>),
    Ack(Reservation, Reply<()>),
    Nack(Reservation, NackKind, Reply<()>),
    Extend(Reservation, u32, Reply<u64>),
    Get(u128, Reply<JobView>),
    Cancel(u128, Reply<()>),
    /// C2.3: read with birth token; cancellation conditioned on the observed identity (same shard turn).
    Observe(u128, Reply<Observation>),
    ObserveRef(ChannelRef, u128, Reply<ObservationRef>),
    CancelIfRef(Box<ObservationRef>, Reply<()>),
    StatsRef(ChannelRef, Reply<Stats>),
    CancelIf(Observation, Reply<()>),
    Stats(Option<u16>, Reply<Stats>),
    /// V3-B2: wakes the thread of a donor shard so that it observes `Wanted` at the following `flush`. No reply, no
    /// effect on the shard, no WAL record; `epoch` identifies the requested cycle (an old wakeup has no effect).
    PressureWake(u64),
    /// Experimental SPSC: shard wakeup token (no reply, no business effect).
    LaneWake,
    /// Experimental SPSC (D2): the shard applies lane `lane` (cycle `epoch`) up to `frontier` publications before continuing.
    Barrier {
        lane: u32,
        epoch: u64,
        frontier: u64,
    },
    /// Work of a relay (`outbox`).
    Work(outbox::Work),
    /// Validation only: blocks the shard thread until the gate is released.
    #[cfg(feature = "snapshot-fault-injection")]
    TestStall(Arc<StallGate>),
    Shutdown,
}

/// Writer fault injections (validation only: feature `snapshot-fault-injection`, absent from production builds).
#[cfg(feature = "snapshot-fault-injection")]
pub mod fault {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    /// The writer fails (`fail`) on receiving the next `Snapshot` message, before any processing.
    pub static FAIL_ON_SNAPSHOT_MSG: AtomicBool = AtomicBool::new(false);
    /// `snapshot_begin` fails on the next call (worker mode only: the only path that calls it).
    pub static SNAPSHOT_BEGIN_FAIL: AtomicBool = AtomicBool::new(false);
    /// Sending the job to the snapshot worker fails on the next call (dead worker).
    pub static WORKER_SEND_FAIL: AtomicBool = AtomicBool::new(false);
    /// The writer of this shard panics on receiving the next `Append`/`Commit` (`usize::MAX` = none).
    pub static PANIC_AT_APPEND: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// The snapshot worker panics in `publish` on the next job (before any write).
    /// C-2.3: the writer panics after a successful sync (durable proof acquired), before the replies are released.
    pub static WRITER_PANIC_AFTER_SYNC_OK: AtomicBool = AtomicBool::new(false);
    /// C-2.3: the next `flush` Commit first kills the writer (empty message + panic) and waits for its finalizer to finish,
    /// then attempts the real send: deterministic `SendError` (the failure flag was tested beforehand).
    pub static KILL_WRITER_BEFORE_SEND: AtomicBool = AtomicBool::new(false);
    /// AN-C-WD-01: shard thread panics at the end of the next `flush` (after the send), only once.
    pub static SHARD_PANIC_AFTER_FLUSH: AtomicBool = AtomicBool::new(false);
    /// Number of completed writer finalizers (after `drop(rx)` and draining of `Orphans`).
    pub static WRITER_FINALIZED: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    /// Number of real passes through the `SendError` recovery of `flush`.
    pub static SEND_ERROR_RECOVERED: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    pub static WORKER_PANIC_IN_PUBLISH: AtomicBool = AtomicBool::new(false);
    /// Same, but after a successful `publish` (the file is published, the result is lost by the panic).
    pub static WORKER_PANIC_AFTER_PUBLISH: AtomicBool = AtomicBool::new(false);
    /// L5: the writer (without worker) panics right after receiving the ticket of a `Snapshot` message.
    pub static WRITER_PANIC_ON_SNAPSHOT_MSG: AtomicBool = AtomicBool::new(false);
    /// L5: the writer (with worker) panics right after successfully sending the job to the worker, before any local update.
    pub static WRITER_PANIC_AFTER_WORKER_SEND: AtomicBool = AtomicBool::new(false);
    /// L5: delay (ms) before this panic, to let the worker queue a `SnapDone` that the writer will never consume.
    pub static WRITER_PANIC_AFTER_WORKER_SEND_DELAY_MS: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    /// L5: the writer panics as soon as it receives a `SnapDone`, before taking its ticket.
    pub static WRITER_PANIC_ON_SNAPDONE: AtomicBool = AtomicBool::new(false);
    /// L6: the shard panics right after the ticket is created (`begin` done), before the snapshot is sent.
    pub static SHARD_PANIC_AFTER_BEGIN: AtomicBool = AtomicBool::new(false);
    /// R1-A: the reactor of this shard panics on the next `direct_flush` (before `apply`); single use (`usize::MAX` = none).
    pub static REACTOR_PANIC_SHARD: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// R1-A: if true, the panic only occurs when the mailbox contains at least one command.
    /// P4-c2 / D926: the NON-direct reactor of the given index panics on its next loop turn; single use (`usize::MAX` = none).
    pub static REACTOR_NONDIRECT_PANIC: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// P4-c2 / D977: reduced caps for temporary threads (global, local per connection); `usize::MAX` = nominal value.
    pub static WAIT_LIMIT_OVERRIDE: AtomicUsize = AtomicUsize::new(usize::MAX);
    pub static CONN_WAIT_LIMIT_OVERRIDE: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// The next temporary thread panics in its work (single use).
    pub static TEMP_THREAD_PANIC: AtomicBool = AtomicBool::new(false);
    /// D1029: single collector panic (the collector then stays dead for the process).
    pub static REAPER_PANIC: AtomicBool = AtomicBool::new(false);
    /// Acquisitions and releases of a temporary thread's capacity (one local + global pair): equal at rest.
    pub static TEMP_ACQUIRED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static TEMP_RELEASED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    /// Temporary threads whose `join` succeeded (termination observed): the release follows.
    pub static TEMP_JOINED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    /// Refusals by local quota, refusals by global cap.
    pub static TEMP_REFUSED_LOCAL: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    pub static TEMP_REFUSED_GLOBAL: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    pub static REACTOR_PANIC_NEEDS_CMD: AtomicBool = AtomicBool::new(true);
    /// C-2.3 Linux: the reactor panics during `apply`, before the command of index k of the batch; value = (shard << 32) | k, usize::MAX = none.
    pub static REACTOR_APPLY_PANIC: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// C-2.3 Linux: the reactor panics right after `apply` if `pending` is not empty, before any finalization; value = shard.
    pub static REACTOR_PANIC_AFTER_APPLY: AtomicUsize = AtomicUsize::new(usize::MAX);
    pub static FAIL_TRANSFER_RESERVE: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);
    /// Q-START: reactor panic before `open` (failed startup).
    pub static START_PANIC_BEFORE_OPEN: AtomicBool = AtomicBool::new(false);
    /// Q-START: reactor panic after `open`, before `ready`; waits (bounded) until a command has been admitted in the window.
    pub static START_PANIC_AFTER_OPEN: AtomicBool = AtomicBool::new(false);
    pub static START_WINDOW_ADMITTED: AtomicBool = AtomicBool::new(false);
    pub fn reactor_start_hook(after_open: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        if !after_open {
            if START_PANIC_BEFORE_OPEN.swap(false, SeqCst) {
                panic!("Q-START injected reactor panic before open");
            }
            return;
        }
        if START_PANIC_AFTER_OPEN.swap(false, SeqCst) {
            let t = std::time::Instant::now();
            while !START_WINDOW_ADMITTED.load(SeqCst)
                && t.elapsed() < std::time::Duration::from_secs(10)
            {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            panic!("Q-START injected reactor panic after open, before ready");
        }
    }
    pub type DropHook = Box<dyn Fn(usize) + Send + Sync>;
    /// R1-A: called during reactor destruction (after `SealOnDrop`), to observe the mailbox during the unwind.
    pub static REACTOR_DROP_HOOK: std::sync::Mutex<Option<DropHook>> = std::sync::Mutex::new(None);
    /// AN-C-WD-02: called by `shard_thread` when the consumer is still open but will read nothing more:
    /// step 0 = after the last `try_recv` of the panic path, before `drop(rx)`; step 1 = end of the normal path, `rx` still alive.
    pub type DrainHook = std::sync::Arc<dyn Fn(usize, u8) + Send + Sync>;
    pub static SHARD_DRAIN_HOOK: std::sync::Mutex<Option<DrainHook>> = std::sync::Mutex::new(None);
    pub(crate) fn drain_hook(shard: usize, stage: u8) {
        let h = SHARD_DRAIN_HOOK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(h) = h {
            h(shard, stage);
        }
    }
    /// C-2.3 (M-NC-1): holds the writer for that many ms after writing a `Commit` batch (only once), before sync and release.
    pub static WRITER_COMMIT_DELAY_MS: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    /// C-2.3 (bound): writer channel capacity and maximum group size, for a reduced-capacity harness (0 = real value).
    pub static WAL_CHANNEL_CAP_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
    pub static WAL_BATCH_CAP_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
    /// D1644 (coalescing witnesses): number of `Commit` group syncs and maximum group size (messages).
    pub static COMMIT_SYNCS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static MAX_GROUP_MSGS: AtomicUsize = AtomicUsize::new(0);
}

/// Blocking gate of a shard (test infrastructure, feature `snapshot-fault-injection`).
/// G3-b2-R1 (qualification only, feature `spsc-test-hooks`): deterministic suspension between taking the snapshot of the
/// lanes and reading the mailbox, and bounded log of business applications (Push / Cancel) with their source.
/// Absent from any ordinary build: no instruction is emitted on the hot path without the feature.
#[cfg(feature = "spsc-test-hooks")]
pub mod spsc_hooks {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    pub const JOURNAL_CAP: usize = 4096;
    pub const SRC_MAILBOX: u8 = 0;
    pub const SRC_LANE: u8 = 1;
    pub const KIND_PUSH: u8 = 1;
    pub const KIND_CANCEL: u8 = 2;

    static ARMED: AtomicBool = AtomicBool::new(false);
    static REACHED: AtomicBool = AtomicBool::new(false);
    static RELEASED: AtomicBool = AtomicBool::new(false);
    pub static OVERFLOW: AtomicU64 = AtomicU64::new(0);
    static JOURNAL: Mutex<Vec<(u8, u8, u128)>> = Mutex::new(Vec::new());

    /// Arms a single suspension and clears the log.
    pub fn arm() {
        JOURNAL.lock().unwrap().clear();
        OVERFLOW.store(0, Ordering::SeqCst);
        REACHED.store(false, Ordering::SeqCst);
        RELEASED.store(false, Ordering::SeqCst);
        ARMED.store(true, Ordering::SeqCst);
    }

    /// The shard is suspended in the window.
    pub fn reached() -> bool {
        REACHED.load(Ordering::SeqCst)
    }

    pub fn release() {
        RELEASED.store(true, Ordering::SeqCst);
    }

    /// (source, kind, job_id) in the actual application order on the shard thread.
    pub fn journal() -> Vec<(u8, u8, u128)> {
        // A saturation would make applications disappear: the witness then fails, never conclusive.
        assert_eq!(
            OVERFLOW.load(Ordering::SeqCst),
            0,
            "journal saturé ({JOURNAL_CAP} entrées) : témoin non concluant"
        );
        JOURNAL.lock().unwrap().clone()
    }

    pub(crate) fn point() {
        if ARMED.swap(false, Ordering::SeqCst) {
            REACHED.store(true, Ordering::SeqCst);
            let t = Instant::now();
            while !RELEASED.load(Ordering::SeqCst) {
                assert!(
                    t.elapsed() < Duration::from_secs(30),
                    "fenêtre jamais libérée"
                );
                std::thread::sleep(Duration::from_micros(200));
            }
        }
    }

    pub const STAGE_PUB_LANE: u8 = 1;
    pub const STAGE_PUB_MAILBOX: u8 = 2;
    pub const STAGE_CONSUME: u8 = 3;
    pub const STAGE_APPLY: u8 = 4;
    pub const STAGE_AUTH: u8 = 5;
    /// Publication refusal (lane full), recorded before the error is returned; the command is neither published nor applied.
    pub const STAGE_FULL: u8 = 6;
    pub const EVENTS_CAP: usize = 65536;

    const HOLD_SHARDS: usize = 64;
    static CONS_HOLD: [AtomicBool; HOLD_SHARDS] = [const { AtomicBool::new(false) }; HOLD_SHARDS];
    static CONS_HELD: [AtomicBool; HOLD_SHARDS] = [const { AtomicBool::new(false) }; HOLD_SHARDS];

    /// D1411: suspends (or resumes) the consumer thread of shard `shard` at the start of its next turn.
    /// Lanes are no longer consumed; neither capacities nor network admission are modified.
    pub fn consumer_hold(shard: usize, on: bool) {
        CONS_HOLD[shard].store(on, Ordering::SeqCst);
    }

    /// Blocks until the shard's consumer is actually suspended.
    pub fn consumer_wait_held(shard: usize) {
        let t = Instant::now();
        while !CONS_HELD[shard].load(Ordering::SeqCst) {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "le consommateur du shard {shard} n'est jamais suspendu"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub(crate) fn consumer_gate(shard: usize) {
        if shard < HOLD_SHARDS && CONS_HOLD[shard].load(Ordering::SeqCst) {
            CONS_HELD[shard].store(true, Ordering::SeqCst);
            let t = Instant::now();
            while CONS_HOLD[shard].load(Ordering::SeqCst) {
                assert!(
                    t.elapsed() < Duration::from_secs(60),
                    "suspension du consommateur jamais levée"
                );
                std::thread::sleep(Duration::from_micros(200));
            }
            CONS_HELD[shard].store(false, Ordering::SeqCst);
        }
    }

    static SEQ: AtomicU64 = AtomicU64::new(1);
    pub static EVENTS_OVERFLOW: AtomicU64 = AtomicU64::new(0);
    static EVENTS: Mutex<Vec<Event>> = Mutex::new(Vec::new());
    std::thread_local! {
        static CUR: std::cell::Cell<(u8, u128)> = const { std::cell::Cell::new((0, 0)) };
    }

    /// Causal oracle event: `seq` is a total logging order, never a business sequencer.
    #[derive(Clone, Copy, Debug)]
    pub struct Event {
        pub seq: u64,
        pub stage: u8,
        pub src: u8,
        pub kind: u8,
        pub id: u128,
    }

    /// Logging-order stamp, usable by the test client (send / receive).
    pub fn tick() -> u64 {
        SEQ.fetch_add(1, Ordering::SeqCst)
    }

    pub fn events_clear() {
        EVENTS.lock().unwrap().clear();
        EVENTS_OVERFLOW.store(0, Ordering::SeqCst);
    }

    /// An overflow makes the witness inconclusive: never a silent loss.
    pub fn events() -> Vec<Event> {
        assert_eq!(
            EVENTS_OVERFLOW.load(Ordering::SeqCst),
            0,
            "journal d'événements saturé ({EVENTS_CAP}) : témoin non concluant"
        );
        EVENTS.lock().unwrap().clone()
    }

    pub(crate) fn record(stage: u8, src: u8, kind: u8, id: u128) {
        record_at(tick(), stage, src, kind, id)
    }

    /// Publication: the stamp is taken BEFORE the operation (the consumer may act before the producer returns).
    pub(crate) fn record_at(seq: u64, stage: u8, src: u8, kind: u8, id: u128) {
        let mut e = EVENTS.lock().unwrap();
        if e.len() < EVENTS_CAP {
            e.push(Event {
                seq,
                stage,
                src,
                kind,
                id,
            });
        } else {
            EVENTS_OVERFLOW.fetch_add(1, Ordering::SeqCst);
        }
    }

    pub const K_PUSH: u8 = 1;
    pub const K_CANCEL: u8 = 2;
    pub const K_ACK: u8 = 3;
    pub const K_NACK: u8 = 4;
    pub const K_EXTEND: u8 = 5;
    pub const K_CLAIM: u8 = 6;
    pub const K_GET: u8 = 7;
    pub const K_STATS: u8 = 8;
    pub const K_CLAIM_BATCH: u8 = 9;
    pub const K_PUSH_BATCH: u8 = 10;
    pub const K_ACK_BATCH: u8 = 11;
    pub const K_BARRIER: u8 = 12;
    pub const K_LANEWAKE: u8 = 13;
    pub const K_OTHER: u8 = 99;

    /// (kind, identity): job for Push/Ack/Nack/Extend/Cancel/Get, channel for Claim.
    pub(crate) fn kind_of(cmd: &super::Cmd) -> (u8, u128) {
        use super::Cmd as C;
        match cmd {
            C::Push(r, _, _) => (K_PUSH, r.job_id),
            C::Cancel(id, _) => (K_CANCEL, *id),
            C::Ack(r, _) => (K_ACK, r.job_id),
            C::Nack(r, _, _) => (K_NACK, r.job_id),
            C::Extend(r, _, _) => (K_EXTEND, r.job_id),
            C::Claim { channel_id, .. } => (K_CLAIM, *channel_id as u128),
            C::Get(id, _) => (K_GET, *id),
            C::Stats(..) | C::StatsRef(..) => (K_STATS, 0),
            C::ClaimMany { .. } | C::ClaimManyRef { .. } | C::ClaimDispatch { .. } => {
                (K_CLAIM_BATCH, 0)
            }
            C::PushMany(..) | C::PushManyRef(..) | C::PushRef(..) => (K_PUSH_BATCH, 0),
            C::AckMany(..) => (K_ACK_BATCH, 0),
            C::Barrier { .. } => (K_BARRIER, 0),
            C::LaneWake => (K_LANEWAKE, 0),
            _ => (K_OTHER, 0),
        }
    }

    /// Tag of the command currently being applied on this shard thread (read by `defer` to log the authorization).
    pub(crate) fn current() -> (u8, u128) {
        CUR.with(|c| c.get())
    }

    pub(crate) fn applied(src: u8, cmd: &super::Cmd) {
        let (k, id) = kind_of(cmd);
        CUR.with(|c| c.set((k, id)));
        record(STAGE_APPLY, src, k, id);
        let (kind, id) = match cmd {
            super::Cmd::Push(r, _, _) => (KIND_PUSH, r.job_id),
            super::Cmd::Cancel(id, _) => (KIND_CANCEL, *id),
            _ => return,
        };
        let mut j = JOURNAL.lock().unwrap();
        if j.len() < JOURNAL_CAP {
            j.push((src, kind, id));
        } else {
            OVERFLOW.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[cfg(feature = "snapshot-fault-injection")]
#[derive(Default)]
pub struct StallGate {
    started: AtomicBool,
    released: Mutex<bool>,
    cv: Condvar,
}

#[cfg(feature = "snapshot-fault-injection")]
impl StallGate {
    pub fn wait_started(&self) {
        let t = Instant::now();
        while !self.started.load(Ordering::SeqCst) {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "le shard n'a pas atteint la porte"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.cv.notify_all();
    }

    fn hold(&self) {
        self.started.store(true, Ordering::SeqCst);
        let g = self.released.lock().unwrap();
        let _g = self.cv.wait_while(g, |r| !*r).unwrap();
    }
}

/// Generation counter + condvar: waiting workers are woken when a job
/// becomes available. The notification is never a source of truth (the worker re-claims).
#[derive(Default)]
struct Notifier {
    generation: Mutex<u64>,
    cv: Condvar,
    /// Same counter, readable without a lock (Hyperlane reactors).
    ticks: AtomicU64,
    /// Reactors to wake via eventfd: ("starved" flag, eventfd).
    wakers: std::sync::RwLock<Vec<(Arc<AtomicBool>, i32)>>,
}

impl Notifier {
    fn notify(&self) {
        *self.generation.lock().unwrap() += 1;
        self.ticks.fetch_add(1, Ordering::Release);
        self.cv.notify_all();
        for (hungry, fd) in self.wakers.read().unwrap().iter() {
            if hungry.swap(false, Ordering::AcqRel) {
                extern "C" {
                    fn write(fd: i32, buf: *const std::ffi::c_void, n: usize) -> isize;
                }
                let one = 1u64.to_ne_bytes();
                // SAFETY: `one` is a live 8-byte buffer during the call; the eventfd is never closed (`reactor::start`).
                unsafe { write(*fd, one.as_ptr().cast(), 8) };
            }
        }
    }

    fn generation(&self) -> u64 {
        *self.generation.lock().unwrap()
    }

    fn wait_change(&self, seen: u64, timeout: Duration) {
        let g = self.generation.lock().unwrap();
        let _ = self
            .cv
            .wait_timeout_while(g, timeout, |g| *g == seen)
            .unwrap();
    }
}

/// Receiving side of the mailbox of a shard owned by a reactor (direct mode): the reactor drains it on every turn.
#[cfg(any(test, target_os = "linux"))]
pub(crate) type Mailbox = solid_mpsc::Receiver<Cmd>;

/// Executes the commands received on the shard; returns true if a shutdown was requested.
#[cfg(any(test, target_os = "linux"))]
pub(crate) fn apply_mailbox(
    mailbox: &Mailbox,
    shard: &mut Shard,
    pending: &mut Pending,
    durable: &Option<Durable>,
    failed: &Option<EngineError>,
    now: u64,
) -> bool {
    // Poisoning: explicit shutdown, picked up by the reactor boundary (like the former `unwrap`).
    let cmds = mailbox.take().expect("shard mailbox poisoned");
    #[cfg(not(feature = "snapshot-fault-injection"))]
    let stop = {
        let mut stop = false;
        for cmd in cmds {
            stop |= apply_cmd(shard, pending, durable, failed, cmd, now);
        }
        stop
    };
    // C-2.3 Linux validation: panic in the middle of the batch (remaining commands destroyed by the unwind, armed thread).
    #[cfg(feature = "snapshot-fault-injection")]
    let stop = cmds.into_iter().enumerate().fold(false, |stop, (i, cmd)| {
        let v = fault::REACTOR_APPLY_PANIC.load(Ordering::SeqCst);
        let want = ((shard.id() as usize) << 32) | i;
        if v == want
            && fault::REACTOR_APPLY_PANIC
                .compare_exchange(v, usize::MAX, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            panic!(
                "C-2.3 injected reactor panic inside apply (shard {}, command {i})",
                shard.id()
            );
        }
        apply_cmd(shard, pending, durable, failed, cmd, now) || stop
    });
    stop
}

mod outbox;
mod spsc;
#[cfg(feature = "spsc-stats")]
pub use spsc::stats as spsc_stats;
pub use spsc::SpscOpts;

/// Bounded conservative drain when the epoch of a lane does not match that of the frontier (lifecycle).
const SPSC_STALE_EPOCH_BOUND: usize = 1024;

/// Shard, WAL and mailbox handed to a reactor in direct mode.
#[cfg(any(test, target_os = "linux"))]
type DirectShard = (Shard, Option<Durable>, Arc<Mailbox>);

/// Refusal of a send: the command is handed back by value (boxed: `Cmd` is large, the error path is cold).
type SendResult = std::result::Result<(), Box<TrySendError<Cmd>>>;

enum ShardTx {
    /// The second field is the batch-start stamp of the shard thread (monotonic ms, 0 = idle): read only
    /// before admission by the reservation sweeps (P3-c, R-P3-1).
    Channel(SyncSender<Cmd>, Arc<AtomicU64>),
    #[cfg(any(test, target_os = "linux"))]
    Mailbox(solid_mpsc::Sender<Cmd>),
}

impl ShardTx {
    fn try_send(&self, cmd: Cmd) -> SendResult {
        match self {
            ShardTx::Channel(tx, _) => tx.try_send(cmd).map_err(Box::new),
            #[cfg(any(test, target_os = "linux"))]
            ShardTx::Mailbox(m) => m.push(cmd).map_err(Box::new),
        }
    }

    /// Stop order: waits for a place in a full mailbox, which the shard empties. Without it, a refused order would never be sent again
    /// and the join of the shard would not end. A reactor reads `shutting_down` itself.
    fn send_shutdown(&self) {
        match self {
            ShardTx::Channel(tx, _) => {
                let _ = tx.send(Cmd::Shutdown);
            }
            #[cfg(any(test, target_os = "linux"))]
            ShardTx::Mailbox(m) => {
                let _ = m.push(Cmd::Shutdown);
            }
        }
    }

    /// Sending a work command (`call`, `call_async`): goes through the SPSC lane of the current thread if it exists.
    /// Without lanes installed on the thread (default): strictly `try_send`.
    fn send_routed(&self, shard: usize, cmd: Cmd) -> SendResult {
        match self {
            ShardTx::Channel(tx, _) => spsc::send(shard, tx, cmd),
            #[cfg(any(test, target_os = "linux"))]
            ShardTx::Mailbox(m) => m.push(cmd).map_err(Box::new),
        }
    }

    /// Has the shard thread been in the same batch for at least `CLAIM_STALL_SKIP_MS`? (False for a reactor shard.)
    fn stalled(&self) -> bool {
        match self {
            ShardTx::Channel(_, busy) => {
                let since = busy.load(Ordering::Relaxed);
                since != 0
                    && mono_ms().saturating_sub(since)
                        >= CLAIM_STALL_SKIP_MS.load(Ordering::Relaxed)
            }
            #[cfg(any(test, target_os = "linux"))]
            ShardTx::Mailbox(_) => false,
        }
    }
}

/// Monotonic milliseconds since the first read, always >= 1.
fn mono_ms() -> u64 {
    static BASE: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    BASE.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// Duration (ms) beyond which a shard still in the same batch is no longer visited by the synchronous
/// reservation sweeps: the command is not admitted, so no responsibility is engaged (unexecuted `Overloaded` refusal,
/// treated as a saturated shard: never an asserted absence of job).
pub static CLAIM_STALL_SKIP_MS: AtomicU64 = AtomicU64::new(100);

/// Deadline (ms) of an exhaustive Get/Cancel search; beyond it, the search is incomplete (technical error).
pub static SWEEP_TIMEOUT_MS: AtomicU64 = AtomicU64::new(5_000);

/// Distinct outcome of an exhaustive search; the network adapter only steps in at `into_result`.
enum Sweep<T = Observation> {
    Absent,
    One(usize, T),
    Many(Vec<usize>),
    Incomplete(EngineError),
}

impl<T> Sweep<T> {
    fn into_result(self) -> Result<(usize, T)> {
        match self {
            Sweep::Absent => Err(EngineError::new(ErrorCode::NotFound, "job not found")),
            Sweep::One(i, o) => Ok((i, o)),
            Sweep::Many(v) => Err(IdentityError::Ambiguous
                .into_engine_error(&format!("job_id present on shards {v:?}"))),
            Sweep::Incomplete(e) => Err(e),
        }
    }
}

pub struct Engine {
    me: std::sync::Weak<Engine>,
    cfg: Arc<Config>,
    shards: Vec<ShardTx>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    notifier: Arc<Notifier>,
    next_claim_shard: AtomicUsize,
    id_counter: AtomicU64,
    /// Instance token (128 random bits, drawn when this engine is opened): binds Exact connections (R12-1). 0 = unavailable.
    instance: u128,
    shutting_down: AtomicBool,
    /// Journals that failed (`failed_journals`).
    failed_journals: Arc<Mutex<Vec<String>>>,
    lock: Mutex<Option<DataDirLock>>,
    /// Zero-Dispatch prototype: shard 0 (and its WAL) entrusted to the reactor.
    #[cfg(any(test, target_os = "linux"))]
    direct: Mutex<Vec<Option<DirectShard>>>,
    /// Experimental SPSC: producer (reactor) lanes not yet installed; empty by default.
    lane_prods: Mutex<Vec<Option<spsc::ProducerSide>>>,
    /// Experimental C1 (Push-only): None by default.
    capacity: Option<Arc<CapacityController>>,
    /// C2.4-c3: CHANNELS registry validated at startup (None in Memory or without a data directory).
    registry: Option<Arc<solid_engine_storage::channels::ChannelRegistry>>,
    /// Shard of each partition in an activated data directory (`solid_engine_storage::activation`); `None` in every other case. No partition
    /// moves while the engine runs.
    owners: Option<routes::Owners>,
    /// Directory that has the marker of the sources (`solid_engine_storage::outbox`); `None` in every other case.
    served: Option<Arc<outbox::Served>>,
}

/// Direct mode (shards entrusted to reactors): Linux only (and tests).
pub(crate) fn direct_enabled() -> bool {
    cfg!(any(test, target_os = "linux")) && std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok()
}

/// Limit of the experimental control of Push admission, if it is asked.
fn capacity_from_env() -> Option<u64> {
    let limit = std::env::var("SOLID_ENGINE_WAL_CAPACITY_BYTES").ok()?;
    limit.parse().ok()
}

/// SPSC activation from the environment (startup only). Default: disabled. Outside Linux: MPSC kept.
fn spsc_opts_from_env() -> std::result::Result<Option<SpscOpts>, String> {
    if std::env::var("SOLID_ENGINE_SPSC").as_deref() != Ok("1") {
        return Ok(None);
    }
    if !cfg!(target_os = "linux") {
        eprintln!("SOLID_ENGINE_SPSC=1 ignoré : réacteurs Linux uniquement, chemin MPSC maintenu");
        return Ok(None);
    }
    if direct_enabled() {
        return Err("SOLID_ENGINE_SPSC=1 incompatible avec SOLID_ENGINE_REACTOR_DIRECT".into());
    }
    let producers = std::env::var("SOLID_ENGINE_REACTORS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    if producers == 0 {
        return Err("SOLID_ENGINE_SPSC=1 requiert SOLID_ENGINE_REACTORS>0 (le réacteur est le producteur exclusif)".into());
    }
    let slots = match std::env::var("SOLID_ENGINE_SPSC_SLOTS") {
        Ok(v) => v
            .parse::<usize>()
            .map_err(|_| format!("SOLID_ENGINE_SPSC_SLOTS invalide: {v}"))?,
        Err(_) => solid_spsc::DEFAULT_SLOTS,
    };
    Ok(Some(SpscOpts { producers, slots }))
}

fn wake_result(r: SendResult) -> solid_engine_core::capacity::WakeResult {
    use solid_engine_core::capacity::WakeResult;
    match r.map_err(|e| *e) {
        Ok(()) => WakeResult::Sent,
        Err(TrySendError::Full(_)) => WakeResult::Full,
        Err(TrySendError::Disconnected(_)) => WakeResult::Gone,
    }
}

impl Engine {
    pub(crate) fn instance(&self) -> u128 {
        self.instance
    }

    /// `SOLID_ENGINE_WAL_CAPACITY_BYTES=<limit>` enables the experimental control of Push admission (disabled
    /// otherwise). This is NOT a global WAL cap: other writes are not funded.
    /// Validated CHANNELS registry (read-only; no creation is exposed before c3-operations).
    pub fn channel_registry(
        &self,
    ) -> Option<&Arc<solid_engine_storage::channels::ChannelRegistry>> {
        self.registry.as_ref()
    }

    /// C2.4-c3 / D131: durable resolution or creation of an Exact channel name. Cold path, outside Push/Claim/Ack: the registry
    /// lock is never taken by a job command. The return only happens after proof of persistence
    /// (META marker, header and CHANNELS record synchronized); in Memory or without a registry: explicit refusal.
    pub fn resolve_channel(
        &self,
        name: &str,
        create: bool,
    ) -> std::result::Result<solid_engine_core::channel_ref::ChannelRef, EngineError> {
        self.resolve_channel_flag(name, create).map(|(r, _)| r)
    }

    /// Like `resolve_channel`, with the "created by this call" indication. `create = false` never creates a mapping. An
    /// `Internal` error after `create = true` is indeterminate (persistence may have succeeded): repeating is safe because creation
    /// is idempotent by name and touches no job; the registry closes after such an error (no identity reuse).
    pub fn resolve_channel_flag(
        &self,
        name: &str,
        create: bool,
    ) -> std::result::Result<(solid_engine_core::channel_ref::ChannelRef, bool), EngineError> {
        use solid_engine_storage::channels::{ChannelError, Resolved};
        let reg = self.registry.as_ref().ok_or_else(|| {
            EngineError::new(
                ErrorCode::BadRequest,
                "channels Exact indisponibles (registre absent)",
            )
        })?;
        if !create {
            return reg.lookup(name).map(|r| (r, false)).ok_or_else(|| {
                EngineError::new(ErrorCode::NotFound, format!("channel {name:?} inconnu"))
            });
        }
        match reg.resolve_or_create(name) {
            Ok(Resolved::Created(r)) => Ok((r, true)),
            Ok(Resolved::Existing(r)) => Ok((r, false)),
            Err(e @ (ChannelError::QuotaExhausted { .. } | ChannelError::IdSpaceExhausted)) => {
                Err(EngineError::new(ErrorCode::Overloaded, e.to_string()))
            }
            Err(ChannelError::Name(e)) => {
                Err(EngineError::new(ErrorCode::BadRequest, format!("{e:?}")))
            }
            Err(e) => Err(EngineError::new(ErrorCode::Internal, e.to_string())),
        }
    }

    /// D174: validation of a reference BEFORE any mutation or command send. Legacy: always accepted (historical
    /// behavior). Exact: must be published; a single atomic read, no lock or allocation.
    pub(crate) fn check_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
    ) -> Result<()> {
        use solid_engine_core::channel_ref::ChannelKind;
        match channel.kind() {
            ChannelKind::Legacy(_) => Ok(()),
            ChannelKind::Exact(_) => match &self.registry {
                Some(r) if r.is_published(channel) => Ok(()),
                _ => Err(EngineError::new(
                    ErrorCode::BadRequest,
                    "channel Exact non publié",
                )),
            },
        }
    }

    /// C2.4-c3: push to a Legacy or Exact reference. Legacy: strictly the historical path (`push`). Exact: routing
    /// `shard_for_ref`, no effect if the reference is not published; the identity is carried by the command up to the shard.
    pub fn push_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        mut req: PushRequest,
    ) -> Result<PushOutcome> {
        use solid_engine_core::channel_ref::ChannelKind;
        self.check_ref(channel)?;
        if let ChannelKind::Legacy(id) = channel.kind() {
            req.channel_id = id;
            return self.push(req);
        }
        let (tx, rx) = std::sync::mpsc::channel();
        self.arc().push_attempt_ref(
            channel,
            req,
            1,
            Box::new(move |r| {
                let _ = tx.send(r);
            }),
        );
        rx.recv().unwrap_or_else(|_| Err(response_lost()))
    }

    /// Exact batch: the whole request is refused before mutation if the reference is not published; otherwise one result per job.
    pub fn push_many_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        mut reqs: Vec<PushRequest>,
    ) -> Result<Vec<Result<PushOutcome>>> {
        self.check_ref(channel)?;
        if let Some(id) = channel.legacy_id() {
            reqs.iter_mut().for_each(|r| r.channel_id = id);
            return Ok(self.push_many(reqs));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        self.push_many_async_ref(channel, reqs, move |r| {
            let _ = tx.send(r);
        });
        Ok(rx.recv().unwrap_or_default())
    }

    /// Reservation of a job with waiting (`wait_ms`), Exact or Legacy; a single job, subject to the reply budget.
    pub fn claim_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        wait_ms: u32,
    ) -> Result<Option<ClaimedJob>> {
        self.claim_ref_gated(channel, lease_ms, wait_ms, None)
    }

    pub(crate) fn claim_ref_gated(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Option<ClaimedJob>> {
        if let Some(id) = channel.legacy_id() {
            self.check_ref(channel)?;
            return self.claim_gated(id, lease_ms, wait_ms, gate);
        }
        Ok(self
            .claim_batch_wait_ref_gated(channel, lease_ms, 1, wait_ms, gate)?
            .pop())
    }

    /// Exact `ClaimBatch`: same waiting loop as `claim_batch_wait`, same byte budget.
    pub fn claim_batch_wait_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
    ) -> Result<Vec<ClaimedJob>> {
        self.claim_batch_wait_ref_gated(channel, lease_ms, max, wait_ms, None)
    }

    pub(crate) fn claim_batch_wait_ref_gated(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<ClaimedJob>> {
        self.check_ref(channel)?;
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            match self.try_claim_many_ref_gated(
                channel,
                lease_ms,
                max,
                self.claim_budget(),
                gate.clone(),
            ) {
                Ok(jobs) if !jobs.is_empty() => return Ok(jobs),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(Vec::new());
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// C2.4-c3: grouped reservation on a reference. Exact: shard sweep identical to Legacy (`try_claim_many_within`).
    pub fn try_claim_many_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        max: usize,
        budget: usize,
    ) -> Result<Vec<ClaimedJob>> {
        self.try_claim_many_ref_gated(channel, lease_ms, max, budget, None)
    }

    pub(crate) fn try_claim_many_ref_gated(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<ClaimedJob>> {
        use solid_engine_core::channel_ref::ChannelKind;
        self.check_ref(channel)?;
        if let ChannelKind::Legacy(id) = channel.kind() {
            return self.try_claim_many_within_gated(id, lease_ms, max, budget, gate);
        }
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let (mut jobs, mut left, mut first_err) = (Vec::new(), budget, None);
        let mut held = Held::default();
        for i in 0..n {
            let want = max.saturating_sub(jobs.len().saturating_add(held.count));
            if want == 0 {
                break;
            }
            let grant = left.saturating_sub(held.bytes);
            match self.claim_call((start + i) % n, |reply| Cmd::ClaimManyRef {
                channel,
                lease_ms,
                max: want,
                budget: grant,
                gate: gate.clone(),
                reply,
            }) {
                Ok(mut got) => {
                    left = left.saturating_sub(claimed_cost_sum(&got));
                    jobs.append(&mut got)
                }
                Err(e) if !e.is_not_executed() => {
                    held.hold(want, grant);
                    note_claim_error(&mut first_err, e)
                }
                Err(e) if e.code == ErrorCode::Overloaded => note_claim_error(&mut first_err, e),
                Err(_) if !jobs.is_empty() => break,
                Err(e) if e.code == ErrorCode::Internal || is_claim_too_large(&e) => {
                    note_claim_error(&mut first_err, e)
                }
                Err(e) => return Err(merge_claim_terminal(first_err.take(), e)),
            }
        }
        match first_err {
            Some(e) if jobs.is_empty() => Err(e),
            _ => Ok(jobs),
        }
    }

    pub fn start(cfg: Config) -> std::result::Result<Arc<Self>, String> {
        Self::start_with_capacity(cfg, capacity_from_env())
    }

    /// Like `start`, with the limit supplied by the caller. No effect in Memory mode (no WAL).
    pub fn start_with_capacity(
        cfg: Config,
        capacity: Option<u64>,
    ) -> std::result::Result<Arc<Self>, String> {
        let spsc = spsc_opts_from_env()?;
        Self::start_inner(cfg, capacity, spsc, None)
    }

    /// Explicit experimental activation of SPSC lanes (G3-b2), fixed for the whole life of the engine. Reserved for
    /// qualifications: the default path (`start`) enables nothing without `SOLID_ENGINE_SPSC=1`.
    #[doc(hidden)]
    pub fn start_experimental_spsc(
        cfg: Config,
        opts: SpscOpts,
    ) -> std::result::Result<Arc<Self>, String> {
        if direct_enabled() {
            return Err("SPSC: incompatible avec SOLID_ENGINE_REACTOR_DIRECT".into());
        }
        Self::start_inner(cfg, None, Some(opts), None)
    }

    /// Installs the lanes of producer `index` (reactor) on the current thread. Only once per producer.
    #[doc(hidden)]
    pub fn install_lane_producers(&self, index: usize) -> bool {
        match self
            .lane_prods
            .lock()
            .unwrap()
            .get_mut(index)
            .and_then(|s| s.take())
        {
            Some(side) => {
                spsc::install(side);
                true
            }
            None => false,
        }
    }

    /// Removes the lanes of the current thread (the producer is destroyed: the lane stays consumed until drained).
    #[doc(hidden)]
    pub fn uninstall_lane_producers(&self) {
        spsc::uninstall();
    }

    /// Qualification only: non-eligible MPSC command (Cancel) submitted without waiting, from the current thread.
    #[cfg(feature = "spsc-test-hooks")]
    #[doc(hidden)]
    pub fn test_cancel_async(
        &self,
        shard: usize,
        job_id: u128,
        done: impl FnOnce(Result<()>) + Send + 'static,
    ) {
        self.call_async(shard, |r| Cmd::Cancel(job_id, r), done);
    }

    /// Qualification only: planned size (headers + slots) of the lanes, and size of `Cmd`.
    #[cfg(feature = "spsc-test-hooks")]
    #[doc(hidden)]
    pub fn spsc_plan_bytes(
        producers: usize,
        shards: usize,
        slots: usize,
    ) -> std::result::Result<(usize, usize), String> {
        solid_spsc::plan::<Cmd>(producers, shards, slots)
            .map(|b| (b, std::mem::size_of::<Cmd>()))
            .map_err(|e| format!("{e:?}"))
    }

    /// Covers the SPSC publications of the current thread before a multi-shard request or a temporary thread (D2).
    /// Refusal = non-admission of the request (no responsibility engaged). Without lanes: no effect.
    #[doc(hidden)]
    pub fn lane_fence(&self) -> Result<()> {
        spsc::fence_all().map_err(|e| match e {
            TrySendError::Full(()) => {
                EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full")
            }
            TrySendError::Disconnected(()) => self.shard_gone(),
        })
    }

    fn start_inner(
        cfg: Config,
        capacity: Option<u64>,
        spsc_opts: Option<SpscOpts>,
        serve: Option<outbox::Serve<'_>>,
    ) -> std::result::Result<Arc<Self>, String> {
        if spsc_opts.is_some() && direct_enabled() {
            return Err("SPSC: incompatible avec SOLID_ENGINE_REACTOR_DIRECT".into());
        }
        cfg.validate()?;
        if serve.is_some() {
            refuse_modes(
                spsc_opts.is_some(),
                capacity.is_some(),
                "the engine serves sources",
            )?;
            if cfg.storage.durability != Durability::Strict {
                return Err("durability must be strict: the engine serves sources".into());
            }
        }
        let capacity = capacity
            .filter(|_| cfg.storage.durability != Durability::Memory)
            .map(CapacityController::new);
        if let Some(c) = capacity.as_ref().filter(|c| c.pressure_enabled()) {
            // The controller is global: a request local to one shard cannot prove that it frees capacity
            // for another. Snapshot under pressure is therefore inactive beyond one shard, and without its prerequisites.
            let multi = cfg.engine.shards != 1
                && std::env::var("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD")
                    .is_ok_and(|v| v == "1");
            c.set_pressure_multi(multi);
            let reason = if cfg.engine.shards != 1 && !multi {
                Some("plus d'un shard")
            } else if !(c.explicit_sync_enabled() && capacity_release_enabled()) {
                Some("SOLID_ENGINE_WAL_CAPACITY_RELEASE=1 et SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC=1 requis")
            } else {
                None
            };
            if let Some(r) = reason {
                eprintln!("snapshot sous pression de capacité désactivé : {r}");
                c.set_pressure(false);
            }
        }
        let cfg = Arc::new(cfg);
        // C2.1 / ENGINE_GEN: read-only pre-check, admissions closed; `publish_gen` = ENGINE_GEN to publish once
        // all INCARNATIONs are established.
        let mut publish_gen = false;
        let mut opened: Option<OpenedDir> = None;
        let mut owners = None;
        let mut relayed = None;
        let registry: Option<Arc<solid_engine_storage::channels::ChannelRegistry>>;
        let lock = match (&cfg.storage.durability, &cfg.storage.data_dir) {
            // D176: volatile registry (bijection, quota, non-reuse during the session), no META/CHANNELS file.
            (Durability::Memory, _) | (_, None) => {
                registry = Some(Arc::new(
                    solid_engine_storage::channels::ChannelRegistry::in_memory(
                        solid_engine_storage::channels::DEFAULT_QUOTA,
                    ),
                ));
                None
            }
            (_, Some(dir)) => {
                let (l, mut routes, directory) =
                    solid_engine_storage::outbox::open(Path::new(dir), cfg.engine.shards)
                        .map_err(|e| e.to_string())?;
                if let Some(routes) = &routes {
                    let why = "the data directory is divided into partitions";
                    refuse_modes(spsc_opts.is_some(), capacity.is_some(), why)?;
                    eprintln!("{dir}: {} partitions", routes.partitions.count());
                } else if Path::new(dir).join(routes::FILE).exists() {
                    eprintln!("{dir}: the activation of the partitions did not finish, the directory is used without them");
                }
                publish_gen =
                    solid_engine_storage::engine_gen::precheck(Path::new(dir), cfg.engine.shards)
                        .map_err(|e| e.to_string())?;
                // C2.4-c1: CHANNELS validation before any admission. Without a META marker: no access (legacy usage unchanged).
                let reg = Arc::new(
                    solid_engine_storage::channels::ChannelRegistry::open(
                        &l,
                        Path::new(dir),
                        cfg.engine.shards,
                        solid_engine_storage::channels::DEFAULT_QUOTA,
                    )
                    .map_err(|e| e.to_string())?,
                );
                // C2.4-c3: the validated registry governs recovery (Exact references of the WALs/snapshots).
                let r = reg.clone();
                let validator: ExactValidator = Arc::new(move |c| r.is_published(c));
                if let Some(routes) = &mut routes {
                    migration::finish(routes, &cfg, &validator)?;
                    owners = Some(routes.table().owners().clone());
                }
                match (directory, serve) {
                    (Some(directory), serve) => {
                        let served = serve.map_or(Ok(Vec::new()), |serve| serve(&directory))?;
                        let sources = directory.serve(&served).map_err(|e| e.to_string())?;
                        let shards = cfg.engine.shards;
                        relayed = Some(Arc::new(outbox::Served::new(sources, shards)));
                    }
                    (None, Some(_)) => {
                        return Err(format!("{dir}: no source is attached to this directory, see --outbox <name> --attach"));
                    }
                    (None, None) => {}
                }
                opened = Some(OpenedDir {
                    authority: l.authority(),
                    validator,
                    routes: routes.map(Arc::new),
                    served: relayed.clone(),
                });
                registry = Some(reg);
                Some(l)
            }
        };
        let notifier = Arc::new(Notifier::default());
        let failed_journals = Arc::default();
        let (mut senders, mut threads) = (Vec::new(), Vec::new());
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        #[cfg(any(test, target_os = "linux"))]
        let mut direct = Vec::new();
        #[cfg(any(test, target_os = "linux"))]
        let spawned = if direct_enabled() {
            for id in 0..cfg.engine.shards {
                let (shard, durable) = open_shard(id, &cfg, capacity.clone(), opened.clone())?;
                let (tx, mailbox) = solid_mpsc::channel(cfg.engine.mailbox_capacity);
                if let Some(c) = capacity.as_ref() {
                    let tx = tx.clone();
                    c.register_wake_sender(
                        id as u16,
                        Box::new(move |epoch| {
                            wake_result(tx.push(Cmd::PressureWake(epoch)).map_err(Box::new))
                        }),
                    );
                }
                senders.push(ShardTx::Mailbox(tx));
                direct.push(Some((shard, durable, Arc::new(mailbox))));
            }
            0
        } else {
            cfg.engine.shards
        };
        #[cfg(not(any(test, target_os = "linux")))]
        let spawned = cfg.engine.shards;
        // SPSC: lanes created before any shard thread; capacity refused before admission. The mailboxes are created here
        // so that producers carry the same `SyncSender` as `ShardTx::Channel`.
        let mut chans: Vec<(SyncSender<Cmd>, Receiver<Cmd>)> = (0..spawned)
            .map(|_| sync_channel(cfg.engine.mailbox_capacity))
            .collect();
        let mut lane_sets: Vec<Option<spsc::LaneSet>> = (0..spawned).map(|_| None).collect();
        let mut lane_prods = Vec::new();
        if let Some(o) = spsc_opts {
            let txs: Vec<SyncSender<Cmd>> = chans.iter().map(|(tx, _)| tx.clone()).collect();
            let (sets, sides) = spsc::build(o, &txs, cfg.engine.mailbox_capacity)?;
            lane_sets = sets.into_iter().map(Some).collect();
            lane_prods = sides.into_iter().map(Some).collect();
        }
        for (id, ((tx, rx), lanes)) in chans.drain(..).zip(lane_sets).enumerate() {
            let busy = Arc::new(AtomicU64::new(0));
            let params = ShardParams {
                id,
                cfg: cfg.clone(),
                rx,
                lanes,
                notifier: notifier.clone(),
                ready: ready_tx.clone(),
                capacity: capacity.clone(),
                busy: busy.clone(),
                opened: opened.clone(),
                failed_journals: Arc::clone(&failed_journals),
            };
            #[cfg(feature = "spawn-fault-injection")]
            let injected = spawn_fault_hit(id);
            #[cfg(not(feature = "spawn-fault-injection"))]
            let injected = false;
            let spawned_thread = if injected {
                Err(std::io::Error::other("injected shard thread spawn failure"))
            } else {
                std::thread::Builder::new()
                    .name(format!("shard-{id}"))
                    .spawn(move || shard_thread(params))
            };
            let t = match spawned_thread {
                Ok(t) => t,
                Err(e) => {
                    // G3-b2-R1 (D1354): shards already launched are stopped and joined before releasing the storage lock.
                    abort_start(&senders, &notifier, std::mem::take(&mut threads));
                    return Err(e.to_string());
                }
            };
            senders.push(ShardTx::Channel(tx.clone(), busy));
            if let Some(c) = capacity.as_ref() {
                c.register_wake_sender(
                    id as u16,
                    Box::new(move |epoch| {
                        wake_result(tx.try_send(Cmd::PressureWake(epoch)).map_err(Box::new))
                    }),
                );
            }
            threads.push(t);
        }
        drop(ready_tx);
        // Shard recovery is parallel; no connection is accepted before it ends.
        for _ in 0..spawned {
            let failed = match ready_rx.recv() {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => e,
                Err(_) => "a shard thread terminated during recovery".to_string(),
            };
            // G3-b2-R1: the storage lock must not outlive threads that might still write: they are stopped and joined.
            abort_start(&senders, &notifier, std::mem::take(&mut threads));
            return Err(failed);
        }
        if publish_gen {
            if let Some(dir) = cfg.storage.data_dir.as_deref() {
                if let Err(e) =
                    solid_engine_storage::engine_gen::publish(Path::new(dir), cfg.engine.shards)
                {
                    abort_start(&senders, &notifier, std::mem::take(&mut threads));
                    return Err(e.to_string());
                }
                eprintln!(
                    "ENGINE_GEN publié durablement ({} shard(s))",
                    cfg.engine.shards
                );
            }
        }
        Ok(Arc::new_cyclic(|me| Self {
            me: me.clone(),
            cfg,
            shards: senders,
            threads: Mutex::new(threads),
            notifier,
            next_claim_shard: AtomicUsize::new(0),
            id_counter: AtomicU64::new(1),
            instance: crate::net::fresh_instance_token(),
            shutting_down: AtomicBool::new(false),
            failed_journals,
            lock: Mutex::new(lock),
            registry,
            owners,
            served: relayed,
            #[cfg(any(test, target_os = "linux"))]
            direct: Mutex::new(direct),
            lane_prods: Mutex::new(lane_prods),
            capacity,
        }))
    }

    /// C1c: is snapshot under capacity pressure really active (flag, a single shard, prerequisites)?
    pub fn capacity_pressure_active(&self) -> bool {
        self.capacity.as_ref().is_some_and(|c| c.pressure_enabled())
    }

    /// C1 controller diagnostic (None if disabled).
    pub fn capacity_diag(&self) -> Option<solid_engine_core::capacity::Diag> {
        self.capacity.as_ref().map(|c| c.diag())
    }

    /// Credits awaiting sync per shard (diagnostic).
    pub fn capacity_pending_by_shard(&self) -> Vec<(u16, u64)> {
        self.capacity
            .as_ref()
            .map(|c| c.pending_by_shard())
            .unwrap_or_default()
    }

    /// Capacity controller (validation only: feature `snapshot-fault-injection`).
    #[cfg(feature = "snapshot-fault-injection")]
    pub fn capacity_controller(
        &self,
    ) -> Option<Arc<solid_engine_core::capacity::CapacityController>> {
        self.capacity.clone()
    }

    /// Validation only: blocks the shard thread until `StallGate::release` (command queued like the others).
    #[cfg(feature = "snapshot-fault-injection")]
    pub fn stall_shard(&self, shard: usize) -> Arc<StallGate> {
        let gate = Arc::new(StallGate::default());
        assert!(
            self.shards[shard]
                .try_send(Cmd::TestStall(gate.clone()))
                .is_ok(),
            "file du shard pleine"
        );
        gate
    }

    /// Validation only: the shard's Mailbox no longer signals its eventfd (the reactor then only wakes by polling).
    #[cfg(all(feature = "snapshot-fault-injection", target_os = "linux"))]
    pub fn suppress_mailbox_wake_fd(&self, shard: usize, on: bool) {
        if let ShardTx::Mailbox(m) = &self.shards[shard] {
            m.suppress_wakeup(on);
        }
    }

    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn take_direct(&self, id: usize) -> Option<DirectShard> {
        self.direct.lock().unwrap().get_mut(id)?.take()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn notify_ready(&self) {
        self.notifier.notify();
    }

    /// A "starved" reactor (subscribers without a local job) is woken when a job becomes ready elsewhere.
    #[cfg(target_os = "linux")]
    pub(crate) fn register_waker(&self, hungry: Arc<AtomicBool>, fd: i32) {
        self.notifier.wakers.write().unwrap().push((hungry, fd));
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn notify_ticks(&self) -> u64 {
        self.notifier.ticks.load(Ordering::Acquire)
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        for s in &self.shards {
            s.send_shutdown();
        }
        self.notifier.notify();
        for t in self.threads.lock().unwrap().drain(..) {
            let _ = t.join();
        }
        self.lock.lock().unwrap().take();
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    /// Journals that failed, one message per shard: to be read once `shutdown` has returned. Empty: every acknowledged operation is on the
    /// disk (`memory` excepted). Otherwise, operations acknowledged in `balanced` can be missing at the next start.
    pub fn failed_journals(&self) -> Vec<String> {
        self.failed_journals.lock().unwrap().clone()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn note_failed_journal(&self, shard: usize, failure: Option<String>) {
        note_failed_journal(&self.failed_journals, shard, failure);
    }

    /// Call of a synchronous reservation sweep: a shard whose thread has been in the same batch since `CLAIM_STALL_SKIP_MS`
    /// is not solicited. Proven non-admission (nothing is sent): no responsibility engaged, no budget consumed;
    /// the caller treats the refusal like that of a saturated shard. Already admitted commands are never abandoned.
    fn claim_call<T: Send + 'static>(
        &self,
        shard: usize,
        make: impl FnOnce(Reply<T>) -> Cmd,
    ) -> Result<T> {
        if self.shards[shard].stalled() {
            return Err(EngineError::not_executed(
                ErrorCode::Overloaded,
                "shard busy: not admitted",
            ));
        }
        self.call(shard, make)
    }

    fn call<T: Send + 'static>(
        &self,
        shard: usize,
        make: impl FnOnce(Reply<T>) -> Cmd,
    ) -> Result<T> {
        let (tx, rx) = sync_channel(1);
        let reply = Reply::new(move |r| {
            let _ = tx.send(r);
        });
        match self.shards[shard]
            .send_routed(shard, make(reply))
            .map_err(|e| *e)
        {
            Ok(()) => {}
            // Refusal = non-admission: the returned command is defused (error reply to the caller), never destroyed armed.
            Err(TrySendError::Full(c)) => {
                let e = EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full");
                refuse_cmd(c, &e);
                return Err(e);
            }
            Err(TrySendError::Disconnected(c)) => {
                let e = self.shard_gone();
                refuse_cmd(c, &e);
                return Err(e);
            }
        }
        rx.recv().map_err(|_| response_lost())?
    }

    /// Variant without waiting: `done` is called when the reply is released (after the fsync
    /// in `strict`). It runs on an engine thread and must therefore never block.
    fn call_async<T: Send + 'static>(
        &self,
        shard: usize,
        make: impl FnOnce(Reply<T>) -> Cmd,
        done: impl FnOnce(Result<T>) + Send + 'static,
    ) {
        type Slot<T> = Arc<Mutex<Option<Box<dyn FnOnce(Result<T>) + Send>>>>;
        let slot: Slot<T> = Arc::new(Mutex::new(Some(Box::new(done))));
        let from_shard = slot.clone();
        let reply = Reply::new(move |r| {
            if let Some(done) = from_shard.lock().unwrap().take() {
                done(r);
            }
        });
        let (cmd, error) = match self.shards[shard]
            .send_routed(shard, make(reply))
            .map_err(|e| *e)
        {
            Ok(()) => return,
            Err(TrySendError::Full(c)) => (
                c,
                EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full"),
            ),
            Err(TrySendError::Disconnected(c)) => (c, self.shard_gone()),
        };
        // Non-admission: the returned command is defused by its own error reply (only once, via `slot`).
        refuse_cmd(cmd, &error);
        let done = slot.lock().unwrap().take();
        if let Some(done) = done {
            done(Err(error));
        }
    }

    /// Error of a command refused because its shard no longer has a consumer. The code stays `ShuttingDown`
    /// (public protocol unchanged); only the message distinguishes a lost shard from an engine shutdown.
    pub(crate) fn shard_gone(&self) -> EngineError {
        // Command returned or never consumed: non-admission proven in all calls.
        if self.is_shutting_down() {
            shutting_down().into_not_executed()
        } else {
            shard_unavailable()
        }
    }

    /// End of life of the consumer of mailbox `shard` (reactor terminated, normally or by panic): seals,
    /// recovers the commands still queued, then finalizes them outside the lock, each isolated from the others.
    /// Commands already extracted by the reactor (pending, waiters) are not concerned (R1-B).
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn abandon_mailbox(&self, shard: usize, mb: &Mailbox, panicked: bool) {
        let cmds = mb.close_and_drain();
        let ctl = self.capacity.as_ref();
        if let (true, Some(c)) = (panicked, ctl) {
            // A `Wanted` cycle is abandoned, an `InFlight` cycle is never touched; the dead donor is no longer selected.
            c.pressure_handle(shard as u16).mark_terminal(c);
        }
        let error = self.shard_gone();
        let (n, mut failed) = (cmds.len(), 0u64);
        for cmd in cmds {
            // A drained `PressureWake` releases nothing here: its cycle is already abandoned by `mark_terminal` (panic);
            // outside a panic, the reactor's last turn applied the whole queue.
            let r =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| refuse_cmd(cmd, &error)));
            if let Err(payload) = r {
                failed += 1;
                // Destroying the payload may itself panic.
                let _ =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
            }
        }
        R1_PANICS.fetch_add(panicked as u64, Ordering::Relaxed);
        R1_DRAINED.fetch_add(n as u64, Ordering::Relaxed);
        R1_CALLBACK_PANICS.fetch_add(failed, Ordering::Relaxed);
        if panicked || n > 0 || failed > 0 {
            eprintln!("shard {shard}: réacteur terminé (panic={panicked}), {n} commande(s) en file refusée(s), {failed} callback(s) en panic");
        }
    }

    /// Routing of a push: its shard, and what goes with it.
    pub(crate) fn push_shard(&self, req: &mut PushRequest) -> (usize, PushMark) {
        self.push_shard_ref(ChannelRef::legacy(req.channel_id), req)
    }

    /// Like `push_shard`, for any reference.
    pub(crate) fn push_shard_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        req: &mut PushRequest,
    ) -> (usize, PushMark) {
        let auto = req.job_id == 0;
        if auto {
            req.job_id = self.generate_id();
        }
        let (shard, partition) = self.place(channel, &req.partition_key, req.job_id);
        (shard, PushMark { auto, partition })
    }

    /// Shard of a new job and its partition, if the data directory is divided. Without a key, the identifier takes its place.
    #[doc(hidden)]
    pub fn place(&self, channel: ChannelRef, key: &[u8], id: u128) -> (usize, Option<Partition>) {
        let id_bytes = id.to_le_bytes();
        let key = if key.is_empty() { &id_bytes } else { key };
        match &self.owners {
            None => (shard_for_ref(channel, key, self.shards.len()), None),
            Some(owners) => {
                let partition = owners.partitions().of(channel, key);
                (owners.of(partition), Some(partition))
            }
        }
    }

    /// Exact equivalent of `push_attempt`: same resend rule (automatic identifier collision only, 16 attempts).
    fn push_attempt_ref(
        self: &Arc<Self>,
        channel: solid_engine_core::channel_ref::ChannelRef,
        mut req: PushRequest,
        attempt: usize,
        done: Box<dyn FnOnce(Result<PushOutcome>) + Send>,
    ) -> usize {
        let (shard, mark) = self.push_shard_ref(channel, &mut req);
        let engine = self.clone();
        self.call_async(
            shard,
            |r| Cmd::PushRef(channel, req, mark, r),
            move |res| match res {
                Ok(AutoPush::Done(o)) => done(Ok(o)),
                Ok(AutoPush::Collision(mut req)) => {
                    if attempt >= AUTO_ID_ATTEMPTS {
                        done(Err(EngineError::new(
                            ErrorCode::Internal,
                            "auto_id_collisions",
                        )));
                    } else {
                        req.job_id = 0;
                        engine.push_attempt_ref(channel, req, attempt + 1, done);
                    }
                }
                Err(e) => done(Err(e)),
            },
        );
        shard
    }

    /// One push attempt. A resend only happens on `AutoPush::Collision` (absence of effect proven by the owning
    /// shard); any other outcome (error, refusal, shutdown, lost shard) is returned as is. At most 16 attempts.
    fn push_attempt(
        self: &Arc<Self>,
        mut req: PushRequest,
        attempt: usize,
        done: Box<dyn FnOnce(Result<PushOutcome>) + Send>,
    ) -> usize {
        let (shard, mark) = self.push_shard(&mut req);
        let engine = self.clone();
        self.call_async(
            shard,
            |r| Cmd::Push(req, mark, r),
            move |res| match res {
                Ok(AutoPush::Done(o)) => done(Ok(o)),
                Ok(AutoPush::Collision(mut req)) => {
                    if attempt >= AUTO_ID_ATTEMPTS {
                        done(Err(EngineError::new(
                            ErrorCode::Internal,
                            "auto_id_collisions",
                        )));
                    } else {
                        req.job_id = 0;
                        engine.push_attempt(req, attempt + 1, done);
                    }
                }
                Err(e) => done(Err(e)),
            },
        );
        shard
    }

    /// `Arc` handle of the engine for asynchronous resends (the engine only exists under `Arc`, via `start`).
    fn arc(&self) -> Arc<Self> {
        self.me.upgrade().expect("moteur détenu par un Arc")
    }

    pub fn push(&self, req: PushRequest) -> Result<PushOutcome> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.arc().push_attempt(
            req,
            1,
            Box::new(move |r| {
                let _ = tx.send(r);
            }),
        );
        rx.recv().unwrap_or_else(|_| Err(response_lost()))
    }

    /// Returns the targeted shard, so that the caller can attach its subsequent reservations to it.
    pub fn push_async(
        &self,
        req: PushRequest,
        done: impl FnOnce(Result<PushOutcome>) + Send + 'static,
    ) -> usize {
        self.arc().push_attempt(req, 1, Box::new(done))
    }

    /// Grouped publication: one command per concerned shard (routing identical to `push`), individual
    /// results in input order. Each group is only released once its jobs are durable;
    /// if a shard fails, only its jobs are in error (partial success possible, idempotent replay
    /// thanks to `job_id`). Only elements with a colliding automatic identifier are resent, individually.
    pub fn push_many_async(
        &self,
        reqs: Vec<PushRequest>,
        done: impl FnOnce(Vec<Result<PushOutcome>>) + Send + 'static,
    ) {
        self.push_many_core(None, reqs, done)
    }

    /// Exact grouped publication: the reference must be published (checked by the caller via `check_ref`).
    pub(crate) fn push_many_async_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        reqs: Vec<PushRequest>,
        done: impl FnOnce(Vec<Result<PushOutcome>>) + Send + 'static,
    ) {
        self.push_many_core(Some(channel), reqs, done)
    }

    /// Common core: `None` = Legacy (`channel_id` of each request), `Some` = one Exact reference for the whole batch.
    fn push_many_core(
        &self,
        channel: Option<solid_engine_core::channel_ref::ChannelRef>,
        reqs: Vec<PushRequest>,
        done: impl FnOnce(Vec<Result<PushOutcome>>) + Send + 'static,
    ) {
        type Done = Box<dyn FnOnce(Vec<Result<PushOutcome>>) + Send>;
        type Group = (Vec<usize>, Vec<(PushRequest, PushMark)>);
        struct Gather {
            results: Vec<Option<Result<PushOutcome>>>,
            remaining: usize,
            done: Option<Done>,
        }
        type Shared = Arc<Mutex<Gather>>;
        fn settle(
            gather: &Shared,
            sets: Vec<(usize, Result<PushOutcome>)>,
            extra: usize,
            finished_units: usize,
        ) {
            let finished = {
                let mut g = gather.lock().unwrap();
                for (i, r) in sets {
                    g.results[i] = Some(r);
                }
                g.remaining += extra;
                g.remaining -= finished_units;
                if g.remaining == 0 {
                    let results = std::mem::take(&mut g.results);
                    g.done.take().map(|d| (d, results))
                } else {
                    None
                }
            };
            if let Some((done, results)) = finished {
                done(
                    results
                        .into_iter()
                        .map(|r| r.unwrap_or_else(|| Err(response_lost())))
                        .collect(),
                );
            }
        }
        let n = reqs.len();
        if n == 0 {
            return done(Vec::new());
        }
        let mut groups: Vec<Group> = (0..self.shards.len()).map(|_| Default::default()).collect();
        for (i, mut req) in reqs.into_iter().enumerate() {
            let (shard, mark) = match channel {
                None => self.push_shard(&mut req),
                Some(c) => self.push_shard_ref(c, &mut req),
            };
            groups[shard].0.push(i);
            groups[shard].1.push((req, mark));
        }
        let used = groups.iter().filter(|g| !g.1.is_empty()).count();
        let gather: Shared = Arc::new(Mutex::new(Gather {
            results: (0..n).map(|_| None).collect(),
            remaining: used,
            done: Some(Box::new(done)),
        }));
        for (shard, (idx, rs)) in groups.into_iter().enumerate() {
            if rs.is_empty() {
                continue;
            }
            let gather = gather.clone();
            let engine = self.arc();
            self.call_async(
                shard,
                |reply| match channel {
                    None => Cmd::PushMany(rs, reply),
                    Some(c) => Cmd::PushManyRef(c, rs, reply),
                },
                move |res| {
                    let mut sets = Vec::new();
                    let mut retry = Vec::new();
                    match res {
                        Ok(per_job) => {
                            for (i, r) in idx.into_iter().zip(per_job) {
                                match r {
                                    Ok(AutoPush::Done(o)) => sets.push((i, Ok(o))),
                                    Ok(AutoPush::Collision(mut req)) => {
                                        req.job_id = 0;
                                        retry.push((i, req));
                                    }
                                    Err(e) => sets.push((i, Err(e))),
                                }
                            }
                        }
                        Err(e) => {
                            for i in idx {
                                sets.push((i, Err(e.clone())));
                            }
                        }
                    }
                    let extra = retry.len();
                    settle(&gather, sets, extra, 1);
                    for (i, req) in retry {
                        let g = gather.clone();
                        let cb = Box::new(move |r| settle(&g, vec![(i, r)], 0, 1));
                        match channel {
                            None => engine.push_attempt(req, 2, cb),
                            Some(c) => engine.push_attempt_ref(c, req, 2, cb),
                        };
                    }
                },
            );
        }
    }

    pub fn push_many(&self, reqs: Vec<PushRequest>) -> Vec<Result<PushOutcome>> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.push_many_async(reqs, move |r| {
            let _ = tx.send(r);
        });
        rx.recv().unwrap_or_default()
    }

    /// One reservation attempt on all shards, starting with a rotating shard.
    pub fn try_claim(&self, channel_id: u16, lease_ms: u32) -> Result<Option<ClaimedJob>> {
        self.try_claim_gated(channel_id, lease_ms, None)
    }

    /// Like `try_claim`, with a cancellation gate arbitrated by each shard within the reservation turn (C3, D441).
    pub(crate) fn try_claim_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Option<ClaimedJob>> {
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let mut first_err = None;
        for i in 0..n {
            let shard = (start + i) % n;
            match self.claim_call(shard, |reply| Cmd::Claim {
                channel_id,
                lease_ms,
                gate: gate.clone(),
                reply,
            }) {
                Ok(Some(job)) => return Ok(Some(job)),
                Ok(None) => {}
                // A failed or saturated shard does not mask the jobs of the others.
                Err(e) if matches!(e.code, ErrorCode::Internal | ErrorCode::Overloaded) => {
                    note_sweep_error(&mut first_err, e);
                }
                Err(e) => return Err(merge_terminal(first_err.take(), e)),
            }
        }
        first_err.map_or(Ok(None), Err)
    }

    /// Reserves up to `max` jobs without waiting, with a single command per visited shard.
    pub fn try_claim_many(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<ClaimedJob>> {
        self.try_claim_many_within(channel_id, lease_ms, max, self.claim_budget())
    }

    /// Bytes available for the jobs of a `ClaimBatch` reply (body cap minus the counter).
    pub(crate) fn claim_budget(&self) -> usize {
        self.config()
            .limits
            .claim_response_max_bytes
            .saturating_sub(CLAIM_BODY_HEADER_BYTES)
    }

    /// Like `try_claim_many`, under a byte budget specific to the request, passed from shard to shard.
    pub fn try_claim_many_within(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
    ) -> Result<Vec<ClaimedJob>> {
        self.try_claim_many_within_gated(channel_id, lease_ms, max, budget, None)
    }

    pub(crate) fn try_claim_many_within_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<ClaimedJob>> {
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let mut jobs = Vec::new();
        let mut first_err = None;
        let mut left = budget;
        let mut held = Held::default();
        for i in 0..n {
            // An indeterminate obligation keeps its potential charge: it is not reassigned (D383).
            let want = max.saturating_sub(jobs.len().saturating_add(held.count));
            if want == 0 {
                break;
            }
            let grant = left.saturating_sub(held.bytes);
            match self.claim_call((start + i) % n, |reply| Cmd::ClaimMany {
                channel_id,
                lease_ms,
                max: want,
                budget: grant,
                gate: gate.clone(),
                reply,
            }) {
                Ok(mut got) => {
                    left = left.saturating_sub(claimed_cost_sum(&got));
                    jobs.append(&mut got)
                }
                Err(e) if !e.is_not_executed() => {
                    held.hold(want, grant);
                    note_claim_error(&mut first_err, e)
                }
                Err(e) if e.code == ErrorCode::Overloaded => note_claim_error(&mut first_err, e),
                Err(_) if !jobs.is_empty() => break,
                Err(e) if e.code == ErrorCode::Internal || is_claim_too_large(&e) => {
                    note_claim_error(&mut first_err, e)
                }
                Err(e) => return Err(merge_claim_terminal(first_err.take(), e)),
            }
        }
        match first_err {
            Some(e) if jobs.is_empty() => Err(e),
            _ => Ok(jobs),
        }
    }

    /// Reserves up to `max` jobs, already encoded as `Dispatch` frames bounded in bytes.
    pub fn try_claim_dispatch(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        self.try_claim_dispatch_gated(channel_id, lease_ms, max, usize::MAX, None)
    }

    /// Variant arbitrated by a cancellation gate (C2.5-d, HG-1): entering the gate and the reservation happen in the same shard turn.
    pub(crate) fn try_claim_dispatch_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let mut bodies: Vec<solid_engine_protocol::DispatchBody> = Vec::new();
        let mut got: usize = 0;
        let mut first_err = None;
        let mut held = Held::default();
        for i in 0..n {
            // Credits of an indeterminate shard: potential charge kept, never reassigned (D383, D420).
            let want = max.saturating_sub(got.saturating_add(held.count));
            let room = budget.saturating_sub(bodies.iter().map(|b| b.len()).sum::<usize>());
            if want == 0 || room == 0 {
                break;
            }
            match self.claim_call((start + i) % n, |reply| Cmd::ClaimDispatch {
                channel_id,
                lease_ms,
                max: want,
                budget: room,
                sent: Instant::now(),
                gate: gate.clone(),
                reply,
            }) {
                Ok(b) => {
                    got += b.iter().map(|x| x.count()).sum::<usize>();
                    bodies.extend(b);
                }
                Err(e) if !e.is_not_executed() => {
                    held.hold(want, 0);
                    note_claim_error(&mut first_err, e)
                }
                Err(e) if e.code == ErrorCode::Overloaded => note_claim_error(&mut first_err, e),
                Err(_) if !bodies.is_empty() => break,
                Err(e) if e.code == ErrorCode::Internal || is_claim_too_large(&e) => {
                    note_claim_error(&mut first_err, e)
                }
                Err(e) => return Err(merge_claim_terminal(first_err.take(), e)),
            }
        }
        match first_err {
            Some(e) if bodies.is_empty() => Err(e),
            _ => Ok(bodies),
        }
    }

    /// Like `try_claim_dispatch`, but solicits all shards in parallel (fair quota each,
    /// sum bounded by `max`), then completes sequentially if a shard filled its quota.
    pub fn try_claim_dispatch_fanout(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        self.try_claim_dispatch_fanout_gated(channel_id, lease_ms, max, usize::MAX, None)
    }

    pub(crate) fn try_claim_dispatch_fanout_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        let n = self.shards.len();
        // A byte budget is consumed in sequence (sum <= budget); parallelism is only for unbounded use.
        if n == 1 || max < n * 2 || budget != usize::MAX {
            return self.try_claim_dispatch_gated(channel_id, lease_ms, max, budget, gate);
        }
        let quota = max.div_ceil(n);
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = std::sync::mpsc::channel();
        for i in 0..n {
            let (tx, shard) = (tx.clone(), (start + i) % n);
            let want = quota.min(max.saturating_sub(quota * i));
            if want == 0 {
                continue;
            }
            let gate = gate.clone();
            self.call_async(
                shard,
                |reply| Cmd::ClaimDispatch {
                    channel_id,
                    lease_ms,
                    max: want,
                    budget: usize::MAX,
                    sent: Instant::now(),
                    gate,
                    reply,
                },
                move |r| {
                    let _ = tx.send((want, r));
                },
            );
        }
        drop(tx);
        let (mut bodies, mut got, mut full, mut error) = (Vec::new(), 0usize, false, None);
        let mut held = Held::default();
        for (want, r) in rx {
            match r {
                Ok(b) => {
                    let c: usize = b.iter().map(|x| x.count()).sum();
                    full |= c == want;
                    got += c;
                    bodies.extend(b);
                }
                Err(e) => {
                    if !e.is_not_executed() {
                        held.hold(want, 0);
                    }
                    note_claim_error(&mut error, e)
                }
            }
        }
        if bodies.is_empty() {
            return error.map_or(Ok(bodies), Err);
        }
        let open = max.saturating_sub(got.saturating_add(held.count));
        if full && open > 0 {
            if let Ok(more) =
                self.try_claim_dispatch_gated(channel_id, lease_ms, open, usize::MAX, gate.clone())
            {
                bodies.extend(more);
            }
        }
        Ok(bodies)
    }

    /// Blocking variant of `try_claim_dispatch`: waits for a job up to `wait_ms`.
    pub fn claim_dispatch_stream(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        self.claim_dispatch_stream_gated(channel_id, lease_ms, max, usize::MAX, wait_ms, None)
    }

    pub(crate) fn claim_dispatch_stream_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            static FANOUT: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            let fanout =
                *FANOUT.get_or_init(|| std::env::var_os("SOLID_ENGINE_CLAIM_FANOUT").is_some());
            let claimed = if fanout {
                self.try_claim_dispatch_fanout_gated(
                    channel_id,
                    lease_ms,
                    max,
                    budget,
                    gate.clone(),
                )
            } else {
                self.try_claim_dispatch_gated(channel_id, lease_ms, max, budget, gate.clone())
            };
            match claimed {
                Ok(b) if !b.is_empty() => return Ok(b),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(Vec::new());
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// Hyperlane: reserves up to `max` jobs by soliciting all shards in parallel (a fair
    /// quota each), then completes sequentially if shards filled their quota.
    pub fn try_claim_fanout(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<ClaimedJob>> {
        let n = self.shards.len();
        if n == 1 || max < n * 2 {
            return self.try_claim_many(channel_id, lease_ms, max);
        }
        let quota = max.div_ceil(n);
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        // Shards are solicited in parallel: the budget is statically partitioned (sum <= budget),
        // never shared, so that no overrun results from adding up the results.
        let budget = self.claim_budget();
        let share = budget / n;
        let (tx, rx) = std::sync::mpsc::channel();
        for i in 0..n {
            let (tx, shard) = (tx.clone(), (start + i) % n);
            let want = quota.min(max.saturating_sub(quota * i));
            if want == 0 {
                continue;
            }
            self.call_async(
                shard,
                |reply| Cmd::ClaimMany {
                    channel_id,
                    lease_ms,
                    max: want,
                    budget: share,
                    gate: None,
                    reply,
                },
                move |r| {
                    let _ = tx.send((want, r));
                },
            );
        }
        drop(tx);
        let (mut jobs, mut full, mut error) = (Vec::with_capacity(max), false, None);
        let mut local_over = false;
        let mut held = Held::default();
        for (want, r) in rx {
            match r {
                Ok(mut got) => {
                    full |= got.len() == want;
                    jobs.append(&mut got);
                }
                Err(e) => {
                    if !e.is_not_executed() {
                        // Indeterminate effect: quota and byte share remain charged (D383).
                        held.hold(want, share);
                    }
                    local_over |= is_claim_too_large(&e);
                    note_claim_error(&mut error, e)
                }
            }
        }
        if jobs.is_empty() && held.count > 0 {
            // The whole budget is not intact: no sequential re-examination.
            return error.map_or(Ok(jobs), Err);
        }
        if jobs.is_empty() {
            // A local budget refusal (share = budget / n) is no proof that the job does not fit in the total
            // budget: it is re-examined sequentially with the whole budget before returning PayloadTooLarge.
            // No shard answered with a job: no prior spending, so the whole budget is intact.
            // A technical (non-budget) error already observed is never erased by an empty sweep.
            return match error {
                Some(e) if local_over => {
                    let technical = !is_claim_too_large(&e);
                    match self.try_claim_many_within(channel_id, lease_ms, max, budget) {
                        Ok(j) if j.is_empty() && technical => Err(e),
                        Err(x) if technical => Err(merge_claim_terminal(Some(e), x)),
                        r => r,
                    }
                }
                e => e.map_or(Ok(jobs), Err),
            };
        }
        let open = max.saturating_sub(jobs.len().saturating_add(held.count));
        if (full || local_over) && open > 0 {
            let left = budget
                .saturating_sub(claimed_cost_sum(&jobs))
                .saturating_sub(held.bytes);
            if let Ok(mut more) = self.try_claim_many_within(channel_id, lease_ms, open, left) {
                jobs.append(&mut more);
            }
        }
        Ok(jobs)
    }

    /// Portable `ClaimBatch`: waits up to `wait_ms` for a job to be ready then reserves up to `max`,
    /// under the byte budget of the reply (the first job is subject to it like the others).
    pub fn claim_batch_wait(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
    ) -> Result<Vec<ClaimedJob>> {
        self.claim_batch_wait_gated(channel_id, lease_ms, max, wait_ms, None)
    }

    pub(crate) fn claim_batch_wait_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<ClaimedJob>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            match self.try_claim_many_within_gated(
                channel_id,
                lease_ms,
                max,
                self.claim_budget(),
                gate.clone(),
            ) {
                Ok(jobs) if !jobs.is_empty() => return Ok(jobs),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(Vec::new());
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// Hyperlane: waits (without polling) for at least one job to be ready, then reserves up to `max`.
    pub fn claim_stream(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
    ) -> Result<Vec<ClaimedJob>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            let claimed = if std::env::var_os("SOLID_ENGINE_HYPER_FANOUT").is_some() {
                self.try_claim_fanout(channel_id, lease_ms, max)
            } else {
                self.try_claim_many(channel_id, lease_ms, max)
            };
            match claimed {
                Ok(jobs) if !jobs.is_empty() => return Ok(jobs),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(Vec::new());
            };
            self.notifier.wait_change(seen, left);
        }
    }

    /// Hyperlane (reactors): reserves up to `max` jobs on the shards other than `skip`, without blocking.
    /// Shards are visited one after the other by chaining callbacks.
    #[cfg(test)]
    pub(crate) fn claim_many_async(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        skip: usize,
        done: impl FnOnce(Result<Vec<ClaimedJob>>, usize) + Send + 'static,
    ) {
        self.claim_many_async_gated(channel_id, lease_ms, max, skip, None, done)
    }

    /// Variant arbitrated by the connection's gate (C2.5-d, HG-3): an obligation transferred before closing but
    /// executed after the cancellation is published is refused (not executed).
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn claim_many_async_gated(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        skip: usize,
        gate: Option<Arc<CancelGate>>,
        done: impl FnOnce(Result<Vec<ClaimedJob>>, usize) + Send + 'static,
    ) {
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        self.claim_many_step(
            ClaimManyArgs {
                gate,
                channel_id,
                lease_ms,
                max,
                skip,
                start,
                budget: self.claim_budget(),
                held: Held::default(),
            },
            0,
            Vec::new(),
            None,
            Box::new(done),
        );
    }

    #[cfg(any(test, target_os = "linux"))]
    fn claim_many_step(
        self: &Arc<Self>,
        a: ClaimManyArgs,
        mut i: usize,
        acc: Vec<ClaimedJob>,
        first_err: Option<EngineError>,
        done: ClaimManyDone,
    ) {
        let n = self.shards.len();
        while i < n && (a.start + i) % n == a.skip {
            i += 1;
        }
        let want = a.max.saturating_sub(acc.len().saturating_add(a.held.count));
        if i >= n || want == 0 {
            let held = a.held.count;
            return match first_err {
                Some(e) if acc.is_empty() => done(Err(e), held),
                _ => done(Ok(acc), held),
            };
        }
        let me = self.clone();
        let grant = a.budget.saturating_sub(a.held.bytes);
        let (channel_id, lease_ms, gate) = (a.channel_id, a.lease_ms, a.gate.clone());
        self.call_async(
            (a.start + i) % n,
            move |reply| Cmd::ClaimMany {
                channel_id,
                lease_ms,
                max: want,
                budget: grant,
                gate,
                reply,
            },
            move |r| {
                let mut acc = acc;
                let mut first_err = first_err;
                match r {
                    Ok(mut got) => {
                        // The remaining budget follows the request from shard to shard: only one step is in flight.
                        let a = ClaimManyArgs {
                            budget: a.budget.saturating_sub(claimed_cost_sum(&got)),
                            ..a
                        };
                        acc.append(&mut got);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e) if !e.is_not_executed() => {
                        // Indeterminate effect: the potential charge remains charged (D383).
                        let mut a = a;
                        a.held.hold(want, grant);
                        note_claim_error(&mut first_err, e);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e) if e.code == ErrorCode::Overloaded => {
                        note_claim_error(&mut first_err, e);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e)
                        if (e.code == ErrorCode::Internal || is_claim_too_large(&e))
                            && acc.is_empty() =>
                    {
                        note_claim_error(&mut first_err, e);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e) if acc.is_empty() => {
                        done(Err(merge_claim_terminal(first_err, e)), a.held.count)
                    }
                    Err(_) => done(Ok(acc), a.held.count),
                }
            },
        );
    }

    /// Non-waiting variant of `try_claim`: shards are traversed by chaining callbacks.
    pub fn try_claim_async(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        done: impl FnOnce(Result<Option<ClaimedJob>>) + Send + 'static,
    ) {
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        self.claim_step(channel_id, lease_ms, start, 0, None, Box::new(done));
    }

    /// Like `try_claim_async`, but starting at `start` (the sweep always covers all shards).
    pub fn try_claim_async_from(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        start: usize,
        done: impl FnOnce(Result<Option<ClaimedJob>>) + Send + 'static,
    ) {
        self.claim_step(channel_id, lease_ms, start, 0, None, Box::new(done));
    }

    fn claim_step(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        start: usize,
        i: usize,
        first_err: Option<EngineError>,
        done: Box<dyn FnOnce(Result<Option<ClaimedJob>>) + Send>,
    ) {
        let n = self.shards.len();
        if i >= n {
            return done(first_err.map_or(Ok(None), Err));
        }
        let me = self.clone();
        self.call_async(
            (start + i) % n,
            |reply| Cmd::Claim {
                channel_id,
                lease_ms,
                gate: None,
                reply,
            },
            move |r| match r {
                Ok(None) => me.claim_step(channel_id, lease_ms, start, i + 1, first_err, done),
                Err(e)
                    if matches!(e.code, ErrorCode::Internal | ErrorCode::Overloaded)
                        || is_claim_too_large(&e) =>
                {
                    let mut first_err = first_err;
                    note_sweep_error(&mut first_err, e);
                    me.claim_step(channel_id, lease_ms, start, i + 1, first_err, done)
                }
                Err(e) => done(Err(merge_terminal(first_err, e))),
                other => done(other),
            },
        );
    }

    /// Blocking reservation up to `wait_ms`; woken by shard notifications.
    pub fn claim(
        &self,
        channel_id: u16,
        lease_ms: u32,
        wait_ms: u32,
    ) -> Result<Option<ClaimedJob>> {
        self.claim_gated(channel_id, lease_ms, wait_ms, None)
    }

    /// Cancellable blocking reservation: the cancellation decision is arbitrated by the shard (`CancelGate`), the
    /// `is_cancelled` test below only serves to free the waiting thread.
    pub(crate) fn claim_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Option<ClaimedJob>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            if let Some(job) = self.try_claim_gated(channel_id, lease_ms, gate.clone())? {
                return Ok(Some(job));
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(None);
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// Any blocking wait outside the read thread, under the same capacity reserved before `spawn` (D444, D458).
    /// `done` is called exactly once (including on capacity refusal or `spawn` failure).
    pub(crate) fn spawn_wait<T: Send + 'static>(
        self: &Arc<Self>,
        conn: &Arc<CancelGate>,
        work: impl FnOnce(&Engine) -> Result<T> + Send + 'static,
        done: impl FnOnce(Result<T>) + Send + 'static,
    ) {
        // The collector is checked before any acquisition: without it, no capacity could be released after termination.
        let Some(reaper) = reaper().filter(|_| !REAPER_DEAD.load(Ordering::SeqCst)) else {
            return done(Err(EngineError::not_executed(
                ErrorCode::Overloaded,
                "cannot start thread collector",
            )));
        };
        let slot = match TempSlot::acquire(conn) {
            Ok(s) => s,
            Err(why) => return done(Err(EngineError::not_executed(ErrorCode::Overloaded, why))),
        };
        let me = self.clone();
        // The work and `done` travel in a cell: a `spawn` failure hands them back to the caller, without capacity leak.
        let cell = Arc::new(Mutex::new(Some((work, done))));
        let c2 = cell.clone();
        let hint = reaper.clone();
        let body = move || {
            // Destruction order (reverse of declaration): `me`, `c2`, test hold, then the end hint. The capacity is
            // NOT owned by the thread: it stays engaged until the collector's successful `join` (P4-c2 / D1005).
            let _hint = ExitHint(hint);
            #[cfg(any(test, feature = "snapshot-fault-injection"))]
            let _tail = TailGuard::enter();
            #[cfg(any(test, feature = "snapshot-fault-injection"))]
            TlsHold::arm();
            let c2 = c2;
            let me = me;
            let task = c2.lock().unwrap().take();
            if let Some((work, done)) = task {
                // A panic in the work leaves an indeterminate effect: the reply is not lost (`done` is always called).
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    #[cfg(feature = "snapshot-fault-injection")]
                    if fault::TEMP_THREAD_PANIC.swap(false, Ordering::SeqCst) {
                        panic!("injected temporary thread panic");
                    }
                    work(&me)
                }))
                .unwrap_or_else(|_| {
                    Err(EngineError::new(
                        ErrorCode::Internal,
                        "temporary thread panicked; outcome unknown (effect not proven)",
                    ))
                });
                done(r);
            }
        };
        // Targeted injection of a creation failure (a real system failure is not reproducible): the body is destroyed.
        #[cfg(any(test, feature = "snapshot-fault-injection"))]
        SPAWN_TRACE.with(|t| {
            t.0.set(t.0.get() + 1);
            if conn.temp_threads() == 0 {
                t.1.set(t.1.get() + 1);
            }
        });
        #[cfg(any(test, feature = "snapshot-fault-injection"))]
        let spawned: std::io::Result<JoinHandle<()>> = if FAIL_WAIT_SPAWN.with(|f| f.get()) {
            drop(body);
            Err(std::io::Error::other("spawn injecté"))
        } else {
            std::thread::Builder::new().spawn(body)
        };
        #[cfg(not(any(test, feature = "snapshot-fault-injection")))]
        let spawned = std::thread::Builder::new().spawn(body);
        match spawned {
            // Thread created: the capacities and the handle go together to the collector, which only releases them after `join`.
            Ok(handle) => {
                let slot = EngagedSlot(Some(slot));
                let msg = ReaperMsg::Submit(TermCarrier { handle, slot });
                #[cfg(any(test, feature = "snapshot-fault-injection"))]
                let sent = if FAIL_TRANSFER.with(|f| f.get()) {
                    Err(std::sync::mpsc::SendError(msg))
                } else {
                    reaper.send(msg)
                };
                #[cfg(not(any(test, feature = "snapshot-fault-injection")))]
                let sent = reaper.send(msg);
                // Collector gone: termination debt (`EngagedSlot`). The `TempSlot` (global and local capacities, and the `Arc<CancelGate>` it
                // holds) is forgotten: never released nor reassigned, at most one per global capacity (≤ cap); the `JoinHandle` is
                // detached (the thread is no longer observed). This is not a resolution of responsibility: the debt is counted.
                drop(sent);
            }
            // No thread exists: immediate and single release, no business mutation.
            Err(_) => {
                drop(slot);
                if let Some((_, done)) = cell.lock().unwrap().take() {
                    done(Err(EngineError::not_executed(
                        ErrorCode::Overloaded,
                        "cannot spawn wait thread",
                    )));
                }
            }
        }
    }

    /// Reservation wait outside the engine threads, under a capacity reserved before thread creation (D444).
    /// `done` is called only once; without capacity, the wait is refused (`Overloaded`, not executed).
    pub(crate) fn spawn_claim_wait(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        wait_ms: u32,
        gate: Arc<CancelGate>,
        done: impl FnOnce(Result<Option<ClaimedJob>>) + Send + 'static,
    ) {
        let conn = gate.clone();
        self.spawn_wait(
            &conn,
            move |e| e.claim_gated(channel_id, lease_ms, wait_ms, Some(gate)),
            done,
        );
    }

    /// Waits for a job to be available on the channel, without reserving it.
    pub fn wait_for_job(&self, channel_id: u16, timeout_ms: u32) -> Result<bool> {
        self.wait_for_job_gated(channel_id, timeout_ms, None)
    }

    /// Pure read: cancellation of the connection's gate frees the temporary thread with no business effect to arbitrate.
    pub(crate) fn wait_for_job_gated(
        &self,
        channel_id: u16,
        timeout_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<bool> {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);
        loop {
            let seen = self.notifier.generation();
            if self.stats(Some(channel_id))?.ready > 0 {
                return Ok(true);
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(false);
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(EngineError::not_executed(
                        ErrorCode::InvalidState,
                        "wait cancelled: connection gone",
                    ));
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// The owning shard is encoded in the 16 high bits of the `reservation_id`.
    pub(crate) fn reservation_shard(&self, r: &Reservation) -> Result<usize> {
        let shard = (r.reservation_id >> 48) as usize;
        if shard < self.shards.len() {
            Ok(shard)
        } else {
            Err(EngineError::new(
                ErrorCode::StaleReservation,
                "unknown reservation",
            ))
        }
    }

    pub fn ack(&self, r: Reservation) -> Result<()> {
        let s = self.reservation_shard(&r)?;
        self.call(s, |reply| Cmd::Ack(r, reply))
    }

    pub fn ack_async(&self, r: Reservation, done: impl FnOnce(Result<()>) + Send + 'static) {
        match self.reservation_shard(&r) {
            Ok(s) => self.call_async(s, |reply| Cmd::Ack(r, reply), done),
            Err(e) => done(Err(e)),
        }
    }

    /// Grouped ACKs: one command per concerned shard, individual results in input order.
    /// Each group is only released once its transitions are durable (see `defer`).
    pub fn ack_many(&self, reservations: Vec<Reservation>) -> Vec<Option<EngineError>> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.ack_many_async(reservations, move |results| {
            let _ = tx.send(results);
        });
        rx.recv().unwrap_or_default()
    }

    /// Non-waiting variant: `done` receives the results (in input order) once all groups have finished.
    pub fn ack_many_async(
        &self,
        reservations: Vec<Reservation>,
        done: impl FnOnce(Vec<Option<EngineError>>) + Send + 'static,
    ) {
        let n = reservations.len();
        let mut results = vec![None; n];
        let mut groups: Vec<(Vec<usize>, Vec<Reservation>)> =
            (0..self.shards.len()).map(|_| Default::default()).collect();
        for (i, r) in reservations.into_iter().enumerate() {
            match self.reservation_shard(&r) {
                Ok(s) => {
                    groups[s].0.push(i);
                    groups[s].1.push(r);
                }
                Err(e) => results[i] = Some(e),
            }
        }
        let parts = groups.iter().filter(|g| !g.1.is_empty()).count();
        if parts == 0 {
            return done(results);
        }
        type Join = (Vec<Option<EngineError>>, usize, Option<AckDone>);
        let join: Arc<Mutex<Join>> = Arc::new(Mutex::new((results, parts, Some(Box::new(done)))));
        for (s, (idx, rs)) in groups.into_iter().enumerate() {
            if rs.is_empty() {
                continue;
            }
            let join = join.clone();
            self.call_async(
                s,
                |reply| Cmd::AckMany(rs, reply),
                move |res| {
                    let mut j = join.lock().unwrap();
                    match res {
                        Ok(per_job) => {
                            for (i, r) in idx.into_iter().zip(per_job) {
                                j.0[i] = r;
                            }
                        }
                        Err(e) => {
                            for i in idx {
                                j.0[i] = Some(e.clone());
                            }
                        }
                    }
                    j.1 -= 1;
                    if j.1 == 0 {
                        let results = std::mem::take(&mut j.0);
                        let done = j.2.take();
                        drop(j);
                        if let Some(done) = done {
                            done(results);
                        }
                    }
                },
            );
        }
    }

    pub fn nack_async(
        &self,
        r: Reservation,
        kind: NackKind,
        done: impl FnOnce(Result<()>) + Send + 'static,
    ) {
        match self.reservation_shard(&r) {
            Ok(s) => self.call_async(s, |reply| Cmd::Nack(r, kind, reply), done),
            Err(e) => done(Err(e)),
        }
    }

    pub fn extend_lease_async(
        &self,
        r: Reservation,
        lease_ms: u32,
        done: impl FnOnce(Result<u64>) + Send + 'static,
    ) {
        match self.reservation_shard(&r) {
            Ok(s) => self.call_async(s, |reply| Cmd::Extend(r, lease_ms, reply), done),
            Err(e) => done(Err(e)),
        }
    }

    pub fn nack(&self, r: Reservation, kind: NackKind) -> Result<()> {
        let s = self.reservation_shard(&r)?;
        self.call(s, |reply| Cmd::Nack(r, kind, reply))
    }

    pub fn extend_lease(&self, r: Reservation, lease_ms: u32) -> Result<u64> {
        let s = self.reservation_shard(&r)?;
        self.call(s, |reply| Cmd::Extend(r, lease_ms, reply))
    }

    /// A single shard: no possible ambiguity, historical path. Several shards: exhaustive search (D4).
    pub fn get(&self, job_id: u128) -> Result<JobView> {
        if self.shards.len() == 1 {
            return self.call(0, |r| Cmd::Get(job_id, r));
        }
        self.sweep(job_id).into_result().map(|(_, o)| o.view)
    }

    /// Cancellation: exhaustive observation, then `CancelIf` on the single observed shard. The birth token protects
    /// the local identity against disappearance and recreation; a namesake appearing elsewhere after the observation is not
    /// detectable without coordination (R-C23-TOCTOU-1).
    pub fn cancel(&self, job_id: u128) -> Result<()> {
        if self.shards.len() == 1 {
            return self.call(0, |r| Cmd::Cancel(job_id, r));
        }
        let (shard, obs) = self.sweep(job_id).into_result()?;
        self.call(shard, |r| Cmd::CancelIf(obs, r))
    }

    /// Validation: exhaustive observation (shard + token) then conditional cancellation, separated for deterministic barriers.
    #[doc(hidden)]
    pub fn observe_job(&self, job_id: u128) -> Result<(usize, Observation)> {
        if self.shards.len() == 1 {
            return self.call(0, |r| Cmd::Observe(job_id, r)).map(|o| (0, o));
        }
        self.sweep(job_id).into_result()
    }

    #[doc(hidden)]
    pub fn cancel_observed(&self, shard: usize, obs: Observation) -> Result<()> {
        self.call(shard, |r| Cmd::CancelIf(obs, r))
    }

    /// Queries all shards in parallel (read-only), with a global deadline: a dead or mute shard yields an incomplete
    /// search, never an indefinite block nor a false NotFound.
    fn sweep(&self, job_id: u128) -> Sweep {
        self.sweep_with(|r| Cmd::Observe(job_id, r))
    }

    fn sweep_with<T: Send + 'static>(&self, mk: impl Fn(Reply<T>) -> Cmd) -> Sweep<T> {
        let n = self.shards.len();
        let (tx, rx) = std::sync::mpsc::channel::<(usize, Result<T>)>();
        for i in 0..n {
            let tx = tx.clone();
            self.call_async(i, &mk, move |res| {
                let _ = tx.send((i, res));
            });
        }
        drop(tx);
        let deadline =
            Instant::now() + Duration::from_millis(SWEEP_TIMEOUT_MS.load(Ordering::Relaxed));
        let (mut found, mut error, mut replies) = (Vec::new(), None, 0usize);
        while replies < n {
            let left = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(left) {
                Ok((i, Ok(o))) => found.push((i, o)),
                Ok((_, Err(e))) if e.code == ErrorCode::NotFound => {}
                Ok((_, Err(e))) => {
                    error.get_or_insert(e);
                }
                Err(_) => {
                    error.get_or_insert(EngineError::new(
                        ErrorCode::Overloaded,
                        "sweep_incomplete: a shard did not answer",
                    ));
                    break;
                }
            }
            replies += 1;
        }
        if found.len() >= 2 {
            return Sweep::Many(found.into_iter().map(|(i, _)| i).collect());
        }
        match (found.pop(), error) {
            (_, Some(e)) => Sweep::Incomplete(e),
            (Some((i, o)), None) => Sweep::One(i, o),
            (None, None) => Sweep::Absent,
        }
    }

    /// Exact read: `(channel, job_id)` scope, exhaustive search. A job from another channel is never returned;
    /// a technical error or an incomplete search is never converted into `NotFound`.
    pub fn get_ref(&self, channel: ChannelRef, job_id: u128) -> Result<JobViewRef> {
        self.check_ref(channel)?;
        if self.shards.len() == 1 {
            return self
                .call(0, |r| Cmd::ObserveRef(channel, job_id, r))
                .map(|o| o.view);
        }
        self.sweep_with(|r| Cmd::ObserveRef(channel, job_id, r))
            .into_result()
            .map(|(_, o)| o.view)
    }

    /// Exact cancellation: observation within the `(channel, job_id)` scope then conditional cancellation in the owning
    /// shard (birth token, incarnation and channel compared in the same shard turn).
    pub fn cancel_ref(&self, channel: ChannelRef, job_id: u128) -> Result<()> {
        self.check_ref(channel)?;
        let (shard, obs) = if self.shards.len() == 1 {
            (0, self.call(0, |r| Cmd::ObserveRef(channel, job_id, r))?)
        } else {
            self.sweep_with(|r| Cmd::ObserveRef(channel, job_id, r))
                .into_result()?
        };
        self.call(shard, |r| Cmd::CancelIfRef(Box::new(obs), r))
    }

    /// Statistics of an Exact channel: sum over the shards, called sequentially (not an atomic snapshot).
    pub fn stats_ref(&self, channel: ChannelRef) -> Result<Stats> {
        self.check_ref(channel)?;
        let mut total = Stats::default();
        for i in 0..self.shards.len() {
            total.add(&self.call(i, |r| Cmd::StatsRef(channel, r))?);
        }
        Ok(total)
    }

    pub fn stats(&self, channel_id: Option<u16>) -> Result<Stats> {
        let mut total = Stats::default();
        for i in 0..self.shards.len() {
            total.add(&self.call(i, |r| Cmd::Stats(channel_id, r))?);
        }
        Ok(total)
    }

    fn generate_id(&self) -> u128 {
        let n = self.id_counter.fetch_add(1, Ordering::Relaxed) as u128;
        let t = now_ms() as u128;
        // Mixing (splitmix64) to avoid predictable sequential identifiers.
        let mix = |mut x: u64| {
            x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            x ^ (x >> 31)
        };
        let hi = mix((t as u64) ^ (n as u64).rotate_left(32));
        let lo = mix(hi ^ n as u64 ^ std::process::id() as u64);
        (((hi as u128) << 64) | lo as u128).max(1)
    }
}

/// Reply lost after admission of the command (callback destroyed without sending): the effect is neither established nor excluded.
/// `Internal`, never `ShuttingDown`: the Rust SDK reads any code other than `Internal` as proof of non-reservation.
fn response_lost() -> EngineError {
    EngineError::new(
        ErrorCode::Internal,
        "response lost after admission; outcome unknown (effect not proven)",
    )
}

fn shutting_down() -> EngineError {
    EngineError::new(ErrorCode::ShuttingDown, "engine is shutting down")
}

static R1_PANICS: AtomicU64 = AtomicU64::new(0);
static R1_DRAINED: AtomicU64 = AtomicU64::new(0);
static R1_CALLBACK_PANICS: AtomicU64 = AtomicU64::new(0);

/// Diagnostic: [reactors dead by panic, commands drained at shutdown, callbacks panicking at finalization].
#[doc(hidden)]
pub fn mailbox_close_counters() -> [u64; 3] {
    let l = Ordering::Relaxed;
    [
        R1_PANICS.load(l),
        R1_DRAINED.load(l),
        R1_CALLBACK_PANICS.load(l),
    ]
}

pub(crate) fn shard_unavailable() -> EngineError {
    EngineError::not_executed(
        ErrorCode::ShuttingDown,
        "shard unavailable: its reactor terminated, command not executed",
    )
}

/// Reply deferred until the WAL records of the batch are durable.
/// Result of an asynchronous reservation sweep and number of reservations with unproven effect (charge kept).
#[cfg(any(test, target_os = "linux"))]
type ClaimManyDone = Box<dyn FnOnce(Result<Vec<ClaimedJob>>, usize) + Send>;
type AckDone = Box<dyn FnOnce(Vec<Option<EngineError>>) + Send>;

#[derive(Clone)]
#[cfg(any(test, target_os = "linux"))]
struct ClaimManyArgs {
    channel_id: u16,
    lease_ms: u32,
    max: usize,
    skip: usize,
    start: usize,
    budget: usize,
    held: Held,
    gate: Option<Arc<CancelGate>>,
}

/// Error priority of a claim sweep that obtained no job: `ShuttingDown` > `Internal` > `Overloaded`.
/// A local overload is never read as "no job": the sweep remembers it and continues.
fn sweep_rank(e: &EngineError) -> u8 {
    match e.code {
        ErrorCode::Overloaded => 1,
        ErrorCode::ShuttingDown => 3,
        _ => 2,
    }
}

/// Reservation refusal because the next job does not fit in the reply: proof of absence of effect.
fn claim_too_large() -> EngineError {
    EngineError::not_executed(
        ErrorCode::PayloadTooLarge,
        solid_engine_core::CLAIM_TOO_LARGE_MSG,
    )
}

fn is_claim_too_large(e: &EngineError) -> bool {
    e.code == ErrorCode::PayloadTooLarge && e.message == solid_engine_core::CLAIM_TOO_LARGE_MSG
}

static CLAIM_REFUSALS: AtomicU64 = AtomicU64::new(0);

/// Diagnostic: logs the 1st refusal then every power of two (never per attempt).
pub(crate) fn note_claim_refusal() {
    let n = CLAIM_REFUSALS.fetch_add(1, Ordering::Relaxed) + 1;
    if n.is_power_of_two() {
        eprintln!(
            "solid-engine: claim refused, next job exceeds claim_response_max_bytes (refusals={n})"
        );
    }
}

/// Number of reservations refused for lack of byte budget since process start.
pub fn claim_refusals() -> u64 {
    CLAIM_REFUSALS.load(Ordering::Relaxed)
}

fn claimed_cost_sum(jobs: &[ClaimedJob]) -> usize {
    jobs.iter().fold(0usize, |acc, j| {
        acc.saturating_add(claimed_job_cost(j.payload.len()).unwrap_or(usize::MAX))
    })
}

/// Rank of a reservation sweep error: an indeterminate-effect error is never masked by a proven
/// error (the Rust SDK reads any code other than `Internal` as proof of absence of reservation).
fn claim_rank(e: &EngineError) -> u8 {
    if e.is_not_executed() {
        sweep_rank(e)
    } else {
        4
    }
}

fn note_claim_error(slot: &mut Option<EngineError>, e: EngineError) {
    if slot
        .as_ref()
        .is_none_or(|prev| claim_rank(&e) > claim_rank(prev))
    {
        *slot = Some(e);
    }
}

/// Like `merge_terminal`, with the rank of the reservation sweeps.
fn merge_claim_terminal(first: Option<EngineError>, e: EngineError) -> EngineError {
    match first {
        Some(prev) if claim_rank(&prev) >= claim_rank(&e) => prev,
        _ => e,
    }
}

/// Cancellation accepted before reservation: proof of non-execution, never projected to the client (the connection is gone).
fn claim_cancelled() -> EngineError {
    EngineError::not_executed(
        ErrorCode::InvalidState,
        "claim cancelled before reservation",
    )
}

const GATE_CANCELLED: u64 = 1 << 63;
const CANCEL_POLL: Duration = Duration::from_millis(100);
static CANCEL_ACCEPTED: AtomicU64 = AtomicU64::new(0);

/// Accepted cancellations (one per gate), for observation by the witnesses.
pub fn cancel_accepted_total() -> u64 {
    CANCEL_ACCEPTED.load(Ordering::SeqCst)
}

/// Atomic cancellation / reservation arbitration (C3, D441). A single word: bit 63 = cancellation requested, low bits =
/// reservations in progress within a shard turn. `enter` (shard) and `cancel` (requester) are ordered by this word:
/// a reservation that entered before `cancel` precedes the cancellation; after `cancel`, `enter` fails and no
/// reservation takes place. The cancellation is only "accepted" (counter) when no reservation is in progress anymore.
#[derive(Default)]
pub struct CancelGate(AtomicU64, AtomicUsize);

impl CancelGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst) & GATE_CANCELLED != 0
    }

    /// Cancellation request, idempotent. Returns true if this call flipped the gate.
    pub fn cancel(&self) -> bool {
        let prev = self.0.fetch_or(GATE_CANCELLED, Ordering::SeqCst);
        if prev == 0 {
            CANCEL_ACCEPTED.fetch_add(1, Ordering::SeqCst);
        }
        prev & GATE_CANCELLED == 0
    }

    pub(crate) fn enter(&self) -> bool {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                (v & GATE_CANCELLED == 0).then(|| v + 1)
            })
            .is_ok()
    }

    /// Engaged reservations (entered, not exited). Cancellation published ≠ drained (D455).
    pub fn engaged(&self) -> u64 {
        self.0.load(Ordering::SeqCst) & !GATE_CANCELLED
    }

    /// Cancellation published and no operation engaged anymore.
    pub fn is_drained(&self) -> bool {
        self.0.load(Ordering::SeqCst) == GATE_CANCELLED
    }

    /// Temporary threads currently engaged for the connection owning this gate (local quota, P4-c2 / D973).
    pub fn temp_threads(&self) -> usize {
        self.1.load(Ordering::SeqCst)
    }

    /// Called exactly once per successful `enter` (guaranteed by `EnterGuard`).
    fn exit(&self) {
        let prev = self.0.fetch_sub(1, Ordering::SeqCst);
        debug_assert!(prev & !GATE_CANCELLED != 0, "sortie sans entrée");
        if prev == GATE_CANCELLED | 1 {
            CANCEL_ACCEPTED.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Guaranteed gate exit, including by unwinding after a panic of the engaged work.
struct EnterGuard<'a>(&'a CancelGate);

impl Drop for EnterGuard<'_> {
    fn drop(&mut self) {
        self.0.exit();
    }
}

/// Cancels the gate when the connection disappears.
pub struct CancelOnDrop(pub Arc<CancelGate>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Aggregate capacity of blocking waits outside the engine (one thread per wait): reserved before `spawn`.
pub(crate) const MAX_WAIT_THREADS: usize = 1024;
static WAIT_THREADS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
thread_local! {
    /// Local to the calling thread: does not affect parallel tests.
    pub static FAIL_WAIT_SPAWN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// D1029: sending the carrier to the collector fails (transfer impossible), for the calling thread.
    pub static FAIL_TRANSFER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// D991: (`spawn` attempts, attempts made while the connection held no local capacity), for the calling thread.
    pub static SPAWN_TRACE: (std::cell::Cell<u64>, std::cell::Cell<u64>) = const { (std::cell::Cell::new(0), std::cell::Cell::new(0)) };
}

/// D988: controlled hold, after the capacity release and before the end of the thread's closing.
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TAIL_HOLD: AtomicBool = AtomicBool::new(false);
/// Temporary threads that entered their closing and have not yet exited (lower bound of live OS threads of this family).
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TEMP_ALIVE: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub(crate) struct TailGuard;

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl TailGuard {
    fn enter() -> Self {
        TEMP_ALIVE.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl Drop for TailGuard {
    fn drop(&mut self) {
        while TAIL_HOLD.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        TEMP_ALIVE.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Capacities of a temporary thread and its `JoinHandle`: single release, after `join` (P4-c2 / D1009). Not cloneable.
struct TermCarrier {
    handle: JoinHandle<()>,
    slot: EngagedSlot,
}

/// Capacities that only `release` gives back. Dropped in any other way (impossible transfer; dead collector, with its list and its queue),
/// they stay engaged, because the thread may be alive: termination debt.
struct EngagedSlot(Option<TempSlot>);

impl EngagedSlot {
    fn release(mut self) {
        self.0 = None;
    }
}

impl Drop for EngagedSlot {
    fn drop(&mut self) {
        if let Some(slot) = self.0.take() {
            TEMP_DEBT.fetch_add(1, Ordering::SeqCst);
            std::mem::forget(slot);
        }
    }
}

enum ReaperMsg {
    Submit(TermCarrier),
    /// End-of-closing hint: never a proof of termination, only a reason to sweep earlier.
    Hint,
}

struct ExitHint(std::sync::mpsc::Sender<ReaperMsg>);

impl Drop for ExitHint {
    fn drop(&mut self) {
        let _ = self.0.send(ReaperMsg::Hint);
    }
}

/// Single permanent collector: never blocked by a still-active thread (`join` only after `is_finished`), never on the
/// nominal command path. Its queue and list are bounded by the engaged capacities (≤ global cap).
fn reaper() -> Option<std::sync::mpsc::Sender<ReaperMsg>> {
    static REAPER: std::sync::OnceLock<Option<std::sync::mpsc::Sender<ReaperMsg>>> =
        std::sync::OnceLock::new();
    REAPER
        .get_or_init(|| {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::Builder::new()
                .name("solid-temp-reaper".into())
                .spawn(move || reaper_loop(rx))
                .ok()
                .map(|_| tx)
        })
        .clone()
}

/// Termination debt: carriers whose release will never be made (dead collector or impossible transfer).
/// Bounded by the global cap (each carrier holds a global capacity); observable; never reset.
static TEMP_DEBT: AtomicUsize = AtomicUsize::new(0);
/// The collector has stopped: no more temporary thread admission (no new debt).
static REAPER_DEAD: AtomicBool = AtomicBool::new(false);

/// Number of global capacities permanently kept for lack of observable termination (R-TJ-2 diagnostic).
pub fn temp_termination_debt() -> usize {
    TEMP_DEBT.load(Ordering::SeqCst)
}

/// Carriers held by the collector. If the collector stops (panic included), they are NOT released, nor are those still in its queue:
/// their threads may be alive. Fail closed: debt counted (`EngagedSlot`), new admissions refused.
struct LiveSet(Vec<TermCarrier>);

impl Drop for LiveSet {
    fn drop(&mut self) {
        REAPER_DEAD.store(true, Ordering::SeqCst);
    }
}

fn reaper_loop(rx: std::sync::mpsc::Receiver<ReaperMsg>) {
    let mut live = LiveSet(Vec::new());
    let (mut hints, mut reaped) = (0u64, 0u64);
    loop {
        let first = if live.0.is_empty() && hints <= reaped {
            match rx.recv() {
                Ok(m) => Some(m),
                Err(_) => return,
            }
        } else {
            // A hint without a thread yet swept: the thread's end is imminent; otherwise safety sweep.
            let wait = if hints > reaped {
                Duration::from_millis(1)
            } else {
                Duration::from_millis(100)
            };
            match rx.recv_timeout(wait) {
                Ok(m) => Some(m),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return,
            }
        };
        for m in first
            .into_iter()
            .chain(std::iter::from_fn(|| rx.try_recv().ok()))
        {
            match m {
                ReaperMsg::Submit(p) => live.0.push(p),
                ReaperMsg::Hint => hints += 1,
            }
        }
        #[cfg(feature = "snapshot-fault-injection")]
        if fault::REAPER_PANIC.swap(false, Ordering::SeqCst) {
            panic!("injected collector panic");
        }
        let mut i = 0;
        while i < live.0.len() {
            if live.0[i].handle.is_finished() {
                let TermCarrier { handle, slot } = live.0.swap_remove(i);
                // `join`: proof of thread termination (panic included); the capacity is only released afterwards.
                let _ = handle.join();
                #[cfg(feature = "snapshot-fault-injection")]
                fault::TEMP_JOINED.fetch_add(1, Ordering::SeqCst);
                slot.release();
                reaped += 1;
            } else {
                i += 1;
            }
        }
    }
}

/// D1013: controlled hold in the destructors of thread-local variables, hence AFTER the end of the closing
/// (`is_finished` true) and before the thread's actual exit.
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TLS_HOLD: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TLS_ALIVE: AtomicUsize = AtomicUsize::new(0);
/// D1026: holds a single thread (the next armed one) in its TLS destructors: 1 = requested, 2 = held, 3 = released.
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TLS_ONE: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
struct TlsHold(std::cell::Cell<bool>);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl TlsHold {
    fn arm() {
        let one = TLS_ONE
            .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        TLS_HOLD_GUARD.with(|g| g.0.set(one));
        TLS_ALIVE.fetch_add(1, Ordering::SeqCst);
    }
}

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl Drop for TlsHold {
    fn drop(&mut self) {
        if TLS_ALIVE.load(Ordering::SeqCst) > 0 {
            while TLS_HOLD.load(Ordering::SeqCst)
                || (self.0.get() && TLS_ONE.load(Ordering::SeqCst) == 2)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            TLS_ALIVE.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[cfg(any(test, feature = "snapshot-fault-injection"))]
thread_local! {
    static TLS_HOLD_GUARD: TlsHold = const { TlsHold(std::cell::Cell::new(false)) };
}

pub fn wait_threads_in_use() -> usize {
    WAIT_THREADS.load(Ordering::SeqCst)
}

/// Local quota of temporary threads per connection (P4-c2 / D973): 32, i.e. 1/32 of the global cap.
pub(crate) const MAX_CONN_WAIT_THREADS: usize = 32;

fn wait_limit() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::WAIT_LIMIT_OVERRIDE.load(Ordering::SeqCst);
        if v != usize::MAX {
            return v;
        }
    }
    MAX_WAIT_THREADS
}

fn conn_wait_limit() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::CONN_WAIT_LIMIT_OVERRIDE.load(Ordering::SeqCst);
        if v != usize::MAX {
            return v;
        }
    }
    MAX_CONN_WAIT_THREADS
}

/// Local capacity of a temporary thread, released on `Drop` (RAII, not cloneable).
struct ConnSlot(Arc<CancelGate>);

impl ConnSlot {
    fn acquire(gate: &Arc<CancelGate>) -> Option<Self> {
        let limit = conn_wait_limit();
        gate.1
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                (n < limit).then(|| n + 1)
            })
            .ok()?;
        Some(Self(gate.clone()))
    }
}

impl Drop for ConnSlot {
    fn drop(&mut self) {
        self.0 .1.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Admission of a temporary thread: connection's local quota, then global cap. No waiting; on refusal,
/// the local capacity already taken is released by `Drop`. A single acquisition per obligation.
pub(crate) struct TempSlot {
    _local: ConnSlot,
    _global: WaitSlot,
}

impl TempSlot {
    pub(crate) fn acquire(gate: &Arc<CancelGate>) -> std::result::Result<Self, &'static str> {
        let Some(local) = ConnSlot::acquire(gate) else {
            #[cfg(feature = "snapshot-fault-injection")]
            fault::TEMP_REFUSED_LOCAL.fetch_add(1, Ordering::SeqCst);
            return Err("too many blocked waits on this connection");
        };
        let Some(global) = WaitSlot::acquire() else {
            #[cfg(feature = "snapshot-fault-injection")]
            fault::TEMP_REFUSED_GLOBAL.fetch_add(1, Ordering::SeqCst);
            return Err("too many blocked waits");
        };
        #[cfg(feature = "snapshot-fault-injection")]
        fault::TEMP_ACQUIRED.fetch_add(1, Ordering::SeqCst);
        Ok(Self {
            _local: local,
            _global: global,
        })
    }
}

#[cfg(feature = "snapshot-fault-injection")]
impl Drop for TempSlot {
    fn drop(&mut self) {
        fault::TEMP_RELEASED.fetch_add(1, Ordering::SeqCst);
    }
}

pub(crate) struct WaitSlot(bool);

impl WaitSlot {
    pub(crate) fn acquire() -> Option<Self> {
        WAIT_THREADS
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                (n < wait_limit()).then(|| n + 1)
            })
            .ok()
            .map(|_| Self(true))
    }
}

impl Drop for WaitSlot {
    fn drop(&mut self) {
        if self.0 {
            WAIT_THREADS.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Charging of a reservation sweep (D383): the potential charge of an indeterminate-effect obligation remains
/// charged, in number of reservations and in bytes, and is never reassigned to another shard without proof.
#[derive(Clone, Copy, Default)]
struct Held {
    count: usize,
    bytes: usize,
}

impl Held {
    fn hold(&mut self, count: usize, bytes: usize) {
        self.count = self.count.saturating_add(count);
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

fn note_sweep_error(slot: &mut Option<EngineError>, e: EngineError) {
    if slot
        .as_ref()
        .is_none_or(|prev| sweep_rank(&e) > sweep_rank(prev))
    {
        *slot = Some(e);
    }
}

/// Error returned when `e` interrupts the sweep: the highest priority one, the first at equal rank.
fn merge_terminal(first: Option<EngineError>, e: EngineError) -> EngineError {
    match first {
        Some(prev) if sweep_rank(&prev) >= sweep_rank(&e) => prev,
        _ => e,
    }
}

type Finalizer = Box<dyn FnOnce(Option<&EngineError>) + Send>;
pub(crate) type Pending = Vec<Finalizer>;

/// Maximum number of commands processed before a flush: bounds the group commit latency.
const MAX_BATCH: usize = 256;
/// Cap on busy-waiting: an aberrant configuration must not saturate a core.
/// Experimental: a connection starts its claims with the shard of its last push.
pub(crate) fn claim_affinity() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("SOLID_ENGINE_CLAIM_AFFINITY").map_or(true, |v| v != "0"))
}

pub(crate) const MAX_SPIN_US: u64 = 100;

/// Reads a spin duration (µs): invalid value → default, above the cap → cap, with a warning.
pub(crate) fn parse_spin_us(name: &str, raw: Option<&str>, default_us: u64) -> u64 {
    match raw {
        None => default_us,
        Some(s) => match s.trim().parse::<u64>() {
            Ok(v) if v <= MAX_SPIN_US => v,
            Ok(v) => {
                eprintln!("{name}={v} dépasse {MAX_SPIN_US} µs : ramené à {MAX_SPIN_US}");
                MAX_SPIN_US
            }
            Err(_) => {
                eprintln!("{name}={s:?} invalide : valeur par défaut {default_us} µs");
                default_us
            }
        },
    }
}

fn env_spin_us(name: &str) -> u64 {
    parse_spin_us(name, std::env::var(name).ok().as_deref(), 0)
}

/// Busy-wait duration of a shard before sleeping (read only once).
fn shard_spin_us() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        parse_spin_us(
            "SOLID_ENGINE_SPIN_SHARD_US",
            std::env::var("SOLID_ENGINE_SPIN_SHARD_US").ok().as_deref(),
            MAX_SPIN_US,
        )
    })
}

/// Same for a connection's reply writer.
/// Experimental: maximum wait (µs) for an additional frame before writing to the network.
pub(crate) fn writer_linger_us() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| env_spin_us("SOLID_ENGINE_WRITER_LINGER_US"))
}

pub(crate) fn writer_spin_us() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| env_spin_us("SOLID_ENGINE_SPIN_WRITER_US"))
}

static SPIN_ATTEMPTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SPIN_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SPIN_SKIPPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// (spin attempts, spins that found work, spins avoided by the adaptive gate).
pub fn spin_stats() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        SPIN_ATTEMPTS.load(Relaxed),
        SPIN_HITS.load(Relaxed),
        SPIN_SKIPPED.load(Relaxed),
    )
}

/// Maximum backoff exponent (0 = fixed spin, 2 = up to 3 skipped waits, 6 = 63).
fn spin_backoff_cap() -> u32 {
    static V: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *V.get_or_init(|| match std::env::var("SOLID_ENGINE_SPIN_BACKOFF") {
        Ok(s) => s
            .trim()
            .parse::<u32>()
            .map(|v| v.min(6))
            .unwrap_or_else(|_| {
                eprintln!("SOLID_ENGINE_SPIN_BACKOFF={s:?} invalide : valeur par défaut 2");
                2
            }),
        Err(_) => 2,
    })
}

/// Adaptive spin: after a failure (the message did not arrive during the spin), the following
/// spins are skipped with a capped exponential backoff; a success rearms the spin.
#[derive(Default)]
pub(crate) struct SpinGate {
    skip: u32,
    misses: u32,
}

impl SpinGate {
    /// Spin budget (µs) for the next wait; 0 = sleep directly.
    pub(crate) fn budget(&mut self, base_us: u64) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        if base_us == 0 {
            0
        } else if self.skip > 0 {
            self.skip -= 1;
            SPIN_SKIPPED.fetch_add(1, Relaxed);
            0
        } else {
            SPIN_ATTEMPTS.fetch_add(1, Relaxed);
            base_us
        }
    }

    pub(crate) fn record(&mut self, hit: bool) {
        if hit {
            SPIN_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.misses = 0;
            self.skip = 0;
        } else {
            self.misses = (self.misses + 1).min(spin_backoff_cap());
            self.skip = (1 << self.misses) - 1;
        }
    }
}

fn defer<T: Send + 'static>(pending: &mut Pending, tx: Reply<T>, result: Result<T>) {
    #[cfg(feature = "spsc-test-hooks")]
    let tag = spsc_hooks::current();
    pending.push(Box::new(move |failure| {
        #[cfg(feature = "spsc-test-hooks")]
        if failure.is_none() {
            spsc_hooks::record(spsc_hooks::STAGE_AUTH, 0, tag.0, tag.1);
        }
        let _ = tx.send(match failure {
            Some(e) => Err(e.clone()),
            None => result,
        });
    }));
}

/// Answers a read at once, from the memory. The writer is looked at again: it may have failed since the start of the turn.
fn reply_read<T>(tx: Reply<T>, durable: &Option<Durable>, result: impl FnOnce() -> Result<T>) {
    let _ = tx.send(match writer_failure(durable) {
        Some(e) => Err(e),
        None => result(),
    });
}

/// C-2.3: exclusive responsibility (not cloneable) for the callbacks of a `Commit` batch, from creation to finalization.
/// Destroyed without `finish`, it calls NO callback back (Drop under unwind): it transfers the batch, in a single
/// `push` under a short lock, to `Orphans`, drained by the writer's finalizer outside unwind and outside any lock.
#[derive(Default)]
pub(crate) struct Orphans(Mutex<Vec<(Pending, bool)>>);

impl Orphans {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<(Pending, bool)>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Takes all transferred responsibilities. No closing: a later transfer stays in the queue
    /// until the next drain (writer finalizer, then `WalWriter::finish` after `join`, outside unwind).
    fn take_all(&self) -> Vec<(Pending, bool)> {
        std::mem::take(&mut *self.lock())
    }
    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().len()
    }
}

impl Drop for Orphans {
    /// Oracle: a responsibility still present when the queue is destroyed no longer has an owner (never expected).
    fn drop(&mut self) {
        let n: usize = self.lock().iter().map(|(p, _)| p.len()).sum();
        if n > 0 {
            ORPHANS_LOST.fetch_add(n as u64, Ordering::SeqCst);
        }
    }
}

pub(crate) struct Responsible {
    items: Pending,
    durable: bool,
    orphans: Arc<Orphans>,
    #[cfg(feature = "wal-perf-stats")]
    t_new: Instant,
}

thread_local! {
    /// True during `Responsible::drop`: a callback executed here is a violation (`CALLBACK_FROM_DROP` oracle).
    static IN_RESPONSIBLE_DROP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Responsible {
    fn new(items: Pending, orphans: Arc<Orphans>) -> Self {
        Self {
            items,
            durable: false,
            orphans,
            #[cfg(feature = "wal-perf-stats")]
            t_new: Instant::now(),
        }
    }
    /// To be called only after a successful sync covering the batch (durability proof acquired).
    fn mark_durable(&mut self) {
        self.durable = true;
    }
    fn finish(mut self) -> (Pending, bool) {
        (std::mem::take(&mut self.items), self.durable)
    }
}

impl Drop for Responsible {
    /// Pure transfer: a `push` under a short lock to `Orphans`. No callback, ever (neither under unwind nor outside unwind).
    fn drop(&mut self) {
        if !self.items.is_empty() {
            let items = std::mem::take(&mut self.items);
            IN_RESPONSIBLE_DROP.with(|f| f.set(true));
            self.orphans.lock().push((items, self.durable));
            IN_RESPONSIBLE_DROP.with(|f| f.set(false));
        }
    }
}

/// Oracles AN-C-WD-01: must stay at zero.
pub static CALLBACK_FROM_DROP: AtomicU64 = AtomicU64::new(0);
pub static CALLBACK_WHILE_PANICKING: AtomicU64 = AtomicU64::new(0);
pub static ORPHANS_LOST: AtomicU64 = AtomicU64::new(0);

pub static WRITER_CALLBACK_PANICS: AtomicU64 = AtomicU64::new(0);
pub static WRITER_ORPHANS_FINALIZED: AtomicU64 = AtomicU64::new(0);
/// Callbacks finalized by `WalWriter::finish` after `join` (late transfers), outside unwind and outside `Drop`.
pub static WRITER_LATE_ORPHANS: AtomicU64 = AtomicU64::new(0);

/// Calls a callback while isolating its panic: the remaining callbacks of the batch are never lost.
fn call_isolated(p: Finalizer, f: Option<&EngineError>) {
    if IN_RESPONSIBLE_DROP.with(|c| c.get()) {
        CALLBACK_FROM_DROP.fetch_add(1, Ordering::SeqCst);
    }
    if std::thread::panicking() {
        CALLBACK_WHILE_PANICKING.fetch_add(1, Ordering::SeqCst);
    }
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || p(f))) {
        WRITER_CALLBACK_PANICS.fetch_add(1, Ordering::Relaxed);
        // The Drop of the payload may itself panic: it must not escape (remaining callbacks of the batch).
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
    }
}

/// Releases the callbacks of a batch (in order), each isolated. No lock is held during the calls.
fn finalize_batch(batch: Vec<Responsible>, failure: Option<&EngineError>) {
    for r in batch {
        let (items, _) = r.finish();
        for p in items {
            call_isolated(p, failure);
        }
    }
}

enum WalMsg {
    Append(LogBatch, Option<solid_engine_core::capacity::Credit>),
    /// `strict`: replies are released by the writer once the batch is durable.
    Commit(
        LogBatch,
        Responsible,
        Option<solid_engine_core::capacity::Credit>,
    ),
    /// State encoded by the shard after sending all the records that precede it: the queue being
    /// FIFO, the writer attaches it to the exact sequence of the state without the shard waiting for I/O.
    Snapshot(Vec<u8>, Option<PressureTicket>),
    /// camp35-E: end of a snapshot publication by the worker (result, state handed back to the writer).
    SnapDone(std::io::Result<()>, Vec<u8>, Option<PressureTicket>),
    /// C1b-B: explicit `sync_dir` requested under capacity pressure; the guard belongs to this message.
    DirSync(solid_engine_core::capacity::SyncGuard),
}

/// camp35-E EXPERIMENTAL (SOLID_ENGINE_SNAPSHOT_WORKER=1, disabled by default): snapshot publication
/// (tmp file, sync_all, rename, directory sync) is performed by one worker per shard; the writer keeps the WAL
/// frontier, rotation and segment cleanup, and keeps writing Appends in the meantime.
fn snapshot_worker_enabled() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("SOLID_ENGINE_SNAPSHOT_WORKER").is_ok_and(|v| v == "1"))
}

struct SnapWork {
    job: solid_engine_storage::SnapshotJob,
    state: Vec<u8>,
    done: std::sync::mpsc::SyncSender<WalMsg>,
    ticket: Option<PressureTicket>,
}

/// Sole right to finalize a snapshot cycle under pressure. Neither `Clone` nor `Copy`: it is moved (shard, message,
/// writer, worker job) and can only be finalized by its holder. `finish`/`cancel` consume it; a remaining `Drop`
/// signals an abnormal destruction (panic, closed channel): the failure is published (`terminal`) before the token
/// is released. The holder is always the last actor able to act on the files of this cycle; a frozen I/O
/// therefore keeps the token. Atomics only: no lock, no secondary panic during an unwind.
///
/// Semantics (required start state: `InFlight` cycle with identifier `id`; otherwise the call has no effect, idempotent):
/// - `finish(true)`  : `InFlight→Cooldown`, `p_completed += 1`, global token released; never `terminal`.
/// - `finish(false)` : same with `p_failed += 1`; does NOT make the shard terminal (the holder does so via `fail`).
/// - `cancel()`      : `finish(false)` for a benign abandonment with no disk effect; publishes nothing on the storage state
///   of the shard (`failed`/`terminal` remain the holder's): it therefore cannot mask a storage failure.
/// - `drop`          : `mark_terminal` THEN `finish(false)` (lesson C1-2: otherwise another shard could acquire the token
///   and pick this dead shard as donor). `mark_terminal` only abandons a `Wanted` cycle: never an `InFlight` one.
struct PressureTicket {
    id: Option<u64>,
    pressure: Arc<solid_engine_core::capacity::ShardPressure>,
    ctl: Arc<solid_engine_core::capacity::CapacityController>,
}

impl PressureTicket {
    fn new(
        pressure: &Arc<solid_engine_core::capacity::ShardPressure>,
        ctl: &Arc<solid_engine_core::capacity::CapacityController>,
        id: u64,
    ) -> Self {
        Self {
            id: Some(id),
            pressure: pressure.clone(),
            ctl: ctl.clone(),
        }
    }

    fn finish(mut self, ok: bool) {
        if let Some(id) = self.id.take() {
            self.pressure.finish(&self.ctl, id, ok);
        }
    }

    /// Benign abandonment of a cycle for which no disk operation has started (no `terminal`).
    fn cancel(self) {
        self.finish(false);
    }
}

impl Drop for PressureTicket {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.pressure.mark_terminal(&self.ctl);
            self.pressure.finish(&self.ctl, id, false);
        }
    }
}

/// Releases the counters of a completed, abandoned or failed snapshot (same effects as the synchronous path).
fn snapshot_release(shard_id: usize, state: Vec<u8>, flag: Option<&std::sync::atomic::AtomicBool>) {
    SNAP_LIVE_CAP.fetch_sub(state.capacity(), std::sync::atomic::Ordering::Relaxed);
    drop(state);
    SNAPSHOTS_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    SNAP_DONE_BY_SHARD[shard_id].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    snapshot_gate_release();
    if let Some(f) = flag {
        f.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Tests: snapshots sent to the writer and not finished (all shards), and observed maximum.
#[doc(hidden)]
pub static SNAPSHOTS_IN_FLIGHT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
#[doc(hidden)]
/// Memory diagnostic (camp33): encoded bytes / capacities of the snapshot buffers, in flight and at maximum.
pub static SNAP_LEN_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_CAP_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_LIVE_CAP: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_LIVE_CAP_MAX: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_COPY_LIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_TOTAL_LIVE_MAX: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_LEN_SUM: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAPSHOTS_IN_FLIGHT_MAX: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Experimental global limit (`SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT`, 0 = unlimited, default) on simultaneous
/// snapshots (encoding, writer queue and write) for shards going through the writer.
/// A shard that gets no slot postpones its snapshot to the next batch, never waiting.
fn snapshot_gate_limit() -> usize {
    static L: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *L.get_or_init(|| {
        std::env::var("SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    })
}
pub static SNAP_GATE_ACTIVE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_GATE_DEFERRED: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_BACKLOG_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static SNAP_ENCODING_MAX: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_ENCODING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Per-shard counters, allocated on demand for the real number of shards (no fixed limit) and grouped by
/// producer to avoid false sharing: the shard thread writes `prod`, the WAL writer writes `cons`.
#[derive(Default)]
#[repr(align(64))]
struct ProdCtr {
    lag_sent: std::sync::atomic::AtomicU64,
    bytes_sent: std::sync::atomic::AtomicU64,
}
#[derive(Default)]
#[repr(align(64))]
struct ConsCtr {
    lag_written: std::sync::atomic::AtomicU64,
    lag_synced: std::sync::atomic::AtomicU64,
    lag_snap: std::sync::atomic::AtomicU64,
    bytes_written: std::sync::atomic::AtomicU64,
}
#[derive(Default)]
#[repr(align(64))]
struct SnapCtr {
    deferred: std::sync::atomic::AtomicUsize,
    backlog_now: std::sync::atomic::AtomicU64,
    done: std::sync::atomic::AtomicUsize,
}
#[derive(Default)]
struct ShardCtr {
    prod: ProdCtr,
    cons: ConsCtr,
    snap: SnapCtr,
}
static SHARD_CTR: solid_engine_core::PerShard<ShardCtr> = solid_engine_core::PerShard::new();
/// Largest number of shards whose WAL writer has started in this process (bounds of diagnostic displays).
static WAL_SHARDS_SEEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Per-shard indexed view of a `ShardCtr` field: `LAG_SENT[shard]` stays valid for any `shard < 65 536`.
macro_rules! shard_field {
    ($name:ident, $ty:ident, $t:ty, $($f:ident).+) => {
        pub struct $ty;
        pub const $name: $ty = $ty;
        impl std::ops::Index<usize> for $ty {
            type Output = $t;
            #[inline]
            fn index(&self, shard: usize) -> &$t {
                &SHARD_CTR.get(shard)$(.$f)+
            }
        }
    };
}
shard_field!(
    SNAP_DEFERRED_BY_SHARD,
    SnapDeferredByShard,
    std::sync::atomic::AtomicUsize,
    snap.deferred
);
shard_field!(
    SNAP_BACKLOG_NOW,
    SnapBacklogNow,
    std::sync::atomic::AtomicU64,
    snap.backlog_now
);
shard_field!(
    SNAP_DONE_BY_SHARD,
    SnapDoneByShard,
    std::sync::atomic::AtomicUsize,
    snap.done
);
shard_field!(
    LAG_SENT,
    LagSent,
    std::sync::atomic::AtomicU64,
    prod.lag_sent
);
shard_field!(
    BYTES_SENT,
    BytesSent,
    std::sync::atomic::AtomicU64,
    prod.bytes_sent
);
shard_field!(
    LAG_WRITTEN,
    LagWritten,
    std::sync::atomic::AtomicU64,
    cons.lag_written
);
shard_field!(
    LAG_SYNCED,
    LagSynced,
    std::sync::atomic::AtomicU64,
    cons.lag_synced
);
shard_field!(
    LAG_SNAP,
    LagSnap,
    std::sync::atomic::AtomicU64,
    cons.lag_snap
);
shard_field!(
    BYTES_WRITTEN,
    BytesWritten,
    std::sync::atomic::AtomicU64,
    cons.bytes_written
);

fn snapshot_gate_acquire() -> bool {
    use std::sync::atomic::Ordering::SeqCst;
    let limit = snapshot_gate_limit();
    SNAP_GATE_ACTIVE
        .try_update(SeqCst, SeqCst, |n| (n < limit).then_some(n + 1))
        .is_ok()
}
fn snapshot_gate_release() {
    if snapshot_gate_limit() > 0 {
        SNAP_GATE_ACTIVE.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// `balanced` and `strict` modes: a single thread owns the WAL (encoding, writing, fsync).
/// In `balanced` the shard replies without waiting for the disk; in `strict` the replies are
/// handed to the writer, which releases them after an fsync common to all pending submissions.
/// The shard never waits for the disk, and concurrent writing and fsync no longer slow it down.
/// An I/O error is published in `error` and puts the shard in failure.
// EXPERIMENTAL (camp28): per-shard writer lag, read at 10 Hz if SOLID_ENGINE_WAL_LAG is defined.
/// Default per-shard cap on WAL bytes sent to the writer and not yet written (0 = unlimited).
pub const DEFAULT_MAX_PENDING_WAL_BYTES: u64 = 67_108_864;

/// WAL bytes sent to the shard's writer and not yet written (does not decrease if the write fails).
pub fn pending_wal_bytes(shard: usize) -> u64 {
    let l = std::sync::atomic::Ordering::Relaxed;
    SHARD_CTR.peek(shard).map_or(0, |c| {
        c.prod
            .bytes_sent
            .load(l)
            .saturating_sub(c.cons.bytes_written.load(l))
    })
}
/// Observed maximum of (bytes sent not written + batch being sent) and maximum batch size.
pub static BYTES_PEND_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static BYTES_BATCH_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static BP_WAIT_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Writer diagnostics (camp35, feature `wal-diagnostics`). Without the feature, the functions below are inline
/// no-ops: the writer path carries neither counters, nor log, nor sampling thread.
#[cfg(feature = "wal-diagnostics")]
mod diag {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    use std::time::Instant;

    /// Snapshot counters [requested, merged, started, succeeded, failed], all shards.
    pub static SNAP_CNT: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];
    pub fn snap_cnt(i: usize) {
        SNAP_CNT[i].fetch_add(1, Relaxed);
    }

    /// [appends, records, batch_max, sync_n, sync_ns, sync_max_ns, idle_ns, wakes, append_ns, sync_timer_n].
    pub const DIAG_FIELDS: usize = 10;
    #[derive(Default)]
    pub struct DiagRow([AtomicU64; DIAG_FIELDS]);
    static DIAG_ROWS: solid_engine_core::PerShard<DiagRow> = solid_engine_core::PerShard::new();
    /// `Diag[shard]`: the shard's writer fields, allocated on demand (no fixed shard limit).
    pub struct Diag;
    impl std::ops::Index<usize> for Diag {
        type Output = [AtomicU64; DIAG_FIELDS];
        #[inline]
        fn index(&self, shard: usize) -> &Self::Output {
            &DIAG_ROWS.get(shard).0
        }
    }

    /// camp35-D: writer event log (shard, kind 0=append 1=sync 2=snapshot, start µs, duration µs).
    /// Appends < 100 µs are not logged (they are counted in the `DIAG_H` histogram).
    pub static DIAG_EV: std::sync::Mutex<Vec<(u8, u8, u64, u64)>> =
        std::sync::Mutex::new(Vec::new());
    pub static DIAG_H: [[AtomicU64; 24]; 4] = [const { [const { AtomicU64::new(0) }; 24] }; 4];

    pub fn diag_epoch() -> Instant {
        solid_engine_storage::diag_epoch()
    }
    pub fn diag_event(shard: usize, kind: usize, start: Instant) {
        let dur = start.elapsed().as_micros() as u64;
        let b = (64 - dur.max(1).leading_zeros() as usize - 1).min(23);
        DIAG_H[kind][b].fetch_add(1, Relaxed);
        if kind != 0 || dur >= 100 {
            let st = start.duration_since(diag_epoch()).as_micros() as u64;
            DIAG_EV
                .lock()
                .unwrap()
                .push((shard as u8, kind as u8, st, dur));
        }
    }
    pub fn diag_on() -> bool {
        solid_engine_storage::DIAG_ON.load(Relaxed)
    }
    pub fn diag_add(shard: usize, field: usize, v: u64) {
        Diag[shard][field].fetch_add(v, Relaxed);
    }
    pub fn diag_max(shard: usize, field: usize, v: u64) {
        Diag[shard][field].fetch_max(v, Relaxed);
    }
}

#[cfg(not(feature = "wal-diagnostics"))]
mod diag {
    use std::time::Instant;

    #[inline(always)]
    pub fn snap_cnt(_i: usize) {}
    #[inline(always)]
    pub fn diag_event(_shard: usize, _kind: usize, _start: Instant) {}
    #[inline(always)]
    pub fn diag_on() -> bool {
        false
    }
    #[inline(always)]
    pub fn diag_add(_shard: usize, _field: usize, _v: u64) {}
    #[inline(always)]
    pub fn diag_max(_shard: usize, _field: usize, _v: u64) {}
}
use diag::{diag_add, diag_event, diag_max, diag_on, snap_cnt};
#[cfg(feature = "wal-diagnostics")]
use diag::{diag_epoch, Diag, DIAG_EV, DIAG_H, SNAP_CNT};

fn start_lag_printer(shards: usize) {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if std::env::var("SOLID_ENGINE_WAL_LAG").is_err() {
            return;
        }
        #[cfg(feature = "wal-diagnostics")]
        {
            solid_engine_storage::DIAG_ON.store(true, std::sync::atomic::Ordering::Relaxed);
            diag_epoch();
            start_diag_sampler(shards);
        }
        std::thread::spawn(move || {
            let t0 = Instant::now();
            loop {
                std::thread::sleep(Duration::from_millis(100));
                let l = std::sync::atomic::Ordering::Relaxed;
                let shards = shards.max(WAL_SHARDS_SEEN.load(l));
                #[cfg(feature = "wal-diagnostics")]
                let snapc = format!(
                    " snapc={}",
                    SNAP_CNT
                        .iter()
                        .map(|c| c.load(l).to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                );
                #[cfg(not(feature = "wal-diagnostics"))]
                let snapc = String::new();
                let mut line = format!(
                    "wal_lag t={} bp={} pbmax={} bbmax={} bw={}{snapc}",
                    t0.elapsed().as_millis(),
                    BP_WAIT_US.load(l),
                    BYTES_PEND_MAX.load(l),
                    BYTES_BATCH_MAX.load(l),
                    (0..shards).map(|i| BYTES_WRITTEN[i].load(l)).sum::<u64>()
                );
                for i in 0..shards {
                    let l = std::sync::atomic::Ordering::Relaxed;
                    line += &format!(
                        " {i}:{},{},{},{}",
                        LAG_SENT[i].load(l),
                        LAG_WRITTEN[i].load(l),
                        LAG_SYNCED[i].load(l),
                        LAG_SNAP[i].load(l)
                    );
                }
                line += " pwb=";
                line += &(0..shards)
                    .map(|i| pending_wal_bytes(i).to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                eprintln!("{line}");
                #[cfg(feature = "wal-diagnostics")]
                print_diag_counters(shards, t0);
            }
        });
    });
}

#[cfg(feature = "wal-diagnostics")]
fn start_diag_sampler(shards: usize) {
    // Lag sampled at 1 kHz: "wal_pend t_us shard:unwritten,unsynced ..." (written 10 times per second).
    std::thread::spawn(move || {
        let mut buf = String::new();
        let mut last = Instant::now();
        loop {
            std::thread::sleep(Duration::from_millis(1));
            let l = std::sync::atomic::Ordering::Relaxed;
            buf += &format!("wal_pend {}", diag_epoch().elapsed().as_micros());
            for i in 0..shards.min(2) {
                let (sent, w, sy) = (
                    LAG_SENT[i].load(l),
                    LAG_WRITTEN[i].load(l),
                    LAG_SYNCED[i].load(l),
                );
                buf += &format!(" {},{}", sent.saturating_sub(w), w.saturating_sub(sy));
            }
            buf.push('\n');
            if last.elapsed() >= Duration::from_millis(100) {
                last = Instant::now();
                let ev: Vec<_> = std::mem::take(&mut *DIAG_EV.lock().unwrap());
                for (sh, k, st, d) in ev {
                    buf += &format!("wal_ev {sh} {k} {st} {d}\n");
                }
                let sn: Vec<_> =
                    std::mem::take(&mut *solid_engine_storage::DIAG_SNAP.lock().unwrap());
                for (sh, st, p) in sn {
                    buf += &format!(
                        "wal_snap {sh} {st} {}\n",
                        p.iter()
                            .map(|x| x.to_string())
                            .collect::<Vec<_>>()
                            .join(" ")
                    );
                }
                let h: Vec<String> = (0..4)
                    .map(|k| {
                        DIAG_H[k]
                            .iter()
                            .map(|x| x.load(l).to_string())
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .collect();
                buf += &format!("wal_hist {}\n", h.join(" "));
                eprint!("{buf}");
                buf.clear();
            }
        }
    });
}

#[cfg(feature = "wal-diagnostics")]
fn print_diag_counters(shards: usize, t0: Instant) {
    let l = std::sync::atomic::Ordering::Relaxed;
    let mut d = format!("wal_diag t={}", t0.elapsed().as_millis());
    for i in 0..shards {
        let row = &Diag[i];
        let v: Vec<u64> = row.iter().map(|x| x.load(l)).collect();
        if v.iter().all(|x| *x == 0) {
            continue;
        }
        d += &format!(
            " {i}:{},{},{},{},{},{},{},{},{},{},{},{}",
            v[0],
            v[1],
            v[2],
            v[3],
            v[4],
            v[5],
            v[6],
            v[7],
            v[8],
            v[9],
            solid_engine_storage::diag_encode_ns(i),
            solid_engine_storage::diag_write_ns(i)
        );
    }
    eprintln!("{d}");
}

/// D1643: bounded local counters of the WAL path (no allocation per event, no dynamic global registry).
/// Shard side: per-shard atomics; writer side: thread-local state, published (single write, stack buffer) to
/// `SOLID_ENGINE_WAL_STATS_FILE.<shard>` every 8 groups and before going to sleep (at most 7 unpublished groups at shutdown).
#[cfg(feature = "wal-perf-stats")]
pub(crate) mod wps {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    pub struct ShardSide {
        pub commits: AtomicU64,
        pub records: AtomicU64,
        pub claims: AtomicU64,
        pub appends: AtomicU64,
        pub send_ns: AtomicU64,
        pub send_max_ns: AtomicU64,
        pub cap_wait_ns: AtomicU64,
    }
    impl ShardSide {
        const fn new() -> Self {
            Self {
                commits: AtomicU64::new(0),
                records: AtomicU64::new(0),
                claims: AtomicU64::new(0),
                appends: AtomicU64::new(0),
                send_ns: AtomicU64::new(0),
                send_max_ns: AtomicU64::new(0),
                cap_wait_ns: AtomicU64::new(0),
            }
        }
    }
    pub static SHARDS: [ShardSide; 64] = [const { ShardSide::new() }; 64];
    #[inline]
    pub fn side(shard: usize) -> &'static ShardSide {
        &SHARDS[shard.min(63)]
    }
    pub fn add(a: &AtomicU64, v: u64) {
        a.fetch_add(v, Relaxed);
    }
    pub fn max(a: &AtomicU64, v: u64) {
        a.fetch_max(v, Relaxed);
    }

    #[derive(Default)]
    pub struct Writer {
        pub groups: u64,
        pub commits: u64,
        pub records: u64,
        pub claims: u64,
        pub appends: u64,
        pub carry_breaks: u64,
        pub cap_breaks: u64,
        pub sync_ok: u64,
        pub sync_err: u64,
        pub sync_ns: u64,
        pub sync_max_ns: u64,
        pub append_ns: u64,
        pub qwait_ns: u64,
        pub qwait_max_ns: u64,
        pub a2d_ns: u64,
        pub a2d_max_ns: u64,
        pub d2a_ns: u64,
        pub d2a_max_ns: u64,
        pub resp: u64,
        pub resp_max: u64,
        pub depth_sum: u64,
        pub depth_max: u64,
        pub idle_ns: u64,
        pub hist: [u64; 8],
        pub recv_commits: u64,
        pub since_dump: u64,
    }
    impl Writer {
        pub fn bucket(n: usize) -> usize {
            match n {
                0 | 1 => 0,
                2 => 1,
                3..=4 => 2,
                5..=8 => 3,
                9..=16 => 4,
                17..=32 => 5,
                33..=128 => 6,
                _ => 7,
            }
        }
        /// Publishes the state: stack buffer, a single `write_at` (the file is rewritten, bounded).
        pub fn dump(&self, shard: usize, f: &std::fs::File) {
            use std::io::Write;
            use std::os::unix::fs::FileExt;
            let s = side(shard);
            let mut buf = [0u8; 1536];
            let mut c = std::io::Cursor::new(&mut buf[..]);
            let l = |a: &AtomicU64| a.load(Relaxed);
            let _ = writeln!(
                c,
                "WALSTAT shard={shard} groups={} commits={} records={} claims={} appends={} carry_breaks={} cap_breaks={} sync_ok={} sync_err={} sync_ns={} sync_max_ns={} append_ns={} qwait_ns={} qwait_max_ns={} a2d_ns={} a2d_max_ns={} d2a_ns={} d2a_max_ns={} resp={} resp_max={} depth_sum={} depth_max={} idle_ns={} hist={},{},{},{},{},{},{},{} sh_commits={} sh_records={} sh_claims={} sh_appends={} sh_send_ns={} sh_send_max_ns={} sh_cap_wait_ns={}",
                self.groups, self.commits, self.records, self.claims, self.appends, self.carry_breaks, self.cap_breaks, self.sync_ok, self.sync_err,
                self.sync_ns, self.sync_max_ns, self.append_ns, self.qwait_ns, self.qwait_max_ns, self.a2d_ns, self.a2d_max_ns, self.d2a_ns,
                self.d2a_max_ns, self.resp, self.resp_max, self.depth_sum, self.depth_max, self.idle_ns, self.hist[0], self.hist[1], self.hist[2],
                self.hist[3], self.hist[4], self.hist[5], self.hist[6], self.hist[7], l(&s.commits), l(&s.records), l(&s.claims), l(&s.appends),
                l(&s.send_ns), l(&s.send_max_ns), l(&s.cap_wait_ns)
            );
            let n = c.position() as usize;
            let _ = f.write_at(&buf[..n], 0);
        }
    }
}

pub(crate) struct WalWriter {
    shard_id: usize,
    tx: Option<std::sync::mpsc::SyncSender<WalMsg>>,
    error: Arc<std::sync::Mutex<Option<String>>>,
    handle: Option<std::thread::JoinHandle<()>>,
    /// True from the sending of a snapshot until the end of its processing by the writer (success or failure).
    /// Only one snapshot per shard is in flight: without this, full snapshots pile up
    /// in the queue when the disk is slower than production, and memory is unbounded.
    snapshot_in_flight: Arc<std::sync::atomic::AtomicBool>,
    /// Sender handed to snapshot jobs; emptied at shutdown so that the queue can disconnect.
    done_slot: Arc<std::sync::Mutex<Option<std::sync::mpsc::SyncSender<WalMsg>>>>,
    orphans: Arc<Orphans>,
}

/// Writer channel capacity and maximum group size: constants in production; the bound harness (validation feature) may reduce them.
#[inline]
fn wal_channel_cap() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::WAL_CHANNEL_CAP_OVERRIDE.load(Ordering::SeqCst);
        if v > 0 {
            return v;
        }
    }
    65_536
}

#[inline]
fn wal_batch_cap() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::WAL_BATCH_CAP_OVERRIDE.load(Ordering::SeqCst);
        if v > 0 {
            return v;
        }
    }
    1024
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        self.done_slot.lock().unwrap().take();
    }
}

impl WalWriter {
    fn spawn(
        shard_id: usize,
        mut wal: Wal,
        sync_interval: Duration,
        mut ledger: Option<solid_engine_core::capacity::Ledger>,
        synced: Option<Arc<AtomicU64>>,
    ) -> Self {
        // Bounded queue: if the disk lags, the shard is slowed down rather than memory saturated.
        let (tx, rx) = std::sync::mpsc::sync_channel::<WalMsg>(wal_channel_cap());
        let error = Arc::new(std::sync::Mutex::new(None::<String>));
        let slot = error.clone();
        let slot_out = error.clone();
        let orphans = Arc::new(Orphans::default());
        let orphans_thread = orphans.clone();
        let in_flight = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_flag = in_flight.clone();
        let terminal_pressure = ledger
            .as_ref()
            .map(|l| (l.pressure().clone(), l.controller().clone()));
        let explicit_sync = ledger
            .as_ref()
            .is_some_and(|l| l.controller().explicit_sync_enabled());
        let done_slot = Arc::new(std::sync::Mutex::new(
            (snapshot_worker_enabled() || explicit_sync).then(|| tx.clone()),
        ));
        if let (true, Some(l)) = (explicit_sync, ledger.as_ref()) {
            // Non-blocking sender; emptied at shutdown along with `done_slot` so that the queue can disconnect.
            let slot = done_slot.clone();
            l.controller().register_sync_sender(
                shard_id as u16,
                Box::new(move |g| {
                    slot.lock()
                        .unwrap()
                        .as_ref()
                        .is_some_and(|tx| tx.try_send(WalMsg::DirSync(g)).is_ok())
                }),
            );
        }
        let done_slot_thread = done_slot.clone();
        {
            let l = std::sync::atomic::Ordering::Relaxed;
            // Creates the counters entry off the critical path and publishes the number of shards for diagnostics.
            WAL_SHARDS_SEEN.fetch_max(shard_id + 1, l);
            LAG_SENT[shard_id].store(wal.last_seq(), l);
            LAG_WRITTEN[shard_id].store(wal.last_seq(), l);
            LAG_SYNCED[shard_id].store(wal.last_seq(), l);
            start_lag_printer(16);
        }
        if let Some(synced) = &synced {
            synced.store(wal.last_seq(), Ordering::Release);
        }
        let handle = std::thread::Builder::new()
            .name(format!("solid-engine-wal-{shard_id}"))
            .spawn(move || {
              let rx = rx;
              let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let fail = |what: &str, e: std::io::Error| {
                    slot.lock().unwrap().get_or_insert(format!("{what}: {e}"));
                    // Definitive failure published immediately: the controller does not wait for the shard's next activity.
                    if let Some((p, c)) = &terminal_pressure {
                        p.mark_terminal(c);
                    }
                };
                let mut due: Option<Instant> = None;
                let mut carry: Option<WalMsg> = None;
                let worker = snapshot_worker_enabled();
                let mut work_tx: Option<std::sync::mpsc::SyncSender<SnapWork>> = None;
                // Snapshot being published, and the most recent one pending (the oldest ones are abandoned).
                let mut inflight = false;
                let mut snap_seq_inflight = 0u64;
                let mut pending_snap: Option<(Vec<u8>, u64, Option<PressureTicket>)> = None;
                // C1c: snapshot cycle under pressure handled by this writer (cycle identifier).
                let mut pressure_ticket: Option<PressureTicket> = None;
                macro_rules! pressure_done {
                    ($ok:expr) => {
                        if let Some(t) = pressure_ticket.take() {
                            t.finish($ok);
                        }
                    };
                }
                // After the snapshot's segment deletion: explicit `sync_dir` proof, then end of the cycle.
                // No credit is returned anywhere other than `ledger_step` (proof subsequent to the unlink).
                macro_rules! pressure_complete {
                    () => {
                        if pressure_ticket.is_some() {
                            if let Some(l) = ledger.as_mut() {
                                l.set_pressure_attribution(false);
                            }
                            if capacity_release_enabled() && ledger.as_ref().is_some_and(|l| l.has_pending()) {
                                match wal.sync_dir_barrier() {
                                    Ok(did_io) => {
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_done(did_io);
                                        }
                                        ledger_step(&mut ledger, &mut wal);
                                    }
                                    Err(_) => {
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_failed();
                                        }
                                    }
                                }
                            }
                            // Publishes the up-to-date `snapshot_seq` before the end of the cycle (S3 decision on fresh values).
                            ledger_step(&mut ledger, &mut wal);
                            pressure_done!(true);
                        }
                    };
                }
                macro_rules! start_snapshot {
                    ($state:expr, $upto:expr, $ticket:expr) => {{
                        let state: Vec<u8> = $state;
                        let upto: u64 = $upto;
                        // The cycle's ticket accompanies this snapshot: the writer is its holder until the transfer to the worker.
                        // Invariant: no ticket is held yet; otherwise its destruction is abnormal (terminal, token kept until `Drop`).
                        let stale = pressure_ticket.take();
                        debug_assert!(stale.is_none(), "ticket de pression déjà détenu au début d'un snapshot");
                        drop(stale);
                        pressure_ticket = $ticket;
                        let td = diag_on().then(Instant::now);
                        if wal_observer::on() {
                            wal_observer::snapshot_start(shard_id as u16, state.len());
                        }
                        #[cfg(feature = "snapshot-fault-injection")]
                        let begun = if fault::SNAPSHOT_BEGIN_FAIL.swap(false, std::sync::atomic::Ordering::SeqCst) {
                            Err(std::io::Error::other("injected snapshot_begin failure"))
                        } else {
                            wal.snapshot_begin(upto)
                        };
                        #[cfg(not(feature = "snapshot-fault-injection"))]
                        let begun = wal.snapshot_begin(upto);
                        match begun {
                            Ok(None) => {
                                pressure_done!(false);
                                snapshot_release(shard_id, state, Some(&writer_flag))
                            }
                            Ok(Some(job)) => {
                                snap_cnt(2);
                                due = None;
                                let done = done_slot_thread.lock().unwrap().clone();
                                match done {
                                    Some(done) => {
                                        let wtx = work_tx.get_or_insert_with(|| {
                                            let (wtx, wrx) = std::sync::mpsc::sync_channel::<SnapWork>(1);
                                            let _ = std::thread::Builder::new()
                                                .name(format!("solid-engine-snap-{shard_id}"))
                                                .spawn(move || {
                                                    for w in wrx {
                                                        let t = Instant::now();
                                                        // A panic is converted into `Err`: the writer always receives `SnapDone`.
                                                        let mut panicked = false;
                                                        let r = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                                            #[cfg(feature = "snapshot-fault-injection")]
                                                            if fault::WORKER_PANIC_IN_PUBLISH.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                                                panic!("injected snapshot worker panic");
                                                            }
                                                            let r = w.job.publish(&w.state);
                                                            #[cfg(feature = "snapshot-fault-injection")]
                                                            if fault::WORKER_PANIC_AFTER_PUBLISH.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                                                panic!("injected snapshot worker panic after publish");
                                                            }
                                                            r
                                                        })) {
                                                            Ok(r) => r,
                                                            Err(_) => {
                                                                panicked = true;
                                                                Err(std::io::Error::other("snapshot worker panicked"))
                                                            }
                                                        };
                                                        if diag_on() {
                                                            diag_event(shard_id, 3, t);
                                                        }
                                                        let _ = w.done.send(WalMsg::SnapDone(r, w.state, w.ticket));
                                                        // No more jobs after a panic: any later send fails (L2 path).
                                                        if panicked {
                                                            break;
                                                        }
                                                    }
                                                });
                                            wtx
                                        });
                                        snap_seq_inflight = job.seq;
                                        let work = SnapWork { job, state, done, ticket: pressure_ticket.take() };
                                        #[cfg(feature = "snapshot-fault-injection")]
                                        let sent = if fault::WORKER_SEND_FAIL.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                            Err(std::sync::mpsc::SendError(work))
                                        } else {
                                            wtx.send(work)
                                        };
                                        #[cfg(not(feature = "snapshot-fault-injection"))]
                                        let sent = wtx.send(work);
                                        match sent {
                                            Ok(()) => {
                                                #[cfg(feature = "snapshot-fault-injection")]
                                                if fault::WRITER_PANIC_AFTER_WORKER_SEND.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                                    let ms = fault::WRITER_PANIC_AFTER_WORKER_SEND_DELAY_MS.load(std::sync::atomic::Ordering::SeqCst);
                                                    if ms > 0 {
                                                        std::thread::sleep(Duration::from_millis(ms));
                                                    }
                                                    panic!("injected writer panic after worker send");
                                                }
                                                inflight = true
                                            }
                                            Err(e) => {
                                                // The job was not delivered: no durable effect, the cycle is finalized here.
                                                let SnapWork { state, ticket, .. } = e.0;
                                                fail("WAL snapshot failed", std::io::Error::other("snapshot worker stopped"));
                                                if let Some(t) = ticket {
                                                    t.finish(false);
                                                }
                                                snapshot_release(shard_id, state, Some(&writer_flag));
                                            }
                                        }
                                    }
                                    // Only at shutdown (`done_slot` emptied): the job is abandoned without having started.
                                    None => {
                                        pressure_done!(false);
                                        snapshot_release(shard_id, state, Some(&writer_flag))
                                    }
                                }
                            }
                            Err(e) => {
                                // `snapshot_begin` created no job: nothing is active for this cycle.
                                fail("WAL snapshot failed", e);
                                pressure_done!(false);
                                snapshot_release(shard_id, state, Some(&writer_flag));
                            }
                        }
                        if let Some(td) = td {
                            diag_event(shard_id, 2, td);
                        }
                    }};
                }
                let mut tally =
                    crate::stats::Tally::default().with_cpu_role(crate::stats::C::CpuWalNs);
                #[cfg(feature = "wal-perf-stats")]
                let mut wps = wps::Writer::default();
                #[cfg(feature = "wal-perf-stats")]
                let wps_file = std::env::var("SOLID_ENGINE_WAL_STATS_FILE").ok().and_then(|f| {
                    std::fs::OpenOptions::new().create(true).write(true).truncate(true).open(format!("{f}.{shard_id}")).ok()
                });
                #[cfg(feature = "wal-perf-stats")]
                let mut wps_last = Instant::now();
                loop {
                    let carry_none = carry.is_none();
                    let idle_from = (carry_none && diag_on()).then(Instant::now);
                    #[cfg(feature = "wal-perf-stats")]
                    let wps_t0 = Instant::now();
                    #[cfg(feature = "wal-perf-stats")]
                    if carry_none && wps.since_dump > 0 && wps_last.elapsed() > Duration::from_millis(2) {
                        if let Some(f) = &wps_file {
                            wps.dump(shard_id, f);
                        }
                        wps.since_dump = 0;
                        wps_last = Instant::now();
                    }
                    let msg = match carry.take() {
                        Some(m) => Ok(m),
                        None => match due {
                            Some(t) => rx.recv_timeout(t.saturating_duration_since(Instant::now())),
                            None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
                        },
                    };
                    #[cfg(feature = "wal-perf-stats")]
                    if carry_none {
                        wps.idle_ns += wps_t0.elapsed().as_nanos() as u64;
                    }
                    if let Some(t) = idle_from {
                        let ns = t.elapsed().as_nanos() as u64;
                        diag_add(shard_id, 6, ns);
                        if ns > 50_000 {
                            diag_add(shard_id, 7, 1);
                        }
                    }
                    // Only Append and Commit go through before_send: other messages must not decrement.
                    if let (true, Ok(WalMsg::Append(r, _) | WalMsg::Commit(r, _, _))) = (carry_none && wal_trace::on(), &msg) {
                        wal_trace::received(r.len());
                    }
                    if msg.is_ok() {
                        tally.add(crate::stats::C::WalMsgs, 1);
                        tally.tick();
                    }
                    #[cfg(feature = "snapshot-fault-injection")]
                    if matches!(&msg, Ok(WalMsg::Append(..) | WalMsg::Commit(..)))
                        && fault::PANIC_AT_APPEND
                            .compare_exchange(shard_id, usize::MAX, std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst)
                            .is_ok()
                    {
                        panic!("injected writer panic (shard {shard_id})");
                    }
                    match msg {
                        Ok(WalMsg::Append(records, credit)) => {
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                wps.appends += 1;
                            }
                            if slot.lock().unwrap().is_none() {
                                let t0 = wal_trace::on().then(Instant::now);
                                let td = diag_on().then(Instant::now);
                                let rot0 = wal.rotations().append;
                                let r = wal.append_batch(&records);
                                if let Some(td) = td {
                                    diag_add(shard_id, 0, 1);
                                    diag_add(shard_id, 1, records.len() as u64);
                                    diag_max(shard_id, 2, records.len() as u64);
                                    diag_add(shard_id, 8, td.elapsed().as_nanos() as u64);
                                    diag_event(shard_id, 0, td);
                                }
                                if let Some(t0) = t0 {
                                    wal_trace::appended(t0.elapsed());
                                }
                                match r {
                                    Ok(()) => {
                                        if wal_observer::on() {
                                            wal_observer::append_ok(shard_id as u16);
                                        }
                                        // Physical cost of this append established: the only margin-release boundary.
                                        ledger_step(&mut ledger, &mut wal);
                                        if let Some(c) = credit {
                                            let rotated = wal.rotations().append > rot0;
                                            let conf = c.confirm(rotated);
                                            if let Some(l) = ledger.as_mut() {
                                                l.on_confirmed(wal.active_segment_first_seq(), conf);
                                            }
                                        }
                                        BYTES_WRITTEN[shard_id].fetch_add(
                                            records.wire_len(),
                                            std::sync::atomic::Ordering::Relaxed,
                                        );
                                        LAG_WRITTEN[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                        due = due.or(Some(Instant::now() + sync_interval))
                                    }
                                    Err(e) => {
                                        if wal_observer::on() {
                                            wal_observer::append_err(shard_id as u16);
                                        }
                                        fail("WAL write failed", e)
                                    }
                                }
                            } else if wal_observer::on() {
                                wal_observer::skipped(shard_id as u16);
                            }
                        }
                        Ok(WalMsg::Commit(records, pending, credit)) => {
                            #[cfg(feature = "wal-perf-stats")]
                            let wps_g0 = Instant::now();
                            #[cfg(feature = "wal-perf-stats")]
                            let mut wps_rec = records.len() as u64;
                            #[cfg(feature = "wal-perf-stats")]
                            let mut wps_clm = records.records().iter().filter(|r| matches!(r, solid_engine_core::record::Record::Claim { .. })).count() as u64;
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                wps.recv_commits += 1;
                                let depth = wps::side(shard_id).commits.load(Ordering::Relaxed).saturating_sub(wps.recv_commits - 1);
                                wps.depth_sum += depth;
                                wps.depth_max = wps.depth_max.max(depth);
                                let q = wps_g0.saturating_duration_since(pending.t_new).as_nanos() as u64;
                                wps.qwait_ns += q;
                                wps.qwait_max_ns = wps.qwait_max_ns.max(q);
                            }
                            let mut batch: Vec<Responsible> = vec![pending];
                            // Credits awaiting fsync: confirmed only if append and sync succeeded.
                            let mut staged: Vec<(solid_engine_core::capacity::Credit, bool, u64)> = Vec::new();
                            // `immediate`: record coming from an absorbed `Append`; its credit is confirmed as soon as it is written
                            // (Balanced Append contract unchanged), not at the group's durable proof.
                            let mut write = |records: LogBatch,
                                             credit: Option<solid_engine_core::capacity::Credit>,
                                             immediate: bool| {
                                if slot.lock().unwrap().is_none() && !records.is_empty() {
                                    let rot0 = wal.rotations().append;
                                    if let Err(e) = wal.append_batch(&records) {
                                        if wal_observer::on() {
                                            wal_observer::append_err(shard_id as u16);
                                        }
                                        fail("WAL write failed", e);
                                    } else {
                                        if wal_observer::on() {
                                            wal_observer::append_ok(shard_id as u16);
                                        }
                                        ledger_step(&mut ledger, &mut wal);
                                        if let Some(c) = credit {
                                            let rotated = wal.rotations().append > rot0;
                                            if immediate {
                                                let conf = c.confirm(rotated);
                                                if let Some(l) = ledger.as_mut() {
                                                    l.on_confirmed(wal.active_segment_first_seq(), conf);
                                                }
                                            } else {
                                                staged.push((c, rotated, wal.active_segment_first_seq()));
                                            }
                                        }
                                        LAG_WRITTEN[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                    }
                                } else if !records.is_empty() && wal_observer::on() {
                                    wal_observer::skipped(shard_id as u16);
                                }
                            };
                            write(records, credit, false);
                            #[cfg(feature = "snapshot-fault-injection")]
                            {
                                let ms = fault::WRITER_COMMIT_DELAY_MS.swap(0, std::sync::atomic::Ordering::SeqCst);
                                if ms > 0 {
                                    std::thread::sleep(Duration::from_millis(ms));
                                }
                            }
                            // Group commit: everything already queued is absorbed before the fsync.
                            // Successive `Append`s are absorbed into the group (written in FIFO order, covered by the same sync, without
                            // responsibility); any other message (snapshot, DirSync, SnapDone) remains a barrier. The bound counts
                            // all the messages of the group.
                            let mut absorbed = 0usize;
                            while batch.len() + absorbed < wal_batch_cap() {
                                match rx.try_recv() {
                                    Ok(WalMsg::Commit(r, p, c)) => {
                                        if wal_trace::on() {
                                            wal_trace::received(r.len());
                                        }
                                        #[cfg(feature = "wal-perf-stats")]
                                        {
                                            wps_rec += r.len() as u64;
                                            wps_clm += r.records().iter().filter(|x| matches!(x, solid_engine_core::record::Record::Claim { .. })).count() as u64;
                                            wps.recv_commits += 1;
                                            let depth = wps::side(shard_id).commits.load(Ordering::Relaxed).saturating_sub(wps.recv_commits - 1);
                                            wps.depth_sum += depth;
                                            wps.depth_max = wps.depth_max.max(depth);
                                            let q = Instant::now().saturating_duration_since(p.t_new).as_nanos() as u64;
                                            wps.qwait_ns += q;
                                            wps.qwait_max_ns = wps.qwait_max_ns.max(q);
                                        }
                                        write(r, c, false);
                                        batch.push(p);
                                    }
                                    // An empty `Append` with credit is not absorbed: its confirmation remains that of the Append path.
                                    Ok(WalMsg::Append(r, c)) if !r.is_empty() || c.is_none() => {
                                        if wal_trace::on() {
                                            wal_trace::received(r.len());
                                        }
                                        if slot.lock().unwrap().is_none() {
                                            BYTES_WRITTEN[shard_id].fetch_add(
                                                r.wire_len(),
                                                std::sync::atomic::Ordering::Relaxed,
                                            );
                                        }
                                        #[cfg(feature = "wal-perf-stats")]
                                        {
                                            wps.appends += 1;
                                            wps_rec += r.len() as u64;
                                        }
                                        write(r, c, true);
                                        absorbed += 1;
                                    }
                                    Ok(other) => {
                                        // The deferred message is counted here; the loop does not count it again (carry_none).
                                        if let (true, WalMsg::Append(r, _)) = (wal_trace::on(), &other) {
                                            wal_trace::received(r.len());
                                        }
                                        carry = Some(other);
                                        #[cfg(feature = "wal-perf-stats")]
                                        {
                                            wps.carry_breaks += 1;
                                        }
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            #[cfg(feature = "snapshot-fault-injection")]
                            {
                                fault::COMMIT_SYNCS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                fault::MAX_GROUP_MSGS.fetch_max(batch.len() + absorbed, std::sync::atomic::Ordering::SeqCst);
                            }
                            if slot.lock().unwrap().is_none() {
                                let t0 = wal_trace::on().then(Instant::now);
                                let td = diag_on().then(Instant::now);
                                #[cfg(feature = "wal-perf-stats")]
                                let wps_s0 = Instant::now();
                                #[cfg(feature = "wal-perf-stats")]
                                {
                                    wps.append_ns += wps_s0.saturating_duration_since(wps_g0).as_nanos() as u64;
                                }
                                #[cfg(feature = "wal-perf-stats")]
                                let wps_res = wal.sync();
                                #[cfg(feature = "wal-perf-stats")]
                                {
                                    let ns = wps_s0.elapsed().as_nanos() as u64;
                                    wps.sync_ns += ns;
                                    wps.sync_max_ns = wps.sync_max_ns.max(ns);
                                    if wps_res.is_ok() {
                                        wps.sync_ok += 1;
                                    } else {
                                        wps.sync_err += 1;
                                    }
                                }
                                #[cfg(feature = "wal-perf-stats")]
                                let wps_sync_result = wps_res;
                                #[cfg(not(feature = "wal-perf-stats"))]
                                let wps_sync_result = wal.sync();
                                if let Err(e) = wps_sync_result {
                                    if wal_observer::on() {
                                        wal_observer::sync_err(shard_id as u16);
                                    }
                                    fail("WAL sync failed", e);
                                } else {
                                    if wal_observer::on() {
                                        wal_observer::synced(shard_id as u16);
                                    }
                                    LAG_SYNCED[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                    if let Some(synced) = &synced {
                                        synced.store(wal.last_seq(), Ordering::Release);
                                    }
                                }
                                if let Some(td) = td {
                                    let ns = td.elapsed().as_nanos() as u64;
                                    diag_add(shard_id, 3, 1);
                                    diag_add(shard_id, 4, ns);
                                    diag_max(shard_id, 5, ns);
                                    diag_event(shard_id, 1, td);
                                }
                                if let Some(t0) = t0 {
                                    wal_trace::synced(t0.elapsed(), batch.len());
                                }
                            }
                            let failure = slot
                                .lock()
                                .unwrap()
                                .clone()
                                .map(|e| io_failure("WAL failure", e));
                            // Without failure: cost confirmed. Otherwise the credits are abandoned, hence frozen (no release).
                            if failure.is_none() {
                                for (c, rotated, active) in staged.drain(..) {
                                    let conf = c.confirm(rotated);
                                    if let Some(l) = ledger.as_mut() {
                                        l.on_confirmed(active, conf);
                                    }
                                }
                            }
                            drop(staged);
                            // Durable proof acquired (successful sync, no error) before any release.
                            if failure.is_none() {
                                batch.iter_mut().for_each(Responsible::mark_durable);
                                // This sync made everything written durable: the periodic deadline no longer has a purpose.
                                due = None;
                                #[cfg(feature = "snapshot-fault-injection")]
                                if fault::WRITER_PANIC_AFTER_SYNC_OK.swap(false, Ordering::SeqCst) {
                                    panic!("injected writer panic after durable sync, before release");
                                }
                            }
                            #[cfg(feature = "wal-perf-stats")]
                            let wps_d = Instant::now();
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                let n = batch.len();
                                for p in &batch {
                                    let a = wps_d.saturating_duration_since(p.t_new).as_nanos() as u64;
                                    wps.a2d_ns += a;
                                    wps.a2d_max_ns = wps.a2d_max_ns.max(a);
                                    let r = p.items.len() as u64;
                                    wps.resp += r;
                                    wps.resp_max = wps.resp_max.max(r);
                                }
                                wps.groups += 1;
                                wps.commits += n as u64;
                                wps.records += wps_rec;
                                wps.claims += wps_clm;
                                wps.hist[wps::Writer::bucket(n)] += 1;
                                if n >= wal_batch_cap() {
                                    wps.cap_breaks += 1;
                                }
                            }
                            #[cfg(feature = "wal-perf-stats")]
                            let wps_n = batch.len() as u64;
                            finalize_batch(batch, failure.as_ref());
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                let d = wps_d.elapsed().as_nanos() as u64;
                                wps.d2a_ns += d * wps_n;
                                wps.d2a_max_ns = wps.d2a_max_ns.max(d);
                                wps.since_dump += 1;
                                if wps.since_dump >= 8 {
                                    if let Some(f) = &wps_file {
                                        wps.dump(shard_id, f);
                                    }
                                    wps.since_dump = 0;
                                    wps_last = Instant::now();
                                }
                            }
                        }
                        Ok(WalMsg::Snapshot(state, ticket)) if worker => {
                            snap_cnt(0);
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::FAIL_ON_SNAPSHOT_MSG.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                fail("WAL snapshot failed", std::io::Error::other("injected failure before snapshot"));
                            }
                            // Frontier of the received state: see "CAPTURE INVARIANT" at encoding (writer = channel order).
                            let upto = wal.last_seq();
                            if slot.lock().unwrap().is_some() {
                                // Writer already failed: nothing is started; the ticket of THIS message is cancelled, whatever
                                // the in-flight job (which owns its own ticket).
                                if let Some(t) = ticket {
                                    t.cancel();
                                }
                                snapshot_release(shard_id, state, Some(&writer_flag));
                            } else if inflight {
                                if let Some((old, _, old_ticket)) = pending_snap.replace((state, upto, ticket)) {
                                    snap_cnt(1);
                                    if let Some(t) = old_ticket {
                                        t.cancel();
                                    }
                                    snapshot_release(shard_id, old, None);
                                }
                            } else {
                                start_snapshot!(state, upto, ticket);
                            }
                        }
                        Ok(WalMsg::SnapDone(result, state, ticket)) => {
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::WRITER_PANIC_ON_SNAPDONE.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                panic!("injected writer panic on SnapDone");
                            }
                            inflight = false;
                            // The job is finished: the ticket goes back to the writer, sole holder for the rest of the cycle.
                            pressure_ticket = ticket;
                            let td = diag_on().then(Instant::now);
                            if result.is_ok() && wal_observer::on() {
                                wal_observer::snapshot_published(shard_id as u16);
                            }
                            match result {
                                Ok(()) if slot.lock().unwrap().is_none() => {
                                    // A proof obtained by this `publish` (or a rotation) may cover the previous unlinks.
                                    ledger_step(&mut ledger, &mut wal);
                                    if pressure_ticket.is_some() {
                                        if let Some(l) = ledger.as_mut() {
                                            l.set_pressure_attribution(true);
                                        }
                                    }
                                    match wal.snapshot_finish(snap_seq_inflight) {
                                    Ok(()) => {
                                        ledger_step(&mut ledger, &mut wal);
                                        pressure_complete!();
                                        if wal_observer::on() {
                                            wal_observer::snapshot_finished(shard_id as u16, None);
                                        }
                                        snap_cnt(3);
                                        LAG_SNAP[shard_id].store(snap_seq_inflight, std::sync::atomic::Ordering::Relaxed)
                                    }
                                    Err(e) => {
                                        snap_cnt(4);
                                        if let Some(l) = ledger.as_mut() {
                                            l.set_pressure_attribution(false);
                                        }
                                        pressure_done!(false);
                                        fail("WAL snapshot failed", e)
                                    }
                                    }
                                }
                                Ok(()) => pressure_done!(false),
                                Err(e) => {
                                    snap_cnt(4);
                                    pressure_done!(false);
                                    fail("WAL snapshot failed", e)
                                }
                            }
                            if let Some(td) = td {
                                diag_event(shard_id, 2, td);
                            }
                            snapshot_release(shard_id, state, Some(&writer_flag));
                            if let Some((next, next_upto, next_ticket)) = pending_snap.take() {
                                if slot.lock().unwrap().is_none() {
                                    start_snapshot!(next, next_upto, next_ticket);
                                } else {
                                    if let Some(t) = next_ticket {
                                        t.cancel();
                                    }
                                    snapshot_release(shard_id, next, Some(&writer_flag));
                                }
                            }
                        }
                        Ok(WalMsg::DirSync(g)) => {
                            // Abandonment without I/O if the writer has failed: the guard falls back to Idle, no credit returned.
                            if slot.lock().unwrap().is_some() {
                                drop(g);
                            } else if !capacity_release_enabled() || !ledger.as_ref().is_some_and(|l| l.has_pending()) {
                                if let Some(l) = ledger.as_ref() {
                                    l.note_explicit_skipped();
                                }
                                g.finish(false);
                            } else {
                                match wal.sync_dir_barrier() {
                                    Ok(did_io) => {
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_done(did_io);
                                        }
                                        ledger_step(&mut ledger, &mut wal);
                                        g.finish(false);
                                    }
                                    Err(_) => {
                                        // No proof, no release; abstention (no fail-stop) and back-off.
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_failed();
                                        }
                                        g.finish(true);
                                    }
                                }
                            }
                        }
                        Ok(WalMsg::Snapshot(state, ticket)) => {
                            snap_cnt(0);
                            pressure_ticket = ticket;
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::WRITER_PANIC_ON_SNAPSHOT_MSG.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                panic!("injected writer panic holding the pressure ticket");
                            }
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::FAIL_ON_SNAPSHOT_MSG.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                fail("WAL snapshot failed", std::io::Error::other("injected failure before snapshot"));
                            }
                            if slot.lock().unwrap().is_some() {
                                // Writer already failed: no snapshot started, the cycle is finalized here.
                                pressure_done!(false);
                            }
                            if slot.lock().unwrap().is_none() {
                                snap_cnt(2);
                                let t0 = wal_trace::on().then(Instant::now);
                                let td = diag_on().then(Instant::now);
                                // `Wal::snapshot` no longer performs a full copy of the state.
                                let copy = 0usize;
                                {
                                    use std::sync::atomic::Ordering::Relaxed;
                                    let c = SNAP_COPY_LIVE.fetch_add(copy, Relaxed) + copy;
                                    SNAP_TOTAL_LIVE_MAX.fetch_max(c + SNAP_LIVE_CAP.load(Relaxed), Relaxed);
                                }
                                if wal_observer::on() {
                                    wal_observer::snapshot_start(shard_id as u16, state.len());
                                }
                                let inline_before = wal_observer::on().then(|| wal_observer::dir_files(shard_id as u16));
                                if pressure_ticket.is_some() {
                                    if let Some(l) = ledger.as_mut() {
                                        l.set_pressure_attribution(true);
                                    }
                                }
                                let snap_result = wal.snapshot(&state);
                                if let (Ok(()), Some(b)) = (&snap_result, inline_before) {
                                    wal_observer::snapshot_finished(shard_id as u16, Some(b));
                                }
                                SNAP_COPY_LIVE.fetch_sub(copy, std::sync::atomic::Ordering::Relaxed);
                                match snap_result {
                                    Ok(()) => {
                                        ledger_step(&mut ledger, &mut wal);
                                        pressure_complete!();
                                        snap_cnt(3);
                                        due = None;
                                        LAG_SNAP[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                    }
                                    Err(e) => {
                                        snap_cnt(4);
                                        if let Some(l) = ledger.as_mut() {
                                            l.set_pressure_attribution(false);
                                        }
                                        pressure_done!(false);
                                        fail("WAL snapshot failed", e)
                                    }
                                }
                                if let Some(td) = td {
                                    diag_event(shard_id, 2, td);
                                }
                                if let Some(t0) = t0 {
                                    wal_trace::snapshot_io(t0.elapsed());
                                }
                            }
                            // Released on all paths; a write error remains published by `fail`.
                            SNAP_LIVE_CAP.fetch_sub(state.capacity(), std::sync::atomic::Ordering::Relaxed);
                            drop(state);
                            SNAPSHOTS_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                            SNAP_DONE_BY_SHARD[shard_id].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            snapshot_gate_release();
                            writer_flag.store(false, std::sync::atomic::Ordering::Release);
                        }
                        Err(RecvTimeoutError::Timeout) => {
                            due = None;
                            let t0 = wal_trace::on().then(Instant::now);
                            let td = diag_on().then(Instant::now);
                            if let Err(e) = wal.sync() {
                                if wal_observer::on() {
                                    wal_observer::sync_err(shard_id as u16);
                                }
                                fail("WAL sync failed", e);
                            } else {
                                if wal_observer::on() {
                                    wal_observer::synced(shard_id as u16);
                                }
                                LAG_SYNCED[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                            }
                            if let Some(td) = td {
                                let ns = td.elapsed().as_nanos() as u64;
                                diag_add(shard_id, 3, 1);
                                diag_add(shard_id, 4, ns);
                                diag_max(shard_id, 5, ns);
                                diag_add(shard_id, 9, 1);
                                diag_event(shard_id, 1, td);
                            }
                            if let Some(t0) = t0 {
                                wal_trace::synced(t0.elapsed(), 0);
                            }
                        }
                        Err(RecvTimeoutError::Disconnected) => {
                            if let Some((p, _, t)) = pending_snap.take() {
                                if let Some(t) = t {
                                    t.cancel();
                                }
                                snapshot_release(shard_id, p, Some(&writer_flag));
                            }
                            if let Err(e) = wal.sync() {
                                fail("WAL sync failed", e);
                            }
                            return;
                        }
                    }
                }
              }));
              // Finalizer (outside unwind, outside lock): any responsibility still held is transferred here.
              let died = run.is_err();
              if died {
                  slot_out.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get_or_insert("WAL writer: thread died (panic)".to_string());
                  if let Some((p, c)) = &terminal_pressure {
                      let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| p.mark_terminal(c)));
                  }
              }
              let mut owed: Vec<(Pending, bool)> = Vec::new();
              while let Ok(m) = rx.try_recv() {
                  if let WalMsg::Commit(_, r, _) = m {
                      owed.push(r.finish());
                  }
              }
              // Queue closing: a concurrent send ends up either here (message destroyed -> Orphans), or as `SendError`.
              // A later transfer (shard) stays in `Orphans` until `WalWriter::finish`.
              drop(rx);
              owed.append(&mut orphans_thread.take_all());
              let unknown = io_failure("WAL writer", "died or stopped; outcome unknown (shard effect may exist, durability not proven)");
              for (items, durable) in owed {
                  for p in items {
                      WRITER_ORPHANS_FINALIZED.fetch_add(1, Ordering::Relaxed);
                      call_isolated(p, if durable { None } else { Some(&unknown) });
                  }
              }
              #[cfg(feature = "snapshot-fault-injection")]
              fault::WRITER_FINALIZED.fetch_add(1, Ordering::SeqCst);
            })
            .expect("spawn WAL writer");
        Self {
            tx: Some(tx),
            orphans,
            error,
            handle: Some(handle),
            snapshot_in_flight: in_flight,
            shard_id,
            done_slot,
        }
    }

    /// EXPERIMENTAL (camp29): bounds the number of records sent but not yet written per shard
    /// (SOLID_ENGINE_WAL_MAX_PENDING_RECORDS, 0 = unlimited). The writer never depends on the shard: no deadlock.
    /// The threshold may be exceeded by at most one batch.
    /// Waits until the writer's lag falls back under the caps (records and/or bytes). Soft cap:
    /// the following batch is sent as soon as the lag is under the cap, so the lag may exceed
    /// the cap by at most one batch. A batch larger than the cap goes through when the lag is zero.
    fn wait_for_capacity(&self) {
        static MAX: std::sync::OnceLock<(u64, u64)> = std::sync::OnceLock::new();
        let (max_rec, max_bytes) = *MAX.get_or_init(|| {
            let get = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u64>().ok());
            (
                get("SOLID_ENGINE_WAL_MAX_PENDING_RECORDS").unwrap_or(0),
                get("SOLID_MAX_PENDING_WAL_BYTES")
                    .or_else(|| get("SOLID_ENGINE_WAL_MAX_PENDING_BYTES"))
                    .unwrap_or(DEFAULT_MAX_PENDING_WAL_BYTES),
            )
        });
        if max_rec == 0 && max_bytes == 0 {
            return;
        }
        let l = std::sync::atomic::Ordering::Relaxed;
        let over = || {
            (max_rec > 0
                && LAG_SENT[self.shard_id]
                    .load(l)
                    .saturating_sub(LAG_WRITTEN[self.shard_id].load(l))
                    > max_rec)
                || (max_bytes > 0
                    && BYTES_SENT[self.shard_id]
                        .load(l)
                        .saturating_sub(BYTES_WRITTEN[self.shard_id].load(l))
                        > max_bytes)
        };
        if !over() {
            return;
        }
        let t0 = Instant::now();
        while over() {
            // A failed writer no longer writes: let it through so that the error is published.
            if self.take_error().is_some() || self.handle.as_ref().is_none_or(|h| h.is_finished()) {
                break;
            }
            std::thread::sleep(Duration::from_micros(20));
        }
        BP_WAIT_US.fetch_add(t0.elapsed().as_micros() as u64, l);
    }

    fn take_error(&self) -> Option<String> {
        self.error.lock().unwrap().clone()
    }

    /// Clean shutdown: closes the queue, the thread syncs then terminates. Returns the failure of the writer, if any.
    fn finish(mut self) -> Option<String> {
        self.tx = None;
        self.done_slot.lock().unwrap().take();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        // The writer is joined and the shard no longer emits: no producer left. Final drain outside unwind, outside lock.
        let late = self.orphans.take_all();
        if !late.is_empty() {
            let unknown = io_failure(
                "WAL writer",
                "died or stopped; outcome unknown (shard effect may exist, durability not proven)",
            );
            for (items, durable) in late {
                for p in items {
                    WRITER_LATE_ORPHANS.fetch_add(1, Ordering::Relaxed);
                    call_isolated(p, if durable { None } else { Some(&unknown) });
                }
            }
        }
        self.take_error()
    }
}

pub(crate) struct Durable {
    /// WAL operated directly by the shard (`strict` mode).
    wal: Option<Wal>,
    /// WAL operated by a dedicated thread (`balanced` mode).
    writer: Option<WalWriter>,
    mode: Durability,
    since_snapshot: u64,
    single_flight: bool,
}

/// Startup failure after creation of the shard threads: shutdown requested then join, so that the storage authority
/// (held by each thread) is only released once no thread liable to write is active.
/// Qualification only (feature `spawn-fault-injection`, absent from ordinary builds): makes the creation of the
/// thread of shard `id` fail during startup. `usize::MAX` = no injection.
#[cfg(feature = "spawn-fault-injection")]
static SPAWN_FAIL_AT: AtomicUsize = AtomicUsize::new(usize::MAX);
#[cfg(feature = "spawn-fault-injection")]
#[doc(hidden)]
pub fn set_spawn_fail_at(id: Option<usize>) {
    SPAWN_FAIL_AT.store(id.unwrap_or(usize::MAX), Ordering::SeqCst);
}
#[cfg(feature = "spawn-fault-injection")]
fn spawn_fault_hit(id: usize) -> bool {
    SPAWN_FAIL_AT.load(Ordering::SeqCst) == id
}

fn abort_start(
    senders: &[ShardTx],
    notifier: &Notifier,
    threads: Vec<std::thread::JoinHandle<()>>,
) {
    for s in senders {
        let _ = s.try_send(Cmd::Shutdown);
    }
    notifier.notify();
    for t in threads {
        let _ = t.join();
    }
}

/// What the shards need from the data directory, once it is open.
#[derive(Clone)]
struct OpenedDir {
    authority: Arc<solid_engine_core::incarnation::DirAuthority>,
    validator: ExactValidator,
    /// `Some` if the directory is activated.
    routes: Option<Arc<routes::Routes>>,
    /// `Some` if the directory has the marker of the sources.
    served: Option<Arc<outbox::Served>>,
}

/// These modes give a push another way to its shard, or its bytes to a shared account: neither the transfer of a partition nor the admission of a
/// held job covers them. They are refused as soon as the directory is activated, and not later when a partition must move.
fn refuse_modes(spsc: bool, capacity: bool, why: &str) -> std::result::Result<(), String> {
    let modes = [
        (spsc, "SOLID_ENGINE_SPSC"),
        (direct_enabled(), "SOLID_ENGINE_REACTOR_DIRECT"),
        (capacity, "SOLID_ENGINE_WAL_CAPACITY_BYTES"),
    ];
    match modes.iter().find(|(on, _)| *on) {
        None => Ok(()),
        Some((_, name)) => Err(format!("{name} is refused: {why}")),
    }
}

fn open_shard(
    id: usize,
    cfg: &Arc<Config>,
    capacity: Option<Arc<CapacityController>>,
    opened: Option<OpenedDir>,
) -> std::result::Result<(Shard, Option<Durable>), String> {
    let storage = &cfg.storage;
    if storage.durability == Durability::Memory {
        // AD-5 (Memory): startup identity drawn only once per shard; failure = shard closed.
        let (grant, base) = solid_engine_core::incarnation::IncarnationGrant::memory(id as u16)
            .map_err(|e| {
                format!("shard {id}: tirage de l'identité de démarrage impossible : {e}")
            })?;
        let mut shard = Shard::new(id as u16, cfg.clone());
        shard
            .establish_incarnation(grant)
            .map_err(|e| format!("shard {id}: incarnation non établie ({e:?})"))?;
        shard.seed_reservation_counter(base);
        return Ok((shard, None));
    }
    let dir = Path::new(storage.data_dir.as_deref().unwrap()).join(format!("shard-{id}"));
    let started = Instant::now();
    let Some(opened) = opened else {
        return Err(format!(
            "shard {id}: autorité d'exclusivité du stockage absente (établissement durable refusé)"
        ));
    };
    let served = opened.served.as_deref();
    let (mut shard, mut wal) = solid_engine_storage::recover_shard_with_sources(
        &opened.authority,
        opened.routes.as_deref(),
        served.map(|s| &s.sources),
        &dir,
        id as u16,
        cfg.clone(),
        opened.validator.clone(),
    )
    .map_err(|e| format!("shard {id}: {e}"))?;
    let mut ledger = None;
    if let Some(c) = capacity {
        // Bytes already present after recovery, counted before any admission; never truncated. The registry starts from the
        // same measurements: each initial segment is credited with its length (already in `used`).
        let facts = wal
            .segment_facts()
            .map_err(|e| format!("shard {id}: {e}"))?;
        let present: u64 = facts.iter().map(|f| f.len).sum();
        c.add_initial(present);
        let mut l = solid_engine_core::capacity::Ledger::new(c.clone(), id as u16, wal.gen());
        for f in &facts {
            l.on_open_segment(f.first_seq, f.ident, f.len);
        }
        wal.enable_segment_events();
        ledger = Some(l);
        // An inactive donor after restart must announce its `reclaimable`: the writer otherwise only publishes at a batch.
        ledger_step(&mut ledger, &mut wal);
        shard.set_capacity(Some(c));
    }
    wal_observer::init_from_env();
    if wal_observer::on() {
        wal_observer::rebase(id as u16, &dir);
    }
    eprintln!(
        "shard {id} recovered in {:?} (last sequence {}, replayed {})",
        started.elapsed(),
        wal.last_seq(),
        wal.records_since_snapshot()
    );
    if opened.routes.is_some() {
        let now = now_ms();
        let old = shard.unpartitioned(now);
        if old.jobs + old.traces > 0 {
            eprintln!(
                "shard {id}: {} job(s) and {} trace(s) older than the activation, for {} s at least",
                old.jobs,
                old.traces,
                old.until.saturating_sub(now) / 1000
            );
        }
    }
    let since_snapshot = wal.records_since_snapshot();
    let mode = storage.durability;
    let (wal, writer) = if mode != Durability::Memory {
        (
            None,
            Some(WalWriter::spawn(
                id,
                wal,
                Duration::from_millis(storage.sync_interval_ms),
                ledger,
                served.map(|s| s.synced[id].clone()),
            )),
        )
    } else {
        (Some(wal), None)
    };
    Ok((
        shard,
        Some(Durable {
            wal,
            writer,
            mode,
            since_snapshot,
            single_flight: std::env::var("SOLID_ENGINE_SNAPSHOT_SINGLE_FLIGHT")
                .map_or(storage.snapshot_single_flight, |v| v == "1"),
        }),
    ))
}

/// C1b-A: release is experimental and disabled by default (`SOLID_ENGINE_WAL_CAPACITY_RELEASE=1`, in addition to
/// `SOLID_ENGINE_WAL_CAPACITY_BYTES`). Without it, the registry is kept up to date but never releases anything.
fn capacity_release_enabled() -> bool {
    std::env::var("SOLID_ENGINE_WAL_CAPACITY_RELEASE").is_ok_and(|v| v == "1")
}

/// Writer thread only: applies the WAL's segment events to the registry, then releases the credits of the
/// segments whose unlink is covered by a subsequent `sync_dir` proof. Never called after a failure.
fn ledger_step(ledger: &mut Option<solid_engine_core::capacity::Ledger>, wal: &mut Wal) {
    use solid_engine_storage::SegEvent;
    let Some(l) = ledger.as_mut() else { return };
    let mut changed = false;
    for ev in wal.drain_segment_events() {
        changed = true;
        match ev {
            SegEvent::Created { first_seq, ident } => l.on_created(first_seq, ident),
            SegEvent::Unlinked {
                first_seq,
                stamp,
                ident,
                len,
            } => l.on_unlinked(first_seq, stamp, ident, len),
        }
    }
    if l.has_pending() && capacity_release_enabled() {
        let tokens = l.release_due(&wal.sync_proof());
        l.apply(tokens);
        changed = true;
    }
    if l.controller().pressure_enabled() {
        l.publish_pressure(
            wal.last_seq(),
            wal.durable_snapshot_seq(),
            wal.reclaim_bound(),
            wal.reclaim_bound_two_steps(),
            changed,
        );
    }
}

pub(crate) fn close_durable(d: Durable) -> Option<String> {
    let synced = d.wal.map_or(Ok(()), |mut wal| wal.sync());
    let written = d.writer.and_then(WalWriter::finish);
    written.or_else(|| synced.err().map(|e| format!("WAL sync failed: {e}")))
}

/// Keeps the failure of a journal for the end of the shutdown (`Engine::failed_journals`).
fn note_failed_journal(failed: &Mutex<Vec<String>>, shard: usize, failure: Option<String>) {
    let failure = failure.map(|e| format!("shard {shard}: {e}"));
    failed.lock().unwrap().extend(failure);
}

/// Recovery of a shard owned by a reactor dead by panic, called by the reactor boundary AFTER the unwind, outside Drop
/// and outside any lock. `pending`: callbacks held by the shard (uncertain effect, never presumed unexecuted). `drain_recovery`: `Reply`s
/// destroyed by the unwind (`apply` batch, partially consumed elements). Then writer shutdown (`finish`): no business
/// resumption, no sync added to the WAL.
#[cfg(target_os = "linux")]
pub(crate) fn recover_failed_reactor_shard(
    pending: Pending,
    durable: Option<Durable>,
) -> Option<WalWriter> {
    let unknown = io_failure(
        "shard",
        "reactor panicked; outcome unknown (shard effect may exist, durability not proven)",
    );
    for p in pending {
        call_isolated(p, Some(&unknown));
    }
    drain_recovery(&unknown);
    durable.and_then(|d| d.writer)
}

/// Second step: writer shutdown and join, AFTER `abandon_mailbox` (the join may last as long as a snapshot worker;
/// it must delay neither the refusal of queued commands nor the removal of the dead donor). Drains `Orphans`.
#[cfg(target_os = "linux")]
pub(crate) fn finish_failed_reactor_writer(writer: Option<WalWriter>) -> Option<String> {
    let failure = writer.and_then(WalWriter::finish);
    SHARD_PANICS.fetch_add(1, Ordering::SeqCst);
    SHARD_RECOVERED.fetch_add(1, Ordering::SeqCst);
    failure
}

/// Arms / disarms the recovery bin of the calling thread (reactor). Disarming empties the bin first.
#[cfg(target_os = "linux")]
pub(crate) fn arm_thread_recovery() {
    arm_recovery();
}

#[cfg(target_os = "linux")]
pub(crate) fn disarm_thread_recovery(why: &str) {
    disarm_recovery(&io_failure("shard", why));
}

fn io_failure(what: &str, e: impl std::fmt::Display) -> EngineError {
    EngineError::new(ErrorCode::Internal, format!("{what}: {e}"))
}

/// Failure of the writer of the shard. The writer records its error before it answers: a request sent by a client that knows the failure finds
/// it here.
fn writer_failure(durable: &Option<Durable>) -> Option<EngineError> {
    let writer = durable.as_ref().and_then(|d| d.writer.as_ref());
    writer
        .and_then(WalWriter::take_error)
        .map(|e| io_failure("WAL failure", e))
}

/// Puts the shard in failure as soon as its writer has failed. To be called before the commands of a turn, so that nothing more is executed.
pub(crate) fn note_writer_failure(durable: &Option<Durable>, failed: &mut Option<EngineError>) {
    if failed.is_none() {
        *failed = writer_failure(durable);
    }
}

/// Shard wakeup period while waiting for a fresh record of an R_2 plan.
const PRESSURE_WAIT_POLL: Duration = Duration::from_millis(20);

/// Writes the batch's records, syncs according to the mode, then releases the replies.
/// An I/O error puts the shard in failure: no further success is confirmed.
pub(crate) fn flush(
    shard: &mut Shard,
    durable: &mut Option<Durable>,
    failed: &mut Option<EngineError>,
    pending: &mut Pending,
    cfg: &Config,
) {
    let t_log = shard_phase::on().then(Instant::now);
    let records = shard.take_batch();
    let credit = shard.take_credit();
    let duplicate = shard.take_duplicate_answered();
    if let Some(news) = shard.take_news() {
        // Before the answers of this turn: the relay that receives one of them knows what came before it.
        let tell = move |failure: Option<&EngineError>| news.tell(failure.is_none());
        pending.insert(0, Box::new(tell));
    }
    let obs_bytes = if wal_observer::on() && durable.as_ref().is_some_and(|d| d.writer.is_some()) {
        records.wire_len()
    } else {
        0
    };
    if let Some(d) = durable.as_mut() {
        if failed.is_none() {
            let count = records.len() as u64;
            // AD-4: a reservation (Claim, ClaimBatch, ClaimDispatch) is only usable after the synchronization
            // that covers its record. The batch of a shard whose records contain a Claim is therefore committed
            // (writer group commit); other Balanced batches keep the non-waiting Append.
            let claim_durable = d.mode == Durability::Balanced
                && records
                    .records()
                    .iter()
                    .any(|r| matches!(r, solid_engine_core::record::Record::Claim { .. }));
            if let Some(w) = &d.writer {
                if let Some(e) = w.take_error() {
                    if obs_bytes > 0 {
                        wal_observer::dropped(shard.id(), obs_bytes, None);
                    }
                    *failed = Some(io_failure("WAL failure", e));
                } else if d.mode == Durability::Strict || claim_durable {
                    // `duplicate: true` confirms a push of an earlier turn: it leaves behind the records already sent to the writer, without
                    // any system call if they are all durable.
                    if count > 0 || duplicate {
                        #[cfg(feature = "wal-perf-stats")]
                        let wps_c0 = Instant::now();
                        if claim_durable {
                            w.wait_for_capacity();
                        }
                        #[cfg(feature = "wal-perf-stats")]
                        {
                            let s = wps::side(w.shard_id);
                            wps::add(&s.cap_wait_ns, wps_c0.elapsed().as_nanos() as u64);
                            wps::add(&s.records, count);
                            wps::add(
                                &s.claims,
                                records
                                    .records()
                                    .iter()
                                    .filter(|r| {
                                        matches!(r, solid_engine_core::record::Record::Claim { .. })
                                    })
                                    .count() as u64,
                            );
                            wps::add(&s.commits, 1);
                        }
                        #[cfg(feature = "wal-perf-stats")]
                        let wps_s0 = Instant::now();
                        // Replies leave with the records: the writer releases them after the fsync.
                        let t0 = wal_trace::on().then(Instant::now);
                        if t0.is_some() {
                            wal_trace::before_send();
                        }
                        LAG_SENT[w.shard_id].fetch_add(count, std::sync::atomic::Ordering::Relaxed);
                        let sid =
                            (obs_bytes > 0).then(|| wal_observer::seal(shard.id(), obs_bytes));
                        #[cfg(feature = "snapshot-fault-injection")]
                        if fault::KILL_WRITER_BEFORE_SEND.swap(false, Ordering::SeqCst) {
                            let before = fault::WRITER_FINALIZED.load(Ordering::SeqCst);
                            fault::PANIC_AT_APPEND.store(w.shard_id, Ordering::SeqCst);
                            if let Some(tx) = &w.tx {
                                let _ = tx.send(WalMsg::Append(LogBatch::default(), None));
                            }
                            let t = Instant::now();
                            while fault::WRITER_FINALIZED.load(Ordering::SeqCst) == before
                                && t.elapsed() < Duration::from_secs(10)
                            {
                                std::thread::sleep(Duration::from_millis(1));
                            }
                        }
                        // `SendError` returns the message: the batch's responsibility goes back to the shard (never seen by the writer).
                        // E: the guard is created in the send expression, with no intermediate code; before that, the callbacks stay in `pending`.
                        // `tx` is only `None` in `WalWriter::finish(self)` (precondition D4: unreachable here); otherwise `pending` is kept.
                        let orphans = w.orphans.clone();
                        let sent = match &w.tx {
                            None => false,
                            Some(tx) => match tx.send(WalMsg::Commit(
                                records,
                                Responsible::new(std::mem::take(pending), orphans),
                                credit,
                            )) {
                                Ok(()) => true,
                                Err(std::sync::mpsc::SendError(WalMsg::Commit(_, r, _))) => {
                                    pending.extend(r.finish().0);
                                    #[cfg(feature = "snapshot-fault-injection")]
                                    fault::SEND_ERROR_RECOVERED.fetch_add(1, Ordering::SeqCst);
                                    false
                                }
                                Err(_) => false,
                            },
                        };
                        if !sent && obs_bytes > 0 {
                            wal_observer::dropped(shard.id(), obs_bytes, sid);
                        }
                        #[cfg(feature = "wal-perf-stats")]
                        {
                            let s = wps::side(w.shard_id);
                            let ns = wps_s0.elapsed().as_nanos() as u64;
                            wps::add(&s.send_ns, ns);
                            wps::max(&s.send_max_ns, ns);
                        }
                        if let Some(t0) = t0 {
                            wal_trace::sent(t0.elapsed());
                        }
                        if !sent {
                            *failed = Some(io_failure(
                                "WAL writer",
                                "stopped before receipt; not durable, outcome unknown",
                            ));
                        }
                        #[cfg(feature = "snapshot-fault-injection")]
                        if fault::SHARD_PANIC_AFTER_FLUSH.swap(false, Ordering::SeqCst) {
                            panic!("AN-C-WD-01: shard panic after send");
                        }
                    }
                } else if count > 0 {
                    let t0 = wal_trace::on().then(Instant::now);
                    if t0.is_some() {
                        wal_trace::before_send();
                    }
                    w.wait_for_capacity();
                    let l = std::sync::atomic::Ordering::Relaxed;
                    let bytes = records.wire_len();
                    let sent_b = BYTES_SENT[w.shard_id].fetch_add(bytes, l) + bytes;
                    BYTES_PEND_MAX
                        .fetch_max(sent_b.saturating_sub(BYTES_WRITTEN[w.shard_id].load(l)), l);
                    BYTES_BATCH_MAX.fetch_max(bytes, l);
                    LAG_SENT[w.shard_id].fetch_add(count, l);
                    let sid = (obs_bytes > 0).then(|| wal_observer::seal(shard.id(), obs_bytes));
                    let sent =
                        w.tx.as_ref()
                            .is_some_and(|tx| tx.send(WalMsg::Append(records, credit)).is_ok());
                    if !sent && obs_bytes > 0 {
                        wal_observer::dropped(shard.id(), obs_bytes, sid);
                    }
                    if let Some(t0) = t0 {
                        wal_trace::sent(t0.elapsed());
                    }
                    if !sent {
                        *failed = Some(io_failure("WAL writer", "stopped"));
                    }
                }
            } else if let Some(wal) = d.wal.as_mut() {
                if count > 0 {
                    let rot0 = wal.rotations().append;
                    let mut r = wal.append_batch(&records);
                    let rotated = wal.rotations().append > rot0;
                    if (d.mode == Durability::Strict || claim_durable) && r.is_ok() {
                        r = wal.sync();
                    }
                    match r {
                        Ok(()) => {
                            if let Some(c) = credit {
                                c.confirm(rotated);
                            }
                        }
                        Err(e) => *failed = Some(io_failure("WAL write failed", e)),
                    }
                }
            }
            d.since_snapshot += count;
        } else if obs_bytes > 0 {
            wal_observer::dropped(shard.id(), obs_bytes, None);
        }
        let every = std::env::var("SOLID_ENGINE_SNAPSHOT_EVERY")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(cfg.storage.snapshot_every_records);
        // `since_snapshot` keeps growing while a snapshot is in flight: a single new snapshot
        // follows its end, then the counter restarts from zero.
        let busy = d.single_flight
            && d.writer.as_ref().is_some_and(|w| {
                w.snapshot_in_flight
                    .load(std::sync::atomic::Ordering::Acquire)
            });
        // C1c: a capacity refusal requested a snapshot; executed here even without a new record, and only if no
        // snapshot is in flight (the cycle then follows exactly this one).
        let pressure_due = failed.is_none()
            && shard
                .pressure()
                .is_some_and(|(c, p)| p.wanted_valid(c) || p.s3_ready())
            && d.writer.as_ref().is_some_and(|w| {
                !w.snapshot_in_flight
                    .load(std::sync::atomic::Ordering::Acquire)
            });
        let due_now =
            (failed.is_none() && every > 0 && d.since_snapshot >= every && !busy) || pressure_due;
        SNAP_BACKLOG_NOW[shard.id() as usize]
            .store(d.since_snapshot, std::sync::atomic::Ordering::Relaxed);
        if due_now {
            SNAP_BACKLOG_MAX.fetch_max(d.since_snapshot, std::sync::atomic::Ordering::Relaxed);
        }
        let gated = due_now && d.writer.is_some() && snapshot_gate_limit() > 0;
        let admitted = !gated || snapshot_gate_acquire();
        if gated && !admitted {
            SNAP_GATE_DEFERRED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            SNAP_DEFERRED_BY_SHARD[shard.id() as usize]
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let pressure_cycle = if pressure_due && admitted {
            shard.pressure().and_then(|(c, p)| {
                if p.wanted() {
                    p.begin(c)
                } else {
                    p.begin_s3(c)
                }
            })
        } else {
            None
        };
        // The ticket is born with the cycle: a shard panic before the send destroys it (no disk effect started).
        let mut ticket = pressure_cycle
            .and_then(|id| shard.pressure().map(|(c, p)| PressureTicket::new(p, c, id)));
        #[cfg(feature = "snapshot-fault-injection")]
        if ticket.is_some()
            && fault::SHARD_PANIC_AFTER_BEGIN.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            panic!("injected shard panic after begin");
        }
        // `begin` lost (concurrent abandonment of `Wanted`): no snapshot without a ticket.
        let lost_claim = pressure_due && admitted && pressure_cycle.is_none();
        if lost_claim && gated {
            snapshot_gate_release();
        }
        if due_now && admitted && !lost_claim {
            let t_snap = Instant::now();
            let enc = SNAP_ENCODING.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            SNAP_ENCODING_MAX.fetch_max(enc, std::sync::atomic::Ordering::Relaxed);
            // CAPTURE INVARIANT: `take_batch` drained all mutations into `records`, already sent to the writer
            // (same channel, same thread) before this encoding. The `Snapshot` message therefore follows exactly these records:
            // on receipt, `wal.last_seq()` is the boundary of the encoded state. Never encode outside this thread,
            // nor send the snapshot through another channel, nor encode with records not yet emitted.
            let state = shard.encode_snapshot();
            SNAP_ENCODING.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            {
                use std::sync::atomic::Ordering::Relaxed;
                SNAP_LEN_MAX.fetch_max(state.len(), Relaxed);
                SNAP_CAP_MAX.fetch_max(state.capacity(), Relaxed);
                SNAP_COUNT.fetch_add(1, Relaxed);
                if wal_trace::on() {
                    SNAP_LEN_SUM.fetch_add(state.len(), Relaxed);
                }
                let live = SNAP_LIVE_CAP.fetch_add(state.capacity(), Relaxed) + state.capacity();
                SNAP_LIVE_CAP_MAX.fetch_max(live, Relaxed);
            }
            wal_trace::snapshot_encode(t_snap.elapsed());
            let result = if let Some(w) = &d.writer {
                // The shard does not wait on I/O: a writer error surfaces through `take_error`.
                // Diagnostic: encode then discard, to isolate the cost of snapshot I/O.
                let sent = if std::env::var_os("SOLID_ENGINE_SNAPSHOT_SKIP_IO").is_some() {
                    SNAP_LIVE_CAP.fetch_sub(state.capacity(), std::sync::atomic::Ordering::Relaxed);
                    drop(state);
                    if let Some(t) = ticket.take() {
                        t.cancel();
                    }
                    if gated {
                        snapshot_gate_release();
                    }
                    Some(Ok(()))
                } else {
                    w.snapshot_in_flight
                        .store(true, std::sync::atomic::Ordering::Release);
                    let n =
                        SNAPSHOTS_IN_FLIGHT.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    SNAPSHOTS_IN_FLIGHT_MAX.fetch_max(n, std::sync::atomic::Ordering::SeqCst);
                    let mut sent = None;
                    if let Some(tx) = &w.tx {
                        sent = Some(tx.send(WalMsg::Snapshot(state, ticket.take())));
                    }
                    if !matches!(sent, Some(Ok(()))) {
                        SNAPSHOTS_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        if gated {
                            snapshot_gate_release();
                        }
                        w.snapshot_in_flight
                            .store(false, std::sync::atomic::Ordering::Release);
                    }
                    sent
                };
                match sent {
                    Some(Ok(())) => Ok(()),
                    _ => Err(std::io::Error::other("WAL writer stopped")),
                }
            } else {
                // Unreachable with a pressure cycle: `pressure_due` requires `d.writer.is_some()`.
                debug_assert!(ticket.is_none(), "ticket de pression sans writer");
                d.wal.as_mut().unwrap().snapshot(&state)
            };
            wal_trace::snapshot(t_snap.elapsed());
            match result {
                Ok(()) => d.since_snapshot = 0,
                Err(e) => {
                    // Ticket still held (writer without channel): its destruction publishes `terminal` before release.
                    drop(ticket.take());
                    if let (Some(id), Some((c, p))) = (pressure_cycle, shard.pressure()) {
                        p.finish(c, id, false);
                    }
                    *failed = Some(io_failure("snapshot failed", e));
                }
            }
        }
        if failed.is_none() {
            if let Some(e) = d.writer.as_ref().and_then(WalWriter::take_error) {
                *failed = Some(io_failure("WAL failure", e));
            }
        }
    }
    // failed(S) => terminal(S): every transition to the shard's fail-stop failure is published here, at a single point
    // (`failed` is never reset to `None`). A `Wanted` cycle is abandoned; an `InFlight` one is never touched.
    if failed.is_some() {
        if let Some(c) = shard.capacity_ctl() {
            c.mark_shard_terminal(shard.id());
        }
        shard.lose_sources();
    }
    let t_reply = shard_phase::on().then(Instant::now);
    if let Some(t) = t_log {
        shard_phase::add(shard_phase::LOG, t_reply.unwrap() - t);
    }
    for p in pending.drain(..) {
        p(failed.as_ref());
    }
    if let Some(t) = t_reply {
        shard_phase::add(shard_phase::REPLY, t.elapsed());
    }
}

/// Grouped reservation under a byte budget, identical for Legacy and Exact (the Legacy path goes through `ChannelRef::legacy`).
/// Common decision point: gate entry, reservation, exit, all in the same shard turn (D441).
fn gated_in_turn<T>(gate: &Option<Arc<CancelGate>>, f: impl FnOnce() -> Result<T>) -> Result<T> {
    match gate {
        Some(g) if !g.enter() => Err(claim_cancelled()),
        Some(g) => {
            let _out = EnterGuard(g);
            f()
        }
        None => f(),
    }
}

fn claim_many_in(
    shard: &mut Shard,
    channel: solid_engine_core::channel_ref::ChannelRef,
    lease_ms: u32,
    max: usize,
    budget: usize,
    now: u64,
) -> Result<Vec<ClaimedJob>> {
    let mut jobs = Vec::with_capacity(max.min(64));
    let mut error = None;
    let mut left = budget;
    while jobs.len() < max {
        let step =
            shard.claim_ref_budgeted(channel, lease_ms, now, left, |c, payload| ClaimedJob {
                job_id: c.job_id,
                reservation_id: c.reservation_id,
                fencing_token: c.fencing_token,
                lease_deadline: c.lease_deadline,
                attempts: c.attempts,
                payload: payload.to_vec(),
            });
        match step {
            Ok(ClaimStep::Claimed(job)) => {
                // The check already established cost <= left; the checked subtraction remains defensive.
                let cost = claimed_job_cost(job.payload.len()).unwrap_or(usize::MAX);
                left = left.saturating_sub(cost);
                jobs.push(job)
            }
            Ok(ClaimStep::Empty) => break,
            Ok(ClaimStep::OverBudget) => {
                if jobs.is_empty()
                    && budget >= shard.claim_response_max_bytes() - CLAIM_BODY_HEADER_BYTES
                {
                    note_claim_refusal();
                }
                error = Some(claim_too_large());
                break;
            }
            Err(e) => {
                error = Some(e);
                break;
            }
        }
    }
    // Jobs already reserved are returned even if the rest fails.
    match error {
        Some(e) if jobs.is_empty() => Err(e),
        _ => Ok(jobs),
    }
}

/// Applies a command to the shard; returns true for `Shutdown`.
fn apply_cmd(
    shard: &mut Shard,
    pending: &mut Pending,
    durable: &Option<Durable>,
    failed: &Option<EngineError>,
    cmd: Cmd,
    now: u64,
) -> bool {
    if let Some(e) = failed {
        return refuse_cmd(cmd, e);
    }
    match cmd {
        Cmd::Push(r, m, tx) => {
            let channel = ChannelRef::legacy(r.channel_id);
            let result = shard.push_in(m.partition, channel, r, m.auto, now);
            defer(pending, tx, result)
        }
        Cmd::PushMany(rs, tx) => {
            let results = rs
                .into_iter()
                .map(|(r, m)| {
                    let channel = ChannelRef::legacy(r.channel_id);
                    shard.push_in(m.partition, channel, r, m.auto, now)
                })
                .collect();
            defer(pending, tx, Ok(results))
        }
        Cmd::Claim {
            channel_id,
            lease_ms,
            gate,
            reply,
        } => {
            // Decision point: gate entry and reservation share the owning shard's turn.
            let result = gated_in_turn(&gate, || shard.claim(channel_id, lease_ms, now));
            defer(pending, reply, result)
        }
        Cmd::ClaimMany {
            channel_id,
            lease_ms,
            max,
            budget,
            gate,
            reply,
        } => {
            let channel = solid_engine_core::channel_ref::ChannelRef::legacy(channel_id);
            let result = gated_in_turn(&gate, || {
                claim_many_in(shard, channel, lease_ms, max, budget, now)
            });
            defer(pending, reply, result)
        }
        Cmd::ClaimManyRef {
            channel,
            lease_ms,
            max,
            budget,
            gate,
            reply,
        } => {
            let result = gated_in_turn(&gate, || {
                claim_many_in(shard, channel, lease_ms, max, budget, now)
            });
            defer(pending, reply, result)
        }
        Cmd::PushManyRef(channel, rs, tx) => {
            let results = rs
                .into_iter()
                .map(|(r, m)| shard.push_in(m.partition, channel, r, m.auto, now))
                .collect();
            defer(pending, tx, Ok(results))
        }
        Cmd::PushRef(channel, r, m, tx) => {
            let result = shard.push_in(m.partition, channel, r, m.auto, now);
            defer(pending, tx, result)
        }
        Cmd::ClaimDispatch {
            channel_id,
            lease_ms,
            max,
            budget,
            sent,
            gate,
            reply,
        } => {
            let result = gated_in_turn(&gate, || {
                let t_start = Instant::now();
                let mut spent = 0usize;
                let mut bodies = Vec::new();
                let mut body = solid_engine_protocol::DispatchBody::new();
                let mut got = 0;
                let mut error = None;
                let cap = shard.claim_response_max_bytes();
                while got < max {
                    let room = budget.saturating_sub(spent);
                    let left = cap
                        .saturating_sub(body.len())
                        .min(room.saturating_sub(body.len()));
                    match shard
                        .claim_budgeted(channel_id, lease_ms, now, left, |m, p| body.push(m, p))
                    {
                        Ok(ClaimStep::Claimed(())) => got += 1,
                        Ok(ClaimStep::Empty) => break,
                        // Round budget exhausted (P4-c): stop without error, nothing is reserved beyond it.
                        Ok(ClaimStep::OverBudget) if room < cap => {
                            if !body.is_empty() {
                                bodies.push(std::mem::take(&mut body));
                            }
                            break;
                        }
                        // The next job does not fit in the current frame: close it and retry on an empty frame.
                        Ok(ClaimStep::OverBudget) if !body.is_empty() => {
                            spent += body.len();
                            bodies.push(std::mem::take(&mut body));
                            continue;
                        }
                        Ok(ClaimStep::OverBudget) => {
                            note_claim_refusal();
                            error = Some(claim_too_large());
                            break;
                        }
                        Err(e) => {
                            error = Some(e);
                            break;
                        }
                    }
                    if body.len() >= crate::net::DISPATCH_MAX_BYTES {
                        spent += body.len();
                        bodies.push(std::mem::take(&mut body));
                    }
                }
                if !body.is_empty() {
                    bodies.push(body);
                }
                if claim_trace::on() {
                    claim_trace::record(sent, t_start, Instant::now(), got);
                }
                match error {
                    Some(e) if bodies.is_empty() => Err(e),
                    _ => Ok(bodies),
                }
            });
            defer(pending, reply, result)
        }
        Cmd::AckMany(rs, tx) => {
            let results = rs.into_iter().map(|r| shard.ack(r, now).err()).collect();
            defer(pending, tx, Ok(results))
        }
        Cmd::Ack(r, tx) => defer(pending, tx, shard.ack(r, now)),
        Cmd::Nack(r, k, tx) => defer(pending, tx, shard.nack(r, k, now)),
        Cmd::Extend(r, ms, tx) => defer(pending, tx, shard.extend_lease(r, ms, now)),
        Cmd::Cancel(id, tx) => defer(pending, tx, shard.cancel(id, now)),
        Cmd::Get(id, tx) => reply_read(tx, durable, || shard.get(id, now)),
        Cmd::Observe(id, tx) => reply_read(tx, durable, || shard.observe(id, now)),
        Cmd::ObserveRef(ch, id, tx) => reply_read(tx, durable, || shard.observe_ref(ch, id, now)),
        Cmd::CancelIfRef(obs, tx) => defer(pending, tx, shard.cancel_if_ref(&obs, now)),
        Cmd::StatsRef(ch, tx) => reply_read(tx, durable, || Ok(shard.stats_ref(Some(ch), now))),
        Cmd::CancelIf(obs, tx) => defer(pending, tx, shard.cancel_if(&obs, now)),
        Cmd::Stats(ch, tx) => reply_read(tx, durable, || Ok(shard.stats(ch, now))),
        Cmd::PressureWake(epoch) => {
            if let Some((c, p)) = shard.pressure() {
                c.on_wake_applied(p, epoch);
            }
        }
        // SPSC integration tokens: no effect on the shard. `Barrier` is handled by the shard loop before `apply_cmd`.
        Cmd::LaneWake | Cmd::Barrier { .. } => {}
        Cmd::Work(work) => work(Ok(outbox::Turn {
            shard,
            pending,
            now,
        })),
        #[cfg(feature = "snapshot-fault-injection")]
        Cmd::TestStall(gate) => gate.hold(),
        Cmd::Shutdown => return true,
    }
    false
}

/// Failed shard: each command immediately receives the error, without touching state. Returns `true` for `Shutdown`.
fn refuse_cmd(cmd: Cmd, e: &EngineError) -> bool {
    // Refusal before any mutation (sticky failed shard, refused queue): proof of non-execution, whatever
    // the shard's original error (which, in turn, qualifies the command that triggered the failure).
    fn no<T>(tx: Reply<T>, e: &EngineError) {
        let _ = tx.send(Err(e.clone().into_not_executed()));
    }
    match cmd {
        Cmd::Push(_, _, tx) => no(tx, e),
        Cmd::PushMany(_, tx) => no(tx, e),
        Cmd::Claim { reply, .. } => no(reply, e),
        Cmd::ClaimMany { reply, .. } => no(reply, e),
        Cmd::ClaimManyRef { reply, .. } => no(reply, e),
        Cmd::PushRef(_, _, _, tx) => no(tx, e),
        Cmd::PushManyRef(_, _, tx) => no(tx, e),
        Cmd::ClaimDispatch { reply, .. } => no(reply, e),
        Cmd::AckMany(_, tx) => no(tx, e),
        Cmd::Ack(_, tx) => no(tx, e),
        Cmd::Nack(_, _, tx) => no(tx, e),
        Cmd::Extend(_, _, tx) => no(tx, e),
        Cmd::Cancel(_, tx) => no(tx, e),
        Cmd::Get(_, tx) => no(tx, e),
        Cmd::Observe(_, tx) => no(tx, e),
        Cmd::ObserveRef(_, _, tx) => no(tx, e),
        Cmd::CancelIfRef(_, tx) => no(tx, e),
        Cmd::StatsRef(_, tx) => no(tx, e),
        Cmd::CancelIf(_, tx) => no(tx, e),
        Cmd::Stats(_, tx) => no(tx, e),
        Cmd::PressureWake(_) | Cmd::LaneWake | Cmd::Barrier { .. } => {}
        Cmd::Work(work) => work(Err(e.clone().into_not_executed())),
        #[cfg(feature = "snapshot-fault-injection")]
        Cmd::TestStall(gate) => gate.release(),
        Cmd::Shutdown => return true,
    }
    false
}

/// Pins the shard thread to a core if SOLID_PIN_THREADS=1 (disabled by default: containers
/// often restrict affinity). An OS refusal is only a warning.
fn pin_shard_thread(id: usize) {
    static CORES: std::sync::OnceLock<Option<Vec<core_affinity::CoreId>>> =
        std::sync::OnceLock::new();
    let cores = CORES.get_or_init(|| {
        if std::env::var("SOLID_PIN_THREADS").as_deref() != Ok("1") {
            return None;
        }
        let ids = core_affinity::get_core_ids().filter(|v| !v.is_empty());
        if ids.is_none() {
            eprintln!("warning: SOLID_PIN_THREADS=1 mais aucun cœur disponible : pas d'épinglage");
        }
        ids
    });
    let Some(cores) = cores else { return };
    let core = cores[id % cores.len()];
    if core_affinity::set_for_current(core) {
        eprintln!("pin shard {id} -> core {}", core.id);
    } else {
        eprintln!(
            "warning: affinité refusée pour shard {id} -> core {}",
            core.id
        );
    }
}

/// Shards that panicked (contained): oracle for closing admissions.
pub static SHARD_PANICS: AtomicU64 = AtomicU64::new(0);
pub static SHARD_RECOVERED: AtomicU64 = AtomicU64::new(0);

struct ShardParams {
    id: usize,
    cfg: Arc<Config>,
    rx: Receiver<Cmd>,
    lanes: Option<spsc::LaneSet>,
    notifier: Arc<Notifier>,
    ready: std::sync::mpsc::Sender<std::result::Result<(), String>>,
    capacity: Option<Arc<CapacityController>>,
    busy: Arc<AtomicU64>,
    opened: Option<OpenedDir>,
    failed_journals: Arc<Mutex<Vec<String>>>,
}

fn shard_thread(params: ShardParams) {
    let ShardParams {
        id,
        cfg,
        rx,
        mut lanes,
        notifier,
        ready,
        capacity,
        busy,
        opened,
        failed_journals,
    } = params;
    pin_shard_thread(id);
    // Held until the thread ends: the storage lock outlives the shards. The list of the migrations does not.
    let _authority = opened.as_ref().map(|o| o.authority.clone());
    let (mut shard, mut durable) = match open_shard(id, &cfg, capacity, opened) {
        Ok(v) => {
            let _ = ready.send(Ok(()));
            v
        }
        Err(e) => {
            let _ = ready.send(Err(e));
            return;
        }
    };
    shard.set_logging(durable.is_some());
    arm_recovery();
    let mut rx = Some(rx);
    // `shard` and `durable` (hence the writer and `Orphans`) belong to this frame, outside the panic boundary: they survive
    // an unwind of `shard_loop`. The catch does not prove business-state consistency: the failed shard never resumes.
    let mut pending = Pending::new();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        shard_loop(
            ShardLoopCtx {
                id,
                cfg: &cfg,
                rx: rx.as_ref().expect("rx"),
                lanes: &mut lanes,
                notifier: &notifier,
                busy: &busy,
            },
            &mut shard,
            &mut durable,
            &mut pending,
        )
    }));
    // Owner gone (shutdown or panic): the stamp must not survive, otherwise a dead shard would look "busy"
    // and hide the terminal `shard_gone` error from sweeps.
    busy.store(0, Ordering::Relaxed);
    let panicked = outcome.is_err();
    // SPSC lanes: sealed then refused by value (non-execution proven) before draining the mailbox, on normal shutdown or panic.
    if let Some(l) = lanes.as_mut() {
        let e = if panicked {
            shard_unavailable()
        } else {
            shutting_down().into_not_executed()
        };
        l.close_and_refuse(&e);
    }
    if let Err(payload) = outcome {
        // Commands already queued: refused, each isolated. Then admissions are closed (no consumer left: `shard_gone`).
        // Residual: a command enqueued between this drain and `drop(rx)` is destroyed without a reply (unsealed mpsc mailbox).
        let refused = shard_unavailable();
        while let Ok(cmd) = rx.as_ref().expect("rx").try_recv() {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                refuse_cmd(cmd, &refused)
            }));
            if let Err(p) = r {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(p)));
            }
        }
        #[cfg(feature = "snapshot-fault-injection")]
        fault::drain_hook(id, 0);
        drop(rx.take());
        // Callbacks held by the shard (`pending`): business effect uncertain, never presumed not executed.
        let unknown = io_failure(
            "shard",
            "panicked; outcome unknown (shard effect may exist, durability not proven)",
        );
        for p in std::mem::take(&mut pending) {
            call_isolated(p, Some(&unknown));
        }
        // `Reply` transfers (in-flight batch destroyed by the unwind, buffer destroyed by `drop(rx)`): Unknown, outside unwind.
        drain_recovery(&unknown);
        SHARD_PANICS.fetch_add(1, Ordering::SeqCst);
        eprintln!("shard {id}: panic, shard confiné (aucune reprise métier), responsabilités du writer récupérées");
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
    }
    // Outside unwind, lock and Drop: the writer is stopped and joined, then `Orphans` is drained (`WalWriter::finish`).
    if let Some(d) = durable.take() {
        let failure = if panicked {
            d.writer.and_then(WalWriter::finish)
        } else {
            close_durable(d)
        };
        note_failed_journal(&failed_journals, id, failure);
    }
    if panicked {
        shard.lose_sources();
        SHARD_RECOVERED.fetch_add(1, Ordering::SeqCst);
    }
    #[cfg(feature = "snapshot-fault-injection")]
    if !panicked {
        fault::drain_hook(id, 1);
    }
    // Normal shutdown: the channel buffer is destroyed by `drop(rx)`; the `Reply`s destroyed this way are recovered (Unknown).
    drop(rx.take());
    disarm_recovery(&io_failure(
        "shard",
        "stopped; outcome unknown (command accepted before shard end, effect not proven)",
    ));
}

struct ShardLoopCtx<'a> {
    id: usize,
    cfg: &'a Config,
    rx: &'a Receiver<Cmd>,
    lanes: &'a mut Option<spsc::LaneSet>,
    notifier: &'a Notifier,
    busy: &'a AtomicU64,
}

fn shard_loop(
    ctx: ShardLoopCtx<'_>,
    shard: &mut Shard,
    durable: &mut Option<Durable>,
    pending: &mut Pending,
) {
    let ShardLoopCtx {
        id,
        cfg,
        rx,
        lanes,
        notifier,
        busy,
    } = ctx;
    let mut gate = SpinGate::default();
    let mut failed: Option<EngineError> = None;
    let mem_stats = std::env::var("SOLID_ENGINE_MEM_STATS").is_ok();
    let mut last_stats = Instant::now();
    let mut tally = crate::stats::Tally::default().with_cpu_role(crate::stats::C::CpuShardNs);

    loop {
        #[cfg(feature = "spsc-test-hooks")]
        spsc_hooks::consumer_gate(id);
        let now = now_ms();
        busy.store(mono_ms(), Ordering::Relaxed);
        // After a fail-stop, no more business transitions (expirations included): they could not be journaled.
        if failed.is_none() {
            shard.tick(now);
        }
        if shard.take_shrink_finished() {
            crate::stats::trim_memory();
        }
        if mem_stats && last_stats.elapsed() >= crate::stats::mem_stats_interval() {
            last_stats = Instant::now();
            let [jobs, cap, ret, leases, sched, ready] = shard.sizes();
            eprintln!("mem_stats shard={id} jobs={jobs} cap={cap} retention={ret} leases={leases} scheduled={sched} ready={ready}");
            eprintln!("mem_report shard={id} {:?}", shard.mem_report());
            if id == 0 {
                eprintln!("mem_process {}", crate::stats::process_memory());
            }
        }
        flush(shard, durable, &mut failed, pending, cfg);
        if wal_observer::on() && durable.is_some() {
            wal_observer::leases(shard.id(), shard.sizes()[3]);
        }
        if shard.take_ready_flag() {
            notifier.notify();
        }

        busy.store(0, Ordering::Relaxed);
        // Deadlines are no longer processed when failed: waking up for them would spin idly.
        let wait = shard
            .next_deadline()
            .filter(|_| failed.is_none())
            .map(|t| Duration::from_millis(t.saturating_sub(now)));
        // R_2: waiting for a new record, bounded wake-up to observe the sequence published by the writer (no thread added).
        let wait = if failed.is_none() && shard.pressure().is_some_and(|(_, p)| p.waiting()) {
            Some(wait.map_or(PRESSURE_WAIT_POLL, |w| w.min(PRESSURE_WAIT_POLL)))
        } else {
            wait
        };
        let wait = if mem_stats {
            Some(wait.map_or(Duration::from_secs(5), |w| w.min(Duration::from_secs(5))))
        } else {
            wait
        };
        // Short busy-wait before sleeping: avoids a wake-up (system call) per command.
        let t_wait = shard_phase::on().then(Instant::now);
        let budget = gate.budget(shard_spin_us());
        let spin_until = Instant::now() + Duration::from_micros(budget);
        let mut spun = None;
        while Instant::now() < spin_until {
            if lanes.as_ref().is_some_and(|l| l.has_work()) {
                break;
            }
            match rx.try_recv() {
                Ok(c) => {
                    spun = Some(c);
                    break;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return,
                Err(_) => std::hint::spin_loop(),
            }
        }
        if budget > 0 {
            gate.record(spun.is_some());
        }
        let first = match (spun, wait) {
            (Some(c), _) => Some(c),
            (None, wait) => {
                // SPSC: announce sleep then recheck the lanes; work found = no blocking.
                let lane_work = lanes.as_ref().is_some_and(|l| {
                    l.gate.prepare_sleep();
                    let w = l.has_work();
                    if w {
                        l.gate.cancel_sleep();
                    }
                    w
                });
                tally.add(crate::stats::C::ShardBlockWaits, 1);
                tally.flush();
                let got = if lane_work {
                    None
                } else {
                    match wait {
                        Some(w) => match rx.recv_timeout(w) {
                            Ok(c) => Some(c),
                            Err(RecvTimeoutError::Timeout) => None,
                            Err(RecvTimeoutError::Disconnected) => return,
                        },
                        None => match rx.recv() {
                            Ok(c) => Some(c),
                            Err(_) => return,
                        },
                    }
                };
                if got.is_some() {
                    tally.add(crate::stats::C::ShardWakeups, 1);
                }
                got
            }
        };

        // After any mailbox read, `pending` is handed back by the consumer alone; the lanes snapshot is taken
        // BEFORE the rest of the mailbox read (MPSC -> SPSC), then the mailbox is read at least once.
        let first = if let Some(l) = lanes.as_mut() {
            l.gate
                .after_mailbox_read_of(matches!(first, Some(Cmd::LaneWake)));
            #[cfg(not(feature = "mut_spsc_late_snapshot"))]
            l.snapshot();
            #[cfg(all(feature = "spsc-test-hooks", not(feature = "mut_spsc_late_snapshot")))]
            spsc_hooks::point();
            first.or_else(|| rx.try_recv().ok())
        } else {
            first
        };
        let lane_turn = lanes.as_ref().is_some_and(|l| l.has_work());

        if first.is_some() || lane_turn {
            busy.store(mono_ms(), Ordering::Relaxed);
            note_writer_failure(durable, &mut failed);
        }
        let t_apply = shard_phase::on().then(Instant::now);
        if let (Some(w), Some(a)) = (t_wait, t_apply) {
            shard_phase::add(shard_phase::WAIT, a - w);
        }
        let mut stop = false;
        let mut next = first;
        let mut handled = 0;
        let mut exhausted = next.is_none();
        while let Some(cmd) = next {
            let s = match (cmd, lanes.as_mut()) {
                (
                    Cmd::Barrier {
                        lane,
                        epoch,
                        frontier,
                    },
                    Some(l),
                ) => l.barrier(lane, epoch, frontier, |c| {
                    #[cfg(feature = "spsc-test-hooks")]
                    spsc_hooks::applied(spsc_hooks::SRC_LANE, &c);
                    apply_cmd(shard, pending, durable, &failed, c, now_ms())
                }),
                (cmd, _) => {
                    #[cfg(feature = "spsc-test-hooks")]
                    spsc_hooks::applied(spsc_hooks::SRC_MAILBOX, &cmd);
                    apply_cmd(shard, pending, durable, &failed, cmd, now_ms())
                }
            };
            if s {
                stop = true;
                break;
            }
            handled += 1;
            next = if handled < MAX_BATCH {
                match rx.try_recv() {
                    Ok(c) => Some(c),
                    Err(_) => {
                        exhausted = true;
                        None
                    }
                }
            } else {
                None
            };
        }
        if let Some(l) = lanes.as_mut() {
            l.gate.after_mailbox_read_of(false);
            // MUTANT (negative control): snapshot taken AFTER the mailbox read (MPSC -> SPSC order broken).
            #[cfg(all(feature = "spsc-test-hooks", feature = "mut_spsc_late_snapshot"))]
            spsc_hooks::point();
            #[cfg(feature = "mut_spsc_late_snapshot")]
            l.snapshot();
            l.note_mailbox(handled);
            if !stop
                && l.release_due(exhausted)
                && l.apply_buffered(|c| {
                    #[cfg(feature = "spsc-test-hooks")]
                    spsc_hooks::applied(spsc_hooks::SRC_LANE, &c);
                    apply_cmd(shard, pending, durable, &failed, c, now_ms())
                })
            {
                stop = true;
            }
        }
        if handled > 0 {
            tally.add(crate::stats::C::ShardCommands, handled as u64);
            tally.add(crate::stats::C::ShardBatches, 1);
            tally.tick();
        }
        let t_flush = shard_phase::on().then(Instant::now);
        if let (Some(a), Some(f)) = (t_apply, t_flush) {
            shard_phase::add(shard_phase::APPLY, f - a);
            shard_phase::count(handled as u64);
        }
        flush(shard, durable, &mut failed, pending, cfg);
        if wal_observer::on() && durable.is_some() {
            wal_observer::leases(shard.id(), shard.sizes()[3]);
        }
        if let Some(f) = t_flush {
            shard_phase::add(shard_phase::FLUSH, f.elapsed());
        }
        if stop {
            return;
        }
        if shard.take_ready_flag() {
            notifier.notify();
        }
    }
}

#[cfg(test)]
mod wal_depth_tests {
    use super::wal_trace::{before_send, received, report, DEPTH};
    use std::sync::atomic::Ordering;

    // The counters are global: a single test manipulates them.
    #[test]
    fn depth_returns_to_zero_once_the_queue_is_drained() {
        assert_eq!(DEPTH.load(Ordering::Relaxed), 0);
        // 5 sends (Append/Commit), of which 3 absorbed by group commit, 1 deferred, 1 received normally.
        for _ in 0..5 {
            before_send();
        }
        for _ in 0..5 {
            received(1);
        }
        assert_eq!(DEPTH.load(Ordering::Relaxed), 0);
        assert!(report().contains("wal_depth_unpaired=0"));
        // A decrement without a send is flagged and does not take the counter below zero.
        received(1);
        assert_eq!(DEPTH.load(Ordering::Relaxed), 0);
        assert!(report().contains("wal_depth_unpaired=1"));
    }
}

#[cfg(test)]
mod spin_tests {
    use super::*;

    #[test]
    fn spin_value_is_validated_and_capped() {
        assert_eq!(parse_spin_us("X", None, 0), 0);
        assert_eq!(parse_spin_us("X", Some("30"), 0), 30);
        assert_eq!(parse_spin_us("X", Some("5000"), 0), MAX_SPIN_US);
        assert_eq!(parse_spin_us("X", Some("abc"), 0), 0);
        assert_eq!(parse_spin_us("X", Some("-1"), 0), 0);
    }

    #[test]
    fn spin_gate_backs_off_after_misses_and_rearms_on_hit() {
        let mut g = SpinGate::default();
        assert_eq!(g.budget(30), 30);
        g.record(false);
        assert_eq!((g.budget(30), g.budget(30)), (0, 30));
        g.record(false);
        assert_eq!([g.budget(30), g.budget(30), g.budget(30)], [0, 0, 0]);
        g.record(true);
        assert_eq!(g.budget(30), 30);
    }
}

#[cfg(test)]
mod mailbox_close_tests {
    use super::*;
    use std::sync::mpsc::channel;

    fn get(id: u128) -> Cmd {
        Cmd::Get(id, Reply::new(|_| {}))
    }

    fn is_disconnected(r: std::result::Result<(), TrySendError<Cmd>>) -> bool {
        matches!(r, Err(TrySendError::Disconnected(_)))
    }

    fn two_shard_engine() -> (Arc<Engine>, solid_mpsc::Sender<Cmd>, Arc<Mailbox>) {
        std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
        let mut cfg = Config::default();
        cfg.engine.shards = 2;
        let e = Engine::start(cfg).unwrap();
        let (_shard, _, mb) = e.take_direct(0).unwrap();
        mb.open();
        std::mem::forget(_shard);
        let ShardTx::Mailbox(tx) = &e.shards[0] else {
            unreachable!("mode direct")
        };
        let tx = tx.clone();
        (e, tx, mb)
    }

    fn stats_cmd(tx: std::sync::mpsc::Sender<(u32, ErrorCode, String)>, tag: u32) -> Cmd {
        Cmd::Stats(
            None,
            Reply::new(move |r| {
                let e = r.expect_err("refus attendu");
                let _ = tx.send((tag, e.code, e.message));
            }),
        )
    }

    #[test]
    fn abandoned_commands_are_refused_outside_the_lock_and_isolated_from_each_other() {
        let (e, sender, mb) = two_shard_engine();
        let (tx, rx) = channel();
        sender.push(stats_cmd(tx.clone(), 1)).ok().unwrap();
        sender
            .push(Cmd::Stats(
                None,
                Reply::new(|_| panic!("callback en panic")),
            ))
            .ok()
            .unwrap();
        // Reentrant: the callback pushes again into the closed mailbox, without deadlock.
        let (sender2, tx2) = (sender.clone(), tx.clone());
        sender
            .push(Cmd::Stats(
                None,
                Reply::new(move |_| {
                    assert!(is_disconnected(sender2.push(stats_cmd(tx2, 99))));
                    let _ = sender2.push(get(5));
                }),
            ))
            .ok()
            .unwrap();
        sender.push(stats_cmd(tx, 3)).ok().unwrap();
        let before = mailbox_close_counters();
        // Watchdog: a reentrant callback run under lock would block here.
        let (done_tx, done_rx) = channel();
        let (e2, mb2) = (e.clone(), mb.clone());
        std::thread::spawn(move || {
            e2.abandon_mailbox(0, &mb2, true);
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("deadlock : callback exécuté sous verrou");
        let after = mailbox_close_counters();
        let mut got: Vec<_> = rx.try_iter().collect();
        got.sort_by_key(|g| g.0);
        assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), vec![1, 3]);
        assert!(got
            .iter()
            .all(|g| g.1 == ErrorCode::ShuttingDown && g.2.contains("shard unavailable")));
        assert_eq!(
            (
                after[0] - before[0],
                after[1] - before[1],
                after[2] - before[2]
            ),
            (1, 4, 1)
        );
        assert!(mb.close_and_drain().is_empty());
        e.abandon_mailbox(0, &mb, false);
        assert_eq!(mailbox_close_counters()[1] - before[1], 4);
    }

    #[test]
    fn a_blocked_callback_keeps_the_mailbox_closed_and_delays_only_later_replies() {
        let (e, sender, mb) = two_shard_engine();
        let (tx, rx) = channel();
        let (release_tx, release_rx) = channel::<()>();
        sender
            .push(Cmd::Stats(
                None,
                Reply::new(move |_| {
                    let _ = release_rx.recv();
                }),
            ))
            .ok()
            .unwrap();
        sender.push(stats_cmd(tx, 2)).ok().unwrap();
        let (e2, mb2) = (e.clone(), mb.clone());
        let h = std::thread::spawn(move || e2.abandon_mailbox(0, &mb2, true));
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            is_disconnected(sender.push(get(1))),
            "la mailbox reste fermée"
        );
        assert!(
            rx.try_recv().is_err(),
            "limite connue (R1-B) : la réponse suivante attend le callback bloqué"
        );
        release_tx.send(()).unwrap();
        h.join().unwrap();
        assert_eq!(rx.try_recv().unwrap().0, 2);
    }
}

/// `ClaimDispatch` latencies (SOLID_ENGINE_DISPATCH_TRACE): queue wait, execution, total.
pub mod claim_trace {
    use super::*;
    const BUCKETS: usize = 200;
    pub struct Hist([AtomicU64; BUCKETS]);
    impl Default for Hist {
        fn default() -> Self {
            Self::new()
        }
    }
    impl Hist {
        pub const fn new() -> Self {
            Self([const { AtomicU64::new(0) }; BUCKETS])
        }
        pub fn record(&self, d: Duration) {
            let ns = (d.as_nanos() as f64).max(1.0);
            let i = ((ns.log2() * 4.0) as usize).min(BUCKETS - 1);
            self.0[i].fetch_add(1, Ordering::Relaxed);
        }
        pub fn report(&self) -> String {
            let counts: Vec<u64> = self.0.iter().map(|c| c.load(Ordering::Relaxed)).collect();
            let total: u64 = counts.iter().sum();
            let sum: f64 = counts
                .iter()
                .enumerate()
                .map(|(i, c)| *c as f64 * 2f64.powf((i as f64 + 0.5) / 4.0))
                .sum();
            let pct = |q: f64| {
                let want = (total as f64 * q).ceil() as u64;
                let mut acc = 0;
                for (i, c) in counts.iter().enumerate() {
                    acc += c;
                    if acc >= want {
                        return 2f64.powf((i as f64 + 1.0) / 4.0) / 1000.0;
                    }
                }
                0.0
            };
            format!(
                "mean={:.1} p50={:.1} p95={:.1} p99={:.1}",
                sum / total.max(1) as f64 / 1000.0,
                pct(0.5),
                pct(0.95),
                pct(0.99)
            )
        }
    }
    static QUEUE: Hist = Hist::new();
    static EXEC: Hist = Hist::new();
    static TOTAL: Hist = Hist::new();
    static EMPTY: AtomicU64 = AtomicU64::new(0);
    static CALLS: AtomicU64 = AtomicU64::new(0);
    static JOBS: AtomicU64 = AtomicU64::new(0);

    pub fn on() -> bool {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ON.get_or_init(|| std::env::var_os("SOLID_ENGINE_DISPATCH_TRACE").is_some())
    }
    pub fn record(sent: Instant, start: Instant, end: Instant, got: usize) {
        QUEUE.record(start.saturating_duration_since(sent));
        EXEC.record(end.saturating_duration_since(start));
        TOTAL.record(end.saturating_duration_since(sent));
        CALLS.fetch_add(1, Ordering::Relaxed);
        JOBS.fetch_add(got as u64, Ordering::Relaxed);
        if got == 0 {
            EMPTY.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn report() -> String {
        format!(
            "claim_calls={} claim_empty={} claim_jobs={} queue_wait_us[{}] claim_exec_us[{}] claim_total_us[{}]",
            CALLS.load(Ordering::Relaxed),
            EMPTY.load(Ordering::Relaxed),
            JOBS.load(Ordering::Relaxed),
            QUEUE.report(),
            EXEC.report(),
            TOTAL.report()
        )
    }
}

/// WAL diagnostics (SOLID_ENGINE_DISPATCH_TRACE): queue depth, shard send wait, write, fsync.
pub mod wal_trace {
    pub use super::claim_trace::on;
    use super::claim_trace::Hist;
    use super::*;
    pub static DEPTH: AtomicU64 = AtomicU64::new(0);
    static DEPTH_MAX: AtomicU64 = AtomicU64::new(0);
    static DEPTH_SUM: AtomicU64 = AtomicU64::new(0);
    static DEPTH_N: AtomicU64 = AtomicU64::new(0);
    static DEPTH_UNPAIRED: AtomicU64 = AtomicU64::new(0);
    static SEND: Hist = Hist::new();
    static APPEND: Hist = Hist::new();
    static SYNC: Hist = Hist::new();
    static SNAP_ENC: Hist = Hist::new();
    static SNAP_IO: Hist = Hist::new();
    static SNAP: Hist = Hist::new();
    static SNAP_NS: AtomicU64 = AtomicU64::new(0);
    static SYNCS: AtomicU64 = AtomicU64::new(0);
    static RECORDS: AtomicU64 = AtomicU64::new(0);
    static PENDING_MAX: AtomicU64 = AtomicU64::new(0);

    pub fn before_send() {
        let d = DEPTH.fetch_add(1, Ordering::Relaxed) + 1;
        DEPTH_MAX.fetch_max(d, Ordering::Relaxed);
    }
    pub fn sent(wait: Duration) {
        SEND.record(wait);
    }
    pub fn received(records: usize) {
        let Ok(d) = DEPTH.try_update(Ordering::Relaxed, Ordering::Relaxed, |d| d.checked_sub(1))
        else {
            DEPTH_UNPAIRED.fetch_add(1, Ordering::Relaxed);
            return;
        };
        DEPTH_SUM.fetch_add(d, Ordering::Relaxed);
        DEPTH_N.fetch_add(1, Ordering::Relaxed);
        RECORDS.fetch_add(records as u64, Ordering::Relaxed);
    }
    pub fn snapshot(d: Duration) {
        SNAP.record(d);
        SNAP_NS.fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
    }
    pub fn snapshot_encode(d: Duration) {
        SNAP_ENC.record(d);
    }
    pub fn snapshot_io(d: Duration) {
        SNAP_IO.record(d);
    }
    pub fn appended(d: Duration) {
        APPEND.record(d);
    }
    pub fn synced(d: Duration, confirmations: usize) {
        SYNC.record(d);
        SYNCS.fetch_add(1, Ordering::Relaxed);
        PENDING_MAX.fetch_max(confirmations as u64, Ordering::Relaxed);
    }
    pub fn report() -> String {
        let n = DEPTH_N.load(Ordering::Relaxed).max(1);
        format!(
            "wal_msgs={} wal_records={} wal_depth_mean={:.1} wal_depth_max={} wal_depth_unpaired={} wal_depth_now={} wal_syncs={} wal_sync_batch_max={} wal_send_wait_us[{}] wal_append_us[{}] wal_sync_us[{}] snapshot_total_ms={} snapshot_us[{}] snap_encode_us[{}] snap_io_us[{}]{}",
            DEPTH_N.load(Ordering::Relaxed),
            RECORDS.load(Ordering::Relaxed),
            DEPTH_SUM.load(Ordering::Relaxed) as f64 / n as f64,
            DEPTH_MAX.load(Ordering::Relaxed),
            DEPTH_UNPAIRED.load(Ordering::Relaxed),
            DEPTH.load(Ordering::Relaxed),
            SYNCS.load(Ordering::Relaxed),
            PENDING_MAX.load(Ordering::Relaxed),
            SEND.report(),
            APPEND.report(),
            SYNC.report(),
            SNAP_NS.load(Ordering::Relaxed) / 1_000_000,
            SNAP.report(),
            SNAP_ENC.report(),
            SNAP_IO.report(),
            solid_engine_storage::phase_trace::report()
        )
    }
}

/// Shard thread time per phase (SOLID_ENGINE_DISPATCH_TRACE), measured per command batch.
pub mod shard_phase {
    pub use super::claim_trace::on;
    use super::*;
    pub const WAIT: usize = 0;
    pub const APPLY: usize = 1;
    pub const FLUSH: usize = 2;
    pub const LOG: usize = 3;
    pub const REPLY: usize = 4;
    pub const ENC: usize = 5;
    pub const OUTSEND: usize = 6;
    pub const RELEASE: usize = 7;
    static NS: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];
    static CMDS: AtomicU64 = AtomicU64::new(0);
    static BATCHES: AtomicU64 = AtomicU64::new(0);
    pub fn add(phase: usize, d: Duration) {
        NS[phase].fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
    }
    pub fn count(cmds: u64) {
        CMDS.fetch_add(cmds, Ordering::Relaxed);
        BATCHES.fetch_add(1, Ordering::Relaxed);
    }
    pub fn report() -> String {
        let ms = |i: usize| NS[i].load(Ordering::Relaxed) / 1_000_000;
        let cmds = CMDS.load(Ordering::Relaxed).max(1);
        format!(
            "shard_wait_ms={} shard_apply_ms={} shard_flush_ms={} flush_log_ms={} flush_reply_ms={} cb_encode_ms={} cb_outsend_ms={} cb_release_ms={} shard_cmds={} shard_batches={} apply_ns_per_cmd={} flush_ns_per_cmd={}",
            ms(WAIT),
            ms(APPLY),
            ms(FLUSH),
            ms(LOG),
            ms(REPLY),
            ms(ENC),
            ms(OUTSEND),
            ms(RELEASE),
            cmds,
            BATCHES.load(Ordering::Relaxed),
            NS[APPLY].load(Ordering::Relaxed) / cmds,
            NS[FLUSH].load(Ordering::Relaxed) / cmds
        )
    }
}

// C2-C8: propagation of `Overloaded` / `Internal` in claim sweeps (characterization, no engine change).
// Direct mode without a reactor: mailboxes are only drained by `serve`, which makes "mailbox full" (capacity 1) deterministic.
// `SOLID_ENGINE_REACTOR_DIRECT` is set by each test before `Engine::start` (read at every startup).
#[cfg(test)]
mod c8_routing_tests {
    use super::*;
    use solid_engine_core::config::Config;
    use solid_engine_core::PushRequest;
    use std::sync::mpsc::{channel, Receiver};

    struct H {
        e: Arc<Engine>,
        served: Vec<Option<(Shard, Arc<Mailbox>)>>,
        /// Error returned by S0 when the test declares it failed.
        code0: ErrorCode,
    }

    fn start_h(n: usize, serve: &[usize], jobs: &[(usize, u32)]) -> H {
        std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
        let mut cfg = Config::default();
        cfg.engine.shards = n;
        cfg.engine.mailbox_capacity = 1;
        let e = Engine::start(cfg).unwrap();
        // Harness without a reactor: all mailboxes are open, including those of unserved shards (they fill up).
        for (_, _, m) in e.direct.lock().unwrap().iter().flatten() {
            m.open();
        }
        let mut served: Vec<Option<(Shard, Arc<Mailbox>)>> = (0..n).map(|_| None).collect();
        for &i in serve {
            let (shard, _, mb) = e.take_direct(i).unwrap();
            served[i] = Some((shard, mb));
        }
        let mut h = H {
            e,
            served,
            code0: ErrorCode::Internal,
        };
        for &(i, count) in jobs {
            let (s, _) = h.served[i].as_mut().unwrap();
            for k in 0..count {
                let p = PushRequest {
                    job_id: (i as u128) * 1000 + k as u128 + 1,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 3,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: vec![1],
                };
                s.push(p, 0).unwrap();
            }
        }
        h
    }

    impl H {
        /// Drains the mailbox of `i`; returns the number of commands applied. `failed` simulates a fail-stop.
        fn serve(&mut self, i: usize, failed: Option<EngineError>) -> usize {
            let (shard, mb) = self.served[i].as_mut().unwrap();
            let mut pending: Pending = Vec::new();
            apply_mailbox(mb, shard, &mut pending, &None, &failed, 1);
            let n = pending.len();
            for p in pending {
                p(failed.as_ref());
            }
            n
        }
        /// Occupies the mailbox of shard `i` (never drained if `i` is not served).
        fn fill(&self, i: usize) {
            self.e.try_claim_async_from(1, 1000, i, |_| {});
        }
    }

    fn wait<T>(h: &mut H, rx: &Receiver<T>, failed0: bool) -> Option<T> {
        for _ in 0..20 {
            if let Ok(v) = rx.try_recv() {
                return Some(v);
            }
            for i in 0..h.served.len() {
                if h.served[i].is_some() {
                    let f = (failed0 && i == 0).then(|| EngineError::new(h.code0, "S0 failure"));
                    h.serve(i, f);
                }
            }
        }
        rx.try_recv().ok()
    }

    /// Runs a synchronous sweep in a thread; the test thread serves the supported shards.
    fn sync<T: Send + 'static>(
        h: &mut H,
        failed0: bool,
        f: impl FnOnce(Arc<Engine>) -> T + Send + 'static,
    ) -> T {
        let e = h.e.clone();
        let t = std::thread::spawn(move || f(e));
        for _ in 0..200_000 {
            if t.is_finished() {
                break;
            }
            for i in 0..h.served.len() {
                if h.served[i].is_some() {
                    h.serve(
                        i,
                        (failed0 && i == 0).then(|| EngineError::new(h.code0, "S0 failure")),
                    );
                }
            }
            std::thread::yield_now();
        }
        assert!(
            t.is_finished(),
            "balayage bloqué : un shard non servi a été interrogé sans réponse"
        );
        t.join().unwrap()
    }

    fn from(h: &H, start: usize) {
        h.e.next_claim_shard.store(start, Ordering::Relaxed);
    }

    fn one(h: &mut H, failed0: bool, start: usize) -> Result<Option<u128>> {
        let (tx, rx) = channel();
        h.e.try_claim_async_from(1, 1000, start, move |r| {
            tx.send(r.map(|j| j.map(|j| j.job_id))).unwrap()
        });
        wait(h, &rx, failed0).expect("callback jamais appelé")
    }

    fn many(h: &mut H, failed0: bool, start: usize) -> Result<Vec<u128>> {
        from(h, start);
        let (tx, rx) = channel();
        h.e.claim_many_async(1, 1000, 5, usize::MAX, move |r, held| {
            let n = r.as_ref().map_or(0, |v| v.len());
            tx.send((
                held + n <= 5,
                r.map(|v| v.into_iter().map(|j| j.job_id).collect()),
            ))
            .unwrap()
        });
        let (bounded, res) = wait(h, &rx, failed0).expect("callback jamais appelé");
        // D552: precondition of the reactor's R3 guard (`unproven <= rwant - consumed`), observed on every scenario of the matrix.
        assert!(
            bounded,
            "jobs rendus + crédits non prouvés > crédits engagés"
        );
        res
    }

    fn show<T: std::fmt::Debug>(r: &Result<T>) -> String {
        match r {
            Ok(v) => format!("Ok({v:?})"),
            Err(e) => format!("{:?}", e.code),
        }
    }

    // Both starting orders: the outcome must not depend on which shard the sweep starts with.
    #[test]
    fn c8_1_local_overload_does_not_hide_healthy_shard() {
        for start in [0, 1] {
            let mut h = start_h(2, &[1], &[(1, 30)]);
            h.fill(0);
            let a = one(&mut h, false, start);
            let b = many(&mut h, false, start);
            let (c, d, e) = (
                {
                    from(&h, start);
                    sync(&mut h, false, |e| {
                        e.try_claim(1, 1000).map(|j| j.map(|j| j.job_id))
                    })
                },
                {
                    from(&h, start);
                    sync(&mut h, false, |e| {
                        e.try_claim_many(1, 1000, 5).map(|v| v.len())
                    })
                },
                {
                    from(&h, start);
                    sync(&mut h, false, |e| {
                        e.try_claim_dispatch(1, 1000, 5)
                            .map(|v| v.iter().map(|b| b.count()).sum::<usize>())
                    })
                },
            );
            println!("C8.1 départ S{start}, S0 pleine, S1 saine : claim_async={} claim_many_async={} try_claim={} try_claim_many={} dispatch={}", show(&a), show(&b), show(&c), show(&d), show(&e));
            assert!(matches!(a, Ok(Some(_))) && matches!(c, Ok(Some(_))));
            assert!(b.is_ok() && d.is_ok() && e.is_ok());
        }
    }

    #[test]
    fn c8_2_failstop_local_does_not_block() {
        for start in [0, 1] {
            let mut h = start_h(2, &[0, 1], &[(0, 3), (1, 3)]);
            let a = one(&mut h, true, start);
            let b = many(&mut h, true, start);
            println!(
                "C8.2 départ S{start}, S0 fail-stop : claim_async={} claim_many_async={}",
                show(&a),
                show(&b)
            );
            assert!(matches!(a, Ok(Some(id)) if id / 1000 == 1));
            assert!(matches!(&b, Ok(v) if v.len() == 2 && v.iter().all(|id| id / 1000 == 1)));
        }
    }

    #[test]
    fn c8_3_all_overloaded_never_empty() {
        let mut h = start_h(2, &[], &[]);
        h.fill(0);
        h.fill(1);
        let a = one(&mut h, false, 0);
        let b = many(&mut h, false, 0);
        from(&h, 0);
        let (c, d) = (h.e.try_claim(1, 1000), h.e.try_claim_many(1, 1000, 5));
        println!(
            "C8.3 tous pleins : claim_async={} claim_many_async={} try_claim={} try_claim_many={}",
            show(&a),
            show(&b),
            show(&c),
            show(&d)
        );
        for code in [
            a.map(|_| ()).unwrap_err().code,
            b.map(|_| ()).unwrap_err().code,
            c.map(|_| ()).unwrap_err().code,
            d.map(|_| ()).unwrap_err().code,
        ] {
            assert_eq!(code, ErrorCode::Overloaded);
        }
    }

    #[test]
    fn c8_4_prefix_kept_when_later_shard_overloaded() {
        let mut h = start_h(2, &[1], &[(1, 3)]);
        h.fill(0);
        let a = many(&mut h, false, 1);
        let b = {
            let mut h = start_h(2, &[1], &[(1, 3)]);
            h.fill(0);
            from(&h, 1);
            sync(&mut h, false, |e| {
                e.try_claim_many(1, 1000, 5).map(|j| j.len())
            })
        };
        println!(
            "C8.4 préfixe puis S0 pleine : claim_many_async={} try_claim_many={}",
            show(&a),
            show(&b)
        );
        assert_eq!(a.unwrap().len(), 3);
        assert_eq!(b.unwrap(), 3);
    }

    #[test]
    fn c8_6_really_empty_is_empty() {
        let mut h = start_h(2, &[0, 1], &[]);
        let a = one(&mut h, false, 0);
        let b = many(&mut h, false, 0);
        from(&h, 0);
        let (c, d) = (
            sync(&mut h, false, |e| e.try_claim(1, 1000).map(|j| j.is_some())),
            sync(&mut h, false, |e| {
                e.try_claim_many(1, 1000, 5).map(|v| v.len())
            }),
        );
        println!(
            "C8.6 tous vides : claim_async={} claim_many_async={} try_claim={} try_claim_many={}",
            show(&a),
            show(&b),
            show(&c),
            show(&d)
        );
        assert!(
            matches!(a, Ok(None))
                && matches!(&b, Ok(v) if v.is_empty())
                && matches!(c, Ok(false))
                && matches!(d, Ok(0))
        );
    }

    #[test]
    fn c8_7_mixed_empty_and_overloaded_is_overloaded() {
        for start in [0, 1] {
            let mut h = start_h(2, &[1], &[]);
            h.fill(0);
            let a = one(&mut h, false, start);
            let b = many(&mut h, false, start);
            let c = {
                from(&h, start);
                sync(&mut h, false, |e| e.try_claim(1, 1000).map(|j| j.is_some()))
            };
            let d = {
                from(&h, start);
                sync(&mut h, false, |e| {
                    e.try_claim_many(1, 1000, 5).map(|v| v.len())
                })
            };
            println!("C8.7 départ S{start}, S0 pleine, S1 vide : claim_async={} claim_many_async={} try_claim={} try_claim_many={}", show(&a), show(&b), show(&c), show(&d));
            for code in [a.map(|_| ()), b.map(|_| ()), c.map(|_| ()), d.map(|_| ())] {
                assert_eq!(code.unwrap_err().code, ErrorCode::Overloaded);
            }
        }
    }

    #[test]
    fn c8_8_mixed_internal_and_overloaded_is_internal() {
        // S0 fail-stopped (served), S1 full (not served), no job: Internal takes precedence, whatever the order.
        for start in [0, 1] {
            let mut h = start_h(2, &[0], &[]);
            h.fill(1);
            let a = one(&mut h, true, start);
            let b = many(&mut h, true, start);
            println!("C8.8 départ S{start}, S0 fail-stop, S1 pleine : claim_async={} claim_many_async={}", show(&a), show(&b));
            assert_eq!(a.map(|_| ()).unwrap_err().code, ErrorCode::Internal);
            assert_eq!(b.map(|_| ()).unwrap_err().code, ErrorCode::Internal);
        }
    }

    #[test]
    fn c8_10_shutting_down_is_not_masked_by_overload() {
        // S0 returns ShuttingDown (served), S1 full (not served), no job: ShuttingDown takes precedence, whatever the order.
        for start in [0, 1] {
            let mut h = start_h(2, &[0], &[]);
            h.code0 = ErrorCode::ShuttingDown;
            h.fill(1);
            let a = one(&mut h, true, start);
            let b = many(&mut h, true, start);
            let c = {
                from(&h, start);
                sync(&mut h, true, |e| {
                    e.try_claim(1, 1000).map(|j| j.map(|j| j.job_id))
                })
            };
            let d = {
                from(&h, start);
                sync(&mut h, true, |e| {
                    e.try_claim_many(1, 1000, 5).map(|v| v.len())
                })
            };
            let f = {
                from(&h, start);
                sync(&mut h, true, |e| {
                    e.try_claim_dispatch(1, 1000, 5).map(|v| v.len())
                })
            };
            println!("C8.10 départ S{start}, S0 ShuttingDown, S1 pleine : claim_async={} claim_many_async={} try_claim={} try_claim_many={} dispatch={}", show(&a), show(&b), show(&c), show(&d), show(&f));
            for code in [
                a.map(|_| ()),
                b.map(|_| ()),
                c.map(|_| ()),
                d.map(|_| ()),
                f.map(|_| ()),
            ] {
                assert_eq!(code.unwrap_err().code, ErrorCode::ShuttingDown);
            }
        }
    }

    #[test]
    fn c8_11_error_priority() {
        let e = |c| EngineError::new(c, "x");
        let m = |first: Option<ErrorCode>, c| merge_terminal(first.map(e), e(c)).code;
        assert_eq!(
            m(Some(ErrorCode::Overloaded), ErrorCode::ShuttingDown),
            ErrorCode::ShuttingDown
        );
        assert_eq!(
            m(Some(ErrorCode::Internal), ErrorCode::ShuttingDown),
            ErrorCode::ShuttingDown
        );
        assert_eq!(
            m(Some(ErrorCode::ShuttingDown), ErrorCode::Overloaded),
            ErrorCode::ShuttingDown
        );
        assert_eq!(
            m(Some(ErrorCode::Overloaded), ErrorCode::Internal),
            ErrorCode::Internal
        );
        assert_eq!(m(None, ErrorCode::Overloaded), ErrorCode::Overloaded);
        let mut slot = Some(e(ErrorCode::Internal));
        note_sweep_error(&mut slot, e(ErrorCode::Overloaded));
        assert_eq!(slot.unwrap().code, ErrorCode::Internal);
    }

    #[test]
    fn c8_9_successive_sweeps_no_duplicate_no_loss() {
        let mut h = start_h(2, &[1], &[(1, 6)]);
        h.fill(0);
        let mut seen = Vec::new();
        for k in 0..6 {
            match one(&mut h, false, k % 2) {
                Ok(Some(id)) => seen.push(id),
                other => panic!("claim {k} : {}", show(&other)),
            }
        }
        let last = one(&mut h, false, 0);
        seen.sort();
        println!(
            "C8.9 6 claims successifs (S0 pleine) : {seen:?} ; 7e claim : {}",
            show(&last)
        );
        assert_eq!(seen, vec![1001, 1002, 1003, 1004, 1005, 1006]);
        assert_eq!(last.map(|_| ()).unwrap_err().code, ErrorCode::Overloaded);
    }
}

#[cfg(all(
    test,
    feature = "snapshot-fault-injection",
    feature = "wal-fault-injection"
))]
#[path = "engine_wal_coalesce_witness.rs"]
mod wal_coalesce_witness;

#[cfg(test)]
mod c23_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// The static counters are shared: the tests that read them are serialized.
    static COUNTERS: Mutex<()> = Mutex::new(());

    fn cb(log: &Arc<Mutex<Vec<(usize, bool)>>>, i: usize) -> Finalizer {
        let log = log.clone();
        Box::new(move |f| log.lock().unwrap().push((i, f.is_some())))
    }

    /// W-C-WD-1 (mechanism): after the receiver is closed, `SendError` returns the batch; it is recovered, neither lost nor orphaned.
    #[test]
    fn send_error_returns_responsibility() {
        let orphans = Arc::new(Orphans::default());
        let (tx, rx) = sync_channel::<WalMsg>(4);
        drop(rx);
        let log = Arc::new(Mutex::new(vec![]));
        let r = Responsible::new(vec![cb(&log, 1), cb(&log, 2)], orphans.clone());
        let Err(std::sync::mpsc::SendError(WalMsg::Commit(_, r, _))) =
            tx.send(WalMsg::Commit(LogBatch::default(), r, None))
        else {
            panic!()
        };
        let (items, durable) = r.finish();
        assert!(
            !durable && items.len() == 2 && (orphans.len() == 0) && log.lock().unwrap().is_empty()
        );
    }

    /// A destroyed guard (simulated unwind) calls no callback: the batch goes to `Orphans`, durable state preserved.
    #[test]
    fn dropped_guard_transfers_without_calling() {
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        let mut a = Responsible::new(vec![cb(&log, 1)], orphans.clone());
        a.mark_durable();
        drop(a);
        drop(Responsible::new(vec![cb(&log, 2)], orphans.clone()));
        assert!(log.lock().unwrap().is_empty());
        let o = orphans.lock();
        assert_eq!(o.len(), 2);
        assert!(o[0].1 && !o[1].1);
    }

    /// Late transfer: after a drain, a destroyed guard calls nothing back (no callback from Drop); its batch stays
    /// in `Orphans`, durable state preserved, until the final drain by an owner (outside Drop).
    #[test]
    fn late_transfer_is_kept_for_the_owner_and_never_called_from_drop() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        assert!(orphans.take_all().is_empty());
        let mut k = Responsible::new(vec![cb(&log, 1)], orphans.clone());
        k.mark_durable();
        drop(k);
        drop(Responsible::new(vec![cb(&log, 3)], orphans.clone()));
        assert!(log.lock().unwrap().is_empty());
        let owed = orphans.take_all();
        assert_eq!(owed.len(), 2);
        assert!(owed[0].1 && !owed[1].1);
        assert_eq!(orphans.len(), 0);
    }

    /// Transfer / close race: each callback is called exactly once, whatever the interleaving.
    #[test]
    fn transfer_close_race_finalizes_every_callback_exactly_once() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for _ in 0..300 {
            let orphans = Arc::new(Orphans::default());
            let count = Arc::new(AtomicUsize::new(0));
            let mk = |n: usize| -> Responsible {
                let items: Pending = (0..n)
                    .map(|_| {
                        let c = count.clone();
                        Box::new(move |_: Option<&EngineError>| {
                            c.fetch_add(1, Ordering::SeqCst);
                        }) as Finalizer
                    })
                    .collect();
                Responsible::new(items, orphans.clone())
            };
            let guards: Vec<Responsible> = (0..8).map(|_| mk(3)).collect();
            let gate = Arc::new(std::sync::Barrier::new(3));
            let (g1, g2) = (gate.clone(), gate.clone());
            let mut it = guards.into_iter();
            let left: Vec<Responsible> = it.by_ref().take(4).collect();
            let right: Vec<Responsible> = it.collect();
            let t1 = std::thread::spawn(move || {
                g1.wait();
                drop(left);
            });
            let t2 = std::thread::spawn(move || {
                g2.wait();
                drop(right);
            });
            gate.wait();
            t1.join().unwrap();
            t2.join().unwrap();
            let owed = orphans.take_all();
            let n: usize = owed.iter().map(|(items, _)| items.len()).sum();
            for (items, _) in owed {
                for p in items {
                    p(None);
                }
            }
            assert_eq!((n, count.load(Ordering::SeqCst)), (24, 24));
        }
    }

    /// W-C-WD-8: a panicking callback does not prevent the following ones; each is called once; Known/Unknown respected.
    #[test]
    fn panicking_callback_is_isolated() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        let before = WRITER_CALLBACK_PANICS.load(Ordering::Relaxed);
        let boom: Finalizer = Box::new(|_| panic!("callback boom"));
        let batch = vec![
            Responsible::new(vec![cb(&log, 1), boom, cb(&log, 3)], orphans.clone()),
            Responsible::new(vec![cb(&log, 4)], orphans.clone()),
        ];
        let e = io_failure("t", "x");
        finalize_batch(batch, Some(&e));
        assert_eq!(*log.lock().unwrap(), vec![(1, true), (3, true), (4, true)]);
        assert_eq!(WRITER_CALLBACK_PANICS.load(Ordering::Relaxed), before + 1);
        assert!((orphans.len() == 0));
        finalize_batch(vec![Responsible::new(vec![cb(&log, 5)], orphans)], None);
        assert_eq!(log.lock().unwrap().last(), Some(&(5, false)));
    }

    /// Death during finalization: a callback's panic payload has a panicking Drop; batch finalization continues.
    #[test]
    fn panicking_payload_drop_does_not_abandon_the_batch() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        struct Bomb;
        impl Drop for Bomb {
            fn drop(&mut self) {
                panic!("payload drop boom");
            }
        }
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        let bomb: Finalizer = Box::new(|_| std::panic::panic_any(Bomb));
        let batch = vec![
            Responsible::new(vec![cb(&log, 1), bomb, cb(&log, 3)], orphans.clone()),
            Responsible::new(vec![cb(&log, 4)], orphans),
        ];
        finalize_batch(batch, None);
        assert_eq!(
            *log.lock().unwrap(),
            vec![(1, false), (3, false), (4, false)]
        );
    }

    /// W-C-WD-9: reentrant callback (creates and destroys a guard, tries the Orphans lock): no lock held, no deadlock.
    #[test]
    fn reentrant_callback_runs_without_lock() {
        let orphans = Arc::new(Orphans::default());
        let ok = Arc::new(AtomicUsize::new(0));
        let (o2, ok2) = (orphans.clone(), ok.clone());
        let cbk: Finalizer = Box::new(move |_| {
            if o2.0.try_lock().is_ok() {
                ok2.fetch_add(1, Ordering::SeqCst);
            }
            drop(Responsible::new(vec![Box::new(|_| {})], o2.clone()));
        });
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            finalize_batch(vec![Responsible::new(vec![cbk], orphans.clone())], None);
            let _ = tx.send(orphans.len());
        });
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5))
                .expect("interblocage"),
            1
        );
        assert_eq!(ok.load(Ordering::SeqCst), 1);
    }

    /// M-ND-1: a transfer STRICTLY after the writer finalizer's drain (writer already dead) is only recovered
    /// by the final drain of `WalWriter::finish`. The precondition is injected by hand (outside production paths,
    /// where it is structurally unreachable); the callback must be called once, outside Drop, outside unwind.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    fn m_nd_1_late_transfer_after_writer_death_is_finalized_by_finish() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = std::env::temp_dir().join(format!("se-mnd1-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (_shard, wal) =
            solid_engine_storage::recover_shard(&dir, 0, Arc::new(Config::default())).unwrap();
        let w = WalWriter::spawn(0, wal, Duration::from_millis(5), None, None);
        let before = fault::WRITER_FINALIZED.load(Ordering::SeqCst);
        fault::PANIC_AT_APPEND.store(0, Ordering::SeqCst);
        w.tx.as_ref()
            .unwrap()
            .send(WalMsg::Append(LogBatch::default(), None))
            .unwrap();
        let t = Instant::now();
        while fault::WRITER_FINALIZED.load(Ordering::SeqCst) == before
            && t.elapsed() < Duration::from_secs(10)
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            fault::WRITER_FINALIZED.load(Ordering::SeqCst) > before,
            "writer non terminé"
        );
        assert_eq!(w.orphans.len(), 0);
        let log = Arc::new(Mutex::new(vec![]));
        let (d0, u0, l0) = (
            CALLBACK_FROM_DROP.load(Ordering::SeqCst),
            CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst),
            WRITER_LATE_ORPHANS.load(Ordering::SeqCst),
        );
        drop(Responsible::new(vec![cb(&log, 7)], w.orphans.clone()));
        assert_eq!(w.orphans.len(), 1, "transfert tardif présent dans Orphans");
        assert!(log.lock().unwrap().is_empty(), "aucun callback depuis Drop");
        w.finish();
        assert_eq!(
            *log.lock().unwrap(),
            vec![(7, true)],
            "finalisé une fois, en Unknown (non durable)"
        );
        assert_eq!(WRITER_LATE_ORPHANS.load(Ordering::SeqCst) - l0, 1);
        assert_eq!(
            (
                CALLBACK_FROM_DROP.load(Ordering::SeqCst) - d0,
                CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst) - u0
            ),
            (0, 0)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- C-2.3 option B: guard on `Reply` (specialized carrier WD-02/WD-03) ----

    type Seen = Arc<Mutex<Vec<(u32, std::result::Result<u32, String>)>>>;

    fn reply(seen: &Seen, tag: u32) -> Reply<u32> {
        let seen = seen.clone();
        Reply::new(move |r| seen.lock().unwrap().push((tag, r.map_err(|e| e.message))))
    }

    fn unknown() -> EngineError {
        io_failure("shard", "outcome unknown")
    }

    /// A destroyed armed `Reply` calls nothing (Drop): it is transferred, then finalized once, Unknown, outside Drop.
    #[test]
    fn reply_drop_transfers_then_recovery_finalizes_once() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let (t0, r0, d0) = (
            REPLY_TRANSFERRED.load(Ordering::SeqCst),
            REPLY_RECOVERED.load(Ordering::SeqCst),
            CALLBACK_FROM_DROP.load(Ordering::SeqCst),
        );
        drop(reply(&seen, 1));
        drop(reply(&seen, 2));
        assert!(
            seen.lock().unwrap().is_empty(),
            "aucun callback depuis Drop"
        );
        disarm_recovery(&unknown());
        let s = seen.lock().unwrap().clone();
        assert_eq!(s.len(), 2);
        assert!(s.iter().all(|(_, r)| r
            .as_ref()
            .err()
            .is_some_and(|m| m.contains("outcome unknown"))));
        assert_eq!(REPLY_TRANSFERRED.load(Ordering::SeqCst) - t0, 2);
        assert_eq!(REPLY_RECOVERED.load(Ordering::SeqCst) - r0, 2);
        assert_eq!(CALLBACK_FROM_DROP.load(Ordering::SeqCst) - d0, 0);
        // Nothing more to drain: no second finalization.
        drain_recovery(&unknown());
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    /// Reply already authorized / Known already published: `send` disarms; destruction transfers nothing; Unknown overwrites nothing.
    #[test]
    fn known_published_is_preserved_and_never_overwritten() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let t0 = REPLY_TRANSFERRED.load(Ordering::SeqCst);
        let r = reply(&seen, 7);
        assert!(r.send(Ok(42)).is_ok());
        disarm_recovery(&unknown());
        assert_eq!(REPLY_TRANSFERRED.load(Ordering::SeqCst) - t0, 0);
        assert_eq!(*seen.lock().unwrap(), vec![(7, Ok(42))]);
    }

    /// Off the owner thread (unarmed bin): no callback, no transfer; the loss is counted, never silent.
    #[test]
    fn reply_dropped_on_unarmed_thread_is_counted_not_called() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        let u0 = REPLY_DROPPED_UNOWNED.load(Ordering::SeqCst);
        std::thread::scope(|s| {
            s.spawn(|| drop(reply(&seen, 1))).join().unwrap();
        });
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(REPLY_DROPPED_UNOWNED.load(Ordering::SeqCst) - u0, 1);
    }

    /// Partial finalization + panicking callback + reentrant callback (it destroys another armed `Reply` during the drain):
    /// each responsibility is finalized exactly once; the panic is isolated.
    #[test]
    fn recovery_survives_panicking_and_reentrant_callbacks() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let (p0, d0, w0) = (
            WRITER_CALLBACK_PANICS.load(Ordering::SeqCst),
            CALLBACK_FROM_DROP.load(Ordering::SeqCst),
            CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst),
        );
        drop(Reply::<u32>::new(|_| panic!("callback en panic")));
        let (s2, late) = (seen.clone(), reply(&seen, 30));
        drop(Reply::<u32>::new(move |r| {
            s2.lock().unwrap().push((20, r.map_err(|e| e.message)));
            drop(late); // reentrant transfer during the drain
        }));
        drop(reply(&seen, 10));
        disarm_recovery(&unknown());
        let mut tags: Vec<u32> = seen.lock().unwrap().iter().map(|(t, _)| *t).collect();
        tags.sort_unstable();
        assert_eq!(
            tags,
            vec![10, 20, 30],
            "chacun une fois, malgré la panique et la réentrance"
        );
        assert_eq!(WRITER_CALLBACK_PANICS.load(Ordering::SeqCst) - p0, 1);
        assert_eq!(
            (
                CALLBACK_FROM_DROP.load(Ordering::SeqCst) - d0,
                CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst) - w0
            ),
            (0, 0)
        );
    }

    /// Simulated unwind: the `Reply`s held by a panicking frame are transferred without callback during the unwind, then finalized
    /// outside unwind (model of the `apply` batch / the shard's current batch).
    #[test]
    fn replies_held_across_unwind_are_recovered_after_it() {
        let _g = COUNTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let w0 = CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst);
        let held = vec![reply(&seen, 1), reply(&seen, 2), reply(&seen, 3)];
        let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = held;
            panic!("unwind");
        }));
        assert!(out.is_err() && seen.lock().unwrap().is_empty());
        disarm_recovery(&unknown());
        assert_eq!(seen.lock().unwrap().len(), 3);
        assert_eq!(CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst) - w0, 0);
    }

    /// Forges an effective automatic-id collision (same ms, same counter, same pid): returns the counter
    /// to replay and the ids already explicitly inserted. `None` if the ms changed (precondition not reached).
    fn forge_collisions(e: &Engine, how_many: usize) -> Option<(u64, Vec<u128>, u64)> {
        let n0 = e.id_counter.load(Ordering::Relaxed);
        let t0 = now_ms();
        let ids: Vec<u128> = (0..how_many).map(|_| e.generate_id()).collect();
        if now_ms() != t0 {
            return None;
        }
        for id in &ids {
            assert!(
                !e.push(req(*id)).unwrap().duplicate,
                "précondition : id explicite nouveau"
            );
        }
        e.id_counter.store(n0, Ordering::Relaxed);
        (now_ms() == t0).then_some((n0, ids, t0))
    }

    fn req(id: u128) -> PushRequest {
        PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 3,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        }
    }

    fn engine1() -> Arc<Engine> {
        let mut cfg = Config::default();
        cfg.engine.shards = 1;
        Engine::start(cfg).unwrap()
    }

    /// C2.1 final: an effective automatic-id collision is no longer a duplicate: the id is regenerated.
    #[test]
    fn c21_classic_auto_id_collision_is_regenerated() {
        let e = engine1();
        for _ in 0..500 {
            let Some((_, ids, _)) = forge_collisions(&e, 1) else {
                continue;
            };
            let out = e.push(req(0)).unwrap();
            if out.job_id == ids[0] || out.duplicate {
                panic!("collision automatique rendue comme doublon ou id réutilisé : {out:?}");
            }
            println!(
                "C21F generate_id classique collision regeneree duplicate={} nouvel_id_distinct={}",
                out.duplicate,
                out.job_id != ids[0]
            );
            // legitimate explicit duplicate: unchanged
            assert!(e.push(req(ids[0])).unwrap().duplicate);
            assert!(
                !e.push(req(out.job_id)).map(|o| !o.duplicate).unwrap(),
                "re-push explicite d'un id existant = doublon"
            );
            return;
        }
        panic!("précondition non atteinte (ms)");
    }

    /// Exhaustion: 16 consecutive colliding candidates => explicit refusal, no insertion.
    #[test]
    fn c21_classic_auto_id_exhaustion_is_refused() {
        let e = engine1();
        for _ in 0..500 {
            let Some((_, _, t)) = forge_collisions(&e, AUTO_ID_ATTEMPTS) else {
                continue;
            };
            let before = e.stats(None).unwrap();
            let r = e.push(req(0));
            if now_ms() != t {
                continue; // a candidate may have changed ms: inconclusive attempt
            }
            let err = r.expect_err("16 collisions consécutives : refus");
            assert_eq!(
                (err.code, err.message.as_str()),
                (ErrorCode::Internal, "auto_id_collisions")
            );
            assert_eq!(
                e.stats(None).unwrap().pushed,
                before.pushed,
                "aucune insertion"
            );
            println!(
                "C21F generate_id classique epuisement refus={}",
                err.message
            );
            return;
        }
        panic!("précondition non atteinte (ms)");
    }

    /// PushBatch: only colliding elements are re-issued; the others are unchanged and inserted exactly once.
    #[test]
    fn c21_classic_push_batch_regenerates_only_collisions() {
        let e = engine1();
        for k in 0..500u128 {
            let Some((_, ids, t)) = forge_collisions(&e, 1) else {
                continue;
            };
            let before = e.stats(None).unwrap().pushed;
            let rs = e.push_many(vec![req(0), req(424242 + k), req(0), req(ids[0])]);
            if now_ms() != t {
                continue;
            }
            let o: Vec<_> = rs.into_iter().map(|r| r.unwrap()).collect();
            assert!(
                !o[0].duplicate && !o[2].duplicate && !o[1].duplicate,
                "{o:?}"
            );
            assert_ne!(o[0].job_id, ids[0]);
            assert_eq!(o[1].job_id, 424242 + k);
            assert!(
                o[3].duplicate && o[3].job_id == ids[0],
                "doublon explicite légitime"
            );
            assert_ne!(o[0].job_id, o[2].job_id);
            assert_eq!(
                e.stats(None).unwrap().pushed - before,
                3,
                "3 insertions exactement (aucune réémission des insérés)"
            );
            println!("C21F generate_id push_batch ok");
            return;
        }
        panic!("précondition non atteinte (ms)");
    }

    /// A non-collision result is never re-issued: engine stopped => a single, immediate error.
    #[test]
    fn c21_auto_id_error_is_not_retried() {
        let e = engine1();
        e.shutdown();
        let t = Instant::now();
        let r = e.push(req(0));
        assert!(r.is_err());
        assert!(t.elapsed() < Duration::from_secs(2));
        println!(
            "C21F generate_id erreur non reemise code={:?}",
            r.unwrap_err().code
        );
    }

    /// Concurrency: concurrent automatic ids across several shards, never a duplicate, all distinct.
    #[test]
    fn c21_concurrent_auto_ids_are_distinct() {
        let mut cfg = Config::default();
        cfg.engine.shards = 4;
        let e = Engine::start(cfg).unwrap();
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let e = e.clone();
                std::thread::spawn(move || {
                    (0..1500)
                        .map(|_| e.push(req(0)).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut all = std::collections::HashSet::new();
        for h in handles {
            for o in h.join().unwrap() {
                assert!(!o.duplicate);
                assert!(all.insert(o.job_id), "identifiant en double");
            }
        }
        assert_eq!(all.len(), 12_000);
    }
}

#[cfg(test)]
mod cmd_size_tests {
    use super::*;
    /// D193: measured 112 bytes / align 16 before (c6bb34f) and after c3-c; Exact variants must not widen all commands
    /// (the mailbox queue is a `Vec<Cmd>`).
    #[test]
    fn cmd_size_does_not_grow_with_exact_variants() {
        assert_eq!(std::mem::size_of::<Cmd>(), 112);
        assert_eq!(std::mem::align_of::<Cmd>(), 16);
    }

    /// The queue of the journal reserves its 65,536 places when the engine starts: one more byte per message costs 64 KB per shard, always.
    /// The diagnostic feature `wal-perf-stats` dates every reply: 16 bytes more, in 1.3.0 too.
    #[test]
    fn a_message_to_the_journal_is_as_small_as_in_1_3_0() {
        let dated = 16 * cfg!(feature = "wal-perf-stats") as usize;
        assert_eq!(std::mem::size_of::<WalMsg>(), 88 + dated);
    }
}

/// C2.5-c1b (D416): public projection of a reply lost after admission.
#[cfg(test)]
mod c25c_lost_response_tests {
    use super::*;

    fn engine1() -> Arc<Engine> {
        let mut cfg = solid_engine_core::config::Config::default();
        cfg.engine.shards = 1;
        Engine::start(cfg).unwrap()
    }

    /// Admitted command whose callback is destroyed without a send (non-owner thread): `rx.recv()` fails after admission.
    /// The effect is not established: indeterminate `Internal`, never `ShuttingDown` nor `NotExecuted`.
    #[test]
    fn response_lost_after_admission_is_internal_indeterminate() {
        let e = engine1();
        let r: Result<Option<JobView>> = e.call(0, |reply| {
            drop(reply);
            Cmd::Get(1, Reply::new(|_| {}))
        });
        let err = r.expect_err("réponse perdue");
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(!err.is_not_executed());
        e.shutdown();
    }

    /// Control: a proven non-admission never becomes `Internal`.
    #[test]
    fn engine_shutdown_before_transfer_is_not_internal() {
        let e = engine1();
        e.shutdown();
        let err = e.try_claim_many(1, 1000, 1).expect_err("moteur arrêté");
        assert_ne!(err.code, ErrorCode::Internal);
    }

    /// D416: reply loss after admission of an effectful command. The caller receives indeterminate `Internal` while the effect
    /// EXISTS (independent oracle: `get`): the "indeterminate" classification is therefore necessary, "not executed" would be wrong.
    /// Non-admission control: engine stopped before the transfer -> `ShuttingDown` not executed AND effect absent after restart
    /// on the same directory (strict durability). Callback counters do not serve as an oracle.
    #[test]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh (G3-b2-R1, D1244)"]
    fn d416_lost_response_after_admission_effect_exists_and_non_admission_effect_absent() {
        let dir = std::env::temp_dir().join(format!("d416_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = solid_engine_core::config::Config::default();
        cfg.engine.shards = 1;
        cfg.storage.durability = solid_engine_core::config::Durability::Strict;
        cfg.storage.data_dir = Some(dir.to_string_lossy().into_owned());
        let req = |id: u128| PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 3,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        };
        let e = Engine::start(cfg.clone()).unwrap();
        let r: Result<AutoPush> = e.call(0, |reply| {
            drop(reply);
            let mark = PushMark {
                auto: false,
                partition: None,
            };
            Cmd::Push(req(11), mark, Reply::new(|_| {}))
        });
        let Err(err) = r else {
            panic!("réponse perdue attendue")
        };
        assert_eq!(
            (err.code, err.is_not_executed()),
            (ErrorCode::Internal, false)
        );
        let t = Instant::now();
        while e.get(11).is_err() && t.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            e.get(11).is_ok(),
            "l'effet existe malgré l'erreur indéterminée"
        );
        e.shutdown();
        let err = e.push(req(12)).expect_err("moteur arrêté");
        assert_eq!(err.code, ErrorCode::ShuttingDown);
        assert!(err.is_not_executed());
        drop(e);
        let e2 = Engine::start(cfg).unwrap();
        assert!(e2.get(11).is_ok(), "effet admis durable après redémarrage");
        assert!(
            matches!(e2.get(12), Err(ref x) if x.code == ErrorCode::NotFound),
            "non-admission : effet absent démontré"
        );
        e2.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- C3: cancellation arbitrated by the shard, bounded waits ----

    static C3_SERIAL: Mutex<()> = Mutex::new(());

    fn push1(e: &Engine, id: u128) {
        e.push(PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 3,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        })
        .unwrap();
    }

    fn attempts(e: &Engine, id: u128) -> u32 {
        e.get(id).unwrap().attempts
    }

    /// Cancellation accepted before reservation: no reservation, job intact (independently observed by `get`).
    /// C4 / D469-D470: shutdown with responsibilities in flight. 4 producers submit asynchronous batches while the
    /// engine shuts down. Independent oracle: each callback is called exactly once; an `Ok` reply implies the job
    /// exists; a not-executed error left no job; an indeterminate error is tolerated (job present or not).
    #[test]
    fn c4_shutdown_with_inflight_batches_calls_every_callback_exactly_once() {
        let e = engine1();
        const PRODUCERS: u128 = 4;
        const PER: u128 = 150;
        let calls: Arc<Vec<AtomicUsize>> =
            Arc::new((0..PRODUCERS * PER).map(|_| AtomicUsize::new(0)).collect());
        type Outcome = (u128, std::result::Result<(), (ErrorCode, bool)>);
        let outcomes: Arc<Mutex<Vec<Outcome>>> = Default::default();
        let started = Arc::new(std::sync::Barrier::new(PRODUCERS as usize + 1));
        let mut hs = Vec::new();
        for p in 0..PRODUCERS {
            let (e, calls, outcomes, started) =
                (e.clone(), calls.clone(), outcomes.clone(), started.clone());
            hs.push(std::thread::spawn(move || {
                started.wait();
                for k in 0..PER {
                    let idx = p * PER + k;
                    let req = PushRequest {
                        job_id: 5000 + idx,
                        channel_id: 1,
                        priority: 0,
                        max_attempts: 3,
                        delay_ms: 0,
                        partition_key: vec![],
                        payload: vec![1],
                    };
                    let (calls, outcomes) = (calls.clone(), outcomes.clone());
                    e.push_many_async(vec![req], move |rs| {
                        calls[idx as usize].fetch_add(1, Ordering::SeqCst);
                        let r = rs
                            .into_iter()
                            .next()
                            .unwrap()
                            .map(|_| ())
                            .map_err(|x| (x.code, x.is_not_executed()));
                        outcomes.lock().unwrap().push((idx, r));
                    });
                }
            }));
        }
        started.wait();
        e.shutdown();
        for h in hs {
            h.join().unwrap();
        }
        let t = Instant::now();
        while calls.iter().any(|c| c.load(Ordering::SeqCst) == 0)
            && t.elapsed() < Duration::from_secs(10)
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        let lost: Vec<usize> = calls
            .iter()
            .enumerate()
            .filter(|(_, c)| c.load(Ordering::SeqCst) == 0)
            .map(|(i, _)| i)
            .collect();
        let twice = calls
            .iter()
            .filter(|c| c.load(Ordering::SeqCst) > 1)
            .count();
        let o = outcomes.lock().unwrap();
        let (ok, not_exec, indet) = (
            o.iter().filter(|x| x.1.is_ok()).count(),
            o.iter().filter(|x| matches!(x.1, Err((_, true)))).count(),
            o.iter().filter(|x| matches!(x.1, Err((_, false)))).count(),
        );
        println!("C4-SHUTDOWN soumis={} perdus={} doubles={twice} ok={ok} non_exécutés={not_exec} indéterminés={indet}", PRODUCERS * PER, lost.len());
        assert!(
            lost.is_empty(),
            "responsabilité admise perdue silencieusement : {lost:?}"
        );
        assert_eq!(twice, 0, "callback appelé deux fois");
    }

    #[test]
    fn c3_gate_cancel_before_enter_refuses_every_entry() {
        let g = CancelGate::new();
        assert!(g.cancel());
        assert!(!g.cancel(), "idempotent");
        assert!(g.is_drained() && g.is_cancelled());
        for _ in 0..3 {
            assert!(!g.enter());
        }
        assert_eq!(g.engaged(), 0, "une entrée refusée n'engage rien");
    }

    #[test]
    fn c3_gate_published_engaged_drained_are_distinct() {
        let g = CancelGate::new();
        assert!(g.enter());
        assert!(g.cancel());
        assert!(g.is_cancelled(), "publiée");
        assert_eq!(g.engaged(), 1, "une opération engagée subsiste");
        assert!(
            !g.is_drained(),
            "pas drainée tant qu'une opération est engagée"
        );
        assert!(!g.enter(), "aucune nouvelle entrée après publication");
        g.exit();
        assert!(g.is_drained());
        assert_eq!(g.engaged(), 0);
    }

    #[test]
    fn c3_gate_reservation_after_cancel_belongs_to_engaged_operation() {
        let g = CancelGate::new();
        let engaged = gated_in_turn(&Some(g.clone()), || {
            g.cancel();
            // The material reservation follows publication here: it won the arbitration at entry.
            assert!(g.is_cancelled() && !g.is_drained());
            Ok(7u8)
        });
        assert_eq!(
            engaged.unwrap(),
            7,
            "la réservation engagée n'est pas révoquée"
        );
        assert!(g.is_drained());
        assert!(matches!(gated_in_turn(&Some(g), || Ok(1u8)), Err(ref e) if e.is_not_executed()));
    }

    #[test]
    fn c3_gate_exceptional_exit_still_drains() {
        let g = CancelGate::new();
        let g2 = Some(g.clone());
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            gated_in_turn::<u8>(&g2, || panic!("boom"))
        }));
        assert!(r.is_err());
        assert_eq!(g.engaged(), 0, "la sortie a eu lieu malgré la panique");
        g.cancel();
        assert!(g.is_drained());
    }

    #[test]
    fn c3_cancel_before_reservation_reserves_nothing() {
        let e = engine1();
        push1(&e, 1);
        let g = CancelGate::new();
        g.cancel();
        let err = e
            .try_claim_gated(1, 1000, Some(g.clone()))
            .expect_err("annulée");
        assert!(err.is_not_executed());
        assert_eq!(attempts(&e, 1), 0);
        assert!(g.is_drained(), "annulation publiée et drainée (compteur global non utilisé : partagé entre tests parallèles)");
        e.shutdown();
    }

    /// Reservation before cancellation: the completed reservation is preserved; cancellation does not revoke it (D441).
    #[test]
    fn c3_reservation_before_cancel_is_preserved() {
        let e = engine1();
        push1(&e, 1);
        let g = CancelGate::new();
        let job = e
            .try_claim_gated(1, 1000, Some(g.clone()))
            .unwrap()
            .expect("réservé");
        assert!(g.cancel());
        assert_eq!(attempts(&e, job.job_id), 1);
        assert!(!g.cancel(), "idempotente");
        e.shutdown();
    }

    /// Concurrent race: exclusive outcome (reserved Ok XOR not-executed Err, never both) and, if cancellation
    /// returned before the attempt started, the attempt always fails.
    #[test]
    fn c3_cancel_race_is_exclusive() {
        let e = engine1();
        let (mut won, mut lost) = (0, 0);
        for i in 1..=300u128 {
            push1(&e, i);
            let g = CancelGate::new();
            let (e2, g2) = (e.clone(), g.clone());
            let bar = Arc::new(std::sync::Barrier::new(2));
            let b2 = bar.clone();
            let t = std::thread::spawn(move || {
                b2.wait();
                e2.try_claim_gated(1, 60_000, Some(g2))
            });
            bar.wait();
            let spin = Instant::now() + Duration::from_micros((i as u64 % 40) * 3);
            while Instant::now() < spin {
                std::hint::spin_loop();
            }
            g.cancel();
            match t.join().unwrap() {
                Ok(Some(job)) => {
                    won += 1;
                    assert_eq!(attempts(&e, job.job_id), 1);
                    e.ack(Reservation {
                        job_id: job.job_id,
                        reservation_id: job.reservation_id,
                        fencing_token: job.fencing_token,
                    })
                    .unwrap();
                }
                Err(err) => {
                    lost += 1;
                    assert!(err.is_not_executed());
                    assert_eq!(
                        attempts(&e, i),
                        0,
                        "annulation gagnante : aucune réservation"
                    );
                    let j = e.try_claim(1, 60_000).unwrap().expect("job intact");
                    e.ack(Reservation {
                        job_id: j.job_id,
                        reservation_id: j.reservation_id,
                        fencing_token: j.fencing_token,
                    })
                    .unwrap();
                }
                other => panic!("issue inattendue : {other:?}"),
            }
            let late = CancelGate::new();
            late.cancel();
            push1(&e, 10_000 + i);
            assert!(
                e.try_claim_gated(1, 60_000, Some(late)).is_err(),
                "après annulation : jamais de réservation"
            );
            let j = e.try_claim(1, 60_000).unwrap().unwrap();
            e.ack(Reservation {
                job_id: j.job_id,
                reservation_id: j.reservation_id,
                fencing_token: j.fencing_token,
            })
            .unwrap();
        }
        println!("C3-RACE réservation_gagnante={won} annulation_gagnante={lost}");
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn engine2_with_jobs() -> Arc<Engine> {
        let mut cfg = solid_engine_core::config::Config::default();
        cfg.engine.shards = 2;
        let e = Engine::start(cfg).unwrap();
        for id in 1..=64u128 {
            push1(&e, id);
        }
        e
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn claim_cmd(
        g: &Arc<CancelGate>,
    ) -> (Cmd, std::sync::mpsc::Receiver<Result<Option<ClaimedJob>>>) {
        let (tx, rx) = std::sync::mpsc::channel();
        let reply = Reply::new(move |r| {
            let _ = tx.send(r);
        });
        (
            Cmd::Claim {
                channel_id: 1,
                lease_ms: 60_000,
                gate: Some(g.clone()),
                reply,
            },
            rx,
        )
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn total_attempts(e: &Engine) -> u32 {
        (1..=64u128).map(|id| attempts(e, id)).sum()
    }

    /// D482: same gate on two shards. S0: commitment before publication -> reservation preserved. S1: command TRANSFERRED
    /// (try_send accepted, hence admission causally prior to cancellation) but executed after publication -> entry refused, no
    /// reservation. Independent oracle: sum of attempts (`get`) = 1; no retroactive revocation of S0.
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn c3_multishard_transferred_before_cancel_engaged_after_publication_is_refused() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let g = CancelGate::new();
        let (c0, rx0) = claim_cmd(&g);
        assert!(e.shards[0].try_send(c0).is_ok());
        let j0 = rx0
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .expect("S0 réserve avant publication");
        let stall = e.stall_shard(1);
        stall.wait_started();
        let (c1, rx1) = claim_cmd(&g);
        assert!(
            e.shards[1].try_send(c1).is_ok(),
            "transfert accepté avant l'annulation"
        );
        assert!(g.cancel(), "publication après le transfert");
        assert_eq!(g.engaged(), 0);
        stall.release();
        let r1 = rx1
            .recv_timeout(Duration::from_secs(5))
            .expect("réponse unique");
        assert!(r1
            .expect_err("entrée refusée après publication")
            .is_not_executed());
        assert_eq!(
            attempts(&e, j0.job_id),
            1,
            "la réservation engagée avant publication n'est pas révoquée"
        );
        assert_eq!(total_attempts(&e), 1, "aucune réservation sur S1");
        assert!(g.is_drained());
        e.shutdown();
    }

    /// D483: cancellation is a queue-independent `fetch_or`: publishable when a shard's queue is saturated (`Overloaded`).
    /// Obligations already transferred into the saturated queue are refused at execution; the command refused at admission stays
    /// not executed; no wait capacity is consumed. Progress assumption: the shard eventually unblocks.
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    fn c3_cancel_publishable_while_shard_queue_saturated() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let g = CancelGate::new();
        let stall = e.stall_shard(1);
        stall.wait_started();
        let mut queued = Vec::new();
        loop {
            let (c, rx) = claim_cmd(&g);
            match e.shards[1].try_send(c).map_err(|e| *e) {
                Ok(()) => queued.push(rx),
                Err(TrySendError::Full(c)) => {
                    let err =
                        EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full");
                    refuse_cmd(c, &err);
                    break;
                }
                Err(_) => panic!("file déconnectée"),
            }
            assert!(queued.len() < 1_000_000, "saturation non atteinte");
        }
        let n = queued.len();
        assert!(g.cancel(), "publication possible file saturée");
        assert!(g.is_cancelled() && g.is_drained());
        let sat = e
            .try_claim_gated(1, 60_000, Some(g.clone()))
            .expect_err("annulée : refus d'entrée");
        assert!(sat.is_not_executed());
        assert_eq!(
            wait_threads_in_use(),
            0,
            "aucune capacité d'attente consommée"
        );
        stall.release();
        for rx in queued {
            let r = rx
                .recv_timeout(Duration::from_secs(10))
                .expect("une réponse par obligation transférée");
            assert!(r.expect_err("refusée à l'exécution").is_not_executed());
        }
        assert_eq!(
            total_attempts(&e),
            0,
            "aucune réservation malgré {n} obligations transférées"
        );
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn dispatch_cmd(
        g: &Arc<CancelGate>,
    ) -> (
        Cmd,
        std::sync::mpsc::Receiver<Result<Vec<solid_engine_protocol::DispatchBody>>>,
    ) {
        let (tx, rx) = std::sync::mpsc::channel();
        let reply = Reply::new(move |r| {
            let _ = tx.send(r);
        });
        (
            Cmd::ClaimDispatch {
                channel_id: 1,
                lease_ms: 60_000,
                max: 4,
                budget: usize::MAX,
                sent: Instant::now(),
                gate: Some(g.clone()),
                reply,
            },
            rx,
        )
    }

    /// HG-1 (C2.5-d): the classic Hyperlane dispatcher is arbitrated by its subscription's gate. Order 1: commitment before publication
    /// on S0 -> reservation preserved. Order 2: obligation transferred on S1 before publication, executed after -> no reservation.
    /// Independent oracle: sum of attempts (`get`).
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn hg1_dispatch_transferred_before_stop_refused_engaged_before_preserved() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let g = CancelGate::new();
        let (c0, rx0) = dispatch_cmd(&g);
        assert!(e.shards[0].try_send(c0).is_ok());
        let b0 = rx0.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let n0: usize = b0.iter().map(|b| b.count()).sum();
        assert!(n0 > 0, "S0 réserve avant publication");
        let stall = e.stall_shard(1);
        stall.wait_started();
        let (c1, rx1) = dispatch_cmd(&g);
        assert!(e.shards[1].try_send(c1).is_ok());
        assert!(g.cancel());
        stall.release();
        let r1 = rx1
            .recv_timeout(Duration::from_secs(5))
            .expect("réponse unique");
        assert!(
            matches!(&r1, Err(x) if x.is_not_executed()),
            "refusée après publication"
        );
        assert_eq!(
            total_attempts(&e) as usize,
            n0,
            "seule la réservation engagée avant publication existe"
        );
        e.shutdown();
    }

    /// HG-3 (C2.5-d): remote reservation of reactor subscriptions. Obligation transferred (try_send accepted) before the connection
    /// closes, executed after publication: refused, no reservation (oracle: attempts via `get`). Without the gate, it
    /// would reserve for an already closed connection.
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn hg3_remote_claim_transferred_before_close_is_refused() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let (s0, s1) = (e.stall_shard(0), e.stall_shard(1));
        s0.wait_started();
        s1.wait_started();
        let g = CancelGate::new();
        let (tx, rx) = std::sync::mpsc::channel();
        e.claim_many_async_gated(1, 60_000, 8, usize::MAX, Some(g.clone()), move |r, held| {
            let _ = tx.send((r.map(|v| v.len()), held));
        });
        assert!(g.cancel(), "fermeture de la connexion après le transfert");
        s0.release();
        s1.release();
        let (r, _held) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("callback unique");
        assert!(
            matches!(&r, Err(x) if x.is_not_executed()),
            "refusée : {r:?}"
        );
        assert_eq!(
            total_attempts(&e),
            0,
            "aucune réservation pour une connexion fermée"
        );
        e.shutdown();
    }

    /// HG-1: a job pushed AFTER the shutdown publication is never reserved by the dispatcher's wait loop.
    /// Without the gate, the loop (up to `wait_ms`) would reserve this job after closing.
    #[test]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn hg1_dispatch_stream_never_reserves_after_stop() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine1();
        let g = CancelGate::new();
        let (e2, g2) = (e.clone(), g.clone());
        let t = std::thread::spawn(move || {
            e2.claim_dispatch_stream_gated(1, 60_000, 4, usize::MAX, 30_000, Some(g2))
        });
        std::thread::sleep(Duration::from_millis(150));
        assert!(g.cancel());
        push1(&e, 1);
        let r = t.join().unwrap();
        assert!(matches!(&r, Err(x) if x.is_not_executed()), "arrêtée");
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(attempts(&e, 1), 0, "aucune réservation après arrêt");
        e.shutdown();
    }

    /// F-1 without network: a blocked wait is released by cancellation, then a job pushed afterwards is never reserved.
    #[test]
    fn c3_blocked_wait_released_and_no_ghost_reservation() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine1();
        let gate = CancelGate::new();
        let (tx, rx) = std::sync::mpsc::channel();
        e.spawn_claim_wait(1, 60_000, 30_000, gate.clone(), move |r| {
            let _ = tx.send(r);
        });
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(wait_threads_in_use(), 1);
        gate.cancel();
        let r = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("thread d'attente libéré");
        assert!(r.expect_err("annulée").is_not_executed());
        push1(&e, 1);
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(attempts(&e, 1), 0, "aucune réservation fantôme");
        assert_eq!(wait_threads_in_use(), 0);
        e.shutdown();
    }

    /// Wait saturation: `Overloaded` refusal not executed, no thread created; capacity is returned.
    #[test]
    fn c3_spawn_wait_releases_capacity_once_and_calls_done_once() {
        let e = Engine::start(Config::default()).unwrap();
        let base = wait_threads_in_use();
        let (tx, rx) = std::sync::mpsc::channel();
        let calls = Arc::new(AtomicUsize::new(0));
        let c2 = calls.clone();
        e.spawn_wait(
            &CancelGate::new(),
            |_| Ok(5u8),
            move |r| {
                c2.fetch_add(1, Ordering::SeqCst);
                tx.send(r.unwrap()).unwrap();
            },
        );
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 5);
        let t = Instant::now();
        while wait_threads_in_use() != base && t.elapsed() < Duration::from_secs(5) {
            std::thread::yield_now();
        }
        assert_eq!(wait_threads_in_use(), base, "capacité restituée");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Saturation: typed not-executed refusal, `done` called once, no capacity consumed or returned.
        let held: Vec<_> = (0..MAX_WAIT_THREADS - base)
            .map(|_| WaitSlot::acquire().unwrap())
            .collect();
        let refused = Arc::new(AtomicUsize::new(0));
        let r2 = refused.clone();
        e.spawn_wait(&CancelGate::new(), |_| Ok(1u8), move |r| {
            assert!(matches!(r, Err(ref x) if x.is_not_executed() && x.code == ErrorCode::Overloaded));
            r2.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(refused.load(Ordering::SeqCst), 1);
        drop(held);
        assert_eq!(wait_threads_in_use(), base, "aucune fuite après refus");
        e.shutdown();
    }

    /// D484: wait-thread creation failure (injected): `done` called once with a not-executed refusal, capacity returned once.
    #[test]
    fn c3_spawn_wait_failure_returns_capacity_and_calls_done_once() {
        let e = Engine::start(Config::default()).unwrap();
        let base = wait_threads_in_use();
        FAIL_WAIT_SPAWN.with(|f| f.set(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let c2 = calls.clone();
        e.spawn_wait(&CancelGate::new(), |_| Ok(1u8), move |r| {
            assert!(matches!(r, Err(ref x) if x.is_not_executed() && x.code == ErrorCode::Overloaded));
            c2.fetch_add(1, Ordering::SeqCst);
        });
        FAIL_WAIT_SPAWN.with(|f| f.set(false));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            wait_threads_in_use(),
            base,
            "capacité restituée une seule fois"
        );
        e.shutdown();
    }

    /// Restores the nominal ceilings on exit, even on failure.
    #[cfg(feature = "snapshot-fault-injection")]
    struct LimitsReset;
    #[cfg(feature = "snapshot-fault-injection")]
    impl Drop for LimitsReset {
        fn drop(&mut self) {
            fault::WAIT_LIMIT_OVERRIDE.store(usize::MAX, Ordering::SeqCst);
            fault::CONN_WAIT_LIMIT_OVERRIDE.store(usize::MAX, Ordering::SeqCst);
            TAIL_HOLD.store(false, Ordering::SeqCst);
            TLS_HOLD.store(false, Ordering::SeqCst);
            TLS_ONE.store(3, Ordering::SeqCst);
        }
    }

    /// D990: direct local oracle (`temp_threads`, independent of `refus_local`): exact boundaries, no double allocation,
    /// return to the prior state after a local refusal then a global refusal.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_local_quota_is_observed_directly() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let base = wait_threads_in_use();
        let gate = CancelGate::new();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(4, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 100, Ordering::SeqCst);
        let mut held = Vec::new();
        for i in 1..=4 {
            held.push(TempSlot::acquire(&gate).expect("sous le quota"));
            assert_eq!(
                (gate.temp_threads(), wait_threads_in_use()),
                (i, base + i),
                "attribution exacte, une seule fois"
            );
        }
        assert!(matches!(TempSlot::acquire(&gate), Err(m) if m.contains("on this connection")));
        assert_eq!(
            (gate.temp_threads(), wait_threads_in_use()),
            (4, base + 4),
            "un refus local ne laisse rien d'acquis"
        );
        held.pop();
        assert_eq!(
            (gate.temp_threads(), wait_threads_in_use()),
            (3, base + 3),
            "restitution exacte, locale et globale"
        );
        held.push(TempSlot::acquire(&gate).expect("reprise après restitution"));
        assert_eq!(gate.temp_threads(), 4);
        // Global refusal: the local capacity taken first is returned.
        let other = CancelGate::new();
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        assert!(matches!(TempSlot::acquire(&other), Err(m) if m == "too many blocked waits"));
        assert_eq!(
            (other.temp_threads(), wait_threads_in_use()),
            (0, base + 4),
            "refus global : local restitué"
        );
        drop(held);
        assert_eq!((gate.temp_threads(), wait_threads_in_use()), (0, base));
    }

    /// D991 / D992: acquisition precedes the `spawn` attempt; a refusal attempts none; a `spawn` failure returns exactly
    /// once the local and global capacities and does not run the work.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_acquisition_precedes_spawn_and_spawn_failure_restores_both() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        let base = wait_threads_in_use();
        let gate = CancelGate::new();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(1, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 10, Ordering::SeqCst);
        let t0 = SPAWN_TRACE.with(|t| (t.0.get(), t.1.get()));
        let (release, hold) = std::sync::mpsc::channel::<()>();
        e.spawn_wait(
            &gate,
            move |_| {
                let _ = hold.recv();
                Ok(1u8)
            },
            |_| {},
        );
        assert_eq!(gate.temp_threads(), 1);
        let refused = Arc::new(AtomicUsize::new(0));
        let r2 = refused.clone();
        e.spawn_wait(
            &gate,
            |_| Ok(1u8),
            move |r| {
                assert!(matches!(r, Err(ref x) if x.is_not_executed()));
                r2.fetch_add(1, Ordering::SeqCst);
            },
        );
        let t1 = SPAWN_TRACE.with(|t| (t.0.get(), t.1.get()));
        assert_eq!(refused.load(Ordering::SeqCst), 1);
        assert_eq!(
            (t1.0 - t0.0, t1.1 - t0.1),
            (1, 0),
            "refus : aucune tentative de spawn ; tentative admise : capacité déjà détenue"
        );
        // Creation failure: both capacities are returned once, the work is not executed.
        drop(release);
        let t = Instant::now();
        while (gate.temp_threads() != 0 || wait_threads_in_use() != base)
            && t.elapsed() < Duration::from_secs(5)
        {
            std::thread::yield_now();
        }
        assert_eq!((gate.temp_threads(), wait_threads_in_use()), (0, base));
        let (acq, rel) = (
            fault::TEMP_ACQUIRED.load(Ordering::SeqCst),
            fault::TEMP_RELEASED.load(Ordering::SeqCst),
        );
        let ran = Arc::new(AtomicUsize::new(0));
        let (ran2, done_n) = (ran.clone(), Arc::new(AtomicUsize::new(0)));
        let dn = done_n.clone();
        FAIL_WAIT_SPAWN.with(|f| f.set(true));
        e.spawn_wait(
            &gate,
            move |_| {
                ran2.fetch_add(1, Ordering::SeqCst);
                Ok(1u8)
            },
            move |r| {
                assert!(matches!(r, Err(ref x) if x.is_not_executed()));
                dn.fetch_add(1, Ordering::SeqCst);
            },
        );
        FAIL_WAIT_SPAWN.with(|f| f.set(false));
        assert_eq!(
            (ran.load(Ordering::SeqCst), done_n.load(Ordering::SeqCst)),
            (0, 1)
        );
        assert_eq!(
            (gate.temp_threads(), wait_threads_in_use()),
            (0, base),
            "restitution unique, locale et globale"
        );
        assert_eq!(
            (
                fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq,
                fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel
            ),
            (1, 1)
        );
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn wait_until(what: &str, secs: u64, mut c: impl FnMut() -> bool) {
        let t = Instant::now();
        while !c() {
            assert!(
                t.elapsed() < Duration::from_secs(secs),
                "délai dépassé : {what}"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// D1013: threads are held after the work ends, before their termination (held in the closure, or in the
    /// destructors of thread-local variables, hence after `is_finished`). Capacities stay committed until `join`:
    /// no admission beyond the ceiling, live OS threads within the bound, resumption after observed termination, exact return.
    #[cfg(feature = "snapshot-fault-injection")]
    fn termination_case(tls: bool) {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        // The collector (permanent thread, counted separately) is created before the measurement.
        let warm = CancelGate::new();
        e.spawn_wait(&warm, |_| Ok(0u8), |_| {});
        let base = wait_threads_in_use();
        wait_until("échauffement restitué", 5, || {
            wait_threads_in_use() == base.saturating_sub(1) || wait_threads_in_use() == 0
        });
        let base = wait_threads_in_use();
        let (a, b, c) = (CancelGate::new(), CancelGate::new(), CancelGate::new());
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(3, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        let hold = if tls { &TLS_HOLD } else { &TAIL_HOLD };
        let alive = if tls { &TLS_ALIVE } else { &TEMP_ALIVE };
        let alive0 = alive.load(Ordering::SeqCst);
        let os0 = os_threads();
        let (acq0, rel0, join0) = (
            fault::TEMP_ACQUIRED.load(Ordering::SeqCst),
            fault::TEMP_RELEASED.load(Ordering::SeqCst),
            fault::TEMP_JOINED.load(Ordering::SeqCst),
        );
        hold.store(true, Ordering::SeqCst);
        let delivered = Arc::new(AtomicUsize::new(0));
        let spawn = |g: &Arc<CancelGate>| {
            let d = delivered.clone();
            let refused = Arc::new(Mutex::new(None::<String>));
            let r2 = refused.clone();
            e.spawn_wait(
                g,
                |_| Ok(1u8),
                move |r| match r {
                    Ok(_) => {
                        d.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(x) => *r2.lock().unwrap() = Some(x.to_string()),
                },
            );
            refused
        };
        for _ in 0..3 {
            assert!(spawn(&a).lock().unwrap().is_none());
        }
        assert!(
            spawn(&b).lock().unwrap().is_none(),
            "connexion indépendante admise pendant la saturation locale de A"
        );
        wait_until("réponses livrées avant la terminaison", 5, || {
            delivered.load(Ordering::SeqCst) == 4
        });
        wait_until("threads retenus", 5, || {
            alive.load(Ordering::SeqCst) - alive0 == 4
        });
        let t0 = SPAWN_TRACE.with(|t| t.0.get());
        let (ra, rc) = (spawn(&a), spawn(&c));
        assert!(
            ra.lock()
                .unwrap()
                .as_deref()
                .is_some_and(|m| m.contains("on this connection")),
            "saturation locale de A"
        );
        assert!(
            rc.lock()
                .unwrap()
                .as_deref()
                .is_some_and(|m| m.contains("too many blocked waits")),
            "saturation globale"
        );
        assert_eq!(
            SPAWN_TRACE.with(|t| t.0.get()),
            t0,
            "aucune création hors plafond"
        );
        std::thread::sleep(Duration::from_millis(150));
        // The work and `done` are finished, the threads are still alive: all capacities stay committed, without reallocation.
        assert_eq!(
            (
                a.temp_threads(),
                b.temp_threads(),
                c.temp_threads(),
                wait_threads_in_use()
            ),
            (3, 1, 0, base + 4)
        );
        assert_eq!(
            fault::TEMP_RELEASED.load(Ordering::SeqCst),
            rel0,
            "aucune restitution avant terminaison"
        );
        let os_delta = os_threads().zip(os0).map(|(x, y)| x as i64 - y as i64);
        println!("TERMINAISON-B mode={} global_engagé={} locaux=(A:{},B:{},C:{}) plafond=4 threads_vivants_famille={} threads_os_delta={os_delta:?} livrés={}", if tls { "tls" } else { "fermeture" }, wait_threads_in_use() - base, a.temp_threads(), b.temp_threads(), c.temp_threads(), alive.load(Ordering::SeqCst) - alive0, delivered.load(Ordering::SeqCst));
        assert!(
            os_delta.is_none_or(|d| d <= 4),
            "threads OS vivants dans le plafond de capacités"
        );
        hold.store(false, Ordering::SeqCst);
        wait_until("restitution après terminaison observée", 5, || {
            wait_threads_in_use() == base
        });
        assert_eq!((a.temp_threads(), b.temp_threads()), (0, 0));
        assert_eq!(
            fault::TEMP_JOINED.load(Ordering::SeqCst) - join0,
            4,
            "un join réussi par thread"
        );
        assert_eq!(
            (
                fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0,
                fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0
            ),
            (4, 4)
        );
        assert!(
            spawn(&c).lock().unwrap().is_none(),
            "reprise après terminaison observée"
        );
        wait_until("reprise terminée", 5, || wait_threads_in_use() == base);
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_termination_window_closure_hold() {
        termination_case(false);
    }

    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_termination_window_tls_hold() {
        termination_case(true);
    }

    /// D1026 (R-TJ-1): a thread held in its TLS destructors (closure finished, `is_finished` true, blocking `join`) is
    /// collected first; two other threads are actually finished. Observed and documented: its capacity stays committed (safety),
    /// the others' returns are delayed behind the blocked `join` (progress limit, not required), independent paths
    /// (admission without saturation, engine operations) make progress; full recovery after release.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_blocked_collector_isolation() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        e.spawn_wait(&CancelGate::new(), |_| Ok(0u8), |_| {});
        wait_until("échauffement", 5, || wait_threads_in_use() == 0);
        let base = wait_threads_in_use();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(4, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        let (a, b, c) = (CancelGate::new(), CancelGate::new(), CancelGate::new());
        let (acq0, rel0, join0) = (
            fault::TEMP_ACQUIRED.load(Ordering::SeqCst),
            fault::TEMP_RELEASED.load(Ordering::SeqCst),
            fault::TEMP_JOINED.load(Ordering::SeqCst),
        );
        let os0 = os_threads();
        let delivered = Arc::new(AtomicUsize::new(0));
        let go = |g: &Arc<CancelGate>| {
            let d = delivered.clone();
            e.spawn_wait(
                g,
                |_| Ok(1u8),
                move |r| {
                    if r.is_ok() {
                        d.fetch_add(1, Ordering::SeqCst);
                    }
                },
            );
        };
        TLS_ONE.store(1, Ordering::SeqCst);
        go(&a);
        wait_until("thread retenu armé", 5, || {
            TLS_ONE.load(Ordering::SeqCst) == 2
        });
        go(&b);
        go(&b);
        wait_until("réponses", 5, || delivered.load(Ordering::SeqCst) == 3);
        std::thread::sleep(Duration::from_millis(300));
        let (la, lb, g) = (
            a.temp_threads(),
            b.temp_threads(),
            wait_threads_in_use() - base,
        );
        let os_delta = os_threads().zip(os0).map(|(x, y)| x as i64 - y as i64);
        println!("COLLECTEUR-BLOQUÉ retenu(A)={la} terminés_non_restitués(B)={lb} global_engagé={g} threads_os_delta={os_delta:?} joins={}", fault::TEMP_JOINED.load(Ordering::SeqCst) - join0);
        assert_eq!(
            la, 1,
            "la capacité du thread retenu n'est jamais restituée avant sa terminaison"
        );
        assert!(
            os_delta.is_none_or(|d| d <= 1),
            "seul le thread retenu est vivant"
        );
        // Independent paths: admission of a new wait (ceiling not saturated) and an engine operation.
        go(&c);
        wait_until("nouvelle attente servie pendant le blocage", 5, || {
            delivered.load(Ordering::SeqCst) == 4
        });
        // Direct mode does not allow this call from a test thread (family of historical direct failures): covered by TB1/TB2.
        assert!(
            std::env::var_os("SOLID_ENGINE_REACTOR_DIRECT").is_some() || e.stats(None).is_ok(),
            "opération sans thread servie"
        );
        assert_eq!(wait_threads_in_use() - base, g + 1);
        TLS_ONE.store(3, Ordering::SeqCst);
        wait_until("reprise après libération", 5, || {
            wait_threads_in_use() == base
                && a.temp_threads() + b.temp_threads() + c.temp_threads() == 0
        });
        assert_eq!(fault::TEMP_JOINED.load(Ordering::SeqCst) - join0, 4);
        assert_eq!(
            (
                fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0,
                fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0
            ),
            (4, 4)
        );
        TLS_ONE.store(0, Ordering::SeqCst);
        e.shutdown();
    }

    /// A carrier still in the queue when the collector dies: its thread may be alive, so its capacities stay engaged (SE-REAPER-01).
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    fn carrier_dropped_with_the_queue_keeps_its_capacities() {
        // Static: the debt keeps a reference on the connection for ever, by design.
        static CONN: std::sync::OnceLock<Arc<CancelGate>> = std::sync::OnceLock::new();
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        wait_until("aucun thread temporaire", 5, || wait_threads_in_use() == 0);
        let conn = CONN.get_or_init(CancelGate::new);
        let debt = temp_termination_debt();
        let slot = EngagedSlot(Some(TempSlot::acquire(conn).unwrap()));
        let handle = std::thread::spawn(|| {});
        let (tx, rx) = std::sync::mpsc::channel();
        let sent = tx.send(ReaperMsg::Submit(TermCarrier { handle, slot }));
        assert!(sent.is_ok());
        drop(rx);
        let new_debt = temp_termination_debt() - debt;
        assert_eq!(
            (conn.temp_threads(), wait_threads_in_use(), new_debt),
            (1, 1, 1)
        );
        // The other tests of the process start from a count of zero.
        WAIT_THREADS.fetch_sub(1, Ordering::SeqCst);
        TEMP_DEBT.fetch_sub(1, Ordering::SeqCst);
    }

    /// D1029 (R-TJ-2): to be run ALONE (the collector stays dead for the process). (1) transfer impossible (injection) then
    /// (2) real collector panic with two live carriers: bounded and counted debt, capacities never returned nor
    /// reallocated, no new creation, independent operations served, engine shutdown without deadlock.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "tue le collecteur du processus : exécuter seul (tjfinal_)"]
    fn tjfinal_transfer_failure_and_dead_collector_debt() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        e.spawn_wait(&CancelGate::new(), |_| Ok(0u8), |_| {});
        wait_until("échauffement", 5, || wait_threads_in_use() == 0);
        let base = wait_threads_in_use();
        assert_eq!(temp_termination_debt(), 0);
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(4, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        let g = CancelGate::new();
        let delivered = Arc::new(AtomicUsize::new(0));
        let go = |g: &Arc<CancelGate>| {
            let d = delivered.clone();
            e.spawn_wait(
                g,
                |_| Ok(1u8),
                move |r| {
                    if r.is_ok() {
                        d.fetch_add(1, Ordering::SeqCst);
                    }
                },
            );
        };
        let (acq0, rel0, join0) = (
            fault::TEMP_ACQUIRED.load(Ordering::SeqCst),
            fault::TEMP_RELEASED.load(Ordering::SeqCst),
            fault::TEMP_JOINED.load(Ordering::SeqCst),
        );
        // (1) Transfer impossible: thread created and kept alive, carrier forgotten and counted.
        TAIL_HOLD.store(true, Ordering::SeqCst);
        FAIL_TRANSFER.with(|f| f.set(true));
        go(&g);
        FAIL_TRANSFER.with(|f| f.set(false));
        wait_until("réponse sans collecteur", 5, || {
            delivered.load(Ordering::SeqCst) == 1
        });
        assert_eq!(
            (
                temp_termination_debt(),
                g.temp_threads(),
                wait_threads_in_use() - base
            ),
            (1, 1, 1)
        );
        // (2) Two live carriers at the collector, then a real collector panic.
        go(&g);
        go(&g);
        wait_until("porteurs transférés", 5, || {
            delivered.load(Ordering::SeqCst) == 3
        });
        std::thread::sleep(Duration::from_millis(150));
        fault::REAPER_PANIC.store(true, Ordering::SeqCst);
        go(&g); // wakes the collector (end hint or submission)
        wait_until("dette après panique", 5, || temp_termination_debt() >= 3);
        wait_until("quatrième réponse", 5, || {
            delivered.load(Ordering::SeqCst) == 4
        });
        TAIL_HOLD.store(false, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(300));
        let debt = temp_termination_debt();
        println!("DETTE-TERMINAISON dette={debt} global_engagé={} local={} acq={} rest={} joins={} collecteur_mort={}", wait_threads_in_use() - base, g.temp_threads(), fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0, fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0, fault::TEMP_JOINED.load(Ordering::SeqCst) - join0, REAPER_DEAD.load(Ordering::SeqCst));
        assert!(REAPER_DEAD.load(Ordering::SeqCst));
        // Even after the threads terminate: never returned nor reallocated, counted exactly.
        assert_eq!(
            (g.temp_threads(), wait_threads_in_use() - base),
            (debt, debt),
            "capacités conservées = dette"
        );
        assert_eq!(
            fault::TEMP_RELEASED.load(Ordering::SeqCst),
            rel0,
            "aucune restitution"
        );
        // No more admission or creation: explicit refusal, not executed; the debt no longer grows.
        let t0 = SPAWN_TRACE.with(|t| t.0.get());
        // Ceilings widened: only the collector liveness check can refuse (discriminating witness).
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(64, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 64, Ordering::SeqCst);
        let refused = Arc::new(Mutex::new(None::<String>));
        let r2 = refused.clone();
        e.spawn_wait(
            &CancelGate::new(),
            |_| Ok(1u8),
            move |r| *r2.lock().unwrap() = Some(r.err().map(|x| x.to_string()).unwrap_or_default()),
        );
        assert!(
            refused
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|m| m.contains("thread collector")),
            "refus par collecteur mort, synchrone"
        );
        assert_eq!(
            (SPAWN_TRACE.with(|t| t.0.get()), temp_termination_debt()),
            (t0, debt)
        );
        // Direct mode does not allow this call from a test thread (family of historical direct failures): covered by TB1/TB2.
        assert!(
            std::env::var_os("SOLID_ENGINE_REACTOR_DIRECT").is_some() || e.stats(None).is_ok(),
            "opération sans thread servie"
        );
        e.shutdown();
        assert_eq!(
            wait_threads_in_use() - base,
            debt,
            "l'arrêt du moteur ne restitue pas la dette"
        );
        // Test cleanup only: the debt is a permanent process state, reset here so as not to skew the other witnesses.
        WAIT_THREADS.fetch_sub(debt, Ordering::SeqCst);
    }

    /// D1014: thread panic (capacity returned after `join`, indeterminate reply), then connection disappearance and engine
    /// shutdown while threads are still alive: capacities kept, no deadlock, exact return.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_panic_owner_death_and_shutdown() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        e.spawn_wait(&CancelGate::new(), |_| Ok(0u8), |_| {});
        wait_until("échauffement", 5, || wait_threads_in_use() == 0);
        let base = wait_threads_in_use();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(3, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 3, Ordering::SeqCst);
        let join0 = fault::TEMP_JOINED.load(Ordering::SeqCst);
        let (acq0, rel0) = (
            fault::TEMP_ACQUIRED.load(Ordering::SeqCst),
            fault::TEMP_RELEASED.load(Ordering::SeqCst),
        );
        // Panique.
        let gate = CancelGate::new();
        fault::TEMP_THREAD_PANIC.store(true, Ordering::SeqCst);
        let got = Arc::new(Mutex::new(None::<ErrorCode>));
        let g2 = got.clone();
        e.spawn_wait(
            &gate,
            |_| Ok(1u8),
            move |r| *g2.lock().unwrap() = r.err().map(|x| x.code),
        );
        wait_until("réponse de panique", 5, || got.lock().unwrap().is_some());
        assert_eq!(*got.lock().unwrap(), Some(ErrorCode::Internal));
        wait_until("restitution après panique", 5, || {
            wait_threads_in_use() == base && gate.temp_threads() == 0
        });
        assert_eq!(fault::TEMP_JOINED.load(Ordering::SeqCst) - join0, 1);
        // Connection disappearance and engine shutdown, threads held.
        TAIL_HOLD.store(true, Ordering::SeqCst);
        let weak = Arc::downgrade(&gate);
        for _ in 0..3 {
            e.spawn_wait(&gate, |_| Ok(1u8), |_| {});
        }
        wait_until("threads retenus", 5, || {
            TEMP_ALIVE.load(Ordering::SeqCst) >= 3
        });
        drop(gate);
        assert!(
            weak.upgrade().is_some_and(|g| g.temp_threads() == 3),
            "le porteur de terminaison conserve la porte et le quota local"
        );
        e.shutdown();
        assert_eq!(
            wait_threads_in_use(),
            base + 3,
            "l'arrêt du moteur ne restitue rien avant la terminaison"
        );
        TAIL_HOLD.store(false, Ordering::SeqCst);
        wait_until("restitution après arrêt", 5, || {
            wait_threads_in_use() == base
        });
        wait_until("porte libérée", 5, || weak.upgrade().is_none());
        assert_eq!(
            (
                fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0,
                fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0
            ),
            (4, 4)
        );
    }

    /// Number of OS threads of the process (Linux only).
    #[cfg(feature = "snapshot-fault-injection")]
    fn os_threads() -> Option<usize> {
        std::fs::read_dir("/proc/self/task").ok().map(|d| d.count())
    }

    #[test]
    fn c3_wait_capacity_is_bounded() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine1();
        let held: Vec<_> = (0..MAX_WAIT_THREADS)
            .map(|_| WaitSlot::acquire().expect("capacité"))
            .collect();
        assert!(WaitSlot::acquire().is_none());
        let (tx, rx) = std::sync::mpsc::channel();
        e.spawn_claim_wait(1, 1000, 1000, CancelGate::new(), move |r| {
            let _ = tx.send(r);
        });
        let err = rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .expect_err("refusée");
        assert_eq!(err.code, ErrorCode::Overloaded);
        assert!(err.is_not_executed());
        drop(held);
        assert_eq!(wait_threads_in_use(), 0);
        e.shutdown();
    }
}
