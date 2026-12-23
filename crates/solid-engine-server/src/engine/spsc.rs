//! Experimental integration of SPSC lanes (G3-b2, D1169–D1196). Disabled by default: enabled only at startup
//! (`SOLID_ENGINE_SPSC=1`, Linux, non-direct reactors) or by `Engine::start_experimental_spsc`.
//!
//! Model: one lane per (producer reactor, Channel shard) pair. The reactor thread is the sole producer of its
//! lanes; the shard thread is the sole consumer. Five eligible commands (Push, Ack, Nack, Extend, Claim):
//! every other command stays MPSC.
//!
//! Inter-source ordering (D2, lane-local boundary, no sequencer or global lock):
//! - SPSC → MPSC: before an MPSC command from the same reactor to the same shard (or before a multi-shard request),
//!   the producer deposits in the mailbox a `Barrier{lane, epoch, frontier = publications}` if there are uncovered
//!   publications. The shard applies (`apply_cmd`, synchronous) the lane's commands up to the frontier before the
//!   next command: the frontier attests APPLICATION, not mere slot consumption.
//! - MPSC → SPSC: on each turn, the shard extracts a bounded snapshot of the lanes BEFORE reading the mailbox and only applies it
//!   after exhausting the mailbox (or consuming at least its capacity, which covers everything present at
//!   the snapshot). An MPSC command sent before the publication of an SPSC command from the same producer is therefore applied
//!   before it.
//!
//! No ordering relation is invented between independent producers.

use super::{refuse_cmd, Cmd, EngineError, SendResult};
use solid_spsc::{Consumer, Producer, PushError, WakeGate};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::Arc;

/// Commands extracted per lane and per turn (local bound; no global draining).
pub(super) const B_LANE: usize = 64;

static NEXT_EPOCH: AtomicU64 = AtomicU64::new(1);

/// Qualification counters (D1193): present only with the `spsc-stats` feature.
#[cfg(feature = "spsc-stats")]
pub mod stats {
    use std::sync::atomic::{AtomicU64, Ordering};
    pub static SPSC_CMDS: AtomicU64 = AtomicU64::new(0);
    pub static MPSC_CMDS: AtomicU64 = AtomicU64::new(0);
    pub static FULL: AtomicU64 = AtomicU64::new(0);
    pub static WAKES: AtomicU64 = AtomicU64::new(0);
    pub static BARRIERS: AtomicU64 = AtomicU64::new(0);
    pub static CAUSAL_DRAINED: AtomicU64 = AtomicU64::new(0);
    pub static SNAPSHOT_APPLIED: AtomicU64 = AtomicU64::new(0);
    /// (spsc, mpsc, full, wakes, barriers, causal drains, applied via snapshot)
    pub fn snapshot() -> [u64; 7] {
        [
            &SPSC_CMDS,
            &MPSC_CMDS,
            &FULL,
            &WAKES,
            &BARRIERS,
            &CAUSAL_DRAINED,
            &SNAPSHOT_APPLIED,
        ]
        .map(|a| a.load(Ordering::Relaxed))
    }
}
#[cfg(feature = "spsc-stats")]
macro_rules! stat {
    ($n:ident, $v:expr) => {
        stats::$n.fetch_add($v as u64, Ordering::Relaxed)
    };
}
#[cfg(not(feature = "spsc-stats"))]
macro_rules! stat {
    ($n:ident, $v:expr) => {
        ()
    };
}

/// Activation options (explicit, fixed at startup).
#[derive(Clone, Copy, Debug)]
pub struct SpscOpts {
    /// Number of producers (reactors).
    pub producers: usize,
    /// 256, 512 or 1024.
    pub slots: usize,
}

pub(super) fn eligible(cmd: &Cmd) -> bool {
    matches!(
        cmd,
        Cmd::Push(..) | Cmd::Ack(..) | Cmd::Nack(..) | Cmd::Extend(..) | Cmd::Claim { .. }
    )
}

// ---------------------------------------------------------------- producer side

pub(super) struct LaneProd {
    p: Producer<Cmd>,
    gate: Arc<WakeGate>,
    tx: SyncSender<Cmd>,
    lane: u32,
    epoch: u64,
    /// Publications covered by a `Barrier` already deposited.
    barriered: u64,
}

impl LaneProd {
    /// Deposits a `Barrier` if publications are not covered. Failure (mailbox full/closed): nothing more is published.
    fn fence(&mut self) -> Result<(), TrySendError<()>> {
        if cfg!(feature = "mut_spsc_no_barrier") {
            return Ok(());
        }
        let f = self.p.published_total();
        if f <= self.barriered {
            return Ok(());
        }
        match self.tx.try_send(Cmd::Barrier {
            lane: self.lane,
            epoch: self.epoch,
            frontier: f,
        }) {
            Ok(()) => {
                self.barriered = f;
                stat!(BARRIERS, 1);
                Ok(())
            }
            Err(TrySendError::Full(_)) => Err(TrySendError::Full(())),
            Err(TrySendError::Disconnected(_)) => Err(TrySendError::Disconnected(())),
        }
    }
}

/// Lanes of a reactor, indexed by shard (`None`: shard without a lane).
pub(super) struct ProducerSide {
    pub(super) by_shard: Vec<Option<LaneProd>>,
}

thread_local! {
    static PROD: RefCell<Option<ProducerSide>> = const { RefCell::new(None) };
}

pub(super) fn install(side: ProducerSide) {
    PROD.with(|c| *c.borrow_mut() = Some(side));
}

pub(super) fn uninstall() {
    PROD.with(|c| *c.borrow_mut() = None);
}

/// Send to the mailbox of shard `shard` (`tx`), via the current thread's lane if it exists and the command is eligible.
/// No automatic fallback: a full or closed lane refuses (command returned by value, not admitted).
pub(super) fn send(shard: usize, tx: &SyncSender<Cmd>, cmd: Cmd) -> SendResult {
    PROD.with(|c| {
        let mut b = c.borrow_mut();
        let lane = b
            .as_mut()
            .and_then(|s| s.by_shard.get_mut(shard))
            .and_then(|l| l.as_mut());
        let Some(l) = lane else {
            #[cfg(feature = "spsc-test-hooks")]
            let tag = super::spsc_hooks::kind_of(&cmd);
            #[cfg(feature = "spsc-test-hooks")]
            let pre = super::spsc_hooks::tick();
            let r = tx.try_send(cmd);
            #[cfg(feature = "spsc-test-hooks")]
            if r.is_ok() {
                super::spsc_hooks::record_at(
                    pre,
                    super::spsc_hooks::STAGE_PUB_MAILBOX,
                    0,
                    tag.0,
                    tag.1,
                );
            }
            return r.map_err(Box::new);
        };
        #[cfg(feature = "spsc-test-hooks")]
        let tag = super::spsc_hooks::kind_of(&cmd);
        #[cfg(feature = "spsc-test-hooks")]
        let pre = super::spsc_hooks::tick();
        if eligible(&cmd) {
            match l.p.try_push(cmd) {
                Ok(()) => {
                    stat!(SPSC_CMDS, 1);
                    #[cfg(feature = "spsc-test-hooks")]
                    super::spsc_hooks::record_at(
                        pre,
                        super::spsc_hooks::STAGE_PUB_LANE,
                        0,
                        tag.0,
                        tag.1,
                    );
                    l.gate.after_publish(|| {
                        stat!(WAKES, 1);
                        tx.try_send(Cmd::LaneWake).is_ok()
                    });
                    Ok(())
                }
                Err(PushError::Full(c)) => {
                    stat!(FULL, 1);
                    #[cfg(feature = "spsc-test-hooks")]
                    super::spsc_hooks::record_at(
                        pre,
                        super::spsc_hooks::STAGE_FULL,
                        0,
                        tag.0,
                        tag.1,
                    );
                    Err(Box::new(TrySendError::Full(c)))
                }
                Err(PushError::Closed(c)) => Err(Box::new(TrySendError::Disconnected(c))),
            }
        } else {
            stat!(MPSC_CMDS, 1);
            match l.fence() {
                Ok(()) => {
                    let r = tx.try_send(cmd);
                    #[cfg(feature = "spsc-test-hooks")]
                    if r.is_ok() {
                        super::spsc_hooks::record_at(
                            pre,
                            super::spsc_hooks::STAGE_PUB_MAILBOX,
                            0,
                            tag.0,
                            tag.1,
                        );
                    }
                    r.map_err(Box::new)
                }
                Err(TrySendError::Full(())) => Err(Box::new(TrySendError::Full(cmd))),
                Err(TrySendError::Disconnected(())) => {
                    Err(Box::new(TrySendError::Disconnected(cmd)))
                }
            }
        }
    })
}

/// Covers all of the current thread's publications with one `Barrier` per relevant shard: multi-shard requests,
/// continuations and temporary threads (`gated_wait`), which cannot write into a lane. Without a lane: no effect.
/// Failure: non-admission of the calling request (nothing else is sent).
pub(super) fn fence_all() -> Result<(), TrySendError<()>> {
    PROD.with(|c| {
        let mut b = c.borrow_mut();
        let Some(side) = b.as_mut() else {
            return Ok(());
        };
        for l in side.by_shard.iter_mut().flatten() {
            l.fence()?;
        }
        Ok(())
    })
}

// ---------------------------------------------------------------- consumer side

pub(super) struct LaneCons {
    c: Consumer<Cmd>,
    lane: u32,
    epoch: u64,
    /// Snapshot: extracted from the lane, not yet applied (lane FIFO).
    buf: VecDeque<Cmd>,
    /// Lane commands already applied (causal position; distinct from physical consumption `popped`).
    applied: u64,
}

pub(super) struct LaneSet {
    pub(super) gate: Arc<WakeGate>,
    lanes: Vec<LaneCons>,
    consumed_since_snapshot: usize,
    hold_limit: usize,
}

impl LaneSet {
    pub(super) fn has_work(&self) -> bool {
        self.lanes
            .iter()
            .any(|l| !l.buf.is_empty() || l.c.has_work())
    }

    fn has_buffered(&self) -> bool {
        self.lanes.iter().any(|l| !l.buf.is_empty())
    }

    /// Bounded snapshot of the lanes, to be taken BEFORE reading the mailbox. No effect while a snapshot remains to be applied.
    pub(super) fn snapshot(&mut self) {
        if self.has_buffered() {
            return;
        }
        self.consumed_since_snapshot = 0;
        for l in &mut self.lanes {
            for _ in 0..B_LANE {
                match l.c.try_pop() {
                    Some(cmd) => {
                        #[cfg(feature = "spsc-test-hooks")]
                        {
                            let (k, id) = super::spsc_hooks::kind_of(&cmd);
                            super::spsc_hooks::record(super::spsc_hooks::STAGE_CONSUME, 1, k, id);
                        }
                        l.buf.push_back(cmd)
                    }
                    None => break,
                }
            }
        }
    }

    pub(super) fn note_mailbox(&mut self, n: usize) {
        self.consumed_since_snapshot += n;
    }

    /// The snapshot can be applied: mailbox exhausted, or read enough to have covered everything that preceded the snapshot.
    pub(super) fn release_due(&self, mailbox_exhausted: bool) -> bool {
        self.has_buffered()
            && (mailbox_exhausted || self.consumed_since_snapshot >= self.hold_limit)
    }

    /// Applies the snapshot, lane by lane, in FIFO order. Returns true if a command requested shutdown.
    pub(super) fn apply_buffered(&mut self, mut apply: impl FnMut(Cmd) -> bool) -> bool {
        let mut stop = false;
        for l in &mut self.lanes {
            while let Some(cmd) = l.buf.pop_front() {
                l.applied += 1;
                stop |= apply(cmd);
                stat!(SNAPSHOT_APPLIED, 1);
            }
        }
        stop
    }

    /// D2: applies the lane's commands up to the frontier before any following mailbox command.
    /// Different epoch (lane recreated): the frontier is not comparable, conservative draining bounded by one capacity.
    pub(super) fn barrier(
        &mut self,
        lane: u32,
        epoch: u64,
        frontier: u64,
        mut apply: impl FnMut(Cmd) -> bool,
    ) -> bool {
        let Some(l) = self.lanes.iter_mut().find(|l| l.lane == lane) else {
            return false;
        };
        let mut stop = false;
        if l.epoch == epoch {
            // The frontier attests APPLICATION: the snapshot (physically consumed, not applied) counts only up to it.
            while l.applied < frontier {
                let Some(cmd) = l.buf.pop_front() else { break };
                l.applied += 1;
                stop |= apply(cmd);
                stat!(CAUSAL_DRAINED, 1);
            }
            if l.applied < frontier {
                let n = l.c.drain_until(frontier, |cmd| stop |= apply(cmd));
                l.applied += n;
                stat!(CAUSAL_DRAINED, n);
            }
        } else {
            while let Some(cmd) = l.buf.pop_front() {
                l.applied += 1;
                stop |= apply(cmd);
                stat!(CAUSAL_DRAINED, 1);
            }
            let mut n = 0;
            while n < super::SPSC_STALE_EPOCH_BOUND {
                match l.c.try_pop() {
                    Some(cmd) => {
                        l.applied += 1;
                        stop |= apply(cmd);
                        n += 1;
                    }
                    None => break,
                }
            }
            stat!(CAUSAL_DRAINED, n);
        }
        stop
    }

    /// Shutdown: seals each lane then refuses, by value and in order, everything that was not applied
    /// (snapshot included). Proven non-execution: none of these commands touched the shard.
    pub(super) fn close_and_refuse(&mut self, e: &EngineError) {
        for l in &mut self.lanes {
            let guard = |cmd: Cmd| {
                let r =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| refuse_cmd(cmd, e)));
                if let Err(p) = r {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(p)));
                }
            };
            while let Some(cmd) = l.buf.pop_front() {
                guard(cmd);
            }
            l.c.close_and_drain(guard);
        }
    }
}

/// Creates the lanes (reactor × shard): one `LaneSet` per shard and one `ProducerSide` per reactor. `txs[s]`: mailbox of shard `s`.
pub(super) fn build(
    opts: SpscOpts,
    txs: &[SyncSender<Cmd>],
    mailbox_capacity: usize,
) -> Result<(Vec<LaneSet>, Vec<ProducerSide>), String> {
    if opts.producers == 0 || txs.is_empty() {
        return Err("SPSC: aucun producteur ou aucun shard".into());
    }
    solid_spsc::plan::<Cmd>(opts.producers, txs.len(), opts.slots)
        .map_err(|e| format!("SPSC: capacité refusée avant admission: {e:?}"))?;
    let mut sets: Vec<LaneSet> = Vec::new();
    let mut sides: Vec<ProducerSide> = (0..opts.producers)
        .map(|_| ProducerSide {
            by_shard: Vec::new(),
        })
        .collect();
    for (s, tx) in txs.iter().enumerate() {
        let gate = Arc::new(WakeGate::default());
        let mut lanes = Vec::new();
        for (p, side) in sides.iter_mut().enumerate() {
            let (prod, cons) =
                solid_spsc::channel::<Cmd>(opts.slots).map_err(|e| format!("SPSC: {e:?}"))?;
            let lane = (p * txs.len() + s) as u32;
            let epoch = NEXT_EPOCH.fetch_add(1, Ordering::Relaxed);
            side.by_shard.push(Some(LaneProd {
                p: prod,
                gate: gate.clone(),
                tx: tx.clone(),
                lane,
                epoch,
                barriered: 0,
            }));
            lanes.push(LaneCons {
                c: cons,
                lane,
                epoch,
                buf: VecDeque::with_capacity(B_LANE),
                applied: 0,
            });
        }
        sets.push(LaneSet {
            gate,
            lanes,
            consumed_since_snapshot: 0,
            hold_limit: mailbox_capacity + super::MAX_BATCH,
        });
    }
    Ok((sets, sides))
}
