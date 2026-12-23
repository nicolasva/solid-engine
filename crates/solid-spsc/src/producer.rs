//! Producer endpoint: initialization under guard, then publication by CAS on `tail`.

use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr;

use crate::ring::{Lane, SEAL};
use crate::sync::{Arc, Ordering};

#[derive(Debug, PartialEq, Eq)]
pub enum PushError<T> {
    /// Lane full: `T` handed back, not published.
    Full(T),
    /// Lane sealed: `T` handed back, not published, final.
    Closed(T),
}

pub struct Producer<T> {
    lane: Arc<Lane<T>>,
    published: u64,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

/// Slot guard: covers the "initialized, not published" interval. If it is dropped armed (panic or early return),
/// it takes back and destroys exactly the slot's `T`.
struct SlotGuard<'a, T> {
    lane: &'a Lane<T>,
    idx: usize,
    armed: bool,
}

impl<T> Drop for SlotGuard<'_, T> {
    fn drop(&mut self) {
        if self.armed && !cfg!(feature = "mut_no_guard") {
            // SAFETY: the slot was initialized by this producer and is not published (armed); the consumer never touches it.
            let v = self.lane.slots[self.idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
            drop(v);
        }
    }
}

#[cfg(feature = "test-hooks")]
pub static PANIC_BEFORE_CAS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

impl<T> Producer<T> {
    pub(crate) fn new(lane: Arc<Lane<T>>) -> Self {
        Producer {
            lane,
            published: 0,
            _not_sync: PhantomData,
        }
    }

    pub fn try_push(&mut self, v: T) -> Result<(), PushError<T>> {
        let lane = &*self.lane;
        let mut t = lane.tail.0.load(Ordering::Acquire);
        if t & SEAL != 0 {
            return Err(PushError::Closed(v));
        }
        let pos = t >> 1;
        let h = lane.head.0.load(Ordering::Acquire);
        if pos.wrapping_sub(h) & lane.mask >= lane.cap {
            return Err(PushError::Full(v));
        }
        let idx = (pos & (lane.cap - 1)) as usize;
        // SAFETY: free slot: (pos - head) mod M < cap, and head observed with Acquire => the consumer has finished reading this slot.
        lane.slots[idx].with_mut(|p| unsafe { ptr::write(p, MaybeUninit::new(v)) });
        let mut guard = SlotGuard {
            lane,
            idx,
            armed: true,
        };
        #[cfg(feature = "test-hooks")]
        if PANIC_BEFORE_CAS.load(std::sync::atomic::Ordering::SeqCst) {
            panic!("g3b1: panique injectée entre initialisation et publication");
        }
        // The loop only loops back under the mutant feature `mut_publish_after_seal`.
        loop {
            let new = (((t >> 1) + 1) & lane.mask) << 1 | (t & SEAL);
            match lane
                .tail
                .0
                .compare_exchange(t, new, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    guard.armed = false;
                    self.published += 1;
                    return Ok(());
                }
                Err(cur) => {
                    if cfg!(feature = "mut_publish_after_seal") {
                        t = cur; // MUTANT: republishes despite the seal
                        continue;
                    }
                    // Only the seal can have changed `tail` (the producer is the sole writer of the position).
                    guard.armed = false;
                    // SAFETY: CAS refused => slot never published, still initialized by us; we take back `T` exactly once.
                    let v = lane.slots[idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
                    return Err(if cfg!(feature = "mut_wrong_error") {
                        PushError::Full(v)
                    } else {
                        PushError::Closed(v)
                    });
                }
            }
        }
    }

    /// Number of successful publications (monotonic local counter, serves as the D2 causal boundary).
    pub fn published_total(&self) -> u64 {
        self.published
    }
}
