//! Consumer endpoint: reading of published slots, final seal and drains.

use std::marker::PhantomData;
use std::ptr;

use crate::ring::{Lane, SEAL};
use crate::sync::{Arc, Ordering};

pub struct Consumer<T> {
    lane: Arc<Lane<T>>,
    popped: u64,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

impl<T> Consumer<T> {
    pub(crate) fn new(lane: Arc<Lane<T>>) -> Self {
        Consumer {
            lane,
            popped: 0,
            _not_sync: PhantomData,
        }
    }

    pub fn try_pop(&mut self) -> Option<T> {
        let lane = &*self.lane;
        let h = lane.head.0.load(Ordering::Relaxed);
        #[cfg(feature = "mut_read_before_publish")]
        let t = lane.tail.0.load(Ordering::Relaxed);
        #[cfg(not(feature = "mut_read_before_publish"))]
        let t = lane.tail.0.load(Ordering::Acquire);
        if (t >> 1) == h {
            return None;
        }
        let idx = (h & (lane.cap - 1)) as usize;
        let next = (h + 1) & lane.mask;
        #[cfg(feature = "mut_early_reuse")]
        lane.head.0.store(next, Ordering::Release);
        // SAFETY: (tail_pos != head) read with Acquire => the slot is published and exclusive to the consumer until head++.
        let v = lane.slots[idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
        #[cfg(not(feature = "mut_early_reuse"))]
        lane.head.0.store(next, Ordering::Release);
        self.popped += 1;
        Some(v)
    }

    /// Is there a visible published command? (used for the re-check before sleeping)
    pub fn has_work(&self) -> bool {
        let lane = &*self.lane;
        (lane.tail.0.load(Ordering::Acquire) >> 1) != lane.head.0.load(Ordering::Relaxed)
    }

    /// Seals permanently, then resolves each command published before the seal, in FIFO order.
    /// Physical / business separation: `resolve` carries the business resolution; this module only transfers responsibility.
    pub fn close_and_drain(&mut self, mut resolve: impl FnMut(T)) {
        let sealed = self.lane.tail.0.fetch_or(SEAL, Ordering::AcqRel) >> 1;
        while self.lane.head.0.load(Ordering::Relaxed) != sealed {
            match self.try_pop() {
                Some(v) => resolve(v),
                None => break,
            }
        }
    }

    /// Drains up to the `frontier` boundary (publication counter): D2. Returns the number of commands resolved.
    pub fn drain_until(&mut self, frontier: u64, mut resolve: impl FnMut(T)) -> u64 {
        let mut n = 0;
        while self.popped < frontier {
            match self.try_pop() {
                Some(v) => {
                    resolve(v);
                    n += 1;
                }
                None => break,
            }
        }
        n
    }
}

impl<T> Drop for Consumer<T> {
    fn drop(&mut self) {
        // Physical destruction only: the remaining commands are destroyed; the engine must use `close_and_drain` beforehand.
        self.close_and_drain(drop);
    }
}
