//! Minimal internal SPSC primitive (G3-b1, D1144–D1149). No dependency on the business engine.
//!
//! Contract (S1):
//! - `tail = (pos << 1) | SEAL`; the consumer seals via `fetch_or`; the producer publishes via CAS on `tail`.
//!   Publication and seal are therefore linearized on the same atomic word: no publication after the seal.
//! - The slot is initialized BEFORE the CAS; under an RAII guard (`SlotGuard`). Successful CAS => responsibility transferred.
//!   Refused CAS => the producer takes back exactly its `T` (`Err(Closed(v))`). Panic => the guard destroys `T` once.
//! - Positions modulo `M = 2^pos_bits` (63 at most, 1 bit reserved for the seal). Distance `(tail-head) & (M-1)`.
//! - Endpoints are not `Clone`, not `Sync` (`Send` if `T: Send`), used through `&mut self`.
//!
//! All `unsafe` blocks are marked `SAFETY:` with their precondition.

pub mod capacity;
pub mod sync;

use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr;
#[cfg(not(feature = "mut_no_fence"))]
use sync::fence;
use sync::{Arc, AtomicBool, AtomicU64, Cell, Ordering};

const SEAL: u64 = 1;

/// Size of a lane header (excluding slots), in bytes.
pub fn lane_header_bytes<T>() -> usize {
    std::mem::size_of::<Lane<T>>()
}

#[repr(align(128))]
struct Padded<T>(T);

struct Lane<T> {
    head: Padded<AtomicU64>,
    tail: Padded<AtomicU64>,
    producer_gone: Padded<AtomicBool>,
    slots: Box<[Cell<MaybeUninit<T>>]>,
    cap: u64,
    mask: u64, // M - 1
}

// SAFETY: slot access is arbitrated by head/tail (Release/Acquire); each slot has a single owner at any instant.
unsafe impl<T: Send> Send for Lane<T> {}
unsafe impl<T: Send> Sync for Lane<T> {}

#[derive(Debug, PartialEq, Eq)]
pub enum ConfigError {
    CapacityNotPowerOfTwo,
    PosBits,
}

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

pub struct Consumer<T> {
    lane: Arc<Lane<T>>,
    popped: u64,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

/// Production lane: 63 position bits.
pub fn channel<T>(cap: usize) -> Result<(Producer<T>, Consumer<T>), ConfigError> {
    channel_with(cap, 63)
}

/// Reduced `pos_bits`: exercises the wraparound boundaries (D1148). Requires `2^pos_bits >= 2*cap`.
pub fn channel_with<T>(cap: usize, pos_bits: u32) -> Result<(Producer<T>, Consumer<T>), ConfigError> {
    if cap == 0 || !cap.is_power_of_two() {
        return Err(ConfigError::CapacityNotPowerOfTwo);
    }
    if pos_bits == 0 || pos_bits > 63 || (1u128 << pos_bits) < 2 * cap as u128 {
        return Err(ConfigError::PosBits);
    }
    let slots: Vec<Cell<MaybeUninit<T>>> = (0..cap).map(|_| Cell::new(MaybeUninit::uninit())).collect();
    let lane = Arc::new(Lane {
        head: Padded(AtomicU64::new(0)),
        tail: Padded(AtomicU64::new(0)),
        producer_gone: Padded(AtomicBool::new(false)),
        slots: slots.into_boxed_slice(),
        cap: cap as u64,
        mask: ((1u128 << pos_bits) - 1) as u64,
    });
    Ok((
        Producer { lane: lane.clone(), published: 0, _not_sync: PhantomData },
        Consumer { lane, popped: 0, _not_sync: PhantomData },
    ))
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
pub static PANIC_BEFORE_CAS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

impl<T> Producer<T> {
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
        let mut guard = SlotGuard { lane, idx, armed: true };
        #[cfg(feature = "test-hooks")]
        if PANIC_BEFORE_CAS.load(std::sync::atomic::Ordering::SeqCst) {
            panic!("g3b1: panique injectée entre initialisation et publication");
        }
        // The loop only loops back under the mutant feature `mut_publish_after_seal`.
        loop {
            let new = (((t >> 1) + 1) & lane.mask) << 1 | (t & SEAL);
            match lane.tail.0.compare_exchange(t, new, Ordering::AcqRel, Ordering::Acquire) {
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
                    return Err(if cfg!(feature = "mut_wrong_error") { PushError::Full(v) } else { PushError::Closed(v) });
                }
            }
        }
    }

    /// Number of successful publications (monotonic local counter, serves as the D2 causal boundary).
    pub fn published_total(&self) -> u64 {
        self.published
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        self.lane.producer_gone.0.store(true, Ordering::Release);
    }
}

impl<T> Consumer<T> {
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

    pub fn popped_total(&self) -> u64 {
        self.popped
    }

    pub fn producer_gone(&self) -> bool {
        self.lane.producer_gone.0.load(Ordering::Acquire)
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

impl<T> Drop for Lane<T> {
    fn drop(&mut self) {
        let tail = self.tail.0.load(Ordering::Acquire) >> 1;
        let mut h = self.head.0.load(Ordering::Acquire);
        #[cfg(feature = "mut_double_drop")]
        {
            h = h.saturating_sub(1); // MUTANT: destroys the last already-consumed slot again
        }
        while h != tail {
            let idx = (h & (self.cap - 1)) as usize;
            // SAFETY: `&mut self`: no endpoint left; slots [head, tail) are published and unconsumed.
            let v = self.slots[idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
            drop(v);
            h = (h + 1) & self.mask;
        }
    }
}

/// Wake-up gateway (D1153). The producer NEVER returns `pending`; the consumer returns it after every mailbox read.
pub struct WakeGate {
    sleeping: AtomicBool,
    pending: AtomicBool,
}

impl Default for WakeGate {
    fn default() -> Self {
        WakeGate { sleeping: AtomicBool::new(false), pending: AtomicBool::new(false) }
    }
}

impl WakeGate {
    /// Producer side, after a successful publication. `send` tries to emit the token (bounded mailbox); its failure is ignored.
    pub fn after_publish(&self, send: impl FnOnce() -> bool) {
        #[cfg(not(feature = "mut_no_fence"))]
        fence(Ordering::SeqCst);
        if self.sleeping.load(Ordering::Relaxed) && !self.pending.swap(true, Ordering::AcqRel) {
            let ok = send();
            #[cfg(feature = "mut_producer_returns_pending")]
            if !ok {
                self.pending.store(false, Ordering::Release);
            }
            let _ = ok;
        }
    }

    /// Consumer side: to be called before re-checking the lanes then blocking on the mailbox.
    pub fn prepare_sleep(&self) {
        self.sleeping.store(true, Ordering::Relaxed);
        #[cfg(not(feature = "mut_no_fence"))]
        fence(Ordering::SeqCst);
    }

    /// Giving up on sleeping (work found at the re-check).
    pub fn cancel_sleep(&self) {
        self.sleeping.store(false, Ordering::Relaxed);
    }

    /// After every mailbox read (token, old token or ordinary command): `pending` is ALWAYS returned.
    /// `wake_token` is only consulted by the "design A" mutant (returning `pending` only on a wake-up token).
    pub fn after_mailbox_read_of(&self, wake_token: bool) {
        self.sleeping.store(false, Ordering::Relaxed);
        #[cfg(feature = "mut_producer_returns_pending")]
        if !wake_token {
            return;
        }
        let _ = wake_token;
        #[cfg(not(feature = "mut_consumer_keeps_pending"))]
        self.pending.store(false, Ordering::Release);
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug)]
    struct Tracked(Arc<AtomicUsize>);
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn invalid_configuration_is_rejected() {
        assert_eq!(channel::<u8>(0).err(), Some(ConfigError::CapacityNotPowerOfTwo));
        assert_eq!(channel::<u8>(3).err(), Some(ConfigError::CapacityNotPowerOfTwo));
        assert_eq!(channel_with::<u8>(4, 2).err(), Some(ConfigError::PosBits));
        assert_eq!(channel_with::<u8>(4, 64).err(), Some(ConfigError::PosBits));
    }

    #[test]
    fn fifo_and_full_return_the_value() {
        let (mut p, mut c) = channel::<u32>(2).unwrap();
        p.try_push(1).unwrap();
        p.try_push(2).unwrap();
        assert_eq!(p.try_push(3), Err(PushError::Full(3)));
        assert_eq!((c.try_pop(), c.try_pop(), c.try_pop()), (Some(1), Some(2), None));
        p.try_push(3).unwrap();
        assert_eq!(c.try_pop(), Some(3));
    }

    #[test]
    fn positions_wrap_around_with_small_pos_bits() {
        let (mut p, mut c) = channel_with::<u64>(2, 2).unwrap();
        for i in 0..100 {
            p.try_push(i).unwrap();
            assert!(c.has_work());
            assert_eq!(c.try_pop(), Some(i));
        }
        assert_eq!((p.published_total(), c.popped_total()), (100, 100));
    }

    #[test]
    fn close_and_drain_resolves_in_order_then_refuses_pushes() {
        let (mut p, mut c) = channel::<u32>(4).unwrap();
        for i in 0..3 {
            p.try_push(i).unwrap();
        }
        let mut seen = Vec::new();
        c.close_and_drain(|v| seen.push(v));
        assert_eq!(seen, [0, 1, 2]);
        assert_eq!(p.try_push(9), Err(PushError::Closed(9)));
    }

    #[test]
    fn drain_until_stops_at_the_frontier() {
        let (mut p, mut c) = channel::<u32>(4).unwrap();
        for i in 0..3 {
            p.try_push(i).unwrap();
        }
        let mut seen = Vec::new();
        assert_eq!(c.drain_until(2, |v| seen.push(v)), 2);
        assert_eq!(seen, [0, 1]);
        assert_eq!(c.try_pop(), Some(2));
    }

    #[test]
    fn dropping_the_endpoints_destroys_each_pending_value_once() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, mut c) = channel::<Tracked>(4).unwrap();
        for _ in 0..3 {
            p.try_push(Tracked(drops.clone())).unwrap();
        }
        drop(c.try_pop());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!c.producer_gone());
        drop(p);
        assert!(c.producer_gone());
        drop(c);
        assert_eq!(drops.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn rejected_push_after_seal_gives_the_value_back_without_dropping_it() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, mut c) = channel::<Tracked>(2).unwrap();
        c.close_and_drain(drop);
        let Err(PushError::Closed(v)) = p.try_push(Tracked(drops.clone())) else { panic!("attendu Closed") };
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(v);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn panic_between_init_and_publish_destroys_the_value_once() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, c) = channel::<Tracked>(2).unwrap();
        PANIC_BEFORE_CAS.store(true, Ordering::SeqCst);
        let d = drops.clone();
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = p.try_push(Tracked(d));
        }));
        PANIC_BEFORE_CAS.store(false, Ordering::SeqCst);
        assert!(r.is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!c.has_work());
    }
}
