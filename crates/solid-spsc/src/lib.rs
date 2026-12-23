//! Minimal SPSC lane (G3-b1, D1144–D1149). No dependency on the business engine.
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

mod cacheline;
mod consumer;
mod producer;
mod ring;
mod wakeup;

pub use consumer::Consumer;
#[cfg(feature = "test-hooks")]
pub use producer::PANIC_BEFORE_CAS;
pub use producer::{Producer, PushError};
pub use ring::{
    channel, channel_with, plan, CapacityError, ConfigError, DEFAULT_SLOTS, MAX_BYTES, MAX_LANES,
};
pub use wakeup::WakeGate;

/// Synchronization primitives: `std` in production, `loom` models under `--cfg loom` (tests/loom_spsc.rs).
mod sync {
    #[cfg(all(loom, not(feature = "mut_no_fence")))]
    pub(crate) use loom::sync::atomic::fence;
    #[cfg(loom)]
    pub(crate) use loom::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    #[cfg(loom)]
    pub(crate) use loom::sync::Arc;
    #[cfg(all(not(loom), not(feature = "mut_no_fence")))]
    pub(crate) use std::sync::atomic::fence;
    #[cfg(not(loom))]
    pub(crate) use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    #[cfg(not(loom))]
    pub(crate) use std::sync::Arc;

    #[cfg(not(loom))]
    pub(crate) struct Cell<T>(std::cell::UnsafeCell<T>);
    #[cfg(not(loom))]
    impl<T> Cell<T> {
        pub(crate) fn new(v: T) -> Self {
            Cell(std::cell::UnsafeCell::new(v))
        }
        pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }

    #[cfg(loom)]
    pub(crate) struct Cell<T>(loom::cell::UnsafeCell<T>);
    #[cfg(loom)]
    impl<T> Cell<T> {
        pub(crate) fn new(v: T) -> Self {
            Cell(loom::cell::UnsafeCell::new(v))
        }
        pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            self.0.with_mut(f)
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Debug)]
    struct Tracked(Arc<AtomicUsize>);
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn invalid_configuration_is_rejected() {
        assert_eq!(
            channel::<u8>(0).err(),
            Some(ConfigError::CapacityNotPowerOfTwo)
        );
        assert_eq!(
            channel::<u8>(3).err(),
            Some(ConfigError::CapacityNotPowerOfTwo)
        );
        assert_eq!(channel_with::<u8>(4, 2).err(), Some(ConfigError::PosBits));
        assert_eq!(channel_with::<u8>(4, 64).err(), Some(ConfigError::PosBits));
    }

    #[test]
    fn fifo_and_full_return_the_value() {
        let (mut p, mut c) = channel::<u32>(2).unwrap();
        p.try_push(1).unwrap();
        p.try_push(2).unwrap();
        assert_eq!(p.try_push(3), Err(PushError::Full(3)));
        assert_eq!(
            (c.try_pop(), c.try_pop(), c.try_pop()),
            (Some(1), Some(2), None)
        );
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
        p.try_push(100).unwrap();
        // D2 frontier after wraparound: exactly the command published beyond the 100 already consumed.
        assert_eq!(c.drain_until(p.published_total(), drop), 1);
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
        drop(p);
        drop(c);
        assert_eq!(drops.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn rejected_push_after_seal_gives_the_value_back_without_dropping_it() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, mut c) = channel::<Tracked>(2).unwrap();
        c.close_and_drain(drop);
        let Err(PushError::Closed(v)) = p.try_push(Tracked(drops.clone())) else {
            panic!("attendu Closed")
        };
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
