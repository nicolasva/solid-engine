//! Wake-up gateway (D1153) between the producers of the lanes and a sleeping consumer.

#[cfg(not(feature = "mut_no_fence"))]
use crate::sync::fence;
use crate::sync::{AtomicBool, Ordering};

/// The producer NEVER returns `pending`; the consumer returns it after every mailbox read.
pub struct WakeGate {
    sleeping: AtomicBool,
    pending: AtomicBool,
}

impl Default for WakeGate {
    fn default() -> Self {
        WakeGate {
            sleeping: AtomicBool::new(false),
            pending: AtomicBool::new(false),
        }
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
