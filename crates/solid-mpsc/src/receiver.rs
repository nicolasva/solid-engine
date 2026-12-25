//! Consumer handle: single-use opening, closing, takes.

use std::sync::Arc;

use crate::queue::Queue;

pub struct Receiver<T> {
    queue: Arc<Queue<T>>,
}

/// The mailbox lock is poisoned: a thread panicked while holding it.
#[derive(Debug)]
pub struct Poisoned;

impl<T> Receiver<T> {
    pub(crate) fn new(queue: Arc<Queue<T>>) -> Self {
        Receiver { queue }
    }

    /// Opens admissions; to be called by the consumer once it owns the recovery of the items. Single use: no effect
    /// after an opening or a closing (`seal`, `close_and_drain`).
    pub fn open(&self) {
        let mut q = self.queue.lock_ignoring_poison();
        if !q.opened {
            q.opened = true;
            q.dead = false;
        }
    }

    /// Forbids any new item; those already present remain recoverable by `close_and_drain`.
    /// No callback or allocation: usable from a `Drop` during an unwind.
    pub fn seal(&self) {
        let mut q = self.queue.lock_ignoring_poison();
        q.dead = true;
        q.opened = true;
    }

    /// Seals the mailbox and returns the items it still holds, exactly once: a second call returns an
    /// empty vector. The items are to be finalized by the caller, outside the lock.
    pub fn close_and_drain(&self) -> Vec<T> {
        let mut q = self.queue.lock_ignoring_poison();
        q.dead = true;
        q.opened = true;
        std::mem::take(&mut q.items)
    }

    /// Takes the items received so far, in insertion order, without closing the mailbox.
    pub fn take(&self) -> Result<Vec<T>, Poisoned> {
        let mut q = self.queue.state.lock().map_err(|_| Poisoned)?;
        Ok(std::mem::take(&mut q.items))
    }

    pub fn is_empty(&self) -> bool {
        self.queue.lock_ignoring_poison().items.is_empty()
    }

    /// Descriptor signaled by `push` on each empty to non-empty transition (negative: none). It must stay open as long as a
    /// sender exists: a signal writes 8 bytes to whatever file has this number.
    pub fn set_wake_fd(&self, fd: i32) {
        self.queue.wakeup.set_fd(fd);
    }
}

#[cfg(test)]
mod tests {
    use crate::{channel, Receiver, Sender};
    use std::sync::mpsc::TrySendError;
    use std::sync::Arc;

    fn opened(capacity: usize) -> (Sender<u64>, Receiver<u64>) {
        let (tx, rx) = channel(capacity);
        rx.open();
        (tx, rx)
    }

    fn is_disconnected(r: Result<(), TrySendError<u64>>) -> bool {
        matches!(r, Err(TrySendError::Disconnected(_)))
    }

    /// `open` is single-use; a closed mailbox (before or after opening) never reopens.
    #[test]
    fn unopened_mailbox_refuses_opens_once_and_never_reopens_after_close() {
        let (tx, rx) = channel(4);
        assert!(is_disconnected(tx.push(1)));
        rx.open();
        tx.push(2).unwrap();
        rx.seal();
        rx.open();
        assert!(is_disconnected(tx.push(3)), "rouverte après fermeture");
        assert_eq!(rx.close_and_drain(), [2]);
        // Closed before any opening (consumer never started): final as well.
        let (tx, rx) = channel(4);
        rx.seal();
        rx.open();
        assert!(is_disconnected(tx.push(1)));
    }

    #[test]
    fn seal_keeps_items_and_drain_returns_them_exactly_once() {
        let (tx, rx) = opened(16);
        for i in 1..=3 {
            tx.push(i).unwrap();
        }
        rx.seal();
        rx.seal();
        assert!(is_disconnected(tx.push(9)));
        assert_eq!(rx.close_and_drain(), [1, 2, 3]);
        assert!(rx.close_and_drain().is_empty());
        assert!(is_disconnected(tx.push(9)));
    }

    #[test]
    fn take_keeps_the_mailbox_open() {
        let (tx, rx) = opened(2);
        tx.push(1).unwrap();
        tx.push(2).unwrap();
        assert!(!rx.is_empty());
        assert_eq!(rx.take().unwrap(), [1, 2]);
        assert!(rx.is_empty());
        tx.push(3).unwrap();
        assert_eq!(rx.close_and_drain(), [3]);
    }

    #[test]
    fn closed_wins_over_full() {
        let (tx, rx) = opened(1);
        tx.push(1).unwrap();
        assert_eq!(tx.push(2), Err(TrySendError::Full(2)));
        rx.seal();
        assert!(is_disconnected(tx.push(3)));
        assert_eq!(rx.close_and_drain(), [1]);
    }

    #[test]
    fn refused_item_is_handed_back_to_the_caller() {
        let (tx, rx) = opened(4);
        rx.seal();
        assert_eq!(tx.push(7), Err(TrySendError::Disconnected(7)));
    }

    /// Each accepted `push` is found exactly once (taken or drained); none is accepted after closing.
    #[test]
    fn concurrent_push_and_close_lose_and_duplicate_nothing() {
        for round in 0..1000u64 {
            let (tx, rx) = opened(1 << 16);
            let go = Arc::new(std::sync::Barrier::new(5));
            let pushers: Vec<_> = (0..4u64)
                .map(|t| {
                    let (tx, go) = (tx.clone(), go.clone());
                    std::thread::spawn(move || {
                        go.wait();
                        let mut accepted = Vec::new();
                        for k in 0..2000u64 {
                            let id = t * 1_000_000 + k;
                            match tx.push(id) {
                                Ok(()) => accepted.push(id),
                                Err(TrySendError::Disconnected(_)) => break,
                                Err(TrySendError::Full(_)) => {}
                            }
                        }
                        accepted
                    })
                })
                .collect();
            go.wait();
            for _ in 0..(round % 50) {
                std::hint::spin_loop();
            }
            let mut got = rx.close_and_drain();
            let mut accepted: Vec<u64> = pushers
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect();
            got.sort_unstable();
            accepted.sort_unstable();
            assert_eq!(accepted, got, "tour {round}");
            assert!(rx.close_and_drain().is_empty());
        }
    }

    #[test]
    fn poisoned_mutex_refuses_pushes_and_takes_but_can_still_be_closed() {
        let (tx, rx) = opened(4);
        tx.push(1).unwrap();
        let rx = Arc::new(rx);
        let r = rx.clone();
        let _ = std::thread::spawn(move || {
            let _guard = r.queue.state.lock().unwrap();
            panic!("empoisonnement volontaire");
        })
        .join();
        assert!(rx.queue.state.is_poisoned());
        assert!(is_disconnected(tx.push(2)));
        assert!(rx.take().is_err());
        assert!(!rx.is_empty());
        rx.seal();
        assert_eq!(rx.close_and_drain(), [1]);
    }
}
