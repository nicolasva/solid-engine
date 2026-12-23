//! Producer handle: bounded insertion, refusal by value, consumer wake-up on the empty to non-empty transition.

use std::sync::mpsc::TrySendError;
use std::sync::Arc;

use crate::queue::Queue;

pub struct Sender<T> {
    queue: Arc<Queue<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Sender {
            queue: self.queue.clone(),
        }
    }
}

impl<T> Sender<T> {
    pub(crate) fn new(queue: Arc<Queue<T>>) -> Self {
        Sender { queue }
    }

    /// Inserts `item`, or hands it back: `Disconnected` if the mailbox is closed, not yet opened or poisoned,
    /// `Full` at capacity (closed wins over full).
    pub fn push(&self, item: T) -> Result<(), TrySendError<T>> {
        // Poisoned mutex: the item is refused, never accepted in an unknown state.
        let Ok(mut q) = self.queue.state.lock() else {
            return Err(TrySendError::Disconnected(item));
        };
        if q.dead {
            return Err(TrySendError::Disconnected(item));
        }
        if q.items.len() >= self.queue.capacity {
            return Err(TrySendError::Full(item));
        }
        let was_empty = q.items.is_empty();
        q.items.push(item);
        drop(q);
        if was_empty {
            self.queue.wakeup.signal();
        }
        Ok(())
    }

    /// Validation only: the consumer's descriptor is no longer signaled (the consumer then only wakes by polling).
    #[cfg(feature = "fault-injection")]
    pub fn suppress_wakeup(&self, on: bool) {
        self.queue.wakeup.suppress(on);
    }
}
