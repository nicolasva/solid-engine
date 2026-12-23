//! Shared state of a mailbox: items, closing state and wake-up target.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::wakeup::Wakeup;
use crate::{Receiver, Sender};

/// `dead` and the items share the same lock: `dead = true` is the linearization point between insertion and closing.
pub(crate) struct State<T> {
    pub(crate) items: Vec<T>,
    pub(crate) dead: bool,
    /// Read by `open` only (never by `push`): once true (opening or closing), `open` has no effect. A closed
    /// mailbox can therefore never be reopened, without a state machine on the admission path.
    pub(crate) opened: bool,
}

pub(crate) struct Queue<T> {
    pub(crate) state: Mutex<State<T>>,
    pub(crate) capacity: usize,
    pub(crate) wakeup: Wakeup,
}

impl<T> Queue<T> {
    /// Lock that ignores poisoning: opening and closing must remain possible after a panic.
    pub(crate) fn lock_ignoring_poison(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Mailbox of `capacity` items, created closed: it refuses any item (same path as a closed mailbox, no test added
/// in `push`) until its consumer calls [`Receiver::open`].
pub fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let queue = Arc::new(Queue {
        state: Mutex::new(State {
            items: Vec::new(),
            dead: true,
            opened: false,
        }),
        capacity,
        wakeup: Wakeup::new(),
    });
    (Sender::new(queue.clone()), Receiver::new(queue))
}
