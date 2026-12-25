//! Bounded multi-producer single-consumer mailbox (direct-mode shards of SolidEngine).
//!
//! Contract:
//! - The items and the closing state share a single lock: closing is the linearization point between insertion
//!   and closing; an item accepted by `push` is always found exactly once by `take` or `close_and_drain`.
//! - A mailbox is created closed and opened only once, by its consumer: no item is admitted without a recovery owner,
//!   and a closed mailbox never reopens.
//! - A refused item is handed back by value; a poisoned lock refuses insertions but never prevents closing.
//! - Dropping the `Receiver` does not close the mailbox: the consumer closes it with `seal` or `close_and_drain`, otherwise
//!   `push` keeps accepting items that nobody will take.

mod queue;
mod receiver;
mod sender;
mod wakeup;

pub use queue::channel;
pub use receiver::{Poisoned, Receiver};
pub use sender::Sender;
