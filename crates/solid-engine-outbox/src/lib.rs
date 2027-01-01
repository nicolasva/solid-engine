//! Jobs that an application writes in its own database, in its own transactions, for SolidEngine.
//!
//! Internal: nothing here is a public interface, and it can change at any version.
//!
//! The application inserts a row in the table of its *source*. The *relay* of this source, a thread of the server, gives the row to a shard, which
//! holds its job; it marks the row in the source; then it releases the job, and a worker can receive it. No committed row is lost and no row is
//! admitted twice, whatever stops between two of these steps. The execution of the job stays "at least once", like the one of any other job.

#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub mod command;
#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub mod database;
#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub mod order;
#[cfg(feature = "postgres")]
pub mod postgres;
pub mod reconcile;
pub mod relay;
pub mod settings;
pub mod source;
#[cfg(feature = "sqlite")]
pub mod sqlite;
#[cfg(feature = "postgres")]
mod tls;
