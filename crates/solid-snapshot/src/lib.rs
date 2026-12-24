//! Atomic snapshots of a [SolidEngine](https://github.com/nicolasva/solid-engine) shard.
//!
//! - [`mod@format`] / [`checksum`]: `snap-<seq>.snap` files
//!   `magic [8] | shard_id u16 | seq u64 | state_len u64 | state | crc32 u32` (little-endian; the CRC covers the
//!   header and the state);
//! - [`writer`]: encoding and temporary file; [`reader`]: strict reading;
//! - [`publication`]: publication off the writer thread (temporary file, `sync_all`, `rename`, directory sync stamped
//!   by the WAL proof clock), validation boundaries and diagnostic variants;
//! - [`retention`]: which snapshots and WAL segments a durable snapshot makes unnecessary.
//!
//! The state encoding belongs to the caller.

pub mod checksum;
pub mod format;
pub mod publication;
pub mod reader;
pub mod retention;
pub mod writer;

pub use publication::SnapshotJob;
pub use reader::ReadError;
