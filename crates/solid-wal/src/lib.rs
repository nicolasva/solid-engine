//! Segmented write-ahead log of a [SolidEngine](https://github.com/nicolasva/solid-engine) shard.
//!
//! - [`record`] / [`checksum`]: record framing (little-endian)
//!   `payload_length u32 | version u8 | record_type u8 | shard_id u16 | seq u64 | job_id u128 | payload | crc32 u32`
//!   (the CRC covers the header and the payload);
//! - [`segment`]: `wal-<first_seq>.log` files (`SEWAL` header, then records) and their crash-safe creation;
//! - [`reader`]: strict reading (Q-C10: no doubtful tail is repaired automatically) and structural
//!   classification of the segments a snapshot makes unnecessary;
//! - [`writer`] / [`group_commit`]: the single writer of a shard; a batch is encoded and written in one `write`;
//! - [`rotation`]: rotation of the active segment (snapshot threshold, safety ceiling);
//! - [`sync`]: `fsync` of the active segment, directory synchronization and its proof clock;
//! - [`fault`] / [`trace`]: validation hooks (features, never in production) and phase diagnostics.
//!
//! Payload encoding, snapshots and the recovery policy belong to the caller.

pub mod checksum;
pub mod fault;
pub mod group_commit;
pub mod reader;
pub mod record;
pub mod rotation;
pub mod segment;
pub mod sync;
pub mod trace;
pub mod writer;

pub use group_commit::Batch;
pub use rotation::WalRotations;
pub use sync::DirSyncClock;
pub use writer::{SegEvent, SegmentFact, Writer};
