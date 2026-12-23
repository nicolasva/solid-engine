//! Snapshot file format (little-endian): `magic [8] | shard_id u16 | seq u64 | state_len u64 | state | crc32 u32`.
//! A snapshot covering the records up to `seq` is named `snap-<seq>.snap` and written via `snap-<seq>.snap.tmp`.

use std::io;
use std::path::{Path, PathBuf};

/// Snapshot header magic.
pub const MAGIC: &[u8; 8] = b"SESNAP\0\x02";

/// Length of the header: magic, shard, sequence, state length.
pub const HEAD_LEN: usize = 26;

/// Name of the snapshot covering the records up to `seq`.
pub fn name(seq: u64) -> String {
    format!("snap-{seq:020}.snap")
}

/// Temporary file of snapshot `seq` (never visible: an interrupted write leaves only this name).
pub(crate) fn tmp_name(seq: u64) -> String {
    format!("{}.tmp", name(seq))
}

/// Snapshots of `dir`, sorted by sequence.
pub fn list(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    solid_wal::segment::list_numbered(dir, "snap-", ".snap")
}

/// Header of snapshot `seq` of shard `shard_id` for a state of `state_len` bytes.
pub(crate) fn head(shard_id: u16, seq: u64, state_len: usize) -> Vec<u8> {
    let mut head = Vec::with_capacity(32);
    head.extend_from_slice(MAGIC);
    head.extend_from_slice(&shard_id.to_le_bytes());
    head.extend_from_slice(&seq.to_le_bytes());
    head.extend_from_slice(&(state_len as u64).to_le_bytes());
    head
}
