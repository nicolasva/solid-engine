//! Writing of a snapshot file: encoding (header and checksum, without copying the state) and temporary file.

use crate::{checksum, format};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Header and checksum of a snapshot; the state is written as is between the two.
pub struct Encoded {
    head: Vec<u8>,
    crc: u32,
}

/// Encodes the header and the checksum of snapshot `seq` of shard `shard_id`.
pub fn encode(shard_id: u16, seq: u64, state: &[u8]) -> Encoded {
    let head = format::head(shard_id, seq, state.len());
    let crc = checksum::compute(&head, state);
    Encoded { head, crc }
}

/// Snapshot written to its temporary file, not yet published. The file stays open until the value is dropped.
pub struct TmpSnapshot {
    file: File,
    tmp: PathBuf,
    path: PathBuf,
}

impl TmpSnapshot {
    /// Creates (or truncates) the temporary file of snapshot `seq` in `dir` and writes header, state and checksum.
    pub fn write(dir: &Path, seq: u64, enc: &Encoded, state: &[u8]) -> io::Result<Self> {
        let tmp = dir.join(format::tmp_name(seq));
        let mut file = File::create(&tmp)?;
        // Same byte-for-byte content as a single buffer, without copying `state`.
        file.write_all(&enc.head)?;
        file.write_all(state)?;
        file.write_all(&enc.crc.to_le_bytes())?;
        Ok(Self {
            file,
            tmp,
            path: dir.join(format::name(seq)),
        })
    }

    /// `sync_all` of the temporary file.
    pub fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    /// Publishes the snapshot under its final name (atomic `rename`); the durability of the directory entry is up
    /// to the caller.
    pub fn rename(&self) -> io::Result<()> {
        fs::rename(&self.tmp, &self.path)
    }
}
