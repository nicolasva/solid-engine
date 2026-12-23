//! Strict reading of a snapshot file: header, checksum, shard and length are verified before the state is returned.

use crate::checksum::{self, CRC_LEN};
use crate::format::{HEAD_LEN, MAGIC};
use std::fmt;
use std::fs;
use std::io;
use std::path::Path;

/// Snapshot reading failure.
#[derive(Debug)]
pub enum ReadError {
    Io(io::Error),
    /// Invalid snapshot; the message starts with the path.
    Corrupt(String),
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "snapshot I/O error: {e}"),
            Self::Corrupt(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ReadError {}

impl From<io::Error> for ReadError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Reads snapshot `path` of shard `shard_id`: `(seq, state)`.
pub fn read(path: &Path, shard_id: u16) -> Result<(u64, Vec<u8>), ReadError> {
    let data = fs::read(path)?;
    match parse(&data, shard_id) {
        Ok((seq, state)) => Ok((seq, state.to_vec())),
        Err(what) => Err(ReadError::Corrupt(format!("{}: {what}", path.display()))),
    }
}

/// Validates the bytes of a snapshot of shard `shard_id` (header, checksum, shard, length):
/// `(seq, state)`, or the reason of the refusal.
pub fn parse(data: &[u8], shard_id: u16) -> Result<(u64, &[u8]), &'static str> {
    if data.len() < HEAD_LEN + CRC_LEN || &data[..MAGIC.len()] != MAGIC {
        return Err("bad snapshot header");
    }
    let Some(body) = checksum::verified_body(data) else {
        return Err("snapshot checksum mismatch");
    };
    if u16::from_le_bytes(body[8..10].try_into().unwrap()) != shard_id {
        return Err("snapshot belongs to another shard");
    }
    let seq = u64::from_le_bytes(body[10..18].try_into().unwrap());
    let len = u64::from_le_bytes(body[18..26].try_into().unwrap()) as usize;
    if body.len() - HEAD_LEN != len {
        return Err("snapshot length mismatch");
    }
    Ok((seq, &body[HEAD_LEN..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{format, SnapshotJob};
    use solid_wal::DirSyncClock;
    use std::path::PathBuf;
    use std::sync::Arc;

    struct TempDir(PathBuf);

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_published_snapshot_reads_back_and_any_damage_is_refused() {
        let t = TempDir(
            std::env::temp_dir().join(format!("solid-snapshot-roundtrip-{}", std::process::id())),
        );
        let _ = fs::remove_dir_all(&t.0);
        fs::create_dir_all(&t.0).unwrap();
        let clock = Arc::new(DirSyncClock::new());
        SnapshotJob::new(t.0.clone(), 2, 17, clock.clone())
            .publish(b"state")
            .unwrap();
        assert_eq!(
            format::list(&t.0)
                .unwrap()
                .iter()
                .map(|(s, _)| *s)
                .collect::<Vec<_>>(),
            [17]
        );
        let path = t.0.join(format::name(17));
        assert_eq!(read(&path, 2).unwrap(), (17, b"state".to_vec()));

        let error = |bytes: &[u8], shard| {
            fs::write(&path, bytes).unwrap();
            match read(&path, shard) {
                Err(ReadError::Corrupt(m)) => m
                    .strip_prefix(&format!("{}: ", path.display()))
                    .unwrap()
                    .to_owned(),
                other => panic!("{other:?}"),
            }
        };
        let good = fs::read(&path).unwrap();
        assert_eq!(error(&good, 3), "snapshot belongs to another shard");
        assert_eq!(
            error(&good[..HEAD_LEN + CRC_LEN - 1], 2),
            "bad snapshot header"
        );
        let mut bad = good.clone();
        bad[HEAD_LEN] ^= 1;
        assert_eq!(error(&bad, 2), "snapshot checksum mismatch");
        let mut short = good[..HEAD_LEN].to_vec();
        short.extend_from_slice(b"stat");
        let crc = crc32fast::hash(&short);
        short.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(error(&short, 2), "snapshot length mismatch");
    }
}
