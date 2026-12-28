//! Persistence of a shard: segmented WAL, atomic snapshots and crash recovery.
//!
//! Layout of a shard directory:
//! - `wal-<first_seq>.log`: segments (`SEWAL` header, then records), see `solid-wal`;
//! - `snap-<last_seq>.snap`: snapshots (final CRC32 checksum), written via temporary file + rename, see `solid-snapshot`.
//!
//! Record format (little-endian):
//! `payload_length u32 | record_version u8 | record_type u8 | shard_id u16 | sequence u64 | job_id u128 | payload | crc32 u32`
//! (the CRC covers the header and the payload); the payload is a business `Record` (`solid-engine-core`).
//!
//! Modules:
//! - `coordinator`: the shard's `Wal` (batches of records, snapshot boundaries, rotation, removal of covered history);
//! - `recovery`: recovery rules (Q-C10: any doubtful tail or anomaly is an explicit `Corrupt` error and the WAL stays intact byte for byte;
//!   only the record that the process was writing when it was killed is removed, once its bytes prove it);
//! - `migration`: partitions that go from one shard to another, in an activated directory;
//! - `capacity`: bridge with the disk-capacity registry (segment events, `sync_dir` proofs, reclaim bounds);
//! - `channels`, `engine_gen`, `incarnation`, `meta`, `routes`: registries of the data directory;
//! - `outbox`: files of the sources that an engine reads, beside the shards;
//! - `activation`: offline and irreversible change of a directory, which divides it into partitions.

use solid_snapshot::publication::diag_mode;
use solid_wal::sync::sync_dir;
use std::fmt;
use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::sync::Arc;

pub mod activation;
mod capacity;
pub mod channels;
mod coordinator;
pub mod engine_gen;
pub mod incarnation;
pub mod meta;
pub mod migration;
#[doc(hidden)]
pub mod outbox;
mod recovery;
pub mod routes;
pub(crate) mod testfault;

#[cfg(feature = "wal-diagnostics")]
pub use coordinator::{diag_encode_ns, diag_epoch, diag_write_ns, DIAG_ON, DIAG_SNAP};
pub use coordinator::{ExactValidator, Wal};
#[doc(hidden)]
pub use recovery::recover_shard_with_sources;
pub use recovery::{
    recover_shard, recover_shard_at, recover_shard_durable, recover_shard_durable_exact,
    recover_shard_durable_in, recover_shard_exact_at,
};
pub use solid_snapshot::SnapshotJob;
/// Snapshot phase diagnostics (E9-B6A), see `solid_wal::trace`.
pub use solid_wal::trace as phase_trace;
pub use solid_wal::{SegEvent, SegmentFact, WalRotations};

/// Durability proof clock of the segment deletions, see `solid_wal::sync`.
pub mod dirsync {
    pub use solid_wal::DirSyncClock;
}
/// Rotation counters of the process, see `solid_wal::rotation`.
pub use solid_wal::rotation::{WAL_OVERSIZE_BATCHES, WAL_ROTATIONS_HARD, WAL_ROTATIONS_SNAPSHOT};

/// Snapshot and segment-removal fault injection (`snapshot-fault-injection` feature, never in production).
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub use solid_snapshot::publication::{
    SNAPSHOT_DELAY_MS, SNAPSHOT_FAIL_AT, SNAPSHOT_HELD, SNAPSHOT_HOLD_AT,
};
/// Level C (C-1b) fault injection (`levelc-fault` feature, never in production), see `solid_wal::fault::levelc`.
#[cfg(feature = "levelc-fault")]
#[doc(hidden)]
pub use solid_wal::fault::levelc;
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub use solid_wal::fault::{
    set_remove_fail_nth, DIR_SYNC_FAIL, DIR_SYNC_FAIL_LOCAL, EXPLICIT_BARRIER_FAIL,
    GLOBAL_REMOVE_FAIL,
};
/// WAL fault injection for the witnesses (`wal-fault-injection` feature, never in production).
#[cfg(feature = "wal-fault-injection")]
#[doc(hidden)]
pub use solid_wal::fault::{HOLD_SYNC, INJECT_IO_ERROR, SYNC_BLOCKED};

const FORMAT_VERSION: u32 = 1;

#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    /// Unrecoverable corruption: never a silent recovery with job loss.
    Corrupt(String),
    /// P4-c2 (D862): recovered state valid but incompatible with the current limits (this is not a corruption).
    /// Opening refused before any write; WAL and snapshot stay intact and recoverable under a compatible configuration.
    ConfigIncompatible(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "storage I/O error: {e}"),
            Self::Corrupt(m) => write!(f, "storage corruption: {m}"),
            Self::ConfigIncompatible(m) => write!(f, "recovered state incompatible with the current configuration (data intact, not corrupt): {m}"),
        }
    }
}

impl std::error::Error for StorageError {}

impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<incarnation::EstablishError> for StorageError {
    fn from(e: incarnation::EstablishError) -> Self {
        match e {
            incarnation::EstablishError::Io(e) => Self::Io(e),
            incarnation::EstablishError::Corrupt(m) => Self::Corrupt(m),
        }
    }
}

fn corrupt<T>(msg: impl Into<String>) -> Result<T, StorageError> {
    Err(StorageError::Corrupt(msg.into()))
}

/// Marker of a directory produced by a diagnostic run (E9-H2): its durability is not guaranteed.
/// The normal opening path always refuses such a directory, even without the `diag-publish` feature.
pub const DIAG_MARKER: &str = "DIAG_NO_DURABILITY";

/// Diagnostic mode: the directory must be empty; the marker is written and synced (file, directory,
/// parent) before any other file, hence before the first write.
fn diag_prepare_dir(dir: &Path) -> Result<(), StorageError> {
    fs::create_dir_all(dir)?;
    if fs::read_dir(dir)?.next().is_some() {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "diagnostic mode requires an empty, disposable data directory",
        )));
    }
    eprintln!(
        "DIAGNOSTIC: durabilité non garantie (SOLID_ENGINE_DIAG_PUBLISH) ; répertoire jetable {}",
        dir.display()
    );
    let f = File::create(dir.join(DIAG_MARKER))?;
    f.sync_all()?;
    sync_dir(dir)?;
    if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Exclusive lock on the data directory + shard count verification.
pub struct DataDirLock {
    auth: Arc<solid_engine_core::incarnation::DirAuthority>,
    /// The directory has the marker of the sources (see `outbox`).
    has_sources: bool,
}

impl DataDirLock {
    /// Exclusivity capability required to establish a durable incarnation; sharing the `Arc` extends the lock.
    pub fn authority(&self) -> Arc<solid_engine_core::incarnation::DirAuthority> {
        self.auth.clone()
    }

    /// For a program that does not know the sources.
    fn refuse_sources(&self) -> Result<(), StorageError> {
        if self.has_sources {
            return Err(StorageError::ConfigIncompatible(format!(
                "{} has sources (requires={})",
                self.auth.root().display(),
                meta::REQUIRES_OUTBOX
            )));
        }
        Ok(())
    }
}

/// Like `open_data_dir`, for a program that does not know the partitions: an activated directory is refused.
pub fn lock_data_dir(dir: &Path, shard_count: usize) -> Result<DataDirLock, StorageError> {
    let (lock, routes) = read_data_dir(dir, shard_count)?;
    lock.refuse_sources()?;
    if routes.is_some() {
        return Err(StorageError::ConfigIncompatible(format!(
            "{} is divided into partitions (requires={})",
            dir.display(),
            meta::REQUIRES_ROUTES
        )));
    }
    Ok(lock)
}

/// Locks the data directory and checks what it requires: number of shards, exact channels, partitions. Those of an activated directory come
/// with the lock.
pub fn open_data_dir(
    dir: &Path,
    shard_count: usize,
) -> Result<(DataDirLock, Option<routes::Routes>), StorageError> {
    let (lock, mut routes) = read_data_dir(dir, shard_count)?;
    lock.refuse_sources()?;
    if let Some(routes) = &mut routes {
        routes.settle()?;
    }
    Ok((lock, routes))
}

/// First part of `open_data_dir`: nothing may be written on the basis of these `Routes`.
fn read_data_dir(
    dir: &Path,
    shard_count: usize,
) -> Result<(DataDirLock, Option<routes::Routes>), StorageError> {
    if diag_mode() != 0 {
        diag_prepare_dir(dir)?;
    } else if dir.join(DIAG_MARKER).exists() {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "data directory was produced by a diagnostic run (DIAG_NO_DURABILITY) and must not be reused",
        )));
    }
    let auth = Arc::new(solid_engine_core::incarnation::DirAuthority::acquire(dir)?);
    let meta = dir.join("META");
    let expected = format!("format={FORMAT_VERSION}\nshards={shard_count}\n");
    let requirements = match fs::read_to_string(&meta) {
        Ok(found) => match meta::parse(&found, shard_count) {
            Some(requirements) => requirements,
            None => return corrupt(format!(
                "META mismatch (found {:?}, expected {:?}): changing the shard count requires a migration",
                found.replace('\n', " "),
                expected.replace('\n', " ")
            )),
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            meta::create(dir, shard_count)?;
            meta::Requirements::default()
        }
        Err(e) => return Err(e.into()),
    };
    if requirements.routes || requirements.outbox {
        // A signal may have ended the command that wrote `META` before it synchronized its name, and the one of `ROUTES`. They must be on the
        // disk before anything that relies on them: a record that only an activated directory accepts, a source that belongs to this engine.
        testfault::fault("open_dirsync")?;
        sync_dir(dir)?;
    }
    let routes = match requirements.routes {
        true => Some(routes::Routes::read(&auth, shard_count)?),
        false => None,
    };
    let has_sources = requirements.outbox;
    Ok((DataDirLock { auth, has_sources }, routes))
}

#[cfg(test)]
mod testdir;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_wal02;
#[cfg(test)]
mod tests_wd6;
