//! C2.4-c1 / D63: persistent-format compatibility marker in `META`.
//!
//! `META` NEVER contains the channel mapping (it belongs to `CHANNELS`). It only carries the minimum format version:
//!
//! - historical: `format=1\nshards=N\n`;
//! - with Exact identities: `format=1\nshards=N\nrequires=channels-exact-1\n`.
//!
//! Earlier engines (7078db5, 2caa421) compare `META` by **strict equality** with the historical form and refuse any other content
//! (`Corrupt`, "META mismatch") before reading any segment or snapshot: the marker is therefore effectively fail-closed for them
//! (demonstrated by running the 7078db5 binary, see the compatibility report). Unknown `requires=` content is refused by this engine.
//! The marker is only installed on the first creation of an Exact identity; never removed automatically.

use super::{sync_dir, StorageError};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

pub const FILE: &str = "META";
pub const TMP: &str = "META.tmp";
pub const REQUIRES_EXACT: &str = "channels-exact-1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaState {
    Legacy,
    ExactRequired,
}

pub fn legacy_content(shards: usize) -> String {
    format!("format={}\nshards={shards}\n", super::FORMAT_VERSION)
}

pub fn exact_content(shards: usize) -> String {
    format!("{}requires={REQUIRES_EXACT}\n", legacy_content(shards))
}

pub(crate) fn classify(found: &str, shards: usize) -> Option<MetaState> {
    if found == legacy_content(shards) {
        Some(MetaState::Legacy)
    } else if found == exact_content(shards) {
        Some(MetaState::ExactRequired)
    } else {
        None
    }
}

/// Strict read: any unexpected content is `Corrupt`.
pub fn read_state(dir: &Path, shards: usize) -> Result<MetaState, StorageError> {
    let found = fs::read_to_string(dir.join(FILE))?;
    classify(&found, shards).ok_or_else(|| {
        StorageError::Corrupt(format!(
            "META mismatch (found {:?}): neither the legacy form nor a known requires= marker",
            found.replace('\n', " ")
        ))
    })
}

/// Durably installs the marker: `META.tmp` written, `sync_all`, `rename`, `sync_dir`. Returns `Ok` only after proof of persistence
/// (including the directory entry). Idempotent. The caller holds the directory lock and has not yet written any Exact data.
pub fn install_exact_marker(dir: &Path, shards: usize) -> Result<(), StorageError> {
    if read_state(dir, shards)? == MetaState::ExactRequired {
        return Ok(());
    }
    publish(dir, &exact_content(shards))
}

/// Durably creates `META` in its historical form, on the first start. The caller holds the directory lock.
pub(crate) fn create(dir: &Path, shards: usize) -> Result<(), StorageError> {
    publish(dir, &legacy_content(shards))
}

/// `META` is never visible with a content that is not synchronized: a power cut leaves the previous state or the new one.
fn publish(dir: &Path, content: &str) -> Result<(), StorageError> {
    let tmp = dir.join(TMP);
    {
        let mut f = File::create(&tmp)?;
        crate::testfault::fault("meta_write")?;
        f.write_all(content.as_bytes())?;
        crate::testfault::fault("meta_sync")?;
        f.sync_all()?;
    }
    crate::testfault::fault("meta_rename")?;
    fs::rename(&tmp, dir.join(FILE))?;
    crate::testfault::fault("meta_dirsync")?;
    sync_dir(dir).map_err(io_err)?;
    Ok(())
}

fn io_err(e: io::Error) -> StorageError {
    StorageError::Io(e)
}
