//! C2.4-c1 / D63: persistent-format compatibility marker in `META`.
//!
//! `META` NEVER contains the channel mapping (it belongs to `CHANNELS`). It only carries the minimum format version:
//!
//! - historical: `format=1\nshards=N\n`;
//! - with Exact identities: `format=1\nshards=N\nrequires=channels-exact-1\n`;
//! - after the activation of the partitions (see `activation`): the same content, then `requires=routes-1\n`;
//! - when the engine has sources (see `outbox`): the same content, then `requires=outbox-1\n`.
//!
//! Earlier engines (7078db5, 2caa421) compare `META` by **strict equality** with the historical form and refuse any other content
//! (`Corrupt`, "META mismatch") before reading any segment or snapshot: the marker is therefore effectively fail-closed for them
//! (demonstrated by running the 7078db5 binary, see the compatibility report). Unknown `requires=` content is refused by this engine.
//! The Exact marker is only installed on the first creation of an Exact identity, the one of the partitions by an explicit activation, the one of the
//! sources by an explicit command. None is ever removed automatically, and only the last one can be removed.

use super::{sync_dir, StorageError};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

pub const FILE: &str = "META";
pub const TMP: &str = "META.tmp";
pub const REQUIRES_EXACT: &str = "channels-exact-1";
pub const REQUIRES_ROUTES: &str = "routes-1";
pub const REQUIRES_OUTBOX: &str = "outbox-1";

/// What an engine must know to read a directory: the `requires=` lines of its `META`, always written in this order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Requirements {
    /// Exact channels: the registry `CHANNELS` exists.
    pub exact_channels: bool,
    /// Partitions: the directory is activated, `ROUTES` exists.
    pub routes: bool,
    /// Sources: the directory `outbox/` exists.
    pub outbox: bool,
}

/// Compatibility of a directory that has neither partitions nor sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaState {
    Legacy,
    ExactRequired,
}

pub fn legacy_content(shards: usize) -> String {
    format!("format={}\nshards={shards}\n", super::FORMAT_VERSION)
}

pub fn exact_content(shards: usize) -> String {
    let exact = Requirements {
        exact_channels: true,
        ..Requirements::default()
    };
    content(shards, exact)
}

fn content(shards: usize, requirements: Requirements) -> String {
    let mut text = legacy_content(shards);
    if requirements.exact_channels {
        text += &format!("requires={REQUIRES_EXACT}\n");
    }
    if requirements.routes {
        text += &format!("requires={REQUIRES_ROUTES}\n");
    }
    if requirements.outbox {
        text += &format!("requires={REQUIRES_OUTBOX}\n");
    }
    text
}

/// Number of shards of a directory, whose content is not checked.
pub(crate) fn shards(dir: &Path) -> Result<usize, StorageError> {
    let found = fs::read_to_string(dir.join(FILE))?;
    let shards = found.lines().find_map(|line| line.strip_prefix("shards="));
    let shards = shards.and_then(|n| n.parse().ok());
    shards.ok_or_else(|| mismatch(&found))
}

/// `None` for any other content than the eight known forms.
pub(crate) fn parse(found: &str, shards: usize) -> Option<Requirements> {
    let forms = (0..8).map(|form| Requirements {
        exact_channels: form & 1 != 0,
        routes: form & 2 != 0,
        outbox: form & 4 != 0,
    });
    forms.into_iter().find(|r| found == content(shards, *r))
}

/// Strict read of any directory: any unexpected content is `Corrupt`.
pub fn read_requirements(dir: &Path, shards: usize) -> Result<Requirements, StorageError> {
    let found = fs::read_to_string(dir.join(FILE))?;
    parse(&found, shards).ok_or_else(|| mismatch(&found))
}

/// Like `read_requirements`, for a program that knows neither the partitions nor the sources: a directory that has some is refused.
pub fn read_state(dir: &Path, shards: usize) -> Result<MetaState, StorageError> {
    let found = fs::read_to_string(dir.join(FILE))?;
    match parse(&found, shards) {
        None | Some(Requirements { routes: true, .. } | Requirements { outbox: true, .. }) => {
            Err(mismatch(&found))
        }
        Some(Requirements {
            exact_channels: true,
            ..
        }) => Ok(MetaState::ExactRequired),
        Some(_) => Ok(MetaState::Legacy),
    }
}

fn mismatch(found: &str) -> StorageError {
    StorageError::Corrupt(format!(
        "META mismatch (found {:?}): neither the legacy form nor a known requires= marker",
        found.replace('\n', " ")
    ))
}

/// Durably installs the marker: `META.tmp` written, `sync_all`, `rename`, `sync_dir`. Returns `Ok` only after proof of persistence
/// (including the directory entry). Idempotent. The caller holds the directory lock and has not yet written any Exact data.
pub fn install_exact_marker(dir: &Path, shards: usize) -> Result<(), StorageError> {
    let requirements = read_requirements(dir, shards)?;
    if requirements.exact_channels {
        return Ok(());
    }
    let exact = Requirements {
        exact_channels: true,
        ..requirements
    };
    publish(dir, &content(shards, exact))
}

/// Durably marks the directory as activated. `ROUTES` is already durable and the caller holds the directory lock.
pub(crate) fn install_routes_marker(dir: &Path, shards: usize) -> Result<(), StorageError> {
    let activated = Requirements {
        routes: true,
        ..read_requirements(dir, shards)?
    };
    publish(dir, &content(shards, activated))
}

/// Durably adds or removes the marker of the sources. The caller holds the directory lock and has checked everything.
pub(crate) fn set_outbox_marker(
    dir: &Path,
    shards: usize,
    outbox: bool,
) -> Result<(), StorageError> {
    let requirements = Requirements {
        outbox,
        ..read_requirements(dir, shards)?
    };
    publish(dir, &content(shards, requirements))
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
