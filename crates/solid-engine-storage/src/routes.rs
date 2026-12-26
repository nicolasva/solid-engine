//! `ROUTES`: division of an activated directory into partitions, and the authority on the shard that owns each of them.
//!
//! Format v1, 24 bytes, little-endian:
//! `magic "SERTE001"(8) | version u32 = 1 (4) | shards u32 (4) | partitions u32 (4) | crc32 of the first 20 bytes (4)`.
//! Nothing after the header: no partition has ever moved, partition `p` belongs to the shard `p mod shards`. This engine moves none, and
//! refuses a file that contains more.
//!
//! The file is written once, by `activation`; `META` requires it only afterwards. It is never rebuilt: when `META` requires it, a missing or
//! damaged file closes the directory.

use crate::testfault::fault;
use crate::{corrupt, incarnation, sync_dir, StorageError};
use solid_engine_core::incarnation::DirAuthority;
use solid_engine_core::partition::Partitions;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

pub const FILE: &str = "ROUTES";
pub const TMP: &str = "ROUTES.tmp";
const MAGIC: &[u8; 8] = b"SERTE001";
const VERSION: u32 = 1;
pub const LEN: usize = 24;

/// What the shards of an activated directory need to start.
#[derive(Debug)]
#[non_exhaustive]
pub struct Routes {
    pub partitions: Partitions,
    pub floor: incarnation::Floor,
}

impl Routes {
    /// `auth` proves that no other process changes the directory in the meantime.
    pub(crate) fn read(auth: &DirAuthority, shards: usize) -> Result<Self, StorageError> {
        let data = match fs::read(auth.root().join(FILE)) {
            Ok(data) => data,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return corrupt(format!(
                "{FILE} is missing although META requires it: it is never rebuilt, opening refused"
            ))
            }
            Err(e) => return Err(e.into()),
        };
        let partitions = decode(shards, &data)
            .map_err(|e| StorageError::Corrupt(format!("{FILE}: {e}: opening refused")))?;
        let floor = incarnation::Floor::read(auth, shards)?;
        Ok(Self { partitions, floor })
    }
}

pub fn encode(partitions: Partitions) -> [u8; LEN] {
    let mut b = [0u8; LEN];
    b[..8].copy_from_slice(MAGIC);
    b[8..12].copy_from_slice(&VERSION.to_le_bytes());
    b[12..16].copy_from_slice(&partitions.shards().to_le_bytes());
    b[16..20].copy_from_slice(&partitions.count().to_le_bytes());
    let crc = crc32fast::hash(&b[..20]);
    b[20..].copy_from_slice(&crc.to_le_bytes());
    b
}

pub fn decode(shards: usize, data: &[u8]) -> Result<Partitions, String> {
    let u32_at = |i: usize| u32::from_le_bytes(data[i..i + 4].try_into().unwrap());
    if data.len() < LEN || &data[..8] != MAGIC {
        return Err(format!("{} bytes, incomplete or foreign file", data.len()));
    }
    if u32_at(20) != crc32fast::hash(&data[..20]) {
        return Err("wrong checksum".into());
    }
    if u32_at(8) != VERSION {
        return Err(format!("unknown version {}", u32_at(8)));
    }
    if data.len() > LEN {
        return Err(format!(
            "{} bytes after the header: partitions have moved, which this engine does not know",
            data.len() - LEN
        ));
    }
    if u32_at(12) as usize != shards {
        return Err(format!(
            "written for {} shard(s), {shards} configured",
            u32_at(12)
        ));
    }
    Partitions::new(u32_at(12), u32_at(16))
}

/// Succeeds if the file does not exist, or if an interrupted activation has already written this content.
pub(crate) fn check_unused(dir: &Path, partitions: Partitions) -> Result<(), StorageError> {
    match fs::read(dir.join(FILE)) {
        Ok(found) if found != encode(partitions) => corrupt(format!(
            "{FILE} already exists with another content: it is kept, nothing is changed"
        )),
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}

/// Durably writes the file. An existing one is only replaced by itself: after a crash, it may be visible without being durable.
pub(crate) fn publish(dir: &Path, partitions: Partitions) -> Result<(), StorageError> {
    check_unused(dir, partitions)?;
    let tmp = dir.join(TMP);
    {
        let mut f = File::create(&tmp)?;
        fault("routes_write")?;
        f.write_all(&encode(partitions))?;
        fault("routes_sync")?;
        f.sync_all()?;
    }
    fault("routes_rename")?;
    fs::rename(&tmp, dir.join(FILE))?;
    fault("routes_dirsync")?;
    sync_dir(dir)?;
    Ok(())
}
