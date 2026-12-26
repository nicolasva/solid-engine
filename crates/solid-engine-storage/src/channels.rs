//! C2.4-c1 / D62, D64: persistent registry of exact channel identities (control plane).
//!
//! `CHANNELS` file at the root of the data directory, **append-only journal** (no compaction or snapshot in c1).
//!
//! ```text
//! header (16 B): magic "SECHN001"(8) | version u32 = 1 (4) | crc32 of the first 12 bytes (4)
//! record: id u32 (4) | name_len u16 (2) | crc32 of these 6 bytes (4) | UTF-8 name (name_len) | crc32 of everything before it (4)
//! ```
//!
//! Identifiers are assigned in the order `1, 2, 3, …` (Exact: 31 bits, never reused, never wrapping around); record
//! `n` carries id `n`, which makes any disappearance of an intermediate record detectable. The record header is
//! protected by its own CRC: the announced length is reliable before reading the body, so an incomplete body at the end
//! of the file is a torn tail (never confirmed, since publication follows the `sync`) whereas a complete record with an
//! invalid CRC, or a complete header with an invalid CRC, is a **refused** corruption (it could mask a confirmed assignment).
//!
//! (Durable) creation order: quota and id space checked → `META` marker installed and proven → `CHANNELS` published (tmp, sync, rename,
//! directory sync) if absent → record appended and `sync_all` → **only then** published in memory. Any error closes
//! creation for the rest of the process (uncertain assignment never recycled); recovery decides at the next startup. A durable
//! but unpublished identity (crash after `sync`) stays reserved. Resolving an already published name only takes a read lock and
//! never touches the disk; operations on an already resolved `ChannelRef` do not consult the registry.
//! `Memory` mode: [`ChannelRegistry::in_memory`], no disk dependency, ids not stable across instances.

use crate::{meta, sync_dir, testfault::fault, DataDirLock, StorageError};
use solid_engine_core::channel_name::{
    escape_for_log, validate_channel_name, NameError, CHANNEL_NAME_MAX_BYTES,
};
use solid_engine_core::channel_ref::{ChannelRef, EXACT_MAX};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};

pub const FILE: &str = "CHANNELS";
pub const TMP: &str = "CHANNELS.tmp";
const MAGIC: &[u8; 8] = b"SECHN001";
const VERSION: u32 = 1;
const HEADER_LEN: usize = 16;
const REC_HEAD_LEN: usize = 10;
const CRC_LEN: usize = 4;
/// Initial quota of assigned Exact identities (D60), configurable up to `EXACT_MAX`.
pub const DEFAULT_QUOTA: u32 = 65_536;
/// Disk bound of a record.
pub const MAX_RECORD_BYTES: usize = REC_HEAD_LEN + CHANNEL_NAME_MAX_BYTES + CRC_LEN;

#[derive(Debug)]
pub enum ChannelError {
    Name(NameError),
    QuotaExhausted {
        quota: u32,
    },
    IdSpaceExhausted,
    /// Creation closed for this process after a persistence error (uncertain assignment not recycled).
    Closed(String),
    Storage(StorageError),
}

impl std::fmt::Display for ChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Name(e) => write!(f, "invalid channel name: {e}"),
            Self::QuotaExhausted { quota } => write!(f, "exact channel quota exhausted ({quota})"),
            Self::IdSpaceExhausted => write!(f, "exact channel id space exhausted (2^31-1)"),
            Self::Closed(m) => write!(f, "channel creation closed after a persistence error: {m}"),
            Self::Storage(e) => write!(f, "{e}"),
        }
    }
}
impl std::error::Error for ChannelError {}

impl From<StorageError> for ChannelError {
    fn from(e: StorageError) -> Self {
        Self::Storage(e)
    }
}
impl From<io::Error> for ChannelError {
    fn from(e: io::Error) -> Self {
        Self::Storage(StorageError::Io(e))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolved {
    Existing(ChannelRef),
    Created(ChannelRef),
}

impl Resolved {
    pub fn channel(self) -> ChannelRef {
        match self {
            Self::Existing(r) | Self::Created(r) => r,
        }
    }
}

#[derive(Default)]
struct Maps {
    by_name: HashMap<Box<str>, ChannelRef>,
    /// `names[id - 1]`: reverse uniqueness by construction.
    names: Vec<Box<str>>,
}

enum Backend {
    Memory,
    File {
        dir: PathBuf,
        shards: usize,
        marker: bool,
        file: Option<File>,
    },
}

struct Writer {
    backend: Backend,
    next: u32,
    closed: Option<String>,
}

pub struct ChannelRegistry {
    maps: RwLock<Maps>,
    /// Largest published identifier (D174). Identifiers are assigned `1..=n` with no gap or reuse; this counter is only
    /// incremented (Release) AFTER persistence (marker, header, synced record) and insertion into the maps:
    /// `id <= published` therefore means "published", with no lock or allocation (hot path).
    published: std::sync::atomic::AtomicU32,
    writer: Mutex<Writer>,
    quota: u32,
}

pub(crate) fn encode_record(id: u32, name: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(REC_HEAD_LEN + name.len() + CRC_LEN);
    b.extend_from_slice(&id.to_le_bytes());
    b.extend_from_slice(&(name.len() as u16).to_le_bytes());
    let hcrc = crc32fast::hash(&b);
    b.extend_from_slice(&hcrc.to_le_bytes());
    b.extend_from_slice(name.as_bytes());
    let bcrc = crc32fast::hash(&b);
    b.extend_from_slice(&bcrc.to_le_bytes());
    b
}

fn encode_header() -> [u8; HEADER_LEN] {
    let mut b = [0u8; HEADER_LEN];
    b[..8].copy_from_slice(MAGIC);
    b[8..12].copy_from_slice(&VERSION.to_le_bytes());
    let crc = crc32fast::hash(&b[..12]);
    b[12..].copy_from_slice(&crc.to_le_bytes());
    b
}

struct Parsed {
    names: Vec<Box<str>>,
    valid_len: usize,
}

fn corrupt<T>(m: String) -> Result<T, ChannelError> {
    Err(ChannelError::Storage(StorageError::Corrupt(m)))
}

/// Strict parsing. An incomplete tail (partial record header or partial body behind a valid header) is not an error:
/// it is signaled by `valid_len < data.len()`.
fn parse(data: &[u8]) -> Result<Parsed, ChannelError> {
    if data.len() < HEADER_LEN || &data[..8] != MAGIC {
        return corrupt(format!(
            "{FILE}: en-tête absent, tronqué ou magic invalide ({} octets)",
            data.len()
        ));
    }
    if crc32fast::hash(&data[..12]) != u32::from_le_bytes(data[12..16].try_into().unwrap()) {
        return corrupt(format!("{FILE}: CRC d'en-tête invalide"));
    }
    let version = u32::from_le_bytes(data[8..12].try_into().unwrap());
    if version != VERSION {
        return corrupt(format!("{FILE}: version inconnue {version}"));
    }
    let mut names: Vec<Box<str>> = Vec::new();
    let mut seen: HashMap<&str, usize> = HashMap::new();
    let mut off = HEADER_LEN;
    while off < data.len() {
        let rest = &data[off..];
        if rest.len() < REC_HEAD_LEN {
            break;
        }
        if crc32fast::hash(&rest[..6]) != u32::from_le_bytes(rest[6..10].try_into().unwrap()) {
            return corrupt(format!("{FILE}: en-tête d'enregistrement invalide à l'offset {off} : refus (une attribution confirmée pourrait être masquée)"));
        }
        let id = u32::from_le_bytes(rest[..4].try_into().unwrap());
        let nlen = u16::from_le_bytes(rest[4..6].try_into().unwrap()) as usize;
        if nlen == 0 || nlen > CHANNEL_NAME_MAX_BYTES {
            return corrupt(format!(
                "{FILE}: longueur de nom {nlen} invalide à l'offset {off}"
            ));
        }
        let total = REC_HEAD_LEN + nlen + CRC_LEN;
        if rest.len() < total {
            break;
        }
        if crc32fast::hash(&rest[..total - CRC_LEN])
            != u32::from_le_bytes(rest[total - CRC_LEN..total].try_into().unwrap())
        {
            return corrupt(format!(
                "{FILE}: enregistrement complet au CRC invalide à l'offset {off} : refus"
            ));
        }
        let expected = names.len() as u64 + 1;
        if id as u64 != expected || id > EXACT_MAX {
            return corrupt(format!("{FILE}: id {id} à l'offset {off} (attendu {expected}) : enregistrement manquant, dupliqué ou hors bornes"));
        }
        let Ok(name) = std::str::from_utf8(&rest[REC_HEAD_LEN..REC_HEAD_LEN + nlen]) else {
            return corrupt(format!("{FILE}: nom non UTF-8 pour l'id {id}"));
        };
        if let Err(e) = validate_channel_name(name) {
            return corrupt(format!(
                "{FILE}: nom de l'id {id} refusé par la validation Unicode 16.0.0 ({e})"
            ));
        }
        if let Some(prev) = seen.insert(name, id as usize) {
            return corrupt(format!(
                "{FILE}: le nom {} est attribué deux fois (ids {prev} et {id})",
                escape_for_log(name)
            ));
        }
        names.push(name.into());
        off += total;
    }
    Ok(Parsed {
        names,
        valid_len: off,
    })
}

/// Content of the registry, as announced by `META`: `None` without any Exact channel. Changes nothing.
fn read(dir: &Path, shards: usize) -> Result<Option<(Vec<u8>, Parsed)>, ChannelError> {
    let marker = meta::read_requirements(dir, shards)?.exact_channels;
    let data = match fs::read(dir.join(FILE)) {
        Ok(d) => Some(d),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    match (marker, data) {
        (false, None) => Ok(None),
        (false, Some(_)) => corrupt(format!(
            "{FILE} présent alors que META ne porte pas le marqueur {} : état ambigu (le marqueur précède tout enregistrement), refus",
            meta::REQUIRES_EXACT
        )),
        // No attestation replaces proof: an absence does not prove the absence of historical assignments.
        (true, None) => corrupt(format!(
            "{FILE} absent alors que META porte {} : crash entre le marqueur et la publication, ou disparition d'un fichier établi ; \
             aucun mapping n'est reconstruit, refus (intervention hors moteur avec préservation des preuves)",
            meta::REQUIRES_EXACT
        )),
        (true, Some(data)) => {
            let parsed = parse(&data)?;
            Ok(Some((data, parsed)))
        }
    }
}

/// Number of published identifiers of a registry that nobody has opened.
pub(crate) fn published(dir: &Path, shards: usize) -> Result<u32, ChannelError> {
    let content = read(dir, shards)?;
    Ok(content.map_or(0, |(_, parsed)| parsed.names.len() as u32))
}

impl ChannelRegistry {
    fn from_names(names: Vec<Box<str>>, backend: Backend, quota: u32) -> Self {
        let mut maps = Maps::default();
        for (i, n) in names.iter().enumerate() {
            maps.by_name.insert(
                n.clone(),
                ChannelRef::exact(i as u32 + 1).expect("id <= EXACT_MAX vérifié par parse"),
            );
        }
        let names_len = names.len() as u32;
        let next = names_len + 1;
        maps.names = names;
        Self {
            published: std::sync::atomic::AtomicU32::new(names_len),
            maps: RwLock::new(maps),
            writer: Mutex::new(Writer {
                backend,
                next,
                closed: None,
            }),
            quota: quota.min(EXACT_MAX),
        }
    }

    /// Volatile registry (Memory mode): no disk dependency; identifiers are not stable across instances.
    pub fn in_memory(quota: u32) -> Self {
        Self::from_names(Vec::new(), Backend::Memory, quota)
    }

    /// Opens the durable registry. Writes **nothing** (neither `META` nor `CHANNELS`): legacy usage never modifies the persistent format.
    pub fn open(
        lock: &DataDirLock,
        dir: &Path,
        shards: usize,
        quota: u32,
    ) -> Result<Self, ChannelError> {
        Self::open_with(lock, dir, shards, quota)
    }

    pub fn open_with(
        _lock: &DataDirLock,
        dir: &Path,
        shards: usize,
        quota: u32,
    ) -> Result<Self, ChannelError> {
        let path = dir.join(FILE);
        let backend = |file: Option<File>| Backend::File {
            dir: dir.to_path_buf(),
            shards,
            marker: file.is_some(),
            file,
        };
        let Some((data, parsed)) = read(dir, shards)? else {
            return Ok(Self::from_names(Vec::new(), backend(None), quota));
        };
        if parsed.valid_len < data.len() {
            // Proof kept before any repair; the tail was never confirmed (publication happens after the sync).
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let ev = dir.join(format!("{FILE}.evidence-{nanos}"));
            let mut f = OpenOptions::new().write(true).create_new(true).open(&ev)?;
            f.write_all(&data)?;
            f.sync_all()?;
            sync_dir(dir)?;
            let t = OpenOptions::new().write(true).open(&path)?;
            t.set_len(parsed.valid_len as u64)?;
            t.sync_all()?;
            eprintln!(
                "{FILE}: queue incomplète de {} octets supprimée après copie de preuve ({})",
                data.len() - parsed.valid_len,
                ev.display()
            );
        }
        let file = OpenOptions::new().append(true).open(&path)?;
        Ok(Self::from_names(parsed.names, backend(Some(file)), quota))
    }

    /// Resolution of an already published name: read lock, no disk access.
    pub fn lookup(&self, name: &str) -> Option<ChannelRef> {
        self.maps.read().unwrap().by_name.get(name).copied()
    }

    /// True if the Exact reference is published (identifiers assigned `1..=len`, never reused).
    pub fn is_published(&self, r: ChannelRef) -> bool {
        match r.kind() {
            solid_engine_core::channel_ref::ChannelKind::Exact(id) => {
                id <= self.published.load(std::sync::atomic::Ordering::Acquire)
            }
            _ => false,
        }
    }

    pub fn name_of(&self, r: ChannelRef) -> Option<String> {
        let id = match r.kind() {
            solid_engine_core::channel_ref::ChannelKind::Exact(id) => id,
            _ => return None,
        };
        self.maps
            .read()
            .unwrap()
            .names
            .get(id as usize - 1)
            .map(|n| n.to_string())
    }

    pub fn len(&self) -> usize {
        self.maps.read().unwrap().names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn quota(&self) -> u32 {
        self.quota
    }

    /// Resolves or creates. Unicode validation only happens at creation (never for an already published name).
    pub fn resolve_or_create(&self, name: &str) -> Result<Resolved, ChannelError> {
        if let Some(r) = self.lookup(name) {
            return Ok(Resolved::Existing(r));
        }
        validate_channel_name(name).map_err(ChannelError::Name)?;
        let mut w = self.writer.lock().unwrap();
        if let Some(r) = self.lookup(name) {
            return Ok(Resolved::Existing(r));
        }
        if let Some(m) = &w.closed {
            return Err(ChannelError::Closed(m.clone()));
        }
        if w.next > EXACT_MAX {
            return Err(ChannelError::IdSpaceExhausted);
        }
        let assigned = w.next - 1;
        if assigned >= self.quota {
            return Err(ChannelError::QuotaExhausted { quota: self.quota });
        }
        let id = w.next;
        if let Err(e) = Self::persist(&mut w.backend, id, name) {
            w.closed = Some(e.to_string());
            return Err(e);
        }
        let r = ChannelRef::exact(id).expect("id <= EXACT_MAX vérifié");
        let mut m = self.maps.write().unwrap();
        m.by_name.insert(name.into(), r);
        m.names.push(name.into());
        w.next = id + 1;
        self.published
            .store(id, std::sync::atomic::Ordering::Release);
        Ok(Resolved::Created(r))
    }

    fn persist(backend: &mut Backend, id: u32, name: &str) -> Result<(), ChannelError> {
        let Backend::File {
            dir,
            shards,
            marker,
            file,
        } = backend
        else {
            return Ok(());
        };
        if !*marker {
            meta::install_exact_marker(dir, *shards)?;
            *marker = true;
        }
        if file.is_none() {
            let tmp = dir.join(TMP);
            {
                let mut f = File::create(&tmp)?;
                fault("hdr_write")?;
                f.write_all(&encode_header())?;
                fault("hdr_sync")?;
                f.sync_all()?;
            }
            fault("hdr_rename")?;
            fs::rename(&tmp, dir.join(FILE))?;
            fault("hdr_dirsync")?;
            sync_dir(dir)?;
            *file = Some(OpenOptions::new().append(true).open(dir.join(FILE))?);
        }
        let f = file.as_mut().expect("ouvert ci-dessus");
        let rec = encode_record(id, name);
        if crate::testfault::armed("rec_partial") {
            f.write_all(&rec[..rec.len() / 2])?;
            return Err(io::Error::other("injected fault at rec_partial").into());
        }
        fault("rec_write")?;
        f.write_all(&rec)?;
        fault("rec_sync")?;
        crate::testfault::sync_record(f)?;
        fault("after_sync")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
