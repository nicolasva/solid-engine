//! `ROUTES`: division of an activated directory into partitions, and the authority on the shard that owns each of them.
//!
//! Format v1, little-endian. A head of 24 bytes:
//! `magic "SERTE001"(8) | version u32 = 1 (4) | shards u32 (4) | partitions u32 (4) | crc32 of the first 20 bytes (4)`.
//! Partition `p` first belongs to the shard `p mod shards`. The journal of the migrations follows, empty as long as there is none:
//! `length u32 (4) | crc32 of these 4 bytes (4) | content (length) | crc32 of everything before it in the record (4)`.
//!
//! | Record | Content |
//! |---|---|
//! | `INTENT` | `1 (1) | migration u64 (8) | source u32 (4) | target u32 (4) | count u32 (4) | partitions u32, increasing (4 each)` |
//! | `COMMIT` | `2 (1) | migration u64 (8)` |
//! | `DONE` | `3 (1) | migration u64 (8)` |
//!
//! The migrations have the numbers 1, 2, 3... and follow each other: `COMMIT` comes just after the `INTENT` of its migration, `DONE` just after
//! its `COMMIT`. Once `COMMIT` is on the disk, and not before, the target owns the partitions. Once `DONE` is on the disk, both shards have
//! their last step (see `migration`). A migration without `COMMIT` never took place, and its number does not serve again.
//!
//! An incomplete record at the end was never synchronized: it is ignored. Any other damage closes the directory, because it could hide a
//! `COMMIT`. The file is never rebuilt from the shards: when `META` requires it, a missing one closes the directory too.

use crate::testfault::fault;
use crate::{corrupt, incarnation, sync_dir, StorageError};
use solid_engine_core::incarnation::DirAuthority;
use solid_engine_core::partition::{HeldPartitions, Partition, Partitions};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const FILE: &str = "ROUTES";
pub const TMP: &str = "ROUTES.tmp";
const MAGIC: &[u8; 8] = b"SERTE001";
const VERSION: u32 = 1;
/// Length of the head.
pub const LEN: usize = 24;
const INTENT: u8 = 1;
const COMMIT: u8 = 2;
const DONE: u8 = 3;

/// Partitions that go from one shard to another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Migration {
    pub source: u16,
    pub target: u16,
    /// In increasing order, each of them once.
    pub partitions: Vec<Partition>,
    pub progress: Progress,
}

/// Last record of a migration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    /// The partitions stay in their source. For ever, if another migration follows.
    Announced,
    /// The target owns the partitions.
    Committed,
    Done,
}

/// Shard that owns each partition of a directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Owners {
    partitions: Partitions,
    shards: Vec<u16>,
}

impl Owners {
    pub fn partitions(&self) -> Partitions {
        self.partitions
    }

    pub fn of(&self, partition: Partition) -> usize {
        self.shards[partition.number() as usize] as usize
    }
}

/// Content of `ROUTES`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    /// After the last migration.
    owners: Owners,
    migrations: Vec<Migration>,
}

impl Table {
    /// Nothing has moved.
    pub fn new(partitions: Partitions) -> Self {
        let all = (0..partitions.count()).filter_map(|number| partitions.get(number));
        let shards = all.map(|p| partitions.initial_owner(p) as u16).collect();
        Self {
            owners: Owners { partitions, shards },
            migrations: Vec::new(),
        }
    }

    pub fn partitions(&self) -> Partitions {
        self.owners.partitions
    }

    pub fn owners(&self) -> &Owners {
        &self.owners
    }

    /// Migration 1, then the others in their order.
    pub fn migrations(&self) -> &[Migration] {
        &self.migrations
    }

    pub fn migration(&self, number: u64) -> Option<&Migration> {
        let index = usize::try_from(number).ok()?.checked_sub(1)?;
        self.migrations.get(index)
    }

    /// Number of the last migration that took place, 0 if nothing has moved.
    pub fn last_committed(&self) -> u64 {
        let took_place = |m: &Migration| m.progress != Progress::Announced;
        let last = self.migrations.iter().rposition(took_place);
        last.map_or(0, |index| index as u64 + 1)
    }

    /// Migration that a stop has interrupted after its `COMMIT`: it can only be the last one.
    pub fn unfinished(&self) -> Option<&Migration> {
        let last = self.migrations.last();
        last.filter(|m| m.progress == Progress::Committed)
    }

    /// Partitions that `shard` holds after the migration `last` and all the previous ones.
    pub fn held_after(&self, last: u64, shard: u16) -> HeldPartitions {
        let mut held = HeldPartitions::initial(self.partitions(), shard.into());
        for (number, m) in (1..=last).zip(&self.migrations) {
            if m.progress != Progress::Announced && (m.source == shard || m.target == shard) {
                for p in &m.partitions {
                    held.record(number, *p, m.target == shard);
                }
            }
        }
        held
    }

    /// Succeeds if these partitions can go from `source` to `target`.
    pub(crate) fn check(
        &self,
        source: u16,
        target: u16,
        partitions: &[Partition],
    ) -> Result<(), String> {
        if self.unfinished().is_some() {
            return Err(format!(
                "migration {} is not finished",
                self.migrations.len()
            ));
        }
        if source == target || source.max(target) as u32 >= self.partitions().shards() {
            return Err(format!(
                "nothing goes from shard {source} to shard {target}"
            ));
        }
        if partitions.is_empty() || !partitions.is_sorted_by(|a, b| a < b) {
            return Err("the partitions are not in increasing order".into());
        }
        let owned = |p: &&Partition| self.owners.shards.get(p.number() as usize) == Some(&source);
        match partitions.iter().find(|p| !owned(p)) {
            Some(p) => Err(format!("{p:?} does not belong to shard {source}")),
            None => Ok(()),
        }
    }

    /// Number of the last migration, if its last record is the one of `progress`.
    fn last_if(&self, progress: Progress) -> Result<u64, String> {
        match self.migrations.last() {
            Some(m) if m.progress == progress => Ok(self.migrations.len() as u64),
            _ => Err(format!("the last migration is not {progress:?}")),
        }
    }

    /// The announced migration takes place.
    fn commit(&mut self) {
        if let Some(m) = self.migrations.last_mut() {
            m.progress = Progress::Committed;
            for p in &m.partitions {
                self.owners.shards[p.number() as usize] = m.target;
            }
        }
    }

    fn done(&mut self) {
        if let Some(m) = self.migrations.last_mut() {
            m.progress = Progress::Done;
        }
    }

    /// Reads the content of one record.
    fn apply(&mut self, content: &[u8]) -> Result<(), String> {
        let u32_at = |i: usize| u32::from_le_bytes(content[i..i + 4].try_into().unwrap());
        let number = u64::from_le_bytes(content[1..9].try_into().unwrap());
        let next = self.migrations.len() as u64 + 1;
        match (content[0], content.len()) {
            (COMMIT, 9) if self.last_if(Progress::Announced)? == number => self.commit(),
            (DONE, 9) if self.last_if(Progress::Committed)? == number => self.done(),
            (INTENT, 21..) if number == next && content.len() == 21 + 4 * u32_at(17) as usize => {
                let shard =
                    |i| u16::try_from(u32_at(i)).map_err(|_| format!("shard {}", u32_at(i)));
                let partition = |n: &[u8]| {
                    let n = u32::from_le_bytes(n.try_into().unwrap());
                    self.partitions()
                        .get(n)
                        .ok_or_else(|| format!("partition {n}"))
                };
                let (source, target) = (shard(9)?, shard(13)?);
                let partitions = content[21..].chunks_exact(4).map(partition);
                let partitions = partitions.collect::<Result<Vec<_>, _>>()?;
                self.check(source, target, &partitions)?;
                self.migrations.push(Migration {
                    source,
                    target,
                    partitions,
                    progress: Progress::Announced,
                });
            }
            (kind, len) => {
                return Err(format!(
                "{len} bytes of kind {kind} for migration {number}, where {next} is the next one"
            ))
            }
        }
        Ok(())
    }
}

/// Partitions of an activated directory. The directory stays locked as long as this value exists: nobody else moves them.
#[derive(Debug)]
#[non_exhaustive]
pub struct Routes {
    pub partitions: Partitions,
    pub floor: incarnation::Floor,
    table: Table,
    auth: Arc<DirAuthority>,
    /// The file holds the records of `table`, all on the disk, and nothing else: another one can follow.
    settled: bool,
}

impl Routes {
    /// Changes nothing. Before anything relies on the migrations, `settle` must succeed.
    pub(crate) fn read(auth: &Arc<DirAuthority>, shards: usize) -> Result<Self, StorageError> {
        let data = match fs::read(auth.root().join(FILE)) {
            Ok(data) => data,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return corrupt(format!(
                "{FILE} is missing although META requires it: it is never rebuilt, opening refused"
            ))
            }
            Err(e) => return Err(e.into()),
        };
        let (table, _) = decode(shards, &data)
            .map_err(|e| StorageError::Corrupt(format!("{FILE}: {e}: opening refused")))?;
        Ok(Self {
            partitions: table.partitions(),
            floor: incarnation::Floor::read(auth, shards)?,
            table,
            auth: auth.clone(),
            settled: data.len() == LEN,
        })
    }

    /// Writes the records again, without the incomplete one, in a new file. Those that were read may only be in the memory of the system: a
    /// signal can end the process before their synchronization, and after a synchronization that failed, another one proves nothing.
    pub(crate) fn settle(&mut self) -> Result<(), StorageError> {
        if !self.settled {
            replace(self.auth.root(), &encode(&self.table))?;
            self.settled = true;
        }
        Ok(())
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Announces a migration and returns its number. Nothing moves before `commit`, and nothing will if another migration is announced or if
    /// the process ends.
    pub(crate) fn announce(
        &mut self,
        source: u16,
        target: u16,
        partitions: Vec<Partition>,
    ) -> Result<u64, StorageError> {
        let refused = self.table.check(source, target, &partitions);
        refused.map_err(io::Error::other)?;
        let migration = Migration {
            source,
            target,
            partitions,
            progress: Progress::Announced,
        };
        let number = self.table.migrations.len() as u64 + 1;
        let record = encode_intent(number, &migration);
        self.append(&record, ["routes_intent_write", "routes_intent_sync"])?;
        self.table.migrations.push(migration);
        Ok(number)
    }

    /// Gives the partitions of the announced migration to their target, now and after any restart. An error does not tell whether this has
    /// happened: only the next start knows, and this process must not use these partitions any more.
    pub(crate) fn commit(&mut self) -> Result<(), StorageError> {
        let number = self.table.last_if(Progress::Announced);
        let record = encode_end(COMMIT, number.map_err(io::Error::other)?);
        self.append(&record, ["routes_commit_write", "routes_commit_sync"])?;
        self.table.commit();
        Ok(())
    }

    /// Both shards have the last step of the committed migration on the disk: another one can be announced.
    pub(crate) fn done(&mut self) -> Result<(), StorageError> {
        let number = self.table.last_if(Progress::Committed);
        let record = encode_end(DONE, number.map_err(io::Error::other)?);
        self.append(&record, ["routes_done_write", "routes_done_sync"])?;
        self.table.done();
        Ok(())
    }

    /// Directory of a shard.
    pub(crate) fn shard_dir(&self, shard: u16) -> PathBuf {
        self.auth.root().join(format!("shard-{shard}"))
    }

    /// After an error, the end of the file is unknown: it takes no other record before the next start.
    fn append(&mut self, record: &[u8], points: [&str; 2]) -> Result<(), StorageError> {
        if !std::mem::take(&mut self.settled) {
            let e = format!("{FILE} takes no other migration before the next start");
            return Err(io::Error::other(e).into());
        }
        let path = self.auth.root().join(FILE);
        let mut f = OpenOptions::new().append(true).open(path)?;
        fault(points[0])?;
        f.write_all(record)?;
        fault(points[1])?;
        f.sync_all()?;
        self.settled = true;
        Ok(())
    }
}

/// Content of the file.
pub fn encode(table: &Table) -> Vec<u8> {
    let mut b = MAGIC.to_vec();
    let partitions = table.partitions();
    for n in [VERSION, partitions.shards(), partitions.count()] {
        b.extend_from_slice(&n.to_le_bytes());
    }
    b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
    for (number, m) in (1..).zip(&table.migrations) {
        b.extend(encode_intent(number, m));
        if m.progress != Progress::Announced {
            b.extend(encode_end(COMMIT, number));
        }
        if m.progress == Progress::Done {
            b.extend(encode_end(DONE, number));
        }
    }
    b
}

fn encode_intent(number: u64, m: &Migration) -> Vec<u8> {
    let mut content = vec![INTENT];
    content.extend_from_slice(&number.to_le_bytes());
    let count = m.partitions.len() as u32;
    let partitions = m.partitions.iter().map(|p| p.number());
    for n in [m.source as u32, m.target as u32, count]
        .into_iter()
        .chain(partitions)
    {
        content.extend_from_slice(&n.to_le_bytes());
    }
    encode_record(&content)
}

/// `COMMIT` or `DONE`.
fn encode_end(kind: u8, number: u64) -> Vec<u8> {
    let mut content = vec![kind];
    content.extend_from_slice(&number.to_le_bytes());
    encode_record(&content)
}

fn encode_record(content: &[u8]) -> Vec<u8> {
    let mut b = (content.len() as u32).to_le_bytes().to_vec();
    b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
    b.extend_from_slice(content);
    b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
    b
}

/// Content of the file of a directory of `shards` shards, and length of what was read: the rest is an incomplete record.
pub fn decode(shards: usize, data: &[u8]) -> Result<(Table, usize), String> {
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
    if u32_at(12) as usize != shards {
        return Err(format!(
            "written for {} shard(s), {shards} configured",
            u32_at(12)
        ));
    }
    let mut table = Table::new(Partitions::new(u32_at(12), u32_at(16))?);
    let longest = 21 + 4 * u32_at(16) as usize;
    let mut at = LEN;
    while data.len() - at >= 8 {
        let length = u32_at(at) as usize;
        if u32_at(at + 4) != crc32fast::hash(&data[at..at + 4]) || !(9..=longest).contains(&length)
        {
            return Err(format!("wrong length at offset {at}"));
        }
        let end = at + 8 + length;
        if data.len() < end + 4 {
            break;
        }
        if u32_at(end) != crc32fast::hash(&data[at..end]) {
            return Err(format!("wrong checksum at offset {at}"));
        }
        let read = table.apply(&data[at + 8..end]);
        read.map_err(|e| format!("record at offset {at}: {e}"))?;
        at = end + 4;
    }
    Ok((table, at))
}

/// Succeeds if the file does not exist, or if an interrupted activation has already written this content.
pub(crate) fn check_unused(dir: &Path, partitions: Partitions) -> Result<(), StorageError> {
    match fs::read(dir.join(FILE)) {
        Ok(found) if found != encode(&Table::new(partitions)) => corrupt(format!(
            "{FILE} already exists with another content: it is kept, nothing is changed"
        )),
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}

/// Durably writes the file of a directory where nothing has moved. An existing one is only replaced by itself: after a crash, it may be
/// visible without being durable.
pub(crate) fn publish(dir: &Path, partitions: Partitions) -> Result<(), StorageError> {
    check_unused(dir, partitions)?;
    replace(dir, &encode(&Table::new(partitions)))
}

fn replace(dir: &Path, content: &[u8]) -> Result<(), StorageError> {
    let tmp = dir.join(TMP);
    {
        let mut f = File::create(&tmp)?;
        fault("routes_write")?;
        f.write_all(content)?;
        fault("routes_sync")?;
        f.sync_all()?;
    }
    fault("routes_rename")?;
    fs::rename(&tmp, dir.join(FILE))?;
    fault("routes_dirsync")?;
    sync_dir(dir)?;
    Ok(())
}

#[cfg(test)]
mod tests;
