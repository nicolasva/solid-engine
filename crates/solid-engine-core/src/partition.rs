//! Logical partitions of an activated data directory: the unit whose owner can change, and that is never split.
//!
//! `partition = hash(channel, key) mod count`, with the hash that chooses the shard in every directory. `count` is a multiple of the number
//! of shards, so `partition mod shards` is the shard that the key already had: the activation of a directory moves nothing.

use crate::channel_ref::ChannelRef;
use crate::record::{Rd, Wr};
use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroU32;

/// Partitions created for each shard by the activation of a directory.
pub const PARTITIONS_PER_SHARD: u32 = 256;

/// Number written for a job whose partition is not known; never a partition (`Partitions::new` bounds the count).
const UNKNOWN: u32 = u32::MAX;

/// Number of a partition. Stored plus one, so that `Option<Partition>` takes 4 bytes in each job and in each trace.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Partition(NonZeroU32);

impl Partition {
    pub fn number(self) -> u32 {
        self.0.get() - 1
    }
}

impl fmt::Debug for Partition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Partition({})", self.number())
    }
}

/// Division of an activated directory: `count` partitions for `shards` shards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Partitions {
    shards: u32,
    count: u32,
}

impl Partitions {
    /// Largest number of partitions: the one of the largest engine.
    pub const MAX: u32 = PARTITIONS_PER_SHARD * crate::MAX_SHARDS as u32;

    /// Division chosen by the activation of a directory of `shards` shards.
    pub fn for_shards(shards: usize) -> Result<Self, String> {
        let shards = u32::try_from(shards).unwrap_or(u32::MAX);
        Self::new(shards, shards.saturating_mul(PARTITIONS_PER_SHARD))
    }

    pub fn new(shards: u32, count: u32) -> Result<Self, String> {
        if shards == 0 || count == 0 || !count.is_multiple_of(shards) || count > Self::MAX {
            return Err(format!(
                "{count} partitions for {shards} shard(s): a multiple of the number of shards is required, at most {}",
                Self::MAX
            ));
        }
        Ok(Self { shards, count })
    }

    pub fn shards(&self) -> u32 {
        self.shards
    }

    pub fn count(&self) -> u32 {
        self.count
    }

    /// Partition of a key. A job without a key uses its identifier, as for the choice of the shard.
    pub fn of(&self, channel: ChannelRef, key: &[u8]) -> Partition {
        let number = crate::routing_hash(channel, key) % self.count as u64;
        self.get(number as u32)
            .expect("reduced modulo the number of partitions")
    }

    /// Partition `number`, if the directory has it.
    pub fn get(&self, number: u32) -> Option<Partition> {
        if number >= self.count {
            return None;
        }
        NonZeroU32::new(number + 1).map(Partition)
    }

    /// Shard that owns `partition` as long as no migration has moved it.
    pub fn initial_owner(&self, partition: Partition) -> usize {
        (partition.number() % self.shards) as usize
    }

    /// Number written in a snapshot, where the partition of an older job is not known.
    pub(crate) fn encode(partition: Option<Partition>) -> u32 {
        partition.map_or(UNKNOWN, Partition::number)
    }

    pub(crate) fn decode(&self, number: u32) -> Result<Option<Partition>, String> {
        if number == UNKNOWN {
            return Ok(None);
        }
        self.get(number)
            .map(Some)
            .ok_or_else(|| format!("partition {number} outside 0..{}", self.count))
    }
}

/// Set of partitions of one directory: one bit for each of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PartitionSet(Vec<u64>);

impl PartitionSet {
    pub(crate) fn new(all: Partitions, content: impl IntoIterator<Item = Partition>) -> Self {
        let mut set = Self(vec![0; all.count.div_ceil(64) as usize]);
        for partition in content {
            set.set(partition, true);
        }
        set
    }

    pub(crate) fn contains(&self, partition: Partition) -> bool {
        let n = partition.number();
        self.0
            .get(n as usize / 64)
            .is_some_and(|word| word >> (n % 64) & 1 == 1)
    }

    fn set(&mut self, partition: Partition, present: bool) {
        let n = partition.number();
        let bit = 1 << (n % 64);
        let word = &mut self.0[n as usize / 64];
        *word = if present { *word | bit } else { *word & !bit };
    }
}

/// Partitions that one shard holds: nobody else changes their jobs. A shard begins with those of its keys, then each migration takes some
/// from one shard and gives them to another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldPartitions {
    all: Partitions,
    held: PartitionSet,
    /// Partitions that this shard has received or given, with their last migration here.
    moved: BTreeMap<Partition, u64>,
}

impl HeldPartitions {
    /// Partitions of `shard` before the first migration.
    pub fn initial(all: Partitions, shard: usize) -> Self {
        let own = (0..all.count)
            .skip(shard)
            .step_by(all.shards as usize)
            .filter_map(|number| all.get(number))
            .filter(|partition| all.initial_owner(*partition) == shard);
        Self {
            all,
            held: PartitionSet::new(all, own),
            moved: BTreeMap::new(),
        }
    }

    pub fn partitions(&self) -> Partitions {
        self.all
    }

    pub fn contains(&self, partition: Partition) -> bool {
        self.held.contains(partition)
    }

    /// `migration` gives `partition` to the shard, or takes it away.
    pub fn record(&mut self, migration: u64, partition: Partition, held: bool) {
        self.held.set(partition, held);
        self.moved.insert(partition, migration);
    }

    /// Partitions that this shard has received or given, whether it holds them now, and their last migration here.
    pub fn moved(&self) -> impl Iterator<Item = (Partition, bool, u64)> + '_ {
        let held = |partition| self.contains(partition);
        self.moved.iter().map(move |(p, m)| (*p, held(*p), *m))
    }

    /// Size in a snapshot.
    pub(crate) fn len_encoded(&self) -> usize {
        8 + 13 * self.moved.len()
    }

    /// Head of a snapshot V4: number of partitions of the directory (u32), number of those that this shard has received or given (u32), then
    /// for each of them, in the order of their numbers: partition (u32), held (u8, 0 or 1), last migration here (u64).
    pub(crate) fn write(&self, w: &mut Wr) {
        w.u32(self.all.count);
        w.u32(self.moved.len() as u32);
        for (partition, held, migration) in self.moved() {
            w.u32(partition.number());
            w.u8(held as u8);
            w.u64(migration);
        }
    }

    pub(crate) fn read(all: Partitions, shard: usize, r: &mut Rd) -> Result<Self, String> {
        let (count, moved) = (r.u32()?, r.u32()?);
        if count != all.count {
            return Err(format!("{count} partitions, expected {}", all.count));
        }
        let mut held = Self::initial(all, shard);
        for _ in 0..moved {
            let (number, here, migration) = (r.u32()?, r.u8()?, r.u64()?);
            let last = held.moved.last_key_value().map(|(last, _)| *last);
            match all.get(number) {
                Some(p) if last < Some(p) && here < 2 && migration > 0 => {
                    held.record(migration, p, here == 1)
                }
                _ => return Err(format!("wrong list of moved partitions at {number}")),
            }
        }
        Ok(held)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{shard_for, shard_for_ref};

    #[test]
    fn only_a_multiple_of_the_number_of_shards_is_accepted() {
        assert_eq!(std::mem::size_of::<Option<Partition>>(), 4);
        let p = Partitions::for_shards(4).unwrap();
        assert_eq!((p.shards(), p.count()), (4, 1024));
        assert_eq!(
            Partitions::for_shards(crate::MAX_SHARDS).unwrap().count(),
            Partitions::MAX
        );
        for (shards, count) in [(0, 0), (0, 256), (4, 0), (4, 1023), (1, u32::MAX)] {
            assert!(
                Partitions::new(shards, count).is_err(),
                "{shards} shards, {count} partitions"
            );
        }
        assert!(Partitions::for_shards(crate::MAX_SHARDS + 1).is_err());
        assert!(Partitions::for_shards(usize::MAX).is_err());
    }

    /// The activation moves nothing: the initial owner of the partition of a key is the shard that the key already had.
    #[test]
    fn the_initial_owner_is_the_shard_of_the_key() {
        for shards in [1usize, 2, 3, 4, 7, 16, 4096] {
            let partitions = Partitions::for_shards(shards).unwrap();
            for i in 0..5_000u32 {
                let key = i.wrapping_mul(0x9E37_79B9).to_le_bytes();
                let legacy = ChannelRef::legacy(i as u16);
                let exact = ChannelRef::exact(i + 1).unwrap();
                assert_eq!(
                    partitions.initial_owner(partitions.of(legacy, &key)),
                    shard_for(i as u16, &key, shards)
                );
                assert_eq!(
                    partitions.initial_owner(partitions.of(exact, &key)),
                    shard_for_ref(exact, &key, shards)
                );
            }
        }
    }

    /// The numbers are on disk for as long as the directory exists. Expected values computed outside the engine: FNV-1a on 64 bits of the
    /// channel and of the key, modulo the number of partitions.
    #[test]
    fn the_partition_of_a_key_never_changes() {
        let (legacy, exact) = (ChannelRef::legacy, |id| ChannelRef::exact(id).unwrap());
        let job = 42u128.to_le_bytes();
        for (shards, expected) in [
            (2, [114, 153, 164, 110, 464, 499, 433]),
            (4, [626, 153, 676, 110, 976, 1011, 945]),
            (16, [1650, 153, 2724, 2158, 4048, 3059, 2993]),
        ] {
            let partitions = Partitions::for_shards(shards).unwrap();
            let number = |channel, key: &[u8]| partitions.of(channel, key).number();
            assert_eq!(
                [
                    number(legacy(7), b""),
                    number(legacy(7), b"key"),
                    number(legacy(65_535), b"customer-42"),
                    number(legacy(1), &job),
                    number(exact(5), b"key"),
                    number(exact(5), &job),
                    number(exact(0x7FFF_FFFF), b"customer-42"),
                ],
                expected,
                "{shards} shards"
            );
        }
    }

    #[test]
    fn numbers_survive_the_snapshot_encoding() {
        let p = Partitions::for_shards(2).unwrap();
        for n in [0, 1, 511] {
            let partition = p.get(n);
            assert_eq!(partition.unwrap().number(), n);
            assert_eq!(p.decode(Partitions::encode(partition)), Ok(partition));
        }
        assert_eq!(p.decode(Partitions::encode(None)), Ok(None));
        assert_eq!(p.get(512), None);
        assert!(p.decode(512).is_err());
        assert!(p.decode(u32::MAX - 1).is_err());
    }
}
