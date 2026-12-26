//! Logical partitions of an activated data directory: the unit whose owner can change, and that is never split.
//!
//! `partition = hash(channel, key) mod count`, with the hash that chooses the shard in every directory. `count` is a multiple of the number
//! of shards, so `partition mod shards` is the shard that the key already had: the activation of a directory moves nothing.

use crate::channel_ref::ChannelRef;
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
