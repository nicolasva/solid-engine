//! Logical WAL records (redo). A record replayed via `Shard::apply`
//! produces exactly the same mutation as the live operation that emitted it.

use crate::channel_ref::ChannelRef;
use crate::partition::{Partition, Partitions};
use crate::JobState;
use std::borrow::Cow;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    Push {
        job_id: u128,
        channel_id: u16,
        priority: u8,
        max_attempts: u32,
        created_at: u64,
        scheduled_at: u64,
        payload: Vec<u8>,
    },
    /// C2.4-c2 (type 8): Push of an Exact channel. `channel` is encoded on 4 LE bytes by `ChannelRef::to_wire`, bit 31 = 1 mandatory.
    /// Records 2 to 7 are unchanged: they only carry `job_id`.
    PushExact {
        job_id: u128,
        channel: ChannelRef,
        priority: u8,
        max_attempts: u32,
        created_at: u64,
        scheduled_at: u64,
        payload: Vec<u8>,
    },
    Claim {
        job_id: u128,
        reservation_id: u64,
        fencing_token: u64,
        lease_deadline: u64,
    },
    Extend {
        job_id: u128,
        lease_deadline: u64,
    },
    Ack {
        job_id: u128,
        at: u64,
    },
    Retry {
        job_id: u128,
        at: u64,
        scheduled_at: u64,
    },
    Dead {
        job_id: u128,
        at: u64,
    },
    Cancel {
        job_id: u128,
        at: u64,
    },
}

pub const RECORD_VERSION: u8 = 1;

/// Types of the pushes of an activated directory: the partition (u32), then the payload of a `Push` (type 1) or of a `PushExact` (type 8).
/// They have no variant in `Record`: an older engine refuses them, and `Record` stays the one of the published crates.
const PUSH_IN_PARTITION: u8 = 9;
const PUSH_EXACT_IN_PARTITION: u8 = 10;

impl Record {
    pub fn job_id(&self) -> u128 {
        match self {
            Self::Push { job_id, .. }
            | Self::PushExact { job_id, .. }
            | Self::Claim { job_id, .. }
            | Self::Extend { job_id, .. }
            | Self::Ack { job_id, .. }
            | Self::Retry { job_id, .. }
            | Self::Dead { job_id, .. }
            | Self::Cancel { job_id, .. } => *job_id,
        }
    }

    pub fn record_type(&self) -> u8 {
        match self {
            Self::Push { .. } => 1,
            Self::Claim { .. } => 2,
            Self::Extend { .. } => 3,
            Self::Ack { .. } => 4,
            Self::Retry { .. } => 5,
            Self::Dead { .. } => 6,
            Self::Cancel { .. } => 7,
            Self::PushExact { .. } => 8,
        }
    }

    /// Exact size on disk: 32-byte header + payload + 4-byte CRC32.
    pub fn wire_len(&self) -> u64 {
        let payload = match self {
            Self::Push { payload, .. } => 27 + payload.len(),
            Self::PushExact { payload, .. } => 29 + payload.len(),
            Self::Claim { .. } => 24,
            Self::Retry { .. } => 16,
            Self::Extend { .. } | Self::Ack { .. } | Self::Dead { .. } | Self::Cancel { .. } => 8,
        };
        (36 + payload) as u64
    }

    pub fn is_push(&self) -> bool {
        matches!(self, Self::Push { .. } | Self::PushExact { .. })
    }

    pub fn encode_payload(&self) -> Vec<u8> {
        let mut w = Wr::default();
        self.write_payload(&mut w);
        w.0
    }

    fn write_payload(&self, w: &mut Wr) {
        match self {
            Self::Push {
                channel_id,
                priority,
                max_attempts,
                created_at,
                scheduled_at,
                payload,
                ..
            } => {
                w.u16(*channel_id);
                w.u8(*priority);
                w.u32(*max_attempts);
                w.u64(*created_at);
                w.u64(*scheduled_at);
                w.bytes(payload);
            }
            Self::PushExact {
                channel,
                priority,
                max_attempts,
                created_at,
                scheduled_at,
                payload,
                ..
            } => {
                w.u32(channel.to_wire());
                w.u8(*priority);
                w.u32(*max_attempts);
                w.u64(*created_at);
                w.u64(*scheduled_at);
                w.bytes(payload);
            }
            Self::Claim {
                reservation_id,
                fencing_token,
                lease_deadline,
                ..
            } => {
                w.u64(*reservation_id);
                w.u64(*fencing_token);
                w.u64(*lease_deadline);
            }
            Self::Extend { lease_deadline, .. } => w.u64(*lease_deadline),
            Self::Ack { at, .. } | Self::Dead { at, .. } | Self::Cancel { at, .. } => w.u64(*at),
            Self::Retry {
                at, scheduled_at, ..
            } => {
                w.u64(*at);
                w.u64(*scheduled_at);
            }
        }
    }

    /// Reads a record of an activated directory: those of every directory, and the pushes with their partition. A push without one
    /// was written before the activation.
    pub fn decode_in(
        partitions: Partitions,
        record_type: u8,
        job_id: u128,
        payload: &[u8],
    ) -> Result<(Self, Option<Partition>), String> {
        let plain = match record_type {
            PUSH_IN_PARTITION => 1,
            PUSH_EXACT_IN_PARTITION => 8,
            _ => return Ok((Self::decode(record_type, job_id, payload)?, None)),
        };
        let mut r = Rd(payload);
        let number = r.u32()?;
        let partition = partitions.get(number).ok_or_else(|| {
            format!(
                "record type {record_type}: partition {number} outside 0..{}",
                partitions.count()
            )
        })?;
        Ok((Self::decode(plain, job_id, r.0)?, Some(partition)))
    }

    pub fn decode(record_type: u8, job_id: u128, payload: &[u8]) -> Result<Self, String> {
        let mut r = Rd(payload);
        let rec = match record_type {
            1 => Self::Push {
                job_id,
                channel_id: r.u16()?,
                priority: r.u8()?,
                max_attempts: r.u32()?,
                created_at: r.u64()?,
                scheduled_at: r.u64()?,
                payload: r.bytes()?,
            },
            2 => Self::Claim {
                job_id,
                reservation_id: r.u64()?,
                fencing_token: r.u64()?,
                lease_deadline: r.u64()?,
            },
            3 => Self::Extend {
                job_id,
                lease_deadline: r.u64()?,
            },
            4 => Self::Ack {
                job_id,
                at: r.u64()?,
            },
            5 => Self::Retry {
                job_id,
                at: r.u64()?,
                scheduled_at: r.u64()?,
            },
            6 => Self::Dead {
                job_id,
                at: r.u64()?,
            },
            7 => Self::Cancel {
                job_id,
                at: r.u64()?,
            },
            8 => {
                let channel =
                    ChannelRef::from_wire(r.u32()?).map_err(|e| format!("record type 8: {e}"))?;
                if !channel.is_exact() {
                    return Err("record type 8 requires an Exact channel reference".into());
                }
                Self::PushExact {
                    job_id,
                    channel,
                    priority: r.u8()?,
                    max_attempts: r.u32()?,
                    created_at: r.u64()?,
                    scheduled_at: r.u64()?,
                    payload: r.bytes()?,
                }
            }
            t => return Err(format!("unknown record type {t}")),
        };
        r.finish()?;
        Ok(rec)
    }
}

const IMAGE_BEGIN: u8 = 11;
const IMAGE_ENTRY: u8 = 12;
const IMAGE_END: u8 = 13;
const ACTIVATE: u8 = 14;
const RELEASE: u8 = 15;

/// Step of a migration in the journal of one of its two shards. Only an activated directory has some: any other one refuses these types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationStep<'a> {
    /// The image of the partitions begins in the journal of their target. It replaces an older one that was not activated.
    ImageBegin { migration: u64, source: u16 },
    /// A job or a trace of the image, as `Shard::image` gives it.
    ImageEntry { job_id: u128, entry: &'a [u8] },
    /// The image is complete: number of its entries, checksum of their bytes, and `Shard::image_date`.
    ImageEnd {
        migration: u64,
        entries: u64,
        checksum: u32,
        date: u64,
    },
    /// The target takes the partitions with their image.
    Activate { migration: u64 },
    /// The source removes the partitions.
    Release { migration: u64 },
}

impl<'a> MigrationStep<'a> {
    /// Type, identifier and payload, as written in the WAL.
    pub fn encoded(&self) -> (u8, u128, Cow<'a, [u8]>) {
        let mut w = Wr::default();
        let (record_type, migration) = match *self {
            Self::ImageBegin { migration, source } => {
                w.u16(source);
                (IMAGE_BEGIN, migration)
            }
            Self::ImageEntry { job_id, entry } => return (IMAGE_ENTRY, job_id, entry.into()),
            Self::ImageEnd {
                migration,
                entries,
                checksum,
                date,
            } => {
                w.u64(entries);
                w.u32(checksum);
                w.u64(date);
                (IMAGE_END, migration)
            }
            Self::Activate { migration } => (ACTIVATE, migration),
            Self::Release { migration } => (RELEASE, migration),
        };
        (record_type, migration.into(), w.0.into())
    }

    /// `None` for a record of another type.
    pub fn decode(record_type: u8, id: u128, payload: &'a [u8]) -> Result<Option<Self>, String> {
        let migration = match record_type {
            IMAGE_ENTRY => {
                let (job_id, entry) = (id, payload);
                return Ok(Some(Self::ImageEntry { job_id, entry }));
            }
            IMAGE_BEGIN | IMAGE_END | ACTIVATE | RELEASE => u64::try_from(id)
                .map_err(|_| format!("record type {record_type}: migration {id:#x}"))?,
            _ => return Ok(None),
        };
        let mut r = Rd(payload);
        let step = match record_type {
            IMAGE_BEGIN => Self::ImageBegin {
                migration,
                source: r.u16()?,
            },
            IMAGE_END => Self::ImageEnd {
                migration,
                entries: r.u64()?,
                checksum: r.u32()?,
                date: r.u64()?,
            },
            ACTIVATE => Self::Activate { migration },
            _ => Self::Release { migration },
        };
        r.finish()?;
        Ok(Some(step))
    }
}

/// Records produced by a shard since its last batch, in order. In an activated directory, each push goes with its partition.
///
/// The queue between a shard and its journal reserves the place of 65,536 batches when the engine starts: without partitions, a batch is no
/// larger than the list of its records.
#[derive(Debug)]
pub struct LogBatch(Batch);

#[derive(Debug)]
enum Batch {
    Records(Vec<Record>),
    /// With the partitions of the pushes, in the same order.
    InPartitions(Box<(Vec<Record>, Vec<Partition>)>),
}

impl LogBatch {
    pub(crate) fn push(&mut self, rec: Record, partition: Option<Partition>) {
        debug_assert!(partition.is_none() || rec.is_push());
        match (&mut self.0, partition) {
            (Batch::Records(records), None) => records.push(rec),
            (Batch::Records(records), Some(partition)) => {
                let mut records = std::mem::take(records);
                records.push(rec);
                self.0 = Batch::InPartitions(Box::new((records, vec![partition])));
            }
            (Batch::InPartitions(batch), partition) => {
                batch.0.push(rec);
                batch.1.extend(partition);
            }
        }
    }

    pub fn records(&self) -> &[Record] {
        match &self.0 {
            Batch::Records(records) => records,
            Batch::InPartitions(batch) => &batch.0,
        }
    }

    fn partitions(&self) -> &[Partition] {
        match &self.0 {
            Batch::Records(_) => &[],
            Batch::InPartitions(batch) => &batch.1,
        }
    }

    pub fn into_records(self) -> Vec<Record> {
        match self.0 {
            Batch::Records(records) => records,
            Batch::InPartitions(batch) => batch.0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.records().is_empty()
    }

    pub fn len(&self) -> usize {
        self.records().len()
    }

    /// Exact size on disk (see `Record::wire_len`).
    pub fn wire_len(&self) -> u64 {
        let records: u64 = self.records().iter().map(Record::wire_len).sum();
        records + 4 * self.partitions().len() as u64
    }

    /// True if a directory accepts this batch: when it is activated, every push has its partition; otherwise, none has one.
    pub fn is_for(&self, activated: bool) -> bool {
        let pushes = self.records().iter().filter(|r| r.is_push());
        self.partitions().len() == if activated { pushes.count() } else { 0 }
    }

    /// Type, job and payload of each record, as written in the WAL.
    pub fn encoded(&self) -> impl Iterator<Item = (u8, u128, Vec<u8>)> + '_ {
        let mut partitions = self.partitions().iter();
        self.records().iter().map(move |rec| {
            let partition = rec.is_push().then(|| partitions.next()).flatten();
            let Some(partition) = partition else {
                return (rec.record_type(), rec.job_id(), rec.encode_payload());
            };
            let mut w = Wr::default();
            w.u32(partition.number());
            rec.write_payload(&mut w);
            let record_type = match rec {
                Record::PushExact { .. } => PUSH_EXACT_IN_PARTITION,
                _ => PUSH_IN_PARTITION,
            };
            (record_type, rec.job_id(), w.0)
        })
    }
}

/// Batch of a directory without partitions.
impl From<Vec<Record>> for LogBatch {
    fn from(records: Vec<Record>) -> Self {
        Self(Batch::Records(records))
    }
}

impl Default for LogBatch {
    fn default() -> Self {
        Vec::new().into()
    }
}

#[derive(Default)]
pub(crate) struct Wr(pub Vec<u8>);

impl Wr {
    pub fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    pub fn u16(&mut self, v: u16) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u128(&mut self, v: u128) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    /// Several numbers in one copy: the room is checked once, not for each of them.
    pub fn u32s<const N: usize>(&mut self, v: [u32; N]) {
        self.0
            .extend_from_slice(v.map(u32::to_le_bytes).as_flattened());
    }
    pub fn u64s<const N: usize>(&mut self, v: [u64; N]) {
        self.0
            .extend_from_slice(v.map(u64::to_le_bytes).as_flattened());
    }
    pub fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.0.extend_from_slice(b);
    }
}

pub(crate) struct Rd<'a>(pub &'a [u8]);

impl<'a> Rd<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.0.len() < n {
            return Err("truncated data".into());
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    pub fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16, String> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn u128(&mut self) -> Result<u128, String> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    pub fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }
    pub fn finish(self) -> Result<(), String> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err("trailing bytes".into())
        }
    }
}

pub(crate) fn state_from(v: u8) -> Result<JobState, String> {
    JobState::from_u8(v).ok_or_else(|| format!("invalid job state {v}"))
}
