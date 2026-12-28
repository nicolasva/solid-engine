//! Jobs that come from a *source*: a database where an application writes its jobs, in its own transactions.
//!
//! Internal: these functions are not a public interface and can change at any version.
//!
//! The *relay* of a source reads its rows and gives them to the shards. A job of a source is first *held*: it is in the journal of its shard, but no
//! worker receives it and no client sees it. It is released, and becomes an ordinary job, when the source has the durable proof of its admission.
//! The marker of a held job is its date, which no clock reaches: the journal and the snapshots keep the forms that they have without any source.

use crate::channel_ref::ChannelRef;
use crate::partition::Partition;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

/// Date of a held job.
pub(crate) const HELD: u64 = 1 << 63;
/// Added to the date of a held job when nobody can tell whether it has already run.
pub(crate) const IN_DOUBT: u64 = 1 << 62;

/// True for the date of a held job, in a channel of a source. The clients of the other channels can ask for any date.
pub(crate) fn is_marker(date: u64) -> bool {
    date & !IN_DOUBT == HELD
}

/// What the relay of one source and the shards share, without any lock. A shard never waits for a relay.
pub struct Source {
    channels: Vec<ChannelRef>,
    /// False until the relay has verified that the source and the engine have the same history: no worker receives a job of the source.
    open: AtomicBool,
    /// Batch in progress: the shards refuse the admissions of any other one.
    batch: AtomicU64,
    /// A job of the source was given to a worker or ended, and the disk of its shard has it.
    active: AtomicBool,
    /// For each shard, the smallest mark among its unfinished jobs, as its disk has them.
    unfinished: Box<[AtomicU64]>,
}

/// Value of `Source::unfinished` for a shard without any unfinished job.
pub(crate) const NO_JOB: u64 = u64::MAX;
/// Mark of a job when it is not known. In `Source::unfinished`: such a job exists, or the shard has not said anything.
pub(crate) const UNKNOWN: u64 = 0;

impl Source {
    pub fn new(channels: Vec<ChannelRef>, shards: usize) -> Self {
        Self {
            channels,
            open: AtomicBool::new(false),
            batch: AtomicU64::new(0),
            active: AtomicBool::new(false),
            unfinished: (0..shards).map(|_| AtomicU64::new(UNKNOWN)).collect(),
        }
    }

    /// Channels whose jobs all come from this source.
    pub fn channels(&self) -> &[ChannelRef] {
        &self.channels
    }

    /// Lets the workers receive the jobs of the source, or not.
    pub fn set_open(&self, open: bool) {
        self.open.store(open, Ordering::Release);
    }

    pub(crate) fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    /// Number of the next batch. The former one is closed: an admission that is still on its way will change nothing.
    pub fn next_batch(&self) -> u64 {
        self.batch.fetch_add(1, Ordering::AcqRel) + 1
    }

    pub(crate) fn is_in_progress(&self, batch: u64) -> bool {
        self.batch.load(Ordering::Acquire) == batch
    }

    /// True if a job of the source was given to a worker or ended since the last call. To call *before* the choice of the link of the next mark.
    pub fn take_activity(&self) -> bool {
        self.active.swap(false, Ordering::AcqRel)
    }

    /// Nothing can be told about the jobs of this shard.
    pub(crate) fn lose(&self, shard: usize) {
        self.unfinished[shard].store(UNKNOWN, Ordering::Release);
    }

    /// Greatest mark such that every job delivered up to it has ended, or `None` when it cannot be told. `last` is the last mark whose jobs are all
    /// released, those of the former marks included, with the answers of their shards.
    pub fn finished(&self, last: u64) -> Option<u64> {
        let marks = self.unfinished.iter().map(|m| m.load(Ordering::Acquire));
        let least = marks.min().unwrap_or(NO_JOB);
        least.checked_sub(1).map(|before| before.min(last))
    }
}

/// One row of a source, for the shard of its key.
#[derive(Clone, Debug)]
pub struct Intent {
    pub batch: u64,
    pub job_id: u128,
    pub channel: ChannelRef,
    /// Given if and only if the directory is activated.
    pub partition: Option<Partition>,
    pub priority: u8,
    /// 0 = default value from the configuration.
    pub max_attempts: u32,
    pub payload: Vec<u8>,
    /// An operator decided to run the job, whatever happened before.
    pub again: bool,
}

/// Answer of a shard to an [`Intent`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// The job is held, now or since a former admission of the same row.
    Held,
    /// The shard has no room.
    Full,
    /// The relay does not wait for this batch any more: nothing was done.
    Closed,
    /// The shard has already released this job: the source and the engine do not have the same history.
    Diverged,
    /// The row can never be admitted as it is.
    Refused(Refusal),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The identifier 0 is not one.
    InvalidId,
    PayloadTooLarge,
    /// Another job has this identifier.
    IdTaken,
}

/// Jobs of a source that its relay has to deal with, in one shard.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reports {
    /// Released jobs whose mark was lost by a restart. The source knows it.
    pub unmarked: Vec<u128>,
    /// Dead jobs whose row does not say it yet.
    pub dead: Vec<u128>,
}

/// What a shard has to say to the relays, once its disk has everything that came before.
pub struct News {
    pub(crate) shard: usize,
    /// Smallest mark among the unfinished jobs of the source, and whether something happened.
    pub(crate) sources: Vec<(Arc<Source>, u64, bool)>,
}

impl News {
    /// `durable`: the disk of the shard has every record that came before. Otherwise nothing can be told about its jobs any more.
    pub fn tell(self, durable: bool) {
        for (source, least, active) in self.sources {
            if !durable {
                source.lose(self.shard);
                continue;
            }
            source.unfinished[self.shard].store(least, Ordering::Release);
            if active {
                source.active.store(true, Ordering::Release);
            }
        }
    }
}
