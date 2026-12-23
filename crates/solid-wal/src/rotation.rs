//! Rotation of the active segment: at snapshot end beyond a threshold (E9-B6G; without threshold, on every
//! snapshot), or before a batch that would exceed the safety ceiling.

use crate::fault::trace_op;
use crate::segment::{self, MAGIC};
use crate::trace;
use crate::writer::Writer;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Monotonic counters of segments created by rotation, by origin: `append` (safety rotation before a batch,
/// header attributable to the batch) and `snapshot` (rotation at snapshot end, attributable to maintenance).
/// Incremented after the full success of the segment creation. The initial creation (recovery) is not counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalRotations {
    pub append: u64,
    pub snapshot: u64,
}

/// Rotation counters (observable; incremented only on a rotation or an exception).
pub static WAL_ROTATIONS_SNAPSHOT: AtomicU64 = AtomicU64::new(0);
pub static WAL_ROTATIONS_HARD: AtomicU64 = AtomicU64::new(0);
/// Batches larger than the ceiling, written alone in an empty segment (exception bounded to one batch).
pub static WAL_OVERSIZE_BATCHES: AtomicU64 = AtomicU64::new(0);

impl Writer {
    /// Rotation configuration: threshold at snapshot end (0 = rotation on every snapshot, historical) and ceiling of
    /// the active segment (never below the threshold; disabled without threshold).
    pub fn set_rotation(&mut self, rotate_bytes: u64, hard_bytes: u64) {
        self.rotate_bytes = rotate_bytes;
        self.hard_bytes = if rotate_bytes == 0 {
            0
        } else {
            hard_bytes.max(rotate_bytes)
        };
    }

    /// Rotation counters of this instance. Batches, snapshot rotations and segment creation run on the same thread
    /// (writer): the difference of `append` before/after a call is attributable to that call.
    pub fn rotations(&self) -> WalRotations {
        self.rotations
    }

    /// True if a snapshot covering the records before `new_first` must open a new segment at `new_first`: never
    /// when the active segment already starts there, and only once the threshold is reached (always without
    /// threshold).
    pub fn rotation_due(&self, new_first: u64) -> bool {
        new_first != self.segment_first_seq
            && (self.rotate_bytes == 0 || self.segment_bytes >= self.rotate_bytes)
    }

    /// Snapshot rotation: new segment created and activated at `new_first`. The caller synchronizes the records of
    /// the active segment first. The active segment changes only after the creation fully succeeds.
    pub fn rotate_for_snapshot(&mut self, new_first: u64) -> io::Result<()> {
        self.file = segment::create(&self.dir, new_first, Some(&self.clock))?;
        self.segment_first_seq = new_first;
        self.segment_bytes = MAGIC.len() as u64;
        WAL_ROTATIONS_SNAPSHOT.fetch_add(1, Relaxed);
        self.rotations.snapshot += 1;
        self.note_created(new_first);
        Ok(())
    }

    /// Old segment synchronized, then new segment created and activated at `first_seq`. `file`,
    /// `segment_first_seq` and `segment_bytes` change only after the creation fully succeeds.
    fn rotate_segment(&mut self, first_seq: u64) -> io::Result<()> {
        self.sync()?;
        trace_op("sync_prev");
        self.file = segment::create(&self.dir, first_seq, Some(&self.clock))?;
        self.segment_first_seq = first_seq;
        self.segment_bytes = MAGIC.len() as u64;
        self.rotations.append += 1;
        self.note_created(first_seq);
        Ok(())
    }

    /// Safety rotation: before assigning the batch's sequences, if appending it would exceed the ceiling.
    /// A batch larger than the ceiling is written alone in an empty segment (exception bounded to one batch).
    pub(crate) fn rotate_if_over_hard(&mut self, first_seq: u64, batch_len: u64) -> io::Result<()> {
        let magic = MAGIC.len() as u64;
        if self.segment_bytes + batch_len <= self.hard_bytes {
            return Ok(());
        }
        if self.segment_bytes > magic {
            let span = trace::Span::start(trace::HARD_ROTATE);
            self.rotate_segment(first_seq)?;
            span.finish();
            WAL_ROTATIONS_HARD.fetch_add(1, Relaxed);
        }
        if magic + batch_len > self.hard_bytes {
            WAL_OVERSIZE_BATCHES.fetch_add(1, Relaxed);
        }
        Ok(())
    }
}
