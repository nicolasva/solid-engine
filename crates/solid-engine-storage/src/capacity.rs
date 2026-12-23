//! Bridge between the WAL and the disk-capacity registry (C1b/C1c): segment events, durability proofs of the
//! segment removals, and the sequence bounds up to which a new snapshot would release segments.

use crate::coordinator::Wal;
use solid_engine_core::capacity::SyncProof;
use solid_snapshot::publication::diag_mode;
use solid_wal::{SegEvent, SegmentFact};
use std::io;

impl Wal {
    /// C1b-A: enables segment event recording (disabled by default, no effect on the WAL).
    pub fn enable_segment_events(&mut self) {
        self.writer.enable_segment_events();
    }

    /// Segment events recorded since the last call (successful creations and unlinks, in order).
    pub fn drain_segment_events(&mut self) -> Vec<SegEvent> {
        self.writer.drain_segment_events()
    }

    /// Incarnation of this instance (binds proofs and tokens; process-wide counter, never persisted).
    pub fn gen(&self) -> u64 {
        self.writer.gen()
    }

    /// `first_seq` of the active segment.
    pub fn active_segment_first_seq(&self) -> u64 {
        self.writer.active_segment_first_seq()
    }

    /// Bytes of the active segment (header included).
    pub fn active_segment_bytes(&self) -> u64 {
        self.writer.active_segment_bytes()
    }

    /// Current proof: all unlinks with stamp <= `stamp` precede the start of a successful `sync_dir`.
    pub fn sync_proof(&self) -> SyncProof {
        SyncProof::new(
            self.writer.gen(),
            self.writer.shard_id(),
            self.writer.clock().synced(),
        )
    }

    /// C1b-B: explicit `sync_dir` on the segments directory, only if unlinks remain that are not covered by
    /// a proof (`published > synced`). Capture BEFORE, publication of the captured stamp AFTER success. `Ok(false)`: no I/O.
    pub fn sync_dir_barrier(&self) -> io::Result<bool> {
        self.writer.sync_dir_barrier()
    }

    /// WAL segments present (length, physical identity), to initialize the registry after recovery.
    pub fn segment_facts(&self) -> io::Result<Vec<SegmentFact>> {
        self.writer.segment_facts()
    }

    /// C1c: sequence bound that `remove_covered` would use after a new snapshot, conservatively estimated
    /// (a bound that is too low only underestimates the removable segments). `None`: no removal
    /// (diagnostic mode). One generation: the new snapshot's sequence, at least `last_seq`; two generations:
    /// the previous snapshot, or the new one if there is none.
    pub fn reclaim_bound(&self) -> Option<u64> {
        if diag_mode() != 0 {
            return None;
        }
        if self.retain_generations >= 2 && self.snapshot_seq > 0 {
            return Some(self.snapshot_seq);
        }
        Some(self.last_seq())
    }

    /// R_2: bound after two additional snapshots (S2 then S3). With two generations and an existing snapshot,
    /// S3 would have S2 as its bound, whose sequence is at least the current `last_seq`; otherwise identical to `reclaim_bound`.
    pub fn reclaim_bound_two_steps(&self) -> Option<u64> {
        if diag_mode() != 0 {
            return None;
        }
        Some(self.last_seq())
    }
}
