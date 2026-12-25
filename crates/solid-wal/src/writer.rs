//! The single writer of a shard's WAL: active segment, next sequence, and the bookkeeping of segment creations and
//! unlinks for the capacity registry (C1b-A).

use crate::fault;
use crate::rotation::WalRotations;
use crate::segment::{self, ident_of};
use crate::sync::DirSyncClock;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Incarnation of a `Writer`: process counter (never persisted), tied to the synchronization proofs.
static WAL_GEN: AtomicU64 = AtomicU64::new(1);

/// Segment event recorded for the capacity registry (C1b-A), only if `enable_segment_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegEvent {
    Created {
        first_seq: u64,
        ident: Option<(u64, u64)>,
    },
    /// `ident` and `len` come from a `stat` taken just before the unlink; `stamp` = rank of the unlink (DirSyncClock).
    Unlinked {
        first_seq: u64,
        stamp: u64,
        ident: Option<(u64, u64)>,
        len: Option<u64>,
    },
}

/// WAL segment present on disk (registry opening).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFact {
    pub first_seq: u64,
    pub len: u64,
    pub ident: Option<(u64, u64)>,
}

/// Sole writer of a shard's segments: appends, rotations and unlinks go through `&mut Writer`, hence are serialized.
pub struct Writer {
    pub(crate) dir: PathBuf,
    pub(crate) shard_id: u16,
    pub(crate) file: File,
    pub(crate) segment_first_seq: u64,
    pub(crate) next_seq: u64,
    pub(crate) unsynced: bool,
    /// Bytes of the active segment (header included).
    pub(crate) segment_bytes: u64,
    /// E9-B6G (experimental): rotation threshold at snapshot end, 0 = rotation on every snapshot (historical).
    pub(crate) rotate_bytes: u64,
    /// Active segment ceiling: safety rotation before a batch, 0 = disabled.
    pub(crate) hard_bytes: u64,
    /// Segment rotations performed by this instance (read-only, no effect on rotation).
    pub(crate) rotations: WalRotations,
    /// C1b-A: incarnation, proof clock, rank of segment unlinks and recorded events.
    gen: u64,
    pub(crate) clock: Arc<DirSyncClock>,
    unlinks_done: u64,
    track_events: bool,
    events: Vec<SegEvent>,
}

impl Writer {
    /// Writer of the segments of `dir`, appending to `file`: the active segment, whose first record is
    /// `segment_first_seq` and which holds `segment_bytes` bytes (header included). The next record gets `next_seq`.
    /// The records already in this segment count as not synchronized: a killed process may have left them in the cache of
    /// the kernel. Rotation is disabled until `set_rotation`. Each writer receives a new incarnation.
    pub fn new(
        dir: &Path,
        shard_id: u16,
        file: File,
        segment_first_seq: u64,
        segment_bytes: u64,
        next_seq: u64,
    ) -> Self {
        Self {
            dir: dir.to_path_buf(),
            shard_id,
            file,
            segment_first_seq,
            next_seq,
            unsynced: segment_bytes > segment::MAGIC.len() as u64,
            segment_bytes,
            rotate_bytes: 0,
            hard_bytes: 0,
            rotations: WalRotations::default(),
            gen: WAL_GEN.fetch_add(1, Ordering::Relaxed),
            clock: Arc::new(DirSyncClock::new()),
            unlinks_done: 0,
            track_events: false,
            events: Vec::new(),
        }
    }

    /// Directory of the segments.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn shard_id(&self) -> u16 {
        self.shard_id
    }

    /// Sequence of the last record written (0 if none).
    pub fn last_seq(&self) -> u64 {
        self.next_seq - 1
    }

    /// Incarnation of this instance (binds proofs and tokens; process-wide counter, never persisted).
    pub fn gen(&self) -> u64 {
        self.gen
    }

    /// Proof clock of the directory: unlinks published by this writer, `sync_dir` coverage.
    pub fn clock(&self) -> &Arc<DirSyncClock> {
        &self.clock
    }

    /// `first_seq` of the active segment.
    pub fn active_segment_first_seq(&self) -> u64 {
        self.segment_first_seq
    }

    /// Bytes of the active segment (header included).
    pub fn active_segment_bytes(&self) -> u64 {
        self.segment_bytes
    }

    /// C1b-A: enables segment event recording (disabled by default, no effect on the WAL).
    pub fn enable_segment_events(&mut self) {
        self.track_events = true;
    }

    /// Segment events recorded since the last call (successful creations and unlinks, in order).
    pub fn drain_segment_events(&mut self) -> Vec<SegEvent> {
        std::mem::take(&mut self.events)
    }

    /// WAL segments present (length, physical identity), to initialize the registry after recovery.
    pub fn segment_facts(&self) -> io::Result<Vec<SegmentFact>> {
        let mut out = Vec::new();
        for (first_seq, path) in segment::list(&self.dir)? {
            let m = fs::metadata(&path)?;
            out.push(SegmentFact {
                first_seq,
                len: m.len(),
                ident: ident_of(&m),
            });
        }
        Ok(out)
    }

    pub(crate) fn note_created(&mut self, first_seq: u64) {
        if self.track_events {
            let ident = fs::metadata(self.dir.join(segment::name(first_seq)))
                .ok()
                .as_ref()
                .and_then(ident_of);
            self.events.push(SegEvent::Created { first_seq, ident });
        }
    }

    /// Unlink of a WAL segment. The stamp is assigned and published only AFTER the unlink succeeds, by this sole
    /// owner of `&mut Writer`: the numeric order of stamps is the effective order of removals.
    pub fn remove_segment(&mut self, first_seq: u64, path: &Path) -> io::Result<()> {
        let md = if self.track_events {
            fs::metadata(path).ok()
        } else {
            None
        };
        // A crash between the `hard_link` and the removal of the temporary file leaves a second name on the segment, and
        // recovery keeps it. The whole segment is removed here: without this, its bytes would stay allocated for ever.
        let twin = self.dir.join(segment::init_name(first_seq));
        if segment::same_file(path, &twin) {
            fs::remove_file(&twin)?;
        }
        fault::remove_file(path)?;
        self.unlinks_done += 1;
        self.clock.publish(self.unlinks_done);
        if self.track_events {
            self.events.push(SegEvent::Unlinked {
                first_seq,
                stamp: self.unlinks_done,
                ident: md.as_ref().and_then(ident_of),
                len: md.as_ref().map(|m| m.len()),
            });
        }
        Ok(())
    }
}
