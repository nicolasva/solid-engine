//! Coordination of a shard's WAL (`solid-wal`) and snapshots (`solid-snapshot`): batches of business records,
//! snapshot boundaries (synchronous path, or publication by a worker between `snapshot_begin` and
//! `snapshot_finish`), rotation of the active segment and removal of the history a durable snapshot makes useless.

use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::record::{LogBatch, MigrationStep, Record, RECORD_VERSION};
use solid_snapshot::publication::{boundary, diag_mode, snapshot_delay_ms};
use solid_snapshot::writer::{self as snapshot_writer, TmpSnapshot};
use solid_snapshot::{format as snapshot_format, retention, SnapshotJob};
use solid_wal::sync::sync_dir_stamped;
use solid_wal::{segment, trace, WalRotations, Writer};
use std::io;
use std::sync::Arc;

/// C2.4-c2 / D119: predicate "this Exact reference is published in CHANNELS". Without a validator, every Exact reference is refused
/// (no implicit reconstruction of the registry).
pub type ExactValidator = Arc<dyn Fn(ChannelRef) -> bool + Send + Sync>;

pub(crate) fn exact_refused(c: ChannelRef) -> String {
    format!("référence channel Exact {:#010x} absente du registre CHANNELS (ou aucun registre fourni) : refus", c.to_wire())
}

fn wrong_partitions() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "a push carries its partition in an activated directory, and only there",
    )
}

/// WAL of a shard and its snapshot state, opened by recovery (`recover_shard*`).
pub struct Wal {
    pub(crate) exact_validator: Option<ExactValidator>,
    pub(crate) writer: Writer,
    pub(crate) snapshot_seq: u64,
    pub(crate) since_snapshot: u64,
    /// E9-H3 C1 (experimental): number of snapshot generations kept, 1 (historical) or 2.
    pub(crate) retain_generations: u8,
    /// Activated directory: a push is only written with its partition.
    pub(crate) activated: bool,
}

/// WAL diagnostics (camp35). Compiled only with the `wal-diagnostics` feature; without it, the timers
/// below are empty types whose methods are no-ops (no cost on the production path).
#[cfg(feature = "wal-diagnostics")]
mod diag {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
    use std::time::Instant;

    /// Enabled by the server when `SOLID_ENGINE_WAL_LAG` is set.
    pub static DIAG_ON: AtomicBool = AtomicBool::new(false);
    /// Encoding and `write_all` time per shard, accumulated in ns.
    #[derive(Default)]
    struct EncodeWriteNs {
        encode: AtomicU64,
        write: AtomicU64,
    }
    static ENCODE_WRITE_NS: solid_engine_core::PerShard<EncodeWriteNs> =
        solid_engine_core::PerShard::new();
    pub fn diag_encode_ns(shard: usize) -> u64 {
        ENCODE_WRITE_NS
            .peek(shard)
            .map_or(0, |c| c.encode.load(Relaxed))
    }
    pub fn diag_write_ns(shard: usize) -> u64 {
        ENCODE_WRITE_NS
            .peek(shard)
            .map_or(0, |c| c.write.load(Relaxed))
    }
    /// Snapshot phases (µs): prior WAL sync, creation+write, sync_all, rename, directory sync,
    /// new segment, cleanup. (shard, start µs, phases)
    pub static DIAG_SNAP: std::sync::Mutex<Vec<(u8, u64, [u64; 7])>> =
        std::sync::Mutex::new(Vec::new());

    pub fn diag_epoch() -> Instant {
        static T: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        *T.get_or_init(Instant::now)
    }

    pub struct AppendTimer(Option<(Instant, Option<Instant>)>);
    impl AppendTimer {
        pub fn start() -> Self {
            Self(DIAG_ON.load(Relaxed).then(|| (Instant::now(), None)))
        }
        pub fn encoded(&mut self) {
            if let Some((_, w)) = &mut self.0 {
                *w = Some(Instant::now());
            }
        }
        pub fn finish(self, shard_id: u16) {
            if let Some((t0, Some(t1))) = self.0 {
                let c = ENCODE_WRITE_NS.get(shard_id as usize);
                c.encode
                    .fetch_add(t1.duration_since(t0).as_nanos() as u64, Relaxed);
                c.write.fetch_add(t1.elapsed().as_nanos() as u64, Relaxed);
            }
        }
    }

    pub struct SnapTimer {
        start: Option<Instant>,
        mark: Instant,
        ph: [u64; 7],
    }
    impl SnapTimer {
        pub fn start() -> Self {
            Self {
                start: DIAG_ON.load(Relaxed).then(Instant::now),
                mark: Instant::now(),
                ph: [0; 7],
            }
        }
        pub fn lap(&mut self, i: usize) {
            self.ph[i] = self.mark.elapsed().as_micros() as u64;
            self.mark = Instant::now();
        }
        pub fn finish(self, shard_id: u16) {
            if let Some(t) = self.start {
                DIAG_SNAP.lock().unwrap().push((
                    shard_id as u8,
                    t.duration_since(diag_epoch()).as_micros() as u64,
                    self.ph,
                ));
            }
        }
    }
}

#[cfg(not(feature = "wal-diagnostics"))]
mod diag {
    pub struct AppendTimer;
    impl AppendTimer {
        #[inline(always)]
        pub fn start() -> Self {
            Self
        }
        #[inline(always)]
        pub fn encoded(&mut self) {}
        #[inline(always)]
        pub fn finish(self, _shard_id: u16) {}
    }

    pub struct SnapTimer;
    impl SnapTimer {
        #[inline(always)]
        pub fn start() -> Self {
            Self
        }
        #[inline(always)]
        pub fn lap(&mut self, _i: usize) {}
        #[inline(always)]
        pub fn finish(self, _shard_id: u16) {}
    }
}

#[cfg(feature = "wal-diagnostics")]
pub use diag::{diag_encode_ns, diag_epoch, diag_write_ns, DIAG_ON, DIAG_SNAP};
use diag::{AppendTimer, SnapTimer};

impl Wal {
    pub fn last_seq(&self) -> u64 {
        self.writer.last_seq()
    }

    pub fn records_since_snapshot(&self) -> u64 {
        self.since_snapshot
    }

    pub fn has_unsynced(&self) -> bool {
        self.writer.has_unsynced()
    }

    /// Appends a batch of records in a single write (group commit).
    pub fn append(&mut self, records: &[Record]) -> io::Result<()> {
        if self.activated && records.iter().any(Record::is_push) {
            return Err(wrong_partitions());
        }
        let encoded = records
            .iter()
            .map(|r| (r.record_type(), r.job_id(), r.encode_payload()));
        self.append_encoded(records, encoded)
    }

    /// Like `append`, with the partitions of an activated directory.
    pub fn append_batch(&mut self, batch: &LogBatch) -> io::Result<()> {
        if !batch.is_for(self.activated) {
            return Err(wrong_partitions());
        }
        self.append_encoded(batch.records(), batch.encoded())
    }

    /// Appends the steps of a migration in a single write.
    pub(crate) fn append_steps<'a>(
        &mut self,
        steps: impl IntoIterator<Item = MigrationStep<'a>>,
    ) -> io::Result<()> {
        let mut batch = self.writer.batch()?;
        let mut count = 0;
        for step in steps {
            let (record_type, id, payload) = step.encoded();
            batch.push(RECORD_VERSION, record_type, id, &payload);
            count += 1;
        }
        batch.commit()?;
        self.since_snapshot += count;
        Ok(())
    }

    /// `encoded`: type, job and payload of each of the `records`.
    fn append_encoded(
        &mut self,
        records: &[Record],
        encoded: impl Iterator<Item = (u8, u128, Vec<u8>)>,
    ) -> io::Result<()> {
        let mut batch = self.writer.batch()?;
        for rec in records {
            if let Record::PushExact { channel, .. } = rec {
                if !self.exact_validator.as_ref().is_some_and(|v| v(*channel)) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        exact_refused(*channel),
                    ));
                }
            }
        }
        let mut timer = AppendTimer::start();
        for (record_type, job_id, payload) in encoded {
            batch.push(RECORD_VERSION, record_type, job_id, &payload);
        }
        timer.encoded();
        // On an I/O failure, the WAL is considered failed and is no longer used.
        batch.commit()?;
        timer.finish(self.writer.shard_id());
        self.since_snapshot += records.len() as u64;
        Ok(())
    }

    /// Experimental rotation configuration (tests; production reads the environment at recovery).
    pub fn set_rotation(&mut self, rotate_bytes: u64, hard_bytes: u64) {
        self.writer.set_rotation(rotate_bytes, hard_bytes);
    }

    /// Tests: number of snapshot generations kept (1 or 2).
    pub fn set_retain_generations(&mut self, n: u8) {
        assert!(n == 1 || n == 2);
        self.retain_generations = n;
    }

    /// Rotation counters of this instance. `append`, `snapshot_finish` and segment creation run
    /// on the same thread (writer): the difference of `append` before/after a call is attributable to that call.
    pub fn rotations(&self) -> WalRotations {
        self.writer.rotations()
    }

    /// Sequence of the last snapshot whose publication was confirmed (`snapshot_finish`).
    pub fn durable_snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.writer.sync()
    }

    /// Start of a snapshot published by a worker: syncs the WAL up to the boundary, then fixes it.
    /// `None` if the current state is already covered by the last snapshot. Only one snapshot at a time per WAL.
    /// `upto` is the last seq written at the moment the snapshot state was received by the writer: a state
    /// encoded earlier never covers the records appended since (case of a snapshot held pending).
    pub fn snapshot_begin(&mut self, upto: u64) -> io::Result<Option<SnapshotJob>> {
        let span = trace::Span::start(trace::BEGIN_TOTAL);
        let mut lap = trace::Lap::start();
        self.sync()?;
        lap.lap(trace::BEGIN_SYNC);
        let seq = upto.min(self.last_seq());
        if seq <= self.snapshot_seq {
            span.finish();
            return Ok(None);
        }
        span.finish();
        let w = &self.writer;
        Ok(Some(SnapshotJob::new(
            w.dir().to_path_buf(),
            w.shard_id(),
            seq,
            w.clock().clone(),
        )))
    }

    /// End of a snapshot whose `publish` succeeded: rotation of the active segment, then removal of the
    /// fully covered segments. Records written after the boundary stay in their segment until
    /// the next snapshot covers them.
    pub fn snapshot_finish(&mut self, seq: u64) -> io::Result<()> {
        // Rotation threshold (E9-B6G): without a threshold, rotate on every finalized snapshot (historical behavior).
        let span = trace::Span::start(trace::FIN_TOTAL);
        let mut lap = trace::Lap::start();
        boundary(5)?;
        let new_first = self.last_seq() + 1;
        if self.writer.rotation_due(new_first) {
            // Records written after the boundary are synchronized before abandoning the segment.
            self.sync()?;
            lap.lap(trace::FIN_SYNC);
            let rot = trace::rot_start();
            self.writer.rotate_for_snapshot(new_first)?;
            lap.lap(trace::FIN_ROTATE);
            trace::rot_end(self.writer.shard_id(), rot);
        }
        boundary(6)?;
        self.remove_covered(seq)?;
        lap.lap(trace::FIN_CLEANUP);
        self.snapshot_seq = seq;
        self.since_snapshot = self.last_seq().saturating_sub(seq);
        span.finish();
        Ok(())
    }

    /// Writes a snapshot of the current state (all records already appended are included),
    /// opens a new segment, then removes the history that has become useless.
    pub fn snapshot(&mut self, state: &[u8]) -> io::Result<()> {
        if diag_mode() != 0 {
            return Err(io::Error::other(
                "diagnostic : le snapshot synchrone n'est pas pris en charge (worker requis)",
            ));
        }
        let delay = snapshot_delay_ms();
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
        let span = trace::Span::start(trace::OLD_TOTAL);
        let mut lap = trace::Lap::start();
        let mut timer = SnapTimer::start();
        self.sync()?;
        timer.lap(0);
        lap.lap(trace::BEGIN_SYNC);
        let seq = self.last_seq();
        if seq == self.snapshot_seq {
            span.finish();
            return Ok(());
        }
        let shard_id = self.writer.shard_id();
        let enc = snapshot_writer::encode(shard_id, seq, state);
        let tmp = TmpSnapshot::write(self.writer.dir(), seq, &enc, state)?;
        timer.lap(1);
        lap.lap(trace::PUB_WRITE);
        boundary(2)?;
        tmp.sync()?;
        timer.lap(2);
        lap.lap(trace::PUB_SYNC);
        tmp.rename()?;
        timer.lap(3);
        lap.lap(trace::PUB_RENAME);
        boundary(9)?;
        sync_dir_stamped(self.writer.dir(), self.writer.clock())?;
        timer.lap(4);
        lap.lap(trace::PUB_DIRSYNC);

        let new_first = seq + 1;
        if self.writer.rotation_due(new_first) {
            self.writer.rotate_for_snapshot(new_first)?;
        }
        timer.lap(5);
        lap.lap(trace::FIN_ROTATE);
        boundary(10)?; // snapshot durable and segment rotated; no segment removed yet (SIGKILL tests, synchronous path)
        self.remove_covered(seq)?;
        timer.lap(6);
        lap.lap(trace::FIN_CLEANUP);
        timer.finish(shard_id);
        self.snapshot_seq = seq;
        self.since_snapshot = 0;
        span.finish();
        Ok(())
    }

    /// Removal of segments entirely covered by the (durable) snapshot `seq` and of old snapshots.
    /// Segment i is removed iff `first(i+1) <= seq+1`: never the active segment, never a record `> seq`.
    fn remove_covered(&mut self, seq: u64) -> io::Result<()> {
        if self.retain_generations >= 2 && diag_mode() == 0 {
            return self.remove_covered_two_generations(seq);
        }
        let segments = segment::list(self.writer.dir())?;
        if diag_mode() == 0 {
            for (first, path) in retention::covered_segments(&segments, seq) {
                self.writer.remove_segment(*first, path)?;
            }
        } else {
            // Diagnostic: WAL segments are never removed; the volume is bounded (controlled shard stop).
            #[cfg(feature = "diag-publish")]
            {
                let total: u64 = segments
                    .iter()
                    .filter_map(|(_, p)| std::fs::metadata(p).ok())
                    .map(|m| m.len())
                    .sum();
                if total > solid_snapshot::publication::wal_cap_bytes() {
                    return Err(io::Error::other(format!(
                        "diagnostic : plafond WAL dépassé ({total} octets)"
                    )));
                }
            }
        }
        let snaps = snapshot_format::list(self.writer.dir())?;
        for (_, path) in retention::stale_snapshots(&snaps, seq) {
            solid_wal::fault::remove_file(path)?;
        }
        Ok(())
    }

    /// C1: keeps snapshot `seq` (confirmed durable) and the previous generation `prev`. Snapshots with
    /// seq > `seq` (published but unconfirmed) are never touched. A successful `sync_dir` for `seq` also makes
    /// every earlier directory entry durable, so `prev` is durable. Order: old snapshots, then
    /// segments covered by `prev`; at each step the chain from `prev` (and the one from `seq`) stays complete.
    fn remove_covered_two_generations(&mut self, seq: u64) -> io::Result<()> {
        let snaps = snapshot_format::list(self.writer.dir())?;
        let bound = retention::two_generations_bound(seq, &snaps);
        for (_, path) in retention::stale_snapshots(&snaps, bound) {
            solid_wal::fault::remove_file(path)?;
        }
        let segments = segment::list(self.writer.dir())?;
        for (first, path) in retention::covered_segments(&segments, bound) {
            self.writer.remove_segment(*first, path)?;
        }
        Ok(())
    }
}
