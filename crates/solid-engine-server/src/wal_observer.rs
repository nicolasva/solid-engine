//! C2-T20-B1: passive observer of WAL byte ownership between the shard and the writer.
//!
//! No decision depends on it: disabled by default (`SOLID_ENGINE_WAL_OBSERVER=1` or `enable(true)`), it
//! refuses nothing, changes neither ordering nor durability, and causes no fail-stop. An inconsistency produces
//! a diagnostic (`Report::divergences`), never a change of behavior.
//!
//! Observed path: flush (take_batch) -> `WalMsg::{Append,Commit}` -> `Wal::append_batch` -> `Wal::sync`.
//! The writer processes its channel in order: the batches sealed by the shard are matched in FIFO order.
//! No release on error: any uncertain batch goes to `frozen` and never leaves it.
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

const SEGMENT_HEADER: u64 = 8;
static ENABLED: AtomicBool = AtomicBool::new(false);

#[inline]
pub fn on() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn enable(v: bool) {
    ENABLED.store(v, Ordering::Relaxed);
}

pub fn init_from_env() {
    if std::env::var("SOLID_ENGINE_WAL_OBSERVER").is_ok_and(|v| v != "0") {
        enable(true);
    }
}

#[derive(Default, Clone, Debug)]
struct ShardObs {
    next_batch: u64,
    queue: VecDeque<(u64, u64)>,
    base_bytes: u64,
    base_segments: u64,
    sealed: u64,
    in_writer: u64,
    physical: u64,
    frozen: u64,
    /// Bytes of batches whose write failed: they may have reached the file in whole or in part.
    uncertain: u64,
    failed: bool,
    sync_errors: u64,
    sealed_batches: u64,
    /// Bytes never sealed (shard already failed at flush): frozen from the start, without going through the writer.
    dropped_unsealed: u64,
    // T20-B2 : obligations de lease, snapshots, suppressions (observation seule).
    dir: Option<PathBuf>,
    leases_now: u64,
    leases_max: u64,
    snap_started: u64,
    snap_state_max: u64,
    snap_published: u64,
    snap_file_max: u64,
    peak_total: u64,
    steady_total: u64,
    before_finish: HashMap<String, u64>,
    removed: Vec<(String, u64)>,
    finish_ok: u64,
}

fn table() -> &'static Mutex<HashMap<u16, ShardObs>> {
    static T: OnceLock<Mutex<HashMap<u16, ShardObs>>> = OnceLock::new();
    T.get_or_init(|| Mutex::new(HashMap::new()))
}

fn with<R>(shard: u16, f: impl FnOnce(&mut ShardObs) -> R) -> R {
    let mut t = table().lock().unwrap_or_else(|e| e.into_inner());
    f(t.entry(shard).or_default())
}

pub fn reset() {
    table().lock().unwrap_or_else(|e| e.into_inner()).clear();
}

fn scan(dir: &Path) -> (u64, u64) {
    let (mut bytes, mut n) = (0, 0);
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.starts_with("wal-") && name.ends_with(".log") {
                bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
                n += 1;
            }
        }
    }
    (bytes, n)
}

/// Startup or restart: the accounting is rebuilt from the files, never reset to zero.
pub fn rebase(shard: u16, dir: &Path) {
    let (bytes, n) = scan(dir);
    with(shard, |o| {
        *o = ShardObs {
            next_batch: o.next_batch,
            base_bytes: bytes,
            base_segments: n,
            physical: bytes,
            dir: Some(dir.to_path_buf()),
            ..Default::default()
        };
    });
}

/// Shard: batch taken by `take_batch`, before being sent to the writer (InLog -> InFlight). Returns the batch identifier.
pub fn seal(shard: u16, bytes: u64) -> u64 {
    with(shard, |o| {
        o.next_batch += 1;
        let id = o.next_batch;
        o.queue.push_back((id, bytes));
        o.sealed += bytes;
        o.sealed_batches += 1;
        id
    })
}

/// Shard: the send failed or the shard has already failed; the batch will never reach the writer.
pub fn dropped(shard: u16, bytes: u64, sealed_id: Option<u64>) {
    with(shard, |o| {
        match sealed_id {
            Some(id) => o.queue.retain(|(i, _)| *i != id),
            None => o.dropped_unsealed += bytes,
        }
        o.frozen += bytes;
        o.failed = true;
    })
}

fn pop(o: &mut ShardObs) -> u64 {
    o.queue.pop_front().map(|(_, b)| b).unwrap_or(0)
}

/// Writer: `Wal::append` succeeded (InFlight -> InWriter); `write_all` only, no durability.
pub fn append_ok(shard: u16) {
    with(shard, |o| {
        let b = pop(o);
        o.in_writer += b;
    })
}

/// Writer: `Wal::append` failed. The batch is entirely frozen and marked uncertain (partial write possible).
pub fn append_err(shard: u16) {
    with(shard, |o| {
        let b = pop(o);
        o.frozen += b;
        o.uncertain += b;
        o.failed = true;
    })
}

/// Writer: message ignored because a failure is already published; the batch was never written.
pub fn skipped(shard: u16) {
    with(shard, |o| {
        let b = pop(o);
        o.frozen += b;
        o.failed = true;
    })
}

/// Writer: `Wal::sync` succeeded. No effect after a failure (the sync timer keeps running even after fail-stop).
pub fn synced(shard: u16) {
    with(shard, |o| {
        if !o.failed {
            o.physical += o.in_writer;
            o.in_writer = 0;
        }
    })
}

/// Writer: `Wal::sync` failed. Nothing is released or promoted.
pub fn sync_err(shard: u16) {
    with(shard, |o| {
        o.sync_errors += 1;
        o.failed = true;
    })
}

#[derive(Debug, Clone)]
pub struct Report {
    pub shard: u16,
    pub in_flight: u64,
    pub in_writer: u64,
    pub physical: u64,
    pub frozen: u64,
    pub uncertain: u64,
    pub sealed: u64,
    pub sealed_batches: u64,
    pub sync_errors: u64,
    pub failed: bool,
    pub file_bytes: u64,
    pub file_segments: u64,
    /// Bytes expected in the files: base + written (in writer or durable) + 8 per segment created.
    pub expected_min: u64,
    pub expected_max: u64,
    pub divergences: Vec<String>,
}

/// Compares the accounting to the actual logical lengths (`metadata.len`) of the WAL segments present.
/// Segments deleted by a snapshot (observed in `removed`) are subtracted from the expected value.
pub fn reconcile(shard: u16, dir: &Path) -> Report {
    let (file_bytes, file_segments) = scan(dir);
    with(shard, |o| {
        let in_flight: u64 = o.queue.iter().map(|(_, b)| b).sum();
        let written = o.in_writer + o.physical.saturating_sub(o.base_bytes);
        // Segments removed by snapshots: their bytes leave the expected value, but they did receive a header at creation.
        let (rm_n, rm_bytes) = o
            .removed
            .iter()
            .filter(|(n, _)| n.starts_with("wal-"))
            .fold((0u64, 0u64), |(c, b), (_, v)| (c + 1, b + v));
        let created = (file_segments + rm_n).saturating_sub(o.base_segments);
        let headers = SEGMENT_HEADER * created;
        let expected_min = (o.base_bytes + written + headers).saturating_sub(rm_bytes);
        let expected_max = expected_min + o.uncertain;
        let mut divergences = vec![];
        if o.sealed + o.dropped_unsealed
            != in_flight + o.in_writer + o.physical.saturating_sub(o.base_bytes) + o.frozen
        {
            divergences.push(format!(
                "conservation : scellé {} + jeté {} != in_flight {} + writer {} + durable {} + gelé {}",
                o.sealed,
                o.dropped_unsealed,
                in_flight,
                o.in_writer,
                o.physical.saturating_sub(o.base_bytes),
                o.frozen
            ));
        }
        if file_bytes < expected_min {
            divergences.push(format!("déficit : fichiers {file_bytes} < attendu {expected_min} (suppression ou troncature non observée)"));
        }
        if file_bytes > expected_max {
            divergences.push(format!("excédent : fichiers {file_bytes} > attendu max {expected_max} (octets non comptés)"));
        }
        Report {
            shard,
            in_flight,
            in_writer: o.in_writer,
            physical: o.physical,
            frozen: o.frozen,
            uncertain: o.uncertain,
            sealed: o.sealed,
            sealed_batches: o.sealed_batches,
            sync_errors: o.sync_errors,
            failed: o.failed,
            file_bytes,
            file_segments,
            expected_min,
            expected_max,
            divergences,
        }
    })
}

/// All persistence files of a shard: segments, published snapshots and residual `.tmp` files, with their logical length.
pub fn files(dir: &Path) -> HashMap<String, u64> {
    let mut m = HashMap::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            // The `.log.init` files (segment initialization temporaries, WAL-02) are neither segments nor credit.
            if (n.starts_with("wal-") && !n.ends_with(".init")) || n.starts_with("snap-") {
                m.insert(n, e.metadata().map(|x| x.len()).unwrap_or(0));
            }
        }
    }
    m
}

fn dir_of(shard: u16) -> Option<PathBuf> {
    with(shard, |o| o.dir.clone())
}

/// Shard: number of active leases after a flush (one 60-byte obligation each in the C2 contract).
pub fn leases(shard: u16, n: usize) {
    with(shard, |o| {
        o.leases_now = n as u64;
        o.leases_max = o.leases_max.max(n as u64);
    })
}

/// Writer: a snapshot of `state_len` bytes of state is about to be published (the `.tmp` will be `state_len + 30`).
pub fn snapshot_start(shard: u16, state_len: usize) {
    with(shard, |o| {
        o.snap_started += 1;
        o.snap_state_max = o.snap_state_max.max(state_len as u64);
    })
}

/// Writer: snapshot published (rename done), old files not yet deleted: coexistence peak.
pub fn snapshot_published(shard: u16) {
    let Some(d) = dir_of(shard) else { return };
    let f = files(&d);
    let total: u64 = f.values().sum();
    let newest = f
        .iter()
        .filter(|(n, _)| n.ends_with(".snap"))
        .map(|(_, b)| *b)
        .max()
        .unwrap_or(0);
    with(shard, |o| {
        o.snap_published += 1;
        o.peak_total = o.peak_total.max(total);
        o.snap_file_max = o.snap_file_max.max(newest);
        o.before_finish = f;
    })
}

/// Writer: `snapshot_finish` (or inline snapshot) completed successfully. The vanished files are those
/// actually deleted: only their bytes are released, segment by segment.
pub fn snapshot_finished(shard: u16, inline_before: Option<HashMap<String, u64>>) {
    let Some(d) = dir_of(shard) else { return };
    let after = files(&d);
    let total: u64 = after.values().sum();
    with(shard, |o| {
        if let Some(b) = inline_before {
            let created: u64 = after
                .iter()
                .filter(|(n, _)| !b.contains_key(*n))
                .map(|(_, v)| *v)
                .sum();
            let before_total: u64 = b.values().sum();
            o.peak_total = o.peak_total.max(before_total + created);
            o.snap_file_max = o.snap_file_max.max(
                after
                    .iter()
                    .filter(|(n, _)| n.ends_with(".snap"))
                    .map(|(_, v)| *v)
                    .max()
                    .unwrap_or(0),
            );
            o.before_finish = b;
        }
        let mut gone: Vec<(String, u64)> = o
            .before_finish
            .iter()
            .filter(|(n, _)| !after.contains_key(*n))
            .map(|(n, b)| (n.clone(), *b))
            .collect();
        gone.sort();
        o.removed.extend(gone);
        o.steady_total = total;
        o.finish_ok += 1;
        o.before_finish.clear();
    })
}

#[derive(Debug, Clone, Default)]
pub struct MaintReport {
    pub leases_now: u64,
    pub leases_max: u64,
    pub lease_obligation_now: u64,
    pub snap_started: u64,
    pub snap_published: u64,
    pub snap_state_max: u64,
    pub snap_file_max: u64,
    pub peak_total: u64,
    pub steady_total: u64,
    pub removed: Vec<(String, u64)>,
    pub removed_bytes: u64,
    pub finish_ok: u64,
}

pub const LEASE_OBLIGATION: u64 = 60;

pub fn maintenance(shard: u16) -> MaintReport {
    with(shard, |o| MaintReport {
        leases_now: o.leases_now,
        leases_max: o.leases_max,
        lease_obligation_now: o.leases_now * LEASE_OBLIGATION,
        snap_started: o.snap_started,
        snap_published: o.snap_published,
        snap_state_max: o.snap_state_max,
        snap_file_max: o.snap_file_max,
        peak_total: o.peak_total,
        steady_total: o.steady_total,
        removed: o.removed.clone(),
        removed_bytes: o.removed.iter().map(|(_, b)| *b).sum(),
        finish_ok: o.finish_ok,
    })
}

/// Cumulative sealed bytes of a shard (to measure the real cost of autonomous writes between two instants).
pub fn sealed_total(shard: u16) -> u64 {
    with(shard, |o| o.sealed)
}

/// Current files of the shard (empty if the directory is unknown): "before" snapshot of an inline snapshot.
pub fn dir_files(shard: u16) -> HashMap<String, u64> {
    dir_of(shard).map(|d| files(&d)).unwrap_or_default()
}

/// T20-B3: snapshot of the three families of §53 for a shard.
/// WAL = `wal`; obligations = `claimed_exact`/`lease_heap`; maintenance = published snapshots, `.tmp` and residual segments.
/// `physical_total` (logical lengths of all files) is distinct from the WAL logical cap (`wal_bytes`).
#[derive(Debug, Clone)]
pub struct Full {
    pub wal: Report,
    pub wal_bytes: u64,
    pub snap_bytes: u64,
    pub snap_files: u64,
    pub tmp_bytes: u64,
    pub tmp_files: u64,
    pub physical_total: u64,
    /// Entries of the deadline heap at the last flush (upper bound of live leases).
    pub lease_heap: u64,
    pub claimed_exact: Option<u64>,
    pub obligation_heap: u64,
    pub obligation_exact: Option<u64>,
    pub divergences: Vec<String>,
}

/// Full reconciliation. `claimed_exact` = number of live Claimed jobs known to the caller (stable state):
/// the core is not modified, so the exact value is not read from the shard.
pub fn reconcile_full(shard: u16, dir: &Path, claimed_exact: Option<u64>) -> Full {
    let wal = reconcile(shard, dir);
    let f = files(dir);
    let sum = |p: fn(&str) -> bool| -> (u64, u64) {
        f.iter()
            .filter(|(n, _)| p(n))
            .fold((0, 0), |(b, c), (_, v)| (b + v, c + 1))
    };
    let (wal_bytes, _) = sum(|n| n.starts_with("wal-"));
    let (snap_bytes, snap_files) = sum(|n| n.ends_with(".snap"));
    let (tmp_bytes, tmp_files) = sum(|n| n.ends_with(".tmp"));
    let physical_total: u64 = f.values().sum();
    let m = maintenance(shard);
    let mut divergences = vec![];
    divergences.extend(wal.divergences.iter().cloned());
    if wal_bytes + snap_bytes + tmp_bytes != physical_total {
        divergences.push(format!(
            "fichiers non classés : {} + {} + {} != {physical_total}",
            wal_bytes, snap_bytes, tmp_bytes
        ));
    }
    let obligation_heap = m.lease_obligation_now;
    let obligation_exact = claimed_exact.map(|n| n * LEASE_OBLIGATION);
    if let Some(x) = obligation_exact {
        if obligation_heap < x {
            divergences.push(format!(
                "sous-estimation des obligations : tas {obligation_heap} < exact {x}"
            ));
        }
    }
    Full {
        wal,
        wal_bytes,
        snap_bytes,
        snap_files,
        tmp_bytes,
        tmp_files,
        physical_total,
        lease_heap: m.leases_now,
        claimed_exact,
        obligation_heap,
        obligation_exact,
        divergences,
    }
}
