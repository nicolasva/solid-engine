//! Crash recovery of a shard: last valid snapshot, then strict replay of the WAL records, and reopening of the WAL
//! for new writes.
//!
//! Q-C10: no doubtful tail is repaired automatically. An incomplete record, a short header, a wrong CRC or
//! a segment whose header is truncated is an explicit `Corrupt` error; startup is refused and the WAL stays intact
//! byte for byte. Any other anomaly (sequence gap, corrupted old segment, invalid snapshot without alternative) is
//! also an explicit `Corrupt` error. One end is not doubtful: the record that the process was writing when a signal ended it
//! (`solid_wal::reader::unfinished_record`). It is removed from the last segment, and its bytes are kept in a file beside it.

use crate::coordinator::{exact_refused, ExactValidator, Wal};
use crate::migration::{record, Replay};
use crate::outbox::Sources;
use crate::routes::Routes;
use crate::{corrupt, incarnation, StorageError};
use solid_engine_core::config::Config;
use solid_engine_core::partition::{Partition, Partitions};
use solid_engine_core::record::{MigrationStep, Record, RECORD_VERSION};
use solid_engine_core::shard::Shard;
use solid_snapshot::publication::diag_mode;
use solid_snapshot::reader::{self as snapshot_reader, ReadError};
use solid_wal::reader::{classify_segment, frames, unfinished_record, SegClass};
use solid_wal::sync::{sync_dir, sync_dir_stamped};
use solid_wal::{segment, Writer};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

#[cfg(test)]
thread_local! {
    /// Tests: simulates `SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS` for this thread only (the environment is shared).
    pub(crate) static TEST_RETAIN: std::cell::Cell<Option<u8>> = const { std::cell::Cell::new(None) };
}

/// `SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS`: absent = 1; only the values 1 and 2 are accepted.
fn retain_generations_from_env() -> io::Result<u8> {
    #[cfg(test)]
    if let Some(n) = TEST_RETAIN.with(|c| c.get()) {
        return Ok(n);
    }
    match std::env::var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS") {
        Err(_) => Ok(1),
        Ok(v) => match v.trim() {
            "1" => Ok(1),
            "2" => Ok(2),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS={other:?} invalide (1 ou 2)"),
            )),
        },
    }
}

/// `SOLID_ENGINE_WAL_ROTATE_BYTES` (0/absent = historical) and `SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES`
/// (default 2 × threshold, never below the threshold). Returns (threshold, ceiling).
fn rotation_from_env() -> (u64, u64) {
    let get = |k: &str| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
    };
    let rotate = get("SOLID_ENGINE_WAL_ROTATE_BYTES").unwrap_or(0);
    if rotate == 0 {
        return (0, 0);
    }
    let hard = get("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES")
        .unwrap_or(rotate.saturating_mul(2))
        .max(rotate);
    (rotate, hard)
}

/// Structural bound of a record, independent of the current configuration: payload compatibility with `max_payload_bytes` is judged on the
/// final recovered state, not per record (D862/D863).
const MAX_RECORD_PAYLOAD: usize = solid_engine_core::config::MAX_CLAIM_RESPONSE_MAX_BYTES + 4096;

/// Content of a record of the WAL.
pub(crate) enum Entry<'a> {
    Job(Record),
    /// Activated directory only.
    Migration(MigrationStep<'a>),
}

/// Strict parsing of a WAL segment: each record is checked structurally (`solid_wal::reader::frames`), then its
/// version, its shard and its decoding, before the next one is read. Returns the records with their sequence, and with the partition of
/// each push of an activated directory.
pub(crate) fn parse_segment<'a>(
    data: &'a [u8],
    partitions: Option<Partitions>,
    shard_id: u16,
    max_payload: usize,
    name: &str,
) -> Result<Vec<(u64, Option<Partition>, Entry<'a>)>, StorageError> {
    let anomaly = |e| StorageError::Corrupt(format!("{name}: {e}"));
    let mut records = Vec::new();
    for frame in frames(data, max_payload).map_err(anomaly)? {
        let frame = frame.map_err(anomaly)?;
        if frame.version != RECORD_VERSION {
            return corrupt(format!(
                "{name}: unsupported record version {}",
                frame.version
            ));
        }
        if frame.shard_id != shard_id {
            return corrupt(format!(
                "{name}: record for shard {} found in shard {shard_id}",
                frame.shard_id
            ));
        }
        let (seq, kind, id, payload) = (frame.seq, frame.record_type, frame.job_id, frame.payload);
        let refusal = |e| StorageError::Corrupt(format!("{name}: {e}"));
        let Some(partitions) = partitions else {
            let rec = Record::decode(kind, id, payload).map_err(refusal)?;
            records.push((seq, None, Entry::Job(rec)));
            continue;
        };
        if let Some(step) = MigrationStep::decode(kind, id, payload).map_err(refusal)? {
            records.push((seq, None, Entry::Migration(step)));
            continue;
        }
        let (rec, partition) = Record::decode_in(partitions, kind, id, payload).map_err(refusal)?;
        records.push((seq, partition, Entry::Job(rec)));
    }
    Ok(records)
}

/// Recovers a shard's state: last valid snapshot, then replay of the valid WAL records.
/// Returns the shard (logging enabled) and the WAL ready to accept new writes.
///
/// C2.1 / AD-5: the returned shard is a **reconstructed, non-operational** state (no incarnation established): `claim`,
/// `ack`, `nack` and `extend_lease` are refused (`Internal`, `shard_not_operational`) before any effect, until an
/// explicit `Shard::set_incarnation(>= 1)` transition. The engine goes through `recover_shard_durable`, which durably
/// establishes the incarnation.
///
/// G3 (deliberate compatibility break, `docs/INCARNATION.md`): in durable mode (`balanced`, `strict`), this recovery shard
/// also refuses `push` and `cancel` (`shard_not_established`) before any effect; only a shard established by `recover_shard_durable` admits
/// business mutations. In `memory` mode, `push` and `cancel` remain accepted (`claim`, `ack`, `nack`, `extend_lease` remain refused).
pub fn recover_shard(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
) -> Result<(Shard, Wal), StorageError> {
    recover_shard_at(dir, shard_id, cfg, solid_engine_core::now_ms())
}

/// Like `recover_shard`, with the recovery end instant (ms UTC) supplied by the caller:
/// it drives the invalidation of reservations and the purge of terminal jobs. Tests use it
/// with a virtual clock; production goes through `recover_shard` and the wall clock.
pub fn recover_shard_at(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    now: u64,
) -> Result<(Shard, Wal), StorageError> {
    // Fallback to the previous generation after a decode failure: reserved to C1 retention (2 generations).
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_with(
        dir,
        shard_id,
        cfg,
        now,
        two_generations,
        two_generations && !test_skip_disabled(),
    )
}

/// A/B bench only (feature `snapshot-fault-injection`): `SOLID_ENGINE_TEST_WAL_SKIP=0` disables S4-B
/// while keeping two generations. Without the feature: always false, no production setting.
#[cfg(feature = "snapshot-fault-injection")]
fn test_skip_disabled() -> bool {
    std::env::var("SOLID_ENGINE_TEST_WAL_SKIP").is_ok_and(|v| v == "0")
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn test_skip_disabled() -> bool {
    false
}

/// `skip_unneeded` (S4-B3, C1 two generations): segments classified `Skippable` for the retained generation are
/// not parsed; corruption of their payload is therefore detected only on fallback to a generation that needs them.
/// `decode_fallback`: a snapshot with a valid CRC but an undecodable state (structural error) is discarded
/// in favor of the previous generation; otherwise the failure is explicit. I/O errors never trigger a fallback,
/// and the WAL chain of the retained generation is verified anyway (otherwise failure with all diagnostics).
pub(crate) fn recover_shard_with(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    now: u64,
    decode_fallback: bool,
    skip_unneeded: bool,
) -> Result<(Shard, Wal), StorageError> {
    recover_shard_impl(
        dir,
        shard_id,
        cfg,
        RecoverOpts {
            now,
            decode_fallback,
            skip_unneeded,
            authority: None,
            exact_validator: None,
            routes: None,
            sources: None,
        },
    )
}

/// Like `recover_shard_at`, with an Exact references validator (CHANNELS registry already open).
pub fn recover_shard_exact_at(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    now: u64,
    validator: ExactValidator,
) -> Result<(Shard, Wal), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_impl(
        dir,
        shard_id,
        cfg,
        RecoverOpts {
            now,
            decode_fallback: two_generations,
            skip_unneeded: two_generations && !test_skip_disabled(),
            authority: None,
            exact_validator: Some(validator),
            routes: None,
            sources: None,
        },
    )
}

/// Like `recover_shard_durable`, with an Exact references validator.
pub fn recover_shard_durable_exact(
    auth: &solid_engine_core::incarnation::DirAuthority,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    validator: ExactValidator,
) -> Result<(Shard, Wal), StorageError> {
    recover_shard_durable_in(auth, None, dir, shard_id, cfg, validator)
}

/// Like `recover_shard_durable_exact`, for a shard of an activated directory when `routes` is given (`open_data_dir`).
pub fn recover_shard_durable_in(
    auth: &solid_engine_core::incarnation::DirAuthority,
    routes: Option<&Routes>,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    validator: ExactValidator,
) -> Result<(Shard, Wal), StorageError> {
    recover_shard_with_sources(auth, routes, None, dir, shard_id, cfg, validator)
}

/// Like `recover_shard_durable_in`, for a directory that has sources (`outbox::open`). The journal is first compared with their files.
#[doc(hidden)]
pub fn recover_shard_with_sources(
    auth: &solid_engine_core::incarnation::DirAuthority,
    routes: Option<&Routes>,
    sources: Option<&Sources>,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    validator: ExactValidator,
) -> Result<(Shard, Wal), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_impl(
        dir,
        shard_id,
        cfg,
        RecoverOpts {
            now: solid_engine_core::now_ms(),
            decode_fallback: two_generations,
            skip_unneeded: two_generations && !test_skip_disabled(),
            authority: Some(auth),
            exact_validator: Some(validator),
            routes,
            sources,
        },
    )
}

/// Engine path (AD-5): like `recover_shard`, but durably establishes the shard's incarnation (`INCARNATION`
/// file) after reading the state and before any recovery write. The returned shard carries an
/// incarnation >= 1; any error leaves the shard closed.
pub fn recover_shard_durable(
    auth: &solid_engine_core::incarnation::DirAuthority,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
) -> Result<(Shard, Wal), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_impl(
        dir,
        shard_id,
        cfg,
        RecoverOpts {
            now: solid_engine_core::now_ms(),
            decode_fallback: two_generations,
            skip_unneeded: two_generations && !test_skip_disabled(),
            authority: Some(auth),
            exact_validator: None,
            routes: None,
            sources: None,
        },
    )
}

struct RecoverOpts<'a> {
    now: u64,
    decode_fallback: bool,
    skip_unneeded: bool,
    authority: Option<&'a solid_engine_core::incarnation::DirAuthority>,
    exact_validator: Option<ExactValidator>,
    routes: Option<&'a Routes>,
    sources: Option<&'a Sources>,
}

/// State of a shard as its files give it.
struct Loaded {
    shard: Shard,
    snapshot_seq: u64,
    /// Snapshots that were discarded for an older one, with the reason.
    snapshot_errors: Vec<String>,
    /// Sequence of the next record.
    next_seq: u64,
    /// Last segment (always parsed, never skipped): path, length, first sequence. The WAL reopens it in append mode.
    last_segment: Option<(PathBuf, u64, u64)>,
    /// Bytes of the last segment after this length: the record that the process was writing when it ended.
    unfinished: Option<Vec<u8>>,
    /// Step of an unfinished migration that the shard has taken and that the WAL does not have.
    missing_step: Option<MigrationStep<'static>>,
}

/// Reads a shard as the next start will do, and changes nothing. The traces that have expired are left out. Gives also the last sequence of the
/// journal.
pub(crate) fn inspect_shard(
    routes: Option<&Routes>,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    now: u64,
    validator: ExactValidator,
) -> Result<(Shard, u64), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    let opts = RecoverOpts {
        now,
        decode_fallback: two_generations,
        skip_unneeded: two_generations && !test_skip_disabled(),
        authority: None,
        exact_validator: Some(validator),
        routes,
        sources: None,
    };
    let mut loaded = load(dir, shard_id, &cfg, &opts)?;
    loaded.shard.tick(now);
    Ok((loaded.shard, loaded.next_seq - 1))
}

/// First part of the recovery: reads and validates everything, writes nothing.
fn load(
    dir: &Path,
    shard_id: u16,
    cfg: &Arc<Config>,
    opts: &RecoverOpts<'_>,
) -> Result<Loaded, StorageError> {
    let RecoverOpts {
        decode_fallback,
        skip_unneeded,
        authority,
        exact_validator,
        routes,
        ..
    } = opts;
    let partitions = routes.map(|r| r.partitions);
    let max_payload = MAX_RECORD_PAYLOAD;
    let configured_max = cfg.limits.max_payload_bytes;

    let mut chosen: Option<(u64, Shard)> = None;
    let mut snapshot_errors = Vec::new();
    for (_, path) in solid_snapshot::format::list(dir)?.into_iter().rev() {
        match snapshot_reader::read(&path, shard_id) {
            // Each attempt starts from a blank state: `from_snapshot` builds a new shard.
            Ok((seq, data)) => {
                match Shard::from_snapshot_in(partitions, shard_id, cfg.clone(), &data) {
                    Ok(sh) => {
                        chosen = Some((seq, sh));
                        break;
                    }
                    Err(e) if *decode_fallback => {
                        snapshot_errors.push(format!("{}: snapshot state: {e}", path.display()))
                    }
                    Err(e) => return Err(StorageError::Corrupt(format!("snapshot state: {e}"))),
                }
            }
            Err(ReadError::Corrupt(m)) => snapshot_errors.push(m),
            Err(ReadError::Io(e)) => return Err(StorageError::Io(e)),
        }
    }
    let snapshot_seq = chosen.as_ref().map_or(0, |s| s.0);
    let skipped = if snapshot_errors.is_empty() {
        String::new()
    } else {
        format!(" [snapshots écartés: {}]", snapshot_errors.join("; "))
    };
    let mut shard = match chosen {
        Some((_, sh)) => sh,
        None => Shard::new_in(partitions, shard_id, cfg.clone()),
    };
    // G3-b2-R1: binds the shard to the directory and to the authority of THIS recovery before any replay.
    if let Some(auth) = authority {
        incarnation::bind_recovery(auth, dir, &mut shard)?;
    }
    // Exact references of the snapshot (active jobs and terminal traces): each must be published in CHANNELS.
    let check_exact = |shard: &Shard, origin: &str| match shard
        .exact_channels()
        .into_iter()
        .find(|c| !exact_validator.as_ref().is_some_and(|v| v(*c)))
    {
        Some(c) => corrupt(format!("{origin}: {}", exact_refused(c))),
        None => Ok(()),
    };
    check_exact(&shard, "snapshot")?;

    let mut migrations = Replay::new(routes.map(Routes::table));
    let segments = segment::list(dir)?;
    let mut expected = snapshot_seq + 1;
    let mut last_segment = None;
    let mut unfinished = None;
    // Recovery counters (off the ACK path): classes, bytes walked, classification time.
    let (mut n_skip, mut n_req, mut n_unk, mut walk_bytes, mut classify_ns) =
        (0u32, 0u32, 0u32, 0u64, 0u128);
    let t_replay = Instant::now();
    for (i, (first, path)) in segments.iter().enumerate() {
        let is_last = i + 1 == segments.len();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let mut data = fs::read(path)?;
        if *skip_unneeded {
            let t = Instant::now();
            let class = classify_segment(&segments, i, &data, snapshot_seq, shard_id, max_payload);
            classify_ns += t.elapsed().as_nanos();
            match class {
                SegClass::Skippable => {
                    n_skip += 1;
                    walk_bytes += data.len() as u64;
                    continue;
                }
                SegClass::Required => n_req += 1,
                SegClass::Unknown => {
                    n_unk += 1;
                    walk_bytes += data.len() as u64;
                }
            }
        }
        let (records, cut) = match parse_segment(&data, partitions, shard_id, max_payload, &name) {
            Ok(records) => (records, None),
            Err(refusal) => {
                let cut = unfinished_record(&data, *first, RECORD_VERSION, shard_id, max_payload);
                let Some(cut) = cut.filter(|_| is_last) else {
                    return Err(refusal);
                };
                unfinished = Some(data.split_off(cut.offset));
                let records = parse_segment(&data, partitions, shard_id, max_payload, &name)?;
                (records, Some((cut.seq, refusal)))
            }
        };
        for (seq, partition, entry) in &records {
            if *seq < expected {
                continue; // already included in the snapshot
            }
            if *seq != expected {
                return corrupt(format!(
                    "{name}: sequence gap (expected {expected}, found {seq}){skipped}"
                ));
            }
            if let Entry::Job(Record::PushExact { channel, .. }) = entry {
                if !exact_validator.as_ref().is_some_and(|v| v(*channel)) {
                    return corrupt(format!(
                        "{name}: sequence {seq}: {}",
                        exact_refused(*channel)
                    ));
                }
            }
            let applied = match entry {
                Entry::Job(rec) => shard.apply_in(*partition, rec),
                Entry::Migration(step) => migrations.apply(&mut shard, *step),
            };
            // Necessary inconsistency: open refused, WAL and snapshot intact (no destructive repair).
            if let Err(e) = applied {
                return corrupt(format!(
                    "{name}: replay refused at sequence {seq}: {e}{skipped}"
                ));
            }
            expected += 1;
        }
        // The unfinished record is the next one of the whole history: neither covered by the snapshot nor after a gap.
        if let Some((seq, refusal)) = cut {
            if seq != expected {
                return Err(refusal);
            }
        }
        if is_last {
            // The rotation synchronizes the previous segment first: when an empty one has a later name, records have disappeared since.
            if records.is_empty() && *first > expected {
                return corrupt(format!(
                    "{name}: sequence gap (expected {expected}, empty segment){skipped}"
                ));
            }
            last_segment = Some((path.clone(), data.len() as u64, *first));
        }
    }
    #[cfg(feature = "snapshot-fault-injection")]
    eprintln!(
        "wal_recovery shard={shard_id} skip={} segments={} skippable={n_skip} required={n_req} unknown={n_unk} walk_bytes={walk_bytes} classify_us={} replay_us={} snapshot_seq={snapshot_seq}",
        *skip_unneeded as u8,
        segments.len(),
        classify_ns / 1000,
        t_replay.elapsed().as_micros()
    );
    #[cfg(not(feature = "snapshot-fault-injection"))]
    let _ = (n_skip, n_req, n_unk, walk_bytes, classify_ns, t_replay);
    // A corrupted snapshot is tolerated only if the remaining WAL covers the whole necessary history.
    match segments.first() {
        Some((first, _)) if *first > snapshot_seq + 1 => {
            return corrupt(format!(
                "WAL starts at sequence {first} but recovery needs {}{skipped}",
                snapshot_seq + 1
            ))
        }
        None if !snapshot_errors.is_empty() => {
            return corrupt(format!("no valid snapshot: {}", snapshot_errors.join("; ")))
        }
        _ => {}
    }

    let missing_step = migrations
        .finish(&mut shard)
        .map_err(StorageError::Corrupt)?;
    check_exact(&shard, "image")?;

    // D862: refusal before any recovery write and before any business admission. No data is modified.
    if let Some((job_id, size)) = shard.largest_job_payload() {
        if size > configured_max {
            return Err(StorageError::ConfigIncompatible(format!(
                "shard {shard_id}: job {job_id} retains a payload of {size} bytes > limits.max_payload_bytes = {configured_max} (recovered from snapshot seq {snapshot_seq} + WAL up to seq {}); restore a compatible configuration (>= {size})",
                expected - 1
            )));
        }
    }

    Ok(Loaded {
        shard,
        snapshot_seq,
        snapshot_errors,
        next_seq: expected,
        last_segment,
        unfinished,
        missing_step,
    })
}

/// Ends an interrupted migration in one of its two shards, before their start: once this succeeds, the last step is on the disk.
pub(crate) fn add_missing_step(
    routes: &Routes,
    shard_id: u16,
    cfg: &Arc<Config>,
    validator: &ExactValidator,
    points: [&str; 2],
) -> Result<(), StorageError> {
    let dir = routes.shard_dir(shard_id);
    let two_generations = retain_generations_from_env()? >= 2;
    let opts = RecoverOpts {
        now: 0,
        decode_fallback: two_generations,
        skip_unneeded: two_generations && !test_skip_disabled(),
        authority: None,
        exact_validator: Some(validator.clone()),
        routes: Some(routes),
        sources: None,
    };
    let loaded = load(&dir, shard_id, cfg, &opts)?;
    let step = loaded.missing_step;
    if let Some(step) = step {
        eprintln!("shard {shard_id}: a stop has interrupted a migration, {step:?} is added");
    }
    let (_, mut wal) = open_wal(&dir, shard_id, loaded, opts)?;
    // A step that the journal already has may only be in the memory of the system.
    record(&mut wal, step, points)?;
    Ok(())
}

fn recover_shard_impl(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    opts: RecoverOpts<'_>,
) -> Result<(Shard, Wal), StorageError> {
    if opts
        .routes
        .is_some_and(|r| r.table().unfinished().is_some())
    {
        let e = "a stop has interrupted a migration: `migration::finish` comes first";
        return Err(io::Error::other(e).into());
    }
    fs::create_dir_all(dir)?;
    let mut loaded = load(dir, shard_id, &cfg, &opts)?;
    if let Some(sources) = opts.sources {
        sources.compare(shard_id, loaded.next_seq - 1)?;
    }
    let shard = &mut loaded.shard;

    // AD-5 / E.3: the state is read and validated; the incarnation is durably established before any recovery
    // write (cleanup of .tmp files, WAL opening, invalidation of reservations).
    if let Some(auth) = opts.authority {
        let floor = opts.routes.map(|r| &r.floor);
        let (grant, origin) = incarnation::establish_above(auth, floor, dir, shard)?;
        // Durable proof published (file synced): the authority could only be built inside `establish` (core crate).
        let inc = grant.incarnation();
        shard.establish_incarnation(grant).map_err(|e| {
            StorageError::Corrupt(format!("shard {shard_id}: incarnation non établie ({e:?})"))
        })?;
        eprintln!("shard {shard_id}: incarnation {inc} établie durablement ({origin:?})");
    } else {
        shard.mark_recovered_only();
    }
    let (now, covered) = (opts.now, loaded.snapshot_errors.is_empty());
    let sources = opts.sources;
    let (mut shard, mut wal) = open_wal(dir, shard_id, loaded, opts)?;

    // Durable invalidation of the previous incarnation's reservations before any assignment.
    shard.set_logging(true);
    if let Some(sources) = sources {
        shard.set_sources(&sources.shared());
    }
    shard.finish_recovery(now);
    wal.append_batch(&shard.take_batch())?;
    wal.sync()?;
    // Cleanup is optional: a failure leaves the segments in place (replayed at the next startup).
    if covered {
        if let Err(e) = wal.finish_covered_cleanup(MAX_RECORD_PAYLOAD) {
            eprintln!("wal shard {shard_id}: nettoyage des segments couverts reporté : {e}");
        }
    }
    Ok((shard, wal))
}

/// Second part of the recovery: the WAL, ready for new records.
fn open_wal(
    dir: &Path,
    shard_id: u16,
    loaded: Loaded,
    opts: RecoverOpts<'_>,
) -> Result<(Shard, Wal), StorageError> {
    let Loaded {
        shard,
        snapshot_seq,
        next_seq,
        last_segment,
        unfinished,
        ..
    } = loaded;
    // `.tmp` files are interrupted snapshots: they were never visible.
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "tmp") {
            fs::remove_file(path)?;
        }
    }

    let (file, segment_first_seq, segment_bytes) = match last_segment {
        Some((path, len, first)) => {
            let file = OpenOptions::new().append(true).open(&path)?;
            if let Some(bytes) = unfinished {
                remove_unfinished(&file, &path, len, &bytes)?;
                eprintln!(
                    "wal shard {shard_id}: record {next_seq} was being written when the process ended: {} bytes removed after offset {len} of {}, kept in {}",
                    bytes.len(),
                    path.display(),
                    kept_name(&path, len).display()
                );
            }
            (file, first, len)
        }
        None => (
            segment::create(dir, next_seq, None)?,
            next_seq,
            segment::MAGIC.len() as u64,
        ),
    };
    let (rotate_bytes, hard_bytes) = rotation_from_env();
    let retain_generations = retain_generations_from_env()?;
    let mut writer = Writer::new(
        dir,
        shard_id,
        file,
        segment_first_seq,
        segment_bytes,
        next_seq,
    );
    writer.set_rotation(rotate_bytes, hard_bytes);
    let wal = Wal {
        exact_validator: opts.exact_validator,
        writer,
        snapshot_seq,
        since_snapshot: next_seq - 1 - snapshot_seq,
        retain_generations,
        activated: opts.routes.is_some(),
    };

    Ok((shard, wal))
}

/// File that keeps the bytes removed after `offset` of `segment`. Its name does not begin like the one of a segment: nothing that
/// reads the directory, inside or outside the engine, can take it for a part of the journal.
fn kept_name(segment: &Path, offset: u64) -> PathBuf {
    let name = segment.file_name().unwrap().to_string_lossy();
    segment.with_file_name(format!("cut-{name}-{offset}"))
}

/// Ends `segment` (opened as `file`) at `len`. The bytes removed are durable in their own file first: a crash in between repeats the same
/// operation at the next start.
fn remove_unfinished(file: &File, segment: &Path, len: u64, bytes: &[u8]) -> io::Result<()> {
    let mut kept = File::create(kept_name(segment, len))?;
    kept.write_all(bytes)?;
    kept.sync_all()?;
    sync_dir(segment.parent().unwrap())?;
    file.set_len(len)?;
    file.sync_all()
}

impl Wal {
    /// Recovery: completes the cleanup interrupted by a shutdown between snapshot durability and `remove_covered`.
    /// Single generation only (the 2-generation mode keeps its invariant "no cleanup without confirmation").
    /// Only leading segments whose upper bound is PROVEN `<= snapshot_seq` by their content (`classify_segment`
    /// = `Skippable`) are removed; never the last one, no snapshot, no record written. `sync_dir` BEFORE makes
    /// the snapshot entry durable; `sync_dir` AFTER makes the unlinks durable. Idempotent.
    fn finish_covered_cleanup(&mut self, max_payload: usize) -> io::Result<()> {
        let seq = self.snapshot_seq;
        if seq == 0 || diag_mode() != 0 || self.retain_generations >= 2 {
            return Ok(());
        }
        let segments = segment::list(self.writer.dir())?;
        let mut doomed = Vec::new();
        for i in 0..segments.len().saturating_sub(1) {
            let data = fs::read(&segments[i].1)?;
            if classify_segment(
                &segments,
                i,
                &data,
                seq,
                self.writer.shard_id(),
                max_payload,
            ) != SegClass::Skippable
            {
                break;
            }
            doomed.push(i);
        }
        if doomed.is_empty() {
            return Ok(());
        }
        sync_dir(self.writer.dir())?;
        for i in doomed {
            self.writer.remove_segment(segments[i].0, &segments[i].1)?;
        }
        sync_dir_stamped(self.writer.dir(), self.writer.clock())
    }
}
