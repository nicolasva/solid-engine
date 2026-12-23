//! Persistence of a shard: segmented WAL, atomic snapshots and crash recovery.
//!
//! Layout of a shard directory:
//! - `wal-<first_seq>.log`: segments (`SEWAL` header, then records);
//! - `snap-<last_seq>.snap`: snapshots (final CRC32 checksum), written via temporary file + rename.
//!
//! Record format (little-endian):
//! `payload_length u32 | record_version u8 | record_type u8 | shard_id u16 | sequence u64 | job_id u128 | payload | crc32 u32`
//! (the CRC covers the header and the payload).
//!
//! Recovery rules:
//! - Q-C10 (option A): no doubtful tail is repaired automatically. An incomplete record,
//!   a short header, a wrong CRC or a segment whose header is truncated is an explicit
//!   `Corrupt` error; startup is refused and the WAL stays intact byte for byte;
//! - any other anomaly (sequence gap, corrupted old segment, invalid snapshot without alternative)
//!   is also an explicit `Corrupt` error.

use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::Config;
use solid_engine_core::record::{Record, RECORD_VERSION};
use solid_engine_core::shard::Shard;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

pub mod channels;
pub mod dirsync;
pub mod engine_gen;
pub mod incarnation;
pub mod meta;
pub(crate) mod testfault;
use dirsync::DirSyncClock;
use solid_engine_core::capacity::SyncProof;

/// Incarnation of `Wal`: process counter (never persisted), tied to the synchronization proofs.
static WAL_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Segment event recorded for the capacity registry (C1b-A), only if `enable_segment_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegEvent {
    Created { first_seq: u64, ident: Option<(u64, u64)> },
    /// `ident` and `len` come from a `stat` taken just before the unlink; `stamp` = rank of the unlink (DirSyncClock).
    Unlinked { first_seq: u64, stamp: u64, ident: Option<(u64, u64)>, len: Option<u64> },
}

/// WAL segment present on disk (registry opening).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFact {
    pub first_seq: u64,
    pub len: u64,
    pub ident: Option<(u64, u64)>,
}

#[cfg(unix)]
fn ident_of(m: &fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((m.dev(), m.ino()))
}
#[cfg(not(unix))]
fn ident_of(_: &fs::Metadata) -> Option<(u64, u64)> {
    None
}
const SEGMENT_MAGIC: &[u8; 8] = b"SEWAL\0\0\x01";
const SNAPSHOT_MAGIC: &[u8; 8] = b"SESNAP\0\x02";
const RECORD_HEADER_LEN: usize = 32;
const CRC_LEN: usize = 4;
const FORMAT_VERSION: u32 = 1;

#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    /// Unrecoverable corruption: never a silent recovery with job loss.
    Corrupt(String),
    /// P4-c2 (D862): recovered state valid but incompatible with the current limits (this is not a corruption).
    /// Opening refused before any write; WAL and snapshot stay intact and recoverable under a compatible configuration.
    ConfigIncompatible(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "storage I/O error: {e}"),
            Self::Corrupt(m) => write!(f, "storage corruption: {m}"),
            Self::ConfigIncompatible(m) => write!(f, "recovered state incompatible with the current configuration (data intact, not corrupt): {m}"),
        }
    }
}

impl std::error::Error for StorageError {}

impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

fn corrupt<T>(msg: impl Into<String>) -> Result<T, StorageError> {
    Err(StorageError::Corrupt(msg.into()))
}

/// Marker of a directory produced by a diagnostic run (E9-H2): its durability is not guaranteed.
/// The normal opening path always refuses such a directory, even without the `diag-publish` feature.
pub const DIAG_MARKER: &str = "DIAG_NO_DURABILITY";

/// Diagnostic snapshot publication modes (feature `diag-publish`, never in production).
#[cfg(feature = "diag-publish")]
const DIAG_NO_CLEANUP: u8 = 1; // normal publication, no WAL segment removal
const DIAG_SKIP_FILE_SYNC: u8 = 2; // without `sync_all` of the .tmp
const DIAG_SKIP_SYNC: u8 = 3; // without `sync_all` nor `sync_dir`
const DIAG_SKIP_ALL: u8 = 4; // no physical write (header and CRC computed)

#[cfg(feature = "diag-publish")]
mod diagpub {
    use std::cell::Cell;
    thread_local! {
        static OVERRIDE: Cell<Option<u8>> = const { Cell::new(None) };
        static CAP: Cell<Option<u64>> = const { Cell::new(None) };
    }
    #[cfg(test)]
    pub fn set_thread_mode(m: Option<u8>, cap: Option<u64>) {
        OVERRIDE.with(|c| c.set(m));
        CAP.with(|c| c.set(cap));
    }
    pub fn mode() -> u8 {
        if let Some(m) = OVERRIDE.with(|c| c.get()) {
            return m;
        }
        static M: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
        *M.get_or_init(|| match std::env::var("SOLID_ENGINE_DIAG_PUBLISH").as_deref() {
            Ok("no_cleanup") => super::DIAG_NO_CLEANUP,
            Ok("skip_file_sync") => super::DIAG_SKIP_FILE_SYNC,
            Ok("skip_sync") => super::DIAG_SKIP_SYNC,
            Ok("skip_all") => super::DIAG_SKIP_ALL,
            _ => 0,
        })
    }
    pub fn wal_cap_bytes() -> u64 {
        if let Some(c) = CAP.with(|c| c.get()) {
            return c;
        }
        std::env::var("SOLID_ENGINE_DIAG_WAL_CAP_BYTES").ok().and_then(|v| v.parse().ok()).unwrap_or(512 << 20)
    }
}

#[cfg(feature = "diag-publish")]
fn diag_mode() -> u8 {
    diagpub::mode()
}
#[cfg(not(feature = "diag-publish"))]
#[inline(always)]
fn diag_mode() -> u8 {
    0
}

/// Diagnostic mode: the directory must be empty; the marker is written and synced (file, directory,
/// parent) before any other file, hence before the first write.
fn diag_prepare_dir(dir: &Path) -> Result<(), StorageError> {
    fs::create_dir_all(dir)?;
    if fs::read_dir(dir)?.next().is_some() {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "diagnostic mode requires an empty, disposable data directory",
        )));
    }
    eprintln!("DIAGNOSTIC: durabilité non garantie (SOLID_ENGINE_DIAG_PUBLISH) ; répertoire jetable {}", dir.display());
    let f = File::create(dir.join(DIAG_MARKER))?;
    f.sync_all()?;
    sync_dir(dir)?;
    if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Exclusive lock on the data directory + shard count verification.
pub struct DataDirLock {
    auth: Arc<solid_engine_core::incarnation::DirAuthority>,
}

impl DataDirLock {
    /// Exclusivity capability required to establish a durable incarnation; sharing the `Arc` extends the lock.
    pub fn authority(&self) -> Arc<solid_engine_core::incarnation::DirAuthority> {
        self.auth.clone()
    }
}

pub fn lock_data_dir(dir: &Path, shard_count: usize) -> Result<DataDirLock, StorageError> {
    if diag_mode() != 0 {
        diag_prepare_dir(dir)?;
    } else if dir.join(DIAG_MARKER).exists() {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "data directory was produced by a diagnostic run (DIAG_NO_DURABILITY) and must not be reused",
        )));
    }
    let auth = solid_engine_core::incarnation::DirAuthority::acquire(dir)?;
    let meta = dir.join("META");
    let expected = format!("format={FORMAT_VERSION}\nshards={shard_count}\n");
    match fs::read_to_string(&meta) {
        Ok(found) if meta::classify(&found, shard_count).is_some() => {}
        Ok(found) => {
            return corrupt(format!(
                "META mismatch (found {:?}, expected {:?}): changing the shard count requires a migration",
                found.replace('\n', " "),
                expected.replace('\n', " ")
            ))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            fs::write(&meta, expected)?;
            sync_dir(dir)?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(DataDirLock { auth: Arc::new(auth) })
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// `sync_dir` that proves coverage of the already published unlinks: capture BEFORE, publication AFTER success.
fn sync_dir_stamped(dir: &Path, clock: &DirSyncClock) -> io::Result<()> {
    let captured = clock.capture();
    #[cfg(feature = "snapshot-fault-injection")]
    if DIR_SYNC_FAIL.load(std::sync::atomic::Ordering::SeqCst) || DIR_SYNC_FAIL_LOCAL.with(|c| c.get()) {
        return Err(io::Error::other("injected sync_dir failure"));
    }
    sync_dir(dir)?;
    clock.confirm_synced(captured);
    Ok(())
}

fn segment_name(first_seq: u64) -> String {
    format!("wal-{first_seq:020}.log")
}

/// Segment initialization temporary file (AN-C-WAL-02): reserved to the `create_segment` protocol, outside the
/// `wal-*.log` space (`.init` suffix) and outside the snapshots' `*.tmp` purge.
fn segment_init_name(first_seq: u64) -> String {
    format!("wal-{first_seq:020}.log.init")
}

fn snapshot_name(seq: u64) -> String {
    format!("snap-{seq:020}.snap")
}

fn list(dir: &Path, prefix: &str, suffix: &str) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(num) = name.strip_prefix(prefix).and_then(|n| n.strip_suffix(suffix)) {
            if let Ok(n) = num.parse::<u64>() {
                out.push((n, entry.path()));
            }
        }
    }
    out.sort();
    Ok(out)
}

/// Fault injection for tests: while `true`, every WAL write or fsync fails.
/// Compiled only with the `wal-fault-injection` feature (disabled by default, never in production).
#[cfg(feature = "wal-fault-injection")]
#[doc(hidden)]
pub static INJECT_IO_ERROR: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Tests: bitmask of the shards whose fsync is held while the bit stays raised (`wal-fault-injection` feature).
#[cfg(feature = "wal-fault-injection")]
#[doc(hidden)]
pub static HOLD_SYNC: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Tests: bitmask of the shards whose writer is stopped at the blocking point (`wal-fault-injection` feature).
#[cfg(feature = "wal-fault-injection")]
#[doc(hidden)]
pub static SYNC_BLOCKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Tests: delay (ms) added to each snapshot write, to simulate a slow disk.
/// Compiled only with the `snapshot-fault-injection` feature.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);


/// Level C (C-1b): targeted injection and independent journal. Compiled only with the `levelc-fault` feature.
#[cfg(feature = "levelc-fault")]
#[doc(hidden)]
pub mod levelc {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
    use std::sync::Mutex;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Op {
        Append,
        Sync,
    }
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Kind {
        Enospc,
        Eio,
        Panic,
    }
    /// Position of the fault relative to the effect: before any effect, after a partial effect (`Partial(n)` bytes
    /// written, Append only), or after the full effect but before the success return.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Phase {
        Before,
        Partial(usize),
        AfterFull,
    }
    #[derive(Clone, Debug)]
    pub struct Rule {
        pub shard: u16,
        pub op: Op,
        pub nth: u32,
        pub kind: Kind,
        pub phase: Phase,
        pub seen: u32,
        pub fired: bool,
    }
    impl Rule {
        pub fn new(shard: u16, op: Op, nth: u32, kind: Kind, phase: Phase) -> Self {
            Self { shard, op, nth, kind, phase, seen: 0, fired: false }
        }
    }
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum Ev {
        /// Return of `Wal::append`: bytes actually written (partial on failure).
        AppendRet { first_seq: u64, last_seq: u64, bytes: usize, written: usize, ok: bool },
        /// Call to `sync_data` (SyncCall) then its return; `upto` = last sequence written at the time of the call.
        SyncCall { upto: u64 },
        SyncRet { upto: u64, performed: bool, ok: bool },
        Fault { op: Op, kind: Kind, phase: Phase },
    }
    #[derive(Clone, Debug)]
    pub struct Event {
        pub tick: u64,
        pub shard: u16,
        pub ev: Ev,
    }

    static ARMED: AtomicBool = AtomicBool::new(false);
    static TICK: AtomicU64 = AtomicU64::new(1);
    static RULES: Mutex<Vec<Rule>> = Mutex::new(Vec::new());
    static EVENTS: Mutex<Vec<Event>> = Mutex::new(Vec::new());

    pub fn tick() -> u64 {
        TICK.load(SeqCst)
    }
    pub fn reset() {
        ARMED.store(false, SeqCst);
        RULES.lock().unwrap().clear();
        EVENTS.lock().unwrap().clear();
    }
    /// Enables the journal and adds a rule (the occurrence counter starts at arming).
    pub fn arm(rule: Rule) {
        RULES.lock().unwrap().push(rule);
        ARMED.store(true, SeqCst);
    }
    pub fn record_only() {
        ARMED.store(true, SeqCst);
    }
    pub fn events() -> Vec<Event> {
        EVENTS.lock().unwrap().clone()
    }
    pub fn fired(shard: u16, op: Op) -> bool {
        RULES.lock().unwrap().iter().any(|r| r.shard == shard && r.op == op && r.fired)
    }
    pub(crate) fn record(shard: u16, ev: Ev) {
        if ARMED.load(SeqCst) {
            let tick = TICK.fetch_add(1, SeqCst);
            EVENTS.lock().unwrap().push(Event { tick, shard, ev });
        }
    }
    pub(crate) fn hit(shard: u16, op: Op) -> Option<(Kind, Phase)> {
        if !ARMED.load(SeqCst) {
            return None;
        }
        let mut rules = RULES.lock().unwrap();
        for r in rules.iter_mut().filter(|r| r.shard == shard && r.op == op && !r.fired) {
            r.seen += 1;
            if r.seen == r.nth {
                r.fired = true;
                return Some((r.kind, r.phase));
            }
        }
        None
    }
    pub(crate) fn error(kind: Kind) -> std::io::Error {
        match kind {
            Kind::Enospc => std::io::Error::from_raw_os_error(28),
            Kind::Eio => std::io::Error::from_raw_os_error(5),
            Kind::Panic => panic!("levelc: panique injectée"),
        }
    }
}

#[cfg(not(feature = "wal-fault-injection"))]
#[inline(always)]
fn hold_sync(_shard_id: u16) {}

#[cfg(not(feature = "wal-fault-injection"))]
#[inline(always)]
fn injected() -> io::Result<()> {
    Ok(())
}

#[cfg(feature = "wal-fault-injection")]
fn hold_sync(shard_id: u16) {
    use std::sync::atomic::Ordering::SeqCst;
    let bit = 1u64 << shard_id;
    if HOLD_SYNC.load(SeqCst) & bit == 0 {
        return;
    }
    SYNC_BLOCKED.fetch_or(bit, SeqCst);
    while HOLD_SYNC.load(SeqCst) & bit != 0 {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    SYNC_BLOCKED.fetch_and(!bit, SeqCst);
}

#[cfg(feature = "wal-fault-injection")]
fn injected() -> io::Result<()> {
    if INJECT_IO_ERROR.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(io::Error::other("injected I/O error"));
    }
    Ok(())
}

/// Multi-shard SIGKILL tests: stop (not abrupt termination) at the given boundary; `SNAPSHOT_HELD` signals arrival.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_HOLD_AT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Tests (camp35-E, `snapshot_begin`/`publish`/`snapshot_finish` path): boundary (1..=6) where an I/O error is injected.
/// Compiled only with the `snapshot-fault-injection` feature.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_FAIL_AT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

// Per-thread variant of `SNAPSHOT_FAIL_AT`: safe with tests run in parallel.
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static LOCAL_FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_local_snapshot_fail_at(n: u8) {
    LOCAL_FAIL_AT.with(|c| c.set(n));
}

/// Snapshot publication boundaries: 1 before creating the .tmp, 2 after writing, 3 after sync_all,
/// 4 after rename, 5 before segment rotation, 6 after rotation and before cleanup.
/// With the `snapshot-fault-injection` feature, `SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT=n` abruptly terminates the
/// process (equivalent to a SIGKILL) at boundary n. Without the feature, it is a no-op: no environment
/// variable is read.
#[cfg(feature = "snapshot-fault-injection")]
fn boundary(n: u8) -> io::Result<()> {
    use std::sync::atomic::Ordering::SeqCst;
    // SIGKILL tests: the calling thread stops at boundary `n` while `SNAPSHOT_HOLD_AT == n`.
    if SNAPSHOT_HOLD_AT.load(SeqCst) == n {
        SNAPSHOT_HELD.store(true, SeqCst);
        while SNAPSHOT_HOLD_AT.load(SeqCst) == n {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    static CRASH: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
    let crash = *CRASH.get_or_init(|| std::env::var("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT").ok().and_then(|v| v.parse().ok()).unwrap_or(0));
    if crash == n {
        std::process::abort();
    }
    if LOCAL_FAIL_AT.with(|c| c.get()) == n || SNAPSHOT_FAIL_AT.load(std::sync::atomic::Ordering::SeqCst) == n {
        return Err(io::Error::other(format!("injected snapshot failure at boundary {n}")));
    }
    Ok(())
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn boundary(_n: u8) -> io::Result<()> {
    Ok(())
}

// E9-B6G: boundaries 7 (before `sync_all` of the new segment) and 8 (before `sync_dir`) of `create_segment`.
// Error injected per thread (`set_rotation_fail_at`); abrupt termination with `SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT=7|8`
// at the N-th occurrence (`SOLID_ENGINE_TEST_ROTATION_CRASH_NTH`, default 1). No-op without the feature.
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static ROT_FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_rotation_fail_at(n: u8) {
    ROT_FAIL_AT.with(|c| c.set(n));
}

// WAL-02: `create_segment` boundaries: 5 before creating the temporary file, 6 after creating it before the header, 7 after
// the header before `sync_all`, 11 after `sync_all` before `hard_link`, 12 after `hard_link` before removing the
// temporary file, 8 after removal before `sync_dir`, 13 after `sync_dir`. Injected error: `set_rotation_fail_at`
// (+ `set_rotation_fail_errno` for ENOSPC/EIO). Pause for external SIGKILL: `SOLID_ENGINE_TEST_ROTATION_PAUSE_AT`
// and `..._PAUSE_FILE` (the written marker proves the boundary was reached).
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static ROT_FAIL_ERRNO: std::cell::Cell<i32> = const { std::cell::Cell::new(0) };
    static CREATE_TRACE: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_rotation_fail_errno(errno: i32) {
    ROT_FAIL_ERRNO.with(|c| c.set(errno));
}

/// Order of the `create_segment` operations (and of the sync of the old segment on rotation) of the current thread.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn take_create_trace() -> Vec<&'static str> {
    CREATE_TRACE.with(|t| std::mem::take(&mut *t.borrow_mut()))
}

#[cfg(feature = "snapshot-fault-injection")]
fn trace_op(op: &'static str) {
    CREATE_TRACE.with(|t| t.borrow_mut().push(op));
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn trace_op(_op: &'static str) {}

#[cfg(feature = "snapshot-fault-injection")]
fn rot_boundary(n: u8) -> io::Result<()> {
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
    static CALLS: [AtomicU32; 16] = [const { AtomicU32::new(0) }; 16];
    if ROT_FAIL_AT.with(|c| c.get()) == n {
        return Err(match ROT_FAIL_ERRNO.with(|c| c.get()) {
            0 => io::Error::other(format!("injected rotation failure at boundary {n}")),
            errno => io::Error::from_raw_os_error(errno),
        });
    }
    let env_u = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u32>().ok()).unwrap_or(0);
    // Injection by environment (server process): `..._FAIL_AT=n`, `..._FAIL_ERRNO`, `..._FAIL_NTH` (default 1).
    if env_u("SOLID_ENGINE_TEST_ROTATION_FAIL_AT") == n as u32 {
        static FCALLS: [AtomicU32; 16] = [const { AtomicU32::new(0) }; 16];
        let nth = env_u("SOLID_ENGINE_TEST_ROTATION_FAIL_NTH").max(1);
        if FCALLS[n as usize].fetch_add(1, SeqCst) + 1 == nth {
            return Err(match env_u("SOLID_ENGINE_TEST_ROTATION_FAIL_ERRNO") {
                0 => io::Error::other(format!("injected rotation failure at boundary {n}")),
                errno => io::Error::from_raw_os_error(errno as i32),
            });
        }
    }
    let crash = env_u("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT");
    let pause = env_u("SOLID_ENGINE_TEST_ROTATION_PAUSE_AT");
    if crash == n as u32 || pause == n as u32 {
        let nth = match env_u("SOLID_ENGINE_TEST_ROTATION_CRASH_NTH") {
            0 => 1,
            v => v,
        };
        let call = CALLS[n as usize].fetch_add(1, SeqCst) + 1;
        if call == nth {
            if crash == n as u32 {
                std::process::abort();
            }
            if let Ok(file) = std::env::var("SOLID_ENGINE_TEST_ROTATION_PAUSE_FILE") {
                let _ = fs::write(file, format!("{n}\n"));
            }
            loop {
                std::thread::sleep(std::time::Duration::from_secs(3600));
            }
        }
    }
    Ok(())
}

// F2: `REMOVE_FAIL_NTH = n` makes the n-th removal of `remove_covered` on the current thread fail (simulated EIO).
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static REMOVE_FAIL_NTH: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_remove_fail_nth(n: u32) {
    REMOVE_FAIL_NTH.with(|c| c.set(n));
}

/// All-thread injection (writer included): `GLOBAL_REMOVE_FAIL = n` makes the n-th following removal fail.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static GLOBAL_REMOVE_FAIL: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
/// Injection: any instrumented `sync_dir` (rotation, publish, snapshot) fails while this flag is raised.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static DIR_SYNC_FAIL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
// Thread-local variant: does not affect concurrent tests of the same process.
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    pub static DIR_SYNC_FAIL_LOCAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Injection (SIGKILL tests): `EXPLICIT_BARRIER_HOLD = 1` blocks the writer before the `sync_dir` of an explicit barrier,
/// `= 2` right after its success (before any processing of the proof); `EXPLICIT_BARRIER_HELD` signals the stop was reached.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static EXPLICIT_BARRIER_HOLD: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static EXPLICIT_BARRIER_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(feature = "snapshot-fault-injection")]
fn hold_barrier(at: u8) {
    use std::sync::atomic::Ordering::SeqCst;
    if EXPLICIT_BARRIER_HOLD.load(SeqCst) == at {
        EXPLICIT_BARRIER_HELD.store(true, SeqCst);
        while EXPLICIT_BARRIER_HOLD.load(SeqCst) == at {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

/// Targeted injection: `n` > 0 makes the next `n` explicit `sync_dir_barrier` calls that would do I/O fail.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static EXPLICIT_BARRIER_FAIL: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

#[cfg(feature = "snapshot-fault-injection")]
fn remove_file_inj(path: &Path) -> io::Result<()> {
    let global = GLOBAL_REMOVE_FAIL
        .fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1))
        .is_ok_and(|prev| prev == 1);
    if global {
        return Err(io::Error::other("injected remove failure (global)"));
    }
    let hit = REMOVE_FAIL_NTH.with(|c| match c.get() {
        0 => false,
        1 => {
            c.set(0);
            true
        }
        n => {
            c.set(n - 1);
            false
        }
    });
    if hit {
        return Err(io::Error::other("injected remove failure"));
    }
    fs::remove_file(path)?;
    // Abrupt termination after the n-th successful removal (`SOLID_ENGINE_TEST_REMOVE_CRASH_NTH`, 0 = never).
    static DONE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    static NTH: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    let nth = *NTH.get_or_init(|| std::env::var("SOLID_ENGINE_TEST_REMOVE_CRASH_NTH").ok().and_then(|v| v.parse().ok()).unwrap_or(0));
    if nth != 0 && DONE.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == nth {
        std::process::abort();
    }
    Ok(())
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn remove_file_inj(path: &Path) -> io::Result<()> {
    fs::remove_file(path)
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn rot_boundary(_n: u8) -> io::Result<()> {
    Ok(())
}

/// Snapshot delay (ms) imposed by `SOLID_ENGINE_TEST_SNAPSHOT_DELAY_MS` (`snapshot-fault-injection` feature).
#[cfg(feature = "snapshot-fault-injection")]
fn env_snapshot_delay_ms() -> u64 {
    static ENV_DELAY: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *ENV_DELAY.get_or_init(|| std::env::var("SOLID_ENGINE_TEST_SNAPSHOT_DELAY_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(0))
}

/// Effective snapshot delay: maximum of `SNAPSHOT_DELAY_MS` and the test environment variable.
#[cfg(feature = "snapshot-fault-injection")]
fn snapshot_delay_ms() -> u64 {
    SNAPSHOT_DELAY_MS.load(std::sync::atomic::Ordering::Relaxed).max(env_snapshot_delay_ms())
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn snapshot_delay_ms() -> u64 {
    0
}

/// Snapshot publication off the writer thread (camp35-E). The writer keeps the WAL boundary (`seq`),
/// rotation and segment removal; the worker only touches the snapshot file.
pub struct SnapshotJob {
    dir: PathBuf,
    shard_id: u16,
    pub seq: u64,
    /// Proof clock of the originating `Wal` (same directory): the worker's `sync_dir` can serve as proof.
    clock: Arc<DirSyncClock>,
}

impl SnapshotJob {
    /// Atomically writes `snap-{seq}.snap` (tmp, sync_all, rename, directory sync).
    pub fn publish(&self, state: &[u8]) -> io::Result<()> {
        let delay = snapshot_delay_ms();
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
        let span = phase_trace::Span::start(phase_trace::PUB_TOTAL);
        let mut lap = phase_trace::Lap::start();
        boundary(1)?;
        let mut head = Vec::with_capacity(32);
        head.extend_from_slice(SNAPSHOT_MAGIC);
        head.extend_from_slice(&self.shard_id.to_le_bytes());
        head.extend_from_slice(&self.seq.to_le_bytes());
        head.extend_from_slice(&(state.len() as u64).to_le_bytes());
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&head);
        hasher.update(state);
        let crc = hasher.finalize();
        let diag = diag_mode();
        if diag == DIAG_SKIP_ALL {
            // Logical boundaries kept: only the physical publication is omitted (diagnostic result,
            // never a durable publication; remove_covered removes no segment in this mode).
            lap.lap(phase_trace::PUB_WRITE);
            span.finish();
            return Ok(());
        }
        let tmp = self.dir.join(format!("{}.tmp", snapshot_name(self.seq)));
        let mut f = File::create(&tmp)?;
        f.write_all(&head)?;
        f.write_all(state)?;
        f.write_all(&crc.to_le_bytes())?;
        lap.lap(phase_trace::PUB_WRITE);
        boundary(2)?;
        let sev = phase_trace::sev_start();
        if diag != DIAG_SKIP_FILE_SYNC && diag != DIAG_SKIP_SYNC {
            f.sync_all()?;
        }
        phase_trace::sev_end(0, self.shard_id, sev);
        lap.lap(phase_trace::PUB_SYNC);
        boundary(3)?;
        fs::rename(&tmp, self.dir.join(snapshot_name(self.seq)))?;
        lap.lap(phase_trace::PUB_RENAME);
        boundary(4)?;
        // Boundary 9: failure of the `sync_dir` itself (name visible, directory entry not confirmed).
        boundary(9)?;
        let sev = phase_trace::sev_start();
        if diag != DIAG_SKIP_SYNC {
            sync_dir_stamped(&self.dir, &self.clock)?;
        }
        phase_trace::sev_end(1, self.shard_id, sev);
        lap.lap(phase_trace::PUB_DIRSYNC);
        span.finish();
        Ok(())
    }
}

/// C2.4-c2 / D119: predicate "this Exact reference is published in CHANNELS". Without a validator, every Exact reference is refused
/// (no implicit reconstruction of the registry).
pub type ExactValidator = Arc<dyn Fn(ChannelRef) -> bool + Send + Sync>;

fn exact_refused(c: ChannelRef) -> String {
    format!("référence channel Exact {:#010x} absente du registre CHANNELS (ou aucun registre fourni) : refus", c.to_wire())
}

pub struct Wal {
    exact_validator: Option<ExactValidator>,
    dir: PathBuf,
    shard_id: u16,
    file: File,
    segment_first_seq: u64,
    next_seq: u64,
    snapshot_seq: u64,
    since_snapshot: u64,
    unsynced: bool,
    /// Bytes of the active segment (header included).
    segment_bytes: u64,
    /// E9-B6G (experimental): rotation threshold at `snapshot_finish`, 0 = rotation on every snapshot (historical).
    rotate_bytes: u64,
    /// Active segment ceiling: safety rotation before `append`, 0 = disabled.
    hard_bytes: u64,
    /// E9-H3 C1 (experimental): number of snapshot generations kept, 1 (historical) or 2.
    retain_generations: u8,
    /// Segment rotations performed by this instance (read-only, no effect on rotation).
    rotations: WalRotations,
    /// C1b-A: incarnation, proof clock, rank of segment unlinks and recorded events.
    gen: u64,
    clock: Arc<DirSyncClock>,
    unlinks_done: u64,
    track_events: bool,
    events: Vec<SegEvent>,
}

/// Monotonic counters of segments created by rotation, by origin: `append` (safety rotation in `append`,
/// header attributable to the batch) and `snapshot` (rotation of `snapshot_finish`, attributable to maintenance).
/// Incremented after the full success of `create_segment`. The initial creation (recovery) is not counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalRotations {
    pub append: u64,
    pub snapshot: u64,
}

#[cfg(test)]
thread_local! {
    /// Tests: simulates `SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS` for this thread only (the environment is shared).
    static TEST_RETAIN: std::cell::Cell<Option<u8>> = const { std::cell::Cell::new(None) };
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

/// Rotation counters (observable; incremented only on a rotation or an exception).
pub static WAL_ROTATIONS_SNAPSHOT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static WAL_ROTATIONS_HARD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Batches larger than the ceiling, written alone in an empty segment (exception bounded to one batch).
pub static WAL_OVERSIZE_BATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `SOLID_ENGINE_WAL_ROTATE_BYTES` (0/absent = historical) and `SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES`
/// (default 2 × threshold, never below the threshold). Returns (threshold, ceiling).
fn rotation_from_env() -> (u64, u64) {
    let get = |k: &str| std::env::var(k).ok().and_then(|v| v.trim().parse::<u64>().ok());
    let rotate = get("SOLID_ENGINE_WAL_ROTATE_BYTES").unwrap_or(0);
    if rotate == 0 {
        return (0, 0);
    }
    let hard = get("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES").unwrap_or(rotate.saturating_mul(2)).max(rotate);
    (rotate, hard)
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
    static ENCODE_WRITE_NS: solid_engine_core::PerShard<EncodeWriteNs> = solid_engine_core::PerShard::new();
    pub fn diag_encode_ns(shard: usize) -> u64 {
        ENCODE_WRITE_NS.peek(shard).map_or(0, |c| c.encode.load(Relaxed))
    }
    pub fn diag_write_ns(shard: usize) -> u64 {
        ENCODE_WRITE_NS.peek(shard).map_or(0, |c| c.write.load(Relaxed))
    }
    /// Snapshot phases (µs): prior WAL sync, creation+write, sync_all, rename, directory sync,
    /// new segment, cleanup. (shard, start µs, phases)
    pub static DIAG_SNAP: std::sync::Mutex<Vec<(u8, u64, [u64; 7])>> = std::sync::Mutex::new(Vec::new());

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
                c.encode.fetch_add(t1.duration_since(t0).as_nanos() as u64, Relaxed);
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
            Self { start: DIAG_ON.load(Relaxed).then(Instant::now), mark: Instant::now(), ph: [0; 7] }
        }
        pub fn lap(&mut self, i: usize) {
            self.ph[i] = self.mark.elapsed().as_micros() as u64;
            self.mark = Instant::now();
        }
        pub fn finish(self, shard_id: u16) {
            if let Some(t) = self.start {
                DIAG_SNAP.lock().unwrap().push((shard_id as u8, t.duration_since(diag_epoch()).as_micros() as u64, self.ph));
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

/// Snapshot phase diagnostics (E9-B6A). Active only if `SOLID_ENGINE_DISPATCH_TRACE` is set;
/// otherwise each call reduces to a boolean test. Global histograms (all shards), same scale as
/// `claim_trace::Hist` (log2 × 4). Changes neither the order of operations nor their errors.
pub mod phase_trace {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    use std::time::Instant;

    pub const BEGIN_SYNC: usize = 0;
    pub const BEGIN_TOTAL: usize = 1;
    pub const PUB_WRITE: usize = 2;
    pub const PUB_SYNC: usize = 3;
    pub const PUB_RENAME: usize = 4;
    pub const PUB_DIRSYNC: usize = 5;
    pub const PUB_TOTAL: usize = 6;
    pub const FIN_SYNC: usize = 7;
    pub const FIN_ROTATE: usize = 8;
    pub const FIN_CLEANUP: usize = 9;
    pub const FIN_TOTAL: usize = 10;
    /// Synchronous path (worker OFF): `Wal::snapshot` end to end.
    pub const OLD_TOTAL: usize = 11;
    /// E9-B6D: breakdown of `create_segment` (all rotations, recovery included).
    pub const SEG_CREATE: usize = 12;
    pub const SEG_SYNC: usize = 13;
    pub const SEG_DIRSYNC: usize = 14;
    pub const SEG_REOPEN: usize = 15;
    /// E9-B6G: safety rotation in `append` (sync of the old segment + `create_segment`).
    pub const HARD_ROTATE: usize = 16;
    const N: usize = 17;
    const NAMES: [&str; N] = [
        "begin_sync", "begin_total", "pub_write", "pub_sync", "pub_rename", "pub_dirsync", "pub_total",
        "fin_sync", "fin_rotate", "fin_cleanup", "fin_total", "old_total",
        "seg_create", "seg_sync", "seg_dirsync", "seg_reopen", "hard_rotate",
    ];
    const BUCKETS: usize = 200;

    struct H {
        b: [AtomicU64; BUCKETS],
        n: AtomicU64,
        sum_ns: AtomicU64,
        max_ns: AtomicU64,
        fail: AtomicU64,
    }
    impl H {
        const fn new() -> Self {
            Self {
                b: [const { AtomicU64::new(0) }; BUCKETS],
                n: AtomicU64::new(0),
                sum_ns: AtomicU64::new(0),
                max_ns: AtomicU64::new(0),
                fail: AtomicU64::new(0),
            }
        }
    }
    static PH: [H; N] = [const { H::new() }; N];

    pub fn on() -> bool {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ON.get_or_init(|| std::env::var_os("SOLID_ENGINE_DISPATCH_TRACE").is_some())
    }

    fn record(i: usize, ns: u64) {
        let h = &PH[i];
        let b = (((ns.max(1) as f64).log2() * 4.0) as usize).min(BUCKETS - 1);
        h.b[b].fetch_add(1, Relaxed);
        h.n.fetch_add(1, Relaxed);
        h.sum_ns.fetch_add(ns, Relaxed);
        h.max_ns.fetch_max(ns, Relaxed);
    }

    /// Duration of a phase, from `Lap::start` or the previous `lap` to the current `lap`.
    pub struct Lap(Option<Instant>);
    impl Lap {
        pub fn start() -> Self {
            Self(on().then(Instant::now))
        }
        pub fn lap(&mut self, i: usize) {
            if let Some(t) = &mut self.0 {
                let now = Instant::now();
                record(i, now.duration_since(*t).as_nanos() as u64);
                *t = now;
            }
        }
    }

    /// Total duration of an operation. A `Span` dropped without `finish` (error exit) counts as a failure.
    pub struct Span(Option<(Instant, usize)>);
    impl Span {
        pub fn start(i: usize) -> Self {
            Self(on().then(|| (Instant::now(), i)))
        }
        pub fn finish(mut self) {
            if let Some((t, i)) = self.0.take() {
                record(i, t.elapsed().as_nanos() as u64);
            }
        }
    }
    impl Drop for Span {
        fn drop(&mut self) {
            if let Some((_, i)) = self.0.take() {
                PH[i].fail.fetch_add(1, Relaxed);
            }
        }
    }

    /// E9-B6B: slow segment rotations (`SOLID_ENGINE_ROTATE_EVENTS_US=<threshold µs>`, disabled otherwise).
    /// A bounded buffer receives (shard, start in wall-clock µs, duration µs); a dedicated thread exports it
    /// to stderr every 2 s (`rot_ev <shard> <start> <duration>`), off the writer path.
    fn rot_threshold_us() -> Option<u64> {
        static T: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
        *T.get_or_init(|| std::env::var("SOLID_ENGINE_ROTATE_EVENTS_US").ok().and_then(|v| v.parse().ok()).filter(|v| *v > 0))
    }
    const ROT_CAP: usize = 262_144;
    static ROT_BUF: std::sync::Mutex<Vec<(u8, u64, u32)>> = std::sync::Mutex::new(Vec::new());
    static ROT_DROPPED: AtomicU64 = AtomicU64::new(0);

    pub fn rot_start() -> Option<Instant> {
        rot_threshold_us().map(|_| Instant::now())
    }

    pub fn rot_end(shard_id: u16, t: Option<Instant>) {
        let (Some(t), Some(th)) = (t, rot_threshold_us()) else { return };
        let dur = t.elapsed().as_micros() as u64;
        if dur < th {
            return;
        }
        let end = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64);
        {
            let mut b = ROT_BUF.lock().unwrap();
            if b.len() >= ROT_CAP {
                ROT_DROPPED.fetch_add(1, Relaxed);
            } else {
                b.push((shard_id as u8, end.saturating_sub(dur), dur.min(u32::MAX as u64) as u32));
            }
        }
        static EXPORTER: std::sync::Once = std::sync::Once::new();
        EXPORTER.call_once(|| {
            let _ = std::thread::Builder::new().name("solid-engine-rotev".into()).spawn(|| loop {
                std::thread::sleep(std::time::Duration::from_secs(2));
                let events = std::mem::take(&mut *ROT_BUF.lock().unwrap());
                let mut out = String::with_capacity(events.len() * 32);
                for (sh, start, dur) in events {
                    out.push_str(&format!("rot_ev {sh} {start} {dur}\n"));
                }
                let dropped = ROT_DROPPED.swap(0, Relaxed);
                if dropped > 0 {
                    out.push_str(&format!("rot_ev_dropped {dropped}\n"));
                }
                if !out.is_empty() {
                    eprint!("{out}");
                }
            });
        });
    }

    /// E9-H2-A: slow synchronizations (`SOLID_ENGINE_SYNC_EVENTS_US=<threshold µs>`, disabled otherwise):
    /// 0 = snapshot `sync_all`, 1 = snapshot `sync_dir`, 2 = WAL `sync_data`. Bounded buffer, export
    /// by a dedicated thread (`sync_ev <type> <shard> <wall-clock start µs> <duration µs>`), off the critical path.
    fn sev_threshold_us() -> Option<u64> {
        static T: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
        *T.get_or_init(|| std::env::var("SOLID_ENGINE_SYNC_EVENTS_US").ok().and_then(|v| v.parse().ok()).filter(|v| *v > 0))
    }
    const SEV_CAP: usize = 524_288;
    static SEV_BUF: std::sync::Mutex<Vec<(u8, u8, u64, u32)>> = std::sync::Mutex::new(Vec::new());
    static SEV_DROPPED: AtomicU64 = AtomicU64::new(0);

    pub fn sev_start() -> Option<Instant> {
        sev_threshold_us().map(|_| Instant::now())
    }

    pub fn sev_end(kind: u8, shard_id: u16, t: Option<Instant>) {
        let (Some(t), Some(th)) = (t, sev_threshold_us()) else { return };
        let dur = t.elapsed().as_micros() as u64;
        if dur < th {
            return;
        }
        let end = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64);
        {
            let mut b = SEV_BUF.lock().unwrap();
            if b.len() >= SEV_CAP {
                SEV_DROPPED.fetch_add(1, Relaxed);
            } else {
                b.push((kind, shard_id as u8, end.saturating_sub(dur), dur.min(u32::MAX as u64) as u32));
            }
        }
        static EXPORTER: std::sync::Once = std::sync::Once::new();
        EXPORTER.call_once(|| {
            let _ = std::thread::Builder::new().name("solid-engine-syncev".into()).spawn(|| loop {
                std::thread::sleep(std::time::Duration::from_secs(2));
                let events = std::mem::take(&mut *SEV_BUF.lock().unwrap());
                let mut out = String::with_capacity(events.len() * 32);
                for (k, sh, start, dur) in events {
                    out.push_str(&format!("sync_ev {k} {sh} {start} {dur}\n"));
                }
                let dropped = SEV_DROPPED.swap(0, Relaxed);
                if dropped > 0 {
                    out.push_str(&format!("sync_ev_dropped {dropped}\n"));
                }
                if !out.is_empty() {
                    eprint!("{out}");
                }
            });
        });
    }

    /// One entry per observed phase: count, cumulative duration (ms), mean, p50/p95/p99, maximum (µs), failures.
    pub fn report() -> String {
        let mut out = format!(
            " wal_rot[snapshot={} hard={} oversize={}]",
            super::WAL_ROTATIONS_SNAPSHOT.load(Relaxed),
            super::WAL_ROTATIONS_HARD.load(Relaxed),
            super::WAL_OVERSIZE_BATCHES.load(Relaxed)
        );
        for (i, h) in PH.iter().enumerate() {
            let n = h.n.load(Relaxed);
            let fail = h.fail.load(Relaxed);
            if n == 0 && fail == 0 {
                continue;
            }
            let counts: Vec<u64> = h.b.iter().map(|c| c.load(Relaxed)).collect();
            let pct = |q: f64| {
                let want = (n as f64 * q).ceil() as u64;
                let mut acc = 0;
                for (j, c) in counts.iter().enumerate() {
                    acc += c;
                    if acc >= want {
                        return 2f64.powf((j as f64 + 1.0) / 4.0) / 1000.0;
                    }
                }
                0.0
            };
            out.push_str(&format!(
                " ph_{}[n={} sum_ms={} mean={:.1} p50={:.1} p95={:.1} p99={:.1} max={:.1} fail={}]",
                NAMES[i],
                n,
                h.sum_ns.load(Relaxed) / 1_000_000,
                h.sum_ns.load(Relaxed) as f64 / n.max(1) as f64 / 1000.0,
                pct(0.5),
                pct(0.95),
                pct(0.99),
                h.max_ns.load(Relaxed) as f64 / 1000.0,
                fail
            ));
        }
        out
    }
}

impl Wal {
    pub fn last_seq(&self) -> u64 {
        self.next_seq - 1
    }

    pub fn records_since_snapshot(&self) -> u64 {
        self.since_snapshot
    }

    pub fn has_unsynced(&self) -> bool {
        self.unsynced
    }

    /// Appends a batch of records in a single write (group commit).
    pub fn append(&mut self, records: &[Record]) -> io::Result<()> {
        injected()?;
        for rec in records {
            if let Record::PushExact { channel, .. } = rec {
                if !self.exact_validator.as_ref().is_some_and(|v| v(*channel)) {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, exact_refused(*channel)));
                }
            }
        }
        let mut timer = AppendTimer::start();
        let mut buf = Vec::new();
        let first_seq = self.next_seq;
        let mut seq = first_seq;
        for rec in records {
            let payload = rec.encode_payload();
            let start = buf.len();
            buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            buf.push(RECORD_VERSION);
            buf.push(rec.record_type());
            buf.extend_from_slice(&self.shard_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
            buf.extend_from_slice(&rec.job_id().to_le_bytes());
            buf.extend_from_slice(&payload);
            let crc = crc32fast::hash(&buf[start..]);
            buf.extend_from_slice(&crc.to_le_bytes());
            seq += 1;
        }
        timer.encoded();
        if self.hard_bytes > 0 && !records.is_empty() {
            self.rotate_if_over_hard(first_seq, buf.len() as u64)?;
        }
        self.next_seq = seq;
        // On an I/O failure, the WAL is considered failed and is no longer used.
        #[cfg(feature = "levelc-fault")]
        {
            let (fs, ls) = (first_seq, seq - 1);
            let hit = levelc::hit(self.shard_id, levelc::Op::Append);
            if let Some((kind, phase)) = hit {
                levelc::record(self.shard_id, levelc::Ev::Fault { op: levelc::Op::Append, kind, phase });
                let written = match phase {
                    levelc::Phase::Before => 0,
                    levelc::Phase::Partial(n) => n.min(buf.len().saturating_sub(1)),
                    levelc::Phase::AfterFull => buf.len(),
                };
                if written > 0 {
                    self.file.write_all(&buf[..written])?;
                }
                levelc::record(self.shard_id, levelc::Ev::AppendRet { first_seq: fs, last_seq: ls, bytes: buf.len(), written, ok: false });
                return Err(levelc::error(kind));
            }
            let r = self.file.write_all(&buf);
            levelc::record(self.shard_id, levelc::Ev::AppendRet { first_seq: fs, last_seq: ls, bytes: buf.len(), written: if r.is_ok() { buf.len() } else { 0 }, ok: r.is_ok() });
            r?;
        }
        #[cfg(not(feature = "levelc-fault"))]
        self.file.write_all(&buf)?;
        timer.finish(self.shard_id);
        self.segment_bytes += buf.len() as u64;
        self.since_snapshot += records.len() as u64;
        self.unsynced = true;
        Ok(())
    }

    fn rotation_due(&self) -> bool {
        self.rotate_bytes == 0 || self.segment_bytes >= self.rotate_bytes
    }

    /// Experimental rotation configuration (tests; production reads the environment at recovery).
    pub fn set_rotation(&mut self, rotate_bytes: u64, hard_bytes: u64) {
        self.rotate_bytes = rotate_bytes;
        self.hard_bytes = if rotate_bytes == 0 { 0 } else { hard_bytes.max(rotate_bytes) };
    }

    /// Tests: number of snapshot generations kept (1 or 2).
    pub fn set_retain_generations(&mut self, n: u8) {
        assert!(n == 1 || n == 2);
        self.retain_generations = n;
    }

    /// Rotation counters of this instance. `append`, `snapshot_finish` and segment creation run
    /// on the same thread (writer): the difference of `append` before/after a call is attributable to that call.
    pub fn rotations(&self) -> WalRotations {
        self.rotations
    }

    /// C1b-A: enables segment event recording (disabled by default, no effect on the WAL).
    pub fn enable_segment_events(&mut self) {
        self.track_events = true;
    }

    /// Segment events recorded since the last call (successful creations and unlinks, in order).
    pub fn drain_segment_events(&mut self) -> Vec<SegEvent> {
        std::mem::take(&mut self.events)
    }

    /// Incarnation of this instance (binds proofs and tokens; process-wide counter, never persisted).
    pub fn gen(&self) -> u64 {
        self.gen
    }

    /// `first_seq` of the active segment.
    pub fn active_segment_first_seq(&self) -> u64 {
        self.segment_first_seq
    }

    /// Current proof: all unlinks with stamp <= `stamp` precede the start of a successful `sync_dir`.
    pub fn sync_proof(&self) -> SyncProof {
        SyncProof::new(self.gen, self.shard_id, self.clock.synced())
    }

    /// C1b-B: explicit `sync_dir` on the segments directory, only if unlinks remain that are not covered by
    /// a proof (`published > synced`). Capture BEFORE, publication of the captured stamp AFTER success. `Ok(false)`: no I/O.
    pub fn sync_dir_barrier(&self) -> io::Result<bool> {
        if self.clock.published() <= self.clock.synced() {
            return Ok(false);
        }
        #[cfg(feature = "snapshot-fault-injection")]
        if EXPLICIT_BARRIER_FAIL
            .fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(io::Error::other("injected explicit barrier failure"));
        }
        #[cfg(feature = "snapshot-fault-injection")]
        hold_barrier(1);
        sync_dir_stamped(&self.dir, &self.clock)?;
        #[cfg(feature = "snapshot-fault-injection")]
        hold_barrier(2);
        Ok(true)
    }

    /// WAL segments present (length, physical identity), to initialize the registry after recovery.
    pub fn segment_facts(&self) -> io::Result<Vec<SegmentFact>> {
        let mut out = Vec::new();
        for (first_seq, path) in list(&self.dir, "wal-", ".log")? {
            let m = fs::metadata(&path)?;
            out.push(SegmentFact { first_seq, len: m.len(), ident: ident_of(&m) });
        }
        Ok(out)
    }

    fn note_created(&mut self, first_seq: u64) {
        if self.track_events {
            let ident = fs::metadata(self.dir.join(segment_name(first_seq))).ok().as_ref().and_then(ident_of);
            self.events.push(SegEvent::Created { first_seq, ident });
        }
    }

    /// Unlink of a WAL segment. The stamp is assigned and published only AFTER the unlink succeeds, by this sole
    /// owner of `&mut Wal`: the numeric order of stamps is the effective order of removals.
    fn remove_segment(&mut self, first_seq: u64, path: &Path) -> io::Result<()> {
        let md = if self.track_events { fs::metadata(path).ok() } else { None };
        remove_file_inj(path)?;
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

    /// Bytes of the active segment (header included).
    pub fn active_segment_bytes(&self) -> u64 {
        self.segment_bytes
    }

    /// Old segment synchronized, then new segment created and activated at `first_seq`. `self.file`,
    /// `segment_first_seq` and `segment_bytes` change only after `create_segment` fully succeeds.
    fn rotate_segment(&mut self, first_seq: u64) -> io::Result<()> {
        self.sync()?;
        trace_op("sync_prev");
        self.file = create_segment(&self.dir, first_seq, Some(&self.clock))?;
        self.segment_first_seq = first_seq;
        self.segment_bytes = SEGMENT_MAGIC.len() as u64;
        self.rotations.append += 1;
        self.note_created(first_seq);
        Ok(())
    }

    /// Safety rotation: before assigning the batch's sequences, if appending it would exceed the cap.
    /// A batch larger than the cap is written alone in an empty segment (exception bounded to one batch).
    fn rotate_if_over_hard(&mut self, first_seq: u64, batch_len: u64) -> io::Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let magic = SEGMENT_MAGIC.len() as u64;
        if self.segment_bytes + batch_len <= self.hard_bytes {
            return Ok(());
        }
        if self.segment_bytes > magic {
            let span = phase_trace::Span::start(phase_trace::HARD_ROTATE);
            self.rotate_segment(first_seq)?;
            span.finish();
            WAL_ROTATIONS_HARD.fetch_add(1, Relaxed);
        }
        if magic + batch_len > self.hard_bytes {
            WAL_OVERSIZE_BATCHES.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    /// Removal of segments entirely covered by the (durable) snapshot `seq` and of old snapshots.
    /// Segment i is removed iff `first(i+1) <= seq+1`: never the active segment, never a record `> seq`.
    fn remove_covered(&mut self, seq: u64) -> io::Result<()> {
        if self.retain_generations >= 2 && diag_mode() == 0 {
            return self.remove_covered_two_generations(seq);
        }
        let segments = list(&self.dir, "wal-", ".log")?;
        if diag_mode() == 0 {
            for pair in segments.windows(2) {
                if pair[1].0 <= seq + 1 {
                    self.remove_segment(pair[0].0, &pair[0].1)?;
                }
            }
        } else {
            // Diagnostic: WAL segments are never removed; the volume is bounded (controlled shard stop).
            #[cfg(feature = "diag-publish")]
            {
                let total: u64 = segments.iter().filter_map(|(_, p)| fs::metadata(p).ok()).map(|m| m.len()).sum();
                if total > diagpub::wal_cap_bytes() {
                    return Err(io::Error::other(format!("diagnostic : plafond WAL dépassé ({total} octets)")));
                }
            }
        }
        for (s, path) in list(&self.dir, "snap-", ".snap")? {
            if s < seq {
                remove_file_inj(&path)?;
            }
        }
        Ok(())
    }

    /// C1: keeps snapshot `seq` (confirmed durable) and the previous generation `prev`. Snapshots with
    /// seq > `seq` (published but unconfirmed) are never touched. A successful `sync_dir` for `seq` also makes
    /// every earlier directory entry durable, so `prev` is durable. Order: old snapshots, then
    /// segments covered by `prev`; at each step the chain from `prev` (and the one from `seq`) stays complete.
    fn remove_covered_two_generations(&mut self, seq: u64) -> io::Result<()> {
        let snaps = list(&self.dir, "snap-", ".snap")?;
        let prev = snaps.iter().map(|(s, _)| *s).filter(|s| *s < seq).max();
        let boundary = prev.unwrap_or(seq);
        for (s, path) in &snaps {
            if *s < boundary {
                remove_file_inj(path)?;
            }
        }
        let segments = list(&self.dir, "wal-", ".log")?;
        for pair in segments.windows(2) {
            if pair[1].0 <= boundary + 1 {
                self.remove_segment(pair[0].0, &pair[0].1)?;
            }
        }
        Ok(())
    }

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
        let segments = list(&self.dir, "wal-", ".log")?;
        let mut doomed = Vec::new();
        for i in 0..segments.len().saturating_sub(1) {
            let data = fs::read(&segments[i].1)?;
            if classify_segment(&segments, i, Some(&data), seq, self.shard_id, max_payload) != SegClass::Skippable {
                break;
            }
            doomed.push(i);
        }
        if doomed.is_empty() {
            return Ok(());
        }
        sync_dir(&self.dir)?;
        for i in doomed {
            self.remove_segment(segments[i].0, &segments[i].1)?;
        }
        sync_dir_stamped(&self.dir, &self.clock)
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

    /// Sequence of the last snapshot whose publication was confirmed (`snapshot_finish`).
    pub fn durable_snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    pub fn sync(&mut self) -> io::Result<()> {
        hold_sync(self.shard_id);
        injected()?;
        #[cfg(feature = "levelc-fault")]
        let upto = self.next_seq - 1;
        #[cfg(feature = "levelc-fault")]
        if self.unsynced {
            let hit = levelc::hit(self.shard_id, levelc::Op::Sync);
            levelc::record(self.shard_id, levelc::Ev::SyncCall { upto });
            if let Some((kind, phase)) = hit {
                levelc::record(self.shard_id, levelc::Ev::Fault { op: levelc::Op::Sync, kind, phase });
                if phase == levelc::Phase::AfterFull {
                    let _ = self.file.sync_data();
                }
                levelc::record(self.shard_id, levelc::Ev::SyncRet { upto, performed: phase == levelc::Phase::AfterFull, ok: false });
                return Err(levelc::error(kind));
            }
            let r = self.file.sync_data();
            levelc::record(self.shard_id, levelc::Ev::SyncRet { upto, performed: true, ok: r.is_ok() });
            r?;
            self.unsynced = false;
            return Ok(());
        }
        if self.unsynced {
            let sev = phase_trace::sev_start();
            self.file.sync_data()?;
            phase_trace::sev_end(2, self.shard_id, sev);
            self.unsynced = false;
        }
        Ok(())
    }

    /// Start of a snapshot published by a worker: syncs the WAL up to the boundary, then fixes it.
    /// `None` if the current state is already covered by the last snapshot. Only one snapshot at a time per WAL.
    /// `upto` is the last seq written at the moment the snapshot state was received by the writer: a state
    /// encoded earlier never covers the records appended since (case of a snapshot held pending).
    pub fn snapshot_begin(&mut self, upto: u64) -> io::Result<Option<SnapshotJob>> {
        let span = phase_trace::Span::start(phase_trace::BEGIN_TOTAL);
        let mut lap = phase_trace::Lap::start();
        self.sync()?;
        lap.lap(phase_trace::BEGIN_SYNC);
        let seq = upto.min(self.last_seq());
        if seq <= self.snapshot_seq {
            span.finish();
            return Ok(None);
        }
        span.finish();
        Ok(Some(SnapshotJob { dir: self.dir.clone(), shard_id: self.shard_id, seq, clock: self.clock.clone() }))
    }

    /// End of a snapshot whose `publish` succeeded: rotation of the active segment, then removal of the
    /// fully covered segments. Records written after the boundary stay in their segment until
    /// the next snapshot covers them.
    pub fn snapshot_finish(&mut self, seq: u64) -> io::Result<()> {
        // Rotation threshold (E9-B6G): without a threshold, rotate on every finalized snapshot (historical behavior).
        let span = phase_trace::Span::start(phase_trace::FIN_TOTAL);
        let mut lap = phase_trace::Lap::start();
        boundary(5)?;
        let new_first = self.next_seq;
        if new_first != self.segment_first_seq && self.rotation_due() {
            // Records written after the boundary are synchronized before abandoning the segment.
            self.sync()?;
            lap.lap(phase_trace::FIN_SYNC);
            let rot = phase_trace::rot_start();
            self.file = create_segment(&self.dir, new_first, Some(&self.clock))?;
            self.segment_first_seq = new_first;
            self.segment_bytes = SEGMENT_MAGIC.len() as u64;
            WAL_ROTATIONS_SNAPSHOT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.rotations.snapshot += 1;
            self.note_created(new_first);
            lap.lap(phase_trace::FIN_ROTATE);
            phase_trace::rot_end(self.shard_id, rot);
        }
        boundary(6)?;
        self.remove_covered(seq)?;
        lap.lap(phase_trace::FIN_CLEANUP);
        self.snapshot_seq = seq;
        self.since_snapshot = self.last_seq().saturating_sub(seq);
        span.finish();
        Ok(())
    }

    /// Writes a snapshot of the current state (all records already appended are included),
    /// opens a new segment, then removes the history that has become useless.
    pub fn snapshot(&mut self, state: &[u8]) -> io::Result<()> {
        if diag_mode() != 0 {
            return Err(io::Error::other("diagnostic : le snapshot synchrone n'est pas pris en charge (worker requis)"));
        }
        let delay = snapshot_delay_ms();
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
        let span = phase_trace::Span::start(phase_trace::OLD_TOTAL);
        let mut lap = phase_trace::Lap::start();
        let mut timer = SnapTimer::start();
        self.sync()?;
        timer.lap(0);
        lap.lap(phase_trace::BEGIN_SYNC);
        let seq = self.last_seq();
        if seq == self.snapshot_seq {
            span.finish();
            return Ok(());
        }
        let mut head = Vec::with_capacity(32);
        head.extend_from_slice(SNAPSHOT_MAGIC);
        head.extend_from_slice(&self.shard_id.to_le_bytes());
        head.extend_from_slice(&seq.to_le_bytes());
        head.extend_from_slice(&(state.len() as u64).to_le_bytes());
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&head);
        hasher.update(state);
        let crc = hasher.finalize();

        let tmp = self.dir.join(format!("{}.tmp", snapshot_name(seq)));
        let mut f = File::create(&tmp)?;
        // Same byte-for-byte content as the former single buffer, without copying `state`.
        f.write_all(&head)?;
        f.write_all(state)?;
        f.write_all(&crc.to_le_bytes())?;
        timer.lap(1);
        lap.lap(phase_trace::PUB_WRITE);
        boundary(2)?;
        f.sync_all()?;
        timer.lap(2);
        lap.lap(phase_trace::PUB_SYNC);
        fs::rename(&tmp, self.dir.join(snapshot_name(seq)))?;
        timer.lap(3);
        lap.lap(phase_trace::PUB_RENAME);
        boundary(9)?;
        sync_dir_stamped(&self.dir, &self.clock)?;
        timer.lap(4);
        lap.lap(phase_trace::PUB_DIRSYNC);

        let new_first = seq + 1;
        if new_first != self.segment_first_seq && self.rotation_due() {
            self.file = create_segment(&self.dir, new_first, Some(&self.clock))?;
            self.segment_first_seq = new_first;
            self.segment_bytes = SEGMENT_MAGIC.len() as u64;
            WAL_ROTATIONS_SNAPSHOT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.rotations.snapshot += 1;
            self.note_created(new_first);
        }
        timer.lap(5);
        lap.lap(phase_trace::FIN_ROTATE);
        boundary(10)?; // snapshot durable and segment rotated; no segment removed yet (SIGKILL tests, synchronous path)
        self.remove_covered(seq)?;
        timer.lap(6);
        lap.lap(phase_trace::FIN_CLEANUP);
        timer.finish(self.shard_id);
        self.snapshot_seq = seq;
        self.since_snapshot = 0;
        span.finish();
        Ok(())
    }
}

/// AN-C-WAL-02: the final name is published only once the header is complete and synchronized.
/// Sequence: exclusive creation of the temporary file, header, `sync_all`, `hard_link` to the final name (never
/// overwriting: `EEXIST`), removal of the temporary file, `sync_dir`. No fallback to `rename`. After an error, any
/// file whose state is indeterminate is kept; only an `EEXIST` from `link` (no effect) removes the temporary file
/// created by this call.
fn create_segment(dir: &Path, first_seq: u64, clock: Option<&DirSyncClock>) -> io::Result<File> {
    let mut lap = phase_trace::Lap::start();
    let path = dir.join(segment_name(first_seq));
    let tmp = dir.join(segment_init_name(first_seq));
    rot_boundary(5)?;
    let mut f = match OpenOptions::new().create_new(true).write(true).open(&tmp) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            reclaim_init_temp(&tmp, &path)?;
            OpenOptions::new().create_new(true).write(true).open(&tmp)?
        }
        Err(e) => return Err(e),
    };
    trace_op("create_tmp");
    rot_boundary(6)?;
    f.write_all(SEGMENT_MAGIC)?;
    trace_op("write_header");
    lap.lap(phase_trace::SEG_CREATE);
    rot_boundary(7)?;
    f.sync_all()?;
    trace_op("sync_file");
    lap.lap(phase_trace::SEG_SYNC);
    rot_boundary(11)?;
    if let Err(e) = fs::hard_link(&tmp, &path) {
        if e.kind() == io::ErrorKind::AlreadyExists && same_regular_file(&f, &tmp) {
            let _ = fs::remove_file(&tmp);
        }
        return Err(e);
    }
    trace_op("link");
    rot_boundary(12)?;
    fs::remove_file(&tmp)?;
    trace_op("unlink");
    rot_boundary(8)?;
    match clock {
        Some(c) => sync_dir_stamped(dir, c)?,
        None => sync_dir(dir)?,
    }
    trace_op("sync_dir");
    rot_boundary(13)?;
    lap.lap(phase_trace::SEG_DIRSYNC);
    drop(f);
    let f = OpenOptions::new().append(true).open(path)?;
    lap.lap(phase_trace::SEG_REOPEN);
    trace_op("ok");
    Ok(f)
}

/// True if `tmp` is, by device and inode, the file this call just created (and only that one).
fn same_regular_file(f: &File, tmp: &Path) -> bool {
    let (Ok(a), Ok(b)) = (f.metadata(), fs::symlink_metadata(tmp)) else { return false };
    b.file_type().is_file() && ident_of(&a).is_some() && ident_of(&a) == ident_of(&b) && nlink_of(&b) == 1
}

#[cfg(unix)]
fn nlink_of(m: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    m.nlink()
}
#[cfg(not(unix))]
fn nlink_of(_: &fs::Metadata) -> u64 {
    1
}

/// An initialization temporary file with the same `first_seq` may be removed only if ALL conditions are proven:
/// name reserved to the protocol (`.log.init`) and derived from the expected generation; regular file (no
/// symlink); no other hard link (no twin of a published segment); no definitive segment of the same name;
/// content = exact prefix of the header (the protocol writes only the header before publication: no business data
/// possible). The sole owner is guaranteed by the data-directory lock and a single `Wal` per shard.
/// Otherwise: keep it and refuse (`AlreadyExists`).
fn reclaim_init_temp(tmp: &Path, fin: &Path) -> io::Result<()> {
    let refuse = |why: &str| io::Error::new(io::ErrorKind::AlreadyExists, format!("residual segment init file {} kept: {why}", tmp.display()));
    let md = fs::symlink_metadata(tmp)?;
    if !md.file_type().is_file() {
        return Err(refuse("not a regular file"));
    }
    if nlink_of(&md) != 1 {
        return Err(refuse("other hard links exist (published twin or foreign alias)"));
    }
    match fs::symlink_metadata(fin) {
        Ok(_) => return Err(refuse("a definitive segment of the same name exists")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if md.len() > SEGMENT_MAGIC.len() as u64 {
        return Err(refuse("longer than the segment header"));
    }
    if !SEGMENT_MAGIC.starts_with(&fs::read(tmp)?) {
        return Err(refuse("content is not an exact prefix of the segment header"));
    }
    fs::remove_file(tmp)
}

struct ParsedSegment {
    records: Vec<(u64, Record)>,
    valid_len: usize,
    torn: bool,
}

fn parse_segment(
    data: &[u8],
    shard_id: u16,
    _is_last: bool,
    max_payload: usize,
    name: &str,
) -> Result<ParsedSegment, StorageError> {
    if data.len() < SEGMENT_MAGIC.len() {
        // Q-C10: a segment created then interrupted and a segment used then truncated are indistinguishable; conservative refusal.
        return corrupt(format!("{name}: truncated segment header ({} bytes), repair not proven safe", data.len()));
    }
    if &data[..8] != SEGMENT_MAGIC {
        return corrupt(format!("{name}: bad segment header"));
    }
    let mut off = SEGMENT_MAGIC.len();
    let mut records = Vec::new();
    while off < data.len() {
        let rest = &data[off..];
        if rest.len() < RECORD_HEADER_LEN {
            return corrupt(format!("{name}: incomplete record header at offset {off} ({} bytes), repair not proven safe", rest.len()));
        }
        let len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
        if len > max_payload {
            return corrupt(format!("{name}: implausible record length {len} at offset {off}"));
        }
        let total = RECORD_HEADER_LEN + len + CRC_LEN;
        if rest.len() < total {
            return corrupt(format!("{name}: incomplete record at offset {off} (need {total}, have {}), repair not proven safe", rest.len()));
        }
        let crc = u32::from_le_bytes(rest[total - CRC_LEN..total].try_into().unwrap());
        if crc32fast::hash(&rest[..total - CRC_LEN]) != crc {
            return corrupt(format!("{name}: checksum mismatch at offset {off}"));
        }
        let (version, rtype) = (rest[4], rest[5]);
        let shard = u16::from_le_bytes(rest[6..8].try_into().unwrap());
        let seq = u64::from_le_bytes(rest[8..16].try_into().unwrap());
        let job_id = u128::from_le_bytes(rest[16..32].try_into().unwrap());
        if version != RECORD_VERSION {
            return corrupt(format!("{name}: unsupported record version {version}"));
        }
        if shard != shard_id {
            return corrupt(format!("{name}: record for shard {shard} found in shard {shard_id}"));
        }
        let rec = Record::decode(rtype, job_id, &rest[RECORD_HEADER_LEN..RECORD_HEADER_LEN + len])
            .map_err(|e| StorageError::Corrupt(format!("{name}: {e}")))?;
        records.push((seq, rec));
        off += total;
    }
    Ok(ParsedSegment { records, valid_len: off, torn: false })
}

fn read_snapshot(path: &Path, shard_id: u16) -> Result<(u64, Vec<u8>), StorageError> {
    let data = fs::read(path)?;
    let name = path.display();
    if data.len() < 8 + 2 + 8 + 8 + CRC_LEN || &data[..8] != SNAPSHOT_MAGIC {
        return corrupt(format!("{name}: bad snapshot header"));
    }
    let (body, crc) = data.split_at(data.len() - CRC_LEN);
    if crc32fast::hash(body) != u32::from_le_bytes(crc.try_into().unwrap()) {
        return corrupt(format!("{name}: snapshot checksum mismatch"));
    }
    if u16::from_le_bytes(body[8..10].try_into().unwrap()) != shard_id {
        return corrupt(format!("{name}: snapshot belongs to another shard"));
    }
    let seq = u64::from_le_bytes(body[10..18].try_into().unwrap());
    let len = u64::from_le_bytes(body[18..26].try_into().unwrap()) as usize;
    if body.len() != 26 + len {
        return corrupt(format!("{name}: snapshot length mismatch"));
    }
    Ok((seq, body[26..].to_vec()))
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
pub fn recover_shard(dir: &Path, shard_id: u16, cfg: Arc<Config>) -> Result<(Shard, Wal), StorageError> {
    recover_shard_at(dir, shard_id, cfg, solid_engine_core::now_ms())
}

/// Like `recover_shard`, with the recovery end instant (ms UTC) supplied by the caller:
/// it drives the invalidation of reservations and the purge of terminal jobs. Tests use it
/// with a virtual clock; production goes through `recover_shard` and the wall clock.
pub fn recover_shard_at(dir: &Path, shard_id: u16, cfg: Arc<Config>, now: u64) -> Result<(Shard, Wal), StorageError> {
    // Fallback to the previous generation after a decode failure: reserved to C1 retention (2 generations).
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_with(dir, shard_id, cfg, now, two_generations, two_generations && !test_skip_disabled())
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

/// Class of a WAL segment for the selected snapshot generation (S4-B3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SegClass {
    /// Upper bound proven `<= snapshot_seq`: no record needed; not read.
    Skippable,
    /// May contain records `> snapshot_seq`: strict validation.
    Required,
    /// Bound not proven (inconsistent name or structure): strict validation.
    Unknown,
}

/// Structural walk of a segment (lengths and sequences, no CRC or decoding): `(first, last)` seq.
/// `None` at the slightest doubt: magic, shard, length out of bounds, non-consecutive sequences, truncated record, empty segment.
fn walk_segment_bounds(data: &[u8], shard_id: u16, max_payload: usize) -> Option<(u64, u64)> {
    if data.len() < SEGMENT_MAGIC.len() || &data[..SEGMENT_MAGIC.len()] != SEGMENT_MAGIC {
        return None;
    }
    let (mut off, mut first, mut prev) = (SEGMENT_MAGIC.len(), None::<u64>, 0u64);
    while off < data.len() {
        let hdr = data.get(off..off.checked_add(RECORD_HEADER_LEN)?)?;
        let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        if len > max_payload || u16::from_le_bytes(hdr[6..8].try_into().unwrap()) != shard_id {
            return None;
        }
        let seq = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        match first {
            None => first = Some(seq),
            Some(_) if prev.checked_add(1) != Some(seq) => return None,
            _ => {}
        }
        prev = seq;
        off = off.checked_add(RECORD_HEADER_LEN + len + CRC_LEN)?;
        if off > data.len() {
            return None;
        }
    }
    first.map(|f| (f, prev))
}

/// Seq of a segment's first record, read from its header alone.
fn segment_first_record_seq(path: &Path, shard_id: u16) -> Option<u64> {
    use std::io::Read;
    let mut buf = [0u8; 8 + RECORD_HEADER_LEN];
    File::open(path).ok()?.read_exact(&mut buf).ok()?;
    if &buf[..8] != SEGMENT_MAGIC || u16::from_le_bytes(buf[14..16].try_into().unwrap()) != shard_id {
        return None;
    }
    Some(u64::from_le_bytes(buf[16..24].try_into().unwrap()))
}

/// A segment is `Skippable` only if its upper bound (`first(successor) - 1`) is demonstrated by the rotation AND by
/// the content: first record of the segment and of the successor match their names, structural walk exactly
/// `first ..= first(successor) - 1`. The last segment is never ignored. Any uncertainty: `Unknown`.
fn classify_segment(segments: &[(u64, PathBuf)], i: usize, data: Option<&[u8]>, snapshot_seq: u64, shard_id: u16, max_payload: usize) -> SegClass {
    let Some((succ_first, succ_path)) = segments.get(i + 1) else { return SegClass::Required };
    let Some(bound) = succ_first.checked_sub(1) else { return SegClass::Unknown };
    if bound > snapshot_seq {
        return SegClass::Required;
    }
    let first = segments[i].0;
    let proven = data.and_then(|d| walk_segment_bounds(d, shard_id, max_payload)) == Some((first, bound))
        && segment_first_record_seq(&segments[i].1, shard_id) == Some(first)
        && segment_first_record_seq(succ_path, shard_id) == Some(*succ_first);
    if proven {
        SegClass::Skippable
    } else {
        SegClass::Unknown
    }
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
    recover_shard_impl(dir, shard_id, cfg, RecoverOpts { now, decode_fallback, skip_unneeded, authority: None, exact_validator: None })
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
    recover_shard_impl(dir, shard_id, cfg, RecoverOpts { now, decode_fallback: two_generations, skip_unneeded: two_generations && !test_skip_disabled(), authority: None, exact_validator: Some(validator) })
}

/// Like `recover_shard_durable`, with an Exact references validator.
pub fn recover_shard_durable_exact(
    auth: &solid_engine_core::incarnation::DirAuthority,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    validator: ExactValidator,
) -> Result<(Shard, Wal), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_impl(dir, shard_id, cfg, RecoverOpts { now: solid_engine_core::now_ms(), decode_fallback: two_generations, skip_unneeded: two_generations && !test_skip_disabled(), authority: Some(auth), exact_validator: Some(validator) })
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
    recover_shard_impl(dir, shard_id, cfg, RecoverOpts { now: solid_engine_core::now_ms(), decode_fallback: two_generations, skip_unneeded: two_generations && !test_skip_disabled(), authority: Some(auth), exact_validator: None })
}

struct RecoverOpts<'a> {
    now: u64,
    decode_fallback: bool,
    skip_unneeded: bool,
    authority: Option<&'a solid_engine_core::incarnation::DirAuthority>,
    exact_validator: Option<ExactValidator>,
}

fn recover_shard_impl(dir: &Path, shard_id: u16, cfg: Arc<Config>, opts: RecoverOpts<'_>) -> Result<(Shard, Wal), StorageError> {
    let RecoverOpts { now, decode_fallback, skip_unneeded, authority, exact_validator } = opts;
    fs::create_dir_all(dir)?;
    // Structural bound of a record, independent of the current configuration: payload compatibility with
    // `max_payload_bytes` is judged on the final recovered state (below), not per record (D862/D863).
    let max_payload = solid_engine_core::config::MAX_CLAIM_RESPONSE_MAX_BYTES + 4096;
    let configured_max = cfg.limits.max_payload_bytes;

    let mut chosen: Option<(u64, Shard)> = None;
    let mut snapshot_errors = Vec::new();
    for (_, path) in list(dir, "snap-", ".snap")?.into_iter().rev() {
        match read_snapshot(&path, shard_id) {
            // Each attempt starts from a blank state: `from_snapshot` builds a new shard.
            Ok((seq, data)) => match Shard::from_snapshot(shard_id, cfg.clone(), &data) {
                Ok(sh) => {
                    chosen = Some((seq, sh));
                    break;
                }
                Err(e) if decode_fallback => snapshot_errors.push(format!("{}: snapshot state: {e}", path.display())),
                Err(e) => return Err(StorageError::Corrupt(format!("snapshot state: {e}"))),
            },
            Err(StorageError::Corrupt(m)) => snapshot_errors.push(m),
            Err(e) => return Err(e),
        }
    }
    let snapshot_seq = chosen.as_ref().map_or(0, |s| s.0);
    let skipped = if snapshot_errors.is_empty() { String::new() } else { format!(" [snapshots écartés: {}]", snapshot_errors.join("; ")) };
    let mut shard = match chosen {
        Some((_, sh)) => sh,
        None => Shard::new(shard_id, cfg.clone()),
    };
    // G3-b2-R1: binds the shard to the directory and to the authority of THIS recovery before any replay.
    if let Some(auth) = authority {
        incarnation::bind_recovery(auth, dir, &mut shard).map_err(|e| match e {
            incarnation::EstablishError::Io(e) => StorageError::Io(e),
            incarnation::EstablishError::Corrupt(m) => StorageError::Corrupt(m),
        })?;
    }
    // Exact references of the snapshot (active jobs and terminal traces): each must be published in CHANNELS.
    for c in shard.exact_channels() {
        if !exact_validator.as_ref().is_some_and(|v| v(c)) {
            return corrupt(format!("snapshot: {}", exact_refused(c)));
        }
    }

    let segments = list(dir, "wal-", ".log")?;
    let mut expected = snapshot_seq + 1;
    let mut last_valid: Option<(PathBuf, usize, u64, bool)> = None;
    // Recovery counters (off the ACK path): classes, bytes walked, classification time.
    let (mut n_skip, mut n_req, mut n_unk, mut walk_bytes, mut classify_ns) = (0u32, 0u32, 0u32, 0u64, 0u128);
    let t_replay = Instant::now();
    for (i, (first, path)) in segments.iter().enumerate() {
        let is_last = i + 1 == segments.len();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let data = fs::read(path)?;
        if skip_unneeded {
            let t = Instant::now();
            let class = classify_segment(&segments, i, Some(&data), snapshot_seq, shard_id, max_payload);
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
        let parsed = parse_segment(&data, shard_id, is_last, max_payload, &name)?;
        for (seq, rec) in &parsed.records {
            if *seq < expected {
                continue; // already included in the snapshot
            }
            if *seq != expected {
                return corrupt(format!("{name}: sequence gap (expected {expected}, found {seq}){skipped}"));
            }
            if let Record::PushExact { channel, .. } = rec {
                if !exact_validator.as_ref().is_some_and(|v| v(*channel)) {
                    return corrupt(format!("{name}: sequence {seq}: {}", exact_refused(*channel)));
                }
            }
            // Necessary inconsistency: open refused, WAL and snapshot intact (no destructive repair).
            if let Err(e) = shard.apply(rec) {
                return corrupt(format!("{name}: replay refused at sequence {seq}: {e}{skipped}"));
            }
            expected += 1;
        }
        if is_last {
            last_valid = Some((path.clone(), parsed.valid_len, *first, parsed.torn));
        }
    }
    #[cfg(feature = "snapshot-fault-injection")]
    eprintln!(
        "wal_recovery shard={shard_id} skip={} segments={} skippable={n_skip} required={n_req} unknown={n_unk} walk_bytes={walk_bytes} classify_us={} replay_us={} snapshot_seq={snapshot_seq}",
        skip_unneeded as u8,
        segments.len(),
        classify_ns / 1000,
        t_replay.elapsed().as_micros()
    );
    #[cfg(not(feature = "snapshot-fault-injection"))]
    let _ = (n_skip, n_req, n_unk, walk_bytes, classify_ns, t_replay);
    // A corrupted snapshot is tolerated only if the remaining WAL covers the whole necessary history.
    match segments.first() {
        Some((first, _)) if *first > snapshot_seq + 1 => {
            return corrupt(format!("WAL starts at sequence {first} but recovery needs {}{skipped}", snapshot_seq + 1))
        }
        None if !snapshot_errors.is_empty() => {
            return corrupt(format!("no valid snapshot: {}", snapshot_errors.join("; ")))
        }
        _ => {}
    }

    // D862: refusal before any recovery write and before any business admission. No data is modified.
    if let Some((job_id, size)) = shard.largest_job_payload() {
        if size > configured_max {
            return Err(StorageError::ConfigIncompatible(format!(
                "shard {shard_id}: job {job_id} retains a payload of {size} bytes > limits.max_payload_bytes = {configured_max} (recovered from snapshot seq {snapshot_seq} + WAL up to seq {}); restore a compatible configuration (>= {size})",
                expected - 1
            )));
        }
    }

    // AD-5 / E.3: the state is read and validated; the incarnation is durably established before any recovery
    // write (cleanup of .tmp files, tail repair, WAL opening, invalidation of reservations).
    if let Some(auth) = authority {
        let (grant, origin) = incarnation::establish(auth, dir, &shard).map_err(|e| match e {
            incarnation::EstablishError::Io(e) => StorageError::Io(e),
            incarnation::EstablishError::Corrupt(m) => StorageError::Corrupt(m),
        })?;
        // Durable proof published (file synced): the authority could only be built inside `establish` (core crate).
        let inc = grant.incarnation();
        shard
            .establish_incarnation(grant)
            .map_err(|e| StorageError::Corrupt(format!("shard {shard_id}: incarnation non établie ({e:?})")))?;
        eprintln!("shard {shard_id}: incarnation {inc} établie durablement ({origin:?})");
    } else {
        shard.mark_recovered_only();
    }
    // `.tmp` files are interrupted snapshots: they were never visible.
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "tmp") {
            fs::remove_file(path)?;
        }
    }

    let (file, segment_first_seq, segment_bytes) = match last_valid {
        Some((path, valid_len, first, torn)) => {
            if torn {
                let f = OpenOptions::new().write(true).open(&path)?;
                if valid_len < SEGMENT_MAGIC.len() {
                    f.set_len(0)?;
                    (&f).write_all(SEGMENT_MAGIC)?;
                } else {
                    f.set_len(valid_len as u64)?;
                }
                f.sync_all()?;
            }
            let bytes = valid_len.max(SEGMENT_MAGIC.len()) as u64;
            (OpenOptions::new().append(true).open(path)?, first, bytes)
        }
        None => (create_segment(dir, expected, None)?, expected, SEGMENT_MAGIC.len() as u64),
    };
    let (rotate_bytes, hard_bytes) = rotation_from_env();
    let retain_generations = retain_generations_from_env()?;
    let mut wal = Wal {
        exact_validator,
        dir: dir.to_path_buf(),
        shard_id,
        file,
        segment_first_seq,
        next_seq: expected,
        snapshot_seq,
        since_snapshot: expected - 1 - snapshot_seq,
        unsynced: false,
        segment_bytes,
        rotate_bytes,
        hard_bytes,
        retain_generations,
        rotations: WalRotations::default(),
        gen: WAL_GEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        clock: Arc::new(DirSyncClock::new()),
        unlinks_done: 0,
        track_events: false,
        events: Vec::new(),
    };

    // Durable invalidation of the previous incarnation's reservations before any assignment.
    shard.set_logging(true);
    shard.finish_recovery(now);
    let records = shard.take_log();
    wal.append(&records)?;
    wal.sync()?;
    // Cleanup is optional: a failure leaves the segments in place (replayed at the next startup).
    if snapshot_errors.is_empty() {
        if let Err(e) = wal.finish_covered_cleanup(max_payload) {
            eprintln!("wal shard {shard_id}: nettoyage des segments couverts reporté : {e}");
        }
    }
    Ok((shard, wal))
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_wal02;
#[cfg(test)]
mod tests_wd6;
