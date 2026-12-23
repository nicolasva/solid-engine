//! Fault injection for validation, never in production. Without the features, every hook below is an inlined
//! no-op and no environment variable is read.
//!
//! - `io-fault-injection`: failing WAL writes and fsyncs, held fsyncs (witnesses);
//! - `fs-fault-injection`: segment-creation boundaries, removal failures, directory-sync failures;
//! - `levelc-fault`: targeted shard × operation × occurrence × fault injection and event journal (C-1b).

use std::fs;
use std::io;
use std::path::Path;

/// While `true`, every WAL write or fsync fails.
#[cfg(feature = "io-fault-injection")]
#[doc(hidden)]
pub static INJECT_IO_ERROR: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Bitmask of the shards whose fsync is held while the bit stays raised.
#[cfg(feature = "io-fault-injection")]
#[doc(hidden)]
pub static HOLD_SYNC: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Bitmask of the shards whose writer is stopped at the blocking point.
#[cfg(feature = "io-fault-injection")]
#[doc(hidden)]
pub static SYNC_BLOCKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(not(feature = "io-fault-injection"))]
#[inline(always)]
pub(crate) fn hold_sync(_shard_id: u16) {}

#[cfg(not(feature = "io-fault-injection"))]
#[inline(always)]
pub(crate) fn injected() -> io::Result<()> {
    Ok(())
}

#[cfg(feature = "io-fault-injection")]
pub(crate) fn hold_sync(shard_id: u16) {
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

#[cfg(feature = "io-fault-injection")]
pub(crate) fn injected() -> io::Result<()> {
    if INJECT_IO_ERROR.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(io::Error::other("injected I/O error"));
    }
    Ok(())
}

// E9-B6G: boundaries 7 (before `sync_all` of the new segment) and 8 (before `sync_dir`) of `segment::create`.
// Error injected per thread (`set_rotation_fail_at`); abrupt termination with `SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT=7|8`
// at the N-th occurrence (`SOLID_ENGINE_TEST_ROTATION_CRASH_NTH`, default 1).
#[cfg(feature = "fs-fault-injection")]
thread_local! {
    static ROT_FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "fs-fault-injection")]
#[doc(hidden)]
pub fn set_rotation_fail_at(n: u8) {
    ROT_FAIL_AT.with(|c| c.set(n));
}

// WAL-02: `segment::create` boundaries: 5 before creating the temporary file, 6 after creating it before the header,
// 7 after the header before `sync_all`, 11 after `sync_all` before `hard_link`, 12 after `hard_link` before removing
// the temporary file, 8 after removal before `sync_dir`, 13 after `sync_dir`. Injected error: `set_rotation_fail_at`
// (+ `set_rotation_fail_errno` for ENOSPC/EIO). Pause for external SIGKILL: `SOLID_ENGINE_TEST_ROTATION_PAUSE_AT`
// and `..._PAUSE_FILE` (the written marker proves the boundary was reached).
#[cfg(feature = "fs-fault-injection")]
thread_local! {
    static ROT_FAIL_ERRNO: std::cell::Cell<i32> = const { std::cell::Cell::new(0) };
    static CREATE_TRACE: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(feature = "fs-fault-injection")]
#[doc(hidden)]
pub fn set_rotation_fail_errno(errno: i32) {
    ROT_FAIL_ERRNO.with(|c| c.set(errno));
}

/// Order of the `segment::create` operations (and of the sync of the old segment on rotation) of the current thread.
#[cfg(feature = "fs-fault-injection")]
#[doc(hidden)]
pub fn take_create_trace() -> Vec<&'static str> {
    CREATE_TRACE.with(|t| std::mem::take(&mut *t.borrow_mut()))
}

#[cfg(feature = "fs-fault-injection")]
pub(crate) fn trace_op(op: &'static str) {
    CREATE_TRACE.with(|t| t.borrow_mut().push(op));
}

#[cfg(not(feature = "fs-fault-injection"))]
#[inline(always)]
pub(crate) fn trace_op(_op: &'static str) {}

#[cfg(feature = "fs-fault-injection")]
pub(crate) fn rot_boundary(n: u8) -> io::Result<()> {
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
    static CALLS: [AtomicU32; 16] = [const { AtomicU32::new(0) }; 16];
    if ROT_FAIL_AT.with(|c| c.get()) == n {
        return Err(match ROT_FAIL_ERRNO.with(|c| c.get()) {
            0 => io::Error::other(format!("injected rotation failure at boundary {n}")),
            errno => io::Error::from_raw_os_error(errno),
        });
    }
    let env_u = |k: &str| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0)
    };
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

#[cfg(not(feature = "fs-fault-injection"))]
#[inline(always)]
pub(crate) fn rot_boundary(_n: u8) -> io::Result<()> {
    Ok(())
}

// F2: `REMOVE_FAIL_NTH = n` makes the n-th removal on the current thread fail (simulated EIO).
#[cfg(feature = "fs-fault-injection")]
thread_local! {
    static REMOVE_FAIL_NTH: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "fs-fault-injection")]
#[doc(hidden)]
pub fn set_remove_fail_nth(n: u32) {
    REMOVE_FAIL_NTH.with(|c| c.set(n));
}

/// All-thread injection (writer included): `GLOBAL_REMOVE_FAIL = n` makes the n-th following removal fail.
#[cfg(feature = "fs-fault-injection")]
#[doc(hidden)]
pub static GLOBAL_REMOVE_FAIL: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
/// Injection: any instrumented `sync_dir` (rotation, publish, snapshot) fails while this flag is raised.
#[cfg(feature = "fs-fault-injection")]
#[doc(hidden)]
pub static DIR_SYNC_FAIL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
// Thread-local variant: does not affect concurrent tests of the same process.
#[cfg(feature = "fs-fault-injection")]
thread_local! {
    pub static DIR_SYNC_FAIL_LOCAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Targeted injection: `n` > 0 makes the next `n` explicit `sync_dir_barrier` calls that would do I/O fail.
#[cfg(feature = "fs-fault-injection")]
#[doc(hidden)]
pub static EXPLICIT_BARRIER_FAIL: std::sync::atomic::AtomicU32 =
    std::sync::atomic::AtomicU32::new(0);

/// Removal of a WAL segment or of a snapshot, with the removal-failure injections and, after the n-th successful
/// removal, abrupt termination (`SOLID_ENGINE_TEST_REMOVE_CRASH_NTH`, 0 = never).
#[cfg(feature = "fs-fault-injection")]
pub fn remove_file(path: &Path) -> io::Result<()> {
    let global = GLOBAL_REMOVE_FAIL
        .fetch_update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |n| n.checked_sub(1),
        )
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
    static DONE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    static NTH: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    let nth = *NTH.get_or_init(|| {
        std::env::var("SOLID_ENGINE_TEST_REMOVE_CRASH_NTH")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    });
    if nth != 0 && DONE.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == nth {
        std::process::abort();
    }
    Ok(())
}

/// Removal of a WAL segment or of a snapshot.
#[cfg(not(feature = "fs-fault-injection"))]
#[inline(always)]
pub fn remove_file(path: &Path) -> io::Result<()> {
    fs::remove_file(path)
}

/// Level C (C-1b): targeted injection and independent journal.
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
            Self {
                shard,
                op,
                nth,
                kind,
                phase,
                seen: 0,
                fired: false,
            }
        }
    }
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum Ev {
        /// Return of a batch write: bytes actually written (partial on failure).
        AppendRet {
            first_seq: u64,
            last_seq: u64,
            bytes: usize,
            written: usize,
            ok: bool,
        },
        /// Call to `sync_data` (SyncCall) then its return; `upto` = last sequence written at the time of the call.
        SyncCall {
            upto: u64,
        },
        SyncRet {
            upto: u64,
            performed: bool,
            ok: bool,
        },
        Fault {
            op: Op,
            kind: Kind,
            phase: Phase,
        },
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
        RULES
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.shard == shard && r.op == op && r.fired)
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
        for r in rules
            .iter_mut()
            .filter(|r| r.shard == shard && r.op == op && !r.fired)
        {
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
