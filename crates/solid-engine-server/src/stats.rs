//! Coordination counters (diagnostic). Disabled unless `SOLID_ENGINE_COUNTERS_FILE` is set.
//! Each thread accumulates locally and publishes in batches: no shared atomic on the hot path.

use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::OnceLock;

#[derive(Clone, Copy)]
pub enum C {
    ShardCommands,
    ShardBatches,
    ShardBlockWaits,
    ShardWakeups,
    NetReads,
    NetReadBytes,
    NetWriterFrames,
    NetWriteCalls,
    NetWriteBytes,
    NetWriterBlockWaits,
    NetWriterWakeups,
    WalMsgs,
    CpuReaderNs,
    CpuShardNs,
    CpuWriterNs,
    CpuWalNs,
    CpuReadSysNs,
    CpuWriteSysNs,
}

pub const NAMES: [&str; 18] = [
    "shard_commands",
    "shard_batches",
    "shard_block_waits",
    "shard_wakeups",
    "net_reads",
    "net_read_bytes",
    "net_writer_frames",
    "net_write_calls",
    "net_write_bytes",
    "net_writer_block_waits",
    "net_writer_wakeups",
    "wal_msgs",
    "cpu_reader_ns",
    "cpu_shard_ns",
    "cpu_writer_ns",
    "cpu_wal_ns",
    "cpu_read_sys_ns",
    "cpu_write_sys_ns",
];

static TOTALS: [AtomicU64; 18] = [const { AtomicU64::new(0) }; 18];

pub fn enabled() -> bool {
    static V: OnceLock<bool> = OnceLock::new();
    *V.get_or_init(|| std::env::var_os("SOLID_ENGINE_COUNTERS_FILE").is_some())
}

pub fn snapshot() -> Vec<(&'static str, u64)> {
    NAMES
        .iter()
        .zip(TOTALS.iter())
        .map(|(n, t)| (*n, t.load(Relaxed)))
        .collect()
}

pub struct Tally {
    on: bool,
    v: [u64; 18],
    ticks: u32,
    cpu: Option<(C, u64)>,
}

impl Default for Tally {
    fn default() -> Self {
        Tally {
            on: enabled(),
            v: [0; 18],
            ticks: 0,
            cpu: None,
        }
    }
}

#[repr(C)]
struct Timespec {
    tv_sec: i64,
    tv_nsec: i64,
}

extern "C" {
    fn clock_gettime(clk: i32, ts: *mut Timespec) -> i32;
}

#[cfg(target_os = "macos")]
const CLOCK_THREAD_CPUTIME_ID: i32 = 16;
#[cfg(not(target_os = "macos"))]
const CLOCK_THREAD_CPUTIME_ID: i32 = 3;

/// CPU time (user + kernel) consumed by the calling thread, in ns.
pub fn thread_cpu_ns() -> u64 {
    let mut ts = Timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is valid for writing during the call.
    if unsafe { clock_gettime(CLOCK_THREAD_CPUTIME_ID, &mut ts) } == 0 {
        ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
    } else {
        0
    }
}

impl Tally {
    /// Attaches this thread to a role: its CPU time will be added to the `role` counter at each publication.
    pub fn with_cpu_role(mut self, role: C) -> Self {
        if self.on {
            self.cpu = Some((role, thread_cpu_ns()));
        }
        self
    }

    #[inline]
    pub fn is_on(&self) -> bool {
        self.on
    }

    pub fn add(&mut self, c: C, n: u64) {
        if self.on {
            self.v[c as usize] += n;
        }
    }

    /// To be called at each loop iteration: publishes every 256 iterations.
    #[inline]
    pub fn tick(&mut self) {
        if self.on {
            self.ticks += 1;
            if self.ticks & 255 == 0 {
                self.flush();
            }
        }
    }

    pub fn flush(&mut self) {
        if self.on {
            if let Some((role, last)) = self.cpu {
                let now = thread_cpu_ns();
                self.v[role as usize] += now.saturating_sub(last);
                self.cpu = Some((role, now));
            }
            for (t, v) in TOTALS.iter().zip(self.v.iter_mut()) {
                if *v != 0 {
                    t.fetch_add(*v, Relaxed);
                    *v = 0;
                }
            }
        }
    }
}

impl Drop for Tally {
    fn drop(&mut self) {
        self.flush();
    }
}

/// Counts `read` calls (system calls) and bytes read.
pub struct CountingReader<R> {
    pub inner: R,
    tally: Tally,
}

impl<R> CountingReader<R> {
    pub fn new(inner: R) -> Self {
        CountingReader {
            inner,
            tally: Tally::default().with_cpu_role(C::CpuReaderNs),
        }
    }
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let t0 = if self.tally.on { thread_cpu_ns() } else { 0 };
        let n = self.inner.read(buf)?;
        if self.tally.on {
            self.tally
                .add(C::CpuReadSysNs, thread_cpu_ns().saturating_sub(t0));
        }
        self.tally.add(C::NetReads, 1);
        self.tally.add(C::NetReadBytes, n as u64);
        self.tally.tick();
        Ok(n)
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[repr(C)]
struct MallInfo2 {
    arena: usize,
    ordblks: usize,
    smblks: usize,
    hblks: usize,
    hblkhd: usize,
    usmblks: usize,
    fsmblks: usize,
    uordblks: usize,
    fordblks: usize,
    keepcost: usize,
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
extern "C" {
    fn mallinfo2() -> MallInfo2;
    fn malloc_trim(pad: usize) -> i32;
}

/// Minimum delay between two effective `malloc_trim` calls.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const TRIM_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Interval of memory diagnostics (`SOLID_ENGINE_MEM_STATS_MS`, 5000 ms by default).
pub fn mem_stats_interval() -> std::time::Duration {
    static V: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::time::Duration::from_millis(
            std::env::var("SOLID_ENGINE_MEM_STATS_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5000),
        )
    })
}

pub static TRIMS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static TRIM_MAX_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[cfg(all(target_os = "linux", target_env = "gnu"))]
static TRIM_REQUESTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[cfg(all(target_os = "linux", target_env = "gnu"))]
static TRIM_THREAD: std::sync::OnceLock<std::thread::Thread> = std::sync::OnceLock::new();

/// Requests a `malloc_trim(0)` (returns the free memory of the glibc arena to the OS, which `free` alone does not release after a
/// large purge). Non-blocking: a dedicated thread, outside the shards, runs at most one trim per `TRIM_MIN_INTERVAL`
/// and merges concurrent requests. The thread is not awaited at shutdown.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn trim_memory() {
    use std::sync::atomic::Ordering::*;
    TRIM_REQUESTED.store(true, Release);
    TRIM_THREAD
        .get_or_init(|| {
            std::thread::Builder::new()
                .name("trim".into())
                .spawn(|| loop {
                    while !TRIM_REQUESTED.swap(false, AcqRel) {
                        std::thread::park();
                    }
                    let t = std::time::Instant::now();
                    // SAFETY: call without pointer, thread-safe on the glibc side.
                    unsafe { malloc_trim(0) };
                    TRIM_MAX_US.fetch_max(t.elapsed().as_micros() as u64, Relaxed);
                    TRIMS.fetch_add(1, Relaxed);
                    std::thread::sleep(TRIM_MIN_INTERVAL);
                })
                .expect("thread trim")
                .thread()
                .clone()
        })
        .unpark();
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn trim_memory() {}

fn rss_bytes() -> usize {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .nth(1)
                .and_then(|v| v.parse::<usize>().ok())
        })
        .map_or(0, |pages| pages * 4096)
}

fn snap_stats() -> String {
    use crate::engine::*;
    use std::sync::atomic::Ordering::Relaxed;
    format!(
        "snap_n={} snap_len_max={} snap_cap_max={} snap_live_cap={} snap_live_cap_max={} snap_copy_live={} snap_total_live_max={} snap_gate_deferred={} snap_backlog_max={} snap_encoding_max={} snap_inflight_max={} snap_def_by_shard={} snap_done_by_shard={} snap_backlog_now={}{}",
        SNAP_COUNT.load(Relaxed),
        SNAP_LEN_MAX.load(Relaxed),
        SNAP_CAP_MAX.load(Relaxed),
        SNAP_LIVE_CAP.load(Relaxed),
        SNAP_LIVE_CAP_MAX.load(Relaxed),
        SNAP_COPY_LIVE.load(Relaxed),
        SNAP_TOTAL_LIVE_MAX.load(Relaxed),
        SNAP_GATE_DEFERRED.load(Relaxed),
        SNAP_BACKLOG_MAX.load(Relaxed),
        SNAP_ENCODING_MAX.load(Relaxed),
        SNAPSHOTS_IN_FLIGHT_MAX.load(Relaxed),
        (0..4).map(|i| SNAP_DEFERRED_BY_SHARD[i].load(Relaxed).to_string()).collect::<Vec<_>>().join("/"),
        (0..4).map(|i| SNAP_DONE_BY_SHARD[i].load(Relaxed).to_string()).collect::<Vec<_>>().join("/"),
        (0..4).map(|i| SNAP_BACKLOG_NOW[i].load(Relaxed).to_string()).collect::<Vec<_>>().join("/"),
        // Experimental diagnostic (SOLID_ENGINE_DISPATCH_TRACE): snapshot phase histograms; empty otherwise.
        if wal_trace::on() { format!(" snap_len_sum={} {}", SNAP_LEN_SUM.load(Relaxed), wal_trace::report()) } else { String::new() }
    )
}

/// RSS and glibc allocator state (bytes): `in_use` = allocated, `free_held` = freed but retained by the allocator.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn process_memory() -> String {
    // SAFETY: call without argument, structure returned by value.
    let m = unsafe { mallinfo2() };
    use std::sync::atomic::Ordering::Relaxed;
    format!("rss_bytes={} malloc_in_use={} malloc_free_held={} malloc_arena={} malloc_mmapped={} trims={} trim_max_us={} {}", rss_bytes(), m.uordblks, m.fordblks, m.arena, m.hblkhd, TRIMS.load(Relaxed), TRIM_MAX_US.load(Relaxed), snap_stats())
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn process_memory() -> String {
    format!("rss_bytes={} {}", rss_bytes(), snap_stats())
}
