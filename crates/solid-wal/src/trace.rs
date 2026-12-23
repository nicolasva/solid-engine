//! Phase diagnostics of the WAL and of snapshots (E9-B6A). Active only if `SOLID_ENGINE_DISPATCH_TRACE` is set;
//! otherwise each call reduces to a boolean test. Global histograms (all shards), same scale as
//! `claim_trace::Hist` (log2 × 4). Changes neither the order of operations nor their errors.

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
/// Synchronous path (worker OFF): synchronous snapshot end to end.
pub const OLD_TOTAL: usize = 11;
/// E9-B6D: breakdown of `segment::create` (all rotations, recovery included).
pub const SEG_CREATE: usize = 12;
pub const SEG_SYNC: usize = 13;
pub const SEG_DIRSYNC: usize = 14;
pub const SEG_REOPEN: usize = 15;
/// E9-B6G: safety rotation before a batch (sync of the old segment + `segment::create`).
pub const HARD_ROTATE: usize = 16;
const N: usize = 17;
const NAMES: [&str; N] = [
    "begin_sync",
    "begin_total",
    "pub_write",
    "pub_sync",
    "pub_rename",
    "pub_dirsync",
    "pub_total",
    "fin_sync",
    "fin_rotate",
    "fin_cleanup",
    "fin_total",
    "old_total",
    "seg_create",
    "seg_sync",
    "seg_dirsync",
    "seg_reopen",
    "hard_rotate",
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
    *T.get_or_init(|| {
        std::env::var("SOLID_ENGINE_ROTATE_EVENTS_US")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v| *v > 0)
    })
}
const ROT_CAP: usize = 262_144;
static ROT_BUF: std::sync::Mutex<Vec<(u8, u64, u32)>> = std::sync::Mutex::new(Vec::new());
static ROT_DROPPED: AtomicU64 = AtomicU64::new(0);

pub fn rot_start() -> Option<Instant> {
    rot_threshold_us().map(|_| Instant::now())
}

pub fn rot_end(shard_id: u16, t: Option<Instant>) {
    let (Some(t), Some(th)) = (t, rot_threshold_us()) else {
        return;
    };
    let dur = t.elapsed().as_micros() as u64;
    if dur < th {
        return;
    }
    let end = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64);
    {
        let mut b = ROT_BUF.lock().unwrap();
        if b.len() >= ROT_CAP {
            ROT_DROPPED.fetch_add(1, Relaxed);
        } else {
            b.push((
                shard_id as u8,
                end.saturating_sub(dur),
                dur.min(u32::MAX as u64) as u32,
            ));
        }
    }
    static EXPORTER: std::sync::Once = std::sync::Once::new();
    EXPORTER.call_once(|| {
        let _ = std::thread::Builder::new()
            .name("solid-engine-rotev".into())
            .spawn(|| loop {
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
    *T.get_or_init(|| {
        std::env::var("SOLID_ENGINE_SYNC_EVENTS_US")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v| *v > 0)
    })
}
const SEV_CAP: usize = 524_288;
static SEV_BUF: std::sync::Mutex<Vec<(u8, u8, u64, u32)>> = std::sync::Mutex::new(Vec::new());
static SEV_DROPPED: AtomicU64 = AtomicU64::new(0);

pub fn sev_start() -> Option<Instant> {
    sev_threshold_us().map(|_| Instant::now())
}

pub fn sev_end(kind: u8, shard_id: u16, t: Option<Instant>) {
    let (Some(t), Some(th)) = (t, sev_threshold_us()) else {
        return;
    };
    let dur = t.elapsed().as_micros() as u64;
    if dur < th {
        return;
    }
    let end = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64);
    {
        let mut b = SEV_BUF.lock().unwrap();
        if b.len() >= SEV_CAP {
            SEV_DROPPED.fetch_add(1, Relaxed);
        } else {
            b.push((
                kind,
                shard_id as u8,
                end.saturating_sub(dur),
                dur.min(u32::MAX as u64) as u32,
            ));
        }
    }
    static EXPORTER: std::sync::Once = std::sync::Once::new();
    EXPORTER.call_once(|| {
        let _ = std::thread::Builder::new()
            .name("solid-engine-syncev".into())
            .spawn(|| loop {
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
        crate::rotation::WAL_ROTATIONS_SNAPSHOT.load(Relaxed),
        crate::rotation::WAL_ROTATIONS_HARD.load(Relaxed),
        crate::rotation::WAL_OVERSIZE_BATCHES.load(Relaxed)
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
