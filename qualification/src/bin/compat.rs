//! Persistence compatibility and corruption harness: this single source is built against each revision under test.
//! Virtual clock, seeded operations, production code paths of `Shard` and `Wal` (append, sync, rotation, snapshot,
//! recovery). Nothing is normalised: files are compared as written.
//!
//!   gen    OUT  --seed N --steps N --exact 0|1     deterministic fixture, one directory per milestone
//!   cont   DIR OUT --seed N --steps N --exact 0|1 --now T --inc N     continues a directory written by any revision
//!   dump   DIR  --now T --exact 0|1 [--held FILE]  recovers a copy of DIR and prints the complete state
//!   matrix DIR  --now T --exact 0|1 --stride N     corruption matrix of shard-0
//!   craft       --now T                            extreme but well-formed (valid CRC) snapshots and segments
//!   frames                                         every request and response frame, in hexadecimal
//!   seeds  OUT --from DIR                          fuzzing seeds (segments, snapshots, frames)
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::{Record, RECORD_VERSION};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_protocol::{
    append_frame, read_frame, Capabilities, CapabilityEntry, Request, Response,
};
use solid_engine_qualification::{reservation, Args, Rng};
use solid_engine_storage::channels::{ChannelRegistry, Resolved};
use solid_engine_storage::{
    lock_data_dir, recover_shard_at, recover_shard_exact_at, DataDirLock, ExactValidator,
    StorageError, Wal,
};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const T0: u64 = 1_760_000_000_000;
const WAL_MAGIC: &[u8; 8] = b"SEWAL\0\0\x01";
const SNAP_MAGIC: &[u8; 8] = b"SESNAP\0\x02";

// ------------------------------------------------------------------------------------------------ determinism

/// The standard library seeds `RandomState` through these system functions, which an executable may define itself. With
/// COMPAT_FIXED_HASH set they return constant bytes: the iteration order of `HashMap` (hence the order of the jobs inside a
/// snapshot) is then the same in every process. Without it the system generator answers, as in production.
mod hash_seed {
    use std::ffi::c_char;

    extern "C" {
        fn getenv(name: *const c_char) -> *const c_char;
        fn getentropy(buf: *mut u8, n: usize) -> i32;
    }

    /// # Safety
    /// `buf` must be valid for `n` written bytes.
    unsafe fn fill(buf: *mut u8, n: usize) -> i32 {
        // SAFETY: the name is a C string; `buf` is valid for `n` bytes, by contract of the caller.
        unsafe {
            if getenv(c"COMPAT_FIXED_HASH".as_ptr()).is_null() {
                return getentropy(buf, n);
            }
            std::ptr::write_bytes(buf, 0x5A, n);
            0
        }
    }

    /// # Safety
    /// Same contract as the system function: `buf` valid for `n` written bytes.
    #[cfg(target_os = "macos")]
    #[no_mangle]
    pub unsafe extern "C" fn CCRandomGenerateBytes(buf: *mut u8, n: usize) -> i32 {
        // SAFETY: contract of the caller.
        unsafe { fill(buf, n) }
    }

    /// # Safety
    /// Same contract as the system function: `buf` valid for `n` written bytes.
    #[cfg(target_os = "linux")]
    #[no_mangle]
    pub unsafe extern "C" fn getrandom(buf: *mut u8, n: usize, _flags: u32) -> isize {
        // SAFETY: contract of the caller.
        match unsafe { fill(buf, n) } {
            0 => n as isize,
            _ => -1,
        }
    }
}

fn fnv(data: &[u8]) -> String {
    let mut h: u128 = 0x6c62272e07bb014262b821756295c58d;
    for b in data {
        h = (h ^ *b as u128).wrapping_mul(0x0000000001000000000000000000013B);
    }
    format!("{h:032x}")
}

// ------------------------------------------------------------------------------------------------ engine access

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Strict;
    c.jobs.completed_retention_ms = 4_000;
    c.jobs.dead_retention_ms = 9_000;
    c.jobs.retry.jitter = 0.0;
    c.jobs.retry.base_delay_ms = 40;
    Arc::new(c)
}

struct Opened {
    s: Shard,
    w: Wal,
    reg: Option<Arc<ChannelRegistry>>,
    _lock: Option<DataDirLock>,
}

fn open(root: &Path, exact: bool, now: u64) -> std::result::Result<Opened, StorageError> {
    let sd = root.join("shard-0");
    if !exact {
        let (s, w) = recover_shard_at(&sd, 0, cfg(), now)?;
        return Ok(Opened {
            s,
            w,
            reg: None,
            _lock: None,
        });
    }
    let lock = lock_data_dir(root, 1)?;
    let reg = Arc::new(
        ChannelRegistry::open(&lock, root, 1, 100)
            .map_err(|e| StorageError::Corrupt(format!("channels: {e:?}")))?,
    );
    let r = reg.clone();
    let v: ExactValidator = Arc::new(move |c| r.is_published(c));
    let (s, w) = recover_shard_exact_at(&sd, 0, cfg(), now, v)?;
    Ok(Opened {
        s,
        w,
        reg: Some(reg),
        _lock: Some(lock),
    })
}

fn show_claim(c: &ClaimedJob) -> String {
    format!(
        "job={:x} res={} fence={:x} lease={} att={} len={} payload={}",
        c.job_id,
        c.reservation_id,
        c.fencing_token,
        c.lease_deadline,
        c.attempts,
        c.payload.len(),
        fnv(&c.payload)
    )
}

/// Complete, readable and ordered form of a state blob (documented layout of `encode_snapshot`), decoded here independently.
fn canonical(blob: &[u8]) -> String {
    struct R<'a>(&'a [u8]);
    impl<'a> R<'a> {
        fn take(&mut self, n: usize) -> &'a [u8] {
            let (a, b) = self.0.split_at(n);
            self.0 = b;
            a
        }
        fn u8(&mut self) -> u8 {
            self.take(1)[0]
        }
        fn u32(&mut self) -> u32 {
            u32::from_le_bytes(self.take(4).try_into().unwrap())
        }
        fn u64(&mut self) -> u64 {
            u64::from_le_bytes(self.take(8).try_into().unwrap())
        }
    }
    let mut r = R(blob);
    let v3 = Shard::snapshot_blob_is_v3(blob);
    if v3 {
        r.u64();
    }
    let (next_res, next_seq, n) = (r.u64(), r.u64(), r.u64());
    let mut out = format!(
        "state v3={} next_reservation={next_res} next_seq={next_seq} jobs={n}\n",
        v3 as u8
    );
    let mut rows = BTreeMap::new();
    for _ in 0..n {
        let id = u128::from_le_bytes(r.take(16).try_into().unwrap());
        let ch = if v3 {
            r.u32()
        } else {
            u16::from_le_bytes(r.take(2).try_into().unwrap()) as u32
        };
        let (st, prio, att, max) = (r.u8(), r.u8(), r.u32(), r.u32());
        let (fence, res, lease, sched, created, seq, purge) = (
            r.u64(),
            r.u64(),
            r.u64(),
            r.u64(),
            r.u64(),
            r.u64(),
            r.u64(),
        );
        let plen = r.u32();
        let len = r.u32() as usize;
        let p = r.take(len);
        let row = format!(
            "id={id:032x} ch={ch:08x} st={st} prio={prio} att={att} max={max} fence={fence:x} \
             res={res} lease={lease} sched={sched} created={created} seq={seq} purge={purge} \
             plen={plen} len={len} payload={}\n",
            fnv(p)
        );
        assert!(
            rows.insert(id, row).is_none(),
            "duplicate job in a snapshot"
        );
    }
    assert!(r.0.is_empty(), "trailing bytes in a snapshot state");
    rows.values().for_each(|l| out.push_str(l));
    out
}

/// Digest of a state without the internal rank in the ready queue (`seq`, `next_seq`), which replay reassigns.
fn semantic(blob: &[u8]) -> String {
    let t: String = canonical(blob)
        .lines()
        .map(|l| {
            l.split(' ')
                .filter(|w| !w.starts_with("seq=") && !w.starts_with("next_seq="))
                .collect::<Vec<_>>()
                .join(" ")
                + "\n"
        })
        .collect();
    fnv(t.as_bytes())
}

// ------------------------------------------------------------------------------------------------ generation

struct Sim {
    o: Opened,
    rng: Rng,
    now: u64,
    next_id: u128,
    ids: Vec<u128>,
    held: Vec<Reservation>,
    old: Vec<Reservation>,
    chans: Vec<ChannelRef>,
    journal: String,
    out: PathBuf,
    mark: u32,
    first_mark: u32,
}

impl Sim {
    fn flush(&mut self) {
        let recs = self.o.s.take_log();
        if !recs.is_empty() {
            self.o.w.append(&recs).unwrap();
            self.o.w.sync().unwrap();
        }
    }

    fn step(&mut self) {
        self.now += self.rng.below(40);
        let now = self.now;
        let dice = self.rng.below(100);
        let line = match dice {
            0..=36 => {
                let dup = !self.ids.is_empty() && self.rng.below(12) == 0;
                let id = if dup {
                    self.ids[self.rng.below(self.ids.len() as u64) as usize]
                } else {
                    self.next_id += 1;
                    (self.rng.draw() as u128) << 64 | self.next_id
                };
                let len = [0, 1, 7, 64, 255, 256, 900][self.rng.below(7) as usize];
                let ch = self.chans[self.rng.below(self.chans.len() as u64) as usize];
                let req = PushRequest {
                    job_id: id,
                    channel_id: ch.legacy_id().unwrap_or(0),
                    priority: self.rng.below(4) as u8,
                    max_attempts: 1 + self.rng.below(4) as u32,
                    delay_ms: if self.rng.below(3) == 0 {
                        self.rng.below(900)
                    } else {
                        0
                    },
                    partition_key: vec![],
                    payload: self.rng.bytes(len),
                };
                if !dup {
                    self.ids.push(id);
                }
                format!(
                    "push {id:x} ch={ch:?} {:?}",
                    self.o.s.push_ref(ch, req, now)
                )
            }
            37..=62 => {
                let ch = self.chans[self.rng.below(self.chans.len() as u64) as usize];
                let lease = 60 + self.rng.below(2_500) as u32;
                let r = self.o.s.claim_ref(ch, lease, now);
                let txt = match &r {
                    Ok(Some(c)) => {
                        self.held.push(reservation(c));
                        show_claim(c)
                    }
                    other => format!("{other:?}"),
                };
                format!("claim ch={ch:?} {txt}")
            }
            63..=95 if self.held.is_empty() => "idle".into(),
            63..=74 => {
                let r = self.pick();
                format!("ack {:x} {:?}", r.job_id, self.o.s.ack(r, now))
            }
            75..=80 => {
                let r = self.pick();
                let d = self.rng.below(700);
                format!(
                    "retry {:x} {d} {:?}",
                    r.job_id,
                    self.o.s.nack(r, NackKind::Retry { delay_ms: Some(d) }, now)
                )
            }
            81..=84 => {
                let r = self.pick();
                format!(
                    "backoff {:x} {:?}",
                    r.job_id,
                    self.o.s.nack(r, NackKind::Retry { delay_ms: None }, now)
                )
            }
            85..=87 => {
                let r = self.pick();
                format!(
                    "fail {:x} {:?}",
                    r.job_id,
                    self.o.s.nack(r, NackKind::Fail, now)
                )
            }
            88..=91 => {
                let r = self.held[self.rng.below(self.held.len() as u64) as usize];
                let l = 500 + self.rng.below(4_000) as u32;
                format!(
                    "extend {:x} {:?}",
                    r.job_id,
                    self.o.s.extend_lease(r, l, now)
                )
            }
            92..=95 => {
                let id = self.ids[self.rng.below(self.ids.len() as u64) as usize];
                format!("cancel {id:x} {:?}", self.o.s.cancel(id, now))
            }
            96..=97 if !self.old.is_empty() => {
                let r = self.old[self.rng.below(self.old.len() as u64) as usize];
                format!("stale-ack {:x} {:?}", r.job_id, self.o.s.ack(r, now))
            }
            _ => {
                self.now += self.rng.below(1_500);
                self.o.s.tick(self.now);
                format!("tick {}", self.now)
            }
        };
        writeln!(self.journal, "{now} {line}").unwrap();
        // Group commit: one to several operations per durable batch.
        if self.rng.below(3) != 0 {
            self.flush();
        }
    }

    fn pick(&mut self) -> Reservation {
        let i = self.rng.below(self.held.len() as u64) as usize;
        let r = self.held.swap_remove(i);
        self.old.push(r);
        r
    }

    fn steps(&mut self, n: u64) {
        (0..n).for_each(|_| self.step());
        self.flush();
    }

    fn milestone(&mut self, label: &str) {
        self.flush();
        self.mark += 1;
        if self.mark <= self.first_mark {
            return;
        }
        let base = self.out.join(format!("{:02}-{label}", self.mark));
        copy_tree(&self.out.join("live"), &base);
        let head = format!(
            "now={} last_seq={} snapshot_seq={} since_snapshot={}\n",
            self.now,
            self.o.w.last_seq(),
            self.o.w.durable_snapshot_seq(),
            self.o.w.records_since_snapshot()
        );
        fs::write(
            base.with_extension("live"),
            head + &canonical(&self.o.s.encode_snapshot()),
        )
        .unwrap();
        let held: String = self
            .held
            .iter()
            .chain(self.old.iter())
            .map(|r| {
                format!(
                    "{:x} {:x} {:x}\n",
                    r.job_id, r.reservation_id, r.fencing_token
                )
            })
            .collect();
        fs::write(base.with_extension("held"), held).unwrap();
        writeln!(
            self.journal,
            "{} == milestone {label} last_seq={} snapshot_seq={} segments={:?}",
            self.now,
            self.o.w.last_seq(),
            self.o.w.durable_snapshot_seq(),
            self.o
                .w
                .segment_facts()
                .unwrap()
                .iter()
                .map(|f| (f.first_seq, f.len))
                .collect::<Vec<_>>()
        )
        .unwrap();
    }

    fn snapshot_inline(&mut self) {
        self.flush();
        let blob = self.o.s.encode_snapshot();
        self.o.w.snapshot(&blob).unwrap();
    }

    /// The writer keeps appending while the snapshot is being published (snapshot worker sequence).
    fn snapshot_split(&mut self, during: u64) {
        self.flush();
        let blob = self.o.s.encode_snapshot();
        let upto = self.o.w.last_seq();
        let job = self
            .o
            .w
            .snapshot_begin(upto)
            .unwrap()
            .expect("snapshot expected");
        self.milestone("split-begin");
        self.steps(during);
        job.publish(&blob).unwrap();
        self.milestone("split-published");
        self.steps(during);
        self.o.w.snapshot_finish(job.seq).unwrap();
        self.milestone("split-finished");
    }

    fn run(&mut self, n: u64, exact: bool, mut inc: u32) {
        self.milestone("open");
        self.steps(n);
        self.milestone("wal-only");
        self.snapshot_inline();
        self.milestone("snapshot");
        self.steps(n);
        self.milestone("after-snapshot");
        self.snapshot_split(n / 4);
        self.steps(n);
        self.snapshot_inline();
        self.milestone("snapshot-2");
        self.steps(n / 2);
        self.milestone("before-reopen");
        // Clean stop then recovery: old reservations are invalidated by recovery records.
        self.now += 500;
        let live = self.out.join("live");
        let now = self.now;
        // The registry lock must be released before reopening.
        let dead = std::mem::replace(
            &mut self.o,
            open(&self.out.join("scratch"), false, now).unwrap(),
        );
        drop(dead);
        self.o = open(&live, exact, now).unwrap();
        inc += 1;
        self.o.s.set_incarnation(inc);
        self.old.append(&mut self.held);
        self.milestone("reopened");
        self.steps(n);
        self.milestone("after-reopen");
        self.snapshot_inline();
        self.steps(n / 4);
        self.milestone("end");
        fs::write(self.out.join("journal.txt"), &self.journal).unwrap();
        let _ = fs::remove_dir_all(self.out.join("scratch"));
    }
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.path().is_dir() {
            copy_tree(&e.path(), &dst);
        } else {
            fs::write(&dst, fs::read(e.path()).unwrap()).unwrap();
        }
    }
}

fn generate(from: Option<&Path>, out: &Path, a: &Args) {
    let exact = a.num("exact", 0) == 1;
    let _ = fs::remove_dir_all(out);
    let live = out.join("live");
    fs::create_dir_all(&live).unwrap();
    if let Some(f) = from {
        copy_tree(f, &live);
    }
    let now = a.num("now", T0);
    let mut o = open(&live, exact, now).unwrap();
    let inc = a.num("inc", 1) as u32;
    o.s.set_incarnation(inc);
    o.s.set_logging(true);
    let mut chans = vec![ChannelRef::legacy(1), ChannelRef::legacy(2)];
    if let Some(reg) = &o.reg {
        for name in ["billing", "émission/été"] {
            chans.push(match reg.resolve_or_create(name).unwrap() {
                Resolved::Created(r) | Resolved::Existing(r) => r,
            });
        }
    }
    let ids = if from.is_some() {
        state_ids(&o.s)
    } else {
        vec![]
    };
    let mut sim = Sim {
        o,
        rng: Rng(a.num("seed", 1)),
        now,
        next_id: a.num("next-id", 0) as u128,
        ids,
        held: vec![],
        old: vec![],
        chans,
        journal: String::new(),
        out: out.into(),
        mark: 0,
        first_mark: 0,
    };
    sim.run(a.num("steps", 120), exact, inc);
}

fn state_ids(s: &Shard) -> Vec<u128> {
    canonical(&s.encode_snapshot())
        .lines()
        .skip(1)
        .map(|l| u128::from_str_radix(&l[3..35], 16).unwrap())
        .collect()
}

// ------------------------------------------------------------------------------------------------ reading back

fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.path().is_file())
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}

fn scratch(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("compat-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&p);
    fs::create_dir_all(&p).unwrap();
    p
}

fn dump(dir: &Path, a: &Args) -> String {
    let exact = a.num("exact", 0) == 1;
    let now = a.num("now", T0);
    let tmp = scratch("dump");
    copy_tree(dir, &tmp);
    let mut out = String::new();
    match open(&tmp, exact, now) {
        Err(e) => writeln!(
            out,
            "refused: {}",
            format!("{e:?}").replace(&*tmp.to_string_lossy(), "<D>")
        )
        .unwrap(),
        Ok(mut o) => {
            writeln!(
                out,
                "last_seq={} snapshot_seq={} since_snapshot={}",
                o.w.last_seq(),
                o.w.durable_snapshot_seq(),
                o.w.records_since_snapshot()
            )
            .unwrap();
            out.push_str(&canonical(&o.s.encode_snapshot()));
            for (n, d) in files(&tmp.join("shard-0")) {
                writeln!(out, "file {n} {} {}", d.len(), fnv(&d)).unwrap();
            }
            if let Some(reg) = &o.reg {
                writeln!(
                    out,
                    "channels {:?} {:?}",
                    reg.lookup("billing"),
                    reg.lookup("émission/été")
                )
                .unwrap();
            }
            // Before any new incarnation, the recovered shard is not operational.
            writeln!(out, "unestablished claim: {:?}", o.s.claim(1, 1000, now)).unwrap();
            o.s.set_incarnation(a.num("inc", 9) as u32);
            // Reservations issued before the restart must all be refused.
            if let Some(h) = a.get("held") {
                for l in fs::read_to_string(h).unwrap().lines() {
                    let v: Vec<u128> = l
                        .split(' ')
                        .map(|x| u128::from_str_radix(x, 16).unwrap())
                        .collect();
                    let r = Reservation {
                        job_id: v[0],
                        reservation_id: v[1] as u64,
                        fencing_token: v[2] as u64,
                    };
                    let res = (
                        o.s.ack(r, now),
                        o.s.nack(r, NackKind::Fail, now),
                        o.s.extend_lease(r, 1000, now),
                    );
                    let verdict = match &res {
                        (Err(e), Err(_), Err(_)) => format!("refused {:?}", e.code),
                        _ => format!("ACCEPTED {res:?}"),
                    };
                    writeln!(out, "old reservation {:x}: {verdict}", v[0]).unwrap();
                }
            }
            writeln!(out, "stats {:?}", o.s.stats(None, now)).unwrap();
            // Every remaining job is delivered once, in the same order, with the same payload.
            let far = now + 10_000_000;
            for ch in [
                ChannelRef::legacy(1),
                ChannelRef::legacy(2),
                ChannelRef::exact(1).unwrap(),
                ChannelRef::exact(2).unwrap(),
            ] {
                while let Some(c) = o.s.claim_ref(ch, 1_000_000, far).unwrap() {
                    writeln!(out, "drain {ch:?} {}", show_claim(&c)).unwrap();
                    o.s.ack(reservation(&c), far).unwrap();
                }
            }
            let recs = o.s.take_log();
            writeln!(out, "drain records={}", recs.len()).unwrap();
        }
    }
    let _ = fs::remove_dir_all(&tmp);
    out
}

// ------------------------------------------------------------------------------------------------ corruption matrix

fn crc(d: &[u8]) -> [u8; 4] {
    crc32fast::hash(d).to_le_bytes()
}

/// Offsets `(start, end)` of the records of a pristine segment.
fn record_bounds(d: &[u8]) -> Vec<(usize, usize)> {
    let (mut v, mut off) = (vec![], 8);
    while off + 36 <= d.len() {
        let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
        v.push((off, off + 36 + len));
        off += 36 + len;
    }
    assert_eq!(off, d.len(), "pristine segment expected");
    v
}

type Files = BTreeMap<String, Vec<u8>>;

struct Matrix {
    root: PathBuf,
    aux: Files,
    exact: bool,
    now: u64,
    n: u64,
    out: String,
}

impl Matrix {
    /// Recovers a fresh directory holding `f` and reports the class, the state digest or the message, and what happened to the files.
    fn case(&mut self, name: &str, f: &Files) {
        self.n += 1;
        let d = self.root.join(format!("c{}", self.n));
        let sd = d.join("shard-0");
        fs::create_dir_all(&sd).unwrap();
        for (n, b) in &self.aux {
            fs::write(d.join(n), b).unwrap();
        }
        for (n, b) in f {
            fs::write(sd.join(n), b).unwrap();
        }
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            open(&d, self.exact, self.now).map(|o| {
                (
                    o.w.last_seq(),
                    o.w.durable_snapshot_seq(),
                    fnv(canonical(&o.s.encode_snapshot()).as_bytes()),
                    semantic(&o.s.encode_snapshot()),
                )
            })
        }));
        let after = files(&sd);
        let (class, detail) = match r {
            Err(p) => (
                "PANIC",
                p.downcast_ref::<String>()
                    .cloned()
                    .or(p.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default()
                    + " at "
                    + &LAST_PANIC.lock().unwrap(),
            ),
            Ok(Err(e)) => ("refused", format!("{e:?}")),
            Ok(Ok((l, s, h, z))) => (
                "accepted",
                format!("last_seq={l} snapshot_seq={s} state={h} sem={z}"),
            ),
        };
        // A refused directory must stay byte for byte intact. An accepted one may only grow (recovery records), lose covered segments or `.tmp` files.
        let effect = if after == *f {
            "intact".to_string()
        } else {
            let mut v = vec![];
            for (n, b) in f {
                match after.get(n) {
                    None => v.push(format!("removed:{n}")),
                    Some(x) if x == b => {}
                    Some(x) if x.starts_with(b) => {
                        v.push(format!("appended:{n}:{}", x.len() - b.len()))
                    }
                    Some(x) => v.push(format!("REWRITTEN:{n}:{}->{}", b.len(), x.len())),
                }
            }
            v.extend(
                after
                    .keys()
                    .filter(|n| !f.contains_key(*n))
                    .map(|n| format!("created:{n}")),
            );
            v.join(",")
        };
        writeln!(
            self.out,
            "{name}\t{class}\t{}\t{effect}",
            detail.replace(&*d.to_string_lossy(), "<D>")
        )
        .unwrap();
        fs::remove_dir_all(&d).unwrap();
    }

    fn with(f: &Files, n: &str, b: Vec<u8>) -> Files {
        let mut g = f.clone();
        g.insert(n.into(), b);
        g
    }
}

/// Panics of the code under test are reported with their location (file name and line) instead of being printed.
static LAST_PANIC: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());
fn quiet_panics() {
    std::panic::set_hook(Box::new(|i| {
        let l = i
            .location()
            .map(|l| format!("{}:{}", l.file().rsplit('/').next().unwrap(), l.line()))
            .unwrap_or_default();
        if std::env::var_os("COMPAT_LOUD").is_some() {
            eprintln!("{i}");
        }
        *LAST_PANIC.lock().unwrap() = l;
    }));
}

/// Expected states computed without any storage code: the records of the pristine segments (bounds and decoding done here) are applied
/// on each snapshot state, or on an empty shard, up to every sequence, then recovery ends at `now`.
fn expected(f: &Files, now: u64, out: &mut String) {
    let mut recs = BTreeMap::new();
    let mut starts = vec![(0u64, Shard::new(0, cfg()))];
    for (n, b) in f {
        if n.starts_with("wal-") {
            for (s, e) in record_bounds(b) {
                let seq = u64::from_le_bytes(b[s + 8..s + 16].try_into().unwrap());
                let id = u128::from_le_bytes(b[s + 16..s + 32].try_into().unwrap());
                recs.insert(
                    seq,
                    Record::decode(b[s + 5], id, &b[s + 32..e - 4]).unwrap(),
                );
            }
        } else if n.starts_with("snap-") {
            starts.push((
                u64::from_le_bytes(b[10..18].try_into().unwrap()),
                Shard::from_snapshot(0, cfg(), &b[26..b.len() - 4]).unwrap(),
            ));
        }
    }
    let last = *recs.keys().last().unwrap();
    for (q, _) in &starts {
        if *q != 0 && !recs.contains_key(&(q + 1)) && *q < last || *q == 0 && !recs.contains_key(&1)
        {
            continue;
        }
        for n in *q..=last.max(*q) {
            let mut s = match f.iter().find(|(k, _)| **k == format!("snap-{q:020}.snap")) {
                Some((_, b)) => Shard::from_snapshot(0, cfg(), &b[26..b.len() - 4]).unwrap(),
                None => Shard::new(0, cfg()),
            };
            for (_, r) in recs.iter().filter(|(k, _)| **k > *q && **k <= n) {
                s.apply(r).unwrap();
            }
            s.mark_recovered_only();
            s.set_logging(true);
            s.finish_recovery(now);
            writeln!(
                out,
                "expected\tfrom={q}\tupto={n}\tlast={last}\tsem={}",
                semantic(&s.encode_snapshot())
            )
            .unwrap();
        }
    }
}

fn matrix(dir: &Path, a: &Args) -> String {
    quiet_panics();
    let exact = a.num("exact", 0) == 1;
    let f = files(&dir.join("shard-0"));
    let aux: Files = files(dir);
    let stride = a.num("stride", 1) as usize;
    let mut m = Matrix {
        root: scratch("matrix"),
        aux,
        exact,
        now: a.num("now", T0),
        n: 0,
        out: String::new(),
    };
    m.case("pristine", &f);
    expected(&f, m.now, &mut m.out);
    let names: Vec<String> = f.keys().cloned().collect();
    for n in &names {
        let b = &f[n];
        let is_wal = n.starts_with("wal-");
        for k in (0..b.len()).step_by(stride) {
            m.case(
                &format!("{n} trunc@{k}"),
                &Matrix::with(&f, n, b[..k].to_vec()),
            );
            let mut x = b.clone();
            x[k] ^= 0xFF;
            m.case(&format!("{n} flip@{k}"), &Matrix::with(&f, n, x));
            let mut x = b.clone();
            x[k] ^= 1 << (k % 8);
            m.case(&format!("{n} bit@{k}"), &Matrix::with(&f, n, x));
        }
        for k in (0..b.len()).step_by(stride * 3) {
            // File size extended by the file system, data blocks never written.
            let mut x = b.clone();
            x[k..].fill(0);
            m.case(&format!("{n} zeroed-from@{k}"), &Matrix::with(&f, n, x));
        }
        for z in [1usize, 7, 8, 31, 32, 35, 36, 37, 72, 512, 4096] {
            let mut x = b.clone();
            x.extend(std::iter::repeat_n(0, z));
            m.case(&format!("{n} zero-tail+{z}"), &Matrix::with(&f, n, x));
            let mut x = b.clone();
            x.extend(Rng(z as u64).bytes(z));
            m.case(&format!("{n} random-tail+{z}"), &Matrix::with(&f, n, x));
        }
        let mut g = f.clone();
        g.remove(n);
        m.case(&format!("{n} removed"), &g);
        if is_wal {
            let recs = record_bounds(b);
            for (i, &(s, e)) in recs.iter().enumerate() {
                // Checksum recomputed: reaches the decoding and replay checks.
                for k in (s..e - 4).step_by(stride) {
                    let mut x = b.clone();
                    x[k] ^= 1 << (k % 8);
                    let c = crc(&x[s..e - 4]);
                    x[e - 4..e].copy_from_slice(&c);
                    m.case(
                        &format!("{n} rec{i} crc-fixed-bit@{k}"),
                        &Matrix::with(&f, n, x),
                    );
                }
                let mut x = b[..s].to_vec();
                x.extend(&b[e..]);
                m.case(&format!("{n} rec{i} dropped"), &Matrix::with(&f, n, x));
                let mut x = b[..e].to_vec();
                x.extend(&b[s..]);
                m.case(&format!("{n} rec{i} duplicated"), &Matrix::with(&f, n, x));
            }
            if let Some(&(s, e)) = recs.last() {
                for cut in 1..(e - s) {
                    // Torn copy of a valid record after a clean end.
                    let mut x = b.clone();
                    x.extend(&b[s..e - cut]);
                    if cut % stride == 0 || cut < 40 {
                        m.case(&format!("{n} torn-extra-{cut}"), &Matrix::with(&f, n, x));
                    }
                }
            }
            let first: u64 = n[4..24].parse().unwrap();
            for other in [0, first.wrapping_sub(1), first + 1, u64::MAX] {
                let mut g = f.clone();
                let v = g.remove(n).unwrap();
                g.entry(format!("wal-{other:020}.log")).or_insert(v);
                m.case(&format!("{n} renamed-first-seq {other}"), &g);
            }
        } else if n.starts_with("snap-") {
            for k in (8..b.len() - 4).step_by(stride) {
                let mut x = b.clone();
                x[k] ^= 1 << (k % 8);
                let e = x.len();
                let c = crc(&x[..e - 4]);
                x[e - 4..].copy_from_slice(&c);
                m.case(&format!("{n} crc-fixed-bit@{k}"), &Matrix::with(&f, n, x));
            }
            let seq: u64 = n[5..25].parse().unwrap();
            for other in [0, seq - 1, seq + 1, u64::MAX] {
                let mut g = f.clone();
                let v = g.remove(n).unwrap();
                g.entry(format!("snap-{other:020}.snap")).or_insert(v);
                m.case(&format!("{n} renamed-seq {other}"), &g);
            }
        }
        // Interrupted publications: temporary names must be ignored then cleaned.
        for ext in ["tmp", "snap.tmp", "log.tmp"] {
            let stem = n.rsplit_once('.').unwrap().0;
            m.case(
                &format!("{n} leftover .{ext}"),
                &Matrix::with(&f, &format!("{stem}.{ext}"), b[..b.len() / 2].to_vec()),
            );
        }
    }
    for i in 0..names.len() {
        for j in i + 1..names.len() {
            let mut g = f.clone();
            let (x, y) = (g[&names[i]].clone(), g[&names[j]].clone());
            g.insert(names[i].clone(), y);
            g.insert(names[j].clone(), x);
            m.case(&format!("{} <-> {}", names[i], names[j]), &g);
        }
    }
    let _ = fs::remove_dir_all(&m.root);
    writeln!(m.out, "cases\t{}", m.n).unwrap();
    m.out
}

// ------------------------------------------------------------------------------------------------ crafted extremes

fn snap_file(shard: u16, seq: u64, state_len: u64, state: &[u8]) -> Vec<u8> {
    let mut b = SNAP_MAGIC.to_vec();
    b.extend(shard.to_le_bytes());
    b.extend(seq.to_le_bytes());
    b.extend(state_len.to_le_bytes());
    b.extend(state);
    let c = crc(&b);
    b.extend(c);
    b
}

fn wal_record(
    version: u8,
    rtype: u8,
    shard: u16,
    seq: u64,
    job: u128,
    payload: &[u8],
    declared: u32,
) -> Vec<u8> {
    let mut b = declared.to_le_bytes().to_vec();
    b.extend([version, rtype]);
    b.extend(shard.to_le_bytes());
    b.extend(seq.to_le_bytes());
    b.extend(job.to_le_bytes());
    b.extend(payload);
    let c = crc(&b);
    b.extend(c);
    b
}

fn wal_file(records: &[Vec<u8>]) -> Vec<u8> {
    let mut b = WAL_MAGIC.to_vec();
    records.iter().for_each(|r| b.extend(r));
    b
}

fn enc(seq: u64, r: &Record) -> Vec<u8> {
    let p = r.encode_payload();
    wal_record(
        RECORD_VERSION,
        r.record_type(),
        0,
        seq,
        r.job_id(),
        &p,
        p.len() as u32,
    )
}

fn state_blob(next_res: u64, next_seq: u64, n: u64, entries: &[Vec<u8>]) -> Vec<u8> {
    let mut b = vec![];
    for v in [next_res, next_seq, n] {
        b.extend(v.to_le_bytes());
    }
    entries.iter().for_each(|e| b.extend(e));
    b
}

/// Job of a snapshot state, field by field: nothing is checked, so that impossible values can be written.
struct Entry<'a> {
    id: u128,
    state: u8,
    attempts: u32,
    fence: u64,
    reservation: u64,
    lease: u64,
    scheduled: u64,
    created: u64,
    seq: u64,
    purge: u64,
    payload_len: u32,
    bytes_len: u32,
    payload: &'a [u8],
}

impl Entry<'_> {
    fn encode(&self) -> Vec<u8> {
        let mut b = self.id.to_le_bytes().to_vec();
        b.extend(1u16.to_le_bytes());
        b.extend([self.state, 0]);
        b.extend(self.attempts.to_le_bytes());
        b.extend(3u32.to_le_bytes());
        for v in [
            self.fence,
            self.reservation,
            self.lease,
            self.scheduled,
            self.created,
            self.seq,
            self.purge,
        ] {
            b.extend(v.to_le_bytes());
        }
        b.extend(self.payload_len.to_le_bytes());
        b.extend(self.bytes_len.to_le_bytes());
        b.extend(self.payload);
        b
    }
}

/// Reserved job 7 with the payload `abc`, every date at `now`.
fn reserved(now: u64) -> Entry<'static> {
    Entry {
        id: 7,
        state: 1,
        attempts: 1,
        fence: 1 << 32,
        reservation: 4,
        lease: now,
        scheduled: now,
        created: now,
        seq: 2,
        purge: now,
        payload_len: 3,
        bytes_len: 3,
        payload: b"abc",
    }
}

/// The same job in state `state`; terminal states keep no payload.
fn in_state(state: u8, now: u64) -> Entry<'static> {
    let e = Entry {
        state,
        ..reserved(now)
    };
    if matches!(state, 2 | 4 | 5) {
        Entry {
            bytes_len: 0,
            payload: b"",
            ..e
        }
    } else {
        e
    }
}

fn craft(a: &Args) -> String {
    quiet_panics();
    let now = a.num("now", T0);
    let mut m = Matrix {
        root: scratch("craft"),
        aux: Files::new(),
        exact: false,
        now,
        n: 0,
        out: String::new(),
    };
    let ready = |id: u128, seq: u64| {
        Entry {
            id,
            state: 0,
            attempts: 0,
            fence: 0,
            reservation: 0,
            lease: 0,
            seq,
            purge: 0,
            ..reserved(now)
        }
        .encode()
    };
    let good = state_blob(5, 9, 1, &[ready(7, 2)]);
    let one = |n: &str, b: Vec<u8>| Files::from([(n.to_string(), b)]);
    let snap = |seq: u64| format!("snap-{seq:020}.snap");
    let wal = |seq: u64| format!("wal-{seq:020}.log");
    // 1. Declared state length, valid checksum.
    let body = 26 + good.len() as u64;
    for l in [
        0,
        1,
        good.len() as u64 - 1,
        good.len() as u64,
        good.len() as u64 + 1,
        1 << 31,
        1 << 32,
        1 << 63,
        u64::MAX,
        u64::MAX - 25,
        u64::MAX - 26,
        u64::MAX - 24,
        body,
        body.wrapping_sub(52),
        (u64::MAX - 25).wrapping_add(body),
        0u64.wrapping_sub(26),
    ] {
        m.case(
            &format!("snapshot state_len={l}"),
            &one(&snap(10), snap_file(0, 10, l, &good)),
        );
    }
    // 2. Header fields.
    for s in [1u16, 255, u16::MAX] {
        m.case(
            &format!("snapshot shard={s}"),
            &one(&snap(10), snap_file(s, 10, good.len() as u64, &good)),
        );
    }
    for q in [0u64, 1, 9, 11, 1 << 63, u64::MAX - 1, u64::MAX] {
        m.case(
            &format!("snapshot header seq={q} name=10"),
            &one(&snap(10), snap_file(0, q, good.len() as u64, &good)),
        );
        m.case(
            &format!("snapshot header seq={q} name={q}"),
            &one(&snap(q), snap_file(0, q, good.len() as u64, &good)),
        );
    }
    for (n, d) in [
        ("snap-99999999999999999999.snap", 10u64),
        ("snap-10.snap", 10),
        ("snap-+0000000000000000010.snap", 10),
        ("snap-abc.snap", 10),
        ("snap-.snap", 10),
        ("wal-99999999999999999999.log", 10),
        ("wal-1.log", 1),
    ] {
        let b = if n.starts_with("wal") {
            wal_file(&[enc(1, &push_rec(1, now))])
        } else {
            snap_file(0, d, good.len() as u64, &good)
        };
        m.case(&format!("name {n}"), &one(n, b));
    }
    for l in 0..34usize {
        let b = snap_file(0, 10, good.len() as u64, &good);
        m.case(
            &format!("snapshot file truncated to {l}"),
            &one(&snap(10), b[..l].to_vec()),
        );
    }
    // 3. State fields.
    for n in [0u64, 2, 1 << 32, 1 << 63, u64::MAX] {
        let s = state_blob(5, 9, n, &[ready(7, 2)]);
        m.case(
            &format!("state jobs={n} for one entry"),
            &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
        );
    }
    for v in [
        0u64,
        1,
        (1 << 48) - 1,
        1 << 48,
        u64::MAX - 1,
        u64::MAX,
        0xFF00_0000_0000_0003,
    ] {
        let s = state_blob(v, 9, 1, &[ready(7, 2)]);
        m.case(
            &format!("state next_reservation={v}"),
            &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
        );
        let s = state_blob(5, v, 1, &[ready(7, 2)]);
        m.case(
            &format!("state next_seq={v}"),
            &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
        );
        let s = state_blob(5, 9, 1, &[ready(7, v)]);
        m.case(
            &format!("state job seq={v}"),
            &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
        );
    }
    for st in 0..=255u8 {
        let s = state_blob(
            5,
            9,
            1,
            &[Entry {
                state: st,
                lease: now + 5,
                purge: now + 9,
                ..reserved(now)
            }
            .encode()],
        );
        m.case(
            &format!("state job state={st}"),
            &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
        );
    }
    for (plen, len) in [
        (3u32, 0u32),
        (3, 2),
        (3, 4),
        (3, u32::MAX),
        (u32::MAX, 3),
        (0, 3),
    ] {
        for st in [0u8, 2, 3] {
            let s = state_blob(
                5,
                9,
                1,
                &[Entry {
                    state: st,
                    fence: 0,
                    reservation: 0,
                    lease: 0,
                    purge: now + 9,
                    payload_len: plen,
                    bytes_len: len,
                    ..reserved(now)
                }
                .encode()],
            );
            m.case(
                &format!("state payload_len={plen} bytes_len={len} state={st}"),
                &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
            );
        }
    }
    for t in [0u64, 1, now, u64::MAX / 2, u64::MAX - 1, u64::MAX] {
        for st in 0..6u8 {
            let s = state_blob(5, 9, 1, &[in_state(st, t).encode()]);
            m.case(
                &format!("state times={t} state={st}"),
                &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
            );
        }
    }
    let s = state_blob(5, 9, 2, &[ready(7, 2), ready(7, 3)]);
    m.case(
        "state duplicate job id",
        &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
    );
    let s = state_blob(5, 9, 2, &[ready(7, 2), ready(8, 2)]);
    m.case(
        "state duplicate seq",
        &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
    );
    let mut s = good.clone();
    s.extend([0; 5]);
    m.case(
        "state trailing bytes",
        &one(&snap(10), snap_file(0, 10, s.len() as u64, &s)),
    );
    // 4. WAL header and record fields, valid checksum.
    let p1 = push_rec(1, now);
    let pl = p1.encode_payload();
    for v in [0u8, 2, 255] {
        m.case(
            &format!("record version={v}"),
            &one(
                &wal(1),
                wal_file(&[wal_record(v, 1, 0, 1, 1, &pl, pl.len() as u32)]),
            ),
        );
    }
    for t in 0..=255u8 {
        m.case(
            &format!("record type={t} with a push payload"),
            &one(
                &wal(1),
                wal_file(&[wal_record(1, t, 0, 1, 1, &pl, pl.len() as u32)]),
            ),
        );
        m.case(
            &format!("record type={t} with an empty payload"),
            &one(&wal(1), wal_file(&[wal_record(1, t, 0, 1, 1, &[], 0)])),
        );
    }
    for s in [1u16, u16::MAX] {
        m.case(
            &format!("record shard={s}"),
            &one(
                &wal(1),
                wal_file(&[wal_record(1, 1, s, 1, 1, &pl, pl.len() as u32)]),
            ),
        );
    }
    let bound = solid_engine_core::config::MAX_CLAIM_RESPONSE_MAX_BYTES as u32 + 4096;
    for l in [
        0,
        pl.len() as u32 - 1,
        pl.len() as u32 + 1,
        bound - 1,
        bound,
        bound + 1,
        u32::MAX - 36,
        u32::MAX - 1,
        u32::MAX,
    ] {
        m.case(
            &format!("record declared_len={l}"),
            &one(&wal(1), wal_file(&[wal_record(1, 1, 0, 1, 1, &pl, l)])),
        );
    }
    for q in [0u64, 2, 1 << 63, u64::MAX - 1, u64::MAX] {
        m.case(
            &format!("record seq={q} name=1"),
            &one(&wal(1), wal_file(&[enc(q, &p1)])),
        );
        m.case(
            &format!("record seq={q} name={q}"),
            &one(&wal(q), wal_file(&[enc(q, &p1)])),
        );
        let mut f = one(
            &snap(q.wrapping_sub(1)),
            snap_file(0, q.wrapping_sub(1), good.len() as u64, &good),
        );
        f.insert(wal(q), wal_file(&[enc(q, &p1)]));
        m.case(
            &format!("snapshot at {} then record seq={q}", q.wrapping_sub(1)),
            &f,
        );
    }
    for id in [0u128, u128::MAX] {
        m.case(
            &format!("record job_id={id:x}"),
            &one(&wal(1), wal_file(&[enc(1, &push_rec(id, now))])),
        );
    }
    for t in [0u64, 1, u64::MAX / 2, u64::MAX - 1, u64::MAX] {
        let claim = Record::Claim {
            job_id: 1,
            reservation_id: 1,
            fencing_token: 1 << 32,
            lease_deadline: t,
        };
        let push = Record::Push {
            job_id: 1,
            channel_id: 1,
            priority: 0,
            max_attempts: 2,
            created_at: t,
            scheduled_at: t,
            payload: vec![1; 3],
        };
        for (l, recs) in [
            ("push", vec![push.clone()]),
            ("claim", vec![p1.clone(), claim.clone()]),
            (
                "extend",
                vec![
                    p1.clone(),
                    claim.clone(),
                    Record::Extend {
                        job_id: 1,
                        lease_deadline: t,
                    },
                ],
            ),
            (
                "ack",
                vec![p1.clone(), claim.clone(), Record::Ack { job_id: 1, at: t }],
            ),
            (
                "retry",
                vec![
                    p1.clone(),
                    claim.clone(),
                    Record::Retry {
                        job_id: 1,
                        at: t,
                        scheduled_at: t,
                    },
                ],
            ),
            (
                "dead",
                vec![p1.clone(), claim.clone(), Record::Dead { job_id: 1, at: t }],
            ),
            (
                "cancel",
                vec![p1.clone(), Record::Cancel { job_id: 1, at: t }],
            ),
            (
                "push-ack",
                vec![
                    push.clone(),
                    claim.clone(),
                    Record::Ack { job_id: 1, at: t },
                ],
            ),
        ] {
            let f = one(
                &wal(1),
                wal_file(
                    &recs
                        .iter()
                        .enumerate()
                        .map(|(i, r)| enc(i as u64 + 1, r))
                        .collect::<Vec<_>>(),
                ),
            );
            m.case(&format!("times={t} {l}"), &f);
        }
    }
    // 5. Impossible histories with valid framing.
    let claim = Record::Claim {
        job_id: 1,
        reservation_id: 1,
        fencing_token: 1 << 32,
        lease_deadline: now + 5,
    };
    for (l, recs) in [
        ("claim unknown job", vec![claim.clone()]),
        ("ack unknown job", vec![Record::Ack { job_id: 1, at: now }]),
        (
            "ack unclaimed job",
            vec![p1.clone(), Record::Ack { job_id: 1, at: now }],
        ),
        (
            "retry unclaimed job",
            vec![
                p1.clone(),
                Record::Retry {
                    job_id: 1,
                    at: now,
                    scheduled_at: now,
                },
            ],
        ),
        (
            "extend unclaimed job",
            vec![
                p1.clone(),
                Record::Extend {
                    job_id: 1,
                    lease_deadline: now,
                },
            ],
        ),
        (
            "dead unclaimed job",
            vec![p1.clone(), Record::Dead { job_id: 1, at: now }],
        ),
        ("push twice", vec![p1.clone(), p1.clone()]),
        (
            "claim twice",
            vec![p1.clone(), claim.clone(), claim.clone()],
        ),
        (
            "ack twice",
            vec![
                p1.clone(),
                claim.clone(),
                Record::Ack { job_id: 1, at: now },
                Record::Ack { job_id: 1, at: now },
            ],
        ),
        (
            "cancel twice",
            vec![
                p1.clone(),
                Record::Cancel { job_id: 1, at: now },
                Record::Cancel { job_id: 1, at: now },
            ],
        ),
        (
            "exact push without registry",
            vec![Record::PushExact {
                job_id: 1,
                channel: ChannelRef::exact(1).unwrap(),
                priority: 0,
                max_attempts: 1,
                created_at: now,
                scheduled_at: now,
                payload: vec![],
            }],
        ),
    ] {
        m.case(
            &format!("history: {l}"),
            &one(
                &wal(1),
                wal_file(
                    &recs
                        .iter()
                        .enumerate()
                        .map(|(i, r)| enc(i as u64 + 1, r))
                        .collect::<Vec<_>>(),
                ),
            ),
        );
    }
    for l in 0..45usize {
        let b = wal_file(&[enc(1, &p1)]);
        m.case(
            &format!("single-record segment truncated to {l}"),
            &one(&wal(1), b[..l].to_vec()),
        );
    }
    m.case("empty directory", &Files::new());
    let _ = fs::remove_dir_all(&m.root);
    writeln!(m.out, "cases\t{}", m.n).unwrap();
    m.out
}

fn push_rec(id: u128, now: u64) -> Record {
    Record::Push {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 2,
        created_at: now,
        scheduled_at: now,
        payload: vec![1; 3],
    }
}

// ------------------------------------------------------------------------------------------------ wire frames and seeds

fn frames() -> Vec<(String, Vec<u8>)> {
    let r = Reservation {
        job_id: 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10,
        reservation_id: 77,
        fencing_token: 5 << 32 | 9,
    };
    let ex = ChannelRef::exact(3).unwrap();
    let p = |n: usize| PushRequest {
        job_id: 42 + n as u128,
        channel_id: 7,
        priority: 2,
        max_attempts: 3,
        delay_ms: 1500,
        partition_key: b"key".to_vec(),
        payload: vec![n as u8; n],
    };
    let reqs = vec![
        Request::Ping,
        Request::Auth(b"secret".to_vec()),
        Request::PushJob(p(5)),
        Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 1000,
            wait_ms: 50,
        },
        Request::AckJob(r),
        Request::NackJob {
            reservation: r,
            kind: NackKind::Fail,
        },
        Request::NackJob {
            reservation: r,
            kind: NackKind::Retry { delay_ms: None },
        },
        Request::NackJob {
            reservation: r,
            kind: NackKind::Retry { delay_ms: Some(9) },
        },
        Request::ExtendLease {
            reservation: r,
            lease_ms: 2000,
        },
        Request::GetJob { job_id: 42 },
        Request::CancelJob { job_id: 42 },
        Request::WaitForJob {
            channel_id: 1,
            timeout_ms: 100,
        },
        Request::GetQueueStats { channel_id: None },
        Request::GetQueueStats {
            channel_id: Some(4),
        },
        Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 1000,
            max: 16,
            wait_ms: 5,
        },
        Request::AckBatch(vec![r, r]),
        Request::PushBatch(vec![p(0), p(3)]),
        Request::Subscribe {
            channel_id: 1,
            lease_ms: 1000,
            credits: 32,
        },
        Request::Credit { credits: 4 },
        Request::BindExactInstance { instance: 0xABCD },
        Request::SubscribeExact {
            channel: ex,
            lease_ms: 1000,
            credits: 3,
        },
        Request::GetCapabilities,
        Request::ResolveChannel {
            name: "billing".into(),
        },
        Request::CreateChannel {
            name: "émission/été".into(),
        },
        Request::PushJobExact {
            channel: ex,
            req: PushRequest {
                channel_id: 0,
                ..p(4)
            },
        },
        Request::PushBatchExact {
            channel: ex,
            reqs: vec![PushRequest {
                channel_id: 0,
                ..p(1)
            }],
        },
        Request::ClaimNextJobExact {
            channel: ex,
            lease_ms: 5,
            wait_ms: 6,
        },
        Request::ClaimBatchExact {
            channel: ex,
            lease_ms: 5,
            max: 2,
            wait_ms: 6,
        },
        Request::GetJobExact {
            channel: ex,
            job_id: 42,
        },
        Request::CancelJobExact {
            channel: ex,
            job_id: 42,
        },
        Request::GetQueueStatsExact { channel: ex },
    ];
    let cj = ClaimedJob {
        job_id: 42,
        reservation_id: 7,
        fencing_token: 8,
        lease_deadline: 9,
        attempts: 1,
        payload: vec![1, 2, 3],
    };
    let jv = JobView {
        job_id: 42,
        channel_id: 7,
        state: JobState::Claimed,
        priority: 2,
        attempts: 1,
        max_attempts: 3,
        fencing_token: 8,
        lease_deadline: 9,
        scheduled_at: 10,
        created_at: 11,
        payload_length: 3,
    };
    let jr = JobViewRef {
        job_id: 42,
        channel: ex,
        state: JobState::Ready,
        priority: 2,
        attempts: 1,
        max_attempts: 3,
        fencing_token: 8,
        lease_deadline: 9,
        scheduled_at: 10,
        created_at: 11,
        payload_length: 3,
    };
    let err = EngineError::new(
        ErrorCode::StaleReservation,
        "reservation is no longer active",
    );
    let po = PushOutcome {
        job_id: 42,
        duplicate: true,
    };
    let resps = vec![
        (
            24,
            Response::Capabilities(Capabilities {
                proto_version: 1,
                instance: 0xABCD,
                entries: vec![CapabilityEntry {
                    id: 1,
                    status: 1,
                    value: 2,
                }],
            }),
        ),
        (17, Response::Subscribed),
        (1, Response::Pong),
        (2, Response::Authed),
        (3, Response::Push(po)),
        (4, Response::Claim(None)),
        (4, Response::Claim(Some(cj.clone()))),
        (5, Response::Ack),
        (6, Response::Nack),
        (7, Response::ExtendLease { lease_deadline: 99 }),
        (8, Response::Job(jv)),
        (8, Response::JobExact(jr)),
        (9, Response::Cancel),
        (10, Response::Wait { available: true }),
        (
            11,
            Response::Stats(Stats {
                ready: 1,
                claimed: 2,
                scheduled: 3,
                completed: 4,
                dead: 5,
                cancelled: 6,
                pushed: 7,
                claims: 8,
                acks: 9,
                nacks: 10,
                lease_expirations: 11,
            }),
        ),
        (12, Response::ClaimBatch(vec![cj.clone(), cj.clone()])),
        (13, Response::AckBatch(vec![None, Some(err.clone())])),
        (14, Response::PushBatch(vec![Ok(po), Err(err.clone())])),
        (17, Response::Dispatch(vec![cj])),
        (
            25,
            Response::Channel {
                channel: ex,
                created: true,
            },
        ),
        (3, Response::Error(err)),
        (
            3,
            Response::Error(EngineError::not_executed(ErrorCode::BadRequest, "nope")),
        ),
        (3, Response::Bound),
    ];
    let mut out = vec![];
    for (i, q) in reqs.iter().enumerate() {
        let mut b = vec![];
        append_frame(&mut b, &q.to_frame(1000 + i as u64));
        let f = read_frame(&mut &b[..], 1 << 20).unwrap();
        assert_eq!(
            &Request::decode(f.msg_type, &f.body).unwrap(),
            q,
            "request round trip"
        );
        out.push((format!("request {:02} type {}", i, q.msg_type()), b));
    }
    for (i, (t, p)) in resps.iter().enumerate() {
        let mut b = vec![];
        append_frame(&mut b, &p.to_frame(*t, 2000 + i as u64));
        out.push((format!("response {i:02}"), b));
    }
    out
}

/// Inputs of the target `migration_start` for a directory of two shards, if both journals are whole: as it is, then as if the last migration had
/// been interrupted before each of its last steps.
fn migrated(data: &Path) -> Option<Vec<Vec<u8>>> {
    let whole = |shard: usize| fs::read(data.join(format!("shard-{shard}/wal-{:020}.log", 1)));
    let routes = fs::read(data.join("ROUTES")).ok()?;
    let (first, second) = (whole(0).ok()?, whole(1).ok()?);
    // Records that follow the last `ACTIVATE` or `RELEASE`.
    let later = |journal: &[u8]| {
        let kinds = record_bounds(journal)
            .into_iter()
            .map(|(s, _)| journal[s + 5]);
        u8::try_from(kinds.rev().position(|kind| kind >= 14)?).ok()
    };
    let (a, b) = (later(&first)?, later(&second)?);
    let (records, first, second) = (&routes[24..], &first[8..], &second[8..]);
    let length = |content: &[u8]| u16::try_from(content.len()).ok();
    let lengths = [length(records)?, length(first)?].map(u16::to_le_bytes);
    let cuts = [
        [0, 0, 0],
        [0, a, b],
        [1, a, b],
        [1, a + 1, b],
        [1, a, b + 1],
        [1, a + 1, b + 1],
        [2, a + 1, b + 1],
    ];
    let input = |cut: [u8; 3]| [&cut, lengths.as_flattened(), records, first, second].concat();
    Some(cuts.map(input).to_vec())
}

fn seeds(out: &Path, from: &Path) {
    let put = |t: &str, n: String, b: &[u8]| {
        fs::create_dir_all(out.join(t)).unwrap();
        fs::write(out.join(t).join(n), b).unwrap();
    };
    let mut k = 0;
    let mut stack = vec![from.to_path_buf()];
    while let Some(d) = stack.pop() {
        for b in migrated(&d).into_iter().flatten() {
            k += 1;
            put("migration_start", format!("directory{k}"), &b);
        }
        for e in fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            let n = p.file_name().unwrap().to_string_lossy().into_owned();
            if p.is_dir() {
                stack.push(p);
            } else if n.starts_with("wal-") && n.ends_with(".log") {
                let b = fs::read(&p).unwrap();
                k += 1;
                put("wal_segment", format!("seg{k}"), &b[..b.len().min(6000)]);
                for (i, (s, e)) in record_bounds(&b).into_iter().enumerate().take(12) {
                    // Raw payload form decoded by the target: type byte then payload.
                    let mut x = vec![b[s + 5]];
                    x.extend(&b[s + 32..e - 4]);
                    put("wal_segment", format!("rec{k}-{i}"), &x);
                    let mut one = WAL_MAGIC.to_vec();
                    one.extend(&b[s..e]);
                    put("wal_segment", format!("one{k}-{i}"), &one);
                }
            } else if n.starts_with("snap-") && n.ends_with(".snap") {
                let b = fs::read(&p).unwrap();
                k += 1;
                if b.len() <= 60_000 {
                    put("snapshot_file", format!("snap{k}"), &b);
                    put("snapshot_file", format!("state{k}"), &b[26..b.len() - 4]);
                }
            } else if n == "ROUTES" {
                put("routes_file", n, &fs::read(&p).unwrap());
            }
        }
    }
    let now = T0;
    for st in 0..6u8 {
        let s = state_blob(5, 9, 1, &[in_state(st, now).encode()]);
        put("snapshot_file", format!("small-state{st}"), &s);
        put(
            "snapshot_file",
            format!("small-file{st}"),
            &snap_file(0, 10, s.len() as u64, &s),
        );
    }
    let mut all = vec![];
    for (i, (_, b)) in frames().into_iter().enumerate() {
        put("protocol_frame", format!("frame{i:02}"), &b);
        let f = read_frame(&mut &b[..], 1 << 20).unwrap();
        let mut x = vec![f.msg_type];
        x.extend(&f.body);
        put("protocol_frame", format!("body{i:02}"), &x);
        all.extend(b);
    }
    put("protocol_frame", "stream".into(), &all);
}

// ------------------------------------------------------------------------------------------------ command line

fn main() {
    let a = Args(std::env::args().skip(1).collect());
    let p = |i: usize| PathBuf::from(&a.0[i]);
    match a.0[0].as_str() {
        "gen" => generate(None, &p(1), &a),
        "cont" => generate(Some(&p(1)), &p(2), &a),
        "dump" => print!("{}", dump(&p(1), &a)),
        "matrix" => print!("{}", matrix(&p(1), &a)),
        "craft" => print!("{}", craft(&a)),
        "frames" => frames().iter().for_each(|(n, b)| {
            println!(
                "{n} {}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            )
        }),
        "seeds" => seeds(&p(1), Path::new(a.get("from").unwrap())),
        c => panic!("unknown command {c}"),
    }
}
