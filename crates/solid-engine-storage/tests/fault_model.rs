//! camp31: WAL property tests against an independent reference model, with simulated cuts
//! (prefixes, partial writes, bit flips) and injected I/O errors. Sequences are reproducible by seed.
//!
//! `CAMP31_SEEDS` (default 200) and `CAMP31_BASE` (default 0) drive the campaign; each failure cites its seed.

use solid_engine_core::config::Config;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_storage::{recover_shard_at, Wal, INJECT_IO_ERROR};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const MAGIC_LEN: u64 = 8;
// The injection flag is process-global: the tests in this file are serialized.
static SERIAL: Mutex<()> = Mutex::new(());

// Virtual clock: all timestamps passed to the engine and to recovery derive from it, never from the wall
// clock (a suspend or clock jump exceeding the retention of finished jobs would purge the expected jobs).
// Like the injection flag, it is process-global: the tests in this file are serialized.
const T0: u64 = 1_700_000_000_000;
static CLOCK: AtomicU64 = AtomicU64::new(T0);

fn reset_clock() {
    CLOCK.store(T0, Ordering::SeqCst);
}

fn clock_now() -> u64 {
    CLOCK.load(Ordering::SeqCst)
}

fn advance_clock(ms: u64) {
    CLOCK.fetch_add(ms, Ordering::SeqCst);
}

fn recover(dir: &Path) -> std::result::Result<(Shard, Wal), solid_engine_storage::StorageError> {
    let (mut shard, wal) = recover_shard_at(dir, 0, cfg(), clock_now())?;
    shard.set_incarnation(1); // C2.1: explicit transition (rebuilt state is not operational)
    Ok((shard, wal))
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        use std::sync::atomic::AtomicU64;
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "se-camp31-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn files(dir: &Path, prefix: &str) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with(prefix))
        .collect();
    v.sort();
    v
}

fn copy_dir(from: &Path, to: &Path) {
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        fs::copy(e.path(), to.join(e.file_name())).unwrap();
    }
}

/// Reference model: expected state per job, without reusing the engine.
type Model = BTreeMap<u128, JobState>;

/// After recovery, reservations are invalidated: a reserved job becomes ready again.
fn after_recovery(m: &Model) -> Model {
    m.iter()
        .map(|(k, v)| {
            (
                *k,
                if *v == JobState::Claimed {
                    JobState::Ready
                } else {
                    *v
                },
            )
        })
        .collect()
}

fn observed(shard: &mut Shard, upto: u128) -> Model {
    let mut out = Model::new();
    for id in 1..=upto {
        if let Ok(v) = shard.get(id, clock_now()) {
            out.insert(id, v.state);
        }
    }
    out
}

fn push_req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: id.to_le_bytes().to_vec(),
    }
}

/// Journal consistency point: size of the current segment once the operation is written, and expected state.
struct Entry {
    len: u64,
    model: Model,
}

struct Run {
    shard: Shard,
    wal: Wal,
    dir: TempDir,
    model: Model,
    entries: Vec<Entry>,
    synced: usize,
    next_id: u128,
    claims: Vec<ClaimedJob>,
}

impl Run {
    fn seg_len(&self) -> u64 {
        fs::metadata(files(&self.dir.0, "wal-").pop().unwrap())
            .unwrap()
            .len()
    }

    fn new(tag: &str) -> Self {
        let dir = TempDir::new(tag);
        let (shard, wal) = recover(&dir.0).unwrap();
        let mut r = Self {
            shard,
            wal,
            dir,
            model: Model::new(),
            entries: vec![],
            synced: 0,
            next_id: 1,
            claims: vec![],
        };
        r.entries.push(Entry {
            len: r.seg_len(),
            model: Model::new(),
        });
        r
    }

    /// Applies a random operation to the engine and the model, then checks they agree immediately.
    fn op(&mut self, rng: &mut Rng, seed: u64) {
        advance_clock(1);
        let now = clock_now();
        match rng.below(10) {
            0..=3 => {
                let id = self.next_id;
                self.next_id += 1;
                assert!(
                    !self.shard.push(push_req(id), now).unwrap().duplicate,
                    "seed {seed}"
                );
                self.model.insert(id, JobState::Ready);
            }
            4..=6 => {
                let oldest_ready = self
                    .model
                    .iter()
                    .find(|(_, s)| **s == JobState::Ready)
                    .map(|(k, _)| *k);
                let got = self.shard.claim(1, 60_000, now).unwrap();
                assert_eq!(
                    got.as_ref().map(|c| c.job_id),
                    oldest_ready,
                    "seed {seed}: claim FIFO"
                );
                if let Some(c) = got {
                    self.model.insert(c.job_id, JobState::Claimed);
                    self.claims.push(c);
                }
            }
            7 | 8 => {
                if let Some(c) = self.claims.pop() {
                    let r = Reservation {
                        job_id: c.job_id,
                        reservation_id: c.reservation_id,
                        fencing_token: c.fencing_token,
                    };
                    self.shard.ack(r, now).unwrap();
                    self.model.insert(c.job_id, JobState::Completed);
                }
            }
            _ => {
                let id = 1 + rng.below(self.next_id as u64) as u128;
                let expect_ok = self.model.get(&id) == Some(&JobState::Ready);
                let r = self.shard.cancel(id, now);
                assert_eq!(
                    r.is_ok(),
                    expect_ok,
                    "seed {seed}: cancel({id}) vs modèle {:?}",
                    self.model.get(&id)
                );
                if r.is_ok() {
                    self.model.insert(id, JobState::Cancelled);
                }
            }
        }
    }

    /// Writes the operation's journal (applied, queued, written) then, sometimes, syncs it.
    fn persist(&mut self, sync: bool) -> std::io::Result<()> {
        let log = self.shard.take_log();
        self.wal.append(&log)?;
        self.entries.push(Entry {
            len: self.seg_len(),
            model: self.model.clone(),
        });
        if sync {
            self.wal.sync()?;
            self.synced = self.entries.len() - 1;
        }
        Ok(())
    }
}

fn truncated_copy(run: &Run, len: u64, tag: &str) -> TempDir {
    let d = TempDir::new(tag);
    copy_dir(&run.dir.0, &d.0);
    let seg = files(&d.0, "wal-").pop().unwrap();
    OpenOptions::new()
        .write(true)
        .open(seg)
        .unwrap()
        .set_len(len)
        .unwrap();
    d
}

/// Recovers the copy; the result must be exactly the state of the last consistency point contained in the prefix.
fn check_prefix(run: &Run, len: u64, tag: &str, seed: u64) -> TempDir {
    let d = truncated_copy(run, len, tag);
    let want = run
        .entries
        .iter()
        .rev()
        .find(|e| e.len <= len)
        .map(|e| e.model.clone())
        .unwrap_or_default();
    // Q-C10 option A: only a cut on a record boundary is recoverable; any other tail is rejected, bytes left intact.
    if len > MAGIC_LEN && !run.entries.iter().any(|e| e.len == len) {
        let seg = files(&d.0, "wal-").pop().unwrap();
        let before = fs::read(&seg).unwrap();
        assert!(
            recover(&d.0).is_err(),
            "seed {seed} {tag} len={len}: queue douteuse acceptée"
        );
        assert_eq!(
            fs::read(&seg).unwrap(),
            before,
            "seed {seed} {tag} len={len}: octets modifiés"
        );
        return d;
    }
    let (mut shard, _) =
        recover(&d.0).unwrap_or_else(|e| panic!("seed {seed} {tag} len={len}: {e:?}"));
    assert_eq!(
        observed(&mut shard, run.next_id),
        after_recovery(&want),
        "seed {seed} {tag} len={len}"
    );
    d
}

fn one_seed(seed: u64) {
    reset_clock();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut run = Run::new("run");
    let n_ops = 20 + rng.below(60);
    for _ in 0..n_ops {
        match rng.below(40) {
            0 => {
                // Snapshot: the new segment restarts from the current state, already written and synced.
                run.persist(true).unwrap();
                run.wal.snapshot(&run.shard.encode_snapshot()).unwrap();
                run.entries = vec![Entry {
                    len: run.seg_len(),
                    model: run.model.clone(),
                }];
                run.synced = 0;
            }
            1 => {
                // Injected write error: the call fails, the engine would be in failure, nothing is written.
                run.op(&mut rng, seed);
                INJECT_IO_ERROR.store(true, Ordering::SeqCst);
                let r = run.persist(false);
                INJECT_IO_ERROR.store(false, Ordering::SeqCst);
                assert!(
                    r.is_err(),
                    "seed {seed}: l'erreur d'écriture injectée doit être propagée"
                );
                break;
            }
            2 => {
                // Sync error: the write happened, but nothing must be declared durable.
                run.op(&mut rng, seed);
                run.persist(false).unwrap();
                INJECT_IO_ERROR.store(true, Ordering::SeqCst);
                let r = run.wal.sync();
                INJECT_IO_ERROR.store(false, Ordering::SeqCst);
                assert!(
                    r.is_err(),
                    "seed {seed}: l'erreur de fsync injectée doit être propagée"
                );
                break;
            }
            _ => {
                run.op(&mut rng, seed);
                let sync = rng.below(100) < 30;
                run.persist(sync).unwrap();
            }
        }
    }

    let len = run.seg_len();
    let synced_len = run.entries[run.synced].len;

    // SIGKILL: all written content survives the process crash.
    let d = check_prefix(&run, len, "sigkill", seed);
    // Loss of everything not synced (ideal power cut): the synced state is exact.
    check_prefix(&run, synced_len, "synced", seed);
    // Partial writes: cut at arbitrary positions of the current segment.
    for _ in 0..6 {
        let l = MAGIC_LEN + rng.below(len - MAGIC_LEN + 1);
        check_prefix(&run, l, "partial", seed);
    }
    // Cut just before the end and in the middle of the last record.
    for l in [len.saturating_sub(1), len.saturating_sub(5)] {
        if l >= MAGIC_LEN {
            check_prefix(&run, l, "tail", seed);
        }
    }

    // The recovered journal stays appendable and stable across repeated restarts.
    let (mut shard, mut wal) = recover(&d.0).unwrap();
    let mut want = after_recovery(&run.entries.last().unwrap().model);
    let id = run.next_id;
    shard.push(push_req(id), clock_now()).unwrap();
    want.insert(id, JobState::Ready);
    wal.append(&shard.take_log()).unwrap();
    wal.sync().unwrap();
    drop((shard, wal));
    for _ in 0..3 {
        let (mut shard, wal) = recover(&d.0).unwrap();
        assert_eq!(
            observed(&mut shard, id),
            want,
            "seed {seed}: redémarrage répété"
        );
        drop(wal);
    }

    // Bit flip: recovery fails explicitly or falls back to a valid prefix, never to an invented state.
    for _ in 0..4 {
        let d = TempDir::new("flip");
        copy_dir(&run.dir.0, &d.0);
        let seg = files(&d.0, "wal-").pop().unwrap();
        let mut bytes = fs::read(&seg).unwrap();
        if bytes.len() as u64 <= MAGIC_LEN {
            continue;
        }
        let pos = MAGIC_LEN as usize + rng.below(bytes.len() as u64 - MAGIC_LEN) as usize;
        bytes[pos] ^= 1 << rng.below(8);
        fs::write(&seg, bytes).unwrap();
        if let Ok((mut shard, _)) = recover(&d.0) {
            let got = observed(&mut shard, run.next_id);
            let ok = run.entries.iter().any(|e| after_recovery(&e.model) == got);
            assert!(
                ok,
                "seed {seed}: bit flip à {pos} a produit un état hors de tout préfixe valide"
            );
        }
    }
}

fn seeds() -> std::ops::Range<u64> {
    let n: u64 = std::env::var("CAMP31_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let base: u64 = std::env::var("CAMP31_BASE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    base..base + n
}

#[test]
fn wal_matches_reference_model_under_crashes_and_faults() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for seed in seeds() {
        one_seed(seed);
    }
}

fn recovered_at(dir: &Path, upto: u128, now: u64) -> Model {
    let (mut shard, _) = recover_shard_at(dir, 0, cfg(), now).unwrap();
    shard.set_incarnation(1);
    let mut out = Model::new();
    for id in 1..=upto {
        if let Ok(v) = shard.get(id, now) {
            out.insert(id, v.state);
        }
    }
    out
}

/// Purging of finished jobs depends only on the supplied clock: before the deadline the state is intact,
/// at the deadline (and after advancing by more than 60 s) jobs in a terminal state (finished, cancelled) disappear
/// and ready or reserved jobs (made ready again by recovery) remain.
#[test]
fn completed_retention_follows_the_virtual_clock() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    reset_clock();
    let retention = cfg().jobs.completed_retention_ms;
    assert_eq!(
        retention, 60_000,
        "la rétention par défaut sert de référence au test"
    );

    let dir = TempDir::new("retention");
    let (mut shard, mut wal) = recover(&dir.0).unwrap();
    let t0 = clock_now();
    for id in 1..=4 {
        shard.push(push_req(id), t0).unwrap();
    }
    let done = shard.claim(1, 600_000, t0).unwrap().unwrap();
    shard
        .ack(
            Reservation {
                job_id: done.job_id,
                reservation_id: done.reservation_id,
                fencing_token: done.fencing_token,
            },
            t0,
        )
        .unwrap();
    let held = shard.claim(1, 600_000, t0).unwrap().unwrap();
    shard.cancel(4, t0).unwrap();
    wal.append(&shard.take_log()).unwrap();
    wal.sync().unwrap();
    drop((shard, wal));
    assert_eq!((done.job_id, held.job_id), (1, 2));

    let kept = Model::from([
        (1, JobState::Completed),
        (2, JobState::Ready),
        (3, JobState::Ready),
        (4, JobState::Cancelled),
    ]);
    assert_eq!(recovered_at(&dir.0, 4, t0), kept);
    assert_eq!(
        recovered_at(&dir.0, 4, t0 + retention - 1),
        kept,
        "juste avant l'échéance"
    );
    let purged = Model::from([(2, JobState::Ready), (3, JobState::Ready)]);
    assert_eq!(
        recovered_at(&dir.0, 4, t0 + retention),
        purged,
        "à l'échéance"
    );
    assert_eq!(
        recovered_at(&dir.0, 4, t0 + 61_000),
        purged,
        "après une avance simulée de 61 s"
    );
    assert_eq!(
        recovered_at(&dir.0, 4, t0 + 3_600_000),
        purged,
        "après une avance d'une heure"
    );
    // Recovery is replayed from the journal: re-reading at the original instant restores the full state.
    assert_eq!(recovered_at(&dir.0, 4, t0), kept);
}
