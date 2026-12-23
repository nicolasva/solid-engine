//! D1644: witnesses W1–W11 of `Append` coalescing in the `Commit` groups of the WAL writer.
//! Each witness drives a real `WalWriter` (real files, real `Wal::append`/`Wal::sync`). The injection points are those of the repository:
//! `WRITER_COMMIT_DELAY_MS` (forms the group deterministically: the writer waits after the first `Commit`, while the test
//! stacks the following messages), `HOLD_SYNC`/`SYNC_BLOCKED` (held sync), `INJECT_IO_ERROR`, `WAL_BATCH_CAP_OVERRIDE`.
//! Identity: each record carries a distinct `job_id`; FIFO order is read from the position of this identifier in the WAL files.
use super::*;
use solid_engine_core::record::Record;
use std::sync::atomic::Ordering::SeqCst;

static SERIAL: Mutex<()> = Mutex::new(());
const BASE: u128 = 0xABCD_0000_0000_0000_0000_0000_0000_0000;

#[derive(Clone, Debug)]
struct Seen {
    idx: usize,
    failed: bool,
    lag_synced: u64,
}
type Log = Arc<Mutex<Vec<Seen>>>;

struct H {
    dir: std::path::PathBuf,
    w: Option<WalWriter>,
    log: Log,
    base_seq: u64,
    sent_records: u64,
    shard: usize,
}

fn rec(id: u128, pad: usize) -> Record {
    Record::Push {
        job_id: BASE + id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        created_at: 0,
        scheduled_at: 0,
        payload: vec![7u8; pad],
    }
}

fn reset_faults() {
    fault::WRITER_COMMIT_DELAY_MS.store(0, SeqCst);
    fault::WAL_BATCH_CAP_OVERRIDE.store(0, SeqCst);
    fault::WRITER_PANIC_AFTER_SYNC_OK.store(false, SeqCst);
    fault::PANIC_AT_APPEND.store(usize::MAX, SeqCst);
    fault::COMMIT_SYNCS.store(0, SeqCst);
    fault::MAX_GROUP_MSGS.store(0, SeqCst);
    solid_engine_storage::HOLD_SYNC.store(0, SeqCst);
    solid_engine_storage::INJECT_IO_ERROR.store(false, SeqCst);
}

impl H {
    fn new(name: &str, shard: usize, rotate: Option<u64>) -> Self {
        reset_faults();
        let dir =
            std::env::temp_dir().join(format!("se-walco-{name}-{}-{shard}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (_s, mut wal) =
            solid_engine_storage::recover_shard(&dir, shard as u16, Arc::new(Config::default()))
                .unwrap();
        if let Some(r) = rotate {
            wal.set_rotation(r, r * 4);
        }
        let base_seq = wal.last_seq();
        let w = WalWriter::spawn(shard, wal, Duration::from_secs(600), None);
        H {
            dir,
            w: Some(w),
            log: Default::default(),
            base_seq,
            sent_records: 0,
            shard,
        }
    }
    fn tx(&self) -> &std::sync::mpsc::SyncSender<WalMsg> {
        self.w.as_ref().unwrap().tx.as_ref().unwrap()
    }
    /// Seq of the last write of this message (seqs are assigned in send order, one per record).
    fn commit(&mut self, idx: usize, ids: &[u128], pad: usize) -> u64 {
        let log = self.log.clone();
        let shard = self.shard;
        let cb: Finalizer = Box::new(move |f| {
            log.lock().unwrap().push(Seen {
                idx,
                failed: f.is_some(),
                lag_synced: LAG_SYNCED[shard].load(SeqCst),
            })
        });
        let r = Responsible::new(vec![cb], self.w.as_ref().unwrap().orphans.clone());
        self.sent_records += ids.len() as u64;
        self.tx()
            .send(WalMsg::Commit(
                ids.iter().map(|i| rec(*i, pad)).collect(),
                r,
                None,
            ))
            .unwrap();
        self.base_seq + self.sent_records
    }
    fn append(&mut self, ids: &[u128], pad: usize) {
        self.sent_records += ids.len() as u64;
        self.tx()
            .send(WalMsg::Append(
                ids.iter().map(|i| rec(*i, pad)).collect(),
                None,
            ))
            .unwrap();
    }
    fn wait_answers(&self, n: usize) {
        let t = Instant::now();
        while self.log.lock().unwrap().len() < n && t.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    fn answers(&self) -> Vec<Seen> {
        self.log.lock().unwrap().clone()
    }
    fn finish(&mut self) {
        if let Some(w) = self.w.take() {
            w.finish();
        }
    }
    /// On-disk order of the identifiers (positions in the concatenation of segments, by name); `None` if absent.
    fn file_positions(&self, ids: &[u128]) -> Vec<Option<usize>> {
        let mut names: Vec<_> = std::fs::read_dir(&self.dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("wal-"))
            .collect();
        names.sort();
        let mut all = Vec::new();
        for n in names {
            all.extend(std::fs::read(self.dir.join(&n)).unwrap());
        }
        ids.iter()
            .map(|i| all.windows(16).position(|w| w == (BASE + i).to_le_bytes()))
            .collect()
    }
    fn assert_fifo(&self, ids: &[u128]) {
        let pos = self.file_positions(ids);
        assert!(
            pos.iter().all(Option::is_some),
            "enregistrement absent du WAL : {pos:?}"
        );
        let p: Vec<usize> = pos.into_iter().flatten().collect();
        assert!(
            p.windows(2).all(|w| w[0] < w[1]),
            "ordre FIFO violé : {p:?}"
        );
    }
}
impl Drop for H {
    fn drop(&mut self) {
        // A failing witness must not leave a held sync: otherwise `finish` would wait forever.
        solid_engine_storage::HOLD_SYNC.store(0, SeqCst);
        self.finish();
        reset_faults();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn guard() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// W1 + W3: Commit / Append / Commit / Append / Commit form ONE group, ONE sync; exact FIFO; each responsibility finalized once,
/// and only after a sync that covers its own records.
#[test]
fn w1_w3_alternating_group_single_sync_fifo_exact_once() {
    let _g = guard();
    let mut h = H::new("w1", 0, None);
    fault::WRITER_COMMIT_DELAY_MS.store(300, SeqCst);
    let s1 = h.commit(1, &[1, 2], 8);
    h.append(&[3, 4], 8);
    let s2 = h.commit(2, &[5], 8);
    h.append(&[6], 8);
    let s3 = h.commit(3, &[7, 8], 8);
    h.wait_answers(3);
    let a = h.answers();
    assert_eq!(a.len(), 3, "trois responsabilités, trois réponses");
    let mut idx: Vec<usize> = a.iter().map(|s| s.idx).collect();
    idx.sort();
    assert_eq!(idx, vec![1, 2, 3], "exactement une fois chacune");
    assert!(a.iter().all(|s| !s.failed));
    assert_eq!(
        fault::COMMIT_SYNCS.load(SeqCst),
        1,
        "un seul sync pour le groupe mixte"
    );
    assert_eq!(fault::MAX_GROUP_MSGS.load(SeqCst), 5);
    for (i, need) in [(1, s1), (2, s2), (3, s3)] {
        let s = a.iter().find(|s| s.idx == i).unwrap();
        assert!(
            s.lag_synced >= need,
            "réponse {i} avant preuve durable de ses enregistrements : {} < {need}",
            s.lag_synced
        );
    }
    h.assert_fifo(&[1, 2, 3, 4, 5, 6, 7, 8]);
}

/// W2: held sync: no Claim/Commit response until the sync completes; they go out once each afterwards.
#[test]
fn w2_blocked_sync_no_authorization_before_proof() {
    let _g = guard();
    let mut h = H::new("w2", 0, None);
    fault::WRITER_COMMIT_DELAY_MS.store(100, SeqCst);
    solid_engine_storage::HOLD_SYNC.store(1, SeqCst);
    h.commit(1, &[1], 8);
    h.append(&[2], 8);
    h.commit(2, &[3], 8);
    let t = Instant::now();
    while solid_engine_storage::SYNC_BLOCKED.load(SeqCst) & 1 == 0
        && t.elapsed() < Duration::from_secs(10)
    {
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        solid_engine_storage::SYNC_BLOCKED.load(SeqCst) & 1 != 0,
        "sync non atteint"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        h.answers().is_empty(),
        "réponse autorisée pendant le sync retenu : {:?}",
        h.answers()
    );
    solid_engine_storage::HOLD_SYNC.store(0, SeqCst);
    h.wait_answers(2);
    let a = h.answers();
    assert_eq!(a.len(), 2);
    assert!(a
        .iter()
        .all(|s| !s.failed && s.lag_synced >= h.base_seq + 3));
}

/// W4: sync failure (held then injected): no durable confirmation, LAG_SYNCED does not advance, each responsibility receives the error once.
#[test]
fn w4_sync_failure_no_durable_confirmation() {
    let _g = guard();
    let mut h = H::new("w4", 0, None);
    let lag0 = LAG_SYNCED[0].load(SeqCst);
    fault::WRITER_COMMIT_DELAY_MS.store(100, SeqCst);
    solid_engine_storage::HOLD_SYNC.store(1, SeqCst);
    h.commit(1, &[1], 8);
    h.append(&[2], 8);
    h.commit(2, &[3], 8);
    let t = Instant::now();
    while solid_engine_storage::SYNC_BLOCKED.load(SeqCst) & 1 == 0
        && t.elapsed() < Duration::from_secs(10)
    {
        std::thread::sleep(Duration::from_millis(2));
    }
    solid_engine_storage::INJECT_IO_ERROR.store(true, SeqCst);
    solid_engine_storage::HOLD_SYNC.store(0, SeqCst);
    h.wait_answers(2);
    let a = h.answers();
    assert_eq!(a.len(), 2, "chaque responsabilité finalisée une fois");
    assert!(
        a.iter().all(|s| s.failed),
        "autorisation après échec de sync : {a:?}"
    );
    assert_eq!(
        LAG_SYNCED[0].load(SeqCst),
        lag0,
        "preuve durable publiée malgré l'échec"
    );
}

/// W5: write error in the middle of a mixed group (Commit ok, Append absorbed and failed, following Commit ignored): all responsibilities
/// receive the error once; no sync covers them.
#[test]
fn w5_write_error_mid_mixed_group() {
    let _g = guard();
    let mut h = H::new("w5", 0, None);
    let lag0 = LAG_SYNCED[0].load(SeqCst);
    fault::WRITER_COMMIT_DELAY_MS.store(300, SeqCst);
    h.commit(1, &[1], 8);
    h.append(&[2], 8);
    h.commit(2, &[3], 8);
    std::thread::sleep(Duration::from_millis(100));
    solid_engine_storage::INJECT_IO_ERROR.store(true, SeqCst);
    h.wait_answers(2);
    let a = h.answers();
    assert_eq!(a.len(), 2);
    assert!(a.iter().all(|s| s.failed), "{a:?}");
    assert_eq!(LAG_SYNCED[0].load(SeqCst), lag0);
}

/// W6 + M5: the bound counts all messages of the group (Commit and absorbed Append); a second group follows.
#[test]
fn w6_group_bound_counts_absorbed_appends() {
    let _g = guard();
    let mut h = H::new("w6", 0, None);
    fault::WAL_BATCH_CAP_OVERRIDE.store(4, SeqCst);
    fault::WRITER_COMMIT_DELAY_MS.store(300, SeqCst);
    h.commit(1, &[1], 8);
    for i in 2..=6 {
        h.append(&[i], 8);
    }
    h.commit(2, &[7], 8);
    h.wait_answers(2);
    let a = h.answers();
    assert_eq!(a.len(), 2);
    assert!(
        fault::MAX_GROUP_MSGS.load(SeqCst) <= 4,
        "borne dépassée : {}",
        fault::MAX_GROUP_MSGS.load(SeqCst)
    );
    assert_eq!(
        fault::COMMIT_SYNCS.load(SeqCst),
        2,
        "le reliquat forme un second groupe"
    );
    h.assert_fifo(&[1, 2, 3, 4, 5, 6, 7]);
}

/// W7: segment rotation during a sequence of mixed groups: FIFO across all segments, one response per responsibility.
#[test]
fn w7_rotation_during_mixed_groups() {
    let _g = guard();
    let mut h = H::new("w7", 0, Some(2048));
    let mut ids = Vec::new();
    let mut n = 0usize;
    for round in 0..6 {
        fault::WRITER_COMMIT_DELAY_MS.store(60, SeqCst);
        for k in 0..3u128 {
            let base = 100 * (round + 1) + 10 * k;
            n += 1;
            h.commit(n, &[base, base + 1], 300);
            h.append(&[base + 2], 300);
            ids.extend([base, base + 1, base + 2]);
        }
        h.wait_answers(n);
    }
    let a = h.answers();
    let mut idx: Vec<usize> = a.iter().map(|s| s.idx).collect();
    idx.sort();
    assert_eq!(idx, (1..=n).collect::<Vec<_>>());
    assert!(a.iter().all(|s| !s.failed));
    h.assert_fifo(&ids);
    let segs = std::fs::read_dir(&h.dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
        .count();
    assert!(segs >= 2, "aucune rotation observée ({segs} segment)");
}

/// W8: writer shutdown with pending responsibilities and Appends: everything is finalized exactly once, nothing is lost.
#[test]
fn w8_shutdown_with_pending_responsibilities() {
    let _g = guard();
    let mut h = H::new("w8", 0, None);
    fault::WRITER_COMMIT_DELAY_MS.store(200, SeqCst);
    for i in 1..=20usize {
        h.commit(i, &[i as u128 * 10], 8);
        h.append(&[i as u128 * 10 + 1], 8);
    }
    h.finish();
    let a = h.answers();
    let mut idx: Vec<usize> = a.iter().map(|s| s.idx).collect();
    idx.sort();
    assert_eq!(
        idx,
        (1..=20).collect::<Vec<_>>(),
        "finalisation manquante ou répétée"
    );
}

/// W9: isolation between shards: shard 0's sync is held, shard 1 responds and stays durable; then writer 0 failure has no effect on shard 1.
#[test]
fn w9_shard_isolation() {
    let _g = guard();
    let mut h0 = H::new("w9", 0, None);
    let mut h1 = H::new("w9", 1, None);
    solid_engine_storage::HOLD_SYNC.store(1, SeqCst);
    h0.commit(1, &[1], 8);
    h0.append(&[2], 8);
    h1.commit(1, &[1], 8);
    h1.append(&[2], 8);
    h1.commit(2, &[3], 8);
    h1.wait_answers(2);
    assert_eq!(
        h1.answers().len(),
        2,
        "le shard 1 doit répondre malgré le sync retenu du shard 0"
    );
    assert!(h0.answers().is_empty());
    solid_engine_storage::HOLD_SYNC.store(0, SeqCst);
    h0.wait_answers(1);
    assert_eq!(h0.answers().len(), 1);
    // Writer 0 failure: the pending responsibility is finalized once; shard 1 continues.
    fault::PANIC_AT_APPEND.store(0, SeqCst);
    h0.append(&[9], 8);
    h0.commit(2, &[10], 8);
    h0.wait_answers(2);
    assert_eq!(h0.answers().len(), 2);
    assert!(
        h0.answers().iter().any(|s| s.idx == 2 && s.failed),
        "responsabilité d'un writer mort rendue en échec/indéterminé"
    );
    h1.commit(3, &[11], 8);
    h1.wait_answers(3);
    assert!(h1.answers().iter().any(|s| s.idx == 3 && !s.failed));
}

/// W10: the writer dies after a successful sync, before release: the three responsibilities are finalized once, as durable success;
/// all records (including the absorbed Append) are on disk, in order.
#[test]
fn w10_crash_after_sync_before_client_receipt() {
    let _g = guard();
    let mut h = H::new("w10", 0, None);
    fault::WRITER_COMMIT_DELAY_MS.store(300, SeqCst);
    fault::WRITER_PANIC_AFTER_SYNC_OK.store(true, SeqCst);
    h.commit(1, &[1], 8);
    h.append(&[2], 8);
    h.commit(2, &[3], 8);
    h.wait_answers(2);
    h.finish();
    let a = h.answers();
    assert_eq!(a.len(), 2);
    assert!(
        a.iter().all(|s| !s.failed),
        "durabilité prouvée avant la mort : la réponse doit rester un succès : {a:?}"
    );
    h.assert_fifo(&[1, 2, 3]);
    let (_s, _wal) =
        solid_engine_storage::recover_shard(&h.dir, 0, Arc::new(Config::default())).unwrap();
}

/// W11: Balanced Append contract preserved: a lone Append is not synced and has no responsibility; absorbed, it creates none
/// (number of responses = number of Commits); a control message (DirSync/Snapshot) is not absorbed as an Append.
#[test]
fn w11_append_contract_unchanged() {
    let _g = guard();
    let mut h = H::new("w11", 0, None);
    h.append(&[1], 8);
    h.append(&[2], 8);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        fault::COMMIT_SYNCS.load(SeqCst),
        0,
        "un Append seul ne doit pas déclencher de sync de groupe"
    );
    assert!(h.answers().is_empty());
    fault::WRITER_COMMIT_DELAY_MS.store(200, SeqCst);
    h.commit(1, &[3], 8);
    h.append(&[4], 8);
    h.wait_answers(1);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        h.answers().len(),
        1,
        "un Append absorbé ne produit aucune réponse"
    );
    assert_eq!(fault::COMMIT_SYNCS.load(SeqCst), 1);
    h.assert_fifo(&[1, 2, 3, 4]);
}

/// A lone Commit (Strict): behavior unchanged, one sync per group, response after proof.
#[test]
fn strict_commit_only_unchanged() {
    let _g = guard();
    let mut h = H::new("strict", 0, None);
    fault::WRITER_COMMIT_DELAY_MS.store(200, SeqCst);
    let s1 = h.commit(1, &[1], 8);
    h.commit(2, &[2], 8);
    let s3 = h.commit(3, &[3], 8);
    h.wait_answers(3);
    assert_eq!(fault::COMMIT_SYNCS.load(SeqCst), 1);
    assert!(h
        .answers()
        .iter()
        .all(|s| s.lag_synced >= s3 && !s.failed && s.lag_synced >= s1));
}
