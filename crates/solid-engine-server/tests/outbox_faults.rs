//! What the relay of a source learns when a disk is slow, then when it fails. The flags of these faults are global: one test at a time.
mod outbox_common;

use outbox_common::{ask, Site, ORDERS, SHARDS};
use solid_engine_core::outbox::{Admission, Intent, Source};
use solid_engine_core::*;
use solid_engine_server::Engine;
use solid_engine_storage::{HOLD_SYNC, INJECT_IO_ERROR, SYNC_BLOCKED};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{mpsc, Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

static ALONE: Mutex<()> = Mutex::new(());

fn intent(batch: u64, id: u128) -> Intent {
    Intent {
        batch,
        job_id: id,
        channel: ORDERS,
        partition: None,
        priority: 0,
        max_attempts: 1,
        payload: vec![],
        again: false,
    }
}

/// Sends one row in a batch of its own.
fn admit(engine: &Engine, id: u128) -> Result<Admission> {
    let row = intent(engine.sources()[0].source.next_batch(), id);
    let (shard, _) = engine.place(ORDERS, b"", id);
    ask(engine, shard, move |s, now| s.admit_held(row, now))
}

/// A job that a worker has received, from a row of this mark.
fn given(engine: &Engine, id: u128, mark: u64) -> Reservation {
    assert_eq!(admit(engine, id), Ok(Admission::Held));
    let (shard, _) = engine.place(ORDERS, b"", id);
    let release = move |s: &mut shard::Shard, now| s.release_held(id, 0, mark, now);
    assert_eq!(ask(engine, shard, release), Ok(true));
    let job = engine.try_claim(ORDERS.legacy_id().unwrap(), 60_000);
    let job = job.unwrap().unwrap();
    assert_eq!(job.job_id, id);
    Reservation {
        job_id: id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    }
}

/// `n` identifiers of each shard.
fn ids(engine: &Engine, n: usize) -> [Vec<u128>; SHARDS] {
    let of = |shard| (1u128..).filter(move |id| engine.place(ORDERS, b"", *id).0 == shard);
    [of(0).take(n).collect(), of(1).take(n).collect()]
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The disk of the first shard synchronizes nothing as long as this exists. A test that fails drops it before its engine, whose end waits for the
/// disk.
struct SlowDisk;

impl SlowDisk {
    fn hold() -> Self {
        HOLD_SYNC.store(0b01, SeqCst);
        Self
    }
}

impl Drop for SlowDisk {
    fn drop(&mut self) {
        HOLD_SYNC.store(0, SeqCst);
    }
}

/// What a relay sees when an answer arrives.
#[derive(Debug, PartialEq)]
struct Seen {
    what: &'static str,
    answer: Result<Admission>,
    finished: Option<u64>,
    synced: u64,
}

#[test]
fn a_relay_learns_nothing_before_the_disk() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let site = Site::attached("slow");
    let engine = site.start(|_| {});
    let source = engine.sources()[0].source.clone();
    engine.open_source(&source);
    let [mut first, second] = ids(&engine, 3);
    let [known, new, done] = [(); 3].map(|_| first.pop().unwrap());
    assert_eq!(admit(&engine, known), Ok(Admission::Held));
    let job = given(&engine, done, 1);
    eventually("the other shard", || source.finished(1) == Some(0));
    source.take_activity();
    let before = engine.synced();

    let slow = SlowDisk::hold();
    let (tx, seen) = mpsc::channel();
    let see = |what| {
        let (tx, engine, source) = (tx.clone(), engine.clone(), source.clone());
        move |answer: Result<Admission>| {
            let (finished, synced) = (source.finished(1), engine.synced()[0]);
            let seen = Seen {
                what,
                answer,
                finished,
                synced,
            };
            tx.send(seen).unwrap();
        }
    };
    let end = see("ack");
    engine.ack_async(job, move |ack| end(ack.map(|()| Admission::Held)));
    eventually("a held synchronization", || SYNC_BLOCKED.load(SeqCst) == 1);
    let batch = source.next_batch();
    // The answer of the row that is already held comes from the memory of the shard, in a turn that writes nothing.
    for (id, what) in [(known, "known row"), (new, "new row")] {
        let row = intent(batch, id);
        engine.on_shard(0, move |s, now| s.admit_held(row, now), see(what));
        // A read waits for no disk: its answer shows that the shard has taken the row.
        engine.stats(None).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(seen.try_recv(), Err(mpsc::TryRecvError::Empty));
    }
    let row = intent(batch, second[0]);
    let other = ask(&engine, 1, move |s, now| s.admit_held(row, now));
    assert_eq!(other, Ok(Admission::Held));
    assert_eq!(engine.synced()[0], before[0]);
    assert_eq!(source.finished(1), Some(0));
    assert!(!source.take_activity());

    drop(slow);
    let wait = || seen.recv_timeout(Duration::from_secs(30)).unwrap();
    let answers = [wait(), wait(), wait()];
    for (seen, what) in answers.iter().zip(["ack", "known row", "new row"]) {
        assert_eq!((seen.what, &seen.answer), (what, &Ok(Admission::Held)));
        assert_eq!(seen.finished, Some(1), "{seen:?}");
        assert!(seen.synced > before[0], "{seen:?}");
    }
    assert!(source.take_activity());
    engine.shutdown();
}

/// The answer of the job and the news of its end come from the same turn: the disk refused both.
#[test]
fn an_end_that_the_disk_refuses_is_not_told() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let site = Site::attached("end");
    let engine = site.start(|_| {});
    let source = engine.sources()[0].source.clone();
    engine.open_source(&source);
    let [first, _] = ids(&engine, 1);
    let job = given(&engine, first[0], 1);
    eventually("the news", || source.finished(1) == Some(0));
    let (tx, seen) = mpsc::channel();
    INJECT_IO_ERROR.store(true, SeqCst);
    engine.ack_async(job, move |ack| {
        tx.send((ack.is_ok(), source.finished(1))).unwrap()
    });
    let seen = seen.recv_timeout(Duration::from_secs(30));
    INJECT_IO_ERROR.store(false, SeqCst);
    assert_eq!(seen.unwrap(), (false, None));
    engine.shutdown();
}

#[test]
fn a_disk_that_fails_marks_nothing() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let site = Site::attached("failure");
    let engine = site.start(|_| {});
    let source = engine.sources()[0].source.clone();
    engine.open_source(&source);
    let [first, second] = ids(&engine, 3);
    let job = given(&engine, first[0], 1);
    let other = given(&engine, second[0], 2);
    eventually("the news", || source.finished(2) == Some(0));
    let before = engine.synced();

    INJECT_IO_ERROR.store(true, SeqCst);
    let e = admit(&engine, first[1]).unwrap_err();
    INJECT_IO_ERROR.store(false, SeqCst);
    assert_eq!(e.code, ErrorCode::Internal, "{e}");
    // This turn had nothing to say about the jobs of the source: the failure is enough. The shard sees it with its next command, and tells it at the
    // end of the turn: the answer can come first. Until then, the former number is still true.
    assert!(admit(&engine, first[2]).is_err());
    eventually("the loss", || {
        let finished = source.finished(2);
        assert!([Some(0), None].contains(&finished), "{finished:?}");
        finished.is_none()
    });
    assert!(engine.ack(job).is_err());
    // The other shard goes on, and its news do not hide the lost ones.
    engine.ack(other).unwrap();
    assert_eq!(admit(&engine, second[1]), Ok(Admission::Held));
    assert_eq!(source.finished(2), None);
    assert_eq!(engine.synced()[0], before[0]);
    let mut file = engine.sources()[0].file();
    file.write(engine.synced(), |s| s.marks = 2).unwrap();
    drop(file);
    engine.shutdown();

    // A failure is not a restore. The job that did not get its answer is held, or was never written.
    let engine = site.start(|_| {});
    let attached = engine.sources()[0].clone();
    assert_eq!(attached.obstacle().unwrap(), None);
    let source: Arc<Source> = attached.source.clone();
    let held = ask(&engine, 0, move |s, _| s.held_jobs(&source, 0, 10)).unwrap();
    assert!(
        [vec![], vec![(first[1], false)]].contains(&held),
        "{held:?}"
    );
    assert_eq!(admit(&engine, first[1]), Ok(Admission::Held));
    assert_eq!(engine.get(first[0]).unwrap().job_id, first[0]);
    engine.shutdown();
}
