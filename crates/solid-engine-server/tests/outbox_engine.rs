//! Engine that serves a source, seen by the workers, by the clients and by a relay. This server has no relay: here, the test is one.
mod outbox_common;

use outbox_common::{ask, Site, ORDERS, SHARDS, SOURCE};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::outbox::{Admission, Intent, Reports, Source};
use solid_engine_core::*;
use solid_engine_server::Engine;
use solid_engine_storage::outbox::{Obstacle, Phase};
use solid_engine_storage::{activation, outbox};
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const LEASE: u32 = 60_000;
const DIRECT: ChannelRef = ChannelRef::legacy(1);

fn source(engine: &Engine) -> Arc<Source> {
    engine.sources()[0].source.clone()
}

/// Sends a row without a key to the shard of its identifier.
fn admit(engine: &Engine, id: u128) -> Result<Admission> {
    admit_with_key(engine, id, b"")
}

fn admit_with_key(engine: &Engine, id: u128, key: &[u8]) -> Result<Admission> {
    let (shard, partition) = engine.place(ORDERS, key, id);
    let intent = Intent {
        batch: source(engine).next_batch(),
        job_id: id,
        channel: ORDERS,
        partition,
        priority: 0,
        max_attempts: 1,
        payload: id.to_le_bytes().to_vec(),
        again: false,
    };
    ask(engine, shard, move |s, now| s.admit_held(intent, now))
}

fn release(engine: &Engine, id: u128, run_at: u64, mark: u64) {
    let (shard, _) = engine.place(ORDERS, b"", id);
    let released = ask(engine, shard, move |s, now| {
        s.release_held(id, run_at, mark, now)
    });
    assert!(released.unwrap(), "job {id}");
}

/// A job of the source, that the workers can receive.
fn deliver(engine: &Engine, id: u128, mark: u64) {
    assert_eq!(admit(engine, id), Ok(Admission::Held));
    release(engine, id, 0, mark);
}

fn request(channel: ChannelRef, id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: channel.legacy_id().unwrap(),
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![],
    }
}

fn claim(engine: &Engine, channel: ChannelRef, wait_ms: u32) -> Option<ClaimedJob> {
    let channel = channel.legacy_id().unwrap();
    engine.claim(channel, LEASE, wait_ms).unwrap()
}

fn reservation(job: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: job.job_id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    }
}

/// First identifiers whose jobs go to this shard.
fn ids_of(engine: &Engine, shard: usize) -> impl Iterator<Item = u128> + '_ {
    (1..).filter(move |id| engine.place(ORDERS, b"", *id).0 == shard)
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn the_jobs_wait_for_the_opening_of_their_source_and_the_other_channels_do_not() {
    let site = Site::attached("opening");
    let engine = site.start(|_| {});
    deliver(&engine, 10, 1);
    engine.push(request(DIRECT, 1)).unwrap();
    assert_eq!(claim(&engine, DIRECT, 0).unwrap().job_id, 1);
    let worker = |wait_ms| {
        let engine = engine.clone();
        std::thread::spawn(move || (claim(&engine, ORDERS, wait_ms), Instant::now()))
    };
    let (long, short) = (worker(60_000), worker(300));
    assert!(short.join().unwrap().0.is_none(), "the source is not open");
    let opening = Instant::now();
    engine.open_source(&source(&engine));
    let (job, at) = long.join().unwrap();
    assert_eq!(job.expect("the opening wakes the worker up").job_id, 10);
    assert!(at - opening < Duration::from_secs(30));

    // Open: a release is enough. The date is the one of the row, whenever its job is released.
    let long = worker(60_000);
    let due = now_ms() + 300;
    assert_eq!(admit(&engine, 11), Ok(Admission::Held));
    release(&engine, 11, due, 2);
    assert_eq!(long.join().unwrap().0.unwrap().job_id, 11);
    assert!(now_ms() >= due);
    deliver(&engine, 12, 3);
    assert_eq!(claim(&engine, ORDERS, 0).unwrap().job_id, 12);
    engine.shutdown();
}

#[test]
fn no_client_sees_a_held_job() {
    let site = Site::attached("held");
    let engine = site.start(|_| {});
    engine.open_source(&source(&engine));
    let quiet = engine.stats(None).unwrap();
    assert_eq!(admit(&engine, 10), Ok(Admission::Held));
    let channel = ORDERS.legacy_id().unwrap();
    let not_found = |e: EngineError| assert_eq!(e.code, ErrorCode::NotFound, "{e}");
    not_found(engine.get(10).unwrap_err());
    not_found(engine.get_ref(ORDERS, 10).unwrap_err());
    not_found(engine.cancel(10).unwrap_err());
    not_found(engine.cancel_ref(ORDERS, 10).unwrap_err());
    not_found(engine.observe_job(10).unwrap_err());
    assert_eq!(engine.stats(None).unwrap(), quiet);
    assert_eq!(engine.stats(Some(channel)).unwrap(), quiet);
    assert_eq!(engine.stats_ref(ORDERS).unwrap(), quiet);
    assert!(!engine.wait_for_job(channel, 0).unwrap());
    assert!(engine.try_claim(channel, LEASE).unwrap().is_none());

    release(&engine, 10, 0, 1);
    assert_eq!(engine.get(10).unwrap().state, JobState::Ready);
    assert_eq!(engine.get_ref(ORDERS, 10).unwrap().state, JobState::Ready);
    assert!(engine.wait_for_job(channel, 0).unwrap());
    let seen = engine.stats(Some(channel)).unwrap();
    assert_eq!((seen.ready, seen.pushed), (1, 1));
    engine.cancel(10).unwrap();
    assert_eq!(engine.get(10).unwrap().state, JobState::Cancelled);
    engine.shutdown();
}

#[test]
fn a_channel_of_a_source_takes_no_direct_push() {
    let site = Site::attached("direct");
    let engine = site.start(|_| {});
    let refused = |e: EngineError| {
        assert_eq!(e.code, ErrorCode::BadRequest);
        assert!(e.message.starts_with("channel_of_a_source"), "{e}");
        assert!(e.is_not_executed());
    };
    refused(engine.push(request(ORDERS, 1)).unwrap_err());
    refused(engine.push(request(ORDERS, 0)).unwrap_err());
    let batch = vec![
        request(DIRECT, 2),
        request(ORDERS, 3),
        request(DIRECT, 4),
        request(ORDERS, 5),
    ];
    let answers = engine.push_many(batch);
    let mut pushed = Vec::new();
    for answer in answers {
        match answer {
            Ok(outcome) => pushed.push(outcome.job_id),
            Err(e) => refused(e),
        }
    }
    assert_eq!(pushed, [2, 4]);
    let batch = vec![request(ORDERS, 6), request(ORDERS, 7)];
    let answers = engine.push_many_ref(ORDERS, batch).unwrap();
    answers.into_iter().for_each(|a| refused(a.unwrap_err()));
    assert_eq!(engine.stats(None).unwrap().pushed, 2);
    engine.shutdown();
}

/// Every file with its content, `LOCK` excepted: a start creates it.
fn content(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let files = Command::new("find").arg(dir).args(["-type", "f"]).output();
    let files = String::from_utf8(files.unwrap().stdout).unwrap();
    let mut files: Vec<_> = files.lines().filter(|f| !f.ends_with("/LOCK")).collect();
    files.sort_unstable();
    let read = |f: &str| (f.to_string(), std::fs::read(f).unwrap());
    files.into_iter().map(read).collect()
}

fn copy_tree(from: &Path, to: &Path) {
    let copied = Command::new("cp").arg("-R").args([from, to]).status();
    assert!(copied.unwrap().success());
}

/// Puts the files of a shard back as an older copy of the directory has them.
fn restore_shard(site: &Site, older: &Site, shard: usize) {
    let name = format!("shard-{shard}");
    std::fs::remove_dir_all(site.0.join(&name)).unwrap();
    std::fs::rename(older.0.join(&name), site.0.join(&name)).unwrap();
}

/// What the end of a release writes: the channels of the source are ordinary ones from the next start.
fn release_source(engine: &Engine) {
    let mut file = engine.sources()[0].file();
    let released = file.write(engine.synced(), |s| s.phase = Phase::Released);
    released.unwrap();
}

#[test]
fn an_engine_that_would_not_verify_a_source_does_not_start() {
    let site = Site::attached("refusals");
    let before = content(&site.0);
    let with = |durability| {
        let mut cfg = site.config();
        cfg.storage.durability = durability;
        cfg
    };
    let ordinary = |cfg| Engine::start(cfg).err().unwrap();
    let serving = |cfg, served: &[u128]| Engine::start_with_sources(cfg, served).err().unwrap();
    let mut errors = vec![
        (ordinary(with(Durability::Strict)), "is not released"),
        (ordinary(with(Durability::Balanced)), "is not released"),
        (serving(site.config(), &[SOURCE, 1]), "has no file in"),
        (serving(site.config(), &[1]), "has no file in"),
    ];
    for durability in [Durability::Balanced, Durability::Memory] {
        errors.push((serving(with(durability), &[SOURCE]), "must be strict"));
    }
    let other = Site::new("refusals-ordinary");
    Engine::start(other.config()).unwrap().shutdown();
    let e = serving(other.config(), &[SOURCE]);
    errors.push((e, "no source is attached to this directory"));
    for (e, why) in errors {
        assert!(e.contains(why), "{e}");
    }
    assert!(content(&site.0) == before, "a refusal changes nothing");
    site.start(|_| {}).shutdown();
}

/// The modes come from the environment, so this test starts its own program again with each of them.
#[test]
fn the_modes_that_an_admission_would_not_cover_are_refused() {
    const DIRECTORY: &str = "OUTBOX_MODES_DIRECTORY";
    if let Some(dir) = std::env::var_os(DIRECTORY) {
        let site = std::mem::ManuallyDrop::new(Site(dir.into()));
        let start = Engine::start_with_sources(site.config(), &[SOURCE]);
        println!("answer: {:?}", start.map(|e| e.shutdown()));
        return;
    }
    let site = Site::attached("modes");
    let answer = |mode: &[(&str, &str)]| {
        let mut again = Command::new(std::env::current_exe().unwrap());
        again.args(["--exact", "--nocapture"]);
        again.arg("the_modes_that_an_admission_would_not_cover_are_refused");
        again.env(DIRECTORY, &site.0).envs(mode.iter().copied());
        let text = String::from_utf8(again.output().unwrap().stdout).unwrap();
        let (_, answer) = text.split_once("answer: ").expect(&text);
        answer.lines().next().unwrap().to_string()
    };
    assert_eq!(answer(&[]), "Ok(())");
    let reactors = ("SOLID_ENGINE_REACTORS", "1");
    let mut modes = vec![vec![("SOLID_ENGINE_WAL_CAPACITY_BYTES", "1073741824")]];
    // The two others exist on Linux only, with reactors; elsewhere, the variables have no effect.
    if cfg!(target_os = "linux") {
        assert_eq!(answer(&[reactors]), "Ok(())");
        modes.extend([
            vec![("SOLID_ENGINE_SPSC", "1"), reactors],
            vec![("SOLID_ENGINE_REACTOR_DIRECT", "1"), reactors],
        ]);
    }
    for mode in modes {
        let refused = format!(
            "Err(\"{} is refused: the engine serves sources\")",
            mode[0].0
        );
        assert_eq!(answer(&mode), refused);
    }
}

#[test]
fn a_released_source_leaves_an_ordinary_engine() {
    let site = Site::attached("released");
    let engine = site.start(|_| {});
    deliver(&engine, 10, 1);
    engine.open_source(&source(&engine));
    let job = claim(&engine, ORDERS, 0).unwrap();
    engine.ack(reservation(&job)).unwrap();
    release_source(&engine);
    engine.shutdown();
    for durability in [Durability::Strict, Durability::Balanced] {
        let mut cfg = site.config();
        cfg.storage.durability = durability;
        let engine = Engine::start(cfg).unwrap();
        assert!(engine.sources().is_empty());
        engine.push(request(ORDERS, 0)).unwrap();
        let job = claim(&engine, ORDERS, 0).unwrap();
        engine.ack(reservation(&job)).unwrap();
        engine.shutdown();
    }
}

#[test]
fn a_full_shard_refuses_the_rows_and_loses_nothing() {
    let site = Site::attached("full");
    let small = |cfg: &mut Config| cfg.limits.max_jobs_per_shard = 4;
    let engine = site.start(small);
    let ids: Vec<u128> = ids_of(&engine, 0).take(5).collect();
    let direct = (1000u128..).filter(|id| engine.place(DIRECT, b"", *id).0 == 0);
    let direct: Vec<u128> = direct.take(3).collect();
    engine.push(request(DIRECT, direct[0])).unwrap();
    engine.push(request(DIRECT, direct[1])).unwrap();
    assert_eq!(admit(&engine, ids[0]), Ok(Admission::Held));
    assert_eq!(admit(&engine, ids[1]), Ok(Admission::Held));
    assert_eq!(admit(&engine, ids[2]), Ok(Admission::Full));
    let e = engine.push(request(DIRECT, direct[2])).unwrap_err();
    assert_eq!(e.code, ErrorCode::Overloaded, "{e}");
    // The row of a held job keeps its answer, and the other shards go on.
    assert_eq!(admit(&engine, ids[1]), Ok(Admission::Held));
    let other = ids_of(&engine, 1).next().unwrap();
    deliver(&engine, other, 1);
    engine.shutdown();

    let engine = site.start(small);
    let source = source(&engine);
    let held = ask(&engine, 0, {
        let source = source.clone();
        move |s, _| s.held_jobs(&source, 0, usize::MAX)
    });
    assert_eq!(held.unwrap(), [(ids[0], false), (ids[1], false)]);
    engine.open_source(&source);
    release(&engine, ids[0], 0, 2);
    let mut found: Vec<u128> = std::iter::from_fn(|| claim(&engine, ORDERS, 0))
        .chain(std::iter::from_fn(|| claim(&engine, DIRECT, 0)))
        .map(|job| job.job_id)
        .collect();
    found.sort_unstable();
    let mut expected = vec![ids[0], other, direct[0], direct[1]];
    expected.sort_unstable();
    assert_eq!(found, expected);
    engine.shutdown();
}

#[test]
fn a_full_queue_gives_the_work_back_at_once() {
    let site = Site::attached("queue");
    let engine = site.start(|cfg| cfg.engine.mailbox_capacity = 8);
    let (free, blocked) = mpsc::channel::<()>();
    let (tx, answers) = mpsc::channel();
    let first = tx.clone();
    let block = move |_: &mut _, _| {
        let _ = blocked.recv();
        Ok(0)
    };
    engine.on_shard(0, block, move |a| first.send((0, a)).unwrap());
    let mut sent = 0;
    let refused = loop {
        sent += 1;
        let (n, tx) = (sent, tx.clone());
        engine.on_shard(0, move |_, _| Ok(n), move |a| tx.send((n, a)).unwrap());
        if let Ok(answer) = answers.try_recv() {
            break answer;
        }
        assert!(sent < 1000, "the queue is bounded");
    };
    let e = refused.1.unwrap_err();
    assert_eq!((refused.0, e.code), (sent, ErrorCode::Overloaded), "{e}");
    assert!(e.is_not_executed());
    // The other shard still answers, then the first one.
    assert_eq!(ask(&engine, 1, |_, _| Ok(1)), Ok(1));
    free.send(()).unwrap();
    for n in 0..sent {
        assert_eq!(answers.recv().unwrap(), (n, Ok(n)));
    }
    engine.shutdown();
    let e = ask(&engine, 0, |_, _| Ok(())).unwrap_err();
    assert_eq!(e.code, ErrorCode::ShuttingDown, "{e}");
    assert!(e.is_not_executed());
}

/// With and without partitions: the shard of a row is the one of a push with the same key, and its job is still there after a restart.
#[test]
fn a_row_goes_to_the_shard_of_its_key() {
    for divided in [false, true] {
        let site = Site::new("place");
        Engine::start(site.config()).unwrap().shutdown();
        if divided {
            let copy = Site::new("place-copy");
            copy_tree(&site.0, &copy.0);
            activation::activate(&site.0, Arc::new(site.config()), &copy.0).unwrap();
        }
        site.attach();
        let engine = site.start(|_| {});
        let (mut places, mut of_keys) = (Vec::new(), HashMap::new());
        for n in 1..=48u128 {
            // Each key comes with several identifiers.
            let bytes = [(n % 12) as u8];
            let key: &[u8] = if n % 2 == 0 { &bytes } else { b"" };
            for channel in [DIRECT, ORDERS] {
                let place = engine.place(channel, key, n);
                assert_eq!(place.1.is_some(), divided);
                let first = *of_keys.entry((channel, bytes)).or_insert(place);
                assert!(key.is_empty() || place == first, "key {key:?}");
            }
            let (shard, _) = engine.place(DIRECT, key, n);
            let mut direct = request(DIRECT, n);
            direct.partition_key = key.to_vec();
            engine.push(direct).unwrap();
            places.push((n, shard));
            let id = 1000 + n;
            assert_eq!(admit_with_key(&engine, id, key), Ok(Admission::Held));
            let (shard, _) = engine.place(ORDERS, key, id);
            let released = ask(&engine, shard, move |s, now| s.release_held(id, 0, 1, now));
            assert_eq!(released, Ok(true));
            places.push((id, shard));
        }
        let verify = |engine: &Engine| {
            for (id, shard) in &places {
                assert_eq!(engine.observe_job(*id).unwrap().0, *shard, "job {id}");
            }
        };
        verify(&engine);
        for shard in 0..SHARDS {
            let here = places.iter().filter(|p| p.1 == shard).count();
            assert!(here > 10, "shard {shard}: {here}");
        }
        engine.shutdown();
        let engine = site.start(|_| {});
        verify(&engine);
        engine.shutdown();
    }
}

fn reports(engine: &Engine, shard: usize) -> Reports {
    let source = source(engine);
    ask(engine, shard, move |s, _| s.reports(&source, 10)).unwrap()
}

/// What a relay writes in the source: up to which mark every job has ended, and whether something happened. An answer never comes before the news of
/// its own turn: there is no wait in this test.
#[test]
fn a_relay_knows_which_marks_are_over() {
    let site = Site::attached("marks");
    let engine = site.start(|_| {});
    let state = source(&engine);
    // The shards say what they have found, without any command.
    eventually("the news of the start", || state.finished(9) == Some(9));
    let [a, b] = [0, 1].map(|shard| ids_of(&engine, shard).next().unwrap());
    let c = ids_of(&engine, 0).nth(1).unwrap();
    engine.open_source(&state);
    for (mark, id) in [(1, a), (2, b), (3, c)] {
        deliver(&engine, id, mark);
    }
    assert_eq!(state.finished(3), Some(0));
    state.take_activity();
    let claimed: Vec<_> = [a, b, c]
        .map(|_| reservation(&claim(&engine, ORDERS, 0).unwrap()))
        .into();
    assert!(state.take_activity(), "a job was given to a worker");
    let of = |id| *claimed.iter().find(|r| r.job_id == id).unwrap();
    engine.ack(of(b)).unwrap();
    assert!(state.take_activity(), "a job has ended");
    assert_eq!(state.finished(3), Some(0));
    engine.ack(of(a)).unwrap();
    assert_eq!(state.finished(3), Some(2));
    // The jobs of the last mark are not all released yet.
    assert_eq!(state.finished(1), Some(1));
    engine.nack(of(c), NackKind::Fail).unwrap();
    assert_eq!(state.finished(3), Some(2), "nobody knows that it is dead");
    engine.shutdown();

    let engine = site.start(|_| {});
    let state = source(&engine);
    eventually("the marks are unknown", || {
        reports(&engine, 1) == Reports::default() && state.finished(3).is_none()
    });
    let dead = Reports {
        unmarked: vec![],
        dead: vec![c],
    };
    assert_eq!(reports(&engine, 0), dead);
    let told = state.clone();
    ask(&engine, 0, move |s, _| s.told_dead(&told, &[c])).unwrap();
    assert_eq!(state.finished(3), Some(3));
    deliver(&engine, 1000, 4);
    engine.shutdown();

    // A restart forgets the mark of a job that has not ended, and that the row of a dead one already says it.
    let engine = site.start(|_| {});
    let state = source(&engine);
    assert_eq!(state.finished(4), None);
    let (shard, _) = engine.place(ORDERS, b"", 1000);
    assert_eq!(reports(&engine, shard).unmarked, [1000]);
    assert_eq!(reports(&engine, 0).dead, [c]);
    let told = state.clone();
    ask(&engine, 0, move |s, _| s.told_dead(&told, &[c])).unwrap();
    assert_eq!(state.finished(4), None);
    let told = state.clone();
    let learn = ask(&engine, shard, move |s, _| {
        s.learn_marks(&told, &[(1000, 4)])
    });
    learn.unwrap();
    eventually("the other shard", || state.finished(4) == Some(3));
    engine.shutdown();
}

/// The relay always has an answer, and a shard that has stopped lets no mark be told.
#[test]
fn a_shard_that_panics_answers_and_says_nothing_more() {
    let site = Site::attached("panic");
    let engine = site.start(|_| {});
    let state = source(&engine);
    eventually("the news of the start", || state.finished(9) == Some(9));
    let broken = ask(&engine, 0, |_, _| -> Result<()> { panic!("this test") });
    assert_eq!(broken.unwrap_err().code, ErrorCode::Internal);
    eventually("the shard has lost its source", || {
        state.finished(9).is_none()
    });
    assert!(ask(&engine, 0, |_, _| Ok(())).is_err());
    let id = ids_of(&engine, 1).next().unwrap();
    assert_eq!(admit(&engine, id), Ok(Admission::Held));
    assert_eq!(state.finished(9), None);
    engine.shutdown();
}

/// The file of a source and the journals of the shards must be of the same age.
#[test]
fn an_older_journal_closes_the_source_and_an_interruption_does_not() {
    let site = Site::attached("older");
    let engine = site.start(|_| {});
    for id in 1..20 {
        deliver(&engine, id, 1);
    }
    engine.shutdown();
    let older = Site::new("older-copy");
    copy_tree(&site.0, &older.0);

    let engine = site.start(|_| {});
    let before = engine.synced();
    for id in 20..40 {
        deliver(&engine, id, 2);
        let synced = engine.synced();
        let (shard, _) = engine.place(ORDERS, b"", id);
        assert!(synced[shard] > before[shard], "before the answer");
    }
    let write = |engine: &Engine| {
        let mut file = engine.sources()[0].file();
        file.write(engine.synced(), |s| s.marks = 2).unwrap();
    };
    write(&engine);
    engine.shutdown();
    for _ in 0..2 {
        let engine = site.start(|_| {});
        assert_eq!(engine.sources()[0].obstacle().unwrap(), None);
        write(&engine);
        engine.shutdown();
    }

    restore_shard(&site, &older, 1);
    for _ in 0..2 {
        let engine = site.start(|_| {});
        let attached = &engine.sources()[0];
        assert_eq!(attached.obstacle().unwrap(), Some(Obstacle::Reconciliation));
        assert_eq!(attached.file().state().doubtful, (1, 2));
        // Nobody opens it. The other channels work.
        assert!(claim(&engine, ORDERS, 0).is_none());
        engine.push(request(DIRECT, 0)).unwrap();
        assert!(claim(&engine, DIRECT, 0).is_some());
        engine.shutdown();
    }
}

/// The jobs of the older journal would run again, and no relay would see it: this engine does not start.
#[test]
fn an_older_journal_stops_an_engine_whose_source_is_released() {
    let site = Site::attached("older-released");
    let older = Site::new("older-released-copy");
    copy_tree(&site.0, &older.0);
    let engine = site.start(|_| {});
    let (shard, _) = engine.place(ORDERS, b"", 10);
    deliver(&engine, 10, 1);
    engine.open_source(&source(&engine));
    let job = claim(&engine, ORDERS, 0).unwrap();
    engine.ack(reservation(&job)).unwrap();
    release_source(&engine);
    engine.shutdown();
    Engine::start(site.config()).unwrap().shutdown();

    restore_shard(&site, &older, shard);
    for _ in 0..2 {
        let e = Engine::start(site.config()).err().unwrap();
        assert!(e.contains("requires a reconciliation"), "{e}");
    }
}

#[test]
fn the_marker_of_a_copy_is_seen_while_the_engine_runs() {
    let site = Site::attached("copy");
    let engine = site.start(|_| {});
    let marker = site.0.join(outbox::DIR).join(outbox::COPY);
    let obstacle = || engine.sources()[0].obstacle().unwrap();
    assert_eq!(obstacle(), None);
    std::fs::write(&marker, "").unwrap();
    assert_eq!(obstacle(), Some(Obstacle::Copy));
    std::fs::remove_file(&marker).unwrap();
    assert_eq!(obstacle(), None);
    engine.shutdown();
}
