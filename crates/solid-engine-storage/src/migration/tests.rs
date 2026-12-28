//! Migrations stopped at each step, journals that say something wrong, and files that do not have the same age. An injected error leaves the
//! files of a process that ended at the same step.
use super::*;
use crate::channels::{ChannelRegistry, DEFAULT_QUOTA};
use crate::recovery::{inspect_shard, TEST_RETAIN};
use crate::testdir::{config, Dir, Node, SHARDS};
use crate::testfault::arm;
use crate::{open_data_dir, read_data_dir, recover_shard_durable_in, routes};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::Config;
use solid_engine_core::{now_ms, ClaimedJob, NackKind, PushRequest, Reservation};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::PathBuf;

/// Partitions that go from shard 0 to shard 2.
const GROUP: [u32; 2] = [0, 3];
const HOUR: u64 = 3_600_000;
/// The jobs of these tests have the identifiers 1 to `IDS`.
const IDS: u128 = 100;

/// Steps of a migration, in their order. The source owns the partitions until `COMMIT` is written, then the target does.
const BEFORE: [&str; 5] = [
    "routes_intent_write",
    "routes_intent_sync",
    "image_write",
    "image_sync",
    "routes_commit_write",
];
const AFTER: [&str; 7] = [
    "routes_commit_sync",
    "activate_write",
    "activate_sync",
    "release_write",
    "release_sync",
    "routes_done_write",
    "routes_done_sync",
];
/// Steps of the start that ends a migration.
const RESTART: [&str; 10] = [
    "routes_write",
    "routes_sync",
    "routes_rename",
    "routes_dirsync",
    "activate_write",
    "activate_sync",
    "release_write",
    "release_sync",
    "routes_done_write",
    "routes_done_sync",
];

/// Each job with its shard, as a client sees it.
type Jobs = BTreeMap<u128, (usize, String)>;

/// Each job is known to one shard only.
fn jobs<'a>(shards: impl IntoIterator<Item = &'a mut Shard>) -> Jobs {
    let (now, mut found) = (now_ms(), Jobs::new());
    for (n, shard) in shards.into_iter().enumerate() {
        let before = found.len();
        for id in 1..=IDS {
            if let Ok(job) = shard.get_ref(id, now) {
                let other = found.insert(id, (n, format!("{job:?}")));
                assert_eq!(other, None, "job {id} is also in shard {n}");
            }
        }
        assert_eq!(shard.sizes()[0], found.len() - before, "shard {n}");
    }
    found
}

/// What the next start will find. Changes nothing.
fn read(dir: &Dir) -> Result<Jobs, String> {
    let (_lock, routes) = read_data_dir(&dir.0, SHARDS).map_err(|e| e.to_string())?;
    let read = |n: usize| {
        let (dir, any) = (dir.0.join(format!("shard-{n}")), Arc::new(|_| true));
        inspect_shard(routes.as_ref(), &dir, n as u16, config(), now_ms(), any).map(|r| r.0)
    };
    let shards = (0..SHARDS).map(read).collect::<Result<Vec<_>, _>>();
    Ok(jobs(&mut shards.map_err(|e| e.to_string())?))
}

/// The jobs of `GROUP` are in the shard 2.
fn moved(mut jobs: Jobs) -> Jobs {
    for (id, (shard, _)) in &mut jobs {
        if GROUP.contains(&partition_of(*id)) {
            *shard = 2;
        }
    }
    jobs
}

/// Partition of each job of `busy`.
fn partition_of(id: u128) -> u32 {
    (id as u32 - 1) / 10
}

fn payload(id: u128) -> Vec<u8> {
    vec![id as u8; (id * 7 % 50) as usize]
}

fn reservation(job: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: job.job_id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    }
}

/// Channel of the jobs that wait in line. Each of the others has its own one, so that a claim gives the job that is wanted.
const LINE: u16 = 1000;

impl Node {
    fn table(&self) -> &Table {
        self.routes.as_ref().unwrap().table()
    }

    /// Pushes a job in the partition `number`, where it is now. Nothing is written yet.
    fn push_to(&mut self, number: u32, channel: ChannelRef, id: u128, delay_ms: u64) {
        self.push_payload(number, channel, id, delay_ms, payload(id));
    }

    fn push_payload(
        &mut self,
        number: u32,
        channel: ChannelRef,
        id: u128,
        delay_ms: u64,
        payload: Vec<u8>,
    ) {
        let (n, partition) = (self.owner(number), self.partition(number));
        let req = PushRequest {
            job_id: id,
            channel_id: 0,
            priority: 0,
            max_attempts: 100,
            delay_ms,
            partition_key: vec![],
            payload,
        };
        let shard = &mut self.shards[n].0;
        let pushed = shard.push_in(Some(partition), channel, req, false, now_ms());
        assert!(pushed.is_ok(), "job {id}: {:?}", pushed.err());
    }

    /// Pushes a job in its own channel and claims it.
    fn claimed(&mut self, number: u32, id: u128) -> ClaimedJob {
        self.push_to(number, ChannelRef::legacy(id as u16), id, 0);
        let n = self.owner(number);
        let shard = &mut self.shards[n].0;
        shard.claim(id as u16, 60_000, now_ms()).unwrap().unwrap()
    }

    fn jobs(&mut self) -> Jobs {
        jobs(self.shards.iter_mut().map(|(shard, _)| shard))
    }

    /// Claims and completes every job that waits in line, shard by shard.
    fn drain(&mut self) -> Vec<Vec<u128>> {
        let drain = |n: usize| {
            let shard = &mut self.shards[n].0;
            let next = || shard.claim(LINE, 60_000, now_ms()).unwrap();
            let line: Vec<ClaimedJob> = iter::from_fn(next).collect();
            for job in &line {
                assert_eq!(job.payload, payload(job.job_id));
                shard.ack(reservation(job), now_ms()).unwrap();
            }
            self.write(n);
            line.iter().map(|job| job.job_id).collect()
        };
        (0..SHARDS).map(drain).collect()
    }

    /// The migration of `GROUP` to the shard 2 stops at `point`, and the process with it.
    fn stop_at(mut self, point: &'static str) {
        arm(Some(point));
        let stopped = self.migrate(0, 2, &GROUP);
        arm(None);
        let e = stopped.unwrap_err();
        assert!(matches!(e, MigrationError::Interrupted(_)), "{point}: {e}");
        assert!(e.to_string().contains(point), "{e}");
    }
}

/// Activated directory with ten jobs in each of the partitions 0 to 7: completed, dead, cancelled, ready again after a failure, planned again
/// after another one, claimed by a worker that never comes back, planned, and three that wait in line.
fn busy() -> Dir {
    let dir = Dir::divided();
    let mut node = Node::start(&dir.0).unwrap();
    for partition in 0..8 {
        let (n, id) = (node.owner(partition), |k| 10 * partition as u128 + k);
        let jobs = [1, 2, 4, 5, 6].map(|k| reservation(&node.claimed(partition, id(k))));
        node.push_to(partition, ChannelRef::legacy(id(3) as u16), id(3), 0);
        let (shard, now) = (&mut node.shards[n].0, now_ms());
        let retry = |delay_ms| NackKind::Retry {
            delay_ms: Some(delay_ms),
        };
        shard.ack(jobs[0], now).unwrap();
        shard.nack(jobs[1], NackKind::Fail, now).unwrap();
        shard.nack(jobs[2], retry(0), now).unwrap();
        shard.nack(jobs[3], retry(HOUR), now).unwrap();
        shard.cancel(id(3), now).unwrap();
        for (k, delay_ms) in [(7, HOUR), (8, 0), (9, 0), (10, 0)] {
            node.push_to(partition, ChannelRef::legacy(LINE), id(k), delay_ms);
        }
    }
    (0..SHARDS).for_each(|n| node.write(n));
    // The next start gives back the jobs that were claimed.
    drop(node);
    drop(Node::start(&dir.0).unwrap());
    dir
}

/// The jobs in line of the partitions `numbers`.
fn line(numbers: &[u32]) -> Vec<u128> {
    let jobs = numbers.iter().map(|n| 10 * *n as u128);
    jobs.flat_map(|first| [first + 8, first + 9, first + 10])
        .collect()
}

/// One thread for each case: the time goes into the synchronization of the files.
fn each<T: Send>(cases: impl IntoIterator<Item = T>, test: impl Fn(T) + Sync) {
    std::thread::scope(|scope| {
        for case in cases {
            scope.spawn(|| test(case));
        }
    });
}

/// Wherever a migration stops, the next starts find the same jobs, each of them in one shard, and the group can move again.
#[test]
fn a_migration_can_stop_at_each_step() {
    let dir = busy();
    let jobs = read(&dir).unwrap();
    assert_eq!(jobs.len(), 80);
    let steps = BEFORE.map(|point| (point, false)).into_iter();
    let steps = steps.chain(AFTER.map(|point| (point, true)));
    each(steps, |(point, took_place)| {
        let stopped = dir.copy();
        Node::start(&stopped.0).unwrap().stop_at(point);
        let (from, to, now, then) = if took_place {
            (2, 0, moved(jobs.clone()), jobs.clone())
        } else {
            (0, 2, jobs.clone(), moved(jobs.clone()))
        };
        let files = stopped.content();
        assert_eq!(read(&stopped).as_ref(), Ok(&now), "{point}");
        assert_eq!(stopped.check().unwrap().shards.len(), SHARDS);
        assert_eq!(stopped.content(), files, "{point}: a check changes nothing");
        // The first start may have a step to add, the second one has nothing to write.
        let start = || {
            let mut node = Node::start(&stopped.0).unwrap();
            assert_eq!(node.jobs(), now, "{point}");
            assert_eq!(node.table().unfinished(), None, "{point}");
            let last = node.shards.iter().map(|(_, wal)| wal.last_seq());
            (last.collect::<Vec<_>>(), node)
        };
        let (written, node) = start();
        drop(node);
        let (again, mut node) = start();
        assert_eq!(again, written, "{point}");

        let announced = node.table().migrations().len() as u64;
        assert_eq!(announced, (point != "routes_intent_write") as u64);
        let migration = node.migrate(from, to, &GROUP).unwrap();
        assert_eq!(migration, announced + 1, "{point}");
        assert_eq!(node.jobs(), then, "{point}");
        for (_, wal) in &node.shards {
            assert_eq!(wal.records_since_snapshot(), wal.last_seq(), "{point}");
        }
        drop(node);
        assert_eq!(read(&stopped), Ok(then), "{point}");
        let expected = if took_place {
            [line(&[6, 0, 3]), line(&[1, 4, 7]), line(&[2, 5])]
        } else {
            [line(&[6]), line(&[1, 4, 7]), line(&[2, 5, 0, 3])]
        };
        assert_eq!(Node::start(&stopped.0).unwrap().drain(), expected);
    });
}

/// The start that ends a migration can stop too, at each of its own steps.
#[test]
fn a_start_can_stop_while_it_ends_a_migration() {
    let dir = busy();
    let jobs = moved(read(&dir).unwrap());
    each(
        ["routes_commit_sync", "activate_sync", "release_sync"],
        |first| {
            let stopped = dir.copy();
            Node::start(&stopped.0).unwrap().stop_at(first);
            each(RESTART, |second| {
                let again = stopped.copy();
                arm(Some(second));
                let e = Node::start(&again.0).err();
                arm(None);
                // Each step is synchronized even when the journal already has it: `DONE` relies on it.
                assert!(e.is_some_and(|e| e.contains(second)), "{first}, {second}");
                assert_eq!(read(&again).as_ref(), Ok(&jobs), "{first}, {second}");
                let mut node = Node::start(&again.0).unwrap();
                assert_eq!(node.jobs(), jobs, "{first}, {second}");
                assert_eq!(node.table().unfinished(), None);
            });
        },
    );
}

/// Journal of a shard that has never taken any snapshot.
fn journal(dir: &Dir, shard: usize) -> PathBuf {
    dir.0.join(format!("shard-{shard}/wal-{:020}.log", 1))
}

/// A signal ends a `write` between two pages: the next start removes the record that was cut, and ends the migration or forgets it.
#[test]
fn a_signal_can_cut_each_write_of_a_journal() {
    const PAGE: usize = 4096;
    let dir = busy();
    let cuts = |point, shard, missing: [usize; 3]| missing.map(|n| (point, shard, n));
    let cases = [
        cuts("image_sync", 2, [20, 700, 3000]),
        cuts("activate_sync", 2, [1, 18, 35]),
        cuts("release_sync", 0, [1, 18, 35]),
    ];
    each(cases.concat(), |(point, shard, missing)| {
        // The payload of the last job before the migration moves the end of the page.
        let run = |length: usize| {
            let stopped = dir.copy();
            let mut node = Node::start(&stopped.0).unwrap();
            let number = if shard == 0 { 6 } else { 5 };
            node.push_payload(number, ChannelRef::legacy(LINE), 100, 0, vec![1; length]);
            node.write(shard);
            let jobs = node.jobs();
            node.stop_at(point);
            let length = fs::metadata(journal(&stopped, shard)).unwrap().len();
            (stopped, jobs, length as usize - missing)
        };
        let (_, _, length) = run(0);
        let (stopped, jobs, length) = run(PAGE - length % PAGE);
        assert_eq!(length % PAGE, 0);
        let file = File::options().write(true).open(journal(&stopped, shard));
        file.unwrap().set_len(length as u64).unwrap();
        let jobs = if point == "image_sync" {
            jobs
        } else {
            moved(jobs)
        };
        assert_eq!(read(&stopped).as_ref(), Ok(&jobs), "{point}, {missing}");
        let mut node = Node::start(&stopped.0).unwrap();
        assert_eq!(node.jobs(), jobs, "{point}, {missing}");
        assert_eq!(node.table().unfinished(), None);
        drop(node);
        assert_eq!(read(&stopped), Ok(jobs), "{point}, {missing}");
    });
}

/// Every mix of what a migration leaves behind it: `ROUTES`, the journal of the source and the one of the target can end after any of its
/// records. A start accepts a mix only if no job is missing and none is in two shards.
#[test]
fn the_three_files_must_agree() {
    let dir = busy();
    let source = read(&dir).unwrap();
    let target = moved(source.clone());
    Node::start(&dir.0).unwrap().stop_at("routes_done_sync");
    let files = |dir: &Dir| [dir.0.join(routes::FILE), journal(dir, 0), journal(dir, 2)];
    let content = files(&dir).map(|file| fs::read(file).unwrap());
    // Where each record of a journal begins, and the end of the file.
    let mut offsets = vec![8];
    while let Some(head) = content[2]
        .get(offsets[offsets.len() - 1]..)
        .filter(|r| !r.is_empty())
    {
        let payload = u32::from_le_bytes(head[..4].try_into().unwrap());
        offsets.push(content[2].len() - head.len() + 36 + payload as usize);
    }
    // The beginning of the image, 20 jobs and traces, its end, then the activation.
    let steps = &offsets[offsets.len() - 24..];
    let (no_image, image, activated) = (steps[0], steps[22], steps[23]);
    let released = content[1].len();
    let kept = released - 36;
    let [nothing, intent, commit, done] = [0, 41, 62, 83].map(|n| routes::LEN + n);
    assert_eq!((content[0].len(), activated - image), (done, 36));

    let (unknown, never) = ("unknown to ROUTES", "never took place in ROUTES");
    let (age, incomplete) = ("not of the same age", "no complete image of migration 1");
    let mut cases = vec![
        ([nothing, kept, no_image], Ok(&source)),
        ([nothing, kept, image], Err(unknown)),
        ([nothing, kept, activated], Err(unknown)),
        ([nothing, released, no_image], Err(unknown)),
        ([nothing, released, image], Err(unknown)),
        ([nothing, released, activated], Err(unknown)),
        ([intent, kept, no_image], Ok(&source)),
        ([intent, kept, image], Ok(&source)),
        ([intent, kept, activated], Err(never)),
        ([intent, released, no_image], Err(never)),
        ([intent, released, image], Err(never)),
        ([intent, released, activated], Err(never)),
        ([commit, kept, no_image], Err(incomplete)),
        ([commit, kept, image], Ok(&target)),
        ([commit, kept, activated], Ok(&target)),
        ([commit, released, no_image], Err(incomplete)),
        ([commit, released, image], Ok(&target)),
        ([commit, released, activated], Ok(&target)),
        ([done, kept, no_image], Err(age)),
        ([done, kept, image], Err(age)),
        ([done, kept, activated], Err(age)),
        ([done, released, no_image], Err(age)),
        ([done, released, image], Err(age)),
        ([done, released, activated], Ok(&target)),
    ];
    // An image without its end is ignored as long as nothing relies on it.
    for end in &steps[1..22] {
        cases.push(([intent, kept, *end], Ok(&source)));
        cases.push(([commit, kept, *end], Err(incomplete)));
    }
    // A record of `ROUTES` that is cut anywhere does not count.
    cases.extend((nothing..intent).map(|cut| ([cut, kept, no_image], Ok(&source))));
    cases.extend((intent..commit).map(|cut| ([cut, kept, image], Ok(&source))));
    cases.extend((commit..done).map(|cut| ([cut, released, activated], Ok(&target))));
    each(cases.chunks(12), |cases| {
        let dir = dir.copy();
        for (ends, expected) in cases {
            for ((file, content), end) in files(&dir).iter().zip(&content).zip(ends) {
                fs::write(file, &content[..*end]).unwrap();
            }
            match (read(&dir), expected) {
                (Ok(jobs), Ok(expected)) => assert_eq!(&jobs, *expected, "{ends:?}"),
                (Err(e), Err(why)) => assert!(e.contains(why), "{ends:?}: {e}"),
                (found, _) => panic!("{ends:?}: {found:?}, expected {expected:?}"),
            }
        }
    });
}

/// Copies made at different times do not mix, even if the same shards own the same partitions in both.
#[test]
fn files_of_different_ages_are_refused() {
    each([false, true], |snapshots| {
        let dir = busy();
        let mut ages = vec![dir.copy()];
        let mut node = Node::start(&dir.0).unwrap();
        for moves in [&[(0, 2)][..], &[(2, 0), (0, 2)]] {
            for (source, target) in moves {
                node.migrate(*source, *target, &GROUP).unwrap();
            }
            if snapshots {
                node.snapshot();
            }
            ages.push(dir.copy());
        }
        each(
            [(0, 1), (0, 2), (1, 2)],
            |(older, newer): (usize, usize)| {
                for mix in 1..7 {
                    let mixed = ages[newer].copy();
                    for (bit, name) in [routes::FILE, "shard-0", "shard-2"].iter().enumerate() {
                        if mix >> bit & 1 == 1 {
                            mixed.take(name, &ages[older]);
                        }
                    }
                    let e = read(&mixed).unwrap_err();
                    let known = ["unknown to ROUTES", "not of the same age"];
                    let context = format!("{older}, {newer}, {mix}, {snapshots}: {e}");
                    assert!(known.iter().any(|why| e.contains(why)), "{context}");
                }
            },
        );
    });
}

/// Every checksum is right: these journals are wrong because of what they say.
#[test]
fn a_journal_that_says_something_wrong_is_refused() {
    use MigrationStep::*;
    let dir = busy();
    let mut node = Node::start(&dir.0).unwrap();
    let group = GROUP.map(|n| node.partition(n));
    let first = node.shards[0].0.image(&group).unwrap();
    node.migrate(0, 2, &GROUP).unwrap();
    // Announced, and nothing more.
    let partition = node.partition(1);
    let second = node.shards[1].0.image(&[partition]).unwrap();
    let routes = node.routes.as_mut().unwrap();
    assert_eq!(routes.announce(1, 0, vec![partition]).unwrap(), 2);
    let jobs = node.jobs();
    drop(node);

    let begin = |migration, source| ImageBegin { migration, source };
    let entry = |n: usize| {
        let (job_id, entry) = (second[n].0, &second[n].1[..]);
        ImageEntry { job_id, entry }
    };
    let image = |migration, entries: &[(u128, Vec<u8>)]| Image {
        migration,
        entries: entries.to_vec(),
        date: None,
    };
    // End of the image of a migration, with the first `count` jobs.
    let end = |migration, count: usize| image(migration, &second[..count]).end(now_ms());
    let (first, whole) = (image(1, &first), image(2, &second));
    let first: Vec<_> = first.steps(0, now_ms()).collect();
    let whole: Vec<_> = whole.steps(1, now_ms()).collect();
    let with = |steps: &[_], last| [steps, &[last]].concat();
    let ImageEnd { checksum, date, .. } = end(2, 1) else {
        unreachable!()
    };
    let other_end = |entries, checksum| ImageEnd {
        migration: 2,
        entries,
        checksum,
        date,
    };
    let (activate, release) = (
        |migration| Activate { migration },
        |migration| Release { migration },
    );
    let cases = [
        (2, vec![begin(3, 0)], "migration 3 is unknown to ROUTES"),
        (2, vec![begin(0, 0)], "migration 0 is unknown to ROUTES"),
        (
            0,
            vec![begin(2, 0)],
            "migration 2 goes from shard 1 to shard 0",
        ),
        (
            0,
            vec![begin(2, 2)],
            "migration 2 goes from shard 1 to shard 0",
        ),
        (
            2,
            vec![begin(2, 1)],
            "migration 2 goes from shard 1 to shard 0",
        ),
        (0, vec![entry(0)], "job outside of an image"),
        (
            0,
            vec![begin(2, 1), entry(0), end(2, 1), entry(1)],
            "job outside of an image",
        ),
        (0, vec![end(2, 0)], "wrong image of migration 2"),
        (0, vec![begin(2, 1), entry(0), end(2, 0)], "wrong image"),
        (0, vec![begin(2, 1), entry(0), end(2, 2)], "wrong image"),
        (
            0,
            vec![begin(2, 1), entry(0), other_end(2, checksum)],
            "wrong image",
        ),
        (
            0,
            vec![begin(2, 1), entry(0), other_end(1, checksum ^ 1)],
            "wrong image",
        ),
        (
            0,
            vec![begin(2, 1), entry(0), end(1, 1)],
            "wrong image of migration 1",
        ),
        (
            0,
            vec![begin(2, 1), entry(0), end(2, 1), end(2, 1)],
            "wrong image of migration 2",
        ),
        (0, with(&whole, activate(2)), "migration 2 never took place"),
        (1, vec![release(2)], "migration 2 never took place"),
        (0, vec![activate(3)], "migration 3 is unknown to ROUTES"),
        (1, vec![release(3)], "migration 3 is unknown to ROUTES"),
        (2, vec![activate(1)], "no complete image of migration 1"),
        (
            2,
            with(&first[..first.len() - 1], activate(1)),
            "no complete image of migration 1",
        ),
        (
            0,
            with(&whole, activate(1)),
            "no complete image of migration 1",
        ),
        (
            2,
            with(&first, activate(1)),
            "Partition(0) already belongs to shard 2",
        ),
        (
            0,
            vec![release(1)],
            "Partition(0) does not belong to shard 0",
        ),
        (1, vec![release(1)], "migration 1 leaves shard 0"),
        (2, vec![release(1)], "migration 1 leaves shard 0"),
    ];
    let write = |dir: &Dir, shard: usize, steps: Vec<MigrationStep>| {
        let mut node = Node::start(&dir.0).unwrap();
        record(&mut node.shards[shard].1, steps, [""; 2]).unwrap();
    };
    each(cases, |(shard, steps, why)| {
        let wrong = dir.copy();
        write(&wrong, shard, steps);
        let content = fs::read(journal(&wrong, shard)).unwrap();
        for e in [read(&wrong).unwrap_err(), wrong.start_error()] {
            assert!(e.contains(why), "{why}: {e}");
        }
        assert_eq!(fs::read(journal(&wrong, shard)).unwrap(), content);
    });
    // The same image does not matter as long as its migration does not take place.
    write(&dir, 0, whole);
    assert_eq!(read(&dir), Ok(jobs));
    // The journals of an ordinary directory have none of these records.
    let ordinary = Dir::used();
    write(&ordinary, 0, vec![release(1)]);
    let e = read(&ordinary).unwrap_err();
    assert!(e.contains("record type 15"), "{e}");
}

/// A refusal writes nothing and changes nothing: the same shards accept another migration, which is the first one.
#[test]
fn a_refused_migration_leaves_no_trace() {
    let dir = busy();
    let mut node = Node::start(&dir.0).unwrap();
    // The jobs of the partition 6 are known to the target: one is waiting, the trace of the other one has not expired.
    node.push_to(2, ChannelRef::legacy(LINE), 68, 0);
    let done = reservation(&node.claimed(5, 61));
    node.shards[2].0.ack(done, now_ms()).unwrap();
    node.write(2);
    let known = |node: &mut Node| -> Vec<_> {
        let shards = node.shards.iter_mut();
        shards.map(|(s, _)| jobs(iter::once(s))).collect()
    };
    let (files, before) = (dir.content(), known(&mut node));
    for (source, target, numbers, why) in [
        (0, 2, &[][..], "not in increasing order"),
        (0, 2, &[3, 0], "not in increasing order"),
        (0, 2, &[0, 0], "not in increasing order"),
        (0, 2, &[0, 1], "Partition(1) does not belong to shard 0"),
        (1, 2, &[0], "Partition(0) does not belong to shard 1"),
        (0, 2, &[0, 6], "already known in shard 2"),
    ] {
        let e = node.migrate(source, target, numbers).unwrap_err();
        assert!(matches!(e, MigrationError::Refused(_)), "{e}");
        assert!(e.to_string().contains(why), "{e}");
        assert_eq!(dir.content(), files, "{why}");
        assert_eq!(known(&mut node), before, "{why}");
    }
    assert_eq!(node.migrate(0, 2, &GROUP).unwrap(), 1);
}

/// Nobody knows the partition of a job that is older than the activation: its shard gives nothing. It can still receive.
#[test]
fn a_shard_with_older_jobs_gives_nothing() {
    let dir = Dir::new();
    Node::start(&dir.0).unwrap().push(2, None, 20, 0);
    dir.activate(&dir.copy()).unwrap();
    let mut node = Node::start(&dir.0).unwrap();
    let files = dir.content();
    let e = node.migrate(2, 0, &[2]).unwrap_err().to_string();
    let why = "shard 2 has 1 job(s) and 0 trace(s) older than the activation";
    assert!(e.contains(why), "{e}");
    assert_eq!(dir.content(), files);
    node.migrate(0, 2, &GROUP).unwrap();
    drop(node);
    assert_eq!(read(&dir).unwrap()[&20].0, 2);
}

/// The start gives the jobs to their target before the source removes them. If the image cannot be taken, whatever the reason, the source still
/// has everything: without the last record of `ROUTES`, the directory is the one of before.
#[test]
fn the_source_keeps_its_jobs_until_the_target_has_them() {
    let dir = busy();
    let mut node = Node::start(&dir.0).unwrap();
    let jobs = node.jobs();
    // An image that no engine writes: one of its partitions does not move.
    let [zero, three] = GROUP.map(|n| node.partition(n));
    let entries = node.shards[0].0.image(&[zero, three]).unwrap();
    let routes = node.routes.as_mut().unwrap();
    let migration = routes.announce(0, 2, vec![zero]).unwrap();
    let image = Image {
        migration,
        entries,
        date: None,
    };
    record(&mut node.shards[2].1, image.steps(0, now_ms()), [""; 2]).unwrap();
    routes.commit().unwrap();
    drop(node);

    let files = dir.content();
    let why = "its partition does not move";
    assert!(read(&dir).unwrap_err().contains(why));
    assert!(dir.start_error().contains(why));
    assert_eq!(dir.content(), files, "the refused start changes nothing");
    let table = fs::read(dir.0.join(routes::FILE)).unwrap();
    dir.write(routes::FILE, &table[..table.len() - 21]);
    assert_eq!(Node::start(&dir.0).unwrap().jobs(), jobs);
}

/// The clock goes back after a purge, which no journal knows. The target then takes an identifier again, and so must every replay.
#[test]
fn a_clock_that_goes_back_does_not_close_the_directory() {
    let dir = Dir::divided();
    let mut node = Node::start(&dir.0).unwrap();
    let done = reservation(&node.claimed(2, 1));
    let (target, now) = (&mut node.shards[2].0, now_ms());
    target.ack(done, now).unwrap();
    target.tick(now + 48 * HOUR);
    node.write(2);
    assert_eq!(node.jobs(), Jobs::new());
    node.push_to(0, ChannelRef::legacy(LINE), 1, 0);
    node.write(0);
    node.migrate(0, 2, &GROUP).unwrap();
    drop(node);
    assert_eq!(read(&dir).unwrap()[&1].0, 2);
    let line = Node::start(&dir.0).unwrap().drain();
    assert_eq!(line, [vec![], vec![], vec![1]]);
}

/// SE-REPLAY-01: a retention is a setting of each start. The target takes the identifier of a purged trace again, by an image and then by a push. A
/// start with a longer retention finds these traces again: it must neither refuse the directory nor lose a job, also when it has to end the
/// migration itself.
#[test]
fn a_longer_retention_does_not_close_the_directory() {
    const DAY: u64 = 24 * HOUR;
    let each_retention = |ms: u64| {
        let mut cfg = Config::clone(&config());
        cfg.jobs.completed_retention_ms = ms;
        cfg.jobs.dead_retention_ms = ms;
        Arc::new(cfg)
    };
    let written = each_retention(HOUR);
    for (dead, interrupted) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = Dir::divided();
        let mut node = Node::start_with(&dir.0, &written).unwrap();
        // The job 1 ends in a partition of the shard 2, and its trace is purged.
        let end = |node: &mut Node, job: Reservation| {
            let (shard, now) = (&mut node.shards[2].0, now_ms());
            if dead {
                shard.nack(job, NackKind::Fail, now).unwrap();
            } else {
                shard.ack(job, now).unwrap();
            }
            shard.tick(now + 2 * HOUR);
            node.write(2);
            assert_eq!(node.jobs(), Jobs::new());
        };
        let first = reservation(&node.claimed(2, 1));
        end(&mut node, first);
        // The same identifier in a partition of the shard 0, which then moves to the shard 2.
        node.push_to(0, ChannelRef::legacy(LINE), 1, 0);
        node.write(0);
        if interrupted {
            node.stop_at("routes_commit_sync");
        } else {
            node.migrate(0, 2, &GROUP).unwrap();
            drop(node);
        }
        // Read with each retention, before anything else is written.
        for ms in [0, HOUR, DAY, 365 * DAY] {
            let copy = dir.copy();
            let mut node = Node::start_with(&copy.0, &each_retention(ms)).unwrap();
            assert_eq!(node.jobs()[&1].0, 2, "retention of {ms} ms");
            assert_eq!(node.table().unfinished(), None);
            assert_eq!(node.drain(), [vec![], vec![], vec![1]]);
        }
        // The identifier is used a third time, by a push to the shard that received it.
        let mut node = Node::start_with(&dir.0, &written).unwrap();
        let second = node.shards[2].0.claim(LINE, 60_000, now_ms());
        let second = reservation(&second.unwrap().unwrap());
        end(&mut node, second);
        node.push_to(5, ChannelRef::legacy(LINE), 1, 0);
        node.write(2);
        drop(node);
        for ms in [365 * DAY, 0, HOUR, DAY] {
            let mut node = Node::start_with(&dir.0, &each_retention(ms)).unwrap();
            assert_eq!(node.jobs()[&1].0, 2, "retention of {ms} ms");
            node.snapshot();
        }
        let line = Node::start_with(&dir.0, &written).unwrap().drain();
        assert_eq!(line, [vec![], vec![], vec![1]]);
    }
}

/// SE-REPLAY-01: the clock goes back before a start from a snapshot, which no longer has the trace of the job 1. The target takes this identifier
/// again, by a push or by an image, dated before the end of the first job. The snapshot is then damaged, and the previous one brings the trace back.
#[test]
fn a_clock_that_goes_back_before_a_start_does_not_close_the_directory() {
    TEST_RETAIN.with(|c| c.set(Some(2)));
    for by_an_image in [false, true] {
        let dir = Dir::divided();
        let mut node = Node::start(&dir.0).unwrap();
        let job = reservation(&node.claimed(2, 1));
        let snapshot = |node: &mut Node| {
            node.write(2);
            let (shard, wal) = &mut node.shards[2];
            wal.snapshot(&shard.encode_snapshot()).unwrap();
        };
        snapshot(&mut node);
        let (shard, later) = (&mut node.shards[2].0, now_ms() + 50_000);
        shard.ack(job, later).unwrap();
        shard.tick(later + 48 * HOUR);
        snapshot(&mut node);
        assert_eq!(node.jobs(), Jobs::new());
        drop(node);

        let mut node = Node::start(&dir.0).unwrap();
        let (number, owner) = if by_an_image { (0, 0) } else { (2, 2) };
        node.push_to(number, ChannelRef::legacy(LINE), 1, 0);
        node.write(owner);
        if by_an_image {
            node.migrate(0, 2, &GROUP).unwrap();
        }
        let jobs = node.jobs();
        drop(node);
        let snapshots = solid_snapshot::format::list(&dir.0.join("shard-2")).unwrap();
        assert_eq!(snapshots.len(), 2);
        fs::write(&snapshots[1].1, b"damaged").unwrap();
        assert_eq!(read(&dir), Ok(jobs), "by an image: {by_an_image}");
        let line = Node::start(&dir.0).unwrap().drain();
        assert_eq!(line, [vec![], vec![], vec![1]]);
    }
}

/// An image can bring the first job of an exact channel to a shard: `CHANNELS` must know this channel, as for any other job.
#[test]
fn the_channels_of_an_image_must_exist() {
    let dir = Dir::divided();
    let (lock, _) = open_data_dir(&dir.0, SHARDS).unwrap();
    let registry = ChannelRegistry::open(&lock, &dir.0, SHARDS, DEFAULT_QUOTA).unwrap();
    let channel = registry.resolve_or_create("orders").unwrap().channel();
    drop((registry, lock));
    let mut node = Node::start(&dir.0).unwrap();
    node.push_to(0, channel, 1, 0);
    node.write(0);
    node.migrate(0, 2, &GROUP).unwrap();
    drop(node);
    let (_lock, routes) = read_data_dir(&dir.0, SHARDS).unwrap();
    let open = |known: bool| {
        let (dir, registry) = (dir.0.join("shard-2"), Arc::new(move |_| known));
        inspect_shard(routes.as_ref(), &dir, 2, config(), now_ms(), registry).map(|r| r.0)
    };
    let job = open(true).unwrap().get_ref(1, now_ms()).unwrap();
    assert_eq!(job.channel, channel);
    let e = open(false).err().unwrap().to_string();
    assert!(e.contains("image: "), "{e}");
}

/// The shards of a directory do not open as long as a migration is not finished: one of them could serve partitions that it gave.
#[test]
fn a_shard_does_not_open_before_the_end_of_a_migration() {
    let dir = busy();
    Node::start(&dir.0).unwrap().stop_at("routes_commit_sync");
    let files = dir.content();
    let (lock, routes) = open_data_dir(&dir.0, SHARDS).unwrap();
    for n in 0..SHARDS {
        let shard = dir.0.join(format!("shard-{n}"));
        let (auth, known) = (lock.authority(), Arc::new(|_| true));
        let opened =
            recover_shard_durable_in(&auth, routes.as_ref(), &shard, n as u16, config(), known);
        let e = opened.err().unwrap().to_string();
        assert!(e.contains("`migration::finish` comes first"), "{e}");
    }
    assert_eq!(dir.content(), files);
}

/// A damaged snapshot gives way to the previous one, and the journal that follows this one brings the same migrations again.
#[test]
fn the_previous_snapshot_replays_the_migrations() {
    TEST_RETAIN.with(|c| c.set(Some(2)));
    let dir = busy();
    let mut node = Node::start(&dir.0).unwrap();
    node.snapshot();
    node.migrate(0, 2, &GROUP).unwrap();
    node.migrate(2, 1, &[0, 5]).unwrap();
    node.migrate(1, 0, &[0, 4]).unwrap();
    node.snapshot();
    let jobs = node.jobs();
    drop(node);
    assert_eq!(read(&dir).as_ref(), Ok(&jobs));
    for shard in 0..SHARDS {
        let list = solid_snapshot::format::list(&dir.0.join(format!("shard-{shard}"))).unwrap();
        let [_, (_, last)] = &list[..] else {
            panic!("shard {shard}: {list:?}")
        };
        fs::write(last, b"damaged").unwrap();
    }
    assert_eq!(read(&dir).as_ref(), Ok(&jobs));
    assert_eq!(Node::start(&dir.0).unwrap().jobs(), jobs);
}

struct Random(u64);
impl Random {
    fn below(&mut self, n: usize) -> usize {
        let next = self.0.wrapping_mul(6_364_136_223_846_793_005);
        self.0 = next.wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

/// Random operations, snapshots, migrations, stops and starts: every job stays in one shard, in its state, and no reservation of an earlier
/// start is accepted.
#[test]
fn random_lives_keep_every_job() {
    each(1..=8, |seed| {
        // One generation of snapshots, or two.
        TEST_RETAIN.with(|c| c.set(Some(1 + seed as u8 % 2)));
        let (dir, mut random) = (Dir::divided(), Random(seed));
        let (mut expected, mut left) = (Jobs::new(), Vec::<Reservation>::new());
        let (mut interrupted, mut finished) = (0, 0);
        for _life in 0..12 {
            let mut node = Node::start(&dir.0).unwrap();
            let mut jobs = node.jobs();
            assert!(jobs.keys().eq(expected.keys()), "seed {seed}");
            for (id, job) in &jobs {
                // The start gives back the jobs that were claimed.
                let given_back = left.iter().any(|r| r.job_id == *id);
                assert!(given_back || *job == expected[id], "seed {seed}, job {id}");
                assert_eq!(job.0, expected[id].0, "seed {seed}, job {id}");
                assert!(!job.1.contains("Claimed"), "seed {seed}, job {id}");
            }
            for (shard, _) in &mut node.shards {
                for old in &left {
                    assert!(shard.ack(*old, now_ms()).is_err(), "seed {seed}: {old:?}");
                }
            }
            for _ in 0..random.below(4) {
                let source = random.below(SHARDS);
                let target = (source + 1 + random.below(SHARDS - 1)) % SHARDS;
                let owned = (0..12).filter(|n| node.owner(*n) == source);
                let group: Vec<u32> = owned.filter(|_| random.below(2) == 0).collect();
                if group.is_empty() {
                    continue;
                }
                let mut took_place = true;
                if random.below(3) > 0 {
                    node.migrate(source, target, &group).unwrap();
                    finished += 1;
                } else {
                    let n = random.below(BEFORE.len() + AFTER.len());
                    took_place = n >= BEFORE.len();
                    arm(BEFORE.iter().chain(&AFTER).nth(n).copied());
                    assert!(node.migrate(source, target, &group).is_err());
                    arm(None);
                    drop(node);
                    node = Node::start(&dir.0).unwrap();
                    interrupted += 1;
                }
                let gone = |id: u128| took_place && group.contains(&partition_of(id));
                let there = jobs.iter_mut().filter(|(id, _)| gone(**id));
                there.for_each(|(_, job)| job.0 = target);
                assert_eq!(node.jobs(), jobs, "seed {seed}");
            }
            let mut claimed = Vec::new();
            for _ in 0..random.below(80) {
                let (id, n) = (1 + random.below(IDS as usize) as u128, random.below(SHARDS));
                let (shard, now) = (&mut node.shards[n].0, now_ms());
                match random.below(9) {
                    0..=4 => {
                        let delay_ms = [0, 0, HOUR][random.below(3)];
                        let known = node.jobs().contains_key(&id);
                        if !known {
                            node.push_to(partition_of(id), ChannelRef::legacy(LINE), id, delay_ms);
                        }
                    }
                    5 | 6 => claimed.extend(
                        shard
                            .claim(LINE, 60_000, now)
                            .unwrap()
                            .map(|job| (n, reservation(&job))),
                    ),
                    7 if !claimed.is_empty() => {
                        let (n, r) = claimed.swap_remove(random.below(claimed.len()));
                        let shard = &mut node.shards[n].0;
                        match random.below(3) {
                            0 => shard.nack(r, NackKind::Fail, now).unwrap(),
                            1 => shard
                                .nack(
                                    r,
                                    NackKind::Retry {
                                        delay_ms: Some(HOUR),
                                    },
                                    now,
                                )
                                .unwrap(),
                            _ => shard.ack(r, now).unwrap(),
                        }
                    }
                    _ => drop(shard.cancel(id, now)),
                }
            }
            (0..SHARDS).for_each(|n| node.write(n));
            if random.below(3) == 0 {
                node.snapshot();
            }
            left.extend(claimed.into_iter().map(|(_, r)| r));
            expected = node.jobs();
        }
        assert!(interrupted > 0 && finished > 0, "seed {seed}");
    });
}
