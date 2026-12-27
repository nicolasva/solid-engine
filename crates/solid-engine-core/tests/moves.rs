//! Moves of partitions between the shards of an activated directory. The clock is virtual.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{BackoffStrategy, Config, Durability};
use solid_engine_core::partition::{Partition, Partitions};
use solid_engine_core::record::{MigrationStep, Record};
use solid_engine_core::shard::{AutoPush, Shard};
use solid_engine_core::*;
use std::sync::Arc;

/// Width of a slice of the retention: with dates that are multiples of it, a trace is purged exactly at its date in every shard.
const SLICE: u64 = 128;
const T0: u64 = 1_000 * SLICE;

fn config() -> Arc<Config> {
    let mut c = Config::default();
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = 4 * SLICE;
    c.jobs.dead_retention_ms = 8 * SLICE;
    c.jobs.retry.strategy = BackoffStrategy::Exponential;
    c.jobs.retry.base_delay_ms = 100;
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn shard(partitions: Option<Partitions>, id: usize, cfg: &Arc<Config>) -> Shard {
    let mut s = Shard::new_in(partitions, id as u16, cfg.clone());
    s.set_incarnation(1);
    s
}

fn request(id: u128, delay_ms: u64) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 0,
        priority: (id % 3) as u8,
        max_attempts: 3,
        delay_ms,
        partition_key: vec![],
        payload: id.to_le_bytes()[..(id % 16) as usize].to_vec(),
    }
}

fn reservation(c: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
}

struct Random(u64);
impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

/// The shards of an activated directory, and one shard that receives the same operations and never moves anything.
struct Twins {
    cfg: Arc<Config>,
    all: Partitions,
    shards: Vec<Shard>,
    reference: Shard,
    /// One partition for each channel: the order of the claims is then the same in one shard and in several.
    channels: Vec<(ChannelRef, Partition)>,
    owner: Vec<usize>,
    /// The same reservation in the shards and in the reference: only its number differs.
    leases: Vec<(Reservation, Reservation)>,
    migrations: u64,
    now: u64,
}

const CHANNELS: usize = 12;
const IDS: u128 = 240;

impl Twins {
    fn new(shards: usize) -> Self {
        let (cfg, all) = (config(), Partitions::for_shards(shards).unwrap());
        let channel = |n: usize| match n % 2 {
            0 => ChannelRef::legacy(n as u16),
            _ => ChannelRef::exact(n as u32).unwrap(),
        };
        let mut channels: Vec<(ChannelRef, Partition)> = Vec::new();
        for n in 0..CHANNELS {
            let mut partitions = (0..=u8::MAX).map(|key| all.of(channel(n), &[key]));
            let new = partitions.find(|p| channels.iter().all(|c| c.1 != *p));
            channels.push((channel(n), new.unwrap()));
        }
        Self {
            shards: (0..shards).map(|id| shard(Some(all), id, &cfg)).collect(),
            reference: shard(None, 0, &cfg),
            owner: channels
                .iter()
                .map(|(_, p)| all.initial_owner(*p))
                .collect(),
            cfg,
            all,
            channels,
            leases: Vec::new(),
            migrations: 0,
            now: T0,
        }
    }

    /// The shard that has the job `id`, and the reference.
    fn of(&mut self, id: u128) -> (&mut Shard, &mut Shard) {
        let owner = self.owner[id as usize % CHANNELS];
        (&mut self.shards[owner], &mut self.reference)
    }

    fn push(&mut self, id: u128, delay_ms: u64, auto: bool) {
        let ((channel, partition), now) = (self.channels[id as usize % CHANNELS], self.now);
        let (a, b) = self.of(id);
        let req = request(id, delay_ms);
        let a = a.push_in(Some(partition), channel, req.clone(), auto, now);
        let b = b.push_ref_marked(channel, req, auto, now);
        match (a.unwrap(), b.unwrap()) {
            (AutoPush::Done(a), AutoPush::Done(b)) => assert_eq!(a, b),
            (AutoPush::Collision(a), AutoPush::Collision(b)) => assert_eq!(a, b),
            _ => panic!("push of {id}: two answers"),
        }
    }

    /// False if the channel is empty.
    fn claim(&mut self, n: usize) -> bool {
        let ((channel, _), now) = (self.channels[n], self.now);
        let (a, b) = self.of(n as u128);
        let a = a.claim_ref(channel, 300, now).unwrap();
        let b = b.claim_ref(channel, 300, now).unwrap();
        let (Some(a), Some(b)) = (&a, &b) else {
            assert_eq!((&a, &b), (&None, &None), "channel {n}");
            return false;
        };
        self.leases.push((reservation(a), reservation(b)));
        let same = |c: &ClaimedJob| ClaimedJob {
            reservation_id: 0,
            ..c.clone()
        };
        assert_eq!(same(a), same(b), "channel {n}");
        true
    }

    fn finish(&mut self, n: usize, how: usize) {
        let now = self.now;
        let (a, b) = self.leases.swap_remove(n);
        let (s, r) = self.of(a.job_id);
        let retry = |delay_ms| NackKind::Retry { delay_ms };
        let answers = match how {
            0 => (
                s.nack(a, NackKind::Fail, now),
                r.nack(b, NackKind::Fail, now),
            ),
            1 => (s.nack(a, retry(None), now), r.nack(b, retry(None), now)),
            2 => (
                s.nack(a, retry(Some(0)), now),
                r.nack(b, retry(Some(0)), now),
            ),
            3 => {
                let answers = (s.extend_lease(a, 500, now), r.extend_lease(b, 500, now));
                self.leases.push((a, b));
                (answers.0.map(|_| ()), answers.1.map(|_| ()))
            }
            _ => (s.ack(a, now), r.ack(b, now)),
        };
        assert_eq!(answers.0, answers.1, "job {}", a.job_id);
    }

    /// Moves some channels of a shard, and partitions without any job.
    fn move_some(&mut self, random: &mut Random) {
        let source = random.below(self.shards.len());
        let target = (source + 1 + random.below(self.shards.len() - 1)) % self.shards.len();
        let mut moved = [false; CHANNELS];
        for (n, moved) in moved.iter_mut().enumerate() {
            *moved = self.owner[n] == source && random.below(2) == 0;
        }
        let held = self.shards[source].held_partitions().unwrap().clone();
        let empty = (0..self.all.count()).filter_map(|n| self.all.get(n));
        let empty = empty.filter(|p| held.contains(*p) && self.channels.iter().all(|c| c.1 != *p));
        let mut group: Vec<Partition> = empty.take(random.below(3)).collect();
        group.extend(
            (0..CHANNELS)
                .filter(|n| moved[*n])
                .map(|n| self.channels[n].1),
        );
        self.migrations += 1;
        let (m, now) = (self.migrations, self.now);
        let image = self.shards[source].image(&group).unwrap();
        let date = self.shards[target].image_date(now);
        self.shards[target]
            .receive(m, &group, &image, date)
            .unwrap();
        self.shards[source].release(m, &group).unwrap();
        for (id, _) in &image {
            assert_eq!(self.shards[source].partition_of(*id), None, "job {id}");
        }
        for n in (0..CHANNELS).filter(|n| moved[*n]) {
            self.owner[n] = target;
        }
    }

    fn advance(&mut self, slices: u64) {
        self.now += slices * SLICE;
        self.reference.tick(self.now);
        for s in &mut self.shards {
            s.tick(self.now);
        }
    }

    fn restart(&mut self, n: usize) {
        let blob = self.shards[n].encode_snapshot();
        let read = Shard::from_snapshot_in(Some(self.all), n as u16, self.cfg.clone(), &blob);
        self.shards[n] = read.unwrap();
        self.shards[n].set_incarnation(1);
        self.shards[n].tick(self.now);
        assert_eq!(self.shards[n].encode_snapshot().len(), blob.len());
    }

    fn compare(&mut self) {
        let now = self.now;
        for id in 1..=IDS {
            let (a, b) = self.of(id);
            let (a, b) = (a.get_ref(id, now), b.get_ref(id, now));
            assert_eq!(format!("{a:?}"), format!("{b:?}"), "job {id} at {now}");
        }
        let mut sum = [0; 6];
        for s in &mut self.shards {
            let s = s.stats(None, now);
            let states = [
                s.ready,
                s.claimed,
                s.completed,
                s.scheduled,
                s.dead,
                s.cancelled,
            ];
            sum.iter_mut().zip(states).for_each(|(sum, n)| *sum += n);
        }
        let r = self.reference.stats(None, now);
        let states = [
            r.ready,
            r.claimed,
            r.completed,
            r.scheduled,
            r.dead,
            r.cancelled,
        ];
        assert_eq!(sum, states, "at {now}");
        for n in 0..self.all.count() {
            let p = self.all.get(n).unwrap();
            let holders = self
                .shards
                .iter()
                .filter(|s| s.held_partitions().unwrap().contains(p));
            assert_eq!(holders.count(), 1, "{p:?}");
        }
    }
}

/// Random operations and moves: every answer, every state and every order is the one of a shard that never moves anything.
#[test]
fn a_move_changes_no_answer() {
    std::thread::scope(|scope| {
        for (shards, seed) in [(2, 1), (3, 2), (4, 3), (4, 4)] {
            scope.spawn(move || compare_with_one_shard(shards, seed));
        }
    });
}

fn compare_with_one_shard(shards: usize, seed: u64) {
    let mut t = Twins::new(shards);
    let mut random = Random(seed);
    let (mut claimed_moves, mut steps) = (0, 0);
    while steps < 12_000 {
        steps += 1;
        match random.below(24) {
            0..=9 => {
                let delay = [0, 0, 0, 200, 900][random.below(5)];
                let id = 1 + random.below(IDS as usize) as u128;
                t.push(id, delay, random.below(5) == 0);
            }
            10..=14 => {
                t.claim(random.below(CHANNELS));
            }
            15..=18 if !t.leases.is_empty() => {
                t.finish(random.below(t.leases.len()), random.below(8));
            }
            19 => {
                let (id, now) = (1 + random.below(IDS as usize) as u128, t.now);
                let (a, b) = t.of(id);
                assert_eq!(a.cancel(id, now), b.cancel(id, now));
            }
            20 => t.advance(1 + random.below(3) as u64),
            21 => t.restart(random.below(shards)),
            _ => {
                claimed_moves += t.leases.len();
                t.move_some(&mut random);
            }
        }
        if steps % 20 == 0 {
            t.compare();
        }
    }
    assert!(claimed_moves > 0);
    // Everything that remains is claimed in the same order.
    t.advance(100);
    for n in 0..CHANNELS {
        while t.claim(n) {
            t.finish(t.leases.len() - 1, 4);
        }
    }
    t.compare();
    assert_eq!(t.reference.stats(None, t.now).ready, 0);
}

/// Partition `n` of the shard `id`, in a directory of two shards.
fn own(id: u32, n: u32) -> Partition {
    two().get(id + 2 * n).unwrap()
}

fn two() -> Partitions {
    Partitions::for_shards(2).unwrap()
}

fn channel() -> ChannelRef {
    ChannelRef::legacy(7)
}

fn push(s: &mut Shard, partition: Partition, id: u128, delay_ms: u64, now: u64) {
    let pushed = s.push_in(Some(partition), channel(), request(id, delay_ms), true, now);
    assert!(matches!(pushed, Ok(AutoPush::Done(_))), "push of {id}");
}

/// Claims the next job and ends it.
fn complete(s: &mut Shard, now: u64) -> u128 {
    let c = s.claim_ref(channel(), 300, now).unwrap().unwrap();
    s.ack(reservation(&c), now).unwrap();
    c.job_id
}

/// A refused image changes nothing in the shard that would have received it.
#[test]
fn an_image_that_the_target_cannot_take_is_refused() {
    let cfg = config();
    let (mut source, mut target) = (shard(Some(two()), 0, &cfg), shard(Some(two()), 1, &cfg));
    let group = [own(0, 3), own(0, 4)];
    push(&mut source, group[0], 1, 0, T0);
    push(&mut source, group[1], 2, 900, T0);
    push(&mut source, own(0, 5), 3, 0, T0);
    let image = source.image(&group).unwrap();
    let mut ids: Vec<u128> = image.iter().map(|(id, _)| *id).collect();
    ids.sort();
    assert_eq!(ids, [1, 2]);

    let before = target.encode_snapshot();
    let mut refused = |group: &[Partition], image: &[(u128, Vec<u8>)], why: &str| {
        let error = target.receive(1, group, image, T0).unwrap_err();
        assert!(error.contains(why), "{error}");
        assert_eq!(target.encode_snapshot(), before);
    };
    refused(
        &[own(0, 3), own(1, 0)],
        &image,
        "already belongs to shard 1",
    );
    refused(&group[..1], &image, "its partition does not move");
    refused(&group, &[&image[..], &image[..1]].concat(), "present twice");
    let mut wrong = image.clone();
    wrong[0].0 = 9;
    refused(&group, &wrong, "damaged entry");
    for n in 0..image[0].1.len() {
        wrong = image.clone();
        wrong[0].1.truncate(n);
        refused(&group, &wrong, &format!("job {:#x}", wrong[0].0));
    }
    wrong = image.clone();
    wrong[0].1.push(0);
    refused(&group, &wrong, "damaged entry");
    // A job without a known partition stays where it is: it was created before the activation.
    wrong = image.clone();
    wrong[0].1[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
    refused(&group, &wrong, "its partition does not move");

    // The same identifier in another partition of the target: an active job, then its trace until its last day.
    push(&mut target, own(1, 0), 2, 0, T0);
    let known = "already known in shard 1";
    assert!(target
        .receive(1, &group, &image, T0)
        .unwrap_err()
        .contains(known));
    assert_eq!(complete(&mut target, T0), 2);
    let end = T0 + 4 * SLICE;
    assert!(target
        .receive(1, &group, &image, end - 1)
        .unwrap_err()
        .contains(known));
    assert_eq!(target.partition_of(2), Some(own(1, 0)));
    target.receive(1, &group, &image, end).unwrap();
    assert_eq!(target.partition_of(2), Some(group[1]));
    assert_eq!(target.get_ref(2, T0).unwrap().state, JobState::Scheduled);
    assert_eq!(
        target.sizes()[2],
        0,
        "the trace that was replaced is no longer expected"
    );

    // Both shards refuse the group a second time, and the source gives only what it has.
    assert!(target.receive(2, &group, &[], end).is_err());
    assert!(source.release(1, &[own(0, 3), own(1, 0)]).is_err());
    assert_eq!(source.partition_of(1), Some(group[0]));
    source.release(1, &group).unwrap();
    assert!(source.release(2, &group).is_err());
    assert_eq!(source.partition_of(3), Some(own(0, 5)));
    let refusal = source.push_in(Some(group[0]), channel(), request(8, 0), true, T0);
    assert_eq!(refusal.err().unwrap().message, "partition_not_owned");
    push(&mut target, group[0], 8, 0, T0);

    let mut plain = shard(None, 0, &cfg);
    assert!(plain.receive(1, &[], &[], T0).is_err() && plain.release(1, &[]).is_err());
}

/// Between two lives of the engine, a job goes to another shard. The shard that had given a reservation still refuses it, with the same answer.
#[test]
fn a_reservation_of_a_previous_life_is_refused_wherever_its_job_is() {
    let cfg = config();
    let (mut source, mut target) = (shard(Some(two()), 0, &cfg), shard(Some(two()), 1, &cfg));
    let group = [own(0, 0)];
    push(&mut source, group[0], 1, 0, T0);
    push(&mut source, group[0], 2, 0, T0);
    push(&mut source, own(0, 1), 3, 0, T0);
    let claims = [(); 3].map(|_| source.claim_ref(channel(), 300, T0).unwrap().unwrap());
    let mut old = claims.map(|c| reservation(&c));
    source.ack(old[0], T0).unwrap();
    // Unknown everywhere, as after the purge of its trace.
    let gone = Reservation {
        job_id: 4,
        ..old[0]
    };
    old.sort_by_key(|r| r.job_id);

    let blob = source.encode_snapshot();
    let mut source = Shard::from_snapshot_in(Some(two()), 0, cfg.clone(), &blob).unwrap();
    for s in [&mut source, &mut target] {
        s.set_incarnation(2);
        s.finish_recovery(T0);
    }
    let refusal = |s: &mut Shard, r: Reservation| {
        let codes = [
            s.ack(r, T0).unwrap_err().code,
            s.nack(r, NackKind::Fail, T0).unwrap_err().code,
            s.extend_lease(r, 500, T0).unwrap_err().code,
        ];
        assert!(codes.iter().all(|c| *c == codes[0]), "{codes:?}");
        codes[0]
    };
    let (stale, unknown) = (ErrorCode::StaleReservation, ErrorCode::NotFound);
    assert_eq!(old.map(|r| refusal(&mut source, r)), [stale; 3]);
    assert_eq!(refusal(&mut source, gone), unknown);

    let image = source.image(&group).unwrap();
    target.receive(1, &group, &image, T0).unwrap();
    source.release(1, &group).unwrap();
    assert_eq!(source.partition_of(1), None);
    assert_eq!(old.map(|r| refusal(&mut source, r)), [stale; 3]);
    // It may have left, too. A reservation of this life has not: nothing moves before the next one.
    assert_eq!(refusal(&mut source, gone), stale);
    push(&mut source, own(0, 1), 5, 0, T0);
    let now = source.claim_ref(channel(), 300, T0).unwrap().unwrap();
    let mut present = reservation(&now);
    present.job_id = 4;
    assert_eq!(refusal(&mut source, present), unknown);
    // The other shard has given nothing.
    assert_eq!(refusal(&mut target, gone), unknown);
    assert_eq!(refusal(&mut target, old[0]), stale);
}

/// `check_image` refuses what `receive` would take in a replay: the shard could not work with it.
#[test]
fn the_target_needs_room_and_a_higher_incarnation() {
    let mut small = Config::clone(&config());
    small.limits.max_jobs_per_shard = 5;
    let small = Arc::new(small);
    let (mut source, mut target) = (shard(Some(two()), 0, &small), shard(Some(two()), 1, &small));
    let group = [own(0, 0)];
    for id in 1..=3 {
        push(&mut source, group[0], id, 0, T0);
    }
    complete(&mut source, T0);
    push(&mut target, own(1, 0), 11, 0, T0);
    push(&mut target, own(1, 0), 12, 0, T0);
    complete(&mut target, T0);
    let image = source.image(&group).unwrap();
    assert_eq!(target.check_image(&group, &image, T0), Ok(()));
    push(&mut target, own(1, 0), 13, 0, T0);
    let e = target.check_image(&group, &image, T0).unwrap_err();
    let room = "shard 1 has 3 jobs and traces: no room for 3 more";
    assert!(e.contains(room), "{e}");
    assert!(target
        .check_image(&[own(1, 0)], &[], T0)
        .is_err_and(|e| e.contains("already belongs")));

    // The token of the completed job comes from the second start of the source, or of the target.
    let cfg = config();
    for (incarnation, accepted) in [(1, false), (2, true)] {
        let (mut source, mut target) = (shard(Some(two()), 0, &cfg), shard(Some(two()), 1, &cfg));
        source.set_incarnation(2);
        target.set_incarnation(incarnation);
        push(&mut source, group[0], 1, 0, T0);
        complete(&mut source, T0);
        let image = source.image(&group).unwrap();
        match target.check_image(&group, &image, T0) {
            Ok(()) => assert!(accepted),
            Err(e) => assert!(!accepted && e.contains("above the incarnation 1"), "{e}"),
        }
        target.receive(1, &group, &image, T0).unwrap();
    }
}

/// An image is written at once: a larger group moves in several times.
#[test]
fn an_image_has_a_largest_size() {
    let mut s = shard(Some(two()), 0, &config());
    let mut push = |partition: u32, id: u128, payload: Vec<u8>| {
        let req = PushRequest {
            payload,
            ..request(id, 0)
        };
        let pushed = s.push_in(Some(own(0, partition)), channel(), req, true, T0);
        assert!(matches!(pushed, Ok(AutoPush::Done(_))));
    };
    for id in 1..=100_000 {
        push(0, id, vec![]);
    }
    push(1, 100_001, vec![]);
    // 64 MiB less than the size of an entry, then one byte more.
    const ENTRY: usize = 98;
    for id in 0..63 {
        push(2, 200_000 + id, vec![0; (1 << 20) - ENTRY]);
    }
    push(2, 200_063, vec![0; (1 << 20) - ENTRY]);
    push(3, 200_064, vec![]);
    let size = |partitions: &[u32]| {
        let group: Vec<Partition> = partitions.iter().map(|n| own(0, *n)).collect();
        s.image(&group).map(|image| image.len())
    };
    assert_eq!(size(&[0]), Ok(100_000));
    let e = size(&[0, 1]).unwrap_err();
    assert!(e.starts_with("100001 jobs and traces, "), "{e}");
    assert_eq!(size(&[2]), Ok(64));
    let e = size(&[2, 3]).unwrap_err();
    assert!(e.contains("65 jobs and traces, 67108962 bytes"), "{e}");
}

/// Steps in a journal: one form for each of them, that a directory without partitions does not know.
#[test]
fn the_steps_of_a_migration_have_one_form() {
    let entry = [7; 9];
    let steps = [
        MigrationStep::ImageBegin {
            migration: 1,
            source: 2,
        },
        MigrationStep::ImageEntry {
            job_id: u128::MAX,
            entry: &entry,
        },
        MigrationStep::ImageEnd {
            migration: u64::MAX,
            entries: 4,
            checksum: 5,
            date: 6,
        },
        MigrationStep::Activate { migration: 7 },
        MigrationStep::Release { migration: 8 },
    ];
    for (kind, step) in (11..).zip(steps) {
        let (written, id, payload) = step.encoded();
        let read = |id, payload: &[u8]| MigrationStep::decode(kind, id, payload).is_ok();
        assert_eq!(written, kind);
        assert_eq!(MigrationStep::decode(kind, id, &payload), Ok(Some(step)));
        assert!(Record::decode(kind, id, &payload).is_err());
        assert!(Record::decode_in(two(), kind, id, &payload).is_err());
        // The reader of the image checks the content of an entry.
        if !matches!(step, MigrationStep::ImageEntry { .. }) {
            assert!((0..payload.len()).all(|n| !read(id, &payload[..n])));
            assert!(!read(id, &[&payload[..], &[0]].concat()));
            assert!(!read(1 << 64, &payload));
        }
    }
    for kind in [0, 1, 10, 16, 255] {
        assert_eq!(MigrationStep::decode(kind, 1, &[]), Ok(None));
    }
}

/// The clock goes back after a purge: the date of the image stays after the purge, so that the replay agrees with what this shard has done.
#[test]
fn the_date_of_an_image_is_never_before_a_purge() {
    let mut s = shard(Some(two()), 0, &config());
    assert_eq!(s.image_date(T0), T0);
    push(&mut s, own(0, 0), 1, 0, T0);
    complete(&mut s, T0);
    let end = T0 + 4 * SLICE;
    s.tick(end + 10);
    assert_eq!(s.image_date(end + 10), end + 10);
    assert_eq!(s.image_date(T0), end);
}

/// Bytes after the marker of a snapshot V4: they are on disk for as long as the directory exists.
#[test]
fn a_snapshot_keeps_the_partitions_that_have_moved() {
    let cfg = config();
    let mut s = shard(Some(two()), 0, &cfg);
    let list = |s: &Shard| {
        let blob = s.encode_snapshot();
        let end = 16 + 13 * u32::from_le_bytes(blob[12..16].try_into().unwrap()) as usize;
        blob[8..end]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    assert_eq!(list(&s), "0002000000000000");
    s.receive(3, &[own(1, 2), own(1, 0)], &[], T0).unwrap();
    s.release(4, &[own(0, 4), own(1, 2)]).unwrap();
    s.receive(258, &[own(0, 4)], &[], T0).unwrap();
    s.release(259, &[own(0, 0)]).unwrap();
    let expected = concat!(
        "00020000 04000000 ", // partitions of the directory, partitions that have moved
        "00000000 00 0301000000000000 ", // partition, held, last migration
        "01000000 01 0300000000000000 ",
        "05000000 00 0400000000000000 ",
        "08000000 01 0201000000000000"
    );
    assert_eq!(list(&s), expected.replace(' ', ""));
    push(&mut s, own(1, 0), 1, 0, T0);
    push(&mut s, own(0, 4), 2, 0, T0);

    let blob = s.encode_snapshot();
    let open = |blob: &[u8]| Shard::from_snapshot_in(Some(two()), 0, cfg.clone(), blob);
    let again = open(&blob).unwrap();
    assert_eq!(again.held_partitions(), s.held_partitions());
    assert_eq!(again.image(&[own(1, 0)]), s.image(&[own(1, 0)]));
    let refused = |at: usize, value: u8, why: &str| {
        let mut blob = blob.clone();
        blob[at] = value;
        let error = open(&blob).err().unwrap();
        assert!(error.contains(why), "{error}");
    };
    refused(8, 1, "513 partitions, expected 512");
    refused(12, 3, ""); // the last one becomes the beginning of the jobs
    refused(16, 1, "wrong list of moved partitions at 1"); // the same partition twice
    refused(17, 2, "wrong list of moved partitions at 512"); // outside the directory
    refused(20, 2, "wrong list"); // neither held nor given
    refused(34, 0, "wrong list"); // no migration has the number 0
    refused(33, 0, "Partition(1) does not belong to shard 0"); // given, but its job is here
}

/// Repeated moves of the same group leave nothing behind them: neither in the tables nor in the queues.
#[test]
fn repeated_moves_leave_nothing_behind() {
    let cfg = config();
    let mut shards = [shard(Some(two()), 0, &cfg), shard(Some(two()), 1, &cfg)];
    let group = [own(0, 0), own(0, 1)];
    // A trace that stays in each shard: `tick` does not look behind it before its date.
    for (id, s) in shards.iter_mut().enumerate() {
        push(s, own(id as u32, 9), 200, 0, T0);
        complete(s, T0);
    }
    // Ready, scheduled, claimed and completed jobs; the leases and the dates are far away.
    for id in 1..=80 {
        push(&mut shards[0], group[id as usize % 2], id, 0, T0);
    }
    for _ in 0..20 {
        complete(&mut shards[0], T0);
        let claimed = shards[0].claim_ref(channel(), 300_000, T0).unwrap();
        assert!(claimed.is_some());
    }
    for id in 101..=120 {
        push(&mut shards[0], group[0], id, 86_400_000, T0);
    }
    for m in 1..=2_000 {
        let (from, to) = ((m + 1) as usize % 2, m as usize % 2);
        let image = shards[from].image(&group).unwrap();
        shards[to].receive(m, &group, &image, T0).unwrap();
        shards[from].release(m, &group).unwrap();
        for s in &mut shards {
            s.tick(T0);
        }
    }
    let [all, _, retention, leases, scheduled, ready] = shards[0].sizes();
    assert_eq!(
        [all, retention, leases, scheduled, ready],
        [101, 21, 20, 20, 40]
    );
    let [all, _, retention, leases, scheduled, ready] = shards[1].sizes();
    assert_eq!([all, retention, leases, scheduled, ready], [1, 1, 0, 0, 0]);
    assert_eq!(shards[1].stats(None, T0).ready, 0);
    for s in &shards {
        assert_eq!(s.held_partitions().unwrap().moved().count(), 2);
    }
}
