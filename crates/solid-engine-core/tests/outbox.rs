//! Jobs of a source in one shard: held jobs, gate of the channels, marks, dead jobs. The clock is virtual, the relay is the test.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{BackoffStrategy, Config, Durability};
use solid_engine_core::outbox::{Admission, Intent, Refusal, Reports, Source};
use solid_engine_core::partition::{Partition, Partitions};
use solid_engine_core::record::Record;
use solid_engine_core::shard::{AutoPush, Shard};
use solid_engine_core::*;
use std::sync::Arc;

/// Width of a slice of the retention: with dates that are multiples of it, a trace is purged exactly at its date.
const SLICE: u64 = 128;
const T0: u64 = 13_281_250_000 * SLICE;
const RETENTION: u64 = 4 * SLICE;
const DEAD_RETENTION: u64 = 8 * SLICE;
/// First date that only a held job has.
const HELD: u64 = 1 << 63;

/// Channels of the source, one of each kind.
const ORDERS: ChannelRef = ChannelRef::legacy(7);
fn emails() -> ChannelRef {
    ChannelRef::exact(70_000).unwrap()
}
/// Channel of the direct clients.
const DIRECT: ChannelRef = ChannelRef::legacy(1);

fn config(max_jobs: usize) -> Arc<Config> {
    let mut c = Config::default();
    c.storage.durability = Durability::Strict;
    c.storage.data_dir = Some("unused".into());
    c.jobs.completed_retention_ms = RETENTION;
    c.jobs.dead_retention_ms = DEAD_RETENTION;
    c.jobs.default_max_attempts = 4;
    c.jobs.retry.strategy = BackoffStrategy::Fixed;
    c.jobs.retry.base_delay_ms = SLICE;
    c.jobs.retry.jitter = 0.0;
    c.limits.max_payload_bytes = 100;
    c.limits.max_jobs_per_shard = max_jobs;
    Arc::new(c)
}

/// A shard, its journal and the state that it shares with the relay.
struct Engine {
    cfg: Arc<Config>,
    partitions: Option<Partitions>,
    shard: Shard,
    source: Arc<Source>,
    /// Type, job and content of each record, as in the WAL.
    journal: Vec<(u8, u128, Vec<u8>)>,
    incarnation: u32,
}

impl Engine {
    fn new(cfg: Arc<Config>, partitions: Option<Partitions>) -> Self {
        let mut engine = Self {
            shard: Shard::new_in(partitions, 0, cfg.clone()),
            source: Arc::new(Source::new(vec![ORDERS, emails()], 1)),
            journal: vec![],
            incarnation: 0,
            cfg,
            partitions,
        };
        engine.start(T0);
        engine.source.set_open(true);
        engine
    }

    /// End of a start: the state is read, no command has come yet.
    fn start(&mut self, now: u64) {
        self.incarnation += 1;
        self.shard.set_incarnation(self.incarnation);
        self.source = Arc::new(Source::new(vec![ORDERS, emails()], 1));
        self.shard.set_logging(true);
        self.shard.set_sources(std::slice::from_ref(&self.source));
        self.shard.finish_recovery(now);
        self.flush();
    }

    /// Restart from the journal alone.
    fn restart(&mut self, now: u64) {
        self.flush();
        self.shard = Shard::new_in(self.partitions, 0, self.cfg.clone());
        for written in &self.journal {
            let (record, partition) = self.read(written);
            self.shard.apply_in(partition, &record).unwrap();
        }
        self.start(now);
    }

    fn read(&self, (kind, id, content): &(u8, u128, Vec<u8>)) -> (Record, Option<Partition>) {
        match self.partitions {
            Some(all) => Record::decode_in(all, *kind, *id, content).unwrap(),
            None => (Record::decode(*kind, *id, content).unwrap(), None),
        }
    }

    fn last_record(&self) -> Record {
        self.read(self.journal.last().unwrap()).0
    }

    /// Restart from a snapshot.
    fn restart_from_snapshot(&mut self, now: u64) {
        self.flush();
        let image = self.shard.encode_snapshot();
        self.shard = Shard::from_snapshot_in(self.partitions, 0, self.cfg.clone(), &image).unwrap();
        self.start(now);
    }

    /// The disk has everything, the relay learns what changed. Returns the number of records.
    fn flush(&mut self) -> usize {
        let batch = self.shard.take_batch();
        let before = self.journal.len();
        self.journal.extend(batch.encoded());
        self.shard.take_duplicate_answered();
        if let Some(news) = self.shard.take_news() {
            news.tell(true);
        }
        self.journal.len() - before
    }

    fn intent(&self, id: u128) -> Intent {
        Intent {
            batch: self.source.next_batch(),
            job_id: id,
            channel: ORDERS,
            partition: self.partitions.map(|p| p.of(ORDERS, b"key")),
            priority: 3,
            max_attempts: 0,
            payload: vec![id as u8; 5],
            again: false,
        }
    }

    fn admit(&mut self, id: u128, now: u64) {
        let intent = self.intent(id);
        assert_eq!(self.shard.admit_held(intent, now), Ok(Admission::Held));
    }

    fn deliver(&mut self, id: u128, mark: u64, now: u64) {
        self.admit(id, now);
        assert_eq!(self.shard.release_held(id, 0, mark, now), Ok(true));
    }

    /// Gives the next job of the source to a worker.
    fn claim(&mut self, now: u64) -> ClaimedJob {
        self.shard.claim_ref(ORDERS, 1_000, now).unwrap().unwrap()
    }

    fn finished(&mut self, last: u64) -> Option<u64> {
        self.flush();
        self.source.finished(last)
    }
}

fn request(id: u128, channel: ChannelRef) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: channel.legacy_id().unwrap_or(0),
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; 5],
    }
}

fn reservation(c: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
}

fn code<T: std::fmt::Debug>(r: Result<T>) -> ErrorCode {
    r.unwrap_err().code
}

fn state(shard: &mut Shard, id: u128, now: u64) -> Option<JobState> {
    shard.get_ref(id, now).ok().map(|v| v.state)
}

fn both_kinds() -> [Engine; 2] {
    let partitions = Partitions::new(1, 8).unwrap();
    [None, Some(partitions)].map(|p| Engine::new(config(1_000), p))
}

/// Read, cancel and count behave as if a held job did not exist.
#[test]
fn a_held_job_does_not_exist_for_the_clients() {
    for mut e in both_kinds() {
        e.shard.push_ref(DIRECT, request(99, DIRECT), T0).ok();
        let before = e.shard.stats_ref(None, T0);
        for (id, channel) in [(1, ORDERS), (2, emails())] {
            let mut intent = e.intent(id);
            intent.channel = channel;
            intent.partition = e.partitions.map(|p| p.of(channel, b"key"));
            assert_eq!(e.shard.admit_held(intent, T0), Ok(Admission::Held));
        }
        for (id, channel) in [(1, ORDERS), (2, emails())] {
            for now in [T0, T0 + 10 * DEAD_RETENTION, HELD - 1] {
                assert_eq!(code(e.shard.get_ref(id, now)), ErrorCode::NotFound);
                assert_eq!(code(e.shard.get(id, now)), ErrorCode::NotFound);
                assert_eq!(code(e.shard.observe(id, now)), ErrorCode::NotFound);
                let seen = e.shard.observe_ref(channel, id, now);
                assert_eq!(code(seen), ErrorCode::NotFound);
                assert_eq!(code(e.shard.cancel(id, now)), ErrorCode::NotFound);
                assert_eq!(e.shard.claim_ref(channel, 0, now), Ok(None));
            }
            assert_eq!(e.shard.stats_ref(Some(channel), T0), before_all(before));
        }
        assert_eq!(e.shard.stats_ref(None, T0), before);
        // Its date is no deadline: the shard sleeps until something happens.
        assert_eq!(e.shard.next_deadline(), None);

        // Released, it is an ordinary job.
        assert_eq!(e.shard.release_held(1, T0, 1, T0), Ok(true));
        assert_eq!(e.shard.release_held(1, T0, 1, T0), Ok(false));
        assert_eq!(state(&mut e.shard, 1, T0), Some(JobState::Ready));
        let after = e.shard.stats_ref(None, T0);
        assert_eq!(
            (after.ready, after.pushed),
            (before.ready + 1, before.pushed + 1)
        );
        let seen = e.shard.observe(1, T0).unwrap();
        let job = e.claim(T0);
        assert_eq!((job.job_id, job.payload.clone()), (1, vec![1; 5]));
        assert_eq!(code(e.shard.cancel_if(&seen, T0)), ErrorCode::InvalidState);
        e.shard.ack(reservation(&job), T0).unwrap();
        assert_eq!(state(&mut e.shard, 1, T0), Some(JobState::Completed));
    }
}

/// The counters are those of the shard, whatever the channel.
fn before_all(all: Stats) -> Stats {
    Stats { ready: 0, ..all }
}

/// An observation made before a job is held again changes nothing after it.
#[test]
fn an_older_observation_cannot_cancel_a_held_job() {
    let mut e = Engine::new(config(1_000), None);
    e.deliver(1, 1, T0);
    let seen = e.shard.observe(1, T0).unwrap();
    assert_eq!(e.shard.hold_again(1, T0), Ok(true));
    let refused = e.shard.cancel_if(&seen, T0).unwrap_err();
    assert_eq!(
        IdentityError::of(&refused),
        Some(IdentityError::IdentityChanged)
    );
    assert_eq!(
        e.shard.held_jobs(&e.source.clone(), 0, 9),
        Ok(vec![(1, true)])
    );
}

/// The same row gives the same answer as long as its job is held, another content is a conflict.
#[test]
fn the_same_row_can_be_sent_again() {
    for mut e in both_kinds() {
        let mut first = e.intent(5);
        first.max_attempts = 6;
        assert_eq!(e.shard.admit_held(first.clone(), T0), Ok(Admission::Held));
        assert_eq!(e.flush(), 1);
        let send = |e: &mut Engine, change: &dyn Fn(&mut Intent)| {
            let mut intent = first.clone();
            intent.batch = e.source.next_batch();
            change(&mut intent);
            let answer = e.shard.admit_held(intent, T0 + SLICE).unwrap();
            // An answer that writes nothing confirms a record of a former turn: it waits for the disk too.
            assert!(e.shard.take_duplicate_answered());
            assert_eq!(e.flush(), 0);
            answer
        };
        assert_eq!(send(&mut e, &|_| {}), Admission::Held);
        assert_eq!(send(&mut e, &|i| i.again = true), Admission::Held);
        // The configuration gives this value when the row does not: it can change at a restart.
        assert_eq!(send(&mut e, &|i| i.max_attempts = 0), Admission::Held);
        let conflict = Admission::Refused(Refusal::IdTaken);
        assert_eq!(send(&mut e, &|i| i.payload[4] += 1), conflict);
        assert_eq!(send(&mut e, &|i| i.payload.clear()), conflict);
        assert_eq!(send(&mut e, &|i| i.priority += 1), conflict);
        assert_eq!(send(&mut e, &|i| i.max_attempts += 1), conflict);
        assert_eq!(send(&mut e, &|i| i.channel = emails()), conflict);
        if let Some(all) = e.partitions {
            let other = (0..8).filter_map(|n| all.get(n));
            let other = other.into_iter().find(|p| *p != all.of(ORDERS, b"key"));
            assert_eq!(send(&mut e, &|i| i.partition = other), conflict);
        }
        // The original has not changed.
        assert_eq!(e.shard.release_held(5, 0, 1, T0), Ok(true));
        let view = e.shard.get_ref(5, T0).unwrap();
        assert_eq!(
            (view.channel, view.priority, view.max_attempts),
            (ORDERS, 3, 6)
        );
        assert_eq!(e.claim(T0).payload, vec![5; 5]);
    }
}

#[test]
fn a_row_that_can_never_be_admitted_is_refused() {
    let mut e = Engine::new(config(1_000), None);
    let intent = Intent {
        job_id: 0,
        ..e.intent(1)
    };
    let refused = |why| Ok(Admission::Refused(why));
    assert_eq!(e.shard.admit_held(intent, T0), refused(Refusal::InvalidId));
    let intent = Intent {
        payload: vec![0; 101],
        ..e.intent(1)
    };
    assert_eq!(
        e.shard.admit_held(intent, T0),
        refused(Refusal::PayloadTooLarge)
    );
    // The identifier belongs to a job, or to the trace of a job, of another channel.
    e.shard.push_ref(DIRECT, request(8, DIRECT), T0).unwrap();
    for again in [false, true] {
        let intent = Intent {
            again,
            ..e.intent(8)
        };
        assert_eq!(e.shard.admit_held(intent, T0), refused(Refusal::IdTaken));
    }
    e.shard.cancel(8, T0).unwrap();
    for again in [false, true] {
        let intent = Intent {
            again,
            ..e.intent(8)
        };
        assert_eq!(e.shard.admit_held(intent, T0), refused(Refusal::IdTaken));
    }
    // A channel without any source.
    let intent = Intent {
        channel: DIRECT,
        ..e.intent(1)
    };
    let error = e.shard.admit_held(intent, T0).unwrap_err();
    assert!(error.code == ErrorCode::BadRequest && error.is_not_executed());
    assert_eq!(e.flush(), 2);
}

/// An admission that arrives after its batch was closed changes nothing.
#[test]
fn a_closed_batch_changes_nothing() {
    let mut e = Engine::new(config(1_000), None);
    let late = e.intent(1);
    let current = e.intent(2);
    assert_eq!(e.shard.admit_held(late, T0), Ok(Admission::Closed));
    assert_eq!(e.shard.admit_held(current.clone(), T0), Ok(Admission::Held));
    e.source.next_batch();
    assert_eq!(e.shard.admit_held(current, T0), Ok(Admission::Closed));
    assert_eq!(e.flush(), 1);
    assert_eq!(
        e.shard.held_jobs(&e.source.clone(), 0, 9),
        Ok(vec![(2, false)])
    );
    // The number of a batch belongs to one life of the engine: no command survives it.
    e.restart(T0);
    let first = e.intent(3);
    assert_eq!(
        (first.batch, e.shard.admit_held(first, T0)),
        (1, Ok(Admission::Held))
    );
}

/// A job that was released never answers for a row that waits. Only a decision runs it again.
#[test]
fn a_released_job_never_answers_for_a_row() {
    for mut e in both_kinds() {
        e.deliver(1, 1, T0);
        let send = |e: &mut Engine, again| {
            let intent = Intent {
                again,
                ..e.intent(1)
            };
            e.shard.admit_held(intent, T0).unwrap()
        };
        let taken = Admission::Refused(Refusal::IdTaken);
        assert_eq!(send(&mut e, false), Admission::Diverged);
        assert_eq!(send(&mut e, true), taken);
        let job = e.claim(T0);
        assert_eq!(send(&mut e, false), Admission::Diverged);
        assert_eq!(send(&mut e, true), taken);
        e.shard.ack(reservation(&job), T0).unwrap();
        assert_eq!(send(&mut e, false), Admission::Diverged);
        let writes = e.flush();
        assert_eq!(send(&mut e, true), Admission::Held);
        // The former trace leaves nothing in the retention, where it would hide the next deadline.
        assert_eq!(e.shard.sizes()[2], 0);
        assert_eq!((writes, e.flush()), (4, 1));
        assert_eq!(state(&mut e.shard, 1, T0), None);
        // The servers up to 1.4.1 only accept a push over a trace whose retention is over.
        let Record::Push { created_at, .. } = e.last_record() else {
            panic!("{:?}", e.last_record())
        };
        assert_eq!(created_at, T0 + RETENTION);
        for restart in [false, true] {
            if restart {
                e.restart(T0);
            }
            assert_eq!(
                e.shard.held_jobs(&e.source.clone(), 0, 9),
                Ok(vec![(1, false)])
            );
        }
        e.source.set_open(true);
        assert_eq!(e.shard.release_held(1, 0, 2, T0), Ok(true));
        assert_eq!(e.claim(T0).attempts, 1);
    }
}

/// A full shard says so, and gives up nothing.
#[test]
fn a_full_shard_says_so() {
    let mut e = Engine::new(config(3), None);
    e.deliver(1, 1, T0);
    let job = e.claim(T0);
    e.shard.ack(reservation(&job), T0).unwrap();
    e.admit(2, T0);
    e.admit(3, T0);
    let intent = e.intent(4);
    assert_eq!(e.shard.admit_held(intent, T0), Ok(Admission::Full));
    let direct = e.shard.push_ref(DIRECT, request(4, DIRECT), T0);
    assert_eq!(code(direct), ErrorCode::Overloaded);
    // The rows that already have their job do not need more room, nor the one that replaces its own trace.
    e.admit(2, T0);
    let intent = Intent {
        again: true,
        ..e.intent(1)
    };
    assert_eq!(e.shard.admit_held(intent, T0), Ok(Admission::Held));
    let held = e.shard.held_jobs(&e.source.clone(), 0, 9).unwrap();
    assert_eq!(held, [(1, false), (2, false), (3, false)]);
    // A job that ends gives its place back at the end of its retention.
    e.shard.drop_held(3, T0).unwrap();
    let intent = e.intent(4);
    let wait = T0 + RETENTION;
    assert_eq!(
        e.shard.admit_held(intent.clone(), wait - 1),
        Ok(Admission::Full)
    );
    assert_eq!(e.shard.admit_held(intent, wait), Ok(Admission::Held));
}

/// The jobs of these channels only come from their source.
#[test]
fn a_direct_push_is_refused_in_the_channels_of_a_source() {
    let mut e = Engine::new(config(1_000), None);
    e.deliver(1, 1, T0);
    let refusals = [
        e.shard.push(request(1, ORDERS), T0).map(|_| ()),
        e.shard.push(request(2, ORDERS), T0).map(|_| ()),
        e.shard
            .push_ref(emails(), request(2, ORDERS), T0)
            .map(|_| ()),
        e.shard
            .push_marked(request(2, ORDERS), true, T0)
            .map(|_| ()),
        e.shard
            .push_in(None, ORDERS, request(2, ORDERS), true, T0)
            .map(|_| ()),
        e.shard
            .push_in(None, emails(), request(2, ORDERS), false, T0)
            .map(|_| ()),
        e.shard
            .push_auto(request(0, ORDERS), T0, || Some(2))
            .map(|_| ()),
    ];
    for refusal in refusals {
        let error = refusal.unwrap_err();
        assert!(
            error.code == ErrorCode::BadRequest && error.is_not_executed(),
            "{error}"
        );
        assert!(error.message.starts_with("channel_of_a_source:"), "{error}");
    }
    assert_eq!(e.flush(), 2);
    let pushed = e.shard.push_in(None, DIRECT, request(2, DIRECT), true, T0);
    assert!(matches!(pushed, Ok(AutoPush::Done(p)) if !p.duplicate));
}

/// The jobs of a source wait until its opening, those of the other channels do not.
#[test]
fn the_channels_of_a_source_are_closed_after_a_start() {
    let mut e = Engine::new(config(1_000), None);
    e.deliver(1, 1, T0);
    e.shard.push_ref(DIRECT, request(2, DIRECT), T0).unwrap();
    e.restart(T0);
    assert_eq!(e.shard.claim_ref(ORDERS, 0, T0), Ok(None));
    assert_eq!(e.shard.claim_ref(emails(), 0, T0), Ok(None));
    assert_eq!(e.shard.claim_ref(DIRECT, 0, T0).unwrap().unwrap().job_id, 2);
    // The job is not lost, and the clients see it.
    assert_eq!(state(&mut e.shard, 1, T0), Some(JobState::Ready));
    e.source.set_open(true);
    assert_eq!(e.claim(T0).job_id, 1);
}

/// Whatever the dates that are asked for, a released job never looks like a held one.
#[test]
fn no_date_makes_a_held_job_of_a_released_one() {
    let mut e = Engine::new(config(1_000), None);
    let dates = [0, T0, T0 + 1, HELD - 1, HELD, HELD | 1 << 62, u64::MAX];
    for (n, date) in dates.into_iter().enumerate() {
        let id = n as u128 + 1;
        e.admit(id, T0);
        assert_eq!(e.shard.release_held(id, date, 1, T0), Ok(true));
        let expected = if date <= T0 {
            JobState::Ready
        } else {
            JobState::Scheduled
        };
        assert_eq!(state(&mut e.shard, id, T0), Some(expected), "{date}");
        e.shard.cancel(id, T0).unwrap();
    }
    // The delay of a worker, for a job of the source and for a direct one.
    e.deliver(20, 1, T0);
    e.shard.push_ref(DIRECT, request(21, DIRECT), T0).unwrap();
    for (id, channel) in [(20, ORDERS), (21, DIRECT)] {
        for delay in [u64::MAX, HELD - T0, (HELD | 1 << 62) - T0] {
            let job = e.shard.claim_ref(channel, 0, T0).unwrap().unwrap();
            let retry = NackKind::Retry {
                delay_ms: Some(delay),
            };
            e.shard.nack(reservation(&job), retry, T0).unwrap();
            let view = e.shard.get_ref(id, T0).unwrap();
            assert_eq!(view.state, JobState::Scheduled);
            let asked = T0.saturating_add(delay);
            let expected = if channel == ORDERS { HELD - 1 } else { asked };
            assert_eq!(view.scheduled_at, expected);
            e.restart(T0);
            assert_eq!(e.shard.held_jobs(&e.source.clone(), 0, 9), Ok(vec![]));
            assert_eq!(state(&mut e.shard, id, T0), Some(JobState::Scheduled));
            e.source.set_open(true);
            // The next turn needs a job that is due.
            e.shard.cancel(id, T0).unwrap();
            let again = Intent {
                again: true,
                ..e.intent(id)
            };
            if channel == ORDERS {
                assert_eq!(e.shard.admit_held(again, T0), Ok(Admission::Held));
                assert_eq!(e.shard.release_held(id, 0, 1, T0), Ok(true));
            } else {
                e.shard
                    .push_ref(DIRECT, request(id, DIRECT), T0 + RETENTION)
                    .unwrap();
            }
        }
    }
}

/// The journal and a snapshot give the same shard back.
#[test]
fn a_restart_changes_nothing() {
    for mut e in both_kinds() {
        for id in 1..=9 {
            let mut intent = e.intent(id);
            if id % 2 == 0 {
                intent.channel = emails();
                intent.partition = e.partitions.map(|p| p.of(emails(), b"key"));
            }
            assert_eq!(e.shard.admit_held(intent, T0), Ok(Admission::Held));
        }
        // 1 to 3 stay held, 4 waits for its date, 5 and 6 are ready, 7 is in doubt, 8 was dropped, 9 is over.
        assert_eq!(e.shard.release_held(4, T0 + 50 * SLICE, 2, T0), Ok(true));
        for id in [5, 6, 7, 9] {
            assert_eq!(e.shard.release_held(id, 0, 3, T0), Ok(true));
        }
        assert_eq!(e.shard.hold_again(7, T0), Ok(true));
        assert_eq!(e.shard.drop_held(8, T0), Ok(true));
        let jobs = [e.claim(T0), e.claim(T0)];
        assert_eq!(jobs.each_ref().map(|j| j.job_id), [5, 9]);
        e.shard.ack(reservation(&jobs[1]), T0).unwrap();
        let retry = NackKind::Retry { delay_ms: Some(0) };
        e.shard.nack(reservation(&jobs[0]), retry, T0).unwrap();
        for restart in [
            Engine::restart,
            Engine::restart_from_snapshot,
            Engine::restart,
        ] {
            restart(&mut e, T0);
            let source = e.source.clone();
            let held = [(1, false), (2, false), (3, false), (7, true)];
            assert_eq!(e.shard.held_jobs(&source, 0, 9), Ok(held.to_vec()));
            assert_eq!(e.shard.held_jobs(&source, 0, 2), Ok(held[..2].to_vec()));
            assert_eq!(e.shard.held_jobs(&source, 2, 9), Ok(held[2..].to_vec()));
            let states = [4, 5, 6, 8, 9].map(|id| state(&mut e.shard, id, T0).unwrap());
            use JobState::*;
            assert_eq!(states, [Scheduled, Ready, Ready, Cancelled, Completed]);
            assert_eq!(e.shard.sizes()[4], 1, "only the job 4 has a date");
            assert_eq!(e.shard.next_deadline(), Some(T0 + RETENTION));
            let reports = e.shard.reports(&source, 9).unwrap();
            assert_eq!((reports.unmarked, reports.dead), (vec![4, 5, 6], vec![]));
        }
    }
}

/// The number stops before the oldest job that has not ended.
#[test]
fn finished_follows_the_oldest_unfinished_job() {
    let mut e = Engine::new(config(1_000), None);
    assert_eq!(e.finished(0), Some(0));
    // A held job is not delivered: it does not count.
    e.admit(9, T0);
    assert_eq!(e.finished(5), Some(5));
    for (id, mark) in [(1, 1), (2, 1), (3, 2), (4, 3), (5, 3)] {
        e.deliver(id, mark, T0);
    }
    assert_eq!(e.finished(3), Some(0));
    let jobs: Vec<_> = (0..5).map(|_| e.claim(T0)).collect();
    let end = |e: &mut Engine, id: u128| {
        let job = jobs.iter().find(|j| j.job_id == id).unwrap();
        e.shard.ack(reservation(job), T0).unwrap();
    };
    // Ends in another order than the deliveries.
    end(&mut e, 4);
    end(&mut e, 3);
    end(&mut e, 1);
    assert_eq!(e.finished(3), Some(0));
    end(&mut e, 2);
    assert_eq!(e.finished(3), Some(2));
    // A delayed job and a retry are not ended.
    let retry = NackKind::Retry {
        delay_ms: Some(SLICE),
    };
    e.shard.nack(reservation(&jobs[4]), retry, T0).unwrap();
    assert_eq!(e.finished(3), Some(2));
    // Cancelled by a client: ended.
    e.shard.cancel(5, T0).unwrap();
    assert_eq!(e.finished(3), Some(3));
    assert_eq!(e.finished(2), Some(2));
    // Dropped: it never counted.
    e.shard.drop_held(9, T0).unwrap();
    assert_eq!(e.finished(4), Some(4));
}

/// The relay learns that a job was given or has ended, and nothing else.
#[test]
fn a_job_given_or_ended_is_an_activity() {
    let mut e = Engine::new(config(1_000), None);
    let active = |e: &mut Engine| {
        e.flush();
        e.source.take_activity()
    };
    // The activity of the former process may have no mark yet.
    assert!(active(&mut e));
    assert!(!active(&mut e));
    e.admit(1, T0);
    e.admit(2, T0);
    e.shard.drop_held(1, T0).unwrap();
    e.shard.release_held(2, 0, 1, T0).unwrap();
    e.shard.push_ref(DIRECT, request(3, DIRECT), T0).unwrap();
    let direct = e.shard.claim_ref(DIRECT, 0, T0).unwrap().unwrap();
    e.shard.ack(reservation(&direct), T0).unwrap();
    assert_eq!(e.shard.claim_ref(emails(), 0, T0), Ok(None));
    assert!(!active(&mut e));
    let job = e.claim(T0);
    assert!(active(&mut e));
    e.shard.extend_lease(reservation(&job), 0, T0).unwrap();
    let retry = NackKind::Retry { delay_ms: Some(0) };
    e.shard.nack(reservation(&job), retry, T0).unwrap();
    assert!(!active(&mut e));
    let job = e.claim(T0);
    assert!(active(&mut e));
    e.shard.ack(reservation(&job), T0).unwrap();
    assert!(active(&mut e));
    for (id, end) in [(4, Some(NackKind::Fail)), (5, None)] {
        e.deliver(id, 2, T0);
        match end {
            Some(kind) => {
                let job = e.claim(T0);
                assert!(active(&mut e));
                e.shard.nack(reservation(&job), kind, T0).unwrap();
            }
            None => e.shard.cancel(id, T0).unwrap(),
        }
        assert!(active(&mut e));
    }
}

/// The relay learns what the disk has, not what the memory of the shard has.
#[test]
fn finished_waits_for_the_disk() {
    let mut e = Engine::new(config(1_000), None);
    e.deliver(1, 1, T0);
    e.flush();
    let job = e.claim(T0);
    e.shard.ack(reservation(&job), T0).unwrap();
    assert_eq!(e.source.finished(1), Some(0));
    assert!(e.source.take_activity());
    let news = e.shard.take_news().unwrap();
    assert!(e.shard.take_news().is_none());
    assert!(!e.source.take_activity());
    assert_eq!(e.source.finished(1), Some(0));
    news.tell(true);
    assert_eq!(
        (e.source.finished(1), e.source.take_activity()),
        (Some(1), true)
    );

    // A disk that failed: nothing can be told about this shard any more, whatever happens in its memory.
    e.deliver(2, 2, T0);
    let job = e.claim(T0);
    e.shard.ack(reservation(&job), T0).unwrap();
    e.shard.take_news().unwrap().tell(false);
    assert_eq!(
        (e.source.finished(2), e.source.take_activity()),
        (None, false)
    );
}

/// After a restart, the marks are asked to the source: until then the number does not move.
#[test]
fn finished_is_unknown_until_the_marks_are_known() {
    let mut e = Engine::new(config(1_000), None);
    for id in 1..=5 {
        e.deliver(id, id as u64, T0);
    }
    e.restart(T0);
    let source = e.source.clone();
    // The opening of a source always comes with a mark: the activity of the former process has its link.
    assert!(source.take_activity());
    assert_eq!(e.finished(5), None);
    let ask = |e: &mut Engine| e.shard.reports(&e.source.clone(), 2).unwrap().unmarked;
    assert_eq!(ask(&mut e), [1, 2]);
    e.shard.learn_marks(&source, &[(1, 1), (2, 2)]).unwrap();
    assert_eq!((e.finished(5), source.take_activity()), (None, false));
    assert_eq!(ask(&mut e), [3, 4]);
    // The job 3 ends before its mark is known, and the answer of the source comes too late.
    e.source.set_open(true);
    e.shard.cancel(3, T0).unwrap();
    e.shard.learn_marks(&source, &[(3, 3), (4, 4)]).unwrap();
    assert_eq!(ask(&mut e), [5]);
    e.flush();
    source.take_activity();
    e.shard.learn_marks(&source, &[(5, 5)]).unwrap();
    assert_eq!((e.finished(5), source.take_activity()), (Some(0), true));
    e.shard.cancel(1, T0).unwrap();
    assert_eq!(e.finished(5), Some(1));
    e.shard.cancel(2, T0).unwrap();
    assert_eq!(e.finished(5), Some(3));
    assert_eq!(e.shard.reports(&source, 9), Ok(Reports::default()));
}

/// A job that was kept without a row. No number can say that it has ended.
#[test]
fn a_job_without_a_row_stops_the_number_until_its_end() {
    let mut e = Engine::new(config(1_000), None);
    e.deliver(1, 0, T0);
    e.deliver(2, 4, T0);
    for restart in [false, true] {
        if restart {
            e.restart(T0);
            let source = e.source.clone();
            e.shard.learn_marks(&source, &[(1, 0), (2, 4)]).unwrap();
            assert_eq!(e.shard.reports(&source, 9), Ok(Reports::default()));
        }
        assert_eq!(e.finished(4), None);
    }
    e.shard.cancel(1, T0).unwrap();
    assert_eq!(e.finished(4), Some(3));
}

/// A dead job is reported until its row says so. Its trace stays until then, and it does not count as ended.
#[test]
fn a_dead_job_waits_for_its_row() {
    let mut e = Engine::new(config(1_000), None);
    for (id, mark) in [(1, 1), (2, 2), (3, 3)] {
        e.deliver(id, mark, T0);
    }
    let jobs = [e.claim(T0), e.claim(T0), e.claim(T0)];
    e.shard
        .nack(reservation(&jobs[0]), NackKind::Fail, T0)
        .unwrap();
    e.shard
        .nack(reservation(&jobs[1]), NackKind::Fail, T0)
        .unwrap();
    e.shard.ack(reservation(&jobs[2]), T0).unwrap();
    let source = e.source.clone();
    assert_eq!(e.finished(3), Some(0));
    assert_eq!(e.shard.reports(&source, 9).unwrap().dead, [1, 2]);
    assert_eq!(e.shard.reports(&source, 1).unwrap().dead, [1]);
    // The first one before the end of its retention: its trace is then an ordinary one.
    source.take_activity();
    e.shard.told_dead(&source, &[1]).unwrap();
    assert_eq!((e.finished(3), source.take_activity()), (Some(1), true));
    assert_eq!(state(&mut e.shard, 1, T0), Some(JobState::Dead));
    // The second one long after.
    let late = T0 + 9 * DEAD_RETENTION;
    assert_eq!(state(&mut e.shard, 1, late), None);
    assert_eq!(state(&mut e.shard, 2, late), Some(JobState::Dead));
    assert_eq!(e.shard.next_deadline(), None);
    for restart in [Engine::restart, Engine::restart_from_snapshot] {
        restart(&mut e, late);
        let source = e.source.clone();
        assert_eq!(e.finished(3), None);
        assert_eq!(state(&mut e.shard, 2, late), Some(JobState::Dead));
        // A purge is not journaled: the first one comes back too, and its row already says that it is dead.
        assert_eq!(e.shard.reports(&source, 9).unwrap().dead, [1, 2]);
    }
    let source = e.source.clone();
    e.shard.told_dead(&source, &[1, 2, 77]).unwrap();
    assert_eq!(state(&mut e.shard, 2, late), None);
    assert_eq!(e.finished(3), Some(3));
    assert_eq!(e.shard.sizes()[0], 0);
    // The identifier is free again, and the servers up to 1.4.1 can replay it: its date is not before the end of the trace.
    e.source.set_open(true);
    let intent = e.intent(2);
    assert_eq!(e.shard.admit_held(intent, T0), Ok(Admission::Held));
    e.flush();
    let last = e.last_record();
    assert!(matches!(last, Record::Push { created_at, .. } if created_at == T0 + DEAD_RETENTION));
}

/// An operator runs a dead job again before its report: this death must not reach the row any more.
#[test]
fn a_dead_job_that_runs_again_is_not_reported() {
    for late in [T0, T0 + 9 * DEAD_RETENTION] {
        let mut e = Engine::new(config(1_000), None);
        e.deliver(1, 1, T0);
        let job = e.claim(T0);
        e.shard.nack(reservation(&job), NackKind::Fail, T0).unwrap();
        let source = e.source.clone();
        assert_eq!(e.shard.reports(&source, 9).unwrap().dead, [1]);
        let intent = Intent {
            again: true,
            ..e.intent(1)
        };
        assert_eq!(e.shard.admit_held(intent, late), Ok(Admission::Held));
        assert_eq!(e.shard.reports(&source, 9), Ok(Reports::default()));
        assert_eq!(e.finished(1), Some(1));
        assert_eq!(e.shard.release_held(1, 0, 2, late), Ok(true));
        // An answer about the first death changes nothing for the second run.
        e.shard.told_dead(&source, &[1]).unwrap();
        assert_eq!(e.finished(2), Some(1));
        assert_eq!(e.claim(late).job_id, 1);
    }
}

/// A job that the source delivers again after a decision: `hold_again` takes it back from the workers.
#[test]
fn a_job_in_doubt_is_held_again() {
    let mut e = Engine::new(config(1_000), None);
    for id in 1..=4 {
        e.deliver(id, id as u64, T0);
    }
    e.admit(5, T0);
    let taken = e.claim(T0);
    assert_eq!(taken.job_id, 1);
    assert_eq!(e.shard.hold_again(1, T0), Ok(false), "a worker has it");
    assert_eq!(e.shard.hold_again(42, T0), Ok(false));
    e.shard.push_ref(DIRECT, request(50, DIRECT), T0).unwrap();
    assert_eq!(code(e.shard.hold_again(50, T0)), ErrorCode::BadRequest);
    let retry = NackKind::Retry {
        delay_ms: Some(SLICE),
    };
    let job = e.claim(T0);
    e.shard.nack(reservation(&job), retry, T0).unwrap();
    e.flush();
    // Ready, scheduled, and held already.
    for id in [2, 3, 5] {
        assert_eq!(e.shard.hold_again(id, T0), Ok(true));
        assert_eq!(e.flush(), 1);
        assert_eq!(e.shard.hold_again(id, T0), Ok(true));
        assert_eq!(e.flush(), 0);
    }
    let held = [(2, true), (3, true), (5, true)];
    assert_eq!(
        e.shard.held_jobs(&e.source.clone(), 0, 9),
        Ok(held.to_vec())
    );
    let late = T0 + 2 * SLICE;
    assert_eq!(e.claim(late).job_id, 4);
    assert_eq!(e.shard.claim_ref(ORDERS, 0, late), Ok(None));
    assert_eq!(e.shard.stats_ref(Some(ORDERS), late).scheduled, 0);
    // The operator decides: the row is sent again, then delivered with a new mark.
    let intent = Intent {
        again: true,
        ..e.intent(2)
    };
    assert_eq!(e.shard.admit_held(intent, late), Ok(Admission::Held));
    assert_eq!(e.shard.release_held(2, 0, 9, late), Ok(true));
    let job = e.claim(late);
    assert_eq!((job.job_id, job.attempts), (2, 2));
}

/// Two sources: what happens in one of them does not touch the other.
#[test]
fn two_sources_do_not_wait_for_each_other() {
    let mut shard = Shard::new(0, config(1_000));
    shard.set_incarnation(1);
    let sources = [ORDERS, emails()].map(|c| Arc::new(Source::new(vec![c], 1)));
    shard.set_sources(&sources);
    let tell = |shard: &mut Shard| {
        if let Some(news) = shard.take_news() {
            news.tell(true);
        }
    };
    tell(&mut shard);
    for source in &sources {
        assert!(source.take_activity());
    }
    for (source, id) in sources.iter().zip([1, 2]) {
        let intent = Intent {
            batch: source.next_batch(),
            job_id: id,
            channel: source.channels()[0],
            partition: None,
            priority: 0,
            max_attempts: 0,
            payload: vec![],
            again: false,
        };
        assert_eq!(shard.admit_held(intent, T0), Ok(Admission::Held));
        assert_eq!(shard.held_jobs(source, 0, 9), Ok(vec![(id, false)]));
        assert_eq!(shard.release_held(id, 0, 1, T0), Ok(true));
    }
    sources[0].set_open(true);
    assert_eq!(shard.claim_ref(emails(), 0, T0), Ok(None));
    let job = shard.claim_ref(ORDERS, 0, T0).unwrap().unwrap();
    shard.ack(reservation(&job), T0).unwrap();
    tell(&mut shard);
    assert_eq!(
        sources.each_ref().map(|s| s.finished(1)),
        [Some(1), Some(0)]
    );
    assert_eq!(sources.each_ref().map(|s| s.take_activity()), [true, false]);
    let unknown = Source::new(vec![ORDERS], 1);
    assert_eq!(code(shard.reports(&unknown, 1)), ErrorCode::BadRequest);
    assert_eq!(code(shard.held_jobs(&unknown, 0, 1)), ErrorCode::BadRequest);
    assert_eq!(
        code(shard.learn_marks(&unknown, &[])),
        ErrorCode::BadRequest
    );
    assert_eq!(code(shard.told_dead(&unknown, &[])), ErrorCode::BadRequest);
}

/// Every answer to a relay may confirm a record that is still on its way to the disk.
#[test]
fn every_answer_to_a_relay_waits_for_the_disk() {
    let mut e = Engine::new(config(1_000), None);
    let source = e.source.clone();
    e.admit(1, T0);
    e.flush();
    let late = Intent {
        batch: 0,
        ..e.intent(1)
    };
    let calls: [&dyn Fn(&mut Shard); 8] = [
        &|s| drop(s.admit_held(late.clone(), T0)),
        &|s| drop(s.release_held(2, 0, 1, T0)),
        &|s| drop(s.drop_held(2, T0)),
        &|s| drop(s.hold_again(2, T0)),
        &|s| drop(s.held_jobs(&source, 0, 9)),
        &|s| drop(s.reports(&source, 9)),
        &|s| drop(s.learn_marks(&source, &[])),
        &|s| drop(s.told_dead(&source, &[])),
    ];
    for (n, call) in calls.into_iter().enumerate() {
        call(&mut e.shard);
        assert!(e.shard.take_duplicate_answered(), "call {n}");
        assert!(e.shard.take_batch().is_empty(), "call {n}");
    }
}

/// A durable shard whose incarnation is not established refuses everything that writes.
#[test]
fn a_shard_that_is_not_established_admits_nothing() {
    let e = Engine::new(config(1_000), None);
    let intent = e.intent(1);
    let mut shard = Shard::new(0, config(1_000));
    shard.set_sources(std::slice::from_ref(&e.source));
    let refusals = [
        shard.admit_held(intent, T0).map(|_| ()),
        shard.release_held(1, 0, 1, T0).map(|_| ()),
        shard.drop_held(1, T0).map(|_| ()),
        shard.hold_again(1, T0).map(|_| ()),
    ];
    for refusal in refusals {
        assert_eq!(refusal.unwrap_err().message, "shard_not_established");
    }
    assert!(shard.take_batch().is_empty());
}

/// Without any source, a shard has nothing of all this.
#[test]
fn a_shard_without_a_source_has_nothing_to_tell() {
    let mut shard = Shard::new(0, config(1_000));
    shard.set_incarnation(1);
    shard.set_sources(&[]);
    shard.push(request(1, ORDERS), T0).unwrap();
    // A direct client can ask for the date of a held job: its job stays what it was.
    let mut far = request(2, ORDERS);
    far.delay_ms = HELD - T0;
    shard.push(far, T0).unwrap();
    assert_eq!(state(&mut shard, 2, T0), Some(JobState::Scheduled));
    assert_eq!(shard.stats(Some(7), T0).scheduled, 1);
    shard.cancel(2, T0).unwrap();
    assert!(shard.claim_ref(ORDERS, 0, T0).unwrap().is_some());
    assert!(shard.take_news().is_none());
    assert_eq!(
        code(
            shard
                .release_held(1, 0, 1, T0)
                .and(Err::<(), _>(EngineError::new(ErrorCode::NotFound, "")))
        ),
        ErrorCode::NotFound
    );
}

#[test]
fn a_section_for_the_outbox_is_refused() {
    let config = "[engine]\nshards = 2\n";
    assert!(Config::from_toml(config).is_ok());
    assert!(Config::from_toml(&format!("{config}[unknown]\nx = 1\n")).is_ok());
    for section in [
        "[outbox]\n",
        "[outbox]\ncheckpoint_ms = 10000\n",
        "[[outbox.sources]]\nname = \"orders\"\n",
    ] {
        let refused = Config::from_toml(&format!("{config}{section}")).unwrap_err();
        assert!(refused.starts_with("[outbox]"), "{refused}");
    }
}
