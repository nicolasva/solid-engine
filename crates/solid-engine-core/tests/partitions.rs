//! Partitions of an activated directory, seen from one shard: numbers kept by the records and by the snapshots, jobs created before the
//! activation, refusals. The clock is virtual.
use solid_engine_core::capacity::{CapacityController, ROTATION_MARGIN};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{BackoffStrategy, Config, Durability};
use solid_engine_core::partition::{Partition, Partitions};
use solid_engine_core::record::{LogBatch, Record};
use solid_engine_core::shard::{AutoPush, Shard, Unpartitioned};
use solid_engine_core::*;
use std::sync::Arc;

const SHARDS: usize = 4;
const SHARD: u16 = 1;
const DAY: u64 = 86_400_000;

fn config(retention: u64) -> Arc<Config> {
    let mut c = Config::default();
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = retention;
    c.jobs.dead_retention_ms = 2 * retention;
    c.jobs.retry.strategy = BackoffStrategy::Fixed;
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

fn partitions() -> Partitions {
    Partitions::for_shards(SHARDS).unwrap()
}

fn live(partitions: Option<Partitions>, cfg: &Arc<Config>) -> Shard {
    let mut s = Shard::new_in(partitions, SHARD, cfg.clone());
    s.set_incarnation(1);
    s.set_logging(true);
    s
}

fn request(id: u128, delay_ms: u64, payload: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 5,
        priority: (id % 3) as u8,
        max_attempts: 3,
        delay_ms,
        partition_key: vec![],
        payload: payload.to_vec(),
    }
}

/// `n`-th partition of the shard under test.
fn own(n: u32) -> Partition {
    let p = partitions().get(SHARD as u32 + n * SHARDS as u32).unwrap();
    assert_eq!(partitions().initial_owner(p), SHARD as usize);
    p
}

fn legacy() -> ChannelRef {
    ChannelRef::legacy(5)
}

fn exact() -> ChannelRef {
    ChannelRef::exact(77).unwrap()
}

fn done(r: Result<AutoPush>) -> PushOutcome {
    match r.unwrap() {
        AutoPush::Done(o) => o,
        AutoPush::Collision(_) => panic!("collision"),
    }
}

/// Independent reader of the snapshot formats: (next reservation, next sequence, jobs sorted by identifier). The end of an entry (state,
/// dates, payload) is the same in every format and stays in its written form.
type Entry = (u128, u32, Option<u32>, Vec<u8>);
fn read(blob: &[u8]) -> (u64, u64, Vec<Entry>) {
    let u32_at = |i: usize| u32::from_le_bytes(blob[i..i + 4].try_into().unwrap());
    let u64_at = |i: usize| u64::from_le_bytes(blob[i..i + 8].try_into().unwrap());
    let (version, mut at) = match u64_at(0) {
        0xFF00_0000_0000_0003 => (3, 8),
        0xFF00_0000_0000_0004 => (4, 16),
        _ => (1, 0),
    };
    if version == 4 {
        assert_eq!((u32_at(8), u32_at(12)), (partitions().count(), 0));
    }
    let head = (u64_at(at), u64_at(at + 8));
    let count = u64_at(at + 16);
    at += 24;
    let mut jobs = Vec::new();
    for _ in 0..count {
        let id = u128::from_le_bytes(blob[at..at + 16].try_into().unwrap());
        at += 16;
        let channel = if version == 1 {
            at += 2;
            u16::from_le_bytes(blob[at - 2..at].try_into().unwrap()) as u32
        } else {
            at += 4;
            u32_at(at - 4)
        };
        let partition = (version == 4).then(|| {
            at += 4;
            u32_at(at - 4)
        });
        let end = at + 74 + u32_at(at + 70) as usize;
        let known = partition.filter(|p| *p != u32::MAX);
        jobs.push((id, channel, known, blob[at..end].to_vec()));
        at = end;
    }
    assert_eq!(at, blob.len());
    jobs.sort();
    (head.0, head.1, jobs)
}

/// Writes a batch as the WAL does and replays it.
fn replay(into: &mut Shard, batch: &LogBatch) {
    let mut size = 0;
    for (kind, job, payload) in batch.encoded() {
        size += 36 + payload.len() as u64;
        let (rec, partition) = match into.partitions() {
            Some(all) => Record::decode_in(all, kind, job, &payload).unwrap(),
            None => (Record::decode(kind, job, &payload).unwrap(), None),
        };
        into.apply_in(partition, &rec).unwrap();
    }
    assert_eq!(size, batch.wire_len());
}

#[test]
fn a_job_is_never_created_without_the_partition_of_its_key() {
    let cfg = config(1_000);
    let refused = |s: &mut Shard, partition: Option<Partition>, channel| {
        let before = s.encode_snapshot();
        for auto in [false, true] {
            let e = s
                .push_in(partition, channel, request(1, 0, b"x"), auto, 10)
                .err()
                .unwrap();
            assert_eq!((e.code, e.is_not_executed()), (ErrorCode::Internal, true));
        }
        assert!(s.take_batch().is_empty());
        assert_eq!(s.encode_snapshot(), before);
        assert_eq!(s.stats(None, 10), Stats::default());
    };
    let mut activated = live(Some(partitions()), &cfg);
    let foreign = partitions().get(SHARD as u32 + 1);
    let mut plain = live(None, &cfg);
    for channel in [legacy(), exact()] {
        refused(&mut activated, None, channel);
        refused(&mut activated, foreign, channel);
        refused(&mut plain, Some(own(0)), channel);
    }
    assert!(activated.push(request(1, 0, b"x"), 10).is_err());
    assert!(activated
        .push_auto(request(0, 0, b"x"), 10, || Some(9))
        .is_err());
    assert!(activated.is_empty());
    done(activated.push_in(Some(own(0)), legacy(), request(1, 0, b"x"), false, 10));
    assert_eq!(activated.partition_of(1), Some(own(0)));
    assert!(plain.push(request(1, 0, b"x"), 10).is_ok());
    assert_eq!(plain.partition_of(1), None);
}

/// Same random operations on a shard of an activated directory and on an ordinary one: same answers, same state apart from the partitions.
/// The replay of the records and the reading of the snapshots give the state back at any moment.
#[test]
fn partitions_change_no_answer_and_survive_replay_and_snapshots() {
    let cfg = config(400);
    let all = Some(partitions());
    let (mut activated, mut plain) = (live(all, &cfg), live(None, &cfg));
    let (mut copy, mut plain_copy) = (
        Shard::new_in(all, SHARD, cfg.clone()),
        Shard::new(SHARD, cfg.clone()),
    );
    let mut expected = std::collections::HashMap::new();
    let mut leases: Vec<Reservation> = Vec::new();
    let (mut seed, mut now) = (20_261_226u64, 1_000u64);
    let mut random = move |n: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    for step in 0..20_000u64 {
        now += random(4);
        let id = 1 + random(600) as u128;
        let channel = if id.is_multiple_of(2) {
            legacy()
        } else {
            exact()
        };
        match random(10) {
            0..=4 => {
                let req = request(id, [0, 0, 50, 700][random(4) as usize], &[step as u8; 9]);
                let partition = own(id as u32 % 256);
                let auto = random(5) == 0;
                let a = activated.push_in(Some(partition), channel, req.clone(), auto, now);
                let b = plain.push_ref_marked(channel, req, auto, now);
                match (a.unwrap(), b.unwrap()) {
                    (AutoPush::Done(a), AutoPush::Done(b)) => {
                        assert_eq!(a, b);
                        expected.insert(id, partition);
                    }
                    (AutoPush::Collision(a), AutoPush::Collision(b)) => assert_eq!(a, b),
                    _ => panic!("the two shards disagree at step {step}"),
                }
            }
            5..=6 => {
                let a = activated.claim_ref(channel, 60, now).unwrap();
                assert_eq!(a, plain.claim_ref(channel, 60, now).unwrap());
                leases.extend(a.map(|c| Reservation {
                    job_id: c.job_id,
                    reservation_id: c.reservation_id,
                    fencing_token: c.fencing_token,
                }));
            }
            7..=8 if !leases.is_empty() => {
                let r = leases.swap_remove(random(leases.len() as u64) as usize);
                let (a, b) = match random(4) {
                    0 => (
                        activated.nack(r, NackKind::Fail, now),
                        plain.nack(r, NackKind::Fail, now),
                    ),
                    1 => (
                        activated.nack(r, NackKind::Retry { delay_ms: Some(30) }, now),
                        plain.nack(r, NackKind::Retry { delay_ms: Some(30) }, now),
                    ),
                    2 => {
                        leases.push(r);
                        (
                            activated.extend_lease(r, 90, now).map(|_| ()),
                            plain.extend_lease(r, 90, now).map(|_| ()),
                        )
                    }
                    _ => (activated.ack(r, now), plain.ack(r, now)),
                };
                assert_eq!(a, b);
            }
            _ => assert_eq!(activated.cancel(id, now), plain.cancel(id, now)),
        }
        replay(&mut copy, &activated.take_batch());
        replay(&mut plain_copy, &plain.take_batch());
        if step % 500 == 0 {
            assert_eq!(activated.stats(None, now), plain.stats(None, now));
            // The purge of the traces is not journaled: the copies do it at the same date.
            copy.tick(now);
            plain_copy.tick(now);
            let (a, b) = (
                read(&activated.encode_snapshot()),
                read(&plain.encode_snapshot()),
            );
            let without: Vec<_> = a.2.iter().map(|e| (e.0, e.1, None, e.3.clone())).collect();
            assert_eq!((a.0, a.1, without), b);
            for (id, _, partition, _) in &a.2 {
                assert_eq!(
                    partition.map(|n| partitions().get(n).unwrap()),
                    Some(expected[id]),
                    "job {id}"
                );
            }
            let again =
                Shard::from_snapshot_in(all, SHARD, cfg.clone(), &activated.encode_snapshot())
                    .unwrap();
            assert_eq!(read(&again.encode_snapshot()), a);
            assert_eq!(again.unpartitioned(now), Unpartitioned::default());
            // Same jobs in the replayed shard. Its sequence numbers depend on the dates of its ticks: they are not compared.
            let jobs = |s: &Shard| -> Vec<(u128, Option<u32>)> {
                let entries = read(&s.encode_snapshot()).2;
                entries.iter().map(|e| (e.0, e.2)).collect()
            };
            assert_eq!(jobs(&copy), jobs(&activated));
            assert_eq!(
                jobs(&copy).iter().map(|j| j.0).collect::<Vec<_>>(),
                jobs(&plain_copy).iter().map(|j| j.0).collect::<Vec<_>>()
            );
        }
    }
}

/// The capacity reserved before a push is the size of its record, partition included.
#[test]
fn the_capacity_reserved_for_a_push_is_the_size_of_its_record() {
    let cfg = config(1_000);
    for all in [None, Some(partitions())] {
        for channel in [legacy(), exact()] {
            let mut s = live(all, &cfg);
            let controller = CapacityController::new(1 << 20);
            s.set_capacity(Some(controller.clone()));
            let partition = all.map(|_| own(0));
            done(s.push_in(partition, channel, request(1, 0, b"abc"), false, 10));
            let written = s.take_batch().wire_len();
            assert_eq!(controller.diag().used, written + ROTATION_MARGIN);
            let confirmed = s.take_credit().unwrap().confirm(false);
            assert_eq!(confirmed.push_bytes, written, "{all:?}, {channel:?}");
            assert_eq!(controller.diag().used, written);
        }
    }
}

/// The queue between a shard and its journal reserves 65,536 batches when the engine starts: a directory that is not activated must not pay for
/// the partitions of the others.
#[test]
fn a_batch_without_partitions_is_as_small_as_the_list_of_its_records() {
    assert_eq!(
        std::mem::size_of::<LogBatch>(),
        std::mem::size_of::<Vec<Record>>()
    );
}

#[test]
fn a_batch_keeps_its_order_when_the_first_partition_comes_late() {
    let cfg = config(1_000);
    let mut s = live(Some(partitions()), &cfg);
    let mut copy = Shard::new_in(Some(partitions()), SHARD, cfg.clone());
    let push = |s: &mut Shard, partition, channel, id| {
        let req = request(id, 0, b"abc");
        done(s.push_in(Some(partition), channel, req, false, 10));
    };
    let claim = |s: &mut Shard| s.claim_ref(legacy(), 50, 10).unwrap().unwrap();
    push(&mut s, own(0), legacy(), 1);
    push(&mut s, own(0), legacy(), 2);
    replay(&mut copy, &s.take_batch());

    let first = claim(&mut s);
    let r = Reservation {
        job_id: first.job_id,
        reservation_id: first.reservation_id,
        fencing_token: first.fencing_token,
    };
    s.ack(r, 10).unwrap();
    push(&mut s, own(1), legacy(), 3);
    let second = claim(&mut s);
    push(&mut s, own(2), exact(), 4);
    let batch = s.take_batch();
    let (a, b) = (first.job_id, second.job_id);
    let expected = [(2, a), (4, a), (9, 3), (2, b), (10, 4)];
    let written: Vec<_> = batch.encoded().map(|(kind, id, _)| (kind, id)).collect();
    assert_eq!(written, expected);
    assert!(batch.is_for(true) && !batch.is_for(false) && batch.len() == 5);
    replay(&mut copy, &batch);
    assert_eq!(read(&copy.encode_snapshot()), read(&s.encode_snapshot()));
    let records = batch.into_records();
    let kept: Vec<_> = records.iter().map(Record::job_id).collect();
    assert_eq!(kept, expected.map(|(_, id)| id));
}

#[test]
fn the_formats_of_an_activated_directory_are_fixed() {
    let cfg = config(1_000);
    let mut s = live(Some(partitions()), &cfg);
    let mut req = request(0x0102, 5, b"abc");
    done(s.push_in(Some(own(2)), legacy(), req.clone(), false, 1_000));
    req.job_id = 0x0304;
    done(s.push_in(Some(own(3)), exact(), req, false, 1_001));
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    let batch = s.take_batch();
    assert!(batch.is_for(true) && !batch.is_for(false));
    let written: Vec<_> = batch
        .encoded()
        .map(|(kind, id, p)| (kind, id, hex(&p)))
        .collect();
    // Partition, channel, priority, attempts, creation, schedule, payload.
    let push = "09000000 0500 00 03000000 e803000000000000 ed03000000000000 03000000616263";
    let exact_push =
        "0d000000 4d000080 00 03000000 e903000000000000 ee03000000000000 03000000616263";
    assert_eq!(
        written,
        vec![
            (9, 0x0102, push.replace(' ', "")),
            (10, 0x0304, exact_push.replace(' ', ""))
        ]
    );
    // An older engine knows neither type.
    for (kind, id, p) in batch.encoded() {
        assert_eq!(
            Record::decode(kind, id, &p).unwrap_err(),
            format!("unknown record type {kind}")
        );
    }

    let mut one = live(Some(partitions()), &cfg);
    done(one.push_in(
        Some(own(2)),
        legacy(),
        request(0x0102, 5, b"abc"),
        false,
        1_000,
    ));
    let snapshot = concat!(
        "04000000000000ff 00040000 00000000 ", // marker, partitions, partitions that have moved
        "0100000000000000 0200000000000000 0100000000000000 ", // next reservation, sequence, count
        "02010000000000000000000000000000 05000000 09000000 ", // job, channel, partition
        "03 00 00000000 03000000 0000000000000000 0000000000000000 0000000000000000 ", // state … lease
        "ed03000000000000 e803000000000000 0200000000000000 0000000000000000 ", // dates, sequence, purge
        "03000000 03000000616263"
    );
    assert_eq!(hex(&one.encode_snapshot()), snapshot.replace(' ', ""));

    // The same job reserved, then finished. In the reserved one, two fields exchanged would be seen.
    let after_the_partition = |s: &Shard, payload| {
        let blob = s.encode_snapshot();
        hex(&blob[blob.len() - 74 - payload..])
    };
    let job = one.claim(5, 30_000, 2_000).unwrap().unwrap();
    let reserved = concat!(
        "01 00 01000000 03000000 0000000001000000 0100000000000100 007d000000000000 ", // state … lease
        "ed03000000000000 e803000000000000 0300000000000000 0000000000000000 ", // dates, sequence, purge
        "03000000 03000000616263"
    );
    assert_eq!(after_the_partition(&one, 3), reserved.replace(' ', ""));
    let reservation = Reservation {
        job_id: job.job_id,
        reservation_id: job.reservation_id,
        fencing_token: job.fencing_token,
    };
    one.ack(reservation, 2_500).unwrap();
    let trace = concat!(
        "02 00 01000000 03000000 0000000001000000 0000000000000000 0000000000000000 ",
        "ed03000000000000 e803000000000000 0000000000000000 ac0d000000000000 ",
        "03000000 00000000"
    );
    assert_eq!(after_the_partition(&one, 0), trace.replace(' ', ""));
}

#[test]
fn a_foreign_or_damaged_snapshot_is_refused_and_never_panics() {
    let cfg = config(1_000);
    let mut s = live(Some(partitions()), &cfg);
    for id in 1..=6 {
        let channel = if id < 4 { legacy() } else { exact() };
        done(s.push_in(
            Some(own(id as u32)),
            channel,
            request(id, 0, b"payload"),
            false,
            10,
        ));
    }
    s.cancel(2, 11).unwrap();
    let blob = s.encode_snapshot();
    let open = |p, blob: &[u8]| Shard::from_snapshot_in(p, SHARD, cfg.clone(), blob).err();
    let all = Some(partitions());
    assert_eq!(open(all, &blob), None);

    let message = open(None, &blob).unwrap();
    assert!(message.contains("no partitions"), "{message}");
    assert!(Shard::from_snapshot(SHARD, cfg.clone(), &blob).is_err());
    let other = Partitions::new(SHARDS as u32, 512).unwrap();
    assert!(open(Some(other), &blob)
        .unwrap()
        .contains("1024 partitions"));
    let mut moved = blob.clone();
    moved[12] = 1; // a partition has moved, and its description is missing (see `moves.rs`)
    assert!(open(all, &moved).is_some());
    let foreign = Shard::from_snapshot_in(all, SHARD + 1, cfg.clone(), &blob).err();
    assert!(foreign.unwrap().contains("does not belong to shard 2"));

    for n in 0..blob.len() {
        assert!(open(all, &blob[..n]).is_some(), "cut at {n}");
    }
    for bit in 0..blob.len() * 8 {
        let mut b = blob.clone();
        b[bit / 8] ^= 1 << (bit % 8);
        open(all, &b); // refused or read: the checksum of the file covers the content
    }
}

#[test]
fn a_record_of_a_foreign_partition_is_refused() {
    let cfg = config(1_000);
    let mut s = live(Some(partitions()), &cfg);
    done(s.push_in(Some(own(1)), legacy(), request(1, 0, b"x"), false, 10));
    let (kind, id, payload) = s.take_batch().encoded().next().unwrap();
    assert!(Record::decode_in(partitions(), kind, id, &payload).is_ok());
    for n in 0..payload.len() {
        assert!(Record::decode_in(partitions(), kind, id, &payload[..n]).is_err());
    }
    let with = |number: u32| {
        let mut p = payload.clone();
        p[..4].copy_from_slice(&number.to_le_bytes());
        Record::decode_in(partitions(), kind, id, &p)
    };
    for outside in [partitions().count(), u32::MAX] {
        assert!(with(outside).unwrap_err().contains("outside 0..1024"));
    }
    let (rec, partition) = with(own(1).number() + 1).unwrap();
    let mut target = Shard::new_in(Some(partitions()), SHARD, cfg.clone());
    let refusal = target.apply_in(partition, &rec).unwrap_err();
    assert!(refusal.contains("does not belong to shard 1"), "{refusal}");
    assert!(target.is_empty());
    let mut plain = Shard::new(SHARD, cfg);
    assert!(plain.apply_in(Some(own(1)), &rec).is_err());
    // The same push read twice is accepted; the same job in two partitions is not.
    target.apply_in(Some(own(1)), &rec).unwrap();
    target.apply_in(Some(own(1)), &rec).unwrap();
    assert!(target
        .apply_in(Some(own(2)), &rec)
        .unwrap_err()
        .contains("replay_conflict"));
    assert!(target
        .apply_in(None, &rec)
        .unwrap_err()
        .contains("replay_conflict"));
}

/// Jobs created before the activation, some of them scheduled or kept for more than seven days: they run at their date, they are purged at
/// their date, their identifiers stay known, and the shard says until when they prevent a move.
#[test]
fn jobs_from_before_the_activation_live_until_their_own_end() {
    for exact_channel in [false, true] {
        let cfg = config(10 * DAY);
        let channel = if exact_channel { exact() } else { legacy() };
        let mut old = live(None, &cfg);
        // Ready, scheduled in 30 days, completed, dead, running.
        for (id, delay) in [(1, 0), (2, 30 * DAY)] {
            old.push_ref(channel, request(id, delay, b"old"), 0)
                .unwrap();
        }
        let hold = |s: &mut Shard, id, now| {
            s.push_ref(channel, request(id, 0, b"old"), now).unwrap();
            loop {
                let c = s.claim_ref(channel, 50, now).unwrap().unwrap();
                let r = Reservation {
                    job_id: c.job_id,
                    reservation_id: c.reservation_id,
                    fencing_token: c.fencing_token,
                };
                if c.job_id == id {
                    return r;
                }
                s.nack(r, NackKind::Retry { delay_ms: Some(1) }, now)
                    .unwrap();
            }
        };
        let r = hold(&mut old, 3, 100);
        old.ack(r, 100).unwrap();
        let r = hold(&mut old, 4, 200);
        old.nack(r, NackKind::Fail, 200).unwrap();
        hold(&mut old, 5, 300);

        // The start after the activation: snapshot in the older format, then the end of the leases.
        let blob = old.encode_snapshot();
        let mut s = Shard::from_snapshot_in(Some(partitions()), SHARD, cfg.clone(), &blob).unwrap();
        s.set_incarnation(2);
        s.set_logging(true);
        s.finish_recovery(1_000);
        let mut now = 1_000;
        let state = |s: &mut Shard, now| {
            let blob = s.encode_snapshot();
            *s = Shard::from_snapshot_in(Some(partitions()), SHARD, cfg.clone(), &blob).unwrap();
            s.set_incarnation(3);
            s.set_logging(true);
            let old = s.unpartitioned(now);
            (old.jobs, old.traces, old.until)
        };
        assert_eq!(state(&mut s, now), (3, 2, 40 * DAY));

        // A new job goes with its partition, and is known beside the old ones.
        done(s.push_in(Some(own(0)), channel, request(6, 0, b"new"), false, now));
        assert!(
            done(s.push_in(Some(own(0)), channel, request(3, 0, b"new"), false, now)).duplicate
        );
        assert_eq!(state(&mut s, now), (3, 2, 40 * DAY));

        // Every ready job is executed on day 8: the traces of the old ones keep their unknown partition.
        now = 8 * DAY;
        let mut executed = Vec::new();
        while let Some(c) = s.claim_ref(channel, 50, now).unwrap() {
            executed.push(c.job_id);
            let r = Reservation {
                job_id: c.job_id,
                reservation_id: c.reservation_id,
                fencing_token: c.fencing_token,
            };
            s.ack(r, now).unwrap();
        }
        executed.sort();
        assert_eq!(executed, [1, 5, 6]);
        assert_eq!(state(&mut s, now), (1, 4, 40 * DAY));

        // Day 11: the completed job is purged, the dead one is kept for 20 days.
        now = 11 * DAY;
        s.tick(now);
        assert_eq!(s.get_ref(3, now).unwrap_err().code, ErrorCode::NotFound);
        assert_eq!(s.get_ref(4, now).unwrap().state, JobState::Dead);
        assert!(
            done(s.push_in(Some(own(9)), channel, request(4, 0, b"new"), false, now)).duplicate
        );
        assert_eq!(state(&mut s, now), (1, 3, 40 * DAY));

        // Its identifier is free again after its own end, and the new job has a partition.
        now = 20 * DAY + 1_000;
        done(s.push_in(Some(own(9)), channel, request(4, 0, b"new"), false, now));
        assert_eq!(s.partition_of(4), Some(own(9)));
        assert_eq!(state(&mut s, now), (1, 0, 40 * DAY));

        // Day 30: the last old job is due, not before.
        assert_eq!(
            s.get_ref(2, 30 * DAY - 1).unwrap().state,
            JobState::Scheduled
        );
        now = 30 * DAY;
        assert_eq!(s.get_ref(2, now).unwrap().state, JobState::Ready);
        while let Some(c) = s.claim_ref(channel, 50, now).unwrap() {
            let r = Reservation {
                job_id: c.job_id,
                reservation_id: c.reservation_id,
                fencing_token: c.fencing_token,
            };
            s.ack(r, now).unwrap();
        }
        assert_eq!(state(&mut s, now), (0, 1, 40 * DAY));
        now = 40 * DAY + 1_000;
        s.tick(now);
        assert_eq!(state(&mut s, now), (0, 0, 0));
    }
}
