//! Journal of the migrations: what each record means, what is refused, and what a failure at each step leaves for the next start.
use super::*;
use crate::testdir::{Dir, SHARDS};
use crate::testfault::arm;
use crate::{lock_data_dir, open_data_dir};
use Progress::*;

/// Computed outside of the engine: the head, then the records of `example`. After each of them, the last migration that took place, and
/// whether it is finished.
const RECORDS: [(&str, u64, bool); 8] = [
    (
        "5345525445303031010000000300000000030000ad2ff050",
        0,
        true,
    ),
    (
        "210000004717ca390101000000000000000000000002000000030000000000000003000000fd020000b435f8f9",
        0,
        true,
    ),
    ("0900000096904c5c0201000000000000009a6e28ed", 1, false),
    ("0900000096904c5c030100000000000000d97a53fa", 1, true),
    (
        "1900000009c7550c010200000000000000010000000000000001000000010000004d6f9aad",
        1,
        true,
    ),
    (
        "1d0000005e503783010300000000000000020000000100000002000000000000000200000087553139",
        1,
        true,
    ),
    ("0900000096904c5c020300000000000000e7690daf", 3, false),
    ("0900000096904c5c030300000000000000a47d76b8", 3, true),
];

fn nothing_moved() -> Table {
    Table::new(Partitions::for_shards(SHARDS).unwrap())
}

fn migration(source: u16, target: u16, numbers: &[u32]) -> Migration {
    let all = nothing_moved().partitions();
    Migration {
        source,
        target,
        partitions: numbers.iter().map(|n| all.get(*n).unwrap()).collect(),
        progress: Announced,
    }
}

/// Partition 0 goes from shard 0 to shard 2, then to shard 1. The second migration never took place.
fn example() -> Table {
    let mut table = nothing_moved();
    for (m, took_place) in [
        (migration(0, 2, &[0, 3, 765]), true),
        (migration(1, 0, &[1]), false),
        (migration(2, 1, &[0, 2]), true),
    ] {
        table.check(m.source, m.target, &m.partitions).unwrap();
        table.migrations.push(m);
        if took_place {
            table.commit();
            table.done();
        }
    }
    table
}

fn bytes(hex: &str) -> Vec<u8> {
    let digits = |i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap();
    (0..hex.len()).step_by(2).map(digits).collect()
}

/// `example` as the engine writes it, and the end of each record.
fn file() -> (Vec<u8>, Vec<usize>) {
    let (mut file, mut ends) = (Vec::new(), Vec::new());
    for (record, ..) in RECORDS {
        file.extend(bytes(record));
        ends.push(file.len());
    }
    (file, ends)
}

#[test]
fn the_records_keep_their_format_and_give_the_owners() {
    let (file, _) = file();
    assert_eq!(encode(&example()), file);
    assert_eq!(decode(SHARDS, &file), Ok((example(), file.len())));
    let (table, all) = (example(), nothing_moved().partitions());
    let moved = [(0, 1), (2, 1), (3, 2), (765, 2)];
    for number in 0..all.count() {
        let initial = (number as usize % SHARDS, number);
        let expected = moved.iter().find(|m| m.0 == number).map(|m| m.1);
        let owner = table.owners().of(all.get(number).unwrap());
        assert_eq!(owner, expected.unwrap_or(initial.0), "partition {number}");
    }
}

/// What each shard must hold after each migration: partition, whether it is there, last migration.
#[test]
fn the_shards_hold_what_the_migrations_gave_them() {
    let table = example();
    let moved = |last: u64, shard: u16| -> Vec<(u32, bool, u64)> {
        let held = table.held_after(last, shard);
        let moved = held.moved().map(|(p, held, m)| (p.number(), held, m));
        moved.collect()
    };
    let given = vec![(0, false, 1), (3, false, 1), (765, false, 1)];
    let received = vec![(0, true, 1), (3, true, 1), (765, true, 1)];
    // The second migration never took place.
    for last in 1..=2 {
        let after: Vec<_> = (0..3).map(|shard| moved(last, shard)).collect();
        assert_eq!(after, [given.clone(), vec![], received.clone()], "{last}");
    }
    let (one, two) = (moved(3, 1), moved(3, 2));
    assert_eq!(moved(3, 0), given);
    assert_eq!(one, [(0, true, 3), (2, true, 3)]);
    let last = [(0, false, 3), (2, false, 3), (3, true, 1), (765, true, 1)];
    assert_eq!(two, last);
    for shard in 0..3 {
        assert_eq!(moved(0, shard), []);
        let (held, all) = (table.held_after(3, shard), table.partitions());
        for p in (0..all.count()).filter_map(|n| all.get(n)) {
            assert_eq!(
                held.contains(p),
                table.owners().of(p) == shard as usize,
                "{p:?}"
            );
        }
    }
}

/// Only the record that was being written can be incomplete: the others keep their meaning.
#[test]
fn a_cut_only_loses_the_last_record() {
    let (file, ends) = file();
    for cut in 0..file.len() {
        let read = decode(SHARDS, &file[..cut]);
        if cut < LEN {
            assert!(read.is_err(), "cut at {cut}");
            continue;
        }
        let last = ends.iter().rposition(|end| *end <= cut).unwrap();
        let (end, (_, committed, finished)) = (ends[last], RECORDS[last]);
        assert_eq!(read, decode(SHARDS, &file[..end]), "cut at {cut}");
        let (table, read) = read.unwrap();
        assert_eq!((read, table.last_committed()), (end, committed));
        let unfinished = table.migration(committed).filter(|_| !finished);
        assert_eq!(table.unfinished(), unfinished, "cut at {cut}");
    }
}

#[test]
fn every_changed_bit_is_refused() {
    let (file, _) = file();
    for bit in 0..file.len() * 8 {
        let mut b = file.clone();
        b[bit / 8] ^= 1 << (bit % 8);
        assert!(decode(SHARDS, &b).is_err(), "bit {bit}");
    }
}

/// Every checksum is right: these files are wrong because of what they say.
#[test]
fn a_record_that_cannot_follow_the_others_is_refused() {
    let intent = |number: u64, fields: &[u32]| {
        let mut content = vec![INTENT];
        content.extend(number.to_le_bytes());
        content.extend(fields.iter().flat_map(|n| n.to_le_bytes()));
        encode_record(&content)
    };
    let next = |fields: &[u32]| intent(4, fields);
    let kind = |kind: u8, number: u64| {
        let mut content = vec![kind];
        content.extend(number.to_le_bytes());
        encode_record(&content)
    };
    let longer = |len: u32| {
        let mut head = len.to_le_bytes().to_vec();
        head.extend(crc32fast::hash(&head).to_le_bytes());
        head
    };
    let (file, _) = file();
    let read = |more: &[u8]| decode(SHARDS, &[&file, more].concat());
    // The next migration, then these records.
    let then = |kinds: &[(u8, u64)]| {
        let ends = kinds.iter().flat_map(|(k, number)| kind(*k, *number));
        next(&[0, 1, 1, 6]).into_iter().chain(ends).collect()
    };
    for (more, why) in [
        (kind(0, 4), "kind 0"),
        (kind(4, 4), "kind 4"),
        (kind(COMMIT, 3), "not Announced"),
        (kind(COMMIT, 4), "not Announced"),
        (kind(DONE, 3), "not Committed"),
        (kind(DONE, 4), "not Committed"),
        (then(&[(COMMIT, 5)]), "migration 5"),
        (then(&[(COMMIT, 3)]), "migration 3"),
        (then(&[(DONE, 4)]), "not Committed"),
        (then(&[(COMMIT, 4), (COMMIT, 4)]), "not Announced"),
        (then(&[(COMMIT, 4), (DONE, 5)]), "migration 5"),
        (then(&[(COMMIT, 4), (DONE, 3)]), "migration 3"),
        (then(&[(COMMIT, 4), (DONE, 4), (DONE, 4)]), "not Committed"),
        (
            [then(&[(COMMIT, 4)]), intent(5, &[2, 0, 1, 5])].concat(),
            "migration 4 is not finished",
        ),
        (intent(3, &[0, 1, 1, 6]), "migration 3"),
        (intent(5, &[0, 1, 1, 6]), "migration 5"),
        (kind(INTENT, 4), "9 bytes"),
        (next(&[0, 1, 0]), "not in increasing order"),
        (next(&[0, 1, 2, 6]), "25 bytes"),
        (next(&[0, 1, 1, 6, 9]), "29 bytes"),
        (next(&[0, 1, u32::MAX, 6]), "25 bytes"),
        (next(&[0, 1, 2, 9, 6]), "not in increasing order"),
        (next(&[0, 1, 2, 6, 6]), "not in increasing order"),
        (next(&[0, 1, 1, 768]), "partition 768"),
        (next(&[0, 1, 1, u32::MAX]), "partition 4294967295"),
        (next(&[0, 0, 1, 6]), "from shard 0 to shard 0"),
        (next(&[0, 3, 1, 6]), "to shard 3"),
        (next(&[3, 0, 1, 6]), "from shard 3"),
        (next(&[0, 65_537, 1, 6]), "shard 65537"),
        (next(&[65_536, 1, 1, 6]), "shard 65536"),
        (next(&[0, 1, 1, 0]), "Partition(0) does not belong"),
        (next(&[2, 1, 2, 3, 8, 765]), "33 bytes"),
        (next(&[2, 1, 3, 3, 4, 765]), "Partition(4) does not belong"),
        (longer(8), "wrong length"),
        (longer(0), "wrong length"),
        (longer(21 + 4 * 768 + 1), "wrong length"),
        (longer(u32::MAX), "wrong length"),
        (vec![0; 8], "wrong length"),
    ] {
        let e = read(&more).unwrap_err();
        assert!(e.contains(why), "{why}: {e}");
    }
    // The same records, once they are right. The longest one is only incomplete.
    for right in [
        next(&[0, 1, 1, 6]),
        next(&[1, 0, 2, 0, 2]),
        next(&[2, 1, 3, 3, 8, 765]),
        then(&[(COMMIT, 4)]),
        then(&[(COMMIT, 4), (DONE, 4)]),
        [then(&[]), intent(5, &[2, 0, 1, 5])].concat(),
        [then(&[(COMMIT, 4), (DONE, 4)]), intent(5, &[2, 0, 1, 5])].concat(),
    ] {
        assert_eq!(read(&right).unwrap().1, file.len() + right.len());
    }
    assert_eq!(read(&longer(21 + 4 * 768)).unwrap().1, file.len());
}

fn open(dir: &Dir) -> Routes {
    open_data_dir(&dir.0, SHARDS).unwrap().1.unwrap()
}

fn read_file(dir: &Dir) -> Vec<u8> {
    fs::read(dir.0.join(FILE)).unwrap()
}

fn announce(routes: &mut Routes, m: Migration) -> Result<u64, StorageError> {
    routes.announce(m.source, m.target, m.partitions)
}

/// The owners after many migrations, some of them never committed, with new starts at any step, are those of a simple list.
#[test]
fn the_owners_survive_any_number_of_starts() {
    let dir = Dir::divided();
    let mut routes = open(&dir);
    let all = routes.partitions;
    let mut owners: Vec<u16> = (0..all.count()).map(|n| (n % 3) as u16).collect();
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut random = |n: u32| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) as u32 % n
    };
    for number in 1..=100 {
        let source = random(3) as u16;
        let target = (source + 1 + random(2) as u16) % 3;
        let owned = |n: &u32| owners[*n as usize] == source;
        let mut group: Vec<u32> = (0..all.count()).filter(owned).collect();
        group.retain(|_| random(8) == 0);
        let m = migration(source, target, &group);
        if group.is_empty() {
            assert!(announce(&mut routes, m).is_err());
            continue;
        }
        let announced = routes.table().migrations().len() as u64;
        assert_eq!(announce(&mut routes, m.clone()).unwrap(), announced + 1);
        assert!(routes.done().is_err(), "migration {number}: no commit yet");
        let mut restart = |mut routes: Routes| {
            if random(5) == 0 {
                let before = routes.table().clone();
                routes = open_after(routes, &dir);
                assert_eq!(*routes.table(), before);
            }
            routes
        };
        routes = restart(routes);
        if number % 4 > 0 {
            routes.commit().unwrap();
            assert!(routes.commit().is_err(), "migration {number} twice");
            group.iter().for_each(|n| owners[*n as usize] = target);
            routes = restart(routes);
            let e = announce(&mut routes, m).unwrap_err().to_string();
            assert!(e.contains("is not finished"), "{e}");
            routes.done().unwrap();
            assert!(routes.done().is_err(), "migration {number} done twice");
            routes = restart(routes);
        }
        for n in 0..all.count() {
            let owner = routes.table().owners().of(all.get(n).unwrap());
            assert_eq!(owner, owners[n as usize] as usize, "partition {n}");
        }
        assert_eq!(read_file(&dir), encode(routes.table()));
    }
}

/// An error leaves the journal closed, and the next start finds the migration as it was before the record or after it.
#[test]
fn an_error_closes_the_journal_until_the_next_start() {
    let m = || migration(2, 1, &[0]);
    let owner = |routes: &Routes| routes.table().owners().of(m().partitions[0]);
    let last = |routes: &Routes| routes.table().migrations().last().unwrap().progress;
    // In memory, then after the next start: number of migrations, and last record of the last one.
    for (point, before, after) in [
        ("routes_intent_write", (1, Done), (1, Done)),
        ("routes_intent_sync", (1, Done), (2, Announced)),
        ("routes_commit_write", (2, Announced), (2, Announced)),
        ("routes_commit_sync", (2, Announced), (2, Committed)),
        ("routes_done_write", (2, Committed), (2, Committed)),
        ("routes_done_sync", (2, Committed), (2, Done)),
    ] {
        let dir = Dir::divided();
        let mut routes = open(&dir);
        let migrate = |routes: &mut Routes, m| {
            announce(routes, m)?;
            routes.commit()?;
            routes.done()
        };
        migrate(&mut routes, migration(0, 2, &[0, 3])).unwrap();
        arm(Some(point));
        let e = migrate(&mut routes, m()).unwrap_err().to_string();
        arm(None);
        assert!(e.contains(point), "{e}");
        let known = |routes: &Routes| (routes.table().migrations().len(), last(routes));
        assert_eq!(known(&routes), before, "{point}");
        // This process cannot go on, whatever the file holds.
        let again = match last(&routes) {
            Done => announce(&mut routes, m()).map(|_| ()),
            Announced => routes.commit(),
            Committed => routes.done(),
        };
        let e = again.unwrap_err().to_string();
        assert!(e.contains("before the next start"), "{e}");
        assert!(lock_data_dir(&dir.0, SHARDS).is_err_and(|e| e.to_string().contains("locked")));
        // The next one can, with the next number.
        let mut routes = open_after(routes, &dir);
        assert_eq!(known(&routes), after, "{point}");
        let moved = after.0 == 2 && after.1 != Announced;
        assert_eq!(owner(&routes), if moved { 1 } else { 2 }, "{point}");
        if after.1 == Committed {
            routes.done().unwrap();
        }
        let source = owner(&routes) as u16;
        let next = announce(&mut routes, migration(source, 0, &[0])).unwrap();
        assert_eq!(next, after.0 as u64 + 1);
        routes.commit().unwrap();
        assert_eq!(owner(&open_after(routes, &dir)), 0);
    }
}

fn open_after(routes: Routes, dir: &Dir) -> Routes {
    drop(routes);
    open(dir)
}

/// The records that a process wrote before a signal ended it may not be on the disk. The next start writes them again in a new file before
/// it uses them, and removes the incomplete one. A failure in the meantime loses nothing.
#[test]
fn a_start_writes_the_records_again_before_it_uses_them() {
    let (file, ends) = file();
    let dir = Dir::divided();
    let failure = |point| {
        arm(Some(point));
        let e = open_data_dir(&dir.0, SHARDS).err().unwrap().to_string();
        arm(None);
        assert!(e.contains(point), "{e}");
    };
    // Each record, then the beginning of the next one.
    let cuts = ends.iter().flat_map(|end| [*end, end + 7, end + 20]);
    for cut in cuts.filter(|cut| (LEN + 1..=file.len()).contains(cut)) {
        dir.write(FILE, &file[..cut]);
        let end = *ends.iter().rfind(|end| **end <= cut).unwrap();
        // The shards of this directory have never moved anything: a check refuses the first migration that took place.
        assert_eq!(dir.check().is_ok(), end < ends[2], "cut at {cut}");
        assert_eq!(read_file(&dir), file[..cut], "a check changes nothing");
        for point in ["routes_write", "routes_sync", "routes_rename"] {
            failure(point);
            assert_eq!(read_file(&dir), file[..cut]);
        }
        failure("routes_dirsync");
        assert_eq!(read_file(&dir), file[..end]);
        assert_eq!(encode(open(&dir).table()), file[..end]);
        assert_eq!(read_file(&dir), file[..end]);
    }
    // Without any migration, the file never changes.
    dir.write(FILE, &file[..LEN]);
    arm(Some("routes_write"));
    assert!(open(&dir).table().migrations().is_empty());
    arm(None);
}
