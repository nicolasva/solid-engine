//! Journal of the migrations: what each record means, what is refused, and what a failure at each step leaves for the next start.
use super::*;
use crate::testdir::{Dir, Node, SHARDS};
use crate::testfault::arm;
use crate::{lock_data_dir, open_data_dir};

/// Computed outside of the engine: the head, then the records of `example`.
const RECORDS: [&str; 6] = [
    "5345525445303031010000000300000000030000ad2ff050",
    "210000004717ca390101000000000000000000000002000000030000000000000003000000fd020000b435f8f9",
    "0900000096904c5c0201000000000000009a6e28ed",
    "1900000009c7550c010200000000000000010000000000000001000000010000004d6f9aad",
    "1d0000005e503783010300000000000000020000000100000002000000000000000200000087553139",
    "0900000096904c5c020300000000000000e7690daf",
];

fn nothing_moved() -> Table {
    Table::new(Partitions::for_shards(SHARDS).unwrap())
}

fn migration(source: u16, target: u16, numbers: &[u32]) -> Migration {
    let all = nothing_moved().partitions;
    Migration {
        source,
        target,
        partitions: numbers.iter().map(|n| all.get(*n).unwrap()).collect(),
        committed: false,
    }
}

/// Partition 0 goes from shard 0 to shard 2, then to shard 1. The second migration never took place.
fn example() -> Table {
    let mut table = nothing_moved();
    for (m, committed) in [
        (migration(0, 2, &[0, 3, 765]), true),
        (migration(1, 0, &[1]), false),
        (migration(2, 1, &[0, 2]), true),
    ] {
        table.check(&m).unwrap();
        table.migrations.push(m);
        if committed {
            table.commit();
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
    for record in RECORDS {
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
    let (table, all) = (example(), nothing_moved().partitions);
    let moved = [(0, 1), (2, 1), (3, 2), (765, 2)];
    for number in 0..all.count() {
        let initial = (number as usize % SHARDS, number);
        let expected = moved.iter().find(|m| m.0 == number).map(|m| m.1);
        let owner = table.owner(all.get(number).unwrap());
        assert_eq!(owner, expected.unwrap_or(initial.0), "partition {number}");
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
        let end = *ends.iter().rfind(|end| **end <= cut).unwrap();
        assert_eq!(read, decode(SHARDS, &file[..end]), "cut at {cut}");
        assert_eq!(read.unwrap().1, end);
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
    for (more, why) in [
        (kind(0, 4), "kind 0"),
        (kind(3, 4), "kind 3"),
        (kind(COMMIT, 3), "no migration waits"),
        (kind(COMMIT, 4), "no migration waits"),
        (
            [next(&[0, 1, 1, 6]), kind(COMMIT, 5)].concat(),
            "migration 5",
        ),
        (
            [next(&[0, 1, 1, 6]), kind(COMMIT, 3)].concat(),
            "migration 3",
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
        [next(&[0, 1, 1, 6]), kind(COMMIT, 4)].concat(),
    ] {
        assert_eq!(read(&right).unwrap().1, file.len() + right.len());
    }
    assert_eq!(read(&longer(21 + 4 * 768)).unwrap().1, file.len());
}

fn divided() -> Dir {
    let dir = Dir::used();
    dir.activate(&dir.copy()).unwrap();
    dir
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

/// The owners after many migrations, some of them never committed, with new starts in between, are those of a simple list.
#[test]
fn the_owners_survive_any_number_of_starts() {
    let dir = divided();
    let mut routes = open(&dir);
    let all = routes.partitions;
    let mut owners: Vec<u16> = (0..all.count()).map(|n| (n % 3) as u16).collect();
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut random = |n: u32| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) as u32 % n
    };
    for number in 1..=300 {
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
        assert_eq!(announce(&mut routes, m).unwrap(), announced + 1);
        if random(4) > 0 {
            routes.commit().unwrap();
            assert!(routes.commit().is_err(), "migration {number} twice");
            group.iter().for_each(|n| owners[*n as usize] = target);
        }
        if random(5) == 0 {
            let before = routes.table().clone();
            drop(routes);
            routes = open(&dir);
            assert_eq!(*routes.table(), before);
        }
        for n in 0..all.count() {
            let owner = routes.table().owner(all.get(n).unwrap());
            assert_eq!(owner, owners[n as usize] as usize, "partition {n}");
        }
        assert_eq!(read_file(&dir), encode(routes.table()));
    }
}

/// An error leaves the journal closed, and the next start finds the migration as it was before the record or after it.
#[test]
fn an_error_closes_the_journal_until_the_next_start() {
    for point in [
        "routes_intent_write",
        "routes_intent_sync",
        "routes_commit_write",
        "routes_commit_sync",
    ] {
        let dir = divided();
        let mut routes = open(&dir);
        announce(&mut routes, migration(0, 2, &[0, 3])).unwrap();
        routes.commit().unwrap();
        arm(Some(point));
        let m = || migration(2, 1, &[0]);
        let failed = announce(&mut routes, m()).and_then(|_| routes.commit());
        arm(None);
        let e = failed.unwrap_err().to_string();
        assert!(e.contains(point), "{e}");
        let intent_failed = point.contains("intent");
        // This process cannot go on, whatever the file holds.
        let owner = |routes: &Routes| routes.table().owner(migration(0, 1, &[0]).partitions[0]);
        assert_eq!(owner(&routes), 2, "{point}");
        let again = if intent_failed {
            announce(&mut routes, m()).map(|_| ())
        } else {
            routes.commit()
        };
        let e = again.unwrap_err().to_string();
        assert!(e.contains("before the next start"), "{e}");
        assert!(lock_data_dir(&dir.0, SHARDS).is_err_and(|e| e.to_string().contains("locked")));
        drop(routes);
        // The next one can, with the next number.
        let written = point.ends_with("sync");
        let mut routes = open(&dir);
        let known = if intent_failed && !written { 1 } else { 2 };
        assert_eq!(routes.table().migrations().len(), known, "{point}");
        let committed = point == "routes_commit_sync";
        assert_eq!(owner(&routes), if committed { 1 } else { 2 }, "{point}");
        let source = owner(&routes) as u16;
        let next = announce(&mut routes, migration(source, 0, &[0])).unwrap();
        assert_eq!(next, known as u64 + 1);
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
    let dir = divided();
    for cut in LEN + 1..=file.len() {
        dir.write(FILE, &file[..cut]);
        let end = *ends.iter().rfind(|end| **end <= cut).unwrap();
        let before = dir.content();
        assert!(dir.check().is_ok() || end > LEN);
        assert_eq!(dir.content(), before, "a check changes nothing");
        for point in ["routes_write", "routes_sync", "routes_rename"] {
            arm(Some(point));
            let e = Node::start(&dir.0).err().unwrap();
            arm(None);
            assert!(e.contains(point), "{e}");
            assert_eq!(read_file(&dir), file[..cut]);
        }
        arm(Some("routes_dirsync"));
        assert!(Node::start(&dir.0).is_err());
        arm(None);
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
