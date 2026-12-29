//! Files of the sources: their form, what a failure or a cut at each step leaves on the disk, files that are not of the same age, end of the marker.
use super::*;
use crate::channels::ChannelRegistry;
use crate::testdir::{config, Dir, Node, SHARDS};
use crate::testfault::{arm, arm_after};
use crate::{lock_data_dir, open_data_dir, recover_shard};
use solid_engine_core::outbox::{Admission, Intent};
use solid_engine_core::shard::Shard;
use solid_engine_core::{now_ms, JobState, NackKind, PushRequest, Reservation};

const ORDERS: u128 = 0x1111_1111_2222_3333_4444_5555_5555_5555;
const BILLS: u128 = 7;
/// Channels of the two sources. The jobs of `Dir::used` are in the channel 7, which belongs to nobody.
const EMAILS: ChannelRef = ChannelRef::legacy(5);
const INVOICES: ChannelRef = ChannelRef::legacy(6);

const ENGINE_FILE: &str = "53454f425849443101000000000102030405060708090a0b0c0d0e0f502e2abc";
/// Slot of `described()`, field after field: frame, counter and identities, phase, links and marks, sequences and channels, checksum.
const SLOT: [&str; 6] = [
    "53454f425853523101000000ac000000",
    "070000000000000055555555555544443333222211111111000102030405060708090a0b0c0d0e0f",
    "03010000",
    "a10000000000000000000000000000000900000000000000a2000000000000000000000000000000a3000000000000000000000000000000a4000000000000000000000000000000\
     04000000000000000800000000000000",
    "030000006400000000000000c8000000000000002c01000000000000020000000500000001000080",
    "b3096a1a",
];

fn described() -> State {
    State {
        source: ORDERS,
        engine: 0x0f0e_0d0c_0b0a_0908_0706_0504_0302_0100,
        phase: Phase::Releasing,
        required: true,
        link: 0xA1,
        marks: 9,
        next_mark: 0xA2,
        next_opening: 0xA3,
        command: 0xA4,
        doubtful: (4, 8),
        synced: vec![100, 200, 300],
        channels: vec![EMAILS, ChannelRef::exact(1).unwrap()],
    }
}

fn state(engine: u128, source: u128, channel: ChannelRef) -> State {
    State {
        source,
        engine,
        phase: Phase::Attached,
        required: false,
        link: 0xA1,
        marks: 0,
        next_mark: 0,
        next_opening: 0,
        command: 0,
        doubtful: (0, 0),
        synced: vec![0; SHARDS],
        channels: vec![channel],
    }
}

fn bytes(hex: &str) -> Vec<u8> {
    let digit = |i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap();
    (0..hex.len()).step_by(2).map(digit).collect()
}

fn read(dir: &Dir) -> Directory {
    Directory::read(&dir.0, SHARDS).unwrap()
}

fn error(dir: &Dir) -> String {
    Directory::read(&dir.0, SHARDS).unwrap_err().to_string()
}

fn path(source: u128) -> String {
    format!("outbox/{}", name(source))
}

/// First part of the command that attaches a source.
fn install(dir: &Dir) -> Result<(), String> {
    let mut stopped = Stopped::open(&dir.0, &config())?;
    stopped.install().map(|_| ()).map_err(|e| e.to_string())
}

/// Directory used by an engine that has just attached these sources.
fn attached(sources: &[(u128, ChannelRef)]) -> Dir {
    attach(Dir::used(), sources)
}

fn attach(dir: Dir, sources: &[(u128, ChannelRef)]) -> Dir {
    install(&dir).unwrap();
    let (_lock, _, directory) = open(&dir.0, SHARDS).unwrap();
    let mut directory = directory.unwrap();
    for (source, channel) in sources {
        let state = state(directory.engine(), *source, *channel);
        directory.create(state).unwrap();
    }
    dir
}

fn start(dir: &Dir, served: &[u128]) -> Result<Node, String> {
    Node::serve(&dir.0, &config(), served)
}

impl Node {
    fn source(&self, n: usize) -> &Arc<Attached> {
        &self.sources.as_ref().unwrap().served[n]
    }

    fn shard(&mut self, n: usize) -> &mut Shard {
        &mut self.shards[n].0
    }

    fn synced(&self) -> Vec<u64> {
        self.shards.iter().map(|(_, wal)| wal.last_seq()).collect()
    }

    /// Writes a held job of the first source.
    fn admit(&mut self, shard: usize, id: u128) {
        let source = self.source(0).source.clone();
        let intent = Intent {
            batch: source.next_batch(),
            job_id: id,
            channel: source.channels()[0],
            partition: self.routes.as_ref().map(|_| self.partition(shard as u32)),
            priority: 0,
            max_attempts: 0,
            payload: vec![1],
            again: false,
        };
        let admission = self.shard(shard).admit_held(intent, now_ms()).unwrap();
        assert_eq!(admission, Admission::Held);
        self.write(shard);
    }

    /// The relay writes its file after a mark.
    fn mark(&self, n: usize, marks: u64) {
        let mut file = self.source(n).file();
        file.write(self.synced(), |s| s.marks = marks).unwrap();
    }

    fn state_of(&self, n: usize) -> State {
        self.source(n).file().state().clone()
    }
}

/// The files, as the documentation of the module describes them. Their bytes were computed without this code.
#[test]
fn the_files_have_a_fixed_form() {
    let slot = bytes(&SLOT.concat());
    let mut encoded = described().encode(7);
    assert_eq!(encoded.len(), BLOCK);
    assert!(encoded.split_off(slot.len()).iter().all(|b| *b == 0));
    assert_eq!(encoded, slot);
    encoded.resize(BLOCK, 0);
    assert_eq!(read_slot(&encoded), Ok(Some((7, described()))));

    let dir = Dir::new();
    fs::create_dir_all(dir.0.join(DIR)).unwrap();
    dir.write("outbox/ENGINE", bytes(ENGINE_FILE));
    let engine = read_engine(&dir.0.join(DIR)).unwrap();
    assert_eq!(engine, Some(described().engine));

    let text = "11111111-2222-3333-4444-555555555555";
    assert_eq!(
        (name(ORDERS).as_str(), identity(text)),
        (text, Some(ORDERS))
    );
    let zeros = "00000000-0000-0000-0000-000000000007";
    assert_eq!((name(7).as_str(), identity(zeros)), (zeros, Some(7)));
    for other in ["", "7", "11111111222233334444555555555555", &text[1..]] {
        assert_eq!(identity(other), None, "{other}");
    }
    let upper = "AAAAAAAA-2222-3333-4444-555555555555";
    assert_eq!(identity(upper), None);
}

/// The first attachment only adds `outbox/` and one line of `META`; the identity of the engine never changes.
#[test]
fn a_directory_gets_its_identity_and_its_marker_once() {
    let dir = Dir::used();
    let mut expected = dir.content();
    install(&dir).unwrap();
    let found = dir.content();
    let meta = b"format=1\nshards=3\nrequires=outbox-1\n".to_vec();
    expected.insert("META".into(), meta);
    let engine = Path::new("outbox/ENGINE");
    expected.insert(engine.into(), found[engine].clone());
    assert_eq!(found, expected);
    install(&dir).unwrap();
    assert_eq!(dir.content(), expected, "a second call changes nothing");
    assert_ne!(read(&dir).engine(), 0);
    let other = Dir::used();
    install(&other).unwrap();
    assert_ne!(read(&dir).engine(), read(&other).engine());

    // The engine starts, its jobs are there. A program that does not know the sources is refused, before it writes anything.
    let mut node = start(&dir, &[]).unwrap();
    node.check_old_jobs();
    drop(node);
    let before = dir.content();
    let refusals = [
        lock_data_dir(&dir.0, SHARDS).map(|_| ()).unwrap_err(),
        open_data_dir(&dir.0, SHARDS).map(|_| ()).unwrap_err(),
        meta::read_state(&dir.0, SHARDS).map(|_| ()).unwrap_err(),
    ];
    for e in refusals {
        assert!(e.to_string().contains("requires=outbox-1"), "{e}");
    }
    let e = dir.check().unwrap_err();
    assert!(e.contains("requires=outbox-1"), "{e}");
    assert_eq!(dir.content(), before);
}

/// Every combination of the markers, in one order only.
#[test]
fn meta_has_eight_forms() {
    let markers = ["channels-exact-1", "routes-1", "outbox-1"];
    for form in 0..8 {
        let has = |n: usize| form >> n & 1 == 1;
        let lines = (0..3).filter(|n| has(*n));
        let lines: Vec<_> = lines
            .map(|n| format!("requires={}\n", markers[n]))
            .collect();
        let text = format!("format=1\nshards=3\n{}", lines.concat());
        let found = meta::parse(&text, SHARDS).unwrap();
        let markers = (found.exact_channels, found.routes, found.outbox);
        assert_eq!(markers, (has(0), has(1), has(2)));
        let mut reversed = lines.clone();
        reversed.reverse();
        let mut wrong = vec![format!("{text}requires=outbox-2\n"), format!("{text}\n")];
        if reversed != lines {
            wrong.push(format!("format=1\nshards=3\n{}", reversed.concat()));
        }
        if let Some(last) = lines.last() {
            wrong.push(format!("{text}{last}"));
            wrong.push(text[..text.len() - 1].to_string());
        }
        for text in wrong {
            assert_eq!(meta::parse(&text, SHARDS), None, "{text}");
        }
        assert_eq!(meta::parse(&text, SHARDS + 1), None);
    }

    // Each marker keeps the other ones. Only the one of the sources goes away.
    let dir = Dir::used();
    dir.activate(&dir.copy()).unwrap();
    install(&dir).unwrap();
    let (lock, ..) = open(&dir.0, SHARDS).unwrap();
    let registry = ChannelRegistry::open(&lock, &dir.0, SHARDS, 10).unwrap();
    registry.resolve_or_create("exact").unwrap();
    drop((registry, lock));
    let two = "format=1\nshards=3\nrequires=channels-exact-1\nrequires=routes-1\n";
    let meta = fs::read_to_string(dir.0.join("META")).unwrap();
    assert_eq!(meta, format!("{two}requires=outbox-1\n"));
    remove_marker(&dir.0, &config()).unwrap();
    assert_eq!(fs::read_to_string(dir.0.join("META")).unwrap(), two);
}

/// A write that is cut, at any byte, leaves the former state; the next one repairs the slot.
#[test]
fn a_slot_cut_at_any_byte_leaves_the_former_state() {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let path = dir.0.join(path(ORDERS));
    let write = |marks| {
        let mut file = SourceFile::open(&path).unwrap();
        let before = fs::read(&path).unwrap();
        let written = file.write(vec![marks; SHARDS], |s| s.marks = marks);
        written.unwrap();
        assert_eq!(file.state().marks, marks);
        (before, fs::read(&path).unwrap())
    };
    write(1);
    for marks in [2, 3] {
        let (before, after) = write(marks);
        let differs = |n: &usize| before[*n] != after[*n];
        let changed: Vec<_> = (0..before.len()).filter(differs).collect();
        let (first, last) = (changed[0], changed[changed.len() - 1]);
        assert_eq!(first / BLOCK, last / BLOCK, "one slot only");
        for cut in first..=last + 1 {
            let torn = [&after[..cut], &before[cut..]].concat();
            fs::write(&path, torn).unwrap();
            let found = SourceFile::open(&path).unwrap().state().marks;
            assert_eq!(found, marks - (cut <= last) as u64, "cut at {cut}");
        }
        // A byte that changes by itself is a cut like another one.
        let slot = first / BLOCK * BLOCK;
        for at in slot..slot + SLOT.concat().len() / 2 - 4 {
            let mut damaged = after.clone();
            damaged[at] ^= 0x10;
            fs::write(&path, damaged).unwrap();
            let found = SourceFile::open(&path).unwrap().state().marks;
            assert_eq!(found, marks - 1, "byte {at}");
        }
        fs::write(&path, after).unwrap();
    }
}

/// A file that says nothing certain is never taken for a new one, nor for an older state.
#[test]
fn a_damaged_file_is_refused() {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let (file, engine) = (path(ORDERS), read(&dir).engine());
    let valid = fs::read(dir.0.join(&file)).unwrap();
    assert_eq!(valid.len(), 2 * BLOCK);
    let slot = |version: u32, change: &dyn Fn(&mut Vec<u8>)| {
        let mut slot = state(engine, ORDERS, EMAILS).encode(9);
        let length = u32::from_le_bytes(slot[12..16].try_into().unwrap()) as usize;
        slot.truncate(HEAD + length);
        slot[8..12].copy_from_slice(&version.to_le_bytes());
        change(&mut slot);
        let length = (slot.len() - HEAD) as u32;
        slot[12..16].copy_from_slice(&length.to_le_bytes());
        let crc = crc32fast::hash(&slot);
        slot.extend_from_slice(&crc.to_le_bytes());
        slot.resize(BLOCK, 0);
        [&valid[..BLOCK], &slot].concat()
    };
    assert_eq!(slot(1, &|_| ()).len(), valid.len());
    let (phase, shards) = (HEAD + 40, HEAD + 132);
    let refused: Vec<(Vec<u8>, &str)> = vec![
        (vec![], "0 bytes"),
        (valid[..BLOCK].to_vec(), "4096 bytes"),
        (valid[..2 * BLOCK - 1].to_vec(), "8191 bytes"),
        (vec![0; 2 * BLOCK], "neither slot is valid"),
        (vec![0xFF; 2 * BLOCK], "neither slot is valid"),
        (
            slot(1, &|s| s[0] = 0)[BLOCK..].repeat(2),
            "neither slot is valid",
        ),
        (slot(2, &|_| ()), "version 2 is unknown"),
        (slot(1, &|s| s[phase] = 6), "unknown phase 6"),
        (slot(1, &|s| s[phase] = 0), "unknown phase 0"),
        (slot(1, &|s| s[phase + 1] = 2), "reconciliation required: 2"),
        (slot(1, &|s| s[phase + 3] = 1), "reserved bytes"),
        (slot(1, &|s| s[shards] = 200), "too short"),
        (slot(1, &|s| s.push(0)), "1 bytes too many"),
        (slot(1, &|s| s.truncate(HEAD)), "too short"),
        (slot(1, &|s| *s.last_mut().unwrap() = 1), "channel"),
    ];
    for (content, why) in refused {
        dir.write(&file, content);
        let e = error(&dir);
        assert!(e.contains(why) && e.contains(&name(ORDERS)), "{e}");
        let before = dir.content();
        start(&dir, &[ORDERS]).err().unwrap();
        assert_eq!(dir.content(), before, "nothing is repaired");
    }
    dir.write(&file, slot(1, &|_| ()));
    assert_eq!(read(&dir).states().count(), 1);

    fs::remove_file(dir.0.join(&file)).unwrap();
    let e = start(&dir, &[ORDERS]).err().unwrap();
    assert!(e.contains("never taken for a new one"), "{e}");
    let engine = dir.0.join("outbox/ENGINE");
    let valid = fs::read(&engine).unwrap();
    for at in 0..=ENGINE_LEN {
        let mut damaged = valid.clone();
        match damaged.get_mut(at) {
            Some(byte) => *byte ^= 1,
            None => damaged.push(0),
        }
        fs::write(&engine, damaged).unwrap();
        assert!(error(&dir).contains("opening refused"), "byte {at}");
    }
    let mut version = valid[..28].to_vec();
    version[8] = 2;
    version.extend_from_slice(&crc32fast::hash(&version).to_le_bytes());
    fs::write(&engine, version).unwrap();
    assert!(error(&dir).contains("unknown version"));
    fs::remove_file(&engine).unwrap();
    assert!(error(&dir).contains("ENGINE is missing"));
}

/// The files of a directory belong together.
#[test]
fn files_of_another_origin_are_refused() {
    let dir = attached(&[(ORDERS, EMAILS), (BILLS, INVOICES)]);
    let engine = read(&dir).engine();
    let sources: Vec<_> = read(&dir).states().map(|s| s.source).collect();
    assert_eq!(sources, [BILLS, ORDERS]);
    let valid = fs::read(dir.0.join(path(ORDERS))).unwrap();
    let with = |change: &dyn Fn(&mut State)| {
        let mut state = state(engine, ORDERS, EMAILS);
        change(&mut state);
        [state.encode(1), state.encode(2)].concat()
    };
    let refused = [
        (with(&|s| s.source = 8), "file of the source"),
        (with(&|s| s.engine += 1), "file of the engine"),
        (with(&|s| s.synced.push(0)), "4 shards"),
        (with(&|s| s.channels = vec![INVOICES]), "two sources"),
        (with(&|s| s.channels.push(EMAILS)), "two sources"),
    ];
    for (content, why) in &refused {
        dir.write(&path(ORDERS), content);
        let e = error(&dir);
        assert!(e.contains(why), "{e}");
    }
    // A released source has no channel any more, unlike one that was given up: its jobs are still there.
    for (phase, accepted) in [(Phase::Released, true), (Phase::GivenUp, false)] {
        let file = with(&|s| (s.channels, s.phase) = (vec![INVOICES], phase));
        dir.write(&path(ORDERS), file);
        let found = Directory::read(&dir.0, SHARDS);
        assert_eq!(found.is_ok(), accepted, "{phase:?}");
    }
    dir.write(&path(ORDERS), valid);

    dir.write("outbox/.DS_Store", "");
    dir.write("outbox/11111111-2222-3333-4444-555555555556.tmp", "");
    assert_eq!(read(&dir).states().count(), 2);
    for unknown in ["orders", "ENGINE2", "copy"] {
        dir.write(&format!("outbox/{unknown}"), "");
        let e = error(&dir);
        assert!(e.contains("unknown file"), "{e}");
        fs::remove_file(dir.0.join("outbox").join(unknown)).unwrap();
    }

    // The same rules before the creation of a file.
    let mut directory = read(&dir);
    for (source, engine, channel, why) in [
        (
            ORDERS,
            engine,
            ChannelRef::legacy(9),
            "already has its file",
        ),
        (9, engine + 1, ChannelRef::legacy(9), "file of the engine"),
        (9, engine, EMAILS, "two sources"),
    ] {
        let e = directory.create(state(engine, source, channel));
        let e = e.unwrap_err().to_string();
        assert!(e.contains(why), "{e}");
    }
    let new = state(engine, 9, ChannelRef::legacy(9));
    directory.create(new.clone()).unwrap();
    // Its next state can keep its channels.
    directory.check(9, &new).unwrap();
    assert_eq!(directory.states().nth(1), Some(&new));
    assert_eq!(read(&dir).states().nth(1), Some(&new));
}

/// The state that is valid is never the one that is overwritten, and the opening writes again what it read.
#[test]
fn the_slots_are_written_in_turn() {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let path = dir.0.join(path(ORDERS));
    let slots = || {
        let file = fs::read(&path).unwrap();
        let read = |slot| read_slot(slot).unwrap().unwrap();
        (read(&file[..BLOCK]), read(&file[BLOCK..]))
    };
    let created = state(read(&dir).engine(), ORDERS, EMAILS);
    assert_eq!(slots(), ((1, created.clone()), (2, created.clone())));
    let node = start(&dir, &[ORDERS]).unwrap();
    assert_eq!(slots(), ((3, created.clone()), (2, created.clone())));
    let mut former = created;
    for counter in 4..8 {
        let mut next = former.clone();
        (next.marks, next.synced) = (counter, vec![counter; SHARDS]);
        let mut file = node.source(0).file();
        let written = file.write(next.synced.clone(), |s| s.marks = counter);
        written.unwrap();
        let both = ((counter - 1, former), (counter, next.clone()));
        let (first, second) = slots();
        let found = match counter % 2 {
            0 => (first, second),
            _ => (second, first),
        };
        assert_eq!(found, both);
        former = next;
    }
    // Longer than its slot, or with another number of shards: the file keeps its form.
    drop(node);
    for refused in [0, 1] {
        let mut file = SourceFile::open(&path).unwrap();
        let shards = SHARDS + refused;
        let written = file.write(vec![0; shards], |s| {
            if refused == 0 {
                s.channels = (0..BLOCK as u16).map(ChannelRef::legacy).collect();
            }
        });
        written.unwrap_err();
        assert_eq!(SourceFile::open(&path).unwrap().state(), &former);
    }
}

/// The engine never writes a file that it would refuse: the last number is read like the others, and the next write is refused.
#[test]
fn the_last_number_of_a_file_is_read_again() {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let state = state(read(&dir).engine(), ORDERS, EMAILS);
    let file = [u64::MAX - 2, u64::MAX - 1].map(|n| state.encode(n));
    dir.write(&path(ORDERS), file.concat());
    drop(start(&dir, &[ORDERS]).unwrap());
    assert_eq!(read(&dir).states().next(), Some(&state));
    let before = dir.content();
    let e = start(&dir, &[ORDERS]).err().unwrap();
    assert!(e.contains("last number"), "{e}");
    assert_eq!(dir.content(), before);
}

/// After a write that has failed, nobody knows what the disk has: only a start reads the file again.
#[test]
fn a_failed_write_closes_the_file_until_the_next_start() {
    for (point, marks) in [("slot_write", 1), ("slot_sync", 2)] {
        let dir = attached(&[(ORDERS, EMAILS)]);
        let node = start(&dir, &[ORDERS]).unwrap();
        node.mark(0, 1);
        arm(Some(point));
        let mut file = node.source(0).file();
        let e = file.write(node.synced(), |s| s.marks = 2).unwrap_err();
        arm(None);
        assert!(e.to_string().contains(point), "{e}");
        assert_eq!(file.state().marks, 1);
        let before = dir.content();
        let e = file.write(node.synced(), |s| s.marks = 3).unwrap_err();
        assert!(e.to_string().contains("before the next start"), "{e}");
        drop(file);
        assert_eq!(dir.content(), before, "{point}");
        drop(node);

        // The opening fails too as long as the disk does.
        arm(Some(point));
        start(&dir, &[ORDERS]).err().unwrap();
        arm(None);
        let node = start(&dir, &[ORDERS]).unwrap();
        assert_eq!(node.state_of(0).marks, marks, "{point}");
        node.mark(0, 3);
    }
}

/// A crash at any step of an attachment leaves an ordinary directory, or one with a marker and complete files. The same commands finish the work.
#[test]
fn a_crash_at_any_step_of_an_attachment_is_harmless() {
    let points = [
        "outbox_mkdir",
        "engine_write",
        "engine_sync",
        "engine_rename",
        "engine_dirsync",
        "outbox_dirsync",
        "meta_write",
        "meta_sync",
        "meta_rename",
        "meta_dirsync",
    ];
    let used = Dir::used();
    for point in points {
        let dir = used.copy();
        arm(Some(point));
        let e = install(&dir).unwrap_err();
        arm(None);
        assert!(e.contains(point), "{e}");
        let marked = point == "meta_dirsync";
        assert_eq!(open_data_dir(&dir.0, SHARDS).is_err(), marked, "{point}");
        let identity = read_engine(&dir.0.join(DIR)).unwrap();
        // The names that this crash may have left out are synchronized before anything relies on them.
        if marked {
            arm(Some("open_dirsync"));
            start(&dir, &[]).err().unwrap();
            arm(None);
        }
        let mut node = start(&dir, &[]).unwrap();
        node.check_old_jobs();
        drop(node);
        install(&dir).unwrap();
        let engine = read(&dir).engine();
        assert_eq!(identity.unwrap_or(engine), engine, "{point}");
    }
    install(&used).unwrap();
    for point in SOURCE_POINTS {
        let dir = used.copy();
        let create = || {
            let mut directory = read(&dir);
            directory.create(state(directory.engine(), ORDERS, EMAILS))
        };
        arm(Some(point));
        let e = create().unwrap_err().to_string();
        arm(None);
        assert!(e.contains(point), "{e}");
        let there = point == "source_dirsync";
        assert_eq!(read(&dir).states().count(), there as usize, "{point}");
        assert_eq!(create().is_err(), there, "{point}");
        start(&dir, &[ORDERS]).unwrap();
    }
}

/// A directory that has served a source, then the same one later: marks 1 and 2, one held job in each shard after the copy.
fn two_moments() -> (Dir, Dir) {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let mut node = start(&dir, &[ORDERS]).unwrap();
    node.mark(0, 1);
    let earlier = dir.copy();
    for shard in 0..SHARDS {
        node.admit(shard, 100 + shard as u128);
    }
    node.mark(0, 2);
    drop(node);
    (earlier, dir)
}

/// The journal of one shard comes back from an older copy: this is known before the shard writes anything, and never forgotten.
#[test]
fn an_older_journal_requires_a_reconciliation() {
    let (earlier, later) = two_moments();
    let same = start(&later.copy(), &[ORDERS]).unwrap();
    assert!(!same.state_of(0).required);
    drop(same);
    for shard in 0..SHARDS {
        let dir = later.copy();
        let journal = format!("shard-{shard}");
        dir.take(&journal, &earlier);
        let journals = || {
            let mut files = dir.content();
            files.retain(|name, _| name.starts_with(&journal));
            files
        };
        let before = journals();
        // The start stops there if it cannot write it.
        arm(Some("required"));
        let e = start(&dir, &[ORDERS]).err().unwrap();
        arm(None);
        assert!(e.contains("required"), "{e}");
        assert_eq!(journals(), before, "the comparison comes first");

        let former = later_state(&later);
        for _ in 0..2 {
            let node = start(&dir, &[ORDERS]).unwrap();
            let mut expected = former.clone();
            (expected.required, expected.doubtful) = (true, (1, 2));
            assert_eq!(node.state_of(0), expected);
            let obstacle = node.source(0).obstacle().unwrap();
            assert_eq!(obstacle, Some(Obstacle::Reconciliation));
        }
        // The journal is long enough again: this proves nothing.
        assert_ne!(journals(), before);
    }
}

/// A command that reads the journals of a stopped engine asks for the same change.
#[test]
fn an_older_journal_puts_every_mark_in_doubt() {
    let read = State {
        required: false,
        command: 0xA4,
        ..described()
    };
    // Marks of the file and doubtful ones, then what is in doubt.
    for (marks, doubtful, expected) in [
        (0, (0, 0), (0, 0)),
        (9, (0, 0), (1, 9)),
        (9, (4, 8), (1, 9)),
        (9, (4, 12), (1, 12)),
    ] {
        let mut state = State {
            marks,
            doubtful,
            ..read.clone()
        };
        let expected = State {
            required: true,
            command: 0,
            doubtful: expected,
            ..state.clone()
        };
        state.suspect();
        assert_eq!(state, expected);
    }
}

fn later_state(dir: &Dir) -> State {
    let directory = read(dir);
    let state = directory.states().next().unwrap();
    state.clone()
}

/// Two restores: the second one is compared too, although the first one already requires a reconciliation.
#[test]
fn an_older_journal_is_seen_after_another_restore() {
    let (earlier, dir) = two_moments();
    dir.write("outbox/COPY", "");
    read(&dir).take_copy().unwrap();
    let state = later_state(&dir);
    assert_eq!((state.required, state.doubtful), (true, (0, 0)));
    dir.take("shard-1", &earlier);
    let node = start(&dir, &[ORDERS]).unwrap();
    assert_eq!(node.state_of(0).doubtful, (1, 2));
    drop(node);

    // The marks that a former restore made doubtful stay, even above the number of the file. A command that was not finished starts again: what it had
    // changed in this journal is lost.
    change(&dir, ORDERS, |s| {
        (s.required, s.doubtful, s.command) = (false, (1, 9), 0xA4);
    });
    dir.take("shard-2", &earlier);
    let node = start(&dir, &[ORDERS]).unwrap();
    let state = node.state_of(0);
    assert_eq!((state.doubtful, state.command), ((1, 9), 0));
    drop(node);

    // Without any mark, there is nothing to doubt: the rows are all pending.
    let written = SourceFile::open(&dir.0.join(path(ORDERS)))
        .unwrap()
        .write(vec![u64::MAX, 0, 0], |s| {
            (s.required, s.doubtful, s.marks) = (false, (0, 0), 0)
        });
    written.unwrap();
    let node = start(&dir, &[ORDERS]).unwrap();
    let state = node.state_of(0);
    assert_eq!((state.required, state.doubtful), (true, (0, 0)));
}

/// Crashes, snapshots and starts never give a false alarm.
#[test]
fn a_directory_that_is_not_restored_never_requires_a_reconciliation() {
    let dir = attached(&[(ORDERS, EMAILS), (BILLS, INVOICES)]);
    for round in 1..=4u64 {
        let mut node = start(&dir, &[ORDERS, BILLS]).unwrap();
        assert_eq!(node.sources.as_ref().unwrap().served.len(), 2);
        for n in 0..2 {
            let state = node.state_of(n);
            assert_eq!((state.required, state.marks), (false, round - 1));
            assert_eq!(node.source(n).obstacle().unwrap(), None);
        }
        for shard in 0..SHARDS {
            node.admit(shard, (round * 100) as u128 + shard as u128);
        }
        if round % 2 == 0 {
            node.snapshot();
        }
        node.mark(0, round);
        node.push(0, None, 1000 + round as u128, 0);
        node.mark(1, round);
    }
}

/// Every source is served, or released: the jobs of another one would run without its relay.
#[test]
fn a_source_that_nobody_serves_closes_the_directory() {
    let dir = attached(&[(ORDERS, EMAILS), (BILLS, INVOICES)]);
    let set = |source, phase, required| {
        let mut file = SourceFile::open(&dir.0.join(path(source))).unwrap();
        let synced = file.state.synced.clone();
        let written = file.write(synced, |s| (s.phase, s.required) = (phase, required));
        written.unwrap();
    };
    for phase in [
        Phase::Attaching,
        Phase::Attached,
        Phase::Releasing,
        Phase::GivenUp,
    ] {
        set(BILLS, phase, false);
        let before = dir.content();
        let e = start(&dir, &[ORDERS]).err().unwrap();
        assert!(e.contains(&name(BILLS)), "{e}");
        assert!(e.contains("is not released"), "{e}");
        assert_eq!(dir.content(), before);
        let node = start(&dir, &[ORDERS, BILLS]).unwrap();
        // Only an attached source can be opened.
        let obstacle = (phase != Phase::Attached).then_some(Obstacle::Phase(phase));
        assert_eq!(node.source(0).obstacle().unwrap(), obstacle);
        assert_eq!(node.source(1).obstacle().unwrap(), None);
    }
    set(BILLS, Phase::Released, false);
    let node = start(&dir, &[ORDERS]).unwrap();
    assert_eq!(node.sources.as_ref().unwrap().served.len(), 1);
    drop(node);
    let e = start(&dir, &[ORDERS, BILLS]).err().unwrap();
    assert!(e.contains("is released"), "{e}");
    let e = start(&dir, &[ORDERS, 9]).err().unwrap();
    assert!(e.contains("has no file"), "{e}");
    set(BILLS, Phase::Released, true);
    let e = start(&dir, &[ORDERS]).err().unwrap();
    assert!(e.contains(REQUIRED), "{e}");
}

/// Changes the file of a source, as a command does it.
fn change(dir: &Dir, source: u128, change: impl FnOnce(&mut State)) {
    let mut file = SourceFile::open(&dir.0.join(path(source))).unwrap();
    let synced = file.state.synced.clone();
    file.write(synced, change).unwrap();
}

fn push(node: &mut Node, shard: usize, channel: ChannelRef, id: u128) -> Result<(), String> {
    let partition = node.routes.as_ref().map(|_| node.partition(shard as u32));
    let req = PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    };
    let shard = node.shard(shard);
    let pushed = shard.push_in(partition, channel, req, false, now_ms());
    pushed.map(|_| ()).map_err(|e| e.to_string())
}

/// The channels of a released source are ordinary ones. An older journal brings its jobs back: the engine does not start with it.
#[test]
fn an_older_journal_of_a_released_source_closes_the_directory() {
    let (earlier, dir) = two_moments();
    let mut node = start(&dir, &[ORDERS]).unwrap();
    let e = push(&mut node, 0, EMAILS, 1).unwrap_err();
    assert!(e.contains("channel_of_a_source"), "{e}");
    drop(node);
    change(&dir, ORDERS, |s| s.phase = Phase::Released);
    let mut node = start(&dir, &[]).unwrap();
    push(&mut node, 0, EMAILS, 1).unwrap();
    node.write(0);
    drop(node);
    dir.take("shard-2", &earlier);
    for _ in 0..2 {
        let e = start(&dir, &[]).err().unwrap();
        assert!(e.contains(REQUIRED), "{e}");
    }
    let state = later_state(&dir);
    assert_eq!((state.required, state.doubtful), (true, (1, 2)));
}

/// The jobs of a source stay held through the starts and the snapshots, in an activated directory too.
#[test]
fn held_jobs_survive_a_start() {
    for dir in [Dir::used(), Dir::divided()] {
        let dir = attach(dir, &[(ORDERS, EMAILS), (BILLS, INVOICES)]);
        let mut node = start(&dir, &[ORDERS, BILLS]).unwrap();
        for shard in 0..SHARDS {
            node.admit(shard, 100 + shard as u128);
        }
        for round in 0..3 {
            // The files are in the order of the sources: `admit` writes the jobs of `BILLS`.
            let bills = node.source(0).source.clone();
            let orders = node.source(1).source.clone();
            for n in 0..SHARDS {
                let (id, shard) = (100 + n as u128, node.shard(n));
                let held = shard.held_jobs(&bills, 0, 10).unwrap();
                assert_eq!(held, [(id, false)], "round {round}");
                assert_eq!(shard.held_jobs(&orders, 0, 10).unwrap(), []);
                assert!(shard.get(id, now_ms()).is_err());
            }
            if round == 1 {
                node.snapshot();
            }
            drop(node);
            node = start(&dir, &[ORDERS, BILLS]).unwrap();
        }
    }
}

/// The marker of a copy stops the openings. It goes away when every file requires a reconciliation, unless its source is released.
#[test]
fn a_copy_opens_no_source_before_a_reconciliation() {
    let dir = attached(&[
        (ORDERS, EMAILS),
        (BILLS, INVOICES),
        (9, ChannelRef::legacy(8)),
    ]);
    change(&dir, BILLS, |s| s.phase = Phase::GivenUp);
    change(&dir, 9, |s| s.phase = Phase::Released);
    // The files are in the order of the sources.
    let served = [BILLS, ORDERS];
    let node = start(&dir, &served).unwrap();
    assert_eq!(node.source(1).obstacle().unwrap(), None);
    dir.write("outbox/COPY", "");
    assert_eq!(node.source(0).obstacle().unwrap(), Some(Obstacle::Copy));
    assert_eq!(node.source(1).obstacle().unwrap(), Some(Obstacle::Copy));
    node.mark(1, 1);
    drop(node);
    let copy = dir.copy();
    // In the middle of a command, which has to start again.
    change(&copy, ORDERS, |s| s.command = 5);
    // The original only waits for the end of its backup.
    fs::remove_file(dir.0.join("outbox/COPY")).unwrap();
    let node = start(&dir, &served).unwrap();
    assert_eq!(node.source(1).obstacle().unwrap(), None);
    drop(node);

    let required = |dir: &Dir| {
        let directory = read(dir);
        let required = directory.states().map(|s| s.required);
        required.collect::<Vec<_>>()
    };
    // A crash between two files.
    let half = copy.copy();
    change(&half, BILLS, |s| s.required = true);
    let node = start(&half, &served).unwrap();
    assert_eq!(node.source(1).obstacle().unwrap(), Some(Obstacle::Copy));
    drop(node);
    read(&half).take_copy().unwrap();
    let all = [true, false, true];
    assert_eq!(required(&half), all);

    let points = [
        ("required", true),
        ("slot_write", true),
        ("slot_sync", true),
        ("copy_remove", true),
        ("copy_remove_dirsync", false),
    ];
    for (point, still) in points {
        let copy = copy.copy();
        arm(Some(point));
        let e = read(&copy).take_copy().unwrap_err().to_string();
        arm(None);
        assert!(e.contains(point), "{e}");
        assert_eq!(read(&copy).is_copy().unwrap(), still, "{point}");
        if !still || point == "copy_remove" {
            assert_eq!(required(&copy), all, "{point}");
        }
        for _ in 0..2 {
            let mut directory = read(&copy);
            let counters = |d: &Directory| d.files.values().map(|f| f.counter).collect::<Vec<_>>();
            let before = counters(&directory);
            directory.take_copy().unwrap();
            assert!(!directory.is_copy().unwrap());
            assert_eq!(required(&copy), all, "{point}");
            assert!(directory.states().all(|s| s.command == 0));
            // Written even when the file already said it: the disk may not have it yet.
            let written = before
                .iter()
                .zip(all)
                .map(|(c, required)| c + required as u64);
            assert_eq!(counters(&directory), written.collect::<Vec<_>>());
        }
        let node = start(&copy, &served).unwrap();
        for n in 0..2 {
            let obstacle = node.source(n).obstacle().unwrap();
            assert_eq!(obstacle, Some(Obstacle::Reconciliation));
        }
        // The marker of a copy is the first obstacle, a reconciliation the second one.
        change(&copy, ORDERS, |s| s.phase = Phase::Releasing);
        drop(node);
        copy.write("outbox/COPY", "");
        let node = start(&copy, &served).unwrap();
        assert_eq!(node.source(1).obstacle().unwrap(), Some(Obstacle::Copy));
        fs::remove_file(copy.0.join("outbox/COPY")).unwrap();
        let obstacle = node.source(1).obstacle().unwrap();
        assert_eq!(obstacle, Some(Obstacle::Reconciliation));
    }
}

/// Directory whose two sources are released, with an ordinary job in the channel of the first one.
fn released() -> Dir {
    let dir = attached(&[(ORDERS, EMAILS), (BILLS, INVOICES)]);
    for source in [ORDERS, BILLS] {
        change(&dir, source, |s| s.phase = Phase::Released);
    }
    let mut node = start(&dir, &[]).unwrap();
    push(&mut node, 1, EMAILS, 1).unwrap();
    node.write(1);
    let synced = node.synced();
    drop(node);
    change(&dir, ORDERS, |s| s.synced = synced);
    dir
}

/// Without its marker, a directory is an ordinary one again: this needs the proof that nothing of a source is left in it.
#[test]
fn the_marker_only_goes_away_when_nothing_of_a_source_is_left() {
    let cfg = config();
    let refused = |dir: &Dir, why: &str| {
        let before = dir.content();
        for e in [
            check_removal(&dir.0, &cfg).unwrap_err(),
            remove_marker(&dir.0, &cfg).unwrap_err(),
        ] {
            assert!(e.contains(why), "{e}");
        }
        assert_eq!(dir.content(), before, "{why}");
    };
    let e = remove_marker(&Dir::new().0, &cfg).unwrap_err();
    assert!(e.contains("no engine has used it"), "{e}");
    refused(&Dir::used(), "no marker to remove");
    let dir = released();
    let mut memory = (*cfg).clone();
    memory.storage.durability = Durability::Memory;
    let e = remove_marker(&dir.0, &Arc::new(memory)).unwrap_err();
    assert!(e.contains("durability = memory"), "{e}");
    let node = start(&dir, &[]).unwrap();
    refused(&dir, "lock");
    drop(node);

    for source in [ORDERS, BILLS] {
        for phase in [
            Phase::Attaching,
            Phase::Attached,
            Phase::Releasing,
            Phase::GivenUp,
        ] {
            let dir = dir.copy();
            change(&dir, source, |s| s.phase = phase);
            refused(&dir, "is not released");
        }
        let other = dir.copy();
        change(&other, source, |s| s.required = true);
        refused(&other, REQUIRED);
        let older = dir.copy();
        change(&older, source, |s| s.synced[2] = 1000);
        refused(&older, "the journal of shard 2 ends at");
        fs::write(older.0.join(path(source)), "").unwrap();
        refused(&older, "0 bytes");
    }
    dir.write("outbox/COPY", "");
    refused(&dir, "is a copy");
    fs::remove_file(dir.0.join("outbox/COPY")).unwrap();

    // A held job of any source, in any shard: `BILLS` is the first one of the directory.
    for (source, n, channel) in [(BILLS, 0, INVOICES), (ORDERS, 1, EMAILS)] {
        for shard in 0..SHARDS {
            let dir = dir.copy();
            change(&dir, source, |s| s.phase = Phase::Attached);
            let mut node = start(&dir, &[source]).unwrap();
            assert_eq!(node.source(0).source.channels(), [channel], "{n}");
            node.admit(shard, 50);
            drop(node);
            change(&dir, source, |s| s.phase = Phase::Released);
            refused(&dir, &format!("shard {shard}: the job 0x32"));
        }
    }

    let mut expected = dir.content();
    assert_eq!(check_removal(&dir.0, &cfg).unwrap(), [BILLS, ORDERS]);
    assert_eq!(dir.content(), expected, "a check changes nothing");
    remove_marker(&dir.0, &cfg).unwrap();
    let ordinary = b"format=1\nshards=3\n".to_vec();
    expected.insert("META".into(), ordinary);
    let mut found = dir.content();
    for source in [ORDERS, BILLS] {
        let written = found.insert(path(source).into(), vec![]).unwrap();
        let before = expected.insert(path(source).into(), vec![]).unwrap();
        assert_ne!(written, before, "the files are on the disk first");
    }
    assert_eq!(found, expected);
    lock_data_dir(&dir.0, SHARDS).unwrap();

    // The way back: the same identity, and the files of the released sources.
    let engine = read(&dir).engine();
    install(&dir).unwrap();
    assert_eq!(read(&dir).engine(), engine);
    assert_eq!(read(&dir).states().count(), 2);
    remove_marker(&dir.0, &cfg).unwrap();
    change(&dir, BILLS, |s| s.phase = Phase::Attached);
    let e = install(&dir).unwrap_err();
    assert!(e.contains("is not released"), "{e}");
    lock_data_dir(&dir.0, SHARDS).unwrap();
}

#[test]
fn a_crash_at_any_step_of_the_removal_leaves_the_former_marker_or_none() {
    let released = released();
    let points = [
        ("slot_write", true),
        ("slot_sync", true),
        ("meta_write", true),
        ("meta_sync", true),
        ("meta_rename", true),
        ("meta_dirsync", false),
    ];
    for (point, marked) in points {
        let dir = released.copy();
        arm(Some(point));
        let e = remove_marker(&dir.0, &config()).unwrap_err();
        arm(None);
        assert!(e.contains(point), "{e}");
        let meta = fs::read_to_string(dir.0.join("META")).unwrap();
        let marker = if marked { "requires=outbox-1\n" } else { "" };
        assert_eq!(meta, format!("format=1\nshards=3\n{marker}"), "{point}");
        assert_eq!(open_data_dir(&dir.0, SHARDS).is_err(), marked, "{point}");
        if marked {
            drop(start(&dir, &[]).unwrap());
            remove_marker(&dir.0, &config()).unwrap();
        }
        let mut node = start(&dir, &[]).unwrap();
        assert!(node.sources.is_none());
        node.check_old_jobs();
        assert_eq!(node.state(1, 1), JobState::Ready);
    }
}

/// The commands ask the journals of a stopped engine for the jobs of some channels: they get what the next start would find, and nothing changes.
#[test]
fn the_jobs_of_a_stopped_engine_are_counted() {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let mut node = start(&dir, &[ORDERS]).unwrap();
    // In each shard: a job that stays held, one that waits for a worker, one that a worker has, one that is over, one that is dead.
    for shard in 0..SHARDS {
        let id = |n: u128| n * 10 + shard as u128;
        for n in 5..10 {
            node.admit(shard, id(n));
        }
        let now = now_ms();
        for n in 6..10 {
            assert!(node.shard(shard).release_held(id(n), 0, 1, now).unwrap());
        }
        node.source(0).source.set_open(true);
        let mut claim = || {
            let job = node.shard(shard).claim_ref(EMAILS, 60_000, now);
            let job = job.unwrap().unwrap();
            Reservation {
                job_id: job.job_id,
                reservation_id: job.reservation_id,
                fencing_token: job.fencing_token,
            }
        };
        let [over, dead, _] = [claim(), claim(), claim()];
        node.shard(shard).ack(over, now).unwrap();
        node.shard(shard).nack(dead, NackKind::Fail, now).unwrap();
        node.write(shard);
    }
    let synced = node.synced();
    drop(node);
    change(&dir, ORDERS, |s| s.synced = synced);

    let before = dir.content();
    let stopped = Stopped::open(&dir.0, &config()).unwrap();
    // The jobs of `Dir::used` are in the last list: a job that is over does not count.
    let direct = ChannelRef::legacy(7);
    let lists = [vec![EMAILS, INVOICES], vec![INVOICES], vec![direct]];
    let (jobs, older) = stopped.jobs(&lists).unwrap();
    assert!(older.is_empty());
    let [orders, bills, others] = &jobs[..] else {
        panic!()
    };
    assert_eq!(
        orders.held,
        [(0, 50, false), (1, 51, false), (2, 52, false)]
    );
    let of_shard = |jobs: &Jobs, i| jobs.released.iter().filter(|(s, _)| *s == i).count();
    assert!((0..SHARDS).all(|i| of_shard(orders, i) == 2 && of_shard(others, i) == 2));
    assert_eq!(orders.dead.len(), SHARDS);
    assert_eq!((bills.held.len(), bills.released.len()), (0, 0));
    drop(stopped);
    assert_eq!(dir.content(), before);

    // The same jobs, with a file that knows more than a journal.
    change(&dir, ORDERS, |s| s.synced[1] += 1);
    let stopped = Stopped::open(&dir.0, &config()).unwrap();
    let (jobs, older) = stopped.jobs(&lists).unwrap();
    assert_eq!(jobs[0].held.len(), SHARDS);
    let why = &older[&ORDERS];
    assert!(why.contains("the journal of shard 1 ends at"), "{why}");
}

/// In each shard, one job of `ORDERS` in each state that a stopped engine can leave, and a held one of `BILLS`. The identifiers of a shard are its
/// number plus these ones.
const HELD: u128 = 100;
const IN_DOUBT: u128 = 200;
const SCHEDULED: u128 = 300;
const READY: u128 = 400;
const CLAIMED: u128 = 500;
const LAST_ATTEMPT: u128 = 600;
const OF_BILLS: u128 = 700;

fn every_job() -> Dir {
    let dir = attached(&[(ORDERS, EMAILS), (BILLS, INVOICES)]);
    let mut node = start(&dir, &[BILLS, ORDERS]).unwrap();
    let now = now_ms();
    for shard in 0..SHARDS {
        node.admit(shard, OF_BILLS + shard as u128);
        let source = node.source(1).source.clone();
        source.set_open(true);
        let batch = source.next_batch();
        let state = node.shard(shard);
        for id in [HELD, IN_DOUBT, SCHEDULED, READY, CLAIMED, LAST_ATTEMPT] {
            let id = id + shard as u128;
            let intent = Intent {
                batch,
                job_id: id,
                channel: EMAILS,
                partition: None,
                priority: 0,
                max_attempts: (id / 100 == LAST_ATTEMPT / 100) as u32,
                payload: vec![1],
                again: false,
            };
            assert_eq!(state.admit_held(intent, now), Ok(Admission::Held));
        }
        let id = |id| id + shard as u128;
        assert!(state.hold_again(id(IN_DOUBT), now).unwrap());
        for claimed in [CLAIMED, LAST_ATTEMPT] {
            assert!(state.release_held(id(claimed), 0, 1, now).unwrap());
            let job = state.claim_ref(EMAILS, 60_000, now).unwrap().unwrap();
            assert_eq!(job.job_id, id(claimed));
        }
        assert!(state.release_held(id(READY), 0, 1, now).unwrap());
        let later = now + 3_600_000;
        assert!(state.release_held(id(SCHEDULED), later, 1, now).unwrap());
        node.write(shard);
    }
    let synced = node.synced();
    drop(node);
    for source in [ORDERS, BILLS] {
        change(&dir, source, |s| s.synced = synced.clone());
    }
    dir
}

/// Jobs of `ORDERS`, each one with its state: held, held in doubt, not held, or dead. Those of `BILLS` never change.
fn jobs_of(dir: &Dir) -> BTreeMap<u128, &'static str> {
    let stopped = Stopped::open(&dir.0, &config()).unwrap();
    let (jobs, _) = stopped.jobs(&[vec![EMAILS], vec![INVOICES]]).unwrap();
    let bills = jobs[1].held.iter().map(|(shard, id, in_doubt)| {
        assert_eq!((*shard as u128, *in_doubt), (id % 100, false));
        *id
    });
    let of_shards = (0..SHARDS as u128).map(|shard| OF_BILLS + shard);
    assert!(bills.eq(of_shards));
    let held = jobs[0].held.iter().map(|(_, id, in_doubt)| {
        let state = if *in_doubt { "in doubt" } else { "held" };
        (*id, state)
    });
    let released = jobs[0].released.iter().map(|(_, id)| (*id, "released"));
    let dead = jobs[0].dead.iter().map(|id| (*id, "dead"));
    held.chain(released).chain(dead).collect()
}

/// Every change of every job, and of one that does not exist.
fn edits_of(edit: Edit) -> Vec<(usize, u128, Edit)> {
    let all = [
        HELD,
        IN_DOUBT,
        SCHEDULED,
        READY,
        CLAIMED,
        LAST_ATTEMPT,
        9000,
    ];
    let shards = 0..SHARDS;
    let edits = shards.flat_map(|s| all.map(|id| (s, id + s as u128, edit)));
    edits.collect()
}

fn edit(dir: &Dir, edits: &[(usize, u128, Edit)]) -> Result<Vec<u64>, String> {
    let mut stopped = Stopped::open(&dir.0, &config())?;
    stopped.edit(edits).map_err(|e| e.to_string())
}

/// What a reconciliation does with the jobs. A start would end the same way: the reservations are over, a job without any attempt left is dead.
#[test]
fn a_stopped_engine_changes_its_jobs() {
    let of_shards = |all: &[(u128, &'static str)]| {
        let shards = 0..SHARDS as u128;
        let jobs = shards.flat_map(|s| all.iter().map(move |(id, state)| (id + s, *state)));
        jobs.collect::<BTreeMap<_, _>>()
    };
    let used = every_job();
    let before = of_shards(&[
        (HELD, "held"),
        (IN_DOUBT, "in doubt"),
        (SCHEDULED, "released"),
        (READY, "released"),
        (CLAIMED, "released"),
        (LAST_ATTEMPT, "released"),
    ]);
    assert_eq!(jobs_of(&used), before);
    let all = |state| {
        let ids = [HELD, IN_DOUBT, SCHEDULED, READY, CLAIMED];
        let mut jobs = of_shards(&ids.map(|id| (id, state)));
        jobs.extend(of_shards(&[(LAST_ATTEMPT, "dead")]));
        jobs
    };
    let expected = [
        (Edit::Hold, all("in doubt")),
        (Edit::Drop, of_shards(&[(LAST_ATTEMPT, "dead")])),
        (Edit::Release, all("released")),
    ];
    for (kind, expected) in expected {
        let edits = edits_of(kind);
        let dir = used.copy();
        for round in 0..2 {
            let ends = edit(&dir, &edits).unwrap();
            assert_eq!(jobs_of(&dir), expected, "{kind:?}, {round}");
            // These are the last sequences: the next start does not take these journals for older ones, and one more would not be there.
            for (one_more, required) in [(0, false), (1, true)] {
                let dir = dir.copy();
                change(&dir, ORDERS, |s| {
                    s.synced = ends.clone();
                    s.synced[SHARDS - 1] += one_more;
                });
                let mut node = start(&dir, &[BILLS, ORDERS]).unwrap();
                assert_eq!(node.state_of(1).required, required, "{kind:?}");
                assert!(!node.state_of(0).required);
                node.check_old_jobs();
            }
        }

        // A crash at each step, then the same command again. Meanwhile, each job has its former state or the new one.
        for point in ["edit_append", "edit_sync"] {
            for n in 0..SHARDS as u32 {
                let dir = used.copy();
                arm_after(n, Some(point));
                let e = edit(&dir, &edits).unwrap_err();
                arm(None);
                assert!(e.contains(point), "{e}");
                let found = jobs_of(&dir);
                for id in before.keys() {
                    let state = found.get(id);
                    let known = [before.get(id), expected.get(id)];
                    assert!(known.contains(&state), "{point} {n}: {id} {state:?}");
                }
                edit(&dir, &edits).unwrap();
                assert_eq!(jobs_of(&dir), expected, "{point} {n}");
            }
        }
    }
    // Only the job of a source can be held.
    let dir = used.copy();
    let e = edit(&dir, &[(0, 20, Edit::Hold)]).unwrap_err();
    assert!(e.contains("shard 0"), "{e}");
    // Another shard does not have this job.
    edit(&dir, &[(1, HELD, Edit::Drop)]).unwrap();
    assert_eq!(jobs_of(&dir)[&HELD], "held");
}

/// Many jobs go in several batches.
#[test]
fn a_stopped_engine_changes_many_jobs() {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let mut node = start(&dir, &[ORDERS]).unwrap();
    let batches = 3;
    let count = (EDITS * (batches - 1) + 1) as u128;
    let source = node.source(0).source.clone();
    let batch = source.next_batch();
    let ids = 1000..1000 + count;
    for id in ids.clone() {
        let intent = Intent {
            batch,
            job_id: id,
            channel: EMAILS,
            partition: None,
            priority: 0,
            max_attempts: 0,
            payload: vec![],
            again: false,
        };
        node.shard(1).admit_held(intent, now_ms()).unwrap();
    }
    node.write(1);
    drop(node);
    let edits: Vec<_> = ids.map(|id| (1, id, Edit::Drop)).collect();
    let held = |dir: &Dir| {
        let stopped = Stopped::open(&dir.0, &config()).unwrap();
        stopped.jobs(&[vec![EMAILS]]).unwrap().0[0].held.len()
    };
    for n in 0..batches {
        let dir = dir.copy();
        arm_after(n as u32, Some("edit_append"));
        edit(&dir, &edits).unwrap_err();
        arm(None);
        assert_eq!(held(&dir), count as usize - n * EDITS);
    }
    arm_after(batches as u32, Some("edit_append"));
    edit(&dir, &edits).unwrap();
    arm(None);
    assert_eq!(held(&dir), 0);
}

/// A command that changes the jobs compares the journals first, like a start.
#[test]
fn an_older_journal_is_seen_before_any_change() {
    let (earlier, later) = two_moments();
    let dir = later.copy();
    dir.take("shard-1", &earlier);
    arm(Some("edit_append"));
    edit(&dir, &[(0, HELD, Edit::Drop)]).unwrap_err();
    arm(None);
    let state = later_state(&dir);
    assert!(!state.required, "the shard 1 comes after");
    let mut stopped = Stopped::open(&dir.0, &config()).unwrap();
    stopped.edit(&[(0, HELD, Edit::Drop)]).unwrap();
    // The rest of the command sees it too.
    let file = stopped.directory().unwrap().file(ORDERS).unwrap();
    let state = file.state().clone();
    assert_eq!((state.required, state.doubtful), (true, (1, 2)));
    drop(stopped);
    assert_eq!(later_state(&dir), state);

    // A released source has ordinary channels: its jobs came back, and the directory is refused for good.
    let dir = later.copy();
    dir.take("shard-1", &earlier);
    change(&dir, ORDERS, |s| s.phase = Phase::Released);
    for _ in 0..2 {
        let e = edit(&dir, &[]).unwrap_err();
        assert!(e.contains(REQUIRED), "{e}");
    }
    assert!(later_state(&dir).required);
}

/// A command can be the first program to open the journals of an engine that knew no incarnation: it leaves everything that the next start needs.
#[test]
fn a_command_opens_an_old_directory_first() {
    let dir = Dir::new();
    for shard in 0..SHARDS {
        let journal = dir.0.join(format!("shard-{shard}"));
        drop(recover_shard(&journal, shard as u16, config()).unwrap());
    }
    dir.write("META", format!("format=1\nshards={SHARDS}\n"));
    let dir = attach(dir, &[(ORDERS, EMAILS)]);
    let has_incarnations = || {
        let incarnation = |shard| dir.0.join(format!("shard-{shard}/INCARNATION"));
        let of_shards: Vec<_> = (0..SHARDS).map(|s| incarnation(s).exists()).collect();
        (dir.0.join("ENGINE_GEN").exists(), of_shards)
    };
    assert_eq!(has_incarnations(), (false, vec![false; SHARDS]));
    edit(&dir, &[]).unwrap();
    assert_eq!(has_incarnations(), (true, vec![true; SHARDS]));
    let node = start(&dir, &[ORDERS]).unwrap();
    assert!(!node.state_of(0).required);
}

/// The number of shards of another directory comes from its own `META`.
#[test]
fn the_directory_of_another_engine_has_its_own_shards() {
    let dir = attached(&[(ORDERS, EMAILS)]);
    let mut other = (*config()).clone();
    other.engine.shards = SHARDS + 1;
    assert!(Stopped::open(&dir.0, &Arc::new(other.clone())).is_err());
    let mut stopped = Stopped::of_another(&dir.0, &other).unwrap();
    let directory = stopped.directory().unwrap();
    assert_eq!(directory.file(ORDERS).unwrap().state().synced.len(), SHARDS);
    drop(stopped);
    for content in [
        "",
        "format=1\n",
        "format=1\nshards=\n",
        "format=1\nshards=x\n",
    ] {
        dir.write("META", content);
        let e = Stopped::of_another(&dir.0, &other).err().unwrap();
        assert!(e.contains("META mismatch"), "{e}");
    }
}

/// The end of a migration writes in the journals before their comparison with the files: the two exclude each other.
#[test]
fn a_directory_that_has_sources_never_has_an_unfinished_migration() {
    let dir = Dir::divided();
    let mut node = Node::start(&dir.0).unwrap();
    node.push(0, None, 1, 0);
    arm(Some("routes_commit_sync"));
    node.migrate(0, 2, &[0]).unwrap_err();
    arm(None);
    drop(node);
    let before = dir.content();
    let e = install(&dir).unwrap_err();
    assert!(e.contains("migration is not finished"), "{e}");
    assert_eq!(dir.content(), before);

    // As if the marker had been written by hand.
    let marked = dir.copy();
    drop(Node::start(&dir.0).unwrap());
    install(&dir).unwrap();
    marked.write("META", &dir.content()[Path::new("META")]);
    fs::create_dir(marked.0.join(DIR)).unwrap();
    marked.write("outbox/ENGINE", &dir.content()[Path::new("outbox/ENGINE")]);
    let before = marked.content();
    let e = start(&marked, &[]).err().unwrap();
    assert!(e.contains("unfinished migration"), "{e}");
    assert_eq!(marked.content(), before);
    // Moves go on once there is no source any more.
    let mut node = start(&dir, &[]).unwrap();
    assert_eq!(node.state(node.owner(0), 1), JobState::Ready);
}
