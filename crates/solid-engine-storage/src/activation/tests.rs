//! Activation of a directory: what it changes, what it refuses, and what a failure at each step leaves on the disk.
use super::*;
use crate::testdir::{config, Dir, Node, SHARDS};
use crate::testfault::arm;
use crate::{channels::ChannelRegistry, lock_data_dir, open_data_dir};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::{JobState, PushRequest};

const ROUTES_FILE: &str = "5345525445303031010000000300000000030000ad2ff050";

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[test]
fn an_activation_only_adds_routes_and_one_line_of_meta() {
    let dir = Dir::used();
    let mut expected = dir.content();
    let copy = dir.copy();
    check(&dir.0, config(), Some(&copy.0)).unwrap();
    assert_eq!(copy.content(), expected);
    let report = dir.check().unwrap();
    assert!(!report.activated);
    assert_eq!(report.partitions.count(), 768);
    for shard in &report.shards {
        assert_eq!((shard.jobs, shard.traces), (2, 1));
        assert!(shard.until > solid_engine_core::now_ms() + 86_000_000);
    }
    assert_eq!(dir.content(), expected, "a check changes nothing");

    assert!(!dir.activate(&copy).unwrap().activated);
    let meta = b"format=1\nshards=3\nrequires=routes-1\n".to_vec();
    expected.insert("META".into(), meta);
    let found = dir.content();
    assert_eq!(hex(&found[Path::new("ROUTES")]), ROUTES_FILE);
    expected.insert("ROUTES".into(), found[Path::new("ROUTES")].clone());
    assert_eq!(found, expected);

    // Once activated, always activated: a second call changes nothing and needs no copy.
    let nowhere = Path::new("/nowhere");
    for again in [
        check(&dir.0, config(), Some(nowhere)),
        activate(&dir.0, config(), nowhere),
    ] {
        assert!(again.unwrap().activated);
    }
    assert_eq!(dir.content(), expected);
}

#[test]
fn an_activated_directory_keeps_its_old_jobs_and_every_new_partition() {
    let dir = Dir::used();
    let copy = dir.copy();
    dir.activate(&copy).unwrap();
    let mut highest = 1;
    for round in 0..4u128 {
        let mut node = Node::start(&dir.0).unwrap();
        highest += 1;
        assert_eq!(node.incarnations(), [highest; SHARDS]);
        node.check_old_jobs();
        let partitions = node.routes.as_ref().unwrap().partitions;
        for n in 0..60u128 {
            let key = (1000 * round + n).to_le_bytes();
            let owner = partitions.initial_owner(partitions.of(ChannelRef::legacy(7), &key));
            node.push(owner, Some(&key), 100 + 1000 * round + n, 0);
        }
        // Every partition written by the previous rounds is still there, from the records (rounds 0, 2) or from the snapshots (1, 3).
        for n in (0..=round).flat_map(|r| (0..60).map(move |n| 1000 * r + n)) {
            let expected = partitions.of(ChannelRef::legacy(7), &n.to_le_bytes());
            let shard = partitions.initial_owner(expected);
            assert_eq!(
                node.shards[shard].0.partition_of(100 + n),
                Some(expected),
                "round {round}, job {n}"
            );
        }
        if round % 2 == 0 {
            node.snapshot();
        }
        let left: Vec<_> = node.shards.iter().map(|s| s.0.unpartitioned(0)).collect();
        assert!(left.iter().all(|u| (u.jobs, u.traces) == (2, 1)));
        // The offline check needs the directory for itself.
        assert!(dir.check().unwrap_err().contains("locked"));
    }
    let report = dir.check().unwrap();
    assert!(report.activated && report.shards.iter().all(|u| (u.jobs, u.traces) == (2, 1)));

    // The copy is the way back: it still opens without partitions, with the jobs of the day it was made.
    let mut old = Node::start(&copy.0).unwrap();
    assert!(old.routes.is_none());
    old.check_old_jobs();
    assert!(old.shards[0].0.partition_of(20).is_none());
}

/// A crash at any step leaves a directory that is either not activated, and usable as before, or activated.
#[test]
fn a_crash_at_any_step_leaves_the_directory_usable_and_the_activation_can_be_repeated() {
    let points = [
        "copy_sync",
        "copy_dirsync",
        "routes_write",
        "routes_sync",
        "routes_rename",
        "routes_dirsync",
        "meta_write",
        "meta_sync",
        "meta_rename",
        "meta_dirsync",
    ];
    for point in points {
        let dir = Dir::used();
        let copy = dir.copy();
        let before = dir.content();
        arm(Some(point));
        let e = dir.activate(&copy).unwrap_err();
        arm(None);
        assert!(e.contains(point), "{e}");
        if point.starts_with("copy") {
            assert_eq!(dir.content(), before, "the copy comes first");
        }

        let activated = point == "meta_dirsync";
        assert_eq!(lock_data_dir(&dir.0, SHARDS).is_err(), activated, "{point}");
        assert_eq!(dir.check().unwrap().activated, activated);
        // Each opening of an activated directory synchronizes the names that this crash may have left out, or fails.
        arm(Some("open_dirsync"));
        assert_eq!(dir.check().is_err(), activated, "{point}");
        arm(None);
        for (path, content) in &before {
            if activated && path == Path::new("META") {
                continue;
            }
            assert_eq!(&dir.content()[path], content, "{point}: {}", path.display());
        }
        // The same command can be repeated at once, with the same copy.
        let repeated = dir.copy();
        assert_eq!(repeated.activate(&copy).unwrap().activated, activated);
        assert!(lock_data_dir(&repeated.0, SHARDS).is_err(), "{point}");
        // A start neither finishes the activation nor repairs anything.
        let mut node = Node::start(&dir.0).unwrap();
        assert_eq!(node.routes.is_some(), activated, "{point}");
        node.check_old_jobs();
        node.push(0, None, 40, 0);
        drop(node);
        assert_eq!(dir.check().unwrap().activated, activated);

        // The first copy is too old after this start: a new one is demanded.
        if !activated {
            assert!(dir.activate(&copy).unwrap_err().contains("is not a copy"));
        }
        dir.activate(&dir.copy()).unwrap();
        let mut node = Node::start(&dir.0).unwrap();
        assert!(node.routes.is_some(), "{point}");
        node.check_old_jobs();
        assert_eq!(node.state(0, 40), JobState::Ready);
    }
}

#[test]
fn every_refusal_leaves_the_directory_as_it_was() {
    let dir = Dir::used();
    let refused = |dir: &Dir, cfg: Arc<Config>, copy: &Path, why: &str| {
        let before = dir.content();
        let e = check(&dir.0, cfg.clone(), Some(copy)).unwrap_err();
        assert!(e.contains(why), "{why}: {e}");
        assert_eq!(activate(&dir.0, cfg, copy).unwrap_err(), e);
        assert_eq!(dir.content(), before, "{why}");
        assert!(lock_data_dir(&dir.0, SHARDS).is_ok(), "{why}");
    };
    let copy = dir.copy();
    let with = |change: fn(&mut Config)| {
        let mut c = (*config()).clone();
        change(&mut c);
        Arc::new(c)
    };
    refused(
        &dir,
        with(|c| c.storage.durability = Durability::Memory),
        &copy.0,
        "memory",
    );
    refused(&dir, with(|c| c.engine.shards = 1), &copy.0, "one shard");
    refused(
        &dir,
        with(|c| c.engine.shards = 4),
        &copy.0,
        "META mismatch",
    );
    refused(
        &dir,
        with(|c| c.limits.max_payload_bytes = 3),
        &copy.0,
        "max_payload_bytes",
    );

    // Copies that are not copies.
    refused(&dir, config(), Path::new("/nowhere"), "/nowhere");
    refused(&dir, config(), &dir.0, "same file");
    let link = dir.copy();
    for path in dir.content().into_keys() {
        fs::remove_file(link.0.join(&path)).unwrap();
        fs::hard_link(dir.0.join(&path), link.0.join(&path)).unwrap();
    }
    refused(&dir, config(), &link.0, "same file");
    let symlink = Dir::new();
    std::os::unix::fs::symlink(&dir.0, &symlink.0).unwrap();
    refused(&dir, config(), &symlink.0, "same file");
    fs::remove_file(&symlink.0).unwrap();
    for path in dir.content().into_keys() {
        let other = dir.copy();
        let mut content = fs::read(other.0.join(&path)).unwrap();
        *content.last_mut().unwrap() ^= 1;
        fs::write(other.0.join(&path), content).unwrap();
        refused(&dir, config(), &other.0, "different content");
        fs::remove_file(other.0.join(&path)).unwrap();
        refused(&dir, config(), &other.0, "missing");
    }
    let other = dir.copy();
    other.write("shard-1/more", "x");
    refused(&dir, config(), &other.0, "only in the copy");

    // Directories that are not ready.
    let absent = Dir::new();
    assert!(activate(&absent.0, config(), &copy.0).is_err());
    assert!(!absent.0.exists());
    let fresh = Dir::new();
    drop(open_data_dir(&fresh.0, SHARDS).unwrap());
    refused(&fresh, config(), &copy.0, "no engine has completed a start");
    let foreign = Dir::used();
    foreign.write("ROUTES", "something else");
    refused(&foreign, config(), &foreign.copy().0, "another content");
    let running = Dir::used();
    let node = Node::start(&running.0).unwrap();
    let e = running.activate(&running.copy()).unwrap_err();
    assert!(e.contains("locked"), "{e}");
    drop(node);
    let segment = |dir: &Dir| {
        let mut names = dir.content().into_keys();
        let found = names.find(|p| p.to_string_lossy().starts_with("shard-2/wal-"));
        found.unwrap().to_string_lossy().into_owned()
    };
    let damaged = Dir::used();
    let name = segment(&damaged);
    let mut wal = fs::read(damaged.0.join(&name)).unwrap();
    wal[40] ^= 1;
    damaged.write(&name, wal);
    refused(&damaged, config(), &damaged.copy().0, "shard 2");
    assert!(dir.activate(&copy).is_ok());
}

#[test]
fn an_engine_without_partitions_refuses_an_activated_directory() {
    let dir = Dir::used();
    let before = dir.content();
    dir.activate(&dir.copy()).unwrap();
    let e = lock_data_dir(&dir.0, SHARDS).err().unwrap().to_string();
    assert!(e.contains("divided into partitions") && e.contains("not corrupt"));
    assert!(meta::read_state(&dir.0, SHARDS).is_err());

    // Someone puts the former META back after the engine has written: nothing is misread, nothing is changed.
    let mut node = Node::start(&dir.0).unwrap();
    node.push(1, None, 41, 0);
    drop(node);
    let meta = dir.content()[Path::new("META")].clone();
    dir.write("META", &before[Path::new("META")]);
    let written = dir.content();
    let refusal = |dir: &Dir| Node::start(&dir.0).err().unwrap();
    assert!(refusal(&dir).contains("unknown record type 9"));
    dir.write("META", &meta);
    let mut node = Node::start(&dir.0).unwrap();
    node.snapshot();
    drop(node);
    dir.write("META", &before[Path::new("META")]);
    assert!(refusal(&dir).contains("snapshot v4"));
    assert_eq!(
        written[Path::new("ROUTES")],
        dir.content()[Path::new("ROUTES")]
    );
    dir.write("META", &meta);
    assert!(Node::start(&dir.0).is_ok());
}

#[test]
fn a_missing_or_damaged_routes_file_closes_the_directory() {
    let dir = Dir::used();
    dir.activate(&dir.copy()).unwrap();
    let valid = dir.content()[Path::new("ROUTES")].clone();
    let refused = |why: &str| {
        let before = dir.content();
        let e = Node::start(&dir.0).err().unwrap();
        assert!(e.contains("ROUTES") && e.contains(why), "{why}: {e}");
        assert!(dir.check().is_err());
        assert_eq!(dir.content(), before);
    };
    fs::remove_file(dir.0.join("ROUTES")).unwrap();
    refused("missing");
    for n in 0..valid.len() {
        dir.write("ROUTES", &valid[..n]);
        refused("incomplete");
    }
    for bit in 0..valid.len() * 8 {
        let mut b = valid.clone();
        b[bit / 8] ^= 1 << (bit % 8);
        assert!(routes::decode(SHARDS, &b).is_err(), "bit {bit}");
    }
    // Valid checksums, wrong values: version, shards, partitions.
    for (at, value, why) in [(8, 2, "version"), (12, 4, "4 shard(s)"), (16, 769, "769")] {
        let mut b = valid.clone();
        b[at] = value as u8;
        b[at + 1] = (value >> 8) as u8;
        let crc = crc32fast::hash(&b[..20]);
        b[20..].copy_from_slice(&crc.to_le_bytes());
        dir.write("ROUTES", b);
        refused(why);
    }
    dir.write("ROUTES", &valid);
    assert!(Node::start(&dir.0).is_ok());
    // An incarnation that disappears would break the equality between the shards.
    fs::remove_file(dir.0.join("shard-1/INCARNATION")).unwrap();
    let e = Node::start(&dir.0).err().unwrap();
    assert!(e.contains("shard-1/INCARNATION"), "{e}");
}

/// Exact channels and partitions are independent: each marker survives the installation of the other one.
#[test]
fn exact_channels_and_partitions_can_be_required_in_any_order() {
    let all = "format=1\nshards=3\nrequires=channels-exact-1\nrequires=routes-1\n";
    for exact_first in [true, false] {
        let dir = Dir::used();
        let create = || {
            let (lock, _) = open_data_dir(&dir.0, SHARDS).unwrap();
            let registry = ChannelRegistry::open(&lock, &dir.0, SHARDS, 10).unwrap();
            registry.resolve_or_create("exact").unwrap().channel()
        };
        if exact_first {
            create();
        }
        dir.activate(&dir.copy()).unwrap();
        let channel = create();
        assert_eq!(dir.content()[Path::new("META")], all.as_bytes());
        let mut node = Node::start(&dir.0).unwrap();
        let partition = node.routes.as_ref().unwrap().partitions.get(5);
        let req = PushRequest {
            job_id: 50,
            channel_id: 0,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        };
        let push = node.shards[2].0.push_in(partition, channel, req, false, 1);
        push.unwrap();
        node.write(2);
        drop(node);
        assert_eq!(dir.check().unwrap().shards.len(), SHARDS);
        let node = Node::start(&dir.0).unwrap();
        assert_eq!(node.shards[2].0.partition_of(50), partition);
        assert_eq!(node.shards[2].0.exact_channels(), [channel]);
    }
}

/// The writer refuses a push without its partition in an activated directory, and a partition anywhere else, before writing anything.
#[test]
fn the_journal_never_receives_a_push_with_the_wrong_partitions() {
    let plain = Dir::used();
    let activated = plain.copy();
    activated.activate(&activated.copy()).unwrap();
    let mut a = Node::start(&activated.0).unwrap();
    let mut b = Node::start(&plain.0).unwrap();
    let now = solid_engine_core::now_ms();
    let req = |id| PushRequest {
        job_id: id,
        channel_id: 7,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    };
    let partition = a.routes.as_ref().unwrap().partitions.get(0);
    let channel = ChannelRef::legacy(7);
    let push = a.shards[0]
        .0
        .push_in(partition, channel, req(60), false, now);
    push.unwrap();
    b.shards[0].0.push(req(60), now).unwrap();
    let (with, without) = (a.shards[0].0.take_batch(), b.shards[0].0.take_batch());
    let (a, b) = (&mut a.shards[0].1, &mut b.shards[0].1);
    let sizes = (a.active_segment_bytes(), b.active_segment_bytes());
    assert!(a.append_batch(&without).is_err());
    assert!(a.append(without.records()).is_err());
    assert!(b.append_batch(&with).is_err());
    assert_eq!(sizes, (a.active_segment_bytes(), b.active_segment_bytes()));
    a.append_batch(&with).unwrap();
    b.append(without.records()).unwrap();
    // 4 bytes more for the partition, nothing else.
    assert_eq!(a.active_segment_bytes() - sizes.0, 36 + 27 + 1 + 4);
    assert_eq!(b.active_segment_bytes() - sizes.1, 36 + 27 + 1);
}

/// A signal can cut the record being written at a page boundary: the start removes this record only. Any other cut is refused, as in every
/// directory (Q-C10).
#[test]
fn a_record_cut_by_a_signal_is_removed_in_an_activated_directory_too() {
    const PAGE: u64 = 4096;
    let dir = Dir::used();
    dir.activate(&dir.copy()).unwrap();
    let mut node = Node::start(&dir.0).unwrap();
    let before = node.shards[1].1.active_segment_bytes();
    let push = |node: &mut Node| {
        let partition = node.routes.as_ref().unwrap().partitions.get(1);
        let req = PushRequest {
            job_id: 70,
            channel_id: 7,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![7; 3 * PAGE as usize],
        };
        let (shard, channel) = (&mut node.shards[1].0, ChannelRef::legacy(7));
        shard.push_in(partition, channel, req, false, 1).unwrap();
        node.write(1);
        partition
    };
    let partition = push(&mut node);
    let after = node.shards[1].1.active_segment_bytes();
    drop(node);
    let mut names = dir.content().into_keys();
    let name = names.rfind(|p| p.to_string_lossy().starts_with("shard-1/wal-"));
    let cut_at = |length: u64| {
        let cut = dir.copy();
        let path = cut.0.join(name.as_ref().unwrap());
        let file = fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_len(length).unwrap();
        cut
    };
    let mut removed = 0;
    for length in (PAGE..after).step_by(PAGE as usize) {
        assert!(length > before);
        let cut = cut_at(length);
        assert_eq!(cut.check().unwrap().shards[1].jobs, 2);
        let mut node = Node::start(&cut.0).unwrap();
        node.check_old_jobs();
        assert!(node.shards[1].0.get(70, 1).is_err());
        push(&mut node);
        drop(node);
        let node = Node::start(&cut.0).unwrap();
        assert_eq!(node.shards[1].0.partition_of(70), partition);
        removed += 1;
    }
    assert_eq!(removed, 3);
    for length in [before + 1, before + 32, before + 40, PAGE + 1, after - 1] {
        let cut = cut_at(length);
        let content = cut.content();
        assert!(cut.check().is_err(), "cut at {length}");
        assert_eq!(cut.content(), content);
    }
}
