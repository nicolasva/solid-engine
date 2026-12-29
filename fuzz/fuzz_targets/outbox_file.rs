#![no_main]
//! File of a source, as every start of a directory that has one reads it: refused with an error, never with a panic. The state of an accepted file is
//! the one of its valid slot with the greatest counter, and it is still the same once the start has written it again. A refusal changes nothing.
//!
//! Input: one byte whose first two bits break the checksum of a slot, then the changes of the slots, 256 bytes for the first one and the rest for the
//! second one. A change is a difference of length (1 byte), then bytes to combine (exclusive or) with a content that the engine has written.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_storage::outbox::{self, Phase, State, Stopped};
use solid_engine_storage::{open_data_dir, StorageError};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

const SOURCE: u128 = 1;
const SHARDS: usize = 2;
const SLOT: usize = 4096;
/// Magic, version and length, before the content.
const HEAD: usize = 16;

struct Site {
    dir: PathBuf,
    file: PathBuf,
    contents: Vec<Vec<u8>>,
}

static SITE: LazyLock<Site> = LazyLock::new(|| {
    let name = format!("solid-engine-outbox-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    drop(open_data_dir(&dir, SHARDS).unwrap());
    let mut cfg = Config::default();
    cfg.engine.shards = SHARDS;
    cfg.storage.durability = Durability::Strict;
    let mut stopped = Stopped::open(&dir, &Arc::new(cfg)).unwrap();
    let directory = stopped.install().unwrap();
    let state = State {
        source: SOURCE,
        engine: directory.engine(),
        phase: Phase::Attached,
        required: false,
        link: 2,
        marks: 3,
        next_mark: 4,
        next_opening: 5,
        command: 6,
        doubtful: (1, 2),
        synced: vec![7; SHARDS],
        channels: vec![ChannelRef::legacy(8), ChannelRef::legacy(9)],
    };
    directory.create(state).unwrap();
    let file = dir.join(outbox::DIR).join(outbox::name(SOURCE));
    let written = fs::read(&file).unwrap();
    let content = |slot: &[u8]| {
        let length = u32::from_le_bytes(slot[12..HEAD].try_into().unwrap());
        slot[HEAD..HEAD + length as usize].to_vec()
    };
    let contents = written.chunks(SLOT).map(content).collect();
    Site {
        dir,
        file,
        contents,
    }
});

fuzz_target!(|data: &[u8]| {
    let Some((broken, changes)) = data.split_first() else {
        return;
    };
    let (first, second) = changes.split_at(changes.len().min(256));
    let (mut file, mut valid) = (Vec::new(), Vec::new());
    for (n, change) in [first, second].into_iter().enumerate() {
        let mut content = SITE.contents[n].clone();
        if let Some((length, change)) = change.split_first() {
            let length = content.len().saturating_add_signed((*length as i8).into());
            content.resize(length, 0);
            content.iter_mut().zip(change).for_each(|(b, c)| *b ^= c);
        }
        let (version, length) = (1u32.to_le_bytes(), (content.len() as u32).to_le_bytes());
        let mut slot = [&b"SEOBXSR1"[..], &version, &length, &content].concat();
        let broken = broken >> n & 1 == 1;
        let crc = crc32fast::hash(&slot) ^ broken as u32;
        slot.extend_from_slice(&crc.to_le_bytes());
        slot.resize(SLOT, 0);
        file.extend_from_slice(&slot);
        if !broken {
            valid.push(content);
        }
    }
    fs::write(&SITE.file, &file).unwrap();
    let open = || -> Result<_, StorageError> {
        let (_lock, _, directory) = outbox::open(&SITE.dir, SHARDS)?;
        Ok(directory.expect("the marker of META"))
    };
    let Ok(directory) = open() else {
        return;
    };
    let state = directory.states().next().unwrap().clone();
    let counter = |c: &&Vec<u8>| u64::from_le_bytes(c[..8].try_into().unwrap());
    let last = valid.iter().map(|c| counter(&c)).max();
    let last = last.expect("no valid slot, and the file is accepted");
    // After the counter: the source, the engine, the phase and its flags. Then the link.
    let same = |c: &&Vec<u8>| counter(c) == last && c[44..60] == state.link.to_le_bytes();
    assert!(valid.iter().any(|c| same(&c)), "{state:?}");

    let served: &[u128] = match state.phase {
        Phase::Released => &[],
        _ => &[SOURCE],
    };
    if let Err(e) = directory.serve(served) {
        assert!(state.required || last == u64::MAX, "{e}");
        return assert_eq!(fs::read(&SITE.file).unwrap(), file, "{e}");
    }
    let again = open().expect("written by the start");
    assert_eq!(again.states().next(), Some(&state));
});
