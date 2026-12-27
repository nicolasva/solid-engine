#![no_main]
//! Start of a directory of two shards whose migrations were interrupted anywhere: any records in `ROUTES` and in both journals, with right
//! checksums and positions. When this start succeeds, each partition is only in the shard that `ROUTES` gives it to, no migration is left to end,
//! and the next start finds the same jobs in the same shards. One exception: a forged token can bring a shard to the last incarnation there is. The
//! next start must then be refused.
//!
//! Input: number of records to remove from the end of `ROUTES`, of the first journal and of the second one (3 bytes), lengths of the first two of
//! these contents (u16, u16), then the three of them, without the head of `ROUTES` and without the first 8 bytes of the journals.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::config::Config;
use solid_engine_core::partition::{Partition, Partitions};
use solid_engine_core::record::{MigrationStep, Record};
use solid_engine_fuzz::{fix_journal, fix_routes, impossible_attempts, impossible_date};
use solid_engine_storage::migration::finish;
use solid_engine_storage::routes::{self, Table};
use solid_engine_storage::{incarnation, meta, open_data_dir, recover_shard_durable_in};
use solid_engine_storage::{ExactValidator, StorageError};
use solid_wal::reader::frames;
use solid_wal::record::Frame;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

const HEAD_OF_A_JOURNAL: &[u8; 8] = b"SEWAL\0\0\x01";
/// Above the one of every token of the seeds.
const INCARNATION: u32 = 1_000_000;

static DIRECTORY: LazyLock<PathBuf> = LazyLock::new(|| {
    let name = format!("solid-engine-migration-{}", std::process::id());
    std::env::temp_dir().join(name)
});

fuzz_target!(|data: &[u8]| {
    if write(&DIRECTORY, data).is_none() {
        return;
    }
    let Ok(jobs) = start(&DIRECTORY) else {
        return;
    };
    let last = (0..2).any(|shard| last_incarnation(&DIRECTORY, shard));
    match start(&DIRECTORY) {
        Ok(again) => {
            assert!(!last, "a start without a new incarnation");
            assert_eq!(again, jobs);
        }
        Err(e) => assert!(
            last,
            "a start that succeeds leaves a directory that starts: {e}"
        ),
    }
});

/// True if the last start has taken the highest incarnation. Each start adds 1, from 1: only a forged token leads there.
fn last_incarnation(dir: &Path, shard: u16) -> bool {
    let file = dir.join(format!("shard-{shard}")).join(incarnation::FILE);
    let content = fs::read(file).expect("written by the start");
    incarnation::decode(shard, &content).expect("written by the start") == u32::MAX
}

/// Writes the directory that this input describes.
fn write(dir: &Path, data: &[u8]) -> Option<()> {
    let (cut, data) = data.split_first_chunk::<3>()?;
    let (lengths, data) = data.split_first_chunk::<4>()?;
    let length = |i: usize| u16::from_le_bytes([lengths[i], lengths[i + 1]]) as usize;
    let (records, data) = data.split_at_checked(length(0))?;
    let (first, second) = data.split_at_checked(length(2))?;
    let keep = |b: &mut Vec<u8>, head: usize, ends: Vec<usize>, cut: u8| {
        let left = ends.len().saturating_sub(cut as usize);
        let end = left.checked_sub(1).map_or(head, |last| ends[last]);
        b.truncate(end);
    };

    let _ = fs::remove_dir_all(dir);
    let partitions = Partitions::for_shards(2).unwrap();
    let mut content = routes::encode(&Table::new(partitions));
    let head = content.len();
    content.extend_from_slice(records);
    let ends = fix_routes(&mut content);
    keep(&mut content, head, ends, cut[0]);
    for (shard, records) in [(0, first), (1, second)] {
        let own = dir.join(format!("shard-{shard}"));
        fs::create_dir_all(&own).unwrap();
        let mut journal = [HEAD_OF_A_JOURNAL, records].concat();
        let ends = fix_journal(&mut journal, Some(shard));
        keep(&mut journal, 8, ends, cut[1 + shard as usize]);
        let frames = frames(&journal, journal.len()).ok()?;
        let impossible = |f: Frame| {
            let (kind, job, payload) = (f.record_type, f.job_id, f.payload);
            match MigrationStep::decode(kind, job, payload) {
                Ok(Some(MigrationStep::ImageEntry { entry, .. })) => impossible_attempts(entry),
                _ => Record::decode_in(partitions, kind, job, payload)
                    .is_ok_and(|(rec, _)| impossible_date(&rec)),
            }
        };
        if frames.map_while(Result::ok).any(impossible) {
            return None;
        }
        fs::write(own.join("wal-00000000000000000001.log"), journal).unwrap();
        let incarnation = incarnation::encode(shard, INCARNATION);
        fs::write(own.join(incarnation::FILE), incarnation).unwrap();
    }
    fs::write(dir.join(routes::FILE), content).unwrap();
    let divided = meta::legacy_content(2) + &format!("requires={}\n", meta::REQUIRES_ROUTES);
    fs::write(dir.join(meta::FILE), divided).unwrap();
    Some(())
}

/// Starts as the server does. Returns the identifiers of the jobs and of the traces of each shard.
fn start(dir: &Path) -> Result<[Vec<u128>; 2], StorageError> {
    let cfg = Arc::new(Config::default());
    let validator: ExactValidator = Arc::new(|_| false);
    let (lock, routes) = open_data_dir(dir, 2)?;
    let mut routes = routes.expect("META requires ROUTES");
    finish(&mut routes, &cfg, &validator).map_err(StorageError::Corrupt)?;
    assert!(routes.table().unfinished().is_none());
    let owners = routes.table().owners();
    let all = owners.partitions();
    let all: Vec<Partition> = (0..all.count()).filter_map(|n| all.get(n)).collect();
    let mut jobs = [const { Vec::new() }; 2];
    for (id, jobs) in jobs.iter_mut().enumerate() {
        let (auth, own) = (lock.authority(), dir.join(format!("shard-{id}")));
        let (cfg, validator) = (cfg.clone(), validator.clone());
        let opened =
            recover_shard_durable_in(&auth, Some(&routes), &own, id as u16, cfg, validator);
        let (shard, _) = opened?;
        let held = shard.held_partitions().expect("a divided directory");
        for p in &all {
            assert_eq!(held.contains(*p), owners.of(*p) == id, "{p:?}");
        }
        let own: Vec<Partition> = all.iter().copied().filter(|p| held.contains(*p)).collect();
        let image = shard.image(&own).expect("small");
        jobs.extend(image.into_iter().map(|(id, _)| id));
        jobs.sort_unstable();
    }
    Ok(jobs)
}
