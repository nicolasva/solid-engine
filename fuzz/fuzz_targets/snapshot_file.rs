#![no_main]
//! Snapshot file bytes, as read back by recovery: the container (`solid-snapshot`), then the shard state
//! (`solid-engine-core`) must be refused with an error, never with a panic. The state is also decoded directly,
//! without the checksum gate that blind mutation rarely passes. A directory divided into partitions reads the same files, and its own ones.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::config::Config;
use solid_engine_core::partition::Partitions;
use solid_engine_core::shard::Shard;
use solid_snapshot::reader;
use std::sync::Arc;

const SHARD: u16 = 0;

fn restore(state: &[u8]) {
    let cfg = Arc::new(Config::default());
    let plain = Shard::from_snapshot(SHARD, cfg.clone(), state).is_ok();
    let partitions = Partitions::for_shards(2).unwrap();
    let divided = Shard::from_snapshot_in(Some(partitions), SHARD, cfg, state).is_ok();
    assert!(
        divided || !plain,
        "a division must keep the older snapshots"
    );
}

fuzz_target!(|data: &[u8]| {
    if let Ok((_seq, state)) = reader::parse(data, SHARD) {
        restore(state);
    }
    restore(data);
});
