#![no_main]
//! Snapshot file bytes, as read back by recovery: the container (`solid-snapshot`), then the shard state
//! (`solid-engine-core`) must be refused with an error, never with a panic. The state is also decoded directly,
//! without the checksum gate that blind mutation rarely passes.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::config::Config;
use solid_engine_core::shard::Shard;
use solid_snapshot::reader;
use std::sync::Arc;

const SHARD: u16 = 0;

fuzz_target!(|data: &[u8]| {
    let cfg = Arc::new(Config::default());
    if let Ok((_seq, state)) = reader::parse(data, SHARD) {
        let _ = Shard::from_snapshot(SHARD, cfg.clone(), state);
    }
    let _ = Shard::from_snapshot(SHARD, cfg, data);
});
