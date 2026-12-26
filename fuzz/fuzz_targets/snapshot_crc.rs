#![no_main]
//! Snapshot container whose checksum is recomputed: reaches the header, length and state checks that follow the checksum gate.
//! Any accepted state must survive an encoding round trip, also in a directory divided into partitions.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::config::Config;
use solid_engine_core::partition::Partitions;
use solid_engine_core::shard::Shard;
use std::sync::Arc;

fuzz_target!(|data: &[u8]| {
    if data.len() < 4 {
        return;
    }
    let mut f = data.to_vec();
    let n = f.len() - 4;
    let c = crc32fast::hash(&f[..n]).to_le_bytes();
    f[n..].copy_from_slice(&c);
    if let Ok((_seq, state)) = solid_snapshot::reader::parse(&f, 0) {
        let cfg = Arc::new(Config::default());
        for partitions in [None, Some(Partitions::for_shards(2).unwrap())] {
            let Ok(s) = Shard::from_snapshot_in(partitions, 0, cfg.clone(), state) else {
                continue;
            };
            let blob = s.encode_snapshot();
            let again = Shard::from_snapshot_in(partitions, 0, cfg.clone(), &blob)
                .expect("an encoded state must decode");
            assert_eq!(again.encode_snapshot().len(), blob.len());
        }
    }
});
