#![no_main]
//! `ROUTES` bytes, as read at every start of a directory divided into partitions: refused with an error, never with a panic, and only what the
//! engine writes is accepted. The checksums are also recomputed, because blind mutation rarely passes them.

use libfuzzer_sys::fuzz_target;
use solid_engine_fuzz::fix_routes;
use solid_engine_storage::routes::{decode, encode, Migration, Progress};

fuzz_target!(|data: &[u8]| {
    let mut right = data.to_vec();
    fix_routes(&mut right);
    for bytes in [data, &right] {
        for shards in [1, 2, 3, 16, 4096] {
            let Ok((table, read)) = decode(shards, bytes) else {
                continue;
            };
            let all = table.partitions();
            assert_eq!(all.shards() as usize, shards);
            assert_eq!(encode(&table), bytes[..read]);
            for p in table.migrations().iter().flat_map(|m| &m.partitions) {
                let moved = |m: &&Migration| m.progress != Progress::Announced;
                let mut took_place = table.migrations().iter().filter(moved);
                let last = took_place.rfind(|m| m.partitions.contains(p));
                let owner = last.map_or(all.initial_owner(*p), |m| m.target as usize);
                assert_eq!(table.owners().of(*p), owner);
            }
        }
    }
});
