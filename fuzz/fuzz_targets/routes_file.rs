#![no_main]
//! `ROUTES` bytes, as read at every start of a directory divided into partitions: refused with an error, never with a panic, and only what the
//! engine writes is accepted. The checksums are also recomputed, because blind mutation rarely passes them.

use libfuzzer_sys::fuzz_target;
use solid_engine_storage::routes::{decode, encode, Migration, Progress, LEN};

fuzz_target!(|data: &[u8]| {
    for bytes in [data, &with_right_checksums(data)] {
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

fn with_right_checksums(data: &[u8]) -> Vec<u8> {
    let mut b = data.to_vec();
    let fix = |b: &mut [u8], from: usize, to: usize| {
        let crc = crc32fast::hash(&b[from..to]).to_le_bytes();
        b[to..to + 4].copy_from_slice(&crc);
    };
    if b.len() < LEN {
        return b;
    }
    fix(&mut b, 0, LEN - 4);
    let mut at = LEN;
    while at + 8 <= b.len() {
        fix(&mut b, at, at + 4);
        let length = u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize;
        let end = at + 8 + length;
        if end + 4 > b.len() {
            break;
        }
        fix(&mut b, at, end);
        at = end + 4;
    }
    b
}
