#![no_main]
//! `ROUTES` bytes, as read at every start of a directory divided into partitions: refused with an error, never with a panic, and only what the
//! engine writes is accepted. The checksum is also recomputed, because blind mutation rarely passes it.

use libfuzzer_sys::fuzz_target;
use solid_engine_storage::routes::{decode, encode, LEN};

fuzz_target!(|data: &[u8]| {
    let mut fixed = data.to_vec();
    if fixed.len() >= LEN {
        let c = crc32fast::hash(&fixed[..LEN - 4]).to_le_bytes();
        fixed[LEN - 4..LEN].copy_from_slice(&c);
    }
    for bytes in [data, &fixed] {
        for shards in [1, 2, 3, 16, 4096] {
            if let Ok(partitions) = decode(shards, bytes) {
                assert_eq!(partitions.shards() as usize, shards);
                assert_eq!(encode(partitions), bytes);
            }
        }
    }
});
