#![no_main]
//! WAL segment bytes, as read back by recovery: framing and checksums (`solid-wal`), then the record payloads
//! (`solid-engine-core`) must be refused with an error, never with a panic. Payloads are also decoded directly,
//! without the checksum gate that blind mutation rarely passes. The records of every directory read the same in a directory divided into
//! partitions; its own records are refused everywhere else.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::config::MAX_CLAIM_RESPONSE_MAX_BYTES;
use solid_engine_core::partition::Partitions;
use solid_engine_core::record::Record;
use solid_wal::reader;

const SHARD: u16 = 0;
/// Bound applied by recovery to a record payload.
const MAX_PAYLOAD: usize = MAX_CLAIM_RESPONSE_MAX_BYTES + 4096;

fn decode(record_type: u8, payload: &[u8]) {
    let partitions = Partitions::for_shards(2).unwrap();
    let plain = Record::decode(record_type, 1, payload);
    let divided = Record::decode_in(partitions, record_type, 1, payload);
    match (plain, divided) {
        (Ok(plain), divided) => assert_eq!(divided, Ok((plain, None))),
        (Err(_), Ok((push, partition))) => assert!(push.is_push() && partition.is_some()),
        (Err(_), Err(_)) => {}
    }
}

fuzz_target!(|data: &[u8]| {
    let _ = reader::walk_segment_bounds(data, SHARD, MAX_PAYLOAD);
    if let Ok(frames) = reader::frames(data, MAX_PAYLOAD) {
        for frame in frames.map_while(Result::ok) {
            decode(frame.record_type, frame.payload);
        }
    }
    if let Some((&record_type, payload)) = data.split_first() {
        decode(record_type, payload);
    }
});
