#![no_main]
//! WAL segment bytes, as read back by recovery: framing and checksums (`solid-wal`), then the record payloads
//! (`solid-engine-core`) must be refused with an error, never with a panic. Payloads are also decoded directly,
//! without the checksum gate that blind mutation rarely passes.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::config::MAX_CLAIM_RESPONSE_MAX_BYTES;
use solid_engine_core::record::Record;
use solid_wal::reader;

const SHARD: u16 = 0;
/// Bound applied by recovery to a record payload.
const MAX_PAYLOAD: usize = MAX_CLAIM_RESPONSE_MAX_BYTES + 4096;

fuzz_target!(|data: &[u8]| {
    let _ = reader::walk_segment_bounds(data, SHARD, MAX_PAYLOAD);
    if let Ok(frames) = reader::frames(data, MAX_PAYLOAD) {
        for frame in frames.map_while(Result::ok) {
            let _ = Record::decode(frame.record_type, frame.job_id, frame.payload);
        }
    }
    if let Some((&record_type, payload)) = data.split_first() {
        let _ = Record::decode(record_type, 1, payload);
    }
});
