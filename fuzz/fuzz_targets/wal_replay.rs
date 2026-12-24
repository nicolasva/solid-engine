#![no_main]
//! Segment whose record checksums are recomputed, replayed into a shard as the recovery does. The recovered state must survive a
//! snapshot round trip with the same counters.

use libfuzzer_sys::fuzz_target;
use solid_engine_core::config::{Config, MAX_CLAIM_RESPONSE_MAX_BYTES};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use std::sync::Arc;

/// Bound applied by recovery to a record payload.
const MAX_PAYLOAD: usize = MAX_CLAIM_RESPONSE_MAX_BYTES + 4096;
const NOW: u64 = 1_760_000_100_000;

fuzz_target!(|data: &[u8]| {
    let mut f = data.to_vec();
    let mut off = 8;
    while off + 36 <= f.len() {
        let len = u32::from_le_bytes(f[off..off + 4].try_into().unwrap()) as usize;
        let Some(end) = off.checked_add(36 + len).filter(|e| *e <= f.len()) else {
            break;
        };
        let c = crc32fast::hash(&f[off..end - 4]).to_le_bytes();
        f[end - 4..end].copy_from_slice(&c);
        off = end;
    }
    let cfg = Arc::new(Config::default());
    let mut s = Shard::new(0, cfg.clone());
    let _ = solid_wal::reader::walk_segment_bounds(&f, 0, MAX_PAYLOAD);
    let Ok(frames) = solid_wal::reader::frames(&f, MAX_PAYLOAD) else {
        return;
    };
    let mut n = 0;
    for frame in frames.map_while(Result::ok) {
        let Ok(rec) = Record::decode(frame.record_type, frame.job_id, frame.payload) else {
            return;
        };
        let late = match &rec {
            Record::Ack { at, .. } | Record::Dead { at, .. } | Record::Cancel { at, .. } => *at,
            _ => 0,
        };
        // Such a date overflows `at + retention`; only a forged checksum can carry it.
        if late > 1 << 62 {
            return;
        }
        if s.apply(&rec).is_err() {
            return;
        }
        n += 1;
    }
    if n == 0 {
        return;
    }
    s.mark_recovered_only();
    s.set_logging(true);
    s.finish_recovery(NOW);
    let blob = s.encode_snapshot();
    let mut back =
        Shard::from_snapshot(0, cfg, &blob).expect("a replayed state must be snapshotable");
    let (a, b) = (s.stats_ref(None, NOW), back.stats_ref(None, NOW));
    assert_eq!(
        (
            a.ready,
            a.claimed,
            a.scheduled,
            a.completed,
            a.dead,
            a.cancelled
        ),
        (
            b.ready,
            b.claimed,
            b.scheduled,
            b.completed,
            b.dead,
            b.cancelled
        )
    );
});
