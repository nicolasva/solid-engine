//! Shared by the targets. Makes the checksums right again: blind mutation rarely passes them.

use solid_engine_core::record::Record;
use solid_engine_storage::routes::LEN;

/// True if this record ends a job so late that its date plus the retention overflows. The engine writes the dates of its clock: only a forged
/// checksum can carry another one.
pub fn impossible_date(rec: &Record) -> bool {
    matches!(rec, Record::Ack { at, .. } | Record::Dead { at, .. } | Record::Cancel { at, .. } if *at > 1 << 62)
}

/// True if the next claim of this job of an image overflows its number of attempts. The engine counts them one by one from 0.
pub fn impossible_attempts(entry: &[u8]) -> bool {
    entry.get(26..30) == Some(&[0xFF; 4])
}

/// `ROUTES`: the checksum of the head, then both checksums of each record. Returns the end of each record.
pub fn fix_routes(b: &mut [u8]) -> Vec<usize> {
    let mut ends = Vec::new();
    if b.len() < LEN {
        return ends;
    }
    fix(b, 0, LEN - 4);
    let mut at = LEN;
    while at + 8 <= b.len() {
        fix(b, at, at + 4);
        let length = u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize;
        let end = at + 8 + length;
        if end + 4 > b.len() {
            break;
        }
        fix(b, at, end);
        at = end + 4;
        ends.push(at);
    }
    ends
}

/// Segment of a journal: the checksum of each record. With `shard`, the first segment of its journal: the records have its number, and the
/// positions 1, 2, 3... Returns the end of each record.
pub fn fix_journal(b: &mut [u8], shard: Option<u16>) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut at = 8;
    while at + 36 <= b.len() {
        let length = u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize;
        let end = at + 36 + length;
        if end > b.len() {
            break;
        }
        if let Some(shard) = shard {
            let position = ends.len() as u64 + 1;
            b[at + 6..at + 8].copy_from_slice(&shard.to_le_bytes());
            b[at + 8..at + 16].copy_from_slice(&position.to_le_bytes());
        }
        fix(b, at, end - 4);
        at = end;
        ends.push(at);
    }
    ends
}

fn fix(b: &mut [u8], from: usize, to: usize) {
    let crc = crc32fast::hash(&b[from..to]).to_le_bytes();
    b[to..to + 4].copy_from_slice(&crc);
}
