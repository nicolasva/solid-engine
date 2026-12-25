//! Record framing (little-endian):
//! `payload_length u32 | version u8 | record_type u8 | shard_id u16 | seq u64 | job_id u128 | payload | crc32 u32`.
//! The payload is opaque: its encoding (and the meaning of `version` and `record_type`) belongs to the caller.

use crate::checksum;

/// Length of a record header (before the payload).
pub const HEADER_LEN: usize = 32;

/// A record: header fields and payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame<'a> {
    pub version: u8,
    pub record_type: u8,
    pub shard_id: u16,
    pub seq: u64,
    pub job_id: u128,
    pub payload: &'a [u8],
}

impl<'a> Frame<'a> {
    /// Appends the encoded record, checksum included, to `buf`.
    pub(crate) fn encode_into(&self, buf: &mut Vec<u8>) {
        let start = buf.len();
        buf.extend_from_slice(&(self.payload.len() as u32).to_le_bytes());
        buf.push(self.version);
        buf.push(self.record_type);
        buf.extend_from_slice(&self.shard_id.to_le_bytes());
        buf.extend_from_slice(&self.seq.to_le_bytes());
        buf.extend_from_slice(&self.job_id.to_le_bytes());
        buf.extend_from_slice(self.payload);
        checksum::seal(buf, start);
    }

    /// Record whose header starts `rec` and whose payload has `len` bytes (bounds already checked).
    pub(crate) fn decode(rec: &'a [u8], len: usize) -> Self {
        Self {
            version: rec[4],
            record_type: rec[5],
            shard_id: shard_of(rec),
            seq: seq_of(rec),
            job_id: u128::from_le_bytes(rec[16..32].try_into().unwrap()),
            payload: &rec[HEADER_LEN..HEADER_LEN + len],
        }
    }
}

/// True if `bytes`, as far as they go, can be the header of record `seq`. The length, the type and the job are not known in advance.
pub(crate) fn begins_header(bytes: &[u8], version: u8, shard_id: u16, seq: u64) -> bool {
    let mut known = [0; 16];
    known[4] = version;
    known[6..8].copy_from_slice(&shard_id.to_le_bytes());
    known[8..16].copy_from_slice(&seq.to_le_bytes());
    (bytes.iter().zip(known).enumerate())
        .all(|(i, (byte, known))| matches!(i, 0..=3 | 5) || *byte == known)
}

/// Payload length announced by a header (not verified).
pub(crate) fn payload_len(hdr: &[u8]) -> usize {
    u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize
}

/// Shard announced by a header (not verified).
pub(crate) fn shard_of(hdr: &[u8]) -> u16 {
    u16::from_le_bytes(hdr[6..8].try_into().unwrap())
}

/// Sequence announced by a header (not verified).
pub(crate) fn seq_of(hdr: &[u8]) -> u64 {
    u64::from_le_bytes(hdr[8..16].try_into().unwrap())
}
