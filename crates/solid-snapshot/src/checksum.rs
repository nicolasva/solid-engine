//! Snapshot checksum: CRC32 (IEEE) of the header and the state, appended little-endian.

/// Length of the checksum that ends a snapshot.
pub const CRC_LEN: usize = 4;

/// Checksum of a snapshot made of `head` then `state`.
pub(crate) fn compute(head: &[u8], state: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(head);
    hasher.update(state);
    hasher.finalize()
}

/// `data` without its final checksum, if the checksum matches (`data` holds at least `CRC_LEN` bytes).
pub(crate) fn verified_body(data: &[u8]) -> Option<&[u8]> {
    let (body, crc) = data.split_at(data.len() - CRC_LEN);
    (crc32fast::hash(body) == u32::from_le_bytes(crc.try_into().unwrap())).then_some(body)
}
