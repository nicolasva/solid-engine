//! Record checksum: CRC32 (IEEE) of the header and the payload, appended little-endian.

/// Length of the checksum that ends each record.
pub const CRC_LEN: usize = 4;

/// Appends the checksum of `buf[start..]` to `buf`.
pub(crate) fn seal(buf: &mut Vec<u8>, start: usize) {
    let crc = crc32fast::hash(&buf[start..]);
    buf.extend_from_slice(&crc.to_le_bytes());
}

/// True if the last `CRC_LEN` bytes of `frame` are the checksum of the bytes before them.
pub(crate) fn verify(frame: &[u8]) -> bool {
    let (body, crc) = frame.split_at(frame.len() - CRC_LEN);
    crc32fast::hash(body) == u32::from_le_bytes(crc.try_into().unwrap())
}

/// Same as [`verify`] for a record whose length field would be `len`.
pub(crate) fn verify_with_length(frame: &[u8], len: usize) -> bool {
    let (body, crc) = frame.split_at(frame.len() - CRC_LEN);
    let mut hash = crc32fast::Hasher::new();
    hash.update(&(len as u32).to_le_bytes());
    hash.update(&body[4..]);
    hash.finalize() == u32::from_le_bytes(crc.try_into().unwrap())
}
