//! Cache-line isolation of the lane's shared words.

/// Aligned (and therefore padded) to 128 bytes: two `Padded` fields of the same lane never share a cache line.
#[repr(align(128))]
pub(crate) struct Padded<T>(pub(crate) T);
