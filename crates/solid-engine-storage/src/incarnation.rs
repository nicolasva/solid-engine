//! AD-5: the incarnation establishment mechanism (INCARNATION file, format, CRC, write/sync/rename/sync_dir protocol)
//! now lives in the core crate (G3-b2, D1172) so that the `IncarnationGrant` authority cannot be constructed anywhere else.
//! This module only re-exports the same API; the format and the write order are unchanged.
pub use solid_engine_core::incarnation::file::*;
