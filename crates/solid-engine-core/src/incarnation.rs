//! C2.1: shard incarnation (AD-5), checked fencing token arithmetic and Memory bootstrap.
//!
//! `fencing_token = incarnation << 32 | counter32`. An incarnation is at least 1: 0 is reserved for historical
//! tokens (values < 2^32). No function here does durable I/O; only `memory_epoch` reads system randomness.

use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub mod file;

/// Upper bound of the reservation counter (low 48 bits of `reservation_id`).
pub const RESERVATION_MASK: u64 = (1 << 48) - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceError {
    /// The 32-bit counter of the current incarnation is exhausted (or the previous token exceeds the incarnation).
    EpochExhausted,
}

/// AD-5 allocation rule: `next = max(previous + 1, inc << 32)`, refused if `next >> 32 != inc`. No wrap.
#[inline]
pub fn next_fence(previous: u64, inc: u32) -> Result<u64, FenceError> {
    let next = previous.checked_add(1).ok_or(FenceError::EpochExhausted)?;
    let next = next.max((inc as u64) << 32);
    if (next >> 32) as u32 == inc {
        Ok(next)
    } else {
        Err(FenceError::EpochExhausted)
    }
}

/// Largest incarnation contained in a token.
#[inline]
pub fn token_incarnation(token: u64) -> u32 {
    (token >> 32) as u32
}

/// Memory startup identity: incarnation uniform in [1, 2^32 − 1] and reservation counter base uniform
/// in [1, 2^47 − 1]. A single system draw per shard and per startup (never per job). A read error is
/// returned: the caller must refuse to open the shard.
pub fn memory_epoch() -> std::io::Result<(u32, u64)> {
    let mut b = [0u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut b)?;
    Ok(epoch_from_random(
        u64::from_le_bytes(b[..8].try_into().unwrap()),
        u64::from_le_bytes(b[8..].try_into().unwrap()),
    ))
}

/// Deterministic projection of two random words (testable); the modulo bias is < 2^-31.
pub fn epoch_from_random(r_inc: u64, r_res: u64) -> (u32, u64) {
    let inc = (r_inc % (u32::MAX as u64)) as u32 + 1;
    let base = r_res % ((1u64 << 47) - 1) + 1;
    (inc, base)
}

/// Refusal to establish an incarnation (G3-a2, D1124/D1125).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrantError {
    Zero,
    ShardMismatch,
    AlreadyEstablished,
    AdmissionsOpen,
    /// Non-durable authority (Memory) presented to a shard configured Balanced or Strict.
    NotDurable,
    /// The grant's incarnation is not strictly greater than the tokens already present in the shard state (G3-b2-R1, provenance).
    NotAboveState,
    /// The grant was issued for a different `Shard` object than the one presenting it (same shard number, other storage context).
    ForeignShardInstance,
    /// The grant comes from a different storage authority than the one this shard was bound to for its recovery.
    ForeignAuthority,
}

/// Authority identifiers: process counter incremented at `acquire` (startup, off the business path; neither a registry nor a lock).
static NEXT_AUTHORITY: AtomicU64 = AtomicU64::new(1);

/// Exclusivity capability over a data directory (G3-b2-R1): holds the `LOCK` lock for as long as it lives.
/// Only `acquire` constructs it; it is not cloned. `file::establish` requires it: establishing a durable incarnation therefore
/// presupposes having actually obtained exclusivity over the storage concerned, and only under the locked root.
/// This is not a barrier against an actor that already has write access to the filesystem.
#[derive(Debug)]
pub struct DirAuthority {
    id: u64,
    root: PathBuf,
    _lock: File,
}

impl DirAuthority {
    pub fn acquire(root: &Path) -> std::io::Result<Self> {
        fs::create_dir_all(root)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("LOCK"))?;
        file.try_lock().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "data directory is locked by another process",
            )
        })?;
        Ok(Self {
            id: NEXT_AUTHORITY.fetch_add(1, Ordering::Relaxed),
            root: root.canonicalize()?,
            _lock: file,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Identity of this authority, unique within the process (never 0).
    pub fn id(&self) -> u64 {
        self.id
    }
}

/// Sole right to establish a shard's incarnation. Neither `Clone` nor `Copy`: consumed by `Shard::establish_incarnation`.
/// Bound to a shard and to an incarnation >= 1. Constructors:
/// - `memory`: system draw, no persistence (refused by a shard configured as durable);
/// - `file::establish`: the only durable path; the constructor of the durable proof is PRIVATE (fields private to the module
///   `incarnation`, visible only to its submodule `file`, which itself performs write/sync/rename/sync_dir).
///   No public API takes a caller-supplied incarnation in an ordinary build (G3-b2, D1173).
#[derive(Debug)]
pub struct IncarnationGrant {
    shard: u16,
    inc: u32,
    durable: bool,
    /// Storage authority and `Shard` object observed by `file::establish` (0: Memory or test grant, not bound).
    authority: u64,
    instance: u64,
}

impl IncarnationGrant {
    pub(crate) fn authority(&self) -> u64 {
        self.authority
    }
    pub(crate) fn instance(&self) -> u64 {
        self.instance
    }

    pub fn shard(&self) -> u16 {
        self.shard
    }
    pub fn incarnation(&self) -> u32 {
        self.inc
    }
    pub fn is_durable(&self) -> bool {
        self.durable
    }

    /// Memory (AD-5): single draw; also returns the reservation counter base. A system error is returned.
    pub fn memory(shard: u16) -> std::io::Result<(Self, u64)> {
        let (inc, base) = memory_epoch()?;
        Ok((
            Self {
                shard,
                inc,
                durable: false,
                authority: 0,
                instance: 0,
            },
            base,
        ))
    }

    /// Test support only (feature `test-support`, absent from ordinary builds).
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(shard: u16, inc: u32) -> Self {
        Self {
            shard,
            inc,
            durable: false,
            authority: 0,
            instance: 0,
        }
    }

    /// Test support only: "durable" authority without proof (absent from ordinary builds).
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test_durable(shard: u16, inc: u32) -> Result<Self, GrantError> {
        if inc == 0 {
            return Err(GrantError::Zero);
        }
        Ok(Self {
            shard,
            inc,
            durable: true,
            authority: 0,
            instance: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grant_binding_and_zero() {
        assert_eq!(
            IncarnationGrant::for_test_durable(3, 0).unwrap_err(),
            GrantError::Zero
        );
        let g = IncarnationGrant::for_test_durable(3, 7).unwrap();
        assert_eq!((g.shard(), g.incarnation(), g.is_durable()), (3, 7, true));
    }

    #[test]
    fn fence_rules() {
        assert_eq!(next_fence(0, 1), Ok(1 << 32));
        assert_eq!(next_fence(1 << 32, 1), Ok((1 << 32) + 1));
        assert_eq!(next_fence(5, 1), Ok(1 << 32), "token historique dominé");
        assert_eq!(
            next_fence((1 << 32) + 0xFFFF_FFFE, 1),
            Ok((1 << 32) + 0xFFFF_FFFF),
            "dernier token de l'incarnation utilisable"
        );
        assert_eq!(
            next_fence((1 << 32) + 0xFFFF_FFFF, 1),
            Err(FenceError::EpochExhausted),
            "pas de passage à l'incarnation suivante"
        );
        assert_eq!(
            next_fence(2 << 32, 1),
            Err(FenceError::EpochExhausted),
            "token d'une incarnation supérieure"
        );
        assert_eq!(
            next_fence(u64::MAX, u32::MAX),
            Err(FenceError::EpochExhausted)
        );
        assert_eq!(
            next_fence(((u32::MAX as u64) << 32) + 0xFFFF_FFFE, u32::MAX),
            Ok(u64::MAX)
        );
        assert_eq!(
            next_fence(7, 0),
            Ok(8),
            "incarnation 0 : comportement historique"
        );
        assert_eq!(next_fence(0xFFFF_FFFF, 0), Err(FenceError::EpochExhausted));
    }

    #[test]
    fn epoch_bounds() {
        for (a, b) in [
            (0, 0),
            (u64::MAX, u64::MAX),
            (u32::MAX as u64 - 1, (1 << 47) - 2),
            (u32::MAX as u64, (1 << 47) - 1),
        ] {
            let (inc, base) = epoch_from_random(a, b);
            assert!(inc >= 1);
            assert!((1..(1 << 47)).contains(&base));
        }
    }
}
