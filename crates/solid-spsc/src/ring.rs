//! The lane: slot ring, positions and seal, construction, physical destruction and capacity planning.

use std::mem::MaybeUninit;
use std::ptr;

use crate::cacheline::Padded;
use crate::sync::{Arc, AtomicU64, Cell, Ordering};
use crate::{Consumer, Producer};

pub(crate) const SEAL: u64 = 1;

pub(crate) struct Lane<T> {
    pub(crate) head: Padded<AtomicU64>,
    pub(crate) tail: Padded<AtomicU64>,
    pub(crate) slots: Box<[Cell<MaybeUninit<T>>]>,
    pub(crate) cap: u64,
    pub(crate) mask: u64, // M - 1
}

// SAFETY: slot access is arbitrated by head/tail (Release/Acquire); each slot has a single owner at any instant.
unsafe impl<T: Send> Send for Lane<T> {}
// SAFETY: same. A shared lane only moves values from one endpoint to the other: `T: Sync` is not needed.
unsafe impl<T: Send> Sync for Lane<T> {}

#[derive(Debug, PartialEq, Eq)]
pub enum ConfigError {
    CapacityNotPowerOfTwo,
    PosBits,
}

/// Production lane: 63 position bits.
pub fn channel<T>(cap: usize) -> Result<(Producer<T>, Consumer<T>), ConfigError> {
    channel_with(cap, 63)
}

/// Reduced `pos_bits`: exercises the wraparound boundaries (D1148). Requires `2^pos_bits >= 2*cap`.
pub fn channel_with<T>(
    cap: usize,
    pos_bits: u32,
) -> Result<(Producer<T>, Consumer<T>), ConfigError> {
    if cap == 0 || !cap.is_power_of_two() {
        return Err(ConfigError::CapacityNotPowerOfTwo);
    }
    if pos_bits == 0 || pos_bits > 63 || (1u128 << pos_bits) < 2 * cap as u128 {
        return Err(ConfigError::PosBits);
    }
    let slots: Vec<Cell<MaybeUninit<T>>> =
        (0..cap).map(|_| Cell::new(MaybeUninit::uninit())).collect();
    let lane = Arc::new(Lane {
        head: Padded(AtomicU64::new(0)),
        tail: Padded(AtomicU64::new(0)),
        slots: slots.into_boxed_slice(),
        cap: cap as u64,
        mask: ((1u128 << pos_bits) - 1) as u64,
    });
    Ok((Producer::new(lane.clone()), Consumer::new(lane)))
}

impl<T> Drop for Lane<T> {
    fn drop(&mut self) {
        let tail = self.tail.0.load(Ordering::Acquire) >> 1;
        let mut h = self.head.0.load(Ordering::Acquire);
        #[cfg(feature = "mut_double_drop")]
        {
            h = h.saturating_sub(1); // MUTANT: destroys the last already-consumed slot again
        }
        while h != tail {
            let idx = (h & (self.cap - 1)) as usize;
            // SAFETY: `&mut self`: no endpoint left; slots [head, tail) are published and unconsumed.
            let v = self.slots[idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
            drop(v);
            h = (h + 1) & self.mask;
        }
    }
}

// Experimental capacity ceilings (D1159): 256 slots/lane by default, 256 lanes max, 32 MiB max for the SPSC structures.
// Computed with `checked_mul` / `checked_add`; refusal before admissions open. Provisional, revisable ceilings.

pub const DEFAULT_SLOTS: usize = 256;
pub const MAX_LANES: usize = 256;
pub const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum CapacityError {
    SlotsNotAllowed(usize),
    Overflow,
    TooManyLanes { lanes: usize, max: usize },
    TooManyBytes { bytes: usize, max: usize },
}

/// Cumulative size (headers + slots) of `reactors × shards` lanes of `T`. Excludes payloads and indirect allocations.
pub fn plan<T>(
    reactors: usize,
    shards: usize,
    slots_per_lane: usize,
) -> Result<usize, CapacityError> {
    if !matches!(slots_per_lane, 256 | 512 | 1024) {
        return Err(CapacityError::SlotsNotAllowed(slots_per_lane));
    }
    let lanes = reactors
        .checked_mul(shards)
        .ok_or(CapacityError::Overflow)?;
    if lanes > MAX_LANES {
        return Err(CapacityError::TooManyLanes {
            lanes,
            max: MAX_LANES,
        });
    }
    let slot_bytes = slots_per_lane
        .checked_mul(std::mem::size_of::<T>())
        .ok_or(CapacityError::Overflow)?;
    let per_lane = slot_bytes
        .checked_add(std::mem::size_of::<Lane<T>>())
        .ok_or(CapacityError::Overflow)?;
    let bytes = per_lane.checked_mul(lanes).ok_or(CapacityError::Overflow)?;
    if bytes > MAX_BYTES {
        return Err(CapacityError::TooManyBytes {
            bytes,
            max: MAX_BYTES,
        });
    }
    Ok(bytes)
}
