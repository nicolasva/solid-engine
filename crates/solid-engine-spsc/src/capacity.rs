//! Plafonds expérimentaux de capacité (D1159) : 256 slots/lane par défaut, 256 lanes max, 32 Mio max pour les structures SPSC.
//! Calcul en `checked_mul` / `checked_add` ; refus avant ouverture des admissions. Plafonds provisoires et révisables.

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

/// Taille cumulée (en-têtes + slots) de `reactors × shards` lanes de `T`. Hors payloads et allocations indirectes.
pub fn plan<T>(reactors: usize, shards: usize, slots_per_lane: usize) -> Result<usize, CapacityError> {
    if !matches!(slots_per_lane, 256 | 512 | 1024) {
        return Err(CapacityError::SlotsNotAllowed(slots_per_lane));
    }
    let lanes = reactors.checked_mul(shards).ok_or(CapacityError::Overflow)?;
    if lanes > MAX_LANES {
        return Err(CapacityError::TooManyLanes { lanes, max: MAX_LANES });
    }
    let slot_bytes = slots_per_lane.checked_mul(std::mem::size_of::<T>()).ok_or(CapacityError::Overflow)?;
    let per_lane = slot_bytes.checked_add(crate::lane_header_bytes::<T>()).ok_or(CapacityError::Overflow)?;
    let bytes = per_lane.checked_mul(lanes).ok_or(CapacityError::Overflow)?;
    if bytes > MAX_BYTES {
        return Err(CapacityError::TooManyBytes { bytes, max: MAX_BYTES });
    }
    Ok(bytes)
}
