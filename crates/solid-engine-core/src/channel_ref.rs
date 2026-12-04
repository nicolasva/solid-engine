//! C2.4-c1 / D60 : référence compacte de channel sur 32 bits.
//!
//! Encodage normatif (indépendant de la représentation mémoire Rust, via [`ChannelRef::to_wire`] / [`ChannelRef::from_wire`]) :
//! - bit 31 = 0 : **Legacy**, valeur historique `u16` (les bits 16..=30 sont nuls) ;
//! - bit 31 = 1 : **Exact**, identifiant attribué sur 31 bits (`1..=2^31-1`) ; la valeur Exact 0 est invalide.
//!
//! Les deux espaces sont disjoints : un Legacy `n` et un Exact `n` ne sont jamais égaux. Aucune construction publique non vérifiée.

use std::fmt;

/// Plus grand identifiant Exact attribuable (2^31 - 1).
pub const EXACT_MAX: u32 = 0x7FFF_FFFF;
const EXACT_BIT: u32 = 0x8000_0000;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChannelRef(u32);

/// Vue logique : Legacy(u16) ou Exact(u32 <= 2^31-1, non nul).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelKind {
    Legacy(u16),
    Exact(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelRefError {
    /// Exact 0 ou au-dessus de 2^31-1.
    ExactOutOfRange(u32),
    /// Valeur 32 bits dont le bit 31 est 0 mais dont les bits 16..=30 ne le sont pas.
    InvalidLegacyEncoding(u32),
}

impl fmt::Display for ChannelRefError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExactOutOfRange(v) => write!(f, "exact channel id {v} outside 1..={EXACT_MAX}"),
            Self::InvalidLegacyEncoding(v) => write!(f, "invalid legacy channel encoding {v:#010x}"),
        }
    }
}
impl std::error::Error for ChannelRefError {}

impl ChannelRef {
    pub const fn legacy(id: u16) -> Self {
        Self(id as u32)
    }

    pub const fn exact(id: u32) -> Result<Self, ChannelRefError> {
        if id == 0 || id > EXACT_MAX {
            return Err(ChannelRefError::ExactOutOfRange(id));
        }
        Ok(Self(id | EXACT_BIT))
    }

    pub const fn kind(self) -> ChannelKind {
        if self.0 & EXACT_BIT != 0 {
            ChannelKind::Exact(self.0 & EXACT_MAX)
        } else {
            ChannelKind::Legacy(self.0 as u16)
        }
    }

    pub const fn is_exact(self) -> bool {
        self.0 & EXACT_BIT != 0
    }

    /// `Some` uniquement pour une référence Legacy : jamais de troncature d'une référence Exact.
    pub const fn legacy_id(self) -> Option<u16> {
        match self.kind() {
            ChannelKind::Legacy(v) => Some(v),
            ChannelKind::Exact(_) => None,
        }
    }

    pub const fn to_wire(self) -> u32 {
        self.0
    }

    pub const fn from_wire(v: u32) -> Result<Self, ChannelRefError> {
        if v & EXACT_BIT != 0 {
            Self::exact(v & EXACT_MAX)
        } else if v > u16::MAX as u32 {
            Err(ChannelRefError::InvalidLegacyEncoding(v))
        } else {
            Ok(Self(v))
        }
    }
}

impl fmt::Debug for ChannelRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind() {
            ChannelKind::Legacy(v) => write!(f, "Legacy({v})"),
            ChannelKind::Exact(v) => write!(f, "Exact({v})"),
        }
    }
}

impl From<u16> for ChannelRef {
    fn from(v: u16) -> Self {
        Self::legacy(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spaces_are_disjoint_and_wire_is_stable() {
        let l = ChannelRef::legacy(222);
        let e = ChannelRef::exact(222).unwrap();
        assert_ne!(l, e);
        assert_eq!(l.to_wire(), 222);
        assert_eq!(e.to_wire(), 0x8000_00DE);
        assert_eq!(l.kind(), ChannelKind::Legacy(222));
        assert_eq!(e.kind(), ChannelKind::Exact(222));
        assert_eq!(e.legacy_id(), None);
        assert_eq!(l.legacy_id(), Some(222));
    }

    #[test]
    fn bounds() {
        assert!(ChannelRef::exact(0).is_err());
        assert!(ChannelRef::exact(EXACT_MAX).is_ok());
        assert!(ChannelRef::exact(EXACT_MAX + 1).is_err());
        assert_eq!(ChannelRef::exact(EXACT_MAX).unwrap().to_wire(), 0xFFFF_FFFF);
        assert_eq!(ChannelRef::from_wire(0x8000_0000), Err(ChannelRefError::ExactOutOfRange(0)));
        assert_eq!(ChannelRef::from_wire(0x0001_0000), Err(ChannelRefError::InvalidLegacyEncoding(0x0001_0000)));
        assert_eq!(ChannelRef::from_wire(0x7FFF_FFFF), Err(ChannelRefError::InvalidLegacyEncoding(0x7FFF_FFFF)));
        assert_eq!(ChannelRef::from_wire(65535), Ok(ChannelRef::legacy(65535)));
        for v in [0u32, 1, 65535, 0x8000_0001, 0xFFFF_FFFF] {
            assert_eq!(ChannelRef::from_wire(v).unwrap().to_wire(), v);
        }
    }
}
