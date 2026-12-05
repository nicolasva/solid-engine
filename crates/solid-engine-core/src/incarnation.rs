//! C2.1 : incarnation d'un shard (AD-5), arithmétique vérifiée du fencing token et amorçage Memory.
//!
//! `fencing_token = incarnation << 32 | compteur32`. Une incarnation vaut au moins 1 : 0 est réservé aux tokens
//! historiques (valeurs < 2^32). Aucune fonction ici ne fait d'E/S durable ; seul `memory_epoch` lit l'aléa du système.

use std::io::Read;

/// Borne haute du compteur de réservation (48 bits bas de `reservation_id`).
pub const RESERVATION_MASK: u64 = (1 << 48) - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceError {
    /// Le compteur 32 bits de l'incarnation courante est épuisé (ou le token précédent dépasse l'incarnation).
    EpochExhausted,
}

/// Règle d'allocation AD-5 : `next = max(previous + 1, inc << 32)`, refus si `next >> 32 != inc`. Aucun wrap.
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

/// Plus grande incarnation contenue dans un token.
#[inline]
pub fn token_incarnation(token: u64) -> u32 {
    (token >> 32) as u32
}

/// Identité de démarrage Memory : incarnation uniforme dans [1, 2^32 − 1] et base du compteur de réservation uniforme
/// dans [1, 2^47 − 1]. Un seul tirage système par shard et par démarrage (jamais par job). Une erreur de lecture est
/// retournée : l'appelant doit refuser d'ouvrir le shard.
pub fn memory_epoch() -> std::io::Result<(u32, u64)> {
    let mut b = [0u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut b)?;
    Ok(epoch_from_random(u64::from_le_bytes(b[..8].try_into().unwrap()), u64::from_le_bytes(b[8..].try_into().unwrap())))
}

/// Projection déterministe de deux mots aléatoires (testable) ; le biais du modulo est < 2^-31.
pub fn epoch_from_random(r_inc: u64, r_res: u64) -> (u32, u64) {
    let inc = (r_inc % (u32::MAX as u64)) as u32 + 1;
    let base = r_res % ((1u64 << 47) - 1) + 1;
    (inc, base)
}

/// Refus d'établissement d'incarnation (G3-a2, D1124/D1125).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrantError {
    Zero,
    ShardMismatch,
    AlreadyEstablished,
    AdmissionsOpen,
}

/// Droit unique d'établir l'incarnation d'un shard. Ni `Clone` ni `Copy` : consommé par `Shard::establish_incarnation`.
/// Lié à un shard et à une incarnation >= 1. Constructeurs :
/// - `memory` : dans ce crate seulement (tirage système, aucune persistance) ;
/// - `issue_after_durable_proof` : appelé par le seul crate de stockage, APRÈS la publication durable de la preuve.
///   Rust n'a pas de visibilité « crate ami » : ce constructeur est public mais caché ; les sites d'appel autorisés sont
///   verrouillés par le test `grant_issue_sites_are_whitelisted` (convention vérifiée, non preuve de type).
/// Compteur de témoin (WI-5) : nombre d'autorités durables émises dans ce processus. Absent des builds ordinaires.
#[cfg(any(test, feature = "test-support"))]
pub static DURABLE_GRANTS_ISSUED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[derive(Debug)]
pub struct IncarnationGrant {
    shard: u16,
    inc: u32,
    durable: bool,
}

impl IncarnationGrant {
    pub fn shard(&self) -> u16 {
        self.shard
    }
    pub fn incarnation(&self) -> u32 {
        self.inc
    }
    pub fn is_durable(&self) -> bool {
        self.durable
    }

    /// Memory (AD-5) : tirage unique ; renvoie aussi la base du compteur de réservation. Une erreur système est retournée.
    pub fn memory(shard: u16) -> std::io::Result<(Self, u64)> {
        let (inc, base) = memory_epoch()?;
        Ok((Self { shard, inc, durable: false }, base))
    }

    /// Autorité durable : à appeler uniquement après `establish` (preuve synchronisée). 0 est refusé.
    #[doc(hidden)]
    pub fn issue_after_durable_proof(shard: u16, inc: u32) -> Result<Self, GrantError> {
        if inc == 0 {
            return Err(GrantError::Zero);
        }
        #[cfg(any(test, feature = "test-support"))]
        DURABLE_GRANTS_ISSUED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Self { shard, inc, durable: true })
    }

    /// Support de test uniquement (feature `test-support`, absente des builds ordinaires).
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(shard: u16, inc: u32) -> Self {
        Self { shard, inc, durable: false }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grant_binding_and_zero() {
        assert_eq!(IncarnationGrant::issue_after_durable_proof(3, 0).unwrap_err(), GrantError::Zero);
        let g = IncarnationGrant::issue_after_durable_proof(3, 7).unwrap();
        assert_eq!((g.shard(), g.incarnation(), g.is_durable()), (3, 7, true));
    }

    #[test]
    fn fence_rules() {
        assert_eq!(next_fence(0, 1), Ok(1 << 32));
        assert_eq!(next_fence(1 << 32, 1), Ok((1 << 32) + 1));
        assert_eq!(next_fence(5, 1), Ok(1 << 32), "token historique dominé");
        assert_eq!(next_fence((1 << 32) + 0xFFFF_FFFE, 1), Ok((1 << 32) + 0xFFFF_FFFF), "dernier token de l'incarnation utilisable");
        assert_eq!(next_fence((1 << 32) + 0xFFFF_FFFF, 1), Err(FenceError::EpochExhausted), "pas de passage à l'incarnation suivante");
        assert_eq!(next_fence(2 << 32, 1), Err(FenceError::EpochExhausted), "token d'une incarnation supérieure");
        assert_eq!(next_fence(u64::MAX, u32::MAX), Err(FenceError::EpochExhausted));
        assert_eq!(next_fence(((u32::MAX as u64) << 32) + 0xFFFF_FFFE, u32::MAX), Ok(u64::MAX));
        assert_eq!(next_fence(7, 0), Ok(8), "incarnation 0 : comportement historique");
        assert_eq!(next_fence(0xFFFF_FFFF, 0), Err(FenceError::EpochExhausted));
    }

    #[test]
    fn epoch_bounds() {
        for (a, b) in [(0, 0), (u64::MAX, u64::MAX), (u32::MAX as u64 - 1, (1 << 47) - 2), (u32::MAX as u64, (1 << 47) - 1)] {
            let (inc, base) = epoch_from_random(a, b);
            assert!(inc >= 1);
            assert!((1..(1 << 47)).contains(&base));
        }
    }
}
