//! C2.1 / AD-5 : fichier `shard-N/INCARNATION` (incarnation monotone durable d'un shard).
//!
//! Format v1, 24 octets, little-endian :
//! `magic "SEINC001"(8) | version u32 = 1 (4) | shard u16 (2) | réservé u16 = 0 (2) | incarnation u32 >= 1 (4) | crc32 des 20 premiers octets (4)`.
//! Publication : `INCARNATION.tmp` écrit, `sync_all`, `rename`, `sync_dir`. Seul un retour `Ok` de `establish` prouve
//! l'incarnation durable ; toute erreur ferme le shard. Aucun fichier corrompu ou ambigu n'est jamais réinitialisé ou supprimé.

use super::IncarnationGrant;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

pub const FILE: &str = "INCARNATION";
pub const TMP: &str = "INCARNATION.tmp";
const MAGIC: &[u8; 8] = b"SEINC001";
const VERSION: u32 = 1;
pub const LEN: usize = 24;

/// Échec d'établissement : le shard reste fermé, aucune autorité n'est émise.
#[derive(Debug)]
pub enum EstablishError {
    Io(io::Error),
    Corrupt(String),
}
impl From<io::Error> for EstablishError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Variable d'environnement d'attestation de migration : le répertoire du shard n'a jamais été exploité par un binaire
/// connaissant INCARNATION. Sans elle, un état non vide dépourvu de fichier est refusé.
pub const MIGRATE_ENV: &str = "SOLID_ENGINE_INCARNATION_MIGRATE";

pub fn encode(shard: u16, inc: u32) -> [u8; LEN] {
    let mut b = [0u8; LEN];
    b[..8].copy_from_slice(MAGIC);
    b[8..12].copy_from_slice(&VERSION.to_le_bytes());
    b[12..14].copy_from_slice(&shard.to_le_bytes());
    b[16..20].copy_from_slice(&inc.to_le_bytes());
    let crc = crc32fast::hash(&b[..20]);
    b[20..].copy_from_slice(&crc.to_le_bytes());
    b
}

pub fn decode(shard: u16, data: &[u8]) -> Result<u32, String> {
    if data.len() != LEN {
        return Err(format!("taille {} (attendu {LEN}) : fichier tronqué ou étendu", data.len()));
    }
    if &data[..8] != MAGIC {
        return Err("magic invalide".into());
    }
    let crc = u32::from_le_bytes(data[20..].try_into().unwrap());
    if crc != crc32fast::hash(&data[..20]) {
        return Err("CRC invalide".into());
    }
    let version = u32::from_le_bytes(data[8..12].try_into().unwrap());
    if version != VERSION {
        return Err(format!("version inconnue {version}"));
    }
    let sid = u16::from_le_bytes(data[12..14].try_into().unwrap());
    if sid != shard {
        return Err(format!("fichier du shard {sid} trouvé dans le shard {shard}"));
    }
    if data[14..16] != [0, 0] {
        return Err("champ réservé non nul".into());
    }
    let inc = u32::from_le_bytes(data[16..20].try_into().unwrap());
    if inc == 0 {
        return Err("incarnation 0 interdite (réservée aux tokens historiques)".into());
    }
    Ok(inc)
}

/// Ce que la récupération (lecture seule) a établi sur l'état du shard avant toute écriture.
pub struct Evidence {
    /// Un snapshot a été retenu ou au moins un enregistrement WAL a été rejoué.
    pub had_state: bool,
    /// Plus grande incarnation vue dans les tokens récupérés.
    pub max_fence_inc: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Origin {
    FirstInit,
    Reopen,
    Migration,
}

fn fail<T>(m: String) -> Result<T, EstablishError> {
    Err(EstablishError::Corrupt(m))
}

/// Hooks de panne (tests uniquement, feature `snapshot-fault-injection`) : `SOLID_ENGINE_TEST_INC_FAULT=<point>:<err|crash>`.
#[cfg(feature = "snapshot-fault-injection")]
fn fault(point: &str) -> io::Result<()> {
    if let Ok(v) = std::env::var("SOLID_ENGINE_TEST_INC_FAULT") {
        if let Some((p, a)) = v.split_once(':') {
            if p == point {
                if a == "crash" {
                    eprintln!("INCFAULT crash {point}");
                    std::process::exit(137);
                }
                if a == "sleep" {
                    // Fenêtre d'observation externe (oracle d'ordre) : ne modifie aucun état.
                    std::thread::sleep(std::time::Duration::from_millis(2500));
                    return Ok(());
                }
                return Err(io::Error::other(format!("injected incarnation fault at {point}")));
            }
        }
    }
    Ok(())
}
#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn fault(_: &str) -> io::Result<()> {
    Ok(())
}

/// Lit, valide, calcule et publie durablement l'incarnation suivante du shard. Retourne l'autorité `IncarnationGrant` et l'origine.
/// L'autorité n'est construite qu'ici, après `sync_dir` : son constructeur est privé au module `incarnation` (aucune API publique ne
/// permet de fabriquer une preuve durable).
/// À appeler après la lecture de l'état récupérable et AVANT toute écriture de récupération.
pub fn establish(dir: &Path, shard: u16, ev: &Evidence) -> Result<(IncarnationGrant, Origin), EstablishError> {
    let path = dir.join(FILE);
    let tmp = dir.join(TMP);
    let (prev, origin) = match fs::read(&path) {
        Ok(data) => match decode(shard, &data) {
            Ok(inc) => (inc, Origin::Reopen),
            Err(e) => return fail(format!("{FILE} du shard {shard} corrompu ou ambigu ({e}) : fichier conservé, shard fermé")),
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if ev.max_fence_inc >= 1 {
                return fail(format!(
                    "{FILE} du shard {shard} absent alors que l'état contient des tokens d'incarnation {} : disparition d'un fichier établi, shard fermé",
                    ev.max_fence_inc
                ));
            }
            if !ev.had_state {
                (0, Origin::FirstInit)
            } else if std::env::var(MIGRATE_ENV).is_ok_and(|v| v == "1") {
                eprintln!("shard {shard}: migration historique attestée ({MIGRATE_ENV}=1), incarnation établie au-dessus des tokens historiques");
                (0, Origin::Migration)
            } else {
                return fail(format!(
                    "{FILE} du shard {shard} absent sur un état non vide sans token d'incarnation : migration non attestée ({MIGRATE_ENV}=1 requis), shard fermé"
                ));
            }
        }
        Err(e) => return Err(e.into()),
    };
    if tmp.exists() {
        eprintln!("shard {shard}: {TMP} résiduel (publication interrompue, jamais une preuve) : remplacé");
    }
    if ev.max_fence_inc > prev && origin == Origin::Reopen {
        eprintln!("shard {shard}: tokens d'incarnation {} supérieurs au fichier ({prev}) : restauration ou anomalie, max retenu", ev.max_fence_inc);
    }
    let base = prev.max(ev.max_fence_inc);
    let Some(next) = base.checked_add(1) else {
        return fail(format!("shard {shard}: incarnation maximale atteinte ({base}) : renouvellement refusé, shard fermé"));
    };
    if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?; // l'entrée `shard-N` elle-même
    }
    let bytes = encode(shard, next);
    {
        let mut f = File::create(&tmp)?;
        fault("write")?;
        f.write_all(&bytes)?;
        fault("sync_file")?;
        f.sync_all()?;
    }
    fault("rename")?;
    fs::rename(&tmp, &path)?;
    fault("sync_dir")?;
    sync_dir(dir)?;
    fault("after_sync_dir")?;
    Ok((IncarnationGrant { shard, inc: next, durable: true }, origin))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_rejections() {
        let b = encode(3, 7);
        assert_eq!(decode(3, &b), Ok(7));
        assert!(decode(4, &b).is_err());
        assert!(decode(3, &b[..23]).is_err());
        let mut x = b;
        x[17] ^= 1;
        assert!(decode(3, &x).unwrap_err().contains("CRC"));
        let mut v = b;
        v[8] = 2;
        let crc = crc32fast::hash(&v[..20]);
        v[20..].copy_from_slice(&crc.to_le_bytes());
        assert!(decode(3, &v).unwrap_err().contains("version"));
        assert!(decode(3, &encode(3, 0)).is_err());
    }
}
