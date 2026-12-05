//! C2.1 / AD-5 : fichier `shard-N/INCARNATION` (incarnation monotone durable d'un shard).
//!
//! Format v1, 24 octets, little-endian :
//! `magic "SEINC001"(8) | version u32 = 1 (4) | shard u16 (2) | réservé u16 = 0 (2) | incarnation u32 >= 1 (4) | crc32 des 20 premiers octets (4)`.
//! Publication : `INCARNATION.tmp` écrit, `sync_all`, `rename`, `sync_dir`. Seul un retour `Ok` de `establish` prouve
//! l'incarnation durable ; toute erreur ferme le shard. Aucun fichier corrompu ou ambigu n'est jamais réinitialisé ou supprimé.

use super::{DirAuthority, IncarnationGrant};
use crate::shard::Shard;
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

/// Preuves de récupération, calculées ici (jamais fournies par l'appelant) : `max_fence_inc` depuis l'état réel du shard,
/// `had_state` depuis le contenu du répertoire (snapshot ou segment WAL au-delà de l'en-tête). Un appelant ne peut donc pas les minorer.
struct Evidence {
    had_state: bool,
    max_fence_inc: u32,
}

const WAL_HEADER_LEN: u64 = 8;

fn dir_has_state(dir: &Path) -> io::Result<bool> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("snap-") && name.ends_with(".snap") {
            return Ok(true);
        }
        if name.starts_with("wal-") && name.ends_with(".log") && entry.metadata()?.len() > WAL_HEADER_LEN {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Origin {
    FirstInit,
    Reopen,
    /// Plus produite depuis G3 (D1345) : la migration attestée d'un état historique sans INCARNATION est refusée.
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

/// Répertoire canonique d'un shard : la racine verrouillée elle-même ou l'un de ses enfants directs. La comparaison porte sur des
/// chemins canoniques (liens symboliques, `..` et chemins relatifs résolus) et non sur du texte ; un remplacement externe du
/// répertoire pendant l'opération reste hors du modèle de menace.
fn checked_dir(auth: &DirAuthority, dir: &Path, shard: u16) -> Result<std::path::PathBuf, EstablishError> {
    let canon = dir.canonicalize()?;
    if canon != auth.root() && canon.parent() != Some(auth.root()) {
        return fail(format!("shard {shard}: répertoire {} hors de la racine verrouillée {} (ni la racine ni un enfant direct)", canon.display(), auth.root().display()));
    }
    Ok(canon)
}

/// Lie `shard` au contexte de récupération (autorité et répertoire canonique), une seule fois, AVANT le rejeu : `establish`
/// refuse un shard non lié, ou lié à un autre répertoire ou à une autre autorité. Liaison explicite : un intégrateur peut lier un
/// `Shard` qu'il a fabriqué lui-même ; ce qui est exclu, c'est la confusion accidentelle entre contextes et la présentation d'un grant
/// émis pour un autre objet `Shard`.
pub fn bind_recovery(auth: &DirAuthority, dir: &Path, shard: &mut Shard) -> Result<(), EstablishError> {
    let canon = checked_dir(auth, dir, shard.id())?;
    shard.bind_recovery_context(auth.id(), canon)
}

/// Lit, valide, calcule et publie durablement l'incarnation suivante du shard. Retourne l'autorité `IncarnationGrant` et l'origine.
/// L'autorité n'est construite qu'ici, après `sync_dir` : son constructeur est privé au module `incarnation` (aucune API publique ne
/// permet de fabriquer une preuve durable).
/// À appeler après la lecture de l'état récupérable et AVANT toute écriture de récupération.
///
/// G3-b2-R1 : `auth` prouve l'exclusivité du stockage ; `dir` doit se trouver sous sa racine verrouillée ; les preuves sont
/// observées ici (état du shard et contenu du répertoire), jamais fournies par l'appelant.
pub fn establish(auth: &DirAuthority, dir: &Path, shard_state: &Shard) -> Result<(IncarnationGrant, Origin), EstablishError> {
    let shard = shard_state.id();
    let canon = checked_dir(auth, dir, shard)?;
    match shard_state.recovery_context() {
        Some((a, p)) if a == auth.id() && p == canon.as_path() => {}
        _ => return fail(format!("shard {shard}: non lié à la récupération de {} sous cette autorité (bind_recovery requis avant le rejeu)", canon.display())),
    }
    let ev = Evidence { had_state: dir_has_state(&canon)?, max_fence_inc: shard_state.max_fence_incarnation() };
    let ev = &ev;
    let path = canon.join(FILE);
    let tmp = canon.join(TMP);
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
            } else {
                // G3 (D1345/D1346) : un état historique sans INCARNATION n'a pas de preuve exploitable de la plus grande incarnation
                // déjà utilisée (jetons purgés, compactés ou absents du Shard présenté). L'attestation opérateur ne la remplace pas :
                // refus AVANT toute écriture. `MIGRATE_ENV` n'a aucun effet sur INCARNATION.
                return fail(format!(
                    "{FILE} du shard {shard} absent sur un état non vide : provenance et continuité de l'incarnation non démontrables, shard fermé ({MIGRATE_ENV} n'autorise pas cette migration ; procédure hors ligne à définir)"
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
    if let Some(parent) = canon.parent().filter(|p| !p.as_os_str().is_empty()) {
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
    sync_dir(&canon)?;
    fault("after_sync_dir")?;
    Ok((IncarnationGrant { shard, inc: next, durable: true, authority: auth.id(), instance: shard_state.instance() }, origin))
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
