//! C2.1 / ENGINE_GEN: durable engine-level marker (`data_dir/ENGINE_GEN`) attesting that the directory has already been
//! used by an AD-5 engine (`shard-N/INCARNATION` files).
//!
//! Format v1, 24 bytes, little-endian:
//! `magic "SEGEN001"(8) | version u32 = 1 (4) | reserved u32 = 0 (4) | shards u32 (4) | crc32 of the first 20 bytes (4)`.
//! Publication: `ENGINE_GEN.tmp` written, `sync_all`, `rename`, `sync_dir`. Only an `Ok` return from `publish` proves
//! durability; the mere presence of the file is never proof. Published LAST (after the INCARNATION of all shards is
//! established) and before any admission. A corrupted file is never reinitialized.

use super::{incarnation, sync_dir, StorageError};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

pub const FILE: &str = "ENGINE_GEN";
pub const TMP: &str = "ENGINE_GEN.tmp";
const MAGIC: &[u8; 8] = b"SEGEN001";
const VERSION: u32 = 1;
pub const LEN: usize = 24;

pub fn encode(shards: u32) -> [u8; LEN] {
    let mut b = [0u8; LEN];
    b[..8].copy_from_slice(MAGIC);
    b[8..12].copy_from_slice(&VERSION.to_le_bytes());
    b[16..20].copy_from_slice(&shards.to_le_bytes());
    let crc = crc32fast::hash(&b[..20]);
    b[20..].copy_from_slice(&crc.to_le_bytes());
    b
}

pub fn decode(shards: u32, data: &[u8]) -> Result<(), String> {
    if data.len() != LEN {
        return Err(format!("taille {} (attendu {LEN})", data.len()));
    }
    if &data[..8] != MAGIC {
        return Err("magic invalide".into());
    }
    if u32::from_le_bytes(data[20..].try_into().unwrap()) != crc32fast::hash(&data[..20]) {
        return Err("CRC invalide".into());
    }
    let version = u32::from_le_bytes(data[8..12].try_into().unwrap());
    if version != VERSION {
        return Err(format!("version inconnue {version}"));
    }
    if data[12..16] != [0; 4] {
        return Err("champ réservé non nul".into());
    }
    let n = u32::from_le_bytes(data[16..20].try_into().unwrap());
    if n != shards {
        return Err(format!("{n} shard(s) attesté(s), {shards} configuré(s)"));
    }
    Ok(())
}

/// Fault hooks (tests only): `SOLID_ENGINE_TEST_GEN_FAULT=<write|sync_file|rename|sync_dir|after_sync_dir>:<err|crash>`.
#[cfg(feature = "snapshot-fault-injection")]
fn fault(point: &str) -> io::Result<()> {
    if let Ok(v) = std::env::var("SOLID_ENGINE_TEST_GEN_FAULT") {
        if let Some((p, a)) = v.split_once(':') {
            if p == point {
                if a == "crash" {
                    eprintln!("GENFAULT crash {point}");
                    std::process::exit(137);
                }
                return Err(io::Error::other(format!(
                    "injected ENGINE_GEN fault at {point}"
                )));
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

fn refuse<T>(m: String) -> Result<T, StorageError> {
    Err(StorageError::Corrupt(m))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Inc {
    Absent,
    Valid,
}

/// Read-only pre-check (admissions closed, `LOCK` held). Returns `true` if ENGINE_GEN must be published
/// once all shards are established. No write, no deletion.
pub fn precheck(dir: &Path, shards: usize) -> Result<bool, StorageError> {
    let gen = match fs::read(dir.join(FILE)) {
        Ok(data) => match decode(shards as u32, &data) {
            Ok(()) => true,
            Err(e) => {
                return refuse(format!(
                    "{FILE} corrompu ou incohérent ({e}) : fichier conservé, ouverture refusée"
                ))
            }
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
    };
    let mut states = Vec::with_capacity(shards);
    for i in 0..shards {
        let sdir = dir.join(format!("shard-{i}"));
        states.push(match fs::read(sdir.join(incarnation::FILE)) {
            Ok(data) => match incarnation::decode(i as u16, &data) {
                Ok(_) => Inc::Valid,
                Err(e) => return refuse(format!("{} du shard {i} corrompu ou ambigu ({e}) : fichier conservé, ouverture refusée", incarnation::FILE)),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => Inc::Absent,
            Err(e) => return Err(e.into()),
        });
    }
    let present = states.iter().filter(|s| **s == Inc::Valid).count();
    let migrate = std::env::var(incarnation::MIGRATE_ENV).is_ok_and(|v| v == "1");
    if gen {
        if let Some(i) = states.iter().position(|s| *s == Inc::Absent) {
            return refuse(format!(
                "{FILE} présent mais {} du shard {i} absent : disparition d'un fichier établi, ouverture refusée (même avec {}=1)",
                incarnation::FILE,
                incarnation::MIGRATE_ENV
            ));
        }
        return Ok(false);
    }
    if present == 0 {
        return Ok(true);
    }
    // ENGINE_GEN absent, at least one valid INCARNATION: interrupted publication or interrupted migration.
    if !migrate {
        return refuse(format!(
            "{FILE} absent, {present}/{shards} {} présent(s) : initialisation ou migration interrompue ; reprise manuelle requise ({}=1), ouverture refusée",
            incarnation::FILE,
            incarnation::MIGRATE_ENV
        ));
    }
    eprintln!(
        "reprise manuelle attestée ({}=1) : {present}/{shards} {} valide(s) conservé(s), jamais réinitialisé(s)",
        incarnation::MIGRATE_ENV,
        incarnation::FILE
    );
    Ok(true)
}

/// Durably publishes ENGINE_GEN. To be called after all INCARNATION files are established and before any admission.
pub fn publish(dir: &Path, shards: usize) -> Result<(), StorageError> {
    let (path, tmp) = (dir.join(FILE), dir.join(TMP));
    let bytes = encode(shards as u32);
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_rejections() {
        let b = encode(4);
        assert!(decode(4, &b).is_ok());
        assert!(decode(2, &b).is_err());
        assert!(decode(4, &b[..23]).is_err());
        let mut x = b;
        x[17] ^= 1;
        assert!(decode(4, &x).unwrap_err().contains("CRC"));
    }
}
