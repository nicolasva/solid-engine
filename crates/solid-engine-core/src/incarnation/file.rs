//! C2.1 / AD-5: `shard-N/INCARNATION` file (durable monotonic incarnation of a shard).
//!
//! Format v1, 24 bytes, little-endian:
//! `magic "SEINC001"(8) | version u32 = 1 (4) | shard u16 (2) | reserved u16 = 0 (2) | incarnation u32 >= 1 (4) | crc32 of the first 20 bytes (4)`.
//! Publication: `INCARNATION.tmp` written, `sync_all`, `rename`, `sync_dir`. Only an `Ok` return from `establish` proves
//! the incarnation is durable; any error closes the shard. No corrupted or ambiguous file is ever reset or deleted.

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

/// Establishment failure: the shard stays closed, no authority is issued.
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

/// Migration attestation environment variable: the shard directory has never been used by a binary
/// aware of INCARNATION. Without it, a non-empty state lacking the file is refused.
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
        return Err(format!(
            "taille {} (attendu {LEN}) : fichier tronqué ou étendu",
            data.len()
        ));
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
        return Err(format!(
            "fichier du shard {sid} trouvé dans le shard {shard}"
        ));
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

/// Recovery proofs, computed here (never supplied by the caller): `max_fence_inc` from the actual state of the shard,
/// `had_state` from the directory contents (snapshot or WAL segment beyond the header). A caller therefore cannot understate them.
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
        if name.starts_with("wal-")
            && name.ends_with(".log")
            && entry.metadata()?.len() > WAL_HEADER_LEN
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Origin {
    FirstInit,
    Reopen,
    /// No longer produced since G3 (D1345): attested migration of a historical state without INCARNATION is refused.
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
                    // External observation window (ordering oracle): modifies no state.
                    std::thread::sleep(std::time::Duration::from_millis(2500));
                    return Ok(());
                }
                return Err(io::Error::other(format!(
                    "injected incarnation fault at {point}"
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

/// Canonical directory of a shard: the locked root itself or one of its direct children. The comparison is on
/// canonical paths (symbolic links, `..` and relative paths resolved) and not on text; an external replacement of the
/// directory during the operation remains outside the threat model.
fn checked_dir(
    auth: &DirAuthority,
    dir: &Path,
    shard: u16,
) -> Result<std::path::PathBuf, EstablishError> {
    let canon = dir.canonicalize()?;
    if canon != auth.root() && canon.parent() != Some(auth.root()) {
        return fail(format!("shard {shard}: répertoire {} hors de la racine verrouillée {} (ni la racine ni un enfant direct)", canon.display(), auth.root().display()));
    }
    Ok(canon)
}

/// Binds `shard` to the recovery context (authority and canonical directory), exactly once, BEFORE replay: `establish`
/// refuses a shard that is unbound, or bound to another directory or another authority. Explicit binding: an integrator can bind a
/// `Shard` they built themselves; what is excluded is accidental confusion between contexts and presenting a grant
/// issued for another `Shard` object.
pub fn bind_recovery(
    auth: &DirAuthority,
    dir: &Path,
    shard: &mut Shard,
) -> Result<(), EstablishError> {
    let canon = checked_dir(auth, dir, shard.id())?;
    shard.bind_recovery_context(auth.id(), canon)
}

/// Highest incarnation of the shards of an activated directory, read under its lock before any of them starts. A shard that starts above it
/// gets the same incarnation as the others, even after starts that ended half-way: a token stays the highest one when its job changes shard.
/// Only `read` builds it.
#[derive(Clone, Copy, Debug)]
pub struct Floor {
    authority: u64,
    incarnation: u32,
}

impl Floor {
    /// Every shard of an activated directory has already started: a missing file is refused, like an unreadable one.
    pub fn read(auth: &DirAuthority, shards: usize) -> Result<Self, EstablishError> {
        let mut incarnation = 0;
        for shard in 0..shards {
            let path = auth.root().join(format!("shard-{shard}")).join(FILE);
            let read = fs::read(&path).map_err(|e| e.to_string());
            match read.and_then(|data| decode(shard as u16, &data)) {
                Ok(found) => incarnation = incarnation.max(found),
                Err(e) => return fail(format!("{}: {e}", path.display())),
            }
        }
        Ok(Self {
            authority: auth.id(),
            incarnation,
        })
    }

    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }
}

/// Reads, validates, computes and durably publishes the shard's next incarnation. Returns the `IncarnationGrant` authority and the origin.
/// The authority is only constructed here, after `sync_dir`: its constructor is private to the `incarnation` module (no public API
/// allows fabricating a durable proof).
/// To be called after reading the recoverable state and BEFORE any recovery write.
///
/// G3-b2-R1: `auth` proves exclusive access to the storage; `dir` must lie under its locked root; the proofs are
/// observed here (shard state and directory contents), never supplied by the caller.
pub fn establish(
    auth: &DirAuthority,
    dir: &Path,
    shard_state: &Shard,
) -> Result<(IncarnationGrant, Origin), EstablishError> {
    establish_above(auth, None, dir, shard_state)
}

/// Like `establish`, above the incarnations of all the shards when `floor` is given (activated directory).
pub fn establish_above(
    auth: &DirAuthority,
    floor: Option<&Floor>,
    dir: &Path,
    shard_state: &Shard,
) -> Result<(IncarnationGrant, Origin), EstablishError> {
    let shard = shard_state.id();
    let canon = checked_dir(auth, dir, shard)?;
    if floor.is_some_and(|f| f.authority != auth.id()) {
        return fail(format!(
            "shard {shard}: incarnation floor read under another lock"
        ));
    }
    match shard_state.recovery_context() {
        Some((a, p)) if a == auth.id() && p == canon.as_path() => {}
        _ => return fail(format!("shard {shard}: non lié à la récupération de {} sous cette autorité (bind_recovery requis avant le rejeu)", canon.display())),
    }
    let ev = Evidence {
        had_state: dir_has_state(&canon)?,
        max_fence_inc: shard_state.max_fence_incarnation(),
    };
    let ev = &ev;
    let path = canon.join(FILE);
    let tmp = canon.join(TMP);
    let (prev, origin) = match fs::read(&path) {
        Ok(data) => match decode(shard, &data) {
            Ok(inc) => (inc, Origin::Reopen),
            Err(e) => {
                let msg = format!("{FILE} du shard {shard} corrompu ou ambigu ({e}) : fichier conservé, shard fermé");
                return fail(msg);
            }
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
                // G3 (D1345/D1346): a historical state without INCARNATION has no usable proof of the largest incarnation
                // already used (tokens purged, compacted or absent from the presented Shard). The operator attestation does not replace it:
                // refusal BEFORE any write. `MIGRATE_ENV` has no effect on INCARNATION.
                return fail(format!(
                    "{FILE} du shard {shard} absent sur un état non vide : provenance et continuité de l'incarnation non démontrables, shard fermé ({MIGRATE_ENV} n'autorise pas cette migration ; procédure hors ligne à définir)"
                ));
            }
        }
        Err(e) => return Err(e.into()),
    };
    if tmp.exists() {
        eprintln!(
            "shard {shard}: {TMP} résiduel (publication interrompue, jamais une preuve) : remplacé"
        );
    }
    if ev.max_fence_inc > prev && origin == Origin::Reopen {
        eprintln!("shard {shard}: tokens d'incarnation {} supérieurs au fichier ({prev}) : restauration ou anomalie, max retenu", ev.max_fence_inc);
    }
    let floor = floor.map_or(0, Floor::incarnation);
    let base = prev.max(ev.max_fence_inc).max(floor);
    let Some(next) = base.checked_add(1) else {
        return fail(format!("shard {shard}: incarnation maximale atteinte ({base}) : renouvellement refusé, shard fermé"));
    };
    if let Some(parent) = canon.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?; // the `shard-N` entry itself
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
    Ok((
        IncarnationGrant {
            shard,
            inc: next,
            durable: true,
            authority: auth.id(),
            instance: shard_state.instance(),
        },
        origin,
    ))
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
