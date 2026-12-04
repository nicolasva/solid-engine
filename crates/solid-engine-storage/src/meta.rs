//! C2.4-c1 / D63 : marqueur de compatibilité du format persistant dans `META`.
//!
//! `META` ne contient JAMAIS le mapping des channels (il appartient à `CHANNELS`). Il porte seulement la version minimale du format :
//!
//! - historique : `format=1\nshards=N\n` ;
//! - avec identités Exact : `format=1\nshards=N\nrequires=channels-exact-1\n`.
//!
//! Les moteurs antérieurs (7078db5, 2caa421) comparent `META` par **égalité stricte** avec la forme historique et refusent tout autre contenu
//! (`Corrupt`, « META mismatch ») avant toute lecture de segment ou de snapshot : le marqueur est donc effectivement fail-closed pour eux
//! (démontré par exécution du binaire 7078db5, voir le rapport de compatibilité). Un contenu `requires=` inconnu est refusé par ce moteur.
//! Le marqueur n'est installé qu'à la première création d'une identité Exact ; jamais retiré automatiquement.

use super::{sync_dir, StorageError};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

pub const FILE: &str = "META";
pub const TMP: &str = "META.tmp";
pub const REQUIRES_EXACT: &str = "channels-exact-1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaState {
    Legacy,
    ExactRequired,
}

pub fn legacy_content(shards: usize) -> String {
    format!("format={}\nshards={shards}\n", super::FORMAT_VERSION)
}

pub fn exact_content(shards: usize) -> String {
    format!("{}requires={REQUIRES_EXACT}\n", legacy_content(shards))
}

pub(crate) fn classify(found: &str, shards: usize) -> Option<MetaState> {
    if found == legacy_content(shards) {
        Some(MetaState::Legacy)
    } else if found == exact_content(shards) {
        Some(MetaState::ExactRequired)
    } else {
        None
    }
}

/// Lecture stricte : tout contenu inattendu est `Corrupt`.
pub fn read_state(dir: &Path, shards: usize) -> Result<MetaState, StorageError> {
    let found = fs::read_to_string(dir.join(FILE))?;
    classify(&found, shards).ok_or_else(|| {
        StorageError::Corrupt(format!(
            "META mismatch (found {:?}): neither the legacy form nor a known requires= marker",
            found.replace('\n', " ")
        ))
    })
}

/// Installe durablement le marqueur : `META.tmp` écrit, `sync_all`, `rename`, `sync_dir`. Ne retourne `Ok` qu'après la preuve de persistance
/// (y compris l'entrée de répertoire). Idempotent. L'appelant détient le verrou du répertoire et n'a encore écrit aucune donnée Exact.
pub fn install_exact_marker(dir: &Path, shards: usize) -> Result<(), StorageError> {
    if read_state(dir, shards)? == MetaState::ExactRequired {
        return Ok(());
    }
    let tmp = dir.join(TMP);
    {
        let mut f = File::create(&tmp)?;
        crate::testfault::fault("meta_write")?;
        f.write_all(exact_content(shards).as_bytes())?;
        crate::testfault::fault("meta_sync")?;
        f.sync_all()?;
    }
    crate::testfault::fault("meta_rename")?;
    fs::rename(&tmp, dir.join(FILE))?;
    crate::testfault::fault("meta_dirsync")?;
    sync_dir(dir).map_err(io_err)?;
    Ok(())
}

fn io_err(e: io::Error) -> StorageError {
    StorageError::Io(e)
}
