//! Activation of the partitions of a data directory: offline, explicit, and without any way back.
//!
//! It converts nothing and moves nothing. It writes `ROUTES`, then the line `requires=routes-1` of `META`: the second one activates the
//! directory. From then on this engine writes records and snapshots that the older ones cannot read, and they refuse the directory. The only
//! way back is a copy made before: `activate` demands it, compares it with the directory and forces it to the disk.
//!
//! The start of an engine never activates a directory, and never finishes an activation that a crash has interrupted: in between, the
//! directory is not activated and any engine still opens it.

use crate::recovery::inspect_shard;
use crate::testfault::fault;
use crate::{
    channels, engine_gen, meta, open_data_dir, routes, sync_dir, DataDirLock, ExactValidator,
};
use solid_engine_core::channel_ref::ChannelKind;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::partition::Partitions;
use solid_engine_core::shard::Unpartitioned;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// What a directory contains, read shard by shard as the next start will do.
#[derive(Debug)]
#[non_exhaustive]
pub struct Report {
    pub partitions: Partitions,
    /// True if the directory was already activated.
    pub activated: bool,
    /// Per shard: what has no known partition. No partition can leave a shard as long as something remains.
    pub shards: Vec<Unpartitioned>,
}

/// Checks that `dir` can be activated and that `copy`, if there is one, is a complete copy of it. Changes nothing.
pub fn check(dir: &Path, cfg: Arc<Config>, copy: Option<&Path>) -> Result<Report, String> {
    let (_lock, report) = inspect(dir, cfg)?;
    if let (Some(copy), false) = (copy, report.activated) {
        compare(dir, copy)?;
    }
    Ok(report)
}

/// Activates `dir`. `copy` is a complete copy of it, made while no engine was using it.
pub fn activate(dir: &Path, cfg: Arc<Config>, copy: &Path) -> Result<Report, String> {
    let shards = cfg.engine.shards;
    let (_lock, report) = inspect(dir, cfg)?;
    if !report.activated {
        compare(dir, copy)?;
        force_to_disk(copy)
            .map_err(|e| format!("{} cannot be forced to the disk: {e}", copy.display()))?;
        routes::publish(dir, report.partitions).map_err(|e| e.to_string())?;
        meta::install_routes_marker(dir, shards).map_err(|e| e.to_string())?;
    }
    Ok(report)
}

fn inspect(dir: &Path, cfg: Arc<Config>) -> Result<(DataDirLock, Report), String> {
    let shards = cfg.engine.shards;
    if cfg.storage.durability == Durability::Memory {
        return Err("durability = memory: there is no directory to activate".into());
    }
    if shards < 2 {
        return Err("one shard: its partitions could never move".into());
    }
    if !dir.join(meta::FILE).exists() {
        return Err(format!("{}: no engine has used it", dir.display()));
    }
    let lock = open_data_dir(dir, shards).map_err(|e| e.to_string())?;
    if engine_gen::precheck(dir, shards).map_err(|e| e.to_string())? {
        return Err(format!(
            "{}: no engine has completed a start in it; start the engine, stop it, then try again",
            dir.display()
        ));
    }
    let published = channels::published(dir, shards).map_err(|e| e.to_string())?;
    let validator: ExactValidator =
        Arc::new(move |c| matches!(c.kind(), ChannelKind::Exact(id) if id <= published));
    let routes = lock.routes();
    let now = solid_engine_core::now_ms();
    let inspect_one = |i: usize| {
        let (dir, validator) = (dir.join(format!("shard-{i}")), validator.clone());
        inspect_shard(
            routes.as_deref(),
            &dir,
            i as u16,
            cfg.clone(),
            now,
            validator,
        )
        .map(|shard| shard.unpartitioned(now))
        .map_err(|e| format!("shard {i}: {e}"))
    };
    let partitions = match &routes {
        Some(routes) => routes.partitions,
        None => {
            let partitions = Partitions::for_shards(shards)?;
            routes::check_unused(dir, partitions).map_err(|e| e.to_string())?;
            partitions
        }
    };
    let report = Report {
        partitions,
        activated: routes.is_some(),
        shards: (0..shards).map(inspect_one).collect::<Result<_, _>>()?,
    };
    Ok((lock, report))
}

/// Succeeds only if both directories hold the same files with the same content, `LOCK` excepted, and what an interrupted activation leaves:
/// the same copy serves again for the next attempt. A file shared by both, by a link or because they are the same directory, is not a copy:
/// the engine would change it too.
fn compare(dir: &Path, copy: &Path) -> Result<(), String> {
    let refused = |path: &Path, why: &str| {
        Err(format!(
            "{} is not a copy of {}: {}: {why}",
            copy.display(),
            dir.display(),
            path.display()
        ))
    };
    let error = |e: io::Error| format!("comparison with the copy {}: {e}", copy.display());
    let (mut files, mut copied) = (list(dir).map_err(error)?, list(copy).map_err(error)?);
    for name in [routes::FILE, routes::TMP, meta::TMP] {
        files.remove(Path::new(name));
        copied.remove(Path::new(name));
    }
    for (path, original) in files {
        let Some(found) = copied.remove(&path) else {
            return refused(&path, "missing");
        };
        if (original.dev(), original.ino()) == (found.dev(), found.ino()) {
            return refused(&path, "same file, not a copy");
        }
        if original.len() != found.len()
            || !same_bytes(&dir.join(&path), &copy.join(&path)).map_err(error)?
        {
            return refused(&path, "different content");
        }
    }
    match copied.keys().next() {
        Some(path) => refused(path, "only in the copy"),
        None => Ok(()),
    }
}

/// A power cut must not leave an activated directory without its way back: the files of the copy, their names and its own name are on the disk
/// before the directory changes.
fn force_to_disk(copy: &Path) -> io::Result<()> {
    let files = list(copy)?;
    for file in files.keys() {
        fault("copy_sync")?;
        File::open(copy.join(file))?.sync_data()?;
    }
    let directories: BTreeSet<_> = files.keys().flat_map(|f| f.ancestors().skip(1)).collect();
    for directory in directories {
        fault("copy_dirsync")?;
        sync_dir(&copy.join(directory))?;
    }
    fs::canonicalize(copy)?.parent().map_or(Ok(()), sync_dir)
}

/// Files under `root`, by relative path. The lock file is left out, and what is neither a file nor a directory (a socket).
fn list(root: &Path) -> io::Result<BTreeMap<PathBuf, fs::Metadata>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![PathBuf::new()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(root.join(&dir))? {
            let path = dir.join(entry?.file_name());
            let meta = fs::metadata(root.join(&path))?;
            if meta.is_dir() {
                pending.push(path);
            } else if meta.is_file() && path != Path::new("LOCK") {
                files.insert(path, meta);
            }
        }
    }
    Ok(files)
}

fn same_bytes(a: &Path, b: &Path) -> io::Result<bool> {
    let open = |path| File::open(path).map(|f| BufReader::with_capacity(1 << 20, f));
    let (mut a, mut b) = (open(a)?, open(b)?);
    loop {
        let (x, y) = (a.fill_buf()?, b.fill_buf()?);
        let n = x.len().min(y.len());
        if n == 0 {
            return Ok(x.is_empty() && y.is_empty());
        }
        if x[..n] != y[..n] {
            return Ok(false);
        }
        a.consume(n);
        b.consume(n);
    }
}

#[cfg(test)]
mod tests;
