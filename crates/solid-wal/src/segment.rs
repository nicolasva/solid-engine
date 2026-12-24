//! Segment files `wal-<first_seq>.log`: names, listing, crash-safe creation (AN-C-WAL-02) and physical identity.

use crate::fault::{rot_boundary, trace_op};
use crate::sync::{sync_dir, sync_dir_stamped, DirSyncClock};
use crate::trace;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Segment header.
pub const MAGIC: &[u8; 8] = b"SEWAL\0\0\x01";

/// Name of the segment whose first record has sequence `first_seq`.
pub fn name(first_seq: u64) -> String {
    format!("wal-{first_seq:020}.log")
}

/// Segment initialization temporary file (AN-C-WAL-02): reserved to the [`create`] protocol, outside the
/// `wal-*.log` space (`.init` suffix) and outside the snapshots' `*.tmp` purge.
pub fn init_name(first_seq: u64) -> String {
    format!("wal-{first_seq:020}.log.init")
}

/// Files of `dir` named `<prefix><number><suffix>`, sorted by number.
pub fn list_numbered(dir: &Path, prefix: &str, suffix: &str) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(num) = name
            .strip_prefix(prefix)
            .and_then(|n| n.strip_suffix(suffix))
        {
            if let Ok(n) = num.parse::<u64>() {
                out.push((n, entry.path()));
            }
        }
    }
    out.sort();
    Ok(out)
}

/// Segments of `dir`, sorted by first sequence.
pub fn list(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    list_numbered(dir, "wal-", ".log")
}

/// AN-C-WAL-02: the final name is published only once the header is complete and synchronized.
/// Sequence: exclusive creation of the temporary file, header, `sync_all`, `hard_link` to the final name (never
/// overwriting: `EEXIST`), removal of the temporary file, `sync_dir` (stamped by `clock` if given). No fallback to
/// `rename`. After an error, any file whose state is indeterminate is kept; only an `EEXIST` from `link` (no effect)
/// removes the temporary file created by this call. Returns the segment opened for appending.
pub fn create(dir: &Path, first_seq: u64, clock: Option<&DirSyncClock>) -> io::Result<File> {
    let mut lap = trace::Lap::start();
    let path = dir.join(name(first_seq));
    let tmp = dir.join(init_name(first_seq));
    rot_boundary(5)?;
    let mut f = match OpenOptions::new().create_new(true).write(true).open(&tmp) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            reclaim_init_temp(&tmp, &path)?;
            OpenOptions::new().create_new(true).write(true).open(&tmp)?
        }
        Err(e) => return Err(e),
    };
    trace_op("create_tmp");
    rot_boundary(6)?;
    f.write_all(MAGIC)?;
    trace_op("write_header");
    lap.lap(trace::SEG_CREATE);
    rot_boundary(7)?;
    f.sync_all()?;
    trace_op("sync_file");
    lap.lap(trace::SEG_SYNC);
    rot_boundary(11)?;
    if let Err(e) = fs::hard_link(&tmp, &path) {
        if e.kind() == io::ErrorKind::AlreadyExists && same_regular_file(&f, &tmp) {
            let _ = fs::remove_file(&tmp);
        }
        return Err(e);
    }
    trace_op("link");
    rot_boundary(12)?;
    fs::remove_file(&tmp)?;
    trace_op("unlink");
    rot_boundary(8)?;
    match clock {
        Some(c) => sync_dir_stamped(dir, c)?,
        None => sync_dir(dir)?,
    }
    trace_op("sync_dir");
    rot_boundary(13)?;
    lap.lap(trace::SEG_DIRSYNC);
    drop(f);
    let f = OpenOptions::new().append(true).open(path)?;
    lap.lap(trace::SEG_REOPEN);
    trace_op("ok");
    Ok(f)
}

/// True if `tmp` is, by device and inode, the file this call just created (and only that one).
fn same_regular_file(f: &File, tmp: &Path) -> bool {
    let (Ok(a), Ok(b)) = (f.metadata(), fs::symlink_metadata(tmp)) else {
        return false;
    };
    b.file_type().is_file()
        && ident_of(&a).is_some()
        && ident_of(&a) == ident_of(&b)
        && nlink_of(&b) == 1
}

/// True if both names designate the same regular file (device and inode); symbolic links are not followed.
pub(crate) fn same_file(a: &Path, b: &Path) -> bool {
    let (Ok(a), Ok(b)) = (fs::symlink_metadata(a), fs::symlink_metadata(b)) else {
        return false;
    };
    a.file_type().is_file() && ident_of(&a).is_some() && ident_of(&a) == ident_of(&b)
}

/// Physical identity (device, inode) of a file; `None` where the platform does not expose it.
#[cfg(unix)]
pub fn ident_of(m: &fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((m.dev(), m.ino()))
}
#[cfg(not(unix))]
pub fn ident_of(_: &fs::Metadata) -> Option<(u64, u64)> {
    None
}

/// Number of hard links of a file (1 where the platform does not expose it).
#[cfg(unix)]
pub fn nlink_of(m: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    m.nlink()
}
#[cfg(not(unix))]
pub fn nlink_of(_: &fs::Metadata) -> u64 {
    1
}

/// An initialization temporary file with the same `first_seq` may be removed only if ALL conditions are proven:
/// name reserved to the protocol (`.log.init`) and derived from the expected generation; regular file (no
/// symlink); no other hard link (no twin of a published segment); no definitive segment of the same name;
/// content = exact prefix of the header (the protocol writes only the header before publication: no business data
/// possible). The sole owner is guaranteed by the caller (data-directory lock and a single writer per shard).
/// Otherwise: keep it and refuse (`AlreadyExists`).
fn reclaim_init_temp(tmp: &Path, fin: &Path) -> io::Result<()> {
    let refuse = |why: &str| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("residual segment init file {} kept: {why}", tmp.display()),
        )
    };
    let md = fs::symlink_metadata(tmp)?;
    if !md.file_type().is_file() {
        return Err(refuse("not a regular file"));
    }
    if nlink_of(&md) != 1 {
        return Err(refuse(
            "other hard links exist (published twin or foreign alias)",
        ));
    }
    match fs::symlink_metadata(fin) {
        Ok(_) => return Err(refuse("a definitive segment of the same name exists")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if md.len() > MAGIC.len() as u64 {
        return Err(refuse("longer than the segment header"));
    }
    if !MAGIC.starts_with(&fs::read(tmp)?) {
        return Err(refuse(
            "content is not an exact prefix of the segment header",
        ));
    }
    fs::remove_file(tmp)
}
