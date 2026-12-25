//! Shared by the full-disk tests: restart with the operator procedure.
//!
//! A full disk can leave an incomplete record at the end of the journal. The engine removes it when the file ends between two pages, which
//! proves that its write never ended. Otherwise it refuses to start and changes nothing: the operator removes the incomplete record, then
//! starts again (docs/DURABILITY.md).
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Journals and snapshots of one shard, with their content.
fn durable_files(shard: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    std::fs::read_dir(shard)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "log" || x == "snap"))
        .map(|p| (p.clone(), std::fs::read(p).unwrap()))
        .collect()
}

/// Operator procedure: cuts the last segment after its last valid record. Returns the number of bytes removed.
fn remove_incomplete_record(shard: &Path) -> usize {
    let segment = durable_files(shard)
        .into_iter()
        .rfind(|(p, _)| p.extension().is_some_and(|x| x == "log"));
    let (path, bytes) = segment.unwrap();
    let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
    let mut valid = 8.min(bytes.len());
    while bytes.len() - valid >= 36 {
        let total = 36 + u32_at(valid) as usize;
        if bytes.len() - valid < total
            || u32_at(valid + total - 4) != crc32fast::hash(&bytes[valid..valid + total - 4])
        {
            break;
        }
        valid += total;
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(valid as u64)
        .unwrap();
    bytes.len() - valid
}

/// Starts the engine on a directory left by a full disk. A start that is refused must be so for an incomplete record at the end of a
/// journal, and must not change a byte of that shard; the operator procedure is then applied. It is needed once per shard at most, and
/// any other refusal is a failure.
pub fn start_after_full_disk<T>(
    data: &Path,
    shards: usize,
    start: impl Fn() -> Result<T, String>,
) -> T {
    let dir = |k: usize| data.join(format!("shard-{k}"));
    for _ in 0..shards {
        let before: Vec<_> = (0..shards).map(|k| durable_files(&dir(k))).collect();
        let refusal = match start() {
            Ok(started) => return started,
            Err(refusal) => refusal,
        };
        assert!(refusal.contains("repair not proven safe"), "{refusal}");
        let failed: usize = refusal
            .split_once("shard ")
            .and_then(|(_, r)| r.split_once(':'))
            .and_then(|(k, _)| k.parse().ok())
            .unwrap();
        for (k, before) in before.iter().enumerate() {
            let after = durable_files(&dir(k));
            if k == failed {
                assert!(*before == after, "refus avec modification du shard {k}");
            }
            // The other shards may have started: a file grows or disappears behind a snapshot, it is never rewritten.
            assert!(
                before
                    .iter()
                    .all(|(p, b)| after.get(p).is_none_or(|a| a.starts_with(b))),
                "fichier réécrit dans le shard {k}"
            );
        }
        let removed = remove_incomplete_record(&dir(failed));
        assert!(removed > 0, "rien à retirer : {refusal}");
        println!("DISQUE PLEIN shard {failed} : démarrage refusé, {removed} octets incomplets retirés | {refusal}");
    }
    start().unwrap()
}
