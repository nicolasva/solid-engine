//! Shared by the full-disk tests that fill the disk of some shards only (Linux, as root).
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// Removes `root` and the mounts of its shard directories.
pub fn remove(root: &Path) {
    for shard in std::fs::read_dir(root.join("data")).into_iter().flatten() {
        // Most of them are ordinary directories: `umount` then fails.
        let _ = Command::new("umount")
            .arg(shard.unwrap().path())
            .stderr(Stdio::null())
            .status();
    }
    let _ = std::fs::remove_dir_all(root);
}

/// Creates `root/data` from scratch. The directory of each listed shard is on its own small file system, mounted there: the engine
/// refuses a symbolic link, which would lead outside the locked root.
pub fn create(root: &Path, small: &[(usize, PathBuf)]) {
    remove(root);
    for (k, fs) in small {
        let (src, dst) = (
            fs.join(format!("shard-{k}")),
            root.join(format!("data/shard-{k}")),
        );
        let _ = std::fs::remove_dir_all(&src);
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        let status = Command::new("mount")
            .arg("--bind")
            .args([&src, &dst])
            .status()
            .unwrap();
        assert!(status.success(), "montage de {dst:?} refusé");
    }
}
