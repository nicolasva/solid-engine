//! Incarnation floor of an activated directory: every complete start gives the same incarnation to all the shards, whatever the number of
//! starts that ended half-way before it.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::incarnation::file::{self, bind_recovery, establish_above, Floor};
use solid_engine_core::incarnation::DirAuthority;
use solid_engine_core::shard::Shard;
use std::path::PathBuf;
use std::sync::Arc;

const SHARDS: usize = 3;

struct Root(PathBuf);

impl Root {
    /// One `INCARNATION` file per shard, with these values.
    fn new(tag: &str, incarnations: [u32; SHARDS]) -> Self {
        let root = std::env::temp_dir().join(format!("se-floor-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for (i, inc) in incarnations.into_iter().enumerate() {
            let dir = root.join(format!("shard-{i}"));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join(file::FILE), file::encode(i as u16, inc)).unwrap();
        }
        Self(root)
    }

    fn shard(&self, i: usize) -> PathBuf {
        self.0.join(format!("shard-{i}"))
    }

    fn files(&self) -> Vec<u32> {
        (0..SHARDS)
            .map(|i| {
                let data = std::fs::read(self.shard(i).join(file::FILE)).unwrap();
                file::decode(i as u16, &data).unwrap()
            })
            .collect()
    }

    /// Start of the first `n` shards, then the process ends.
    fn start(&self, n: usize, with_floor: bool) -> Vec<u32> {
        let auth = DirAuthority::acquire(&self.0).unwrap();
        let floor = Floor::read(&auth, SHARDS).unwrap();
        (0..n)
            .map(|i| {
                let mut shard = Shard::new(i as u16, durable());
                bind_recovery(&auth, &self.shard(i), &mut shard).unwrap();
                let floor = with_floor.then_some(&floor);
                let (grant, _) = establish_above(&auth, floor, &self.shard(i), &shard).unwrap();
                shard.establish_incarnation(grant).unwrap();
                shard.incarnation()
            })
            .collect()
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn durable() -> Arc<Config> {
    let mut c = Config::default();
    c.storage.durability = Durability::Strict;
    Arc::new(c)
}

#[test]
fn every_shard_starts_above_all_the_others() {
    let root = Root::new("above", [5, 9, 7]);
    assert_eq!(root.start(SHARDS, true), [10; SHARDS]);
    assert_eq!(root.files(), [10; SHARDS]);
    assert_eq!(root.start(SHARDS, true), [11; SHARDS]);
}

#[test]
fn starts_that_ended_half_way_do_not_separate_the_shards() {
    let root = Root::new("half", [1; SHARDS]);
    let mut highest = 1;
    for killed_after in [1, 2, 0, 2, 2, 1, 1, 0, 2] {
        let partial = root.start(killed_after, true);
        assert_eq!(partial, vec![highest + 1; killed_after]);
        highest += (killed_after > 0) as u32;
        assert_eq!(root.start(SHARDS, true), [highest + 1; SHARDS]);
        highest += 1;
    }
    // Control: without the floor, the first start that ends half-way separates them for ever.
    let root = Root::new("control", [1; SHARDS]);
    root.start(1, false);
    assert_eq!(root.start(SHARDS, false), [3, 2, 2]);
}

#[test]
fn a_floor_needs_every_file_and_the_lock_of_its_directory() {
    let root = Root::new("refused", [2; SHARDS]);
    let auth = DirAuthority::acquire(&root.0).unwrap();
    let path = root.shard(1).join(file::FILE);
    let damaged: [&[u8]; 3] = [b"", &file::encode(1, 2)[..23], &file::encode(2, 2)];
    for content in damaged {
        std::fs::write(&path, content).unwrap();
        let e = Floor::read(&auth, SHARDS).unwrap_err();
        assert!(format!("{e:?}").contains("shard-1"), "{e:?}");
        assert_eq!(std::fs::read(&path).unwrap(), content);
    }
    std::fs::remove_file(&path).unwrap();
    assert!(Floor::read(&auth, SHARDS).is_err());
    assert!(!path.exists());

    let other = Root::new("other", [90; SHARDS]);
    let foreign = Floor::read(&DirAuthority::acquire(&other.0).unwrap(), SHARDS).unwrap();
    let mut shard = Shard::new(0, durable());
    bind_recovery(&auth, &root.shard(0), &mut shard).unwrap();
    let e = establish_above(&auth, Some(&foreign), &root.shard(0), &shard).unwrap_err();
    assert!(format!("{e:?}").contains("another lock"), "{e:?}");
    let own = std::fs::read(root.shard(0).join(file::FILE)).unwrap();
    assert_eq!(file::decode(0, &own), Ok(2));
}

#[test]
fn the_highest_incarnation_is_never_exceeded() {
    let root = Root::new("max", [4, u32::MAX, 4]);
    let auth = DirAuthority::acquire(&root.0).unwrap();
    let floor = Floor::read(&auth, SHARDS).unwrap();
    let mut shard = Shard::new(0, durable());
    bind_recovery(&auth, &root.shard(0), &mut shard).unwrap();
    assert!(establish_above(&auth, Some(&floor), &root.shard(0), &shard).is_err());
    assert_eq!(root.files(), [4, u32::MAX, 4]);
}
