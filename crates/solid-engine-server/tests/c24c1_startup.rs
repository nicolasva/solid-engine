//! C2.4-c1: startup consistency with marked META and CHANNELS registry (validation before any admission).
use solid_engine_core::config::{Config, Durability};
use solid_engine_server::Server;
use solid_engine_storage::channels::{ChannelRegistry, DEFAULT_QUOTA};
use solid_engine_storage::lock_data_dir;
use std::path::{Path, PathBuf};

const SHARDS: usize = 2;

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "c24c1-start-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn cfg(dir: &Path) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = SHARDS;
    c.storage.durability = Durability::Balanced;
    c.storage.data_dir = Some(dir.to_str().unwrap().into());
    c
}

fn start(dir: &Path) -> Result<Server, String> {
    Server::start(cfg(dir)).map_err(|e| e.to_string())
}

/// Creates a marked directory with a registry containing "a"; the lock is released before handing back control.
fn exact_dir(tag: &str) -> Dir {
    let d = Dir::new(tag);
    {
        let lock = lock_data_dir(&d.0, SHARDS).unwrap();
        let reg = ChannelRegistry::open(&lock, &d.0, SHARDS, DEFAULT_QUOTA).unwrap();
        reg.resolve_or_create("a").unwrap();
    }
    d
}

#[test]
fn legacy_directory_starts_and_stays_legacy() {
    let d = Dir::new("legacy");
    drop(start(&d.0).expect("démarrage legacy"));
    assert_eq!(
        std::fs::read_to_string(d.0.join("META")).unwrap(),
        "format=1\nshards=2\n"
    );
    assert!(
        !d.0.join("CHANNELS").exists(),
        "un usage legacy n'écrit jamais CHANNELS"
    );
}

#[test]
fn marked_directory_with_valid_registry_starts() {
    let d = exact_dir("valid");
    drop(start(&d.0).expect("démarrage avec registre valide"));
}

#[test]
fn marked_meta_without_registry_is_refused() {
    let d = exact_dir("absent");
    std::fs::remove_file(d.0.join("CHANNELS")).unwrap();
    let e = start(&d.0).err().expect("refus").to_string();
    assert!(e.contains("CHANNELS") && e.contains("absent"), "{e}");
}

#[test]
fn marked_meta_without_registry_ignores_any_attestation_variable() {
    let d = exact_dir("attest");
    std::fs::remove_file(d.0.join("CHANNELS")).unwrap();
    std::env::set_var("SOLID_ENGINE_CHANNELS_ASSUME_EMPTY", "1");
    let r = start(&d.0);
    std::env::remove_var("SOLID_ENGINE_CHANNELS_ASSUME_EMPTY");
    assert!(
        r.is_err(),
        "aucune attestation ne doit débloquer le démarrage"
    );
}

#[test]
fn marked_meta_with_corrupt_registry_is_refused_and_evidence_kept() {
    let d = exact_dir("corrupt");
    let p = d.0.join("CHANNELS");
    let mut b = std::fs::read(&p).unwrap();
    let last = b.len() - 1;
    b[last] ^= 0xFF;
    std::fs::write(&p, &b).unwrap();
    assert!(start(&d.0).is_err());
    assert_eq!(
        std::fs::read(&p).unwrap(),
        b,
        "fichier corrompu laissé intact (preuve préservée)"
    );
}

#[test]
fn registry_without_marker_is_refused() {
    let d = exact_dir("nomarker");
    std::fs::write(d.0.join("META"), "format=1\nshards=2\n").unwrap();
    assert!(start(&d.0).is_err());
}
