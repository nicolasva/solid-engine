//! Persistance d'un shard : WAL segmenté, snapshots atomiques et récupération après crash.
//!
//! Disposition d'un répertoire de shard :
//! - `wal-<premier_seq>.log` : segments (en-tête `SEWAL`, puis enregistrements) ;
//! - `snap-<dernier_seq>.snap` : snapshots (checksum CRC32 final), écrits via fichier temporaire + rename.
//!
//! Format d'un enregistrement (little-endian) :
//! `payload_length u32 | record_version u8 | record_type u8 | shard_id u16 | sequence u64 | job_id u128 | payload | crc32 u32`
//! (le CRC couvre l'en-tête et le payload).
//!
//! Règles de récupération :
//! - un enregistrement incomplet ou dont le CRC est faux **et qui termine le dernier segment** est une
//!   écriture déchirée : il est tronqué (il n'a jamais été confirmé en mode strict) ;
//! - toute autre anomalie (CRC faux suivi de données, trou de séquence, segment ancien corrompu,
//!   snapshot invalide sans alternative) est une erreur explicite `Corrupt`.

use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::Config;
use solid_engine_core::record::{Record, RECORD_VERSION};
use solid_engine_core::shard::Shard;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

pub mod channels;
pub mod dirsync;
pub mod engine_gen;
pub mod incarnation;
pub mod meta;
pub(crate) mod testfault;
use dirsync::DirSyncClock;
use solid_engine_core::capacity::SyncProof;

/// Incarnation de `Wal` : compteur du processus (jamais persisté), lié aux preuves de synchronisation.
static WAL_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Événement de segment consigné pour le registre de capacité (C1b-A), seulement si `enable_segment_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegEvent {
    Created { first_seq: u64, ident: Option<(u64, u64)> },
    /// `ident` et `len` viennent d'un `stat` pris juste avant l'unlink ; `stamp` = rang de l'unlink (DirSyncClock).
    Unlinked { first_seq: u64, stamp: u64, ident: Option<(u64, u64)>, len: Option<u64> },
}

/// Segment WAL présent sur disque (ouverture du registre).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFact {
    pub first_seq: u64,
    pub len: u64,
    pub ident: Option<(u64, u64)>,
}

#[cfg(unix)]
fn ident_of(m: &fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((m.dev(), m.ino()))
}
#[cfg(not(unix))]
fn ident_of(_: &fs::Metadata) -> Option<(u64, u64)> {
    None
}
const SEGMENT_MAGIC: &[u8; 8] = b"SEWAL\0\0\x01";
const SNAPSHOT_MAGIC: &[u8; 8] = b"SESNAP\0\x02";
const RECORD_HEADER_LEN: usize = 32;
const CRC_LEN: usize = 4;
const FORMAT_VERSION: u32 = 1;

#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    /// Corruption irrécupérable : jamais de récupération silencieuse avec perte de jobs.
    Corrupt(String),
    /// P4-c2 (D862) : état récupéré valide mais incompatible avec les limites courantes (ce n'est pas une corruption).
    /// Ouverture refusée avant toute écriture ; WAL et snapshot restent intacts et récupérables sous une configuration compatible.
    ConfigIncompatible(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "storage I/O error: {e}"),
            Self::Corrupt(m) => write!(f, "storage corruption: {m}"),
            Self::ConfigIncompatible(m) => write!(f, "recovered state incompatible with the current configuration (data intact, not corrupt): {m}"),
        }
    }
}

impl std::error::Error for StorageError {}

impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

fn corrupt<T>(msg: impl Into<String>) -> Result<T, StorageError> {
    Err(StorageError::Corrupt(msg.into()))
}

/// Marqueur d'un répertoire produit par un run diagnostique (E9-H2) : sa durabilité n'est pas garantie.
/// Le chemin d'ouverture normal refuse toujours un tel répertoire, même sans la feature `diag-publish`.
pub const DIAG_MARKER: &str = "DIAG_NO_DURABILITY";

/// Modes diagnostiques de publication des snapshots (feature `diag-publish`, jamais en production).
#[allow(dead_code)]
const DIAG_NO_CLEANUP: u8 = 1; // publication normale, aucune suppression de segment WAL
const DIAG_SKIP_FILE_SYNC: u8 = 2; // sans `sync_all` du .tmp
const DIAG_SKIP_SYNC: u8 = 3; // sans `sync_all` ni `sync_dir`
const DIAG_SKIP_ALL: u8 = 4; // aucune écriture physique (en-tête et CRC calculés)

#[cfg(feature = "diag-publish")]
mod diagpub {
    use std::cell::Cell;
    thread_local! {
        static OVERRIDE: Cell<Option<u8>> = const { Cell::new(None) };
        static CAP: Cell<Option<u64>> = const { Cell::new(None) };
    }
    #[cfg(test)]
    pub fn set_thread_mode(m: Option<u8>, cap: Option<u64>) {
        OVERRIDE.with(|c| c.set(m));
        CAP.with(|c| c.set(cap));
    }
    pub fn mode() -> u8 {
        if let Some(m) = OVERRIDE.with(|c| c.get()) {
            return m;
        }
        static M: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
        *M.get_or_init(|| match std::env::var("SOLID_ENGINE_DIAG_PUBLISH").as_deref() {
            Ok("no_cleanup") => super::DIAG_NO_CLEANUP,
            Ok("skip_file_sync") => super::DIAG_SKIP_FILE_SYNC,
            Ok("skip_sync") => super::DIAG_SKIP_SYNC,
            Ok("skip_all") => super::DIAG_SKIP_ALL,
            _ => 0,
        })
    }
    pub fn wal_cap_bytes() -> u64 {
        if let Some(c) = CAP.with(|c| c.get()) {
            return c;
        }
        std::env::var("SOLID_ENGINE_DIAG_WAL_CAP_BYTES").ok().and_then(|v| v.parse().ok()).unwrap_or(512 << 20)
    }
}

#[cfg(feature = "diag-publish")]
fn diag_mode() -> u8 {
    diagpub::mode()
}
#[cfg(not(feature = "diag-publish"))]
#[inline(always)]
fn diag_mode() -> u8 {
    0
}

/// Mode diagnostique : le répertoire doit être vide ; le marqueur est écrit et synchronisé (fichier, répertoire,
/// parent) avant tout autre fichier, donc avant la première écriture.
fn diag_prepare_dir(dir: &Path) -> Result<(), StorageError> {
    fs::create_dir_all(dir)?;
    if fs::read_dir(dir)?.next().is_some() {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "diagnostic mode requires an empty, disposable data directory",
        )));
    }
    eprintln!("DIAGNOSTIC: durabilité non garantie (SOLID_ENGINE_DIAG_PUBLISH) ; répertoire jetable {}", dir.display());
    let f = File::create(dir.join(DIAG_MARKER))?;
    f.sync_all()?;
    sync_dir(dir)?;
    if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Verrou exclusif du répertoire de données + vérification du nombre de shards.
pub struct DataDirLock {
    auth: Arc<solid_engine_core::incarnation::DirAuthority>,
}

impl DataDirLock {
    /// Capacité d'exclusivité requise pour établir une incarnation durable ; partager le `Arc` prolonge le verrou.
    pub fn authority(&self) -> Arc<solid_engine_core::incarnation::DirAuthority> {
        self.auth.clone()
    }
}

pub fn lock_data_dir(dir: &Path, shard_count: usize) -> Result<DataDirLock, StorageError> {
    if diag_mode() != 0 {
        diag_prepare_dir(dir)?;
    } else if dir.join(DIAG_MARKER).exists() {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "data directory was produced by a diagnostic run (DIAG_NO_DURABILITY) and must not be reused",
        )));
    }
    let auth = solid_engine_core::incarnation::DirAuthority::acquire(dir)?;
    let meta = dir.join("META");
    let expected = format!("format={FORMAT_VERSION}\nshards={shard_count}\n");
    match fs::read_to_string(&meta) {
        Ok(found) if meta::classify(&found, shard_count).is_some() => {}
        Ok(found) => {
            return corrupt(format!(
                "META mismatch (found {:?}, expected {:?}): changing the shard count requires a migration",
                found.replace('\n', " "),
                expected.replace('\n', " ")
            ))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            fs::write(&meta, expected)?;
            sync_dir(dir)?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(DataDirLock { auth: Arc::new(auth) })
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// `sync_dir` qui prouve la couverture des unlinks déjà publiés : capture AVANT, publication APRÈS succès.
fn sync_dir_stamped(dir: &Path, clock: &DirSyncClock) -> io::Result<()> {
    let captured = clock.capture();
    #[cfg(feature = "snapshot-fault-injection")]
    if DIR_SYNC_FAIL.load(std::sync::atomic::Ordering::SeqCst) || DIR_SYNC_FAIL_LOCAL.with(|c| c.get()) {
        return Err(io::Error::other("injected sync_dir failure"));
    }
    sync_dir(dir)?;
    clock.confirm_synced(captured);
    Ok(())
}

fn segment_name(first_seq: u64) -> String {
    format!("wal-{first_seq:020}.log")
}

/// Temporaire d'initialisation d'un segment (AN-C-WAL-02) : réservé au protocole de `create_segment`, hors de l'espace
/// `wal-*.log` (suffixe `.init`) et hors de la purge `*.tmp` des snapshots.
fn segment_init_name(first_seq: u64) -> String {
    format!("wal-{first_seq:020}.log.init")
}

fn snapshot_name(seq: u64) -> String {
    format!("snap-{seq:020}.snap")
}

fn list(dir: &Path, prefix: &str, suffix: &str) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(num) = name.strip_prefix(prefix).and_then(|n| n.strip_suffix(suffix)) {
            if let Ok(n) = num.parse::<u64>() {
                out.push((n, entry.path()));
            }
        }
    }
    out.sort();
    Ok(out)
}

/// Injection de panne pour les tests : tant qu'il est à `true`, toute écriture ou fsync du WAL échoue.
/// Compilé uniquement avec la feature `wal-fault-injection` (désactivée par défaut, jamais en production).
#[cfg(feature = "wal-fault-injection")]
#[doc(hidden)]
pub static INJECT_IO_ERROR: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Tests : bitmask des shards dont le fsync est retenu tant que le bit reste levé (feature `wal-fault-injection`).
#[cfg(feature = "wal-fault-injection")]
#[doc(hidden)]
pub static HOLD_SYNC: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Tests : bitmask des shards dont le writer est arrêté sur le point de blocage (feature `wal-fault-injection`).
#[cfg(feature = "wal-fault-injection")]
#[doc(hidden)]
pub static SYNC_BLOCKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Tests : délai (ms) ajouté à chaque écriture de snapshot, pour simuler un disque lent.
/// Compilé uniquement avec la feature `snapshot-fault-injection`.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);


/// Niveau C (C-1b) : injection ciblée et journal indépendant. Compilé uniquement avec la feature `levelc-fault`.
#[cfg(feature = "levelc-fault")]
#[doc(hidden)]
pub mod levelc {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
    use std::sync::Mutex;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Op {
        Append,
        Sync,
    }
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Kind {
        Enospc,
        Eio,
        Panic,
    }
    /// Position de la faute par rapport à l'effet : avant tout effet, après effet partiel (`Partial(n)` octets
    /// écrits, Append seulement), ou après effet complet mais avant le retour de succès.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Phase {
        Before,
        Partial(usize),
        AfterFull,
    }
    #[derive(Clone, Debug)]
    pub struct Rule {
        pub shard: u16,
        pub op: Op,
        pub nth: u32,
        pub kind: Kind,
        pub phase: Phase,
        pub seen: u32,
        pub fired: bool,
    }
    impl Rule {
        pub fn new(shard: u16, op: Op, nth: u32, kind: Kind, phase: Phase) -> Self {
            Self { shard, op, nth, kind, phase, seen: 0, fired: false }
        }
    }
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum Ev {
        /// Retour de `Wal::append` : octets effectivement écrits (partiels en cas d'échec).
        AppendRet { first_seq: u64, last_seq: u64, bytes: usize, written: usize, ok: bool },
        /// Appel de `sync_data` (SyncCall) puis son retour ; `upto` = dernière séquence écrite au moment de l'appel.
        SyncCall { upto: u64 },
        SyncRet { upto: u64, performed: bool, ok: bool },
        Fault { op: Op, kind: Kind, phase: Phase },
    }
    #[derive(Clone, Debug)]
    pub struct Event {
        pub tick: u64,
        pub shard: u16,
        pub ev: Ev,
    }

    static ARMED: AtomicBool = AtomicBool::new(false);
    static TICK: AtomicU64 = AtomicU64::new(1);
    static RULES: Mutex<Vec<Rule>> = Mutex::new(Vec::new());
    static EVENTS: Mutex<Vec<Event>> = Mutex::new(Vec::new());

    pub fn tick() -> u64 {
        TICK.load(SeqCst)
    }
    pub fn reset() {
        ARMED.store(false, SeqCst);
        RULES.lock().unwrap().clear();
        EVENTS.lock().unwrap().clear();
    }
    /// Active le journal et ajoute une règle (le compteur d'occurrences démarre à l'armement).
    pub fn arm(rule: Rule) {
        RULES.lock().unwrap().push(rule);
        ARMED.store(true, SeqCst);
    }
    pub fn record_only() {
        ARMED.store(true, SeqCst);
    }
    pub fn events() -> Vec<Event> {
        EVENTS.lock().unwrap().clone()
    }
    pub fn fired(shard: u16, op: Op) -> bool {
        RULES.lock().unwrap().iter().any(|r| r.shard == shard && r.op == op && r.fired)
    }
    pub(crate) fn record(shard: u16, ev: Ev) {
        if ARMED.load(SeqCst) {
            let tick = TICK.fetch_add(1, SeqCst);
            EVENTS.lock().unwrap().push(Event { tick, shard, ev });
        }
    }
    pub(crate) fn hit(shard: u16, op: Op) -> Option<(Kind, Phase)> {
        if !ARMED.load(SeqCst) {
            return None;
        }
        let mut rules = RULES.lock().unwrap();
        for r in rules.iter_mut().filter(|r| r.shard == shard && r.op == op && !r.fired) {
            r.seen += 1;
            if r.seen == r.nth {
                r.fired = true;
                return Some((r.kind, r.phase));
            }
        }
        None
    }
    pub(crate) fn error(kind: Kind) -> std::io::Error {
        match kind {
            Kind::Enospc => std::io::Error::from_raw_os_error(28),
            Kind::Eio => std::io::Error::from_raw_os_error(5),
            Kind::Panic => panic!("levelc: panique injectée"),
        }
    }
}

#[cfg(not(feature = "wal-fault-injection"))]
#[inline(always)]
fn hold_sync(_shard_id: u16) {}

#[cfg(not(feature = "wal-fault-injection"))]
#[inline(always)]
fn injected() -> io::Result<()> {
    Ok(())
}

#[cfg(feature = "wal-fault-injection")]
fn hold_sync(shard_id: u16) {
    use std::sync::atomic::Ordering::SeqCst;
    let bit = 1u64 << shard_id;
    if HOLD_SYNC.load(SeqCst) & bit == 0 {
        return;
    }
    SYNC_BLOCKED.fetch_or(bit, SeqCst);
    while HOLD_SYNC.load(SeqCst) & bit != 0 {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    SYNC_BLOCKED.fetch_and(!bit, SeqCst);
}

#[cfg(feature = "wal-fault-injection")]
fn injected() -> io::Result<()> {
    if INJECT_IO_ERROR.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(io::Error::other("injected I/O error"));
    }
    Ok(())
}

/// Tests SIGKILL multi-shards : arrêt (et non arrêt brutal) à la frontière indiquée ; `SNAPSHOT_HELD` signale l'arrivée.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_HOLD_AT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Tests (camp35-E, chemin `snapshot_begin`/`publish`/`snapshot_finish`) : frontière (1..=6) où une erreur d'I/O est injectée.
/// Compilé uniquement avec la feature `snapshot-fault-injection`.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static SNAPSHOT_FAIL_AT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

// Variante par thread de `SNAPSHOT_FAIL_AT` : sûre avec des tests exécutés en parallèle.
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static LOCAL_FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_local_snapshot_fail_at(n: u8) {
    LOCAL_FAIL_AT.with(|c| c.set(n));
}

/// Frontières de publication d'un snapshot : 1 avant création du .tmp, 2 après écriture, 3 après sync_all,
/// 4 après rename, 5 avant rotation du segment, 6 après rotation et avant nettoyage.
/// Avec la feature `snapshot-fault-injection`, `SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT=n` arrête brutalement le
/// processus (équivalent d'un SIGKILL) à la frontière n. Sans la feature, c'est un no-op : aucune variable
/// d'environnement n'est lue.
#[cfg(feature = "snapshot-fault-injection")]
fn boundary(n: u8) -> io::Result<()> {
    use std::sync::atomic::Ordering::SeqCst;
    // Tests SIGKILL : le thread appelant s'arrête à la frontière `n` tant que `SNAPSHOT_HOLD_AT == n`.
    if SNAPSHOT_HOLD_AT.load(SeqCst) == n {
        SNAPSHOT_HELD.store(true, SeqCst);
        while SNAPSHOT_HOLD_AT.load(SeqCst) == n {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    static CRASH: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
    let crash = *CRASH.get_or_init(|| std::env::var("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT").ok().and_then(|v| v.parse().ok()).unwrap_or(0));
    if crash == n {
        std::process::abort();
    }
    if LOCAL_FAIL_AT.with(|c| c.get()) == n || SNAPSHOT_FAIL_AT.load(std::sync::atomic::Ordering::SeqCst) == n {
        return Err(io::Error::other(format!("injected snapshot failure at boundary {n}")));
    }
    Ok(())
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn boundary(_n: u8) -> io::Result<()> {
    Ok(())
}

// E9-B6G : frontières 7 (avant `sync_all` du nouveau segment) et 8 (avant `sync_dir`) de `create_segment`.
// Erreur injectée par thread (`set_rotation_fail_at`) ; arrêt brutal avec `SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT=7|8`
// à la N-ième occurrence (`SOLID_ENGINE_TEST_ROTATION_CRASH_NTH`, défaut 1). No-op sans la feature.
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static ROT_FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_rotation_fail_at(n: u8) {
    ROT_FAIL_AT.with(|c| c.set(n));
}

// WAL-02 : frontières de `create_segment` : 5 avant création du temporaire, 6 après création avant en-tête, 7 après
// en-tête avant `sync_all`, 11 après `sync_all` avant `hard_link`, 12 après `hard_link` avant suppression du
// temporaire, 8 après suppression avant `sync_dir`, 13 après `sync_dir`. Erreur injectée : `set_rotation_fail_at`
// (+ `set_rotation_fail_errno` pour ENOSPC/EIO). Pause pour SIGKILL externe : `SOLID_ENGINE_TEST_ROTATION_PAUSE_AT`
// et `..._PAUSE_FILE` (le marqueur écrit prouve l'atteinte de la frontière).
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static ROT_FAIL_ERRNO: std::cell::Cell<i32> = const { std::cell::Cell::new(0) };
    static CREATE_TRACE: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_rotation_fail_errno(errno: i32) {
    ROT_FAIL_ERRNO.with(|c| c.set(errno));
}

/// Ordre des opérations de `create_segment` (et de la sync de l'ancien segment en rotation) du thread courant.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn take_create_trace() -> Vec<&'static str> {
    CREATE_TRACE.with(|t| std::mem::take(&mut *t.borrow_mut()))
}

#[cfg(feature = "snapshot-fault-injection")]
fn trace_op(op: &'static str) {
    CREATE_TRACE.with(|t| t.borrow_mut().push(op));
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn trace_op(_op: &'static str) {}

#[cfg(feature = "snapshot-fault-injection")]
fn rot_boundary(n: u8) -> io::Result<()> {
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
    static CALLS: [AtomicU32; 16] = [const { AtomicU32::new(0) }; 16];
    if ROT_FAIL_AT.with(|c| c.get()) == n {
        return Err(match ROT_FAIL_ERRNO.with(|c| c.get()) {
            0 => io::Error::other(format!("injected rotation failure at boundary {n}")),
            errno => io::Error::from_raw_os_error(errno),
        });
    }
    let env_u = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u32>().ok()).unwrap_or(0);
    // Injection par environnement (processus serveur) : `..._FAIL_AT=n`, `..._FAIL_ERRNO`, `..._FAIL_NTH` (défaut 1).
    if env_u("SOLID_ENGINE_TEST_ROTATION_FAIL_AT") == n as u32 {
        static FCALLS: [AtomicU32; 16] = [const { AtomicU32::new(0) }; 16];
        let nth = env_u("SOLID_ENGINE_TEST_ROTATION_FAIL_NTH").max(1);
        if FCALLS[n as usize].fetch_add(1, SeqCst) + 1 == nth {
            return Err(match env_u("SOLID_ENGINE_TEST_ROTATION_FAIL_ERRNO") {
                0 => io::Error::other(format!("injected rotation failure at boundary {n}")),
                errno => io::Error::from_raw_os_error(errno as i32),
            });
        }
    }
    let crash = env_u("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT");
    let pause = env_u("SOLID_ENGINE_TEST_ROTATION_PAUSE_AT");
    if crash == n as u32 || pause == n as u32 {
        let nth = match env_u("SOLID_ENGINE_TEST_ROTATION_CRASH_NTH") {
            0 => 1,
            v => v,
        };
        let call = CALLS[n as usize].fetch_add(1, SeqCst) + 1;
        if call == nth {
            if crash == n as u32 {
                std::process::abort();
            }
            if let Ok(file) = std::env::var("SOLID_ENGINE_TEST_ROTATION_PAUSE_FILE") {
                let _ = fs::write(file, format!("{n}\n"));
            }
            loop {
                std::thread::sleep(std::time::Duration::from_secs(3600));
            }
        }
    }
    Ok(())
}

// F2 : `REMOVE_FAIL_NTH = n` fait échouer (EIO simulé) la n-ième suppression de `remove_covered` du thread courant.
#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static REMOVE_FAIL_NTH: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn set_remove_fail_nth(n: u32) {
    REMOVE_FAIL_NTH.with(|c| c.set(n));
}

/// Injection tous threads (writer inclus) : `GLOBAL_REMOVE_FAIL = n` fait échouer la n-ième suppression suivante.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static GLOBAL_REMOVE_FAIL: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
/// Injection : tout `sync_dir` instrumenté (rotation, publish, snapshot) échoue tant que ce drapeau est levé.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static DIR_SYNC_FAIL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// Variante locale au thread : n'affecte pas les tests concurrents du même processus.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
thread_local! {
    pub static DIR_SYNC_FAIL_LOCAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Injection (tests SIGKILL) : `EXPLICIT_BARRIER_HOLD = 1` bloque le writer avant le `sync_dir` d'un barrier explicite,
/// `= 2` juste après son succès (avant tout traitement de la preuve) ; `EXPLICIT_BARRIER_HELD` signale l'arrêt atteint.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static EXPLICIT_BARRIER_HOLD: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static EXPLICIT_BARRIER_HELD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(feature = "snapshot-fault-injection")]
fn hold_barrier(at: u8) {
    use std::sync::atomic::Ordering::SeqCst;
    if EXPLICIT_BARRIER_HOLD.load(SeqCst) == at {
        EXPLICIT_BARRIER_HELD.store(true, SeqCst);
        while EXPLICIT_BARRIER_HOLD.load(SeqCst) == at {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

/// Injection ciblée : `n` > 0 fait échouer les `n` prochains `sync_dir_barrier` explicites qui devraient faire une I/O.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub static EXPLICIT_BARRIER_FAIL: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

#[cfg(feature = "snapshot-fault-injection")]
fn remove_file_inj(path: &Path) -> io::Result<()> {
    let global = GLOBAL_REMOVE_FAIL
        .fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1))
        .is_ok_and(|prev| prev == 1);
    if global {
        return Err(io::Error::other("injected remove failure (global)"));
    }
    let hit = REMOVE_FAIL_NTH.with(|c| match c.get() {
        0 => false,
        1 => {
            c.set(0);
            true
        }
        n => {
            c.set(n - 1);
            false
        }
    });
    if hit {
        return Err(io::Error::other("injected remove failure"));
    }
    fs::remove_file(path)?;
    // Arrêt brutal après la n-ième suppression réussie (`SOLID_ENGINE_TEST_REMOVE_CRASH_NTH`, 0 = jamais).
    static DONE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    static NTH: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    let nth = *NTH.get_or_init(|| std::env::var("SOLID_ENGINE_TEST_REMOVE_CRASH_NTH").ok().and_then(|v| v.parse().ok()).unwrap_or(0));
    if nth != 0 && DONE.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == nth {
        std::process::abort();
    }
    Ok(())
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn remove_file_inj(path: &Path) -> io::Result<()> {
    fs::remove_file(path)
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn rot_boundary(_n: u8) -> io::Result<()> {
    Ok(())
}

/// Délai de snapshot (ms) imposé par `SOLID_ENGINE_TEST_SNAPSHOT_DELAY_MS` (feature `snapshot-fault-injection`).
#[cfg(feature = "snapshot-fault-injection")]
fn env_snapshot_delay_ms() -> u64 {
    static ENV_DELAY: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *ENV_DELAY.get_or_init(|| std::env::var("SOLID_ENGINE_TEST_SNAPSHOT_DELAY_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(0))
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
#[allow(dead_code)]
fn env_snapshot_delay_ms() -> u64 {
    0
}

/// Délai de snapshot effectif : maximum de `SNAPSHOT_DELAY_MS` et de la variable d'environnement de test.
#[cfg(feature = "snapshot-fault-injection")]
fn snapshot_delay_ms() -> u64 {
    SNAPSHOT_DELAY_MS.load(std::sync::atomic::Ordering::Relaxed).max(env_snapshot_delay_ms())
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn snapshot_delay_ms() -> u64 {
    0
}

/// Publication d'un snapshot hors du thread du writer (camp35-E). Le writer garde la frontière WAL (`seq`),
/// la rotation et la suppression des segments ; le worker ne touche qu'au fichier de snapshot.
pub struct SnapshotJob {
    dir: PathBuf,
    shard_id: u16,
    pub seq: u64,
    /// Horloge de preuve du `Wal` d'origine (même répertoire) : le `sync_dir` du worker peut servir de preuve.
    clock: Arc<DirSyncClock>,
}

impl SnapshotJob {
    /// Écrit `snap-{seq}.snap` de façon atomique (tmp, sync_all, rename, sync du répertoire).
    pub fn publish(&self, state: &[u8]) -> io::Result<()> {
        let delay = snapshot_delay_ms();
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
        let span = phase_trace::Span::start(phase_trace::PUB_TOTAL);
        let mut lap = phase_trace::Lap::start();
        boundary(1)?;
        let mut head = Vec::with_capacity(32);
        head.extend_from_slice(SNAPSHOT_MAGIC);
        head.extend_from_slice(&self.shard_id.to_le_bytes());
        head.extend_from_slice(&self.seq.to_le_bytes());
        head.extend_from_slice(&(state.len() as u64).to_le_bytes());
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&head);
        hasher.update(state);
        let crc = hasher.finalize();
        let diag = diag_mode();
        if diag == DIAG_SKIP_ALL {
            // Frontières logiques conservées : seule la publication physique est omise (résultat diagnostique,
            // jamais une publication durable ; remove_covered ne supprime aucun segment dans ce mode).
            lap.lap(phase_trace::PUB_WRITE);
            span.finish();
            return Ok(());
        }
        let tmp = self.dir.join(format!("{}.tmp", snapshot_name(self.seq)));
        let mut f = File::create(&tmp)?;
        f.write_all(&head)?;
        f.write_all(state)?;
        f.write_all(&crc.to_le_bytes())?;
        lap.lap(phase_trace::PUB_WRITE);
        boundary(2)?;
        let sev = phase_trace::sev_start();
        if diag != DIAG_SKIP_FILE_SYNC && diag != DIAG_SKIP_SYNC {
            f.sync_all()?;
        }
        phase_trace::sev_end(0, self.shard_id, sev);
        lap.lap(phase_trace::PUB_SYNC);
        boundary(3)?;
        fs::rename(&tmp, self.dir.join(snapshot_name(self.seq)))?;
        lap.lap(phase_trace::PUB_RENAME);
        boundary(4)?;
        // Frontière 9 : échec du `sync_dir` lui-même (nom visible, entrée de répertoire non confirmée).
        boundary(9)?;
        let sev = phase_trace::sev_start();
        if diag != DIAG_SKIP_SYNC {
            sync_dir_stamped(&self.dir, &self.clock)?;
        }
        phase_trace::sev_end(1, self.shard_id, sev);
        lap.lap(phase_trace::PUB_DIRSYNC);
        span.finish();
        Ok(())
    }
}

/// C2.4-c2 / D119 : prédicat « cette référence Exact est publiée dans CHANNELS ». Sans validateur, toute référence Exact est refusée
/// (aucune reconstruction implicite du registre).
pub type ExactValidator = Arc<dyn Fn(ChannelRef) -> bool + Send + Sync>;

fn exact_refused(c: ChannelRef) -> String {
    format!("référence channel Exact {:#010x} absente du registre CHANNELS (ou aucun registre fourni) : refus", c.to_wire())
}

pub struct Wal {
    exact_validator: Option<ExactValidator>,
    dir: PathBuf,
    shard_id: u16,
    file: File,
    segment_first_seq: u64,
    next_seq: u64,
    snapshot_seq: u64,
    since_snapshot: u64,
    unsynced: bool,
    /// Octets du segment actif (en-tête compris).
    segment_bytes: u64,
    /// E9-B6G (expérimental) : seuil de rotation au `snapshot_finish`, 0 = rotation à chaque snapshot (historique).
    rotate_bytes: u64,
    /// Plafond du segment actif : rotation de sécurité avant `append`, 0 = désactivé.
    hard_bytes: u64,
    /// E9-H3 C1 (expérimental) : nombre de générations de snapshots conservées, 1 (historique) ou 2.
    retain_generations: u8,
    /// Rotations de segment réalisées par cette instance (lecture seule, aucun effet sur la rotation).
    rotations: WalRotations,
    /// C1b-A : incarnation, horloge de preuve, rang des unlinks de segments et événements consignés.
    gen: u64,
    clock: Arc<DirSyncClock>,
    unlinks_done: u64,
    track_events: bool,
    events: Vec<SegEvent>,
}

/// Compteurs monotones de segments créés par rotation, par origine : `append` (rotation de sécurité dans `append`,
/// en-tête imputable au lot) et `snapshot` (rotation de `snapshot_finish`, imputable à la maintenance).
/// Incrémentés après le succès complet de `create_segment`. La création initiale (récupération) n'est pas comptée.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalRotations {
    pub append: u64,
    pub snapshot: u64,
}

#[cfg(test)]
thread_local! {
    /// Tests : simule `SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS` pour ce seul thread (l'environnement est partagé).
    static TEST_RETAIN: std::cell::Cell<Option<u8>> = const { std::cell::Cell::new(None) };
}

/// `SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS` : absent = 1 ; seules les valeurs 1 et 2 sont acceptées.
fn retain_generations_from_env() -> io::Result<u8> {
    #[cfg(test)]
    if let Some(n) = TEST_RETAIN.with(|c| c.get()) {
        return Ok(n);
    }
    match std::env::var("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS") {
        Err(_) => Ok(1),
        Ok(v) => match v.trim() {
            "1" => Ok(1),
            "2" => Ok(2),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS={other:?} invalide (1 ou 2)"),
            )),
        },
    }
}

/// Compteurs de rotation (observables ; incrémentés seulement lors d'une rotation ou d'une exception).
pub static WAL_ROTATIONS_SNAPSHOT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static WAL_ROTATIONS_HARD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Lots plus grands que le plafond, écrits seuls dans un segment vide (exception bornée à un lot).
pub static WAL_OVERSIZE_BATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `SOLID_ENGINE_WAL_ROTATE_BYTES` (0/absent = historique) et `SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES`
/// (défaut 2 × seuil, jamais inférieur au seuil). Retourne (seuil, plafond).
fn rotation_from_env() -> (u64, u64) {
    let get = |k: &str| std::env::var(k).ok().and_then(|v| v.trim().parse::<u64>().ok());
    let rotate = get("SOLID_ENGINE_WAL_ROTATE_BYTES").unwrap_or(0);
    if rotate == 0 {
        return (0, 0);
    }
    let hard = get("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES").unwrap_or(rotate.saturating_mul(2)).max(rotate);
    (rotate, hard)
}

/// Diagnostic du WAL (camp35). Compilé uniquement avec la feature `wal-diagnostics` ; sans elle, les minuteurs
/// ci-dessous sont des types vides dont les méthodes sont des no-op (aucun coût sur le chemin de production).
#[cfg(feature = "wal-diagnostics")]
mod diag {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
    use std::time::Instant;

    /// Activé par le serveur quand `SOLID_ENGINE_WAL_LAG` est défini.
    pub static DIAG_ON: AtomicBool = AtomicBool::new(false);
    /// Temps d'encodage et de `write_all` par shard, cumulés en ns.
    #[derive(Default)]
    struct EncodeWriteNs {
        encode: AtomicU64,
        write: AtomicU64,
    }
    static ENCODE_WRITE_NS: solid_engine_core::PerShard<EncodeWriteNs> = solid_engine_core::PerShard::new();
    pub fn diag_encode_ns(shard: usize) -> u64 {
        ENCODE_WRITE_NS.peek(shard).map_or(0, |c| c.encode.load(Relaxed))
    }
    pub fn diag_write_ns(shard: usize) -> u64 {
        ENCODE_WRITE_NS.peek(shard).map_or(0, |c| c.write.load(Relaxed))
    }
    /// Phases d'un snapshot (µs) : sync WAL préalable, création+écriture, sync_all, rename, sync répertoire,
    /// nouveau segment, nettoyage. (shard, début µs, phases)
    pub static DIAG_SNAP: std::sync::Mutex<Vec<(u8, u64, [u64; 7])>> = std::sync::Mutex::new(Vec::new());

    pub fn diag_epoch() -> Instant {
        static T: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        *T.get_or_init(Instant::now)
    }

    pub struct AppendTimer(Option<(Instant, Option<Instant>)>);
    impl AppendTimer {
        pub fn start() -> Self {
            Self(DIAG_ON.load(Relaxed).then(|| (Instant::now(), None)))
        }
        pub fn encoded(&mut self) {
            if let Some((_, w)) = &mut self.0 {
                *w = Some(Instant::now());
            }
        }
        pub fn finish(self, shard_id: u16) {
            if let Some((t0, Some(t1))) = self.0 {
                let c = ENCODE_WRITE_NS.get(shard_id as usize);
                c.encode.fetch_add(t1.duration_since(t0).as_nanos() as u64, Relaxed);
                c.write.fetch_add(t1.elapsed().as_nanos() as u64, Relaxed);
            }
        }
    }

    pub struct SnapTimer {
        start: Option<Instant>,
        mark: Instant,
        ph: [u64; 7],
    }
    impl SnapTimer {
        pub fn start() -> Self {
            Self { start: DIAG_ON.load(Relaxed).then(Instant::now), mark: Instant::now(), ph: [0; 7] }
        }
        pub fn lap(&mut self, i: usize) {
            self.ph[i] = self.mark.elapsed().as_micros() as u64;
            self.mark = Instant::now();
        }
        pub fn finish(self, shard_id: u16) {
            if let Some(t) = self.start {
                DIAG_SNAP.lock().unwrap().push((shard_id as u8, t.duration_since(diag_epoch()).as_micros() as u64, self.ph));
            }
        }
    }
}

#[cfg(not(feature = "wal-diagnostics"))]
mod diag {
    pub struct AppendTimer;
    impl AppendTimer {
        #[inline(always)]
        pub fn start() -> Self {
            Self
        }
        #[inline(always)]
        pub fn encoded(&mut self) {}
        #[inline(always)]
        pub fn finish(self, _shard_id: u16) {}
    }

    pub struct SnapTimer;
    impl SnapTimer {
        #[inline(always)]
        pub fn start() -> Self {
            Self
        }
        #[inline(always)]
        pub fn lap(&mut self, _i: usize) {}
        #[inline(always)]
        pub fn finish(self, _shard_id: u16) {}
    }
}

#[cfg(feature = "wal-diagnostics")]
pub use diag::{diag_encode_ns, diag_epoch, diag_write_ns, DIAG_ON, DIAG_SNAP};
use diag::{AppendTimer, SnapTimer};

/// Diagnostic des phases de snapshot (E9-B6A). Actif seulement si `SOLID_ENGINE_DISPATCH_TRACE` est défini ;
/// sinon chaque appel se réduit à un test de booléen. Histogrammes globaux (tous shards), même échelle que
/// `claim_trace::Hist` (log2 × 4). Ne modifie ni l'ordre des opérations ni leurs erreurs.
pub mod phase_trace {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    use std::time::Instant;

    pub const BEGIN_SYNC: usize = 0;
    pub const BEGIN_TOTAL: usize = 1;
    pub const PUB_WRITE: usize = 2;
    pub const PUB_SYNC: usize = 3;
    pub const PUB_RENAME: usize = 4;
    pub const PUB_DIRSYNC: usize = 5;
    pub const PUB_TOTAL: usize = 6;
    pub const FIN_SYNC: usize = 7;
    pub const FIN_ROTATE: usize = 8;
    pub const FIN_CLEANUP: usize = 9;
    pub const FIN_TOTAL: usize = 10;
    /// Chemin synchrone (worker OFF) : `Wal::snapshot` de bout en bout.
    pub const OLD_TOTAL: usize = 11;
    /// E9-B6D : décomposition de `create_segment` (toutes les rotations, recovery compris).
    pub const SEG_CREATE: usize = 12;
    pub const SEG_SYNC: usize = 13;
    pub const SEG_DIRSYNC: usize = 14;
    pub const SEG_REOPEN: usize = 15;
    /// E9-B6G : rotation de sécurité dans `append` (sync de l'ancien segment + `create_segment`).
    pub const HARD_ROTATE: usize = 16;
    const N: usize = 17;
    const NAMES: [&str; N] = [
        "begin_sync", "begin_total", "pub_write", "pub_sync", "pub_rename", "pub_dirsync", "pub_total",
        "fin_sync", "fin_rotate", "fin_cleanup", "fin_total", "old_total",
        "seg_create", "seg_sync", "seg_dirsync", "seg_reopen", "hard_rotate",
    ];
    const BUCKETS: usize = 200;

    struct H {
        b: [AtomicU64; BUCKETS],
        n: AtomicU64,
        sum_ns: AtomicU64,
        max_ns: AtomicU64,
        fail: AtomicU64,
    }
    impl H {
        const fn new() -> Self {
            Self {
                b: [const { AtomicU64::new(0) }; BUCKETS],
                n: AtomicU64::new(0),
                sum_ns: AtomicU64::new(0),
                max_ns: AtomicU64::new(0),
                fail: AtomicU64::new(0),
            }
        }
    }
    static PH: [H; N] = [const { H::new() }; N];

    pub fn on() -> bool {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ON.get_or_init(|| std::env::var_os("SOLID_ENGINE_DISPATCH_TRACE").is_some())
    }

    fn record(i: usize, ns: u64) {
        let h = &PH[i];
        let b = (((ns.max(1) as f64).log2() * 4.0) as usize).min(BUCKETS - 1);
        h.b[b].fetch_add(1, Relaxed);
        h.n.fetch_add(1, Relaxed);
        h.sum_ns.fetch_add(ns, Relaxed);
        h.max_ns.fetch_max(ns, Relaxed);
    }

    /// Durée d'une phase, de `Lap::start` ou du `lap` précédent jusqu'au `lap` courant.
    pub struct Lap(Option<Instant>);
    impl Lap {
        pub fn start() -> Self {
            Self(on().then(Instant::now))
        }
        pub fn lap(&mut self, i: usize) {
            if let Some(t) = &mut self.0 {
                let now = Instant::now();
                record(i, now.duration_since(*t).as_nanos() as u64);
                *t = now;
            }
        }
    }

    /// Durée totale d'une opération. Un `Span` abandonné sans `finish` (sortie par erreur) compte un échec.
    pub struct Span(Option<(Instant, usize)>);
    impl Span {
        pub fn start(i: usize) -> Self {
            Self(on().then(|| (Instant::now(), i)))
        }
        pub fn finish(mut self) {
            if let Some((t, i)) = self.0.take() {
                record(i, t.elapsed().as_nanos() as u64);
            }
        }
    }
    impl Drop for Span {
        fn drop(&mut self) {
            if let Some((_, i)) = self.0.take() {
                PH[i].fail.fetch_add(1, Relaxed);
            }
        }
    }

    /// E9-B6B : rotations de segment lentes (`SOLID_ENGINE_ROTATE_EVENTS_US=<seuil µs>`, désactivé sinon).
    /// Un buffer borné reçoit (shard, début en µs d'horloge murale, durée µs) ; un thread dédié l'exporte
    /// sur stderr toutes les 2 s (`rot_ev <shard> <début> <durée>`), hors du chemin du writer.
    fn rot_threshold_us() -> Option<u64> {
        static T: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
        *T.get_or_init(|| std::env::var("SOLID_ENGINE_ROTATE_EVENTS_US").ok().and_then(|v| v.parse().ok()).filter(|v| *v > 0))
    }
    const ROT_CAP: usize = 262_144;
    static ROT_BUF: std::sync::Mutex<Vec<(u8, u64, u32)>> = std::sync::Mutex::new(Vec::new());
    static ROT_DROPPED: AtomicU64 = AtomicU64::new(0);

    pub fn rot_start() -> Option<Instant> {
        rot_threshold_us().map(|_| Instant::now())
    }

    pub fn rot_end(shard_id: u16, t: Option<Instant>) {
        let (Some(t), Some(th)) = (t, rot_threshold_us()) else { return };
        let dur = t.elapsed().as_micros() as u64;
        if dur < th {
            return;
        }
        let end = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64);
        {
            let mut b = ROT_BUF.lock().unwrap();
            if b.len() >= ROT_CAP {
                ROT_DROPPED.fetch_add(1, Relaxed);
            } else {
                b.push((shard_id as u8, end.saturating_sub(dur), dur.min(u32::MAX as u64) as u32));
            }
        }
        static EXPORTER: std::sync::Once = std::sync::Once::new();
        EXPORTER.call_once(|| {
            let _ = std::thread::Builder::new().name("solid-engine-rotev".into()).spawn(|| loop {
                std::thread::sleep(std::time::Duration::from_secs(2));
                let events = std::mem::take(&mut *ROT_BUF.lock().unwrap());
                let mut out = String::with_capacity(events.len() * 32);
                for (sh, start, dur) in events {
                    out.push_str(&format!("rot_ev {sh} {start} {dur}\n"));
                }
                let dropped = ROT_DROPPED.swap(0, Relaxed);
                if dropped > 0 {
                    out.push_str(&format!("rot_ev_dropped {dropped}\n"));
                }
                if !out.is_empty() {
                    eprint!("{out}");
                }
            });
        });
    }

    /// E9-H2-A : synchronisations lentes (`SOLID_ENGINE_SYNC_EVENTS_US=<seuil µs>`, désactivé sinon) :
    /// 0 = `sync_all` du snapshot, 1 = `sync_dir` du snapshot, 2 = `sync_data` du WAL. Buffer borné, export
    /// par un thread dédié (`sync_ev <type> <shard> <début µs murale> <durée µs>`), hors du chemin critique.
    fn sev_threshold_us() -> Option<u64> {
        static T: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
        *T.get_or_init(|| std::env::var("SOLID_ENGINE_SYNC_EVENTS_US").ok().and_then(|v| v.parse().ok()).filter(|v| *v > 0))
    }
    const SEV_CAP: usize = 524_288;
    static SEV_BUF: std::sync::Mutex<Vec<(u8, u8, u64, u32)>> = std::sync::Mutex::new(Vec::new());
    static SEV_DROPPED: AtomicU64 = AtomicU64::new(0);

    pub fn sev_start() -> Option<Instant> {
        sev_threshold_us().map(|_| Instant::now())
    }

    pub fn sev_end(kind: u8, shard_id: u16, t: Option<Instant>) {
        let (Some(t), Some(th)) = (t, sev_threshold_us()) else { return };
        let dur = t.elapsed().as_micros() as u64;
        if dur < th {
            return;
        }
        let end = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64);
        {
            let mut b = SEV_BUF.lock().unwrap();
            if b.len() >= SEV_CAP {
                SEV_DROPPED.fetch_add(1, Relaxed);
            } else {
                b.push((kind, shard_id as u8, end.saturating_sub(dur), dur.min(u32::MAX as u64) as u32));
            }
        }
        static EXPORTER: std::sync::Once = std::sync::Once::new();
        EXPORTER.call_once(|| {
            let _ = std::thread::Builder::new().name("solid-engine-syncev".into()).spawn(|| loop {
                std::thread::sleep(std::time::Duration::from_secs(2));
                let events = std::mem::take(&mut *SEV_BUF.lock().unwrap());
                let mut out = String::with_capacity(events.len() * 32);
                for (k, sh, start, dur) in events {
                    out.push_str(&format!("sync_ev {k} {sh} {start} {dur}\n"));
                }
                let dropped = SEV_DROPPED.swap(0, Relaxed);
                if dropped > 0 {
                    out.push_str(&format!("sync_ev_dropped {dropped}\n"));
                }
                if !out.is_empty() {
                    eprint!("{out}");
                }
            });
        });
    }

    /// Une entrée par phase observée : nombre, durée cumulée (ms), moyenne, p50/p95/p99, maximum (µs), échecs.
    pub fn report() -> String {
        let mut out = format!(
            " wal_rot[snapshot={} hard={} oversize={}]",
            super::WAL_ROTATIONS_SNAPSHOT.load(Relaxed),
            super::WAL_ROTATIONS_HARD.load(Relaxed),
            super::WAL_OVERSIZE_BATCHES.load(Relaxed)
        );
        for (i, h) in PH.iter().enumerate() {
            let n = h.n.load(Relaxed);
            let fail = h.fail.load(Relaxed);
            if n == 0 && fail == 0 {
                continue;
            }
            let counts: Vec<u64> = h.b.iter().map(|c| c.load(Relaxed)).collect();
            let pct = |q: f64| {
                let want = (n as f64 * q).ceil() as u64;
                let mut acc = 0;
                for (j, c) in counts.iter().enumerate() {
                    acc += c;
                    if acc >= want {
                        return 2f64.powf((j as f64 + 1.0) / 4.0) / 1000.0;
                    }
                }
                0.0
            };
            out.push_str(&format!(
                " ph_{}[n={} sum_ms={} mean={:.1} p50={:.1} p95={:.1} p99={:.1} max={:.1} fail={}]",
                NAMES[i],
                n,
                h.sum_ns.load(Relaxed) / 1_000_000,
                h.sum_ns.load(Relaxed) as f64 / n.max(1) as f64 / 1000.0,
                pct(0.5),
                pct(0.95),
                pct(0.99),
                h.max_ns.load(Relaxed) as f64 / 1000.0,
                fail
            ));
        }
        out
    }
}

impl Wal {
    pub fn last_seq(&self) -> u64 {
        self.next_seq - 1
    }

    pub fn records_since_snapshot(&self) -> u64 {
        self.since_snapshot
    }

    pub fn has_unsynced(&self) -> bool {
        self.unsynced
    }

    /// Ajoute un lot d'enregistrements en une seule écriture (group commit).
    pub fn append(&mut self, records: &[Record]) -> io::Result<()> {
        injected()?;
        for rec in records {
            if let Record::PushExact { channel, .. } = rec {
                if !self.exact_validator.as_ref().is_some_and(|v| v(*channel)) {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, exact_refused(*channel)));
                }
            }
        }
        let mut timer = AppendTimer::start();
        let mut buf = Vec::new();
        let first_seq = self.next_seq;
        let mut seq = first_seq;
        for rec in records {
            let payload = rec.encode_payload();
            let start = buf.len();
            buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            buf.push(RECORD_VERSION);
            buf.push(rec.record_type());
            buf.extend_from_slice(&self.shard_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
            buf.extend_from_slice(&rec.job_id().to_le_bytes());
            buf.extend_from_slice(&payload);
            let crc = crc32fast::hash(&buf[start..]);
            buf.extend_from_slice(&crc.to_le_bytes());
            seq += 1;
        }
        timer.encoded();
        if self.hard_bytes > 0 && !records.is_empty() {
            self.rotate_if_over_hard(first_seq, buf.len() as u64)?;
        }
        self.next_seq = seq;
        // En cas d'échec d'I/O, le WAL est considéré comme défaillant et n'est plus utilisé.
        #[cfg(feature = "levelc-fault")]
        {
            let (fs, ls) = (first_seq, seq - 1);
            let hit = levelc::hit(self.shard_id, levelc::Op::Append);
            if let Some((kind, phase)) = hit {
                levelc::record(self.shard_id, levelc::Ev::Fault { op: levelc::Op::Append, kind, phase });
                let written = match phase {
                    levelc::Phase::Before => 0,
                    levelc::Phase::Partial(n) => n.min(buf.len().saturating_sub(1)),
                    levelc::Phase::AfterFull => buf.len(),
                };
                if written > 0 {
                    self.file.write_all(&buf[..written])?;
                }
                levelc::record(self.shard_id, levelc::Ev::AppendRet { first_seq: fs, last_seq: ls, bytes: buf.len(), written, ok: false });
                return Err(levelc::error(kind));
            }
            let r = self.file.write_all(&buf);
            levelc::record(self.shard_id, levelc::Ev::AppendRet { first_seq: fs, last_seq: ls, bytes: buf.len(), written: if r.is_ok() { buf.len() } else { 0 }, ok: r.is_ok() });
            r?;
        }
        #[cfg(not(feature = "levelc-fault"))]
        self.file.write_all(&buf)?;
        timer.finish(self.shard_id);
        self.segment_bytes += buf.len() as u64;
        self.since_snapshot += records.len() as u64;
        self.unsynced = true;
        Ok(())
    }

    fn rotation_due(&self) -> bool {
        self.rotate_bytes == 0 || self.segment_bytes >= self.rotate_bytes
    }

    /// Configuration expérimentale de la rotation (tests ; la production lit l'environnement à la récupération).
    pub fn set_rotation(&mut self, rotate_bytes: u64, hard_bytes: u64) {
        self.rotate_bytes = rotate_bytes;
        self.hard_bytes = if rotate_bytes == 0 { 0 } else { hard_bytes.max(rotate_bytes) };
    }

    /// Tests : nombre de générations de snapshots conservées (1 ou 2).
    pub fn set_retain_generations(&mut self, n: u8) {
        assert!(n == 1 || n == 2);
        self.retain_generations = n;
    }

    /// Compteurs de rotations de cette instance. `append`, `snapshot_finish` et la création de segments s'exécutent
    /// sur le même thread (writer) : la différence de `append` avant/après un appel est imputable à cet appel.
    pub fn rotations(&self) -> WalRotations {
        self.rotations
    }

    /// C1b-A : active la consignation des événements de segment (désactivée par défaut, sans effet sur le WAL).
    pub fn enable_segment_events(&mut self) {
        self.track_events = true;
    }

    /// Événements de segment consignés depuis le dernier appel (créations et unlinks réussis, dans l'ordre).
    pub fn drain_segment_events(&mut self) -> Vec<SegEvent> {
        std::mem::take(&mut self.events)
    }

    /// Incarnation de cette instance (lie les preuves et les jetons ; compteur du processus, jamais persisté).
    pub fn gen(&self) -> u64 {
        self.gen
    }

    /// `first_seq` du segment actif.
    pub fn active_segment_first_seq(&self) -> u64 {
        self.segment_first_seq
    }

    /// Preuve courante : tous les unlinks de stamp <= `stamp` précèdent le début d'un `sync_dir` réussi.
    pub fn sync_proof(&self) -> SyncProof {
        SyncProof::new(self.gen, self.shard_id, self.clock.synced())
    }

    /// C1b-B : `sync_dir` explicite sur le répertoire des segments, uniquement s'il reste des unlinks non couverts par
    /// une preuve (`published > synced`). Capture AVANT, publication du stamp capturé APRÈS succès. `Ok(false)` : aucune I/O.
    pub fn sync_dir_barrier(&self) -> io::Result<bool> {
        if self.clock.published() <= self.clock.synced() {
            return Ok(false);
        }
        #[cfg(feature = "snapshot-fault-injection")]
        if EXPLICIT_BARRIER_FAIL
            .fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(io::Error::other("injected explicit barrier failure"));
        }
        #[cfg(feature = "snapshot-fault-injection")]
        hold_barrier(1);
        sync_dir_stamped(&self.dir, &self.clock)?;
        #[cfg(feature = "snapshot-fault-injection")]
        hold_barrier(2);
        Ok(true)
    }

    /// Segments WAL présents (longueur, identité physique), pour initialiser le registre après la récupération.
    pub fn segment_facts(&self) -> io::Result<Vec<SegmentFact>> {
        let mut out = Vec::new();
        for (first_seq, path) in list(&self.dir, "wal-", ".log")? {
            let m = fs::metadata(&path)?;
            out.push(SegmentFact { first_seq, len: m.len(), ident: ident_of(&m) });
        }
        Ok(out)
    }

    fn note_created(&mut self, first_seq: u64) {
        if self.track_events {
            let ident = fs::metadata(self.dir.join(segment_name(first_seq))).ok().as_ref().and_then(ident_of);
            self.events.push(SegEvent::Created { first_seq, ident });
        }
    }

    /// Unlink d'un segment WAL. Le stamp n'est attribué et publié qu'APRÈS le succès de l'unlink, par ce seul
    /// propriétaire de `&mut Wal` : l'ordre numérique des stamps est l'ordre effectif des suppressions.
    fn remove_segment(&mut self, first_seq: u64, path: &Path) -> io::Result<()> {
        let md = if self.track_events { fs::metadata(path).ok() } else { None };
        remove_file_inj(path)?;
        self.unlinks_done += 1;
        self.clock.publish(self.unlinks_done);
        if self.track_events {
            self.events.push(SegEvent::Unlinked {
                first_seq,
                stamp: self.unlinks_done,
                ident: md.as_ref().and_then(ident_of),
                len: md.as_ref().map(|m| m.len()),
            });
        }
        Ok(())
    }

    /// Octets du segment actif (en-tête compris).
    pub fn active_segment_bytes(&self) -> u64 {
        self.segment_bytes
    }

    /// Ancien segment synchronisé, puis nouveau segment créé et activé à `first_seq`. `self.file`,
    /// `segment_first_seq` et `segment_bytes` ne changent qu'après le succès complet de `create_segment`.
    fn rotate_segment(&mut self, first_seq: u64) -> io::Result<()> {
        self.sync()?;
        trace_op("sync_prev");
        self.file = create_segment(&self.dir, first_seq, Some(&self.clock))?;
        self.segment_first_seq = first_seq;
        self.segment_bytes = SEGMENT_MAGIC.len() as u64;
        self.rotations.append += 1;
        self.note_created(first_seq);
        Ok(())
    }

    /// Rotation de sécurité : avant d'attribuer les séquences du lot, si son ajout dépasserait le plafond.
    /// Un lot plus grand que le plafond est écrit seul dans un segment vide (exception bornée à un lot).
    fn rotate_if_over_hard(&mut self, first_seq: u64, batch_len: u64) -> io::Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let magic = SEGMENT_MAGIC.len() as u64;
        if self.segment_bytes + batch_len <= self.hard_bytes {
            return Ok(());
        }
        if self.segment_bytes > magic {
            let span = phase_trace::Span::start(phase_trace::HARD_ROTATE);
            self.rotate_segment(first_seq)?;
            span.finish();
            WAL_ROTATIONS_HARD.fetch_add(1, Relaxed);
        }
        if magic + batch_len > self.hard_bytes {
            WAL_OVERSIZE_BATCHES.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    /// Suppression des segments entièrement couverts par le snapshot `seq` (durable) et des anciens snapshots.
    /// Segment i supprimé ssi `first(i+1) <= seq+1` : jamais le segment actif, jamais un record `> seq`.
    fn remove_covered(&mut self, seq: u64) -> io::Result<()> {
        if self.retain_generations >= 2 && diag_mode() == 0 {
            return self.remove_covered_two_generations(seq);
        }
        let segments = list(&self.dir, "wal-", ".log")?;
        if diag_mode() == 0 {
            for pair in segments.windows(2) {
                if pair[1].0 <= seq + 1 {
                    self.remove_segment(pair[0].0, &pair[0].1)?;
                }
            }
        } else {
            // Diagnostic : jamais de suppression de segment WAL ; le volume est borné (arrêt contrôlé du shard).
            #[cfg(feature = "diag-publish")]
            {
                let total: u64 = segments.iter().filter_map(|(_, p)| fs::metadata(p).ok()).map(|m| m.len()).sum();
                if total > diagpub::wal_cap_bytes() {
                    return Err(io::Error::other(format!("diagnostic : plafond WAL dépassé ({total} octets)")));
                }
            }
        }
        for (s, path) in list(&self.dir, "snap-", ".snap")? {
            if s < seq {
                remove_file_inj(&path)?;
            }
        }
        Ok(())
    }

    /// C1 : conserve le snapshot `seq` (confirmé durable) et la génération précédente `prev`. Les snapshots de
    /// seq > `seq` (publiés mais non confirmés) ne sont jamais touchés. Un `sync_dir` réussi pour `seq` rend aussi
    /// durable toute entrée antérieure du répertoire, donc `prev` est durable. Ordre : anciens snapshots, puis
    /// segments couverts par `prev` ; à chaque étape la chaîne depuis `prev` (et celle depuis `seq`) reste complète.
    fn remove_covered_two_generations(&mut self, seq: u64) -> io::Result<()> {
        let snaps = list(&self.dir, "snap-", ".snap")?;
        let prev = snaps.iter().map(|(s, _)| *s).filter(|s| *s < seq).max();
        let boundary = prev.unwrap_or(seq);
        for (s, path) in &snaps {
            if *s < boundary {
                remove_file_inj(path)?;
            }
        }
        let segments = list(&self.dir, "wal-", ".log")?;
        for pair in segments.windows(2) {
            if pair[1].0 <= boundary + 1 {
                self.remove_segment(pair[0].0, &pair[0].1)?;
            }
        }
        Ok(())
    }

    /// Récupération : achève le nettoyage interrompu par un arrêt entre la durabilité du snapshot et `remove_covered`.
    /// Une génération uniquement (le mode 2 générations conserve son invariant « aucun nettoyage sans confirmation »).
    /// Seuls les segments initiaux dont la borne haute est PROUVÉE `<= snapshot_seq` par le contenu (`classify_segment`
    /// = `Skippable`) sont supprimés ; jamais le dernier, aucun snapshot, aucun record écrit. `sync_dir` AVANT rend
    /// durable l'entrée du snapshot ; `sync_dir` APRÈS rend durables les unlinks. Idempotent.
    fn finish_covered_cleanup(&mut self, max_payload: usize) -> io::Result<()> {
        let seq = self.snapshot_seq;
        if seq == 0 || diag_mode() != 0 || self.retain_generations >= 2 {
            return Ok(());
        }
        let segments = list(&self.dir, "wal-", ".log")?;
        let mut doomed = Vec::new();
        for i in 0..segments.len().saturating_sub(1) {
            let data = fs::read(&segments[i].1)?;
            if classify_segment(&segments, i, Some(&data), seq, self.shard_id, max_payload) != SegClass::Skippable {
                break;
            }
            doomed.push(i);
        }
        if doomed.is_empty() {
            return Ok(());
        }
        sync_dir(&self.dir)?;
        for i in doomed {
            self.remove_segment(segments[i].0, &segments[i].1)?;
        }
        sync_dir_stamped(&self.dir, &self.clock)
    }

    /// C1c : borne de séquence qu'utiliserait `remove_covered` après un nouveau snapshot, estimée de façon conservatrice
    /// (une borne trop basse ne fait que sous-estimer les segments supprimables). `None` : aucune suppression
    /// (mode diagnostic). Une génération : la séquence du nouveau snapshot, au moins `last_seq` ; deux générations :
    /// le snapshot précédent, ou le nouveau s'il n'y en a pas.
    pub fn reclaim_bound(&self) -> Option<u64> {
        if diag_mode() != 0 {
            return None;
        }
        if self.retain_generations >= 2 && self.snapshot_seq > 0 {
            return Some(self.snapshot_seq);
        }
        Some(self.last_seq())
    }

    /// R_2 : borne après deux snapshots supplémentaires (S2 puis S3). Avec deux générations et un snapshot existant,
    /// S3 aurait pour borne S2, dont la séquence est au moins `last_seq` actuel ; sinon identique à `reclaim_bound`.
    pub fn reclaim_bound_two_steps(&self) -> Option<u64> {
        if diag_mode() != 0 {
            return None;
        }
        Some(self.last_seq())
    }

    /// Séquence du dernier snapshot dont la publication a été confirmée (`snapshot_finish`).
    pub fn durable_snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    pub fn sync(&mut self) -> io::Result<()> {
        hold_sync(self.shard_id);
        injected()?;
        #[cfg(feature = "levelc-fault")]
        let upto = self.next_seq - 1;
        #[cfg(feature = "levelc-fault")]
        if self.unsynced {
            let hit = levelc::hit(self.shard_id, levelc::Op::Sync);
            levelc::record(self.shard_id, levelc::Ev::SyncCall { upto });
            if let Some((kind, phase)) = hit {
                levelc::record(self.shard_id, levelc::Ev::Fault { op: levelc::Op::Sync, kind, phase });
                if phase == levelc::Phase::AfterFull {
                    let _ = self.file.sync_data();
                }
                levelc::record(self.shard_id, levelc::Ev::SyncRet { upto, performed: phase == levelc::Phase::AfterFull, ok: false });
                return Err(levelc::error(kind));
            }
            let r = self.file.sync_data();
            levelc::record(self.shard_id, levelc::Ev::SyncRet { upto, performed: true, ok: r.is_ok() });
            r?;
            self.unsynced = false;
            return Ok(());
        }
        if self.unsynced {
            let sev = phase_trace::sev_start();
            self.file.sync_data()?;
            phase_trace::sev_end(2, self.shard_id, sev);
            self.unsynced = false;
        }
        Ok(())
    }

    /// Début d'un snapshot publié par un worker : synchronise le WAL jusqu'à la frontière puis la fixe.
    /// `None` si l'état courant est déjà couvert par le dernier snapshot. Un seul snapshot à la fois par WAL.
    /// `upto` est le dernier seq écrit au moment où l'état du snapshot a été reçu par le writer : un état
    /// encodé plus tôt ne couvre jamais les records ajoutés depuis (cas d'un snapshot mis en attente).
    pub fn snapshot_begin(&mut self, upto: u64) -> io::Result<Option<SnapshotJob>> {
        let span = phase_trace::Span::start(phase_trace::BEGIN_TOTAL);
        let mut lap = phase_trace::Lap::start();
        self.sync()?;
        lap.lap(phase_trace::BEGIN_SYNC);
        let seq = upto.min(self.last_seq());
        if seq <= self.snapshot_seq {
            span.finish();
            return Ok(None);
        }
        span.finish();
        Ok(Some(SnapshotJob { dir: self.dir.clone(), shard_id: self.shard_id, seq, clock: self.clock.clone() }))
    }

    /// Fin d'un snapshot dont `publish` a réussi : rotation du segment actif puis suppression des segments
    /// entièrement couverts. Les records écrits après la frontière restent dans leur segment tant que
    /// le snapshot suivant ne les couvre pas.
    pub fn snapshot_finish(&mut self, seq: u64) -> io::Result<()> {
        // Seuil de rotation (E9-B6G) : sans seuil, rotation à chaque snapshot finalisé (comportement historique).
        let span = phase_trace::Span::start(phase_trace::FIN_TOTAL);
        let mut lap = phase_trace::Lap::start();
        boundary(5)?;
        let new_first = self.next_seq;
        if new_first != self.segment_first_seq && self.rotation_due() {
            // Les records écrits après la frontière sont synchronisés avant d'abandonner le segment.
            self.sync()?;
            lap.lap(phase_trace::FIN_SYNC);
            let rot = phase_trace::rot_start();
            self.file = create_segment(&self.dir, new_first, Some(&self.clock))?;
            self.segment_first_seq = new_first;
            self.segment_bytes = SEGMENT_MAGIC.len() as u64;
            WAL_ROTATIONS_SNAPSHOT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.rotations.snapshot += 1;
            self.note_created(new_first);
            lap.lap(phase_trace::FIN_ROTATE);
            phase_trace::rot_end(self.shard_id, rot);
        }
        boundary(6)?;
        self.remove_covered(seq)?;
        lap.lap(phase_trace::FIN_CLEANUP);
        self.snapshot_seq = seq;
        self.since_snapshot = self.last_seq().saturating_sub(seq);
        span.finish();
        Ok(())
    }

    /// Écrit un snapshot de l'état courant (tous les enregistrements déjà ajoutés y sont inclus),
    /// ouvre un nouveau segment puis supprime l'historique devenu inutile.
    pub fn snapshot(&mut self, state: &[u8]) -> io::Result<()> {
        if diag_mode() != 0 {
            return Err(io::Error::other("diagnostic : le snapshot synchrone n'est pas pris en charge (worker requis)"));
        }
        let delay = snapshot_delay_ms();
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
        let span = phase_trace::Span::start(phase_trace::OLD_TOTAL);
        let mut lap = phase_trace::Lap::start();
        let mut timer = SnapTimer::start();
        self.sync()?;
        timer.lap(0);
        lap.lap(phase_trace::BEGIN_SYNC);
        let seq = self.last_seq();
        if seq == self.snapshot_seq {
            span.finish();
            return Ok(());
        }
        let mut head = Vec::with_capacity(32);
        head.extend_from_slice(SNAPSHOT_MAGIC);
        head.extend_from_slice(&self.shard_id.to_le_bytes());
        head.extend_from_slice(&seq.to_le_bytes());
        head.extend_from_slice(&(state.len() as u64).to_le_bytes());
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&head);
        hasher.update(state);
        let crc = hasher.finalize();

        let tmp = self.dir.join(format!("{}.tmp", snapshot_name(seq)));
        let mut f = File::create(&tmp)?;
        // Même contenu octet pour octet que l'ancien buffer unique, sans copie de `state`.
        f.write_all(&head)?;
        f.write_all(state)?;
        f.write_all(&crc.to_le_bytes())?;
        timer.lap(1);
        lap.lap(phase_trace::PUB_WRITE);
        boundary(2)?;
        f.sync_all()?;
        timer.lap(2);
        lap.lap(phase_trace::PUB_SYNC);
        fs::rename(&tmp, self.dir.join(snapshot_name(seq)))?;
        timer.lap(3);
        lap.lap(phase_trace::PUB_RENAME);
        boundary(9)?;
        sync_dir_stamped(&self.dir, &self.clock)?;
        timer.lap(4);
        lap.lap(phase_trace::PUB_DIRSYNC);

        let new_first = seq + 1;
        if new_first != self.segment_first_seq && self.rotation_due() {
            self.file = create_segment(&self.dir, new_first, Some(&self.clock))?;
            self.segment_first_seq = new_first;
            self.segment_bytes = SEGMENT_MAGIC.len() as u64;
            WAL_ROTATIONS_SNAPSHOT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.rotations.snapshot += 1;
            self.note_created(new_first);
        }
        timer.lap(5);
        lap.lap(phase_trace::FIN_ROTATE);
        boundary(10)?; // snapshot durable et segment tourné ; aucun segment encore supprimé (tests SIGKILL, chemin synchrone)
        self.remove_covered(seq)?;
        timer.lap(6);
        lap.lap(phase_trace::FIN_CLEANUP);
        timer.finish(self.shard_id);
        self.snapshot_seq = seq;
        self.since_snapshot = 0;
        span.finish();
        Ok(())
    }
}

/// AN-C-WAL-02 : le nom définitif n'est publié qu'une fois l'en-tête complet et synchronisé.
/// Séquence : création exclusive du temporaire, en-tête, `sync_all`, `hard_link` vers le nom définitif (jamais
/// d'écrasement : `EEXIST`), suppression du temporaire, `sync_dir`. Aucun repli vers `rename`. Après une erreur, tout
/// fichier dont l'état est indéterminé est conservé ; seul un `EEXIST` de `link` (aucun effet) supprime le temporaire
/// créé par cet appel.
fn create_segment(dir: &Path, first_seq: u64, clock: Option<&DirSyncClock>) -> io::Result<File> {
    let mut lap = phase_trace::Lap::start();
    let path = dir.join(segment_name(first_seq));
    let tmp = dir.join(segment_init_name(first_seq));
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
    f.write_all(SEGMENT_MAGIC)?;
    trace_op("write_header");
    lap.lap(phase_trace::SEG_CREATE);
    rot_boundary(7)?;
    f.sync_all()?;
    trace_op("sync_file");
    lap.lap(phase_trace::SEG_SYNC);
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
    lap.lap(phase_trace::SEG_DIRSYNC);
    drop(f);
    let f = OpenOptions::new().append(true).open(path)?;
    lap.lap(phase_trace::SEG_REOPEN);
    trace_op("ok");
    Ok(f)
}

/// Vrai si `tmp` est, par périphérique et inode, le fichier que cet appel vient de créer (et lui seul).
fn same_regular_file(f: &File, tmp: &Path) -> bool {
    let (Ok(a), Ok(b)) = (f.metadata(), fs::symlink_metadata(tmp)) else { return false };
    b.file_type().is_file() && ident_of(&a).is_some() && ident_of(&a) == ident_of(&b) && nlink_of(&b) == 1
}

#[cfg(unix)]
fn nlink_of(m: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    m.nlink()
}
#[cfg(not(unix))]
fn nlink_of(_: &fs::Metadata) -> u64 {
    1
}

/// Un temporaire d'initialisation de même `first_seq` ne peut être supprimé que si TOUTES les conditions sont prouvées :
/// nom réservé au protocole (`.log.init`) et dérivé de la génération attendue ; fichier régulier (pas de lien
/// symbolique) ; aucun autre lien physique (pas de jumeau d'un segment publié) ; aucun segment définitif de même nom ;
/// contenu = préfixe exact de l'en-tête (le protocole n'écrit que l'en-tête avant publication : aucune donnée métier
/// possible). Le propriétaire unique est garanti par le verrou du répertoire de données et un seul `Wal` par shard.
/// Sinon : conservation et refus (`AlreadyExists`).
fn reclaim_init_temp(tmp: &Path, fin: &Path) -> io::Result<()> {
    let refuse = |why: &str| io::Error::new(io::ErrorKind::AlreadyExists, format!("residual segment init file {} kept: {why}", tmp.display()));
    let md = fs::symlink_metadata(tmp)?;
    if !md.file_type().is_file() {
        return Err(refuse("not a regular file"));
    }
    if nlink_of(&md) != 1 {
        return Err(refuse("other hard links exist (published twin or foreign alias)"));
    }
    match fs::symlink_metadata(fin) {
        Ok(_) => return Err(refuse("a definitive segment of the same name exists")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if md.len() > SEGMENT_MAGIC.len() as u64 {
        return Err(refuse("longer than the segment header"));
    }
    if !SEGMENT_MAGIC.starts_with(&fs::read(tmp)?) {
        return Err(refuse("content is not an exact prefix of the segment header"));
    }
    fs::remove_file(tmp)
}

struct ParsedSegment {
    records: Vec<(u64, Record)>,
    valid_len: usize,
    torn: bool,
}

fn parse_segment(
    data: &[u8],
    shard_id: u16,
    _is_last: bool,
    max_payload: usize,
    name: &str,
) -> Result<ParsedSegment, StorageError> {
    if data.len() < SEGMENT_MAGIC.len() {
        // Q-C10 : un segment créé puis interrompu et un segment utilisé puis tronqué sont indiscernables ; refus conservatif.
        return corrupt(format!("{name}: truncated segment header ({} bytes), repair not proven safe", data.len()));
    }
    if &data[..8] != SEGMENT_MAGIC {
        return corrupt(format!("{name}: bad segment header"));
    }
    let mut off = SEGMENT_MAGIC.len();
    let mut records = Vec::new();
    while off < data.len() {
        let rest = &data[off..];
        if rest.len() < RECORD_HEADER_LEN {
            return corrupt(format!("{name}: incomplete record header at offset {off} ({} bytes), repair not proven safe", rest.len()));
        }
        let len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
        if len > max_payload {
            return corrupt(format!("{name}: implausible record length {len} at offset {off}"));
        }
        let total = RECORD_HEADER_LEN + len + CRC_LEN;
        if rest.len() < total {
            return corrupt(format!("{name}: incomplete record at offset {off} (need {total}, have {}), repair not proven safe", rest.len()));
        }
        let crc = u32::from_le_bytes(rest[total - CRC_LEN..total].try_into().unwrap());
        if crc32fast::hash(&rest[..total - CRC_LEN]) != crc {
            return corrupt(format!("{name}: checksum mismatch at offset {off}"));
        }
        let (version, rtype) = (rest[4], rest[5]);
        let shard = u16::from_le_bytes(rest[6..8].try_into().unwrap());
        let seq = u64::from_le_bytes(rest[8..16].try_into().unwrap());
        let job_id = u128::from_le_bytes(rest[16..32].try_into().unwrap());
        if version != RECORD_VERSION {
            return corrupt(format!("{name}: unsupported record version {version}"));
        }
        if shard != shard_id {
            return corrupt(format!("{name}: record for shard {shard} found in shard {shard_id}"));
        }
        let rec = Record::decode(rtype, job_id, &rest[RECORD_HEADER_LEN..RECORD_HEADER_LEN + len])
            .map_err(|e| StorageError::Corrupt(format!("{name}: {e}")))?;
        records.push((seq, rec));
        off += total;
    }
    Ok(ParsedSegment { records, valid_len: off, torn: false })
}

fn read_snapshot(path: &Path, shard_id: u16) -> Result<(u64, Vec<u8>), StorageError> {
    let data = fs::read(path)?;
    let name = path.display();
    if data.len() < 8 + 2 + 8 + 8 + CRC_LEN || &data[..8] != SNAPSHOT_MAGIC {
        return corrupt(format!("{name}: bad snapshot header"));
    }
    let (body, crc) = data.split_at(data.len() - CRC_LEN);
    if crc32fast::hash(body) != u32::from_le_bytes(crc.try_into().unwrap()) {
        return corrupt(format!("{name}: snapshot checksum mismatch"));
    }
    if u16::from_le_bytes(body[8..10].try_into().unwrap()) != shard_id {
        return corrupt(format!("{name}: snapshot belongs to another shard"));
    }
    let seq = u64::from_le_bytes(body[10..18].try_into().unwrap());
    let len = u64::from_le_bytes(body[18..26].try_into().unwrap()) as usize;
    if body.len() != 26 + len {
        return corrupt(format!("{name}: snapshot length mismatch"));
    }
    Ok((seq, body[26..].to_vec()))
}

/// Récupère l'état d'un shard : dernier snapshot valide, puis replay des enregistrements WAL valides.
/// Retourne le shard (journalisation activée) et le WAL prêt à recevoir de nouvelles écritures.
///
/// C2.1 / AD-5 : le shard rendu est un état **reconstruit non opérationnel** (aucune incarnation établie) : `claim`,
/// `ack`, `nack` et `extend_lease` sont refusés (`Internal`, `shard_not_operational`) avant tout effet, jusqu'à une
/// transition explicite `Shard::set_incarnation(>= 1)`. Le moteur passe par `recover_shard_durable`, qui établit
/// durablement l'incarnation.
///
/// G3 (rupture de compatibilité volontaire, `docs/INCARNATION.md`) : en mode durable (`balanced`, `strict`), ce shard de récupération
/// refuse aussi `push` et `cancel` (`shard_not_established`) avant tout effet ; seul un shard établi par `recover_shard_durable` admet des
/// mutations métier. En mode `memory`, `push` et `cancel` restent acceptés (`claim`, `ack`, `nack`, `extend_lease` restent refusés).
pub fn recover_shard(dir: &Path, shard_id: u16, cfg: Arc<Config>) -> Result<(Shard, Wal), StorageError> {
    recover_shard_at(dir, shard_id, cfg, solid_engine_core::now_ms())
}

/// Comme `recover_shard`, avec l'instant de fin de récupération (ms UTC) fourni par l'appelant :
/// il pilote l'invalidation des réservations et la purge des jobs terminés. Les tests l'utilisent
/// avec une horloge virtuelle ; la production passe par `recover_shard` et l'horloge murale.
pub fn recover_shard_at(dir: &Path, shard_id: u16, cfg: Arc<Config>, now: u64) -> Result<(Shard, Wal), StorageError> {
    // Repli sur la génération précédente après échec de décodage : réservé à la rétention C1 (2 générations).
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_with(dir, shard_id, cfg, now, two_generations, two_generations && !test_skip_disabled())
}

/// Banc A/B uniquement (feature `snapshot-fault-injection`) : `SOLID_ENGINE_TEST_WAL_SKIP=0` désactive S4-B
/// en conservant deux générations. Sans la feature : toujours faux, aucun réglage de production.
#[cfg(feature = "snapshot-fault-injection")]
fn test_skip_disabled() -> bool {
    std::env::var("SOLID_ENGINE_TEST_WAL_SKIP").is_ok_and(|v| v == "0")
}

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn test_skip_disabled() -> bool {
    false
}

/// Classe d'un segment WAL pour la génération de snapshot sélectionnée (S4-B3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SegClass {
    /// Borne haute démontrée `<= snapshot_seq` : aucun record nécessaire ; non lu.
    Skippable,
    /// Peut contenir des records `> snapshot_seq` : validation stricte.
    Required,
    /// Borne non démontrée (nom ou structure incohérents) : validation stricte.
    Unknown,
}

/// Parcours structurel d'un segment (longueurs et séquences, sans CRC ni décodage) : `(premier, dernier)` seq.
/// `None` au moindre doute : magie, shard, longueur hors bornes, séquences non consécutives, record tronqué, segment vide.
fn walk_segment_bounds(data: &[u8], shard_id: u16, max_payload: usize) -> Option<(u64, u64)> {
    if data.len() < SEGMENT_MAGIC.len() || &data[..SEGMENT_MAGIC.len()] != SEGMENT_MAGIC {
        return None;
    }
    let (mut off, mut first, mut prev) = (SEGMENT_MAGIC.len(), None::<u64>, 0u64);
    while off < data.len() {
        let hdr = data.get(off..off.checked_add(RECORD_HEADER_LEN)?)?;
        let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        if len > max_payload || u16::from_le_bytes(hdr[6..8].try_into().unwrap()) != shard_id {
            return None;
        }
        let seq = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        match first {
            None => first = Some(seq),
            Some(_) if prev.checked_add(1) != Some(seq) => return None,
            _ => {}
        }
        prev = seq;
        off = off.checked_add(RECORD_HEADER_LEN + len + CRC_LEN)?;
        if off > data.len() {
            return None;
        }
    }
    first.map(|f| (f, prev))
}

/// Seq du premier record d'un segment, lu dans son seul en-tête.
fn segment_first_record_seq(path: &Path, shard_id: u16) -> Option<u64> {
    use std::io::Read;
    let mut buf = [0u8; 8 + RECORD_HEADER_LEN];
    File::open(path).ok()?.read_exact(&mut buf).ok()?;
    if &buf[..8] != SEGMENT_MAGIC || u16::from_le_bytes(buf[14..16].try_into().unwrap()) != shard_id {
        return None;
    }
    Some(u64::from_le_bytes(buf[16..24].try_into().unwrap()))
}

/// Un segment n'est `Skippable` que si sa borne haute (`first(successeur) - 1`) est démontrée par la rotation ET par
/// le contenu : premier record du segment et du successeur conformes à leur nom, parcours structurel exactement
/// `first ..= first(successeur) - 1`. Le dernier segment n'est jamais ignoré. Toute incertitude : `Unknown`.
fn classify_segment(segments: &[(u64, PathBuf)], i: usize, data: Option<&[u8]>, snapshot_seq: u64, shard_id: u16, max_payload: usize) -> SegClass {
    let Some((succ_first, succ_path)) = segments.get(i + 1) else { return SegClass::Required };
    let Some(bound) = succ_first.checked_sub(1) else { return SegClass::Unknown };
    if bound > snapshot_seq {
        return SegClass::Required;
    }
    let first = segments[i].0;
    let proven = data.and_then(|d| walk_segment_bounds(d, shard_id, max_payload)) == Some((first, bound))
        && segment_first_record_seq(&segments[i].1, shard_id) == Some(first)
        && segment_first_record_seq(succ_path, shard_id) == Some(*succ_first);
    if proven {
        SegClass::Skippable
    } else {
        SegClass::Unknown
    }
}

/// `skip_unneeded` (S4-B3, C1 deux générations) : les segments classés `Skippable` pour la génération retenue ne sont
/// pas parsés ; une corruption de leur payload n'y est donc détectée qu'au repli sur une génération qui en a besoin.
/// `decode_fallback` : un snapshot au CRC valide mais dont l'état est indécodable (erreur structurelle) est écarté
/// au profit de la génération précédente ; sinon l'échec est explicite. Les erreurs d'I/O ne déclenchent jamais de repli,
/// et la chaîne WAL de la génération retenue est de toute façon vérifiée (sinon échec avec tous les diagnostics).
pub(crate) fn recover_shard_with(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    now: u64,
    decode_fallback: bool,
    skip_unneeded: bool,
) -> Result<(Shard, Wal), StorageError> {
    recover_shard_impl(dir, shard_id, cfg, now, decode_fallback, skip_unneeded, None, None)
}

/// Comme `recover_shard_at`, avec un validateur de références Exact (registre CHANNELS déjà ouvert).
pub fn recover_shard_exact_at(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    now: u64,
    validator: ExactValidator,
) -> Result<(Shard, Wal), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_impl(dir, shard_id, cfg, now, two_generations, two_generations && !test_skip_disabled(), None, Some(validator))
}

/// Comme `recover_shard_durable`, avec un validateur de références Exact.
pub fn recover_shard_durable_exact(
    auth: &solid_engine_core::incarnation::DirAuthority,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    validator: ExactValidator,
) -> Result<(Shard, Wal), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_impl(dir, shard_id, cfg, solid_engine_core::now_ms(), two_generations, two_generations && !test_skip_disabled(), Some(auth), Some(validator))
}

/// Chemin du moteur (AD-5) : comme `recover_shard`, mais établit durablement l'incarnation du shard (fichier
/// `INCARNATION`) après la lecture de l'état et avant toute écriture de récupération. Le shard retourné porte une
/// incarnation >= 1 ; toute erreur laisse le shard fermé.
pub fn recover_shard_durable(
    auth: &solid_engine_core::incarnation::DirAuthority,
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
) -> Result<(Shard, Wal), StorageError> {
    let two_generations = retain_generations_from_env()? >= 2;
    recover_shard_impl(dir, shard_id, cfg, solid_engine_core::now_ms(), two_generations, two_generations && !test_skip_disabled(), Some(auth), None)
}

#[allow(clippy::too_many_arguments)]
fn recover_shard_impl(
    dir: &Path,
    shard_id: u16,
    cfg: Arc<Config>,
    now: u64,
    decode_fallback: bool,
    skip_unneeded: bool,
    authority: Option<&solid_engine_core::incarnation::DirAuthority>,
    exact_validator: Option<ExactValidator>,
) -> Result<(Shard, Wal), StorageError> {
    fs::create_dir_all(dir)?;
    // Borne structurelle d'un record, indépendante de la configuration courante : la compatibilité des payloads avec
    // `max_payload_bytes` est jugée sur l'état final récupéré (ci-dessous), pas par record (D862/D863).
    let max_payload = solid_engine_core::config::MAX_CLAIM_RESPONSE_MAX_BYTES + 4096;
    let configured_max = cfg.limits.max_payload_bytes;

    let mut chosen: Option<(u64, Shard)> = None;
    let mut snapshot_errors = Vec::new();
    for (_, path) in list(dir, "snap-", ".snap")?.into_iter().rev() {
        match read_snapshot(&path, shard_id) {
            // Chaque tentative part d'un état vierge : `from_snapshot` construit un nouveau shard.
            Ok((seq, data)) => match Shard::from_snapshot(shard_id, cfg.clone(), &data) {
                Ok(sh) => {
                    chosen = Some((seq, sh));
                    break;
                }
                Err(e) if decode_fallback => snapshot_errors.push(format!("{}: snapshot state: {e}", path.display())),
                Err(e) => return Err(StorageError::Corrupt(format!("snapshot state: {e}"))),
            },
            Err(StorageError::Corrupt(m)) => snapshot_errors.push(m),
            Err(e) => return Err(e),
        }
    }
    let snapshot_seq = chosen.as_ref().map_or(0, |s| s.0);
    let skipped = if snapshot_errors.is_empty() { String::new() } else { format!(" [snapshots écartés: {}]", snapshot_errors.join("; ")) };
    let mut shard = match chosen {
        Some((_, sh)) => sh,
        None => Shard::new(shard_id, cfg.clone()),
    };
    // G3-b2-R1 : lie le shard au répertoire et à l'autorité de CETTE récupération avant tout rejeu.
    if let Some(auth) = authority {
        incarnation::bind_recovery(auth, dir, &mut shard).map_err(|e| match e {
            incarnation::EstablishError::Io(e) => StorageError::Io(e),
            incarnation::EstablishError::Corrupt(m) => StorageError::Corrupt(m),
        })?;
    }
    // Références Exact du snapshot (jobs actifs et traces terminales) : chacune doit être publiée dans CHANNELS.
    for c in shard.exact_channels() {
        if !exact_validator.as_ref().is_some_and(|v| v(c)) {
            return corrupt(format!("snapshot: {}", exact_refused(c)));
        }
    }

    let segments = list(dir, "wal-", ".log")?;
    let mut expected = snapshot_seq + 1;
    let mut last_valid: Option<(PathBuf, usize, u64, bool)> = None;
    // Compteurs de récupération (hors chemin ACK) : classes, octets parcourus par le walk, temps de classification.
    let (mut n_skip, mut n_req, mut n_unk, mut walk_bytes, mut classify_ns) = (0u32, 0u32, 0u32, 0u64, 0u128);
    let t_replay = Instant::now();
    for (i, (first, path)) in segments.iter().enumerate() {
        let is_last = i + 1 == segments.len();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let data = fs::read(path)?;
        if skip_unneeded {
            let t = Instant::now();
            let class = classify_segment(&segments, i, Some(&data), snapshot_seq, shard_id, max_payload);
            classify_ns += t.elapsed().as_nanos();
            match class {
                SegClass::Skippable => {
                    n_skip += 1;
                    walk_bytes += data.len() as u64;
                    continue;
                }
                SegClass::Required => n_req += 1,
                SegClass::Unknown => {
                    n_unk += 1;
                    walk_bytes += data.len() as u64;
                }
            }
        }
        let parsed = parse_segment(&data, shard_id, is_last, max_payload, &name)?;
        for (seq, rec) in &parsed.records {
            if *seq < expected {
                continue; // déjà inclus dans le snapshot
            }
            if *seq != expected {
                return corrupt(format!("{name}: sequence gap (expected {expected}, found {seq}){skipped}"));
            }
            if let Record::PushExact { channel, .. } = rec {
                if !exact_validator.as_ref().is_some_and(|v| v(*channel)) {
                    return corrupt(format!("{name}: sequence {seq}: {}", exact_refused(*channel)));
                }
            }
            // Incohérence nécessaire : ouverture refusée, WAL et snapshot intacts (aucune réparation destructive).
            if let Err(e) = shard.apply(rec) {
                return corrupt(format!("{name}: replay refused at sequence {seq}: {e}{skipped}"));
            }
            expected += 1;
        }
        if is_last {
            last_valid = Some((path.clone(), parsed.valid_len, *first, parsed.torn));
        }
    }
    #[cfg(feature = "snapshot-fault-injection")]
    eprintln!(
        "wal_recovery shard={shard_id} skip={} segments={} skippable={n_skip} required={n_req} unknown={n_unk} walk_bytes={walk_bytes} classify_us={} replay_us={} snapshot_seq={snapshot_seq}",
        skip_unneeded as u8,
        segments.len(),
        classify_ns / 1000,
        t_replay.elapsed().as_micros()
    );
    #[cfg(not(feature = "snapshot-fault-injection"))]
    let _ = (n_skip, n_req, n_unk, walk_bytes, classify_ns, t_replay);
    // Un snapshot corrompu n'est toléré que si le WAL restant couvre tout l'historique nécessaire.
    match segments.first() {
        Some((first, _)) if *first > snapshot_seq + 1 => {
            return corrupt(format!("WAL starts at sequence {first} but recovery needs {}{skipped}", snapshot_seq + 1))
        }
        None if !snapshot_errors.is_empty() => {
            return corrupt(format!("no valid snapshot: {}", snapshot_errors.join("; ")))
        }
        _ => {}
    }

    // D862 : refus avant toute écriture de récupération et avant toute admission métier. Aucune donnée n'est modifiée.
    if let Some((job_id, size)) = shard.largest_job_payload() {
        if size > configured_max {
            return Err(StorageError::ConfigIncompatible(format!(
                "shard {shard_id}: job {job_id} retains a payload of {size} bytes > limits.max_payload_bytes = {configured_max} (recovered from snapshot seq {snapshot_seq} + WAL up to seq {}); restore a compatible configuration (>= {size})",
                expected - 1
            )));
        }
    }

    // AD-5 / E.3 : l'état est lu et validé ; l'incarnation est établie durablement avant la moindre écriture de
    // récupération (nettoyage des .tmp, réparation de queue, ouverture du WAL, invalidation des réservations).
    if let Some(auth) = authority {
        let (grant, origin) = incarnation::establish(auth, dir, &shard).map_err(|e| match e {
            incarnation::EstablishError::Io(e) => StorageError::Io(e),
            incarnation::EstablishError::Corrupt(m) => StorageError::Corrupt(m),
        })?;
        // Preuve durable publiée (fichier synchronisé) : l'autorité n'a pu être construite qu'au sein de `establish` (crate core).
        let inc = grant.incarnation();
        shard
            .establish_incarnation(grant)
            .map_err(|e| StorageError::Corrupt(format!("shard {shard_id}: incarnation non établie ({e:?})")))?;
        eprintln!("shard {shard_id}: incarnation {inc} établie durablement ({origin:?})");
    } else {
        shard.mark_recovered_only();
    }
    // Les `.tmp` sont des snapshots interrompus : ils n'ont jamais été visibles.
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "tmp") {
            fs::remove_file(path)?;
        }
    }

    let (file, segment_first_seq, segment_bytes) = match last_valid {
        Some((path, valid_len, first, torn)) => {
            if torn {
                let f = OpenOptions::new().write(true).open(&path)?;
                if valid_len < SEGMENT_MAGIC.len() {
                    f.set_len(0)?;
                    (&f).write_all(SEGMENT_MAGIC)?;
                } else {
                    f.set_len(valid_len as u64)?;
                }
                f.sync_all()?;
            }
            let bytes = valid_len.max(SEGMENT_MAGIC.len()) as u64;
            (OpenOptions::new().append(true).open(path)?, first, bytes)
        }
        None => (create_segment(dir, expected, None)?, expected, SEGMENT_MAGIC.len() as u64),
    };
    let (rotate_bytes, hard_bytes) = rotation_from_env();
    let retain_generations = retain_generations_from_env()?;
    let mut wal = Wal {
        exact_validator,
        dir: dir.to_path_buf(),
        shard_id,
        file,
        segment_first_seq,
        next_seq: expected,
        snapshot_seq,
        since_snapshot: expected - 1 - snapshot_seq,
        unsynced: false,
        segment_bytes,
        rotate_bytes,
        hard_bytes,
        retain_generations,
        rotations: WalRotations::default(),
        gen: WAL_GEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        clock: Arc::new(DirSyncClock::new()),
        unlinks_done: 0,
        track_events: false,
        events: Vec::new(),
    };

    // Invalidation durable des réservations de l'ancienne incarnation avant toute attribution.
    shard.set_logging(true);
    shard.finish_recovery(now);
    let records = shard.take_log();
    wal.append(&records)?;
    wal.sync()?;
    // Le nettoyage est facultatif : un échec laisse les segments en place (rejoué au prochain démarrage).
    if snapshot_errors.is_empty() {
        if let Err(e) = wal.finish_covered_cleanup(max_payload) {
            eprintln!("wal shard {shard_id}: nettoyage des segments couverts reporté : {e}");
        }
    }
    Ok((shard, wal))
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_wal02;
#[cfg(test)]
mod tests_wd6;
