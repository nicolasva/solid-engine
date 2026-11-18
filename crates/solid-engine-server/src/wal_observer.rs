//! C2-T20-B1 : observateur passif de la propriété des octets WAL entre le shard et le writer.
//!
//! Aucune décision n'en dépend : désactivé par défaut (`SOLID_ENGINE_WAL_OBSERVER=1` ou `enable(true)`), il ne
//! refuse rien, ne modifie ni l'ordre ni la durabilité, et ne provoque aucun fail-stop. Une incohérence produit
//! un diagnostic (`Report::divergences`), jamais un changement de comportement.
//!
//! Chemin observé : flush (take_log) -> `WalMsg::{Append,Commit}` -> `Wal::append` -> `Wal::sync`.
//! Le writer traite son canal dans l'ordre : les lots scellés par le shard sont appariés en FIFO.
//! Aucune restitution sur erreur : tout lot incertain passe en `frozen` et n'en sort pas.
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

const SEGMENT_HEADER: u64 = 8;
static ENABLED: AtomicBool = AtomicBool::new(false);

#[inline]
pub fn on() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn enable(v: bool) {
    ENABLED.store(v, Ordering::Relaxed);
}

pub fn init_from_env() {
    if std::env::var("SOLID_ENGINE_WAL_OBSERVER").is_ok_and(|v| v != "0") {
        enable(true);
    }
}

#[derive(Default, Clone, Debug)]
struct ShardObs {
    next_batch: u64,
    queue: VecDeque<(u64, u64)>,
    base_bytes: u64,
    base_segments: u64,
    sealed: u64,
    in_writer: u64,
    physical: u64,
    frozen: u64,
    /// Octets de lots dont l'écriture a échoué : ils ont pu atteindre le fichier en tout ou partie.
    uncertain: u64,
    failed: bool,
    sync_errors: u64,
    sealed_batches: u64,
    /// Octets jamais scellés (shard déjà en échec au flush) : gelés d'emblée, sans passer par le writer.
    dropped_unsealed: u64,
}

fn table() -> &'static Mutex<HashMap<u16, ShardObs>> {
    static T: OnceLock<Mutex<HashMap<u16, ShardObs>>> = OnceLock::new();
    T.get_or_init(|| Mutex::new(HashMap::new()))
}

fn with<R>(shard: u16, f: impl FnOnce(&mut ShardObs) -> R) -> R {
    let mut t = table().lock().unwrap_or_else(|e| e.into_inner());
    f(t.entry(shard).or_default())
}

pub fn reset() {
    table().lock().unwrap_or_else(|e| e.into_inner()).clear();
}

fn scan(dir: &Path) -> (u64, u64) {
    let (mut bytes, mut n) = (0, 0);
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.starts_with("wal-") && name.ends_with(".log") {
                bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
                n += 1;
            }
        }
    }
    (bytes, n)
}

/// Démarrage ou redémarrage : la comptabilité est reconstruite depuis les fichiers, jamais remise à zéro.
pub fn rebase(shard: u16, dir: &Path) {
    let (bytes, n) = scan(dir);
    with(shard, |o| {
        *o = ShardObs { next_batch: o.next_batch, base_bytes: bytes, base_segments: n, physical: bytes, ..Default::default() };
    });
}

/// Shard : lot pris par `take_log`, avant l'envoi au writer (InLog -> InFlight). Renvoie l'identifiant du lot.
pub fn seal(shard: u16, bytes: u64) -> u64 {
    with(shard, |o| {
        o.next_batch += 1;
        let id = o.next_batch;
        o.queue.push_back((id, bytes));
        o.sealed += bytes;
        o.sealed_batches += 1;
        id
    })
}

/// Shard : l'envoi a échoué ou le shard est déjà en échec ; le lot n'atteindra jamais le writer.
pub fn dropped(shard: u16, bytes: u64, sealed_id: Option<u64>) {
    with(shard, |o| {
        match sealed_id {
            Some(id) => o.queue.retain(|(i, _)| *i != id),
            None => o.dropped_unsealed += bytes,
        }
        o.frozen += bytes;
        o.failed = true;
    })
}

fn pop(o: &mut ShardObs) -> u64 {
    o.queue.pop_front().map(|(_, b)| b).unwrap_or(0)
}

/// Writer : `Wal::append` réussi (InFlight -> InWriter) ; `write_all` seul, pas de durabilité.
pub fn append_ok(shard: u16) {
    with(shard, |o| {
        let b = pop(o);
        o.in_writer += b;
    })
}

/// Writer : `Wal::append` en erreur. Le lot est entièrement gelé et marqué incertain (écriture partielle possible).
pub fn append_err(shard: u16) {
    with(shard, |o| {
        let b = pop(o);
        o.frozen += b;
        o.uncertain += b;
        o.failed = true;
    })
}

/// Writer : message ignoré car un échec est déjà publié ; le lot n'a jamais été écrit.
pub fn skipped(shard: u16) {
    with(shard, |o| {
        let b = pop(o);
        o.frozen += b;
        o.failed = true;
    })
}

/// Writer : `Wal::sync` réussi. Sans effet après un échec (le timer de sync tourne même après fail-stop).
pub fn synced(shard: u16) {
    with(shard, |o| {
        if !o.failed {
            o.physical += o.in_writer;
            o.in_writer = 0;
        }
    })
}

/// Writer : `Wal::sync` en erreur. Rien n'est restitué ni promu.
pub fn sync_err(shard: u16) {
    with(shard, |o| {
        o.sync_errors += 1;
        o.failed = true;
    })
}

#[derive(Debug, Clone)]
pub struct Report {
    pub shard: u16,
    pub in_flight: u64,
    pub in_writer: u64,
    pub physical: u64,
    pub frozen: u64,
    pub uncertain: u64,
    pub sealed: u64,
    pub sealed_batches: u64,
    pub sync_errors: u64,
    pub failed: bool,
    pub file_bytes: u64,
    pub file_segments: u64,
    /// Octets attendus dans les fichiers : base + écrits (en writer ou durables) + 8 par segment créé.
    pub expected_min: u64,
    pub expected_max: u64,
    pub divergences: Vec<String>,
}

/// Compare la comptabilité aux longueurs logiques réelles (`metadata.len`) des segments WAL présents.
/// Valable tant qu'aucun snapshot ne supprime de segment depuis `rebase`.
pub fn reconcile(shard: u16, dir: &Path) -> Report {
    let (file_bytes, file_segments) = scan(dir);
    with(shard, |o| {
        let in_flight: u64 = o.queue.iter().map(|(_, b)| b).sum();
        let written = o.in_writer + o.physical.saturating_sub(o.base_bytes);
        let headers = SEGMENT_HEADER * file_segments.saturating_sub(o.base_segments);
        let expected_min = o.base_bytes + written + headers;
        let expected_max = expected_min + o.uncertain;
        let mut divergences = vec![];
        if o.sealed + o.dropped_unsealed != in_flight + o.in_writer + o.physical.saturating_sub(o.base_bytes) + o.frozen {
            divergences.push(format!(
                "conservation : scellé {} + jeté {} != in_flight {} + writer {} + durable {} + gelé {}",
                o.sealed,
                o.dropped_unsealed,
                in_flight,
                o.in_writer,
                o.physical.saturating_sub(o.base_bytes),
                o.frozen
            ));
        }
        if file_bytes < expected_min {
            divergences.push(format!("déficit : fichiers {file_bytes} < attendu {expected_min} (suppression ou troncature non observée)"));
        }
        if file_bytes > expected_max {
            divergences.push(format!("excédent : fichiers {file_bytes} > attendu max {expected_max} (octets non comptés)"));
        }
        Report {
            shard,
            in_flight,
            in_writer: o.in_writer,
            physical: o.physical,
            frozen: o.frozen,
            uncertain: o.uncertain,
            sealed: o.sealed,
            sealed_batches: o.sealed_batches,
            sync_errors: o.sync_errors,
            failed: o.failed,
            file_bytes,
            file_segments,
            expected_min,
            expected_max,
            divergences,
        }
    })
}
