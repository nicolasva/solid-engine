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
use std::path::{Path, PathBuf};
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
    // T20-B2 : obligations de lease, snapshots, suppressions (observation seule).
    dir: Option<PathBuf>,
    leases_now: u64,
    leases_max: u64,
    snap_started: u64,
    snap_state_max: u64,
    snap_published: u64,
    snap_file_max: u64,
    peak_total: u64,
    steady_total: u64,
    before_finish: HashMap<String, u64>,
    removed: Vec<(String, u64)>,
    finish_ok: u64,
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
        *o = ShardObs { next_batch: o.next_batch, base_bytes: bytes, base_segments: n, physical: bytes, dir: Some(dir.to_path_buf()), ..Default::default() };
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
/// Les segments supprimés par un snapshot (observés dans `removed`) sont retranchés de l'attendu.
pub fn reconcile(shard: u16, dir: &Path) -> Report {
    let (file_bytes, file_segments) = scan(dir);
    with(shard, |o| {
        let in_flight: u64 = o.queue.iter().map(|(_, b)| b).sum();
        let written = o.in_writer + o.physical.saturating_sub(o.base_bytes);
        // Segments retirés par les snapshots : leurs octets sortent de l'attendu, mais ils ont bien reçu un en-tête à leur création.
        let (rm_n, rm_bytes) = o.removed.iter().filter(|(n, _)| n.starts_with("wal-")).fold((0u64, 0u64), |(c, b), (_, v)| (c + 1, b + v));
        let created = (file_segments + rm_n).saturating_sub(o.base_segments);
        let headers = SEGMENT_HEADER * created;
        let expected_min = (o.base_bytes + written + headers).saturating_sub(rm_bytes);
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

/// Tous les fichiers de persistance d'un shard : segments, snapshots publiés et `.tmp` résiduels, avec leur longueur logique.
pub fn files(dir: &Path) -> HashMap<String, u64> {
    let mut m = HashMap::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            // Les `.log.init` (temporaires d'initialisation de segment, WAL-02) ne sont ni des segments ni du crédit.
            if (n.starts_with("wal-") && !n.ends_with(".init")) || n.starts_with("snap-") {
                m.insert(n, e.metadata().map(|x| x.len()).unwrap_or(0));
            }
        }
    }
    m
}

fn dir_of(shard: u16) -> Option<PathBuf> {
    with(shard, |o| o.dir.clone())
}

/// Shard : nombre de leases actives après un flush (une obligation de 60 o chacune dans le contrat C2).
pub fn leases(shard: u16, n: usize) {
    with(shard, |o| {
        o.leases_now = n as u64;
        o.leases_max = o.leases_max.max(n as u64);
    })
}

/// Writer : un snapshot de `state_len` octets d'état va être publié (le `.tmp` en fera `state_len + 30`).
pub fn snapshot_start(shard: u16, state_len: usize) {
    with(shard, |o| {
        o.snap_started += 1;
        o.snap_state_max = o.snap_state_max.max(state_len as u64);
    })
}

/// Writer : snapshot publié (rename fait), anciens fichiers pas encore supprimés : pic de coexistence.
pub fn snapshot_published(shard: u16) {
    let Some(d) = dir_of(shard) else { return };
    let f = files(&d);
    let total: u64 = f.values().sum();
    let newest = f.iter().filter(|(n, _)| n.ends_with(".snap")).map(|(_, b)| *b).max().unwrap_or(0);
    with(shard, |o| {
        o.snap_published += 1;
        o.peak_total = o.peak_total.max(total);
        o.snap_file_max = o.snap_file_max.max(newest);
        o.before_finish = f;
    })
}

/// Writer : `snapshot_finish` (ou snapshot inline) terminé avec succès. Les fichiers disparus sont ceux
/// réellement supprimés : seuls leurs octets sont libérés, segment par segment.
pub fn snapshot_finished(shard: u16, inline_before: Option<HashMap<String, u64>>) {
    let Some(d) = dir_of(shard) else { return };
    let after = files(&d);
    let total: u64 = after.values().sum();
    with(shard, |o| {
        if let Some(b) = inline_before {
            let created: u64 = after.iter().filter(|(n, _)| !b.contains_key(*n)).map(|(_, v)| *v).sum();
            let before_total: u64 = b.values().sum();
            o.peak_total = o.peak_total.max(before_total + created);
            o.snap_file_max = o.snap_file_max.max(after.iter().filter(|(n, _)| n.ends_with(".snap")).map(|(_, v)| *v).max().unwrap_or(0));
            o.before_finish = b;
        }
        let mut gone: Vec<(String, u64)> = o.before_finish.iter().filter(|(n, _)| !after.contains_key(*n)).map(|(n, b)| (n.clone(), *b)).collect();
        gone.sort();
        o.removed.extend(gone);
        o.steady_total = total;
        o.finish_ok += 1;
        o.before_finish.clear();
    })
}

#[derive(Debug, Clone, Default)]
pub struct MaintReport {
    pub leases_now: u64,
    pub leases_max: u64,
    pub lease_obligation_now: u64,
    pub snap_started: u64,
    pub snap_published: u64,
    pub snap_state_max: u64,
    pub snap_file_max: u64,
    pub peak_total: u64,
    pub steady_total: u64,
    pub removed: Vec<(String, u64)>,
    pub removed_bytes: u64,
    pub finish_ok: u64,
}

pub const LEASE_OBLIGATION: u64 = 60;

pub fn maintenance(shard: u16) -> MaintReport {
    with(shard, |o| MaintReport {
        leases_now: o.leases_now,
        leases_max: o.leases_max,
        lease_obligation_now: o.leases_now * LEASE_OBLIGATION,
        snap_started: o.snap_started,
        snap_published: o.snap_published,
        snap_state_max: o.snap_state_max,
        snap_file_max: o.snap_file_max,
        peak_total: o.peak_total,
        steady_total: o.steady_total,
        removed: o.removed.clone(),
        removed_bytes: o.removed.iter().map(|(_, b)| *b).sum(),
        finish_ok: o.finish_ok,
    })
}

/// Octets sealés cumulés d'un shard (pour mesurer le coût réel des écritures autonomes entre deux instants).
pub fn sealed_total(shard: u16) -> u64 {
    with(shard, |o| o.sealed)
}

/// Fichiers actuels du shard (vide si le répertoire est inconnu) : photo « avant » d'un snapshot inline.
pub fn dir_files(shard: u16) -> HashMap<String, u64> {
    dir_of(shard).map(|d| files(&d)).unwrap_or_default()
}

/// T20-B3 : photo des trois familles du §53 pour un shard.
/// WAL = `wal` ; obligations = `claimed_exact`/`lease_heap` ; maintenance = snapshots publiés, `.tmp` et segments résiduels.
/// `physical_total` (longueurs logiques de tous les fichiers) est distinct du plafond logique WAL (`wal_bytes`).
#[derive(Debug, Clone)]
pub struct Full {
    pub wal: Report,
    pub wal_bytes: u64,
    pub snap_bytes: u64,
    pub snap_files: u64,
    pub tmp_bytes: u64,
    pub tmp_files: u64,
    pub physical_total: u64,
    /// Entrées du tas d'échéances au dernier flush (majorant des leases vivantes).
    pub lease_heap: u64,
    pub claimed_exact: Option<u64>,
    pub obligation_heap: u64,
    pub obligation_exact: Option<u64>,
    pub divergences: Vec<String>,
}

/// Réconciliation complète. `claimed_exact` = nombre de jobs Claimed vivants connu de l'appelant (état stable) :
/// le cœur n'est pas modifié, donc l'exact n'est pas lu dans le shard.
pub fn reconcile_full(shard: u16, dir: &Path, claimed_exact: Option<u64>) -> Full {
    let wal = reconcile(shard, dir);
    let f = files(dir);
    let sum = |p: fn(&str) -> bool| -> (u64, u64) { f.iter().filter(|(n, _)| p(n)).fold((0, 0), |(b, c), (_, v)| (b + v, c + 1)) };
    let (wal_bytes, _) = sum(|n| n.starts_with("wal-"));
    let (snap_bytes, snap_files) = sum(|n| n.ends_with(".snap"));
    let (tmp_bytes, tmp_files) = sum(|n| n.ends_with(".tmp"));
    let physical_total: u64 = f.values().sum();
    let m = maintenance(shard);
    let mut divergences = vec![];
    divergences.extend(wal.divergences.iter().cloned());
    if wal_bytes + snap_bytes + tmp_bytes != physical_total {
        divergences.push(format!("fichiers non classés : {} + {} + {} != {physical_total}", wal_bytes, snap_bytes, tmp_bytes));
    }
    let obligation_heap = m.lease_obligation_now;
    let obligation_exact = claimed_exact.map(|n| n * LEASE_OBLIGATION);
    if let Some(x) = obligation_exact {
        if obligation_heap < x {
            divergences.push(format!("sous-estimation des obligations : tas {obligation_heap} < exact {x}"));
        }
    }
    Full { wal, wal_bytes, snap_bytes, snap_files, tmp_bytes, tmp_files, physical_total, lease_heap: m.leases_now, claimed_exact, obligation_heap, obligation_exact, divergences }
}
