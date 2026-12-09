//! Runtime du moteur : un thread par shard (shared-nothing), mailboxes bornées,
//! routage des commandes et réveil événementiel des workers en attente.

use crate::wal_observer;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::capacity::CapacityController;
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::shard::{AutoPush, Shard, AUTO_ID_ATTEMPTS};
use solid_engine_core::*;
use solid_engine_storage::{lock_data_dir, DataDirLock, Wal};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Canal de réponse d'une commande : un callback appelé une seule fois par le thread qui
/// libère la réponse (shard ou writer WAL). Il doit rester court et ne jamais bloquer.
///
/// Garde C-2.3 (option B) : détruit sans `send`, un `Reply` n'appelle JAMAIS son callback (Drop). Il transfère son finaliseur
/// vers le bac de récupération du thread courant (voir `Recovery`), finalisé hors Drop, hors unwind et hors verrou.
pub struct Reply<T: 'static>(Option<Box<dyn Callback<T>>>);

/// Finaliseur effacé en `T` : seule la voie d'erreur est utilisable par la récupération.
trait Fail: Send {
    fn fail(self: Box<Self>, e: EngineError);
}

trait Callback<T>: Fail {
    fn call(self: Box<Self>, r: Result<T>);
}

struct Cb<T, F>(F, std::marker::PhantomData<fn(T)>);

impl<T, F: FnOnce(Result<T>) + Send> Fail for Cb<T, F> {
    fn fail(self: Box<Self>, e: EngineError) {
        (self.0)(Err(e));
    }
}

impl<T, F: FnOnce(Result<T>) + Send> Callback<T> for Cb<T, F> {
    fn call(self: Box<Self>, r: Result<T>) {
        (self.0)(r);
    }
}

impl<T: 'static> Reply<T> {
    fn send(mut self, result: Result<T>) -> std::result::Result<(), ()> {
        if let Some(cb) = self.0.take() {
            cb.call(result);
        }
        Ok(())
    }
}

impl<T: Send + 'static> Reply<T> {
    fn new(f: impl FnOnce(Result<T>) + Send + 'static) -> Self {
        Self(Some(Box::new(Cb(f, std::marker::PhantomData))))
    }
}

impl<T: 'static> Drop for Reply<T> {
    /// Transfert pur, sans callback ni verrou ni atomique sur le chemin nominal (`None` : une branche).
    fn drop(&mut self) {
        if let Some(cb) = self.0.take() {
            transfer_reply(cb);
        }
    }
}

struct Recovery {
    armed: bool,
    items: Vec<Box<dyn Fail>>,
}

thread_local! {
    /// Bac de récupération du thread courant : armé uniquement par un thread propriétaire (shard, reactor). Local au thread :
    /// aucun registre global, aucun verrou.
    static RECOVERY: std::cell::RefCell<Recovery> = const { std::cell::RefCell::new(Recovery { armed: false, items: Vec::new() }) };
}

/// Oracles C-2.3-B.
pub static REPLY_TRANSFERRED: AtomicU64 = AtomicU64::new(0);
pub static REPLY_RECOVERED: AtomicU64 = AtomicU64::new(0);
/// `Reply` armé détruit hors d'un thread propriétaire : aucune récupération possible (déconnexion de canal seule).
pub static REPLY_DROPPED_UNOWNED: AtomicU64 = AtomicU64::new(0);
pub static REPLY_TRANSFER_FAILED: AtomicU64 = AtomicU64::new(0);

#[cfg(not(feature = "snapshot-fault-injection"))]
#[inline(always)]
fn reserve_one(items: &mut Vec<Box<dyn Fail>>) -> std::result::Result<(), std::collections::TryReserveError> {
    items.try_reserve(1)
}

/// Injection déterministe d'un échec de réservation (validation Q-OOM, jamais de vrai OOM) ; absente des binaires ordinaires.
#[cfg(feature = "snapshot-fault-injection")]
fn reserve_one(items: &mut Vec<Box<dyn Fail>>) -> std::result::Result<(), std::collections::TryReserveError> {
    use std::io::Write;
    if fault::FAIL_TRANSFER_RESERVE.load(Ordering::SeqCst) {
        let _ = std::io::stderr().write_all(b"Q-OOM injection active: try_reserve(1) failure simulated\n");
        // Erreur réelle de `try_reserve` obtenue sans allouer : capacité demandée impossible.
        return Vec::<u8>::new().try_reserve(usize::MAX);
    }
    items.try_reserve(1)
}

fn transfer_reply<T: 'static>(cb: Box<dyn Callback<T>>) {
    let f: Box<dyn Fail> = cb;
    let left = RECOVERY.try_with(|c| match c.try_borrow_mut() {
        Ok(mut r) if r.armed => match reserve_one(&mut r.items) {
            Ok(()) => {
                r.items.push(f);
                REPLY_TRANSFERRED.fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(_) => {
                // Fail-stop (Q-OOM) : la responsabilité ne peut plus être conservée ; la détruire en silence serait une perte.
                // Arrêt du PROCESSUS entier (shards sains compris), sans allocation ni callback ; exception limitée à ce cas.
                REPLY_TRANSFER_FAILED.fetch_add(1, Ordering::SeqCst);
                std::process::abort()
            }
        },
        _ => {
            REPLY_DROPPED_UNOWNED.fetch_add(1, Ordering::Relaxed);
            Some(f)
        }
    });
    // Bac indisponible (thread en fin de vie) : destruction, déconnexion de canal comme avant, jamais d'appel ici.
    if let Ok(Some(f)) = left {
        drop(f);
    } else if left.is_err() {
        REPLY_DROPPED_UNOWNED.fetch_add(1, Ordering::Relaxed);
    }
}

fn arm_recovery() {
    RECOVERY.with(|c| c.borrow_mut().armed = true);
}

/// Finalise (Unknown) tout ce que le thread a reçu en transfert, jusqu'à vide (transferts réentrants inclus). À appeler hors
/// unwind, hors Drop, hors verrou, APRÈS `drop(rx)` (la std détruit le tampon du canal dans `drop(rx)`).
fn drain_recovery(unknown: &EngineError) {
    loop {
        let items = RECOVERY.with(|c| std::mem::take(&mut c.borrow_mut().items));
        if items.is_empty() {
            return;
        }
        for f in items {
            if IN_RESPONSIBLE_DROP.with(|c| c.get()) {
                CALLBACK_FROM_DROP.fetch_add(1, Ordering::SeqCst);
            }
            if std::thread::panicking() {
                CALLBACK_WHILE_PANICKING.fetch_add(1, Ordering::SeqCst);
            }
            REPLY_RECOVERED.fetch_add(1, Ordering::SeqCst);
            let e = unknown.clone();
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || f.fail(e))) {
                WRITER_CALLBACK_PANICS.fetch_add(1, Ordering::Relaxed);
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
            }
        }
    }
}

/// Dernier vidage puis désarmement : plus aucun transfert ne sera récupéré sur ce thread.
fn disarm_recovery(unknown: &EngineError) {
    drain_recovery(unknown);
    RECOVERY.with(|c| c.borrow_mut().armed = false);
}

pub(crate) enum Cmd {
    /// Le booléen marque un identifiant généré par le moteur (jamais un doublon explicite).
    Push(PushRequest, bool, Reply<AutoPush>),
    PushMany(Vec<(PushRequest, bool)>, Reply<Vec<Result<AutoPush>>>),
    /// C2.4-c3 : push vers une référence Exact (déjà validée publiée par le moteur avant l'envoi). Variante distincte : aucune
    /// modification du chemin Legacy.
    PushManyRef(solid_engine_core::channel_ref::ChannelRef, Vec<(PushRequest, bool)>, Reply<Vec<Result<AutoPush>>>),
    PushRef(solid_engine_core::channel_ref::ChannelRef, PushRequest, bool, Reply<AutoPush>),
    ClaimManyRef {
        channel: solid_engine_core::channel_ref::ChannelRef,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Vec<ClaimedJob>>,
    },
    Claim {
        channel_id: u16,
        lease_ms: u32,
        /// Porte d'annulation de la connexion demandeuse : arbitrée dans le tour du shard, avant la réservation.
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Option<ClaimedJob>>,
    },
    /// `budget` : octets encodés disponibles pour les jobs de cette réponse (`claimed_job_cost`).
    ClaimMany {
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Vec<ClaimedJob>>,
    },
    /// Comme `ClaimMany`, mais livre des trames `Dispatch` déjà encodées (payload copié une seule fois).
    ClaimDispatch {
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        /// Octets de corps maximaux de toute la ronde (P4-c) : `usize::MAX` = non borné (appels internes sans sortie réseau).
        budget: usize,
        sent: Instant,
        gate: Option<Arc<CancelGate>>,
        reply: Reply<Vec<solid_engine_protocol::DispatchBody>>,
    },
    AckMany(Vec<Reservation>, Reply<Vec<Option<EngineError>>>),
    Ack(Reservation, Reply<()>),
    Nack(Reservation, NackKind, Reply<()>),
    Extend(Reservation, u32, Reply<u64>),
    Get(u128, Reply<JobView>),
    Cancel(u128, Reply<()>),
    /// C2.3 : lecture avec jeton de naissance ; annulation conditionnée à l'identité observée (même tour du shard).
    Observe(u128, Reply<Observation>),
    ObserveRef(ChannelRef, u128, Reply<ObservationRef>),
    CancelIfRef(Box<ObservationRef>, Reply<()>),
    StatsRef(ChannelRef, Reply<Stats>),
    CancelIf(Observation, Reply<()>),
    Stats(Option<u16>, Reply<Stats>),
    /// V3-B2 : réveille le thread d'un shard donneur pour qu'il observe `Wanted` au `flush` qui suit. Sans réponse, sans
    /// effet sur le shard, aucun record WAL ; `epoch` identifie le cycle demandé (un réveil ancien est sans effet).
    PressureWake(u64),
    /// SPSC expérimental : jeton de réveil du shard (aucune réponse, aucun effet métier).
    LaneWake,
    /// SPSC expérimental (D2) : le shard applique la lane `lane` (cycle `epoch`) jusqu'à `frontier` publications avant la suite.
    Barrier { lane: u32, epoch: u64, frontier: u64 },
    /// Validation uniquement : bloque le thread du shard jusqu'à la libération de la porte.
    #[cfg(feature = "snapshot-fault-injection")]
    TestStall(Arc<StallGate>),
    Shutdown,
}

/// Injections de pannes du writer (validation uniquement : feature `snapshot-fault-injection`, absente des builds de production).
#[cfg(feature = "snapshot-fault-injection")]
pub mod fault {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    /// Le writer échoue (`fail`) à la réception du prochain message `Snapshot`, avant tout traitement.
    pub static FAIL_ON_SNAPSHOT_MSG: AtomicBool = AtomicBool::new(false);
    /// `snapshot_begin` échoue au prochain appel (mode worker uniquement : seul chemin qui l'appelle).
    pub static SNAPSHOT_BEGIN_FAIL: AtomicBool = AtomicBool::new(false);
    /// L'envoi du job au worker de snapshot échoue au prochain appel (worker mort).
    pub static WORKER_SEND_FAIL: AtomicBool = AtomicBool::new(false);
    /// Le writer de ce shard panique à la réception du prochain `Append`/`Commit` (`usize::MAX` = aucun).
    pub static PANIC_AT_APPEND: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// Le snapshot worker panique dans `publish` au prochain job (avant toute écriture).
    /// C-2.3 : le writer panique après un sync réussi (preuve durable acquise), avant la libération des réponses.
    pub static WRITER_PANIC_AFTER_SYNC_OK: AtomicBool = AtomicBool::new(false);
    /// C-2.3 : le prochain `flush` Commit tue d'abord le writer (message vide + panique) et attend la fin de son finaliseur,
    /// puis tente l'envoi réel : `SendError` déterministe (le flag d'échec a été testé avant).
    pub static KILL_WRITER_BEFORE_SEND: AtomicBool = AtomicBool::new(false);
    /// AN-C-WD-01 : panique du thread du shard à la fin du prochain `flush` (après l'envoi), une seule fois.
    pub static SHARD_PANIC_AFTER_FLUSH: AtomicBool = AtomicBool::new(false);
    /// Nombre de finaliseurs de writer terminés (après `drop(rx)` et vidage d'`Orphans`).
    pub static WRITER_FINALIZED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    /// Nombre de passages réels par la récupération `SendError` de `flush`.
    pub static SEND_ERROR_RECOVERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static WORKER_PANIC_IN_PUBLISH: AtomicBool = AtomicBool::new(false);
    /// Idem, mais après `publish` réussi (le fichier est publié, le résultat est perdu par la panique).
    pub static WORKER_PANIC_AFTER_PUBLISH: AtomicBool = AtomicBool::new(false);
    /// L5 : le writer (sans worker) panique juste après avoir reçu le ticket d'un message `Snapshot`.
    pub static WRITER_PANIC_ON_SNAPSHOT_MSG: AtomicBool = AtomicBool::new(false);
    /// L5 : le writer (avec worker) panique juste après l'envoi réussi du job au worker, avant toute mise à jour locale.
    pub static WRITER_PANIC_AFTER_WORKER_SEND: AtomicBool = AtomicBool::new(false);
    /// L5 : délai (ms) avant cette panique, pour laisser le worker mettre un `SnapDone` en file que le writer ne consommera jamais.
    pub static WRITER_PANIC_AFTER_WORKER_SEND_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    /// L5 : le writer panique dès qu'il reçoit un `SnapDone`, avant d'en avoir pris le ticket.
    pub static WRITER_PANIC_ON_SNAPDONE: AtomicBool = AtomicBool::new(false);
    /// L6 : le shard panique juste après la création du ticket (`begin` fait), avant l'envoi du snapshot.
    pub static SHARD_PANIC_AFTER_BEGIN: AtomicBool = AtomicBool::new(false);
    /// R1-A : le reactor de ce shard panique au prochain `direct_flush` (avant `apply`) ; usage unique (`usize::MAX` = aucun).
    pub static REACTOR_PANIC_SHARD: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// R1-A : si vrai, la panique n'a lieu que lorsque la mailbox contient au moins une commande.
    /// P4-c2 / D926 : le reactor NON direct d'indice donné panique à son prochain tour de boucle ; usage unique (`usize::MAX` = aucun).
    pub static REACTOR_NONDIRECT_PANIC: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// P4-c2 / D977 : plafonds réduits des threads temporaires (global, local par connexion) ; `usize::MAX` = valeur nominale.
    pub static WAIT_LIMIT_OVERRIDE: AtomicUsize = AtomicUsize::new(usize::MAX);
    pub static CONN_WAIT_LIMIT_OVERRIDE: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// Le prochain thread temporaire panique dans son travail (usage unique).
    pub static TEMP_THREAD_PANIC: AtomicBool = AtomicBool::new(false);
    /// D1029 : panique unique du collecteur (le collecteur reste ensuite mort pour le processus).
    pub static REAPER_PANIC: AtomicBool = AtomicBool::new(false);
    /// Acquisitions et restitutions de la capacité d'un thread temporaire (une paire locale + globale) : égales au repos.
    pub static TEMP_ACQUIRED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static TEMP_RELEASED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    /// Threads temporaires dont le `join` a réussi (terminaison observée) : la restitution suit.
    pub static TEMP_JOINED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    /// Refus par quota local, refus par plafond global.
    pub static TEMP_REFUSED_LOCAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static TEMP_REFUSED_GLOBAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static REACTOR_PANIC_NEEDS_CMD: AtomicBool = AtomicBool::new(true);
    /// C-2.3 Linux : le reactor panique pendant `apply`, avant la commande d'indice k du lot ; valeur = (shard << 32) | k, usize::MAX = aucun.
    pub static REACTOR_APPLY_PANIC: AtomicUsize = AtomicUsize::new(usize::MAX);
    /// C-2.3 Linux : le reactor panique juste après `apply` si `pending` n'est pas vide, avant toute finalisation ; valeur = shard.
    pub static REACTOR_PANIC_AFTER_APPLY: AtomicUsize = AtomicUsize::new(usize::MAX);
    pub static FAIL_TRANSFER_RESERVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    /// Q-START : panique du reactor avant `open` (démarrage échoué).
    pub static START_PANIC_BEFORE_OPEN: AtomicBool = AtomicBool::new(false);
    /// Q-START : panique du reactor après `open`, avant `ready` ; attend (borné) qu'une commande ait été admise dans la fenêtre.
    pub static START_PANIC_AFTER_OPEN: AtomicBool = AtomicBool::new(false);
    pub static START_WINDOW_ADMITTED: AtomicBool = AtomicBool::new(false);
    pub fn reactor_start_hook(after_open: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        if !after_open {
            if START_PANIC_BEFORE_OPEN.swap(false, SeqCst) {
                panic!("Q-START injected reactor panic before open");
            }
            return;
        }
        if START_PANIC_AFTER_OPEN.swap(false, SeqCst) {
            let t = std::time::Instant::now();
            while !START_WINDOW_ADMITTED.load(SeqCst) && t.elapsed() < std::time::Duration::from_secs(10) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            panic!("Q-START injected reactor panic after open, before ready");
        }
    }
    /// R1-A : appelé pendant la destruction du reactor (après `SealOnDrop`), pour observer la mailbox pendant le unwind.
    pub static REACTOR_DROP_HOOK: std::sync::Mutex<Option<Box<dyn Fn(usize) + Send + Sync>>> = std::sync::Mutex::new(None);
    /// AN-C-WD-02 : appelé par `shard_thread` quand le consommateur est encore ouvert mais ne lira plus rien :
    /// étape 0 = après le dernier `try_recv` du chemin de panique, avant `drop(rx)` ; étape 1 = fin du chemin normal, `rx` encore vivant.
    pub type DrainHook = std::sync::Arc<dyn Fn(usize, u8) + Send + Sync>;
    pub static SHARD_DRAIN_HOOK: std::sync::Mutex<Option<DrainHook>> = std::sync::Mutex::new(None);
    pub(crate) fn drain_hook(shard: usize, stage: u8) {
        let h = SHARD_DRAIN_HOOK.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        if let Some(h) = h {
            h(shard, stage);
        }
    }
    /// C-2.3 (M-NC-1) : retient d'autant de ms le writer après l'écriture d'un lot `Commit` (une seule fois), avant sync et libération.
    pub static WRITER_COMMIT_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    /// C-2.3 (borne) : capacité du canal du writer et taille maximale d'un groupe, pour un harnais à capacité réduite (0 = valeur réelle).
    pub static WAL_CHANNEL_CAP_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
    pub static WAL_BATCH_CAP_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
    /// D1644 (témoins de coalescence) : nombre de syncs de groupes `Commit` et taille maximale (messages) d'un groupe.
    pub static COMMIT_SYNCS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub static MAX_GROUP_MSGS: AtomicUsize = AtomicUsize::new(0);
}

/// Porte de blocage d'un shard (infrastructure de test, feature `snapshot-fault-injection`).
/// G3-b2-R1 (qualification uniquement, feature `spsc-test-hooks`) : suspension déterministe entre la prise de l'instantané des
/// lanes et la lecture de la mailbox, et journal borné des applications métier (Push / Cancel) avec leur source.
/// Absent de tout build ordinaire : aucune instruction n'est émise sur le chemin chaud sans la feature.
#[cfg(feature = "spsc-test-hooks")]
pub mod spsc_hooks {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    pub const JOURNAL_CAP: usize = 4096;
    pub const SRC_MAILBOX: u8 = 0;
    pub const SRC_LANE: u8 = 1;
    pub const KIND_PUSH: u8 = 1;
    pub const KIND_CANCEL: u8 = 2;

    static ARMED: AtomicBool = AtomicBool::new(false);
    static REACHED: AtomicBool = AtomicBool::new(false);
    static RELEASED: AtomicBool = AtomicBool::new(false);
    pub static OVERFLOW: AtomicU64 = AtomicU64::new(0);
    static JOURNAL: Mutex<Vec<(u8, u8, u128)>> = Mutex::new(Vec::new());

    /// Arme une seule suspension et vide le journal.
    pub fn arm() {
        JOURNAL.lock().unwrap().clear();
        OVERFLOW.store(0, Ordering::SeqCst);
        REACHED.store(false, Ordering::SeqCst);
        RELEASED.store(false, Ordering::SeqCst);
        ARMED.store(true, Ordering::SeqCst);
    }

    pub fn wait_reached() {
        let t = Instant::now();
        while !REACHED.load(Ordering::SeqCst) {
            assert!(t.elapsed() < Duration::from_secs(10), "le shard n'a pas atteint la fenêtre");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub fn release() {
        RELEASED.store(true, Ordering::SeqCst);
    }

    /// (source, genre, job_id) dans l'ordre d'application réelle sur le thread du shard.
    pub fn journal() -> Vec<(u8, u8, u128)> {
        // Une saturation ferait disparaître des applications : le témoin est alors en échec, jamais conclusif.
        assert_eq!(OVERFLOW.load(Ordering::SeqCst), 0, "journal saturé ({JOURNAL_CAP} entrées) : témoin non concluant");
        JOURNAL.lock().unwrap().clone()
    }

    pub(crate) fn point() {
        if ARMED.swap(false, Ordering::SeqCst) {
            REACHED.store(true, Ordering::SeqCst);
            let t = Instant::now();
            while !RELEASED.load(Ordering::SeqCst) {
                assert!(t.elapsed() < Duration::from_secs(30), "fenêtre jamais libérée");
                std::thread::sleep(Duration::from_micros(200));
            }
        }
    }

    pub const STAGE_PUB_LANE: u8 = 1;
    pub const STAGE_PUB_MAILBOX: u8 = 2;
    pub const STAGE_CONSUME: u8 = 3;
    pub const STAGE_APPLY: u8 = 4;
    pub const STAGE_AUTH: u8 = 5;
    /// Refus de publication (lane pleine), enregistré avant le retour de l'erreur ; la commande n'est ni publiée ni appliquée.
    pub const STAGE_FULL: u8 = 6;
    pub const EVENTS_CAP: usize = 65536;

    const HOLD_SHARDS: usize = 64;
    static CONS_HOLD: [AtomicBool; HOLD_SHARDS] = [const { AtomicBool::new(false) }; HOLD_SHARDS];
    static CONS_HELD: [AtomicBool; HOLD_SHARDS] = [const { AtomicBool::new(false) }; HOLD_SHARDS];

    /// D1411 : suspend (ou reprend) le thread consommateur du shard `shard` au début de son prochain tour.
    /// Les lanes ne sont plus consommées ; ni capacités, ni admission réseau ne sont modifiées.
    pub fn consumer_hold(shard: usize, on: bool) {
        CONS_HOLD[shard].store(on, Ordering::SeqCst);
    }

    /// Bloque jusqu'à ce que le consommateur du shard soit effectivement suspendu.
    pub fn consumer_wait_held(shard: usize) {
        let t = Instant::now();
        while !CONS_HELD[shard].load(Ordering::SeqCst) {
            assert!(t.elapsed() < Duration::from_secs(10), "le consommateur du shard {shard} n'est jamais suspendu");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub(crate) fn consumer_gate(shard: usize) {
        if shard < HOLD_SHARDS && CONS_HOLD[shard].load(Ordering::SeqCst) {
            CONS_HELD[shard].store(true, Ordering::SeqCst);
            let t = Instant::now();
            while CONS_HOLD[shard].load(Ordering::SeqCst) {
                assert!(t.elapsed() < Duration::from_secs(60), "suspension du consommateur jamais levée");
                std::thread::sleep(Duration::from_micros(200));
            }
            CONS_HELD[shard].store(false, Ordering::SeqCst);
        }
    }

    static SEQ: AtomicU64 = AtomicU64::new(1);
    pub static EVENTS_OVERFLOW: AtomicU64 = AtomicU64::new(0);
    static EVENTS: Mutex<Vec<Event>> = Mutex::new(Vec::new());
    std::thread_local! {
        static CUR: std::cell::Cell<(u8, u128)> = const { std::cell::Cell::new((0, 0)) };
    }

    /// Événement de l'oracle causal : `seq` est un ordre total de journalisation, jamais un séquenceur métier.
    #[derive(Clone, Copy, Debug)]
    pub struct Event {
        pub seq: u64,
        pub stage: u8,
        pub src: u8,
        pub kind: u8,
        pub id: u128,
    }

    /// Estampille de l'ordre de journalisation, utilisable par le client de test (envoi / réception).
    pub fn tick() -> u64 {
        SEQ.fetch_add(1, Ordering::SeqCst)
    }

    pub fn events_clear() {
        EVENTS.lock().unwrap().clear();
        EVENTS_OVERFLOW.store(0, Ordering::SeqCst);
    }

    /// Un dépassement rend le témoin non concluant : jamais de perte silencieuse.
    pub fn events() -> Vec<Event> {
        assert_eq!(EVENTS_OVERFLOW.load(Ordering::SeqCst), 0, "journal d'événements saturé ({EVENTS_CAP}) : témoin non concluant");
        EVENTS.lock().unwrap().clone()
    }

    pub(crate) fn record(stage: u8, src: u8, kind: u8, id: u128) {
        record_at(tick(), stage, src, kind, id)
    }

    /// Publication : l'estampille est prise AVANT l'opération (le consommateur peut agir avant le retour du producteur).
    pub(crate) fn record_at(seq: u64, stage: u8, src: u8, kind: u8, id: u128) {
        let mut e = EVENTS.lock().unwrap();
        if e.len() < EVENTS_CAP {
            e.push(Event { seq, stage, src, kind, id });
        } else {
            EVENTS_OVERFLOW.fetch_add(1, Ordering::SeqCst);
        }
    }

    pub const K_PUSH: u8 = 1;
    pub const K_CANCEL: u8 = 2;
    pub const K_ACK: u8 = 3;
    pub const K_NACK: u8 = 4;
    pub const K_EXTEND: u8 = 5;
    pub const K_CLAIM: u8 = 6;
    pub const K_GET: u8 = 7;
    pub const K_STATS: u8 = 8;
    pub const K_CLAIM_BATCH: u8 = 9;
    pub const K_PUSH_BATCH: u8 = 10;
    pub const K_ACK_BATCH: u8 = 11;
    pub const K_BARRIER: u8 = 12;
    pub const K_LANEWAKE: u8 = 13;
    pub const K_OTHER: u8 = 99;

    /// (genre, identité) : job pour Push/Ack/Nack/Extend/Cancel/Get, channel pour Claim.
    pub(crate) fn kind_of(cmd: &super::Cmd) -> (u8, u128) {
        use super::Cmd as C;
        match cmd {
            C::Push(r, _, _) => (K_PUSH, r.job_id),
            C::Cancel(id, _) => (K_CANCEL, *id),
            C::Ack(r, _) => (K_ACK, r.job_id),
            C::Nack(r, _, _) => (K_NACK, r.job_id),
            C::Extend(r, _, _) => (K_EXTEND, r.job_id),
            C::Claim { channel_id, .. } => (K_CLAIM, *channel_id as u128),
            C::Get(id, _) => (K_GET, *id),
            C::Stats(..) | C::StatsRef(..) => (K_STATS, 0),
            C::ClaimMany { .. } | C::ClaimManyRef { .. } | C::ClaimDispatch { .. } => (K_CLAIM_BATCH, 0),
            C::PushMany(..) | C::PushManyRef(..) | C::PushRef(..) => (K_PUSH_BATCH, 0),
            C::AckMany(..) => (K_ACK_BATCH, 0),
            C::Barrier { .. } => (K_BARRIER, 0),
            C::LaneWake => (K_LANEWAKE, 0),
            _ => (K_OTHER, 0),
        }
    }

    /// Tag de la commande en cours d'application sur ce thread de shard (lu par `defer` pour journaliser l'autorisation).
    pub(crate) fn current() -> (u8, u128) {
        CUR.with(|c| c.get())
    }

    pub(crate) fn applied(src: u8, cmd: &super::Cmd) {
        let (k, id) = kind_of(cmd);
        CUR.with(|c| c.set((k, id)));
        record(STAGE_APPLY, src, k, id);
        let (kind, id) = match cmd {
            super::Cmd::Push(r, _, _) => (KIND_PUSH, r.job_id),
            super::Cmd::Cancel(id, _) => (KIND_CANCEL, *id),
            _ => return,
        };
        let mut j = JOURNAL.lock().unwrap();
        if j.len() < JOURNAL_CAP {
            j.push((src, kind, id));
        } else {
            OVERFLOW.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[cfg(feature = "snapshot-fault-injection")]
#[derive(Default)]
pub struct StallGate {
    started: AtomicBool,
    released: Mutex<bool>,
    cv: Condvar,
}

#[cfg(feature = "snapshot-fault-injection")]
impl StallGate {
    pub fn wait_started(&self) {
        let t = Instant::now();
        while !self.started.load(Ordering::SeqCst) {
            assert!(t.elapsed() < Duration::from_secs(10), "le shard n'a pas atteint la porte");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.cv.notify_all();
    }

    fn hold(&self) {
        self.started.store(true, Ordering::SeqCst);
        let g = self.released.lock().unwrap();
        let _g = self.cv.wait_while(g, |r| !*r).unwrap();
    }
}

/// Compteur de génération + condvar : les workers en attente sont réveillés quand un job
/// devient disponible. La notification n'est jamais une source de vérité (le worker re-claim).
#[derive(Default)]
struct Notifier {
    generation: Mutex<u64>,
    cv: Condvar,
    /// Même compteur, lisible sans verrou (réacteurs Hyperlane).
    ticks: AtomicU64,
    /// Réacteurs à réveiller par eventfd : (drapeau « affamé », eventfd).
    wakers: std::sync::RwLock<Vec<(Arc<AtomicBool>, i32)>>,
}

impl Notifier {
    fn notify(&self) {
        *self.generation.lock().unwrap() += 1;
        self.ticks.fetch_add(1, Ordering::Release);
        self.cv.notify_all();
        for (hungry, fd) in self.wakers.read().unwrap().iter() {
            if hungry.swap(false, Ordering::AcqRel) {
                extern "C" {
                    fn write(fd: i32, buf: *const std::ffi::c_void, n: usize) -> isize;
                }
                let one = 1u64.to_ne_bytes();
                unsafe { write(*fd, one.as_ptr().cast(), 8) };
            }
        }
    }

    fn generation(&self) -> u64 {
        *self.generation.lock().unwrap()
    }

    fn wait_change(&self, seen: u64, timeout: Duration) {
        let g = self.generation.lock().unwrap();
        let _ = self
            .cv
            .wait_timeout_while(g, timeout, |g| *g == seen)
            .unwrap();
    }
}

/// Boîte aux lettres d'un shard possédé par un réacteur (mode direct) : le réacteur la vide à chaque tour.
#[cfg(any(test, target_os = "linux"))]
pub(crate) struct Mailbox {
    queue: Mutex<Inner>,
    capacity: usize,
    wake_fd: std::sync::atomic::AtomicI32,
    #[cfg(feature = "snapshot-fault-injection")]
    no_wake_fd: AtomicBool,
}

/// `dead` et la file partagent le même verrou : `dead = true` est le point de linéarisation entre insertion et fermeture.
#[cfg(any(test, target_os = "linux"))]
struct Inner {
    cmds: Vec<Cmd>,
    dead: bool,
    /// Lu par `open` seulement (jamais par `push`) : une fois vrai (ouverture ou fermeture), `open` est sans effet. Une mailbox
    /// fermée ne peut donc jamais être rouverte, sans machine à états sur le chemin d'admission.
    opened: bool,
}

#[cfg(any(test, target_os = "linux"))]
impl Mailbox {
    fn new(capacity: usize) -> Self {
        Self {
            queue: Mutex::new(Inner { cmds: Vec::new(), dead: false, opened: true }),
            capacity,
            wake_fd: std::sync::atomic::AtomicI32::new(-1),
            #[cfg(feature = "snapshot-fault-injection")]
            no_wake_fd: AtomicBool::new(false),
        }
    }

    /// Mailbox d'un shard direct : refuse toute commande (même chemin que `dead`, aucun test ajouté dans `push`) tant que
    /// son consommateur armé n'a pas appelé `open`. Aucune commande ne peut donc être admise sans propriétaire de récupération.
    fn new_unopened(capacity: usize) -> Self {
        let m = Self::new(capacity);
        {
            let mut q = m.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            q.dead = true;
            q.opened = false;
        }
        m
    }

    /// Ouvre les admissions ; appelé par le seul reactor propriétaire du shard, depuis l'intérieur du périmètre `catch_unwind`
    /// (thread de récupération armé). À usage unique : sans effet après une ouverture ou une fermeture (`seal`, `close_and_drain`).
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn open(&self) {
        let mut q = self.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !q.opened {
            q.opened = true;
            q.dead = false;
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn set_wake_fd(&self, fd: i32) {
        self.wake_fd.store(fd, Ordering::SeqCst);
    }

    /// Interdit toute nouvelle commande ; celles déjà présentes restent récupérables par `close_and_drain`.
    /// Sans callback ni allocation : utilisable depuis un `Drop` pendant un unwind.
    #[cfg(all(feature = "snapshot-fault-injection", target_os = "linux"))]
    pub(crate) fn has_cmds(&self) -> bool {
        !self.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner).cmds.is_empty()
    }
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn seal(&self) {
        let mut q = self.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        q.dead = true;
        q.opened = true;
    }

    /// Scelle la mailbox et rend les commandes qu'elle détient encore, exactement une fois : un second appel rend un
    /// vecteur vide. Les réponses sont à finaliser par l'appelant, hors verrou.
    #[cfg(any(test, target_os = "linux"))]
    fn close_and_drain(&self) -> Vec<Cmd> {
        let mut q = self.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        q.dead = true;
        q.opened = true;
        std::mem::take(&mut q.cmds)
    }

    fn push(&self, cmd: Cmd) -> std::result::Result<(), TrySendError<Cmd>> {
        // Mutex empoisonné : la commande est refusée, jamais acceptée dans un état inconnu.
        let Ok(mut q) = self.queue.lock() else {
            return Err(TrySendError::Disconnected(cmd));
        };
        if q.dead {
            return Err(TrySendError::Disconnected(cmd));
        }
        if q.cmds.len() >= self.capacity {
            return Err(TrySendError::Full(cmd));
        }
        let was_empty = q.cmds.is_empty();
        q.cmds.push(cmd);
        drop(q);
        let fd = self.wake_fd.load(Ordering::SeqCst);
        #[cfg(feature = "snapshot-fault-injection")]
        let fd = if self.no_wake_fd.load(Ordering::SeqCst) { -1 } else { fd };
        if was_empty && fd >= 0 {
            extern "C" {
                fn write(fd: i32, buf: *const std::ffi::c_void, n: usize) -> isize;
            }
            let one = 1u64.to_ne_bytes();
            unsafe { write(fd, one.as_ptr().cast(), 8) };
        }
        Ok(())
    }

    /// Exécute les commandes reçues sur le shard ; renvoie vrai si un arrêt a été demandé.
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn apply(
        &self,
        shard: &mut Shard,
        pending: &mut Pending,
        failed: &Option<EngineError>,
        now: u64,
    ) -> bool {
        // Empoisonnement : arrêt explicite, repris par la frontière du réacteur (comme l'ancien `unwrap`).
        let cmds = std::mem::take(&mut self.queue.lock().unwrap().cmds);
        #[cfg(not(feature = "snapshot-fault-injection"))]
        let stop = cmds.into_iter().fold(false, |stop, cmd| apply_cmd(shard, pending, failed, cmd, now) || stop);
        // Validation C-2.3 Linux : panique au milieu du lot (commandes restantes détruites par l'unwind, thread armé).
        #[cfg(feature = "snapshot-fault-injection")]
        let stop = cmds.into_iter().enumerate().fold(false, |stop, (i, cmd)| {
            let v = fault::REACTOR_APPLY_PANIC.load(Ordering::SeqCst);
            let want = ((shard.id() as usize) << 32) | i;
            if v == want && fault::REACTOR_APPLY_PANIC.compare_exchange(v, usize::MAX, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                panic!("C-2.3 injected reactor panic inside apply (shard {}, command {i})", shard.id());
            }
            apply_cmd(shard, pending, failed, cmd, now) || stop
        });
        stop
    }
}

mod spsc;
pub use spsc::SpscOpts;
#[cfg(feature = "spsc-stats")]
pub use spsc::stats as spsc_stats;

/// Drainage conservateur borné lorsque l'époque d'une lane ne correspond pas à celle de la frontière (cycle de vie).
const SPSC_STALE_EPOCH_BOUND: usize = 1024;

enum ShardTx {
    /// Le second champ est l'estampille de début de lot du thread du shard (ms monotones, 0 = au repos) : lue seulement
    /// avant admission par les balayages de réservation (P3-c, R-P3-1).
    Channel(SyncSender<Cmd>, Arc<AtomicU64>),
    #[cfg(any(test, target_os = "linux"))]
    Mailbox(Arc<Mailbox>),
}

impl ShardTx {
    fn try_send(&self, cmd: Cmd) -> std::result::Result<(), TrySendError<Cmd>> {
        match self {
            ShardTx::Channel(tx, _) => tx.try_send(cmd),
            #[cfg(any(test, target_os = "linux"))]
            ShardTx::Mailbox(m) => m.push(cmd),
        }
    }

    /// Envoi d'une commande de travail (`call`, `call_async`) : passe par la lane SPSC du thread courant si elle existe.
    /// Sans lanes installées sur le thread (défaut) : strictement `try_send`.
    fn send_routed(&self, shard: usize, cmd: Cmd) -> std::result::Result<(), TrySendError<Cmd>> {
        match self {
            ShardTx::Channel(tx, _) => spsc::send(shard, tx, cmd),
            #[cfg(any(test, target_os = "linux"))]
            ShardTx::Mailbox(m) => m.push(cmd),
        }
    }

    /// Le thread du shard est-il dans le même lot depuis au moins `CLAIM_STALL_SKIP_MS` ? (Faux pour un shard de réacteur.)
    fn stalled(&self) -> bool {
        match self {
            ShardTx::Channel(_, busy) => {
                let since = busy.load(Ordering::Relaxed);
                since != 0 && mono_ms().saturating_sub(since) >= CLAIM_STALL_SKIP_MS.load(Ordering::Relaxed)
            }
            #[cfg(any(test, target_os = "linux"))]
            ShardTx::Mailbox(_) => false,
        }
    }
}

/// Millisecondes monotones depuis la première lecture, toujours >= 1.
fn mono_ms() -> u64 {
    static BASE: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    BASE.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// Durée (ms) au-delà de laquelle un shard encore dans le même lot n'est plus visité par les balayages de réservation
/// synchrones : la commande n'est pas admise, donc aucune responsabilité n'est engagée (refus `Overloaded` non exécuté,
/// traité comme un shard saturé : jamais une absence de job affirmée).
pub static CLAIM_STALL_SKIP_MS: AtomicU64 = AtomicU64::new(100);

/// Échéance (ms) d'une recherche exhaustive Get/Cancel ; au-delà, la recherche est incomplète (erreur technique).
pub static SWEEP_TIMEOUT_MS: AtomicU64 = AtomicU64::new(5_000);

/// Issue distincte d'une recherche exhaustive ; l'adaptateur réseau n'intervient qu'à `into_result`.
enum Sweep<T = Observation> {
    Absent,
    One(usize, T),
    Many(Vec<usize>),
    Incomplete(EngineError),
}

impl<T> Sweep<T> {
    fn into_result(self) -> Result<(usize, T)> {
        match self {
            Sweep::Absent => Err(EngineError::new(ErrorCode::NotFound, "job not found")),
            Sweep::One(i, o) => Ok((i, o)),
            Sweep::Many(v) => Err(IdentityError::Ambiguous.into_engine_error(&format!("job_id present on shards {v:?}"))),
            Sweep::Incomplete(e) => Err(e),
        }
    }
}

pub struct Engine {
    me: std::sync::Weak<Engine>,
    cfg: Arc<Config>,
    shards: Vec<ShardTx>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    notifier: Arc<Notifier>,
    next_claim_shard: AtomicUsize,
    id_counter: AtomicU64,
    /// Jeton d'instance (128 bits aléatoires, tiré à l'ouverture de ce moteur) : lie les connexions Exact (R12-1). 0 = indisponible.
    instance: u128,
    shutting_down: AtomicBool,
    lock: Mutex<Option<DataDirLock>>,
    /// Prototype Zero-Dispatch : shard 0 (et son WAL) confié au réacteur.
    #[cfg(any(test, target_os = "linux"))]
    direct: Mutex<Vec<Option<(Shard, Option<Durable>, Arc<Mailbox>)>>>,
    /// SPSC expérimental : lanes des producteurs (réacteurs) non encore installées ; vide par défaut.
    lane_prods: Mutex<Vec<Option<spsc::ProducerSide>>>,
    /// C1 expérimental (Push-only) : None par défaut.
    capacity: Option<Arc<CapacityController>>,
    /// C2.4-c3 : registre CHANNELS validé au démarrage (None en Memory ou sans répertoire de données).
    registry: Option<Arc<solid_engine_storage::channels::ChannelRegistry>>,
}

/// Mode direct (shards confiés aux réacteurs) : Linux uniquement (et tests).
pub(crate) fn direct_enabled() -> bool {
    cfg!(any(test, target_os = "linux")) && std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok()
}

/// Activation SPSC depuis l'environnement (démarrage uniquement). Défaut : désactivée. Hors Linux : MPSC maintenu.
fn spsc_opts_from_env() -> std::result::Result<Option<SpscOpts>, String> {
    if std::env::var("SOLID_ENGINE_SPSC").as_deref() != Ok("1") {
        return Ok(None);
    }
    if !cfg!(target_os = "linux") {
        eprintln!("SOLID_ENGINE_SPSC=1 ignoré : réacteurs Linux uniquement, chemin MPSC maintenu");
        return Ok(None);
    }
    if direct_enabled() {
        return Err("SOLID_ENGINE_SPSC=1 incompatible avec SOLID_ENGINE_REACTOR_DIRECT".into());
    }
    let producers = std::env::var("SOLID_ENGINE_REACTORS").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(0);
    if producers == 0 {
        return Err("SOLID_ENGINE_SPSC=1 requiert SOLID_ENGINE_REACTORS>0 (le réacteur est le producteur exclusif)".into());
    }
    let slots = match std::env::var("SOLID_ENGINE_SPSC_SLOTS") {
        Ok(v) => v.parse::<usize>().map_err(|_| format!("SOLID_ENGINE_SPSC_SLOTS invalide: {v}"))?,
        Err(_) => solid_engine_spsc::capacity::DEFAULT_SLOTS,
    };
    Ok(Some(SpscOpts { producers, slots }))
}

fn wake_result(r: std::result::Result<(), TrySendError<Cmd>>) -> solid_engine_core::capacity::WakeResult {
    use solid_engine_core::capacity::WakeResult;
    match r {
        Ok(()) => WakeResult::Sent,
        Err(TrySendError::Full(_)) => WakeResult::Full,
        Err(TrySendError::Disconnected(_)) => WakeResult::Gone,
    }
}

impl Engine {
    pub(crate) fn instance(&self) -> u128 {
        self.instance
    }

    /// `SOLID_ENGINE_WAL_CAPACITY_BYTES=<limite>` active le contrôle expérimental de l'admission des Push (désactivé
    /// sinon). Ce n'est PAS un plafond WAL global : les autres écritures ne sont pas financées.
    /// Registre CHANNELS validé (lecture seule ; aucune création n'est exposée avant c3-opérations).
    pub fn channel_registry(&self) -> Option<&Arc<solid_engine_storage::channels::ChannelRegistry>> {
        self.registry.as_ref()
    }

    /// C2.4-c3 / D131 : résolution ou création durable d'un nom de channel Exact. Chemin froid, hors Push/Claim/Ack : le verrou
    /// du registre n'est jamais pris par une commande de job. Le retour n'a lieu qu'après la preuve de persistance
    /// (marqueur META, en-tête et enregistrement CHANNELS synchronisés) ; en Memory ou sans registre : refus explicite.
    pub fn resolve_channel(&self, name: &str, create: bool) -> std::result::Result<solid_engine_core::channel_ref::ChannelRef, EngineError> {
        self.resolve_channel_flag(name, create).map(|(r, _)| r)
    }

    /// Comme `resolve_channel`, avec l'indication « créé par cet appel ». `create = false` ne crée jamais de mapping. Une erreur
    /// `Internal` après `create = true` est indéterminée (la persistance a pu aboutir) : la répétition est sans danger car la création
    /// est idempotente par nom et ne touche aucun job ; le registre se ferme après une telle erreur (aucune réutilisation d'identité).
    pub fn resolve_channel_flag(&self, name: &str, create: bool) -> std::result::Result<(solid_engine_core::channel_ref::ChannelRef, bool), EngineError> {
        use solid_engine_storage::channels::{ChannelError, Resolved};
        let reg = self.registry.as_ref().ok_or_else(|| EngineError::new(ErrorCode::BadRequest, "channels Exact indisponibles (registre absent)"))?;
        if !create {
            return reg.lookup(name).map(|r| (r, false)).ok_or_else(|| EngineError::new(ErrorCode::NotFound, format!("channel {name:?} inconnu")));
        }
        match reg.resolve_or_create(name) {
            Ok(Resolved::Created(r)) => Ok((r, true)),
            Ok(Resolved::Existing(r)) => Ok((r, false)),
            Err(e @ (ChannelError::QuotaExhausted { .. } | ChannelError::IdSpaceExhausted)) => Err(EngineError::new(ErrorCode::Overloaded, e.to_string())),
            Err(ChannelError::Name(e)) => Err(EngineError::new(ErrorCode::BadRequest, format!("{e:?}"))),
            Err(e) => Err(EngineError::new(ErrorCode::Internal, e.to_string())),
        }
    }

    /// D174 : validation d'une référence AVANT toute mutation ou envoi de commande. Legacy : toujours acceptée (comportement
    /// historique). Exact : doit être publiée ; une seule lecture atomique, aucun verrou ni allocation.
    pub(crate) fn check_ref(&self, channel: solid_engine_core::channel_ref::ChannelRef) -> Result<()> {
        use solid_engine_core::channel_ref::ChannelKind;
        match channel.kind() {
            ChannelKind::Legacy(_) => Ok(()),
            ChannelKind::Exact(_) => match &self.registry {
                Some(r) if r.is_published(channel) => Ok(()),
                _ => Err(EngineError::new(ErrorCode::BadRequest, "channel Exact non publié")),
            },
        }
    }

    /// C2.4-c3 : push vers une référence Legacy ou Exact. Legacy : strictement le chemin historique (`push`). Exact : routage
    /// `shard_for_ref`, aucun effet si la référence n'est pas publiée ; l'identité est portée par la commande jusqu'au shard.
    pub fn push_ref(&self, channel: solid_engine_core::channel_ref::ChannelRef, mut req: PushRequest) -> Result<PushOutcome> {
        use solid_engine_core::channel_ref::ChannelKind;
        self.check_ref(channel)?;
        if let ChannelKind::Legacy(id) = channel.kind() {
            req.channel_id = id;
            return self.push(req);
        }
        let (tx, rx) = std::sync::mpsc::channel();
        self.arc().push_attempt_ref(channel, req, 1, Box::new(move |r| {
            let _ = tx.send(r);
        }));
        rx.recv().unwrap_or_else(|_| Err(response_lost()))
    }

    /// Lot Exact : refus de toute la requête avant mutation si la référence n'est pas publiée ; sinon un résultat par job.
    pub fn push_many_ref(&self, channel: solid_engine_core::channel_ref::ChannelRef, mut reqs: Vec<PushRequest>) -> Result<Vec<Result<PushOutcome>>> {
        self.check_ref(channel)?;
        if let Some(id) = channel.legacy_id() {
            reqs.iter_mut().for_each(|r| r.channel_id = id);
            return Ok(self.push_many(reqs));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        self.push_many_async_ref(channel, reqs, move |r| {
            let _ = tx.send(r);
        });
        Ok(rx.recv().unwrap_or_default())
    }

    /// Réservation d'un job avec attente (`wait_ms`), Exact ou Legacy ; un seul job, soumis au budget de réponse.
    pub fn claim_ref(&self, channel: solid_engine_core::channel_ref::ChannelRef, lease_ms: u32, wait_ms: u32) -> Result<Option<ClaimedJob>> {
        self.claim_ref_gated(channel, lease_ms, wait_ms, None)
    }

    pub(crate) fn claim_ref_gated(&self, channel: solid_engine_core::channel_ref::ChannelRef, lease_ms: u32, wait_ms: u32, gate: Option<Arc<CancelGate>>) -> Result<Option<ClaimedJob>> {
        if let Some(id) = channel.legacy_id() {
            self.check_ref(channel)?;
            return self.claim_gated(id, lease_ms, wait_ms, gate);
        }
        Ok(self.claim_batch_wait_ref_gated(channel, lease_ms, 1, wait_ms, gate)?.pop())
    }

    /// `ClaimBatch` Exact : même boucle d'attente que `claim_batch_wait`, même budget d'octets.
    pub fn claim_batch_wait_ref(&self, channel: solid_engine_core::channel_ref::ChannelRef, lease_ms: u32, max: usize, wait_ms: u32) -> Result<Vec<ClaimedJob>> {
        self.claim_batch_wait_ref_gated(channel, lease_ms, max, wait_ms, None)
    }

    pub(crate) fn claim_batch_wait_ref_gated(&self, channel: solid_engine_core::channel_ref::ChannelRef, lease_ms: u32, max: usize, wait_ms: u32, gate: Option<Arc<CancelGate>>) -> Result<Vec<ClaimedJob>> {
        self.check_ref(channel)?;
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            match self.try_claim_many_ref_gated(channel, lease_ms, max, self.claim_budget(), gate.clone()) {
                Ok(jobs) if !jobs.is_empty() => return Ok(jobs),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline.checked_duration_since(Instant::now()).filter(|d| !d.is_zero()) else {
                return Ok(Vec::new());
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// C2.4-c3 : réservation groupée sur une référence. Exact : balayage des shards identique à Legacy (`try_claim_many_within`).
    pub fn try_claim_many_ref(&self, channel: solid_engine_core::channel_ref::ChannelRef, lease_ms: u32, max: usize, budget: usize) -> Result<Vec<ClaimedJob>> {
        self.try_claim_many_ref_gated(channel, lease_ms, max, budget, None)
    }

    pub(crate) fn try_claim_many_ref_gated(&self, channel: solid_engine_core::channel_ref::ChannelRef, lease_ms: u32, max: usize, budget: usize, gate: Option<Arc<CancelGate>>) -> Result<Vec<ClaimedJob>> {
        use solid_engine_core::channel_ref::ChannelKind;
        self.check_ref(channel)?;
        if let ChannelKind::Legacy(id) = channel.kind() {
            return self.try_claim_many_within_gated(id, lease_ms, max, budget, gate);
        }
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let (mut jobs, mut left, mut first_err) = (Vec::new(), budget, None);
        let mut held = Held::default();
        for i in 0..n {
            let want = max.saturating_sub(jobs.len().saturating_add(held.count));
            if want == 0 {
                break;
            }
            let grant = left.saturating_sub(held.bytes);
            match self.claim_call((start + i) % n, |reply| Cmd::ClaimManyRef { channel, lease_ms, max: want, budget: grant, gate: gate.clone(), reply }) {
                Ok(mut got) => {
                    left = left.saturating_sub(claimed_cost_sum(&got));
                    jobs.append(&mut got)
                }
                Err(e) if !e.is_not_executed() => {
                    held.hold(want, grant);
                    note_claim_error(&mut first_err, e)
                }
                Err(e) if e.code == ErrorCode::Overloaded => note_claim_error(&mut first_err, e),
                Err(_) if !jobs.is_empty() => break,
                Err(e) if e.code == ErrorCode::Internal || is_claim_too_large(&e) => note_claim_error(&mut first_err, e),
                Err(e) => return Err(merge_claim_terminal(first_err.take(), e)),
            }
        }
        match first_err {
            Some(e) if jobs.is_empty() => Err(e),
            _ => Ok(jobs),
        }
    }

    pub fn start(cfg: Config) -> std::result::Result<Arc<Self>, String> {
        let cap = std::env::var("SOLID_ENGINE_WAL_CAPACITY_BYTES").ok().and_then(|v| v.parse::<u64>().ok());
        Self::start_with_capacity(cfg, cap)
    }

    /// Comme `start`, avec la limite fournie par l'appelant. Sans effet en mode Memory (aucun WAL).
    pub fn start_with_capacity(cfg: Config, capacity: Option<u64>) -> std::result::Result<Arc<Self>, String> {
        let spsc = spsc_opts_from_env()?;
        Self::start_inner(cfg, capacity, spsc)
    }

    /// Activation expérimentale explicite des lanes SPSC (G3-b2), fixée pour toute la vie du moteur. Réservé aux
    /// qualifications : le chemin par défaut (`start`) n'active rien sans `SOLID_ENGINE_SPSC=1`.
    #[doc(hidden)]
    pub fn start_experimental_spsc(cfg: Config, opts: SpscOpts) -> std::result::Result<Arc<Self>, String> {
        if direct_enabled() {
            return Err("SPSC: incompatible avec SOLID_ENGINE_REACTOR_DIRECT".into());
        }
        Self::start_inner(cfg, None, Some(opts))
    }

    /// Installe sur le thread courant les lanes du producteur `index` (réacteur). Une seule fois par producteur.
    #[doc(hidden)]
    pub fn install_lane_producers(&self, index: usize) -> bool {
        match self.lane_prods.lock().unwrap().get_mut(index).and_then(|s| s.take()) {
            Some(side) => {
                spsc::install(side);
                true
            }
            None => false,
        }
    }

    /// Retire les lanes du thread courant (le producteur est détruit : la lane reste consommée jusqu'à son vidage).
    #[doc(hidden)]
    pub fn uninstall_lane_producers(&self) {
        spsc::uninstall();
    }

    /// Qualification uniquement : commande MPSC non éligible (Cancel) soumise sans attente, depuis le thread courant.
    #[cfg(feature = "spsc-test-hooks")]
    #[doc(hidden)]
    pub fn test_cancel_async(&self, shard: usize, job_id: u128, done: impl FnOnce(Result<()>) + Send + 'static) {
        self.call_async(shard, |r| Cmd::Cancel(job_id, r), done);
    }

    /// Qualification uniquement : taille planifiée (en-têtes + slots) des lanes, et taille de `Cmd`.
    #[cfg(feature = "spsc-test-hooks")]
    #[doc(hidden)]
    pub fn spsc_plan_bytes(producers: usize, shards: usize, slots: usize) -> std::result::Result<(usize, usize), String> {
        solid_engine_spsc::capacity::plan::<Cmd>(producers, shards, slots).map(|b| (b, std::mem::size_of::<Cmd>())).map_err(|e| format!("{e:?}"))
    }

    /// Couvre les publications SPSC du thread courant avant une requête multi-shard ou un thread temporaire (D2).
    /// Refus = non-admission de la requête (aucune responsabilité engagée). Sans lanes : sans effet.
    #[doc(hidden)]
    pub fn lane_fence(&self) -> Result<()> {
        spsc::fence_all().map_err(|e| match e {
            TrySendError::Full(()) => EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full"),
            TrySendError::Disconnected(()) => self.shard_gone(),
        })
    }

    fn start_inner(cfg: Config, capacity: Option<u64>, spsc_opts: Option<SpscOpts>) -> std::result::Result<Arc<Self>, String> {
        if spsc_opts.is_some() && direct_enabled() {
            return Err("SPSC: incompatible avec SOLID_ENGINE_REACTOR_DIRECT".into());
        }
        cfg.validate()?;
        let capacity = capacity.filter(|_| cfg.storage.durability != Durability::Memory).map(CapacityController::new);
        if let Some(c) = capacity.as_ref().filter(|c| c.pressure_enabled()) {
            // Le contrôleur est global : une demande locale à un shard ne peut pas prouver qu'elle libère de la capacité
            // pour un autre. Le snapshot sous pression est donc inactif au-delà d'un shard, et sans ses prérequis.
            let multi = cfg.engine.shards != 1
                && std::env::var("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD").is_ok_and(|v| v == "1");
            c.set_pressure_multi(multi);
            let reason = if cfg.engine.shards != 1 && !multi {
                Some("plus d'un shard")
            } else if !(c.explicit_sync_enabled() && capacity_release_enabled()) {
                Some("SOLID_ENGINE_WAL_CAPACITY_RELEASE=1 et SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC=1 requis")
            } else {
                None
            };
            if let Some(r) = reason {
                eprintln!("snapshot sous pression de capacité désactivé : {r}");
                c.set_pressure(false);
            }
        }
        let cfg = Arc::new(cfg);
        // C2.1 / ENGINE_GEN : pré-contrôle en lecture seule, admissions fermées ; `publish_gen` = ENGINE_GEN à publier une
        // fois tous les INCARNATION établis.
        let mut publish_gen = false;
        let mut validator: Option<solid_engine_storage::ExactValidator> = None;
        let mut authority: Option<Arc<solid_engine_core::incarnation::DirAuthority>> = None;
        let registry: Option<Arc<solid_engine_storage::channels::ChannelRegistry>>;
        let lock = match (&cfg.storage.durability, &cfg.storage.data_dir) {
            // D176 : registre volatile (bijection, quota, non-réutilisation pendant la session), aucun fichier META/CHANNELS.
            (Durability::Memory, _) | (_, None) => {
                registry = Some(Arc::new(solid_engine_storage::channels::ChannelRegistry::in_memory(solid_engine_storage::channels::DEFAULT_QUOTA)));
                None
            }
            (_, Some(dir)) => {
                let l = lock_data_dir(Path::new(dir), cfg.engine.shards).map_err(|e| e.to_string())?;
                publish_gen = solid_engine_storage::engine_gen::precheck(Path::new(dir), cfg.engine.shards)
                    .map_err(|e| e.to_string())?;
                // C2.4-c1 : validation de CHANNELS avant toute admission. Sans marqueur META : aucun accès (usage legacy inchangé).
                let reg = Arc::new(
                    solid_engine_storage::channels::ChannelRegistry::open(
                        &l,
                        Path::new(dir),
                        cfg.engine.shards,
                        solid_engine_storage::channels::DEFAULT_QUOTA,
                    )
                    .map_err(|e| e.to_string())?,
                );
                // C2.4-c3 : le registre validé gouverne la recovery (références Exact des WAL/snapshots).
                let r = reg.clone();
                validator = Some(Arc::new(move |c| r.is_published(c)) as solid_engine_storage::ExactValidator);
                registry = Some(reg);
                authority = Some(l.authority());
                Some(l)
            }
        };
        let notifier = Arc::new(Notifier::default());
        let (mut senders, mut threads) = (Vec::new(), Vec::new());
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        #[cfg(any(test, target_os = "linux"))]
        let mut direct = Vec::new();
        #[cfg(any(test, target_os = "linux"))]
        let spawned = if direct_enabled() {
            for id in 0..cfg.engine.shards {
                let (shard, durable) = open_shard(id, &cfg, capacity.clone(), validator.clone(), authority.as_deref())?;
                let mailbox = Arc::new(Mailbox::new_unopened(cfg.engine.mailbox_capacity));
                senders.push(ShardTx::Mailbox(mailbox.clone()));
                if let Some(c) = capacity.as_ref() {
                    let mb = mailbox.clone();
                    c.register_wake_sender(id as u16, Box::new(move |epoch| wake_result(mb.push(Cmd::PressureWake(epoch)))));
                }
                direct.push(Some((shard, durable, mailbox)));
            }
            0
        } else {
            cfg.engine.shards
        };
        #[cfg(not(any(test, target_os = "linux")))]
        let spawned = cfg.engine.shards;
        // SPSC : lanes créées avant tout thread de shard ; capacité refusée avant admission. Les mailboxes sont créées ici
        // pour que les producteurs portent le même `SyncSender` que `ShardTx::Channel`.
        let mut chans: Vec<(SyncSender<Cmd>, Receiver<Cmd>)> = (0..spawned).map(|_| sync_channel(cfg.engine.mailbox_capacity)).collect();
        let mut lane_sets: Vec<Option<spsc::LaneSet>> = (0..spawned).map(|_| None).collect();
        let mut lane_prods = Vec::new();
        if let Some(o) = spsc_opts {
            let txs: Vec<SyncSender<Cmd>> = chans.iter().map(|(tx, _)| tx.clone()).collect();
            let (sets, sides) = spsc::build(o, &txs, cfg.engine.mailbox_capacity)?;
            lane_sets = sets.into_iter().map(Some).collect();
            lane_prods = sides.into_iter().map(Some).collect();
        }
        for (id, ((tx, rx), lanes)) in chans.drain(..).zip(lane_sets.into_iter()).enumerate() {
            let busy = Arc::new(AtomicU64::new(0));
            let (n, c, r, cap, val, b, auth) = (notifier.clone(), cfg.clone(), ready_tx.clone(), capacity.clone(), validator.clone(), busy.clone(), authority.clone());
            #[cfg(feature = "spawn-fault-injection")]
            let injected = spawn_fault_hit(id);
            #[cfg(not(feature = "spawn-fault-injection"))]
            let injected = false;
            let spawned_thread = if injected {
                Err(std::io::Error::other("injected shard thread spawn failure"))
            } else {
                std::thread::Builder::new().name(format!("shard-{id}")).spawn(move || shard_thread(id, c, rx, lanes, n, r, cap, val, b, auth))
            };
            let t = match spawned_thread {
                Ok(t) => t,
                Err(e) => {
                    // G3-b2-R1 (D1354) : les shards déjà lancés sont arrêtés et joints avant de libérer le verrou du stockage.
                    abort_start(&senders, &notifier, std::mem::take(&mut threads));
                    return Err(e.to_string());
                }
            };
            senders.push(ShardTx::Channel(tx.clone(), busy));
            if let Some(c) = capacity.as_ref() {
                c.register_wake_sender(id as u16, Box::new(move |epoch| wake_result(tx.try_send(Cmd::PressureWake(epoch)))));
            }
            threads.push(t);
        }
        drop(ready_tx);
        // La récupération des shards est parallèle ; aucune connexion n'est acceptée avant la fin.
        for _ in 0..spawned {
            let failed = match ready_rx.recv() {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => e,
                Err(_) => "a shard thread terminated during recovery".to_string(),
            };
            // G3-b2-R1 : le verrou du stockage ne doit pas survivre à des threads qui pourraient encore écrire : on les arrête et on les joint.
            abort_start(&senders, &notifier, std::mem::take(&mut threads));
            return Err(failed);
        }
        if publish_gen {
            if let Some(dir) = cfg.storage.data_dir.as_deref() {
                if let Err(e) = solid_engine_storage::engine_gen::publish(Path::new(dir), cfg.engine.shards) {
                    abort_start(&senders, &notifier, std::mem::take(&mut threads));
                    return Err(e.to_string());
                }
                eprintln!("ENGINE_GEN publié durablement ({} shard(s))", cfg.engine.shards);
            }
        }
        Ok(Arc::new_cyclic(|me| Self {
            me: me.clone(),
            cfg,
            shards: senders,
            threads: Mutex::new(threads),
            notifier,
            next_claim_shard: AtomicUsize::new(0),
            id_counter: AtomicU64::new(1),
            instance: crate::net::fresh_instance_token(),
            shutting_down: AtomicBool::new(false),
            lock: Mutex::new(lock),
            registry,
            #[cfg(any(test, target_os = "linux"))]
            direct: Mutex::new(direct),
            lane_prods: Mutex::new(lane_prods),
            capacity,
        }))
    }

    /// C1c : le snapshot sous pression de capacité est-il réellement actif (flag, un seul shard, prérequis) ?
    pub fn capacity_pressure_active(&self) -> bool {
        self.capacity.as_ref().is_some_and(|c| c.pressure_enabled())
    }

    /// Diagnostic du contrôleur C1 (None si désactivé).
    pub fn capacity_diag(&self) -> Option<solid_engine_core::capacity::Diag> {
        self.capacity.as_ref().map(|c| c.diag())
    }

    /// Crédits en attente de sync par shard (diagnostic).
    pub fn capacity_pending_by_shard(&self) -> Vec<(u16, u64)> {
        self.capacity.as_ref().map(|c| c.pending_by_shard()).unwrap_or_default()
    }

    /// Contrôleur de capacité (validation uniquement : feature `snapshot-fault-injection`).
    #[cfg(feature = "snapshot-fault-injection")]
    pub fn capacity_controller(&self) -> Option<Arc<solid_engine_core::capacity::CapacityController>> {
        self.capacity.clone()
    }

    /// Validation uniquement : bloque le thread du shard jusqu'à `StallGate::release` (commande en file comme les autres).
    #[cfg(feature = "snapshot-fault-injection")]
    pub fn stall_shard(&self, shard: usize) -> Arc<StallGate> {
        let gate = Arc::new(StallGate::default());
        self.shards[shard].try_send(Cmd::TestStall(gate.clone())).ok().expect("file du shard pleine");
        gate
    }

    /// Validation uniquement : la Mailbox du shard ne signale plus son eventfd (le réacteur ne se réveille alors que par sondage).
    #[cfg(all(feature = "snapshot-fault-injection", target_os = "linux"))]
    pub fn suppress_mailbox_wake_fd(&self, shard: usize, on: bool) {
        if let ShardTx::Mailbox(m) = &self.shards[shard] {
            m.no_wake_fd.store(on, Ordering::SeqCst);
        }
    }

    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn take_direct(&self, id: usize) -> Option<(Shard, Option<Durable>, Arc<Mailbox>)> {
        self.direct.lock().unwrap().get_mut(id)?.take()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn notify_ready(&self) {
        self.notifier.notify();
    }

    /// Un réacteur « affamé » (abonnés sans job local) est réveillé quand un job devient prêt ailleurs.
    #[cfg(target_os = "linux")]
    pub(crate) fn register_waker(&self, hungry: Arc<AtomicBool>, fd: i32) {
        self.notifier.wakers.write().unwrap().push((hungry, fd));
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn notify_ticks(&self) -> u64 {
        self.notifier.ticks.load(Ordering::Acquire)
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        for s in &self.shards {
            let _ = s.try_send(Cmd::Shutdown);
        }
        self.notifier.notify();
        for t in self.threads.lock().unwrap().drain(..) {
            let _ = t.join();
        }
        self.lock.lock().unwrap().take();
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    /// Appel d'un balayage de réservation synchrone : un shard dont le thread est dans le même lot depuis `CLAIM_STALL_SKIP_MS`
    /// n'est pas sollicité. Non-admission prouvée (rien n'est envoyé) : aucune responsabilité engagée, aucun budget consommé ;
    /// l'appelant traite le refus comme celui d'un shard saturé. Les commandes déjà admises ne sont jamais abandonnées.
    fn claim_call<T: Send + 'static>(&self, shard: usize, make: impl FnOnce(Reply<T>) -> Cmd) -> Result<T> {
        if self.shards[shard].stalled() {
            return Err(EngineError::not_executed(ErrorCode::Overloaded, "shard busy: not admitted"));
        }
        self.call(shard, make)
    }

    fn call<T: Send + 'static>(
        &self,
        shard: usize,
        make: impl FnOnce(Reply<T>) -> Cmd,
    ) -> Result<T> {
        let (tx, rx) = sync_channel(1);
        let reply = Reply::new(move |r| {
            let _ = tx.send(r);
        });
        match self.shards[shard].send_routed(shard, make(reply)) {
            Ok(()) => {}
            // Refus = non-admission : la commande rendue est défusée (réponse d'erreur à l'appelant), jamais détruite armée.
            Err(TrySendError::Full(c)) => {
                let e = EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full");
                refuse_cmd(c, &e);
                return Err(e);
            }
            Err(TrySendError::Disconnected(c)) => {
                let e = self.shard_gone();
                refuse_cmd(c, &e);
                return Err(e);
            }
        }
        rx.recv().map_err(|_| response_lost())?
    }

    /// Variante sans attente : `done` est appelé quand la réponse est libérée (après le fsync
    /// en `strict`). Il s'exécute sur un thread du moteur et ne doit donc jamais bloquer.
    fn call_async<T: Send + 'static>(
        &self,
        shard: usize,
        make: impl FnOnce(Reply<T>) -> Cmd,
        done: impl FnOnce(Result<T>) + Send + 'static,
    ) {
        type Slot<T> = Arc<Mutex<Option<Box<dyn FnOnce(Result<T>) + Send>>>>;
        let slot: Slot<T> = Arc::new(Mutex::new(Some(Box::new(done))));
        let from_shard = slot.clone();
        let reply = Reply::new(move |r| {
            if let Some(done) = from_shard.lock().unwrap().take() {
                done(r);
            }
        });
        let (cmd, error) = match self.shards[shard].send_routed(shard, make(reply)) {
            Ok(()) => return,
            Err(TrySendError::Full(c)) => (c, EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full")),
            Err(TrySendError::Disconnected(c)) => (c, self.shard_gone()),
        };
        // Non-admission : la commande rendue est défusée par sa propre réponse d'erreur (une seule fois, via `slot`).
        refuse_cmd(cmd, &error);
        let done = slot.lock().unwrap().take();
        if let Some(done) = done {
            done(Err(error));
        }
    }

    /// Erreur d'une commande refusée parce que son shard n'a plus de consommateur. Le code reste `ShuttingDown`
    /// (protocole public inchangé) ; seul le message distingue un shard perdu d'un arrêt du moteur.
    pub(crate) fn shard_gone(&self) -> EngineError {
        // Commande rendue ou jamais consommée : non-admission prouvée dans tous les appels.
        if self.is_shutting_down() {
            shutting_down().into_not_executed()
        } else {
            shard_unavailable()
        }
    }

    /// Fin de vie du consommateur de la mailbox `shard` (réacteur terminé, normalement ou par panique) : scelle,
    /// récupère les commandes encore en file puis les finalise hors verrou, chacune isolée des autres.
    /// Les commandes déjà extraites par le réacteur (pending, waiters) ne sont pas concernées (R1-B).
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn abandon_mailbox(&self, shard: usize, mb: &Mailbox, panicked: bool) {
        let cmds = mb.close_and_drain();
        let ctl = self.capacity.as_ref();
        if let (true, Some(c)) = (panicked, ctl) {
            // Un cycle `Wanted` est abandonné, un cycle `InFlight` jamais touché ; le donneur mort n'est plus sélectionné.
            c.pressure_handle(shard as u16).mark_terminal(c);
        }
        let error = self.shard_gone();
        let (n, mut failed) = (cmds.len(), 0u64);
        for cmd in cmds {
            // Un `PressureWake` drainé ne libère rien ici : son cycle est déjà abandonné par `mark_terminal` (panic) ;
            // hors panic, le dernier tour du reactor a appliqué toute la file.
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| refuse_cmd(cmd, &error)));
            if let Err(payload) = r {
                failed += 1;
                // La destruction du payload peut elle-même paniquer.
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
            }
        }
        R1_PANICS.fetch_add(panicked as u64, Ordering::Relaxed);
        R1_DRAINED.fetch_add(n as u64, Ordering::Relaxed);
        R1_CALLBACK_PANICS.fetch_add(failed, Ordering::Relaxed);
        if panicked || n > 0 || failed > 0 {
            eprintln!("shard {shard}: réacteur terminé (panic={panicked}), {n} commande(s) en file refusée(s), {failed} callback(s) en panic");
        }
    }

    /// Routage d'un push ; renvoie le shard et si l'identifiant vient d'être généré par le moteur.
    pub(crate) fn push_shard(&self, req: &mut PushRequest) -> (usize, bool) {
        let auto = req.job_id == 0;
        if auto {
            req.job_id = self.generate_id();
        }
        let shard = if req.partition_key.is_empty() {
            shard_for(req.channel_id, &req.job_id.to_le_bytes(), self.shards.len())
        } else {
            shard_for(req.channel_id, &req.partition_key, self.shards.len())
        };
        (shard, auto)
    }

    /// Routage d'un push Exact ; même génération d'identifiant que `push_shard`, placement `shard_for_ref`.
    pub(crate) fn push_shard_ref(&self, channel: solid_engine_core::channel_ref::ChannelRef, req: &mut PushRequest) -> (usize, bool) {
        let auto = req.job_id == 0;
        if auto {
            req.job_id = self.generate_id();
        }
        let id_bytes = req.job_id.to_le_bytes();
        let key: &[u8] = if req.partition_key.is_empty() { &id_bytes } else { &req.partition_key };
        (shard_for_ref(channel, key, self.shards.len()), auto)
    }

    /// Équivalent Exact de `push_attempt` : même règle de réémission (collision d'identifiant automatique seulement, 16 essais).
    fn push_attempt_ref(
        self: &Arc<Self>,
        channel: solid_engine_core::channel_ref::ChannelRef,
        mut req: PushRequest,
        attempt: usize,
        done: Box<dyn FnOnce(Result<PushOutcome>) + Send>,
    ) -> usize {
        let (shard, auto) = self.push_shard_ref(channel, &mut req);
        let engine = self.clone();
        self.call_async(shard, |r| Cmd::PushRef(channel, req, auto, r), move |res| match res {
            Ok(AutoPush::Done(o)) => done(Ok(o)),
            Ok(AutoPush::Collision(mut req)) => {
                if attempt >= AUTO_ID_ATTEMPTS {
                    done(Err(EngineError::new(ErrorCode::Internal, "auto_id_collisions")));
                } else {
                    req.job_id = 0;
                    engine.push_attempt_ref(channel, req, attempt + 1, done);
                }
            }
            Err(e) => done(Err(e)),
        });
        shard
    }

    /// Un essai de push. Une réémission n'a lieu que sur `AutoPush::Collision` (absence d'effet prouvée par le shard
    /// propriétaire) ; toute autre issue (erreur, refus, arrêt, shard perdu) est rendue telle quelle. 16 essais au plus.
    fn push_attempt(
        self: &Arc<Self>,
        mut req: PushRequest,
        attempt: usize,
        done: Box<dyn FnOnce(Result<PushOutcome>) + Send>,
    ) -> usize {
        let (shard, auto) = self.push_shard(&mut req);
        let engine = self.clone();
        self.call_async(shard, |r| Cmd::Push(req, auto, r), move |res| match res {
            Ok(AutoPush::Done(o)) => done(Ok(o)),
            Ok(AutoPush::Collision(mut req)) => {
                if attempt >= AUTO_ID_ATTEMPTS {
                    done(Err(EngineError::new(ErrorCode::Internal, "auto_id_collisions")));
                } else {
                    req.job_id = 0;
                    engine.push_attempt(req, attempt + 1, done);
                }
            }
            Err(e) => done(Err(e)),
        });
        shard
    }

    /// Poignée `Arc` du moteur pour les réémissions asynchrones (le moteur n'existe que sous `Arc`, via `start`).
    fn arc(&self) -> Arc<Self> {
        self.me.upgrade().expect("moteur détenu par un Arc")
    }

    pub fn push(&self, req: PushRequest) -> Result<PushOutcome> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.arc().push_attempt(req, 1, Box::new(move |r| {
            let _ = tx.send(r);
        }));
        rx.recv().unwrap_or_else(|_| Err(response_lost()))
    }

    /// Renvoie le shard visé, pour que l'appelant puisse y rattacher ses réservations suivantes.
    pub fn push_async(
        &self,
        req: PushRequest,
        done: impl FnOnce(Result<PushOutcome>) + Send + 'static,
    ) -> usize {
        self.arc().push_attempt(req, 1, Box::new(done))
    }

    /// Publication groupée : une commande par shard concerné (routage identique à `push`), résultats
    /// individuels dans l'ordre d'entrée. Chaque groupe n'est libéré qu'une fois ses jobs durables ;
    /// en cas d'échec d'un shard, seuls ses jobs sont en erreur (succès partiel possible, rejeu idempotent
    /// grâce au `job_id`). Seuls les éléments à identifiant automatique en collision sont réémis, individuellement.
    pub fn push_many_async(
        &self,
        reqs: Vec<PushRequest>,
        done: impl FnOnce(Vec<Result<PushOutcome>>) + Send + 'static,
    ) {
        self.push_many_core(None, reqs, done)
    }

    /// Publication groupée Exact : la référence doit être publiée (vérifiée par l'appelant via `check_ref`).
    pub(crate) fn push_many_async_ref(
        &self,
        channel: solid_engine_core::channel_ref::ChannelRef,
        reqs: Vec<PushRequest>,
        done: impl FnOnce(Vec<Result<PushOutcome>>) + Send + 'static,
    ) {
        self.push_many_core(Some(channel), reqs, done)
    }

    /// Noyau commun : `None` = Legacy (`channel_id` de chaque requête), `Some` = une référence Exact pour tout le lot.
    fn push_many_core(
        &self,
        channel: Option<solid_engine_core::channel_ref::ChannelRef>,
        reqs: Vec<PushRequest>,
        done: impl FnOnce(Vec<Result<PushOutcome>>) + Send + 'static,
    ) {
        struct Gather {
            results: Vec<Option<Result<PushOutcome>>>,
            remaining: usize,
            done: Option<Box<dyn FnOnce(Vec<Result<PushOutcome>>) + Send>>,
        }
        type Shared = Arc<Mutex<Gather>>;
        fn settle(gather: &Shared, sets: Vec<(usize, Result<PushOutcome>)>, extra: usize, finished_units: usize) {
            let finished = {
                let mut g = gather.lock().unwrap();
                for (i, r) in sets {
                    g.results[i] = Some(r);
                }
                g.remaining += extra;
                g.remaining -= finished_units;
                if g.remaining == 0 {
                    let results = std::mem::take(&mut g.results);
                    g.done.take().map(|d| (d, results))
                } else {
                    None
                }
            };
            if let Some((done, results)) = finished {
                done(results.into_iter().map(|r| r.unwrap_or_else(|| Err(response_lost()))).collect());
            }
        }
        let n = reqs.len();
        if n == 0 {
            return done(Vec::new());
        }
        let mut groups: Vec<(Vec<usize>, Vec<(PushRequest, bool)>)> =
            (0..self.shards.len()).map(|_| Default::default()).collect();
        for (i, mut req) in reqs.into_iter().enumerate() {
            let (shard, auto) = match channel {
                None => self.push_shard(&mut req),
                Some(c) => self.push_shard_ref(c, &mut req),
            };
            groups[shard].0.push(i);
            groups[shard].1.push((req, auto));
        }
        let used = groups.iter().filter(|g| !g.1.is_empty()).count();
        let gather: Shared = Arc::new(Mutex::new(Gather {
            results: (0..n).map(|_| None).collect(),
            remaining: used,
            done: Some(Box::new(done)),
        }));
        for (shard, (idx, rs)) in groups.into_iter().enumerate() {
            if rs.is_empty() {
                continue;
            }
            let gather = gather.clone();
            let engine = self.arc();
            self.call_async(
                shard,
                |reply| match channel {
                    None => Cmd::PushMany(rs, reply),
                    Some(c) => Cmd::PushManyRef(c, rs, reply),
                },
                move |res| {
                    let mut sets = Vec::new();
                    let mut retry = Vec::new();
                    match res {
                        Ok(per_job) => {
                            for (i, r) in idx.into_iter().zip(per_job) {
                                match r {
                                    Ok(AutoPush::Done(o)) => sets.push((i, Ok(o))),
                                    Ok(AutoPush::Collision(mut req)) => {
                                        req.job_id = 0;
                                        retry.push((i, req));
                                    }
                                    Err(e) => sets.push((i, Err(e))),
                                }
                            }
                        }
                        Err(e) => {
                            for i in idx {
                                sets.push((i, Err(e.clone())));
                            }
                        }
                    }
                    let extra = retry.len();
                    settle(&gather, sets, extra, 1);
                    for (i, req) in retry {
                        let g = gather.clone();
                        let cb = Box::new(move |r| settle(&g, vec![(i, r)], 0, 1));
                        match channel {
                            None => engine.push_attempt(req, 2, cb),
                            Some(c) => engine.push_attempt_ref(c, req, 2, cb),
                        };
                    }
                },
            );
        }
    }

    pub fn push_many(&self, reqs: Vec<PushRequest>) -> Vec<Result<PushOutcome>> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.push_many_async(reqs, move |r| {
            let _ = tx.send(r);
        });
        rx.recv().unwrap_or_default()
    }

    /// Un essai de réservation sur tous les shards, en commençant par un shard tournant.
    pub fn try_claim(&self, channel_id: u16, lease_ms: u32) -> Result<Option<ClaimedJob>> {
        self.try_claim_gated(channel_id, lease_ms, None)
    }

    /// Comme `try_claim`, avec une porte d'annulation arbitrée par chaque shard dans le tour de la réservation (C3, D441).
    pub(crate) fn try_claim_gated(&self, channel_id: u16, lease_ms: u32, gate: Option<Arc<CancelGate>>) -> Result<Option<ClaimedJob>> {
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let mut first_err = None;
        for i in 0..n {
            let shard = (start + i) % n;
            match self.claim_call(shard, |reply| Cmd::Claim {
                channel_id,
                lease_ms,
                gate: gate.clone(),
                reply,
            }) {
                Ok(Some(job)) => return Ok(Some(job)),
                Ok(None) => {}
                // Un shard en échec ou saturé ne masque pas les jobs des autres.
                Err(e) if matches!(e.code, ErrorCode::Internal | ErrorCode::Overloaded) => {
                    note_sweep_error(&mut first_err, e);
                }
                Err(e) => return Err(merge_terminal(first_err.take(), e)),
            }
        }
        first_err.map_or(Ok(None), Err)
    }

    /// Réserve jusqu'à `max` jobs sans attendre, avec une seule commande par shard visité.
    pub fn try_claim_many(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<ClaimedJob>> {
        self.try_claim_many_within(channel_id, lease_ms, max, self.claim_budget())
    }

    /// Octets disponibles pour les jobs d'une réponse `ClaimBatch` (plafond du corps moins le compteur).
    pub(crate) fn claim_budget(&self) -> usize {
        self.config().limits.claim_response_max_bytes.saturating_sub(CLAIM_BODY_HEADER_BYTES)
    }

    /// Comme `try_claim_many`, sous un budget d'octets propre à la requête, transmis de shard en shard.
    pub fn try_claim_many_within(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
    ) -> Result<Vec<ClaimedJob>> {
        self.try_claim_many_within_gated(channel_id, lease_ms, max, budget, None)
    }

    pub(crate) fn try_claim_many_within_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<ClaimedJob>> {
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let mut jobs = Vec::new();
        let mut first_err = None;
        let mut left = budget;
        let mut held = Held::default();
        for i in 0..n {
            // Une obligation indéterminée garde sa charge potentielle : elle n'est pas réattribuée (D383).
            let want = max.saturating_sub(jobs.len().saturating_add(held.count));
            if want == 0 {
                break;
            }
            let grant = left.saturating_sub(held.bytes);
            match self.claim_call((start + i) % n, |reply| Cmd::ClaimMany {
                channel_id,
                lease_ms,
                max: want,
                budget: grant,
                gate: gate.clone(),
                reply,
            }) {
                Ok(mut got) => {
                    left = left.saturating_sub(claimed_cost_sum(&got));
                    jobs.append(&mut got)
                }
                Err(e) if !e.is_not_executed() => {
                    held.hold(want, grant);
                    note_claim_error(&mut first_err, e)
                }
                Err(e) if e.code == ErrorCode::Overloaded => note_claim_error(&mut first_err, e),
                Err(_) if !jobs.is_empty() => break,
                Err(e) if e.code == ErrorCode::Internal || is_claim_too_large(&e) => {
                    note_claim_error(&mut first_err, e)
                }
                Err(e) => return Err(merge_claim_terminal(first_err.take(), e)),
            }
        }
        match first_err {
            Some(e) if jobs.is_empty() => Err(e),
            _ => Ok(jobs),
        }
    }

    /// Réserve jusqu'à `max` jobs, déjà encodés en trames `Dispatch` bornées en octets.
    pub fn try_claim_dispatch(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        self.try_claim_dispatch_gated(channel_id, lease_ms, max, usize::MAX, None)
    }

    /// Variante arbitrée par une porte d'annulation (C2.5-d, HG-1) : l'entrée dans la porte et la réservation ont lieu dans le même tour du shard.
    pub(crate) fn try_claim_dispatch_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        let n = self.shards.len();
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let mut bodies: Vec<solid_engine_protocol::DispatchBody> = Vec::new();
        let mut got = 0;
        let mut first_err = None;
        let mut held = Held::default();
        for i in 0..n {
            // Crédits d'un shard indéterminé : charge potentielle conservée, jamais réattribuée (D383, D420).
            let want = max.saturating_sub((got as usize).saturating_add(held.count));
            let room = budget.saturating_sub(bodies.iter().map(|b| b.len()).sum::<usize>());
            if want == 0 || room == 0 {
                break;
            }
            match self.claim_call((start + i) % n, |reply| Cmd::ClaimDispatch {
                channel_id,
                lease_ms,
                max: want,
                budget: room,
                sent: Instant::now(),
                gate: gate.clone(),
                reply,
            }) {
                Ok(b) => {
                    got += b.iter().map(|x| x.count()).sum::<usize>();
                    bodies.extend(b);
                }
                Err(e) if !e.is_not_executed() => {
                    held.hold(want, 0);
                    note_claim_error(&mut first_err, e)
                }
                Err(e) if e.code == ErrorCode::Overloaded => note_claim_error(&mut first_err, e),
                Err(_) if !bodies.is_empty() => break,
                Err(e) if e.code == ErrorCode::Internal || is_claim_too_large(&e) => {
                    note_claim_error(&mut first_err, e)
                }
                Err(e) => return Err(merge_claim_terminal(first_err.take(), e)),
            }
        }
        match first_err {
            Some(e) if bodies.is_empty() => Err(e),
            _ => Ok(bodies),
        }
    }

    /// Comme `try_claim_dispatch`, mais sollicite tous les shards en parallèle (quota équitable chacun,
    /// somme bornée par `max`), puis complète séquentiellement si un shard a rempli son quota.
    pub fn try_claim_dispatch_fanout(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        self.try_claim_dispatch_fanout_gated(channel_id, lease_ms, max, usize::MAX, None)
    }

    pub(crate) fn try_claim_dispatch_fanout_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        let n = self.shards.len();
        // Un budget d'octets se consomme en séquence (somme <= budget) ; le parallèle n'est que pour l'usage non borné.
        if n == 1 || max < n * 2 || budget != usize::MAX {
            return self.try_claim_dispatch_gated(channel_id, lease_ms, max, budget, gate);
        }
        let quota = max.div_ceil(n);
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = std::sync::mpsc::channel();
        for i in 0..n {
            let (tx, shard) = (tx.clone(), (start + i) % n);
            let want = quota.min(max.saturating_sub(quota * i));
            if want == 0 {
                continue;
            }
            let gate = gate.clone();
            self.call_async(
                shard,
                |reply| Cmd::ClaimDispatch {
                    channel_id,
                    lease_ms,
                    max: want,
                    budget: usize::MAX,
                    sent: Instant::now(),
                    gate,
                    reply,
                },
                move |r| {
                    let _ = tx.send((want, r));
                },
            );
        }
        drop(tx);
        let (mut bodies, mut got, mut full, mut error) = (Vec::new(), 0usize, false, None);
        let mut held = Held::default();
        for (want, r) in rx {
            match r {
                Ok(b) => {
                    let c: usize = b.iter().map(|x| x.count()).sum();
                    full |= c == want;
                    got += c;
                    bodies.extend(b);
                }
                Err(e) => {
                    if !e.is_not_executed() {
                        held.hold(want, 0);
                    }
                    note_claim_error(&mut error, e)
                }
            }
        }
        if bodies.is_empty() {
            return error.map_or(Ok(bodies), Err);
        }
        let open = max.saturating_sub(got.saturating_add(held.count));
        if full && open > 0 {
            if let Ok(more) = self.try_claim_dispatch_gated(channel_id, lease_ms, open, usize::MAX, gate.clone()) {
                bodies.extend(more);
            }
        }
        Ok(bodies)
    }

    /// Variante bloquante de `try_claim_dispatch` : attend un job jusqu'à `wait_ms`.
    pub fn claim_dispatch_stream(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        self.claim_dispatch_stream_gated(channel_id, lease_ms, max, usize::MAX, wait_ms, None)
    }

    pub(crate) fn claim_dispatch_stream_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        budget: usize,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<solid_engine_protocol::DispatchBody>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            static FANOUT: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            let fanout = *FANOUT.get_or_init(|| std::env::var_os("SOLID_ENGINE_CLAIM_FANOUT").is_some());
            let claimed = if fanout {
                self.try_claim_dispatch_fanout_gated(channel_id, lease_ms, max, budget, gate.clone())
            } else {
                self.try_claim_dispatch_gated(channel_id, lease_ms, max, budget, gate.clone())
            };
            match claimed {
                Ok(b) if !b.is_empty() => return Ok(b),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(Vec::new());
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// Hyperlane : réserve jusqu'à `max` jobs en sollicitant tous les shards en parallèle (un quota
    /// équitable chacun), puis complète séquentiellement si des shards ont rempli leur quota.
    pub fn try_claim_fanout(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
    ) -> Result<Vec<ClaimedJob>> {
        let n = self.shards.len();
        if n == 1 || max < n * 2 {
            return self.try_claim_many(channel_id, lease_ms, max);
        }
        let quota = max.div_ceil(n);
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        // Les shards sont sollicités en parallèle : le budget est partitionné statiquement (somme <= budget),
        // jamais partagé, pour qu'aucun dépassement ne résulte de l'addition des résultats.
        let budget = self.claim_budget();
        let share = budget / n;
        let (tx, rx) = std::sync::mpsc::channel();
        for i in 0..n {
            let (tx, shard) = (tx.clone(), (start + i) % n);
            let want = quota.min(max.saturating_sub(quota * i));
            if want == 0 {
                continue;
            }
            self.call_async(
                shard,
                |reply| Cmd::ClaimMany {
                    channel_id,
                    lease_ms,
                    max: want,
                    budget: share,
                    gate: None,
                    reply,
                },
                move |r| {
                    let _ = tx.send((want, r));
                },
            );
        }
        drop(tx);
        let (mut jobs, mut full, mut error) = (Vec::with_capacity(max), false, None);
        let mut local_over = false;
        let mut held = Held::default();
        for (want, r) in rx {
            match r {
                Ok(mut got) => {
                    full |= got.len() == want;
                    jobs.append(&mut got);
                }
                Err(e) => {
                    if !e.is_not_executed() {
                        // Effet indéterminé : quota et part d'octets restent imputés (D383).
                        held.hold(want, share);
                    }
                    local_over |= is_claim_too_large(&e);
                    note_claim_error(&mut error, e)
                }
            }
        }
        if jobs.is_empty() && held.count > 0 {
            // Le budget entier n'est pas intact : pas de réexamen séquentiel.
            return error.map_or(Ok(jobs), Err);
        }
        if jobs.is_empty() {
            // Un refus de budget local (part = budget / n) n'est pas une preuve que le job ne tient pas dans le budget
            // total : on le réexamine séquentiellement avec le budget entier avant de rendre PayloadTooLarge.
            // Aucun shard n'a répondu par un job : aucune dépense antérieure, le budget entier est donc intact.
            // Une erreur technique (non budgétaire) déjà observée n'est jamais effacée par un balayage vide.
            return match error {
                Some(e) if local_over => {
                    let technical = !is_claim_too_large(&e);
                    match self.try_claim_many_within(channel_id, lease_ms, max, budget) {
                        Ok(j) if j.is_empty() && technical => Err(e),
                        Err(x) if technical => Err(merge_claim_terminal(Some(e), x)),
                        r => r,
                    }
                }
                e => e.map_or(Ok(jobs), Err),
            };
        }
        let open = max.saturating_sub(jobs.len().saturating_add(held.count));
        if (full || local_over) && open > 0 {
            let left = budget.saturating_sub(claimed_cost_sum(&jobs)).saturating_sub(held.bytes);
            if let Ok(mut more) = self.try_claim_many_within(channel_id, lease_ms, open, left) {
                jobs.append(&mut more);
            }
        }
        Ok(jobs)
    }

    /// `ClaimBatch` portable : attend jusqu'à `wait_ms` qu'un job soit prêt puis en réserve jusqu'à `max`,
    /// sous le budget d'octets de la réponse (le premier job y est soumis comme les autres).
    pub fn claim_batch_wait(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
    ) -> Result<Vec<ClaimedJob>> {
        self.claim_batch_wait_gated(channel_id, lease_ms, max, wait_ms, None)
    }

    pub(crate) fn claim_batch_wait_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Vec<ClaimedJob>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            match self.try_claim_many_within_gated(channel_id, lease_ms, max, self.claim_budget(), gate.clone()) {
                Ok(jobs) if !jobs.is_empty() => return Ok(jobs),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(Vec::new());
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// Hyperlane : attend (sans scrutation) qu'au moins un job soit prêt, puis en réserve jusqu'à `max`.
    pub fn claim_stream(
        &self,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        wait_ms: u32,
    ) -> Result<Vec<ClaimedJob>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            let claimed = if std::env::var_os("SOLID_ENGINE_HYPER_FANOUT").is_some() {
                self.try_claim_fanout(channel_id, lease_ms, max)
            } else {
                self.try_claim_many(channel_id, lease_ms, max)
            };
            match claimed {
                Ok(jobs) if !jobs.is_empty() => return Ok(jobs),
                Ok(_) => {}
                Err(e) if e.code == ErrorCode::Overloaded => std::thread::yield_now(),
                Err(e) => return Err(e),
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(Vec::new());
            };
            self.notifier.wait_change(seen, left);
        }
    }

    /// Hyperlane (réacteurs) : réserve jusqu'à `max` jobs sur les shards autres que `skip`, sans bloquer.
    /// Les shards sont visités l'un après l'autre par chaînage de callbacks.
    #[cfg(test)]
    pub(crate) fn claim_many_async(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        skip: usize,
        done: impl FnOnce(Result<Vec<ClaimedJob>>, usize) + Send + 'static,
    ) {
        self.claim_many_async_gated(channel_id, lease_ms, max, skip, None, done)
    }

    /// Variante arbitrée par la porte de la connexion (C2.5-d, HG-3) : une obligation transférée avant la fermeture mais
    /// exécutée après la publication de l'annulation est refusée (non exécutée).
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn claim_many_async_gated(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        max: usize,
        skip: usize,
        gate: Option<Arc<CancelGate>>,
        done: impl FnOnce(Result<Vec<ClaimedJob>>, usize) + Send + 'static,
    ) {
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        self.claim_many_step(
            ClaimManyArgs {
                gate,
                channel_id,
                lease_ms,
                max,
                skip,
                start,
                budget: self.claim_budget(),
                held: Held::default(),
            },
            0,
            Vec::new(),
            None,
            Box::new(done),
        );
    }

    #[cfg(any(test, target_os = "linux"))]
    fn claim_many_step(
        self: &Arc<Self>,
        a: ClaimManyArgs,
        mut i: usize,
        acc: Vec<ClaimedJob>,
        first_err: Option<EngineError>,
        done: ClaimManyDone,
    ) {
        let n = self.shards.len();
        while i < n && (a.start + i) % n == a.skip {
            i += 1;
        }
        let want = a.max.saturating_sub(acc.len().saturating_add(a.held.count));
        if i >= n || want == 0 {
            let held = a.held.count;
            return match first_err {
                Some(e) if acc.is_empty() => done(Err(e), held),
                _ => done(Ok(acc), held),
            };
        }
        let me = self.clone();
        let grant = a.budget.saturating_sub(a.held.bytes);
        let (channel_id, lease_ms, gate) = (a.channel_id, a.lease_ms, a.gate.clone());
        self.call_async(
            (a.start + i) % n,
            move |reply| Cmd::ClaimMany {
                channel_id,
                lease_ms,
                max: want,
                budget: grant,
                gate,
                reply,
            },
            move |r| {
                let mut acc = acc;
                let mut first_err = first_err;
                match r {
                    Ok(mut got) => {
                        // Le budget restant suit la requête de shard en shard : une seule étape est en vol.
                        let a = ClaimManyArgs { budget: a.budget.saturating_sub(claimed_cost_sum(&got)), ..a };
                        acc.append(&mut got);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e) if !e.is_not_executed() => {
                        // Effet indéterminé : la charge potentielle reste imputée (D383).
                        let mut a = a;
                        a.held.hold(want, grant);
                        note_claim_error(&mut first_err, e);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e) if e.code == ErrorCode::Overloaded => {
                        note_claim_error(&mut first_err, e);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e) if (e.code == ErrorCode::Internal || is_claim_too_large(&e)) && acc.is_empty() => {
                        note_claim_error(&mut first_err, e);
                        me.claim_many_step(a, i + 1, acc, first_err, done)
                    }
                    Err(e) if acc.is_empty() => done(Err(merge_claim_terminal(first_err, e)), a.held.count),
                    Err(_) => done(Ok(acc), a.held.count),
                }
            },
        );
    }

    /// Variante sans attente de `try_claim` : les shards sont parcourus par chaînage de callbacks.
    pub fn try_claim_async(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        done: impl FnOnce(Result<Option<ClaimedJob>>) + Send + 'static,
    ) {
        let start = self.next_claim_shard.fetch_add(1, Ordering::Relaxed);
        self.claim_step(channel_id, lease_ms, start, 0, None, Box::new(done));
    }

    /// Comme `try_claim_async`, mais en commençant par `start` (le balayage couvre toujours tous les shards).
    pub fn try_claim_async_from(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        start: usize,
        done: impl FnOnce(Result<Option<ClaimedJob>>) + Send + 'static,
    ) {
        self.claim_step(channel_id, lease_ms, start, 0, None, Box::new(done));
    }

    fn claim_step(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        start: usize,
        i: usize,
        first_err: Option<EngineError>,
        done: Box<dyn FnOnce(Result<Option<ClaimedJob>>) + Send>,
    ) {
        let n = self.shards.len();
        if i >= n {
            return done(first_err.map_or(Ok(None), Err));
        }
        let me = self.clone();
        self.call_async(
            (start + i) % n,
            |reply| Cmd::Claim {
                channel_id,
                lease_ms,
                gate: None,
                reply,
            },
            move |r| match r {
                Ok(None) => me.claim_step(channel_id, lease_ms, start, i + 1, first_err, done),
                Err(e) if matches!(e.code, ErrorCode::Internal | ErrorCode::Overloaded) || is_claim_too_large(&e) => {
                    let mut first_err = first_err;
                    note_sweep_error(&mut first_err, e);
                    me.claim_step(channel_id, lease_ms, start, i + 1, first_err, done)
                }
                Err(e) => done(Err(merge_terminal(first_err, e))),
                other => done(other),
            },
        );
    }

    /// Réservation bloquante jusqu'à `wait_ms` ; réveillée par les notifications des shards.
    pub fn claim(
        &self,
        channel_id: u16,
        lease_ms: u32,
        wait_ms: u32,
    ) -> Result<Option<ClaimedJob>> {
        self.claim_gated(channel_id, lease_ms, wait_ms, None)
    }

    /// Réservation bloquante annulable : la décision d'annulation est arbitrée par le shard (`CancelGate`), le test
    /// de `is_cancelled` ci-dessous ne sert qu'à libérer le thread d'attente.
    pub(crate) fn claim_gated(
        &self,
        channel_id: u16,
        lease_ms: u32,
        wait_ms: u32,
        gate: Option<Arc<CancelGate>>,
    ) -> Result<Option<ClaimedJob>> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms as u64);
        loop {
            let seen = self.notifier.generation();
            if let Some(job) = self.try_claim_gated(channel_id, lease_ms, gate.clone())? {
                return Ok(Some(job));
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(None);
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(claim_cancelled());
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// Attente bloquante quelconque hors du thread de lecture, sous la même capacité réservée avant `spawn` (D444, D458).
    /// `done` est appelé exactement une fois (y compris en refus de capacité ou en échec de `spawn`).
    pub(crate) fn spawn_wait<T: Send + 'static>(
        self: &Arc<Self>,
        conn: &Arc<CancelGate>,
        work: impl FnOnce(&Engine) -> Result<T> + Send + 'static,
        done: impl FnOnce(Result<T>) + Send + 'static,
    ) {
        // Le collecteur est vérifié avant toute acquisition : sans lui, aucune capacité ne pourrait être restituée après terminaison.
        let Some(reaper) = reaper().filter(|_| !REAPER_DEAD.load(Ordering::SeqCst)) else {
            return done(Err(EngineError::not_executed(ErrorCode::Overloaded, "cannot start thread collector")));
        };
        let slot = match TempSlot::acquire(conn) {
            Ok(s) => s,
            Err(why) => return done(Err(EngineError::not_executed(ErrorCode::Overloaded, why))),
        };
        let me = self.clone();
        // Le travail et `done` voyagent dans une cellule : un échec de `spawn` les rend à l'appelant, sans fuite de capacité.
        let cell = Arc::new(Mutex::new(Some((work, done))));
        let c2 = cell.clone();
        let hint = reaper.clone();
        let body = move || {
            // Ordre de destruction (inverse de la déclaration) : `me`, `c2`, retenue de test, puis l'indice de fin. La capacité n'est
            // PAS possédée par le thread : elle reste engagée jusqu'au `join` réussi par le collecteur (P4-c2 / D1005).
            let _hint = ExitHint(hint);
            #[cfg(any(test, feature = "snapshot-fault-injection"))]
            let _tail = TailGuard::enter();
            #[cfg(any(test, feature = "snapshot-fault-injection"))]
            TlsHold::arm();
            let c2 = c2;
            let me = me;
            let task = c2.lock().unwrap().take();
            if let Some((work, done)) = task {
                // Une panique du travail laisse un effet indéterminé : la réponse n'est pas perdue (`done` toujours appelé).
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    #[cfg(feature = "snapshot-fault-injection")]
                    if fault::TEMP_THREAD_PANIC.swap(false, Ordering::SeqCst) {
                        panic!("injected temporary thread panic");
                    }
                    work(&me)
                }))
                .unwrap_or_else(|_| Err(EngineError::new(ErrorCode::Internal, "temporary thread panicked; outcome unknown (effect not proven)")));
                done(r);
            }
        };
        // Injection ciblée d'un échec de création (un vrai échec système n'est pas reproductible) : le corps est détruit.
        #[cfg(any(test, feature = "snapshot-fault-injection"))]
        SPAWN_TRACE.with(|t| {
            t.0.set(t.0.get() + 1);
            if conn.temp_threads() == 0 {
                t.1.set(t.1.get() + 1);
            }
        });
        #[cfg(any(test, feature = "snapshot-fault-injection"))]
        let spawned: std::io::Result<JoinHandle<()>> = if FAIL_WAIT_SPAWN.with(|f| f.get()) {
            drop(body);
            Err(std::io::Error::other("spawn injecté"))
        } else {
            std::thread::Builder::new().spawn(body)
        };
        #[cfg(not(any(test, feature = "snapshot-fault-injection")))]
        let spawned = std::thread::Builder::new().spawn(body);
        match spawned {
            // Thread créé : les capacités et le handle passent ensemble au collecteur, qui ne les restitue qu'après `join`.
            Ok(handle) => {
                let msg = ReaperMsg::Submit(TermCarrier { handle, slot });
                #[cfg(any(test, feature = "snapshot-fault-injection"))]
                let sent = if FAIL_TRANSFER.with(|f| f.get()) { Err(std::sync::mpsc::SendError(msg)) } else { reaper.send(msg) };
                #[cfg(not(any(test, feature = "snapshot-fault-injection")))]
                let sent = reaper.send(msg);
                if let Err(std::sync::mpsc::SendError(ReaperMsg::Submit(p))) = sent {
                    // Collecteur disparu : dette de terminaison. Le `TempSlot` (capacités globale et locale, et l'`Arc<CancelGate>` qu'il
                    // retient) est oublié : jamais restitué ni réattribué, au plus un par capacité globale (≤ plafond) ; le `JoinHandle`
                    // est détaché (le thread n'est plus observé). Ce n'est pas une résolution de responsabilité : la dette est comptée.
                    forget_debt(p);
                }
            }
            // Aucun thread n'existe : restitution immédiate et unique, aucune mutation métier.
            Err(_) => {
                drop(slot);
                if let Some((_, done)) = cell.lock().unwrap().take() {
                    done(Err(EngineError::not_executed(ErrorCode::Overloaded, "cannot spawn wait thread")));
                }
            }
        }
    }

    /// Attente de réservation hors des threads du moteur, sous une capacité réservée avant la création du thread (D444).
    /// `done` est appelé une seule fois ; sans capacité, l'attente est refusée (`Overloaded`, non exécutée).
    pub(crate) fn spawn_claim_wait(
        self: &Arc<Self>,
        channel_id: u16,
        lease_ms: u32,
        wait_ms: u32,
        gate: Arc<CancelGate>,
        done: impl FnOnce(Result<Option<ClaimedJob>>) + Send + 'static,
    ) {
        let conn = gate.clone();
        self.spawn_wait(&conn, move |e| e.claim_gated(channel_id, lease_ms, wait_ms, Some(gate)), done);
    }

    /// Attend qu'un job soit disponible sur le canal, sans le réserver.
    pub fn wait_for_job(&self, channel_id: u16, timeout_ms: u32) -> Result<bool> {
        self.wait_for_job_gated(channel_id, timeout_ms, None)
    }

    /// Lecture pure : l'annulation de la porte de la connexion libère le thread temporaire sans effet métier à arbitrer.
    pub(crate) fn wait_for_job_gated(&self, channel_id: u16, timeout_ms: u32, gate: Option<Arc<CancelGate>>) -> Result<bool> {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);
        loop {
            let seen = self.notifier.generation();
            if self.stats(Some(channel_id))?.ready > 0 {
                return Ok(true);
            }
            if self.is_shutting_down() {
                return Err(shutting_down().into_not_executed());
            }
            let Some(mut left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ok(false);
            };
            if let Some(g) = &gate {
                if g.is_cancelled() {
                    return Err(EngineError::not_executed(ErrorCode::InvalidState, "wait cancelled: connection gone"));
                }
                left = left.min(CANCEL_POLL);
            }
            self.notifier.wait_change(seen, left);
        }
    }

    /// Le shard propriétaire est encodé dans les 16 bits de poids fort du `reservation_id`.
    pub(crate) fn reservation_shard(&self, r: &Reservation) -> Result<usize> {
        let shard = (r.reservation_id >> 48) as usize;
        if shard < self.shards.len() {
            Ok(shard)
        } else {
            Err(EngineError::new(
                ErrorCode::StaleReservation,
                "unknown reservation",
            ))
        }
    }

    pub fn ack(&self, r: Reservation) -> Result<()> {
        let s = self.reservation_shard(&r)?;
        self.call(s, |reply| Cmd::Ack(r, reply))
    }

    pub fn ack_async(&self, r: Reservation, done: impl FnOnce(Result<()>) + Send + 'static) {
        match self.reservation_shard(&r) {
            Ok(s) => self.call_async(s, |reply| Cmd::Ack(r, reply), done),
            Err(e) => done(Err(e)),
        }
    }

    /// ACK groupés : une commande par shard concerné, résultats individuels dans l'ordre d'entrée.
    /// Chaque groupe n'est libéré qu'une fois ses transitions durables (cf. `defer`).
    pub fn ack_many(&self, reservations: Vec<Reservation>) -> Vec<Option<EngineError>> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.ack_many_async(reservations, move |results| {
            let _ = tx.send(results);
        });
        rx.recv().unwrap_or_default()
    }

    /// Variante sans attente : `done` reçoit les résultats (dans l'ordre d'entrée) une fois tous les groupes terminés.
    pub fn ack_many_async(
        &self,
        reservations: Vec<Reservation>,
        done: impl FnOnce(Vec<Option<EngineError>>) + Send + 'static,
    ) {
        let n = reservations.len();
        let mut results = vec![None; n];
        let mut groups: Vec<(Vec<usize>, Vec<Reservation>)> =
            (0..self.shards.len()).map(|_| Default::default()).collect();
        for (i, r) in reservations.into_iter().enumerate() {
            match self.reservation_shard(&r) {
                Ok(s) => {
                    groups[s].0.push(i);
                    groups[s].1.push(r);
                }
                Err(e) => results[i] = Some(e),
            }
        }
        let parts = groups.iter().filter(|g| !g.1.is_empty()).count();
        if parts == 0 {
            return done(results);
        }
        type Join = (Vec<Option<EngineError>>, usize, Option<AckDone>);
        let join: Arc<Mutex<Join>> = Arc::new(Mutex::new((results, parts, Some(Box::new(done)))));
        for (s, (idx, rs)) in groups.into_iter().enumerate() {
            if rs.is_empty() {
                continue;
            }
            let join = join.clone();
            self.call_async(
                s,
                |reply| Cmd::AckMany(rs, reply),
                move |res| {
                    let mut j = join.lock().unwrap();
                    match res {
                        Ok(per_job) => {
                            for (i, r) in idx.into_iter().zip(per_job) {
                                j.0[i] = r;
                            }
                        }
                        Err(e) => {
                            for i in idx {
                                j.0[i] = Some(e.clone());
                            }
                        }
                    }
                    j.1 -= 1;
                    if j.1 == 0 {
                        let results = std::mem::take(&mut j.0);
                        let done = j.2.take();
                        drop(j);
                        if let Some(done) = done {
                            done(results);
                        }
                    }
                },
            );
        }
    }

    pub fn nack_async(
        &self,
        r: Reservation,
        kind: NackKind,
        done: impl FnOnce(Result<()>) + Send + 'static,
    ) {
        match self.reservation_shard(&r) {
            Ok(s) => self.call_async(s, |reply| Cmd::Nack(r, kind, reply), done),
            Err(e) => done(Err(e)),
        }
    }

    pub fn extend_lease_async(
        &self,
        r: Reservation,
        lease_ms: u32,
        done: impl FnOnce(Result<u64>) + Send + 'static,
    ) {
        match self.reservation_shard(&r) {
            Ok(s) => self.call_async(s, |reply| Cmd::Extend(r, lease_ms, reply), done),
            Err(e) => done(Err(e)),
        }
    }

    pub fn nack(&self, r: Reservation, kind: NackKind) -> Result<()> {
        let s = self.reservation_shard(&r)?;
        self.call(s, |reply| Cmd::Nack(r, kind, reply))
    }

    pub fn extend_lease(&self, r: Reservation, lease_ms: u32) -> Result<u64> {
        let s = self.reservation_shard(&r)?;
        self.call(s, |reply| Cmd::Extend(r, lease_ms, reply))
    }

    /// Un seul shard : pas d'ambiguïté possible, chemin historique. Plusieurs shards : recherche exhaustive (D4).
    pub fn get(&self, job_id: u128) -> Result<JobView> {
        if self.shards.len() == 1 {
            return self.call(0, |r| Cmd::Get(job_id, r));
        }
        self.sweep(job_id).into_result().map(|(_, o)| o.view)
    }

    /// Annulation : observation exhaustive, puis `CancelIf` sur le seul shard observé. Le jeton de naissance protège
    /// l'identité locale contre disparition et recréation ; un homonyme apparu ailleurs après l'observation n'est pas
    /// détectable sans coordination (R-C23-TOCTOU-1).
    pub fn cancel(&self, job_id: u128) -> Result<()> {
        if self.shards.len() == 1 {
            return self.call(0, |r| Cmd::Cancel(job_id, r));
        }
        let (shard, obs) = self.sweep(job_id).into_result()?;
        self.call(shard, |r| Cmd::CancelIf(obs, r))
    }

    /// Validation : observation exhaustive (shard + jeton) puis annulation conditionnelle, séparées pour des barrières déterministes.
    #[doc(hidden)]
    pub fn observe_job(&self, job_id: u128) -> Result<(usize, Observation)> {
        if self.shards.len() == 1 {
            return self.call(0, |r| Cmd::Observe(job_id, r)).map(|o| (0, o));
        }
        self.sweep(job_id).into_result()
    }

    #[doc(hidden)]
    pub fn cancel_observed(&self, shard: usize, obs: Observation) -> Result<()> {
        self.call(shard, |r| Cmd::CancelIf(obs, r))
    }

    /// Interroge tous les shards en parallèle (lecture seule), avec échéance globale : un shard mort ou muet donne une
    /// recherche incomplète, jamais un blocage indéfini ni un faux NotFound.
    fn sweep(&self, job_id: u128) -> Sweep {
        self.sweep_with(|r| Cmd::Observe(job_id, r))
    }

    fn sweep_with<T: Send + 'static>(&self, mk: impl Fn(Reply<T>) -> Cmd) -> Sweep<T> {
        let n = self.shards.len();
        let (tx, rx) = std::sync::mpsc::channel::<(usize, Result<T>)>();
        for i in 0..n {
            let tx = tx.clone();
            self.call_async(i, &mk, move |res| {
                let _ = tx.send((i, res));
            });
        }
        drop(tx);
        let deadline = Instant::now() + Duration::from_millis(SWEEP_TIMEOUT_MS.load(Ordering::Relaxed));
        let (mut found, mut error, mut replies) = (Vec::new(), None, 0usize);
        while replies < n {
            let left = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(left) {
                Ok((i, Ok(o))) => found.push((i, o)),
                Ok((_, Err(e))) if e.code == ErrorCode::NotFound => {}
                Ok((_, Err(e))) => {
                    error.get_or_insert(e);
                }
                Err(_) => {
                    error.get_or_insert(EngineError::new(ErrorCode::Overloaded, "sweep_incomplete: a shard did not answer"));
                    break;
                }
            }
            replies += 1;
        }
        if found.len() >= 2 {
            return Sweep::Many(found.into_iter().map(|(i, _)| i).collect());
        }
        match (found.pop(), error) {
            (_, Some(e)) => Sweep::Incomplete(e),
            (Some((i, o)), None) => Sweep::One(i, o),
            (None, None) => Sweep::Absent,
        }
    }

    /// Lecture Exact : périmètre `(channel, job_id)`, recherche exhaustive. Un job d'un autre channel n'est jamais retourné ;
    /// une erreur technique ou une recherche incomplète n'est jamais convertie en `NotFound`.
    pub fn get_ref(&self, channel: ChannelRef, job_id: u128) -> Result<JobViewRef> {
        self.check_ref(channel)?;
        if self.shards.len() == 1 {
            return self.call(0, |r| Cmd::ObserveRef(channel, job_id, r)).map(|o| o.view);
        }
        self.sweep_with(|r| Cmd::ObserveRef(channel, job_id, r)).into_result().map(|(_, o)| o.view)
    }

    /// Annulation Exact : observation dans le périmètre `(channel, job_id)` puis annulation conditionnelle dans le shard
    /// propriétaire (jeton de naissance, incarnation et channel comparés dans le même tour du shard).
    pub fn cancel_ref(&self, channel: ChannelRef, job_id: u128) -> Result<()> {
        self.check_ref(channel)?;
        let (shard, obs) = if self.shards.len() == 1 {
            (0, self.call(0, |r| Cmd::ObserveRef(channel, job_id, r))?)
        } else {
            self.sweep_with(|r| Cmd::ObserveRef(channel, job_id, r)).into_result()?
        };
        self.call(shard, |r| Cmd::CancelIfRef(Box::new(obs), r))
    }

    /// Statistiques d'un channel Exact : somme des shards, appelés séquentiellement (pas un instantané atomique).
    pub fn stats_ref(&self, channel: ChannelRef) -> Result<Stats> {
        self.check_ref(channel)?;
        let mut total = Stats::default();
        for i in 0..self.shards.len() {
            total.add(&self.call(i, |r| Cmd::StatsRef(channel, r))?);
        }
        Ok(total)
    }

    pub fn stats(&self, channel_id: Option<u16>) -> Result<Stats> {
        let mut total = Stats::default();
        for i in 0..self.shards.len() {
            total.add(&self.call(i, |r| Cmd::Stats(channel_id, r))?);
        }
        Ok(total)
    }

    fn generate_id(&self) -> u128 {
        let n = self.id_counter.fetch_add(1, Ordering::Relaxed) as u128;
        let t = now_ms() as u128;
        // Mélange (splitmix64) pour éviter des identifiants séquentiels prévisibles.
        let mix = |mut x: u64| {
            x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            x ^ (x >> 31)
        };
        let hi = mix((t as u64) ^ (n as u64).rotate_left(32));
        let lo = mix(hi ^ n as u64 ^ std::process::id() as u64);
        (((hi as u128) << 64) | lo as u128).max(1)
    }
}

/// Réponse perdue après admission de la commande (callback détruit sans envoi) : l'effet n'est ni établi ni exclu.
/// `Internal`, jamais `ShuttingDown` : le SDK Rust lit tout code autre qu'`Internal` comme une preuve de non-réservation.
fn response_lost() -> EngineError {
    EngineError::new(ErrorCode::Internal, "response lost after admission; outcome unknown (effect not proven)")
}

fn shutting_down() -> EngineError {
    EngineError::new(ErrorCode::ShuttingDown, "engine is shutting down")
}

static R1_PANICS: AtomicU64 = AtomicU64::new(0);
static R1_DRAINED: AtomicU64 = AtomicU64::new(0);
static R1_CALLBACK_PANICS: AtomicU64 = AtomicU64::new(0);

/// Diagnostic : [réacteurs morts par panique, commandes drainées à la fermeture, callbacks en panic à la finalisation].
#[doc(hidden)]
pub fn mailbox_close_counters() -> [u64; 3] {
    let l = Ordering::Relaxed;
    [R1_PANICS.load(l), R1_DRAINED.load(l), R1_CALLBACK_PANICS.load(l)]
}

pub(crate) fn shard_unavailable() -> EngineError {
    EngineError::not_executed(ErrorCode::ShuttingDown, "shard unavailable: its reactor terminated, command not executed")
}

/// Réponse différée jusqu'à ce que les enregistrements WAL de la fournée soient durables.
/// Résultat d'un balayage asynchrone de réservation et nombre de réservations à effet non prouvé (charge conservée).
#[cfg(any(test, target_os = "linux"))]
type ClaimManyDone = Box<dyn FnOnce(Result<Vec<ClaimedJob>>, usize) + Send>;
type AckDone = Box<dyn FnOnce(Vec<Option<EngineError>>) + Send>;

#[derive(Clone)]
#[cfg(any(test, target_os = "linux"))]
struct ClaimManyArgs {
    channel_id: u16,
    lease_ms: u32,
    max: usize,
    skip: usize,
    start: usize,
    budget: usize,
    held: Held,
    gate: Option<Arc<CancelGate>>,
}

/// Priorité des erreurs d'un balayage de claim sans job obtenu : `ShuttingDown` > `Internal` > `Overloaded`.
/// Une surcharge locale n'est jamais lue comme « aucun job » : le balayage la mémorise et continue.
fn sweep_rank(e: &EngineError) -> u8 {
    match e.code {
        ErrorCode::Overloaded => 1,
        ErrorCode::ShuttingDown => 3,
        _ => 2,
    }
}

/// Refus de réservation parce que le prochain job ne tient pas dans la réponse : preuve d'absence d'effet.
fn claim_too_large() -> EngineError {
    EngineError::not_executed(ErrorCode::PayloadTooLarge, solid_engine_core::CLAIM_TOO_LARGE_MSG)
}

fn is_claim_too_large(e: &EngineError) -> bool {
    e.code == ErrorCode::PayloadTooLarge && e.message == solid_engine_core::CLAIM_TOO_LARGE_MSG
}

static CLAIM_REFUSALS: AtomicU64 = AtomicU64::new(0);

/// Diagnostic : journalise le 1er refus puis chaque puissance de deux (jamais par tentative).
pub(crate) fn note_claim_refusal() {
    let n = CLAIM_REFUSALS.fetch_add(1, Ordering::Relaxed) + 1;
    if n.is_power_of_two() {
        eprintln!("solid-engine: claim refused, next job exceeds claim_response_max_bytes (refusals={n})");
    }
}

/// Nombre de réservations refusées faute de budget d'octets depuis le démarrage du processus.
pub fn claim_refusals() -> u64 {
    CLAIM_REFUSALS.load(Ordering::Relaxed)
}

fn claimed_cost_sum(jobs: &[ClaimedJob]) -> usize {
    jobs.iter().fold(0usize, |acc, j| {
        acc.saturating_add(claimed_job_cost(j.payload.len()).unwrap_or(usize::MAX))
    })
}

/// Rang d'une erreur de balayage de réservation : une erreur à effet indéterminé n'est jamais masquée par une erreur
/// prouvée (le SDK Rust lit tout code autre qu'`Internal` comme une preuve d'absence de réservation).
fn claim_rank(e: &EngineError) -> u8 {
    if e.is_not_executed() { sweep_rank(e) } else { 4 }
}

fn note_claim_error(slot: &mut Option<EngineError>, e: EngineError) {
    if slot.as_ref().map_or(true, |prev| claim_rank(&e) > claim_rank(prev)) {
        *slot = Some(e);
    }
}

/// Comme `merge_terminal`, avec le rang des balayages de réservation.
fn merge_claim_terminal(first: Option<EngineError>, e: EngineError) -> EngineError {
    match first {
        Some(prev) if claim_rank(&prev) >= claim_rank(&e) => prev,
        _ => e,
    }
}

/// Annulation acceptée avant réservation : preuve de non-exécution, jamais projetée au client (la connexion a disparu).
fn claim_cancelled() -> EngineError {
    EngineError::not_executed(ErrorCode::InvalidState, "claim cancelled before reservation")
}

const GATE_CANCELLED: u64 = 1 << 63;
const CANCEL_POLL: Duration = Duration::from_millis(100);
static CANCEL_ACCEPTED: AtomicU64 = AtomicU64::new(0);

/// Annulations acceptées (une par porte), pour l'observation des témoins.
pub fn cancel_accepted_total() -> u64 {
    CANCEL_ACCEPTED.load(Ordering::SeqCst)
}

/// Arbitrage atomique annulation / réservation (C3, D441). Un seul mot : bit 63 = annulation demandée, bits bas =
/// réservations en cours dans un tour de shard. `enter` (shard) et `cancel` (demandeur) sont ordonnés par ce mot :
/// une réservation qui est entrée avant `cancel` précède l'annulation ; après `cancel`, `enter` échoue et aucune
/// réservation n'a lieu. L'annulation n'est « acceptée » (compteur) que lorsque plus aucune réservation n'est en cours.
#[derive(Default)]
pub struct CancelGate(AtomicU64, AtomicUsize);

impl CancelGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst) & GATE_CANCELLED != 0
    }

    /// Demande d'annulation, idempotente. Rend vrai si cet appel a fait basculer la porte.
    pub fn cancel(&self) -> bool {
        let prev = self.0.fetch_or(GATE_CANCELLED, Ordering::SeqCst);
        if prev == 0 {
            CANCEL_ACCEPTED.fetch_add(1, Ordering::SeqCst);
        }
        prev & GATE_CANCELLED == 0
    }

    pub(crate) fn enter(&self) -> bool {
        self.0
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| (v & GATE_CANCELLED == 0).then(|| v + 1))
            .is_ok()
    }

    /// Réservations engagées (entrées, non sorties). Annulation publiée ≠ drainée (D455).
    pub fn engaged(&self) -> u64 {
        self.0.load(Ordering::SeqCst) & !GATE_CANCELLED
    }

    /// Annulation publiée et plus aucune opération engagée.
    pub fn is_drained(&self) -> bool {
        self.0.load(Ordering::SeqCst) == GATE_CANCELLED
    }

    /// Threads temporaires actuellement engagés pour la connexion propriétaire de cette porte (quota local, P4-c2 / D973).
    pub fn temp_threads(&self) -> usize {
        self.1.load(Ordering::SeqCst)
    }

    /// Appelé exactement une fois par `enter` réussi (garantie par `EnterGuard`).
    fn exit(&self) {
        let prev = self.0.fetch_sub(1, Ordering::SeqCst);
        debug_assert!(prev & !GATE_CANCELLED != 0, "sortie sans entrée");
        if prev == GATE_CANCELLED | 1 {
            CANCEL_ACCEPTED.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Sortie de porte garantie, y compris par déroulement après panique du travail engagé.
struct EnterGuard<'a>(&'a CancelGate);

impl Drop for EnterGuard<'_> {
    fn drop(&mut self) {
        self.0.exit();
    }
}

/// Annule la porte à la disparition de la connexion.
pub struct CancelOnDrop(pub Arc<CancelGate>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Capacité agrégée des attentes bloquantes hors moteur (un thread par attente) : réservée avant le `spawn`.
pub(crate) const MAX_WAIT_THREADS: usize = 1024;
static WAIT_THREADS: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
thread_local! {
    /// Local au thread appelant : n'affecte pas les tests parallèles.
    pub static FAIL_WAIT_SPAWN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// D1029 : l'envoi du porteur au collecteur échoue (transfert impossible), pour le thread appelant.
    pub static FAIL_TRANSFER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// D991 : (tentatives de `spawn`, tentatives faites alors que la connexion ne détenait aucune capacité locale), pour le thread appelant.
    pub static SPAWN_TRACE: (std::cell::Cell<u64>, std::cell::Cell<u64>) = const { (std::cell::Cell::new(0), std::cell::Cell::new(0)) };
}

/// D988 : retenue contrôlée, après la restitution de la capacité et avant la fin de la fermeture du thread.
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TAIL_HOLD: AtomicBool = AtomicBool::new(false);
/// Threads temporaires entrés dans leur fermeture et pas encore sortis (borne basse des threads OS vivants de cette famille).
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TEMP_ALIVE: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub(crate) struct TailGuard;

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl TailGuard {
    fn enter() -> Self {
        TEMP_ALIVE.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl Drop for TailGuard {
    fn drop(&mut self) {
        while TAIL_HOLD.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        TEMP_ALIVE.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Capacités d'un thread temporaire et son `JoinHandle` : restitution unique, après `join` (P4-c2 / D1009). Non clonable.
struct TermCarrier {
    handle: JoinHandle<()>,
    slot: TempSlot,
}

enum ReaperMsg {
    Submit(TermCarrier),
    /// Indice de fin de fermeture : n'est jamais une preuve de terminaison, seulement une raison de balayer plus tôt.
    Hint,
}

struct ExitHint(std::sync::mpsc::Sender<ReaperMsg>);

impl Drop for ExitHint {
    fn drop(&mut self) {
        let _ = self.0.send(ReaperMsg::Hint);
    }
}

/// Collecteur unique et permanent : jamais bloqué par un thread encore actif (`join` seulement après `is_finished`), jamais sur le
/// chemin nominal des commandes. Sa file et sa liste sont bornées par les capacités engagées (≤ plafond global).
fn reaper() -> Option<std::sync::mpsc::Sender<ReaperMsg>> {
    static REAPER: std::sync::OnceLock<Option<std::sync::mpsc::Sender<ReaperMsg>>> = std::sync::OnceLock::new();
    REAPER
        .get_or_init(|| {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::Builder::new().name("solid-temp-reaper".into()).spawn(move || reaper_loop(rx)).ok().map(|_| tx)
        })
        .clone()
}

/// Dette de terminaison : porteurs dont la restitution ne sera jamais faite (collecteur mort ou transfert impossible).
/// Bornée par le plafond global (chaque porteur détient une capacité globale) ; observable ; jamais remise à zéro.
static TEMP_DEBT: AtomicUsize = AtomicUsize::new(0);
/// Le collecteur s'est arrêté : plus aucune admission de thread temporaire (aucune nouvelle dette).
static REAPER_DEAD: AtomicBool = AtomicBool::new(false);

/// Nombre de capacités globales définitivement conservées faute de terminaison observable (diagnostic de R-TJ-2).
pub fn temp_termination_debt() -> usize {
    TEMP_DEBT.load(Ordering::SeqCst)
}

fn forget_debt(c: TermCarrier) {
    TEMP_DEBT.fetch_add(1, Ordering::SeqCst);
    std::mem::forget(c.slot);
    // `c.handle` est détaché au `Drop`.
}

/// Porteurs détenus par le collecteur. Si le collecteur s'arrête (panique comprise), ils ne sont PAS restitués : leurs threads
/// peuvent être vivants. Échec fermé : dette comptée, nouvelles admissions refusées.
struct LiveSet(Vec<TermCarrier>);

impl Drop for LiveSet {
    fn drop(&mut self) {
        REAPER_DEAD.store(true, Ordering::SeqCst);
        for c in self.0.drain(..) {
            forget_debt(c);
        }
    }
}

fn reaper_loop(rx: std::sync::mpsc::Receiver<ReaperMsg>) {
    let mut live = LiveSet(Vec::new());
    let (mut hints, mut reaped) = (0u64, 0u64);
    loop {
        let first = if live.0.is_empty() && hints <= reaped {
            match rx.recv() {
                Ok(m) => Some(m),
                Err(_) => return,
            }
        } else {
            // Un indice sans thread encore balayé : la fin du thread est imminente ; sinon balayage de sûreté.
            let wait = if hints > reaped { Duration::from_millis(1) } else { Duration::from_millis(100) };
            match rx.recv_timeout(wait) {
                Ok(m) => Some(m),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return,
            }
        };
        for m in first.into_iter().chain(std::iter::from_fn(|| rx.try_recv().ok())) {
            match m {
                ReaperMsg::Submit(p) => live.0.push(p),
                ReaperMsg::Hint => hints += 1,
            }
        }
        #[cfg(feature = "snapshot-fault-injection")]
        if fault::REAPER_PANIC.swap(false, Ordering::SeqCst) {
            panic!("injected collector panic");
        }
        let mut i = 0;
        while i < live.0.len() {
            if live.0[i].handle.is_finished() {
                let TermCarrier { handle, slot } = live.0.swap_remove(i);
                // `join` : preuve de terminaison du thread (panique comprise) ; la capacité n'est restituée qu'ensuite.
                let _ = handle.join();
                #[cfg(feature = "snapshot-fault-injection")]
                fault::TEMP_JOINED.fetch_add(1, Ordering::SeqCst);
                drop(slot);
                reaped += 1;
            } else {
                i += 1;
            }
        }
    }
}

/// D1013 : retenue contrôlée dans les destructeurs de variables locales au thread, donc APRÈS la fin de la fermeture
/// (`is_finished` vrai) et avant la sortie effective du thread.
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TLS_HOLD: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TLS_ALIVE: AtomicUsize = AtomicUsize::new(0);
/// D1026 : retient un seul thread (le prochain armé) dans ses destructeurs TLS : 1 = demandé, 2 = retenu, 3 = libéré.
#[cfg(any(test, feature = "snapshot-fault-injection"))]
pub static TLS_ONE: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
struct TlsHold(std::cell::Cell<bool>);

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl TlsHold {
    fn arm() {
        let one = TLS_ONE.compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst).is_ok();
        TLS_HOLD_GUARD.with(|g| g.0.set(one));
        TLS_ALIVE.fetch_add(1, Ordering::SeqCst);
    }
}

#[cfg(any(test, feature = "snapshot-fault-injection"))]
impl Drop for TlsHold {
    fn drop(&mut self) {
        if TLS_ALIVE.load(Ordering::SeqCst) > 0 {
            while TLS_HOLD.load(Ordering::SeqCst) || (self.0.get() && TLS_ONE.load(Ordering::SeqCst) == 2) {
                std::thread::sleep(Duration::from_millis(1));
            }
            TLS_ALIVE.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[cfg(any(test, feature = "snapshot-fault-injection"))]
thread_local! {
    static TLS_HOLD_GUARD: TlsHold = const { TlsHold(std::cell::Cell::new(false)) };
}

pub fn wait_threads_in_use() -> usize {
    WAIT_THREADS.load(Ordering::SeqCst)
}

/// Quota local de threads temporaires par connexion (P4-c2 / D973) : 32, soit 1/32 du plafond global.
pub(crate) const MAX_CONN_WAIT_THREADS: usize = 32;

fn wait_limit() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::WAIT_LIMIT_OVERRIDE.load(Ordering::SeqCst);
        if v != usize::MAX {
            return v;
        }
    }
    MAX_WAIT_THREADS
}

fn conn_wait_limit() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::CONN_WAIT_LIMIT_OVERRIDE.load(Ordering::SeqCst);
        if v != usize::MAX {
            return v;
        }
    }
    MAX_CONN_WAIT_THREADS
}

/// Capacité locale d'un thread temporaire, restituée au `Drop` (RAII, non clonable).
struct ConnSlot(Arc<CancelGate>);

impl ConnSlot {
    fn acquire(gate: &Arc<CancelGate>) -> Option<Self> {
        let limit = conn_wait_limit();
        gate.1.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| (n < limit).then(|| n + 1)).ok()?;
        Some(Self(gate.clone()))
    }
}

impl Drop for ConnSlot {
    fn drop(&mut self) {
        self.0 .1.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Admission d'un thread temporaire : quota local de la connexion, puis plafond global. Aucune attente ; en cas de refus,
/// la capacité locale déjà prise est restituée par `Drop`. Une seule acquisition par obligation.
pub(crate) struct TempSlot {
    _local: ConnSlot,
    _global: WaitSlot,
}

impl TempSlot {
    pub(crate) fn acquire(gate: &Arc<CancelGate>) -> std::result::Result<Self, &'static str> {
        let Some(local) = ConnSlot::acquire(gate) else {
            #[cfg(feature = "snapshot-fault-injection")]
            fault::TEMP_REFUSED_LOCAL.fetch_add(1, Ordering::SeqCst);
            return Err("too many blocked waits on this connection");
        };
        let Some(global) = WaitSlot::acquire() else {
            #[cfg(feature = "snapshot-fault-injection")]
            fault::TEMP_REFUSED_GLOBAL.fetch_add(1, Ordering::SeqCst);
            return Err("too many blocked waits");
        };
        #[cfg(feature = "snapshot-fault-injection")]
        fault::TEMP_ACQUIRED.fetch_add(1, Ordering::SeqCst);
        Ok(Self { _local: local, _global: global })
    }
}

#[cfg(feature = "snapshot-fault-injection")]
impl Drop for TempSlot {
    fn drop(&mut self) {
        fault::TEMP_RELEASED.fetch_add(1, Ordering::SeqCst);
    }
}

pub(crate) struct WaitSlot(bool);

impl WaitSlot {
    pub(crate) fn acquire() -> Option<Self> {
        WAIT_THREADS
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| (n < wait_limit()).then(|| n + 1))
            .ok()
            .map(|_| Self(true))
    }
}

impl Drop for WaitSlot {
    fn drop(&mut self) {
        if self.0 {
            WAIT_THREADS.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Imputation d'un balayage de réservation (D383) : la charge potentielle d'une obligation à effet indéterminé reste
/// imputée, en nombre de réservations et en octets, et n'est jamais réattribuée à un autre shard sans preuve.
#[derive(Clone, Copy, Default)]
struct Held {
    count: usize,
    bytes: usize,
}

impl Held {
    fn hold(&mut self, count: usize, bytes: usize) {
        self.count = self.count.saturating_add(count);
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

fn note_sweep_error(slot: &mut Option<EngineError>, e: EngineError) {
    if slot.as_ref().map_or(true, |prev| sweep_rank(&e) > sweep_rank(prev)) {
        *slot = Some(e);
    }
}

/// Erreur rendue quand `e` interrompt le balayage : la plus prioritaire, la première à rang égal.
fn merge_terminal(first: Option<EngineError>, e: EngineError) -> EngineError {
    match first {
        Some(prev) if sweep_rank(&prev) >= sweep_rank(&e) => prev,
        _ => e,
    }
}

pub(crate) type Pending = Vec<Box<dyn FnOnce(Option<&EngineError>) + Send>>;

/// Nombre maximal de commandes traitées avant un flush : borne la latence du group commit.
const MAX_BATCH: usize = 256;
/// Plafond de l'attente active : une configuration aberrante ne doit pas saturer un cœur.
/// Expérimental : une connexion commence ses claims par le shard de son dernier push.
pub(crate) fn claim_affinity() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("SOLID_ENGINE_CLAIM_AFFINITY").map_or(true, |v| v != "0"))
}

pub(crate) const MAX_SPIN_US: u64 = 100;

/// Lit une durée de spin (µs) : valeur invalide → défaut, au-delà du plafond → plafond, avec avertissement.
pub(crate) fn parse_spin_us(name: &str, raw: Option<&str>, default_us: u64) -> u64 {
    match raw {
        None => default_us,
        Some(s) => match s.trim().parse::<u64>() {
            Ok(v) if v <= MAX_SPIN_US => v,
            Ok(v) => {
                eprintln!("{name}={v} dépasse {MAX_SPIN_US} µs : ramené à {MAX_SPIN_US}");
                MAX_SPIN_US
            }
            Err(_) => {
                eprintln!("{name}={s:?} invalide : valeur par défaut {default_us} µs");
                default_us
            }
        },
    }
}

fn env_spin_us(name: &str) -> u64 {
    parse_spin_us(name, std::env::var(name).ok().as_deref(), 0)
}

/// Durée d'attente active d'un shard avant de dormir (lue une seule fois).
fn shard_spin_us() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        parse_spin_us(
            "SOLID_ENGINE_SPIN_SHARD_US",
            std::env::var("SOLID_ENGINE_SPIN_SHARD_US").ok().as_deref(),
            MAX_SPIN_US,
        )
    })
}

/// Idem pour l'écrivain de réponses d'une connexion.
/// Expérimental : attente maximale (µs) d'une trame supplémentaire avant d'écrire sur le réseau.
pub(crate) fn writer_linger_us() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| env_spin_us("SOLID_ENGINE_WRITER_LINGER_US"))
}

pub(crate) fn writer_spin_us() -> u64 {
    static V: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *V.get_or_init(|| env_spin_us("SOLID_ENGINE_SPIN_WRITER_US"))
}

static SPIN_ATTEMPTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SPIN_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SPIN_SKIPPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// (tentatives de spin, spins ayant trouvé du travail, spins évités par la porte adaptative).
pub fn spin_stats() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        SPIN_ATTEMPTS.load(Relaxed),
        SPIN_HITS.load(Relaxed),
        SPIN_SKIPPED.load(Relaxed),
    )
}

/// Exposant maximal du recul (0 = spin fixe, 2 = jusqu'à 3 attentes sautées, 6 = 63).
fn spin_backoff_cap() -> u32 {
    static V: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *V.get_or_init(|| match std::env::var("SOLID_ENGINE_SPIN_BACKOFF") {
        Ok(s) => s
            .trim()
            .parse::<u32>()
            .map(|v| v.min(6))
            .unwrap_or_else(|_| {
                eprintln!("SOLID_ENGINE_SPIN_BACKOFF={s:?} invalide : valeur par défaut 2");
                2
            }),
        Err(_) => 2,
    })
}

/// Spin adaptatif : après un échec (le message n'est pas arrivé pendant le spin), on saute les
/// spins suivants avec un recul exponentiel plafonné ; un succès réarme le spin.
#[derive(Default)]
pub(crate) struct SpinGate {
    skip: u32,
    misses: u32,
}

impl SpinGate {
    /// Budget de spin (µs) pour la prochaine attente ; 0 = dormir directement.
    pub(crate) fn budget(&mut self, base_us: u64) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        if base_us == 0 {
            0
        } else if self.skip > 0 {
            self.skip -= 1;
            SPIN_SKIPPED.fetch_add(1, Relaxed);
            0
        } else {
            SPIN_ATTEMPTS.fetch_add(1, Relaxed);
            base_us
        }
    }

    pub(crate) fn record(&mut self, hit: bool) {
        if hit {
            SPIN_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.misses = 0;
            self.skip = 0;
        } else {
            self.misses = (self.misses + 1).min(spin_backoff_cap());
            self.skip = (1 << self.misses) - 1;
        }
    }
}

fn defer<T: Send + 'static>(pending: &mut Pending, tx: Reply<T>, result: Result<T>) {
    #[cfg(feature = "spsc-test-hooks")]
    let tag = spsc_hooks::current();
    pending.push(Box::new(move |failure| {
        #[cfg(feature = "spsc-test-hooks")]
        if failure.is_none() {
            spsc_hooks::record(spsc_hooks::STAGE_AUTH, 0, tag.0, tag.1);
        }
        let _ = tx.send(match failure {
            Some(e) => Err(e.clone()),
            None => result,
        });
    }));
}

fn reply_read<T>(tx: Reply<T>, failed: &Option<EngineError>, result: impl FnOnce() -> Result<T>) {
    let _ = tx.send(match failed {
        Some(e) => Err(e.clone()),
        None => result(),
    });
}

/// C-2.3 : responsabilité exclusive (non clonable) des callbacks d'un lot `Commit`, de la création à la finalisation.
/// Détruite sans `finish`, elle ne rappelle AUCUN callback (Drop sous unwind) : elle transfère le lot, en un
/// `push` sous verrou court, vers `Orphans`, vidé par le finaliseur du writer hors unwind et hors verrou.
#[derive(Default)]
pub(crate) struct Orphans(Mutex<Vec<(Pending, bool)>>);

impl Orphans {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<(Pending, bool)>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Prend toutes les responsabilités transférées. Aucune fermeture : un transfert ultérieur reste dans la file
    /// jusqu'au prochain vidage (finaliseur du writer, puis `WalWriter::finish` après `join`, hors unwind).
    fn take_all(&self) -> Vec<(Pending, bool)> {
        std::mem::take(&mut *self.lock())
    }
    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().len()
    }
}

impl Drop for Orphans {
    /// Oracle : une responsabilité encore présente à la destruction de la file n'a plus de propriétaire (jamais attendu).
    fn drop(&mut self) {
        let n: usize = self.lock().iter().map(|(p, _)| p.len()).sum();
        if n > 0 {
            ORPHANS_LOST.fetch_add(n as u64, Ordering::SeqCst);
        }
    }
}

pub(crate) struct Responsible {
    items: Pending,
    durable: bool,
    orphans: Arc<Orphans>,
    #[cfg(feature = "wal-perf-stats")]
    t_new: Instant,
}

thread_local! {
    /// Vrai pendant `Responsible::drop` : un callback exécuté ici est une violation (oracle `CALLBACK_FROM_DROP`).
    static IN_RESPONSIBLE_DROP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Responsible {
    fn new(items: Pending, orphans: Arc<Orphans>) -> Self {
        Self {
            items,
            durable: false,
            orphans,
            #[cfg(feature = "wal-perf-stats")]
            t_new: Instant::now(),
        }
    }
    /// À n'appeler qu'après un sync réussi couvrant le lot (preuve de durabilité acquise).
    fn mark_durable(&mut self) {
        self.durable = true;
    }
    fn finish(mut self) -> (Pending, bool) {
        (std::mem::take(&mut self.items), self.durable)
    }
}

impl Drop for Responsible {
    /// Transfert pur : un `push` sous verrou court vers `Orphans`. Aucun callback, jamais (ni sous unwind, ni hors unwind).
    fn drop(&mut self) {
        if !self.items.is_empty() {
            let items = std::mem::take(&mut self.items);
            IN_RESPONSIBLE_DROP.with(|f| f.set(true));
            self.orphans.lock().push((items, self.durable));
            IN_RESPONSIBLE_DROP.with(|f| f.set(false));
        }
    }
}

/// Oracles AN-C-WD-01 : doivent rester à zéro.
pub static CALLBACK_FROM_DROP: AtomicU64 = AtomicU64::new(0);
pub static CALLBACK_WHILE_PANICKING: AtomicU64 = AtomicU64::new(0);
pub static ORPHANS_LOST: AtomicU64 = AtomicU64::new(0);

pub static WRITER_CALLBACK_PANICS: AtomicU64 = AtomicU64::new(0);
pub static WRITER_ORPHANS_FINALIZED: AtomicU64 = AtomicU64::new(0);
/// Callbacks finalisés par `WalWriter::finish` après `join` (transferts tardifs), hors unwind et hors `Drop`.
pub static WRITER_LATE_ORPHANS: AtomicU64 = AtomicU64::new(0);

/// Appelle un callback en isolant sa panique : les callbacks restants du lot ne sont jamais perdus.
fn call_isolated(p: Box<dyn FnOnce(Option<&EngineError>) + Send>, f: Option<&EngineError>) {
    if IN_RESPONSIBLE_DROP.with(|c| c.get()) {
        CALLBACK_FROM_DROP.fetch_add(1, Ordering::SeqCst);
    }
    if std::thread::panicking() {
        CALLBACK_WHILE_PANICKING.fetch_add(1, Ordering::SeqCst);
    }
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || p(f))) {
        WRITER_CALLBACK_PANICS.fetch_add(1, Ordering::Relaxed);
        // Le Drop de la charge utile peut lui-même paniquer : il ne doit pas s'échapper (callbacks restants du lot).
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
    }
}

/// Libère les callbacks d'un lot (dans l'ordre), chacun isolé. Aucun verrou n'est tenu pendant les appels.
fn finalize_batch(batch: Vec<Responsible>, failure: Option<&EngineError>) {
    for r in batch {
        let (items, _) = r.finish();
        for p in items {
            call_isolated(p, failure);
        }
    }
}

enum WalMsg {
    Append(Vec<solid_engine_core::record::Record>, Option<solid_engine_core::capacity::Credit>),
    /// `strict` : les réponses sont libérées par le writer une fois la fournée durable.
    Commit(Vec<solid_engine_core::record::Record>, Responsible, Option<solid_engine_core::capacity::Credit>),
    /// État encodé par le shard après l'envoi de tous les enregistrements qui le précèdent : la file étant
    /// FIFO, le writer le rattache à la séquence exacte de l'état sans que le shard attende l'I/O.
    Snapshot(Vec<u8>, Option<PressureTicket>),
    /// camp35-E : fin de publication d'un snapshot par le worker (résultat, état rendu au writer).
    SnapDone(std::io::Result<()>, Vec<u8>, Option<PressureTicket>),
    /// C1b-B : `sync_dir` explicite demandé sous pression de capacité ; la garde appartient à ce message.
    DirSync(solid_engine_core::capacity::SyncGuard),
}

/// camp35-E EXPERIMENTAL (SOLID_ENGINE_SNAPSHOT_WORKER=1, désactivé par défaut) : la publication du snapshot
/// (fichier tmp, sync_all, rename, sync du répertoire) est exécutée par un worker par shard ; le writer garde la
/// frontière WAL, la rotation et le nettoyage des segments, et continue à écrire les Append entre-temps.
fn snapshot_worker_enabled() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("SOLID_ENGINE_SNAPSHOT_WORKER").is_ok_and(|v| v == "1"))
}

struct SnapWork {
    job: solid_engine_storage::SnapshotJob,
    state: Vec<u8>,
    done: std::sync::mpsc::SyncSender<WalMsg>,
    ticket: Option<PressureTicket>,
}

/// Droit unique de finaliser un cycle de snapshot sous pression. Ni `Clone` ni `Copy` : il est déplacé (shard, message,
/// writer, job du worker) et ne peut être finalisé que par son détenteur. `finish`/`cancel` le consomment ; un `Drop`
/// restant signale une destruction anormale (panique, canal fermé) : l'échec est publié (`terminal`) avant la libération
/// du jeton. Le détenteur est toujours le dernier acteur capable d'agir sur les fichiers de ce cycle ; une I/O figée
/// garde donc le jeton. Atomiques seulement : aucun verrou, pas de panique secondaire pendant un unwind.
///
/// Sémantique (état de départ requis : cycle `InFlight` d'identifiant `id` ; sinon l'appel est sans effet, idempotent) :
/// - `finish(true)`  : `InFlight→Cooldown`, `p_completed += 1`, jeton global libéré ; jamais `terminal`.
/// - `finish(false)` : idem avec `p_failed += 1` ; ne rend PAS le shard terminal (le détenteur s'en charge via `fail`).
/// - `cancel()`      : `finish(false)` pour un abandon bénin sans effet disque ; ne publie rien sur l'état de stockage
///   du shard (`failed`/`terminal` restent ceux du détenteur) : il ne peut donc pas masquer un échec de stockage.
/// - `drop`          : `mark_terminal` PUIS `finish(false)` (leçon C1-2 : sinon un autre shard pourrait acquérir le jeton
///   et choisir ce shard mort comme donneur). `mark_terminal` n'abandonne qu'un cycle `Wanted` : jamais un `InFlight`.
struct PressureTicket {
    id: Option<u64>,
    pressure: Arc<solid_engine_core::capacity::ShardPressure>,
    ctl: Arc<solid_engine_core::capacity::CapacityController>,
}

impl PressureTicket {
    fn new(
        pressure: &Arc<solid_engine_core::capacity::ShardPressure>,
        ctl: &Arc<solid_engine_core::capacity::CapacityController>,
        id: u64,
    ) -> Self {
        Self { id: Some(id), pressure: pressure.clone(), ctl: ctl.clone() }
    }

    fn finish(mut self, ok: bool) {
        if let Some(id) = self.id.take() {
            self.pressure.finish(&self.ctl, id, ok);
        }
    }

    /// Abandon bénin d'un cycle dont aucune opération disque n'a démarré (pas de `terminal`).
    fn cancel(self) {
        self.finish(false);
    }
}

impl Drop for PressureTicket {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.pressure.mark_terminal(&self.ctl);
            self.pressure.finish(&self.ctl, id, false);
        }
    }
}

/// Libère les compteurs d'un snapshot terminé, abandonné ou en échec (mêmes effets que le chemin synchrone).
fn snapshot_release(shard_id: usize, state: Vec<u8>, flag: Option<&std::sync::atomic::AtomicBool>) {
    SNAP_LIVE_CAP.fetch_sub(state.capacity(), std::sync::atomic::Ordering::Relaxed);
    drop(state);
    SNAPSHOTS_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    SNAP_DONE_BY_SHARD[shard_id].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    snapshot_gate_release();
    if let Some(f) = flag {
        f.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Tests : snapshots envoyés au writer et non terminés (tous shards), et maximum observé.
#[doc(hidden)]
pub static SNAPSHOTS_IN_FLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
#[doc(hidden)]
/// Diagnostic mémoire (camp33) : octets encodés / capacités des buffers de snapshot, en vol et au maximum.
pub static SNAP_LEN_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_CAP_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_LIVE_CAP: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_LIVE_CAP_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_COPY_LIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_TOTAL_LIVE_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_LEN_SUM: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAPSHOTS_IN_FLIGHT_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Limite globale expérimentale (`SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT`, 0 = illimité, défaut) de snapshots
/// simultanés (encodage, file du writer et écriture) pour les shards qui passent par le writer.
/// Un shard qui n'obtient pas de place reporte son snapshot au prochain lot, sans jamais attendre.
fn snapshot_gate_limit() -> usize {
    static L: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *L.get_or_init(|| std::env::var("SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT").ok().and_then(|v| v.parse().ok()).unwrap_or(0))
}
pub static SNAP_GATE_ACTIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_GATE_DEFERRED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_BACKLOG_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static SNAP_ENCODING_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static SNAP_ENCODING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Compteurs par shard, alloués à la demande pour le nombre réel de shards (aucune limite fixe) et regroupés par
/// producteur pour éviter le faux partage : le thread du shard écrit `prod`, le writer WAL écrit `cons`.
#[derive(Default)]
#[repr(align(64))]
struct ProdCtr {
    lag_sent: std::sync::atomic::AtomicU64,
    bytes_sent: std::sync::atomic::AtomicU64,
}
#[derive(Default)]
#[repr(align(64))]
struct ConsCtr {
    lag_written: std::sync::atomic::AtomicU64,
    lag_synced: std::sync::atomic::AtomicU64,
    lag_snap: std::sync::atomic::AtomicU64,
    bytes_written: std::sync::atomic::AtomicU64,
}
#[derive(Default)]
#[repr(align(64))]
struct SnapCtr {
    deferred: std::sync::atomic::AtomicUsize,
    backlog_now: std::sync::atomic::AtomicU64,
    done: std::sync::atomic::AtomicUsize,
}
#[derive(Default)]
struct ShardCtr {
    prod: ProdCtr,
    cons: ConsCtr,
    snap: SnapCtr,
}
static SHARD_CTR: solid_engine_core::PerShard<ShardCtr> = solid_engine_core::PerShard::new();
/// Plus grand nombre de shards dont un writer WAL a démarré dans ce processus (bornes des affichages de diagnostic).
static WAL_SHARDS_SEEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Vue indexée par shard d'un champ de `ShardCtr` : `LAG_SENT[shard]` reste valable pour tout `shard < 65 536`.
macro_rules! shard_field {
    ($name:ident, $ty:ident, $t:ty, $($f:ident).+) => {
        pub struct $ty;
        pub const $name: $ty = $ty;
        impl std::ops::Index<usize> for $ty {
            type Output = $t;
            #[inline]
            fn index(&self, shard: usize) -> &$t {
                &SHARD_CTR.get(shard)$(.$f)+
            }
        }
    };
}
shard_field!(SNAP_DEFERRED_BY_SHARD, SnapDeferredByShard, std::sync::atomic::AtomicUsize, snap.deferred);
shard_field!(SNAP_BACKLOG_NOW, SnapBacklogNow, std::sync::atomic::AtomicU64, snap.backlog_now);
shard_field!(SNAP_DONE_BY_SHARD, SnapDoneByShard, std::sync::atomic::AtomicUsize, snap.done);
shard_field!(LAG_SENT, LagSent, std::sync::atomic::AtomicU64, prod.lag_sent);
shard_field!(BYTES_SENT, BytesSent, std::sync::atomic::AtomicU64, prod.bytes_sent);
shard_field!(LAG_WRITTEN, LagWritten, std::sync::atomic::AtomicU64, cons.lag_written);
shard_field!(LAG_SYNCED, LagSynced, std::sync::atomic::AtomicU64, cons.lag_synced);
shard_field!(LAG_SNAP, LagSnap, std::sync::atomic::AtomicU64, cons.lag_snap);
shard_field!(BYTES_WRITTEN, BytesWritten, std::sync::atomic::AtomicU64, cons.bytes_written);

fn snapshot_gate_acquire() -> bool {
    use std::sync::atomic::Ordering::SeqCst;
    let limit = snapshot_gate_limit();
    SNAP_GATE_ACTIVE.fetch_update(SeqCst, SeqCst, |n| (n < limit).then_some(n + 1)).is_ok()
}
fn snapshot_gate_release() {
    if snapshot_gate_limit() > 0 {
        SNAP_GATE_ACTIVE.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Modes `balanced` et `strict` : un thread unique possède le WAL (encodage, écriture, fsync).
/// En `balanced` le shard répond sans attendre le disque ; en `strict` les réponses sont
/// transmises au writer, qui les libère après un fsync commun à toutes les soumissions en attente.
/// Le shard n'attend jamais le disque, et l'écriture et le fsync concurrents ne le ralentissent plus.
/// Une erreur d'I/O est publiée dans `error` et fait passer le shard en échec.
// EXPERIMENTAL (camp28) : retard du writer par shard, lu à 10 Hz si SOLID_ENGINE_WAL_LAG est défini.
/// Plafond par défaut, par shard, des octets WAL envoyés au writer et pas encore écrits (0 = illimité).
pub const DEFAULT_MAX_PENDING_WAL_BYTES: u64 = 67_108_864;

/// Octets WAL envoyés au writer du shard et pas encore écrits (ne décroît pas si l'écriture échoue).
pub fn pending_wal_bytes(shard: usize) -> u64 {
    let l = std::sync::atomic::Ordering::Relaxed;
    SHARD_CTR.peek(shard).map_or(0, |c| {
        c.prod.bytes_sent.load(l).saturating_sub(c.cons.bytes_written.load(l))
    })
}
/// Maximum observé de (octets envoyés non écrits + fournée en cours d'envoi) et taille maximale d'une fournée.
pub static BYTES_PEND_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static BYTES_BATCH_MAX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static BP_WAIT_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Diagnostic du writer (camp35, feature `wal-diagnostics`). Sans la feature, les fonctions ci-dessous sont des
/// no-op en ligne : le chemin du writer ne porte ni compteurs, ni journal, ni thread d'échantillonnage.
#[cfg(feature = "wal-diagnostics")]
mod diag {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    use std::time::Instant;

    /// Compteurs de snapshots [demandés, fusionnés, démarrés, réussis, échoués], tous shards.
    pub static SNAP_CNT: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];
    pub fn snap_cnt(i: usize) {
        SNAP_CNT[i].fetch_add(1, Relaxed);
    }

    /// [appends, records, batch_max, sync_n, sync_ns, sync_max_ns, idle_ns, wakes, append_ns, sync_timer_n].
    pub const DIAG_FIELDS: usize = 10;
    #[derive(Default)]
    pub struct DiagRow([AtomicU64; DIAG_FIELDS]);
    static DIAG_ROWS: solid_engine_core::PerShard<DiagRow> = solid_engine_core::PerShard::new();
    /// `DIAG[shard]` : champs du writer du shard, alloués à la demande (aucune limite fixe de shards).
    pub struct DIAG;
    impl std::ops::Index<usize> for DIAG {
        type Output = [AtomicU64; DIAG_FIELDS];
        #[inline]
        fn index(&self, shard: usize) -> &Self::Output {
            &DIAG_ROWS.get(shard).0
        }
    }

    /// camp35-D : journal d'événements du writer (shard, genre 0=append 1=sync 2=snapshot, début µs, durée µs).
    /// Les appends < 100 µs ne sont pas journalisés (ils sont comptés dans l'histogramme `DIAG_H`).
    pub static DIAG_EV: std::sync::Mutex<Vec<(u8, u8, u64, u64)>> = std::sync::Mutex::new(Vec::new());
    pub static DIAG_H: [[AtomicU64; 24]; 4] = [const { [const { AtomicU64::new(0) }; 24] }; 4];

    pub fn diag_epoch() -> Instant {
        solid_engine_storage::diag_epoch()
    }
    pub fn diag_event(shard: usize, kind: usize, start: Instant) {
        let dur = start.elapsed().as_micros() as u64;
        let b = (64 - dur.max(1).leading_zeros() as usize - 1).min(23);
        DIAG_H[kind][b].fetch_add(1, Relaxed);
        if kind != 0 || dur >= 100 {
            let st = start.duration_since(diag_epoch()).as_micros() as u64;
            DIAG_EV.lock().unwrap().push((shard as u8, kind as u8, st, dur));
        }
    }
    pub fn diag_on() -> bool {
        solid_engine_storage::DIAG_ON.load(Relaxed)
    }
    pub fn diag_add(shard: usize, field: usize, v: u64) {
        DIAG[shard][field].fetch_add(v, Relaxed);
    }
    pub fn diag_max(shard: usize, field: usize, v: u64) {
        DIAG[shard][field].fetch_max(v, Relaxed);
    }
}

#[cfg(not(feature = "wal-diagnostics"))]
mod diag {
    use std::time::Instant;

    #[inline(always)]
    pub fn snap_cnt(_i: usize) {}
    #[inline(always)]
    pub fn diag_event(_shard: usize, _kind: usize, _start: Instant) {}
    #[inline(always)]
    pub fn diag_on() -> bool {
        false
    }
    #[inline(always)]
    pub fn diag_add(_shard: usize, _field: usize, _v: u64) {}
    #[inline(always)]
    pub fn diag_max(_shard: usize, _field: usize, _v: u64) {}
}
#[cfg(feature = "wal-diagnostics")]
use diag::{diag_epoch, DIAG, DIAG_EV, DIAG_H, SNAP_CNT};
use diag::{diag_add, diag_event, diag_max, diag_on, snap_cnt};

fn start_lag_printer(shards: usize) {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if std::env::var("SOLID_ENGINE_WAL_LAG").is_err() {
            return;
        }
        #[cfg(feature = "wal-diagnostics")]
        {
            solid_engine_storage::DIAG_ON.store(true, std::sync::atomic::Ordering::Relaxed);
            diag_epoch();
            start_diag_sampler(shards);
        }
        std::thread::spawn(move || {
            let t0 = Instant::now();
            loop {
                std::thread::sleep(Duration::from_millis(100));
                let l = std::sync::atomic::Ordering::Relaxed;
                let shards = shards.max(WAL_SHARDS_SEEN.load(l));
                #[cfg(feature = "wal-diagnostics")]
                let snapc = format!(" snapc={}", SNAP_CNT.iter().map(|c| c.load(l).to_string()).collect::<Vec<_>>().join(","));
                #[cfg(not(feature = "wal-diagnostics"))]
                let snapc = String::new();
                let mut line = format!(
                    "wal_lag t={} bp={} pbmax={} bbmax={} bw={}{snapc}",
                    t0.elapsed().as_millis(),
                    BP_WAIT_US.load(l),
                    BYTES_PEND_MAX.load(l),
                    BYTES_BATCH_MAX.load(l),
                    (0..shards).map(|i| BYTES_WRITTEN[i].load(l)).sum::<u64>()
                );
                for i in 0..shards {
                    let l = std::sync::atomic::Ordering::Relaxed;
                    line += &format!(" {i}:{},{},{},{}", LAG_SENT[i].load(l), LAG_WRITTEN[i].load(l), LAG_SYNCED[i].load(l), LAG_SNAP[i].load(l));
                }
                line += " pwb=";
                line += &(0..shards).map(|i| pending_wal_bytes(i).to_string()).collect::<Vec<_>>().join(",");
                eprintln!("{line}");
                #[cfg(feature = "wal-diagnostics")]
                print_diag_counters(shards, t0);
            }
        });
    });
}

#[cfg(feature = "wal-diagnostics")]
fn start_diag_sampler(shards: usize) {
    // Retard échantillonné à 1 kHz : "wal_pend t_us shard:unwritten,unsynced ..." (écrit 10 fois par seconde).
    std::thread::spawn(move || {
        let mut buf = String::new();
        let mut last = Instant::now();
        loop {
            std::thread::sleep(Duration::from_millis(1));
            let l = std::sync::atomic::Ordering::Relaxed;
            buf += &format!("wal_pend {}", diag_epoch().elapsed().as_micros());
            for i in 0..shards.min(2) {
                let (sent, w, sy) = (LAG_SENT[i].load(l), LAG_WRITTEN[i].load(l), LAG_SYNCED[i].load(l));
                buf += &format!(" {},{}", sent.saturating_sub(w), w.saturating_sub(sy));
            }
            buf.push('\n');
            if last.elapsed() >= Duration::from_millis(100) {
                last = Instant::now();
                let ev: Vec<_> = std::mem::take(&mut *DIAG_EV.lock().unwrap());
                for (sh, k, st, d) in ev {
                    buf += &format!("wal_ev {sh} {k} {st} {d}\n");
                }
                let sn: Vec<_> = std::mem::take(&mut *solid_engine_storage::DIAG_SNAP.lock().unwrap());
                for (sh, st, p) in sn {
                    buf += &format!("wal_snap {sh} {st} {}\n", p.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(" "));
                }
                let h: Vec<String> = (0..4).map(|k| DIAG_H[k].iter().map(|x| x.load(l).to_string()).collect::<Vec<_>>().join(",")).collect();
                buf += &format!("wal_hist {}\n", h.join(" "));
                eprint!("{buf}");
                buf.clear();
            }
        }
    });
}

#[cfg(feature = "wal-diagnostics")]
fn print_diag_counters(shards: usize, t0: Instant) {
    let l = std::sync::atomic::Ordering::Relaxed;
    let mut d = format!("wal_diag t={}", t0.elapsed().as_millis());
    for i in 0..shards {
        let row = &DIAG[i];
        let v: Vec<u64> = row.iter().map(|x| x.load(l)).collect();
        if v.iter().all(|x| *x == 0) {
            continue;
        }
        d += &format!(
            " {i}:{},{},{},{},{},{},{},{},{},{},{},{}",
            v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7], v[8], v[9],
            solid_engine_storage::diag_encode_ns(i),
            solid_engine_storage::diag_write_ns(i)
        );
    }
    eprintln!("{d}");
}

/// D1643 : compteurs locaux bornés du chemin WAL (aucune allocation par événement, aucun registre global dynamique).
/// Côté shard : atomiques par shard ; côté writer : état local au thread, publié (écriture unique, tampon de pile) dans
/// `SOLID_ENGINE_WAL_STATS_FILE.<shard>` toutes les 8 groupes et avant de s'endormir (au plus 7 groupes non publiés à l'arrêt).
#[cfg(feature = "wal-perf-stats")]
pub(crate) mod wps {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    pub struct ShardSide {
        pub commits: AtomicU64,
        pub records: AtomicU64,
        pub claims: AtomicU64,
        pub appends: AtomicU64,
        pub send_ns: AtomicU64,
        pub send_max_ns: AtomicU64,
        pub cap_wait_ns: AtomicU64,
    }
    impl ShardSide {
        const fn new() -> Self {
            Self {
                commits: AtomicU64::new(0),
                records: AtomicU64::new(0),
                claims: AtomicU64::new(0),
                appends: AtomicU64::new(0),
                send_ns: AtomicU64::new(0),
                send_max_ns: AtomicU64::new(0),
                cap_wait_ns: AtomicU64::new(0),
            }
        }
    }
    pub static SHARDS: [ShardSide; 64] = [const { ShardSide::new() }; 64];
    #[inline]
    pub fn side(shard: usize) -> &'static ShardSide {
        &SHARDS[shard.min(63)]
    }
    pub fn add(a: &AtomicU64, v: u64) {
        a.fetch_add(v, Relaxed);
    }
    pub fn max(a: &AtomicU64, v: u64) {
        a.fetch_max(v, Relaxed);
    }

    #[derive(Default)]
    pub struct Writer {
        pub groups: u64,
        pub commits: u64,
        pub records: u64,
        pub claims: u64,
        pub appends: u64,
        pub carry_breaks: u64,
        pub cap_breaks: u64,
        pub sync_ok: u64,
        pub sync_err: u64,
        pub sync_ns: u64,
        pub sync_max_ns: u64,
        pub append_ns: u64,
        pub qwait_ns: u64,
        pub qwait_max_ns: u64,
        pub a2d_ns: u64,
        pub a2d_max_ns: u64,
        pub d2a_ns: u64,
        pub d2a_max_ns: u64,
        pub resp: u64,
        pub resp_max: u64,
        pub depth_sum: u64,
        pub depth_max: u64,
        pub idle_ns: u64,
        pub hist: [u64; 8],
        pub recv_commits: u64,
        pub since_dump: u64,
    }
    impl Writer {
        pub fn bucket(n: usize) -> usize {
            match n {
                0 | 1 => 0,
                2 => 1,
                3..=4 => 2,
                5..=8 => 3,
                9..=16 => 4,
                17..=32 => 5,
                33..=128 => 6,
                _ => 7,
            }
        }
        /// Publie l'état : tampon de pile, un seul `write_at` (le fichier est réécrit, borné).
        pub fn dump(&self, shard: usize, f: &std::fs::File) {
            use std::io::Write;
            use std::os::unix::fs::FileExt;
            let s = side(shard);
            let mut buf = [0u8; 1536];
            let mut c = std::io::Cursor::new(&mut buf[..]);
            let l = |a: &AtomicU64| a.load(Relaxed);
            let _ = write!(
                c,
                "WALSTAT shard={shard} groups={} commits={} records={} claims={} appends={} carry_breaks={} cap_breaks={} sync_ok={} sync_err={} sync_ns={} sync_max_ns={} append_ns={} qwait_ns={} qwait_max_ns={} a2d_ns={} a2d_max_ns={} d2a_ns={} d2a_max_ns={} resp={} resp_max={} depth_sum={} depth_max={} idle_ns={} hist={},{},{},{},{},{},{},{} sh_commits={} sh_records={} sh_claims={} sh_appends={} sh_send_ns={} sh_send_max_ns={} sh_cap_wait_ns={}\n",
                self.groups, self.commits, self.records, self.claims, self.appends, self.carry_breaks, self.cap_breaks, self.sync_ok, self.sync_err,
                self.sync_ns, self.sync_max_ns, self.append_ns, self.qwait_ns, self.qwait_max_ns, self.a2d_ns, self.a2d_max_ns, self.d2a_ns,
                self.d2a_max_ns, self.resp, self.resp_max, self.depth_sum, self.depth_max, self.idle_ns, self.hist[0], self.hist[1], self.hist[2],
                self.hist[3], self.hist[4], self.hist[5], self.hist[6], self.hist[7], l(&s.commits), l(&s.records), l(&s.claims), l(&s.appends),
                l(&s.send_ns), l(&s.send_max_ns), l(&s.cap_wait_ns)
            );
            let n = c.position() as usize;
            let _ = f.write_at(&buf[..n], 0);
        }
    }
}

pub(crate) struct WalWriter {
    shard_id: usize,
    tx: Option<std::sync::mpsc::SyncSender<WalMsg>>,
    error: Arc<std::sync::Mutex<Option<String>>>,
    handle: Option<std::thread::JoinHandle<()>>,
    /// Vrai de l'envoi d'un snapshot jusqu'à la fin de son traitement par le writer (succès ou échec).
    /// Un seul snapshot par shard est en vol : sans cela, des snapshots complets s'empilent
    /// dans la file quand le disque est plus lent que la production, et la mémoire n'est pas bornée.
    snapshot_in_flight: Arc<std::sync::atomic::AtomicBool>,
    /// Émetteur remis aux jobs de snapshot ; vidé à l'arrêt pour que la file puisse se déconnecter.
    done_slot: Arc<std::sync::Mutex<Option<std::sync::mpsc::SyncSender<WalMsg>>>>,
    orphans: Arc<Orphans>,
}

/// Capacité du canal du writer et taille maximale d'un groupe : constantes en production ; le harnais de borne (feature de validation) peut les réduire.
#[inline]
fn wal_channel_cap() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::WAL_CHANNEL_CAP_OVERRIDE.load(Ordering::SeqCst);
        if v > 0 {
            return v;
        }
    }
    65_536
}

#[inline]
fn wal_batch_cap() -> usize {
    #[cfg(feature = "snapshot-fault-injection")]
    {
        let v = fault::WAL_BATCH_CAP_OVERRIDE.load(Ordering::SeqCst);
        if v > 0 {
            return v;
        }
    }
    1024
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        self.done_slot.lock().unwrap().take();
    }
}

impl WalWriter {
    fn spawn(shard_id: usize, mut wal: Wal, sync_interval: Duration, mut ledger: Option<solid_engine_core::capacity::Ledger>) -> Self {
        // File bornée : si le disque prend du retard, le shard est ralenti plutôt que la mémoire saturée.
        let (tx, rx) = std::sync::mpsc::sync_channel::<WalMsg>(wal_channel_cap());
        let error = Arc::new(std::sync::Mutex::new(None::<String>));
        let slot = error.clone();
        let slot_out = error.clone();
        let orphans = Arc::new(Orphans::default());
        let orphans_thread = orphans.clone();
        let in_flight = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_flag = in_flight.clone();
        let terminal_pressure = ledger.as_ref().map(|l| (l.pressure().clone(), l.controller().clone()));
        let explicit_sync = ledger.as_ref().is_some_and(|l| l.controller().explicit_sync_enabled());
        let done_slot = Arc::new(std::sync::Mutex::new((snapshot_worker_enabled() || explicit_sync).then(|| tx.clone())));
        if let (true, Some(l)) = (explicit_sync, ledger.as_ref()) {
            // Émetteur non bloquant ; vidé à l'arrêt avec `done_slot` pour que la file puisse se déconnecter.
            let slot = done_slot.clone();
            l.controller().register_sync_sender(
                shard_id as u16,
                Box::new(move |g| slot.lock().unwrap().as_ref().is_some_and(|tx| tx.try_send(WalMsg::DirSync(g)).is_ok())),
            );
        }
        let done_slot_thread = done_slot.clone();
        {
            let l = std::sync::atomic::Ordering::Relaxed;
            // Crée l'entrée de compteurs hors chemin critique et publie le nombre de shards pour les diagnostics.
            WAL_SHARDS_SEEN.fetch_max(shard_id + 1, l);
            LAG_SENT[shard_id].store(wal.last_seq(), l);
            LAG_WRITTEN[shard_id].store(wal.last_seq(), l);
            LAG_SYNCED[shard_id].store(wal.last_seq(), l);
            start_lag_printer(16);
        }
        let handle = std::thread::Builder::new()
            .name(format!("solid-engine-wal-{shard_id}"))
            .spawn(move || {
              let rx = rx;
              let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let fail = |what: &str, e: std::io::Error| {
                    slot.lock().unwrap().get_or_insert(format!("{what}: {e}"));
                    // Échec définitif publié aussitôt : le contrôleur n'attend pas l'activité suivante du shard.
                    if let Some((p, c)) = &terminal_pressure {
                        p.mark_terminal(c);
                    }
                };
                let mut due: Option<Instant> = None;
                let mut carry: Option<WalMsg> = None;
                let worker = snapshot_worker_enabled();
                let mut work_tx: Option<std::sync::mpsc::SyncSender<SnapWork>> = None;
                // Snapshot en cours de publication, et le plus récent en attente (les plus anciens sont abandonnés).
                let mut inflight = false;
                let mut snap_seq_inflight = 0u64;
                let mut pending_snap: Option<(Vec<u8>, u64, Option<PressureTicket>)> = None;
                // C1c : cycle de snapshot sous pression pris en charge par ce writer (identifiant du cycle).
                let mut pressure_ticket: Option<PressureTicket> = None;
                macro_rules! pressure_done {
                    ($ok:expr) => {
                        if let Some(t) = pressure_ticket.take() {
                            t.finish($ok);
                        }
                    };
                }
                // Après la suppression des segments par le snapshot : preuve `sync_dir` explicite, puis fin du cycle.
                // Aucun crédit n'est rendu ailleurs que par `ledger_step` (preuve postérieure à l'unlink).
                macro_rules! pressure_complete {
                    () => {
                        if pressure_ticket.is_some() {
                            if let Some(l) = ledger.as_mut() {
                                l.set_pressure_attribution(false);
                            }
                            if capacity_release_enabled() && ledger.as_ref().is_some_and(|l| l.has_pending()) {
                                match wal.sync_dir_barrier() {
                                    Ok(did_io) => {
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_done(did_io);
                                        }
                                        ledger_step(&mut ledger, &mut wal);
                                    }
                                    Err(_) => {
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_failed();
                                        }
                                    }
                                }
                            }
                            // Publie `snapshot_seq` à jour avant la fin du cycle (décision de S3 sur des valeurs fraîches).
                            ledger_step(&mut ledger, &mut wal);
                            pressure_done!(true);
                        }
                    };
                }
                macro_rules! start_snapshot {
                    ($state:expr, $upto:expr, $ticket:expr) => {{
                        let state: Vec<u8> = $state;
                        let upto: u64 = $upto;
                        // Le ticket du cycle accompagne ce snapshot : le writer est son détenteur jusqu'au transfert au worker.
                        // Invariant : aucun ticket n'est encore détenu ; sinon sa destruction est anormale (terminal, jeton conservé jusqu'à `Drop`).
                        let stale = pressure_ticket.take();
                        debug_assert!(stale.is_none(), "ticket de pression déjà détenu au début d'un snapshot");
                        drop(stale);
                        pressure_ticket = $ticket;
                        let td = diag_on().then(Instant::now);
                        if wal_observer::on() {
                            wal_observer::snapshot_start(shard_id as u16, state.len());
                        }
                        #[cfg(feature = "snapshot-fault-injection")]
                        let begun = if fault::SNAPSHOT_BEGIN_FAIL.swap(false, std::sync::atomic::Ordering::SeqCst) {
                            Err(std::io::Error::other("injected snapshot_begin failure"))
                        } else {
                            wal.snapshot_begin(upto)
                        };
                        #[cfg(not(feature = "snapshot-fault-injection"))]
                        let begun = wal.snapshot_begin(upto);
                        match begun {
                            Ok(None) => {
                                pressure_done!(false);
                                snapshot_release(shard_id, state, Some(&writer_flag))
                            }
                            Ok(Some(job)) => {
                                snap_cnt(2);
                                due = None;
                                let done = done_slot_thread.lock().unwrap().clone();
                                match done {
                                    Some(done) => {
                                        let wtx = work_tx.get_or_insert_with(|| {
                                            let (wtx, wrx) = std::sync::mpsc::sync_channel::<SnapWork>(1);
                                            let _ = std::thread::Builder::new()
                                                .name(format!("solid-engine-snap-{shard_id}"))
                                                .spawn(move || {
                                                    for w in wrx {
                                                        let t = Instant::now();
                                                        // Une panique est convertie en `Err` : le writer reçoit toujours `SnapDone`.
                                                        let mut panicked = false;
                                                        let r = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                                            #[cfg(feature = "snapshot-fault-injection")]
                                                            if fault::WORKER_PANIC_IN_PUBLISH.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                                                panic!("injected snapshot worker panic");
                                                            }
                                                            let r = w.job.publish(&w.state);
                                                            #[cfg(feature = "snapshot-fault-injection")]
                                                            if fault::WORKER_PANIC_AFTER_PUBLISH.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                                                panic!("injected snapshot worker panic after publish");
                                                            }
                                                            r
                                                        })) {
                                                            Ok(r) => r,
                                                            Err(_) => {
                                                                panicked = true;
                                                                Err(std::io::Error::other("snapshot worker panicked"))
                                                            }
                                                        };
                                                        if diag_on() {
                                                            diag_event(shard_id, 3, t);
                                                        }
                                                        let _ = w.done.send(WalMsg::SnapDone(r, w.state, w.ticket));
                                                        // Plus aucun job après une panique : tout envoi ultérieur échoue (chemin L2).
                                                        if panicked {
                                                            break;
                                                        }
                                                    }
                                                });
                                            wtx
                                        });
                                        snap_seq_inflight = job.seq;
                                        let work = SnapWork { job, state, done, ticket: pressure_ticket.take() };
                                        #[cfg(feature = "snapshot-fault-injection")]
                                        let sent = if fault::WORKER_SEND_FAIL.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                            Err(std::sync::mpsc::SendError(work))
                                        } else {
                                            wtx.send(work)
                                        };
                                        #[cfg(not(feature = "snapshot-fault-injection"))]
                                        let sent = wtx.send(work);
                                        match sent {
                                            Ok(()) => {
                                                #[cfg(feature = "snapshot-fault-injection")]
                                                if fault::WRITER_PANIC_AFTER_WORKER_SEND.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                                    let ms = fault::WRITER_PANIC_AFTER_WORKER_SEND_DELAY_MS.load(std::sync::atomic::Ordering::SeqCst);
                                                    if ms > 0 {
                                                        std::thread::sleep(Duration::from_millis(ms));
                                                    }
                                                    panic!("injected writer panic after worker send");
                                                }
                                                inflight = true
                                            }
                                            Err(e) => {
                                                // Le job n'a pas été remis : aucun effet durable, le cycle est finalisé ici.
                                                let SnapWork { state, ticket, .. } = e.0;
                                                fail("WAL snapshot failed", std::io::Error::other("snapshot worker stopped"));
                                                if let Some(t) = ticket {
                                                    t.finish(false);
                                                }
                                                snapshot_release(shard_id, state, Some(&writer_flag));
                                            }
                                        }
                                    }
                                    // Seulement à l'arrêt (`done_slot` vidé) : le job est abandonné sans avoir démarré.
                                    None => {
                                        pressure_done!(false);
                                        snapshot_release(shard_id, state, Some(&writer_flag))
                                    }
                                }
                            }
                            Err(e) => {
                                // `snapshot_begin` n'a créé aucun job : rien n'est actif pour ce cycle.
                                fail("WAL snapshot failed", e);
                                pressure_done!(false);
                                snapshot_release(shard_id, state, Some(&writer_flag));
                            }
                        }
                        if let Some(td) = td {
                            diag_event(shard_id, 2, td);
                        }
                    }};
                }
                let mut tally =
                    crate::stats::Tally::default().with_cpu_role(crate::stats::C::CpuWalNs);
                #[cfg(feature = "wal-perf-stats")]
                let mut wps = wps::Writer::default();
                #[cfg(feature = "wal-perf-stats")]
                let wps_file = std::env::var("SOLID_ENGINE_WAL_STATS_FILE").ok().and_then(|f| {
                    std::fs::OpenOptions::new().create(true).write(true).truncate(true).open(format!("{f}.{shard_id}")).ok()
                });
                #[cfg(feature = "wal-perf-stats")]
                let mut wps_last = Instant::now();
                loop {
                    let carry_none = carry.is_none();
                    let idle_from = (carry_none && diag_on()).then(Instant::now);
                    #[cfg(feature = "wal-perf-stats")]
                    let wps_t0 = Instant::now();
                    #[cfg(feature = "wal-perf-stats")]
                    if carry_none && wps.since_dump > 0 && wps_last.elapsed() > Duration::from_millis(2) {
                        if let Some(f) = &wps_file {
                            wps.dump(shard_id, f);
                        }
                        wps.since_dump = 0;
                        wps_last = Instant::now();
                    }
                    let msg = match carry.take() {
                        Some(m) => Ok(m),
                        None => match due {
                            Some(t) => rx.recv_timeout(t.saturating_duration_since(Instant::now())),
                            None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
                        },
                    };
                    #[cfg(feature = "wal-perf-stats")]
                    if carry_none {
                        wps.idle_ns += wps_t0.elapsed().as_nanos() as u64;
                    }
                    if let Some(t) = idle_from {
                        let ns = t.elapsed().as_nanos() as u64;
                        diag_add(shard_id, 6, ns);
                        if ns > 50_000 {
                            diag_add(shard_id, 7, 1);
                        }
                    }
                    // Seuls Append et Commit passent par before_send : les autres messages ne doivent pas décrémenter.
                    if let (true, Ok(WalMsg::Append(r, _) | WalMsg::Commit(r, _, _))) = (carry_none && wal_trace::on(), &msg) {
                        wal_trace::received(r.len());
                    }
                    if msg.is_ok() {
                        tally.add(crate::stats::C::WalMsgs, 1);
                        tally.tick();
                    }
                    #[cfg(feature = "snapshot-fault-injection")]
                    if matches!(&msg, Ok(WalMsg::Append(..) | WalMsg::Commit(..)))
                        && fault::PANIC_AT_APPEND
                            .compare_exchange(shard_id, usize::MAX, std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst)
                            .is_ok()
                    {
                        panic!("injected writer panic (shard {shard_id})");
                    }
                    match msg {
                        Ok(WalMsg::Append(records, credit)) => {
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                wps.appends += 1;
                            }
                            if slot.lock().unwrap().is_none() {
                                let t0 = wal_trace::on().then(Instant::now);
                                let td = diag_on().then(Instant::now);
                                let rot0 = wal.rotations().append;
                                let r = wal.append(&records);
                                if let Some(td) = td {
                                    diag_add(shard_id, 0, 1);
                                    diag_add(shard_id, 1, records.len() as u64);
                                    diag_max(shard_id, 2, records.len() as u64);
                                    diag_add(shard_id, 8, td.elapsed().as_nanos() as u64);
                                    diag_event(shard_id, 0, td);
                                }
                                if let Some(t0) = t0 {
                                    wal_trace::appended(t0.elapsed());
                                }
                                match r {
                                    Ok(()) => {
                                        if wal_observer::on() {
                                            wal_observer::append_ok(shard_id as u16);
                                        }
                                        // Coût physique de cet append établi : seule frontière de restitution des marges.
                                        ledger_step(&mut ledger, &mut wal);
                                        if let Some(c) = credit {
                                            let rotated = wal.rotations().append > rot0;
                                            let conf = c.confirm(rotated);
                                            if let Some(l) = ledger.as_mut() {
                                                l.on_confirmed(wal.active_segment_first_seq(), conf);
                                            }
                                        }
                                        BYTES_WRITTEN[shard_id].fetch_add(
                                            records.iter().map(|r| r.wire_len()).sum::<u64>(),
                                            std::sync::atomic::Ordering::Relaxed,
                                        );
                                        LAG_WRITTEN[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                        due = due.or(Some(Instant::now() + sync_interval))
                                    }
                                    Err(e) => {
                                        if wal_observer::on() {
                                            wal_observer::append_err(shard_id as u16);
                                        }
                                        fail("WAL write failed", e)
                                    }
                                }
                            } else if wal_observer::on() {
                                wal_observer::skipped(shard_id as u16);
                            }
                        }
                        Ok(WalMsg::Commit(records, pending, credit)) => {
                            #[cfg(feature = "wal-perf-stats")]
                            let wps_g0 = Instant::now();
                            #[cfg(feature = "wal-perf-stats")]
                            let mut wps_rec = records.len() as u64;
                            #[cfg(feature = "wal-perf-stats")]
                            let mut wps_clm = records.iter().filter(|r| matches!(r, solid_engine_core::record::Record::Claim { .. })).count() as u64;
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                wps.recv_commits += 1;
                                let depth = wps::side(shard_id).commits.load(Ordering::Relaxed).saturating_sub(wps.recv_commits - 1);
                                wps.depth_sum += depth;
                                wps.depth_max = wps.depth_max.max(depth);
                                let q = wps_g0.saturating_duration_since(pending.t_new).as_nanos() as u64;
                                wps.qwait_ns += q;
                                wps.qwait_max_ns = wps.qwait_max_ns.max(q);
                            }
                            let mut batch: Vec<Responsible> = vec![pending];
                            // Crédits en attente du fsync : confirmés seulement si append et sync ont réussi.
                            let mut staged: Vec<(solid_engine_core::capacity::Credit, bool, u64)> = Vec::new();
                            // `immediate` : enregistrement venu d'un `Append` absorbé ; son crédit est confirmé dès l'écriture
                            // (contrat Balanced des Append inchangé), non à la preuve durable du groupe.
                            let mut write = |records: Vec<solid_engine_core::record::Record>,
                                             credit: Option<solid_engine_core::capacity::Credit>,
                                             immediate: bool| {
                                if slot.lock().unwrap().is_none() && !records.is_empty() {
                                    let rot0 = wal.rotations().append;
                                    if let Err(e) = wal.append(&records) {
                                        if wal_observer::on() {
                                            wal_observer::append_err(shard_id as u16);
                                        }
                                        fail("WAL write failed", e);
                                    } else {
                                        if wal_observer::on() {
                                            wal_observer::append_ok(shard_id as u16);
                                        }
                                        ledger_step(&mut ledger, &mut wal);
                                        if let Some(c) = credit {
                                            let rotated = wal.rotations().append > rot0;
                                            if immediate {
                                                let conf = c.confirm(rotated);
                                                if let Some(l) = ledger.as_mut() {
                                                    l.on_confirmed(wal.active_segment_first_seq(), conf);
                                                }
                                            } else {
                                                staged.push((c, rotated, wal.active_segment_first_seq()));
                                            }
                                        }
                                        LAG_WRITTEN[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                    }
                                } else if !records.is_empty() && wal_observer::on() {
                                    wal_observer::skipped(shard_id as u16);
                                }
                            };
                            write(records, credit, false);
                            #[cfg(feature = "snapshot-fault-injection")]
                            {
                                let ms = fault::WRITER_COMMIT_DELAY_MS.swap(0, std::sync::atomic::Ordering::SeqCst);
                                if ms > 0 {
                                    std::thread::sleep(Duration::from_millis(ms));
                                }
                            }
                            // Group commit : on absorbe tout ce qui est déjà en file avant le fsync.
                            // Les `Append` successifs sont absorbés dans le groupe (écrits en FIFO, couverts par le même sync, sans
                            // responsabilité) ; tout autre message (snapshot, DirSync, SnapDone) reste une barrière. La borne compte
                            // tous les messages du groupe.
                            let mut absorbed = 0usize;
                            while batch.len() + absorbed < wal_batch_cap() {
                                match rx.try_recv() {
                                    Ok(WalMsg::Commit(r, p, c)) => {
                                        if wal_trace::on() {
                                            wal_trace::received(r.len());
                                        }
                                        #[cfg(feature = "wal-perf-stats")]
                                        {
                                            wps_rec += r.len() as u64;
                                            wps_clm += r.iter().filter(|x| matches!(x, solid_engine_core::record::Record::Claim { .. })).count() as u64;
                                            wps.recv_commits += 1;
                                            let depth = wps::side(shard_id).commits.load(Ordering::Relaxed).saturating_sub(wps.recv_commits - 1);
                                            wps.depth_sum += depth;
                                            wps.depth_max = wps.depth_max.max(depth);
                                            let q = Instant::now().saturating_duration_since(p.t_new).as_nanos() as u64;
                                            wps.qwait_ns += q;
                                            wps.qwait_max_ns = wps.qwait_max_ns.max(q);
                                        }
                                        write(r, c, false);
                                        batch.push(p);
                                    }
                                    // Un `Append` vide avec crédit n'est pas absorbé : sa confirmation reste celle du chemin Append.
                                    Ok(WalMsg::Append(r, c)) if !r.is_empty() || c.is_none() => {
                                        if wal_trace::on() {
                                            wal_trace::received(r.len());
                                        }
                                        if slot.lock().unwrap().is_none() {
                                            BYTES_WRITTEN[shard_id].fetch_add(
                                                r.iter().map(|x| x.wire_len()).sum::<u64>(),
                                                std::sync::atomic::Ordering::Relaxed,
                                            );
                                        }
                                        #[cfg(feature = "wal-perf-stats")]
                                        {
                                            wps.appends += 1;
                                            wps_rec += r.len() as u64;
                                        }
                                        write(r, c, true);
                                        absorbed += 1;
                                    }
                                    Ok(other) => {
                                        // Le message reporté est compté ici ; la boucle ne le recompte pas (carry_none).
                                        if let (true, WalMsg::Append(r, _)) = (wal_trace::on(), &other) {
                                            wal_trace::received(r.len());
                                        }
                                        carry = Some(other);
                                        #[cfg(feature = "wal-perf-stats")]
                                        {
                                            wps.carry_breaks += 1;
                                        }
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            #[cfg(feature = "snapshot-fault-injection")]
                            {
                                fault::COMMIT_SYNCS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                fault::MAX_GROUP_MSGS.fetch_max(batch.len() + absorbed, std::sync::atomic::Ordering::SeqCst);
                            }
                            if slot.lock().unwrap().is_none() {
                                let t0 = wal_trace::on().then(Instant::now);
                                let td = diag_on().then(Instant::now);
                                #[cfg(feature = "wal-perf-stats")]
                                let wps_s0 = Instant::now();
                                #[cfg(feature = "wal-perf-stats")]
                                {
                                    wps.append_ns += wps_s0.saturating_duration_since(wps_g0).as_nanos() as u64;
                                }
                                #[cfg(feature = "wal-perf-stats")]
                                let wps_res = wal.sync();
                                #[cfg(feature = "wal-perf-stats")]
                                {
                                    let ns = wps_s0.elapsed().as_nanos() as u64;
                                    wps.sync_ns += ns;
                                    wps.sync_max_ns = wps.sync_max_ns.max(ns);
                                    if wps_res.is_ok() {
                                        wps.sync_ok += 1;
                                    } else {
                                        wps.sync_err += 1;
                                    }
                                }
                                #[cfg(feature = "wal-perf-stats")]
                                let wps_sync_result = wps_res;
                                #[cfg(not(feature = "wal-perf-stats"))]
                                let wps_sync_result = wal.sync();
                                if let Err(e) = wps_sync_result {
                                    if wal_observer::on() {
                                        wal_observer::sync_err(shard_id as u16);
                                    }
                                    fail("WAL sync failed", e);
                                } else {
                                    if wal_observer::on() {
                                        wal_observer::synced(shard_id as u16);
                                    }
                                    LAG_SYNCED[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                }
                                if let Some(td) = td {
                                    let ns = td.elapsed().as_nanos() as u64;
                                    diag_add(shard_id, 3, 1);
                                    diag_add(shard_id, 4, ns);
                                    diag_max(shard_id, 5, ns);
                                    diag_event(shard_id, 1, td);
                                }
                                if let Some(t0) = t0 {
                                    wal_trace::synced(t0.elapsed(), batch.len());
                                }
                            }
                            let failure = slot
                                .lock()
                                .unwrap()
                                .clone()
                                .map(|e| io_failure("WAL failure", e));
                            // Sans échec : coût confirmé. Sinon les crédits sont abandonnés, donc gelés (aucune restitution).
                            if failure.is_none() {
                                for (c, rotated, active) in staged.drain(..) {
                                    let conf = c.confirm(rotated);
                                    if let Some(l) = ledger.as_mut() {
                                        l.on_confirmed(active, conf);
                                    }
                                }
                            }
                            drop(staged);
                            // Preuve durable acquise (sync réussi, aucune erreur) avant toute libération.
                            if failure.is_none() {
                                batch.iter_mut().for_each(Responsible::mark_durable);
                                // Ce sync a rendu durable tout ce qui est écrit : l'échéance périodique n'a plus d'objet.
                                due = None;
                                #[cfg(feature = "snapshot-fault-injection")]
                                if fault::WRITER_PANIC_AFTER_SYNC_OK.swap(false, Ordering::SeqCst) {
                                    panic!("injected writer panic after durable sync, before release");
                                }
                            }
                            #[cfg(feature = "wal-perf-stats")]
                            let wps_d = Instant::now();
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                let n = batch.len();
                                for p in &batch {
                                    let a = wps_d.saturating_duration_since(p.t_new).as_nanos() as u64;
                                    wps.a2d_ns += a;
                                    wps.a2d_max_ns = wps.a2d_max_ns.max(a);
                                    let r = p.items.len() as u64;
                                    wps.resp += r;
                                    wps.resp_max = wps.resp_max.max(r);
                                }
                                wps.groups += 1;
                                wps.commits += n as u64;
                                wps.records += wps_rec;
                                wps.claims += wps_clm;
                                wps.hist[wps::Writer::bucket(n)] += 1;
                                if n >= wal_batch_cap() {
                                    wps.cap_breaks += 1;
                                }
                            }
                            #[cfg(feature = "wal-perf-stats")]
                            let wps_n = batch.len() as u64;
                            finalize_batch(batch, failure.as_ref());
                            #[cfg(feature = "wal-perf-stats")]
                            {
                                let d = wps_d.elapsed().as_nanos() as u64;
                                wps.d2a_ns += d * wps_n;
                                wps.d2a_max_ns = wps.d2a_max_ns.max(d);
                                wps.since_dump += 1;
                                if wps.since_dump >= 8 {
                                    if let Some(f) = &wps_file {
                                        wps.dump(shard_id, f);
                                    }
                                    wps.since_dump = 0;
                                    wps_last = Instant::now();
                                }
                            }
                        }
                        Ok(WalMsg::Snapshot(state, ticket)) if worker => {
                            snap_cnt(0);
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::FAIL_ON_SNAPSHOT_MSG.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                fail("WAL snapshot failed", std::io::Error::other("injected failure before snapshot"));
                            }
                            // Frontière de l'état reçu : voir « INVARIANT DE CAPTURE » à l'encodage (writer = ordre du canal).
                            let upto = wal.last_seq();
                            if slot.lock().unwrap().is_some() {
                                // Writer déjà en échec : rien n'est démarré ; le ticket de CE message est annulé, quel que soit
                                // le job en vol (qui possède son propre ticket).
                                if let Some(t) = ticket {
                                    t.cancel();
                                }
                                snapshot_release(shard_id, state, Some(&writer_flag));
                            } else if inflight {
                                if let Some((old, _, old_ticket)) = pending_snap.replace((state, upto, ticket)) {
                                    snap_cnt(1);
                                    if let Some(t) = old_ticket {
                                        t.cancel();
                                    }
                                    snapshot_release(shard_id, old, None);
                                }
                            } else {
                                start_snapshot!(state, upto, ticket);
                            }
                        }
                        Ok(WalMsg::SnapDone(result, state, ticket)) => {
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::WRITER_PANIC_ON_SNAPDONE.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                panic!("injected writer panic on SnapDone");
                            }
                            inflight = false;
                            // Le job est terminé : le ticket revient au writer, seul détenteur pour la suite du cycle.
                            pressure_ticket = ticket;
                            let td = diag_on().then(Instant::now);
                            if result.is_ok() && wal_observer::on() {
                                wal_observer::snapshot_published(shard_id as u16);
                            }
                            match result {
                                Ok(()) if slot.lock().unwrap().is_none() => {
                                    // Une preuve obtenue par ce `publish` (ou une rotation) peut couvrir les unlinks précédents.
                                    ledger_step(&mut ledger, &mut wal);
                                    if pressure_ticket.is_some() {
                                        if let Some(l) = ledger.as_mut() {
                                            l.set_pressure_attribution(true);
                                        }
                                    }
                                    match wal.snapshot_finish(snap_seq_inflight) {
                                    Ok(()) => {
                                        ledger_step(&mut ledger, &mut wal);
                                        pressure_complete!();
                                        if wal_observer::on() {
                                            wal_observer::snapshot_finished(shard_id as u16, None);
                                        }
                                        snap_cnt(3);
                                        LAG_SNAP[shard_id].store(snap_seq_inflight, std::sync::atomic::Ordering::Relaxed)
                                    }
                                    Err(e) => {
                                        snap_cnt(4);
                                        if let Some(l) = ledger.as_mut() {
                                            l.set_pressure_attribution(false);
                                        }
                                        pressure_done!(false);
                                        fail("WAL snapshot failed", e)
                                    }
                                    }
                                }
                                Ok(()) => pressure_done!(false),
                                Err(e) => {
                                    snap_cnt(4);
                                    pressure_done!(false);
                                    fail("WAL snapshot failed", e)
                                }
                            }
                            if let Some(td) = td {
                                diag_event(shard_id, 2, td);
                            }
                            snapshot_release(shard_id, state, Some(&writer_flag));
                            if let Some((next, next_upto, next_ticket)) = pending_snap.take() {
                                if slot.lock().unwrap().is_none() {
                                    start_snapshot!(next, next_upto, next_ticket);
                                } else {
                                    if let Some(t) = next_ticket {
                                        t.cancel();
                                    }
                                    snapshot_release(shard_id, next, Some(&writer_flag));
                                }
                            }
                        }
                        Ok(WalMsg::DirSync(g)) => {
                            // Abandon sans I/O si le writer est en échec : la garde retombe à Idle, aucun crédit rendu.
                            if slot.lock().unwrap().is_some() {
                                drop(g);
                            } else if !capacity_release_enabled() || !ledger.as_ref().is_some_and(|l| l.has_pending()) {
                                if let Some(l) = ledger.as_ref() {
                                    l.note_explicit_skipped();
                                }
                                g.finish(false);
                            } else {
                                match wal.sync_dir_barrier() {
                                    Ok(did_io) => {
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_done(did_io);
                                        }
                                        ledger_step(&mut ledger, &mut wal);
                                        g.finish(false);
                                    }
                                    Err(_) => {
                                        // Aucune preuve, aucune restitution ; abstention (pas de fail-stop) et back-off.
                                        if let Some(l) = ledger.as_ref() {
                                            l.note_explicit_failed();
                                        }
                                        g.finish(true);
                                    }
                                }
                            }
                        }
                        Ok(WalMsg::Snapshot(state, ticket)) => {
                            snap_cnt(0);
                            pressure_ticket = ticket;
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::WRITER_PANIC_ON_SNAPSHOT_MSG.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                panic!("injected writer panic holding the pressure ticket");
                            }
                            #[cfg(feature = "snapshot-fault-injection")]
                            if fault::FAIL_ON_SNAPSHOT_MSG.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                fail("WAL snapshot failed", std::io::Error::other("injected failure before snapshot"));
                            }
                            if slot.lock().unwrap().is_some() {
                                // Writer déjà en échec : aucun snapshot démarré, le cycle est finalisé ici.
                                pressure_done!(false);
                            }
                            if slot.lock().unwrap().is_none() {
                                snap_cnt(2);
                                let t0 = wal_trace::on().then(Instant::now);
                                let td = diag_on().then(Instant::now);
                                // `Wal::snapshot` n'effectue plus de copie complète de l'état.
                                let copy = 0usize;
                                {
                                    use std::sync::atomic::Ordering::Relaxed;
                                    let c = SNAP_COPY_LIVE.fetch_add(copy, Relaxed) + copy;
                                    SNAP_TOTAL_LIVE_MAX.fetch_max(c + SNAP_LIVE_CAP.load(Relaxed), Relaxed);
                                }
                                if wal_observer::on() {
                                    wal_observer::snapshot_start(shard_id as u16, state.len());
                                }
                                let inline_before = wal_observer::on().then(|| wal_observer::dir_files(shard_id as u16));
                                if pressure_ticket.is_some() {
                                    if let Some(l) = ledger.as_mut() {
                                        l.set_pressure_attribution(true);
                                    }
                                }
                                let snap_result = wal.snapshot(&state);
                                if let (Ok(()), Some(b)) = (&snap_result, inline_before) {
                                    wal_observer::snapshot_finished(shard_id as u16, Some(b));
                                }
                                SNAP_COPY_LIVE.fetch_sub(copy, std::sync::atomic::Ordering::Relaxed);
                                match snap_result {
                                    Ok(()) => {
                                        ledger_step(&mut ledger, &mut wal);
                                        pressure_complete!();
                                        snap_cnt(3);
                                        due = None;
                                        LAG_SNAP[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                                    }
                                    Err(e) => {
                                        snap_cnt(4);
                                        if let Some(l) = ledger.as_mut() {
                                            l.set_pressure_attribution(false);
                                        }
                                        pressure_done!(false);
                                        fail("WAL snapshot failed", e)
                                    }
                                }
                                if let Some(td) = td {
                                    diag_event(shard_id, 2, td);
                                }
                                if let Some(t0) = t0 {
                                    wal_trace::snapshot_io(t0.elapsed());
                                }
                            }
                            // Libéré sur tous les chemins ; une erreur d'écriture reste publiée par `fail`.
                            SNAP_LIVE_CAP.fetch_sub(state.capacity(), std::sync::atomic::Ordering::Relaxed);
                            drop(state);
                            SNAPSHOTS_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                            SNAP_DONE_BY_SHARD[shard_id].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            snapshot_gate_release();
                            writer_flag.store(false, std::sync::atomic::Ordering::Release);
                        }
                        Err(RecvTimeoutError::Timeout) => {
                            due = None;
                            let t0 = wal_trace::on().then(Instant::now);
                            let td = diag_on().then(Instant::now);
                            if let Err(e) = wal.sync() {
                                if wal_observer::on() {
                                    wal_observer::sync_err(shard_id as u16);
                                }
                                fail("WAL sync failed", e);
                            } else {
                                if wal_observer::on() {
                                    wal_observer::synced(shard_id as u16);
                                }
                                LAG_SYNCED[shard_id].store(wal.last_seq(), std::sync::atomic::Ordering::Relaxed);
                            }
                            if let Some(td) = td {
                                let ns = td.elapsed().as_nanos() as u64;
                                diag_add(shard_id, 3, 1);
                                diag_add(shard_id, 4, ns);
                                diag_max(shard_id, 5, ns);
                                diag_add(shard_id, 9, 1);
                                diag_event(shard_id, 1, td);
                            }
                            if let Some(t0) = t0 {
                                wal_trace::synced(t0.elapsed(), 0);
                            }
                        }
                        Err(RecvTimeoutError::Disconnected) => {
                            if let Some((p, _, t)) = pending_snap.take() {
                                if let Some(t) = t {
                                    t.cancel();
                                }
                                snapshot_release(shard_id, p, Some(&writer_flag));
                            }
                            if let Err(e) = wal.sync() {
                                fail("WAL sync failed", e);
                            }
                            return;
                        }
                    }
                }
              }));
              // Finaliseur (hors unwind, hors verrou) : toute responsabilité encore détenue est transférée ici.
              let died = run.is_err();
              if died {
                  slot_out.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get_or_insert("WAL writer: thread died (panic)".to_string());
                  if let Some((p, c)) = &terminal_pressure {
                      let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| p.mark_terminal(c)));
                  }
              }
              let mut owed: Vec<(Pending, bool)> = Vec::new();
              while let Ok(m) = rx.try_recv() {
                  if let WalMsg::Commit(_, r, _) = m {
                      owed.push(r.finish());
                  }
              }
              // Fermeture de la file : un envoi concurrent aboutit soit ici (message détruit -> Orphans), soit en `SendError`.
              // Un transfert plus tardif (shard) reste dans `Orphans` jusqu'à `WalWriter::finish`.
              drop(rx);
              owed.append(&mut orphans_thread.take_all());
              let unknown = io_failure("WAL writer", "died or stopped; outcome unknown (shard effect may exist, durability not proven)");
              for (items, durable) in owed {
                  for p in items {
                      WRITER_ORPHANS_FINALIZED.fetch_add(1, Ordering::Relaxed);
                      call_isolated(p, if durable { None } else { Some(&unknown) });
                  }
              }
              #[cfg(feature = "snapshot-fault-injection")]
              fault::WRITER_FINALIZED.fetch_add(1, Ordering::SeqCst);
            })
            .expect("spawn WAL writer");
        Self {
            tx: Some(tx),
            orphans,
            error,
            handle: Some(handle),
            snapshot_in_flight: in_flight,
            shard_id,
            done_slot,
        }
    }

    /// EXPERIMENTAL (camp29) : borne le nombre de records envoyés mais pas encore écrits par shard
    /// (SOLID_ENGINE_WAL_MAX_PENDING_RECORDS, 0 = illimité). Le writer ne dépend jamais du shard : pas d'interblocage.
    /// Le seuil peut être dépassé d'une fournée au plus.
    /// Attend que le retard du writer repasse sous les plafonds (records et/ou octets). Plafond souple :
    /// la fournée qui suit est envoyée dès que le retard est sous le plafond, donc le retard peut dépasser
    /// le plafond d'au plus une fournée. Une fournée plus grosse que le plafond passe quand le retard est nul.
    fn wait_for_capacity(&self) {
        static MAX: std::sync::OnceLock<(u64, u64)> = std::sync::OnceLock::new();
        let (max_rec, max_bytes) = *MAX.get_or_init(|| {
            let get = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u64>().ok());
            (
                get("SOLID_ENGINE_WAL_MAX_PENDING_RECORDS").unwrap_or(0),
                get("SOLID_MAX_PENDING_WAL_BYTES")
                    .or_else(|| get("SOLID_ENGINE_WAL_MAX_PENDING_BYTES"))
                    .unwrap_or(DEFAULT_MAX_PENDING_WAL_BYTES),
            )
        });
        if max_rec == 0 && max_bytes == 0 {
            return;
        }
        let l = std::sync::atomic::Ordering::Relaxed;
        let over = || {
            (max_rec > 0 && LAG_SENT[self.shard_id].load(l).saturating_sub(LAG_WRITTEN[self.shard_id].load(l)) > max_rec)
                || (max_bytes > 0
                    && BYTES_SENT[self.shard_id].load(l).saturating_sub(BYTES_WRITTEN[self.shard_id].load(l)) > max_bytes)
        };
        if !over() {
            return;
        }
        let t0 = Instant::now();
        while over() {
            // Un writer en échec n'écrit plus : on laisse passer pour que l'erreur soit publiée.
            if self.take_error().is_some() || self.handle.as_ref().is_none_or(|h| h.is_finished()) {
                break;
            }
            std::thread::sleep(Duration::from_micros(20));
        }
        BP_WAIT_US.fetch_add(t0.elapsed().as_micros() as u64, l);
    }

    fn take_error(&self) -> Option<String> {
        self.error.lock().unwrap().clone()
    }

    /// Arrêt propre : ferme la file, le thread synchronise puis se termine.
    fn finish(mut self) {
        self.tx = None;
        self.done_slot.lock().unwrap().take();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        // Le writer est joint et le shard n'émet plus : plus aucun producteur. Vidage final hors unwind, hors verrou.
        let late = self.orphans.take_all();
        if !late.is_empty() {
            let unknown = io_failure("WAL writer", "died or stopped; outcome unknown (shard effect may exist, durability not proven)");
            for (items, durable) in late {
                for p in items {
                    WRITER_LATE_ORPHANS.fetch_add(1, Ordering::Relaxed);
                    call_isolated(p, if durable { None } else { Some(&unknown) });
                }
            }
        }
    }
}

pub(crate) struct Durable {
    /// WAL exploité directement par le shard (mode `strict`).
    wal: Option<Wal>,
    /// WAL exploité par un thread dédié (mode `balanced`).
    writer: Option<WalWriter>,
    mode: Durability,
    since_snapshot: u64,
    single_flight: bool,
}

/// Échec de démarrage après création des threads de shard : arrêt demandé puis jointure, pour que l'autorité du stockage
/// (portée par chaque thread) ne soit libérée qu'une fois plus aucun thread susceptible d'écrire n'est actif.
/// Qualification uniquement (feature `spawn-fault-injection`, absente des builds ordinaires) : fait échouer la création du thread du
/// shard `id` pendant le démarrage. `usize::MAX` = aucune injection.
#[cfg(feature = "spawn-fault-injection")]
static SPAWN_FAIL_AT: AtomicUsize = AtomicUsize::new(usize::MAX);
#[cfg(feature = "spawn-fault-injection")]
#[doc(hidden)]
pub fn set_spawn_fail_at(id: Option<usize>) {
    SPAWN_FAIL_AT.store(id.unwrap_or(usize::MAX), Ordering::SeqCst);
}
#[cfg(feature = "spawn-fault-injection")]
fn spawn_fault_hit(id: usize) -> bool {
    SPAWN_FAIL_AT.load(Ordering::SeqCst) == id
}

fn abort_start(senders: &[ShardTx], notifier: &Notifier, threads: Vec<std::thread::JoinHandle<()>>) {
    for s in senders {
        let _ = s.try_send(Cmd::Shutdown);
    }
    notifier.notify();
    for t in threads {
        let _ = t.join();
    }
}

fn open_shard(
    id: usize,
    cfg: &Arc<Config>,
    capacity: Option<Arc<CapacityController>>,
    validator: Option<solid_engine_storage::ExactValidator>,
    authority: Option<&solid_engine_core::incarnation::DirAuthority>,
) -> std::result::Result<(Shard, Option<Durable>), String> {
    let storage = &cfg.storage;
    if storage.durability == Durability::Memory {
        // AD-5 (Memory) : identité de démarrage tirée une seule fois par shard ; échec = shard fermé.
        let (grant, base) = solid_engine_core::incarnation::IncarnationGrant::memory(id as u16)
            .map_err(|e| format!("shard {id}: tirage de l'identité de démarrage impossible : {e}"))?;
        let mut shard = Shard::new(id as u16, cfg.clone());
        shard.establish_incarnation(grant).map_err(|e| format!("shard {id}: incarnation non établie ({e:?})"))?;
        shard.seed_reservation_counter(base);
        return Ok((shard, None));
    }
    let dir = Path::new(storage.data_dir.as_deref().unwrap()).join(format!("shard-{id}"));
    let started = Instant::now();
    let Some(auth) = authority else {
        return Err(format!("shard {id}: autorité d'exclusivité du stockage absente (établissement durable refusé)"));
    };
    let recovered = match validator {
        Some(v) => solid_engine_storage::recover_shard_durable_exact(auth, &dir, id as u16, cfg.clone(), v),
        None => solid_engine_storage::recover_shard_durable(auth, &dir, id as u16, cfg.clone()),
    };
    let (mut shard, mut wal) = recovered.map_err(|e| format!("shard {id}: {e}"))?;
    let mut ledger = None;
    if let Some(c) = capacity {
        // Octets déjà présents après recovery, comptés avant toute admission ; jamais tronqués. Le registre part des
        // mêmes mesures : chaque segment initial est crédité de sa longueur (déjà dans `used`).
        let facts = wal.segment_facts().map_err(|e| format!("shard {id}: {e}"))?;
        let present: u64 = facts.iter().map(|f| f.len).sum();
        c.add_initial(present);
        let mut l = solid_engine_core::capacity::Ledger::new(c.clone(), id as u16, wal.gen());
        for f in &facts {
            l.on_open_segment(f.first_seq, f.ident, f.len);
        }
        wal.enable_segment_events();
        ledger = Some(l);
        // Un donneur inactif après redémarrage doit annoncer son `reclaimable` : le writer ne publie sinon qu'à un lot.
        ledger_step(&mut ledger, &mut wal);
        shard.set_capacity(Some(c));
    }
    wal_observer::init_from_env();
    if wal_observer::on() {
        wal_observer::rebase(id as u16, &dir);
    }
    eprintln!(
        "shard {id} recovered in {:?} (last sequence {}, replayed {})",
        started.elapsed(),
        wal.last_seq(),
        wal.records_since_snapshot()
    );
    let since_snapshot = wal.records_since_snapshot();
    let mode = storage.durability;
    let (wal, writer) = if mode != Durability::Memory {
        (
            None,
            Some(WalWriter::spawn(
                id,
                wal,
                Duration::from_millis(storage.sync_interval_ms),
                ledger,
            )),
        )
    } else {
        (Some(wal), None)
    };
    Ok((
        shard,
        Some(Durable {
            wal,
            writer,
            mode,
            since_snapshot,
            single_flight: std::env::var("SOLID_ENGINE_SNAPSHOT_SINGLE_FLIGHT")
                .map_or(storage.snapshot_single_flight, |v| v == "1"),
        }),
    ))
}

/// C1b-A : la restitution est expérimentale et désactivée par défaut (`SOLID_ENGINE_WAL_CAPACITY_RELEASE=1`, en plus de
/// `SOLID_ENGINE_WAL_CAPACITY_BYTES`). Sans elle, le registre se tient à jour mais ne restitue jamais rien.
fn capacity_release_enabled() -> bool {
    std::env::var("SOLID_ENGINE_WAL_CAPACITY_RELEASE").is_ok_and(|v| v == "1")
}

/// Thread writer uniquement : applique au registre les événements de segment du WAL, puis restitue les crédits des
/// segments dont l'unlink est couvert par une preuve de `sync_dir` postérieure. Jamais appelé après un échec.
fn ledger_step(ledger: &mut Option<solid_engine_core::capacity::Ledger>, wal: &mut Wal) {
    use solid_engine_storage::SegEvent;
    let Some(l) = ledger.as_mut() else { return };
    let mut changed = false;
    for ev in wal.drain_segment_events() {
        changed = true;
        match ev {
            SegEvent::Created { first_seq, ident } => l.on_created(first_seq, ident),
            SegEvent::Unlinked { first_seq, stamp, ident, len } => l.on_unlinked(first_seq, stamp, ident, len),
        }
    }
    if l.has_pending() && capacity_release_enabled() {
        let tokens = l.release_due(&wal.sync_proof());
        l.apply(tokens);
        changed = true;
    }
    if l.controller().pressure_enabled() {
        l.publish_pressure(wal.last_seq(), wal.durable_snapshot_seq(), wal.reclaim_bound(), wal.reclaim_bound_two_steps(), changed);
    }
}

pub(crate) fn close_durable(d: Durable) {
    if let Some(mut wal) = d.wal {
        let _ = wal.sync();
    }
    if let Some(w) = d.writer {
        w.finish();
    }
}

/// Récupération d'un shard possédé par un réacteur mort par panique, appelée par la frontière du réacteur APRÈS l'unwind, hors Drop
/// et hors verrou. `pending` : callbacks détenus par le shard (effet incertain, jamais présumé non exécuté). `drain_recovery` : `Reply`
/// détruites par l'unwind (lot de `apply`, éléments partiellement consommés). Puis arrêt du writer (`finish`) : aucune reprise
/// métier, aucune sync ajoutée au WAL.
#[cfg(target_os = "linux")]
pub(crate) fn recover_failed_reactor_shard(pending: Pending, durable: Option<Durable>) -> Option<WalWriter> {
    let unknown = io_failure("shard", "reactor panicked; outcome unknown (shard effect may exist, durability not proven)");
    for p in pending {
        call_isolated(p, Some(&unknown));
    }
    drain_recovery(&unknown);
    durable.and_then(|d| d.writer)
}

/// Seconde étape : arrêt et jonction du writer, APRÈS `abandon_mailbox` (la jonction peut durer le temps d'un snapshot worker ;
/// elle ne doit retarder ni le refus des commandes en file ni le retrait du donneur mort). Vide `Orphans`.
#[cfg(target_os = "linux")]
pub(crate) fn finish_failed_reactor_writer(writer: Option<WalWriter>) {
    if let Some(w) = writer {
        w.finish();
    }
    SHARD_PANICS.fetch_add(1, Ordering::SeqCst);
    SHARD_RECOVERED.fetch_add(1, Ordering::SeqCst);
}

/// Arme / désarme le bac de récupération du thread appelant (réacteur). Désarmer vide d'abord le bac.
#[cfg(target_os = "linux")]
pub(crate) fn arm_thread_recovery() {
    arm_recovery();
}

#[cfg(target_os = "linux")]
pub(crate) fn disarm_thread_recovery(why: &str) {
    disarm_recovery(&io_failure("shard", why));
}

fn io_failure(what: &str, e: impl std::fmt::Display) -> EngineError {
    EngineError::new(ErrorCode::Internal, format!("{what}: {e}"))
}

/// Période de réveil du shard pendant l'attente d'un record neuf d'un plan R_2.
const PRESSURE_WAIT_POLL: Duration = Duration::from_millis(20);

/// Écrit les enregistrements de la fournée, synchronise selon le mode, puis libère les réponses.
/// Une erreur d'I/O place le shard en échec : plus aucun succès n'est confirmé.
pub(crate) fn flush(
    shard: &mut Shard,
    durable: &mut Option<Durable>,
    failed: &mut Option<EngineError>,
    pending: &mut Pending,
    cfg: &Config,
) {
    let t_log = shard_phase::on().then(Instant::now);
    let records = shard.take_log();
    let credit = shard.take_credit();
    let obs_bytes = if wal_observer::on() && durable.as_ref().is_some_and(|d| d.writer.is_some()) {
        records.iter().map(|r| r.wire_len()).sum::<u64>()
    } else {
        0
    };
    if let Some(d) = durable.as_mut() {
        if failed.is_none() {
            let count = records.len() as u64;
            // AD-4 : une réservation (Claim, ClaimBatch, ClaimDispatch) n'est exploitable qu'après la synchronisation
            // qui couvre son enregistrement. Le lot d'un shard dont les records contiennent un Claim est donc commité
            // (group commit du writer) ; les autres lots Balanced gardent l'Append sans attente.
            let claim_durable = d.mode == Durability::Balanced
                && records.iter().any(|r| matches!(r, solid_engine_core::record::Record::Claim { .. }));
            if let Some(w) = &d.writer {
                if let Some(e) = w.take_error() {
                    if obs_bytes > 0 {
                        wal_observer::dropped(shard.id(), obs_bytes, None);
                    }
                    *failed = Some(io_failure("WAL failure", e));
                } else if d.mode == Durability::Strict || claim_durable {
                    if count > 0 {
                        #[cfg(feature = "wal-perf-stats")]
                        let wps_c0 = Instant::now();
                        if claim_durable {
                            w.wait_for_capacity();
                        }
                        #[cfg(feature = "wal-perf-stats")]
                        {
                            let s = wps::side(w.shard_id);
                            wps::add(&s.cap_wait_ns, wps_c0.elapsed().as_nanos() as u64);
                            wps::add(&s.records, count);
                            wps::add(
                                &s.claims,
                                records.iter().filter(|r| matches!(r, solid_engine_core::record::Record::Claim { .. })).count() as u64,
                            );
                            wps::add(&s.commits, 1);
                        }
                        #[cfg(feature = "wal-perf-stats")]
                        let wps_s0 = Instant::now();
                        // Les réponses partent avec les enregistrements : le writer les libère après le fsync.
                        let t0 = wal_trace::on().then(Instant::now);
                        if t0.is_some() {
                            wal_trace::before_send();
                        }
                        LAG_SENT[w.shard_id].fetch_add(count, std::sync::atomic::Ordering::Relaxed);
                        let sid = (obs_bytes > 0).then(|| wal_observer::seal(shard.id(), obs_bytes));
                        #[cfg(feature = "snapshot-fault-injection")]
                        if fault::KILL_WRITER_BEFORE_SEND.swap(false, Ordering::SeqCst) {
                            let before = fault::WRITER_FINALIZED.load(Ordering::SeqCst);
                            fault::PANIC_AT_APPEND.store(w.shard_id, Ordering::SeqCst);
                            let _ = w.tx.as_ref().map(|tx| tx.send(WalMsg::Append(Vec::new(), None)));
                            let t = Instant::now();
                            while fault::WRITER_FINALIZED.load(Ordering::SeqCst) == before && t.elapsed() < Duration::from_secs(10) {
                                std::thread::sleep(Duration::from_millis(1));
                            }
                        }
                        // `SendError` rend le message : la responsabilité du lot revient au shard (jamais vue par le writer).
                        // E : la garde est créée dans l'expression d'envoi, sans code intermédiaire ; avant, les callbacks restent dans `pending`.
                        // `tx` n'est `None` que dans `WalWriter::finish(self)` (précondition D4 : inatteignable ici) ; sinon `pending` est conservé.
                        let orphans = w.orphans.clone();
                        let sent = match w.tx.as_ref().map(|tx| tx.send(WalMsg::Commit(records, Responsible::new(std::mem::take(pending), orphans), credit))) {
                            Some(Ok(())) => true,
                            Some(Err(std::sync::mpsc::SendError(WalMsg::Commit(_, r, _)))) => {
                                pending.extend(r.finish().0);
                                #[cfg(feature = "snapshot-fault-injection")]
                                fault::SEND_ERROR_RECOVERED.fetch_add(1, Ordering::SeqCst);
                                false
                            }
                            _ => false,
                        };
                        if !sent && obs_bytes > 0 {
                            wal_observer::dropped(shard.id(), obs_bytes, sid);
                        }
                        #[cfg(feature = "wal-perf-stats")]
                        {
                            let s = wps::side(w.shard_id);
                            let ns = wps_s0.elapsed().as_nanos() as u64;
                            wps::add(&s.send_ns, ns);
                            wps::max(&s.send_max_ns, ns);
                        }
                        if let Some(t0) = t0 {
                            wal_trace::sent(t0.elapsed());
                        }
                        if !sent {
                            *failed = Some(io_failure("WAL writer", "stopped before receipt; not durable, outcome unknown"));
                        }
                        #[cfg(feature = "snapshot-fault-injection")]
                        if fault::SHARD_PANIC_AFTER_FLUSH.swap(false, Ordering::SeqCst) {
                            panic!("AN-C-WD-01: shard panic after send");
                        }
                    }
                } else if count > 0 {
                    let t0 = wal_trace::on().then(Instant::now);
                    if t0.is_some() {
                        wal_trace::before_send();
                    }
                    w.wait_for_capacity();
                    let l = std::sync::atomic::Ordering::Relaxed;
                    let bytes: u64 = records.iter().map(|r| r.wire_len()).sum();
                    let sent_b = BYTES_SENT[w.shard_id].fetch_add(bytes, l) + bytes;
                    BYTES_PEND_MAX.fetch_max(sent_b.saturating_sub(BYTES_WRITTEN[w.shard_id].load(l)), l);
                    BYTES_BATCH_MAX.fetch_max(bytes, l);
                    LAG_SENT[w.shard_id].fetch_add(count, l);
                    let sid = (obs_bytes > 0).then(|| wal_observer::seal(shard.id(), obs_bytes));
                    let sent =
                        w.tx.as_ref()
                            .is_some_and(|tx| tx.send(WalMsg::Append(records, credit)).is_ok());
                    if !sent && obs_bytes > 0 {
                        wal_observer::dropped(shard.id(), obs_bytes, sid);
                    }
                    if let Some(t0) = t0 {
                        wal_trace::sent(t0.elapsed());
                    }
                    if !sent {
                        *failed = Some(io_failure("WAL writer", "stopped"));
                    }
                }
            } else if let Some(wal) = d.wal.as_mut() {
                if count > 0 {
                    let rot0 = wal.rotations().append;
                    let mut r = wal.append(&records);
                    let rotated = wal.rotations().append > rot0;
                    if (d.mode == Durability::Strict || claim_durable) && r.is_ok() {
                        r = wal.sync();
                    }
                    match r {
                        Ok(()) => {
                            if let Some(c) = credit {
                                c.confirm(rotated);
                            }
                        }
                        Err(e) => *failed = Some(io_failure("WAL write failed", e)),
                    }
                }
            }
            d.since_snapshot += count;
        } else if obs_bytes > 0 {
            wal_observer::dropped(shard.id(), obs_bytes, None);
        }
        let every = std::env::var("SOLID_ENGINE_SNAPSHOT_EVERY")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(cfg.storage.snapshot_every_records);
        // `since_snapshot` continue de croître tant qu'un snapshot est en vol : un seul nouveau snapshot
        // suit sa fin, puis le compteur repart de zéro.
        let busy = d.single_flight
            && d.writer.as_ref().is_some_and(|w| w.snapshot_in_flight.load(std::sync::atomic::Ordering::Acquire));
        // C1c : un refus de capacité a demandé un snapshot ; exécuté ici même sans nouveau record, et seulement si aucun
        // snapshot n'est en vol (le cycle suit alors exactement celui-ci).
        let pressure_due = failed.is_none()
            && shard.pressure().is_some_and(|(c, p)| p.wanted_valid(c) || p.s3_ready())
            && d.writer.as_ref().is_some_and(|w| !w.snapshot_in_flight.load(std::sync::atomic::Ordering::Acquire));
        let due_now = (failed.is_none() && every > 0 && d.since_snapshot >= every && !busy) || pressure_due;
        SNAP_BACKLOG_NOW[shard.id() as usize].store(d.since_snapshot, std::sync::atomic::Ordering::Relaxed);
        if due_now {
            SNAP_BACKLOG_MAX.fetch_max(d.since_snapshot, std::sync::atomic::Ordering::Relaxed);
        }
        let gated = due_now && d.writer.is_some() && snapshot_gate_limit() > 0;
        let admitted = !gated || snapshot_gate_acquire();
        if gated && !admitted {
            SNAP_GATE_DEFERRED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            SNAP_DEFERRED_BY_SHARD[shard.id() as usize].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let pressure_cycle = if pressure_due && admitted {
            shard.pressure().and_then(|(c, p)| if p.wanted() { p.begin(c) } else { p.begin_s3(c) })
        } else {
            None
        };
        // Le ticket naît avec le cycle : une panique du shard avant l'envoi le détruit (aucun effet disque démarré).
        let mut ticket = pressure_cycle.and_then(|id| shard.pressure().map(|(c, p)| PressureTicket::new(p, c, id)));
        #[cfg(feature = "snapshot-fault-injection")]
        if ticket.is_some() && fault::SHARD_PANIC_AFTER_BEGIN.swap(false, std::sync::atomic::Ordering::SeqCst) {
            panic!("injected shard panic after begin");
        }
        // `begin` perdu (abandon concurrent de `Wanted`) : aucun snapshot sans ticket.
        let lost_claim = pressure_due && admitted && pressure_cycle.is_none();
        if lost_claim && gated {
            snapshot_gate_release();
        }
        if due_now && admitted && !lost_claim {
            let t_snap = Instant::now();
            let enc = SNAP_ENCODING.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            SNAP_ENCODING_MAX.fetch_max(enc, std::sync::atomic::Ordering::Relaxed);
            // INVARIANT DE CAPTURE : `take_log` a vidé toutes les mutations dans `records`, déjà envoyés au writer
            // (même canal, même thread) avant cet encodage. Le message `Snapshot` suit donc exactement ces records :
            // à sa réception, `wal.last_seq()` est la frontière de l'état encodé. Ne jamais encoder hors de ce thread,
            // ni envoyer le snapshot par un autre canal, ni encoder avec des records encore non émis.
            let state = shard.encode_snapshot();
            SNAP_ENCODING.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            {
                use std::sync::atomic::Ordering::Relaxed;
                SNAP_LEN_MAX.fetch_max(state.len(), Relaxed);
                SNAP_CAP_MAX.fetch_max(state.capacity(), Relaxed);
                SNAP_COUNT.fetch_add(1, Relaxed);
                if wal_trace::on() {
                    SNAP_LEN_SUM.fetch_add(state.len(), Relaxed);
                }
                let live = SNAP_LIVE_CAP.fetch_add(state.capacity(), Relaxed) + state.capacity();
                SNAP_LIVE_CAP_MAX.fetch_max(live, Relaxed);
            }
            wal_trace::snapshot_encode(t_snap.elapsed());
            let result = if let Some(w) = &d.writer {
                // Le shard n'attend pas l'I/O : une erreur du writer remonte par `take_error`.
                // Diagnostic : encode puis abandonne, pour isoler le coût de l'I/O du snapshot.
                let sent = if std::env::var_os("SOLID_ENGINE_SNAPSHOT_SKIP_IO").is_some() {
                    SNAP_LIVE_CAP.fetch_sub(state.capacity(), std::sync::atomic::Ordering::Relaxed);
                    drop(state);
                    if let Some(t) = ticket.take() {
                        t.cancel();
                    }
                    if gated {
                        snapshot_gate_release();
                    }
                    Some(Ok(()))
                } else {
                    w.snapshot_in_flight.store(true, std::sync::atomic::Ordering::Release);
                    let n = SNAPSHOTS_IN_FLIGHT.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    SNAPSHOTS_IN_FLIGHT_MAX.fetch_max(n, std::sync::atomic::Ordering::SeqCst);
                    let sent = w.tx.as_ref().map(|tx| tx.send(WalMsg::Snapshot(state, ticket.take())));
                    if !matches!(sent, Some(Ok(()))) {
                        SNAPSHOTS_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        if gated {
                            snapshot_gate_release();
                        }
                        w.snapshot_in_flight.store(false, std::sync::atomic::Ordering::Release);
                    }
                    sent
                };
                match sent {
                    Some(Ok(())) => Ok(()),
                    _ => Err(std::io::Error::other("WAL writer stopped")),
                }
            } else {
                // Inatteignable avec un cycle de pression : `pressure_due` exige `d.writer.is_some()`.
                debug_assert!(ticket.is_none(), "ticket de pression sans writer");
                d.wal.as_mut().unwrap().snapshot(&state)
            };
            wal_trace::snapshot(t_snap.elapsed());
            match result {
                Ok(()) => d.since_snapshot = 0,
                Err(e) => {
                    // Ticket encore détenu (writer sans canal) : sa destruction publie `terminal` avant la libération.
                    drop(ticket.take());
                    if let (Some(id), Some((c, p))) = (pressure_cycle, shard.pressure()) {
                        p.finish(c, id, false);
                    }
                    *failed = Some(io_failure("snapshot failed", e));
                }
            }
        }
        if failed.is_none() {
            if let Some(e) = d.writer.as_ref().and_then(WalWriter::take_error) {
                *failed = Some(io_failure("WAL failure", e));
            }
        }
    }
    // failed(S) => terminal(S) : toute transition vers l'échec fail-stop du shard est publiée ici, en un seul point
    // (`failed` n'est jamais remis à `None`). Un cycle `Wanted` est abandonné ; un `InFlight` n'est jamais touché.
    if failed.is_some() {
        if let Some(c) = shard.capacity_ctl() {
            c.mark_shard_terminal(shard.id());
        }
    }
    let t_reply = shard_phase::on().then(Instant::now);
    if let Some(t) = t_log {
        shard_phase::add(shard_phase::LOG, t_reply.unwrap() - t);
    }
    for p in pending.drain(..) {
        p(failed.as_ref());
    }
    if let Some(t) = t_reply {
        shard_phase::add(shard_phase::REPLY, t.elapsed());
    }
}

/// Réservation groupée sous budget d'octets, identique pour Legacy et Exact (le chemin Legacy passe par `ChannelRef::legacy`).
/// Point de décision commun : entrée dans la porte, réservation, sortie, dans le même tour du shard (D441).
fn gated_in_turn<T>(gate: &Option<Arc<CancelGate>>, f: impl FnOnce() -> Result<T>) -> Result<T> {
    match gate {
        Some(g) if !g.enter() => Err(claim_cancelled()),
        Some(g) => {
            let _out = EnterGuard(g);
            f()
        }
        None => f(),
    }
}

fn claim_many_in(shard: &mut Shard, channel: solid_engine_core::channel_ref::ChannelRef, lease_ms: u32, max: usize, budget: usize, now: u64) -> Result<Vec<ClaimedJob>> {
            let mut jobs = Vec::with_capacity(max.min(64));
            let mut error = None;
            let mut left = budget;
            while jobs.len() < max {
                let step = shard.claim_ref_budgeted(channel, lease_ms, now, left, |c, payload| ClaimedJob {
                    job_id: c.job_id,
                    reservation_id: c.reservation_id,
                    fencing_token: c.fencing_token,
                    lease_deadline: c.lease_deadline,
                    attempts: c.attempts,
                    payload: payload.to_vec(),
                });
                match step {
                    Ok(ClaimStep::Claimed(job)) => {
                        // Le contrôle a déjà établi cost <= left ; la soustraction vérifiée reste défensive.
                        let cost = claimed_job_cost(job.payload.len()).unwrap_or(usize::MAX);
                        left = left.saturating_sub(cost);
                        jobs.push(job)
                    }
                    Ok(ClaimStep::Empty) => break,
                    Ok(ClaimStep::OverBudget) => {
                        if jobs.is_empty() && budget >= shard.claim_response_max_bytes() - CLAIM_BODY_HEADER_BYTES {
                            note_claim_refusal();
                        }
                        error = Some(claim_too_large());
                        break;
                    }
                    Err(e) => {
                        error = Some(e);
                        break;
                    }
                }
            }
            // Les jobs déjà réservés sont rendus même si la suite échoue.
    match error {
        Some(e) if jobs.is_empty() => Err(e),
        _ => Ok(jobs),
    }
}

/// Applique une commande au shard ; renvoie vrai pour `Shutdown`.
fn apply_cmd(
    shard: &mut Shard,
    pending: &mut Pending,
    failed: &Option<EngineError>,
    cmd: Cmd,
    now: u64,
) -> bool {
    if let Some(e) = failed {
        return refuse_cmd(cmd, e);
    }
    match cmd {
        Cmd::Push(r, auto, tx) => defer(pending, tx, shard.push_marked(r, auto, now)),
        Cmd::PushMany(rs, tx) => {
            let results = rs.into_iter().map(|(r, auto)| shard.push_marked(r, auto, now)).collect();
            defer(pending, tx, Ok(results))
        }
        Cmd::Claim {
            channel_id,
            lease_ms,
            gate,
            reply,
        } => {
            // Point de décision : l'entrée dans la porte et la réservation partagent le tour du shard propriétaire.
            let result = gated_in_turn(&gate, || shard.claim(channel_id, lease_ms, now));
            defer(pending, reply, result)
        }
        Cmd::ClaimMany {
            channel_id,
            lease_ms,
            max,
            budget,
            gate,
            reply,
        } => {
            let channel = solid_engine_core::channel_ref::ChannelRef::legacy(channel_id);
            let result = gated_in_turn(&gate, || claim_many_in(shard, channel, lease_ms, max, budget, now));
            defer(pending, reply, result)
        }
        Cmd::ClaimManyRef { channel, lease_ms, max, budget, gate, reply } => {
            let result = gated_in_turn(&gate, || claim_many_in(shard, channel, lease_ms, max, budget, now));
            defer(pending, reply, result)
        }
        Cmd::PushManyRef(channel, rs, tx) => {
            let results = rs.into_iter().map(|(r, auto)| shard.push_ref_marked(channel, r, auto, now)).collect();
            defer(pending, tx, Ok(results))
        }
        Cmd::PushRef(channel, r, auto, tx) => defer(pending, tx, shard.push_ref_marked(channel, r, auto, now)),
        Cmd::ClaimDispatch {
            channel_id,
            lease_ms,
            max,
            budget,
            sent,
            gate,
            reply,
        } => {
            let result = gated_in_turn(&gate, || {
            let t_start = Instant::now();
            let mut spent = 0usize;
            let mut bodies = Vec::new();
            let mut body = solid_engine_protocol::DispatchBody::new();
            let mut got = 0;
            let mut error = None;
            let cap = shard.claim_response_max_bytes();
            while got < max {
                let room = budget.saturating_sub(spent);
                let left = cap.saturating_sub(body.len()).min(room.saturating_sub(body.len()));
                match shard.claim_budgeted(channel_id, lease_ms, now, left, |m, p| body.push(m, p)) {
                    Ok(ClaimStep::Claimed(())) => got += 1,
                    Ok(ClaimStep::Empty) => break,
                    // Budget de ronde épuisé (P4-c) : arrêt sans erreur, rien n'est réservé au-delà.
                    Ok(ClaimStep::OverBudget) if room < cap => {
                        if !body.is_empty() {
                            bodies.push(std::mem::take(&mut body));
                        }
                        break;
                    }
                    // Le job suivant ne tient pas dans la trame courante : on la clôt et on réessaie sur une trame vide.
                    Ok(ClaimStep::OverBudget) if !body.is_empty() => {
                        spent += body.len();
                        bodies.push(std::mem::take(&mut body));
                        continue;
                    }
                    Ok(ClaimStep::OverBudget) => {
                        note_claim_refusal();
                        error = Some(claim_too_large());
                        break;
                    }
                    Err(e) => {
                        error = Some(e);
                        break;
                    }
                }
                if body.len() >= crate::net::DISPATCH_MAX_BYTES {
                    spent += body.len();
                    bodies.push(std::mem::take(&mut body));
                }
            }
            if !body.is_empty() {
                bodies.push(body);
            }
            if claim_trace::on() {
                claim_trace::record(sent, t_start, Instant::now(), got);
            }
            match error {
                Some(e) if bodies.is_empty() => Err(e),
                _ => Ok(bodies),
            }
            });
            defer(pending, reply, result)
        }
        Cmd::AckMany(rs, tx) => {
            let results = rs.into_iter().map(|r| shard.ack(r, now).err()).collect();
            defer(pending, tx, Ok(results))
        }
        Cmd::Ack(r, tx) => defer(pending, tx, shard.ack(r, now)),
        Cmd::Nack(r, k, tx) => defer(pending, tx, shard.nack(r, k, now)),
        Cmd::Extend(r, ms, tx) => defer(pending, tx, shard.extend_lease(r, ms, now)),
        Cmd::Cancel(id, tx) => defer(pending, tx, shard.cancel(id, now)),
        Cmd::Get(id, tx) => reply_read(tx, failed, || shard.get(id, now)),
        Cmd::Observe(id, tx) => reply_read(tx, failed, || shard.observe(id, now)),
        Cmd::ObserveRef(ch, id, tx) => reply_read(tx, failed, || shard.observe_ref(ch, id, now)),
        Cmd::CancelIfRef(obs, tx) => defer(pending, tx, shard.cancel_if_ref(&obs, now)),
        Cmd::StatsRef(ch, tx) => reply_read(tx, failed, || Ok(shard.stats_ref(Some(ch), now))),
        Cmd::CancelIf(obs, tx) => defer(pending, tx, shard.cancel_if(&obs, now)),
        Cmd::Stats(ch, tx) => reply_read(tx, failed, || Ok(shard.stats(ch, now))),
        Cmd::PressureWake(epoch) => {
            if let Some((c, p)) = shard.pressure() {
                c.on_wake_applied(p, epoch);
            }
        }
        // Jetons de l'intégration SPSC : sans effet sur le shard. `Barrier` est traité par la boucle du shard avant `apply_cmd`.
        Cmd::LaneWake | Cmd::Barrier { .. } => {}
        #[cfg(feature = "snapshot-fault-injection")]
        Cmd::TestStall(gate) => gate.hold(),
        Cmd::Shutdown => return true,
    }
    false
}

/// Shard en échec : chaque commande reçoit immédiatement l'erreur, sans toucher à l'état. Rend `true` pour `Shutdown`.
fn refuse_cmd(cmd: Cmd, e: &EngineError) -> bool {
    // Refus avant toute mutation (shard en échec collant, file refusée) : preuve de non-exécution, quelle que soit
    // l'erreur d'origine du shard (qui, elle, qualifie la commande ayant déclenché l'échec).
    fn no<T>(tx: Reply<T>, e: &EngineError) {
        let _ = tx.send(Err(e.clone().into_not_executed()));
    }
    match cmd {
        Cmd::Push(_, _, tx) => no(tx, e),
        Cmd::PushMany(_, tx) => no(tx, e),
        Cmd::Claim { reply, .. } => no(reply, e),
        Cmd::ClaimMany { reply, .. } => no(reply, e),
        Cmd::ClaimManyRef { reply, .. } => no(reply, e),
        Cmd::PushRef(_, _, _, tx) => no(tx, e),
        Cmd::PushManyRef(_, _, tx) => no(tx, e),
        Cmd::ClaimDispatch { reply, .. } => no(reply, e),
        Cmd::AckMany(_, tx) => no(tx, e),
        Cmd::Ack(_, tx) => no(tx, e),
        Cmd::Nack(_, _, tx) => no(tx, e),
        Cmd::Extend(_, _, tx) => no(tx, e),
        Cmd::Cancel(_, tx) => no(tx, e),
        Cmd::Get(_, tx) => no(tx, e),
        Cmd::Observe(_, tx) => no(tx, e),
        Cmd::ObserveRef(_, _, tx) => no(tx, e),
        Cmd::CancelIfRef(_, tx) => no(tx, e),
        Cmd::StatsRef(_, tx) => no(tx, e),
        Cmd::CancelIf(_, tx) => no(tx, e),
        Cmd::Stats(_, tx) => no(tx, e),
        Cmd::PressureWake(_) | Cmd::LaneWake | Cmd::Barrier { .. } => {}
        #[cfg(feature = "snapshot-fault-injection")]
        Cmd::TestStall(gate) => gate.release(),
        Cmd::Shutdown => return true,
    }
    false
}

/// Épingle le thread du shard sur un cœur si SOLID_PIN_THREADS=1 (désactivé par défaut : les conteneurs
/// restreignent souvent l'affinité). Un refus du système n'est qu'un avertissement.
fn pin_shard_thread(id: usize) {
    static CORES: std::sync::OnceLock<Option<Vec<core_affinity::CoreId>>> = std::sync::OnceLock::new();
    let cores = CORES.get_or_init(|| {
        if std::env::var("SOLID_PIN_THREADS").as_deref() != Ok("1") {
            return None;
        }
        let ids = core_affinity::get_core_ids().filter(|v| !v.is_empty());
        if ids.is_none() {
            eprintln!("warning: SOLID_PIN_THREADS=1 mais aucun cœur disponible : pas d'épinglage");
        }
        ids
    });
    let Some(cores) = cores else { return };
    let core = cores[id % cores.len()];
    if core_affinity::set_for_current(core) {
        eprintln!("pin shard {id} -> core {}", core.id);
    } else {
        eprintln!("warning: affinité refusée pour shard {id} -> core {}", core.id);
    }
}

/// Shards ayant paniqué (confinés) : oracle de fermeture des admissions.
pub static SHARD_PANICS: AtomicU64 = AtomicU64::new(0);
pub static SHARD_RECOVERED: AtomicU64 = AtomicU64::new(0);

fn shard_thread(
    id: usize,
    cfg: Arc<Config>,
    rx: Receiver<Cmd>,
    mut lanes: Option<spsc::LaneSet>,
    notifier: Arc<Notifier>,
    ready: std::sync::mpsc::Sender<std::result::Result<(), String>>,
    capacity: Option<Arc<CapacityController>>,
    validator: Option<solid_engine_storage::ExactValidator>,
    busy: Arc<AtomicU64>,
    authority: Option<Arc<solid_engine_core::incarnation::DirAuthority>>,
) {
    pin_shard_thread(id);
    // `authority` reste détenue jusqu'à la fin du thread : le verrou du stockage survit aux shards.
    let (mut shard, mut durable) = match open_shard(id, &cfg, capacity, validator, authority.as_deref()) {
        Ok(v) => {
            let _ = ready.send(Ok(()));
            v
        }
        Err(e) => {
            let _ = ready.send(Err(e));
            return;
        }
    };
    shard.set_logging(durable.is_some());
    arm_recovery();
    let mut rx = Some(rx);
    // `shard` et `durable` (donc le writer et `Orphans`) appartiennent à ce cadre, hors de la frontière de panique : ils survivent
    // à un unwind de `shard_loop`. Le catch ne prouve pas la cohérence de l'état métier : le shard défaillant ne reprend jamais.
    let mut pending = Pending::new();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| shard_loop(id, &cfg, rx.as_ref().expect("rx"), &mut lanes, &notifier, &mut shard, &mut durable, &mut pending, &busy)));
    // Propriétaire sorti (arrêt ou panique) : l'estampille ne doit pas survivre, sinon un shard mort passerait pour « occupé »
    // et masquerait l'erreur terminale `shard_gone` aux balayages.
    busy.store(0, Ordering::Relaxed);
    let panicked = outcome.is_err();
    // Lanes SPSC : scellées puis refusées par valeur (non-exécution prouvée) avant le vidage de la mailbox, arrêt normal ou panique.
    if let Some(l) = lanes.as_mut() {
        let e = if panicked { shard_unavailable() } else { shutting_down().into_not_executed() };
        l.close_and_refuse(&e);
    }
    if let Err(payload) = outcome {
        // Commandes déjà en file : refusées, chacune isolée. Puis fermeture des admissions (plus de consommateur : `shard_gone`).
        // Résiduel : une commande enfilée entre ce vidage et `drop(rx)` est détruite sans réponse (mailbox mpsc sans scellé).
        let refused = shard_unavailable();
        while let Ok(cmd) = rx.as_ref().expect("rx").try_recv() {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| refuse_cmd(cmd, &refused)));
            if let Err(p) = r {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(p)));
            }
        }
        #[cfg(feature = "snapshot-fault-injection")]
        fault::drain_hook(id, 0);
        drop(rx.take());
        // Callbacks détenus par le shard (`pending`) : effet métier incertain, jamais présumé non exécuté.
        let unknown = io_failure("shard", "panicked; outcome unknown (shard effect may exist, durability not proven)");
        for p in std::mem::take(&mut pending) {
            call_isolated(p, Some(&unknown));
        }
        // Transferts de `Reply` (lot en cours détruit par l'unwind, tampon détruit par `drop(rx)`) : Unknown, hors unwind.
        drain_recovery(&unknown);
        SHARD_PANICS.fetch_add(1, Ordering::SeqCst);
        eprintln!("shard {id}: panic, shard confiné (aucune reprise métier), responsabilités du writer récupérées");
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
    }
    // Hors unwind, hors verrou, hors Drop : le writer est arrêté et joint, puis `Orphans` est vidé (`WalWriter::finish`).
    if let Some(d) = durable.take() {
        if panicked {
            if let Some(w) = d.writer {
                w.finish();
            }
        } else {
            close_durable(d);
        }
    }
    if panicked {
        SHARD_RECOVERED.fetch_add(1, Ordering::SeqCst);
    }
    #[cfg(feature = "snapshot-fault-injection")]
    if !panicked {
        fault::drain_hook(id, 1);
    }
    // Arrêt normal : le tampon du canal est détruit par `drop(rx)` ; les `Reply` ainsi détruites sont récupérées (Unknown).
    drop(rx.take());
    disarm_recovery(&io_failure("shard", "stopped; outcome unknown (command accepted before shard end, effect not proven)"));
}

fn shard_loop(id: usize, cfg: &Config, rx: &Receiver<Cmd>, lanes: &mut Option<spsc::LaneSet>, notifier: &Notifier, shard: &mut Shard, durable: &mut Option<Durable>, pending: &mut Pending, busy: &AtomicU64) {
    let mut gate = SpinGate::default();
    let mut failed: Option<EngineError> = None;
    let mem_stats = std::env::var("SOLID_ENGINE_MEM_STATS").is_ok();
    let mut last_stats = Instant::now();
    let mut tally = crate::stats::Tally::default().with_cpu_role(crate::stats::C::CpuShardNs);

    loop {
        #[cfg(feature = "spsc-test-hooks")]
        spsc_hooks::consumer_gate(id);
        let now = now_ms();
        busy.store(mono_ms(), Ordering::Relaxed);
        // Après un fail-stop, plus aucune transition métier (expirations incluses) : elle ne pourrait pas être journalisée.
        if failed.is_none() {
            shard.tick(now);
        }
        if shard.take_shrink_finished() {
            crate::stats::trim_memory();
        }
        if mem_stats && last_stats.elapsed() >= crate::stats::mem_stats_interval() {
            last_stats = Instant::now();
            let [jobs, cap, ret, leases, sched, ready] = shard.sizes();
            eprintln!("mem_stats shard={id} jobs={jobs} cap={cap} retention={ret} leases={leases} scheduled={sched} ready={ready}");
            eprintln!("mem_report shard={id} {:?}", shard.mem_report());
            if id == 0 {
                eprintln!("mem_process {}", crate::stats::process_memory());
            }
        }
        flush(shard, durable, &mut failed, pending, cfg);
        if wal_observer::on() && durable.is_some() {
            wal_observer::leases(shard.id(), shard.sizes()[3]);
        }
        if shard.take_ready_flag() {
            notifier.notify();
        }

        busy.store(0, Ordering::Relaxed);
        // Les échéances ne sont plus traitées en échec : s'y réveiller tournerait à vide.
        let wait = shard
            .next_deadline()
            .filter(|_| failed.is_none())
            .map(|t| Duration::from_millis(t.saturating_sub(now)));
        // R_2 : en attente d'un record neuf, réveil borné pour observer la séquence publiée par le writer (aucun thread ajouté).
        let wait = if failed.is_none() && shard.pressure().is_some_and(|(_, p)| p.waiting()) {
            Some(wait.map_or(PRESSURE_WAIT_POLL, |w| w.min(PRESSURE_WAIT_POLL)))
        } else {
            wait
        };
        let wait = if mem_stats {
            Some(wait.map_or(Duration::from_secs(5), |w| w.min(Duration::from_secs(5))))
        } else {
            wait
        };
        // Courte attente active avant de dormir : évite un réveil (appel système) par commande.
        let t_wait = shard_phase::on().then(Instant::now);
        let budget = gate.budget(shard_spin_us());
        let spin_until = Instant::now() + Duration::from_micros(budget);
        let mut spun = None;
        while Instant::now() < spin_until {
            if lanes.as_ref().is_some_and(|l| l.has_work()) {
                break;
            }
            match rx.try_recv() {
                Ok(c) => {
                    spun = Some(c);
                    break;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return,
                Err(_) => std::hint::spin_loop(),
            }
        }
        if budget > 0 {
            gate.record(spun.is_some());
        }
        let first = match (spun, wait) {
            (Some(c), _) => Some(c),
            (None, wait) => {
                // SPSC : annonce du sommeil puis revérification des lanes ; travail trouvé = pas de blocage.
                let lane_work = lanes.as_ref().is_some_and(|l| {
                    l.gate.prepare_sleep();
                    let w = l.has_work();
                    if w {
                        l.gate.cancel_sleep();
                    }
                    w
                });
                tally.add(crate::stats::C::ShardBlockWaits, 1);
                tally.flush();
                let got = if lane_work {
                    None
                } else {
                    match wait {
                        Some(w) => match rx.recv_timeout(w) {
                            Ok(c) => Some(c),
                            Err(RecvTimeoutError::Timeout) => None,
                            Err(RecvTimeoutError::Disconnected) => return,
                        },
                        None => match rx.recv() {
                            Ok(c) => Some(c),
                            Err(_) => return,
                        },
                    }
                };
                if got.is_some() {
                    tally.add(crate::stats::C::ShardWakeups, 1);
                }
                got
            }
        };

        // Après toute lecture de la mailbox, `pending` est rendu par le consommateur seul ; l'instantané des lanes est pris
        // AVANT la suite de la lecture de la mailbox (MPSC -> SPSC), puis la mailbox est lue au moins une fois.
        let first = if let Some(l) = lanes.as_mut() {
            l.gate.after_mailbox_read_of(matches!(first, Some(Cmd::LaneWake)));
            #[cfg(not(feature = "mut_spsc_late_snapshot"))]
            l.snapshot();
            #[cfg(all(feature = "spsc-test-hooks", not(feature = "mut_spsc_late_snapshot")))]
            spsc_hooks::point();
            first.or_else(|| rx.try_recv().ok())
        } else {
            first
        };
        let lane_turn = lanes.as_ref().is_some_and(|l| l.has_work());

        if first.is_some() || lane_turn {
            busy.store(mono_ms(), Ordering::Relaxed);
        }
        let t_apply = shard_phase::on().then(Instant::now);
        if let (Some(w), Some(a)) = (t_wait, t_apply) {
            shard_phase::add(shard_phase::WAIT, a - w);
        }
        let mut stop = false;
        let mut next = first;
        let mut handled = 0;
        let mut exhausted = next.is_none();
        while let Some(cmd) = next {
            let s = match (cmd, lanes.as_mut()) {
                (Cmd::Barrier { lane, epoch, frontier }, Some(l)) => l.barrier(lane, epoch, frontier, |c| {
                    #[cfg(feature = "spsc-test-hooks")]
                    spsc_hooks::applied(spsc_hooks::SRC_LANE, &c);
                    apply_cmd(shard, pending, &failed, c, now_ms())
                }),
                (cmd, _) => {
                    #[cfg(feature = "spsc-test-hooks")]
                    spsc_hooks::applied(spsc_hooks::SRC_MAILBOX, &cmd);
                    apply_cmd(shard, pending, &failed, cmd, now_ms())
                }
            };
            if s {
                stop = true;
                break;
            }
            handled += 1;
            next = if handled < MAX_BATCH {
                match rx.try_recv() {
                    Ok(c) => Some(c),
                    Err(_) => {
                        exhausted = true;
                        None
                    }
                }
            } else {
                None
            };
        }
        if let Some(l) = lanes.as_mut() {
            l.gate.after_mailbox_read_of(false);
            // MUTANT (contrôle négatif) : instantané pris APRÈS la lecture de la mailbox (ordre MPSC -> SPSC rompu).
            #[cfg(all(feature = "spsc-test-hooks", feature = "mut_spsc_late_snapshot"))]
            spsc_hooks::point();
            #[cfg(feature = "mut_spsc_late_snapshot")]
            l.snapshot();
            l.note_mailbox(handled);
            if !stop && l.release_due(exhausted) && l.apply_buffered(|c| {
                #[cfg(feature = "spsc-test-hooks")]
                spsc_hooks::applied(spsc_hooks::SRC_LANE, &c);
                apply_cmd(shard, pending, &failed, c, now_ms())
            }) {
                stop = true;
            }
        }
        if handled > 0 {
            tally.add(crate::stats::C::ShardCommands, handled as u64);
            tally.add(crate::stats::C::ShardBatches, 1);
            tally.tick();
        }
        let t_flush = shard_phase::on().then(Instant::now);
        if let (Some(a), Some(f)) = (t_apply, t_flush) {
            shard_phase::add(shard_phase::APPLY, f - a);
            shard_phase::count(handled as u64);
        }
        flush(shard, durable, &mut failed, pending, cfg);
        if wal_observer::on() && durable.is_some() {
            wal_observer::leases(shard.id(), shard.sizes()[3]);
        }
        if let Some(f) = t_flush {
            shard_phase::add(shard_phase::FLUSH, f.elapsed());
        }
        if stop {
            return;
        }
        if shard.take_ready_flag() {
            notifier.notify();
        }
    }
}

#[cfg(test)]
mod wal_depth_tests {
    use super::wal_trace::{before_send, received, report, DEPTH};
    use std::sync::atomic::Ordering;

    // Les compteurs sont globaux : un seul test les manipule.
    #[test]
    fn depth_returns_to_zero_once_the_queue_is_drained() {
        assert_eq!(DEPTH.load(Ordering::Relaxed), 0);
        // 5 envois (Append/Commit), dont 3 absorbés par le group commit, 1 reporté, 1 reçu normalement.
        for _ in 0..5 {
            before_send();
        }
        for _ in 0..5 {
            received(1);
        }
        assert_eq!(DEPTH.load(Ordering::Relaxed), 0);
        assert!(report().contains("wal_depth_unpaired=0"));
        // Un décrément sans envoi est signalé et ne fait pas passer le compteur sous zéro.
        received(1);
        assert_eq!(DEPTH.load(Ordering::Relaxed), 0);
        assert!(report().contains("wal_depth_unpaired=1"));
    }
}

#[cfg(test)]
mod spin_tests {
    use super::*;

    #[test]
    fn spin_value_is_validated_and_capped() {
        assert_eq!(parse_spin_us("X", None, 0), 0);
        assert_eq!(parse_spin_us("X", Some("30"), 0), 30);
        assert_eq!(parse_spin_us("X", Some("5000"), 0), MAX_SPIN_US);
        assert_eq!(parse_spin_us("X", Some("abc"), 0), 0);
        assert_eq!(parse_spin_us("X", Some("-1"), 0), 0);
    }

    #[test]
    fn spin_gate_backs_off_after_misses_and_rearms_on_hit() {
        let mut g = SpinGate::default();
        assert_eq!(g.budget(30), 30);
        g.record(false);
        assert_eq!((g.budget(30), g.budget(30)), (0, 30));
        g.record(false);
        assert_eq!([g.budget(30), g.budget(30), g.budget(30)], [0, 0, 0]);
        g.record(true);
        assert_eq!(g.budget(30), 30);
    }
}

#[cfg(test)]
mod mailbox_close_tests {
    use super::*;
    use std::sync::mpsc::channel;

    /// Primitive isolée : `open` est à usage unique ; une mailbox fermée (avant ou après ouverture) ne se rouvre jamais.
    #[test]
    fn unopened_mailbox_refuses_opens_once_and_never_reopens_after_close() {
        let refused = |m: &Mailbox| match m.push(Cmd::Get(1, Reply::new(|_| {}))) {
            Err(TrySendError::Disconnected(c)) => {
                refuse_cmd(c, &shutting_down());
                true
            }
            _ => false,
        };
        let m = Mailbox::new_unopened(4);
        assert!(refused(&m));
        m.open();
        assert!(m.push(Cmd::Get(2, Reply::new(|_| {}))).is_ok());
        m.seal();
        m.open();
        assert!(refused(&m), "rouverte après fermeture");
        let drained = m.close_and_drain();
        assert_eq!(drained.len(), 1);
        for c in drained {
            if let Cmd::Get(_, r) = c {
                let _ = r.send(Err(shutting_down()));
            }
        }
        // Fermée avant toute ouverture (moteur jamais démarré) : définitive aussi.
        let n = Mailbox::new_unopened(4);
        n.seal();
        n.open();
        assert!(refused(&n));
    }

    fn get(id: u128) -> Cmd {
        Cmd::Get(id, Reply::new(|_| {}))
    }

    fn ids(cmds: Vec<Cmd>) -> Vec<u128> {
        cmds.into_iter()
            .map(|c| match c {
                Cmd::Get(id, _) => id,
                _ => unreachable!(),
            })
            .collect()
    }

    fn is_disconnected(r: std::result::Result<(), TrySendError<Cmd>>) -> bool {
        matches!(r, Err(TrySendError::Disconnected(_)))
    }

    #[test]
    fn seal_keeps_commands_and_drain_returns_them_exactly_once() {
        let mb = Mailbox::new(16);
        for i in 1..=3 {
            mb.push(get(i)).ok().unwrap();
        }
        mb.seal();
        mb.seal();
        assert!(is_disconnected(mb.push(get(9))));
        assert_eq!(ids(mb.close_and_drain()), vec![1, 2, 3]);
        assert!(mb.close_and_drain().is_empty());
        assert!(is_disconnected(mb.push(get(9))));
    }

    #[test]
    fn closed_wins_over_full() {
        let mb = Mailbox::new(1);
        mb.push(get(1)).ok().unwrap();
        assert!(matches!(mb.push(get(2)), Err(TrySendError::Full(_))));
        mb.seal();
        assert!(is_disconnected(mb.push(get(3))));
        assert_eq!(ids(mb.close_and_drain()), vec![1]);
    }

    #[test]
    fn refused_command_is_handed_back_to_the_caller() {
        let mb = Mailbox::new(4);
        mb.seal();
        match mb.push(get(7)) {
            Err(TrySendError::Disconnected(Cmd::Get(7, _))) => {}
            _ => panic!("la commande refusée doit être rendue"),
        }
    }

    /// Chaque `push` accepté est retrouvé exactement une fois (appliqué ou drainé) ; aucun n'est accepté après la fermeture.
    #[test]
    fn concurrent_push_and_close_lose_and_duplicate_nothing() {
        for round in 0..1000u32 {
            let mb = Arc::new(Mailbox::new(1 << 16));
            let go = Arc::new(std::sync::Barrier::new(5));
            let pushers: Vec<_> = (0..4u128)
                .map(|t| {
                    let (mb, go) = (mb.clone(), go.clone());
                    std::thread::spawn(move || {
                        go.wait();
                        let mut accepted = Vec::new();
                        for k in 0..2000u128 {
                            let id = t * 1_000_000 + k;
                            match mb.push(get(id)) {
                                Ok(()) => accepted.push(id),
                                Err(TrySendError::Disconnected(_)) => break,
                                Err(TrySendError::Full(_)) => {}
                            }
                        }
                        accepted
                    })
                })
                .collect();
            go.wait();
            for _ in 0..(round % 50) {
                std::hint::spin_loop();
            }
            let mut got = ids(mb.close_and_drain());
            let mut accepted: Vec<u128> = pushers.into_iter().flat_map(|h| h.join().unwrap()).collect();
            got.sort_unstable();
            accepted.sort_unstable();
            assert_eq!(accepted, got, "tour {round}");
            assert!(mb.close_and_drain().is_empty());
        }
    }

    #[test]
    fn poisoned_mutex_refuses_pushes_but_can_still_be_closed() {
        let mb = Arc::new(Mailbox::new(4));
        mb.push(get(1)).ok().unwrap();
        let m = mb.clone();
        let _ = std::thread::spawn(move || {
            let _guard = m.queue.lock().unwrap();
            panic!("empoisonnement volontaire");
        })
        .join();
        assert!(mb.queue.is_poisoned());
        assert!(is_disconnected(mb.push(get(2))));
        mb.seal();
        assert_eq!(ids(mb.close_and_drain()), vec![1]);
    }

    fn two_shard_engine() -> (Arc<Engine>, Arc<Mailbox>) {
        std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
        let mut cfg = Config::default();
        cfg.engine.shards = 2;
        let e = Engine::start(cfg).unwrap();
        let (_shard, _, mb) = e.take_direct(0).unwrap();
        mb.open();
        std::mem::forget(_shard);
        (e, mb)
    }

    fn stats_cmd(tx: std::sync::mpsc::Sender<(u32, ErrorCode, String)>, tag: u32) -> Cmd {
        Cmd::Stats(None, Reply::new(move |r| {
            let e = r.err().expect("refus attendu");
            let _ = tx.send((tag, e.code, e.message));
        }))
    }

    #[test]
    fn abandoned_commands_are_refused_outside_the_lock_and_isolated_from_each_other() {
        let (e, mb) = two_shard_engine();
        let (tx, rx) = channel();
        mb.push(stats_cmd(tx.clone(), 1)).ok().unwrap();
        mb.push(Cmd::Stats(None, Reply::new(|_| panic!("callback en panic")))).ok().unwrap();
        // Réentrant : le callback repousse dans la mailbox fermée, sans deadlock.
        let (mb2, tx2) = (mb.clone(), tx.clone());
        mb.push(Cmd::Stats(None, Reply::new(move |_| {
            assert!(is_disconnected(mb2.push(stats_cmd(tx2, 99))));
            let _ = mb2.push(get(5));
        })))
        .ok()
        .unwrap();
        mb.push(stats_cmd(tx, 3)).ok().unwrap();
        let before = mailbox_close_counters();
        // Watchdog : un callback exécuté sous verrou et réentrant bloquerait ici.
        let (done_tx, done_rx) = channel();
        let (e2, mb2) = (e.clone(), mb.clone());
        std::thread::spawn(move || {
            e2.abandon_mailbox(0, &mb2, true);
            let _ = done_tx.send(());
        });
        done_rx.recv_timeout(Duration::from_secs(5)).expect("deadlock : callback exécuté sous verrou");
        let after = mailbox_close_counters();
        let mut got: Vec<_> = rx.try_iter().collect();
        got.sort_by_key(|g| g.0);
        assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), vec![1, 3]);
        assert!(got.iter().all(|g| g.1 == ErrorCode::ShuttingDown && g.2.contains("shard unavailable")));
        assert_eq!((after[0] - before[0], after[1] - before[1], after[2] - before[2]), (1, 4, 1));
        assert!(mb.close_and_drain().is_empty());
        e.abandon_mailbox(0, &mb, false);
        assert_eq!(mailbox_close_counters()[1] - before[1], 4);
    }

    #[test]
    fn a_blocked_callback_keeps_the_mailbox_closed_and_delays_only_later_replies() {
        let (e, mb) = two_shard_engine();
        let (tx, rx) = channel();
        let (release_tx, release_rx) = channel::<()>();
        mb.push(Cmd::Stats(None, Reply::new(move |_| {
            let _ = release_rx.recv();
        })))
        .ok()
        .unwrap();
        mb.push(stats_cmd(tx, 2)).ok().unwrap();
        let (e2, mb2) = (e.clone(), mb.clone());
        let h = std::thread::spawn(move || e2.abandon_mailbox(0, &mb2, true));
        std::thread::sleep(Duration::from_millis(300));
        assert!(is_disconnected(mb.push(get(1))), "la mailbox reste fermée");
        assert!(rx.try_recv().is_err(), "limite connue (R1-B) : la réponse suivante attend le callback bloqué");
        release_tx.send(()).unwrap();
        h.join().unwrap();
        assert_eq!(rx.try_recv().unwrap().0, 2);
    }
}

/// Latences des `ClaimDispatch` (SOLID_ENGINE_DISPATCH_TRACE) : attente en file, exécution, total.
pub mod claim_trace {
    use super::*;
    const BUCKETS: usize = 200;
    pub struct Hist([AtomicU64; BUCKETS]);
    impl Hist {
        pub const fn new() -> Self {
            Self([const { AtomicU64::new(0) }; BUCKETS])
        }
        pub fn record(&self, d: Duration) {
            let ns = (d.as_nanos() as f64).max(1.0);
            let i = ((ns.log2() * 4.0) as usize).min(BUCKETS - 1);
            self.0[i].fetch_add(1, Ordering::Relaxed);
        }
        pub fn report(&self) -> String {
            let counts: Vec<u64> = self.0.iter().map(|c| c.load(Ordering::Relaxed)).collect();
            let total: u64 = counts.iter().sum();
            let sum: f64 = counts.iter().enumerate().map(|(i, c)| *c as f64 * 2f64.powf((i as f64 + 0.5) / 4.0)).sum();
            let pct = |q: f64| {
                let want = (total as f64 * q).ceil() as u64;
                let mut acc = 0;
                for (i, c) in counts.iter().enumerate() {
                    acc += c;
                    if acc >= want {
                        return 2f64.powf((i as f64 + 1.0) / 4.0) / 1000.0;
                    }
                }
                0.0
            };
            format!(
                "mean={:.1} p50={:.1} p95={:.1} p99={:.1}",
                sum / total.max(1) as f64 / 1000.0,
                pct(0.5),
                pct(0.95),
                pct(0.99)
            )
        }
    }
    static QUEUE: Hist = Hist::new();
    static EXEC: Hist = Hist::new();
    static TOTAL: Hist = Hist::new();
    static EMPTY: AtomicU64 = AtomicU64::new(0);
    static CALLS: AtomicU64 = AtomicU64::new(0);
    static JOBS: AtomicU64 = AtomicU64::new(0);

    pub fn on() -> bool {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ON.get_or_init(|| std::env::var_os("SOLID_ENGINE_DISPATCH_TRACE").is_some())
    }
    pub fn record(sent: Instant, start: Instant, end: Instant, got: usize) {
        QUEUE.record(start.saturating_duration_since(sent));
        EXEC.record(end.saturating_duration_since(start));
        TOTAL.record(end.saturating_duration_since(sent));
        CALLS.fetch_add(1, Ordering::Relaxed);
        JOBS.fetch_add(got as u64, Ordering::Relaxed);
        if got == 0 {
            EMPTY.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn report() -> String {
        format!(
            "claim_calls={} claim_empty={} claim_jobs={} queue_wait_us[{}] claim_exec_us[{}] claim_total_us[{}]",
            CALLS.load(Ordering::Relaxed),
            EMPTY.load(Ordering::Relaxed),
            JOBS.load(Ordering::Relaxed),
            QUEUE.report(),
            EXEC.report(),
            TOTAL.report()
        )
    }
}

/// Diagnostic du WAL (SOLID_ENGINE_DISPATCH_TRACE) : profondeur de file, attente d'envoi du shard, écriture, fsync.
pub mod wal_trace {
    use super::claim_trace::Hist;
    pub use super::claim_trace::on;
    use super::*;
    pub static DEPTH: AtomicU64 = AtomicU64::new(0);
    static DEPTH_MAX: AtomicU64 = AtomicU64::new(0);
    static DEPTH_SUM: AtomicU64 = AtomicU64::new(0);
    static DEPTH_N: AtomicU64 = AtomicU64::new(0);
    static DEPTH_UNPAIRED: AtomicU64 = AtomicU64::new(0);
    static SEND: Hist = Hist::new();
    static APPEND: Hist = Hist::new();
    static SYNC: Hist = Hist::new();
    static SNAP_ENC: Hist = Hist::new();
    static SNAP_IO: Hist = Hist::new();
    static SNAP: Hist = Hist::new();
    static SNAP_NS: AtomicU64 = AtomicU64::new(0);
    static SYNCS: AtomicU64 = AtomicU64::new(0);
    static RECORDS: AtomicU64 = AtomicU64::new(0);
    static PENDING_MAX: AtomicU64 = AtomicU64::new(0);

    pub fn before_send() {
        let d = DEPTH.fetch_add(1, Ordering::Relaxed) + 1;
        DEPTH_MAX.fetch_max(d, Ordering::Relaxed);
    }
    pub fn sent(wait: Duration) {
        SEND.record(wait);
    }
    pub fn received(records: usize) {
        let Ok(d) = DEPTH.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |d| d.checked_sub(1)) else {
            DEPTH_UNPAIRED.fetch_add(1, Ordering::Relaxed);
            return;
        };
        DEPTH_SUM.fetch_add(d, Ordering::Relaxed);
        DEPTH_N.fetch_add(1, Ordering::Relaxed);
        RECORDS.fetch_add(records as u64, Ordering::Relaxed);
    }
    pub fn snapshot(d: Duration) {
        SNAP.record(d);
        SNAP_NS.fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
    }
    pub fn snapshot_encode(d: Duration) {
        SNAP_ENC.record(d);
    }
    pub fn snapshot_io(d: Duration) {
        SNAP_IO.record(d);
    }
    pub fn appended(d: Duration) {
        APPEND.record(d);
    }
    pub fn synced(d: Duration, confirmations: usize) {
        SYNC.record(d);
        SYNCS.fetch_add(1, Ordering::Relaxed);
        PENDING_MAX.fetch_max(confirmations as u64, Ordering::Relaxed);
    }
    pub fn report() -> String {
        let n = DEPTH_N.load(Ordering::Relaxed).max(1);
        format!(
            "wal_msgs={} wal_records={} wal_depth_mean={:.1} wal_depth_max={} wal_depth_unpaired={} wal_depth_now={} wal_syncs={} wal_sync_batch_max={} wal_send_wait_us[{}] wal_append_us[{}] wal_sync_us[{}] snapshot_total_ms={} snapshot_us[{}] snap_encode_us[{}] snap_io_us[{}]{}",
            DEPTH_N.load(Ordering::Relaxed),
            RECORDS.load(Ordering::Relaxed),
            DEPTH_SUM.load(Ordering::Relaxed) as f64 / n as f64,
            DEPTH_MAX.load(Ordering::Relaxed),
            DEPTH_UNPAIRED.load(Ordering::Relaxed),
            DEPTH.load(Ordering::Relaxed),
            SYNCS.load(Ordering::Relaxed),
            PENDING_MAX.load(Ordering::Relaxed),
            SEND.report(),
            APPEND.report(),
            SYNC.report(),
            SNAP_NS.load(Ordering::Relaxed) / 1_000_000,
            SNAP.report(),
            SNAP_ENC.report(),
            SNAP_IO.report(),
            solid_engine_storage::phase_trace::report()
        )
    }
}

/// Temps du thread shard par phase (SOLID_ENGINE_DISPATCH_TRACE), mesuré par lot de commandes.
pub mod shard_phase {
    use super::*;
    pub use super::claim_trace::on;
    pub const WAIT: usize = 0;
    pub const APPLY: usize = 1;
    pub const FLUSH: usize = 2;
    pub const LOG: usize = 3;
    pub const REPLY: usize = 4;
    pub const ENC: usize = 5;
    pub const OUTSEND: usize = 6;
    pub const RELEASE: usize = 7;
    static NS: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];
    static CMDS: AtomicU64 = AtomicU64::new(0);
    static BATCHES: AtomicU64 = AtomicU64::new(0);
    pub fn add(phase: usize, d: Duration) {
        NS[phase].fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
    }
    pub fn count(cmds: u64) {
        CMDS.fetch_add(cmds, Ordering::Relaxed);
        BATCHES.fetch_add(1, Ordering::Relaxed);
    }
    pub fn report() -> String {
        let ms = |i: usize| NS[i].load(Ordering::Relaxed) / 1_000_000;
        let cmds = CMDS.load(Ordering::Relaxed).max(1);
        format!(
            "shard_wait_ms={} shard_apply_ms={} shard_flush_ms={} flush_log_ms={} flush_reply_ms={} cb_encode_ms={} cb_outsend_ms={} cb_release_ms={} shard_cmds={} shard_batches={} apply_ns_per_cmd={} flush_ns_per_cmd={}",
            ms(WAIT),
            ms(APPLY),
            ms(FLUSH),
            ms(LOG),
            ms(REPLY),
            ms(ENC),
            ms(OUTSEND),
            ms(RELEASE),
            cmds,
            BATCHES.load(Ordering::Relaxed),
            NS[APPLY].load(Ordering::Relaxed) / cmds,
            NS[FLUSH].load(Ordering::Relaxed) / cmds
        )
    }
}

// C2-C8 : propagation d'`Overloaded` / `Internal` dans les balayages de claim (caractérisation, aucune modification du moteur).
// Mode direct sans réacteur : les boîtes aux lettres ne sont vidées que par `serve`, ce qui rend « mailbox pleine » (capacité 1) déterministe.
// `SOLID_ENGINE_REACTOR_DIRECT` est positionné par chaque test avant `Engine::start` (lu à chaque démarrage).
#[cfg(test)]
mod c8_routing_tests {
    use super::*;
    use solid_engine_core::config::Config;
    use solid_engine_core::PushRequest;
    use std::sync::mpsc::{channel, Receiver};

    struct H {
        e: Arc<Engine>,
        served: Vec<Option<(Shard, Arc<Mailbox>)>>,
        /// Erreur rendue par S0 quand le test le déclare en échec.
        code0: ErrorCode,
    }

    fn start_h(n: usize, serve: &[usize], jobs: &[(usize, u32)]) -> H {
        std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
        let mut cfg = Config::default();
        cfg.engine.shards = n;
        cfg.engine.mailbox_capacity = 1;
        let e = Engine::start(cfg).unwrap();
        // Harnais sans reactor : toutes les mailboxes sont ouvertes, y compris celles des shards non servis (elles se remplissent).
        for s in &e.shards {
            if let ShardTx::Mailbox(m) = s {
                m.open();
            }
        }
        let mut served: Vec<Option<(Shard, Arc<Mailbox>)>> = (0..n).map(|_| None).collect();
        for &i in serve {
            let (shard, _, mb) = e.take_direct(i).unwrap();
            served[i] = Some((shard, mb));
        }
        let mut h = H { e, served, code0: ErrorCode::Internal };
        for &(i, count) in jobs {
            let (s, _) = h.served[i].as_mut().unwrap();
            for k in 0..count {
                let p = PushRequest { job_id: (i as u128) * 1000 + k as u128 + 1, channel_id: 1, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: vec![], payload: vec![1] };
                s.push(p, 0).unwrap();
            }
        }
        h
    }

    impl H {
        /// Vide la boîte de `i` ; renvoie le nombre de commandes appliquées. `failed` simule un fail-stop.
        fn serve(&mut self, i: usize, failed: Option<EngineError>) -> usize {
            let (shard, mb) = self.served[i].as_mut().unwrap();
            let mut pending: Pending = Vec::new();
            mb.apply(shard, &mut pending, &failed, 1);
            let n = pending.len();
            for p in pending {
                p(failed.as_ref());
            }
            n
        }
        /// Occupe la boîte du shard `i` (jamais vidée si `i` n'est pas servi).
        fn fill(&self, i: usize) {
            self.e.try_claim_async_from(1, 1000, i, |_| {});
        }
    }

    fn wait<T>(h: &mut H, rx: &Receiver<T>, failed0: bool) -> Option<T> {
        for _ in 0..20 {
            if let Ok(v) = rx.try_recv() {
                return Some(v);
            }
            for i in 0..h.served.len() {
                if h.served[i].is_some() {
                    let f = (failed0 && i == 0).then(|| EngineError::new(h.code0, "S0 failure"));
                    h.serve(i, f);
                }
            }
        }
        rx.try_recv().ok()
    }

    /// Exécute un balayage synchrone dans un thread ; le thread de test sert les shards pris en charge.
    fn sync<T: Send + 'static>(h: &mut H, failed0: bool, f: impl FnOnce(Arc<Engine>) -> T + Send + 'static) -> T {
        let e = h.e.clone();
        let t = std::thread::spawn(move || f(e));
        for _ in 0..200_000 {
            if t.is_finished() {
                break;
            }
            for i in 0..h.served.len() {
                if h.served[i].is_some() {
                    h.serve(i, (failed0 && i == 0).then(|| EngineError::new(h.code0, "S0 failure")));
                }
            }
            std::thread::yield_now();
        }
        assert!(t.is_finished(), "balayage bloqué : un shard non servi a été interrogé sans réponse");
        t.join().unwrap()
    }

    fn from(h: &H, start: usize) {
        h.e.next_claim_shard.store(start, Ordering::Relaxed);
    }

    fn one(h: &mut H, failed0: bool, start: usize) -> Result<Option<u128>> {
        let (tx, rx) = channel();
        h.e.try_claim_async_from(1, 1000, start, move |r| tx.send(r.map(|j| j.map(|j| j.job_id))).unwrap());
        wait(h, &rx, failed0).expect("callback jamais appelé")
    }

    fn many(h: &mut H, failed0: bool, start: usize) -> Result<Vec<u128>> {
        from(h, start);
        let (tx, rx) = channel();
        h.e.claim_many_async(1, 1000, 5, usize::MAX, move |r, held| {
            let n = r.as_ref().map_or(0, |v| v.len());
            tx.send((held + n <= 5, r.map(|v| v.into_iter().map(|j| j.job_id).collect()))).unwrap()
        });
        let (bounded, res) = wait(h, &rx, failed0).expect("callback jamais appelé");
        // D552 : précondition de la garde R3 du réacteur (`unproven <= rwant - consumed`), observée sur chaque scénario de la matrice.
        assert!(bounded, "jobs rendus + crédits non prouvés > crédits engagés");
        res
    }

    fn show<T: std::fmt::Debug>(r: &Result<T>) -> String {
        match r {
            Ok(v) => format!("Ok({v:?})"),
            Err(e) => format!("{:?}", e.code),
        }
    }

    // Les deux ordres de départ : l'issue ne doit pas dépendre du shard par lequel commence le balayage.
    #[test]
    fn c8_1_local_overload_does_not_hide_healthy_shard() {
        for start in [0, 1] {
            let mut h = start_h(2, &[1], &[(1, 30)]);
            h.fill(0);
            let a = one(&mut h, false, start);
            let b = many(&mut h, false, start);
            let (c, d, e) = (
                {
                    from(&h, start);
                    sync(&mut h, false, |e| e.try_claim(1, 1000).map(|j| j.map(|j| j.job_id)))
                },
                {
                    from(&h, start);
                    sync(&mut h, false, |e| e.try_claim_many(1, 1000, 5).map(|v| v.len()))
                },
                {
                    from(&h, start);
                    sync(&mut h, false, |e| e.try_claim_dispatch(1, 1000, 5).map(|v| v.iter().map(|b| b.count()).sum::<usize>()))
                },
            );
            println!("C8.1 départ S{start}, S0 pleine, S1 saine : claim_async={} claim_many_async={} try_claim={} try_claim_many={} dispatch={}", show(&a), show(&b), show(&c), show(&d), show(&e));
            assert!(matches!(a, Ok(Some(_))) && matches!(c, Ok(Some(_))));
            assert!(b.is_ok() && d.is_ok() && e.is_ok());
        }
    }

    #[test]
    fn c8_2_failstop_local_does_not_block() {
        for start in [0, 1] {
            let mut h = start_h(2, &[0, 1], &[(0, 3), (1, 3)]);
            let a = one(&mut h, true, start);
            let b = many(&mut h, true, start);
            println!("C8.2 départ S{start}, S0 fail-stop : claim_async={} claim_many_async={}", show(&a), show(&b));
            assert!(matches!(a, Ok(Some(id)) if id / 1000 == 1));
            assert!(matches!(&b, Ok(v) if v.len() == 2 && v.iter().all(|id| id / 1000 == 1)));
        }
    }

    #[test]
    fn c8_3_all_overloaded_never_empty() {
        let mut h = start_h(2, &[], &[]);
        h.fill(0);
        h.fill(1);
        let a = one(&mut h, false, 0);
        let b = many(&mut h, false, 0);
        from(&h, 0);
        let (c, d) = (h.e.try_claim(1, 1000), h.e.try_claim_many(1, 1000, 5));
        println!("C8.3 tous pleins : claim_async={} claim_many_async={} try_claim={} try_claim_many={}", show(&a), show(&b), show(&c), show(&d));
        for code in [a.map(|_| ()).unwrap_err().code, b.map(|_| ()).unwrap_err().code, c.map(|_| ()).unwrap_err().code, d.map(|_| ()).unwrap_err().code] {
            assert_eq!(code, ErrorCode::Overloaded);
        }
    }

    #[test]
    fn c8_4_prefix_kept_when_later_shard_overloaded() {
        let mut h = start_h(2, &[1], &[(1, 3)]);
        h.fill(0);
        let a = many(&mut h, false, 1);
        let b = {
            let mut h = start_h(2, &[1], &[(1, 3)]);
            h.fill(0);
            from(&h, 1);
            sync(&mut h, false, |e| e.try_claim_many(1, 1000, 5).map(|j| j.len()))
        };
        println!("C8.4 préfixe puis S0 pleine : claim_many_async={} try_claim_many={}", show(&a), show(&b));
        assert_eq!(a.unwrap().len(), 3);
        assert_eq!(b.unwrap(), 3);
    }

    #[test]
    fn c8_6_really_empty_is_empty() {
        let mut h = start_h(2, &[0, 1], &[]);
        let a = one(&mut h, false, 0);
        let b = many(&mut h, false, 0);
        from(&h, 0);
        let (c, d) = (
            sync(&mut h, false, |e| e.try_claim(1, 1000).map(|j| j.is_some())),
            sync(&mut h, false, |e| e.try_claim_many(1, 1000, 5).map(|v| v.len())),
        );
        println!("C8.6 tous vides : claim_async={} claim_many_async={} try_claim={} try_claim_many={}", show(&a), show(&b), show(&c), show(&d));
        assert!(matches!(a, Ok(None)) && matches!(&b, Ok(v) if v.is_empty()) && matches!(c, Ok(false)) && matches!(d, Ok(0)));
    }

    #[test]
    fn c8_7_mixed_empty_and_overloaded_is_overloaded() {
        for start in [0, 1] {
            let mut h = start_h(2, &[1], &[]);
            h.fill(0);
            let a = one(&mut h, false, start);
            let b = many(&mut h, false, start);
            let c = {
                from(&h, start);
                sync(&mut h, false, |e| e.try_claim(1, 1000).map(|j| j.is_some()))
            };
            let d = {
                from(&h, start);
                sync(&mut h, false, |e| e.try_claim_many(1, 1000, 5).map(|v| v.len()))
            };
            println!("C8.7 départ S{start}, S0 pleine, S1 vide : claim_async={} claim_many_async={} try_claim={} try_claim_many={}", show(&a), show(&b), show(&c), show(&d));
            for code in [a.map(|_| ()), b.map(|_| ()), c.map(|_| ()), d.map(|_| ())] {
                assert_eq!(code.unwrap_err().code, ErrorCode::Overloaded);
            }
        }
    }

    #[test]
    fn c8_8_mixed_internal_and_overloaded_is_internal() {
        // S0 en fail-stop (servie), S1 pleine (non servie), aucun job : Internal prime, quel que soit l'ordre.
        for start in [0, 1] {
            let mut h = start_h(2, &[0], &[]);
            h.fill(1);
            let a = one(&mut h, true, start);
            let b = many(&mut h, true, start);
            println!("C8.8 départ S{start}, S0 fail-stop, S1 pleine : claim_async={} claim_many_async={}", show(&a), show(&b));
            assert_eq!(a.map(|_| ()).unwrap_err().code, ErrorCode::Internal);
            assert_eq!(b.map(|_| ()).unwrap_err().code, ErrorCode::Internal);
        }
    }

    #[test]
    fn c8_10_shutting_down_is_not_masked_by_overload() {
        // S0 rend ShuttingDown (servie), S1 pleine (non servie), aucun job : ShuttingDown prime, quel que soit l'ordre.
        for start in [0, 1] {
            let mut h = start_h(2, &[0], &[]);
            h.code0 = ErrorCode::ShuttingDown;
            h.fill(1);
            let a = one(&mut h, true, start);
            let b = many(&mut h, true, start);
            let c = {
                from(&h, start);
                sync(&mut h, true, |e| e.try_claim(1, 1000).map(|j| j.map(|j| j.job_id)))
            };
            let d = {
                from(&h, start);
                sync(&mut h, true, |e| e.try_claim_many(1, 1000, 5).map(|v| v.len()))
            };
            let f = {
                from(&h, start);
                sync(&mut h, true, |e| e.try_claim_dispatch(1, 1000, 5).map(|v| v.len()))
            };
            println!("C8.10 départ S{start}, S0 ShuttingDown, S1 pleine : claim_async={} claim_many_async={} try_claim={} try_claim_many={} dispatch={}", show(&a), show(&b), show(&c), show(&d), show(&f));
            for code in [a.map(|_| ()), b.map(|_| ()), c.map(|_| ()), d.map(|_| ()), f.map(|_| ())] {
                assert_eq!(code.unwrap_err().code, ErrorCode::ShuttingDown);
            }
        }
    }

    #[test]
    fn c8_11_error_priority() {
        let e = |c| EngineError::new(c, "x");
        let m = |first: Option<ErrorCode>, c| merge_terminal(first.map(e), e(c)).code;
        assert_eq!(m(Some(ErrorCode::Overloaded), ErrorCode::ShuttingDown), ErrorCode::ShuttingDown);
        assert_eq!(m(Some(ErrorCode::Internal), ErrorCode::ShuttingDown), ErrorCode::ShuttingDown);
        assert_eq!(m(Some(ErrorCode::ShuttingDown), ErrorCode::Overloaded), ErrorCode::ShuttingDown);
        assert_eq!(m(Some(ErrorCode::Overloaded), ErrorCode::Internal), ErrorCode::Internal);
        assert_eq!(m(None, ErrorCode::Overloaded), ErrorCode::Overloaded);
        let mut slot = Some(e(ErrorCode::Internal));
        note_sweep_error(&mut slot, e(ErrorCode::Overloaded));
        assert_eq!(slot.unwrap().code, ErrorCode::Internal);
    }

    #[test]
    fn c8_9_successive_sweeps_no_duplicate_no_loss() {
        let mut h = start_h(2, &[1], &[(1, 6)]);
        h.fill(0);
        let mut seen = Vec::new();
        for k in 0..6 {
            match one(&mut h, false, k % 2) {
                Ok(Some(id)) => seen.push(id),
                other => panic!("claim {k} : {}", show(&other)),
            }
        }
        let last = one(&mut h, false, 0);
        seen.sort();
        println!("C8.9 6 claims successifs (S0 pleine) : {seen:?} ; 7e claim : {}", show(&last));
        assert_eq!(seen, vec![1001, 1002, 1003, 1004, 1005, 1006]);
        assert_eq!(last.map(|_| ()).unwrap_err().code, ErrorCode::Overloaded);
    }
}

#[cfg(all(test, feature = "snapshot-fault-injection", feature = "wal-fault-injection"))]
#[path = "engine_wal_coalesce_witness.rs"]
mod wal_coalesce_witness;

#[cfg(test)]
mod c23_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// Les compteurs statiques sont partagés : les tests qui les lisent sont sérialisés.
    static COUNTERS: Mutex<()> = Mutex::new(());

    fn cb(log: &Arc<Mutex<Vec<(usize, bool)>>>, i: usize) -> Box<dyn FnOnce(Option<&EngineError>) + Send> {
        let log = log.clone();
        Box::new(move |f| log.lock().unwrap().push((i, f.is_some())))
    }

    /// W-C-WD-1 (mécanisme) : après fermeture du récepteur, `SendError` rend le lot ; il est récupéré, non perdu, non orphelin.
    #[test]
    fn send_error_returns_responsibility() {
        let orphans = Arc::new(Orphans::default());
        let (tx, rx) = sync_channel::<WalMsg>(4);
        drop(rx);
        let log = Arc::new(Mutex::new(vec![]));
        let r = Responsible::new(vec![cb(&log, 1), cb(&log, 2)], orphans.clone());
        let Err(std::sync::mpsc::SendError(WalMsg::Commit(_, r, _))) = tx.send(WalMsg::Commit(vec![], r, None)) else { panic!() };
        let (items, durable) = r.finish();
        assert!(!durable && items.len() == 2 && (orphans.len() == 0) && log.lock().unwrap().is_empty());
    }

    /// Une garde détruite (unwind simulé) n'appelle aucun callback : le lot passe à `Orphans`, état durable conservé.
    #[test]
    fn dropped_guard_transfers_without_calling() {
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        let mut a = Responsible::new(vec![cb(&log, 1)], orphans.clone());
        a.mark_durable();
        drop(a);
        drop(Responsible::new(vec![cb(&log, 2)], orphans.clone()));
        assert!(log.lock().unwrap().is_empty());
        let o = orphans.lock();
        assert_eq!(o.len(), 2);
        assert!(o[0].1 && !o[1].1);
    }

    /// Transfert tardif : après un vidage, une garde détruite ne rappelle rien (pas de callback depuis Drop) ; son lot reste
    /// dans `Orphans`, état durable conservé, jusqu'au vidage final par un propriétaire (hors Drop).
    #[test]
    fn late_transfer_is_kept_for_the_owner_and_never_called_from_drop() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        assert!(orphans.take_all().is_empty());
        let mut k = Responsible::new(vec![cb(&log, 1)], orphans.clone());
        k.mark_durable();
        drop(k);
        drop(Responsible::new(vec![cb(&log, 3)], orphans.clone()));
        assert!(log.lock().unwrap().is_empty());
        let owed = orphans.take_all();
        assert_eq!(owed.len(), 2);
        assert!(owed[0].1 && !owed[1].1);
        assert_eq!(orphans.len(), 0);
    }

    /// Course transfert / fermeture : chaque callback est appelé exactement une fois, quelle que soit l'entrelacement.
    #[test]
    fn transfer_close_race_finalizes_every_callback_exactly_once() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for _ in 0..300 {
            let orphans = Arc::new(Orphans::default());
            let count = Arc::new(AtomicUsize::new(0));
            let mk = |n: usize| -> Responsible {
                let items: Pending = (0..n)
                    .map(|_| {
                        let c = count.clone();
                        Box::new(move |_: Option<&EngineError>| {
                            c.fetch_add(1, Ordering::SeqCst);
                        }) as Box<dyn FnOnce(Option<&EngineError>) + Send>
                    })
                    .collect();
                Responsible::new(items, orphans.clone())
            };
            let guards: Vec<Responsible> = (0..8).map(|_| mk(3)).collect();
            let gate = Arc::new(std::sync::Barrier::new(3));
            let (g1, g2) = (gate.clone(), gate.clone());
            let mut it = guards.into_iter();
            let left: Vec<Responsible> = it.by_ref().take(4).collect();
            let right: Vec<Responsible> = it.collect();
            let t1 = std::thread::spawn(move || {
                g1.wait();
                drop(left);
            });
            let t2 = std::thread::spawn(move || {
                g2.wait();
                drop(right);
            });
            gate.wait();
            t1.join().unwrap();
            t2.join().unwrap();
            let owed = orphans.take_all();
            let n: usize = owed.iter().map(|(items, _)| items.len()).sum();
            for (items, _) in owed {
                for p in items {
                    p(None);
                }
            }
            assert_eq!((n, count.load(Ordering::SeqCst)), (24, 24));
        }
    }

    /// W-C-WD-8 : un callback paniquant n'empêche pas les suivants ; chacun est appelé une fois ; Known/Unknown respectés.
    #[test]
    fn panicking_callback_is_isolated() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        let before = WRITER_CALLBACK_PANICS.load(Ordering::Relaxed);
        let boom: Box<dyn FnOnce(Option<&EngineError>) + Send> = Box::new(|_| panic!("callback boom"));
        let batch = vec![Responsible::new(vec![cb(&log, 1), boom, cb(&log, 3)], orphans.clone()), Responsible::new(vec![cb(&log, 4)], orphans.clone())];
        let e = io_failure("t", "x");
        finalize_batch(batch, Some(&e));
        assert_eq!(*log.lock().unwrap(), vec![(1, true), (3, true), (4, true)]);
        assert_eq!(WRITER_CALLBACK_PANICS.load(Ordering::Relaxed), before + 1);
        assert!((orphans.len() == 0));
        finalize_batch(vec![Responsible::new(vec![cb(&log, 5)], orphans)], None);
        assert_eq!(log.lock().unwrap().last(), Some(&(5, false)));
    }

    /// Mort pendant la finalisation : la charge utile de la panique d'un callback a un Drop paniquant ; la finalisation du lot continue.
    #[test]
    fn panicking_payload_drop_does_not_abandon_the_batch() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        struct Bomb;
        impl Drop for Bomb {
            fn drop(&mut self) {
                panic!("payload drop boom");
            }
        }
        let orphans = Arc::new(Orphans::default());
        let log = Arc::new(Mutex::new(vec![]));
        let bomb: Box<dyn FnOnce(Option<&EngineError>) + Send> = Box::new(|_| std::panic::panic_any(Bomb));
        let batch = vec![Responsible::new(vec![cb(&log, 1), bomb, cb(&log, 3)], orphans.clone()), Responsible::new(vec![cb(&log, 4)], orphans)];
        finalize_batch(batch, None);
        assert_eq!(*log.lock().unwrap(), vec![(1, false), (3, false), (4, false)]);
    }

    /// W-C-WD-9 : callback réentrant (crée et détruit une garde, tente le verrou d'Orphans) : pas de verrou tenu, pas d'interblocage.
    #[test]
    fn reentrant_callback_runs_without_lock() {
        let orphans = Arc::new(Orphans::default());
        let ok = Arc::new(AtomicUsize::new(0));
        let (o2, ok2) = (orphans.clone(), ok.clone());
        let cbk: Box<dyn FnOnce(Option<&EngineError>) + Send> = Box::new(move |_| {
            if o2.0.try_lock().is_ok() {
                ok2.fetch_add(1, Ordering::SeqCst);
            }
            drop(Responsible::new(vec![Box::new(|_| {})], o2.clone()));
        });
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            finalize_batch(vec![Responsible::new(vec![cbk], orphans.clone())], None);
            let _ = tx.send(orphans.len());
        });
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).expect("interblocage"), 1);
        assert_eq!(ok.load(Ordering::SeqCst), 1);
    }

    /// M-ND-1 : un transfert STRICTEMENT postérieur au vidage du finaliseur du writer (writer déjà mort) n'est récupéré que
    /// par le vidage final de `WalWriter::finish`. La précondition est injectée à la main (hors des chemins de production,
    /// où elle est structurellement inatteignable) ; le callback doit être appelé une fois, hors Drop, hors unwind.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    fn m_nd_1_late_transfer_after_writer_death_is_finalized_by_finish() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = std::env::temp_dir().join(format!("se-mnd1-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (_shard, wal) = solid_engine_storage::recover_shard(&dir, 0, Arc::new(Config::default())).unwrap();
        let w = WalWriter::spawn(0, wal, Duration::from_millis(5), None);
        let before = fault::WRITER_FINALIZED.load(Ordering::SeqCst);
        fault::PANIC_AT_APPEND.store(0, Ordering::SeqCst);
        w.tx.as_ref().unwrap().send(WalMsg::Append(Vec::new(), None)).unwrap();
        let t = Instant::now();
        while fault::WRITER_FINALIZED.load(Ordering::SeqCst) == before && t.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(fault::WRITER_FINALIZED.load(Ordering::SeqCst) > before, "writer non terminé");
        assert_eq!(w.orphans.len(), 0);
        let log = Arc::new(Mutex::new(vec![]));
        let (d0, u0, l0) = (CALLBACK_FROM_DROP.load(Ordering::SeqCst), CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst), WRITER_LATE_ORPHANS.load(Ordering::SeqCst));
        drop(Responsible::new(vec![cb(&log, 7)], w.orphans.clone()));
        assert_eq!(w.orphans.len(), 1, "transfert tardif présent dans Orphans");
        assert!(log.lock().unwrap().is_empty(), "aucun callback depuis Drop");
        w.finish();
        assert_eq!(*log.lock().unwrap(), vec![(7, true)], "finalisé une fois, en Unknown (non durable)");
        assert_eq!(WRITER_LATE_ORPHANS.load(Ordering::SeqCst) - l0, 1);
        assert_eq!((CALLBACK_FROM_DROP.load(Ordering::SeqCst) - d0, CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst) - u0), (0, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- C-2.3 option B : garde sur `Reply` (porteur spécialisé WD-02/WD-03) ----

    type Seen = Arc<Mutex<Vec<(u32, std::result::Result<u32, String>)>>>;

    fn reply(seen: &Seen, tag: u32) -> Reply<u32> {
        let seen = seen.clone();
        Reply::new(move |r| seen.lock().unwrap().push((tag, r.map_err(|e| e.message))))
    }

    fn unknown() -> EngineError {
        io_failure("shard", "outcome unknown")
    }

    /// Un `Reply` armé détruit n'appelle rien (Drop) : il est transféré, puis finalisé une fois, Unknown, hors Drop.
    #[test]
    fn reply_drop_transfers_then_recovery_finalizes_once() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let (t0, r0, d0) = (REPLY_TRANSFERRED.load(Ordering::SeqCst), REPLY_RECOVERED.load(Ordering::SeqCst), CALLBACK_FROM_DROP.load(Ordering::SeqCst));
        drop(reply(&seen, 1));
        drop(reply(&seen, 2));
        assert!(seen.lock().unwrap().is_empty(), "aucun callback depuis Drop");
        disarm_recovery(&unknown());
        let s = seen.lock().unwrap().clone();
        assert_eq!(s.len(), 2);
        assert!(s.iter().all(|(_, r)| r.as_ref().err().is_some_and(|m| m.contains("outcome unknown"))));
        assert_eq!(REPLY_TRANSFERRED.load(Ordering::SeqCst) - t0, 2);
        assert_eq!(REPLY_RECOVERED.load(Ordering::SeqCst) - r0, 2);
        assert_eq!(CALLBACK_FROM_DROP.load(Ordering::SeqCst) - d0, 0);
        // Rien de plus à vider : pas de seconde finalisation.
        drain_recovery(&unknown());
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    /// Réponse déjà autorisée / Known déjà publié : `send` désarme ; la destruction ne transfère rien ; Unknown n'écrase rien.
    #[test]
    fn known_published_is_preserved_and_never_overwritten() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let t0 = REPLY_TRANSFERRED.load(Ordering::SeqCst);
        let r = reply(&seen, 7);
        assert!(r.send(Ok(42)).is_ok());
        disarm_recovery(&unknown());
        assert_eq!(REPLY_TRANSFERRED.load(Ordering::SeqCst) - t0, 0);
        assert_eq!(*seen.lock().unwrap(), vec![(7, Ok(42))]);
    }

    /// Hors thread propriétaire (bac non armé) : aucun callback, aucun transfert ; la perte est comptée, jamais silencieuse.
    #[test]
    fn reply_dropped_on_unarmed_thread_is_counted_not_called() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        let u0 = REPLY_DROPPED_UNOWNED.load(Ordering::SeqCst);
        std::thread::scope(|s| {
            s.spawn(|| drop(reply(&seen, 1))).join().unwrap();
        });
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(REPLY_DROPPED_UNOWNED.load(Ordering::SeqCst) - u0, 1);
    }

    /// Finalisation partielle + callback paniquant + callback réentrant (il détruit un autre `Reply` armé pendant le vidage) :
    /// chaque responsabilité est finalisée exactement une fois ; la panique est isolée.
    #[test]
    fn recovery_survives_panicking_and_reentrant_callbacks() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let (p0, d0, w0) = (WRITER_CALLBACK_PANICS.load(Ordering::SeqCst), CALLBACK_FROM_DROP.load(Ordering::SeqCst), CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst));
        drop(Reply::<u32>::new(|_| panic!("callback en panic")));
        let (s2, late) = (seen.clone(), reply(&seen, 30));
        drop(Reply::<u32>::new(move |r| {
            s2.lock().unwrap().push((20, r.map_err(|e| e.message)));
            drop(late); // transfert réentrant pendant le vidage
        }));
        drop(reply(&seen, 10));
        disarm_recovery(&unknown());
        let mut tags: Vec<u32> = seen.lock().unwrap().iter().map(|(t, _)| *t).collect();
        tags.sort_unstable();
        assert_eq!(tags, vec![10, 20, 30], "chacun une fois, malgré la panique et la réentrance");
        assert_eq!(WRITER_CALLBACK_PANICS.load(Ordering::SeqCst) - p0, 1);
        assert_eq!((CALLBACK_FROM_DROP.load(Ordering::SeqCst) - d0, CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst) - w0), (0, 0));
    }

    /// Unwind simulé : les `Reply` détenues par un cadre qui panique sont transférées sans callback pendant l'unwind, puis finalisées
    /// hors unwind (modèle du lot de `apply` / du lot courant du shard).
    #[test]
    fn replies_held_across_unwind_are_recovered_after_it() {
        let _g = COUNTERS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let seen: Seen = Default::default();
        arm_recovery();
        let w0 = CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst);
        let held = vec![reply(&seen, 1), reply(&seen, 2), reply(&seen, 3)];
        let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = held;
            panic!("unwind");
        }));
        assert!(out.is_err() && seen.lock().unwrap().is_empty());
        disarm_recovery(&unknown());
        assert_eq!(seen.lock().unwrap().len(), 3);
        assert_eq!(CALLBACK_WHILE_PANICKING.load(Ordering::SeqCst) - w0, 0);
    }

    /// Forge une collision effective d'identifiant automatique (même ms, même compteur, même pid) : renvoie le compteur
    /// à rejouer et les identifiants déjà insérés explicitement. `None` si la ms a changé (précondition non atteinte).
    fn forge_collisions(e: &Engine, how_many: usize) -> Option<(u64, Vec<u128>, u64)> {
        let n0 = e.id_counter.load(Ordering::Relaxed);
        let t0 = now_ms();
        let ids: Vec<u128> = (0..how_many).map(|_| e.generate_id()).collect();
        if now_ms() != t0 {
            return None;
        }
        for id in &ids {
            assert!(!e.push(req(*id)).unwrap().duplicate, "précondition : id explicite nouveau");
        }
        e.id_counter.store(n0, Ordering::Relaxed);
        (now_ms() == t0).then_some((n0, ids, t0))
    }

    fn req(id: u128) -> PushRequest {
        PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: vec![], payload: vec![1] }
    }

    fn engine1() -> Arc<Engine> {
        let mut cfg = Config::default();
        cfg.engine.shards = 1;
        Engine::start(cfg).unwrap()
    }

    /// C2.1 final : une collision effective d'identifiant automatique n'est plus un doublon : l'identifiant est régénéré.
    #[test]
    fn c21_classic_auto_id_collision_is_regenerated() {
        let e = engine1();
        for _ in 0..500 {
            let Some((_, ids, _)) = forge_collisions(&e, 1) else { continue };
            let out = e.push(req(0)).unwrap();
            if out.job_id == ids[0] || out.duplicate {
                panic!("collision automatique rendue comme doublon ou id réutilisé : {out:?}");
            }
            println!("C21F generate_id classique collision regeneree duplicate={} nouvel_id_distinct={}", out.duplicate, out.job_id != ids[0]);
            // doublon explicite légitime : inchangé
            assert!(e.push(req(ids[0])).unwrap().duplicate);
            assert!(!e.push(req(out.job_id)).map(|o| !o.duplicate).unwrap(), "re-push explicite d'un id existant = doublon");
            return;
        }
        panic!("précondition non atteinte (ms)");
    }

    /// Épuisement : 16 candidats consécutifs en collision => refus explicite, aucune insertion.
    #[test]
    fn c21_classic_auto_id_exhaustion_is_refused() {
        let e = engine1();
        for _ in 0..500 {
            let Some((_, _, t)) = forge_collisions(&e, AUTO_ID_ATTEMPTS) else { continue };
            let before = e.stats(None).unwrap();
            let r = e.push(req(0));
            if now_ms() != t {
                continue; // un candidat a pu changer de ms : essai non concluant
            }
            let err = r.expect_err("16 collisions consécutives : refus");
            assert_eq!((err.code, err.message.as_str()), (ErrorCode::Internal, "auto_id_collisions"));
            assert_eq!(e.stats(None).unwrap().pushed, before.pushed, "aucune insertion");
            println!("C21F generate_id classique epuisement refus={}", err.message);
            return;
        }
        panic!("précondition non atteinte (ms)");
    }

    /// PushBatch : seuls les éléments en collision sont réémis ; les autres sont inchangés et insérés une seule fois.
    #[test]
    fn c21_classic_push_batch_regenerates_only_collisions() {
        let e = engine1();
        for k in 0..500u128 {
            let Some((_, ids, t)) = forge_collisions(&e, 1) else { continue };
            let before = e.stats(None).unwrap().pushed;
            let rs = e.push_many(vec![req(0), req(424242 + k), req(0), req(ids[0])]);
            if now_ms() != t {
                continue;
            }
            let o: Vec<_> = rs.into_iter().map(|r| r.unwrap()).collect();
            assert!(!o[0].duplicate && !o[2].duplicate && !o[1].duplicate, "{o:?}");
            assert_ne!(o[0].job_id, ids[0]);
            assert_eq!(o[1].job_id, 424242 + k);
            assert!(o[3].duplicate && o[3].job_id == ids[0], "doublon explicite légitime");
            assert_ne!(o[0].job_id, o[2].job_id);
            assert_eq!(e.stats(None).unwrap().pushed - before, 3, "3 insertions exactement (aucune réémission des insérés)");
            println!("C21F generate_id push_batch ok");
            return;
        }
        panic!("précondition non atteinte (ms)");
    }

    /// Un résultat non-collision n'est jamais réémis : moteur arrêté => une seule erreur, immédiate.
    #[test]
    fn c21_auto_id_error_is_not_retried() {
        let e = engine1();
        e.shutdown();
        let t = Instant::now();
        let r = e.push(req(0));
        assert!(r.is_err());
        assert!(t.elapsed() < Duration::from_secs(2));
        println!("C21F generate_id erreur non reemise code={:?}", r.unwrap_err().code);
    }

    /// Concurrence : identifiants automatiques concurrents sur plusieurs shards, jamais de doublon, tous distincts.
    #[test]
    fn c21_concurrent_auto_ids_are_distinct() {
        let mut cfg = Config::default();
        cfg.engine.shards = 4;
        let e = Engine::start(cfg).unwrap();
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let e = e.clone();
                std::thread::spawn(move || (0..1500).map(|_| e.push(req(0)).unwrap()).collect::<Vec<_>>())
            })
            .collect();
        let mut all = std::collections::HashSet::new();
        for h in handles {
            for o in h.join().unwrap() {
                assert!(!o.duplicate);
                assert!(all.insert(o.job_id), "identifiant en double");
            }
        }
        assert_eq!(all.len(), 12_000);
    }
}

#[cfg(test)]
mod cmd_size_tests {
    use super::*;
    /// D193 : mesuré 112 octets / align 16 avant (c6bb34f) et après c3-c ; les variantes Exact ne doivent pas élargir toutes les commandes
    /// (la file de la mailbox est un `Vec<Cmd>`).
    #[test]
    fn cmd_size_does_not_grow_with_exact_variants() {
        assert_eq!(std::mem::size_of::<Cmd>(), 112);
        assert_eq!(std::mem::align_of::<Cmd>(), 16);
    }
}

/// C2.5-c1b (D416) : projection publique d'une réponse perdue après admission.
#[cfg(test)]
mod c25c_lost_response_tests {
    use super::*;

    fn engine1() -> Arc<Engine> {
        let mut cfg = solid_engine_core::config::Config::default();
        cfg.engine.shards = 1;
        Engine::start(cfg).unwrap()
    }

    /// Commande admise dont le callback est détruit sans envoi (thread non propriétaire) : `rx.recv()` échoue après admission.
    /// L'effet n'est pas établi : `Internal` indéterminé, jamais `ShuttingDown` ni `NotExecuted`.
    #[test]
    fn response_lost_after_admission_is_internal_indeterminate() {
        let e = engine1();
        let r: Result<Option<JobView>> = e.call(0, |reply| {
            drop(reply);
            Cmd::Get(1, Reply::new(|_| {}))
        });
        let err = r.expect_err("réponse perdue");
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(!err.is_not_executed());
        e.shutdown();
    }

    /// Contrôle : une non-admission prouvée ne devient jamais `Internal`.
    #[test]
    fn engine_shutdown_before_transfer_is_not_internal() {
        let e = engine1();
        e.shutdown();
        let err = e.try_claim_many(1, 1000, 1).expect_err("moteur arrêté");
        assert_ne!(err.code, ErrorCode::Internal);
    }

    /// D416 : perte de réponse après admission d'une commande à effet. L'appelant reçoit `Internal` indéterminé alors que l'effet
    /// EXISTE (oracle indépendant : `get`) : le classement « indéterminé » est donc nécessaire, « non exécuté » serait faux.
    /// Contrôle de non-admission : moteur arrêté avant le transfert -> `ShuttingDown` non exécuté ET effet absent après redémarrage
    /// sur le même répertoire (durabilité strict). Les compteurs de callbacks ne servent pas d'oracle.
    #[test]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh (G3-b2-R1, D1244)"]
    fn d416_lost_response_after_admission_effect_exists_and_non_admission_effect_absent() {
        let dir = std::env::temp_dir().join(format!("d416_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = solid_engine_core::config::Config::default();
        cfg.engine.shards = 1;
        cfg.storage.durability = solid_engine_core::config::Durability::Strict;
        cfg.storage.data_dir = Some(dir.to_string_lossy().into_owned());
        let req = |id: u128| PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: vec![], payload: vec![1] };
        let e = Engine::start(cfg.clone()).unwrap();
        let r: Result<AutoPush> = e.call(0, |reply| {
            drop(reply);
            Cmd::Push(req(11), false, Reply::new(|_| {}))
        });
        let Err(err) = r else { panic!("réponse perdue attendue") };
        assert_eq!((err.code, err.is_not_executed()), (ErrorCode::Internal, false));
        let t = Instant::now();
        while e.get(11).is_err() && t.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(e.get(11).is_ok(), "l'effet existe malgré l'erreur indéterminée");
        e.shutdown();
        let err = e.push(req(12)).expect_err("moteur arrêté");
        assert_eq!(err.code, ErrorCode::ShuttingDown);
        assert!(err.is_not_executed());
        drop(e);
        let e2 = Engine::start(cfg).unwrap();
        assert!(e2.get(11).is_ok(), "effet admis durable après redémarrage");
        assert!(matches!(e2.get(12), Err(ref x) if x.code == ErrorCode::NotFound), "non-admission : effet absent démontré");
        e2.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- C3 : annulation arbitrée par le shard, attentes bornées ----

    static C3_SERIAL: Mutex<()> = Mutex::new(());

    fn push1(e: &Engine, id: u128) {
        e.push(PushRequest { job_id: id, channel_id: 1, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: vec![], payload: vec![1] }).unwrap();
    }

    fn attempts(e: &Engine, id: u128) -> u32 {
        e.get(id).unwrap().attempts
    }

    /// Annulation acceptée avant réservation : aucune réservation, job intact (observé indépendamment par `get`).
    /// C4 / D469-D470 : extinction avec responsabilités en cours. 4 producteurs soumettent des lots asynchrones pendant que le
    /// moteur s'éteint. Oracle indépendant : chaque callback est appelé exactement une fois ; une réponse `Ok` implique que le job
    /// existe ; une erreur non exécutée n'a laissé aucun job ; une erreur indéterminée est tolérée (job présent ou non).
    #[test]
    fn c4_shutdown_with_inflight_batches_calls_every_callback_exactly_once() {
        let e = engine1();
        const PRODUCERS: u128 = 4;
        const PER: u128 = 150;
        let calls: Arc<Vec<AtomicUsize>> = Arc::new((0..PRODUCERS * PER).map(|_| AtomicUsize::new(0)).collect());
        let outcomes: Arc<Mutex<Vec<(u128, std::result::Result<(), (ErrorCode, bool)>)>>> = Default::default();
        let started = Arc::new(std::sync::Barrier::new(PRODUCERS as usize + 1));
        let mut hs = Vec::new();
        for p in 0..PRODUCERS {
            let (e, calls, outcomes, started) = (e.clone(), calls.clone(), outcomes.clone(), started.clone());
            hs.push(std::thread::spawn(move || {
                started.wait();
                for k in 0..PER {
                    let idx = p * PER + k;
                    let req = PushRequest { job_id: 5000 + idx, channel_id: 1, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: vec![], payload: vec![1] };
                    let (calls, outcomes) = (calls.clone(), outcomes.clone());
                    e.push_many_async(vec![req], move |rs| {
                        calls[idx as usize].fetch_add(1, Ordering::SeqCst);
                        let r = rs.into_iter().next().unwrap().map(|_| ()).map_err(|x| (x.code, x.is_not_executed()));
                        outcomes.lock().unwrap().push((idx, r));
                    });
                }
            }));
        }
        started.wait();
        e.shutdown();
        for h in hs {
            h.join().unwrap();
        }
        let t = Instant::now();
        while calls.iter().any(|c| c.load(Ordering::SeqCst) == 0) && t.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(5));
        }
        let lost: Vec<usize> = calls.iter().enumerate().filter(|(_, c)| c.load(Ordering::SeqCst) == 0).map(|(i, _)| i).collect();
        let twice = calls.iter().filter(|c| c.load(Ordering::SeqCst) > 1).count();
        let o = outcomes.lock().unwrap();
        let (ok, not_exec, indet) = (o.iter().filter(|x| x.1.is_ok()).count(), o.iter().filter(|x| matches!(x.1, Err((_, true)))).count(), o.iter().filter(|x| matches!(x.1, Err((_, false)))).count());
        println!("C4-SHUTDOWN soumis={} perdus={} doubles={twice} ok={ok} non_exécutés={not_exec} indéterminés={indet}", PRODUCERS * PER, lost.len());
        assert!(lost.is_empty(), "responsabilité admise perdue silencieusement : {lost:?}");
        assert_eq!(twice, 0, "callback appelé deux fois");
    }

    #[test]
    fn c3_gate_cancel_before_enter_refuses_every_entry() {
        let g = CancelGate::new();
        assert!(g.cancel());
        assert!(!g.cancel(), "idempotent");
        assert!(g.is_drained() && g.is_cancelled());
        for _ in 0..3 {
            assert!(!g.enter());
        }
        assert_eq!(g.engaged(), 0, "une entrée refusée n'engage rien");
    }

    #[test]
    fn c3_gate_published_engaged_drained_are_distinct() {
        let g = CancelGate::new();
        assert!(g.enter());
        assert!(g.cancel());
        assert!(g.is_cancelled(), "publiée");
        assert_eq!(g.engaged(), 1, "une opération engagée subsiste");
        assert!(!g.is_drained(), "pas drainée tant qu'une opération est engagée");
        assert!(!g.enter(), "aucune nouvelle entrée après publication");
        g.exit();
        assert!(g.is_drained());
        assert_eq!(g.engaged(), 0);
    }

    #[test]
    fn c3_gate_reservation_after_cancel_belongs_to_engaged_operation() {
        let g = CancelGate::new();
        let engaged = gated_in_turn(&Some(g.clone()), || {
            g.cancel();
            // La réservation matérielle suit ici la publication : elle a gagné l'arbitrage à l'entrée.
            assert!(g.is_cancelled() && !g.is_drained());
            Ok(7u8)
        });
        assert_eq!(engaged.unwrap(), 7, "la réservation engagée n'est pas révoquée");
        assert!(g.is_drained());
        assert!(matches!(gated_in_turn(&Some(g), || Ok(1u8)), Err(ref e) if e.is_not_executed()));
    }

    #[test]
    fn c3_gate_exceptional_exit_still_drains() {
        let g = CancelGate::new();
        let g2 = Some(g.clone());
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| gated_in_turn::<u8>(&g2, || panic!("boom"))));
        assert!(r.is_err());
        assert_eq!(g.engaged(), 0, "la sortie a eu lieu malgré la panique");
        g.cancel();
        assert!(g.is_drained());
    }

    #[test]
    fn c3_cancel_before_reservation_reserves_nothing() {
        let e = engine1();
        push1(&e, 1);
        let g = CancelGate::new();
        g.cancel();
        let err = e.try_claim_gated(1, 1000, Some(g.clone())).expect_err("annulée");
        assert!(err.is_not_executed());
        assert_eq!(attempts(&e, 1), 0);
        assert!(g.is_drained(), "annulation publiée et drainée (compteur global non utilisé : partagé entre tests parallèles)");
        e.shutdown();
    }

    /// Réservation avant annulation : la réservation réalisée est préservée ; l'annulation ne la révoque pas (D441).
    #[test]
    fn c3_reservation_before_cancel_is_preserved() {
        let e = engine1();
        push1(&e, 1);
        let g = CancelGate::new();
        let job = e.try_claim_gated(1, 1000, Some(g.clone())).unwrap().expect("réservé");
        assert!(g.cancel());
        assert_eq!(attempts(&e, job.job_id), 1);
        assert!(!g.cancel(), "idempotente");
        e.shutdown();
    }

    /// Course concurrente : issue exclusive (Ok réservé XOR Err non exécutée, jamais les deux) et, si l'annulation a
    /// retourné avant le début de la tentative, la tentative échoue toujours.
    #[test]
    fn c3_cancel_race_is_exclusive() {
        let e = engine1();
        let (mut won, mut lost) = (0, 0);
        for i in 1..=300u128 {
            push1(&e, i);
            let g = CancelGate::new();
            let (e2, g2) = (e.clone(), g.clone());
            let bar = Arc::new(std::sync::Barrier::new(2));
            let b2 = bar.clone();
            let t = std::thread::spawn(move || {
                b2.wait();
                e2.try_claim_gated(1, 60_000, Some(g2))
            });
            bar.wait();
            let spin = Instant::now() + Duration::from_micros((i as u64 % 40) * 3);
            while Instant::now() < spin {
                std::hint::spin_loop();
            }
            g.cancel();
            match t.join().unwrap() {
                Ok(Some(job)) => {
                    won += 1;
                    assert_eq!(attempts(&e, job.job_id), 1);
                    e.ack(Reservation { job_id: job.job_id, reservation_id: job.reservation_id, fencing_token: job.fencing_token }).unwrap();
                }
                Err(err) => {
                    lost += 1;
                    assert!(err.is_not_executed());
                    assert_eq!(attempts(&e, i), 0, "annulation gagnante : aucune réservation");
                    let j = e.try_claim(1, 60_000).unwrap().expect("job intact");
                    e.ack(Reservation { job_id: j.job_id, reservation_id: j.reservation_id, fencing_token: j.fencing_token }).unwrap();
                }
                other => panic!("issue inattendue : {other:?}"),
            }
            let late = CancelGate::new();
            late.cancel();
            push1(&e, 10_000 + i);
            assert!(e.try_claim_gated(1, 60_000, Some(late)).is_err(), "après annulation : jamais de réservation");
            let j = e.try_claim(1, 60_000).unwrap().unwrap();
            e.ack(Reservation { job_id: j.job_id, reservation_id: j.reservation_id, fencing_token: j.fencing_token }).unwrap();
        }
        println!("C3-RACE réservation_gagnante={won} annulation_gagnante={lost}");
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn engine2_with_jobs() -> Arc<Engine> {
        let mut cfg = solid_engine_core::config::Config::default();
        cfg.engine.shards = 2;
        let e = Engine::start(cfg).unwrap();
        for id in 1..=64u128 {
            push1(&e, id);
        }
        e
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn claim_cmd(g: &Arc<CancelGate>) -> (Cmd, std::sync::mpsc::Receiver<Result<Option<ClaimedJob>>>) {
        let (tx, rx) = std::sync::mpsc::channel();
        let reply = Reply::new(move |r| {
            let _ = tx.send(r);
        });
        (Cmd::Claim { channel_id: 1, lease_ms: 60_000, gate: Some(g.clone()), reply }, rx)
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn total_attempts(e: &Engine) -> u32 {
        (1..=64u128).map(|id| attempts(e, id)).sum()
    }

    /// D482 : même porte sur deux shards. S0 : engagement avant publication -> réservation préservée. S1 : commande TRANSFÉRÉE
    /// (try_send accepté, donc admission causalement antérieure à l'annulation) mais exécutée après publication -> entrée refusée, aucune
    /// réservation. Oracle indépendant : somme des tentatives (`get`) = 1 ; pas de révocation rétroactive de S0.
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn c3_multishard_transferred_before_cancel_engaged_after_publication_is_refused() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let g = CancelGate::new();
        let (c0, rx0) = claim_cmd(&g);
        assert!(e.shards[0].try_send(c0).is_ok());
        let j0 = rx0.recv_timeout(Duration::from_secs(5)).unwrap().unwrap().expect("S0 réserve avant publication");
        let stall = e.stall_shard(1);
        stall.wait_started();
        let (c1, rx1) = claim_cmd(&g);
        assert!(e.shards[1].try_send(c1).is_ok(), "transfert accepté avant l'annulation");
        assert!(g.cancel(), "publication après le transfert");
        assert_eq!(g.engaged(), 0);
        stall.release();
        let r1 = rx1.recv_timeout(Duration::from_secs(5)).expect("réponse unique");
        assert!(r1.expect_err("entrée refusée après publication").is_not_executed());
        assert_eq!(attempts(&e, j0.job_id), 1, "la réservation engagée avant publication n'est pas révoquée");
        assert_eq!(total_attempts(&e), 1, "aucune réservation sur S1");
        assert!(g.is_drained());
        e.shutdown();
    }

    /// D483 : l'annulation est un `fetch_or` indépendant des files : publiable quand la file d'un shard est saturée (`Overloaded`).
    /// Les obligations déjà transférées dans la file saturée sont refusées à l'exécution ; la commande refusée à l'admission reste
    /// non exécutée ; aucune capacité d'attente n'est consommée. Hypothèse de progression : le shard finit par se débloquer.
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    fn c3_cancel_publishable_while_shard_queue_saturated() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let g = CancelGate::new();
        let stall = e.stall_shard(1);
        stall.wait_started();
        let mut queued = Vec::new();
        loop {
            let (c, rx) = claim_cmd(&g);
            match e.shards[1].try_send(c) {
                Ok(()) => queued.push(rx),
                Err(TrySendError::Full(c)) => {
                    let err = EngineError::not_executed(ErrorCode::Overloaded, "shard mailbox is full");
                    refuse_cmd(c, &err);
                    break;
                }
                Err(_) => panic!("file déconnectée"),
            }
            assert!(queued.len() < 1_000_000, "saturation non atteinte");
        }
        let n = queued.len();
        assert!(g.cancel(), "publication possible file saturée");
        assert!(g.is_cancelled() && g.is_drained());
        let sat = e.try_claim_gated(1, 60_000, Some(g.clone())).expect_err("annulée : refus d'entrée");
        assert!(sat.is_not_executed());
        assert_eq!(wait_threads_in_use(), 0, "aucune capacité d'attente consommée");
        stall.release();
        for rx in queued {
            let r = rx.recv_timeout(Duration::from_secs(10)).expect("une réponse par obligation transférée");
            assert!(r.expect_err("refusée à l'exécution").is_not_executed());
        }
        assert_eq!(total_attempts(&e), 0, "aucune réservation malgré {n} obligations transférées");
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn dispatch_cmd(g: &Arc<CancelGate>) -> (Cmd, std::sync::mpsc::Receiver<Result<Vec<solid_engine_protocol::DispatchBody>>>) {
        let (tx, rx) = std::sync::mpsc::channel();
        let reply = Reply::new(move |r| {
            let _ = tx.send(r);
        });
        (Cmd::ClaimDispatch { channel_id: 1, lease_ms: 60_000, max: 4, budget: usize::MAX, sent: Instant::now(), gate: Some(g.clone()), reply }, rx)
    }

    /// HG-1 (C2.5-d) : le dispatcher Hyperlane classique est arbitré par la porte de son abonnement. Ordre 1 : engagement avant publication
    /// sur S0 -> réservation préservée. Ordre 2 : obligation transférée sur S1 avant la publication, exécutée après -> aucune réservation.
    /// Oracle indépendant : somme des tentatives (`get`).
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn hg1_dispatch_transferred_before_stop_refused_engaged_before_preserved() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let g = CancelGate::new();
        let (c0, rx0) = dispatch_cmd(&g);
        assert!(e.shards[0].try_send(c0).is_ok());
        let b0 = rx0.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let n0: usize = b0.iter().map(|b| b.count()).sum();
        assert!(n0 > 0, "S0 réserve avant publication");
        let stall = e.stall_shard(1);
        stall.wait_started();
        let (c1, rx1) = dispatch_cmd(&g);
        assert!(e.shards[1].try_send(c1).is_ok());
        assert!(g.cancel());
        stall.release();
        let r1 = rx1.recv_timeout(Duration::from_secs(5)).expect("réponse unique");
        assert!(matches!(&r1, Err(x) if x.is_not_executed()), "refusée après publication");
        assert_eq!(total_attempts(&e) as usize, n0, "seule la réservation engagée avant publication existe");
        e.shutdown();
    }

    /// HG-3 (C2.5-d) : réservation distante des abonnements du réacteur. Obligation transférée (try_send accepté) avant la fermeture de la
    /// connexion, exécutée après la publication : refusée, aucune réservation (oracle : tentatives par `get`). Sans porte, elle
    /// réserverait pour une connexion déjà fermée.
    #[test]
    #[cfg(feature = "snapshot-fault-injection")]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn hg3_remote_claim_transferred_before_close_is_refused() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine2_with_jobs();
        let (s0, s1) = (e.stall_shard(0), e.stall_shard(1));
        s0.wait_started();
        s1.wait_started();
        let g = CancelGate::new();
        let (tx, rx) = std::sync::mpsc::channel();
        e.claim_many_async_gated(1, 60_000, 8, usize::MAX, Some(g.clone()), move |r, held| {
            let _ = tx.send((r.map(|v| v.len()), held));
        });
        assert!(g.cancel(), "fermeture de la connexion après le transfert");
        s0.release();
        s1.release();
        let (r, _held) = rx.recv_timeout(Duration::from_secs(5)).expect("callback unique");
        assert!(matches!(&r, Err(x) if x.is_not_executed()), "refusée : {r:?}");
        assert_eq!(total_attempts(&e), 0, "aucune réservation pour une connexion fermée");
        e.shutdown();
    }

    /// HG-1 : un job poussé APRÈS la publication de l'arrêt n'est jamais réservé par la boucle d'attente du dispatcher.
    /// Sans la porte, la boucle (jusqu'à `wait_ms`) réserverait ce job après fermeture.
    #[test]
    #[ignore = "environnement du processus (SOLID_ENGINE_REACTOR_DIRECT) : exécuter seul via scripts/run_isolated_lib_tests.sh"]
    fn hg1_dispatch_stream_never_reserves_after_stop() {
        let _s = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine1();
        let g = CancelGate::new();
        let (e2, g2) = (e.clone(), g.clone());
        let t = std::thread::spawn(move || e2.claim_dispatch_stream_gated(1, 60_000, 4, usize::MAX, 30_000, Some(g2)));
        std::thread::sleep(Duration::from_millis(150));
        assert!(g.cancel());
        push1(&e, 1);
        let r = t.join().unwrap();
        assert!(matches!(&r, Err(x) if x.is_not_executed()), "arrêtée");
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(attempts(&e, 1), 0, "aucune réservation après arrêt");
        e.shutdown();
    }

    /// F-1 sans réseau : une attente bloquée est libérée par l'annulation, puis un job poussé ensuite n'est jamais réservé.
    #[test]
    fn c3_blocked_wait_released_and_no_ghost_reservation() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine1();
        let gate = CancelGate::new();
        let (tx, rx) = std::sync::mpsc::channel();
        e.spawn_claim_wait(1, 60_000, 30_000, gate.clone(), move |r| {
            let _ = tx.send(r);
        });
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(wait_threads_in_use(), 1);
        gate.cancel();
        let r = rx.recv_timeout(Duration::from_secs(5)).expect("thread d'attente libéré");
        assert!(r.expect_err("annulée").is_not_executed());
        push1(&e, 1);
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(attempts(&e, 1), 0, "aucune réservation fantôme");
        assert_eq!(wait_threads_in_use(), 0);
        e.shutdown();
    }

    /// Saturation des attentes : refus `Overloaded` non exécuté, sans thread créé ; la capacité est restituée.
    #[test]
    fn c3_spawn_wait_releases_capacity_once_and_calls_done_once() {
        let e = Engine::start(Config::default()).unwrap();
        let base = wait_threads_in_use();
        let (tx, rx) = std::sync::mpsc::channel();
        let calls = Arc::new(AtomicUsize::new(0));
        let c2 = calls.clone();
        e.spawn_wait(&CancelGate::new(), |_| Ok(5u8), move |r| {
            c2.fetch_add(1, Ordering::SeqCst);
            tx.send(r.unwrap()).unwrap();
        });
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 5);
        let t = Instant::now();
        while wait_threads_in_use() != base && t.elapsed() < Duration::from_secs(5) {
            std::thread::yield_now();
        }
        assert_eq!(wait_threads_in_use(), base, "capacité restituée");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Saturation : refus typé non exécuté, `done` appelé une fois, aucune capacité consommée ni restituée.
        let held: Vec<_> = (0..MAX_WAIT_THREADS - base).map(|_| WaitSlot::acquire().unwrap()).collect();
        let refused = Arc::new(AtomicUsize::new(0));
        let r2 = refused.clone();
        e.spawn_wait(&CancelGate::new(), |_| Ok(1u8), move |r| {
            assert!(matches!(r, Err(ref x) if x.is_not_executed() && x.code == ErrorCode::Overloaded));
            r2.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(refused.load(Ordering::SeqCst), 1);
        drop(held);
        assert_eq!(wait_threads_in_use(), base, "aucune fuite après refus");
        e.shutdown();
    }

    /// D484 : échec de création du thread d'attente (injecté) : `done` appelé une fois avec un refus non exécuté, capacité restituée une fois.
    #[test]
    fn c3_spawn_wait_failure_returns_capacity_and_calls_done_once() {
        let e = Engine::start(Config::default()).unwrap();
        let base = wait_threads_in_use();
        FAIL_WAIT_SPAWN.with(|f| f.set(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let c2 = calls.clone();
        e.spawn_wait(&CancelGate::new(), |_| Ok(1u8), move |r| {
            assert!(matches!(r, Err(ref x) if x.is_not_executed() && x.code == ErrorCode::Overloaded));
            c2.fetch_add(1, Ordering::SeqCst);
        });
        FAIL_WAIT_SPAWN.with(|f| f.set(false));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(wait_threads_in_use(), base, "capacité restituée une seule fois");
        e.shutdown();
    }

    /// Remet les plafonds nominaux à la sortie, même sur échec.
    #[cfg(feature = "snapshot-fault-injection")]
    struct LimitsReset;
    #[cfg(feature = "snapshot-fault-injection")]
    impl Drop for LimitsReset {
        fn drop(&mut self) {
            fault::WAIT_LIMIT_OVERRIDE.store(usize::MAX, Ordering::SeqCst);
            fault::CONN_WAIT_LIMIT_OVERRIDE.store(usize::MAX, Ordering::SeqCst);
            TAIL_HOLD.store(false, Ordering::SeqCst);
            TLS_HOLD.store(false, Ordering::SeqCst);
            TLS_ONE.store(3, Ordering::SeqCst);
        }
    }

    /// D990 : oracle local direct (`temp_threads`, indépendant de `refus_local`) : frontières exactes, aucune double attribution,
    /// retour à l'état antérieur après un refus local puis un refus global.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_local_quota_is_observed_directly() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let base = wait_threads_in_use();
        let gate = CancelGate::new();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(4, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 100, Ordering::SeqCst);
        let mut held = Vec::new();
        for i in 1..=4 {
            held.push(TempSlot::acquire(&gate).expect("sous le quota"));
            assert_eq!((gate.temp_threads(), wait_threads_in_use()), (i, base + i), "attribution exacte, une seule fois");
        }
        assert!(matches!(TempSlot::acquire(&gate), Err(m) if m.contains("on this connection")));
        assert_eq!((gate.temp_threads(), wait_threads_in_use()), (4, base + 4), "un refus local ne laisse rien d'acquis");
        held.pop();
        assert_eq!((gate.temp_threads(), wait_threads_in_use()), (3, base + 3), "restitution exacte, locale et globale");
        held.push(TempSlot::acquire(&gate).expect("reprise après restitution"));
        assert_eq!(gate.temp_threads(), 4);
        // Refus global : la capacité locale prise en premier est restituée.
        let other = CancelGate::new();
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        assert!(matches!(TempSlot::acquire(&other), Err(m) if m == "too many blocked waits"));
        assert_eq!((other.temp_threads(), wait_threads_in_use()), (0, base + 4), "refus global : local restitué");
        drop(held);
        assert_eq!((gate.temp_threads(), wait_threads_in_use()), (0, base));
    }

    /// D991 / D992 : l'acquisition précède la tentative de `spawn` ; un refus n'en tente aucune ; un échec de `spawn` restitue exactement
    /// une fois les capacités locale et globale et n'exécute pas le travail.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_acquisition_precedes_spawn_and_spawn_failure_restores_both() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        let base = wait_threads_in_use();
        let gate = CancelGate::new();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(1, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 10, Ordering::SeqCst);
        let t0 = SPAWN_TRACE.with(|t| (t.0.get(), t.1.get()));
        let (release, hold) = std::sync::mpsc::channel::<()>();
        e.spawn_wait(&gate, move |_| { let _ = hold.recv(); Ok(1u8) }, |_| {});
        assert_eq!(gate.temp_threads(), 1);
        let refused = Arc::new(AtomicUsize::new(0));
        let r2 = refused.clone();
        e.spawn_wait(&gate, |_| Ok(1u8), move |r| {
            assert!(matches!(r, Err(ref x) if x.is_not_executed()));
            r2.fetch_add(1, Ordering::SeqCst);
        });
        let t1 = SPAWN_TRACE.with(|t| (t.0.get(), t.1.get()));
        assert_eq!(refused.load(Ordering::SeqCst), 1);
        assert_eq!((t1.0 - t0.0, t1.1 - t0.1), (1, 0), "refus : aucune tentative de spawn ; tentative admise : capacité déjà détenue");
        // Échec de création : les deux capacités sont restituées une fois, le travail n'est pas exécuté.
        drop(release);
        let t = Instant::now();
        while (gate.temp_threads() != 0 || wait_threads_in_use() != base) && t.elapsed() < Duration::from_secs(5) {
            std::thread::yield_now();
        }
        assert_eq!((gate.temp_threads(), wait_threads_in_use()), (0, base));
        let (acq, rel) = (fault::TEMP_ACQUIRED.load(Ordering::SeqCst), fault::TEMP_RELEASED.load(Ordering::SeqCst));
        let ran = Arc::new(AtomicUsize::new(0));
        let (ran2, done_n) = (ran.clone(), Arc::new(AtomicUsize::new(0)));
        let dn = done_n.clone();
        FAIL_WAIT_SPAWN.with(|f| f.set(true));
        e.spawn_wait(&gate, move |_| { ran2.fetch_add(1, Ordering::SeqCst); Ok(1u8) }, move |r| {
            assert!(matches!(r, Err(ref x) if x.is_not_executed()));
            dn.fetch_add(1, Ordering::SeqCst);
        });
        FAIL_WAIT_SPAWN.with(|f| f.set(false));
        assert_eq!((ran.load(Ordering::SeqCst), done_n.load(Ordering::SeqCst)), (0, 1));
        assert_eq!((gate.temp_threads(), wait_threads_in_use()), (0, base), "restitution unique, locale et globale");
        assert_eq!((fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq, fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel), (1, 1));
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    fn wait_until(what: &str, secs: u64, mut c: impl FnMut() -> bool) {
        let t = Instant::now();
        while !c() {
            assert!(t.elapsed() < Duration::from_secs(secs), "délai dépassé : {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// D1013 : les threads sont retenus après la fin du travail, avant leur terminaison (retenue dans la fermeture, ou dans les
    /// destructeurs de variables locales au thread, donc après `is_finished`). Les capacités restent engagées jusqu'au `join` :
    /// aucune admission hors plafond, threads OS vivants dans la borne, reprise après terminaison observée, restitution exacte.
    #[cfg(feature = "snapshot-fault-injection")]
    fn termination_case(tls: bool) {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        // Le collecteur (thread permanent, comptabilisé à part) est créé avant la mesure.
        let warm = CancelGate::new();
        e.spawn_wait(&warm, |_| Ok(0u8), |_| {});
        let base = wait_threads_in_use();
        wait_until("échauffement restitué", 5, || wait_threads_in_use() == base.saturating_sub(1).max(0) || wait_threads_in_use() == 0);
        let base = wait_threads_in_use();
        let (a, b, c) = (CancelGate::new(), CancelGate::new(), CancelGate::new());
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(3, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        let hold = if tls { &TLS_HOLD } else { &TAIL_HOLD };
        let alive = if tls { &TLS_ALIVE } else { &TEMP_ALIVE };
        let alive0 = alive.load(Ordering::SeqCst);
        let os0 = os_threads();
        let (acq0, rel0, join0) = (fault::TEMP_ACQUIRED.load(Ordering::SeqCst), fault::TEMP_RELEASED.load(Ordering::SeqCst), fault::TEMP_JOINED.load(Ordering::SeqCst));
        hold.store(true, Ordering::SeqCst);
        let delivered = Arc::new(AtomicUsize::new(0));
        let spawn = |g: &Arc<CancelGate>| {
            let d = delivered.clone();
            let refused = Arc::new(Mutex::new(None::<String>));
            let r2 = refused.clone();
            e.spawn_wait(g, |_| Ok(1u8), move |r| match r {
                Ok(_) => {
                    d.fetch_add(1, Ordering::SeqCst);
                }
                Err(x) => *r2.lock().unwrap() = Some(x.to_string()),
            });
            refused
        };
        for _ in 0..3 {
            assert!(spawn(&a).lock().unwrap().is_none());
        }
        assert!(spawn(&b).lock().unwrap().is_none(), "connexion indépendante admise pendant la saturation locale de A");
        wait_until("réponses livrées avant la terminaison", 5, || delivered.load(Ordering::SeqCst) == 4);
        wait_until("threads retenus", 5, || alive.load(Ordering::SeqCst) - alive0 == 4);
        let t0 = SPAWN_TRACE.with(|t| t.0.get());
        let (ra, rc) = (spawn(&a), spawn(&c));
        assert!(ra.lock().unwrap().as_deref().is_some_and(|m| m.contains("on this connection")), "saturation locale de A");
        assert!(rc.lock().unwrap().as_deref().is_some_and(|m| m.contains("too many blocked waits")), "saturation globale");
        assert_eq!(SPAWN_TRACE.with(|t| t.0.get()), t0, "aucune création hors plafond");
        std::thread::sleep(Duration::from_millis(150));
        // Le travail et `done` sont terminés, les threads vivent encore : toutes les capacités restent engagées, sans réattribution.
        assert_eq!((a.temp_threads(), b.temp_threads(), c.temp_threads(), wait_threads_in_use()), (3, 1, 0, base + 4));
        assert_eq!(fault::TEMP_RELEASED.load(Ordering::SeqCst), rel0, "aucune restitution avant terminaison");
        let os_delta = os_threads().zip(os0).map(|(x, y)| x as i64 - y as i64);
        println!("TERMINAISON-B mode={} global_engagé={} locaux=(A:{},B:{},C:{}) plafond=4 threads_vivants_famille={} threads_os_delta={os_delta:?} livrés={}", if tls { "tls" } else { "fermeture" }, wait_threads_in_use() - base, a.temp_threads(), b.temp_threads(), c.temp_threads(), alive.load(Ordering::SeqCst) - alive0, delivered.load(Ordering::SeqCst));
        assert!(os_delta.is_none_or(|d| d <= 4), "threads OS vivants dans le plafond de capacités");
        hold.store(false, Ordering::SeqCst);
        wait_until("restitution après terminaison observée", 5, || wait_threads_in_use() == base);
        assert_eq!((a.temp_threads(), b.temp_threads()), (0, 0));
        assert_eq!(fault::TEMP_JOINED.load(Ordering::SeqCst) - join0, 4, "un join réussi par thread");
        assert_eq!((fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0, fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0), (4, 4));
        assert!(spawn(&c).lock().unwrap().is_none(), "reprise après terminaison observée");
        wait_until("reprise terminée", 5, || wait_threads_in_use() == base);
        e.shutdown();
    }

    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_termination_window_closure_hold() {
        termination_case(false);
    }

    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_termination_window_tls_hold() {
        termination_case(true);
    }

    /// D1026 (R-TJ-1) : un thread retenu dans ses destructeurs TLS (fermeture finie, `is_finished` vrai, `join` bloquant) est
    /// collecté en premier ; deux autres threads sont effectivement terminés. Observé et documenté : sa capacité reste engagée (sûreté),
    /// les restitutions des autres sont retardées derrière le `join` bloqué (limite de progression, non exigée), les chemins
    /// indépendants (admission sans saturation, opérations du moteur) progressent ; reprise complète après libération.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_blocked_collector_isolation() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        e.spawn_wait(&CancelGate::new(), |_| Ok(0u8), |_| {});
        wait_until("échauffement", 5, || wait_threads_in_use() == 0);
        let base = wait_threads_in_use();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(4, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        let (a, b, c) = (CancelGate::new(), CancelGate::new(), CancelGate::new());
        let (acq0, rel0, join0) = (fault::TEMP_ACQUIRED.load(Ordering::SeqCst), fault::TEMP_RELEASED.load(Ordering::SeqCst), fault::TEMP_JOINED.load(Ordering::SeqCst));
        let os0 = os_threads();
        let delivered = Arc::new(AtomicUsize::new(0));
        let go = |g: &Arc<CancelGate>| {
            let d = delivered.clone();
            e.spawn_wait(g, |_| Ok(1u8), move |r| {
                if r.is_ok() {
                    d.fetch_add(1, Ordering::SeqCst);
                }
            });
        };
        TLS_ONE.store(1, Ordering::SeqCst);
        go(&a);
        wait_until("thread retenu armé", 5, || TLS_ONE.load(Ordering::SeqCst) == 2);
        go(&b);
        go(&b);
        wait_until("réponses", 5, || delivered.load(Ordering::SeqCst) == 3);
        std::thread::sleep(Duration::from_millis(300));
        let (la, lb, g) = (a.temp_threads(), b.temp_threads(), wait_threads_in_use() - base);
        let os_delta = os_threads().zip(os0).map(|(x, y)| x as i64 - y as i64);
        println!("COLLECTEUR-BLOQUÉ retenu(A)={la} terminés_non_restitués(B)={lb} global_engagé={g} threads_os_delta={os_delta:?} joins={}", fault::TEMP_JOINED.load(Ordering::SeqCst) - join0);
        assert_eq!(la, 1, "la capacité du thread retenu n'est jamais restituée avant sa terminaison");
        assert!(os_delta.is_none_or(|d| d <= 1), "seul le thread retenu est vivant");
        // Chemins indépendants : admission d'une nouvelle attente (plafond non saturé) et opération du moteur.
        go(&c);
        wait_until("nouvelle attente servie pendant le blocage", 5, || delivered.load(Ordering::SeqCst) == 4);
        // Le mode direct n'autorise pas cet appel depuis un thread de test (famille des échecs directs historiques) : couvert par TB1/TB2.
        assert!(std::env::var_os("SOLID_ENGINE_REACTOR_DIRECT").is_some() || e.stats(None).is_ok(), "opération sans thread servie");
        assert_eq!(wait_threads_in_use() - base, g + 1);
        TLS_ONE.store(3, Ordering::SeqCst);
        wait_until("reprise après libération", 5, || wait_threads_in_use() == base && a.temp_threads() + b.temp_threads() + c.temp_threads() == 0);
        assert_eq!(fault::TEMP_JOINED.load(Ordering::SeqCst) - join0, 4);
        assert_eq!((fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0, fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0), (4, 4));
        TLS_ONE.store(0, Ordering::SeqCst);
        e.shutdown();
    }

    /// D1029 (R-TJ-2) : à lancer SEUL (le collecteur reste mort pour le processus). (1) transfert impossible (injection) puis
    /// (2) panique réelle du collecteur avec deux porteurs vivants : dette bornée et comptée, capacités jamais restituées ni
    /// réattribuées, aucune nouvelle création, opérations indépendantes servies, arrêt du moteur sans interblocage.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "tue le collecteur du processus : exécuter seul (tjfinal_)"]
    fn tjfinal_transfer_failure_and_dead_collector_debt() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        e.spawn_wait(&CancelGate::new(), |_| Ok(0u8), |_| {});
        wait_until("échauffement", 5, || wait_threads_in_use() == 0);
        let base = wait_threads_in_use();
        assert_eq!(temp_termination_debt(), 0);
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(4, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 4, Ordering::SeqCst);
        let g = CancelGate::new();
        let delivered = Arc::new(AtomicUsize::new(0));
        let go = |g: &Arc<CancelGate>| {
            let d = delivered.clone();
            e.spawn_wait(g, |_| Ok(1u8), move |r| {
                if r.is_ok() {
                    d.fetch_add(1, Ordering::SeqCst);
                }
            });
        };
        let (acq0, rel0, join0) = (fault::TEMP_ACQUIRED.load(Ordering::SeqCst), fault::TEMP_RELEASED.load(Ordering::SeqCst), fault::TEMP_JOINED.load(Ordering::SeqCst));
        // (1) Transfert impossible : thread créé et retenu vivant, porteur oublié et compté.
        TAIL_HOLD.store(true, Ordering::SeqCst);
        FAIL_TRANSFER.with(|f| f.set(true));
        go(&g);
        FAIL_TRANSFER.with(|f| f.set(false));
        wait_until("réponse sans collecteur", 5, || delivered.load(Ordering::SeqCst) == 1);
        assert_eq!((temp_termination_debt(), g.temp_threads(), wait_threads_in_use() - base), (1, 1, 1));
        // (2) Deux porteurs vivants chez le collecteur, puis panique réelle du collecteur.
        go(&g);
        go(&g);
        wait_until("porteurs transférés", 5, || delivered.load(Ordering::SeqCst) == 3);
        std::thread::sleep(Duration::from_millis(150));
        fault::REAPER_PANIC.store(true, Ordering::SeqCst);
        go(&g); // réveille le collecteur (indice de fin ou soumission)
        wait_until("dette après panique", 5, || temp_termination_debt() >= 3);
        wait_until("quatrième réponse", 5, || delivered.load(Ordering::SeqCst) == 4);
        TAIL_HOLD.store(false, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(300));
        let debt = temp_termination_debt();
        println!("DETTE-TERMINAISON dette={debt} global_engagé={} local={} acq={} rest={} joins={} collecteur_mort={}", wait_threads_in_use() - base, g.temp_threads(), fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0, fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0, fault::TEMP_JOINED.load(Ordering::SeqCst) - join0, REAPER_DEAD.load(Ordering::SeqCst));
        assert!(REAPER_DEAD.load(Ordering::SeqCst));
        // Même après la terminaison des threads : jamais restitué ni réattribué, compté exactement.
        assert_eq!((g.temp_threads(), wait_threads_in_use() - base), (debt, debt), "capacités conservées = dette");
        assert_eq!(fault::TEMP_RELEASED.load(Ordering::SeqCst), rel0, "aucune restitution");
        // Plus aucune admission ni création : refus explicite, non exécuté ; la dette ne croît plus.
        let t0 = SPAWN_TRACE.with(|t| t.0.get());
        // Plafonds élargis : seul le contrôle de vivacité du collecteur peut refuser (témoin discriminant).
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(64, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 64, Ordering::SeqCst);
        let refused = Arc::new(Mutex::new(None::<String>));
        let r2 = refused.clone();
        e.spawn_wait(&CancelGate::new(), |_| Ok(1u8), move |r| *r2.lock().unwrap() = Some(r.err().map(|x| x.to_string()).unwrap_or_default()));
        assert!(refused.lock().unwrap().as_deref().is_some_and(|m| m.contains("thread collector")), "refus par collecteur mort, synchrone");
        assert_eq!((SPAWN_TRACE.with(|t| t.0.get()), temp_termination_debt()), (t0, debt));
        // Le mode direct n'autorise pas cet appel depuis un thread de test (famille des échecs directs historiques) : couvert par TB1/TB2.
        assert!(std::env::var_os("SOLID_ENGINE_REACTOR_DIRECT").is_some() || e.stats(None).is_ok(), "opération sans thread servie");
        e.shutdown();
        assert_eq!(wait_threads_in_use() - base, debt, "l'arrêt du moteur ne restitue pas la dette");
        // Nettoyage de test uniquement : la dette est un état définitif du processus, ramené ici pour ne pas fausser les autres témoins.
        WAIT_THREADS.fetch_sub(debt, Ordering::SeqCst);
    }

    /// D1014 : panique du thread (capacité restituée après `join`, réponse indéterminée), puis disparition de la connexion et arrêt
    /// du moteur pendant que des threads sont encore vivants : capacités conservées, aucun interblocage, restitution exacte.
    #[cfg(feature = "snapshot-fault-injection")]
    #[test]
    #[ignore = "modifie des plafonds globaux : exécuter seul avec --ignored --test-threads=1"]
    fn p4c2_join_panic_owner_death_and_shutdown() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let _r = LimitsReset;
        let e = engine1();
        e.spawn_wait(&CancelGate::new(), |_| Ok(0u8), |_| {});
        wait_until("échauffement", 5, || wait_threads_in_use() == 0);
        let base = wait_threads_in_use();
        fault::CONN_WAIT_LIMIT_OVERRIDE.store(3, Ordering::SeqCst);
        fault::WAIT_LIMIT_OVERRIDE.store(base + 3, Ordering::SeqCst);
        let join0 = fault::TEMP_JOINED.load(Ordering::SeqCst);
        let (acq0, rel0) = (fault::TEMP_ACQUIRED.load(Ordering::SeqCst), fault::TEMP_RELEASED.load(Ordering::SeqCst));
        // Panique.
        let gate = CancelGate::new();
        fault::TEMP_THREAD_PANIC.store(true, Ordering::SeqCst);
        let got = Arc::new(Mutex::new(None::<ErrorCode>));
        let g2 = got.clone();
        e.spawn_wait(&gate, |_| Ok(1u8), move |r| *g2.lock().unwrap() = r.err().map(|x| x.code));
        wait_until("réponse de panique", 5, || got.lock().unwrap().is_some());
        assert_eq!(*got.lock().unwrap(), Some(ErrorCode::Internal));
        wait_until("restitution après panique", 5, || wait_threads_in_use() == base && gate.temp_threads() == 0);
        assert_eq!(fault::TEMP_JOINED.load(Ordering::SeqCst) - join0, 1);
        // Disparition de la connexion et arrêt du moteur, threads retenus.
        TAIL_HOLD.store(true, Ordering::SeqCst);
        let weak = Arc::downgrade(&gate);
        for _ in 0..3 {
            e.spawn_wait(&gate, |_| Ok(1u8), |_| {});
        }
        wait_until("threads retenus", 5, || TEMP_ALIVE.load(Ordering::SeqCst) >= 3);
        drop(gate);
        assert!(weak.upgrade().is_some_and(|g| g.temp_threads() == 3), "le porteur de terminaison conserve la porte et le quota local");
        e.shutdown();
        assert_eq!(wait_threads_in_use(), base + 3, "l'arrêt du moteur ne restitue rien avant la terminaison");
        TAIL_HOLD.store(false, Ordering::SeqCst);
        wait_until("restitution après arrêt", 5, || wait_threads_in_use() == base);
        wait_until("porte libérée", 5, || weak.upgrade().is_none());
        assert_eq!((fault::TEMP_ACQUIRED.load(Ordering::SeqCst) - acq0, fault::TEMP_RELEASED.load(Ordering::SeqCst) - rel0), (4, 4));
    }

    /// Nombre de threads OS du processus (Linux seulement).
    #[cfg(feature = "snapshot-fault-injection")]
    fn os_threads() -> Option<usize> {
        std::fs::read_dir("/proc/self/task").ok().map(|d| d.count())
    }

    #[test]
    fn c3_wait_capacity_is_bounded() {
        let _g = C3_SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let e = engine1();
        let held: Vec<_> = (0..MAX_WAIT_THREADS).map(|_| WaitSlot::acquire().expect("capacité")).collect();
        assert!(WaitSlot::acquire().is_none());
        let (tx, rx) = std::sync::mpsc::channel();
        e.spawn_claim_wait(1, 1000, 1000, CancelGate::new(), move |r| {
            let _ = tx.send(r);
        });
        let err = rx.recv_timeout(Duration::from_secs(1)).unwrap().expect_err("refusée");
        assert_eq!(err.code, ErrorCode::Overloaded);
        assert!(err.is_not_executed());
        drop(held);
        assert_eq!(wait_threads_in_use(), 0);
        e.shutdown();
    }
}
