//! Réacteur TCP expérimental (Linux, `SOLID_ENGINE_REACTORS=N`) : N threads multiplexent toutes les
//! connexions avec epoll, à la place d'un thread lecteur et d'un thread écrivain par connexion.
//! Même protocole, mêmes shards, même sémantique ; les callbacks des shards déposent leurs réponses
//! dans une file par réacteur, réveillé par un eventfd seulement quand la file était vide.
//! Limites du prototype : pas de délai d'inactivité, requêtes rares traitées dans un thread dédié.

use crate::engine::Engine;
use solid_engine_core::*;
use solid_engine_protocol::{msg, read_frame, write_frame, Frame, ProtocolError, Request, Response, HEADER_LEN};
use std::cell::Cell;
use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const MAX_IN_FLIGHT: usize = 256;
const BODY_OVERHEAD: usize = 4096;
const CRC_LEN: usize = 4;
const EPOLLIN: u32 = 1;
const EPOLLOUT: u32 = 4;
const EPOLLERR: u32 = 8;
const EPOLLHUP: u32 = 0x10;
const EPOLLRDHUP: u32 = 0x2000;
const CTL_ADD: i32 = 1;
const CTL_DEL: i32 = 2;
const CTL_MOD: i32 = 3;
const WAKE_ID: u64 = u64::MAX;

#[cfg_attr(target_arch = "x86_64", repr(C, packed))]
#[cfg_attr(not(target_arch = "x86_64"), repr(C))]
#[derive(Clone, Copy)]
struct EpollEvent {
    events: u32,
    data: u64,
}

thread_local! {
    /// SOLID_ENGINE_MEM_STATS : diagnostic mémoire périodique (activé, dernier affichage).
    static MEM_STATS: std::cell::Cell<(bool, std::time::Instant)> = std::cell::Cell::new((std::env::var("SOLID_ENGINE_MEM_STATS").is_ok(), std::time::Instant::now()));
}

extern "C" {
    fn epoll_create1(flags: i32) -> i32;
    fn epoll_ctl(epfd: i32, op: i32, fd: i32, ev: *mut EpollEvent) -> i32;
    fn epoll_wait(epfd: i32, events: *mut EpollEvent, max: i32, timeout: i32) -> i32;
    fn eventfd(init: u32, flags: i32) -> i32;
    fn read(fd: i32, buf: *mut std::ffi::c_void, n: usize) -> isize;
    fn write(fd: i32, buf: *const std::ffi::c_void, n: usize) -> isize;
}

pub fn reactor_count() -> usize {
    std::env::var("SOLID_ENGINE_REACTORS").ok().and_then(|v| v.parse().ok()).unwrap_or(0)
}

struct Shared {
    efd: i32,
    /// (connexion, trame, charge d'octets réservée libérée à l'arrivée ; trame absente = libération seule) (P4-c).
    responses: Mutex<Vec<(u64, Option<Frame>, usize)>>,
    new_conns: Mutex<Vec<(u64, Stream, bool)>>,
    /// Posé (sous le verrou de `new_conns`) à la sortie définitive du réacteur : plus aucune connexion n'y est adoptée (P3-c, R-P3-6).
    dead: AtomicBool,
}

impl Shared {
    fn wake(&self) {
        let one = 1u64.to_ne_bytes();
        unsafe { write(self.efd, one.as_ptr().cast(), 8) };
    }

    fn respond(&self, conn: u64, frame: Frame) {
        self.respond_charged(conn, Some(frame), 0);
    }

    fn respond_charged(&self, conn: u64, frame: Option<Frame>, charge: usize) {
        let mut q = self.responses.lock().unwrap();
        let was_empty = q.is_empty();
        q.push((conn, frame, charge));
        drop(q);
        if was_empty && IN_REACTOR_FLUSH.with(|f| f.get()) != self as *const Shared as usize {
            self.wake();
        }
    }
}

/// Profil optionnel (SOLID_ENGINE_REACTOR_STATS=fichier) : CPU thread par segment exclusif et compteurs.
/// ns : 0 epoll_wait, 1 read, 2 décodage, 3 soumission aux shards, 4 récupération et encodage des réponses,
/// 5 write, 6 epoll_ctl. n : 0 réveils, 1 événements, 2 reads, 3 octets lus, 4 trames, 5 lots de réponses,
/// 6 réponses, 7 writes, 8 octets écrits, 9 epoll_ctl.
struct Prof {
    on: bool,
    path: String,
    ns: [Cell<u64>; 7],
    n: [Cell<u64>; 10],
    last: Cell<std::time::Instant>,
}

impl Prof {
    fn new() -> Self {
        let path = std::env::var("SOLID_ENGINE_REACTOR_STATS").unwrap_or_default();
        Self { on: !path.is_empty(), path, ns: Default::default(), n: Default::default(), last: Cell::new(std::time::Instant::now()) }
    }

    fn now(&self) -> u64 {
        if self.on { crate::stats::thread_cpu_ns() } else { 0 }
    }

    fn add(&self, i: usize, t0: u64) {
        if self.on {
            self.ns[i].set(self.ns[i].get() + crate::stats::thread_cpu_ns().saturating_sub(t0));
        }
    }

    fn cnt(&self, i: usize, v: u64) {
        if self.on {
            self.n[i].set(self.n[i].get() + v);
        }
    }

    fn publish(&self) {
        if self.on && self.last.get().elapsed() >= std::time::Duration::from_millis(500) {
            self.last.set(std::time::Instant::now());
            let all: Vec<String> = self.ns.iter().chain(self.n.iter()).map(|c| c.get().to_string()).collect();
            let _ = std::fs::write(&self.path, all.join(" "));
        }
    }
}

/// Addition de crédits sans repli silencieux : capacité maximale représentable `u64::MAX`, saturante (comme le chemin portable).
/// Le compteur est une borne de stockage ; U ne dépasse jamais les crédits engagés (`min(unproven, rwant − consumed)`).
fn add_saturating(a: &AtomicU64, n: u64) {
    let _ = a.fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| Some(v.saturating_add(n)));
}

/// Règlement des crédits d'une réservation distante terminée (ledger B = A + E + C + U + T) : `rwant` crédits engagés, `consumed`
/// jobs livrés, `unproven` bornés par `rwant − consumed` (garde défensive : précondition établie par `claim_many_step`).
/// Seule la non-consommation démontrée est restituée à A ; U est conservé, jamais réattribué (D420, D421).
fn settle_credits(st: &SubState, rwant: u64, consumed: u64, unproven: usize) {
    let unproven = (unproven as u64).min(rwant.saturating_sub(consumed));
    add_saturating(&st.credits, rwant - consumed - unproven);
    add_saturating(&st.unproven, unproven);
}

struct Conn {
    stream: Stream,
    inbuf: Vec<u8>,
    pos: usize,
    out: Vec<u8>,
    out_pos: usize,
    inflight: usize,
    interest: u32,
    closing: bool,
    last_push_shard: Option<usize>,
    claims: u32,
    /// Porte d'annulation des attentes de réservation, annulée dans `close` (C3).
    gate: Arc<crate::engine::CancelGate>,
    authed: bool,
    /// Liaison Exact de la connexion (R12-1) : état local, jamais partagé.
    bound: bool,
    sub: Option<Sub>,
    /// P4-c : requêtes à grosse réponse admises, (request_id, octets réservés) ; borné par `MAX_IN_FLIGHT`.
    resv: Vec<(u64, usize)>,
    /// Octets engagés pas encore dans `out` (réservations de requêtes + trames Dispatch en transit) ; local au réacteur.
    out_reserved: usize,
    /// Octets que demande la requête à grosse réponse qui attend de la place (0 = aucune) : sa trame reste dans `inbuf`, lecture coupée.
    parked: usize,
}

impl Conn {
    /// P4-c2 : longueur physique de `out`. Le tampon n'est vidé (`clear`) qu'une fois entièrement écrit ; compter seulement
    /// `out.len() - out_pos` laissait la `Vec` croître sans borne sous un lecteur lent mais continu.
    fn live(&self) -> usize {
        self.out.len()
    }

    /// Place de sortie restante (octets vivants + engagés déjà déduits).
    fn out_room(&self) -> usize {
        crate::net::out_bytes_limit().saturating_sub(self.live().saturating_add(self.out_reserved))
    }

    /// Met une réponse en sortie ; la réservation de sa requête est libérée (la trame est alors comptée dans `out`).
    fn put_resp(&mut self, f: &Frame) {
        if !self.resv.is_empty() && f.msg_type & 0x7f != msg::DISPATCH {
            if let Some(i) = self.resv.iter().position(|(rid, _)| *rid == f.request_id) {
                let (_, n) = self.resv.swap_remove(i);
                self.out_reserved = self.out_reserved.saturating_sub(n);
            }
        }
        let _ = write_frame(&mut self.out, f);
    }
}

/// Abonnement Hyperlane d'une connexion : le réacteur pousse des jobs dans la limite des crédits.
struct Sub {
    channel_id: u16,
    lease_ms: u32,
    rid: u64,
    st: Arc<SubState>,
}

/// État partagé avec les callbacks des autres shards (réservations distantes).
struct SubState {
    credits: AtomicU64,
    /// Crédits engagés dont l'effet de réservation n'est pas prouvé : jamais restitués, jamais réattribués (C2.5-c2, U).
    unproven: AtomicU64,
    remote_busy: AtomicBool,
    remote_empty: AtomicBool,
    remote_gen: AtomicU64,
    retry_at: AtomicU64,
}

const DISPATCH_MAX: u64 = 256;
/// En-tête, CRC et compteur d'une trame `Dispatch`.
const DISPATCH_FRAME_BYTES: usize = HEADER_LEN + CRC_LEN + 4;
const DISPATCH_MAX_BYTES: usize = 256 * 1024;
const REMOTE_RETRY_MS: u64 = 50;

struct Reactor {
    ep: i32,
    shared: Arc<Shared>,
    engine: Arc<Engine>,
    conns: HashMap<u64, Conn>,
    scratch: Vec<u8>,
    max_body: usize,
    affinity: bool,
    live: Arc<AtomicUsize>,
    auth: Option<Arc<Vec<u8>>>,
    prof: Prof,
    drain_us: u64,
    /// Prototype Zero-Dispatch (SOLID_ENGINE_REACTOR_DIRECT=1, Memory) : le réacteur possède son propre shard.
    direct: Option<std::cell::RefCell<Direct>>,
    /// Mode direct avec plusieurs shards : les commandes d'un autre shard passent par sa boîte aux lettres.
    multi: bool,
    /// Connexions abonnées (tourniquet pour l'équité) et drapeau de réveil par le notifier du moteur.
    subs: std::cell::RefCell<Vec<u64>>,
    sub_rr: usize,
    hungry: Arc<AtomicBool>,
    #[cfg(feature = "snapshot-fault-injection")]
    _drop_spy: DropSpy,
}

/// Validation R1-A : observe la mailbox pendant la destruction du reactor (après `SealOnDrop`).
#[cfg(feature = "snapshot-fault-injection")]
struct DropSpy(usize);

#[cfg(feature = "snapshot-fault-injection")]
impl Drop for DropSpy {
    fn drop(&mut self) {
        if let Some(h) = crate::engine::fault::REACTOR_DROP_HOOK.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
            h(self.0);
        }
    }
}

/// Transport d'une connexion : TCP ou socket Unix (même traitement des commandes).
pub enum Stream {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl From<TcpStream> for Stream {
    fn from(s: TcpStream) -> Self {
        Stream::Tcp(s)
    }
}

impl From<UnixStream> for Stream {
    fn from(s: UnixStream) -> Self {
        Stream::Unix(s)
    }
}

impl AsRawFd for Stream {
    fn as_raw_fd(&self) -> RawFd {
        match self {
            Stream::Tcp(s) => s.as_raw_fd(),
            Stream::Unix(s) => s.as_raw_fd(),
        }
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Stream::Tcp(s) => s.read(buf),
            Stream::Unix(s) => s.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Stream::Tcp(s) => s.write(buf),
            Stream::Unix(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub struct Handle {
    shared: Arc<Shared>,
    next_id: Arc<AtomicU64>,
}

/// Démarre `n` réacteurs ; renvoie leurs poignées (pour répartir les connexions) et leurs threads.
pub fn start(
    engine: &Arc<Engine>,
    live: &Arc<AtomicUsize>,
    n: usize,
    auth: Option<Arc<Vec<u8>>>,
) -> (Vec<Handle>, Vec<std::thread::JoinHandle<()>>) {
    let mut handles = Vec::new();
    let mut threads = Vec::new();
    for index in 0..n {
        let ep = unsafe { epoll_create1(0x80000) };
        let efd = unsafe { eventfd(0, 0x800 | 0x80000) };
        assert!(ep >= 0 && efd >= 0, "epoll/eventfd indisponibles");
        let shared = Arc::new(Shared { efd, responses: Mutex::new(Vec::new()), new_conns: Mutex::new(Vec::new()), dead: AtomicBool::new(false) });
        let mut ev = EpollEvent { events: EPOLLIN, data: WAKE_ID };
        unsafe { epoll_ctl(ep, CTL_ADD, efd, &mut ev) };
        let hungry = Arc::new(AtomicBool::new(false));
        if crate::engine::direct_enabled() && engine.shard_count() > 1 {
            engine.register_waker(hungry.clone(), efd);
        }
        let r = Reactor {
            ep,
            shared: shared.clone(),
            engine: engine.clone(),
            conns: HashMap::new(),
            scratch: vec![0u8; 64 * 1024],
            max_body: engine.config().limits.max_payload_bytes + BODY_OVERHEAD,
            affinity: crate::engine::claim_affinity(),
            live: live.clone(),
            auth: auth.clone(),
            prof: Prof::new(),
            direct: direct_shard(engine, n, index, &shared),
            multi: engine.shard_count() > 1,
            subs: Default::default(),
            sub_rr: 0,
            hungry,
            #[cfg(feature = "snapshot-fault-injection")]
            _drop_spy: DropSpy(index),
            drain_us: std::env::var("SOLID_ENGINE_REACTOR_DRAIN_US").ok().and_then(|v| v.parse().ok()).unwrap_or(0),
        };
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        threads.push(
            std::thread::Builder::new()
                .name("se-reactor".into())
                .spawn(move || {
                    pin_to_core(index);
                    run_guarded(r, index, ready_tx)
                })
                .unwrap(),
        );
        // Le moteur n'est « opérationnel » qu'au retour : mailbox ouverte par le reactor armé (démarrage atomique pour l'appelant).
        ready_rx.recv().expect("reactor terminated before opening its mailbox");
        handles.push(Handle { shared, next_id: Arc::new(AtomicU64::new(0)) });
    }
    (handles, threads)
}

impl Handle {
    /// `needs_auth` : la connexion doit s'authentifier (AUTH) avant toute autre commande.
    /// Rend le flux si le réacteur est définitivement éteint (le verrou ferme la course avec `ReactorGone`).
    pub fn add(&self, stream: impl Into<Stream>, needs_auth: bool) -> std::result::Result<(), Stream> {
        let stream: Stream = stream.into();
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let mut q = self.shared.new_conns.lock().unwrap_or_else(|e| e.into_inner());
        if self.shared.dead.load(Ordering::SeqCst) {
            return Err(stream);
        }
        q.push((id, stream, needs_auth));
        drop(q);
        self.shared.wake();
        Ok(())
    }
}

/// Répartit une connexion sur le premier réacteur vivant à partir de `*next` ; `false` si tous sont éteints
/// (le flux est alors fermé et l'appelant restitue la capacité de connexion).
pub fn place(handles: &[Handle], next: &mut usize, stream: impl Into<Stream>, needs_auth: bool) -> bool {
    let mut stream = stream.into();
    for k in 0..handles.len() {
        match handles[(*next + k) % handles.len()].add(stream, needs_auth) {
            Ok(()) => {
                *next += k + 1;
                return true;
            }
            Err(back) => stream = back,
        }
    }
    false
}

/// Sortie définitive du réacteur (normale ou par unwind) : les connexions en attente d'adoption sont fermées et leur capacité
/// restituée une fois ; plus aucune n'est acceptée ensuite.
struct ReactorGone {
    shared: Arc<Shared>,
    live: Arc<AtomicUsize>,
}

impl Drop for ReactorGone {
    fn drop(&mut self) {
        let orphans = {
            let mut q = self.shared.new_conns.lock().unwrap_or_else(|e| e.into_inner());
            self.shared.dead.store(true, Ordering::SeqCst);
            std::mem::take(&mut *q)
        };
        self.live.fetch_sub(orphans.len(), Ordering::SeqCst);
    }
}

impl Drop for Reactor {
    /// Les connexions encore possédées à la destruction sont fermées avec le réacteur : capacité restituée une fois chacune.
    /// Leur porte d'annulation est annulée (panique comprise) : aucune attente survivante ne peut engager une nouvelle réservation
    /// pour un destinataire disparu ; une réservation déjà engagée est préservée (P4-c2 / D964).
    fn drop(&mut self) {
        for c in self.conns.values() {
            c.gate.cancel();
        }
        self.live.fetch_sub(self.conns.len(), Ordering::SeqCst);
    }
}

/// Scelle la mailbox quand le réacteur se termine, y compris par unwind. Ne fait que sceller : aucun callback,
/// aucune allocation, aucune destruction de commande ; les commandes restent récupérables par `close_and_drain`.
struct SealOnDrop(Option<Arc<crate::engine::Mailbox>>);

impl Drop for SealOnDrop {
    fn drop(&mut self) {
        if let Some(m) = &self.0 {
            m.seal();
        }
    }
}

#[cfg(feature = "snapshot-fault-injection")]
thread_local! {
    static REACTOR_INDEX: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

/// Frontière de panic du réacteur : quelle que soit la sortie, la mailbox est fermée et ses commandes sont finalisées
/// hors du unwind initial.
fn run_guarded(mut r: Reactor, index: usize, ready: std::sync::mpsc::Sender<()>) {
    #[cfg(feature = "snapshot-fault-injection")]
    REACTOR_INDEX.with(|c| c.set(index));
    // SPSC expérimental (désactivé par défaut) : ce thread devient le producteur exclusif de ses lanes.
    r.engine.install_lane_producers(index);
    let _gone = ReactorGone { shared: r.shared.clone(), live: r.live.clone() };
    let Some(mailbox) = r.direct.as_ref().map(|d| d.borrow().mailbox.clone()) else {
        let _ = ready.send(());
        return r.run();
    };
    let engine = r.engine.clone();
    crate::engine::arm_thread_recovery();
    // `run` emprunte `r` : `Direct` (donc `pending`) survit à l'unwind et reste récupérable ici, hors unwind.
    // Ouverture des admissions et signal `ready` DANS le périmètre protégé : une panique entre `open` et `run` suit le même
    // chemin de récupération que toute panique du reactor (mailbox scellée puis vidée, writer joint).
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        #[cfg(feature = "snapshot-fault-injection")]
        crate::engine::fault::reactor_start_hook(false);
        mailbox.open();
        #[cfg(feature = "snapshot-fault-injection")]
        crate::engine::fault::reactor_start_hook(true);
        let _ = ready.send(());
        r.run()
    }));
    let panicked = outcome.is_err();
    if let Err(payload) = outcome {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
    }
    let mut writer = None;
    if panicked {
        // Fermeture des admissions d'abord (la mailbox est déjà scellée par `SealOnDrop`, idempotent).
        mailbox.seal();
        if let Some(d) = r.direct.take() {
            let Direct { pending, durable, .. } = d.into_inner();
            writer = crate::engine::recover_failed_reactor_shard(pending, durable);
        }
    }
    // Même ordre que la référence : le reactor est détruit (connexions, hook de destruction) avant la clôture de la mailbox,
    // thread encore armé : toute `Reply` détruite ici est récupérée par le désarmement qui suit.
    drop(r);
    crate::engine::disarm_thread_recovery("reactor stopped; outcome unknown (command accepted before reactor end, effect not proven)");
    engine.abandon_mailbox(index, &mailbox, panicked);
    // Jonction du writer en dernier : les responsabilités confiées au writer (`Orphans`) sont finalisées hors unwind, sans
    // retarder le refus des commandes en file ni le retrait du donneur.
    if panicked {
        crate::engine::finish_failed_reactor_writer(writer);
    }
}

impl Reactor {
    fn run(&mut self) {
        // Premier local : détruit avant `self` (Direct, WAL, connexions) en cas de unwind.
        let mut seal = SealOnDrop(self.direct.as_ref().map(|d| d.borrow().mailbox.clone()));
        let mut events = vec![EpollEvent { events: 0, data: 0 }; 256];
        let mut touched: Vec<u64> = Vec::new();
        while !self.engine.is_shutting_down() {
            #[cfg(feature = "snapshot-fault-injection")]
            if self.direct.is_none() {
                let idx = REACTOR_INDEX.with(|c| c.get());
                if crate::engine::fault::REACTOR_NONDIRECT_PANIC.compare_exchange(idx, usize::MAX, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                    panic!("P4-c2 injected non-direct reactor panic (reactor {idx})");
                }
            }
            let t = self.prof.now();
            let timeout = self.direct_timeout_ms();
            let n = unsafe { epoll_wait(self.ep, events.as_mut_ptr(), events.len() as i32, timeout) };
            self.prof.add(0, t);
            if n < 0 {
                continue;
            }
            if n > 0 {
                self.prof.cnt(0, 1);
                self.prof.cnt(1, n as u64);
            }
            self.prof.publish();
            let mut woken = false;
            for ev in &events[..n as usize] {
                let (flags, id) = (ev.events, ev.data);
                if id == WAKE_ID {
                    woken = true;
                    if self.direct.is_some() {
                        // Lu avant de vider la boîte aux lettres : un envoi postérieur réécrit l'eventfd.
                        let mut buf = [0u8; 8];
                        unsafe { read(self.shared.efd, buf.as_mut_ptr().cast(), 8) };
                    }
                    continue;
                }
                if flags & (EPOLLERR | EPOLLHUP) != 0 && flags & EPOLLIN == 0 {
                    self.close(id);
                    continue;
                }
                if flags & EPOLLIN != 0 {
                    self.on_readable(id);
                } else if flags & EPOLLRDHUP != 0 {
                    // Fin du pair observée alors que la lecture est suspendue (fenêtre de requêtes pleine) : traitée comme l'EOF.
                    self.peer_closed(id);
                }
                self.service(id);
            }
            if self.direct.is_some() {
                self.direct_flush();
                woken |= !self.shared.responses.lock().unwrap().is_empty();
            }
            if woken {
                let t = self.prof.now();
                if self.direct.is_none() {
                    let mut buf = [0u8; 8];
                    unsafe { read(self.shared.efd, buf.as_mut_ptr().cast(), 8) };
                }
                if self.drain_us > 0 {
                    std::thread::sleep(std::time::Duration::from_micros(self.drain_us));
                }
                self.adopt();
                let batch = std::mem::take(&mut *self.shared.responses.lock().unwrap());
                touched.clear();
                self.prof.cnt(6, batch.len() as u64);
                for (cid, frame, charge) in batch {
                    if let Some(c) = self.conns.get_mut(&cid) {
                        c.out_reserved = c.out_reserved.saturating_sub(charge);
                        if let Some(frame) = frame {
                            c.put_resp(&frame);
                            if frame.msg_type != msg::DISPATCH {
                                c.inflight = c.inflight.saturating_sub(1);
                            }
                        }
                        if touched.last() != Some(&cid) {
                            touched.push(cid);
                        }
                    } else if frame.is_some() {
                        // Connexion déjà close : réponse abandonnée, enregistrée (l'opération métier n'est pas défaite).
                        crate::net::out_abandon(&crate::net::OUT_ABANDONED_QUEUED, 1);
                    }
                }
                self.prof.cnt(5, 1);
                self.prof.add(4, t);
                touched.sort_unstable();
                touched.dedup();
                for cid in touched.drain(..) {
                    self.process_input(cid);
                    self.service(cid);
                }
            }
        }
        if self.direct.is_some() {
            // Arrêt normal : plus aucune commande acceptée ; celles déjà en file sont appliquées par le dernier tour.
            if let Some(m) = seal.0.take() {
                m.seal();
            }
            self.direct_flush();
            if let Some(d) = self.direct.take() {
                if let Some(dur) = d.into_inner().durable {
                    crate::engine::close_durable(dur);
                }
            }
        }
    }

    fn direct_timeout_ms(&self) -> i32 {
        match &self.direct {
            Some(d) => {
                let d = d.borrow();
                if !d.pending.is_empty() || !self.shared.responses.lock().unwrap().is_empty() {
                    return 0;
                }
                let wake = d.waiters.iter().map(|w| w.deadline).chain(d.shard.next_deadline().filter(|_| d.failed.is_none())).min();
                wake.map_or(100, |t| t.saturating_sub(now_ms()).min(100) as i32)
            }
            None => 100,
        }
    }

    fn direct_flush(&mut self) {
        #[cfg(feature = "snapshot-fault-injection")]
        {
            use crate::engine::fault::{REACTOR_PANIC_NEEDS_CMD, REACTOR_PANIC_SHARD};
            use std::sync::atomic::Ordering::SeqCst;
            let (idx, ready) = {
                let d = self.direct.as_ref().unwrap().borrow();
                (d.index, !REACTOR_PANIC_NEEDS_CMD.load(SeqCst) || d.mailbox.has_cmds())
            };
            if ready && REACTOR_PANIC_SHARD.compare_exchange(idx, usize::MAX, SeqCst, SeqCst).is_ok() {
                panic!("R1-A injected reactor panic (shard {idx})");
            }
        }
        let mut d = self.direct.as_ref().unwrap().borrow_mut();
        let index = d.index;
        let Direct { shard, durable, failed, pending, waiters, mailbox, .. } = &mut *d;
        let now = now_ms();
        mailbox.apply(shard, pending, failed, now);
        #[cfg(feature = "snapshot-fault-injection")]
        if !pending.is_empty()
            && crate::engine::fault::REACTOR_PANIC_AFTER_APPLY
                .compare_exchange(index, usize::MAX, std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst)
                .is_ok()
        {
            panic!("C-2.3 injected reactor panic after apply (shard {index}, pending non-empty)");
        }
        // Après un fail-stop, plus de transition métier (expirations incluses) : elle ne pourrait pas être journalisée.
        if failed.is_none() {
            shard.tick(now);
        }
        if shard.take_shrink_finished() {
            crate::stats::trim_memory();
        }
        MEM_STATS.with(|m| {
            let (on, last) = m.get();
            if on && last.elapsed() >= crate::stats::mem_stats_interval() {
                m.set((on, std::time::Instant::now()));
                eprintln!("mem_report thread={:?} {:?}", std::thread::current().name(), shard.mem_report());
                eprintln!("mem_process {}", crate::stats::process_memory());
            }
        });
        if !waiters.is_empty() {
            self.serve_waiters(shard, pending, failed, waiters, now);
        }
        if !self.subs.get_mut().is_empty() {
            let (shared, engine, multi) = (&self.shared, &self.engine, self.multi);
            dispatch_subs(
                &mut self.conns,
                self.subs.get_mut(),
                &mut self.sub_rr,
                &self.hungry,
                (shared, engine, multi, index),
                shard,
                pending,
                failed,
                now,
            );
        }
        IN_REACTOR_FLUSH.with(|f| f.set(Arc::as_ptr(&self.shared) as usize));
        crate::engine::flush(shard, durable, failed, pending, self.engine.config());
        IN_REACTOR_FLUSH.with(|f| f.set(0));
        if shard.take_ready_flag() && self.multi {
            self.engine.notify_ready();
        }
    }

    fn waiter_claim(
        &self,
        shard: &mut solid_engine_core::shard::Shard,
        channel_id: u16,
        lease_ms: u32,
        now: u64,
        ty: u8,
    ) -> Result<Option<ClaimedJob>> {
        if ty != solid_engine_protocol::msg::CLAIM_BATCH {
            return shard.claim(channel_id, lease_ms, now);
        }
        let budget = self.engine.claim_budget();
        let step = shard.claim_budgeted(channel_id, lease_ms, now, budget, |c, p| ClaimedJob {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
            lease_deadline: c.lease_deadline,
            attempts: c.attempts,
            payload: p.to_vec(),
        });
        match step? {
            ClaimStep::Claimed(job) => Ok(Some(job)),
            ClaimStep::Empty => Ok(None),
            ClaimStep::OverBudget => {
                crate::engine::note_claim_refusal();
                Err(EngineError::new(ErrorCode::PayloadTooLarge, "claim_response_too_large"))
            }
        }
    }

    fn serve_waiters(
        &self,
        shard: &mut solid_engine_core::shard::Shard,
        pending: &mut crate::engine::Pending,
        failed: &Option<EngineError>,
        waiters: &mut Vec<Waiter>,
        now: u64,
    ) {
        let shutting = self.engine.is_shutting_down();
        let mut i = 0;
        while i < waiters.len() {
            let w = &waiters[i];
            let outcome = if let Some(e) = failed {
                Some(Response::Error(e.clone()))
            } else if shutting {
                Some(Response::Error(EngineError::new(ErrorCode::ShuttingDown, "server shutting down")))
            } else {
                match w.lease_ms {
                    Some(lease) => match self.waiter_claim(shard, w.channel_id, lease, now, w.ty) {
                        Ok(Some(job)) if w.ty == solid_engine_protocol::msg::CLAIM_BATCH => Some(Response::ClaimBatch(vec![job])),
                        Ok(Some(job)) => Some(Response::Claim(Some(job))),
                        Ok(None) if now >= w.deadline && w.ty == solid_engine_protocol::msg::CLAIM_BATCH => Some(Response::ClaimBatch(Vec::new())),
                        Ok(None) if now >= w.deadline => Some(Response::Claim(None)),
                        Ok(None) => None,
                        Err(e) => Some(Response::Error(e)),
                    },
                    None => {
                        let available = shard.stats(Some(w.channel_id), now).ready > 0;
                        (available || now >= w.deadline).then_some(Response::Wait { available })
                    }
                }
            };
            match outcome {
                Some(resp) => {
                    let w = waiters.remove(i);
                    let shared = self.shared.clone();
                    pending.push(Box::new(move |failure| {
                        let resp = match failure {
                            Some(e) => Response::Error(e.clone()),
                            None => resp,
                        };
                        shared.respond(w.conn, resp.to_frame(w.ty, w.rid));
                    }));
                }
                None => i += 1,
            }
        }
    }

    fn adopt(&mut self) {
        let fresh = std::mem::take(&mut *self.shared.new_conns.lock().unwrap());
        for (id, stream, needs_auth) in fresh {
            let mut ev = EpollEvent { events: EPOLLIN | EPOLLRDHUP, data: id };
            if unsafe { epoll_ctl(self.ep, CTL_ADD, stream.as_raw_fd(), &mut ev) } != 0 {
                self.live.fetch_sub(1, Ordering::SeqCst);
                continue;
            }
            self.conns.insert(
                id,
                Conn {
                    stream,
                    inbuf: Vec::new(),
                    pos: 0,
                    out: Vec::new(),
                    out_pos: 0,
                    inflight: 0,
                    interest: EPOLLIN | EPOLLRDHUP,
                    closing: false,
                    last_push_shard: None,
                    claims: 0,
                    gate: crate::engine::CancelGate::new(),
                    authed: !needs_auth,
                    bound: false,
                    sub: None,
                    resv: Vec::new(),
                    out_reserved: 0,
                    parked: 0,
                },
            );
        }
    }

    fn close(&mut self, id: u64) {
        if let Some(c) = self.conns.remove(&id) {
            c.gate.cancel();
            if c.out_pos < c.out.len() {
                // Octets déjà acceptés par la socket (`out_pos`) distinguent l'abandon partiel de l'abandon avant écriture.
                let kind = if c.out_pos > 0 { &crate::net::OUT_ABANDONED_PARTIAL } else { &crate::net::OUT_ABANDONED_ZERO };
                crate::net::out_abandon(kind, 1);
            }
            unsafe { epoll_ctl(self.ep, CTL_DEL, c.stream.as_raw_fd(), std::ptr::null_mut()) };
            self.live.fetch_sub(1, Ordering::SeqCst);
            if let Some(d) = &self.direct {
                d.borrow_mut().waiters.retain(|w| w.conn != id);
            }
            if c.sub.is_some() {
                self.subs.get_mut().retain(|&s| s != id);
            }
        }
    }

    fn peer_closed(&mut self, id: u64) {
        let Some(c) = self.conns.get_mut(&id) else { return };
        c.closing = true;
        c.pos = c.inbuf.len();
        // Fermeture observée : demande d'annulation interne immédiate, sans attendre `inflight == 0` (C3, D440).
        c.gate.cancel();
        // Waiters du shard local : retirés dans le tour du propriétaire, avant `serve_waiters` ; aucune réservation
        // n'est jamais faite pour eux après ce point. Les obligations transférées à d'autres shards ne sont pas révoquées ici.
        if let Some(d) = &self.direct {
            let retired = retire_waiters(&mut d.borrow_mut().waiters, id);
            c.inflight = c.inflight.saturating_sub(retired);
        }
    }

    fn on_readable(&mut self, id: u64) {
        let Some(c) = self.conns.get_mut(&id) else { return };
        if c.closing || c.inflight >= MAX_IN_FLIGHT {
            return;
        }
        let t = self.prof.now();
        let got = c.stream.read(&mut self.scratch);
        self.prof.add(1, t);
        self.prof.cnt(2, 1);
        match got {
            Ok(0) => self.peer_closed(id),
            Ok(n) => {
                self.prof.cnt(3, n as u64);
                c.inbuf.extend_from_slice(&self.scratch[..n])
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
            Err(_) => {
                self.close(id);
                return;
            }
        }
        self.process_input(id);
    }

    /// Décode les trames complètes tant que la fenêtre de requêtes en vol n'est pas pleine.
    fn process_input(&mut self, id: u64) {
        let Some(mut c) = self.conns.remove(&id) else { return };
        c.parked = 0;
        while !c.closing && c.inflight < MAX_IN_FLIGHT {
            let avail = &c.inbuf[c.pos..];
            if avail.len() < HEADER_LEN {
                break;
            }
            let len = u32::from_le_bytes(avail[16..20].try_into().unwrap()) as usize;
            if len > self.max_body {
                self.reject(&mut c, ProtocolError::TooLarge(len as u32));
                break;
            }
            let total = HEADER_LEN + len + CRC_LEN;
            if avail.len() < total {
                break;
            }
            let mut slice = &avail[..total];
            let t = self.prof.now();
            let frame = match read_frame(&mut slice, self.max_body) {
                Ok(f) => f,
                Err(e) => {
                    self.reject(&mut c, e);
                    break;
                }
            };
            self.prof.add(2, t);
            self.prof.cnt(4, 1);
            // P4-c : une requête à grosse réponse n'est admise que si sa capacité de sortie est réservable ; sinon elle reste
            // dans `inbuf` (non consommée) et la lecture est coupée jusqu'à ce que l'écriture libère de la place.
            if matches!(frame.msg_type, msg::CLAIM_NEXT_JOB | msg::CLAIM_BATCH | msg::CLAIM_NEXT_JOB_EXACT | msg::CLAIM_BATCH_EXACT) {
                if let Ok(req) = Request::decode(frame.msg_type, &frame.body) {
                    let need = crate::net::claim_reserve(self.engine.config(), &req);
                    if need > c.out_room() {
                        c.parked = need;
                        break;
                    }
                    if need > 0 {
                        c.resv.push((frame.request_id, need));
                        c.out_reserved += need;
                    }
                    #[cfg(feature = "snapshot-fault-injection")]
                    crate::net::wd6_probe::record(c.resv.iter().find(|(r, _)| *r == frame.request_id).map_or(0, |(_, n)| *n), c.out_reserved);
                    #[cfg(feature = "snapshot-fault-injection")]
                    crate::net::wd6_probe::record_cover(c.out_reserved as i64 - c.resv.iter().map(|(_, n)| *n as i64).sum::<i64>());
                }
            }
            c.pos += total;
            self.dispatch(id, &mut c, frame);
        }
        if c.pos == c.inbuf.len() {
            c.inbuf.clear();
            c.pos = 0;
        } else if c.pos > 64 * 1024 {
            c.inbuf.drain(..c.pos);
            c.pos = 0;
        }
        self.conns.insert(id, c);
    }

    fn reject(&self, c: &mut Conn, e: ProtocolError) {
        let resp = Response::Error(EngineError::new(ErrorCode::BadRequest, e.to_string()));
        let _ = write_frame(&mut c.out, &resp.to_frame(0, 0));
        c.closing = true;
    }

    fn dispatch(&self, id: u64, c: &mut Conn, frame: Frame) {
        let (ty, rid) = (frame.msg_type, frame.request_id);
        let (engine, shared) = (&self.engine, &self.shared);
        macro_rules! submit {
            ($call:expr, $map:expr) => {{
                c.inflight += 1;
                let shared = shared.clone();
                $call(move |result: Result<_>| {
                    shared.respond(id, to_response(result.map($map)).to_frame(ty, rid));
                })
            }};
        }
        let t = self.prof.now();
        let decoded = Request::decode(ty, &frame.body);
        self.prof.add(2, t);
        if let (false, Some(expected), Ok(req)) = (c.authed, &self.auth, &decoded) {
            let (resp, close) = crate::net::auth_step(expected, &mut c.authed, req);
            c.put_resp(&resp.to_frame(ty, rid));
            c.closing |= close;
            return;
        }
        if let Ok(Request::BindExactInstance { instance }) = &decoded {
            let resp = crate::net::bind_step(engine.instance(), *instance, &mut c.bound);
            c.put_resp(&resp.to_frame(ty, rid));
            return;
        }
        if matches!(&decoded, Ok(r) if crate::net::requires_binding(r)) && !c.bound {
            c.put_resp(&crate::net::unbound_response().to_frame(ty, rid));
            return;
        }
        if let Ok(Request::GetCapabilities) = &decoded {
            // Lecture pure, répondue sans passer par un shard ; ce chemin n'a pas de Subscribe/Dispatch.
            let resp = crate::net::capabilities_response(engine.config(), self.max_body, false, engine.instance(), engine.channel_registry().is_some());
            c.put_resp(&resp.to_frame(ty, rid));
            return;
        }
        if let (Some(_), Ok(req)) = (&self.direct, &decoded) {
            match req {
                Request::Subscribe { channel_id, lease_ms, credits } => {
                    let resp = if c.sub.is_some() {
                        Response::Error(EngineError::new(ErrorCode::BadRequest, "already subscribed"))
                    } else {
                        c.sub = Some(Sub {
                            channel_id: *channel_id,
                            lease_ms: *lease_ms,
                            rid,
                            st: Arc::new(SubState {
                                credits: AtomicU64::new(*credits as u64),
                                unproven: AtomicU64::new(0),
                                remote_busy: AtomicBool::new(false),
                                remote_empty: AtomicBool::new(false),
                                remote_gen: AtomicU64::new(0),
                                retry_at: AtomicU64::new(0),
                            }),
                        });
                        self.subs.borrow_mut().push(id);
                        Response::Subscribed
                    };
                    c.put_resp(&resp.to_frame(ty, rid));
                    return;
                }
                Request::Credit { credits } => {
                    match &c.sub {
                        Some(s) => {
                            add_saturating(&s.st.credits, *credits as u64);
                        }
                        None => {
                            let e = EngineError::new(ErrorCode::BadRequest, "not subscribed");
                            c.put_resp(&Response::Error(e).to_frame(ty, rid));
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
        let t = self.prof.now();
        // Les trames Exact ne sont pas servies par la lecture directe du shard : elles passent par `net::handle` (validation de publication, routage).
        if let (Some(d), Ok(req), false) = (&self.direct, &decoded, self.multi || matches!(&decoded, Ok(r) if is_exact_request(r))) {
            let mut d = d.borrow_mut();
            let Direct { shard, pending, next_id, failed, waiters, .. } = &mut *d;
            let now = now_ms();
            let resp = match req.clone() {
                ref r if failed.is_some() && is_mutation(r) => Response::Error(failed.clone().unwrap()),
                Request::Ping => Response::Pong,
                Request::Auth(_) => Response::Authed,
                Request::GetCapabilities => crate::net::capabilities_response(engine.config(), self.max_body, false, engine.instance(), engine.channel_registry().is_some()),
                Request::PushJob(p) => {
                    if p.job_id == 0 {
                        to_response(shard.push_auto(p, now, auto_ids(&mut *next_id)).map(Response::Push))
                    } else {
                        to_response(shard.push(p, now).map(Response::Push))
                    }
                }
                Request::PushBatch(ps) => match crate::net::push_batch_too_large(ps.len()) {
                    Some(e) => Response::Error(e),
                    None => Response::PushBatch(
                        ps.into_iter()
                            .map(|p| if p.job_id == 0 { shard.push_auto(p, now, auto_ids(&mut *next_id)) } else { shard.push(p, now) })
                            .collect(),
                    ),
                },
                Request::AckJob(r) => to_response(shard.ack(r, now).map(|_| Response::Ack)),
                Request::NackJob { reservation, kind } => to_response(shard.nack(reservation, kind, now).map(|_| Response::Nack)),
                Request::ExtendLease { reservation, lease_ms } => {
                    to_response(shard.extend_lease(reservation, lease_ms, now).map(|lease_deadline| Response::ExtendLease { lease_deadline }))
                }
                Request::CancelJob { job_id } => to_response(shard.cancel(job_id, now).map(|_| Response::Cancel)),
                Request::GetJob { job_id } => match failed {
                    Some(e) => Response::Error(e.clone()),
                    None => to_response(shard.get(job_id, now).map(Response::Job)),
                },
                Request::GetQueueStats { channel_id } => match failed {
                    Some(e) => Response::Error(e.clone()),
                    None => Response::Stats(shard.stats(channel_id, now)),
                },
                Request::ClaimNextJob { channel_id, lease_ms, wait_ms } => match shard.claim(channel_id, lease_ms, now) {
                    Ok(None) if wait_ms > 0 => {
                        c.inflight += 1;
                        let deadline = now + wait_ms as u64;
                        waiters.push(Waiter { conn: id, ty, rid, channel_id, lease_ms: Some(lease_ms), deadline });
                        self.prof.add(3, t);
                        return;
                    }
                    other => to_response(other.map(Response::Claim)),
                },
                Request::WaitForJob { channel_id, timeout_ms } => {
                    let available = shard.stats(Some(channel_id), now).ready > 0;
                    if !available && timeout_ms > 0 {
                        c.inflight += 1;
                        waiters.push(Waiter { conn: id, ty, rid, channel_id, lease_ms: None, deadline: now + timeout_ms as u64 });
                        self.prof.add(3, t);
                        return;
                    }
                    Response::Wait { available }
                }
                Request::ClaimBatch { channel_id, lease_ms, max, wait_ms } => {
                    let max = max.min(crate::net::MAX_BATCH) as usize;
                    let mut jobs = Vec::with_capacity(max.min(64));
                    let mut error = None;
                    let mut left = shard.claim_response_max_bytes().saturating_sub(solid_engine_core::CLAIM_BODY_HEADER_BYTES);
                    while jobs.len() < max {
                        let step = shard.claim_budgeted(channel_id, lease_ms, now, left, |c, p| ClaimedJob {
                            job_id: c.job_id,
                            reservation_id: c.reservation_id,
                            fencing_token: c.fencing_token,
                            lease_deadline: c.lease_deadline,
                            attempts: c.attempts,
                            payload: p.to_vec(),
                        });
                        match step {
                            Ok(ClaimStep::Claimed(job)) => {
                                left = left.saturating_sub(claimed_job_cost(job.payload.len()).unwrap_or(usize::MAX));
                                jobs.push(job)
                            }
                            Ok(ClaimStep::Empty) => break,
                            Ok(ClaimStep::OverBudget) => {
                                error = Some(EngineError::new(ErrorCode::PayloadTooLarge, "claim_response_too_large"));
                                break;
                            }
                            Err(e) => {
                                error = Some(e);
                                break;
                            }
                        }
                    }
                    match error {
                        Some(e) if jobs.is_empty() => Response::Error(e),
                        _ if jobs.is_empty() && max > 0 && wait_ms > 0 => {
                            c.inflight += 1;
                            let deadline = now + wait_ms as u64;
                            waiters.push(Waiter { conn: id, ty, rid, channel_id, lease_ms: Some(lease_ms), deadline });
                            self.prof.add(3, t);
                            return;
                        }
                        _ => Response::ClaimBatch(jobs),
                    }
                }
                Request::AckBatch(rs) => match crate::net::ack_batch_too_large(rs.len()) {
                    Some(e) => Response::Error(e),
                    None => Response::AckBatch(rs.into_iter().map(|r| shard.ack(r, now).err()).collect()),
                },
                Request::Subscribe { .. } | Request::Credit { .. } => {
                    Response::Error(EngineError::new(ErrorCode::BadRequest, "subscriptions are not supported by the epoll reactor"))
                }
                // Inatteignable (écarté par la garde ci-dessus) ; refus explicite plutôt que traitement implicite.
                Request::ResolveChannel { .. }
                | Request::CreateChannel { .. }
                | Request::PushJobExact { .. }
                | Request::PushBatchExact { .. }
                | Request::ClaimNextJobExact { .. }
                | Request::ClaimBatchExact { .. }
                | Request::GetJobExact { .. }
                | Request::CancelJobExact { .. }
                | Request::SubscribeExact { .. }
                | Request::BindExactInstance { .. }
                | Request::GetQueueStatsExact { .. } => Response::Error(EngineError::new(ErrorCode::BadRequest, "exact frames are not served by the direct shard path")),
            };
            c.inflight += 1;
            let shared = self.shared.clone();
            pending.push(Box::new(move |failure| {
                let resp = match failure {
                    Some(e) => Response::Error(e.clone()),
                    None => resp,
                };
                shared.respond(id, resp.to_frame(ty, rid));
            }));
            self.prof.add(3, t);
            return;
        }
        match decoded {
            Err(e) => {
                let resp = Response::Error(EngineError::new(ErrorCode::BadRequest, e.to_string()));
                c.put_resp(&resp.to_frame(ty, rid));
            }
            Ok(Request::PushJob(mut p)) if self.direct.is_some() => {
                let (shard, auto) = engine.push_shard(&mut p);
                let mut slot = Some(p);
                let mut collided = false;
                let served = shard == self.index()
                    && self.run_local(c, id, ty, rid, |sh, now| match sh.push_marked(slot.take().unwrap(), auto, now) {
                        Ok(solid_engine_core::shard::AutoPush::Collision(req)) => {
                            slot = Some(req);
                            collided = true;
                            None
                        }
                        Ok(solid_engine_core::shard::AutoPush::Done(o)) => Some(to_response(Ok(Response::Push(o)))),
                        Err(e) => Some(to_response(Err::<Response, _>(e))),
                    });
                if !served {
                    // Collision d'identifiant automatique : sans effet, l'identifiant est régénéré (chemin asynchrone).
                    let mut p = slot.take().unwrap();
                    if collided {
                        p.job_id = 0;
                    }
                    submit!(|d| engine.push_async(p, d), Response::Push);
                }
                c.last_push_shard = Some(shard);
            }
            Ok(Request::AckBatch(rs)) if self.direct.is_some() => self.ack_batch(c, id, ty, rid, rs),
            Ok(Request::AckJob(r)) if self.owns(&r) => {
                {
                self.run_local(c, id, ty, rid, |sh, now| Some(to_response(sh.ack(r, now).map(|_| Response::Ack))));
            }
            }
            Ok(Request::NackJob { reservation, kind }) if self.owns(&reservation) => {
                self.run_local(c, id, ty, rid, |sh, now| Some(to_response(sh.nack(reservation, kind, now).map(|_| Response::Nack))));
            }
            Ok(Request::ExtendLease { reservation, lease_ms }) if self.owns(&reservation) => {
                self.run_local(c, id, ty, rid, |sh, now| {
                    Some(to_response(sh.extend_lease(reservation, lease_ms, now).map(|lease_deadline| Response::ExtendLease { lease_deadline })))
                });
            }
            Ok(Request::PushJob(p)) => c.last_push_shard = Some(submit!(|d| engine.push_async(p, d), Response::Push)),
            Ok(Request::AckJob(r)) => submit!(|d| engine.ack_async(r, d), |_| Response::Ack),
            Ok(Request::NackJob { reservation, kind }) => {
                submit!(|d| engine.nack_async(reservation, kind, d), |_| Response::Nack)
            }
            Ok(Request::ExtendLease { reservation, lease_ms }) => submit!(
                |d| engine.extend_lease_async(reservation, lease_ms, d),
                |lease_deadline| Response::ExtendLease { lease_deadline }
            ),
            Ok(Request::ClaimNextJob { channel_id, lease_ms, wait_ms }) => {
                // D2 : les étapes suivantes du balayage partent d'autres threads (MPSC) ; publications antérieures couvertes d'abord.
                if let Err(e) = engine.lane_fence() {
                    c.put_resp(&to_response(Err(e)).to_frame(ty, rid));
                    self.prof.add(3, t);
                    return;
                }
                c.claims = c.claims.wrapping_add(1);
                // Un job local est servi sans changer de thread ; un tour sur 8 balaie d'abord les autres shards.
                // Shard local en échec : le balayage des autres shards passe par le chemin asynchrone.
                if self.direct.as_ref().is_some_and(|d| d.borrow().failed.is_none())
                    && c.claims % 8 != 0
                    && self.run_local(c, id, ty, rid, |sh, now| match sh.claim(channel_id, lease_ms, now) {
                        Ok(None) => None,
                        other => Some(to_response(other.map(Response::Claim))),
                    })
                {
                    self.prof.add(3, t);
                    return;
                }
                c.inflight += 1;
                let (e, shared) = (engine.clone(), shared.clone());
                let gate = c.gate.clone();
                let hint = c.last_push_shard.filter(|_| self.affinity && c.claims % 8 != 0);
                let done = move |result: Result<Option<_>>| match result {
                    Ok(None) if wait_ms > 0 => {
                        e.spawn_claim_wait(channel_id, lease_ms, wait_ms, gate, move |r| {
                            shared.respond(id, to_response(r.map(Response::Claim)).to_frame(ty, rid));
                        });
                    }
                    other => shared.respond(id, to_response(other.map(Response::Claim)).to_frame(ty, rid)),
                };
                match hint {
                    Some(start) => engine.try_claim_async_from(channel_id, lease_ms, start, done),
                    None => engine.try_claim_async(channel_id, lease_ms, done),
                }
            }
            // D458 : attentes de réservation hors réacteur, sous la porte d'annulation de la connexion et la capacité bornée.
            Ok(Request::ClaimBatch { channel_id, lease_ms, max, wait_ms }) if wait_ms > 0 && max > 0 => {
                let max = max.min(crate::net::MAX_BATCH) as usize;
                self.gated_wait(c, id, ty, rid, move |e, g| e.claim_batch_wait_gated(channel_id, lease_ms, max, wait_ms, Some(g)).map(Response::ClaimBatch));
            }
            Ok(Request::ClaimBatchExact { channel, lease_ms, max, wait_ms }) if wait_ms > 0 && max > 0 => {
                let max = max.min(crate::net::MAX_BATCH) as usize;
                self.gated_wait(c, id, ty, rid, move |e, g| e.claim_batch_wait_ref_gated(channel, lease_ms, max, wait_ms, Some(g)).map(Response::ClaimBatch));
            }
            Ok(Request::ClaimNextJobExact { channel, lease_ms, wait_ms }) if wait_ms > 0 => {
                self.gated_wait(c, id, ty, rid, move |e, g| e.claim_ref_gated(channel, lease_ms, wait_ms, Some(g)).map(Response::Claim));
            }
            Ok(Request::WaitForJob { channel_id, timeout_ms }) if timeout_ms > 0 => {
                self.gated_wait(c, id, ty, rid, move |e, g| e.wait_for_job_gated(channel_id, timeout_ms, Some(g)).map(|a| Response::Wait { available: a }));
            }
            // Requêtes pures, sans accès au moteur : servies sur place, sans thread ni capacité.
            Ok(req @ (Request::Ping | Request::Auth(_) | Request::Subscribe { .. } | Request::SubscribeExact { .. } | Request::Credit { .. })) => {
                c.put_resp(&to_response(crate::net::handle(engine, req)).to_frame(ty, rid));
            }
            Ok(req) => {
                // Requêtes rares et potentiellement bloquantes : hors du réacteur, sous le quota local et le plafond global
                // (acquis avant le `spawn`) ; refus `Overloaded` non exécuté sans capacité.
                self.gated_wait(c, id, ty, rid, move |e, _| crate::net::handle(e, req));
            }
        }
        self.prof.add(3, t);
    }

    fn gated_wait(&self, c: &mut Conn, id: u64, ty: u8, rid: u64, work: impl FnOnce(&Engine, Arc<crate::engine::CancelGate>) -> Result<Response> + Send + 'static) {
        // D2 : le thread temporaire ne peut pas écrire dans les lanes ; les publications antérieures sont couvertes avant le `spawn`.
        if let Err(e) = self.engine.lane_fence() {
            self.shared.respond(id, to_response(Err(e)).to_frame(ty, rid));
            return;
        }
        c.inflight += 1;
        let (e, shared, gate) = (self.engine.clone(), self.shared.clone(), c.gate.clone());
        e.spawn_wait(&gate.clone(), move |e| work(e, gate), move |r| shared.respond(id, to_response(r).to_frame(ty, rid)));
    }

    /// ACK groupés en mode multi-shards : ceux du shard local sont appliqués sur place, les autres partent
    /// en une commande par shard ; une seule réponse, une fois chaque partie durable.
    fn ack_batch(&self, c: &mut Conn, id: u64, ty: u8, rid: u64, rs: Vec<Reservation>) {
        if let Some(e) = crate::net::ack_batch_too_large(rs.len()) {
            c.put_resp(&Response::Error(e).to_frame(ty, rid));
            return;
        }
        let n = rs.len();
        let me = self.index();
        let (mut results, mut local, mut remote_idx, mut remote) = (vec![None; n], Vec::new(), Vec::new(), Vec::new());
        {
            let mut d = self.direct.as_ref().unwrap().borrow_mut();
            let now = now_ms();
            for (i, r) in rs.into_iter().enumerate() {
                if self.engine.reservation_shard(&r).is_ok_and(|s| s == me) {
                    results[i] = match d.failed.clone() {
                        Some(e) => Some(e),
                        None => d.shard.ack(r, now).err(),
                    };
                    local.push(i);
                } else {
                    remote_idx.push(i);
                    remote.push(r);
                }
            }
        }
        c.inflight += 1;
        let shared = self.shared.clone();
        let parts = usize::from(!local.is_empty()) + usize::from(!remote.is_empty());
        if parts <= 1 && remote.is_empty() {
            let mut d = self.direct.as_ref().unwrap().borrow_mut();
            d.pending.push(Box::new(move |failure| {
                let resp = match failure {
                    Some(e) => Response::AckBatch(vec![Some(e.clone()); n]),
                    None => Response::AckBatch(results),
                };
                shared.respond(id, resp.to_frame(ty, rid));
            }));
            return;
        }
        let join = Arc::new(Mutex::new((results, parts)));
        let finish = {
            let (join, shared) = (join.clone(), shared.clone());
            move |apply: Box<dyn FnOnce(&mut Vec<Option<EngineError>>)>| {
                let mut j = join.lock().unwrap();
                apply(&mut j.0);
                j.1 -= 1;
                if j.1 == 0 {
                    let results = std::mem::take(&mut j.0);
                    drop(j);
                    shared.respond(id, Response::AckBatch(results).to_frame(ty, rid));
                }
            }
        };
        let finish = Arc::new(Mutex::new(Some(finish)));
        if !local.is_empty() {
            let finish = finish.clone();
            let mut d = self.direct.as_ref().unwrap().borrow_mut();
            d.pending.push(Box::new(move |failure| {
                let failure = failure.cloned();
                let f = finish.lock().unwrap();
                f.as_ref().unwrap()(Box::new(move |res| {
                    if let Some(e) = failure {
                        for i in local {
                            res[i] = Some(e.clone());
                        }
                    }
                }));
            }));
        }
        let finish = finish.clone();
        self.engine.ack_many_async(remote, move |per_job| {
            let f = finish.lock().unwrap();
            f.as_ref().unwrap()(Box::new(move |res| {
                for (i, r) in remote_idx.into_iter().zip(per_job) {
                    res[i] = r;
                }
            }));
        });
    }

    fn index(&self) -> usize {
        self.direct.as_ref().map_or(0, |d| d.borrow().index)
    }

    fn owns(&self, r: &Reservation) -> bool {
        self.direct.is_some() && self.engine.reservation_shard(r).is_ok_and(|s| s == self.index())
    }

    /// Exécute `f` sur le shard local ; la réponse part au flush (après le fsync en strict).
    /// Renvoie faux, sans rien envoyer, si `f` renvoie `None`.
    fn run_local(
        &self,
        c: &mut Conn,
        id: u64,
        ty: u8,
        rid: u64,
        f: impl FnOnce(&mut solid_engine_core::shard::Shard, u64) -> Option<Response>,
    ) -> bool {
        let mut d = self.direct.as_ref().unwrap().borrow_mut();
        let resp = match d.failed.clone() {
            Some(e) => Response::Error(e),
            None => match f(&mut d.shard, now_ms()) {
                Some(resp) => resp,
                None => return false,
            },
        };
        c.inflight += 1;
        let shared = self.shared.clone();
        d.pending.push(Box::new(move |failure| {
            let resp = match failure {
                Some(e) => Response::Error(e.clone()),
                None => resp,
            };
            shared.respond(id, resp.to_frame(ty, rid));
        }));
        true
    }

    /// Écrit ce qui est prêt, ferme si nécessaire et ajuste l'intérêt epoll.
    fn service(&mut self, id: u64) {
        let Some(c) = self.conns.get_mut(&id) else { return };
        let mut dead = false;
        while c.out_pos < c.out.len() {
            let t = self.prof.now();
            let w = c.stream.write(&c.out[c.out_pos..]);
            self.prof.add(5, t);
            self.prof.cnt(7, 1);
            if let Ok(n) = &w {
                self.prof.cnt(8, *n as u64);
            }
            match w {
                Ok(0) => {
                    dead = true;
                    break;
                }
                Ok(n) => c.out_pos += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => {
                    dead = true;
                    break;
                }
            }
        }
        if c.out_pos == c.out.len() {
            c.out.clear();
            c.out_pos = 0;
        }
        if dead || (c.closing && c.out.is_empty() && c.inflight == 0) {
            self.close(id);
            return;
        }
        let mut want = 0;
        // P4-c : plus de lecture tant que la sortie (vivante + engagée) a atteint son budget, ou qu'une requête attend de la place.
        let full = c.parked > 0 || c.live() + c.out_reserved >= crate::net::out_bytes_limit();
        let resume = c.parked > 0 && c.parked <= c.out_room();
        if !c.closing && c.inflight < MAX_IN_FLIGHT && !full {
            want |= EPOLLIN;
        }
        if !c.closing {
            want |= EPOLLRDHUP;
        }
        if !c.out.is_empty() {
            want |= EPOLLOUT;
        }
        if want != c.interest {
            c.interest = want;
            let mut ev = EpollEvent { events: want, data: id };
            let t = self.prof.now();
            unsafe { epoll_ctl(self.ep, CTL_MOD, c.stream.as_raw_fd(), &mut ev) };
            self.prof.add(6, t);
            self.prof.cnt(9, 1);
        }
        if resume {
            self.process_input(id);
            self.service(id);
        }
    }
}

const AUTO_COUNTER_MASK: u128 = (1 << 60) - 1;

/// Générateur d'identifiants automatiques du réacteur direct : pré-incrément du compteur 60 bits, jamais de wrap
/// (None une fois le compteur épuisé : le Push est alors refusé).
fn auto_ids(next_id: &mut u128) -> impl FnMut() -> Option<u128> + '_ {
    move || {
        if *next_id & AUTO_COUNTER_MASK == AUTO_COUNTER_MASK {
            return None;
        }
        *next_id += 1;
        Some(*next_id)
    }
}

struct Direct {
    shard: solid_engine_core::shard::Shard,
    durable: Option<crate::engine::Durable>,
    failed: Option<EngineError>,
    pending: crate::engine::Pending,
    next_id: u128,
    index: usize,
    mailbox: Arc<crate::engine::Mailbox>,
    waiters: Vec<Waiter>,
}

/// Requête bloquante en attente d'un job : réservation (`lease_ms` > 0 ) ou simple attente de disponibilité.
struct Waiter {
    conn: u64,
    ty: u8,
    rid: u64,
    channel_id: u16,
    lease_ms: Option<u32>,
    deadline: u64,
}

/// Retire les waiters d'une connexion ; rend leur nombre, qui est exactement l'`inflight` qu'ils portaient (restitué une fois :
/// un second appel rend 0). Retrait local seulement : ce n'est pas une révocation des obligations transférées à d'autres shards.
fn retire_waiters(waiters: &mut Vec<Waiter>, conn: u64) -> usize {
    let before = waiters.len();
    waiters.retain(|w| w.conn != conn);
    before - waiters.len()
}

fn direct_shard(engine: &Arc<Engine>, reactors: usize, index: usize, shared: &Shared) -> Option<std::cell::RefCell<Direct>> {
    if !crate::engine::direct_enabled() {
        return None;
    }
    assert!(reactors == engine.shard_count(), "REACTOR_DIRECT : un réacteur par shard");
    let (shard, durable, mailbox) = engine.take_direct(index).expect("shard direct indisponible");
    mailbox.set_wake_fd(shared.efd);
    // AD-5/AS-1 : (index+1) sur 28 bits, incarnation du shard sur 40 bits (32 utilisés), compteur local sur 60 bits.
    let next_id = ((index as u128 + 1) << 100) | ((shard.incarnation() as u128) << 60);
    Some(std::cell::RefCell::new(Direct {
        shard,
        durable,
        failed: None,
        pending: Vec::new(),
        next_id,
        index,
        mailbox,
        waiters: Vec::new(),
    }))
}

thread_local! {
    /// Adresse du `Shared` du réacteur pendant son `flush` : ses réponses sont relevées juste après, sans réveil.
    static IN_REACTOR_FLUSH: Cell<usize> = const { Cell::new(0) };
}

/// Envoie une trame `Dispatch` déjà encodée ; elle part après la durabilité.
/// Renvoie les octets engagés pour cette trame : le réacteur les ajoute à `Conn.out_reserved` et la réponse les libère à son arrivée.
fn queue_frame(body: solid_engine_protocol::DispatchBody, conn: u64, rid: u64, pending: &mut crate::engine::Pending, shared: &Arc<Shared>) -> usize {
    let frame = body.into_frame(rid);
    let cost = crate::net::frame_cost(&frame);
    let shared = shared.clone();
    pending.push(Box::new(move |failure| {
        let frame = match failure {
            Some(e) => Response::Error(e.clone()).to_frame(msg::DISPATCH, rid),
            None => frame,
        };
        shared.respond_charged(conn, Some(frame), cost);
    }));
    cost
}

/// Fusion : à chaque tour, chaque abonné reçoit des jobs du shard local (un seul passage par lot) ; si le
/// shard local est à sec et que d'autres shards existent, une réservation asynchrone groupée les sollicite.
#[allow(clippy::too_many_arguments)]
fn dispatch_subs(
    conns: &mut HashMap<u64, Conn>,
    subs: &mut [u64],
    rr: &mut usize,
    hungry: &Arc<AtomicBool>,
    (shared, engine, multi, index): (&Arc<Shared>, &Arc<Engine>, bool, usize),
    shard: &mut solid_engine_core::shard::Shard,
    pending: &mut crate::engine::Pending,
    failed: &Option<EngineError>,
    now: u64,
) {
    let len = subs.len();
    *rr = (*rr + 1) % len.max(1);
    for k in 0..len {
        let id = subs[(*rr + k) % len];
        let Some(c) = conns.get_mut(&id) else { continue };
        let Some(sub) = &c.sub else { continue };
        if c.closing {
            continue;
        }
        let (st, channel_id, lease_ms, rid) = (sub.st.clone(), sub.channel_id, sub.lease_ms, sub.rid);
        let gate = c.gate.clone();
        let credits = st.credits.load(Ordering::Acquire);
        if credits == 0 {
            continue;
        }
        if let Some(e) = failed {
            let frame = Response::Error(e.clone()).to_frame(msg::DISPATCH, rid);
            let _ = write_frame(&mut c.out, &frame);
            c.closing = true;
            continue;
        }
        // P4-c : la capacité de sortie conditionne l'engagement de réservations métier (le crédit n'est qu'une autorisation logique).
        let per_job = solid_engine_core::claimed_job_cost(engine.config().limits.max_payload_bytes).unwrap_or(usize::MAX).saturating_add(DISPATCH_FRAME_BYTES);
        if c.out_room() < per_job.saturating_add(DISPATCH_FRAME_BYTES * 2) {
            continue;
        }
        let want = (credits.min(DISPATCH_MAX) as usize).min(c.out_room() / per_job.max(1)).max(1);
        let mut got = 0u64;
        let mut body = solid_engine_protocol::DispatchBody::new();
        let cap = shard.claim_response_max_bytes();
        while (got as usize) < want {
            match shard.claim_budgeted(channel_id, lease_ms, now, cap.saturating_sub(body.len()), |m, p| body.push(m, p)) {
                Ok(ClaimStep::Claimed(())) => got += 1,
                // Le job suivant ne tient pas dans la trame courante : clôture puis nouvel essai sur trame vide.
                Ok(ClaimStep::OverBudget) if !body.is_empty() => {
                    c.out_reserved += queue_frame(std::mem::take(&mut body), id, rid, pending, shared);
                    continue;
                }
                // Tête de file trop volumineuse : rien n'est réservé ; le refus est compté (diagnostic).
                Ok(ClaimStep::OverBudget) => {
                    crate::engine::note_claim_refusal();
                    break;
                }
                Ok(ClaimStep::Empty) | Err(_) => break,
            }
            if body.len() >= DISPATCH_MAX_BYTES {
                c.out_reserved += queue_frame(std::mem::take(&mut body), id, rid, pending, shared);
            }
        }
        if got > 0 {
            st.credits.fetch_sub(got, Ordering::AcqRel);
            if !body.is_empty() {
                c.out_reserved += queue_frame(body, id, rid, pending, shared);
            }
        }
        let left = credits - got;
        if !multi || left == 0 || st.remote_busy.load(Ordering::Acquire) {
            continue;
        }
        let gen = engine.notify_ticks();
        let retry = !st.remote_empty.load(Ordering::Acquire) || st.remote_gen.load(Ordering::Acquire) != gen || now >= st.retry_at.load(Ordering::Acquire);
        if !retry {
            continue;
        }
        // Les réservations distantes sont bornées par la place restante : charge = rwant × taille maximale d'un job.
        let rwant = left.min(DISPATCH_MAX).min((c.out_room() / per_job.max(1)) as u64);
        if rwant == 0 {
            continue;
        }
        let rres = rwant as usize * per_job;
        c.out_reserved += rres;
        st.remote_busy.store(true, Ordering::Release);
        st.remote_gen.store(gen, Ordering::Release);
        // Armé avant la requête : un job prêt pendant la réservation réveille ce réacteur.
        hungry.store(true, Ordering::Release);
        st.credits.fetch_sub(rwant, Ordering::AcqRel);
        let (shared, st) = (shared.clone(), st.clone());
        engine.claim_many_async_gated(channel_id, lease_ms, rwant as usize, index, Some(gate), move |res, unproven| {
            let (jobs, error) = match res {
                Ok(jobs) => (jobs, None),
                Err(e) => (Vec::new(), Some(e)),
            };
            // Ledger B = A + E + C + U : seule la non-consommation démontrée est restituée. Les crédits dont l'effet n'est pas
            // prouvé (U) restent engagés pour la durée de l'abonnement et ne sont jamais réattribués (D420, D421).
            let consumed = jobs.len() as u64;
            settle_credits(&st, rwant, consumed, unproven);
            st.remote_empty.store(jobs.is_empty(), Ordering::Release);
            let delay = if error.is_some() { 1000 } else { REMOTE_RETRY_MS };
            st.retry_at.store(now_ms() + delay, Ordering::Release);
            if let Some(e) = error {
                shared.respond(id, Response::Error(e).to_frame(msg::DISPATCH, rid));
            }
            // Les charges des trames somment `rres` : les premières libèrent leur coût, la dernière le reliquat (ou libération seule).
            let mut chunk = Vec::new();
            let mut bytes = 0usize;
            let mut left_charge = rres;
            let mut jobs = jobs.into_iter().peekable();
            while let Some(job) = jobs.next() {
                bytes += job.payload.len() + 64;
                chunk.push(job);
                if bytes >= DISPATCH_MAX_BYTES || jobs.peek().is_none() {
                    let frame = Response::Dispatch(std::mem::take(&mut chunk)).to_frame(msg::DISPATCH, rid);
                    let charge = if jobs.peek().is_none() { left_charge } else { crate::net::frame_cost(&frame).min(left_charge) };
                    left_charge -= charge;
                    shared.respond_charged(id, Some(frame), charge);
                    bytes = 0;
                }
            }
            if left_charge > 0 && chunk.is_empty() && bytes == 0 && rres == left_charge {
                shared.respond_charged(id, None, left_charge);
            }
            st.remote_busy.store(false, Ordering::Release);
            shared.wake();
        });
    }
}

/// `SOLID_ENGINE_REACTOR_PIN=1` : épingle le réacteur `index` sur le cœur `index` (modulo les cœurs disponibles).
fn pin_to_core(index: usize) {
    if std::env::var_os("SOLID_ENGINE_REACTOR_PIN").is_none() {
        return;
    }
    extern "C" {
        fn sched_setaffinity(pid: i32, size: usize, mask: *const u64) -> i32;
    }
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let cpu = index % cpus;
    let mut mask = [0u64; 16];
    mask[cpu / 64] = 1 << (cpu % 64);
    unsafe { sched_setaffinity(0, std::mem::size_of_val(&mask), mask.as_ptr()) };
}

/// Trames Exact : traitées par `net::handle` (jamais par la lecture directe du shard).
fn is_exact_request(r: &Request) -> bool {
    crate::net::requires_binding(r)
}

/// Requêtes qui modifient l'état du shard : refusées sans effet quand il est en échec.
fn is_mutation(r: &Request) -> bool {
    matches!(
        r,
        Request::PushJob(_)
            | Request::PushBatch(_)
            | Request::AckJob(_)
            | Request::NackJob { .. }
            | Request::ExtendLease { .. }
            | Request::CancelJob { .. }
            | Request::ClaimNextJob { .. }
            | Request::ClaimBatch { .. }
            | Request::AckBatch(_)
    )
}

fn to_response(r: Result<Response>) -> Response {
    r.unwrap_or_else(Response::Error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solid_engine_core::{NackKind, PushRequest, Reservation};
    use solid_engine_core::config::Config;
    use solid_engine_core::shard::Shard;

    // Toute requête qui peut atteindre `Shard::{push,claim,ack,nack,extend_lease,cancel}` doit être refusée après un fail-stop.
    #[test]
    fn is_mutation_covers_every_shard_mutating_request() {
        let res = Reservation { job_id: 1, reservation_id: 1, fencing_token: 1 };
        let push = PushRequest { job_id: 1, channel_id: 1, priority: 0, max_attempts: 1, delay_ms: 0, partition_key: vec![], payload: vec![] };
        let mutating = [
            Request::PushJob(push.clone()),
            Request::PushBatch(vec![push]),
            Request::ClaimNextJob { channel_id: 1, lease_ms: 1, wait_ms: 0 },
            Request::ClaimBatch { channel_id: 1, lease_ms: 1, max: 1, wait_ms: 0 },
            Request::AckJob(res),
            Request::AckBatch(vec![res]),
            Request::NackJob { reservation: res, kind: NackKind::Fail },
            Request::ExtendLease { reservation: res, lease_ms: 1 },
            Request::CancelJob { job_id: 1 },
        ];
        for r in &mutating {
            assert!(is_mutation(r), "{r:?} doit être gardé après fail-stop");
        }
        for r in [Request::Ping, Request::GetJob { job_id: 1 }, Request::GetQueueStats { channel_id: None }, Request::WaitForJob { channel_id: 1, timeout_ms: 0 }] {
            assert!(!is_mutation(&r), "{r:?} est en lecture seule");
        }
    }

    /// C8 / B : un abonné Hyperlane dont la réservation distante rend `Overloaded` garde son abonnement et reprend.
    struct SubRig {
        e: Arc<Engine>,
        s0: Shard,
        s1: Shard,
        mb1: Arc<crate::engine::Mailbox>,
        shared: Arc<Shared>,
        conns: HashMap<u64, Conn>,
        subs: Vec<u64>,
        st: Arc<SubState>,
        rr: usize,
        hungry: Arc<AtomicBool>,
        _peer: UnixStream,
    }

    impl SubRig {
        fn new(credits: u64) -> Self {
            std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
            let mut cfg = Config::default();
            cfg.engine.shards = 2;
            cfg.engine.mailbox_capacity = 1;
            let e = Engine::start(cfg).unwrap();
            let (s0, _, mb0) = e.take_direct(0).unwrap();
            let (s1, _, mb1) = e.take_direct(1).unwrap();
            mb0.open();
            mb1.open();
            let shared = Arc::new(Shared { efd: unsafe { eventfd(0, 0) }, responses: Mutex::new(Vec::new()), new_conns: Mutex::new(Vec::new()), dead: AtomicBool::new(false) });
            let (a, peer) = UnixStream::pair().unwrap();
            let st = Arc::new(SubState {
                credits: AtomicU64::new(credits),
                unproven: AtomicU64::new(0),
                remote_busy: AtomicBool::new(false),
                remote_empty: AtomicBool::new(false),
                remote_gen: AtomicU64::new(0),
                retry_at: AtomicU64::new(0),
            });
            let conn = Conn {
                stream: Stream::Unix(a),
                inbuf: Vec::new(),
                pos: 0,
                out: Vec::new(),
                out_pos: 0,
                inflight: 0,
                interest: 0,
                closing: false,
                last_push_shard: None,
                claims: 0,
                gate: crate::engine::CancelGate::new(),
                authed: true,
                bound: false,
                sub: Some(Sub { channel_id: 1, lease_ms: 60_000, rid: 7, st: st.clone() }),
                resv: Vec::new(),
                out_reserved: 0,
                parked: 0,
            };
            Self { e, s0, s1, mb1, shared, conns: HashMap::from([(1, conn)]), subs: vec![1], st, rr: 0, hungry: Arc::new(AtomicBool::new(false)), _peer: peer }
        }

        fn dispatch(&mut self) {
            let mut pending: crate::engine::Pending = Vec::new();
            dispatch_subs(&mut self.conns, &mut self.subs, &mut self.rr, &self.hungry, (&self.shared, &self.e, true, 0), &mut self.s0, &mut pending, &None, now_ms());
            for p in pending {
                p(None);
            }
        }

        /// Fait servir S1 : les commandes distantes reçues sont exécutées et leurs réponses libérées.
        fn serve_s1(&mut self) {
            let mut pending: crate::engine::Pending = Vec::new();
            self.mb1.apply(&mut self.s1, &mut pending, &None, now_ms());
            for p in pending {
                p(None);
            }
        }

        /// Fait servir S1, puis échoue la libération de ses réponses (flush en échec) : les réservations existent, la réponse
        /// rendue à l'appelant est `Internal` à effet indéterminé.
        fn serve_s1_unknown(&mut self) {
            let mut pending: crate::engine::Pending = Vec::new();
            self.mb1.apply(&mut self.s1, &mut pending, &None, now_ms());
            let unknown = EngineError::new(ErrorCode::Internal, "flush failed; outcome unknown");
            for p in pending {
                p(Some(&unknown));
            }
        }

        fn push_s1(&mut self, n: u128) {
            for k in 0..n {
                let p = PushRequest { job_id: 1000 + k + 1, channel_id: 1, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: vec![], payload: vec![1] };
                self.s1.push(p, now_ms()).unwrap();
            }
        }

        /// Trames DISPATCH relevées : (erreurs, ids de jobs livrés).
        fn drain(&self) -> (Vec<ErrorCode>, Vec<u128>) {
            let (mut errors, mut ids) = (Vec::new(), Vec::new());
            for (_, f, _) in self.shared.responses.lock().unwrap().drain(..) {
                let Some(f) = f else { continue };
                match Response::decode(f.msg_type, &f.body).unwrap() {
                    Response::Error(e) => errors.push(e.code),
                    Response::Dispatch(jobs) => ids.extend(jobs.iter().map(|j| j.job_id)),
                    other => panic!("trame inattendue {other:?}"),
                }
            }
            (errors, ids)
        }

        /// Sature S1 (une commande en attente dans sa boîte), puis provoque `Overloaded` dans la réservation distante.
        fn overload(&mut self) {
            self.e.claim_many_async(1, 1000, 1, 0, |_, _| {});
            self.dispatch();
            let (errors, ids) = self.drain();
            assert_eq!((errors, ids), (vec![ErrorCode::Overloaded], vec![]), "trame d'erreur DISPATCH attendue, sans job");
            let c = &self.conns[&1];
            assert!(c.sub.is_some() && !c.closing, "l'abonnement doit survivre");
            assert_eq!(self.st.credits.load(Ordering::SeqCst), 10, "crédits restitués");
            assert!(!self.st.remote_busy.load(Ordering::SeqCst));
            self.serve_s1();
        }
    }

    #[test]
    fn subscription_survives_overload_and_resumes_on_ready_event() {
        let mut r = SubRig::new(10);
        r.overload();
        r.push_s1(3);
        r.dispatch();
        r.serve_s1();
        assert_eq!(r.drain(), (vec![], vec![]), "pas de nouvelle tentative avant l'événement ou l'échéance");
        r.e.notify_ready();
        r.dispatch();
        r.serve_s1();
        let (errors, mut ids) = r.drain();
        ids.sort();
        println!("B reprise sur événement : erreurs={errors:?} jobs={ids:?} crédits={}", r.st.credits.load(Ordering::SeqCst));
        assert_eq!((errors, ids), (vec![], vec![1001, 1002, 1003]));
        assert_eq!(r.st.credits.load(Ordering::SeqCst), 7);
        r.dispatch();
        r.serve_s1();
        assert_eq!(r.drain(), (vec![], vec![]), "aucun doublon");
    }

    /// C2.5-c2 (D420, D423) : réservation distante à effet indéterminé. `dispatch_subs` réel : les crédits engagés ne sont pas
    /// restitués (ancienne formule : 10 restitués alors que 3 réservations existent). Ledger B = A + E + C + U.
    #[test]
    fn indeterminate_remote_claim_keeps_credits_engaged_c2() {
        let mut r = SubRig::new(10);
        r.push_s1(3);
        r.dispatch();
        r.serve_s1_unknown();
        let (errors, ids) = r.drain();
        let (a, u) = (r.st.credits.load(Ordering::SeqCst), r.st.unproven.load(Ordering::SeqCst));
        let reserved = (1001..=1003u128).filter(|id| r.s1.get(*id, now_ms()).unwrap().attempts > 0).count() as u64;
        println!("C2-LEDGER erreurs={errors:?} livrés={} A={a} U={u} réservations_réelles={reserved} (ancienne formule : A=10)", ids.len());
        assert_eq!(errors, vec![ErrorCode::Internal]);
        assert!(ids.is_empty());
        assert_eq!(reserved, 3, "les réservations existent malgré l'erreur");
        assert_eq!(a + u + ids.len() as u64, 10, "B = A + E + C + U (E = 0 en fin de balayage)");
        assert!(a + reserved <= 10 - u + reserved && a <= 10 - reserved, "crédits restitués {a} + réservations {reserved} ne peuvent excéder 10");
        assert!(!r.st.remote_busy.load(Ordering::SeqCst));
    }

    /// D438 : l'abonnement est fermé alors qu'une réservation distante est en vol ; sa complétion tardive, indéterminée,
    /// n'affecte ni ne crédite un nouvel abonnement. Les 3 réservations survivent à la destruction du compteur local.
    #[test]
    fn late_indeterminate_completion_after_subscription_close_is_isolated_c2() {
        let mut r = SubRig::new(10);
        r.push_s1(3);
        r.dispatch();
        let old = r.st.clone();
        assert_eq!(old.credits.load(Ordering::SeqCst), 0, "E = 10 engagés avant la fermeture");
        r.conns.remove(&1);
        r.subs.clear();
        let fresh = Arc::new(SubState {
            credits: AtomicU64::new(10),
            unproven: AtomicU64::new(0),
            remote_busy: AtomicBool::new(false),
            remote_empty: AtomicBool::new(false),
            remote_gen: AtomicU64::new(0),
            retry_at: AtomicU64::new(0),
        });
        r.serve_s1_unknown();
        let reserved = (1001..=1003u128).filter(|id| r.s1.get(*id, now_ms()).unwrap().attempts > 0).count();
        println!("C2-CLOSE ancien A={} U={} ; nouveau A={} U={} ; réservations survivantes={reserved}", old.credits.load(Ordering::SeqCst), old.unproven.load(Ordering::SeqCst), fresh.credits.load(Ordering::SeqCst), fresh.unproven.load(Ordering::SeqCst));
        assert_eq!((old.credits.load(Ordering::SeqCst), old.unproven.load(Ordering::SeqCst)), (0, 10), "aucune restitution sans preuve");
        assert_eq!((fresh.credits.load(Ordering::SeqCst), fresh.unproven.load(Ordering::SeqCst)), (10, 0), "nouvel abonnement intact");
        assert_eq!(reserved, 3, "les réservations restent portées par le shard (état Claimed, lease)");
    }

    /// D486 / D571 : ancien abonnement fermé, complétion tardive indéterminée, NOUVEL abonnement indépendant, puis destruction finale de
    /// l'ancien état. Preuve de destruction par `Weak` (aucune génération numérique : l'`Arc` suffit) ; responsabilités survivantes lues sur S1.
    #[test]
    fn old_subscription_final_destruction_does_not_contaminate_new_one_d486() {
        let mut r = SubRig::new(10);
        r.push_s1(3);
        r.dispatch();
        let old = r.st.clone();
        let weak = Arc::downgrade(&old);
        r.conns.remove(&1);
        r.subs.clear();
        r.st = Arc::new(fresh_state(10));
        let (a, peer) = UnixStream::pair().unwrap();
        let fresh = r.st.clone();
        r.conns.insert(
            2,
            Conn {
                stream: Stream::Unix(a),
                inbuf: Vec::new(),
                pos: 0,
                out: Vec::new(),
                out_pos: 0,
                inflight: 0,
                interest: 0,
                closing: false,
                last_push_shard: None,
                claims: 0,
                gate: crate::engine::CancelGate::new(),
                authed: true,
                bound: false,
                sub: Some(Sub { channel_id: 1, lease_ms: 60_000, rid: 8, st: fresh.clone() }),
                resv: Vec::new(),
                out_reserved: 0,
                parked: 0,
            },
        );
        r.subs.push(2);
        r._peer = peer;
        r.serve_s1_unknown();
        assert_eq!((old.credits.load(Ordering::SeqCst), old.unproven.load(Ordering::SeqCst)), (0, 10), "complétion tardive : crédits de l'ancien non restitués");
        assert!(weak.strong_count() >= 1, "l'ancien état est vivant tant qu'une référence existe");
        drop(old);
        assert!(weak.upgrade().is_none(), "destruction finale de l'ancien état : plus aucune référence (callback, connexion, abonnement)");
        r.drain();
        let reserved = (1001..=1003u128).filter(|id| r.s1.get(*id, now_ms()).unwrap().attempts > 0).count();
        assert_eq!(reserved, 3, "les réservations survivent à la destruction de l'ancien état");
        r.s1.push(PushRequest { job_id: 1004, channel_id: 1, priority: 0, max_attempts: 3, delay_ms: 0, partition_key: vec![], payload: vec![1] }, now_ms()).unwrap();
        r.dispatch();
        r.serve_s1();
        let (errors, ids) = r.drain();
        println!("D486 réservations_survivantes={reserved} nouvel_abonnement_livre={ids:?} A_nouveau={} U_nouveau={}", fresh.credits.load(Ordering::SeqCst), fresh.unproven.load(Ordering::SeqCst));
        assert_eq!((errors, ids), (vec![], vec![1004]), "seul le nouvel abonnement sert, sans redélivrer les jobs Claimed de l'ancien");
        assert_eq!((fresh.credits.load(Ordering::SeqCst), fresh.unproven.load(Ordering::SeqCst)), (9, 0), "nouvel abonnement non contaminé");
    }

    #[test]
    fn retire_waiters_returns_each_inflight_once_and_keeps_others_c3() {
        let w = |conn, rid| Waiter { conn, ty: 1, rid, channel_id: 1, lease_ms: Some(1), deadline: 9 };
        let mut v = vec![w(1, 10), w(2, 11), w(1, 12), w(3, 13)];
        assert_eq!(retire_waiters(&mut v, 1), 2);
        assert_eq!(v.iter().map(|x| (x.conn, x.rid)).collect::<Vec<_>>(), vec![(2, 11), (3, 13)]);
        assert_eq!(retire_waiters(&mut v, 1), 0, "pas de seconde restitution");
    }

    fn fresh_state(a: u64) -> SubState {
        SubState {
            credits: AtomicU64::new(a),
            unproven: AtomicU64::new(0),
            remote_busy: AtomicBool::new(false),
            remote_empty: AtomicBool::new(false),
            remote_gen: AtomicU64::new(0),
            retry_at: AtomicU64::new(0),
        }
    }

    /// D550/D551 : contrat. `u64::MAX` borne chacun des compteurs de STOCKAGE (A, U) séparément, pas la capacité totale B, qui n'existe
    /// que comme grandeur de preuve (u128). T = crédits acceptés puis définitivement retirés par saturation à la restitution ; les crédits
    /// refusés à l'octroi (A saturé) ne sont jamais acceptés donc hors de B. Oracle en u128, T prédit par la formule max(0, avant + x − MAX)
    /// calculée AVANT l'opération (jamais déduit de l'état final) ; identité B = A + E + C + U + T vérifiée à chaque pas.
    /// Les crédits non prouvés > `rwant − consumed` (hors précondition) exercent la garde R3 sans voie de production artificielle.
    #[test]
    fn credit_ledger_identity_with_saturation_truncation_u128_model_c25d() {
        let max = u64::MAX as u128;
        let st = fresh_state(u64::MAX - 1000);
        let (mut b, mut e, mut c, mut t, mut refused) = (max - 1000, 0u128, 0u128, 0u128, 0u128);
        let mut outstanding: Vec<u64> = Vec::new();
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let (mut trunc_events, mut refused_events, mut guard_events) = (0u32, 0u32, 0u32);
        for _ in 0..50_000 {
            let a0 = st.credits.load(Ordering::SeqCst) as u128;
            let u0 = st.unproven.load(Ordering::SeqCst) as u128;
            match next() % 3 {
                0 => {
                    let n = next() % 5000;
                    let accepted = (max - a0).min(n as u128);
                    add_saturating(&st.credits, n);
                    b += accepted;
                    refused += n as u128 - accepted;
                    refused_events += (accepted < n as u128) as u32;
                }
                1 => {
                    let rwant = (a0.min(256)) as u64;
                    if rwant > 0 {
                        st.credits.fetch_sub(rwant, Ordering::AcqRel);
                        e += rwant as u128;
                        outstanding.push(rwant);
                    }
                }
                _ => {
                    let Some(rwant) = outstanding.pop() else { continue };
                    let consumed = next() % (rwant + 1);
                    let slack = rwant - consumed;
                    let guarded = next() % 8 == 0;
                    let unproven_in = if guarded { slack + 1 + next() % 300 } else { next() % (slack + 1) };
                    let u_eff = (unproven_in as u128).min(slack as u128);
                    guard_events += (unproven_in as u128 > slack as u128) as u32;
                    let returned = rwant as u128 - consumed as u128 - u_eff;
                    let t_a = (a0 + returned).saturating_sub(max);
                    let t_u = (u0 + u_eff).saturating_sub(max);
                    settle_credits(&st, rwant, consumed, unproven_in as usize);
                    e -= rwant as u128;
                    c += consumed as u128;
                    t += t_a + t_u;
                    trunc_events += (t_a + t_u > 0) as u32;
                }
            }
            let (a, u) = (st.credits.load(Ordering::SeqCst) as u128, st.unproven.load(Ordering::SeqCst) as u128);
            assert_eq!(b, a + e + c + u + t, "B = A + E + C + U + T rompu (B={b} A={a} E={e} C={c} U={u} T={t})");
        }
        println!("C25D-LEDGER pas=50000 B={b} T={t} refusés_à_l_octroi={refused} troncatures={trunc_events} octrois_saturés={refused_events} garde_R3_exercée={guard_events}");
        assert!(trunc_events > 0 && refused_events > 0 && guard_events > 0, "les trois frontières doivent être activées");
    }

    /// D552 : témoin ciblé de la garde R3 sur la fonction de règlement : un `unproven` hors précondition est borné à `rwant − consumed`,
    /// sans sous-débordement de la restitution ni dépassement de U au-delà des crédits engagés.
    #[test]
    fn settle_credits_clamps_excessive_unproven_without_underflow_c25d() {
        let st = fresh_state(0);
        settle_credits(&st, 10, 3, 1_000_000);
        assert_eq!((st.credits.load(Ordering::SeqCst), st.unproven.load(Ordering::SeqCst)), (0, 7));
        let st = fresh_state(0);
        settle_credits(&st, 10, 3, 2);
        assert_eq!((st.credits.load(Ordering::SeqCst), st.unproven.load(Ordering::SeqCst)), (5, 2));
    }

    /// D566 : saturation de U. Une dette indéterminée ne se convertit jamais en crédit disponible : même quand U sature, les crédits
    /// engagés restent retirés de A (sous-livraison sûre) ; U est une variable de preuve, écrite seulement (aucune décision ne la lit).
    #[test]
    fn saturated_unproven_never_becomes_available_credit_d566() {
        let st = fresh_state(0);
        st.unproven.store(u64::MAX - 5, Ordering::SeqCst);
        settle_credits(&st, 256, 0, 256);
        assert_eq!(st.unproven.load(Ordering::SeqCst), u64::MAX, "U sature, jamais de wrap");
        assert_eq!(st.credits.load(Ordering::SeqCst), 0, "aucun des 256 crédits engagés n'est restitué à A");
        settle_credits(&st, 256, 256, 0);
        assert_eq!((st.credits.load(Ordering::SeqCst), st.unproven.load(Ordering::SeqCst)), (0, u64::MAX));
    }

    #[test]
    fn credit_additions_saturate_without_wrap_c2() {
        let a = AtomicU64::new(u64::MAX - 1);
        add_saturating(&a, 5);
        assert_eq!(a.load(Ordering::SeqCst), u64::MAX);
        add_saturating(&a, 1);
        assert_eq!(a.load(Ordering::SeqCst), u64::MAX);
    }

    /// C2.5-c / D485 : crédits proches de `u64::MAX` : engagement (256), ajout concurrent (1000), restitution. Le compteur est une
    /// borne de stockage saturante : « pas de wrap » n'est PAS « conservation exacte ». Les crédits tronqués (T) ne correspondent à
    /// aucune transition autorisée du client : T = (B0 + demandés − consommés) − MAX, calculé hors du moteur ; la sous-livraison est
    /// sûre (jamais de sur-réservation : 3 réservations réelles, 3 jobs livrés). Contrat : compteur effectivement illimité (≥ 2^64 − 1).
    #[test]
    fn credits_near_max_saturate_without_wrap_and_truncation_is_exactly_accounted_c2() {
        let b0 = u64::MAX - 3;
        let mut r = SubRig::new(b0);
        r.push_s1(3);
        r.dispatch();
        let engaged_a = r.st.credits.load(Ordering::SeqCst);
        // P4-c : l'engagement distant est borné par la place de sortie (limite / coût maximal d'un job), au plus DISPATCH_MAX.
        let per_job = solid_engine_core::claimed_job_cost(r.e.config().limits.max_payload_bytes).unwrap() + DISPATCH_FRAME_BYTES;
        let engaged = (DISPATCH_MAX as usize).min(crate::net::out_bytes_limit() / per_job) as u64;
        assert!(engaged > 3 && engaged <= DISPATCH_MAX);
        assert_eq!(engaged_a, b0 - engaged, "engagement borné par la capacité de sortie avant la réponse du shard distant");
        add_saturating(&r.st.credits, 1000);
        let accepted_add = r.st.credits.load(Ordering::SeqCst) - engaged_a;
        assert_eq!(accepted_add, u64::MAX - engaged_a, "ajout accepté jusqu'à la borne : {accepted_add} sur 1000 demandés");
        r.serve_s1();
        let (errors, ids) = r.drain();
        let reserved = (1001..=1003u128).filter(|id| r.s1.get(*id, now_ms()).unwrap().attempts > 0).count() as u128;
        let a = r.st.credits.load(Ordering::SeqCst);
        let true_value = b0 as u128 + 1000 - ids.len() as u128;
        let truncated = true_value - a as u128;
        println!("C2-SAT B0={b0} engagés={engaged} demandés=1000 acceptés={accepted_add} consommés={} A={a} U={} tronqués={truncated} réservations={reserved}", ids.len(), r.st.unproven.load(Ordering::SeqCst));
        assert_eq!((errors, ids.len(), reserved), (vec![], 3, 3));
        assert_eq!(a, u64::MAX, "saturation, jamais de wrap");
        assert_eq!(truncated, (b0 as u128 + 1000 - 3) - u64::MAX as u128, "troncature entièrement imputable à la borne de stockage");
        assert_eq!(r.st.unproven.load(Ordering::SeqCst), 0);
    }

    /// P4-c2 / D881 : vérification INDÉPENDANTE de l'engagement de `credits_near_max_…` : calculé à partir de littéraux du contrat
    /// (sortie 32 Mio = 33 554 432 ; payload max 1 Mio = 1 048 576 ; 48 octets de job ; trame Dispatch = 20 + 4 + 4 octets),
    /// et non des constantes du code. 33 554 432 / (1 048 576 + 48 + 28) = 31,99 -> 31 jobs engagés (< DISPATCH_MAX = 256).
    #[test]
    fn credits_near_max_engagement_matches_independent_literal_formula_p4c2() {
        if std::env::var("SOLID_ENGINE_OUT_BYTES").is_ok() {
            return;
        }
        let b0 = u64::MAX - 3;
        let mut r = SubRig::new(b0);
        r.push_s1(3);
        r.dispatch();
        let engaged = b0 - r.st.credits.load(Ordering::SeqCst);
        let per_job: u64 = 1_048_576 + 48 + (20 + 4 + 4);
        assert_eq!(engaged, (33_554_432u64 / per_job).min(256));
        assert_eq!(engaged, 31, "littéral : 33 554 432 / 1 048 652 = 31 (arrondi par défaut)");
    }

    /// Variante à effet indéterminé : U est une BORNE des crédits non prouvés (réservations réelles ≤ U ≤ engagés), pas un décompte exact ;
    /// elle reste vraie quand A est saturé, et les crédits engagés ne sont pas restitués (D420).
    #[test]
    fn credits_near_max_with_indeterminate_claim_keeps_unproven_bound_c2() {
        let mut r = SubRig::new(u64::MAX - 3);
        r.push_s1(3);
        r.dispatch();
        add_saturating(&r.st.credits, 1000);
        r.serve_s1_unknown();
        let _ = r.drain();
        let (a, u) = (r.st.credits.load(Ordering::SeqCst), r.st.unproven.load(Ordering::SeqCst));
        let reserved = (1001..=1003u128).filter(|id| r.s1.get(*id, now_ms()).unwrap().attempts > 0).count() as u64;
        println!("C2-SAT-UNK A={a} U={u} réservations={reserved}");
        assert_eq!(a, u64::MAX);
        assert!(reserved <= u && u <= 256, "réservations réelles ({reserved}) <= U ({u}) <= engagés (256), indépendamment de la saturation de A");
    }

    /// Contrôle : non-exécution prouvée (S1 saturée) : restitution intégrale, U = 0 (comportement inchangé).
    #[test]
    fn proven_not_executed_remote_claim_still_refunds_c2() {
        let mut r = SubRig::new(10);
        r.overload();
        assert_eq!(r.st.credits.load(Ordering::SeqCst), 10);
        assert_eq!(r.st.unproven.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn subscription_survives_overload_and_resumes_on_deadline() {
        let mut r = SubRig::new(10);
        r.overload();
        r.push_s1(3);
        let t0 = std::time::Instant::now();
        let mut got = Vec::new();
        while got.is_empty() && t0.elapsed() < std::time::Duration::from_secs(3) {
            std::thread::sleep(std::time::Duration::from_millis(10));
            r.dispatch();
            r.serve_s1();
            got = r.drain().1;
        }
        println!("B reprise sur échéance : {} jobs après {} ms", got.len(), t0.elapsed().as_millis());
        got.sort();
        assert_eq!(got, vec![1001, 1002, 1003]);
        assert!(t0.elapsed() < std::time::Duration::from_millis(1500), "reprise bornée par le backoff de 1000 ms");
    }
}
