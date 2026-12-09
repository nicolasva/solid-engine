//! Serveur réseau : sockets Unix et TCP, connexions persistantes, requêtes en vol multiples.

use crate::engine::Engine;
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::{
    msg, read_frame, Frame, ProtocolError, Request, Response,
};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// Délai maximal avant de revérifier l'arrêt ; une connexion entrante réveille l'acceptation immédiatement.
const ACCEPT_POLL: Duration = Duration::from_millis(20);

#[repr(C)]
struct PollFd {
    fd: i32,
    events: i16,
    revents: i16,
}

extern "C" {
    fn poll(fds: *mut PollFd, nfds: u64, timeout: i32) -> i32;
}

/// Attend une connexion entrante sur le socket d'écoute (au plus `ACCEPT_POLL`) ; sinon dort après une erreur.
fn pause_after_accept_error(e: &std::io::Error, fd: std::os::fd::RawFd) {
    if e.kind() == std::io::ErrorKind::WouldBlock {
        let mut p = PollFd {
            fd,
            events: 1,
            revents: 0,
        };
        unsafe { poll(&mut p, 1, ACCEPT_POLL.as_millis() as i32) };
    } else {
        std::thread::sleep(ACCEPT_POLL);
    }
}
/// Marge pour l'enveloppe et les champs fixes autour du payload.
const BODY_OVERHEAD: usize = 4096;

pub struct Server {
    engine: Arc<Engine>,
    tcp_addr: Option<SocketAddr>,
    unix_path: Option<PathBuf>,
    accept_threads: Vec<JoinHandle<()>>,
}

impl Server {
    pub fn start(cfg: Config) -> std::io::Result<Self> {
        let server_cfg = cfg.server.clone();
        let token = resolve_token(&server_cfg)?;
        let direct_shards = crate::engine::direct_enabled().then_some(cfg.engine.shards);
        validate_out_budget(&cfg).map_err(std::io::Error::other)?;
        let engine = Engine::start(cfg).map_err(std::io::Error::other)?;
        let conns = Arc::new(AtomicUsize::new(0));
        let mut accept_threads = Vec::new();
        let (mut tcp_addr, mut unix_path) = (None, None);

        // En mode direct, chaque shard est possédé par son propre réacteur.
        let reactors = direct_shards.unwrap_or_else(reactor_count);
        #[cfg(target_os = "linux")]
        let handles = if reactors > 0 {
            let (handles, threads) =
                crate::reactor::start(&engine, &conns, reactors, token.clone());
            accept_threads.extend(threads);
            handles
        } else {
            Vec::new()
        };

        if let Some(addr) = &server_cfg.tcp_addr {
            let listener = TcpListener::bind(addr)?;
            listener.set_nonblocking(true)?;
            tcp_addr = Some(listener.local_addr()?);
            let (e, c) = (engine.clone(), conns.clone());
            if reactors > 0 {
                #[cfg(target_os = "linux")]
                {
                    let handles = handles.clone();
                    let needs_auth = token.is_some();
                    accept_threads.push(std::thread::spawn(move || {
                        let mut next = 0usize;
                        while !e.is_shutting_down() {
                            match listener.accept() {
                                Ok((s, _)) => {
                                    if c.fetch_add(1, Ordering::SeqCst)
                                        >= e.config().limits.max_connections
                                    {
                                        c.fetch_sub(1, Ordering::SeqCst);
                                        continue;
                                    }
                                    if s.set_nonblocking(true).is_err()
                                        || s.set_nodelay(true).is_err()
                                    {
                                        c.fetch_sub(1, Ordering::SeqCst);
                                        continue;
                                    }
                                    if !crate::reactor::place(&handles, &mut next, s, needs_auth) {
                                        // Aucun réacteur vivant : flux fermé, capacité restituée une fois (R-P3-6).
                                        c.fetch_sub(1, Ordering::SeqCst);
                                    }
                                }
                                Err(e) => pause_after_accept_error(&e, listener.as_raw_fd()),
                            }
                        }
                    }));
                }
            } else {
                let auth = token.clone();
                accept_threads.push(std::thread::spawn(move || {
                    accept_loop(&e, &c, auth, || {
                        let (s, _) = listener.accept().inspect_err(|err| {
                            pause_after_accept_error(err, listener.as_raw_fd())
                        })?;
                        s.set_nonblocking(false)?;
                        s.set_nodelay(true)?;
                        let w = s.try_clone()?;
                        let timeout = idle_timeout(&e);
                        let fd = s.as_raw_fd();
                        s.set_read_timeout(timeout)?;
                        Ok((s, w, Some(fd)))
                    })
                }));
            }
        }
        if let Some(path) = &server_cfg.unix_socket {
            let _ = std::fs::remove_file(path);
            let listener = UnixListener::bind(path)?;
            if let Some(mode) = server_cfg.unix_socket_mode {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
            }
            listener.set_nonblocking(true)?;
            unix_path = Some(PathBuf::from(path));
            let (e, c) = (engine.clone(), conns.clone());
            #[cfg(target_os = "linux")]
            if reactors > 0 {
                let handles = handles.clone();
                accept_threads.push(std::thread::spawn(move || {
                    let mut next = 0usize;
                    while !e.is_shutting_down() {
                        match listener.accept() {
                            Ok((s, _)) => {
                                if c.fetch_add(1, Ordering::SeqCst)
                                    >= e.config().limits.max_connections
                                {
                                    c.fetch_sub(1, Ordering::SeqCst);
                                    continue;
                                }
                                if s.set_nonblocking(true).is_err() {
                                    c.fetch_sub(1, Ordering::SeqCst);
                                    continue;
                                }
                                if !crate::reactor::place(&handles, &mut next, s, false) {
                                    c.fetch_sub(1, Ordering::SeqCst);
                                }
                            }
                            Err(e) => pause_after_accept_error(&e, listener.as_raw_fd()),
                        }
                    }
                }));
                return Ok(Self {
                    engine,
                    tcp_addr,
                    unix_path,
                    accept_threads,
                });
            }
            accept_threads.push(std::thread::spawn(move || {
                accept_loop(&e, &c, None, || {
                    let (s, _) = listener
                        .accept()
                        .inspect_err(|err| pause_after_accept_error(err, listener.as_raw_fd()))?;
                    s.set_nonblocking(false)?;
                    let w = s.try_clone()?;
                    let fd = s.as_raw_fd();
                    s.set_read_timeout(idle_timeout(&e))?;
                    Ok((s, w, Some(fd)))
                })
            }));
        }
        Ok(Self {
            engine,
            tcp_addr,
            unix_path,
            accept_threads,
        })
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    pub fn tcp_addr(&self) -> Option<SocketAddr> {
        self.tcp_addr
    }

    pub fn shutdown(mut self) {
        self.engine.shutdown();
        for t in self.accept_threads.drain(..) {
            let _ = t.join();
        }
        if let Some(p) = &self.unix_path {
            let _ = std::fs::remove_file(p);
        }
    }
}

fn reactor_count() -> usize {
    #[cfg(target_os = "linux")]
    return crate::reactor::reactor_count();
    #[cfg(not(target_os = "linux"))]
    0
}

fn idle_timeout(e: &Engine) -> Option<Duration> {
    match e.config().limits.idle_timeout_ms {
        0 => None,
        ms => Some(Duration::from_millis(ms)),
    }
}

fn accept_loop<R, W>(
    engine: &Arc<Engine>,
    conns: &Arc<AtomicUsize>,
    auth: Option<Arc<Vec<u8>>>,
    mut accept: impl FnMut() -> std::io::Result<(R, W, Option<i32>)>,
) where
    R: Read + Send + 'static,
    W: Write + Send + 'static,
{
    while !engine.is_shutting_down() {
        match accept() {
            Ok((r, w, fd)) => {
                if conns.fetch_add(1, Ordering::SeqCst) >= engine.config().limits.max_connections {
                    conns.fetch_sub(1, Ordering::SeqCst);
                    continue; // fermeture immédiate : limite de connexions atteinte
                }
                let (e, c, a) = (engine.clone(), conns.clone(), auth.clone());
                let _ = std::thread::Builder::new()
                    .name("se-reader".into())
                    .spawn(move || {
                        serve_connection(e, r, w, a, fd);
                        c.fetch_sub(1, Ordering::SeqCst);
                    });
            }
            Err(_) => {} // la pause est faite par la fermeture `accept`
        }
    }
}

/// Requêtes asynchrones simultanément en vol par connexion (backpressure de la lecture).
const MAX_IN_FLIGHT: usize = 256;

/// Réponse en file pour le writer : encodée par le thread writer (défaut), ce qui décharge les shards, ou, avec
/// `SOLID_ENGINE_WRITER_ENCODE=0`, par le callback qui la libère (ancien comportement).
/// Dispositions terminales d'une responsabilité de sortie qui n'a pas été close par une écriture complète (C4). Le porteur
/// (`OutCarrier`, non clonable) n'ajoute ni allocation ni atomique sur le chemin nominal : seules les sorties anormales comptent.
/// Un abandon ne dit rien de l'exécution métier de l'opération, et une écriture complète côté serveur n'est pas un ACK applicatif.
pub static OUT_ABANDONED_QUEUED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Écriture tentée, échec sans aucun octet accepté (lot entier non écrit).
pub static OUT_ABANDONED_ZERO: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Écriture tentée, échec après acceptation d'au moins un octet du lot (borne supérieure : des trames du lot ont pu partir en entier).
pub static OUT_ABANDONED_PARTIAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn out_abandon(counter: &std::sync::atomic::AtomicU64, n: u64) {
    if n > 0 {
        counter.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Porteur exclusif d'une réponse en file. Sa clôture est `take` (le writer en devient responsable) ; détruit sans `take` (canal
/// détruit avec des messages, writer terminé), il enregistre l'abandon : jamais de disparition silencieuse.
/// P4-c : la charge d'octets du porteur (`OutMsg::cost`, déterministe) est imputée à `push` et restituée une seule fois par le writer.
struct OutCarrier(Option<OutMsg>);

impl OutCarrier {
    fn into_parts(mut self) -> (Frame, usize) {
        let m = self.0.take().expect("porteur déjà clos");
        let cost = m.cost();
        (m.into_frame(), cost)
    }
}

impl Drop for OutCarrier {
    fn drop(&mut self) {
        if self.0.is_some() {
            out_abandon(&OUT_ABANDONED_QUEUED, 1);
        }
    }
}

/// Trame retirée du canal mais non écrite (tampon plein) : abandonnée si le writer se termine avant de l'écrire.
struct Carry(Option<(Frame, usize)>);

impl Drop for Carry {
    fn drop(&mut self) {
        if self.0.is_some() {
            out_abandon(&OUT_ABANDONED_QUEUED, 1);
        }
    }
}

enum OutMsg {
    Frame(Frame),
    Resp(Response, u8, u64),
}

impl OutMsg {
    fn cost(&self) -> usize {
        match self {
            Self::Frame(f) => frame_cost(f),
            Self::Resp(r, _, _) => resp_cost(r),
        }
    }

    fn into_frame(self) -> Frame {
        match self {
            Self::Frame(f) => f,
            Self::Resp(r, ty, id) => r.to_frame(ty, id),
        }
    }
}

/// Réponses en file pour le writer d'une connexion. Le lecteur cesse de lire de nouvelles commandes quand
/// la file atteint `limit` : un client qui n'écrit sans jamais lire ne fait plus grossir la mémoire, et les
/// shards ne bloquent jamais (seul le thread lecteur de cette connexion attend).
struct OutQueue {
    depth: std::sync::atomic::AtomicUsize,
    /// Octets estimés des réponses en file ou engagées (réservations comprises) ; borne `byte_limit` (P4-c).
    bytes: std::sync::atomic::AtomicUsize,
    byte_limit: usize,
    closed: std::sync::atomic::AtomicBool,
    limit: usize,
    mu: Mutex<()>,
    cv: Condvar,
    /// Octets attendus par l'unique demandeur bloqué dans `wait_reserve` (0 si aucun). Écrit sous `mu` avant le dernier test du
    /// prédicat ; lu par les restitutions pour ne notifier que lorsque ce demandeur peut être admis.
    need: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "p4c-wait-stats"))]
    stats: WaitStats,
}

/// Compteurs locaux (par connexion, bornés, sans allocation) du diagnostic de l'attente de capacité ; absents des builds ordinaires.
#[cfg(any(test, feature = "p4c-wait-stats"))]
#[derive(Default)]
pub(crate) struct WaitStats {
    enter: std::sync::atomic::AtomicU64,
    blocked: std::sync::atomic::AtomicU64,
    timeouts: std::sync::atomic::AtomicU64,
    notified: std::sync::atomic::AtomicU64,
    wait_ns: std::sync::atomic::AtomicU64,
    need_max: std::sync::atomic::AtomicU64,
    free_at_block_sum: std::sync::atomic::AtomicU64,
    /// Restitutions après lesquelles le prédicat du demandeur bloqué est vrai.
    rel_true: std::sync::atomic::AtomicU64,
    /// Parmi elles, celles que l'ancienne condition (`OUT_SLACK`) ne notifiait pas.
    rel_true_below_old: std::sync::atomic::AtomicU64,
    notif_sent: std::sync::atomic::AtomicU64,
}

#[cfg(any(test, feature = "p4c-wait-stats"))]
macro_rules! ws {
    ($q:expr, $f:ident, $n:expr) => {
        $q.stats.$f.fetch_add($n as u64, std::sync::atomic::Ordering::Relaxed)
    };
}
#[cfg(not(any(test, feature = "p4c-wait-stats")))]
macro_rules! ws {
    ($q:expr, $f:ident, $n:expr) => {};
}

#[cfg(feature = "p4c-wait-stats")]
impl Drop for OutQueue {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering::Relaxed;
        let s = &self.stats;
        if s.enter.load(Relaxed) == 0 {
            return;
        }
        if let Ok(path) = std::env::var("SOLID_ENGINE_P4C_STATS_FILE") {
            use std::io::Write;
            if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
                let line = format!(
                    "P4C_WAIT limit={} enter={} blocked={} timeouts={} notified={} wait_ms={} need_max={} free_at_block_avg={} rel_true={} rel_true_below_old={} notif_sent={}\n",
                    self.byte_limit,
                    s.enter.load(Relaxed),
                    s.blocked.load(Relaxed),
                    s.timeouts.load(Relaxed),
                    s.notified.load(Relaxed),
                    s.wait_ns.load(Relaxed) / 1_000_000,
                    s.need_max.load(Relaxed),
                    s.free_at_block_sum.load(Relaxed) / s.blocked.load(Relaxed).max(1),
                    s.rel_true.load(Relaxed),
                    s.rel_true_below_old.load(Relaxed),
                    s.notif_sent.load(Relaxed)
                );
                let _ = f.write_all(line.as_bytes());
            }
        }
    }
}

/// P4-c2 / D904 (témoins uniquement) : capacité de sortie effectivement détenue par la connexion AU MOMENT où une requête à
/// grosse réponse est admise, juste avant toute mutation métier. Observe l'état de la file (octets détenus), pas la formule.
#[cfg(feature = "snapshot-fault-injection")]
pub mod wd6_probe {
    use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering::SeqCst};
    static MIN_COVER: AtomicI64 = AtomicI64::new(i64::MAX);
    static COUNT: AtomicU64 = AtomicU64::new(0);
    static MIN_HELD: AtomicUsize = AtomicUsize::new(usize::MAX);
    static MIN_TOTAL: AtomicUsize = AtomicUsize::new(usize::MAX);
    pub fn reset() {
        COUNT.store(0, SeqCst);
        MIN_HELD.store(usize::MAX, SeqCst);
        MIN_TOTAL.store(usize::MAX, SeqCst);
        MIN_COVER.store(i64::MAX, SeqCst);
    }
    pub(crate) fn record(held: usize, total: usize) {
        COUNT.fetch_add(1, SeqCst);
        MIN_HELD.fetch_min(held, SeqCst);
        MIN_TOTAL.fetch_min(total, SeqCst);
    }
    /// Réacteur : `out_reserved - somme des réservations de requêtes en cours` (>= 0 : les engagements détenus couvrent chaque réservation).
    pub(crate) fn record_cover(c: i64) {
        MIN_COVER.fetch_min(c, SeqCst);
    }
    pub fn min_cover() -> i64 {
        MIN_COVER.load(SeqCst)
    }
    /// (admissions observées, plus petite capacité détenue pour une requête, plus petit total détenu par la connexion).
    pub fn snapshot() -> (u64, usize, usize) {
        (COUNT.load(SeqCst), MIN_HELD.load(SeqCst), MIN_TOTAL.load(SeqCst))
    }
}

static OUT_PEAK: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Plus grande profondeur de file writer observée dans ce processus (diagnostic et tests).
pub fn out_queue_peak() -> usize {
    OUT_PEAK.load(std::sync::atomic::Ordering::Relaxed)
}

fn out_limit() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("SOLID_ENGINE_OUT_LIMIT")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n| *n > 0)
            .unwrap_or(8192)
    })
}

/// Marge de la limite d'octets : en-têtes, trames de contrôle et réponses non réservées individuellement.
pub(crate) const OUT_SLACK: usize = 64 * 1024;
const OUT_BYTES_DEFAULT: usize = 32 * 1024 * 1024;

/// Budget d'octets de sortie par connexion (`SOLID_ENGINE_OUT_BYTES`, défaut 32 Mio).
pub(crate) fn out_bytes_limit() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("SOLID_ENGINE_OUT_BYTES").ok().and_then(|v| v.parse().ok()).filter(|n| *n > 0).unwrap_or(OUT_BYTES_DEFAULT)
    })
}

/// Refuse une configuration où une réponse maximale ne pourrait jamais être admise (progression impossible).
pub fn validate_out_budget(cfg: &solid_engine_core::config::Config) -> std::result::Result<(), String> {
    validate_out_budget_with(cfg, out_bytes_limit())
}

pub(crate) fn validate_out_budget_with(cfg: &solid_engine_core::config::Config, limit: usize) -> std::result::Result<(), String> {
    let need = cfg.limits.claim_response_max_bytes.saturating_add(OUT_SLACK);
    if limit < need {
        return Err(format!("SOLID_ENGINE_OUT_BYTES ({limit}) must be >= limits.claim_response_max_bytes + {OUT_SLACK} ({need})"));
    }
    Ok(())
}

/// Octets estimés d'une trame encodée.
pub(crate) fn frame_cost(f: &Frame) -> usize {
    solid_engine_protocol::HEADER_LEN + f.body.len() + 4
}

/// Octets estimés d'une réponse une fois encodée : exact pour les grandes réponses (claims), majorant constant ailleurs.
pub(crate) fn resp_cost(r: &Response) -> usize {
    use solid_engine_core::claimed_job_cost;
    let jobs = |v: &[ClaimedJob]| solid_engine_core::CLAIM_BODY_HEADER_BYTES + v.iter().map(|j| claimed_job_cost(j.payload.len()).unwrap_or(0)).sum::<usize>();
    solid_engine_protocol::HEADER_LEN
        + 4
        + match r {
            Response::Claim(Some(j)) => claimed_job_cost(j.payload.len()).unwrap_or(0) + 1,
            Response::ClaimBatch(v) | Response::Dispatch(v) => jobs(v),
            Response::PushBatch(v) => 32 * v.len(),
            Response::AckBatch(v) => 16 * v.len(),
            Response::Error(e) => 64 + e.message.len(),
            _ => 128,
        }
}

/// Octets à réserver avant d'exécuter `req` ; 0 si la réponse est petite (bornée par `MAX_IN_FLIGHT`).
pub(crate) fn claim_reserve(cfg: &solid_engine_core::config::Config, req: &Request) -> usize {
    use solid_engine_core::claimed_job_cost;
    let frame = solid_engine_protocol::HEADER_LEN + 4;
    let one = claimed_job_cost(cfg.limits.max_payload_bytes).unwrap_or(usize::MAX);
    let cap = cfg.limits.claim_response_max_bytes;
    match req {
        Request::ClaimNextJob { .. } | Request::ClaimNextJobExact { .. } => one.min(cap).saturating_add(frame + 1),
        Request::ClaimBatch { max, .. } | Request::ClaimBatchExact { max, .. } => {
            let n = (*max).min(MAX_BATCH) as usize;
            if n == 0 {
                0
            } else {
                one.saturating_mul(n).saturating_add(solid_engine_core::CLAIM_BODY_HEADER_BYTES).min(cap).saturating_add(frame)
            }
        }
        _ => 0,
    }
}

/// Capacité d'octets réservée avant une opération qui la consommera. Un seul propriétaire (non clonable) : consommée par
/// `Out::send_reserved`, sinon restituée à la destruction (annulation, panique, callback perdu).
struct Resv {
    q: Arc<OutQueue>,
    n: usize,
}

impl Drop for Resv {
    fn drop(&mut self) {
        self.q.release(self.n);
    }
}

impl OutQueue {
    /// Restitue `n` octets ; réveille les attentes de capacité si la limite était atteinte.
    fn release(&self, n: usize) {
        use std::sync::atomic::Ordering::SeqCst;
        if n == 0 {
            return;
        }
        let before = self.bytes.fetch_sub(n, SeqCst);
        self.wake_after_decrease(before, n, false);
    }

    /// Notifie après une décrémentation de `bytes` de `before` à `before - n` : (1) ancienne condition (budget quasi plein
    /// avant la restitution : réveille `wait_room`) ; (2) le demandeur bloqué dans `wait_reserve`, si la capacité libérée
    /// suffit à son besoin. Le besoin est publié sous `mu` avant le dernier test du prédicat et lu ici après la décrémentation
    /// (SeqCst des deux côtés) : soit ce côté voit le besoin et prend `mu` (le demandeur est alors endormi ou a déjà
    /// réussi), soit le demandeur voit la capacité libérée et ne s'endort pas.
    fn wake_after_decrease(&self, before: usize, n: usize, force: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        let near_full = before.saturating_add(OUT_SLACK) >= self.byte_limit;
        let need = self.need.load(SeqCst);
        let admits = need != 0 && before.saturating_sub(n).saturating_add(need) <= self.byte_limit;
        if admits {
            ws!(self, rel_true, 1);
            if !near_full {
                ws!(self, rel_true_below_old, 1);
            }
        }
        #[cfg(feature = "mut_p4c_old_notify")]
        let admits = false;
        if force || near_full || admits {
            ws!(self, notif_sent, 1);
            let _g = self.mu.lock().unwrap();
            self.cv.notify_all();
        }
    }

    /// Réserve `n` octets si la place existe (sans attente).
    fn try_reserve(&self, n: usize) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        let mut cur = self.bytes.load(SeqCst);
        loop {
            if cur.saturating_add(n) > self.byte_limit {
                return false;
            }
            match self.bytes.compare_exchange_weak(cur, cur + n, SeqCst, SeqCst) {
                Ok(_) => return true,
                Err(c) => cur = c,
            }
        }
    }

    fn done(&self, n: usize, bytes: usize) {
        use std::sync::atomic::Ordering::SeqCst;
        let before = self.depth.fetch_sub(n, SeqCst);
        let before_bytes = if bytes > 0 { self.bytes.fetch_sub(bytes, SeqCst) } else { self.bytes.load(SeqCst) };
        if bytes > 0 {
            self.wake_after_decrease(before_bytes, bytes, before >= self.limit);
        } else if before >= self.limit || before_bytes.saturating_add(OUT_SLACK) >= self.byte_limit {
            let _g = self.mu.lock().unwrap();
            self.cv.notify_all();
        }
    }

    fn close(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        let _g = self.mu.lock().unwrap();
        self.cv.notify_all();
    }
}

struct CloseOnDrop(Arc<OutQueue>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

#[derive(Clone)]
struct Out(std::sync::mpsc::Sender<OutCarrier>, Arc<OutQueue>);

impl Out {
    /// `charge` : octets déjà imputés (réservation transférée) ; sinon l'estimation de `msg` est imputée ici.
    fn push_charged(&self, msg: OutMsg, charge: Option<usize>) -> std::result::Result<(), ()> {
        use std::sync::atomic::Ordering::{Relaxed, SeqCst};
        let cost = msg.cost();
        let charged = match charge {
            None => {
                self.1.bytes.fetch_add(cost, SeqCst);
                cost
            }
            Some(have) if have >= cost => {
                self.1.release(have - cost);
                cost
            }
            Some(have) => {
                self.1.bytes.fetch_add(cost - have, SeqCst);
                cost
            }
        };
        let depth = self.1.depth.fetch_add(1, SeqCst) + 1;
        OUT_PEAK.fetch_max(depth, Relaxed);
        self.0.send(OutCarrier(Some(msg))).map_err(|_| {
            self.1.depth.fetch_sub(1, SeqCst);
            self.1.bytes.fetch_sub(charged, SeqCst);
        })
    }

    fn push(&self, msg: OutMsg) -> std::result::Result<(), ()> {
        self.push_charged(msg, None)
    }

    fn send(&self, f: Frame) -> std::result::Result<(), ()> {
        self.push(OutMsg::Frame(f))
    }

    /// Réserve entre `lo` et `hi` octets selon la place disponible ; `None` si moins de `lo` est libre.
    fn try_reserve_up_to(&self, lo: usize, hi: usize) -> Option<Resv> {
        use std::sync::atomic::Ordering::SeqCst;
        let q = &self.1;
        let mut cur = q.bytes.load(SeqCst);
        loop {
            let free = q.byte_limit.saturating_sub(cur);
            let n = free.min(hi);
            if n < lo {
                return None;
            }
            match q.bytes.compare_exchange_weak(cur, cur + n, SeqCst, SeqCst) {
                Ok(_) => return Some(Resv { q: q.clone(), n }),
                Err(c) => cur = c,
            }
        }
    }

    /// Attente de capacité sans activité (tranche bornée à 50 ms, pour observer l'arrêt de l'appelant).
    fn nap(&self) {
        let q = &self.1;
        let g = q.mu.lock().unwrap();
        if !q.closed.load(std::sync::atomic::Ordering::SeqCst) {
            let _ = q.cv.wait_timeout(g, std::time::Duration::from_millis(50)).unwrap();
        }
    }

    fn is_closed(&self) -> bool {
        self.1.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Réserve `n` octets ; attend la place (tranches de 50 ms, filet d'arrêt). Réveillé dès qu'une restitution libère assez
    /// pour `n` (voir `wake_after_decrease`). Un seul demandeur par connexion (thread lecteur) ; `need` est remis à 0 sur tout chemin de sortie.
    fn wait_reserve(&self, n: usize) -> Option<Resv> {
        use std::sync::atomic::Ordering::SeqCst;
        struct NeedClear<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for NeedClear<'_> {
            fn drop(&mut self) {
                self.0.store(0, SeqCst);
            }
        }
        debug_assert!(n > 0);
        let q = &self.1;
        let _clear = NeedClear(&q.need);
        ws!(q, enter, 1);
        loop {
            if q.closed.load(SeqCst) {
                return None;
            }
            if q.try_reserve(n) {
                return Some(Resv { q: q.clone(), n });
            }
            let g = q.mu.lock().unwrap();
            q.need.store(n, SeqCst);
            let used = q.bytes.load(SeqCst);
            if used.saturating_add(n) > q.byte_limit && !q.closed.load(SeqCst) {
                #[cfg(any(test, feature = "p4c-wait-stats"))]
                let t0 = std::time::Instant::now();
                ws!(q, blocked, 1);
                ws!(q, free_at_block_sum, q.byte_limit.saturating_sub(used));
                #[cfg(any(test, feature = "p4c-wait-stats"))]
                q.stats.need_max.fetch_max(n as u64, std::sync::atomic::Ordering::Relaxed);
                let (g, to) = q.cv.wait_timeout(g, std::time::Duration::from_millis(50)).unwrap();
                #[cfg(any(test, feature = "p4c-wait-stats"))]
                {
                    ws!(q, wait_ns, t0.elapsed().as_nanos());
                    if to.timed_out() {
                        ws!(q, timeouts, 1);
                    } else {
                        ws!(q, notified, 1);
                    }
                }
                #[cfg(not(any(test, feature = "p4c-wait-stats")))]
                let _ = to;
                q.need.store(0, SeqCst);
                drop(g);
            } else {
                q.need.store(0, SeqCst);
            }
        }
    }

    fn send_resp(&self, r: Response, ty: u8, id: u64) {
        static WRITER_ENCODE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        let msg = if *WRITER_ENCODE
            .get_or_init(|| std::env::var("SOLID_ENGINE_WRITER_ENCODE").map_or(true, |v| v != "0"))
        {
            OutMsg::Resp(r, ty, id)
        } else {
            OutMsg::Frame(r.to_frame(ty, id))
        };
        let _ = self.push(msg);
    }

    /// Attend que la file writer redescende sous la limite ; `false` si le writer s'est arrêté.
    fn wait_room(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        let q = &self.1;
        let full = || q.depth.load(SeqCst) >= q.limit || q.bytes.load(SeqCst) >= q.byte_limit;
        if !full() {
            return !q.closed.load(SeqCst);
        }
        let mut g = q.mu.lock().unwrap();
        while full() && !q.closed.load(SeqCst) {
            g = q.cv.wait_timeout(g, std::time::Duration::from_millis(50)).unwrap().0;
        }
        !q.closed.load(SeqCst)
    }
}

struct InFlight {
    count: Mutex<usize>,
    cv: Condvar,
    /// Descripteur de la socket du pair (sonde de fermeture) et porte d'annulation de la connexion (R-P3-4).
    peer_fd: Option<i32>,
    gate: Arc<crate::engine::CancelGate>,
}

#[cfg(target_os = "linux")]
fn peer_gone(fd: i32) -> bool {
    #[repr(C)]
    struct PollFd {
        fd: i32,
        events: i16,
        revents: i16,
    }
    extern "C" {
        fn poll(fds: *mut PollFd, n: std::ffi::c_ulong, timeout: i32) -> i32;
    }
    const POLLRDHUP: i16 = 0x2000;
    const POLLERR_HUP: i16 = 0x8 | 0x10;
    let mut p = PollFd { fd, events: POLLRDHUP, revents: 0 };
    // Délai nul : sonde non bloquante ; `POLLRDHUP` est signalé même si des octets non lus précèdent la fin du flux.
    unsafe { poll(&mut p, 1, 0) > 0 && p.revents & (POLLRDHUP | POLLERR_HUP) != 0 }
}

#[cfg(target_os = "macos")]
fn peer_gone(fd: i32) -> bool {
    // Pas de POLLRDHUP sous macOS (`POLLHUP` n'apparaît qu'à la fermeture dans les deux sens) : `EVFILT_READ` signale `EV_EOF`
    // dès que le pair a fermé son émission, même quand des octets non lus le précèdent. Aucune donnée n'est lue ; kqueue
    // éphémère, uniquement sur le chemin « fenêtre pleine » (une fois par tranche de 50 ms).
    #[repr(C)]
    struct KEvent {
        ident: usize,
        filter: i16,
        flags: u16,
        fflags: u32,
        data: isize,
        udata: *mut std::ffi::c_void,
    }
    #[repr(C)]
    struct TimeSpec {
        sec: i64,
        nsec: i64,
    }
    extern "C" {
        fn kqueue() -> i32;
        fn kevent(kq: i32, ch: *const KEvent, nch: i32, out: *mut KEvent, nout: i32, to: *const TimeSpec) -> i32;
        fn close(fd: i32) -> i32;
    }
    const EVFILT_READ: i16 = -1;
    const EV_ADD: u16 = 0x1;
    const EV_ONESHOT: u16 = 0x10;
    const EV_ERROR: u16 = 0x4000;
    const EV_EOF: u16 = 0x8000;
    unsafe {
        let kq = kqueue();
        if kq < 0 {
            return false;
        }
        let ch = KEvent { ident: fd as usize, filter: EVFILT_READ, flags: EV_ADD | EV_ONESHOT, fflags: 0, data: 0, udata: std::ptr::null_mut() };
        let mut out = KEvent { ident: 0, filter: 0, flags: 0, fflags: 0, data: 0, udata: std::ptr::null_mut() };
        let to = TimeSpec { sec: 0, nsec: 0 };
        let n = kevent(kq, &ch, 1, &mut out, 1, &to);
        close(kq);
        n > 0 && out.flags & EV_ERROR == 0 && out.flags & EV_EOF != 0
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn peer_gone(_fd: i32) -> bool {
    false
}

impl InFlight {
    /// Quand la fenêtre est pleine, le lecteur ne peut pas lire (donc ne voit pas l'EOF derrière les octets non lus) :
    /// il sonde périodiquement la fermeture du pair et annule alors les attentes de la connexion, sans relâcher de slot lui-même.
    fn acquire(&self) {
        let mut n = self.count.lock().unwrap();
        while *n >= MAX_IN_FLIGHT {
            n = match self.peer_fd {
                Some(fd) if !self.gate.is_cancelled() => {
                    let (g, _) = self.cv.wait_timeout(n, Duration::from_millis(50)).unwrap();
                    if peer_gone(fd) {
                        self.gate.cancel();
                    }
                    g
                }
                _ => self.cv.wait(n).unwrap(),
            };
        }
        *n += 1;
    }

    fn release(&self) {
        *self.count.lock().unwrap() -= 1;
        self.cv.notify_one();
    }
}

/// Accès aux tests d'intégration (processus dédié, compteurs d'abandon exacts) : même fonction, sans authentification.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn serve_connection_for_witness<R: Read, W: Write + Send + 'static>(engine: Arc<Engine>, reader: R, writer: W) {
    serve_connection(engine, reader, writer, None, None)
}

/// `write_all` qui rapporte les octets effectivement acceptés par le système (offset d'écriture), y compris en cas d'échec.
fn write_all_counted<W: Write>(w: &mut W, buf: &[u8]) -> (bool, usize) {
    let mut off = 0;
    while off < buf.len() {
        match w.write(&buf[off..]) {
            Ok(0) => return (true, off),
            Ok(n) => off += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return (true, off),
        }
    }
    (false, off)
}

/// Les réponses passent par un canal et un thread d'écriture dédié par connexion : les threads
/// du moteur (shards, writer WAL) ne touchent jamais la socket, et les réponses d'une même
/// connexion peuvent sortir dans le désordre (corrélées par `request_id`).
fn serve_connection<R: Read, W: Write + Send + 'static>(
    engine: Arc<Engine>,
    reader: R,
    mut writer: W,
    auth: Option<Arc<Vec<u8>>>,
    peer_fd: Option<i32>,
) {
    let (tx, out_rx) = std::sync::mpsc::channel::<OutCarrier>();
    let queue = Arc::new(OutQueue {
        depth: std::sync::atomic::AtomicUsize::new(0),
        bytes: std::sync::atomic::AtomicUsize::new(0),
        byte_limit: out_bytes_limit(),
        closed: std::sync::atomic::AtomicBool::new(false),
        limit: out_limit(),
        mu: Mutex::new(()),
        cv: Condvar::new(),
        need: std::sync::atomic::AtomicUsize::new(0),
        #[cfg(any(test, feature = "p4c-wait-stats"))]
        stats: WaitStats::default(),
    });
    #[cfg(test)]
    p4c2_observe::record(&queue);
    let out = Out(tx, queue.clone());
    let _ = std::thread::Builder::new()
        .name("se-writer".into())
        .spawn(move || {
            let _close = CloseOnDrop(queue.clone());
            let mut buf = Vec::with_capacity(16 * 1024);
            // Toutes les réponses déjà prêtes partent dans un seul write.
            let mut gate = crate::engine::SpinGate::default();
            let mut tally =
                crate::stats::Tally::default().with_cpu_role(crate::stats::C::CpuWriterNs);
            let yield_once = std::env::var("SOLID_ENGINE_WRITER_YIELD").map_or(true, |v| v != "0");
            let linger_us = crate::engine::writer_linger_us();
            let mut linger_gate = crate::engine::SpinGate::default();
            // Trame déjà retirée du canal mais non écrite parce que le tampon était plein.
            let mut carry = Carry(None);
            loop {
                // Courte attente active avant de dormir : évite un réveil (appel système) par réponse.
                let budget = gate.budget(crate::engine::writer_spin_us());
                let spin_until =
                    std::time::Instant::now() + std::time::Duration::from_micros(budget);
                let spinning = budget > 0;
                let first = if let Some(f) = carry.0.take() {
                    f
                } else {
                    loop {
                        match out_rx.try_recv().map(OutCarrier::into_parts) {
                            Ok(f) => {
                                if spinning {
                                    gate.record(true);
                                }
                                break f;
                            }
                            Err(std::sync::mpsc::TryRecvError::Disconnected) => return,
                            Err(_) if std::time::Instant::now() < spin_until => {
                                std::hint::spin_loop()
                            }
                            Err(_) => match {
                                tally.add(crate::stats::C::NetWriterBlockWaits, 1);
                                tally.flush();
                                out_rx.recv().map(OutCarrier::into_parts)
                            } {
                                Ok(f) => {
                                    tally.add(crate::stats::C::NetWriterWakeups, 1);
                                    if spinning {
                                        gate.record(false);
                                    }
                                    break f;
                                }
                                Err(_) => return,
                            },
                        }
                    }
                };
                buf.clear();
                let mut written = 0usize;
                let mut charged = 0usize;
                let mut yielded = false;
                let (mut frame, mut charge) = first;
                // Grosse trame : écrite avec `buf` en un `writev`, sans recopier son corps.
                let mut big: Option<Frame> = None;
                loop {
                    written += 1;
                    charged += charge;
                    if frame.body.len() >= BIG_FRAME_BYTES {
                        tally.add(crate::stats::C::NetWriterFrames, 1);
                        big = Some(frame);
                        break;
                    }
                    solid_engine_protocol::append_frame(&mut buf, &frame);
                    tally.add(crate::stats::C::NetWriterFrames, 1);
                    let mut r = out_rx.try_recv().map(OutCarrier::into_parts);
                    if r.is_err() && !yielded && (yield_once || linger_us > 0) {
                        yielded = true;
                        if yield_once {
                            std::thread::yield_now();
                            r = out_rx.try_recv().map(OutCarrier::into_parts);
                        } else {
                            // Attente bornée d'une trame de plus, seulement si la porte adaptative l'autorise.
                            let budget = linger_gate.budget(linger_us);
                            if budget > 0 {
                                let until = std::time::Instant::now()
                                    + std::time::Duration::from_micros(budget);
                                while r.is_err() && std::time::Instant::now() < until {
                                    std::hint::spin_loop();
                                    r = out_rx.try_recv().map(OutCarrier::into_parts);
                                }
                                linger_gate.record(r.is_ok());
                            }
                        }
                    }
                    match r {
                        Ok(next) if buf.len() < 64 * 1024 => (frame, charge) = next,
                        Ok(next) => {
                            carry.0 = Some(next);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                tally.add(crate::stats::C::NetWriteCalls, 1);
                tally.add(crate::stats::C::NetWriteBytes, buf.len() as u64);
                tally.tick();
                let t0 = if tally.is_on() {
                    crate::stats::thread_cpu_ns()
                } else {
                    0
                };
                let (failed, accepted) = match &big {
                    Some(f) => (solid_engine_protocol::write_pending_and_frame(&mut writer, &buf, f).is_err(), usize::MAX),
                    None => write_all_counted(&mut writer, &buf),
                };
                if failed {
                    // `accepted == 0` : rien de parti ; sinon (y compris grande trame, inobservable) départ possible d'une partie du lot.
                    out_abandon(if accepted == 0 { &OUT_ABANDONED_ZERO } else { &OUT_ABANDONED_PARTIAL }, written as u64);
                }
                if tally.is_on() {
                    tally.add(
                        crate::stats::C::CpuWriteSysNs,
                        crate::stats::thread_cpu_ns().saturating_sub(t0),
                    );
                }
                queue.done(written, charged);
                if failed {
                    break;
                }
            }
        });
    let mut reader =
        std::io::BufReader::with_capacity(64 * 1024, crate::stats::CountingReader::new(reader));
    // Annule les attentes de réservation de cette connexion à sa disparition (arbitrage par le shard, C3).
    let gate = crate::engine::CancelGate::new();
    let in_flight = Arc::new(InFlight {
        count: Mutex::new(0),
        cv: Condvar::new(),
        peer_fd,
        gate: gate.clone(),
    });
    let max_body = conn_max_body(engine.config());
    let affinity = crate::engine::claim_affinity();
    let (mut last_push_shard, mut claims) = (None::<usize>, 0u32);
    let mut authed = auth.is_none();
    let mut sub: Option<Arc<Subscription>> = None;
    let mut bound = false;
    let _cancel_waits = crate::engine::CancelOnDrop(gate.clone());
    let _stop_sub = StopOnDrop(&mut sub as *mut _);
    loop {
        if !out.wait_room() {
            return;
        }
        let frame = match read_frame(&mut reader, max_body) {
            Ok(f) => f,
            Err(ProtocolError::Eof) | Err(ProtocolError::Io(_)) => return,
            Err(e) => {
                // Flux désynchronisé ou invalide : on répond puis on ferme.
                let resp = Response::Error(EngineError::new(ErrorCode::BadRequest, e.to_string()));
                let _ = out.send(resp.to_frame(0, 0));
                return;
            }
        };
        let (ty, id) = (frame.msg_type, frame.request_id);
        // Soumet sans attendre : la réponse est mise en file par le callback.
        macro_rules! submit {
            ($call:expr, $map:expr) => {{
                in_flight.acquire();
                let (out, in_flight) = (out.clone(), in_flight.clone());
                $call(move |result: Result<_>| {
                    let resp = to_response(result.map($map));
                    out.send_resp(resp, ty, id);
                    in_flight.release();
                })
            }};
        }
        let decoded = Request::decode(ty, &frame.body);
        if let (false, Some(expected), Ok(req)) = (authed, &auth, &decoded) {
            let (resp, close) = auth_step(expected, &mut authed, req);
            let _ = out.send(resp.to_frame(ty, id));
            if close {
                return;
            }
            continue;
        }
        // P4-c : la capacité de la réponse est réservée avant d'engager toute réservation métier (D789) ; la réservation
        // est libérée après l'envoi (le cadre est alors chargé séparément : surcomptage transitoire, jamais de sous-comptage).
        let mut resv = match &decoded {
            Ok(r) if bound || !requires_binding(r) => match claim_reserve(engine.config(), r) {
                0 => None,
                n => match out.wait_reserve(n) {
                    Some(r) => Some(r),
                    None => return,
                },
            },
            _ => None,
        };
        #[cfg(feature = "snapshot-fault-injection")]
        if let Ok(r) = &decoded {
            if (bound || !requires_binding(r))
                && matches!(r, Request::ClaimNextJob { .. } | Request::ClaimNextJobExact { .. } | Request::ClaimBatch { .. } | Request::ClaimBatchExact { .. })
            {
                wd6_probe::record(resv.as_ref().map_or(0, |x| x.n), out.1.bytes.load(std::sync::atomic::Ordering::SeqCst));
            }
        }
        match decoded {
            Err(e) => {
                let resp = Response::Error(EngineError::new(ErrorCode::BadRequest, e.to_string()));
                let _ = out.send(resp.to_frame(ty, id));
            }
            Ok(Request::BindExactInstance { instance }) => {
                let _ = out.send(bind_step(engine.instance(), instance, &mut bound).to_frame(ty, id));
            }
            Ok(ref r) if requires_binding(r) && !bound => {
                let _ = out.send(unbound_response().to_frame(ty, id));
            }
            Ok(Request::GetCapabilities) => {
                let resp = capabilities_response(engine.config(), max_body, true, engine.instance(), engine.channel_registry().is_some());
                let _ = out.send(resp.to_frame(ty, id));
            }
            Ok(Request::PushJob(p)) => {
                last_push_shard = Some(submit!(|d| engine.push_async(p, d), Response::Push))
            }
            Ok(Request::PushBatch(ps)) => match push_batch_too_large(ps.len()) {
                Some(e) => {
                    let _ = out.send(Response::Error(e).to_frame(ty, id));
                }
                None => {
                    in_flight.acquire();
                    let (out, in_flight) = (out.clone(), in_flight.clone());
                    engine.push_many_async(ps, move |results| {
                        out.send_resp(Response::PushBatch(results), ty, id);
                        in_flight.release();
                    });
                }
            },
            // Sans attente : le lecteur enchaîne sur la trame suivante (ex. `Credit`) pendant que les shards acquittent.
            Ok(Request::AckBatch(rs)) => match ack_batch_too_large(rs.len()) {
                Some(e) => {
                    let _ = out.send(Response::Error(e).to_frame(ty, id));
                }
                None => {
                    in_flight.acquire();
                    let (out, in_flight) = (out.clone(), in_flight.clone());
                    engine.ack_many_async(rs, move |results| {
                        out.send_resp(Response::AckBatch(results), ty, id);
                        in_flight.release();
                    });
                }
            },
            Ok(Request::AckJob(r)) => submit!(|d| engine.ack_async(r, d), |_| Response::Ack),
            Ok(Request::NackJob { reservation, kind }) => {
                submit!(|d| engine.nack_async(reservation, kind, d), |_| {
                    Response::Nack
                })
            }
            Ok(Request::ExtendLease {
                reservation,
                lease_ms,
            }) => submit!(
                |d| engine.extend_lease_async(reservation, lease_ms, d),
                |lease_deadline| Response::ExtendLease { lease_deadline }
            ),
            Ok(Request::ClaimNextJob {
                channel_id,
                lease_ms,
                wait_ms,
            }) => {
                in_flight.acquire();
                let (e, out, in_flight) = (engine.clone(), out.clone(), in_flight.clone());
                let gate = gate.clone();
                let engine = engine.clone();
                // Une claim sur huit repart du balayage tournant, pour ne pas affamer les autres shards.
                claims = claims.wrapping_add(1);
                let hint = last_push_shard.filter(|_| affinity && claims % 8 != 0);
                let resv = resv.take();
                let done = move |result: Result<Option<_>>| match result {
                    // Rien de disponible : l'attente se fait hors des threads du moteur.
                    Ok(None) if wait_ms > 0 => {
                        e.spawn_claim_wait(channel_id, lease_ms, wait_ms, gate, move |r| {
                            let resp = to_response(r.map(Response::Claim));
                            let _ = out.send(resp.to_frame(ty, id));
                            drop(resv);
                            in_flight.release();
                        });
                    }
                    other => {
                        let _ = out.send(to_response(other.map(Response::Claim)).to_frame(ty, id));
                        drop(resv);
                        in_flight.release();
                    }
                };
                match hint {
                    Some(start) => engine.try_claim_async_from(channel_id, lease_ms, start, done),
                    None => engine.try_claim_async(channel_id, lease_ms, done),
                }
            }
            Ok(Request::Subscribe {
                channel_id,
                lease_ms,
                credits,
            }) => start_subscription(&engine, &out, &mut sub, Target::Legacy(channel_id), lease_ms, credits, ty, id),
            // Référence publiée vérifiée avant toute souscription : un refus ne crée ni thread ni crédit.
            Ok(Request::SubscribeExact {
                channel,
                lease_ms,
                credits,
            }) => match engine.check_ref(channel) {
                Ok(()) => start_subscription(&engine, &out, &mut sub, Target::Exact(channel), lease_ms, credits, ty, id),
                Err(e) => {
                    let _ = out.send(Response::Error(e).to_frame(ty, id));
                }
            },
            Ok(Request::Credit { credits }) => match &sub {
                Some(s) => s.add(credits),
                None => {
                    let e = EngineError::new(ErrorCode::BadRequest, "not subscribed");
                    let _ = out.send(Response::Error(e).to_frame(ty, id));
                }
            },
            Ok(Request::WaitForJob {
                channel_id,
                timeout_ms,
            }) if timeout_ms > 0 => {
                // Thread temporaire sous le quota local et le plafond global, acquis avant le `spawn`.
                let (out, g) = (out.clone(), gate.clone());
                engine.spawn_wait(
                    &gate,
                    move |e| e.wait_for_job_gated(channel_id, timeout_ms, Some(g)).map(|a| Response::Wait { available: a }),
                    move |r| {
                        let _ = out.send(to_response(r).to_frame(ty, id));
                    },
                );
            }
            // D458 : attentes qui bloquaient le thread de lecture (EOF inobservable) ; désormais sous la porte d'annulation.
            Ok(Request::ClaimBatch { channel_id, lease_ms, max, wait_ms }) if wait_ms > 0 && max > 0 => {
                let max = max.min(MAX_BATCH) as usize;
                let g = gate.clone();
                spawn_gated_wait(&engine, &out, &in_flight, resv.take(), ty, id, move |e| e.claim_batch_wait_gated(channel_id, lease_ms, max, wait_ms, Some(g)).map(Response::ClaimBatch));
            }
            Ok(Request::ClaimBatchExact { channel, lease_ms, max, wait_ms }) if wait_ms > 0 && max > 0 => {
                let max = max.min(MAX_BATCH) as usize;
                let g = gate.clone();
                spawn_gated_wait(&engine, &out, &in_flight, resv.take(), ty, id, move |e| e.claim_batch_wait_ref_gated(channel, lease_ms, max, wait_ms, Some(g)).map(Response::ClaimBatch));
            }
            Ok(Request::ClaimNextJobExact { channel, lease_ms, wait_ms }) if wait_ms > 0 => {
                let g = gate.clone();
                spawn_gated_wait(&engine, &out, &in_flight, resv.take(), ty, id, move |e| e.claim_ref_gated(channel, lease_ms, wait_ms, Some(g)).map(Response::Claim));
            }
            Ok(req) => {
                let _ = out.send(to_response(handle(&engine, req)).to_frame(ty, id));
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Target {
    Legacy(u16),
    Exact(solid_engine_core::channel_ref::ChannelRef),
}

#[allow(clippy::too_many_arguments)]
fn start_subscription(
    engine: &Arc<Engine>,
    out: &Out,
    sub: &mut Option<Arc<Subscription>>,
    target: Target,
    lease_ms: u32,
    credits: u32,
    ty: u8,
    id: u64,
) {
    if sub.is_some() {
        let e = EngineError::new(ErrorCode::BadRequest, "already subscribed");
        let _ = out.send(Response::Error(e).to_frame(ty, id));
        return;
    }
    let s = Arc::new(Subscription {
        credits: Mutex::new(credits as u64),
        cv: Condvar::new(),
        stop: Default::default(),
        gate: crate::engine::CancelGate::new(),
    });
    spawn_dispatcher(engine.clone(), s.clone(), out.clone(), target, lease_ms, id);
    *sub = Some(s);
    let _ = out.send(Response::Subscribed.to_frame(ty, id));
}

/// Hyperlane : crédits d'un abonnement. Le serveur ne pousse jamais plus de jobs que de crédits.
struct Subscription {
    credits: Mutex<u64>,
    cv: Condvar,
    stop: std::sync::atomic::AtomicBool,
    /// Arbitre l'arrêt face aux réservations du dispatcher (C2.5-d, HG-1) : après `stop`, aucune nouvelle réservation.
    gate: Arc<crate::engine::CancelGate>,
}

impl Subscription {
    fn add(&self, n: u32) {
        let mut c = self.credits.lock().unwrap();
        *c = c.saturating_add(n as u64);
        self.cv.notify_one();
    }

    fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.gate.cancel();
        self.cv.notify_all();
    }
}

/// Arrête le dispatcher à la fermeture de la connexion.
struct StopOnDrop(*mut Option<Arc<Subscription>>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        // SAFETY: pointe vers la variable locale de serve_connection, vivante pendant ce drop.
        if let Some(s) = unsafe { &*self.0 } {
            s.stop();
        }
    }
}

const DISPATCH_POLL_MS: u32 = 100;
const DISPATCH_MAX: u64 = 256;
/// Au-delà, le writer n'ajoute pas le corps de la trame à son tampon.
const BIG_FRAME_BYTES: usize = 16 * 1024;
pub(crate) const DISPATCH_MAX_BYTES: usize = 256 * 1024;
/// En-tête, CRC et compteur d'une trame `Dispatch`.
const DISPATCH_FRAME_BYTES: usize = solid_engine_protocol::HEADER_LEN + 4 + 4;

fn spawn_dispatcher(
    engine: Arc<Engine>,
    sub: Arc<Subscription>,
    out: Out,
    target: Target,
    lease_ms: u32,
    id: u64,
) {
    let trace = std::env::var("SOLID_ENGINE_DISPATCH_TRACE").ok();
    let _ = std::thread::Builder::new()
        .name("se-dispatch".into())
        .spawn(move || {
            // Temps cumulés (ns) : attente de crédits, réservation, envoi au writer.
            let (mut t_credit, mut t_claim, mut t_send) = (0u64, 0u64, 0u64);
            let (mut n_disp, mut n_jobs, mut n_empty, mut n_frames) = (0u64, 0u64, 0u64, 0u64);
            let mut want_sum = 0u64;
            let t_start = std::time::Instant::now();
            macro_rules! emit {
                () => {
                    if let Some(path) = &trace {
                        if n_disp > 0 {
                            use std::io::Write;
                            let total = t_start.elapsed().as_nanos() as u64;
                            let line = format!(
                                "dispatcher {id}: total_ms={} credit_wait_ms={} claim_ms={} send_ms={} dispatches={n_disp} frames={n_frames} empty_polls={n_empty} jobs={n_jobs} jobs_per_dispatch={:.1} avg_want={:.1} {} {} {}\n",
                                total / 1_000_000,
                                t_credit / 1_000_000,
                                t_claim / 1_000_000,
                                t_send / 1_000_000,
                                n_jobs as f64 / n_disp as f64,
                                want_sum as f64 / n_disp as f64,
                                crate::engine::claim_trace::report(),
                                crate::engine::wal_trace::report(),
                                crate::engine::shard_phase::report(),
                            );
                            if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
                                let _ = f.write_all(line.as_bytes());
                            }
                        }
                    }
                };
            }
            loop {
                let t0 = std::time::Instant::now();
                let want = {
                    let mut c = sub.credits.lock().unwrap();
                    while *c == 0 && !sub.stop.load(Ordering::Acquire) {
                        c = sub.cv.wait(c).unwrap();
                    }
                    (*c).min(DISPATCH_MAX) as usize
                };
                if sub.stop.load(Ordering::Acquire) {
                    break;
                }
                // P4-c : capacité de sortie réservée AVANT d'engager des réservations métier (D789, D792). Le crédit n'est qu'une
                // autorisation logique ; la ronde est bornée par la place libre (au moins un job de taille maximale).
                let cfg = engine.config();
                let per_job = solid_engine_core::claimed_job_cost(cfg.limits.max_payload_bytes).unwrap_or(usize::MAX).saturating_add(DISPATCH_FRAME_BYTES);
                let lo = per_job.saturating_add(DISPATCH_FRAME_BYTES * 2);
                let hi = per_job.saturating_mul(want).max(lo).min(out_bytes_limit() / 2).max(lo);
                let resv = loop {
                    if sub.stop.load(Ordering::Acquire) || out.is_closed() {
                        break None;
                    }
                    if let Some(r) = out.try_reserve_up_to(lo, hi) {
                        break Some(r);
                    }
                    out.nap();
                };
                let Some(resv) = resv else { break };
                let want = want.min(resv.n / per_job.max(1)).max(1);
                let round = resv.n.saturating_sub(DISPATCH_FRAME_BYTES * (resv.n / DISPATCH_MAX_BYTES + 2));
                let t1 = std::time::Instant::now();
                t_credit += (t1 - t0).as_nanos() as u64;
                // Exact : même chemin AD4 que `ClaimBatch` Exact (réponse différée jusqu'à la synchronisation du WAL).
                let claimed = match target {
                    Target::Legacy(channel_id) => engine
                        .claim_dispatch_stream_gated(channel_id, lease_ms, want, round, DISPATCH_POLL_MS, Some(sub.gate.clone()))
                        .map(|b| (b.iter().map(|x| x.count()).sum::<usize>(), b.into_iter().map(|x| x.into_frame(id)).collect::<Vec<_>>())),
                    Target::Exact(channel) => engine
                        .claim_batch_wait_ref_gated(channel, lease_ms, want, DISPATCH_POLL_MS, Some(sub.gate.clone()))
                        .map(|jobs| (jobs.len(), if jobs.is_empty() { Vec::new() } else { vec![Response::Dispatch(jobs).to_frame(msg::DISPATCH, id)] })),
                };
                let (got, bodies) = match claimed {
                    Ok((_, b)) if b.is_empty() => {
                        n_empty += 1;
                        t_claim += t1.elapsed().as_nanos() as u64;
                        continue;
                    }
                    Ok(b) => b,
                    Err(e) => {
                        let _ = out.send(Response::Error(e).to_frame(msg::DISPATCH, id));
                        break;
                    }
                };
                let t2 = std::time::Instant::now();
                t_claim += (t2 - t1).as_nanos() as u64;
                {
                    let mut c = sub.credits.lock().unwrap();
                    *c = c.saturating_sub(got as u64);
                }
                n_disp += 1;
                n_jobs += got as u64;
                want_sum += want as u64;
                // Trames bornées en octets : un lot de gros payloads ne monopolise pas le writer.
                let mut closed = false;
                for body in bodies {
                    n_frames += 1;
                    if out.send(body).is_err() {
                        closed = true;
                        break;
                    }
                }
                t_send += t2.elapsed().as_nanos() as u64;
                if closed {
                    break;
                }
                if n_disp % 1_000 == 0 {
                    emit!();
                }
            }
            emit!();
        });
}

pub(crate) fn handle(engine: &Engine, req: Request) -> Result<Response> {
    Ok(match req {
        Request::Ping => Response::Pong,
        Request::Auth(_) => Response::Authed,
        Request::GetCapabilities => capabilities_response(engine.config(), conn_max_body(engine.config()), true, engine.instance(), engine.channel_registry().is_some()),
        Request::PushJob(p) => Response::Push(engine.push(p)?),
        Request::ClaimNextJob {
            channel_id,
            lease_ms,
            wait_ms,
        } => Response::Claim(engine.claim(channel_id, lease_ms, wait_ms)?),
        Request::AckJob(r) => engine.ack(r).map(|_| Response::Ack)?,
        Request::NackJob { reservation, kind } => {
            engine.nack(reservation, kind).map(|_| Response::Nack)?
        }
        Request::ExtendLease {
            reservation,
            lease_ms,
        } => Response::ExtendLease {
            lease_deadline: engine.extend_lease(reservation, lease_ms)?,
        },
        Request::GetJob { job_id } => Response::Job(engine.get(job_id)?),
        Request::CancelJob { job_id } => engine.cancel(job_id).map(|_| Response::Cancel)?,
        Request::WaitForJob {
            channel_id,
            timeout_ms,
        } => Response::Wait {
            available: engine.wait_for_job(channel_id, timeout_ms)?,
        },
        Request::GetQueueStats { channel_id } => Response::Stats(engine.stats(channel_id)?),
        Request::ClaimBatch {
            channel_id,
            lease_ms,
            max,
            wait_ms,
        } => {
            let max = max.min(MAX_BATCH) as usize;
            if max == 0 {
                return Ok(Response::ClaimBatch(Vec::new()));
            }
            // Seule l'attente d'un premier job est bloquante ; le budget d'octets de la réponse est contrôlé
            // avant chaque réservation, premier job compris. Les jobs déjà réservés sont toujours rendus.
            Response::ClaimBatch(engine.claim_batch_wait(channel_id, lease_ms, max, wait_ms)?)
        }
        Request::ResolveChannel { name } => {
            let (channel, created) = engine.resolve_channel_flag(&name, false)?;
            Response::Channel { channel, created }
        }
        Request::CreateChannel { name } => {
            let (channel, created) = engine.resolve_channel_flag(&name, true)?;
            Response::Channel { channel, created }
        }
        Request::PushJobExact { channel, req } => Response::Push(engine.push_ref(channel, req)?),
        Request::PushBatchExact { channel, reqs } => {
            if let Some(e) = push_batch_too_large(reqs.len()) {
                return Err(e);
            }
            Response::PushBatch(engine.push_many_ref(channel, reqs)?)
        }
        Request::ClaimNextJobExact { channel, lease_ms, wait_ms } => Response::Claim(engine.claim_ref(channel, lease_ms, wait_ms)?),
        Request::ClaimBatchExact { channel, lease_ms, max, wait_ms } => {
            let max = max.min(MAX_BATCH) as usize;
            if max == 0 {
                engine.check_ref(channel)?;
                return Ok(Response::ClaimBatch(Vec::new()));
            }
            Response::ClaimBatch(engine.claim_batch_wait_ref(channel, lease_ms, max, wait_ms)?)
        }
        Request::GetJobExact { channel, job_id } => Response::JobExact(engine.get_ref(channel, job_id)?),
        Request::CancelJobExact { channel, job_id } => engine.cancel_ref(channel, job_id).map(|_| Response::Cancel)?,
        Request::GetQueueStatsExact { channel } => Response::Stats(engine.stats_ref(channel)?),
        Request::BindExactInstance { .. } => {
            return Err(EngineError::new(ErrorCode::BadRequest, "BindExactInstance is a connection-level frame"))
        }
        Request::Subscribe { .. } | Request::SubscribeExact { .. } | Request::Credit { .. } => {
            return Err(EngineError::new(
                ErrorCode::BadRequest,
                "subscriptions are not supported on this transport",
            ))
        }
        Request::PushBatch(ps) => {
            if let Some(e) = push_batch_too_large(ps.len()) {
                return Err(e);
            }
            Response::PushBatch(engine.push_many(ps))
        }
        Request::AckBatch(reservations) => {
            if let Some(e) = ack_batch_too_large(reservations.len()) {
                return Err(e);
            }
            Response::AckBatch(engine.ack_many(reservations))
        }
    })
}

/// Plafond de jobs par requête par lot.
pub(crate) const MAX_BATCH: u32 = 1024;
/// Jobs par `PushBatch`, et taille maximale (octets) d'une trame de lot.
pub(crate) const MAX_PUSH_BATCH: usize = 256;
pub(crate) const MAX_BATCH_BODY: usize = 4 << 20;

/// Corps de requête maximal accepté par la boucle de connexion TCP/Unix de ce fichier.
pub(crate) fn conn_max_body(cfg: &solid_engine_core::config::Config) -> usize {
    (cfg.limits.max_payload_bytes + BODY_OVERHEAD).max(MAX_BATCH_BODY)
}

/// Jeton aléatoire de 128 bits tiré à l'ouverture de chaque `Engine` (`/dev/urandom`) : identité **probabiliste** d'instance,
/// égalité seulement, aucune garantie d'unicité, aucun lien avec l'incarnation durable (C2.1). Un redémarrage, ou une seconde
/// ouverture dans le même processus, change le jeton. 0 si la source d'entropie est indisponible : l'instance est alors
/// inconnue et aucune liaison Exact n'est possible. Aucun accès disque par requête.
pub(crate) fn fresh_instance_token() -> u128 {
    use std::io::Read;
    let mut b = [0u8; 16];
    match std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut b)) {
        Ok(()) => u128::from_le_bytes(b),
        Err(_) => 0,
    }
}

/// Trames qui exigent une connexion liée à l'instance (R12-1, D225). `Ack`/`Nack`/`Extend` restent historiques : elles ne
/// portent aucune `ChannelRef` et sont validées par `(job_id, reservation_id, fencing_token)`.
pub(crate) fn requires_binding(r: &Request) -> bool {
    matches!(
        r,
        Request::ResolveChannel { .. }
            | Request::CreateChannel { .. }
            | Request::PushJobExact { .. }
            | Request::PushBatchExact { .. }
            | Request::ClaimNextJobExact { .. }
            | Request::ClaimBatchExact { .. }
            | Request::GetJobExact { .. }
            | Request::CancelJobExact { .. }
            | Request::GetQueueStatsExact { .. }
            | Request::SubscribeExact { .. }
    )
}

/// `BindExactInstance` : état local à la connexion, aucune mutation métier, aucun accès disque, aucun verrou. Un refus
/// invalide aussi une liaison antérieure : un client qui présente une instance incohérente doit se re-lier explicitement.
pub(crate) fn bind_step(current: u128, expected: u128, bound: &mut bool) -> Response {
    if expected == 0 || current == 0 || expected != current {
        *bound = false;
        return Response::Error(EngineError::new(
            ErrorCode::BadRequest,
            "instance mismatch: the connection is not bound to this instance",
        ));
    }
    *bound = true;
    Response::Bound
}

pub(crate) fn unbound_response() -> Response {
    Response::Error(EngineError::new(
        ErrorCode::BadRequest,
        "exact session not bound: send BindExactInstance with the instance token first",
    ))
}

/// Réponse à `GetCapabilities` pour une connexion dont le corps de requête est borné par `max_body`.
/// `dispatch` : la boucle de connexion sert `Subscribe`/`Dispatch`. Lecture pure : ne touche aucun shard.
/// Ce qui n'est pas implémenté n'est jamais annoncé `Supported` (identité exacte, opérations enrichies).
pub(crate) fn capabilities_response(
    cfg: &solid_engine_core::config::Config,
    max_body: usize,
    dispatch: bool,
    instance: u128,
    exact: bool,
) -> Response {
    use solid_engine_protocol::{cap, Capabilities, CapabilityEntry};
    let e = |id: u16, supported: bool, value: u64| CapabilityEntry {
        id,
        status: if supported { cap::STATUS_SUPPORTED } else { cap::STATUS_UNSUPPORTED },
        value,
    };
    Response::Capabilities(Capabilities {
        proto_version: 1,
        instance,
        entries: vec![
            e(cap::MAX_REQUEST_BODY, true, max_body as u64),
            e(cap::MAX_PAYLOAD, true, cfg.limits.max_payload_bytes as u64),
            e(cap::MAX_RESPONSE_BODY, true, cfg.limits.claim_response_max_bytes as u64),
            e(cap::MAX_PUSH_BATCH, true, MAX_PUSH_BATCH as u64),
            e(cap::MAX_CLAIM_BATCH, true, MAX_BATCH as u64),
            e(cap::MAX_ACK_BATCH, true, MAX_BATCH as u64),
            // Bit 1 : identité Exact, annoncée seulement si le registre existe et si l'instance est identifiable (liaison possible).
            e(cap::CHANNEL_IDENTITY_MODES, true, if exact && instance != 0 { 0b11 } else { 0b01 }),
            e(cap::LEGACY_ENABLED, true, 1),
            e(cap::ENRICHED_OPS, false, 0),
            e(cap::DISPATCH, dispatch, dispatch as u64),
            e(cap::EXACT_SESSION_BIND, exact && instance != 0, (exact && instance != 0) as u64),
        ],
    })
}

/// Rejette un lot trop gros avant tout traitement : rien n'est publié.
/// Un lot d'ACK au-delà de `MAX_BATCH` est refusé en entier, avant toute mutation (jamais tronqué).
pub(crate) fn ack_batch_too_large(n: usize) -> Option<EngineError> {
    (n > MAX_BATCH as usize).then(|| {
        EngineError::new(
            ErrorCode::BadRequest,
            format!("batch exceeds {MAX_BATCH} acks"),
        )
    })
}

pub(crate) fn push_batch_too_large(n: usize) -> Option<EngineError> {
    (n > MAX_PUSH_BATCH).then(|| {
        EngineError::new(
            ErrorCode::BadRequest,
            format!("batch exceeds {MAX_PUSH_BATCH} jobs"),
        )
    })
}

/// Jeton exigé sur TCP : SOLID_ENGINE_AUTH_TOKEN, sinon `auth_token_file`, sinon `auth_token`.
fn resolve_token(
    cfg: &solid_engine_core::config::ServerConfig,
) -> std::io::Result<Option<Arc<Vec<u8>>>> {
    let token = if let Some(t) = std::env::var_os("SOLID_ENGINE_AUTH_TOKEN") {
        t.to_string_lossy().into_owned()
    } else if let Some(path) = &cfg.auth_token_file {
        std::fs::read_to_string(path)?
            .lines()
            .next()
            .unwrap_or("")
            .trim()
            .to_owned()
    } else if let Some(t) = &cfg.auth_token {
        t.clone()
    } else {
        return Ok(None);
    };
    if token.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "auth token is empty",
        ));
    }
    Ok(Some(Arc::new(token.into_bytes())))
}

/// Comparaison sans sortie anticipée sur le contenu (la longueur peut fuiter).
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Barrière d'authentification d'une connexion non authentifiée. Renvoie la réponse à envoyer et
/// si la connexion doit être fermée ; toute commande autre que AUTH, ou un jeton faux, la ferme.
pub(crate) fn auth_step(expected: &[u8], authed: &mut bool, req: &Request) -> (Response, bool) {
    match req {
        Request::Auth(t) if constant_time_eq(t, expected) => {
            *authed = true;
            (Response::Authed, false)
        }
        _ => (
            Response::Error(EngineError::new(
                ErrorCode::Unauthorized,
                "authentication required",
            )),
            true,
        ),
    }
}

fn spawn_gated_wait(
    engine: &Arc<Engine>,
    out: &Out,
    in_flight: &Arc<InFlight>,
    resv: Option<Resv>,
    ty: u8,
    id: u64,
    work: impl FnOnce(&Engine) -> Result<Response> + Send + 'static,
) {
    in_flight.acquire();
    let (out, in_flight) = (out.clone(), in_flight.clone());
    let gate = in_flight.gate.clone();
    engine.spawn_wait(&gate, work, move |r| {
        let _ = out.send(to_response(r).to_frame(ty, id));
        drop(resv);
        in_flight.release();
    });
}

fn to_response(r: Result<Response>) -> Response {
    r.unwrap_or_else(Response::Error)
}

#[cfg(test)]
#[path = "net_c25_witness.rs"]
mod c25_witness;

#[cfg(test)]
#[path = "net_c4_witness.rs"]
mod c4_witness;

#[cfg(test)]
#[allow(private_interfaces)]
pub(crate) mod p4c2_observe {
    use super::OutQueue;
    use std::sync::{Arc, Mutex};
    static LAST: Mutex<Option<Arc<OutQueue>>> = Mutex::new(None);
    pub(crate) fn record(q: &Arc<OutQueue>) {
        *LAST.lock().unwrap_or_else(|e| e.into_inner()) = Some(q.clone());
    }
    pub(crate) fn reset() {
        *LAST.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
    pub(crate) fn last() -> Option<Arc<OutQueue>> {
        LAST.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

#[cfg(test)]
#[path = "net_p4c2_witness.rs"]
mod p4c2_witness;

#[cfg(test)]
#[path = "net_p4c_notify_witness.rs"]
mod p4c_notify_witness;

#[cfg(test)]
#[path = "net_wd6_witness.rs"]
mod wd6_witness;
