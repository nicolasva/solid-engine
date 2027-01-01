//! Network server: Unix and TCP sockets, persistent connections, multiple in-flight requests.

use crate::engine::Engine;
#[cfg(any(
    feature = "outbox-mariadb",
    feature = "outbox-postgres",
    feature = "outbox-sqlite"
))]
use crate::relays::{self, Relays};
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_protocol::{msg, read_frame, Frame, ProtocolError, Request, Response};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// Maximum delay before rechecking shutdown; an incoming connection wakes the accept immediately.
const ACCEPT_POLL: Duration = Duration::from_millis(20);

#[repr(C)]
struct PollFd {
    fd: i32,
    events: i16,
    revents: i16,
}

/// `nfds_t` of the system.
#[cfg(target_os = "linux")]
type PollCount = std::ffi::c_ulong;
#[cfg(not(target_os = "linux"))]
type PollCount = std::ffi::c_uint;

extern "C" {
    fn poll(fds: *mut PollFd, nfds: PollCount, timeout: i32) -> i32;
}

/// Waits for an incoming connection on the listening socket (at most `ACCEPT_POLL`); otherwise sleeps after an error.
fn pause_after_accept_error(e: &std::io::Error, fd: std::os::fd::RawFd) {
    if e.kind() == std::io::ErrorKind::WouldBlock {
        let mut p = PollFd {
            fd,
            events: 1,
            revents: 0,
        };
        // SAFETY: `p` is one live `pollfd` during the call.
        unsafe { poll(&mut p, 1, ACCEPT_POLL.as_millis() as i32) };
    } else {
        std::thread::sleep(ACCEPT_POLL);
    }
}
/// Margin for the envelope and fixed fields around the payload.
const BODY_OVERHEAD: usize = 4096;

pub struct Server {
    engine: Arc<Engine>,
    tcp_addr: Option<SocketAddr>,
    unix_path: Option<PathBuf>,
    accept_threads: Vec<JoinHandle<()>>,
    #[cfg(any(
        feature = "outbox-mariadb",
        feature = "outbox-postgres",
        feature = "outbox-sqlite"
    ))]
    relays: Relays,
}

impl Server {
    pub fn start(cfg: Config) -> std::io::Result<Self> {
        Self::start_with(cfg, Engine::start)
    }

    /// Like `start`, with the sources of the configuration.
    #[cfg(any(
        feature = "outbox-mariadb",
        feature = "outbox-postgres",
        feature = "outbox-sqlite"
    ))]
    #[doc(hidden)]
    pub fn start_with_sources(
        cfg: Config,
        settings: Vec<solid_engine_outbox::settings::Settings>,
    ) -> std::io::Result<Self> {
        if settings.is_empty() {
            return Self::start(cfg);
        }
        let mut described = Vec::new();
        for settings in settings {
            let address = solid_engine_outbox::database::Address::of(&settings);
            let address = address.map_err(std::io::Error::other)?;
            described.push((settings, address));
        }
        let mut sources = Vec::new();
        let mut server = Self::start_with(cfg, |cfg| {
            Engine::start_with_sources(cfg, |directory| {
                sources = relays::find(&described, directory)?;
                Ok(sources.clone())
            })
        })?;
        match Relays::start(&server.engine, described, &sources) {
            Ok(relays) => server.relays = relays,
            Err(e) => {
                server.shutdown();
                return Err(e);
            }
        }
        Ok(server)
    }

    fn start_with(
        cfg: Config,
        start: impl FnOnce(Config) -> std::result::Result<Arc<Engine>, String>,
    ) -> std::io::Result<Self> {
        let server_cfg = cfg.server.clone();
        let token = resolve_token(&server_cfg)?;
        let direct_shards = crate::engine::direct_enabled().then_some(cfg.engine.shards);
        validate_out_budget(&cfg).map_err(std::io::Error::other)?;
        let engine = start(cfg).map_err(std::io::Error::other)?;
        let conns = Arc::new(AtomicUsize::new(0));
        let mut accept_threads = Vec::new();
        let (mut tcp_addr, mut unix_path) = (None, None);

        // In direct mode, each shard is owned by its own reactor.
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
                                        // No live reactor: stream closed, capacity released once (R-P3-6).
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
                        let w = WriteHalf(s.try_clone()?, TcpStream::shutdown);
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
                    #[cfg(any(
                        feature = "outbox-mariadb",
                        feature = "outbox-postgres",
                        feature = "outbox-sqlite"
                    ))]
                    relays: Relays::default(),
                });
            }
            accept_threads.push(std::thread::spawn(move || {
                accept_loop(&e, &c, None, || {
                    let (s, _) = listener
                        .accept()
                        .inspect_err(|err| pause_after_accept_error(err, listener.as_raw_fd()))?;
                    s.set_nonblocking(false)?;
                    let w = WriteHalf(s.try_clone()?, UnixStream::shutdown);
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
            #[cfg(any(
                feature = "outbox-mariadb",
                feature = "outbox-postgres",
                feature = "outbox-sqlite"
            ))]
            relays: Relays::default(),
        })
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    pub fn tcp_addr(&self) -> Option<SocketAddr> {
        self.tcp_addr
    }

    pub fn shutdown(mut self) {
        #[cfg(any(
            feature = "outbox-mariadb",
            feature = "outbox-postgres",
            feature = "outbox-sqlite"
        ))]
        std::mem::take(&mut self.relays).stop();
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

/// Sending side of a connection. When its writer ends, the connection ends in both directions: after a failed write, the
/// reader would otherwise wait for a request, and the client for the rest of its response, until the idle timeout.
struct WriteHalf<S>(S, fn(&S, Shutdown) -> std::io::Result<()>);

impl<S: Write> Write for WriteHalf<S> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }

    fn write_vectored(&mut self, bufs: &[std::io::IoSlice<'_>]) -> std::io::Result<usize> {
        self.0.write_vectored(bufs)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

impl<S> Drop for WriteHalf<S> {
    fn drop(&mut self) {
        let _ = (self.1)(&self.0, Shutdown::Both);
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
        // On error, the pause is done by the `accept` close.
        if let Ok((r, w, fd)) = accept() {
            if conns.fetch_add(1, Ordering::SeqCst) >= engine.config().limits.max_connections {
                conns.fetch_sub(1, Ordering::SeqCst);
                continue; // immediate close: connection limit reached
            }
            let (e, c, a) = (engine.clone(), conns.clone(), auth.clone());
            let _ = std::thread::Builder::new()
                .name("se-reader".into())
                .spawn(move || {
                    serve_connection(e, r, w, a, fd);
                    c.fetch_sub(1, Ordering::SeqCst);
                });
        }
    }
}

/// Asynchronous requests simultaneously in flight per connection (read backpressure).
const MAX_IN_FLIGHT: usize = 256;

/// Response queued for the writer: encoded by the writer thread (default), which offloads the shards, or, with
/// `SOLID_ENGINE_WRITER_ENCODE=0`, by the callback that releases it (old behavior).
/// Terminal dispositions of an output responsibility that was not closed by a complete write (C4). The carrier
/// (`OutCarrier`, not cloneable) adds neither allocation nor atomic on the nominal path: only abnormal outputs count.
/// An abandonment says nothing about the business execution of the operation, and a complete server-side write is not an application ACK.
pub static OUT_ABANDONED_QUEUED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// Write attempted, failed with no byte accepted (whole batch unwritten).
pub static OUT_ABANDONED_ZERO: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Write attempted, failed after at least one byte of the batch was accepted (upper bound: frames of the batch may have left in full).
pub static OUT_ABANDONED_PARTIAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

pub(crate) fn out_abandon(counter: &std::sync::atomic::AtomicU64, n: u64) {
    if n > 0 {
        counter.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
        #[cfg(test)]
        ABANDONED_HERE.set(ABANDONED_HERE.get() + n);
    }
}

#[cfg(test)]
thread_local! {
    /// Responses abandoned by the current thread: the tests of a process run together, and share the counters above.
    static ABANDONED_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Exclusive carrier of a queued response. Its closure is `take` (the writer becomes responsible); destroyed without `take` (channel
/// destroyed with messages, writer terminated), it records the abandonment: never a silent disappearance.
/// P4-c: the carrier's byte charge (`OutMsg::cost`, deterministic) is charged at `push` and released exactly once by the writer.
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

/// Frame removed from the channel but not written (buffer full): abandoned if the writer terminates before writing it.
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

/// Responses queued for a connection's writer. The reader stops reading new commands when
/// the queue reaches `limit`: a client that writes without ever reading no longer grows memory, and
/// shards never block (only this connection's reader thread waits).
pub(crate) struct OutQueue {
    depth: std::sync::atomic::AtomicUsize,
    /// Estimated bytes of queued or committed responses (reservations included); bounded by `byte_limit` (P4-c).
    bytes: std::sync::atomic::AtomicUsize,
    byte_limit: usize,
    closed: std::sync::atomic::AtomicBool,
    limit: usize,
    mu: Mutex<()>,
    cv: Condvar,
    /// Bytes awaited by the single requester blocked in `wait_reserve` (0 if none). Written under `mu` before the last test of the
    /// predicate; read by releases to notify only when this requester can be admitted.
    need: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "p4c-wait-stats"))]
    stats: WaitStats,
}

/// Local counters (per connection, bounded, allocation-free) for capacity-wait diagnostics; absent from ordinary builds.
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
    /// Releases after which the blocked requester's predicate is true.
    rel_true: std::sync::atomic::AtomicU64,
    /// Among them, those that the old condition (`OUT_SLACK`) did not notify.
    rel_true_below_old: std::sync::atomic::AtomicU64,
    notif_sent: std::sync::atomic::AtomicU64,
}

#[cfg(any(test, feature = "p4c-wait-stats"))]
macro_rules! ws {
    ($q:expr, $f:ident, $n:expr) => {
        $q.stats
            .$f
            .fetch_add($n as u64, std::sync::atomic::Ordering::Relaxed)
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
            if let Ok(mut f) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
            {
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

/// P4-c2 / D904 (witnesses only): output capacity actually held by the connection AT THE MOMENT a large-response
/// request is admitted, just before any business mutation. Observes the queue state (bytes held), not the formula.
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
    /// Reactor: `out_reserved - sum of in-progress request reservations` (>= 0: the held commitments cover each reservation).
    #[cfg(target_os = "linux")]
    pub(crate) fn record_cover(c: i64) {
        MIN_COVER.fetch_min(c, SeqCst);
    }
    pub fn min_cover() -> i64 {
        MIN_COVER.load(SeqCst)
    }
    /// (observed admissions, smallest capacity held for a request, smallest total held by the connection).
    pub fn snapshot() -> (u64, usize, usize) {
        (
            COUNT.load(SeqCst),
            MIN_HELD.load(SeqCst),
            MIN_TOTAL.load(SeqCst),
        )
    }
}

static OUT_PEAK: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Largest writer queue depth observed in this process (diagnostics and tests).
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

/// Margin of the byte limit: headers, control frames and responses not individually reserved.
pub(crate) const OUT_SLACK: usize = 64 * 1024;
const OUT_BYTES_DEFAULT: usize = 32 * 1024 * 1024;

/// Output byte budget per connection (`SOLID_ENGINE_OUT_BYTES`, default 32 MiB).
pub(crate) fn out_bytes_limit() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("SOLID_ENGINE_OUT_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n| *n > 0)
            .unwrap_or(OUT_BYTES_DEFAULT)
    })
}

/// Refuses a configuration where a maximal response could never be admitted (progress impossible).
pub fn validate_out_budget(
    cfg: &solid_engine_core::config::Config,
) -> std::result::Result<(), String> {
    validate_out_budget_with(cfg, out_bytes_limit())
}

pub(crate) fn validate_out_budget_with(
    cfg: &solid_engine_core::config::Config,
    limit: usize,
) -> std::result::Result<(), String> {
    let need = cfg
        .limits
        .claim_response_max_bytes
        .saturating_add(OUT_SLACK);
    if limit < need {
        return Err(format!("SOLID_ENGINE_OUT_BYTES ({limit}) must be >= limits.claim_response_max_bytes + {OUT_SLACK} ({need})"));
    }
    Ok(())
}

/// Estimated bytes of an encoded frame.
pub(crate) fn frame_cost(f: &Frame) -> usize {
    solid_engine_protocol::HEADER_LEN + f.body.len() + 4
}

/// Estimated bytes of a response once encoded: exact for large responses (claims), constant upper bound elsewhere.
pub(crate) fn resp_cost(r: &Response) -> usize {
    use solid_engine_core::claimed_job_cost;
    let jobs = |v: &[ClaimedJob]| {
        solid_engine_core::CLAIM_BODY_HEADER_BYTES
            + v.iter()
                .map(|j| claimed_job_cost(j.payload.len()).unwrap_or(0))
                .sum::<usize>()
    };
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

/// Bytes to reserve before executing `req`; 0 if the response is small (bounded by `MAX_IN_FLIGHT`).
pub(crate) fn claim_reserve(cfg: &solid_engine_core::config::Config, req: &Request) -> usize {
    use solid_engine_core::claimed_job_cost;
    let frame = solid_engine_protocol::HEADER_LEN + 4;
    let one = claimed_job_cost(cfg.limits.max_payload_bytes).unwrap_or(usize::MAX);
    let cap = cfg.limits.claim_response_max_bytes;
    match req {
        Request::ClaimNextJob { .. } | Request::ClaimNextJobExact { .. } => {
            one.min(cap).saturating_add(frame + 1)
        }
        Request::ClaimBatch { max, .. } | Request::ClaimBatchExact { max, .. } => {
            let n = (*max).min(MAX_BATCH) as usize;
            if n == 0 {
                0
            } else {
                one.saturating_mul(n)
                    .saturating_add(solid_engine_core::CLAIM_BODY_HEADER_BYTES)
                    .min(cap)
                    .saturating_add(frame)
            }
        }
        _ => 0,
    }
}

/// Byte capacity reserved before an operation that will consume it. A single owner (not cloneable): consumed by
/// `Out::send_reserved`, otherwise released on destruction (cancellation, panic, lost callback).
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
    /// Releases `n` bytes; wakes capacity waiters if the limit was reached.
    fn release(&self, n: usize) {
        use std::sync::atomic::Ordering::SeqCst;
        if n == 0 {
            return;
        }
        let before = self.bytes.fetch_sub(n, SeqCst);
        self.wake_after_decrease(before, n, false);
    }

    /// Notifies after a decrement of `bytes` from `before` to `before - n`: (1) old condition (budget nearly full
    /// before the release: wakes `wait_room`); (2) the requester blocked in `wait_reserve`, if the freed capacity
    /// meets its need. The need is published under `mu` before the last predicate test and read here after the decrement
    /// (SeqCst on both sides): either this side sees the need and takes `mu` (the requester is then asleep or has already
    /// succeeded), or the requester sees the freed capacity and does not go to sleep.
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

    /// Reserves `n` bytes if room exists (no waiting).
    fn try_reserve(&self, n: usize) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        let mut cur = self.bytes.load(SeqCst);
        loop {
            if cur.saturating_add(n) > self.byte_limit {
                return false;
            }
            match self
                .bytes
                .compare_exchange_weak(cur, cur + n, SeqCst, SeqCst)
            {
                Ok(_) => return true,
                Err(c) => cur = c,
            }
        }
    }

    fn done(&self, n: usize, bytes: usize) {
        use std::sync::atomic::Ordering::SeqCst;
        let before = self.depth.fetch_sub(n, SeqCst);
        let before_bytes = if bytes > 0 {
            self.bytes.fetch_sub(bytes, SeqCst)
        } else {
            self.bytes.load(SeqCst)
        };
        if bytes > 0 {
            self.wake_after_decrease(before_bytes, bytes, before >= self.limit);
        } else if before >= self.limit || before_bytes.saturating_add(OUT_SLACK) >= self.byte_limit
        {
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
    /// `charge`: bytes already charged (transferred reservation); otherwise the estimate of `msg` is charged here.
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

    /// Reserves between `lo` and `hi` bytes depending on available room; `None` if less than `lo` is free.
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

    /// Capacity wait with no activity (slice bounded to 50 ms, to observe the caller's shutdown).
    fn nap(&self) {
        let q = &self.1;
        let g = q.mu.lock().unwrap();
        if !q.closed.load(std::sync::atomic::Ordering::SeqCst) {
            let _ =
                q.cv.wait_timeout(g, std::time::Duration::from_millis(50))
                    .unwrap();
        }
    }

    fn is_closed(&self) -> bool {
        self.1.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Reserves `n` bytes; waits for room (50 ms slices, shutdown safety net). Woken as soon as a release frees enough
    /// for `n` (see `wake_after_decrease`). A single requester per connection (reader thread); `need` is reset to 0 on every exit path.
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
                q.stats
                    .need_max
                    .fetch_max(n as u64, std::sync::atomic::Ordering::Relaxed);
                let (g, to) =
                    q.cv.wait_timeout(g, std::time::Duration::from_millis(50))
                        .unwrap();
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

    /// Waits for the writer queue to drop below the limit; `false` if the writer has stopped.
    fn wait_room(&self) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        let q = &self.1;
        let full = || q.depth.load(SeqCst) >= q.limit || q.bytes.load(SeqCst) >= q.byte_limit;
        if !full() {
            return !q.closed.load(SeqCst);
        }
        let mut g = q.mu.lock().unwrap();
        while full() && !q.closed.load(SeqCst) {
            g =
                q.cv.wait_timeout(g, std::time::Duration::from_millis(50))
                    .unwrap()
                    .0;
        }
        !q.closed.load(SeqCst)
    }
}

struct InFlight {
    count: Mutex<usize>,
    cv: Condvar,
    /// Descriptor of the peer's socket (close probe) and the connection's cancellation gate (R-P3-4).
    peer_fd: Option<i32>,
    gate: Arc<crate::engine::CancelGate>,
}

/// Has the peer closed its sending side? Called by the reader of the connection, which owns `fd`.
#[cfg(target_os = "linux")]
fn peer_gone(fd: i32) -> bool {
    const POLLRDHUP: i16 = 0x2000;
    const POLLERR_HUP: i16 = 0x8 | 0x10;
    let mut p = PollFd {
        fd,
        events: POLLRDHUP,
        revents: 0,
    };
    // Zero timeout: non-blocking probe; `POLLRDHUP` is signaled even if unread bytes precede the end of the stream.
    // SAFETY: `p` is one live `pollfd` during the call.
    unsafe { poll(&mut p, 1, 0) > 0 && p.revents & (POLLRDHUP | POLLERR_HUP) != 0 }
}

#[cfg(target_os = "macos")]
fn peer_gone(fd: i32) -> bool {
    // No POLLRDHUP on macOS (`POLLHUP` only appears on close in both directions): `EVFILT_READ` signals `EV_EOF`
    // as soon as the peer has closed its sending side, even when unread bytes precede it. No data is read; ephemeral
    // kqueue, only on the "window full" path (once per 50 ms slice).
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
        fn kevent(
            kq: i32,
            ch: *const KEvent,
            nch: i32,
            out: *mut KEvent,
            nout: i32,
            to: *const TimeSpec,
        ) -> i32;
        fn close(fd: i32) -> i32;
    }
    const EVFILT_READ: i16 = -1;
    const EV_ADD: u16 = 0x1;
    const EV_ONESHOT: u16 = 0x10;
    const EV_ERROR: u16 = 0x4000;
    const EV_EOF: u16 = 0x8000;
    // SAFETY: `ch`, `out` and `to` live during the call, which writes at most one event; `kq` is used and closed only here.
    unsafe {
        let kq = kqueue();
        if kq < 0 {
            return false;
        }
        let ch = KEvent {
            ident: fd as usize,
            filter: EVFILT_READ,
            flags: EV_ADD | EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let mut out = KEvent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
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
    /// When the window is full, the reader cannot read (so does not see the EOF behind unread bytes):
    /// it periodically probes the peer's closure and then cancels the connection's waits, without releasing a slot itself.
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

/// Access for integration tests (dedicated process, exact abandonment counters): same function, without authentication.
#[cfg(feature = "snapshot-fault-injection")]
#[doc(hidden)]
pub fn serve_connection_for_witness<R: Read, W: Write + Send + 'static>(
    engine: Arc<Engine>,
    reader: R,
    writer: W,
) {
    serve_connection(engine, reader, writer, None, None)
}

/// `write_all` that reports the bytes actually accepted by the system (write offset), including on failure.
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

/// Responses go through a channel and a dedicated writer thread per connection: the engine
/// threads (shards, WAL writer) never touch the socket, and responses of a single
/// connection may go out of order (correlated by `request_id`).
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
            // All already-ready responses go out in a single write.
            let mut gate = crate::engine::SpinGate::default();
            let mut tally =
                crate::stats::Tally::default().with_cpu_role(crate::stats::C::CpuWriterNs);
            let yield_once = std::env::var("SOLID_ENGINE_WRITER_YIELD").map_or(true, |v| v != "0");
            let linger_us = crate::engine::writer_linger_us();
            let mut linger_gate = crate::engine::SpinGate::default();
            // Frame already removed from the channel but not written because the buffer was full.
            let mut carry = Carry(None);
            loop {
                // Short busy wait before sleeping: avoids a wakeup (system call) per response.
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
                            Err(_) => {
                                tally.add(crate::stats::C::NetWriterBlockWaits, 1);
                                tally.flush();
                                let blocked = out_rx.recv().map(OutCarrier::into_parts);
                                match blocked {
                                    Ok(f) => {
                                        tally.add(crate::stats::C::NetWriterWakeups, 1);
                                        if spinning {
                                            gate.record(false);
                                        }
                                        break f;
                                    }
                                    Err(_) => return,
                                }
                            }
                        }
                    }
                };
                buf.clear();
                let mut written = 0usize;
                let mut charged = 0usize;
                let mut yielded = false;
                let (mut frame, mut charge) = first;
                // Large frame: written with `buf` in a single `writev`, without copying its body.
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
                            // Bounded wait for one more frame, only if the adaptive gate allows it.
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
                    Some(f) => (
                        solid_engine_protocol::write_pending_and_frame(&mut writer, &buf, f)
                            .is_err(),
                        usize::MAX,
                    ),
                    None => write_all_counted(&mut writer, &buf),
                };
                if failed {
                    // `accepted == 0`: nothing left; otherwise (including a large frame, unobservable) part of the batch may have left.
                    out_abandon(
                        if accepted == 0 {
                            &OUT_ABANDONED_ZERO
                        } else {
                            &OUT_ABANDONED_PARTIAL
                        },
                        written as u64,
                    );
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
    // Cancels this connection's reservation waits when it disappears (arbitration by the shard, C3).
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
    let mut bound = false;
    let _cancel_waits = crate::engine::CancelOnDrop(gate.clone());
    let mut sub = StopOnDrop(None);
    loop {
        if !out.wait_room() {
            return;
        }
        let frame = match read_frame(&mut reader, max_body) {
            Ok(f) => f,
            Err(ProtocolError::Eof) | Err(ProtocolError::Io(_)) => return,
            Err(e) => {
                // Desynchronized or invalid stream: we reply then close.
                let resp = Response::Error(EngineError::new(ErrorCode::BadRequest, e.to_string()));
                let _ = out.send(resp.to_frame(0, 0));
                return;
            }
        };
        let (ty, id) = (frame.msg_type, frame.request_id);
        // Submits without waiting: the response is queued by the callback.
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
        // P4-c: the response's capacity is reserved before committing any business reservation (D789); the reservation
        // is released after the send (the frame is then charged separately: transient overcount, never an undercount).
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
                && matches!(
                    r,
                    Request::ClaimNextJob { .. }
                        | Request::ClaimNextJobExact { .. }
                        | Request::ClaimBatch { .. }
                        | Request::ClaimBatchExact { .. }
                )
            {
                wd6_probe::record(
                    resv.as_ref().map_or(0, |x| x.n),
                    out.1.bytes.load(std::sync::atomic::Ordering::SeqCst),
                );
            }
        }
        match decoded {
            Err(e) => {
                let resp = Response::Error(EngineError::new(ErrorCode::BadRequest, e.to_string()));
                let _ = out.send(resp.to_frame(ty, id));
            }
            Ok(Request::BindExactInstance { instance }) => {
                let _ =
                    out.send(bind_step(engine.instance(), instance, &mut bound).to_frame(ty, id));
            }
            Ok(ref r) if requires_binding(r) && !bound => {
                let _ = out.send(unbound_response().to_frame(ty, id));
            }
            Ok(Request::GetCapabilities) => {
                let resp = capabilities_response(
                    engine.config(),
                    max_body,
                    true,
                    engine.instance(),
                    engine.channel_registry().is_some(),
                );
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
            // Without waiting: the reader moves on to the next frame (e.g. `Credit`) while the shards acknowledge.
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
                // One claim in eight restarts from the rotating sweep, so as not to starve the other shards.
                claims = claims.wrapping_add(1);
                let hint = last_push_shard.filter(|_| affinity && claims % 8 != 0);
                let resv = resv.take();
                let done = move |result: Result<Option<_>>| match result {
                    // Nothing available: the wait happens outside the engine threads.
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
            }) => start_subscription(
                &engine,
                &out,
                &mut sub.0,
                SubscribeArgs {
                    target: Target::Legacy(channel_id),
                    lease_ms,
                    credits,
                    ty,
                    id,
                },
            ),
            // Published reference checked before any subscription: a refusal creates neither thread nor credit.
            Ok(Request::SubscribeExact {
                channel,
                lease_ms,
                credits,
            }) => match engine.check_ref(channel) {
                Ok(()) => start_subscription(
                    &engine,
                    &out,
                    &mut sub.0,
                    SubscribeArgs {
                        target: Target::Exact(channel),
                        lease_ms,
                        credits,
                        ty,
                        id,
                    },
                ),
                Err(e) => {
                    let _ = out.send(Response::Error(e).to_frame(ty, id));
                }
            },
            Ok(Request::Credit { credits }) => match &sub.0 {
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
                // Temporary thread under the local quota and the global cap, acquired before the `spawn`.
                let (out, g) = (out.clone(), gate.clone());
                engine.spawn_wait(
                    &gate,
                    move |e| {
                        e.wait_for_job_gated(channel_id, timeout_ms, Some(g))
                            .map(|a| Response::Wait { available: a })
                    },
                    move |r| {
                        let _ = out.send(to_response(r).to_frame(ty, id));
                    },
                );
            }
            // D458: waits that used to block the reading thread (EOF unobservable); now under the cancellation gate.
            Ok(Request::ClaimBatch {
                channel_id,
                lease_ms,
                max,
                wait_ms,
            }) if wait_ms > 0 && max > 0 => {
                let max = max.min(MAX_BATCH) as usize;
                let g = gate.clone();
                spawn_gated_wait(&engine, &out, &in_flight, resv.take(), ty, id, move |e| {
                    e.claim_batch_wait_gated(channel_id, lease_ms, max, wait_ms, Some(g))
                        .map(Response::ClaimBatch)
                });
            }
            Ok(Request::ClaimBatchExact {
                channel,
                lease_ms,
                max,
                wait_ms,
            }) if wait_ms > 0 && max > 0 => {
                let max = max.min(MAX_BATCH) as usize;
                let g = gate.clone();
                spawn_gated_wait(&engine, &out, &in_flight, resv.take(), ty, id, move |e| {
                    e.claim_batch_wait_ref_gated(channel, lease_ms, max, wait_ms, Some(g))
                        .map(Response::ClaimBatch)
                });
            }
            Ok(Request::ClaimNextJobExact {
                channel,
                lease_ms,
                wait_ms,
            }) if wait_ms > 0 => {
                let g = gate.clone();
                spawn_gated_wait(&engine, &out, &in_flight, resv.take(), ty, id, move |e| {
                    e.claim_ref_gated(channel, lease_ms, wait_ms, Some(g))
                        .map(Response::Claim)
                });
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

struct SubscribeArgs {
    target: Target,
    lease_ms: u32,
    credits: u32,
    ty: u8,
    id: u64,
}

fn start_subscription(
    engine: &Arc<Engine>,
    out: &Out,
    sub: &mut Option<Arc<Subscription>>,
    args: SubscribeArgs,
) {
    let SubscribeArgs {
        target,
        lease_ms,
        credits,
        ty,
        id,
    } = args;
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

/// Hyperlane: credits of a subscription. The server never pushes more jobs than credits.
struct Subscription {
    credits: Mutex<u64>,
    cv: Condvar,
    stop: std::sync::atomic::AtomicBool,
    /// Arbitrates shutdown against the dispatcher's reservations (C2.5-d, HG-1): after `stop`, no new reservation.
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

/// Subscription of a connection: its dispatcher stops when the connection closes.
struct StopOnDrop(Option<Arc<Subscription>>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        if let Some(s) = &self.0 {
            s.stop();
        }
    }
}

const DISPATCH_POLL_MS: u32 = 100;
const DISPATCH_MAX: u64 = 256;
/// Beyond this, the writer does not add the frame body to its buffer.
const BIG_FRAME_BYTES: usize = 16 * 1024;
pub(crate) const DISPATCH_MAX_BYTES: usize = 256 * 1024;
/// Header, CRC and counter of a `Dispatch` frame.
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
            // Cumulative times (ns): credit wait, reservation, send to the writer.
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
                // P4-c: output capacity reserved BEFORE committing business reservations (D789, D792). The credit is only a logical
                // authorization; the round is bounded by free room (at least one job of maximum size).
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
                // Exact: same AD4 path as Exact `ClaimBatch` (response deferred until the WAL sync).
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
                // Frames bounded in bytes: a batch of large payloads does not monopolize the writer.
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
        Request::GetCapabilities => capabilities_response(
            engine.config(),
            conn_max_body(engine.config()),
            true,
            engine.instance(),
            engine.channel_registry().is_some(),
        ),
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
            // Only the wait for a first job is blocking; the response's byte budget is checked
            // before each reservation, first job included. Jobs already reserved are always returned.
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
        Request::ClaimNextJobExact {
            channel,
            lease_ms,
            wait_ms,
        } => Response::Claim(engine.claim_ref(channel, lease_ms, wait_ms)?),
        Request::ClaimBatchExact {
            channel,
            lease_ms,
            max,
            wait_ms,
        } => {
            let max = max.min(MAX_BATCH) as usize;
            if max == 0 {
                engine.check_ref(channel)?;
                return Ok(Response::ClaimBatch(Vec::new()));
            }
            Response::ClaimBatch(engine.claim_batch_wait_ref(channel, lease_ms, max, wait_ms)?)
        }
        Request::GetJobExact { channel, job_id } => {
            Response::JobExact(engine.get_ref(channel, job_id)?)
        }
        Request::CancelJobExact { channel, job_id } => engine
            .cancel_ref(channel, job_id)
            .map(|_| Response::Cancel)?,
        Request::GetQueueStatsExact { channel } => Response::Stats(engine.stats_ref(channel)?),
        Request::BindExactInstance { .. } => {
            return Err(EngineError::new(
                ErrorCode::BadRequest,
                "BindExactInstance is a connection-level frame",
            ))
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

/// Cap on jobs per batch request.
pub(crate) const MAX_BATCH: u32 = 1024;
/// Jobs per `PushBatch`, and maximum size (bytes) of a batch frame.
pub(crate) const MAX_PUSH_BATCH: usize = 256;
pub(crate) const MAX_BATCH_BODY: usize = 4 << 20;

/// Maximum request body accepted by this file's TCP/Unix connection loop.
pub(crate) fn conn_max_body(cfg: &solid_engine_core::config::Config) -> usize {
    (cfg.limits.max_payload_bytes + BODY_OVERHEAD).max(MAX_BATCH_BODY)
}

/// Random 128-bit token drawn at the opening of each `Engine` (`/dev/urandom`): **probabilistic** instance identity,
/// equality only, no uniqueness guarantee, no link with the durable incarnation (C2.1). A restart, or a second
/// opening in the same process, changes the token. 0 if the entropy source is unavailable: the instance is then
/// unknown and no Exact binding is possible. No disk access per request.
pub(crate) fn fresh_instance_token() -> u128 {
    use std::io::Read;
    let mut b = [0u8; 16];
    match std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut b)) {
        Ok(()) => u128::from_le_bytes(b),
        Err(_) => 0,
    }
}

/// Frames that require a connection bound to the instance (R12-1, D225). `Ack`/`Nack`/`Extend` remain historical: they
/// carry no `ChannelRef` and are validated by `(job_id, reservation_id, fencing_token)`.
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

/// `BindExactInstance`: connection-local state, no business mutation, no disk access, no lock. A refusal
/// also invalidates a previous binding: a client presenting an inconsistent instance must rebind explicitly.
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

/// Response to `GetCapabilities` for a connection whose request body is bounded by `max_body`.
/// `dispatch`: the connection loop serves `Subscribe`/`Dispatch`. Pure read: touches no shard.
/// What is not implemented is never advertised as `Supported` (exact identity, enriched operations).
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
        status: if supported {
            cap::STATUS_SUPPORTED
        } else {
            cap::STATUS_UNSUPPORTED
        },
        value,
    };
    Response::Capabilities(Capabilities {
        proto_version: 1,
        instance,
        entries: vec![
            e(cap::MAX_REQUEST_BODY, true, max_body as u64),
            e(cap::MAX_PAYLOAD, true, cfg.limits.max_payload_bytes as u64),
            e(
                cap::MAX_RESPONSE_BODY,
                true,
                cfg.limits.claim_response_max_bytes as u64,
            ),
            e(cap::MAX_PUSH_BATCH, true, MAX_PUSH_BATCH as u64),
            e(cap::MAX_CLAIM_BATCH, true, MAX_BATCH as u64),
            e(cap::MAX_ACK_BATCH, true, MAX_BATCH as u64),
            // Bit 1: Exact identity, advertised only if the registry exists and the instance is identifiable (binding possible).
            e(
                cap::CHANNEL_IDENTITY_MODES,
                true,
                if exact && instance != 0 { 0b11 } else { 0b01 },
            ),
            e(cap::LEGACY_ENABLED, true, 1),
            e(cap::ENRICHED_OPS, false, 0),
            e(cap::DISPATCH, dispatch, dispatch as u64),
            e(
                cap::EXACT_SESSION_BIND,
                exact && instance != 0,
                (exact && instance != 0) as u64,
            ),
        ],
    })
}

/// Rejects an oversized batch before any processing: nothing is published.
/// An ACK batch beyond `MAX_BATCH` is refused in full, before any mutation (never truncated).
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

/// Token required on TCP: SOLID_ENGINE_AUTH_TOKEN, otherwise `auth_token_file`, otherwise `auth_token`.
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

/// Comparison with no early exit on the content (the length may leak).
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Authentication barrier for an unauthenticated connection. Returns the response to send and
/// whether the connection must be closed; any command other than AUTH, or a wrong token, closes it.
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
pub(crate) mod p4c2_observe {
    use super::OutQueue;
    use std::sync::{Arc, Mutex};
    use std::thread::{current, ThreadId};
    /// Queue of each connection, by the thread that serves it: the tests run together, and each one only wants its own.
    static QUEUES: Mutex<Vec<(ThreadId, Arc<OutQueue>)>> = Mutex::new(Vec::new());
    pub(crate) fn record(q: &Arc<OutQueue>) {
        let mut queues = QUEUES.lock().unwrap_or_else(|e| e.into_inner());
        queues.push((current().id(), q.clone()));
    }
    pub(crate) fn of(thread: ThreadId) -> Option<Arc<OutQueue>> {
        let queues = QUEUES.lock().unwrap_or_else(|e| e.into_inner());
        let found = queues.iter().find(|(id, _)| *id == thread);
        found.map(|(_, q)| q.clone())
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

#[cfg(test)]
mod failed_write_tests {
    use super::*;

    /// Socket that refuses every write once it has accepted `left` bytes.
    struct Failing {
        stream: TcpStream,
        left: usize,
    }

    impl Write for Failing {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.left == 0 {
                return Err(std::io::Error::other("refused by the test"));
            }
            let n = self.stream.write(&buf[..buf.len().min(self.left)])?;
            self.left -= n;
            Ok(n)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            self.stream.flush()
        }
    }

    /// The write of a response fails after its first bytes: the client, which waits for the rest, is told at once, not
    /// after the idle timeout (here there is none).
    #[test]
    fn a_client_whose_response_is_cut_does_not_wait() {
        let mut cfg = Config::default();
        cfg.engine.shards = 1;
        cfg.limits.idle_timeout_ms = 0;
        let engine = Engine::start(cfg).unwrap();
        let push = PushRequest {
            job_id: 1,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![7; 100_000],
        };
        engine.push(push).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (e, conns) = (engine.clone(), Arc::new(AtomicUsize::new(0)));
        let accepting = std::thread::spawn(move || {
            accept_loop(&e, &conns, None, || {
                let (s, _) = listener.accept()?;
                let stream = s.try_clone()?;
                let failing = Failing { stream, left: 1000 };
                Ok((s, WriteHalf(failing, |w, how| w.stream.shutdown(how)), None))
            })
        });
        let claim = Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 0,
        };
        solid_engine_protocol::write_frame(&mut client, &claim.to_frame(1)).unwrap();
        let delay = Some(Duration::from_secs(10));
        client.set_read_timeout(delay).unwrap();
        let mut received = Vec::new();
        let end = client.read_to_end(&mut received);
        assert_eq!(received.len(), 1000);
        assert!(end.is_ok(), "still waiting for the rest: {end:?}");
        engine.shutdown();
        let _ = TcpStream::connect(client.peer_addr().unwrap());
        accepting.join().unwrap();
    }
}
