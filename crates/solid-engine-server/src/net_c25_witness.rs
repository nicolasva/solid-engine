//! C2.5-b: reference witnesses for the classic path (F-1, F-3). Test only, no behavior changed.
//! Reader and writer are controlled doubles: no network, event ordering fixed by barriers.
//! `cargo test --release -p solid-engine-server --lib c25_witness -- --nocapture --test-threads=1`
use super::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::time::Instant;

struct ChanReader {
    rx: Receiver<Vec<u8>>,
    buf: Vec<u8>,
    pos: usize,
    reads: Arc<AtomicUsize>,
    blocked: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

impl Read for ChanReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.pos >= self.buf.len() {
            self.blocked.store(true, Ordering::SeqCst);
            match self.rx.recv() {
                Ok(v) => {
                    self.blocked.store(false, Ordering::SeqCst);
                    self.buf = v;
                    self.pos = 0;
                }
                Err(_) => return Ok(0),
            }
        }
        let n = out.len().min(self.buf.len() - self.pos);
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

impl Drop for ChanReader {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[derive(Default)]
struct WState {
    log: Mutex<Vec<u8>>,
    fail: AtomicBool,
    attempts: AtomicUsize,
    dropped: AtomicBool,
}

struct SinkWriter(Arc<WState>);

impl Write for SinkWriter {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.attempts.fetch_add(1, Ordering::SeqCst);
        if self.0.fail.load(Ordering::SeqCst) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "c25 witness: write failure",
            ));
        }
        self.0.log.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for SinkWriter {
    fn drop(&mut self) {
        self.0.dropped.store(true, Ordering::SeqCst);
    }
}

fn wait_until(what: &str, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "barrière non atteinte : {what}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn frame_bytes(req: &Request, rid: u64) -> Vec<u8> {
    let mut v = Vec::new();
    write_frame(&mut v, &req.to_frame(rid)).unwrap();
    v
}

fn push_req(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1],
    })
}

struct Rig {
    engine: Arc<Engine>,
    tx: Option<Sender<Vec<u8>>>,
    w: Arc<WState>,
    reads: Arc<AtomicUsize>,
    blocked: Arc<AtomicBool>,
    r_dropped: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

fn rig() -> Rig {
    // D572: other tests in the process export SOLID_ENGINE_REACTOR_DIRECT=1 without removing it; this witness requires the classic engine.
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    let engine = Engine::start(cfg).unwrap();
    let (tx, rx) = channel();
    let (reads, blocked, r_dropped) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let reader = ChanReader {
        rx,
        buf: Vec::new(),
        pos: 0,
        reads: reads.clone(),
        blocked: blocked.clone(),
        dropped: r_dropped.clone(),
    };
    let w = Arc::new(WState::default());
    let writer = SinkWriter(w.clone());
    let e = engine.clone();
    let handle = std::thread::spawn(move || serve_connection(e, reader, writer, None, None));
    Rig {
        engine,
        tx: Some(tx),
        w,
        reads,
        blocked,
        r_dropped,
        handle: Some(handle),
    }
}

impl Rig {
    fn feed(&self, req: &Request, rid: u64) {
        self.tx
            .as_ref()
            .unwrap()
            .send(frame_bytes(req, rid))
            .unwrap();
    }
    fn wait_reader_blocked_after(&self, reads: usize) {
        wait_until("lecteur bloqué en lecture", || {
            self.reads.load(Ordering::SeqCst) >= reads && self.blocked.load(Ordering::SeqCst)
        });
    }
    fn frames(&self) -> Vec<(u64, Response)> {
        let log = self.w.log.lock().unwrap().clone();
        let mut c = std::io::Cursor::new(log);
        let mut out = Vec::new();
        while let Ok(f) = read_frame(&mut c, 1 << 20) {
            out.push((f.request_id, Response::decode(f.msg_type, &f.body).unwrap()));
        }
        out
    }
}

/// F-3: the writer fails while the reader is blocked on a read; is a command arriving afterwards admitted?
#[test]
fn c25_f3_mutation_admitted_after_writer_termination() {
    let rig = rig();
    // The reader passed `wait_room` and is blocked on a read: the waiting claim does not respond while no job exists.
    rig.feed(
        &Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 20_000,
        },
        1,
    );
    rig.wait_reader_blocked_after(2);
    // Controlled writer failure: the only upcoming write is the claim response, triggered outside the reader.
    rig.w.fail.store(true, Ordering::SeqCst);
    rig.engine
        .push(PushRequest {
            job_id: 1,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        })
        .unwrap();
    wait_until("writer terminé (doublure détruite)", || {
        rig.w.dropped.load(Ordering::SeqCst)
    });
    let reader_still_waiting = !rig.r_dropped.load(Ordering::SeqCst);
    // New mutation, admitted by the reader alone after the writer has terminated.
    rig.feed(&push_req(2), 2);
    wait_until("lecteur terminé", || rig.r_dropped.load(Ordering::SeqCst));
    let executed = rig.engine.get(2).is_ok();
    let claimed_1 = rig.engine.get(1).map(|v| v.state as u8).ok();
    println!("C25-F3 reader_blocked_when_writer_died={reader_still_waiting} mutation2_executed_after_writer_end={executed} job1_state={claimed_1:?} write_attempts={} frames_delivered={}", rig.w.attempts.load(Ordering::SeqCst), rig.frames().len());
    assert!(
        reader_still_waiting,
        "précondition : lecteur bloqué quand le writer est mort"
    );
    assert!(
        executed,
        "F-3 non manifesté : la mutation après terminaison du writer n'a pas été exécutée"
    );
    rig.engine.shutdown();
}

/// F-1: the disconnect is fully processed (the connection handler has returned) before the push;
/// is the job still reserved by the wait that stayed alive, and its response written to the dead connection?
#[test]
#[ignore = "compteur global CANCEL_ACCEPTED : exécuter seul via scripts/run_isolated_lib_tests.sh (G3-b2-R1, D1209/D1244)"]
fn c25_f1_wait_survives_connection_handler() {
    // A wait that has not begun yet, or that looks at the cancellation at this very moment, may end before the handler is observed: such a run
    // checks the same rules but is not the case of this test, which must be met at least once.
    let alive = (0..20).any(|n| c25_f1_run(Duration::from_millis(10 * n)));
    assert!(alive, "aucune attente vivante après la fin du gestionnaire");
}

/// Tells if the wait was still alive when the connection handler had returned. `pause`: time given to the wait before the disconnect.
fn c25_f1_run(pause: Duration) -> bool {
    let mut rig = rig();
    rig.feed(
        &Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 300,
            wait_ms: 20_000,
        },
        7,
    );
    rig.wait_reader_blocked_after(2);
    std::thread::sleep(pause);
    let accepted_before = solid_engine_server_cancel_total();
    rig.tx.take(); // client-side EOF
    rig.handle.take().unwrap().join().unwrap(); // barrier: connection handler finished
    assert!(rig.r_dropped.load(Ordering::SeqCst));
    let writer_alive = !rig.w.dropped.load(Ordering::SeqCst);
    // C3: the close was observed (handler joined) and the cancellation is arbitrated by the shard before any reservation.
    rig.engine
        .push(PushRequest {
            job_id: 41,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        })
        .unwrap();
    // The wait thread releases on cancellation (poll ≤ 100 ms): we wait for its capacity to be released, not for a delay.
    wait_until("attente annulée libérée", || {
        crate::engine::wait_threads_in_use() == 0
    });
    let state_after = rig.engine.get(41).map(|v| v.state as u8).ok();
    let attempts = rig.engine.get(41).map(|v| v.attempts).unwrap();
    println!("C25-F1-C3 writer_alive_after_handler_end={writer_alive} job41_state_after_push={state_after:?}(0=Ready) attempts={attempts} frames_written={} cancel_accepted_delta={}", rig.frames().len(), solid_engine_server_cancel_total() - accepted_before);
    assert_eq!(
        attempts, 0,
        "aucune réservation après acceptation de l'annulation"
    );
    assert_eq!(state_after, Some(0));
    assert!(
        rig.frames()
            .iter()
            .all(|(_, r)| !matches!(r, Response::Claim(Some(_)))),
        "aucun job livré vers la connexion morte"
    );
    assert_eq!(
        solid_engine_server_cancel_total() - accepted_before,
        1,
        "une annulation acceptée"
    );
    rig.engine.shutdown();
    writer_alive
}

/// F-6 on the Dispatch side (reactor): `claim_many_async` is the path whose result feeds the credit refund
/// `credits.fetch_add(rwant - jobs.len())` (reactor.rs:1376). The reactor shutdown (Linux) is NOT executed here:
/// we apply the engine's formula to the result actually observed, and re-read the journaled reservations after restart.
#[cfg(feature = "wal-fault-injection")]
mod dispatch_refund {
    use super::*;
    use solid_engine_core::config::Durability;
    use solid_engine_storage::{HOLD_SYNC, INJECT_IO_ERROR, SYNC_BLOCKED};

    fn cfg(shards: usize, dir: &std::path::Path) -> Config {
        // D572: other tests in the process export SOLID_ENGINE_REACTOR_DIRECT=1 without removing it; this witness requires the classic engine.
        std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
        let mut cfg = Config::default();
        cfg.engine.shards = shards;
        cfg.storage.durability = Durability::Strict;
        cfg.storage.sync_interval_ms = 5;
        cfg.storage.snapshot_every_records = 0;
        cfg.storage.data_dir = Some(dir.to_string_lossy().into());
        cfg.jobs.retry.jitter = 0.0;
        cfg
    }

    fn pk_for(shard: usize, shards: usize) -> Vec<u8> {
        (0..=255u8)
            .map(|n| vec![n])
            .find(|k| solid_engine_core::shard_for(1, k, shards) == shard)
            .unwrap()
    }

    fn push(e: &Engine, id: u128, shard: usize, shards: usize) {
        e.push(solid_engine_core::PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: pk_for(shard, shards),
            payload: vec![1; 8],
        })
        .unwrap();
    }

    fn wait_until(what: &str, f: impl Fn() -> bool) {
        let t = Instant::now();
        while !f() {
            assert!(
                t.elapsed() < std::time::Duration::from_secs(10),
                "barrière non atteinte : {what}"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    fn attempts_after_restart(dir: &std::path::Path, shards: usize, ids: &[u128]) -> usize {
        let e = Engine::start(cfg(shards, dir)).unwrap();
        let n = ids
            .iter()
            .filter(|i| e.get(**i).unwrap().attempts > 0)
            .count();
        e.shutdown();
        n
    }

    fn dir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("se-c25b-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn c25_f6_dispatch_refund_after_unknown_single() {
        let d = dir("d1");
        let e = Engine::start(cfg(2, &d)).unwrap();
        for i in 1..=3u128 {
            push(&e, i, 0, 2);
        }
        INJECT_IO_ERROR.store(false, Ordering::SeqCst);
        HOLD_SYNC.store(1, Ordering::SeqCst);
        let (tx, rx) = channel();
        e.claim_many_async(1, 600_000, 3, 1, move |r, unproven| {
            let _ = tx.send((r, unproven));
        });
        wait_until("fsync shard 0 retenu", || {
            SYNC_BLOCKED.load(Ordering::SeqCst) & 1 != 0
        });
        INJECT_IO_ERROR.store(true, Ordering::SeqCst);
        HOLD_SYNC.store(0, Ordering::SeqCst);
        let (r, unproven) = rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        INJECT_IO_ERROR.store(false, Ordering::SeqCst);
        let (jobs, is_err) = match &r {
            Ok(j) => (j.len(), false),
            Err(_) => (0, true),
        };
        let rwant = 3usize;
        e.shutdown();
        let reserved = attempts_after_restart(&d, 2, &[1, 2, 3]);
        // After C2.5-c2: refund = rwant - jobs - unproven; E = 0 at the end of the sweep.
        assert!(
            jobs + unproven <= rwant,
            "précondition R3 : jobs {jobs} + non prouvés {unproven} > engagés {rwant}"
        );
        let refund = rwant - jobs - unproven;
        println!("C25-F6-D1 result_is_err={is_err} jobs_returned={jobs} non_prouves={unproven} restitution_c2={refund} ancienne_formule={} reservations_journalisees={reserved}", rwant - jobs);
        assert!(is_err && reserved > 0);
        assert!(refund + reserved <= rwant, "restitution injustifiée : crédits restitués {refund} + réservations réelles {reserved} > engagés {rwant}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn c25_f6_dispatch_refund_after_unknown_prefix() {
        let d = dir("d2");
        let e = Engine::start(cfg(3, &d)).unwrap();
        for i in 1..=4u128 {
            push(&e, i, 0, 3);
        }
        for i in 11..=16u128 {
            push(&e, i, 1, 3);
        }
        INJECT_IO_ERROR.store(false, Ordering::SeqCst);
        HOLD_SYNC.store(0b11, Ordering::SeqCst);
        let (tx, rx) = channel();
        e.claim_many_async(1, 600_000, 10, 2, move |r, unproven| {
            let _ = tx.send((r, unproven));
        });
        wait_until("premier shard retenu", || {
            SYNC_BLOCKED.load(Ordering::SeqCst) & 0b11 != 0
        });
        let first = (SYNC_BLOCKED.load(Ordering::SeqCst) & 0b11).trailing_zeros() as usize;
        let second = 1 - first;
        HOLD_SYNC.store(1 << second, Ordering::SeqCst);
        wait_until("second shard retenu", || {
            SYNC_BLOCKED.load(Ordering::SeqCst) & (1 << second) != 0
        });
        INJECT_IO_ERROR.store(true, Ordering::SeqCst);
        HOLD_SYNC.store(0, Ordering::SeqCst);
        let (r, unproven) = rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        INJECT_IO_ERROR.store(false, Ordering::SeqCst);
        let (jobs, is_err) = match &r {
            Ok(j) => (j.len(), false),
            Err(_) => (0, true),
        };
        let rwant = 10usize;
        e.shutdown();
        let all: Vec<u128> = (1..=4).chain(11..=16).collect();
        let reserved = attempts_after_restart(&d, 3, &all);
        assert!(
            jobs + unproven <= rwant,
            "précondition R3 : jobs {jobs} + non prouvés {unproven} > engagés {rwant}"
        );
        let refund = rwant - jobs - unproven;
        println!("C25-F6-D2 first_shard={first} result_is_err={is_err} jobs_returned={jobs} non_prouves={unproven} restitution_c2={refund} ancienne_formule={} reservations_journalisees={reserved}", rwant - jobs);
        assert!(
            !is_err && reserved > jobs,
            "témoin : des réservations masquées existent"
        );
        assert!(refund + reserved <= rwant, "restitution injustifiée : crédits restitués {refund} + réservations réelles {reserved} > engagés {rwant}");
        let _ = std::fs::remove_dir_all(&d);
    }
}

fn solid_engine_server_cancel_total() -> u64 {
    crate::engine::cancel_accepted_total()
}
