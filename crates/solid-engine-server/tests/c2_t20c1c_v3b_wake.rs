//! C1c-V3-B2: M5 — A refuses, B is idle, B receives a `PressureWake`, snapshots, then A progresses.
//! Modes: channel (one thread per shard) and Mailbox (direct reactor, Linux). Test infrastructure (feature
//! `snapshot-fault-injection`): wake suppression, shard blocking, suppression of the Mailbox eventfd.
//! `cargo test --release -p solid-engine-server --features snapshot-fault-injection --test c2_t20c1c_v3b_wake -- --nocapture --test-threads=1`
//! Global environment variables: `--test-threads=1`.
use solid_engine_core::capacity::{push_cost, Diag};
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Engine;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug)]
enum Mode {
    Channel,
    #[cfg(target_os = "linux")]
    Mailbox,
}

fn pk_for(shard: usize) -> Vec<u8> {
    (0..=255u8)
        .map(|n| vec![n])
        .find(|k| shard_for(1, k, 2) == shard)
        .unwrap()
}

fn req(id: u128, shard: usize, payload: usize) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: pk_for(shard),
        payload: vec![1; payload],
    }
}

fn start(root: &std::path::Path, cap: u64, mailbox_capacity: usize) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = 2;
    cfg.engine.mailbox_capacity = mailbox_capacity;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.snapshot_every_records = 0;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(cap)).unwrap()
}

const SET: [(&str, &str); 6] = [
    ("SOLID_ENGINE_WAL_ROTATE_BYTES", "400"),
    ("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", "400"),
    ("SOLID_ENGINE_WAL_CAPACITY_RELEASE", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT", "1"),
    ("SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD", "1"),
];

struct Rig {
    e: Arc<Engine>,
    root: std::path::PathBuf,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.e.shutdown();
        let _ = std::fs::remove_dir_all(&self.root);
        for (k, _) in SET {
            std::env::remove_var(k);
        }
        std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    }
}

impl Rig {
    /// B (shard 1) is filled (30 jobs) then left idle; the global capacity leaves only ~10 Pushes of margin.
    fn boot(tag: &str, mode: Mode, mailbox_capacity: usize) -> Rig {
        for (k, v) in SET {
            std::env::set_var(k, v);
        }
        std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
        let root = std::env::temp_dir().join(format!("se-v3b-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let probe = start(&root, u64::MAX / 2, mailbox_capacity);
        let init = probe.capacity_diag().unwrap().initial;
        probe.shutdown();
        let _ = std::fs::remove_dir_all(&root);
        #[cfg(target_os = "linux")]
        if matches!(mode, Mode::Mailbox) {
            std::env::set_var("SOLID_ENGINE_REACTOR_DIRECT", "1");
        }
        let e = start(&root, init + 40 * push_cost(32), mailbox_capacity);
        #[cfg(target_os = "linux")]
        if matches!(mode, Mode::Mailbox) {
            let live = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (handles, threads) = solid_engine_server::reactor::start(&e, &live, 2, None);
            std::mem::forget((handles, threads, live));
        }
        let _ = mode;
        assert!(
            e.capacity_pressure_active(),
            "pression multi-shards active (flag expérimental)"
        );
        let rig = Rig { e, root };
        for i in 0..30u128 {
            rig.e.push(req(i + 1, 1, 32)).expect("B admis");
        }
        rig.settle();
        rig
    }

    fn diag(&self) -> Diag {
        self.e.capacity_diag().unwrap()
    }

    fn settle(&self) {
        let key = |d: &Diag| {
            (
                d.used,
                d.released_bytes,
                d.pending_sync_bytes,
                d.capacity_snapshots_completed,
            )
        };
        let (mut last, mut stable) = (key(&self.diag()), 0);
        let t = Instant::now();
        while stable < 5 {
            assert!(t.elapsed().as_secs() < 20, "writer jamais stable");
            std::thread::sleep(Duration::from_millis(60));
            let k = key(&self.diag());
            stable = if k == last { stable + 1 } else { 0 };
            last = k;
        }
    }

    /// Size of a Push from A whose deficit is 200 B, covered by B's `reclaimable` alone.
    fn big(&self) -> usize {
        let d = self.diag();
        (d.limit - d.used + 200 - push_cost(0)) as usize
    }

    /// Retries a large Push from A until it is admitted; returns the elapsed delay.
    fn admit_a(&self, big: usize, id0: u128, wait: Duration) -> Option<Duration> {
        let t = Instant::now();
        let mut id = id0;
        while t.elapsed() < wait {
            std::thread::sleep(Duration::from_millis(2));
            if self.e.push(req(id, 0, big)).is_ok() {
                return Some(t.elapsed());
            }
            id += 1;
        }
        None
    }

    fn jobs(&self) -> u64 {
        self.e
            .stats(Some(1))
            .map(|s| s.ready + s.claimed + s.scheduled)
            .unwrap_or(0)
    }
}

fn line(tag: &str, d: &Diag) -> String {
    format!(
        "{tag} : foreign {} wake sent/full/gone/suppr {}/{}/{}/{} appliqués {} périmés {} coalescés {} ; snapshots {} ; libéré {} ; stale {} double {}",
        d.pressure_foreign_requests, d.pressure_wake_sent, d.pressure_wake_full, d.pressure_wake_gone, d.pressure_wake_suppressed,
        d.pressure_wake_applied, d.pressure_wake_stale, d.pressure_coalesced, d.capacity_snapshots_completed, d.released_bytes, d.stale_proof,
        d.double_release_rejected
    )
}

fn safe(d: &Diag) {
    assert_eq!(
        (d.stale_proof, d.double_release_rejected, d.release_rejected),
        (0, 0, 0)
    );
}

fn nominal(mode: Mode) {
    let r = Rig::boot(&format!("nom-{mode:?}"), mode, 64);
    let d0 = r.diag();
    let big = r.big();
    assert!(
        r.e.push(req(1000, 0, big)).is_err(),
        "refusé sur A : déficit de 200 o"
    );
    let t = r.admit_a(big, 1001, Duration::from_secs(15));
    let d = r.diag();
    println!(
        "M5 {mode:?} : admis après {t:?} ; {} ; jobs {}",
        line("nominal", &d),
        r.jobs()
    );
    assert!(t.is_some(), "A doit être admis après le snapshot de B");
    assert!(
        d.pressure_foreign_requests >= 1
            && d.pressure_wake_sent >= 1
            && d.pressure_wake_applied >= 1
    );
    assert_eq!(
        (
            d.pressure_wake_full,
            d.pressure_wake_gone,
            d.pressure_wake_suppressed
        ),
        (0, 0, 0)
    );
    assert!(d.capacity_snapshots_completed >= 1 && d.released_bytes > d0.released_bytes);
    safe(&d);
    assert_eq!(
        r.jobs(),
        31,
        "30 jobs de B + l'unique Push de A : aucun job synthétique"
    );
}

/// Negative control: the wake is not posted; B sleeps with `Wanted` and A is never admitted.
fn negative(mode: Mode) {
    let r = Rig::boot(&format!("neg-{mode:?}"), mode, 64);
    r.e.capacity_controller().unwrap().set_wake_suppressed(true);
    let d0 = r.diag();
    let big = r.big();
    assert!(r.e.push(req(1000, 0, big)).is_err());
    let t = r.admit_a(big, 1001, Duration::from_secs(4));
    let d = r.diag();
    println!("M5 {mode:?} : {} ; admis {t:?}", line("négatif", &d));
    assert!(t.is_none(), "sans réveil, le snapshot de B ne part pas");
    // 4 s window, T1 = 200 ms, T2 = 2 s: at most 3 cycles (0, 2, 4 s), each emitted once then resent once.
    assert!(
        (1..=3).contains(&d.pressure_foreign_requests),
        "cycles bornés : {}",
        d.pressure_foreign_requests
    );
    assert!(
        d.pressure_wake_resent <= d.pressure_foreign_requests,
        "au plus un renvoi par cycle"
    );
    assert_eq!(
        d.pressure_wake_suppressed,
        d.pressure_foreign_requests + d.pressure_wake_resent,
        "émissions = cycles + renvois"
    );
    assert!(
        d.pressure_wanted_timeout < d.pressure_foreign_requests,
        "le dernier cycle reste Wanted, jeton tenu"
    );
    assert_ne!(d.pressure_token, 0);
    assert_eq!(
        d.pressure_token_acquired - d.pressure_token_released,
        1,
        "un seul jeton vivant"
    );
    assert_eq!(
        (
            d.pressure_wake_sent,
            d.pressure_wake_full,
            d.capacity_snapshots_completed
        ),
        (0, 0, 0)
    );
    assert_eq!(d.released_bytes, d0.released_bytes);
}

/// Real `Full`: B is blocked, its queue (capacity 1) already holds a command; the wake is refused by the queue itself.
/// B must nevertheless observe `Wanted` on the next loop iteration and `flush`, once unblocked.
fn real_full(mode: Mode) {
    let r = Rig::boot(&format!("full-{mode:?}"), mode, 1);
    let gate = r.e.stall_shard(1);
    gate.wait_started();
    let filler = {
        let e = r.e.clone();
        std::thread::spawn(move || e.push(req(500, 1, 32)))
    };
    std::thread::sleep(Duration::from_millis(300));
    let d0 = r.diag();
    let big = r.big();
    assert!(r.e.push(req(1000, 0, big)).is_err());
    let d = r.diag();
    println!("M5 {mode:?} : {}", line("Full réel, avant libération", &d));
    assert_eq!(
        (
            d.pressure_foreign_requests,
            d.pressure_wake_full,
            d.pressure_wake_sent,
            d.pressure_wake_suppressed
        ),
        (1, 1, 0, 0),
        "vrai Full, pas une suppression"
    );
    assert_eq!(
        (d.pressure_wake_applied, d.capacity_snapshots_completed),
        (0, 0),
        "B est bloqué"
    );
    gate.release();
    filler.join().unwrap().ok();
    let t = r.admit_a(big, 1001, Duration::from_secs(15));
    let d = r.diag();
    println!(
        "M5 {mode:?} : admis après libération {t:?} ; {}",
        line("Full réel, après", &d)
    );
    assert!(
        t.is_some(),
        "une file pleine n'empêche pas B d'observer Wanted"
    );
    assert!(d.capacity_snapshots_completed >= 1 && d.released_bytes > d0.released_bytes);
    safe(&d);
}

/// 100 refusals while the first cycle stays `Wanted` (B blocked): a single cycle, a single emission.
fn burst(mode: Mode) {
    let r = Rig::boot(&format!("burst-{mode:?}"), mode, 64);
    let gate = r.e.stall_shard(1);
    gate.wait_started();
    let big = r.big();
    let refused = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let hs: Vec<_> = (0..4u128)
        .map(|k| {
            let (e, refused) = (r.e.clone(), refused.clone());
            std::thread::spawn(move || {
                for i in 0..25u128 {
                    if e.push(req(10_000 + k * 100 + i, 0, big)).is_err() {
                        refused.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    let d = r.diag();
    println!(
        "M5 {mode:?} : refus {} ; {}",
        refused.load(std::sync::atomic::Ordering::SeqCst),
        line("rafale", &d)
    );
    assert_eq!(refused.load(std::sync::atomic::Ordering::SeqCst), 100);
    assert_eq!(
        (
            d.pressure_foreign_requests,
            d.pressure_wake_sent,
            d.pressure_wake_full
        ),
        (1, 1, 0),
        "une seule émission"
    );
    assert!(
        d.pressure_coalesced >= 99,
        "les 99 autres refus sont coalescés"
    );
    gate.release();
    let t = r.admit_a(big, 90_000, Duration::from_secs(15));
    let d = r.diag();
    println!(
        "M5 {mode:?} : admis après libération {t:?} ; {}",
        line("rafale, après", &d)
    );
    assert!(t.is_some());
    assert_eq!(
        (
            d.pressure_foreign_requests,
            d.pressure_wake_sent,
            d.capacity_snapshots_completed
        ),
        (1, 1, 1),
        "un seul cycle, un seul snapshot"
    );
    safe(&d);
    assert_eq!(
        d.pressure_wake_stale, 0,
        "le réveil appartient au cycle courant"
    );
}

#[test]
fn m5_channel_nominal() {
    nominal(Mode::Channel);
}
#[test]
fn m5_channel_negative_control() {
    negative(Mode::Channel);
}
#[test]
fn m5_channel_real_full() {
    real_full(Mode::Channel);
}
#[test]
fn m5_channel_burst_100_refusals_one_cycle() {
    burst(Mode::Channel);
}

#[cfg(target_os = "linux")]
#[test]
fn m5_mailbox_nominal() {
    nominal(Mode::Mailbox);
}
#[cfg(target_os = "linux")]
#[test]
fn m5_mailbox_real_full() {
    real_full(Mode::Mailbox);
}
#[cfg(target_os = "linux")]
#[test]
fn m5_mailbox_burst_100_refusals_one_cycle() {
    burst(Mode::Mailbox);
}

/// Mailbox: the wake goes through the eventfd. Without the eventfd (command deposited, reactor not notified) shard B only reacts to the
/// reactor's polling (≤ 100 ms); with it, the reaction is immediate. Measured distribution, not a binary check.
#[cfg(target_os = "linux")]
#[test]
fn m5_mailbox_wake_fd_is_what_wakes_the_reactor() {
    let run = |fd_off: bool, tag: &str| -> Vec<u128> {
        (0..10)
            .map(|i| {
                let r = Rig::boot(&format!("fd-{tag}-{i}"), Mode::Mailbox, 64);
                r.e.suppress_mailbox_wake_fd(1, fd_off);
                let big = r.big();
                assert!(r.e.push(req(1000, 0, big)).is_err());
                let t = r
                    .admit_a(big, 1001, Duration::from_secs(15))
                    .expect("A admis");
                let d = r.diag();
                assert_eq!(
                    (
                        d.pressure_wake_sent,
                        d.pressure_wake_applied,
                        d.capacity_snapshots_completed
                    ),
                    (1, 1, 1)
                );
                t.as_millis()
            })
            .collect()
    };
    let mut with = run(false, "on");
    let mut without = run(true, "off");
    with.sort();
    without.sort();
    println!("M5 wake_fd : avec eventfd (ms) {with:?} ; sans eventfd (sondage 100 ms) {without:?}");
    assert!(
        with[4] < without[4],
        "la médiane avec eventfd doit être plus basse"
    );
}
