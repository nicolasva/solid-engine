//! Level C — C-2.3 (supplement): conservation of responsibilities and credits, end-to-end `SendError`,
//! panicking/reentrant callbacks in the writer. In-process engine (`push_async` API), capacity active.
//! `cargo test -p solid-engine-server --features levelc-fault,snapshot-fault-injection --test levelc_c23b -- --test-threads=1 --nocapture`
//! Oracles: responses received by callback (exactly one per request), exact counters of the capacity controller
//! (`Diag`: frozen/refunded/rotation_consumed/…), engine counters (`SEND_ERROR_RECOVERED`, `WRITER_LATE_ORPHANS`).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::engine::{fault, WRITER_CALLBACK_PANICS, WRITER_LATE_ORPHANS};
use solid_engine_server::Engine;
use solid_engine_storage::levelc::{self, Kind, Op, Phase, Rule};
use solid_engine_storage::{HOLD_SYNC, SYNC_BLOCKED};
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MARGIN: u64 = 8;

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-c23b-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn req(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![1; 32],
    }
}

fn start(root: &std::path::Path, mode: Durability) -> Arc<Engine> {
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(root.to_string_lossy().into());
    cfg.jobs.retry.jitter = 0.0;
    Engine::start_with_capacity(cfg, Some(1 << 30)).unwrap()
}

type Log = Arc<Mutex<Vec<(u128, std::result::Result<(), String>)>>>;

fn submit(e: &Engine, log: &Log, id: u128) {
    let l = log.clone();
    e.push_async(req(id), move |r| {
        l.lock()
            .unwrap()
            .push((id, r.map(|_| ()).map_err(|e| e.message)))
    });
}

fn count(log: &Log, id: u128) -> usize {
    log.lock().unwrap().iter().filter(|(i, _)| *i == id).count()
}

fn wait_for(log: &Log, ids: &[u128], max: Duration) {
    let t = Instant::now();
    while t.elapsed() < max && !ids.iter().all(|i| count(log, *i) >= 1) {
        std::thread::sleep(Duration::from_millis(2));
    }
    // duplicate observation window
    std::thread::sleep(Duration::from_millis(300));
}

fn result_of(log: &Log, id: u128) -> Option<std::result::Result<(), String>> {
    log.lock()
        .unwrap()
        .iter()
        .find(|(i, _)| *i == id)
        .map(|(_, r)| r.clone())
}

#[derive(Clone, Copy, Debug)]
struct Cap {
    frozen: u64,
    resolved: u64,
    bad: u64,
}

fn cap(e: &Engine) -> Cap {
    let d = e.capacity_diag().expect("contrôleur actif");
    Cap {
        frozen: d.frozen_margin,
        resolved: d.refunded_margin + d.rotation_consumed,
        bad: d.double_release_rejected + d.illegal_transition + d.release_rejected,
    }
}

fn settle(e: &Engine) -> Cap {
    let (mut last, mut stable) = (cap(e), 0);
    let t = Instant::now();
    while stable < 4 && t.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(60));
        let c = cap(e);
        stable = if (c.frozen, c.resolved) == (last.frozen, last.resolved) {
            stable + 1
        } else {
            0
        };
        last = c;
    }
    last
}

fn stop(e: Arc<Engine>) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        e.shutdown();
        drop(e);
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(15)).is_ok()
}

#[derive(Clone, Copy, Debug)]
enum F {
    None,
    AppendBefore,
    AppendPartial,
    AppendFull,
    SyncAfterFull,
    AfterSyncOk,
    SendError,
}

/// Credits: each admitted Push funds 8 B of margin, resolved exactly once (refunded/consumed if the append is
/// proven, frozen otherwise). No refund without proof; never more resolutions than admissions.
fn credit_case(mode: Durability, f: F) -> bool {
    let name = format!("{mode:?}_{f:?}");
    let root = dir(&name);
    levelc::reset();
    fault::WRITER_PANIC_AFTER_SYNC_OK.store(false, SeqCst);
    fault::KILL_WRITER_BEFORE_SEND.store(false, SeqCst);
    let e = start(&root, mode);
    let log: Log = Default::default();
    for i in 1..=6u128 {
        submit(&e, &log, i);
    }
    wait_for(&log, &(1..=6).collect::<Vec<_>>(), Duration::from_secs(8));
    let pre_ok = (1..=6u128).all(|i| count(&log, i) == 1 && result_of(&log, i) == Some(Ok(())));
    let c0 = settle(&e);
    let (se0, late0) = (
        fault::SEND_ERROR_RECOVERED.load(SeqCst),
        WRITER_LATE_ORPHANS.load(SeqCst),
    );
    match f {
        F::None => {}
        F::AppendBefore => levelc::arm(Rule::new(0, Op::Append, 1, Kind::Panic, Phase::Before)),
        F::AppendPartial => {
            levelc::arm(Rule::new(0, Op::Append, 1, Kind::Panic, Phase::Partial(40)))
        }
        F::AppendFull => levelc::arm(Rule::new(0, Op::Append, 1, Kind::Panic, Phase::AfterFull)),
        F::SyncAfterFull => levelc::arm(Rule::new(0, Op::Sync, 1, Kind::Panic, Phase::AfterFull)),
        F::AfterSyncOk => fault::WRITER_PANIC_AFTER_SYNC_OK.store(true, SeqCst),
        F::SendError => fault::KILL_WRITER_BEFORE_SEND.store(true, SeqCst),
    }
    submit(&e, &log, 50);
    wait_for(&log, &[50], Duration::from_secs(8));
    for i in 60..63u128 {
        submit(&e, &log, i);
    }
    wait_for(&log, &[60, 61, 62], Duration::from_secs(5));
    let c1 = settle(&e);
    let victim = result_of(&log, 50);
    let once = (50..=50u128).chain(60..63).all(|i| count(&log, i) == 1);
    let (se, late) = (
        fault::SEND_ERROR_RECOVERED.load(SeqCst) - se0,
        WRITER_LATE_ORPHANS.load(SeqCst) - late0,
    );
    let fired = match f {
        F::None => true,
        F::AppendBefore | F::AppendPartial | F::AppendFull => levelc::fired(0, Op::Append),
        F::SyncAfterFull => levelc::fired(0, Op::Sync),
        F::AfterSyncOk => !fault::WRITER_PANIC_AFTER_SYNC_OK.load(SeqCst),
        F::SendError => !fault::KILL_WRITER_BEFORE_SEND.load(SeqCst) && se == 1,
    };
    let clean = stop(e);
    levelc::reset();
    let unknown = |r: &Option<std::result::Result<(), String>>| matches!(r, Some(Err(m)) if m.contains("outcome unknown"));
    let (d_frozen, d_resolved) = (c1.frozen - c0.frozen, c1.resolved - c0.resolved);
    let victim_ok = match (mode, f) {
        (_, F::None) | (_, F::AfterSyncOk) => victim == Some(Ok(())),
        // The shard does not wait for the writer. If the writer has already failed when the shard answers, the answer tells it.
        (Durability::Balanced, _) => match &victim {
            Some(Ok(())) => true,
            Some(Err(m)) => m.starts_with("WAL failure: "),
            None => false,
        },
        (_, F::SendError) => {
            matches!(&victim, Some(Err(m)) if m.contains("stopped before receipt") && m.contains("outcome unknown"))
        }
        _ => unknown(&victim),
    };
    let credit_ok = c0.frozen == 0
        && c0.resolved == 6 * MARGIN
        && c1.bad == 0
        && match f {
            // Each admitted margin is resolved exactly once: 6 + victim + 3 followers applied by the shard.
            F::None => {
                d_frozen == 0 && d_resolved == 4 * MARGIN && c1.frozen + c1.resolved == 10 * MARGIN
            }
            // The writer has recorded its failure when the followers arrive: the shard refuses them, only the victim is admitted.
            F::SendError
            | F::AppendBefore
            | F::AppendPartial
            | F::AppendFull
            | F::SyncAfterFull => {
                d_resolved == 0 && d_frozen == MARGIN && c1.frozen + c1.resolved == 7 * MARGIN
            }
            // Append proof obtained for the victim: refunded.
            F::AfterSyncOk => {
                d_resolved == MARGIN && d_frozen == 0 && c1.frozen + c1.resolved == 7 * MARGIN
            }
        };
    // `SendError`: recovered by the shard (one pass), never by the late fallback.
    let path_ok = match f {
        F::SendError => se == 1 && late == 0,
        _ => se == 0,
    };
    let ok = fired && pre_ok && once && victim_ok && credit_ok && path_ok && clean;
    println!(
        "RESULT c23b credit {name} precondition_faute={fired} anciennes_ok={pre_ok} victime={victim:?} reponses_uniques={once} \
         d_gele={d_frozen} d_resolu={d_resolved} gele_total={} resolu_total={} anomalies_ledger={} send_error_recupere={se} repli_tardif={late} arret_propre={clean} conforme={ok}",
        c1.frozen, c1.resolved, c1.bad
    );
    let _ = std::fs::remove_dir_all(&root);
    ok
}

#[test]
fn c23b_credit_conservation() {
    use Durability::*;
    let mut all = true;
    for f in [
        F::None,
        F::AppendBefore,
        F::AppendPartial,
        F::AppendFull,
        F::SyncAfterFull,
        F::AfterSyncOk,
        F::SendError,
    ] {
        all &= credit_case(Strict, f);
    }
    for f in [F::None, F::AppendBefore, F::AppendPartial, F::AppendFull] {
        all &= credit_case(Balanced, f);
    }
    assert!(all);
}

/// W-C-WD-6/7: one batch held at sync and several batches queued; writer panic on release.
/// A single "outcome unknown" response per request; no margin refunded without proof.
#[test]
fn c23b_multiple_pending_lots() {
    let root = dir("lots");
    levelc::reset();
    let e = start(&root, Durability::Strict);
    let log: Log = Default::default();
    for i in 1..=4u128 {
        submit(&e, &log, i);
    }
    wait_for(&log, &[1, 2, 3, 4], Duration::from_secs(8));
    let c0 = settle(&e);
    HOLD_SYNC.store(1, SeqCst);
    levelc::arm(Rule::new(0, Op::Sync, 1, Kind::Panic, Phase::Before));
    submit(&e, &log, 10);
    let t = Instant::now();
    while SYNC_BLOCKED.load(SeqCst) & 1 == 0 && t.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(1));
    }
    let blocked = SYNC_BLOCKED.load(SeqCst) & 1 != 0;
    let ids: Vec<u128> = (11..17).collect();
    for i in &ids {
        submit(&e, &log, *i);
        std::thread::sleep(Duration::from_millis(15));
    }
    let early = std::iter::once(10u128)
        .chain(ids.iter().copied())
        .any(|i| count(&log, i) > 0);
    HOLD_SYNC.store(0, SeqCst);
    let all: Vec<u128> = std::iter::once(10u128).chain(ids.iter().copied()).collect();
    wait_for(&log, &all, Duration::from_secs(8));
    let c1 = settle(&e);
    let fired = levelc::fired(0, Op::Sync);
    let once = all.iter().all(|i| count(&log, *i) == 1);
    let unknown = all.iter().all(|i| matches!(result_of(&log, *i), Some(Err(m)) if m.contains("outcome unknown") || m.contains("WAL failure")));
    let late = WRITER_LATE_ORPHANS.load(SeqCst);
    let clean = stop(e);
    levelc::reset();
    let ok = blocked
        && !early
        && fired
        && once
        && unknown
        && c1.bad == 0
        && c1.resolved == c0.resolved
        && c1.frozen >= c0.frozen + MARGIN
        && c1.frozen + c1.resolved <= 4 * MARGIN + 7 * MARGIN
        && clean;
    println!(
        "RESULT c23b multiple_lots barriere={blocked} reponses_avant_liberation={early} faute={fired} reponses_uniques={once} toutes_unknown_ou_echec={unknown} \
         d_gele={} d_resolu={} anomalies_ledger={} repli_tardif_cumule={late} arret_propre={clean} conforme={ok}",
        c1.frozen - c0.frozen,
        c1.resolved - c0.resolved,
        c1.bad
    );
    let _ = std::fs::remove_dir_all(&root);
    assert!(ok);
}

/// W-C-WD-8/9 end to end (healthy Strict): a panicking callback (whose payload has a panicking Drop) and a callback
/// reentrant in the same batch as the others. Each callback is called once, the writer survives, no credit frozen.
#[test]
fn c23b_callbacks_panicking_and_reentrant() {
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("payload drop boom");
        }
    }
    let root = dir("cb");
    levelc::reset();
    let e = start(&root, Durability::Strict);
    let log: Log = Default::default();
    let p0 = WRITER_CALLBACK_PANICS.load(SeqCst);
    let nested = Arc::new(Mutex::new(0usize));
    for i in 1..=3u128 {
        submit(&e, &log, i);
    }
    {
        let l = log.clone();
        e.push_async(req(4), move |_| {
            l.lock().unwrap().push((4, Ok(())));
            std::panic::panic_any(Bomb);
        });
        let l = log.clone();
        e.push_async(req(5), move |_| {
            l.lock().unwrap().push((5, Ok(())));
            panic!("callback boom");
        });
        let (l, e2, n) = (log.clone(), e.clone(), nested.clone());
        e.push_async(req(6), move |_| {
            l.lock().unwrap().push((6, Ok(())));
            // reentrancy: a new send from the callback executed by the writer
            let (l2, n2) = (l.clone(), n.clone());
            e2.push_async(req(7), move |r| {
                *n2.lock().unwrap() += 1;
                l2.lock()
                    .unwrap()
                    .push((7, r.map(|_| ()).map_err(|e| e.message)));
            });
        });
    }
    for i in 8..=10u128 {
        submit(&e, &log, i);
    }
    let ids: Vec<u128> = (1..=10).collect();
    wait_for(&log, &ids, Duration::from_secs(8));
    let once = ids.iter().all(|i| count(&log, *i) == 1);
    let all_ok = ids.iter().all(|i| result_of(&log, *i) == Some(Ok(())));
    let panics = WRITER_CALLBACK_PANICS.load(SeqCst) - p0;
    let later = {
        submit(&e, &log, 20);
        wait_for(&log, &[20], Duration::from_secs(5));
        result_of(&log, 20) == Some(Ok(())) && count(&log, 20) == 1
    };
    let c = settle(&e);
    let clean = stop(e);
    let ok = once && all_ok && panics == 2 && later && c.frozen == 0 && c.bad == 0 && clean;
    println!("RESULT c23b callbacks appels_uniques={once} tous_ok={all_ok} paniques_isolees={panics} writer_survit={later} gele={} anomalies_ledger={} reentrant_execute={} arret_propre={clean} conforme={ok}", c.frozen, c.bad, *nested.lock().unwrap());
    let _ = std::fs::remove_dir_all(&root);
    assert!(ok);
}
