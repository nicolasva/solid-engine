//! G3-c / T4 (D1594-D1596): bounded trace of the shutdown defect (R-G3B2-SHUTDOWN-DELIVERY-1 / -ABSENT-1) on NEW identities.
//! No engine modification (D1618): only the stamps of the existing test journal (`spsc_hooks`) and the durable state after restart are observed.
//! Observable D1595 steps: publication, consumption, application, authorization (journal); send/response (client); durable presence (restart).
//! Steps NOT observable without engine instrumentation: reception/decoding, admission, responsibility acquisition, delivery, closure, physical release.
//! Budget: `G3C_T4_BUDGET_SECS` (default 1200). Stops at the first "no response and absent" manifestation. No NotExecuted deduction from the absence of a response.
#![cfg(target_os = "linux")]
mod g3b2_tcp_common;
use g3b2_tcp_common as c;
use solid_engine_core::config::Durability;
use solid_engine_core::*;
use solid_engine_protocol::{write_frame, Request, Response};
use solid_engine_server::engine::spsc_hooks as h;
use solid_engine_storage::HOLD_SYNC;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const CONNS: usize = 8;

#[derive(Clone, Copy, Debug)]
struct Variant {
    mode: Durability,
    hold: bool,
    per_conn: u128,
    pre_ms: u64,
    rel_ms: u64,
}

fn key_for(shard: usize, shards: usize, ch: u16) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for(ch, k, shards) == shard)
        .unwrap()
}

/// Returns (violations, characterized absences, trace lines).
fn iteration(var: Variant, it: u64) -> (Vec<String>, BTreeMap<String, usize>, Vec<String>) {
    let _g = c::serial();
    let d = std::env::temp_dir().join(format!("g3c-t4-{}-{}-{it}", std::process::id(), now_ms()));
    let server = c::start(2, var.mode, Some(&d));
    let keys = [key_for(0, 2, 1), key_for(1, 2, 1)];
    let base = 5_000_000u128 * (it as u128 + 1);
    let sent: Arc<Mutex<HashMap<u128, u64>>> = Arc::new(Mutex::new(HashMap::new()));
    let mut conns: Vec<c::Conn> = (0..CONNS).map(|_| c::Conn::new(&server)).collect();
    if var.hold {
        HOLD_SYNC.store(3, SeqCst);
    }
    let t0 = h::tick();
    let senders: Vec<_> = conns
        .iter()
        .enumerate()
        .map(|(p, cn)| {
            let mut tx = cn.s.try_clone().unwrap();
            tx.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
            let (key, sent) = (keys[p % 2].clone(), sent.clone());
            std::thread::spawn(move || {
                for i in 0..var.per_conn {
                    let id = base + 10_000 * p as u128 + i;
                    let ts = h::tick();
                    if write_frame(
                        &mut tx,
                        &Request::PushJob(c::pr(id, 1, &key)).to_frame(100 + i as u64),
                    )
                    .is_err()
                    {
                        break;
                    }
                    sent.lock().unwrap().insert(id, ts);
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(var.pre_ms));
    let rel = std::thread::spawn(move || {
        if var.hold {
            std::thread::sleep(Duration::from_millis(var.rel_ms));
            HOLD_SYNC.store(0, SeqCst);
        }
    });
    server.shutdown();
    rel.join().unwrap();
    HOLD_SYNC.store(0, SeqCst);
    for s in senders {
        s.join().unwrap();
    }
    let mut resp: HashMap<u128, (Response, u64)> = HashMap::new();
    for (p, cn) in conns.iter_mut().enumerate() {
        while let Some((rid, r, t)) = cn.recv(Duration::from_millis(400)) {
            resp.insert(base + 10_000 * p as u128 + (rid as u128 - 100), (r, t));
        }
    }
    drop(conns);
    let evs = h::events(); // before the restart: `start` empties the journal
    let sent = sent.lock().unwrap().clone();

    let server = c::start(2, var.mode, Some(&d));
    let mut v = c::Conn::new(&server);
    let mut viol = Vec::new();
    let mut trace = Vec::new();
    let (mut n_ok, mut n_err, mut n_none, mut n_none_present, mut n_none_absent) =
        (0usize, 0usize, 0usize, 0usize, 0usize);
    let mut table: BTreeMap<String, usize> = BTreeMap::new();
    for (&id, &ts) in &sent {
        let present = match v.admitted(1, &Request::GetJob { job_id: id }).0 {
            Response::Job(_) => true,
            Response::Error(e) if e.code == ErrorCode::NotFound => false,
            other => panic!("lecture du job {id} : {other:?}"),
        };
        let st = |s: u8| {
            evs.iter()
                .any(|e| e.kind == c::K_PUSH && e.id == id && e.seq > t0 && e.stage == s)
        };
        let (publ, con, app, aut, full) = (
            st(c::STAGE_PUB_LANE) || st(c::STAGE_PUB_MAILBOX),
            st(c::STAGE_CONSUME),
            st(c::STAGE_APPLY),
            st(c::STAGE_AUTH),
            st(h::STAGE_FULL),
        );
        let reached = if aut {
            "4_autorisé"
        } else if app {
            "3_appliqué"
        } else if con {
            "2_consommé"
        } else if publ {
            "1_publié"
        } else if full {
            "0_refus_lane_pleine"
        } else {
            "0_aucun_événement_serveur"
        };
        let issue = match resp.get(&id) {
            Some((Response::Push(_), _)) => "réponse_succès",
            Some(_) => "réponse_erreur",
            None if present => "sans_réponse_présent",
            None => "sans_réponse_absent",
        };
        *table.entry(format!("{reached} | {issue}")).or_default() += 1;
        match resp.get(&id) {
            Some((Response::Push(_), _)) => {
                n_ok += 1;
                if !present {
                    viol.push(format!("{var:?}: id={id} succès reçu mais absent après redémarrage (AD4/durabilité)"));
                }
            }
            Some((Response::Error(e), _)) => {
                n_err += 1;
                if present && matches!(e.code, ErrorCode::Overloaded | ErrorCode::ShuttingDown) {
                    viol.push(format!(
                        "{var:?}: id={id} refus {:?} mais présent après redémarrage",
                        e.code
                    ));
                }
            }
            Some(_) => n_err += 1,
            None => {
                n_none += 1;
                if present {
                    n_none_present += 1;
                } else {
                    n_none_absent += 1;
                    if trace.len() < 3 {
                        trace.push(format!("ABSENT id={id} envoi={ts} publié={publ} consommé={con} appliqué={app} autorisé={aut} refus_lane={full} niveau={reached} réponse=aucune présent=false"));
                    }
                }
            }
        }
    }
    println!(
        "G3C_T4 ITER {it} {var:?} envoyées={} ok={n_ok} erreurs={n_err} sans_réponse={n_none} (présent={n_none_present} absent={n_none_absent}) violations={}",
        sent.len(),
        viol.len()
    );
    drop(v);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&d);
    (viol, table, trace)
}

#[test]
fn g3c_t4_shutdown_trace() {
    let budget = std::env::var("G3C_T4_BUDGET_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1200);
    let start = Instant::now();
    let mut variants = Vec::new();
    for mode in [Durability::Strict, Durability::Balanced] {
        for hold in [true, false] {
            for per_conn in [60u128, 400] {
                for (pre_ms, rel_ms) in [(0u64, 0u64), (3, 50), (30, 300), (200, 300)] {
                    variants.push(Variant {
                        mode,
                        hold,
                        per_conn,
                        pre_ms,
                        rel_ms,
                    });
                }
            }
        }
    }
    let mut it = 0u64;
    let mut total: BTreeMap<String, usize> = BTreeMap::new();
    let mut all_viol: Vec<String> = Vec::new();
    'outer: loop {
        for var in &variants {
            if start.elapsed() >= Duration::from_secs(budget) {
                break 'outer;
            }
            it += 1;
            let (viol, table, trace) = iteration(*var, it);
            all_viol.extend(viol);
            for (k, n) in table {
                *total.entry(k).or_default() += n;
            }
            for l in &trace {
                println!("G3C_T4 {l}");
            }
            if !all_viol.is_empty() {
                break 'outer;
            }
        }
    }
    println!(
        "G3C_T4 SUMMARY itérations={it} durée_s={} budget_s={budget} violations={}",
        start.elapsed().as_secs(),
        all_viol.len()
    );
    for (k, n) in &total {
        println!("G3C_T4 TABLE niveau_atteint | issue = {k} : {n}");
    }
    for x in &all_viol {
        println!("G3C_T4 VIOLATION {x}");
    }
    assert!(
        all_viol.is_empty(),
        "violation d'invariant (STOP A) : {all_viol:?}"
    );
}
