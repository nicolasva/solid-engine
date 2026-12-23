//! Level C — C-2.2: durability of Claims in Balanced (AD-4). `levelc-fault` feature required; sequential tests.
//! Oracles: TCP responses received by the client, WAL bytes re-read by an analyzer specific to this file, log
//! of the hook's write and sync calls/returns (depends on the compiled engine: cross-checked with WAL and client responses).
//! Reservation ↔ sync matching: identity (job, reservation_id, fencing) read from the WAL's Claim record, sequence of
//! that record, then a successful, actually executed SyncRet with `upto >= sequence`, logged AFTER the release of the held
//! sync and BEFORE the client receives the response. No global counter alone.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::levelc::{self, Ev, Kind, Op, Phase, Rule};
use solid_engine_storage::HOLD_SYNC;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

type Res<T> = std::result::Result<T, String>;

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "solid-levelc22-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn start(mode: Durability, d: &Path) -> Res<(Server, TcpStream)> {
    let mut cfg = Config::default();
    cfg.engine.shards = 1;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    if mode != Durability::Memory {
        cfg.storage.data_dir = Some(d.to_string_lossy().into());
    }
    let server = std::panic::catch_unwind(|| Server::start(cfg))
        .map_err(|_| "panic".to_string())?
        .map_err(|e| e.to_string())?;
    let s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    Ok((server, s))
}

fn stop(server: Server) {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        server.shutdown();
        let _ = tx.send(());
    });
    assert!(
        rx.recv_timeout(Duration::from_secs(15)).is_ok(),
        "arrêt bloqué"
    );
}

fn push_req(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 16],
    })
}
fn send(s: &mut TcpStream, rid: u64, req: &Request) {
    write_frame(s, &req.to_frame(rid)).unwrap();
}
fn recv(s: &mut TcpStream, wait: Duration) -> Option<(u64, Response)> {
    s.set_read_timeout(Some(wait)).unwrap();
    let f = read_frame(s, 1 << 20).ok()?;
    Some((f.request_id, Response::decode(f.msg_type, &f.body).ok()?))
}
fn rt(s: &mut TcpStream, rid: u64, req: &Request, wait: Duration) -> Option<Response> {
    send(s, rid, req);
    loop {
        let (r, resp) = recv(s, wait)?;
        if r == rid {
            return Some(resp);
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct ClaimRec {
    seq: u64,
    job: u128,
    reservation: u64,
    fencing: u64,
}
/// Independent analyzer: Claim records (type 2) of the concatenated WAL.
fn claim_records(b: &[u8]) -> Vec<ClaimRec> {
    let (mut o, mut out) = (8usize.min(b.len()), vec![]);
    while b.len() - o >= 4 {
        let len = u32::from_le_bytes(b[o..o + 4].try_into().unwrap()) as usize;
        let total = 32 + len + 4;
        if b.len() - o < total {
            break;
        }
        if b[o + 5] == 2 {
            let p = o + 32;
            out.push(ClaimRec {
                seq: u64::from_le_bytes(b[o + 8..o + 16].try_into().unwrap()),
                job: u128::from_le_bytes(b[o + 16..o + 32].try_into().unwrap()),
                reservation: u64::from_le_bytes(b[p..p + 8].try_into().unwrap()),
                fencing: u64::from_le_bytes(b[p + 8..p + 16].try_into().unwrap()),
            });
        }
        o += total;
    }
    out
}
fn all_wal(d: &Path) -> Vec<u8> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(d.join("shard-0"))
        .map(|r| {
            r.flatten()
                .map(|e| e.path())
                .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v.iter().flat_map(|p| std::fs::read(p).unwrap()).collect()
}
fn evid(name: &str, bytes: &[u8]) {
    if let Ok(dir) = std::env::var("LEVELC_EVIDENCE") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(Path::new(&dir).join(name), bytes).unwrap();
    }
}

/// Coverage oracle: a successful, actually executed sync, with extent `>= seq`, logged strictly between the
/// release of the held sync and the receipt of the response.
fn covers(evs: &[levelc::Event], seq: u64, release_tick: u64, receipt_tick: u64) -> bool {
    evs.iter().any(|e| {
        e.tick > release_tick
            && e.tick < receipt_tick
            && matches!(e.ev, Ev::SyncRet { upto, performed: true, ok: true } if upto >= seq)
    })
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum CK {
    Next,
    Batch,
    Dispatch,
}

fn claimed(resp: &Response) -> Vec<ClaimedJob> {
    match resp {
        Response::Claim(Some(c)) => vec![c.clone()],
        Response::ClaimBatch(v) | Response::Dispatch(v) => v.clone(),
        _ => vec![],
    }
}

/// W-C22-HELD: held sync → no reservation received; release → response, exact identities and coverage.
fn held_case(mode: Durability, kind: CK) {
    let name = format!("held_{kind:?}_{mode:?}");
    let d = dir(&name);
    levelc::reset();
    let (server, mut s) = start(mode, &d).unwrap();
    let n: u128 = if kind == CK::Batch { 4 } else { 1 };
    if kind == CK::Dispatch {
        assert!(matches!(
            rt(
                &mut s,
                1,
                &Request::Subscribe {
                    channel_id: 1,
                    lease_ms: 60_000,
                    credits: 10
                },
                Duration::from_secs(3)
            ),
            Some(Response::Subscribed)
        ));
    } else {
        for j in 1..=n {
            assert!(matches!(
                rt(&mut s, j as u64, &push_req(j), Duration::from_secs(3)),
                Some(Response::Push(_))
            ));
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    levelc::record_only();
    HOLD_SYNC.store(1, SeqCst);
    match kind {
        CK::Next => send(
            &mut s,
            50,
            &Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 60_000,
                wait_ms: 0,
            },
        ),
        CK::Batch => send(
            &mut s,
            50,
            &Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 60_000,
                max: 4,
                wait_ms: 0,
            },
        ),
        CK::Dispatch => send(&mut s, 60, &push_req(1)),
    }
    // Before release: only Push responses (Balanced, historical) are allowed; no reservation.
    let mut early = vec![];
    let end = Instant::now() + Duration::from_millis(900);
    while Instant::now() < end {
        if let Some((_, r)) = recv(&mut s, Duration::from_millis(100)) {
            early.push(r);
        }
    }
    let early_claims = early.iter().filter(|r| !claimed(r).is_empty()).count();
    let release_tick = levelc::tick();
    HOLD_SYNC.store(0, SeqCst);
    let mut got = vec![];
    let end = Instant::now() + Duration::from_secs(5);
    while got.is_empty() && Instant::now() < end {
        if let Some((_, r)) = recv(&mut s, Duration::from_millis(100)) {
            got = claimed(&r);
        }
    }
    let receipt_tick = levelc::tick();
    let evs = levelc::events();
    std::thread::sleep(Duration::from_millis(100));
    stop(server);
    let (mut identities_ok, mut covered) = (true, true);
    let expected = if mode == Durability::Memory {
        0
    } else {
        got.len()
    };
    if mode != Durability::Memory {
        let wal = all_wal(&d);
        evid(&format!("{name}.wal"), &wal);
        let recs = claim_records(&wal);
        for c in &got {
            match recs.iter().find(|r| {
                r.job == c.job_id
                    && r.reservation == c.reservation_id
                    && r.fencing == c.fencing_token
            }) {
                Some(r) => covered &= covers(&evs, r.seq, release_tick, receipt_tick),
                None => identities_ok = false,
            }
        }
    }
    let ok_hold = if mode == Durability::Memory {
        early_claims >= 1
    } else {
        early_claims == 0
    };
    println!(
        "RESULT c22_held {name} reservations_avant_liberation={early_claims} reservations_apres_liberation={} identites_wal_exactes={identities_ok} couverture_sync_exacte={covered} verifiees={expected} conforme={}",
        got.len(),
        ok_hold && (mode == Durability::Memory || (!got.is_empty() && identities_ok && covered))
    );
    assert!(ok_hold, "{name}: réservation reçue pendant le sync retenu");
    assert!(
        mode == Durability::Memory || (!got.is_empty() && identities_ok && covered),
        "{name}"
    );
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn c22_held() {
    for mode in [Durability::Balanced, Durability::Strict] {
        for k in [CK::Next, CK::Batch, CK::Dispatch] {
            held_case(mode, k);
        }
    }
    // Memory: unchanged behavior (no WAL, immediate response).
    for k in [CK::Next, CK::Batch] {
        held_case(Durability::Memory, k);
    }
}

/// Balanced Push: historical guarantee kept, the response does not wait for the sync.
#[test]
fn c22_push_balanced_not_delayed() {
    let d = dir("push");
    levelc::reset();
    let (server, mut s) = start(Durability::Balanced, &d).unwrap();
    levelc::record_only();
    HOLD_SYNC.store(1, SeqCst);
    let t = Instant::now();
    let r = rt(&mut s, 1, &push_req(1), Duration::from_millis(1500));
    let ms = t.elapsed().as_millis();
    HOLD_SYNC.store(0, SeqCst);
    stop(server);
    println!(
        "RESULT c22_push_balanced reponse_pendant_sync_retenu={} delai_ms={ms} conforme={}",
        matches!(r, Some(Response::Push(_))),
        matches!(r, Some(Response::Push(_)))
    );
    assert!(
        matches!(r, Some(Response::Push(_))),
        "push Balanced retardé par le sync"
    );
    let _ = std::fs::remove_dir_all(&d);
}

/// Group commit: N concurrent claims on a shard, a held then released sync covers everything with few syncs.
#[test]
fn c22_group_commit() {
    let (n, mode) = (16u128, Durability::Balanced);
    let d = dir("group");
    levelc::reset();
    let (server, mut s) = start(mode, &d).unwrap();
    for j in 1..=n {
        assert!(matches!(
            rt(&mut s, j as u64, &push_req(j), Duration::from_secs(3)),
            Some(Response::Push(_))
        ));
    }
    std::thread::sleep(Duration::from_millis(150));
    let addr = server.tcp_addr().unwrap();
    let mut conns: Vec<TcpStream> = (0..n).map(|_| TcpStream::connect(addr).unwrap()).collect();
    levelc::record_only();
    HOLD_SYNC.store(1, SeqCst);
    for (i, c) in conns.iter_mut().enumerate() {
        send(
            c,
            100 + i as u64,
            &Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 60_000,
                wait_ms: 0,
            },
        );
    }
    let mut early = 0;
    for c in conns.iter_mut() {
        if recv(c, Duration::from_millis(60)).is_some() {
            early += 1;
        }
    }
    let release_tick = levelc::tick();
    HOLD_SYNC.store(0, SeqCst);
    let mut got = vec![];
    for c in conns.iter_mut() {
        if let Some((_, Response::Claim(Some(j)))) = recv(c, Duration::from_secs(5)) {
            got.push(j);
        }
    }
    let receipt_tick = levelc::tick();
    let evs = levelc::events();
    std::thread::sleep(Duration::from_millis(100));
    stop(server);
    let wal = all_wal(&d);
    evid("group.wal", &wal);
    let recs = claim_records(&wal);
    let covered = got.iter().all(|c| {
        recs.iter()
            .find(|r| {
                r.job == c.job_id
                    && r.reservation == c.reservation_id
                    && r.fencing == c.fencing_token
            })
            .is_some_and(|r| covers(&evs, r.seq, release_tick, receipt_tick))
    });
    let syncs = evs
        .iter()
        .filter(|e| {
            e.tick > release_tick
                && matches!(
                    e.ev,
                    Ev::SyncRet {
                        performed: true,
                        ok: true,
                        ..
                    }
                )
        })
        .count();
    println!("RESULT c22_group_commit claims={} reponses_avant_liberation={early} syncs_executes_apres_liberation={syncs} reservations_par_sync={:.1} couverture_exacte={covered}", got.len(), got.len() as f64 / syncs.max(1) as f64);
    assert_eq!((early, got.len() as u128, covered), (0, n, true));
    assert!(
        syncs < got.len(),
        "aucun regroupement : {syncs} syncs pour {} claims",
        got.len()
    );
    let _ = std::fs::remove_dir_all(&d);
}

/// Faults during a Balanced Claim: never a reservation received.
#[test]
fn c22_faults() {
    let cases = [
        ("append_avant", Op::Append, Phase::Before),
        ("append_partiel", Op::Append, Phase::Partial(20)),
        ("append_complet", Op::Append, Phase::AfterFull),
        ("sync_avant", Op::Sync, Phase::Before),
        ("sync_complet", Op::Sync, Phase::AfterFull),
    ];
    for (name, op, phase) in cases {
        for kind in [CK::Next, CK::Batch] {
            let d = dir(&format!("f-{name}"));
            levelc::reset();
            let (server, mut s) = start(Durability::Balanced, &d).unwrap();
            for j in 1..=3u128 {
                assert!(matches!(
                    rt(&mut s, j as u64, &push_req(j), Duration::from_secs(3)),
                    Some(Response::Push(_))
                ));
            }
            std::thread::sleep(Duration::from_millis(150));
            levelc::arm(Rule::new(0, op, 1, Kind::Eio, phase));
            let req = if kind == CK::Next {
                Request::ClaimNextJob {
                    channel_id: 1,
                    lease_ms: 60_000,
                    wait_ms: 0,
                }
            } else {
                Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 60_000,
                    max: 3,
                    wait_ms: 0,
                }
            };
            let r = rt(&mut s, 50, &req, Duration::from_millis(1500));
            let fired = levelc::fired(0, op);
            let received = r.as_ref().map(|r| claimed(r).len()).unwrap_or(0);
            stop(server);
            levelc::reset();
            println!("RESULT c22_fault {name}_{kind:?} faute_declenchee={fired} reponse={} reservations_recues={received} conforme={}", match &r { Some(Response::Error(_)) => "erreur", None => "silence", _ => "autre" }, fired && received == 0);
            assert!(
                fired && received == 0,
                "{name} {kind:?}: succès durable injustifié ({r:?})"
            );
            let _ = std::fs::remove_dir_all(&d);
        }
    }
}

/// Negative controls: the coverage oracle rejects an early authorization (synthetic logs).
#[test]
fn c22_oracle_negative_controls() {
    let ev = |tick, e| levelc::Event {
        tick,
        shard: 0,
        ev: e,
    };
    let sync_ok = |upto| Ev::SyncRet {
        upto,
        performed: true,
        ok: true,
    };
    // Sync after the response was received: early authorization.
    assert!(!covers(&[ev(12, sync_ok(5))], 5, 10, 11));
    // Sync prior to the release (old sync, not the covering one).
    assert!(!covers(&[ev(9, sync_ok(5))], 5, 10, 20));
    // Insufficient coverage (upto < claim sequence).
    assert!(!covers(&[ev(15, sync_ok(4))], 5, 10, 20));
    // Failed or unexecuted sync.
    assert!(!covers(
        &[ev(
            15,
            Ev::SyncRet {
                upto: 9,
                performed: true,
                ok: false
            }
        )],
        5,
        10,
        20
    ));
    assert!(!covers(
        &[ev(
            15,
            Ev::SyncRet {
                upto: 9,
                performed: false,
                ok: true
            }
        )],
        5,
        10,
        20
    ));
    // Cas conforme.
    assert!(covers(&[ev(15, sync_ok(5))], 5, 10, 20));
    println!("RESULT c22_oracle_negative_controls 5 rejets, 1 acceptation conforme=true");
}

/// C-2.2 measurement (run explicitly: `-- --ignored c22_perf`). Same parameters before/after the fix.
/// Claim+Ack cycle, Balanced, 1 shard, `C22_CLIENTS` clients, `C22_JOBS` preloaded jobs.
#[test]
#[ignore]
fn c22_perf() {
    let env = |k: &str, d: usize| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (clients, jobs) = (env("C22_CLIENTS", 8), env("C22_JOBS", 8000));
    let mode = if std::env::var("C22_MODE").as_deref() == Ok("strict") {
        Durability::Strict
    } else {
        Durability::Balanced
    };
    let d = dir("perf");
    levelc::reset();
    let (server, mut s) = start(mode, &d).unwrap();
    for j in 1..=jobs as u128 {
        assert!(matches!(
            rt(&mut s, j as u64, &push_req(j), Duration::from_secs(5)),
            Some(Response::Push(_))
        ));
    }
    std::thread::sleep(Duration::from_millis(200));
    let addr = server.tcp_addr().unwrap();
    levelc::record_only();
    let t0 = Instant::now();
    let hs: Vec<_> = (0..clients)
        .map(|_| {
            std::thread::spawn(move || {
                let mut c = TcpStream::connect(addr).unwrap();
                let (mut lat, mut rid) = (vec![], 1u64);
                loop {
                    let t = Instant::now();
                    rid += 1;
                    let r = rt(
                        &mut c,
                        rid,
                        &Request::ClaimNextJob {
                            channel_id: 1,
                            lease_ms: 60_000,
                            wait_ms: 0,
                        },
                        Duration::from_secs(10),
                    );
                    let Some(Response::Claim(Some(j))) = r else {
                        break;
                    };
                    lat.push(t.elapsed().as_micros() as u64);
                    rid += 1;
                    let res = Reservation {
                        job_id: j.job_id,
                        reservation_id: j.reservation_id,
                        fencing_token: j.fencing_token,
                    };
                    assert!(matches!(
                        rt(&mut c, rid, &Request::AckJob(res), Duration::from_secs(10)),
                        Some(Response::Ack)
                    ));
                }
                lat
            })
        })
        .collect();
    let mut lat: Vec<u64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let el = t0.elapsed().as_secs_f64();
    let evs = levelc::events();
    stop(server);
    lat.sort();
    let q = |p: f64| lat[((lat.len() - 1) as f64 * p) as usize];
    let syncs = evs
        .iter()
        .filter(|e| {
            matches!(
                e.ev,
                Ev::SyncRet {
                    performed: true,
                    ok: true,
                    ..
                }
            )
        })
        .count();
    let appends = evs
        .iter()
        .filter(|e| matches!(e.ev, Ev::AppendRet { ok: true, .. }))
        .count();
    println!(
        "RESULT c22_perf mode={mode:?} clients={clients} jobs={jobs} claims={} duree_s={el:.3} debit_claim_ack_par_s={:.0} syncs={syncs} appends={appends} reservations_par_sync={:.2} claim_p50_us={} p95_us={} p99_us={}",
        lat.len(),
        lat.len() as f64 / el,
        lat.len() as f64 / syncs.max(1) as f64,
        q(0.5),
        q(0.95),
        q(0.99)
    );
    let _ = std::fs::remove_dir_all(&d);
}

/// C-2.3: characterization only (no fix). Panic injected in the writer at the n-th append.
/// Observes, for each request, response / silence after 12 s (≫ 1.5 s of C-1b), and subsequent admissions.
#[test]
#[ignore]
fn c23_writer_death() {
    use std::result::Result;
    fn kind_of(r: &Option<Response>) -> String {
        match r {
            Some(Response::Error(e)) => format!("Error({:?})", e.code),
            Some(Response::Push(_)) => "Push_ok".into(),
            Some(Response::Claim(Some(_))) => "Claim_ok".into(),
            Some(Response::Claim(None)) => "Claim_vide".into(),
            Some(Response::Stats(_)) => "Stats_ok".into(),
            Some(o) => format!("{o:?}").chars().take(30).collect(),
            None => "SILENCE".into(),
        }
    }
    let _: Option<Result<(), ()>> = None;
    for (name, mode, nth, claim_at) in [
        ("strict_push3", Durability::Strict, 3u32, false),
        ("balanced_claim", Durability::Balanced, 1u32, true),
    ] {
        let d = dir(name);
        levelc::reset();
        let (server, mut s) = start(mode, &d).unwrap();
        for j in 1..=2u128 {
            assert!(matches!(
                rt(&mut s, j as u64, &push_req(j), Duration::from_secs(5)),
                Some(Response::Push(_))
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
        levelc::arm(Rule::new(0, Op::Append, nth, Kind::Panic, Phase::Before));
        let t0 = Instant::now();
        let first = if claim_at {
            rt(
                &mut s,
                10,
                &Request::ClaimNextJob {
                    channel_id: 1,
                    lease_ms: 60_000,
                    wait_ms: 0,
                },
                Duration::from_secs(12),
            )
        } else {
            rt(&mut s, 10, &push_req(3), Duration::from_secs(12))
        };
        let d1 = t0.elapsed().as_millis();
        let mut later = vec![];
        for i in 0..3u64 {
            let t = Instant::now();
            let r = rt(
                &mut s,
                20 + i,
                &push_req(100 + i as u128),
                Duration::from_secs(6),
            );
            later.push(format!("{}@{}ms", kind_of(&r), t.elapsed().as_millis()));
        }
        let mut s2 = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
        let t = Instant::now();
        let r2 = rt(&mut s2, 30, &push_req(200), Duration::from_secs(6));
        let newconn = format!("{}@{}ms", kind_of(&r2), t.elapsed().as_millis());
        let st = rt(
            &mut s2,
            31,
            &Request::GetQueueStats {
                channel_id: Some(1),
            },
            Duration::from_secs(6),
        );
        let fired = levelc::fired(0, Op::Append);
        let stopped =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stop(server))).is_ok();
        levelc::reset();
        println!(
            "RESULT c23 {name} faute_declenchee={fired} requete_en_vol={}@{d1}ms requetes_suivantes={later:?} nouvelle_connexion={newconn} stats={} arret_sans_panique={stopped}",
            kind_of(&first),
            kind_of(&st)
        );
        let _ = std::fs::remove_dir_all(&d);
    }
}
