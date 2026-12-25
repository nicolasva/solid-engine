//! Level C — C-1b: WAL, Claim, I/O and isolation witnesses on the real engine (working copy, no fix).
//! Feature `levelc-fault` required. Sequential tests (HOLD_SYNC and the rules table are process-global).
//! Engine-independent oracles: TCP responses received by the client, WAL bytes re-read and analyzed here
//! (own analyzer, without the engine code), hook write and sync call/return journal.
//! Common mechanism/oracle dependency: the hook journal is written by the engine compiled with the feature;
//! it is therefore cross-checked against the WAL bytes and the client responses.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use solid_engine_storage::levelc::{self, Ev, Kind, Op, Phase, Rule};
use solid_engine_storage::{HOLD_SYNC, SYNC_BLOCKED};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

type Res<T> = std::result::Result<T, String>;

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "solid-levelc1b-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn start(mode: Durability, shards: usize, d: &Path) -> Res<(Server, TcpStream)> {
    let mut cfg = Config::default();
    cfg.engine.shards = shards;
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.storage.durability = mode;
    cfg.storage.sync_interval_ms = 5;
    cfg.storage.data_dir = Some(d.to_string_lossy().into());
    let server = std::panic::catch_unwind(|| Server::start(cfg))
        .map_err(|_| "panic au démarrage".to_string())?
        .map_err(|e| e.to_string())?;
    let s = TcpStream::connect(server.tcp_addr().unwrap()).unwrap();
    Ok((server, s))
}

/// Guarded shutdown: a dead shard must not block what follows.
fn stop(server: Server) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        server.shutdown();
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(15)).is_ok()
}

fn mode_name(m: Durability) -> &'static str {
    match m {
        Durability::Strict => "strict",
        Durability::Balanced => "balanced",
        Durability::Memory => "memory",
    }
}

fn push_req(id: u128, key: &[u8]) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: key.to_vec(),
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

const T: Duration = Duration::from_secs(3);

// ---------- independent WAL analyzer ----------
#[derive(Clone, Debug)]
struct Rec {
    off: usize,
    len: usize,
    seq: u64,
    typ: u8,
    job: u128,
    crc_ok: bool,
}
struct Scan {
    recs: Vec<Rec>,
    tail: usize, // bytes after the last complete record
}
const MAGIC: usize = 8;
fn scan(b: &[u8]) -> Scan {
    let mut recs = vec![];
    let mut o = MAGIC.min(b.len());
    while b.len() - o >= 4 {
        let len = u32::from_le_bytes(b[o..o + 4].try_into().unwrap()) as usize;
        let total = 32 + len + 4;
        if len > (1 << 28) || b.len() - o < total {
            break;
        }
        let crc = u32::from_le_bytes(b[o + total - 4..o + total].try_into().unwrap());
        recs.push(Rec {
            off: o,
            len: total,
            seq: u64::from_le_bytes(b[o + 8..o + 16].try_into().unwrap()),
            typ: b[o + 5],
            job: u128::from_le_bytes(b[o + 16..o + 32].try_into().unwrap()),
            crc_ok: crc32fast::hash(&b[o..o + total - 4]) == crc,
        });
        o += total;
    }
    Scan {
        recs,
        tail: b.len() - o,
    }
}
fn segments(d: &Path, shard: usize) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(d.join(format!("shard-{shard}")))
        .map(|r| {
            r.flatten()
                .map(|e| e.path())
                .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}
fn all_wal(d: &Path, shard: usize) -> Vec<u8> {
    segments(d, shard)
        .iter()
        .flat_map(|p| std::fs::read(p).unwrap())
        .collect()
}
fn evid(name: &str, bytes: &[u8]) {
    if let Ok(dir) = std::env::var("LEVELC_EVIDENCE") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(Path::new(&dir).join(name), bytes).unwrap();
    }
}

// ---------- W-C-WAL ----------
fn wal_case(mode: Durability, name: &str, target: &str, mutate: impl Fn(&mut Vec<u8>, &Scan)) {
    let d = dir(name);
    let n = 10u128;
    let (server, mut s) = start(mode, 1, &d).unwrap();
    for i in 1..=n {
        let r = rt(&mut s, i as u64, &push_req(i, b""), T);
        assert!(matches!(r, Some(Response::Push(_))), "{r:?}");
    }
    assert!(stop(server));
    let seg = segments(&d, 0).pop().expect("segment");
    let mut b = std::fs::read(&seg).unwrap();
    let before = scan(&b);
    evid(&format!("{name}.{}.before.wal", mode_name(mode)), &b);
    assert!(
        before.recs.iter().all(|r| r.crc_ok) && before.recs.len() >= 10 && before.tail == 0,
        "WAL de départ non sain"
    );
    mutate(&mut b, &before);
    evid(&format!("{name}.{}.corrupt.wal", mode_name(mode)), &b);
    std::fs::write(&seg, &b).unwrap();
    let (blen, bsum) = (b.len(), crc32fast::hash(&b));
    let out = start(mode, 1, &d);
    match out {
        Err(e) => {
            let after = std::fs::read(&seg).unwrap();
            println!(
                "RESULT wal {name} mode={} cible={target} demarrage=refuse conforme={} wal_corrompu={blen} wal_apres={} octets_inchanges={} erreur={:?}",
                mode_name(mode),
                target == "refus" || target == "indetermine_refus",
                after.len(),
                crc32fast::hash(&after) == bsum,
                e
            );
        }
        Ok((server, mut s)) => {
            let mut found = 0;
            for i in 1..=n {
                if matches!(
                    rt(&mut s, 100 + i as u64, &Request::GetJob { job_id: i }, T),
                    Some(Response::Job(_))
                ) {
                    found += 1;
                }
            }
            assert!(stop(server));
            let after = std::fs::read(&seg).unwrap_or_default();
            evid(&format!("{name}.{}.after.wal", mode_name(mode)), &after);
            println!(
                "RESULT wal {name} mode={} cible={target} demarrage=accepte conforme={} confirmes={n} retrouves={found} wal_corrompu={blen} wal_apres={} octets_supprimes={}",
                mode_name(mode),
                target == "reparation",
                after.len(),
                blen.saturating_sub(after.len())
            );
        }
    }
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn w_c_wal() {
    for mode in [Durability::Strict, Durability::Balanced] {
        // W-C-WAL-1: invalid CRC on the last record.
        wal_case(mode, "w1_crc_fin", "refus", |b, _| {
            let l = b.len();
            b[l - 1] ^= 1;
        });
        // W-C-WAL-2: invalid CRC in the middle.
        wal_case(mode, "w2_crc_milieu", "refus", |b, sc| {
            let r = &sc.recs[4];
            b[r.off + r.len - 1] ^= 1;
        });
        // W-C-WAL-3a: length field of the last record inflated (looks like an incomplete record).
        wal_case(mode, "w3a_len_dernier_plus", "refus", |b, sc| {
            let r = sc.recs.last().unwrap();
            let l = u32::from_le_bytes(b[r.off..r.off + 4].try_into().unwrap()) + 5;
            b[r.off..r.off + 4].copy_from_slice(&l.to_le_bytes());
        });
        // W-C-WAL-3b: length of a middle record inflated.
        wal_case(mode, "w3b_len_milieu_plus", "refus", |b, sc| {
            let r = &sc.recs[4];
            let l = u32::from_le_bytes(b[r.off..r.off + 4].try_into().unwrap()) + 5;
            b[r.off..r.off + 4].copy_from_slice(&l.to_le_bytes());
        });
        // W-C-WAL-3c: huge length (> max_payload) on the last record.
        wal_case(mode, "w3c_len_dernier_enorme", "refus", |b, sc| {
            let r = sc.recs.last().unwrap();
            b[r.off..r.off + 4].copy_from_slice(&0x7FFF_FFF0u32.to_le_bytes());
        });
        // W-C-WAL-4a: genuinely incomplete tail (10 bytes removed from the last record).
        wal_case(
            mode,
            "w4a_queue_incomplete_10",
            "indetermine_refus",
            |b, _| {
                let l = b.len();
                b.truncate(l - 10);
            },
        );
        // W-C-WAL-4b: fewer than 4 bytes of the last record remain.
        wal_case(
            mode,
            "w4b_queue_incomplete_3",
            "indetermine_refus",
            |b, sc| {
                let r = sc.recs.last().unwrap();
                b.truncate(r.off + 3);
            },
        );
    }
}

// ---------- W-C-CLAIM ----------
#[derive(Debug, Clone, Copy, PartialEq)]
enum CK {
    Next,
    Batch,
    Dispatch,
}

fn claim_case(mode: Durability, kind: CK) {
    let name = format!("claim_{kind:?}_{}", mode_name(mode));
    let d = dir(&name);
    levelc::reset();
    let (server, mut s) = start(mode, 1, &d).unwrap();
    let jobs: Vec<u128> = if kind == CK::Batch {
        vec![1, 2, 3]
    } else {
        vec![1]
    };
    if kind == CK::Dispatch {
        let r = rt(
            &mut s,
            1,
            &Request::Subscribe {
                channel_id: 1,
                lease_ms: 60_000,
                credits: 10,
            },
            T,
        );
        assert!(matches!(r, Some(Response::Subscribed)), "{r:?}");
    } else {
        for j in &jobs {
            assert!(matches!(
                rt(&mut s, *j as u64, &push_req(*j, b""), T),
                Some(Response::Push(_))
            ));
        }
        std::thread::sleep(Duration::from_millis(150)); // Balanced's periodic sync covers the pushes
    }
    levelc::record_only();
    HOLD_SYNC.store(1, SeqCst);
    let t0 = Instant::now();
    let got;
    match kind {
        CK::Next => {
            let r = rt(
                &mut s,
                50,
                &Request::ClaimNextJob {
                    channel_id: 1,
                    lease_ms: 60_000,
                    wait_ms: 0,
                },
                Duration::from_millis(1500),
            );
            got = matches!(r, Some(Response::Claim(Some(_))));
        }
        CK::Batch => {
            let r = rt(
                &mut s,
                50,
                &Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 60_000,
                    max: 3,
                    wait_ms: 0,
                },
                Duration::from_millis(1500),
            );
            got = matches!(&r, Some(Response::ClaimBatch(v)) if v.len() == 3);
        }
        CK::Dispatch => {
            send(&mut s, 60, &push_req(1, b""));
            let mut dispatched = false;
            let end = Instant::now() + Duration::from_millis(1500);
            while Instant::now() < end {
                if let Some((_, Response::Dispatch(v))) = recv(&mut s, Duration::from_millis(100)) {
                    dispatched = !v.is_empty();
                    break;
                }
            }
            got = dispatched;
        }
    }
    let delay = t0.elapsed().as_millis();
    let blocked_at_receipt = SYNC_BLOCKED.load(SeqCst) & 1 != 0;
    let at_receipt = levelc::events();
    let tick_receipt = levelc::tick();
    HOLD_SYNC.store(0, SeqCst);
    std::thread::sleep(Duration::from_millis(100));
    assert!(stop(server));
    let wal = all_wal(&d, 0);
    evid(&format!("{name}.wal"), &wal);
    let sc = scan(&wal);
    let claim_seq = sc
        .recs
        .iter()
        .filter(|r| r.typ == 2 && jobs.contains(&r.job))
        .map(|r| r.seq)
        .max()
        .unwrap_or(0);
    let append_ok_at_receipt = at_receipt
        .iter()
        .any(|e| matches!(e.ev, Ev::AppendRet { last_seq, ok: true, .. } if last_seq >= claim_seq));
    let covering = at_receipt.iter().any(|e| {
        e.tick < tick_receipt
            && matches!(e.ev, Ev::SyncRet { upto, performed: true, ok: true } if upto >= claim_seq)
    });
    let sync_calls = at_receipt
        .iter()
        .filter(|e| matches!(e.ev, Ev::SyncCall { .. }))
        .count();
    let conforme = if mode == Durability::Balanced || mode == Durability::Strict {
        !(got && !covering)
    } else {
        true
    };
    println!(
        "RESULT claim {name} reponse_recue_pendant_fsync_retenu={got} claim_seq_wal={claim_seq} ecrit_ok_a_la_reception={append_ok_at_receipt} sync_couvrant_a_la_reception={covering} sync_bloque_a_la_reception={blocked_at_receipt} appels_sync_journalises={sync_calls} delai_ms={delay} cible_AD4=durable_avant_reponse conforme={conforme}"
    );
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn w_c_claim() {
    for mode in [Durability::Balanced, Durability::Strict] {
        for k in [CK::Next, CK::Batch, CK::Dispatch] {
            claim_case(mode, k);
        }
    }
}

// ---------- W-C-IO ----------
/// `fault`: (targeted operation, nth occurrence, error kind, phase of the injection).
fn io_case(name: &str, mode: Durability, fault: (Op, u32, Kind, Phase), pushes: u128, gap_ms: u64) {
    let (op, nth, kind, phase) = fault;
    let d = dir(name);
    levelc::reset();
    let (server, mut s) = start(mode, 1, &d).unwrap();
    levelc::arm(Rule::new(0, op, nth, kind, phase));
    let (mut acked, mut errored, mut silent) = (vec![], vec![], vec![]);
    for i in 1..=pushes {
        match rt(
            &mut s,
            i as u64,
            &push_req(i, b""),
            Duration::from_millis(1500),
        ) {
            Some(Response::Push(_)) => acked.push(i),
            Some(Response::Error(_)) => errored.push(i),
            Some(_) | None => silent.push(i),
        }
        if gap_ms > 0 {
            std::thread::sleep(Duration::from_millis(gap_ms));
        }
    }
    let fired = levelc::fired(0, op);
    let evs = levelc::events();
    let append_ok = evs
        .iter()
        .filter(|e| matches!(e.ev, Ev::AppendRet { ok: true, .. }))
        .count();
    let sync_ok = evs
        .iter()
        .filter(|e| matches!(e.ev, Ev::SyncRet { ok: true, .. }))
        .count();
    let sync_err = evs
        .iter()
        .filter(|e| matches!(e.ev, Ev::SyncRet { ok: false, .. }))
        .count();
    let stopped = stop(server);
    levelc::reset();
    let wal = all_wal(&d, 0);
    evid(&format!("{name}.wal"), &wal);
    let sc = scan(&wal);
    let wal_jobs: Vec<u128> = sc
        .recs
        .iter()
        .filter(|r| r.typ == 1 && r.crc_ok)
        .map(|r| r.job)
        .collect();
    let rec = start(mode, 1, &d);
    let (restart, present): (String, Vec<u128>) = match rec {
        Err(e) => (format!("refuse({e})"), vec![]),
        Ok((srv, mut s2)) => {
            let p = (1..=pushes)
                .filter(|i| {
                    matches!(
                        rt(&mut s2, 500 + *i as u64, &Request::GetJob { job_id: *i }, T),
                        Some(Response::Job(_))
                    )
                })
                .collect();
            stop(srv);
            ("accepte".into(), p)
        }
    };
    let acked_lost: Vec<_> = acked.iter().filter(|j| !present.contains(j)).collect();
    let err_present: Vec<_> = errored.iter().filter(|j| present.contains(j)).collect();
    println!(
        "RESULT io {name} mode={} faute={kind:?}/{phase:?}@{op:?}#{nth} declenchee={fired} acquittes={acked:?} erreurs={errored:?} sans_reponse={silent:?} write_ok={append_ok} sync_ok={sync_ok} sync_err={sync_err} arret_propre={stopped} wal_pushs_valides={wal_jobs:?} queue_wal_octets={} redemarrage={restart} presents={present:?} acquittes_perdus={acked_lost:?} erreurs_presents(resultat_inconnu)={err_present:?}",
        mode_name(mode),
        sc.tail
    );
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn w_c_io() {
    use Durability::*;
    // W-C-IO-1: ENOSPC targeted at the 3rd append (before effect), then after full effect.
    io_case(
        "io1a_enospc_append3_avant",
        Strict,
        (Op::Append, 3, Kind::Enospc, Phase::Before),
        6,
        0,
    );
    io_case(
        "io1b_enospc_append3_complet",
        Strict,
        (Op::Append, 3, Kind::Enospc, Phase::AfterFull),
        6,
        0,
    );
    // W-C-IO-2: targeted EIO.
    io_case(
        "io2a_eio_append3_avant",
        Strict,
        (Op::Append, 3, Kind::Eio, Phase::Before),
        6,
        0,
    );
    io_case(
        "io2b_eio_append3_complet",
        Strict,
        (Op::Append, 3, Kind::Eio, Phase::AfterFull),
        6,
        0,
    );
    io_case(
        "io2c_eio_append3_balanced",
        Balanced,
        (Op::Append, 3, Kind::Eio, Phase::Before),
        12,
        2,
    );
    // W-C-IO-3: partial write (approximately half of an 87-byte Push record).
    io_case(
        "io3a_partiel_append3_40o",
        Strict,
        (Op::Append, 3, Kind::Eio, Phase::Partial(40)),
        6,
        0,
    );
    io_case(
        "io3b_partiel_append3_86o",
        Strict,
        (Op::Append, 3, Kind::Enospc, Phase::Partial(86)),
        6,
        0,
    );
    // W-C-IO-4: sync failure (before the call, then after a successful sync but with a failing return).
    io_case(
        "io4a_sync3_avant_strict",
        Strict,
        (Op::Sync, 3, Kind::Eio, Phase::Before),
        6,
        0,
    );
    io_case(
        "io4b_sync3_complet_strict",
        Strict,
        (Op::Sync, 3, Kind::Eio, Phase::AfterFull),
        6,
        0,
    );
    io_case(
        "io4c_sync2_avant_balanced",
        Balanced,
        (Op::Sync, 2, Kind::Eio, Phase::Before),
        40,
        2,
    );
    // Writer death (panic injected into the writer thread).
    io_case(
        "io5_panique_append3",
        Strict,
        (Op::Append, 3, Kind::Panic, Phase::Before),
        6,
        0,
    );
}

// ---------- W-C-ISO ----------
#[test]
fn w_c_iso() {
    let d = dir("iso");
    levelc::reset();
    let (server, mut s) = start(Durability::Strict, 2, &d).unwrap();
    let key = |sh: usize| -> Vec<u8> {
        (0u32..)
            .map(|i| i.to_le_bytes().to_vec())
            .find(|k| shard_for(1, k, 2) == sh)
            .unwrap()
    };
    let (k0, k1) = (key(0), key(1));
    levelc::arm(Rule::new(0, Op::Append, 1, Kind::Eio, Phase::Before));
    let r0 = rt(&mut s, 1, &push_req(1, &k0), T);
    let r0b = rt(&mut s, 2, &push_req(2, &k0), T);
    let mut ok1 = 0;
    for i in 10..15u128 {
        if matches!(
            rt(&mut s, i as u64, &push_req(i, &k1), T),
            Some(Response::Push(_))
        ) {
            ok1 += 1;
        }
    }
    let claim = rt(
        &mut s,
        70,
        &Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 0,
        },
        T,
    );
    let (claim_ok, claimed) = match &claim {
        Some(Response::Claim(Some(c))) => (true, Some(*c.job_id.to_le_bytes().first().unwrap())),
        _ => (false, None),
    };
    let ack = if let Some(Response::Claim(Some(c))) = &claim {
        let r = rt(
            &mut s,
            71,
            &Request::AckJob(Reservation {
                job_id: c.job_id,
                reservation_id: c.reservation_id,
                fencing_token: c.fencing_token,
            }),
            T,
        );
        format!("{r:?}")
    } else {
        "sans_objet".into()
    };
    let stats = rt(
        &mut s,
        72,
        &Request::GetQueueStats {
            channel_id: Some(1),
        },
        T,
    );
    let stopped = stop(server);
    levelc::reset();
    println!(
        "RESULT iso w_c_iso shard0_push1={} shard0_push2_apres_echec={} shard1_pushs_ok={ok1}/5 claim_next_ok={claim_ok} job_reserve={claimed:?} ack={ack} stats={} arret_propre={stopped}",
        short(&r0),
        short(&r0b),
        short(&stats)
    );
    let _ = std::fs::remove_dir_all(&d);
}

fn short(r: &Option<Response>) -> String {
    match r {
        Some(Response::Error(e)) => format!("Error({:?})", e.code),
        Some(Response::Push(_)) => "Push_ok".into(),
        Some(Response::Stats(_)) => "Stats_ok".into(),
        Some(o) => format!("{o:?}").chars().take(40).collect(),
        None => "sans_reponse".into(),
    }
}

// ---------- CP-3 saturation witnesses (Push capacity controller, WAL bytes counted; no physical correspondence) ----------
fn cap_admitted(cap: u64, pushes: u128) -> (u128, Vec<String>) {
    let d = dir("cap");
    // SAFETY: only the standard library reads the environment here, under its own lock.
    unsafe { std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_BYTES", cap.to_string()) };
    let r = start(Durability::Strict, 1, &d);
    // SAFETY: only the standard library reads the environment here, under its own lock.
    unsafe { std::env::remove_var("SOLID_ENGINE_WAL_CAPACITY_BYTES") };
    let (server, mut s) = match r {
        Ok(x) => x,
        Err(e) => return (0, vec![format!("demarrage_refuse:{e}")]),
    };
    let mut ok = 0;
    let mut errs = vec![];
    for i in 1..=pushes {
        match rt(&mut s, i as u64, &push_req(i, b""), T) {
            Some(Response::Push(_)) => ok += 1,
            Some(Response::Error(e)) => errs.push(format!("{:?}", e.code)),
            o => errs.push(short(&o)),
        }
    }
    stop(server);
    let _ = std::fs::remove_dir_all(&d);
    (ok, errs)
}

#[test]
fn w_c_cap() {
    // Capacity 0; search for the smallest capacity admitting a Push; demand = capacity + 1; two producers on the last unit.
    let (z, ez) = cap_admitted(0, 3);
    println!(
        "RESULT cap CAP-0 capacite=0 admis={z}/3 erreurs={:?}",
        ez.iter().take(2).collect::<Vec<_>>()
    );
    let mut cmin = None;
    for c in 1..=400u64 {
        if cap_admitted(c, 1).0 == 1 {
            cmin = Some(c);
            break;
        }
    }
    let Some(cmin) = cmin else {
        println!("RESULT cap CAP-MIN non_trouve_jusqu_a_400");
        return;
    };
    let below = cap_admitted(cmin - 1, 1).0;
    let at = cap_admitted(cmin, 3).0;
    let plus = cap_admitted(cmin + 87, 3).0;
    println!("RESULT cap CAP-BORNE plus_petite_capacite_admettant_1_push={cmin} admis_a_cmin-1={below}/1 admis_a_cmin={at}/3 admis_a_cmin+87={plus}/3 (cout_push_annonce=87 pour payload 16)");
    // Last unit: two concurrent clients on capacity = cmin, 15 rounds.
    let mut over = 0;
    let mut hist = [0u32; 3];
    for round in 0..15u128 {
        let d = dir("cap2");
        // SAFETY: only the standard library reads the environment here, under its own lock.
        unsafe { std::env::set_var("SOLID_ENGINE_WAL_CAPACITY_BYTES", cmin.to_string()) };
        let (server, _s) = start(Durability::Strict, 1, &d).unwrap();
        // SAFETY: only the standard library reads the environment here, under its own lock.
        unsafe { std::env::remove_var("SOLID_ENGINE_WAL_CAPACITY_BYTES") };
        let addr = server.tcp_addr().unwrap();
        let bar = std::sync::Arc::new(std::sync::Barrier::new(2));
        let hs: Vec<_> = (0..2u128)
            .map(|k| {
                let bar = bar.clone();
                std::thread::spawn(move || {
                    let mut c = TcpStream::connect(addr).unwrap();
                    bar.wait();
                    matches!(
                        rt(&mut c, 1, &push_req(round * 10 + k + 1, b""), T),
                        Some(Response::Push(_))
                    )
                })
            })
            .collect();
        let n = hs
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|x| *x)
            .count();
        hist[n] += 1;
        if n > 1 {
            over += 1;
        }
        stop(server);
        let _ = std::fs::remove_dir_all(&d);
    }
    println!("RESULT cap CAP-DERNIERE-UNITE capacite={cmin} tours=15 admis_0={} admis_1={} admis_2={} sur_admissions={over}", hist[0], hist[1], hist[2]);
}
