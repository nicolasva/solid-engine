//! E9-H3 C2-T8: WAL bytes reservable before mutation (push, batches, rotation, interleaved expiration).
//! Characterization only, engine unchanged. Expected bytes are computed by the `Record::wire_len` formula
//! (36 + payload); actual bytes come from a walk of the `wal-*.log` files (records, types, sequences).
//! `cargo test --release -p solid-engine-server --test c2_t8_batch_bytes -- --ignored --nocapture --test-threads=1`
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::path::{Path, PathBuf};
use std::time::Duration;

type C = Client<std::net::TcpStream>;

const MAGIC: u64 = 8;

fn push_wire(payload: usize) -> u64 {
    36 + 27 + payload as u64
}
const CLAIM_WIRE: u64 = 60;
const ACK_WIRE: u64 = 44;

fn preq(id: u128, payload: usize) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 10,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; payload],
    }
}

fn rsv(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

struct Env {
    root: PathBuf,
    shards: usize,
}

impl Env {
    fn new(name: &str, shards: usize, rotate: u64, hard: u64) -> Env {
        std::env::set_var("SOLID_ENGINE_WAL_ROTATE_BYTES", rotate.to_string());
        std::env::set_var("SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES", hard.to_string());
        let root = std::env::temp_dir().join(format!("se-c2t8-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        Env { root, shards }
    }

    fn config(&self, max_payload: Option<usize>) -> Config {
        let mut cfg = Config::default();
        cfg.server.tcp_addr = Some("127.0.0.1:0".into());
        cfg.engine.shards = self.shards;
        cfg.storage.durability = Durability::Strict;
        cfg.storage.data_dir = Some(self.root.join("data").to_string_lossy().into());
        cfg.storage.snapshot_every_records = 0;
        cfg.jobs.completed_retention_ms = 3_600_000;
        if let Some(m) = max_payload {
            cfg.limits.max_payload_bytes = m;
        }
        cfg
    }

    fn start(&self, max_payload: Option<usize>) -> (Server, C) {
        let s = Server::start(self.config(max_payload)).unwrap();
        let c = Client::connect_tcp(s.tcp_addr().unwrap()).unwrap();
        (s, c)
    }
}

#[derive(Default, Clone, Debug)]
struct Wal {
    file_bytes: u64,
    segs: u64,
    max_seg: u64,
    /// (type, seq, job_id) in file order.
    recs: Vec<(u8, u64, u128)>,
    record_bytes: u64,
}

fn walk(root: &Path, shards: usize) -> Wal {
    let mut w = Wal::default();
    for sh in 0..shards {
        let dir = root.join("data").join(format!("shard-{sh}"));
        let Ok(rd) = std::fs::read_dir(dir) else {
            continue;
        };
        let mut files: Vec<_> = rd
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("wal-"))
            .collect();
        files.sort_by_key(|e| e.file_name());
        for e in files {
            let d = std::fs::read(e.path()).unwrap();
            w.file_bytes += d.len() as u64;
            w.segs += 1;
            w.max_seg = w.max_seg.max(d.len() as u64);
            let mut off = MAGIC as usize;
            while off + 36 <= d.len() {
                let len = u32::from_le_bytes(d[off..off + 4].try_into().unwrap()) as usize;
                let ty = d[off + 5];
                let seq = u64::from_le_bytes(d[off + 8..off + 16].try_into().unwrap());
                let id = u128::from_le_bytes(d[off + 16..off + 32].try_into().unwrap());
                w.recs.push((ty, seq, id));
                w.record_bytes += 36 + len as u64;
                off += 36 + len;
            }
            assert_eq!(off, d.len(), "segment non aligné sur les records");
        }
    }
    w
}

fn show(name: &str, expected: u64, before: &Wal, after: &Wal, hard: u64) {
    let recs = after.recs.len() - before.recs.len();
    let segs = after.segs - before.segs;
    let appended = after.record_bytes - before.record_bytes;
    let file = after.file_bytes - before.file_bytes;
    println!(
        "C2T8 {name:<42} attendu={expected:<8} records={recs:<4} octets_records={appended:<8} octets_fichier={file:<8} segments_créés={segs} en-têtes={} écart_attendu_vs_records={} segment_max={} (dur={hard})",
        file - appended,
        appended as i64 - expected as i64,
        after.max_seg,
    );
}

fn push_batch(c: &mut C, v: Vec<PushRequest>) -> Response {
    c.call(&Request::PushBatch(v)).unwrap()
}

fn present(c: &mut C, id: u128) -> bool {
    matches!(
        c.call(&Request::GetJob { job_id: id }),
        Ok(Response::Job(_))
    )
}

#[test]
#[ignore]
fn c2_t8_batch_bytes() {
    // T8-A / T8-B: single push, minimal and maximal payload.
    let env = Env::new("ab", 1, 0, 0);
    let (srv, mut c) = env.start(None);
    let b = walk(&env.root, 1);
    c.call(&Request::PushJob(preq(1, 0))).unwrap();
    show(
        "T8-A push payload 0",
        push_wire(0),
        &b,
        &walk(&env.root, 1),
        0,
    );
    let b = walk(&env.root, 1);
    let max = 1 << 20;
    let r = c.call(&Request::PushJob(preq(2, max))).unwrap();
    show(
        "T8-B push payload max (1 MiB)",
        push_wire(max),
        &b,
        &walk(&env.root, 1),
        0,
    );
    println!("C2T8   T8-B réponse: {r:?}");
    let b = walk(&env.root, 1);
    let r = c.call(&Request::PushJob(preq(3, max + 1)));
    println!(
        "C2T8   T8-B payload max+1 : {:?} ; octets WAL ajoutés = {}",
        r.map(|x| format!("{x:?}")),
        walk(&env.root, 1).record_bytes - b.record_bytes
    );
    drop(c);
    srv.shutdown();
    let (srv, mut c) = env.start(None);
    println!(
        "C2T8   T8-A/B après redémarrage : job1={} job2={} job3={}",
        present(&mut c, 1),
        present(&mut c, 2),
        present(&mut c, 3)
    );
    drop(c);
    srv.shutdown();

    // T8-C: batch of 256 pushes, of 257, and byte bounds of a frame body.
    let env = Env::new("c", 1, 0, 0);
    let (srv, mut c) = env.start(None);
    let b = walk(&env.root, 1);
    let r = push_batch(&mut c, (1..=256).map(|i| preq(i, 16)).collect());
    show(
        "T8-C batch 256 pushs payload 16",
        256 * push_wire(16),
        &b,
        &walk(&env.root, 1),
        0,
    );
    println!(
        "C2T8   T8-C résultats ok={}",
        if let Response::PushBatch(v) = r {
            v.iter().filter(|x| x.is_ok()).count()
        } else {
            0
        }
    );
    let b = walk(&env.root, 1);
    let r = push_batch(&mut c, (1000..1257).map(|i| preq(i, 16)).collect());
    println!(
        "C2T8   T8-C batch 257 : {:?} ; octets WAL ajoutés = {}",
        r,
        walk(&env.root, 1).record_bytes - b.record_bytes
    );
    for (n, p) in [(4usize, 1usize << 20), (64, 64 << 10), (256, 64 << 10)] {
        let b = walk(&env.root, 1);
        let base = 10_000 + (n as u128) * 1000 + p as u128 % 977;
        let r = c.call(&Request::PushBatch(
            (0..n as u128).map(|i| preq(base + i, p)).collect(),
        ));
        let outcome = match &r {
            Ok(Response::PushBatch(v)) => format!("ok={}", v.iter().filter(|x| x.is_ok()).count()),
            Ok(other) => format!("{other:?}"),
            Err(e) => format!("connexion: {e}"),
        };
        let added = walk(&env.root, 1);
        show(
            &format!("T8-C batch {n}×{} KiB ({outcome})", p >> 10),
            n as u64 * push_wire(p),
            &b,
            &added,
            0,
        );
        if r.is_err() {
            c = Client::connect_tcp(srv.tcp_addr().unwrap()).unwrap();
        }
    }
    drop(c);
    srv.shutdown();

    // T8-D: rotation boundary (hard cap 8 KiB).
    let hard = 8192;
    let env = Env::new("d", 1, 4096, hard);
    let (srv, mut c) = env.start(None);
    let mut id = 0u128;
    // Fill the active segment up to ≈ 6.5 KiB with 1000-byte pushes (1063 bytes).
    while walk(&env.root, 1).max_seg < 6000 {
        id += 1;
        c.call(&Request::PushJob(preq(id, 1000))).unwrap();
    }
    let active = |w: &Wal| w.max_seg;
    let b = walk(&env.root, 1);
    println!(
        "C2T8   T8-D segment actif avant batch = {} o ({} segments)",
        active(&b),
        b.segs
    );
    // D1: batch that fits exactly in the remainder or exceeds it slightly.
    let rest = hard - active(&b);
    let n_fit = (rest / push_wire(500)) as u128;
    let batch: Vec<_> = (0..n_fit + 1).map(|i| preq(100_000 + i, 500)).collect();
    let exp = (n_fit + 1) as u64 * push_wire(500);
    push_batch(&mut c, batch);
    let a = walk(&env.root, 1);
    show(
        &format!("T8-D1 batch franchissant la frontière (restant={rest})"),
        exp,
        &b,
        &a,
        hard,
    );
    // D2: batch larger than the hard cap: written alone in an empty segment.
    let b = a;
    let batch: Vec<_> = (0..12u128).map(|i| preq(200_000 + i, 1000)).collect();
    push_batch(&mut c, batch);
    let a = walk(&env.root, 1);
    show(
        "T8-D2 batch de 12×1000 o (> plafond dur)",
        12 * push_wire(1000),
        &b,
        &a,
        hard,
    );
    // D3: a single push larger than the hard cap.
    let b = a;
    c.call(&Request::PushJob(preq(300_000, 20_000))).unwrap();
    let a = walk(&env.root, 1);
    show(
        "T8-D3 push unique 20 000 o (> plafond dur)",
        push_wire(20_000),
        &b,
        &a,
        hard,
    );
    drop(c);
    srv.shutdown();
    let (srv, mut c) = env.start(None);
    let ok = [100_000u128, 100_000 + n_fit, 200_000, 200_011, 300_000]
        .iter()
        .all(|i| present(&mut c, *i));
    println!("C2T8   T8-D récupération après rotations : jobs présents = {ok}");
    drop(c);
    srv.shutdown();

    // T8-E: 4 shards, concurrent clients, sum of bytes.
    let env = Env::new("e", 4, 0, 0);
    let (srv, c0) = env.start(None);
    drop(c0);
    let addr = srv.tcp_addr().unwrap();
    let b = walk(&env.root, 4);
    let hs: Vec<_> = (0..8u128)
        .map(|k| {
            std::thread::spawn(move || {
                let mut c = Client::connect_tcp(addr).unwrap();
                for r in 0..20u128 {
                    let base = (k + 1) * 1_000_000 + r * 1000;
                    match push_batch(&mut c, (0..100).map(|i| preq(base + i, 64)).collect()) {
                        Response::PushBatch(v) => assert!(v.iter().all(|x| x.is_ok())),
                        x => panic!("{x:?}"),
                    }
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let a = walk(&env.root, 4);
    show(
        "T8-E 8 clients × 20 batches × 100 sur 4 shards",
        8 * 20 * 100 * push_wire(64),
        &b,
        &a,
        0,
    );
    drop(srv);

    // T8-F: partially invalid batch (duplicate, payload too large), payload cap 64 bytes.
    let env = Env::new("f", 1, 0, 0);
    let (srv, mut c) = env.start(Some(64));
    c.call(&Request::PushJob(preq(1, 8))).unwrap();
    let b = walk(&env.root, 1);
    let r = push_batch(
        &mut c,
        vec![preq(2, 8), preq(1, 8), preq(3, 100), preq(4, 8), preq(2, 8)],
    );
    let a = walk(&env.root, 1);
    show(
        "T8-F batch [ok, doublon, trop gros, ok, doublon intra]",
        2 * push_wire(8),
        &b,
        &a,
        0,
    );
    if let Response::PushBatch(v) = &r {
        for (i, x) in v.iter().enumerate() {
            println!(
                "C2T8   T8-F élément {i}: {}",
                match x {
                    Ok(o) => format!("ok duplicate={}", o.duplicate),
                    Err(e) => format!("{:?}", e.code),
                }
            );
        }
    }
    drop(c);
    srv.shutdown();
    let (srv, mut c) = env.start(Some(64));
    println!(
        "C2T8   T8-F après redémarrage : 1={} 2={} 3={} 4={}",
        present(&mut c, 1),
        present(&mut c, 2),
        present(&mut c, 3),
        present(&mut c, 4)
    );
    drop(c);
    srv.shutdown();

    // T8-G: claim batch 256, partially invalid ack batch (replayed reservations).
    let env = Env::new("g", 1, 0, 0);
    let (srv, mut c) = env.start(None);
    push_batch(&mut c, (1..=250).map(|i| preq(i, 16)).collect());
    push_batch(&mut c, (251..=256).map(|i| preq(i, 16)).collect());
    let b = walk(&env.root, 1);
    let cl = match c
        .call(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 60_000,
            max: 256,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::ClaimBatch(v) => v,
        x => panic!("{x:?}"),
    };
    show(
        &format!("T8-G claim batch (reçus={})", cl.len()),
        cl.len() as u64 * CLAIM_WIRE,
        &b,
        &walk(&env.root, 1),
        0,
    );
    let first: Vec<Reservation> = cl.iter().take(56).map(rsv).collect();
    c.call(&Request::AckBatch(first.clone())).unwrap();
    let b = walk(&env.root, 1);
    let mut mix: Vec<Reservation> = cl.iter().skip(56).map(rsv).collect();
    mix.extend(first);
    let n_mix = mix.len();
    let r = c.call(&Request::AckBatch(mix)).unwrap();
    let valid = cl.len() - 56;
    show(
        &format!("T8-G ack batch {n_mix} dont {valid} valides, 56 rejoués"),
        valid as u64 * ACK_WIRE,
        &b,
        &walk(&env.root, 1),
        0,
    );
    if let Response::AckBatch(v) = r {
        println!(
            "C2T8   T8-G ack: acceptés={} refusés={}",
            v.iter().filter(|x| x.is_none()).count(),
            v.iter().filter(|x| x.is_some()).count()
        );
    }
    drop(c);
    srv.shutdown();

    // T8-H: lease expirations interleaved with push batches.
    let env = Env::new("h", 1, 0, 0);
    let (srv, mut c) = env.start(None);
    push_batch(&mut c, (1..=200).map(|i| preq(i, 16)).collect());
    let cl = match c
        .call(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 400,
            max: 200,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::ClaimBatch(v) => v.len(),
        x => panic!("{x:?}"),
    };
    let b = walk(&env.root, 1);
    std::thread::sleep(Duration::from_millis(250));
    let t0 = std::time::Instant::now();
    let mut sent = 0u64;
    let mut batchno = 1u128;
    while t0.elapsed() < Duration::from_millis(500) {
        push_batch(
            &mut c,
            (0..50).map(|i| preq((batchno << 20) | i, 16)).collect(),
        );
        sent += 50;
        batchno += 1;
        std::thread::sleep(Duration::from_millis(15));
    }
    std::thread::sleep(Duration::from_millis(300));
    let a = walk(&env.root, 1);
    let new: Vec<_> = a.recs[b.recs.len()..].to_vec();
    let retries = new.iter().filter(|r| r.0 == 5).count();
    let dead = new.iter().filter(|r| r.0 == 6).count();
    let pushes = new.iter().filter(|r| r.0 == 1).count();
    // An expiration record (type 5/6) between two pushes of the same batch (same id >> 20)?
    let mut inside = 0;
    for w in new.windows(3) {
        if w[0].0 == 1
            && w[2].0 == 1
            && (w[1].0 == 5 || w[1].0 == 6)
            && (w[0].2 >> 20) == (w[2].2 >> 20)
            && (w[0].2 >> 20) != 0
        {
            inside += 1;
        }
    }
    show(
        &format!("T8-H {cl} leases expirées + {sent} pushs"),
        sent * push_wire(16),
        &b,
        &a,
        0,
    );
    println!("C2T8   T8-H records: push={pushes} retry={retries} dead={dead} ; expirations intercalées au milieu d'un même batch={inside} ; octets autonomes={}", retries as u64 * 52 + dead as u64 * 44);
    drop(c);
    srv.shutdown();
    for n in ["ab", "c", "d", "e", "f", "g", "h"] {
        let _ = std::fs::remove_dir_all(
            std::env::temp_dir().join(format!("se-c2t8-{n}-{}", std::process::id())),
        );
    }
}
