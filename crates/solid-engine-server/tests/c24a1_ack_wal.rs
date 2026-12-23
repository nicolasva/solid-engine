//! C2.4-a1 (D7): the WAL itself is decoded. An AckBatch above 1024 emits no acknowledgement record at all, and the
//! valid acknowledgements that follow are recorded exactly once, with the identities that were acknowledged.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Server;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 8] = b"SEWAL\0\0\x01";
const HEADER: usize = 32;

fn wal_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            wal_files(&path, out);
        } else if std::fs::read(&path)
            .map(|d| d.starts_with(MAGIC))
            .unwrap_or(false)
        {
            out.push(path);
        }
    }
}

/// Every record of every WAL segment, decoded with the engine's own decoder, with the CRC verified.
fn decode_wal(dir: &Path) -> Vec<Record> {
    let mut files = Vec::new();
    wal_files(dir, &mut files);
    files.sort();
    let mut records = Vec::new();
    for file in files {
        let data = std::fs::read(file).unwrap();
        let mut off = MAGIC.len();
        while off < data.len() {
            let rest = &data[off..];
            let len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
            let total = HEADER + len + 4;
            assert!(rest.len() >= total, "truncated record");
            let crc = u32::from_le_bytes(rest[total - 4..total].try_into().unwrap());
            assert_eq!(crc32fast::hash(&rest[..total - 4]), crc, "crc");
            let job_id = u128::from_le_bytes(rest[16..32].try_into().unwrap());
            records.push(Record::decode(rest[5], job_id, &rest[HEADER..HEADER + len]).unwrap());
            off += total;
        }
    }
    records
}

fn start(dir: &Path, mode: Durability) -> (Server, String) {
    let mut cfg = Config::default();
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    cfg.engine.shards = 1;
    cfg.storage.durability = mode;
    cfg.storage.data_dir = Some(dir.to_string_lossy().into_owned());
    let server = Server::start(cfg).unwrap();
    let addr = server.tcp_addr().unwrap().to_string();
    (server, addr)
}

fn claim_all(c: &mut Client<std::net::TcpStream>, total: usize) -> Vec<ClaimedJob> {
    let mut all = Vec::new();
    while all.len() < total {
        let Response::ClaimBatch(mut jobs) = c
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 600_000,
                max: 1024,
                wait_ms: 0,
            })
            .unwrap()
        else {
            panic!()
        };
        assert!(!jobs.is_empty());
        all.append(&mut jobs);
    }
    all
}

fn reservations(jobs: &[ClaimedJob]) -> Vec<Reservation> {
    jobs.iter()
        .map(|j| Reservation {
            job_id: j.job_id,
            reservation_id: j.reservation_id,
            fencing_token: j.fencing_token,
        })
        .collect()
}

fn acks(records: &[Record]) -> Vec<u128> {
    records
        .iter()
        .filter_map(|r| {
            if let Record::Ack { job_id, .. } = r {
                Some(*job_id)
            } else {
                None
            }
        })
        .collect()
}

fn run(mode: Durability, tag: &str) {
    let dir = std::env::temp_dir().join(format!("c24a1-ackwal-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let n = 1500usize;
    let (server, addr) = start(&dir, mode);
    let mut c = Client::connect_tcp(&addr).unwrap();
    for id in 1..=n as u128 {
        let r = Request::PushJob(PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 0,
            delay_ms: 0,
            partition_key: vec![],
            payload: vec![1],
        });
        assert!(matches!(c.call(&r).unwrap(), Response::Push(_)));
    }
    let jobs = claim_all(&mut c, n);
    let ids: BTreeSet<u128> = jobs.iter().map(|j| j.job_id).collect();
    assert_eq!(ids.len(), n);
    for size in [1025usize, 1500] {
        let Response::Error(e) = c
            .call(&Request::AckBatch(reservations(&jobs[..size])))
            .unwrap()
        else {
            panic!("{size} must be refused")
        };
        assert_eq!(e.code, ErrorCode::BadRequest);
    }
    let stats = |c: &mut Client<std::net::TcpStream>| match c
        .call(&Request::GetQueueStats {
            channel_id: Some(1),
        })
        .unwrap()
    {
        Response::Stats(s) => s,
        other => panic!("{other:?}"),
    };
    let st = stats(&mut c);
    assert_eq!(
        (st.claimed, st.completed),
        (n as u64, 0),
        "{tag}: reservations kept after refusal"
    );
    let live = decode_wal(&dir);
    assert_eq!(
        live.iter()
            .filter(|r| matches!(r, Record::Push { .. }))
            .count(),
        n
    );
    assert_eq!(
        live.iter()
            .filter(|r| matches!(r, Record::Claim { .. }))
            .count(),
        n
    );
    assert!(
        acks(&live).is_empty(),
        "{tag}: a refused AckBatch must leave no acknowledgement record"
    );

    let held = reservations(&jobs);
    for part in [&held[..1024], &held[1024..]] {
        let Response::AckBatch(results) = c.call(&Request::AckBatch(part.to_vec())).unwrap() else {
            panic!()
        };
        assert!(
            results.iter().all(Option::is_none),
            "{tag}: valid batches are applied"
        );
    }
    drop(c);
    server.shutdown();
    let acked = acks(&decode_wal(&dir));
    assert_eq!(acked.len(), n, "{tag}: one acknowledgement record per job");
    assert_eq!(
        acked.iter().copied().collect::<BTreeSet<_>>(),
        ids,
        "{tag}: identities match the reservations"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn refused_ackbatch_leaves_no_ack_record_balanced() {
    run(Durability::Balanced, "balanced");
}

#[test]
fn refused_ackbatch_leaves_no_ack_record_strict() {
    run(Durability::Strict, "strict");
}
