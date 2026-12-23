//! P4-c2 / WD6 (D871, D887–D889): compatibility of the recovered state with `max_payload_bytes`.
//! Oracle: `StorageError::ConfigIncompatible` vs `Corrupt`, directory bytes before/after a refusal (no write,
//! no truncation, no incarnation), then successful recovery under a compatible configuration.
use super::*;
use solid_engine_core::config::Config;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_wal::record::HEADER_LEN as RECORD_HEADER_LEN;
use solid_wal::segment::{list_numbered as list, MAGIC as SEGMENT_MAGIC};
use std::collections::BTreeMap;
use std::path::PathBuf;

const BIG: usize = 60 * 1024;

fn cfg_with(max_payload: usize) -> Arc<Config> {
    let mut c = Config::default();
    c.jobs.retry.jitter = 0.0;
    c.limits.max_payload_bytes = max_payload;
    Arc::new(c)
}

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "solid-engine-wd6-{tag}-{}-{}",
            std::process::id(),
            now_ms()
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }

    /// Name -> bytes of all files (except LOCK, held by the process).
    fn image(&self) -> BTreeMap<String, Vec<u8>> {
        fs::read_dir(&self.0)
            .unwrap()
            .map(|e| e.unwrap())
            .filter(|e| e.file_name() != "LOCK")
            .map(|e| {
                (
                    e.file_name().to_string_lossy().into_owned(),
                    fs::read(e.path()).unwrap(),
                )
            })
            .collect()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn req(id: u128, len: usize, max_attempts: u32) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts,
        delay_ms: 0,
        partition_key: vec![],
        payload: (0..len).map(|i| (i as u8) ^ (id as u8)).collect(),
    }
}

fn expected_payload(id: u128, len: usize) -> Vec<u8> {
    req(id, len, 0).payload
}

/// Is the expected payload present, byte for byte, in the snapshot image of the recovered state?
fn has_payload(shard: &Shard, id: u128, len: usize) -> bool {
    let want = expected_payload(id, len);
    shard
        .encode_snapshot()
        .windows(len)
        .any(|w| w == want.as_slice())
}

fn persist(shard: &mut Shard, wal: &mut Wal) {
    wal.append(&shard.take_log()).unwrap();
    wal.sync().unwrap();
}

fn rsv(c: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
}

fn is_incompat<T>(r: &std::result::Result<T, StorageError>) -> bool {
    matches!(r, Err(StorageError::ConfigIncompatible(_)))
}

/// Refusal under `small`, with no effect on the directory, then recovery and intact payload under `big`.
fn refuse_then_recover(d: &Dir, small: Arc<Config>, big: Arc<Config>, ids: &[(u128, usize)]) {
    let auth = solid_engine_core::incarnation::DirAuthority::acquire(&d.0).unwrap();
    let before = d.image();
    for durable in [false, true] {
        let r = if durable {
            recover_shard_durable(&auth, &d.0, 0, small.clone())
        } else {
            recover_shard(&d.0, 0, small.clone())
        };
        assert!(
            is_incompat(&r),
            "durable={durable} : ConfigIncompatible attendu, obtenu {:?}",
            r.as_ref().err()
        );
        let msg = r.err().unwrap().to_string();
        assert!(
            msg.contains("not corrupt") && msg.contains("limits.max_payload_bytes"),
            "{msg}"
        );
        assert_eq!(
            d.image(),
            before,
            "durable={durable} : le refus a modifié le répertoire"
        );
    }
    let (mut shard, mut wal) = recover_shard(&d.0, 0, big).unwrap();
    shard.set_incarnation(1);
    for (id, len) in ids {
        assert!(has_payload(&shard, *id, *len), "payload {id}");
    }
    persist(&mut shard, &mut wal);
}

#[test]
fn w1_wal_only_active_big_job_refused_then_recovered() {
    let d = Dir::new("w1");
    let big = cfg_with(64 * 1024);
    let (mut s, mut w) = recover_shard(&d.0, 0, big.clone()).unwrap();
    s.set_incarnation(1);
    s.push(req(1, BIG, 0), now_ms()).unwrap();
    persist(&mut s, &mut w);
    drop((s, w));
    refuse_then_recover(&d, cfg_with(4 * 1024), big, &[(1, BIG)]);
}

#[test]
fn w2_snapshot_only_and_snapshot_plus_wal_suffix() {
    for suffix_big in [false, true] {
        let d = Dir::new("w2");
        let big = cfg_with(64 * 1024);
        let (mut s, mut w) = recover_shard(&d.0, 0, big.clone()).unwrap();
        s.set_incarnation(1);
        s.push(req(1, if suffix_big { 100 } else { BIG }, 0), now_ms())
            .unwrap();
        persist(&mut s, &mut w);
        w.snapshot(&s.encode_snapshot()).unwrap();
        if suffix_big {
            s.push(req(2, BIG, 0), now_ms()).unwrap();
            persist(&mut s, &mut w);
        }
        drop((s, w));
        let ids: Vec<(u128, usize)> = if suffix_big {
            vec![(1, 100), (2, BIG)]
        } else {
            vec![(1, BIG)]
        };
        refuse_then_recover(&d, cfg_with(4 * 1024), big, &ids);
    }
}

/// D889: an old large record whose job is terminal does not make the final state incompatible.
#[test]
fn w3_terminal_big_jobs_do_not_block_compatible_recovery() {
    for how in ["ack", "cancel", "dead", "snapshot_after_ack"] {
        let d = Dir::new("w3");
        let big = cfg_with(64 * 1024);
        let (mut s, mut w) = recover_shard(&d.0, 0, big.clone()).unwrap();
        s.set_incarnation(1);
        s.push(req(1, BIG, 1), now_ms()).unwrap();
        s.push(req(2, 10, 0), now_ms()).unwrap();
        match how {
            "cancel" => s.cancel(1, now_ms()).unwrap(),
            _ => {
                let c = s.claim(1, 60_000, now_ms()).unwrap().unwrap();
                assert_eq!(c.job_id, 1);
                if how == "dead" {
                    s.nack(rsv(&c), NackKind::Fail, now_ms()).unwrap();
                } else {
                    s.ack(rsv(&c), now_ms()).unwrap();
                }
            }
        }
        persist(&mut s, &mut w);
        if how == "snapshot_after_ack" {
            w.snapshot(&s.encode_snapshot()).unwrap();
        }
        drop((s, w));
        let small = cfg_with(4 * 1024);
        let (mut s, _w) = recover_shard(&d.0, 0, small).unwrap_or_else(|e| panic!("{how} : {e}"));
        s.set_incarnation(1);
        assert!(has_payload(&s, 2, 10), "{how}");
        assert!(
            !has_payload(&s, 1, BIG),
            "{how} : un job terminal ne retient pas son payload"
        );
    }
}

/// Still-reservable job (Ready, Scheduled, Claimed): refused under small config; compatible under large.
#[test]
fn w4_every_active_state_is_incompatible() {
    for state in ["ready", "scheduled", "claimed"] {
        let d = Dir::new("w4");
        let big = cfg_with(64 * 1024);
        let (mut s, mut w) = recover_shard(&d.0, 0, big.clone()).unwrap();
        s.set_incarnation(1);
        let mut r = req(1, BIG, 0);
        if state == "scheduled" {
            r.delay_ms = 3_600_000;
        }
        s.push(r, now_ms()).unwrap();
        if state == "claimed" {
            s.claim(1, 3_600_000, now_ms()).unwrap().unwrap();
        }
        persist(&mut s, &mut w);
        drop((s, w));
        refuse_then_recover(&d, cfg_with(4 * 1024), big, &[(1, BIG)]);
    }
}

/// Exact boundary: limit == accepted size, limit - 1 refused.
#[test]
fn w5_exact_boundary() {
    let d = Dir::new("w5");
    let (mut s, mut w) = recover_shard(&d.0, 0, cfg_with(64 * 1024)).unwrap();
    s.set_incarnation(1);
    s.push(req(1, BIG, 0), now_ms()).unwrap();
    persist(&mut s, &mut w);
    drop((s, w));
    assert!(is_incompat(&recover_shard(&d.0, 0, cfg_with(BIG - 1))));
    let (s, w) = recover_shard(&d.0, 0, cfg_with(BIG)).expect("limite == taille");
    drop((s, w));
    recover_shard(&d.0, 0, cfg_with(BIG + 1)).expect("limite + 1");
}

/// Q-C10 maintained: a truly corrupted record stays `Corrupt`, never `ConfigIncompatible`, and nothing is allocated
/// from an absurd declared length (the length is compared to the structural bound, then to the bytes present).
#[test]
fn w6_real_corruption_stays_corrupt_and_huge_length_is_bounded() {
    for mutation in ["crc", "absurd_len", "big_valid_len_truncated"] {
        let d = Dir::new("w6");
        let big = cfg_with(64 * 1024);
        let (mut s, mut w) = recover_shard(&d.0, 0, big.clone()).unwrap();
        s.set_incarnation(1);
        s.push(req(1, BIG, 0), now_ms()).unwrap();
        persist(&mut s, &mut w);
        drop((s, w));
        let seg = list(&d.0, "wal-", ".log").unwrap().pop().unwrap().1;
        let mut data = fs::read(&seg).unwrap();
        let off = SEGMENT_MAGIC.len();
        match mutation {
            "crc" => data[off + RECORD_HEADER_LEN + 7] ^= 0xFF,
            "absurd_len" => data[off..off + 4].copy_from_slice(&u32::MAX.to_le_bytes()),
            _ => data.truncate(data.len() - 100),
        }
        fs::write(&seg, &data).unwrap();
        let r = recover_shard(&d.0, 0, cfg_with(4 * 1024));
        assert!(
            matches!(r, Err(StorageError::Corrupt(_))),
            "{mutation} : {:?}",
            r.err()
        );
        assert_eq!(
            fs::read(&seg).unwrap(),
            data,
            "{mutation} : segment modifié"
        );
    }
}
