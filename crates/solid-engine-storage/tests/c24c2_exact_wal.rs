//! C2.4-c2 / D92: targeted witnesses of record type 8 (PushExact), of the v3 snapshot and of CHANNELS validation at recovery.
//! Controlled time, no general campaign. Logic and persistence witnesses on a test WAL; no physical qualification.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_storage::channels::{ChannelRegistry, Resolved};
use solid_engine_storage::{
    lock_data_dir, recover_shard_at, recover_shard_exact_at, ExactValidator, StorageError, Wal,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const T0: u64 = 1_700_000_000_000;
const RET: u64 = 100;

fn cfg() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = 1;
    c.storage.durability = Durability::Strict;
    c.jobs.completed_retention_ms = RET;
    c.jobs.dead_retention_ms = RET;
    c.jobs.retry.jitter = 0.0;
    Arc::new(c)
}

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("se-c2exact-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn req(id: u128, tag: u8) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 0,
        priority: 0,
        max_attempts: 2,
        delay_ms: 0,
        partition_key: b"k".to_vec(),
        payload: vec![tag; 5],
    }
}
fn leg(id: u128, ch: u16, tag: u8) -> PushRequest {
    PushRequest {
        channel_id: ch,
        ..req(id, tag)
    }
}
fn tok(c: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    }
}
fn flush(s: &mut Shard, w: &mut Wal) {
    let recs = s.take_log();
    if !recs.is_empty() {
        w.append(&recs).unwrap();
        w.sync().unwrap();
    }
}
fn set(ids: &'static [u32]) -> ExactValidator {
    Arc::new(move |c| ids.iter().any(|&i| ChannelRef::exact(i).unwrap() == c))
}
fn open(
    dir: &Path,
    v: ExactValidator,
    now: u64,
) -> std::result::Result<(Shard, Wal), StorageError> {
    recover_shard_exact_at(dir, 0, cfg(), now, v).map(|(mut s, w)| {
        s.set_incarnation(1);
        (s, w)
    })
}
fn dir_bytes(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.path().is_file())
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}
fn fresh(dir: &Path, v: ExactValidator) -> (Shard, Wal) {
    let (mut s, w) = open(dir, v, T0).unwrap();
    s.set_logging(true);
    (s, w)
}
fn view(s: &mut Shard, id: u128, now: u64) -> Option<(ChannelRef, JobState, u64, usize)> {
    s.get_ref(id, now)
        .ok()
        .map(|v| (v.channel, v.state, v.created_at, v.payload_length as usize))
}

#[test]
fn legacy_only_snapshot_stays_v2_and_needs_no_registry() {
    let d = Dir::new("legacy");
    let (mut s, mut w) = fresh(&d.0, set(&[]));
    s.push(leg(1, 3, 1), T0).unwrap();
    s.push(leg(2, 4, 2), T0).unwrap();
    flush(&mut s, &mut w);
    assert!(!s.has_exact());
    let blob = s.encode_snapshot();
    assert!(
        !Shard::snapshot_blob_is_v3(&blob),
        "sans donnée Exact : format v2 conservé"
    );
    w.snapshot(&blob).unwrap();
    s.push(leg(3, 3, 3), T0 + 1).unwrap();
    flush(&mut s, &mut w);
    drop(w);
    let (mut r, _) =
        recover_shard_at(&d.0, 0, cfg(), T0 + 2).expect("legacy : aucun validateur requis");
    r.set_incarnation(1);
    assert_eq!(r.get(3, T0 + 2).unwrap().channel_id, 3);
    assert_eq!(r.get(2, T0 + 2).unwrap().channel_id, 4);
}

#[test]
fn exact_only_wal_replays_and_snapshot_is_v3_with_suffix() {
    let d = Dir::new("exact");
    let v = set(&[1, 2]);
    let (mut s, mut w) = fresh(&d.0, v.clone());
    let (c1, c2) = (ChannelRef::exact(1).unwrap(), ChannelRef::exact(2).unwrap());
    s.push_ref(c1, req(10, 1), T0).unwrap();
    s.push_ref(c2, req(11, 2), T0).unwrap();
    let c = s.claim_ref(c1, 150, T0 + 1).unwrap().unwrap();
    s.ack(tok(&c), T0 + 2).unwrap();
    flush(&mut s, &mut w);
    let first = s.take_log();
    assert!(first.is_empty());
    let blob = s.encode_snapshot();
    assert!(Shard::snapshot_blob_is_v3(&blob));
    w.snapshot(&blob).unwrap();
    s.push_ref(c2, req(12, 3), T0 + 3).unwrap();
    flush(&mut s, &mut w);
    let live = [10u128, 11, 12].map(|i| view(&mut s, i, T0 + 4));
    drop(w);
    let (mut r, _) = open(&d.0, v, T0 + 4).unwrap();
    assert_eq!([10u128, 11, 12].map(|i| view(&mut r, i, T0 + 4)), live);
    assert_eq!(live[0].unwrap().0, c1);
    assert_eq!(live[1].unwrap().0, c2);
}

#[test]
fn coexistence_terminal_traces_reuse_and_old_segments_purged() {
    let d = Dir::new("coexist");
    let v = set(&[1]);
    let (mut s, mut w) = fresh(&d.0, v.clone());
    let e1 = ChannelRef::exact(1).unwrap();
    s.push(leg(20, 5, 1), T0).unwrap();
    s.push_ref(e1, req(21, 2), T0).unwrap();
    let c = s.claim_ref(e1, 150, T0 + 1).unwrap().unwrap();
    s.ack(tok(&c), T0 + 2).unwrap(); // terminal Exact trace retained in the snapshot
    flush(&mut s, &mut w);
    let blob = s.encode_snapshot();
    assert!(
        Shard::snapshot_blob_is_v3(&blob),
        "trace terminale Exact : v3"
    );
    w.snapshot(&blob).unwrap(); // old covered segments deleted
    let wal_firsts = || -> Vec<String> {
        let mut v: Vec<_> = dir_bytes(&d.0)
            .into_keys()
            .filter(|n| n.starts_with("wal-"))
            .collect();
        v.sort();
        v
    };
    assert!(
        !wal_firsts()
            .iter()
            .any(|n| n.contains("00000000000000000001")),
        "segment initial supprimé : {:?}",
        wal_firsts()
    );
    // purge of the trace, then reuse of the same job_id: other channel (Legacy), then Exact
    let after = T0 + 2 + RET + 5;
    s.push(leg(21, 6, 9), after).unwrap();
    flush(&mut s, &mut w);
    let live = [20u128, 21].map(|i| view(&mut s, i, after + 1));
    assert_eq!(live[1].unwrap().0, ChannelRef::legacy(6));
    drop(w);
    let (mut r, _) = open(&d.0, v.clone(), after + 1).unwrap();
    assert_eq!([20u128, 21].map(|i| view(&mut r, i, after + 1)), live);
    // second snapshot after purge: no more Exact data -> v2, and recovery without a registry becomes possible again
    let (mut s2, mut w2) = (r, open(&d.0, v, after + 1).unwrap().1);
    s2.set_logging(true);
    let _ = &mut w2;
    assert!(
        !s2.has_exact(),
        "trace Exact purgée et réutilisée en Legacy"
    );
    assert!(!Shard::snapshot_blob_is_v3(&s2.encode_snapshot()));
}

#[test]
fn unregistered_or_missing_registry_refuses_recovery_without_touching_data() {
    let d = Dir::new("refuse");
    let v = set(&[1]);
    let (mut s, mut w) = fresh(&d.0, v.clone());
    s.push_ref(ChannelRef::exact(1).unwrap(), req(30, 1), T0)
        .unwrap();
    flush(&mut s, &mut w);
    drop(w);
    let before = dir_bytes(&d.0);
    // Registry absent (no validator), registry not containing the identity, and Legacy-only recovery
    assert!(matches!(
        recover_shard_at(&d.0, 0, cfg(), T0 + 1),
        Err(StorageError::Corrupt(_))
    ));
    assert!(matches!(
        open(&d.0, set(&[]), T0 + 1),
        Err(StorageError::Corrupt(_))
    ));
    assert!(matches!(
        open(&d.0, set(&[2]), T0 + 1),
        Err(StorageError::Corrupt(_))
    ));
    assert_eq!(
        dir_bytes(&d.0),
        before,
        "refus sans modification ni réparation"
    );
    assert!(open(&d.0, v, T0 + 1).is_ok());
}

#[test]
fn snapshot_with_unregistered_exact_ref_is_refused() {
    let d = Dir::new("snapref");
    let v = set(&[1, 2]);
    let (mut s, mut w) = fresh(&d.0, v);
    s.push_ref(ChannelRef::exact(2).unwrap(), req(40, 1), T0)
        .unwrap();
    flush(&mut s, &mut w);
    w.snapshot(&s.encode_snapshot()).unwrap();
    drop(w);
    let before = dir_bytes(&d.0);
    match open(&d.0, set(&[1]), T0 + 1) {
        Err(StorageError::Corrupt(m)) => {
            assert!(m.contains("snapshot") || m.contains("CHANNELS"), "{m}")
        }
        _ => panic!("doit être refusé"),
    }
    assert_eq!(dir_bytes(&d.0), before);
}

#[test]
fn append_refuses_unregistered_exact_record_and_writes_nothing() {
    let d = Dir::new("append");
    let (mut s, mut w) = fresh(&d.0, set(&[1]));
    let bad = Record::PushExact {
        job_id: 50,
        channel: ChannelRef::exact(9).unwrap(),
        priority: 0,
        max_attempts: 1,
        created_at: T0,
        scheduled_at: T0,
        payload: vec![1],
    };
    let before = dir_bytes(&d.0);
    assert!(w.append(&[bad]).is_err());
    assert_eq!(dir_bytes(&d.0), before, "aucun octet écrit");
    // a Legacy record and a valid Exact one pass
    s.push(leg(51, 1, 1), T0).unwrap();
    s.push_ref(ChannelRef::exact(1).unwrap(), req(52, 1), T0)
        .unwrap();
    flush(&mut s, &mut w);
}

#[test]
fn real_registry_publishes_and_validates_across_reopen() {
    let d = Dir::new("registry");
    let lock = lock_data_dir(&d.0, 1).unwrap();
    let reg = Arc::new(ChannelRegistry::open(&lock, &d.0, 1, 100).unwrap());
    let r = match reg.resolve_or_create("billing").unwrap() {
        Resolved::Created(r) | Resolved::Existing(r) => r,
    };
    let rc = reg.clone();
    let v: ExactValidator = Arc::new(move |c| rc.is_published(c));
    assert!(v(r) && !v(ChannelRef::exact(2).unwrap()) && !v(ChannelRef::legacy(1)));
    let (mut s, mut w) = fresh(&d.0, v.clone());
    s.push_ref(r, req(60, 1), T0).unwrap();
    flush(&mut s, &mut w);
    drop(w);
    drop(reg);
    // reopening: the registry is re-read from CHANNELS, never rebuilt
    let reg2 = Arc::new(ChannelRegistry::open(&lock, &d.0, 1, 100).unwrap());
    assert_eq!(reg2.lookup("billing"), Some(r));
    let v2: ExactValidator = Arc::new(move |c| reg2.is_published(c));
    let (mut s2, _) = open(&d.0, v2, T0 + 1).unwrap();
    assert_eq!(s2.get_ref(60, T0 + 1).unwrap().channel, r);
}

/// D89 bench generator (ignored by default): writes a real data directory containing Exact data.
/// `C2_D89_OUT=<dir> C2_D89_MODE=wal|snap`. `wal`: META marker, CHANNELS and type 8 records in the WAL. `snap`: additionally, v3 snapshot,
/// old segments deleted, then WAL suffix.
#[test]
#[ignore]
fn d89_generate_data_dir() {
    let root = PathBuf::from(std::env::var("C2_D89_OUT").expect("C2_D89_OUT"));
    let snap = std::env::var("C2_D89_MODE").as_deref() == Ok("snap");
    std::fs::create_dir_all(&root).unwrap();
    let lock = lock_data_dir(&root, 1).unwrap();
    let reg = Arc::new(ChannelRegistry::open(&lock, &root, 1, 100).unwrap());
    let r = match reg.resolve_or_create("billing").unwrap() {
        Resolved::Created(r) | Resolved::Existing(r) => r,
    };
    let rc = reg.clone();
    let v: ExactValidator = Arc::new(move |c| rc.is_published(c));
    let sd = root.join("shard-0");
    let (mut s, mut w) = fresh(&sd, v);
    s.push(leg(1, 1, 1), T0).unwrap();
    s.push_ref(r, req(2, 2), T0).unwrap();
    let c = s.claim_ref(r, 150, T0 + 1).unwrap().unwrap();
    s.ack(tok(&c), T0 + 2).unwrap();
    flush(&mut s, &mut w);
    if snap {
        let blob = s.encode_snapshot();
        assert!(Shard::snapshot_blob_is_v3(&blob));
        w.snapshot(&blob).unwrap();
        s.push_ref(r, req(3, 3), T0 + 3).unwrap();
        flush(&mut s, &mut w);
    }
}
