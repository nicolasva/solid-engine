//! C2.3 D2: executable witnesses of C-1, C-2/C-3, C-4, C-5, C-6 on HEAD e5f5ad5 (no fix).
//! Each test prints `C23 <witness> ...` and ASSERTS the current (abnormal) behavior: it must be inverted after the fix.
//! Categories: [API] reachable via the normal API; [PANNE] reachable after a failure (WAL produced by the engine);
//! [ART] artificially built WAL; [LECTURE] established by reading only.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_server::Server;
use std::sync::Arc;

const SH: usize = 2;

fn cfg(retention_ms: u64) -> Config {
    let mut c = Config::default();
    c.engine.shards = SH;
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.storage.durability = Durability::Memory;
    c.jobs.completed_retention_ms = retention_ms;
    c
}

fn req(id: u128, ch: u16, pk: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        partition_key: pk.to_vec(),
        payload: vec![ch as u8; 8],
    }
}

/// Partition key k such that shard_for(ch, k) == target.
fn key_on(ch: u16, target: usize) -> Vec<u8> {
    (0u32..)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| shard_for(ch, k, SH) == target)
        .unwrap()
}

/// [API] C-1 on an active job: same id, different channel, same shard.
#[test]
fn w_c1_cross_channel_active() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let k1 = key_on(1, 0);
    let k2 = key_on(2, 0);
    let a = e.push(req(77, 1, &k1)).unwrap();
    let b = e.push(req(77, 2, &k2));
    let v = e.get(77).unwrap();
    let claimed2 = e.try_claim(2, 1000).unwrap();
    println!(
        "C23 C1-actif a.dup={} b={:?} get.channel={} claim(ch2)={:?}",
        a.duplicate,
        b.as_ref()
            .map(|o| o.duplicate)
            .map_err(|x| (x.code, x.message.clone())),
        v.channel_id,
        claimed2.map(|c| c.job_id)
    );
    // After local D2: explicit conflict, no mutation (the ch1 job is intact).
    assert!(
        !a.duplicate
            && b.as_ref()
                .is_err_and(|x| x.message == solid_engine_core::shard::ID_CONFLICT_MSG)
    );
    assert_eq!(v.channel_id, 1);
    s.shutdown();
}

/// [API] C-1 on a `done` entry: the id of a finished job (ch1) blocks a ch2 push during retention.
#[test]
fn w_c1_cross_channel_done() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let k1 = key_on(1, 0);
    let k2 = key_on(2, 0);
    e.push(req(78, 1, &k1)).unwrap();
    let c = e.try_claim(1, 1000).unwrap().unwrap();
    e.ack(Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    })
    .unwrap();
    let b = e.push(req(78, 2, &k2));
    println!(
        "C23 C1-done b={:?} claim(ch2)={:?}",
        b.as_ref()
            .map(|o| o.duplicate)
            .map_err(|x| x.message.clone()),
        e.try_claim(2, 1000).unwrap().map(|c| c.job_id)
    );
    assert!(b.is_err_and(|x| x.message == solid_engine_core::shard::ID_CONFLICT_MSG));
    // Same channel after done: historical deduplication.
    assert!(e.push(req(78, 1, &k1)).unwrap().duplicate);
    s.shutdown();
}

/// [API] Control: same id, same channel, same shard = historical deduplication (must remain).
#[test]
fn w_dedup_same_channel() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let k = key_on(1, 0);
    assert!(!e.push(req(79, 1, &k)).unwrap().duplicate);
    assert!(e.push(req(79, 1, &k)).unwrap().duplicate);
    s.shutdown();
}

/// [API] C-2/C-3 (fixed D4): same id on two shards; Get and Cancel report Ambiguous and mutate nothing.
#[test]
fn w_c3_homonyms_two_shards() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let (k0, k1) = (key_on(1, 0), key_on(1, 1));
    e.push(req(90, 1, &k1)).unwrap();
    e.push(req(90, 1, &k0)).unwrap();
    let g = e.get(90).unwrap_err();
    let c = e.cancel(90).unwrap_err();
    assert_eq!(
        IdentityError::of(&g),
        Some(IdentityError::Ambiguous),
        "{g:?}"
    );
    assert_eq!(
        IdentityError::of(&c),
        Some(IdentityError::Ambiguous),
        "{c:?}"
    );
    assert_ne!(g.code, ErrorCode::NotFound);
    assert_eq!(
        e.stats(Some(1)).unwrap().ready,
        2,
        "aucune mutation malgré Cancel ambigu"
    );
    s.shutdown();
}

/// [shard] C-4 (fixed M1): disappearance then recreation with the same id and channel; the stale token does not mutate B.
#[test]
fn w_c4_stale_token_after_recreation() {
    let mut sh = Shard::new(0, Arc::new(cfg(30)));
    sh.set_incarnation(1);
    sh.push(req(91, 1, b"k"), 1000).unwrap();
    let a = sh.observe(91, 1000).unwrap();
    assert!(a.birth >= 1);
    sh.cancel_if(&a, 1001).unwrap(); // A disappears
    sh.tick(2000); // purge
    sh.push(req(91, 1, b"k"), 2001).unwrap(); // B: same id, same channel
    let b = sh.observe(91, 2001).unwrap();
    assert_ne!(a.birth, b.birth, "recréation = nouveau jeton");
    let e = sh.cancel_if(&a, 2002).unwrap_err();
    assert_eq!(
        IdentityError::of(&e),
        Some(IdentityError::IdentityChanged),
        "{e:?}"
    );
    assert_eq!(sh.get(91, 2002).unwrap().state, JobState::Ready, "B intact");
    sh.cancel_if(&b, 2003).unwrap();
}

/// [shard] M1: the token is stable during Claim, Extend, NACK/Retry of the same job.
#[test]
fn w_m1_token_stable_across_transitions() {
    let mut sh = Shard::new(0, Arc::new(cfg(60_000)));
    sh.set_incarnation(1);
    sh.push(req(7, 1, b"k"), 1000).unwrap();
    let b0 = sh.observe(7, 1000).unwrap().birth;
    let c = sh.claim(1, 1000, 1001).unwrap().unwrap();
    let r = Reservation {
        job_id: 7,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    };
    assert_eq!(sh.observe(7, 1002).unwrap().birth, b0);
    sh.extend_lease(r, 2000, 1003).unwrap();
    assert_eq!(sh.observe(7, 1004).unwrap().birth, b0);
    sh.nack(r, NackKind::Retry { delay_ms: Some(0) }, 1005)
        .unwrap();
    let o = sh.observe(7, 1006).unwrap();
    assert_eq!((o.birth, o.view.state), (b0, JobState::Ready));
    // Distinct tokens for two distinct creations.
    sh.push(req(8, 1, b"k"), 1007).unwrap();
    assert_ne!(sh.observe(8, 1007).unwrap().birth, b0);
}

/// [shard] M1: a token issued by another incarnation is refused without mutation, even if the job exists (replay).
#[test]
fn w_m1_stale_incarnation() {
    let c = Arc::new(cfg(60_000));
    let mut live = Shard::new(0, c.clone());
    live.set_logging(true);
    live.set_incarnation(1);
    live.push(req(9, 1, b"k"), 1000).unwrap();
    let old = live.observe(9, 1000).unwrap();
    let log = live.take_log();
    let mut rep = Shard::new(0, c);
    for r in &log {
        rep.apply(r).unwrap();
    }
    rep.set_incarnation(2);
    let e = rep.cancel_if(&old, 1001).unwrap_err();
    assert_eq!(
        IdentityError::of(&e),
        Some(IdentityError::IdentityChanged),
        "{e:?}"
    );
    assert_eq!(rep.get(9, 1001).unwrap().state, JobState::Ready);
    let fresh = rep.observe(9, 1001).unwrap();
    assert_eq!(fresh.incarnation, 2);
    rep.cancel_if(&fresh, 1002).unwrap();
}

/// [shard] M1: counter exhaustion: clean refusal of creations (no effect), never wraparound or reuse.
#[test]
fn w_m1_counter_exhaustion_no_wrap() {
    let mut sh = Shard::new(0, Arc::new(cfg(60_000)));
    sh.set_incarnation(1);
    sh.force_next_birth(u64::MAX - 1);
    sh.push(req(1, 1, b"k"), 1000).unwrap();
    let last = sh.observe(1, 1000).unwrap();
    assert_eq!(last.birth, u64::MAX - 1);
    let e = sh.push(req(2, 1, b"k"), 1001).unwrap_err();
    assert_eq!(e.message, "birth_counter_exhausted");
    assert!(sh.get(2, 1001).is_err(), "aucun effet");
    // The rest of the lifecycle keeps working.
    let c = sh.claim(1, 1000, 1002).unwrap().unwrap();
    sh.ack(
        Reservation {
            job_id: 1,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
        },
        1003,
    )
    .unwrap();
    sh.force_next_birth(u64::MAX);
    assert_eq!(
        sh.push(req(3, 1, b"k"), 1004).unwrap_err().message,
        "birth_counter_exhausted"
    );
    // Replay: same refusal, no panic.
    let rec = Record::Push {
        job_id: 4,
        channel_id: 1,
        priority: 0,
        max_attempts: 3,
        created_at: 1,
        scheduled_at: 1,
        payload: vec![],
    };
    assert!(sh
        .apply(&rec)
        .unwrap_err()
        .contains("birth_counter_exhausted"));
}

/// [API] Empty full search: NotFound; a single result: success; Cancel mutates exactly that job.
#[test]
fn w_sweep_empty_one_and_cancel() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    assert_eq!(e.get(555).unwrap_err().code, ErrorCode::NotFound);
    assert_eq!(e.cancel(555).unwrap_err().code, ErrorCode::NotFound);
    e.push(req(556, 1, &key_on(1, 1))).unwrap();
    assert_eq!(e.get(556).unwrap().channel_id, 1);
    e.cancel(556).unwrap();
    assert_eq!(e.get(556).unwrap().state, JobState::Cancelled);
    s.shutdown();
}

/// [API/concurrency] Namesake appearing on another shard AFTER the observation: not detectable (R-C23-TOCTOU-1, documented).
/// The conditional Cancel only acts on the observed local identity; the namesake is untouched.
#[test]
fn w_toctou_homonym_after_observation() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    e.push(req(60, 1, &key_on(1, 0))).unwrap();
    let (shard, obs) = e.observe_job(60).unwrap();
    assert_eq!(shard, 0);
    e.push(req(60, 1, &key_on(1, 1))).unwrap(); // concurrent namesake on shard 1
    e.cancel_observed(shard, obs).unwrap();
    assert_eq!(e.stats(Some(1)).unwrap().cancelled, 1);
    assert_eq!(
        e.stats(Some(1)).unwrap().ready,
        1,
        "l'homonyme reste intact"
    );
    s.shutdown();
}

/// [API/real concurrency] Cancel observed against disappearance/recreation with same id, same channel, threads and barrier:
/// never a mutation of a job other than the observed one (payload size = generation).
#[test]
fn w_c4_concurrent_cancel_vs_recreate() {
    use std::sync::Barrier;
    let s = Server::start(cfg(5)).unwrap();
    let e = s.engine();
    let k = key_on(1, 0);
    let mut wrong = 0;
    let mut stale = 0;
    for gen in 1..=60usize {
        let mut r = req(70, 1, &k);
        r.payload = vec![0; gen];
        e.push(r).unwrap();
        let (shard, obs) = e.observe_job(70).unwrap();
        assert_eq!(obs.view.payload_length as usize, gen);
        let bar = Arc::new(Barrier::new(2));
        let (e2, b2) = (e.clone(), bar.clone());
        let t = std::thread::spawn(move || {
            b2.wait();
            // Disappearance then recreation (next generation) while the other thread cancels.
            let _ = e2.cancel_observed(shard, obs).is_ok();
        });
        bar.wait();
        // Concurrent: cancels the observed identity via another path, lets the trace expire, recreates.
        let _ = e.cancel(70);
        t.join().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(12));
        let _ = e.get(70);
        let mut r2 = req(70, 1, &k);
        r2.payload = vec![0; gen + 1000];
        e.push(r2).unwrap();
        // Cancel with the generation gen token: must be refused (stale token) and not touch generation gen+1000.
        match e.cancel_observed(shard, obs) {
            Err(x) if IdentityError::of(&x) == Some(IdentityError::IdentityChanged) => stale += 1,
            Err(_) => {}
            Ok(()) => wrong += 1,
        }
        let v = e.get(70).unwrap();
        assert_eq!(
            v.state,
            JobState::Ready,
            "la recréation n'a pas été annulée (gen {gen})"
        );
        e.cancel(70).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(12));
        let _ = e.get(70);
    }
    println!("C23 C4-concurrent stale_refus={stale} mutations_sur_mauvais_job={wrong}");
    assert_eq!(wrong, 0);
    s.shutdown();
}

/// [API] ACK/NACK/Extend with namesakes on two shards: each reservation acts on its own shard.
#[test]
fn w_reservations_with_homonyms() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    e.push(req(61, 1, &key_on(1, 0))).unwrap();
    e.push(req(61, 1, &key_on(1, 1))).unwrap();
    let mut rs = Vec::new();
    while let Some(c) = e.try_claim(1, 5000).unwrap() {
        rs.push(Reservation {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
        });
    }
    assert_eq!(rs.len(), 2);
    e.ack(rs[0]).unwrap();
    e.extend_lease(rs[1], 1000).unwrap();
    e.nack(rs[1], NackKind::Retry { delay_ms: Some(0) })
        .unwrap();
    let st = e.stats(Some(1)).unwrap();
    assert_eq!((st.completed, st.ready), (1, 1));
    assert!(e.ack(rs[0]).is_err(), "réservation consommée");
    s.shutdown();
}

/// [shard] Legitimate reuse after the terminal trace expires, including with another channel: replay accepts it.
#[test]
fn w_legit_reuse_other_channel_replays() {
    let c = Arc::new(cfg(30));
    let mut live = Shard::new(0, c.clone());
    live.set_logging(true);
    live.set_incarnation(1);
    live.push(req(5, 1, b"k"), 1000).unwrap();
    let cl = live.claim(1, 1000, 1001).unwrap().unwrap();
    live.ack(
        Reservation {
            job_id: 5,
            reservation_id: cl.reservation_id,
            fencing_token: cl.fencing_token,
        },
        1002,
    )
    .unwrap();
    assert!(
        live.push(req(5, 2, b"k"), 1010).is_err(),
        "pendant la rétention : conflit"
    );
    live.tick(1500);
    assert!(!live.push(req(5, 2, b"k"), 1501).unwrap().duplicate);
    let log = live.take_log();
    let mut rep = Shard::new(0, c);
    for r in &log {
        rep.apply(r).expect("séquence historiquement valide");
    }
    assert_eq!(rep.get(5, 1501).unwrap().channel_id, 2);
}

/// [shard, ART] Inconsistent recovery: refusal with no mutation (data preserved).
#[test]
fn w_c6_artificial_refused() {
    let mut rep = Shard::new(0, Arc::new(cfg(60_000)));
    let p = |ch| Record::Push {
        job_id: 6,
        channel_id: ch,
        priority: 0,
        max_attempts: 3,
        created_at: 10,
        scheduled_at: 10,
        payload: vec![ch as u8],
    };
    rep.apply(&p(1)).unwrap();
    rep.apply(&p(1)).unwrap(); // identical repetition: ignored
    let e = rep.apply(&p(2)).unwrap_err();
    assert!(e.starts_with("replay_conflict"), "{e}");
    assert_eq!(
        rep.get(6, 11).unwrap().channel_id,
        1,
        "le job d'origine est intact"
    );
    assert_eq!(rep.sizes()[0], 1);
}

/// [storage, ART] The refusal propagates up to `recover_shard` (open refused); WAL unchanged on disk.
#[test]
fn w_c6_artificial_wal_refuses_open() {
    use solid_engine_storage::{recover_shard, StorageError};
    let dir = std::env::temp_dir().join(format!("c23-c6-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut c = cfg(60_000);
    c.storage.durability = Durability::Balanced;
    let c = Arc::new(c);
    {
        let (_sh, mut wal) = recover_shard(&dir, 0, c.clone()).unwrap();
        let p = |ch| Record::Push {
            job_id: 6,
            channel_id: ch,
            priority: 0,
            max_attempts: 3,
            created_at: 10,
            scheduled_at: 10,
            payload: vec![ch as u8],
        };
        wal.append(&[p(1), p(2)]).unwrap();
    }
    let snap = |d: &std::path::Path| {
        let mut v: Vec<_> = std::fs::read_dir(d)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        v.sort();
        v.into_iter()
            .map(|p| (p.clone(), std::fs::read(p).unwrap()))
            .collect::<Vec<_>>()
    };
    let before = snap(&dir);
    match recover_shard(&dir, 0, c.clone()) {
        Err(StorageError::Corrupt(m)) => assert!(m.contains("replay refused"), "{m}"),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("ouverture acceptée malgré l'incohérence"),
    }
    assert_eq!(snap(&dir), before, "aucune réparation destructive");
    let _ = std::fs::remove_dir_all(&dir);
}

/// [shard] Snapshot: tokens are reassigned (u64, unique) and a conditional Cancel works after restoration.
#[test]
fn w_snapshot_restore_births() {
    let c = Arc::new(cfg(60_000));
    let mut sh = Shard::new(0, c.clone());
    sh.set_incarnation(1);
    for i in 1..=5u128 {
        sh.push(req(i, 1, b"k"), 1000).unwrap();
    }
    let data = sh.encode_snapshot();
    let mut r = Shard::from_snapshot(0, c, &data).unwrap();
    r.set_incarnation(2);
    let mut births: Vec<u64> = (1..=5u128)
        .map(|i| r.observe(i, 1001).unwrap().birth)
        .collect();
    births.sort();
    births.dedup();
    assert_eq!(births.len(), 5);
    assert!(births.iter().all(|b| *b >= 1));
    let o = r.observe(3, 1001).unwrap();
    r.cancel_if(&o, 1002).unwrap();
}

/// [API] Blocked (unresponsive) shard: the search ends within the deadline, technical error, no mutation.
#[cfg(feature = "snapshot-fault-injection")]
#[test]
fn w_sweep_stalled_shard_terminates() {
    use std::sync::atomic::Ordering::SeqCst;
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    e.push(req(80, 1, &key_on(1, 1))).unwrap();
    solid_engine_server::engine::SWEEP_TIMEOUT_MS.store(300, SeqCst);
    let gate = e.stall_shard(0);
    let t = std::time::Instant::now();
    let g = e.get(80);
    let c = e.cancel(80);
    let miss = e.get(81);
    let dt = t.elapsed();
    gate.release();
    solid_engine_server::engine::SWEEP_TIMEOUT_MS.store(5000, SeqCst);
    println!(
        "C23 stall get={:?} cancel={:?} miss={:?} dt={:?}",
        g.as_ref().map_err(|x| x.code),
        c.as_ref().map_err(|x| x.code),
        miss.as_ref().map_err(|x| x.code),
        dt
    );
    assert!(g.is_err() && c.is_err() && miss.is_err());
    assert!(
        g.unwrap_err().code != ErrorCode::NotFound && miss.unwrap_err().code != ErrorCode::NotFound
    );
    assert!(dt < std::time::Duration::from_secs(3));
    assert_eq!(e.get(80).unwrap().state, JobState::Ready, "aucune mutation");
    s.shutdown();
}

/// [PANNE] C-6 with a WAL produced by the engine: legitimate id reuse after purge, then replay.
/// Replay does not call `tick` between Ack and the 2nd Push: the done entry and the active job coexist until `finish_recovery`.
#[test]
fn w_c6_replay_legit_reuse() {
    let mut c = cfg(30);
    c.storage.durability = Durability::Memory;
    let c = Arc::new(c);
    let mut live = Shard::new(0, c.clone());
    live.set_logging(true);
    live.set_incarnation(1);
    let t0 = 1_000_000u64;
    live.push(req(5, 1, b"k"), t0).unwrap();
    let cl = live.claim(1, 1000, t0 + 1).unwrap().unwrap();
    live.ack(
        Reservation {
            job_id: 5,
            reservation_id: cl.reservation_id,
            fencing_token: cl.fencing_token,
        },
        t0 + 2,
    )
    .unwrap();
    live.tick(t0 + 500); // purge (30 ms retention)
    assert!(
        !live.push(req(5, 1, b"k"), t0 + 501).unwrap().duplicate,
        "réutilisation légitime après rétention"
    );
    let log = live.take_log();
    println!(
        "C23 C6 wal={:?}",
        log.iter().map(|r| r.record_type()).collect::<Vec<_>>()
    );
    let mut rep = Shard::new(0, c.clone());
    for r in &log {
        rep.apply(r).expect("séquence historiquement valide");
    }
    let before = rep.sizes()[0];
    let v_pre = rep.get(5, t0 + 501).unwrap(); // read before finish_recovery (tick at t0+501: done already purged)
    rep.set_incarnation(2);
    rep.finish_recovery(t0 + 1000);
    let v = rep.get(5, t0 + 1000).unwrap();
    println!(
        "C23 C6 entrées(jobs+done)_avant_finish={before} état_get_t0+501={:?} état_final={:?}",
        v_pre.state, v.state
    );
    // Expected result of a consistent engine: a single Ready/Retry-able job (reuse), no inherited Completed state.
    assert!(
        v.state != JobState::Completed,
        "témoin inverse : si Completed, l'identité active a été masquée par done"
    );
}

/// [API/read] C-5: difference between certain absence / observed / incomplete. A healthy shard contains the id: Ok despite an unavailable shard
/// is not distinguishable from a certain single result. Requires direct Linux (REACTOR_PANIC_SHARD): ignored here.
#[cfg(feature = "snapshot-fault-injection")]
#[test]
#[ignore = "Linux direct (SOLID_ENGINE_REACTORS=1 SOLID_ENGINE_REACTOR_DIRECT=1)"]
fn w_c5_unavailable_shard() {
    use solid_engine_server::engine::{fault, mailbox_close_counters};
    use std::sync::atomic::Ordering::SeqCst;
    if std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_err() {
        println!("C23 C5 non exécuté (hors Linux direct)");
        return;
    }
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    e.push(req(95, 1, &key_on(1, 1))).unwrap();
    fault::REACTOR_PANIC_NEEDS_CMD.store(false, SeqCst);
    let before = mailbox_close_counters()[0];
    fault::REACTOR_PANIC_SHARD.store(0, SeqCst);
    let t = std::time::Instant::now();
    while mailbox_close_counters()[0] <= before {
        assert!(t.elapsed().as_secs() < 15);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let found = e.get(95);
    let absent = e.get(96);
    let cancel = e.cancel(95);
    println!(
        "C23 C5 present={:?} absent={:?} cancel={:?}",
        found.as_ref().map_err(|x| x.code),
        absent.as_ref().map_err(|x| x.code),
        cancel.as_ref().map_err(|x| x.code)
    );
    // Incomplete search: never a "certain" success, never NotFound, no mutation.
    assert!(found.is_err() && found.unwrap_err().code != ErrorCode::NotFound);
    assert!(absent.is_err() && absent.unwrap_err().code != ErrorCode::NotFound);
    assert!(cancel.is_err());
    s.shutdown();
}

/// [API] PushBatch: individual results (new, legitimate duplicate, conflict), partial success, order preserved.
#[test]
fn q_pushbatch_partial_conflicts() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    let (k1, k2) = (key_on(1, 0), key_on(2, 0));
    e.push(req(120, 1, &k1)).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    e.push_many_async(
        vec![
            req(121, 1, &k1),
            req(120, 2, &k2),
            req(120, 1, &k1),
            req(122, 2, &k2),
        ],
        move |r| tx.send(r).unwrap(),
    );
    let r = rx.recv().unwrap();
    let show: Vec<String> = r
        .iter()
        .map(|x| match x {
            Ok(o) => format!("ok dup={}", o.duplicate),
            Err(e) => format!("err {:?}", e.code),
        })
        .collect();
    println!("C23 PB {show:?}");
    assert!(matches!(&r[0], Ok(o) if !o.duplicate));
    assert!(matches!(&r[1], Err(x) if x.message == solid_engine_core::shard::ID_CONFLICT_MSG));
    assert!(matches!(&r[2], Ok(o) if o.duplicate));
    assert!(matches!(&r[3], Ok(o) if !o.duplicate));
    s.shutdown();
}

/// [API] Auto-id: never an IdConflict (C2.1: regeneration).
#[test]
fn q_auto_id_unaffected() {
    let s = Server::start(cfg(60_000)).unwrap();
    let e = s.engine();
    for ch in 1..=3u16 {
        let o = e.push(req(0, ch, &key_on(ch, 0))).unwrap();
        assert!(!o.duplicate && o.job_id != 0);
    }
    s.shutdown();
}
