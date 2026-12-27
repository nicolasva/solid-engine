//! End-to-end harness: drives released server executables (any revision) over TCP, kills them with SIGKILL under load, restarts the same
//! data directory with the next executable, and judges every job against the history of the operations it had sent.
//!
//!   crash        --servers A,B,.. --dir D --mode strict|balanced --shards N --phases N --seed N [--clients N] [--snapshot-every N]
//!                [--activate-at N]        divides the directory into partitions before phase N, then uses the last server only
//!                [--moves 1]              divides it before the first job, then `migrate` moves partitions between two lives. This program, and
//!                                         some starts of the server after it, are killed at any moment
//!   recover-kill --servers A,B,.. --dir D --mode M --shards N --jobs N --cycles N --seed N     SIGKILL during the recovery itself
//!                [--activated 1]          the directory is divided into partitions after half of the jobs, by the last server
//!                [--moves 1]              it is divided before the first job. SIGKILL ends `migrate`, which moves large groups of jobs, and
//!                                         some starts of the server after it
//!   many-moves   --servers A --dir D --shards N --jobs N --moves N --slices N --largest N     thousands of moves of partitions in a directory: exact
//!                                          account of the jobs, cost of the starts
//!   activate-kill --servers A,B --dir D --mode M --shards N --jobs N --cycles N --seed N       SIGKILL during the division by the last server
//!   one-way      --servers A,B --dir D --mode M --shards N --seed N    A is an earlier release: it refuses the directory divided by B, and a
//!                backup of it once restored, without changing them, and opens the copy made before the division
//!   trace-run    --servers A --dir D --mode M --shards N --seed N --ops N --lives N            history for the power cut model
//!                [--activated 1]          the directory is divided after the first life, which counts as one more life without answer
//!                [--moves MIGRATE]        the same after a first life without operations. Then this program moves partitions before each life of
//!                                         the server: one more life without answer, too
//!                [--interrupted 1]        the command that divides, or the first program that moves, is expected to be killed: whatever it left is
//!                                         used as it is
//!   check-states --servers A --list F --history F --mode M --shards N                          judges the survivors of the model
//!   shared       --servers A --dir D       exclusivity of the data directory, copies and restored backups
//!   purge        --servers A --dir D --reuse 0|1 --restart 0|1    retention of terminal traces after an identifier reuse
//!   divided      --servers A --dir D --mode M --shards N --seed N      leaves a small directory that was divided, then used
//!   drain        --servers A --dir D       restarts on a directory left by `crash` and delivers what is ready
//!   push         --addr A --first N --count N [--hold N]          pushes on a running server, every answer checked; claims N jobs
//!   get          --addr A --first N --count N                     number of these jobs that a running server knows
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{ProtocolError, Request, Response};
use solid_engine_qualification::{
    activate, clock, copy_tree, cut_unfinished_record, division, is_divided, partitions,
    reservation, unequal_incarnations, usage, Args, Rng, Server,
};
use solid_engine_storage::routes::{self, Progress};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read};
use std::net::TcpStream;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Push,
    Claim,
    Ack,
    Retry,
    Fail,
    Cancel,
    Extend,
}

#[derive(Clone, Debug)]
struct Job {
    max: u32,
    len: u32,
    /// Operations sent, in order; `acked` = success received.
    ops: Vec<(Op, bool)>,
    /// State and attempts already established when the last server started.
    base: Option<(JobState, u32)>,
    held: Option<(Reservation, u64)>,
    /// Last fencing token received.
    token: u64,
    /// Pushed before the division of the directory: it has no partition.
    old: bool,
}

/// State expected after a restart once the first `k` operations have been applied. `None` = job absent.
fn after(j: &Job, k: usize) -> Option<(JobState, u32)> {
    let mut s = j.base;
    for (op, _) in &j.ops[..k] {
        s = match (*op, s) {
            (Op::Push, None) => Some((JobState::Ready, 0)),
            (Op::Push, s) => s,
            (_, None) => None,
            (Op::Claim, Some((_, a))) => Some((JobState::Claimed, a + 1)),
            (Op::Ack, Some((_, a))) => Some((JobState::Completed, a)),
            (Op::Retry, Some((_, a))) => Some((
                if a >= j.max {
                    JobState::Dead
                } else {
                    JobState::Ready
                },
                a,
            )),
            (Op::Fail, Some((_, a))) => Some((JobState::Dead, a)),
            (Op::Cancel, Some((_, a))) => Some((JobState::Cancelled, a)),
            (Op::Extend, s) => s,
        };
    }
    // Reservations never survive a restart; an exhausted job dies.
    s.map(|(st, a)| {
        if st == JobState::Claimed {
            (
                if a >= j.max {
                    JobState::Dead
                } else {
                    JobState::Ready
                },
                a,
            )
        } else {
            (st, a)
        }
    })
}

#[derive(Clone, Default)]
struct Worker {
    jobs: BTreeMap<u128, Job>,
    inflight_claims: u32,
    old: Vec<Reservation>,
    ops: u64,
    faults: Vec<String>,
}

fn work(
    mut c: Client<TcpStream>,
    ch: u16,
    mut w: Worker,
    seed: u64,
    stop: Arc<AtomicBool>,
) -> Worker {
    let mut r = Rng(seed);
    w.inflight_claims = 0;
    macro_rules! call {
        ($q:expr) => {
            match call_again(&mut c, &$q) {
                Ok(p) => {
                    w.ops += 1;
                    p
                }
                Err(_) => return w,
            }
        };
    }
    while !stop.load(Ordering::Relaxed) {
        let held: Vec<u128> = w
            .jobs
            .iter()
            .filter(|(_, j)| j.held.is_some())
            .map(|(i, _)| *i)
            .collect();
        let dice = r.below(100);
        if dice < 40 {
            let batch = 1 + r.below(8) as usize;
            let reqs: Vec<PushRequest> = (0..batch)
                .map(|_| PushRequest {
                    job_id: (r.draw() as u128) << 64 | r.draw() as u128 | 1,
                    channel_id: ch,
                    priority: r.below(3) as u8,
                    max_attempts: 1 + r.below(3) as u32,
                    delay_ms: 0,
                    partition_key: vec![r.below(64) as u8],
                    payload: vec![r.draw() as u8; r.below(300) as usize],
                })
                .collect();
            for q in &reqs {
                w.jobs.insert(
                    q.job_id,
                    Job {
                        max: q.max_attempts,
                        len: q.payload.len() as u32,
                        ops: vec![(Op::Push, false)],
                        base: None,
                        held: None,
                        token: 0,
                        old: false,
                    },
                );
            }
            if batch == 1 {
                match call!(Request::PushJob(reqs[0].clone())) {
                    Response::Push(o) if o.job_id == reqs[0].job_id && !o.duplicate => {
                        w.jobs.get_mut(&reqs[0].job_id).unwrap().ops[0].1 = true
                    }
                    x => w.faults.push(format!("push: {x:?}")),
                }
            } else {
                match call!(Request::PushBatch(reqs.clone())) {
                    Response::PushBatch(v) if v.len() == batch => {
                        for (q, o) in reqs.iter().zip(v) {
                            match o {
                                Ok(o) if !o.duplicate => {
                                    w.jobs.get_mut(&q.job_id).unwrap().ops[0].1 = true
                                }
                                x => w.faults.push(format!("push batch: {x:?}")),
                            }
                        }
                    }
                    x => w.faults.push(format!("push batch: {x:?}")),
                }
            }
        } else if dice < 65 {
            let max = 1 + r.below(6) as u32;
            let lease_ms = if r.below(4) == 0 {
                60 + r.below(200) as u32
            } else {
                120_000
            };
            w.inflight_claims = max;
            match call!(Request::ClaimBatch {
                channel_id: ch,
                lease_ms,
                max,
                wait_ms: 0
            }) {
                Response::ClaimBatch(v) => {
                    w.inflight_claims = 0;
                    for j in v {
                        let Some(m) = w.jobs.get_mut(&j.job_id) else {
                            w.faults
                                .push(format!("claim returned an unknown job {:x}", j.job_id));
                            continue;
                        };
                        // The history contains at least the push; its acknowledgement precedes the claim on this connection.
                        m.ops.push((Op::Claim, true));
                        let n = m.base.map_or(0, |b| b.1)
                            + m.ops.iter().filter(|o| o.0 == Op::Claim).count() as u32;
                        if j.attempts != n || j.payload.len() as u32 != m.len {
                            w.faults.push(format!(
                                "claim {:x}: attempts {} expected {n}, payload {} expected {}",
                                j.job_id,
                                j.attempts,
                                j.payload.len(),
                                m.len
                            ));
                        }
                        // Over all the lives of the server, whatever the shard of the job.
                        if j.fencing_token <= m.token {
                            w.faults
                                .push(format!("fencing token not increasing for {:x}", j.job_id));
                        }
                        m.token = j.fencing_token;
                        if let Some((o, _)) = m.held.replace((reservation(&j), j.lease_deadline)) {
                            w.old.push(o);
                        }
                    }
                }
                x => w.faults.push(format!("claim: {x:?}")),
            }
        } else if dice >= 97 {
            // Only a waiting job can be cancelled (a claimed job is refused with InvalidState, by contract): it must then succeed.
            let waiting: Vec<u128> = w
                .jobs
                .iter()
                .filter(|(_, j)| {
                    j.held.is_none()
                        && (j.ops.is_empty() && j.base.is_some_and(|b| b.0 == JobState::Ready)
                            || j.base.is_none() && matches!(j.ops[..], [(Op::Push, true)]))
                })
                .map(|(i, _)| *i)
                .collect();
            if waiting.is_empty() {
                continue;
            }
            let id = waiting[r.below(waiting.len() as u64) as usize];
            w.jobs.get_mut(&id).unwrap().ops.push((Op::Cancel, false));
            match call!(Request::CancelJob { job_id: id }) {
                Response::Cancel => w.jobs.get_mut(&id).unwrap().ops.last_mut().unwrap().1 = true,
                x => w
                    .faults
                    .push(format!("cancel of waiting job {id:x}: {x:?}")),
            }
        } else if held.is_empty() {
            continue;
        } else {
            let id = held[r.below(held.len() as u64) as usize];
            let (res, deadline) = w.jobs[&id].held.unwrap();
            let (op, q) = match dice {
                65..=84 => (Op::Ack, Request::AckJob(res)),
                85..=90 => (
                    Op::Retry,
                    Request::NackJob {
                        reservation: res,
                        kind: NackKind::Retry {
                            delay_ms: Some(r.below(30)),
                        },
                    },
                ),
                91..=93 => (
                    Op::Fail,
                    Request::NackJob {
                        reservation: res,
                        kind: NackKind::Fail,
                    },
                ),
                _ => (
                    Op::Extend,
                    Request::ExtendLease {
                        reservation: res,
                        lease_ms: 120_000,
                    },
                ),
            };
            w.jobs.get_mut(&id).unwrap().ops.push((op, false));
            let p = call!(q);
            let m = w.jobs.get_mut(&id).unwrap();
            match p {
                Response::Ack | Response::Nack => {
                    m.ops.last_mut().unwrap().1 = true;
                    m.held = None;
                    w.old.push(res);
                }
                Response::ExtendLease { lease_deadline } => {
                    m.ops.last_mut().unwrap().1 = true;
                    m.held = Some((res, lease_deadline));
                }
                Response::Error(e) => {
                    // Refused: no effect. Legitimate only if the lease has expired.
                    m.ops.pop();
                    m.held = None;
                    w.old.push(res);
                    let left = deadline.saturating_sub(now_ms() + clock::back_ms());
                    if left > 0 {
                        w.faults.push(format!(
                            "{op:?} refused {left} ms before the lease deadline: {e:?}"
                        ));
                    }
                }
                x => w.faults.push(format!("{op:?}: {x:?}")),
            }
        }
    }
    w
}

#[derive(Default)]
struct Tally {
    jobs: u64,
    ops: u64,
    violations: Vec<String>,
    lost_unclaimed: u64,
    rolled_back: u64,
    unknown_applied: u64,
    old_refused: u64,
    /// Starts refused because of a record cut by the signal, then repaired with the documented procedure.
    records_cut: u64,
    replay_ms: Vec<f64>,
    moves: Moves,
}

/// Moves of partitions between the lives of the server.
#[derive(Default)]
struct Moves {
    /// Duration of the last program that reached its end, once its shards are open.
    ms: f64,
    /// Starts that had to end a migration interrupted after its `COMMIT`, killed or not.
    to_end: u64,
}

/// `Overloaded` announces a refusal without effect: the request is sent again. The number of refusals is reported.
static REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
fn call_again(
    c: &mut Client<TcpStream>,
    q: &Request,
) -> std::result::Result<Response, ProtocolError> {
    let t = Instant::now();
    loop {
        match c.call(q)? {
            Response::Error(e)
                if e.code == ErrorCode::Overloaded && t.elapsed() < Duration::from_secs(20) =>
            {
                REFUSED.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_micros(500));
            }
            r => return Ok(r),
        }
    }
}

fn call_retry(c: &mut Client<TcpStream>, q: &Request) -> Response {
    call_again(c, q).unwrap()
}

/// Judges every job after a restart, then rebases the model on the observed state.
fn verify(c: &mut Client<TcpStream>, ws: &mut [Worker], strict: bool, t: &mut Tally, phase: u64) {
    let mut existing = 0u64;
    for w in ws.iter_mut() {
        t.violations.append(&mut w.faults);
        let mut spare = w.inflight_claims;
        let mut gone = vec![];
        for (id, j) in w.jobs.iter_mut() {
            t.jobs += 1;
            let view = match call_retry(c, &Request::GetJob { job_id: *id }) {
                Response::Job(v) => {
                    if v.payload_length != j.len || v.max_attempts != j.max {
                        t.violations.push(format!(
                            "phase {phase}: job {id:x} attributes changed: {v:?}"
                        ));
                    }
                    Some((
                        if v.state == JobState::Scheduled {
                            JobState::Ready
                        } else {
                            v.state
                        },
                        v.attempts,
                    ))
                }
                Response::Error(e) if e.code == ErrorCode::NotFound => None,
                x => {
                    t.violations
                        .push(format!("phase {phase}: get {id:x}: {x:?}"));
                    continue;
                }
            };
            let acked = j.ops.iter().filter(|o| o.1).count();
            debug_assert!(j.ops[..acked].iter().all(|o| o.1));
            // Strict: every acknowledged operation. Balanced: at least up to the last received claim (AD-4), whose record follows the previous ones.
            let floor = if strict {
                acked
            } else {
                j.ops
                    .iter()
                    .rposition(|o| o.0 == Op::Claim && o.1)
                    .map_or(0, |i| i + 1)
            };
            let ok = (floor..=j.ops.len()).rev().find(|k| after(j, *k) == view);
            let ok = ok.or_else(|| {
                // A claim whose response was never received.
                let k = (floor..=j.ops.len()).rev().find(|k| {
                    let mut x = j.clone();
                    x.ops.truncate(*k);
                    x.ops.push((Op::Claim, false));
                    spare > 0 && after(&x, k + 1) == view
                });
                if k.is_some() {
                    spare -= 1;
                    t.unknown_applied += 1;
                }
                k
            });
            match ok {
                None => t.violations.push(format!(
                    "phase {phase} strict={strict}: job {id:x} is {view:?}; base {:?} max {} \
                     history {:?}",
                    j.base, j.max, j.ops
                )),
                Some(k) if k < acked && view.is_none() => t.lost_unclaimed += 1,
                Some(k) if k < acked => t.rolled_back += 1,
                Some(k) if k > acked => t.unknown_applied += 1,
                _ => {}
            }
            if let Some((r, _)) = j.held.take() {
                w.old.push(r);
            }
            j.ops.clear();
            j.base = view;
            if view.is_none() {
                gone.push(*id);
            } else {
                existing += 1;
            }
        }
        for g in gone {
            w.jobs.remove(&g);
        }
        // Reservations of the previous incarnation: none may be honoured. As long as the engine knows the job, in any shard, it says that the
        // reservation is over.
        let skip = w.old.len().saturating_sub(120);
        for r in w.old.drain(..).skip(skip) {
            let known = w.jobs.contains_key(&r.job_id);
            for q in [
                Request::AckJob(r),
                Request::ExtendLease {
                    reservation: r,
                    lease_ms: 1000,
                },
                Request::NackJob {
                    reservation: r,
                    kind: NackKind::Fail,
                },
            ] {
                match call_retry(c, &q) {
                    Response::Error(e) if !known || e.code == ErrorCode::StaleReservation => {
                        t.old_refused += 1
                    }
                    x => t.violations.push(format!(
                        "phase {phase}: answer to an old reservation: {q:?} -> {x:?}"
                    )),
                }
            }
        }
    }
    match call_retry(c, &Request::GetQueueStats { channel_id: None }) {
        Response::Stats(s) => {
            let n = s.ready + s.scheduled + s.claimed + s.completed + s.dead + s.cancelled;
            if n != existing || s.claimed != 0 {
                t.violations.push(format!(
                    "phase {phase}: the engine counts {n} jobs ({s:?}), the model {existing}"
                ));
            }
        }
        x => t.violations.push(format!("stats: {x:?}")),
    }
}

/// Every job known so far becomes older than the division of the directory.
fn mark_old(ws: &mut [Worker]) {
    let jobs = ws.iter_mut().flat_map(|w| w.jobs.values_mut());
    jobs.for_each(|j| j.old = true);
}

/// The jobs without a partition are exactly those that existed before the division.
fn check_old(ws: &[Worker], bin: &str, cfg: &Path, violations: &mut Vec<String>) {
    let jobs = ws.iter().flat_map(|w| w.jobs.values());
    let old = jobs.filter(|j| j.old).count() as u64;
    let found = partitions(bin, cfg, None);
    if found != Ok(old) {
        violations.push(format!(
            "{old} jobs are older than the division, without a partition: {found:?}"
        ));
    }
}

/// Every job that is ready must be delivered, once, and nothing else. Claims and acknowledges by batches (one durable barrier per batch). Stops when
/// nothing has been delivered for 10 s: a fixed total time would confuse a slow disk with a lost job. Returns the number of ready jobs.
fn drain_all(
    c: &mut Client<TcpStream>,
    channels: u16,
    ws: &[Worker],
    violations: &mut Vec<String>,
) -> usize {
    let mut left: BTreeMap<u128, u32> = ws
        .iter()
        .flat_map(|w| w.jobs.iter())
        .filter(|(_, j)| j.base.is_some_and(|b| b.0 == JobState::Ready))
        .map(|(i, j)| (*i, j.len))
        .collect();
    let (ready, mut last) = (left.len(), Instant::now());
    while !left.is_empty() && last.elapsed() < Duration::from_secs(10) {
        for ch in 0..channels {
            let Response::ClaimBatch(v) = call_retry(
                c,
                &Request::ClaimBatch {
                    channel_id: ch,
                    lease_ms: 60_000,
                    max: 256,
                    wait_ms: 0,
                },
            ) else {
                continue;
            };
            if v.is_empty() {
                continue;
            }
            last = Instant::now();
            for j in &v {
                if left.remove(&j.job_id) != Some(j.payload.len() as u32) {
                    violations.push(format!("drain: unexpected delivery {:x}", j.job_id));
                }
            }
            let rs = v.iter().map(reservation).collect();
            match call_retry(c, &Request::AckBatch(rs)) {
                Response::AckBatch(r) if r.len() == v.len() && r.iter().all(|x| x.is_none()) => {}
                x => violations.push(format!("drain: ack refused {x:?}")),
            }
        }
    }
    if !left.is_empty() {
        violations.push(format!("drain: {} jobs never delivered", left.len()));
    }
    ready
}

/// Restarts the engine on a directory left by `crash` and delivers every job that is still ready.
fn drain(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let s = Server::start(a.required("servers"), &dir.join("engine.toml")).unwrap();
    let mut c = s.client();
    let stats = |c: &mut Client<TcpStream>| match call_retry(
        c,
        &Request::GetQueueStats { channel_id: None },
    ) {
        Response::Stats(s) => s,
        x => panic!("{x:?}"),
    };
    let before = stats(&mut c);
    let (mut n, mut last) = (0u64, Instant::now());
    while last.elapsed() < Duration::from_secs(2) {
        for ch in 0..a.num("clients", 6) as u16 {
            let Response::ClaimBatch(v) = call_retry(
                &mut c,
                &Request::ClaimBatch {
                    channel_id: ch,
                    lease_ms: 60_000,
                    max: 256,
                    wait_ms: 0,
                },
            ) else {
                continue;
            };
            if !v.is_empty() {
                (n, last) = (n + v.len() as u64, Instant::now());
                let rs = v.iter().map(reservation).collect();
                call_retry(&mut c, &Request::AckBatch(rs));
            }
        }
    }
    println!(
        "{}: at restart ready={} scheduled={} claimed={} completed={} dead={} cancelled={}; \
         delivered {n}; after: {:?}",
        dir.display(),
        before.ready,
        before.scheduled,
        before.claimed,
        before.completed,
        before.dead,
        before.cancelled,
        stats(&mut c)
    );
    s.kill();
    0
}

fn config(dir: &Path, a: &Args, retention: u64, limit: u64) -> PathBuf {
    let p = dir.join("engine.toml");
    std::fs::create_dir_all(dir).unwrap();
    let t = format!(
        "[engine]\n\
         shards = {}\n\
         [server]\n\
         tcp_addr = \"127.0.0.1:0\"\n\
         [storage]\n\
         durability = \"{}\"\n\
         data_dir = \"{}\"\n\
         sync_interval_ms = 5\n\
         snapshot_every_records = {}\n\
         [jobs]\n\
         completed_retention_ms = {retention}\n\
         [jobs.retry]\n\
         base_delay_ms = 20\n\
         jitter = 0.0\n\
         [limits]\n\
         max_jobs_per_shard = {limit}\n",
        a.num("shards", 2),
        a.get("mode").unwrap_or("strict"),
        dir.join("data").display(),
        a.num("snapshot-every", 300)
    );
    std::fs::write(&p, t).unwrap();
    p
}

/// Content of `ROUTES`, in a divided directory.
fn table(data: &Path, shards: usize) -> routes::Table {
    let file = std::fs::read(data.join(routes::FILE)).unwrap();
    routes::decode(shards, &file).unwrap().0
}

/// True if the next start has a migration to end.
fn unfinished(data: &Path, shards: usize) -> bool {
    table(data, shards).unfinished().is_some()
}

/// Prints what the moves have left in the directory. An error if nothing has moved.
fn moved(data: &Path, shards: usize, starts_that_end_a_move: u64) -> Option<String> {
    let table = table(data, shards);
    let all = table.migrations();
    let never = |m: &&routes::Migration| m.progress == Progress::Announced;
    let forgotten = all.iter().filter(never).count();
    let moves = all.len() - forgotten;
    println!("moves={moves} forgotten={forgotten} starts_that_end_a_move={starts_that_end_a_move}");
    (moves == 0).then(|| "nothing has moved".into())
}

/// Program that moves partitions between two lives of the server.
fn migrate(cfg: &Path, moves: u64, largest: u64, seed: u64) -> Command {
    let program = std::env::current_exe().unwrap().with_file_name("migrate");
    let mut command = Command::new(program);
    command.arg("--config").arg(cfg);
    for (option, value) in [("--moves", moves), ("--largest", largest), ("--seed", seed)] {
        command.arg(option).arg(value.to_string());
    }
    command
}

/// Moves up to four groups of `largest` partitions between two lives of the server. One time out of three, the program reaches its end. Otherwise
/// it is killed at any moment, and so are some starts of the server after it: each of them ends the interrupted migration, forgets it, or leaves it
/// to the next one.
fn move_partitions(
    bin: &str,
    cfg: &Path,
    (shards, largest): (usize, u64),
    r: &mut Rng,
    t: &mut Tally,
) -> std::result::Result<(), String> {
    let data = cfg.with_file_name("data");
    let (count, seed) = (1 + r.below(4), r.draw());
    let complete = t.moves.ms == 0.0 || r.below(3) == 0;
    let killed = |mut child: std::process::Child, after_ms: f64| {
        std::thread::sleep(Duration::from_secs_f64(after_ms / 1e3));
        let _ = child.kill();
        child.wait().unwrap();
    };
    loop {
        let mut child = migrate(cfg, count, largest, seed)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("migrate: {e}"))?;
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        if !matches!(lines.next(), Some(Ok(line)) if line == "open") {
            let mut refusal = String::new();
            let mut errors = child.stderr.take().unwrap();
            errors.read_to_string(&mut refusal).unwrap();
            child.wait().unwrap();
            if cut_unfinished_record(&data, &refusal) {
                t.records_cut += 1;
                continue;
            }
            return Err(refusal);
        }
        let opened = Instant::now();
        if complete {
            let status = child.wait().unwrap();
            if !status.success() {
                return Err(format!("migrate: {status}"));
            }
            t.moves.ms = opened.elapsed().as_secs_f64() * 1e3;
        } else {
            killed(child, t.moves.ms * r.below(1_000) as f64 / 1e3);
        }
        break;
    }
    t.moves.to_end += unfinished(&data, shards) as u64;
    while !complete && r.below(2) == 0 {
        let start = Command::new(bin)
            .arg("--config")
            .arg(cfg)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
        let longest = t.replay_ms.last().copied().unwrap_or(100.0);
        killed(start.unwrap(), longest * r.below(1_000) as f64 / 1e3);
        t.moves.to_end += unfinished(&data, shards) as u64;
    }
    Ok(())
}

fn crash(a: &Args) -> i32 {
    clock::watch();
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let (cfg, data) = (config(&dir, a, 3_600_000, 1_000_000), dir.join("data"));
    let servers: Vec<&str> = a.required("servers").split(',').collect();
    let strict = a.get("mode").unwrap_or("strict") == "strict";
    let (seed, clients, phases) = (a.num("seed", 1), a.num("clients", 6), a.num("phases", 12));
    let (moves, shards) = (a.num("moves", 0) == 1, a.num("shards", 2) as usize);
    let division = if moves {
        0
    } else {
        a.num("activate-at", u64::MAX)
    };
    if moves {
        // The command divides the directory of an engine that has already started.
        Server::start(servers[servers.len() - 1], &cfg)
            .unwrap()
            .kill();
    }
    let mut r = Rng(seed);
    let mut ws: Vec<Worker> = (0..clients).map(|_| Worker::default()).collect();
    let mut t = Tally::default();
    for ph in 0..=phases {
        let mut bin = servers[ph as usize % servers.len()];
        if ph >= division {
            bin = servers[servers.len() - 1];
        }
        if ph == division {
            if let Err(e) = activate(bin, &cfg, &data, &mut t.records_cut) {
                println!("phase {ph}: DIVISION REFUSED: {e}");
                return 1;
            }
            mark_old(&mut ws);
        }
        if moves && ph > 0 {
            if let Err(e) = move_partitions(bin, &cfg, (shards, 64), &mut r, &mut t) {
                println!("phase {ph}: MOVE REFUSED: {e}");
                return 1;
            }
        }
        let t0 = Instant::now();
        let before = t.records_cut;
        let s = match Server::start_after_signal(bin, &cfg, &data, &mut t.records_cut) {
            Ok(s) => s,
            Err(e) => {
                println!("phase {ph}: START REFUSED by {bin}: {e}");
                return 1;
            }
        };
        if t.records_cut == before {
            t.replay_ms.push(t0.elapsed().as_secs_f64() * 1e3);
        }
        let mut c = s.client();
        if ph > 0 {
            verify(&mut c, &mut ws, strict, &mut t, ph);
        }
        if ph >= division {
            let wrong = unequal_incarnations(&data, a.num("shards", 2));
            t.violations
                .extend(wrong.map(|w| format!("phase {ph}: {w}")));
        }
        if ph == phases {
            drain_all(&mut c, clients as u16, &ws, &mut t.violations);
            s.kill();
            if ph >= division {
                check_old(&ws, bin, &cfg, &mut t.violations);
            }
            break;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let hs: Vec<_> = std::mem::take(&mut ws)
            .into_iter()
            .enumerate()
            .map(|(i, w)| {
                let (c, sd, st) = (s.client(), r.draw(), stop.clone());
                std::thread::spawn(move || work(c, i as u16, w, sd, st))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(150 + r.below(700)));
        s.kill();
        stop.store(true, Ordering::Relaxed);
        ws = hs.into_iter().map(|h| h.join().unwrap()).collect();
    }
    t.ops = ws.iter().map(|w| w.ops).sum();
    t.replay_ms.sort_by(f64::total_cmp);
    if moves {
        t.violations.extend(moved(&data, shards, t.moves.to_end));
    }
    println!(
        "mode={} seed={seed} shards={} kills={} operations={} job_checks={} violations={} \
         lost_acked_unclaimed={} rolled_back_acked={} unknown_applied={} overloaded_retries={} \
         old_reservations_refused={} records_cut={} start_ms_median={:.0} max={:.0} clock_back_ms={}",
        a.get("mode").unwrap_or("strict"),
        a.num("shards", 2),
        phases + 1,
        t.ops,
        t.jobs,
        t.violations.len(),
        t.lost_unclaimed,
        t.rolled_back,
        t.unknown_applied,
        REFUSED.load(Ordering::Relaxed),
        t.old_refused,
        t.records_cut,
        t.replay_ms[t.replay_ms.len() / 2],
        t.replay_ms[t.replay_ms.len() - 1],
        clock::back_ms()
    );
    t.violations
        .iter()
        .take(8)
        .for_each(|v| println!("  VIOLATION {v}"));
    if t.violations.is_empty() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    !t.violations.is_empty() as i32
}

fn purge(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let (ret, limit) = (1_000u64, a.num("limit", 5_000));
    let cfg = config(&dir, a, ret, limit);
    let bin = a.required("servers");
    let mut s = Server::start(bin, &cfg).unwrap();
    let mut c = s.client();
    let push = |id: u128| {
        Request::PushJob(PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 1,
            delay_ms: 0,
            partition_key: b"k".to_vec(),
            payload: vec![7; 16],
        })
    };
    let take = |c: &mut Client<TcpStream>| match c
        .call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 60_000,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::Claim(Some(j)) => reservation(&j),
        x => panic!("claim: {x:?}"),
    };
    let stats = |c: &mut Client<TcpStream>| match c
        .call(&Request::GetQueueStats { channel_id: None })
        .unwrap()
    {
        Response::Stats(s) => s,
        x => panic!("{x:?}"),
    };
    // First life of job 1: completed, then purged after its retention.
    assert!(matches!(c.call(&push(1)).unwrap(), Response::Push(o) if !o.duplicate));
    let r = take(&mut c);
    assert_eq!(c.call(&Request::AckJob(r)).unwrap(), Response::Ack);
    std::thread::sleep(Duration::from_millis(ret + 400));
    assert_eq!(
        stats(&mut c).completed,
        0,
        "first trace purged by the live engine"
    );
    // Second life (same identifier, or another one for the control): permanent failure, kept 7 days by default.
    let second = if a.num("reuse", 1) == 1 { 1 } else { 2 };
    assert!(
        matches!(c.call(&push(second)).unwrap(), Response::Push(o) if !o.duplicate),
        "legitimate reuse accepted"
    );
    let r = take(&mut c);
    assert_eq!(
        c.call(&Request::NackJob {
            reservation: r,
            kind: NackKind::Fail
        })
        .unwrap(),
        Response::Nack
    );
    if a.num("restart", 1) == 1 {
        s.kill();
        s = Server::start(bin, &cfg).unwrap();
        c = s.client();
    }
    // Ordinary traffic: unique identifiers, all completed.
    let (mut id, mut refused, mut first_refusal) = (1000u128, 0u64, 0u64);
    let mut retained = vec![];
    for _ in 0..4 {
        for _ in 0..20 {
            let reqs = (0..100)
                .map(|_| {
                    id += 1;
                    let Request::PushJob(p) = push(id) else {
                        unreachable!()
                    };
                    p
                })
                .collect();
            match c.call(&Request::PushBatch(reqs)).unwrap() {
                Response::PushBatch(v) => v.iter().for_each(|o| {
                    if let Err(e) = o {
                        refused += 1;
                        if first_refusal == 0 {
                            first_refusal = id as u64 - 1000;
                            println!("  first refusal: {:?} {}", e.code, e.message);
                        }
                    }
                }),
                x => panic!("{x:?}"),
            }
            if let Response::ClaimBatch(v) = c
                .call(&Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 60_000,
                    max: 200,
                    wait_ms: 0,
                })
                .unwrap()
            {
                let rs = v.iter().map(reservation).collect();
                c.call(&Request::AckBatch(rs)).unwrap();
            }
        }
        std::thread::sleep(Duration::from_millis(ret + 600));
        retained.push(stats(&mut c).completed);
    }
    // An identifier completed more than one retention ago must be accepted again as a new job.
    let again = c.call(&push(1001)).unwrap();
    println!(
        "reuse={} restart={} retention={ret} ms, max_jobs_per_shard={limit}: completed traces \
         still retained after each round of 2000 jobs and {} ms of rest: {retained:?}; pushes \
         refused: {refused} (first after {first_refusal} jobs); re-push of an expired \
         identifier: {again:?}",
        a.num("reuse", 1),
        a.num("restart", 1),
        ret + 600
    );
    s.kill();
    let _ = std::fs::remove_dir_all(&dir);
    0
}

fn tree(dir: &Path) -> (u64, u64) {
    let (mut n, mut b) = (0, 0);
    for s in std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| e.path().is_dir())
    {
        for f in std::fs::read_dir(s.path()).unwrap().flatten() {
            (n, b) = (n + 1, b + f.metadata().map_or(0, |m| m.len()));
        }
    }
    (n, b)
}

/// Pushes these batches of 250 jobs.
fn push_batches(c: &mut Client<TcpStream>, r: &mut Rng, w: &mut Worker, batches: Range<u64>) {
    for b in batches {
        let v: Vec<_> = (0..250)
            .map(|i| PushRequest {
                job_id: ((r.draw() as u128) << 64) | (b * 250 + i + 1) as u128,
                channel_id: 0,
                priority: (i % 3) as u8,
                max_attempts: 1 + (i % 4) as u32,
                delay_ms: 0,
                partition_key: vec![(i % 251) as u8],
                payload: vec![5; 40 + (i as usize % 200)],
            })
            .collect();
        for p in &v {
            w.jobs.insert(
                p.job_id,
                Job {
                    max: p.max_attempts,
                    len: p.payload.len() as u32,
                    ops: vec![(Op::Push, true)],
                    base: None,
                    held: None,
                    token: 0,
                    old: false,
                },
            );
        }
        assert!(
            matches!(c.call(&Request::PushBatch(v)).unwrap(), Response::PushBatch(x) if x.iter().all(|o| o.is_ok()))
        );
    }
}

/// Claims 200 jobs per round; acknowledges some of them, fails others, keeps the rest.
fn claim_rounds(c: &mut Client<TcpStream>, w: &mut Worker, rounds: u64) {
    for round in 0..rounds {
        let Response::ClaimBatch(v) = c
            .call(&Request::ClaimBatch {
                channel_id: 0,
                lease_ms: 3_600_000,
                max: 200,
                wait_ms: 0,
            })
            .unwrap()
        else {
            panic!()
        };
        for (i, j) in v.iter().enumerate() {
            let m = w.jobs.get_mut(&j.job_id).unwrap();
            m.ops.push((Op::Claim, true));
            m.held = Some((reservation(j), 0));
            let (op, q) = match (i as u64 + round) % 5 {
                0 => (Op::Ack, Request::AckJob(reservation(j))),
                1 if i % 2 == 0 => (
                    Op::Fail,
                    Request::NackJob {
                        reservation: reservation(j),
                        kind: NackKind::Fail,
                    },
                ),
                _ => continue,
            };
            assert!(!matches!(c.call(&q).unwrap(), Response::Error(_)));
            m.ops.push((op, true));
        }
    }
}

/// SIGKILL at a random instant of the recovery, many times in a row: the final state must be the one of the first crash.
fn recover_kill(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let (cfg, data) = (config(&dir, a, 3_600_000, 1_000_000), dir.join("data"));
    let mut servers: Vec<&str> = a.required("servers").split(',').collect();
    let (seed, jobs, cycles) = (a.num("seed", 1), a.num("jobs", 60_000), a.num("cycles", 40));
    let (moves, shards) = (a.num("moves", 0) == 1, a.num("shards", 2) as usize);
    let divided = moves || a.num("activated", 0) == 1;
    let mut r = Rng(seed);
    let mut s = Server::start(servers[0], &cfg).unwrap();
    let mut w = Worker::default();
    // The jobs of before the division have no partition, and their shard could not give anything.
    let half = if moves { 0 } else { jobs / 500 };
    push_batches(&mut s.client(), &mut r, &mut w, 0..half);
    if divided {
        std::thread::sleep(Duration::from_millis(500));
        s.kill();
        servers.drain(..servers.len() - 1);
        activate(servers[0], &cfg, &data, &mut 0).unwrap();
        mark_old(std::slice::from_mut(&mut w));
        s = Server::start(servers[0], &cfg).unwrap();
    }
    push_batches(&mut s.client(), &mut r, &mut w, half..jobs / 250);
    claim_rounds(&mut s.client(), &mut w, jobs / 1000);
    std::thread::sleep(Duration::from_millis(500));
    s.kill();
    let t0 = Instant::now();
    let s = Server::start(servers[0], &cfg).unwrap();
    let start = t0.elapsed().as_millis() as u64;
    s.kill();
    let before = tree(&data);
    let mut t = Tally::default();
    t.replay_ms.push(start as f64);
    let (mut early, mut late) = (0, 0);
    for i in 0..cycles {
        let bin = servers[i as usize % servers.len()];
        if moves {
            // Up to all the partitions of a shard, which had 256 of them.
            if let Err(e) = move_partitions(bin, &cfg, (shards, 256), &mut r, &mut t) {
                println!("cycle {i}: MOVE REFUSED: {e}");
                return 1;
            }
            continue;
        }
        let mut ch = Command::new(bin)
            .arg("--config")
            .arg(&cfg)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_micros(r.below(start * 1150)));
        ch.kill().unwrap();
        let mut log = String::new();
        std::io::Read::read_to_string(&mut ch.stderr.take().unwrap(), &mut log).unwrap();
        ch.wait().unwrap();
        if log.contains("listening on") {
            late += 1
        } else {
            early += 1
        }
        if cut_unfinished_record(&data, &log) {
            t.records_cut += 1;
        } else if log.contains("orrupt") || log.contains("refus") {
            println!("cycle {i}: {}", log.lines().last().unwrap_or(""));
        }
    }
    let after = tree(&data);
    let s = Server::start_after_signal(servers[0], &cfg, &data, &mut t.records_cut).unwrap();
    let mut c = s.client();
    let mut ws = [w];
    verify(&mut c, &mut ws, true, &mut t, cycles);
    if divided {
        let wrong = unequal_incarnations(&data, a.num("shards", 2));
        t.violations.extend(wrong);
    }
    let ready = drain_all(&mut c, 1, &ws, &mut t.violations);
    s.kill();
    if divided {
        check_old(&ws, servers[0], &cfg, &mut t.violations);
    }
    if moves {
        t.violations.extend(moved(&data, shards, t.moves.to_end));
    }
    println!(
        "recover-kill mode={} seed={seed} shards={} jobs={jobs} snapshot_every={} \
         uninterrupted_start={start} ms cycles={cycles} killed_before_listening={early} \
         killed_after={late} files {:?} -> {:?} checks={} ready_delivered={ready} \
         old_reservations_refused={} records_cut={} lost={} rolled_back={} violations={}",
        a.get("mode").unwrap_or("strict"),
        a.num("shards", 2),
        a.num("snapshot-every", 300),
        before,
        after,
        t.jobs,
        t.old_refused,
        t.records_cut,
        t.lost_unclaimed,
        t.rolled_back,
        t.violations.len()
    );
    t.violations
        .iter()
        .take(8)
        .for_each(|v| println!("  VIOLATION {v}"));
    if t.violations.is_empty() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    !t.violations.is_empty() as i32
}

/// Thousands of moves in the same directory, by slices, with lives of the server between them: every job stays in the state in which the first life
/// has left it. Prints, after each slice, what the starts cost: the first one reads the images in the journals, then the shards take a snapshot.
fn many_moves(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let (cfg, data) = (config(&dir, a, 3_600_000, 1_000_000), dir.join("data"));
    let (bin, jobs, slices) = (
        a.required("servers"),
        a.num("jobs", 1000),
        a.num("slices", 5),
    );
    let (moves, largest) = (a.num("moves", 10_000) / slices, a.num("largest", 64));
    let start = || {
        let t0 = Instant::now();
        let s = Server::start(bin, &cfg).unwrap();
        (t0.elapsed().as_millis(), s)
    };
    let (mut r, mut w, mut t) = (Rng(a.num("seed", 1)), Worker::default(), Tally::default());
    start().1.kill();
    activate(bin, &cfg, &data, &mut 0).unwrap();
    let (_, s) = start();
    push_batches(&mut s.client(), &mut r, &mut w, 0..jobs / 250);
    claim_rounds(&mut s.client(), &mut w, jobs / 1000);
    s.kill();
    let mut ws = [w];
    for slice in 0..=slices {
        let t0 = Instant::now();
        if slice > 0 {
            let out = migrate(&cfg, moves, largest, r.draw()).output().unwrap();
            if !out.status.success() {
                println!("slice {slice}: {}", String::from_utf8_lossy(&out.stderr));
                return 1;
            }
        }
        let moving = t0.elapsed().as_millis();
        let (first, s) = start();
        verify(&mut s.client(), &mut ws, true, &mut t, slice);
        s.kill();
        let mut next = [0; 5].map(|_| {
            let (ms, s) = start();
            let memory = usage(s.child.id()).memory;
            s.kill();
            (ms, memory)
        });
        next.sort_unstable();
        let history = std::fs::metadata(data.join(routes::FILE)).unwrap().len();
        println!(
            "{} moves asked, the last {} in {moving} ms; ROUTES {history} bytes, shards {:?} files and bytes; first start {first} ms, \
             next ones {} ms (median of 5), {:.1} MiB",
            slice * moves,
            if slice > 0 { moves } else { 0 },
            tree(&data),
            next[2].0,
            next[2].1 as f64 / 1_048_576.0
        );
    }
    let s = Server::start(bin, &cfg).unwrap();
    let ready = drain_all(&mut s.client(), 1, &ws, &mut t.violations);
    s.kill();
    t.violations
        .extend(moved(&data, a.num("shards", 2) as usize, 0));
    println!(
        "many-moves shards={} jobs={jobs} job_checks={} ready_delivered={ready} old_reservations_refused={} violations={}",
        a.num("shards", 2),
        t.jobs,
        t.old_refused,
        t.violations.len()
    );
    let first = t.violations.iter().take(8);
    first.for_each(|v| println!("  VIOLATION {v}"));
    if t.violations.is_empty() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    !t.violations.is_empty() as i32
}

/// Files that differ between two directories. The server writes its process number in `LOCK`.
fn differences(copy: &Path, data: &Path) -> Vec<String> {
    let out = Command::new("diff").arg("-rq").args([copy, data]).output();
    let out = String::from_utf8(out.unwrap().stdout).unwrap();
    let kept = out.lines().filter(|l| !l.contains("LOCK"));
    kept.map(str::to_owned).collect()
}

/// SIGKILL at a random instant of the command that divides a directory into partitions, many times from the same directory. What remains is
/// either the directory as it was, which every server opens, or a divided one. The command can always be repeated with the same copy.
fn activate_kill(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = config(&dir, a, 3_600_000, 1_000_000);
    let (data, copy) = (dir.join("data"), dir.join("copy"));
    let servers: Vec<&str> = a.required("servers").split(',').collect();
    let new = servers[servers.len() - 1];
    let (seed, cycles, shards) = (a.num("seed", 1), a.num("cycles", 100), a.num("shards", 2));
    let mut r = Rng(seed);
    let mut w = Worker::default();
    let s = Server::start(servers[0], &cfg).unwrap();
    push_batches(
        &mut s.client(),
        &mut r,
        &mut w,
        0..a.num("jobs", 1000) / 250,
    );
    claim_rounds(&mut s.client(), &mut w, 2);
    std::thread::sleep(Duration::from_millis(100));
    s.kill();
    // The contract of the mode after a SIGKILL. Every cycle must then find exactly this state.
    let mut t = Tally::default();
    let strict = a.get("mode").unwrap_or("strict") == "strict";
    let s = Server::start(servers[0], &cfg).unwrap();
    let known = std::slice::from_mut(&mut w);
    verify(&mut s.client(), known, strict, &mut t, 0);
    s.kill();
    copy_tree(&data, &copy);
    // The shortest of three: the first run of an executable can take ten times longer.
    let complete = |_| {
        std::fs::remove_dir_all(&data).unwrap();
        copy_tree(&copy, &data);
        let start = Instant::now();
        partitions(new, &cfg, Some(&copy)).unwrap();
        start.elapsed().as_micros() as u64
    };
    let whole = (0..3).map(complete).min().unwrap();
    let (mut left, mut previous_starts) = (BTreeMap::<String, u64>::new(), 0);
    for cycle in 0..cycles {
        std::fs::remove_dir_all(&data).unwrap();
        copy_tree(&copy, &data);
        let mut command = division(new, &cfg, Some(&copy))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_micros(r.below(whole * 11 / 10)));
        command.kill().unwrap();
        command.wait().unwrap();
        // What the command has left, and what it had no right to change.
        let own = ["META.tmp", "ROUTES", "ROUTES.tmp"];
        let mut found: Vec<&str> = own.into_iter().filter(|f| data.join(f).exists()).collect();
        found.extend(is_divided(&data).then_some("META"));
        *left.entry(found.join("+")).or_default() += 1;
        let mut wrong = differences(&copy, &data);
        wrong.retain(|l| !found.iter().any(|f| l.contains(f)));
        t.violations
            .extend(wrong.iter().map(|l| format!("cycle {cycle}: {l}")));
        if cycle % 2 == 0 {
            if let Err(e) = partitions(new, &cfg, Some(&copy)) {
                t.violations
                    .push(format!("cycle {cycle}: repeated command refused: {e}"));
            }
        }
        let divided = is_divided(&data);
        let bin = if divided {
            new
        } else {
            servers[cycle as usize / 2 % servers.len()]
        };
        previous_starts += (bin != new) as u64;
        let s = match Server::start(bin, &cfg) {
            Ok(s) => s,
            Err(e) => {
                t.violations.push(format!("cycle {cycle}: {bin}: {e}"));
                continue;
            }
        };
        let mut ws = [w.clone()];
        verify(&mut s.client(), &mut ws, true, &mut t, cycle);
        s.kill();
        if divided {
            t.violations.extend(unequal_incarnations(&data, shards));
            mark_old(&mut ws);
            check_old(&ws, new, &cfg, &mut t.violations);
        }
    }
    println!(
        "activate-kill mode={} seed={seed} shards={shards} jobs={} cycles={cycles} complete_command={whole} us \
         left={left:?} started_by_the_previous_version={previous_starts} job_checks={} violations={}",
        a.get("mode").unwrap_or("strict"),
        w.jobs.len(),
        t.jobs,
        t.violations.len()
    );
    t.violations
        .iter()
        .take(8)
        .for_each(|v| println!("  VIOLATION {v}"));
    if t.violations.is_empty() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    !t.violations.is_empty() as i32
}

/// Exclusivity of the data directory: concurrent start, take-over after SIGKILL, cloned directory, restored older copy.
fn shared(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = config(&dir, a, 3_600_000, 1_000_000);
    let bin = a.required("servers");
    let push = |id: u128| {
        Request::PushJob(PushRequest {
            job_id: id,
            channel_id: 1,
            priority: 0,
            max_attempts: 5,
            delay_ms: 0,
            partition_key: b"k".to_vec(),
            payload: vec![7; 16],
        })
    };
    let take = |c: &mut Client<TcpStream>| match c
        .call(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        })
        .unwrap()
    {
        Response::Claim(Some(j)) => reservation(&j),
        x => panic!("claim: {x:?}"),
    };
    let copy = |from: &Path, to: &Path| {
        assert!(Command::new("cp")
            .arg("-R")
            .arg(from)
            .arg(to)
            .status()
            .unwrap()
            .success())
    };
    let one = Server::start(bin, &cfg).unwrap();
    let mut c = one.client();
    (1..=3).for_each(|i| assert!(matches!(c.call(&push(i)).unwrap(), Response::Push(_))));
    match Server::start(bin, &cfg) {
        Ok(s) => {
            s.kill();
            println!("1. second server on the same directory: ACCEPTED (violation)");
            return 1;
        }
        Err(e) => println!(
            "1. second server on the same directory: refused: {}",
            e.chars().take(260).collect::<String>()
        ),
    }
    assert!(
        matches!(c.call(&push(4)).unwrap(), Response::Push(_)),
        "the first server is unaffected"
    );
    one.kill();
    let t0 = Instant::now();
    let two = Server::start(bin, &cfg).unwrap();
    println!(
        "2. after SIGKILL of the owner the directory is taken over in {} ms",
        t0.elapsed().as_millis()
    );
    two.kill();
    // Copy of the stopped directory, then both run.
    let clone = dir.join("clone");
    std::fs::create_dir_all(&clone).unwrap();
    copy(&dir.join("data"), &clone.join("data"));
    let backup = dir.join("backup");
    copy(&dir.join("data"), &backup);
    let ccfg = clone.join("engine.toml");
    std::fs::write(
        &ccfg,
        std::fs::read_to_string(&cfg).unwrap().replace(
            &dir.join("data").display().to_string(),
            &clone.join("data").display().to_string(),
        ),
    )
    .unwrap();
    let (x, y) = (Server::start(bin, &cfg).unwrap(), Server::start(bin, &ccfg));
    let y = match y {
        Ok(y) => y,
        Err(e) => {
            println!("3. clone refused: {e}");
            x.kill();
            return 0;
        }
    };
    let (mut cx, mut cy) = (x.client(), y.client());
    let (rx, ry) = (take(&mut cx), take(&mut cy));
    println!(
        "3. original and clone both start; first claim on each: {rx:?} / {ry:?}; identical: {}",
        rx == ry
    );
    println!(
        "   reservation of the original presented to the clone: {:?}",
        cy.call(&Request::AckJob(rx)).unwrap()
    );
    println!(
        "   the original still accepts its own reservation: {:?}",
        cx.call(&Request::AckJob(rx)).unwrap()
    );
    let r2 = take(&mut cx);
    x.kill();
    y.kill();
    // Older copy restored over the original.
    let restore = || {
        std::fs::remove_dir_all(dir.join("data")).unwrap();
        copy(&backup, &dir.join("data"));
    };
    restore();
    let z = Server::start(bin, &cfg).unwrap();
    let mut cz = z.client();
    println!(
        "4. restored older copy: reservation issued before the restore, before any new claim: {:?}",
        cz.call(&Request::AckJob(r2)).unwrap()
    );
    let (a1, a2) = (take(&mut cz), take(&mut cz));
    println!(
        "   claims after the restore: {a1:?} {a2:?}; same token as before the restore: {}",
        a1 == r2 || a2 == r2
    );
    println!(
        "   old reservation presented after the re-claim: {:?}",
        cz.call(&Request::AckJob(r2)).unwrap()
    );
    z.kill();
    // Procedure of docs/DURABILITY.md: starts without any client until the incarnation exceeds that of the lost instance.
    let incarnation = |r: &Reservation| r.fencing_token >> 32;
    let start_above = |lost: &Reservation, jobs: &[u128]| {
        let mut starts = 0;
        loop {
            starts += 1;
            let z = Server::start(bin, &cfg).unwrap();
            jobs.iter().for_each(|&i| {
                assert!(matches!(
                    z.client().call(&push(i)).unwrap(),
                    Response::Push(_)
                ))
            });
            let first = take(&mut z.client());
            if incarnation(&first) > incarnation(lost) {
                let second = take(&mut z.client());
                break (z, starts, [first, second]);
            }
            z.kill();
        }
    };
    let judge = |z: Server, step: &str, starts: u32, lost: Reservation, taken: [Reservation; 2]| {
        let late = z.client().call(&Request::AckJob(lost)).unwrap();
        let refused = matches!(&late, Response::Error(e) if e.code == ErrorCode::StaleReservation);
        println!(
            "{step} started {starts} times, incarnation {} after {}: the job of the old reservation is claimed again: {}; \
             old reservation: {late:?}",
            incarnation(&taken[0]),
            incarnation(&lost),
            taken.iter().any(|r| r.job_id == lost.job_id)
        );
        z.kill();
        refused
    };
    restore();
    let (z, starts, taken) = start_above(&r2, &[]);
    let restored = judge(z, "5. restored older copy", starts, r2, taken);
    // An empty directory in place of the lost one, and the producers send the same jobs again.
    let empty = || std::fs::remove_dir_all(dir.join("data")).unwrap();
    empty();
    let first_life = |jobs: &[u128]| {
        let z = Server::start(bin, &cfg).unwrap();
        jobs.iter().for_each(|&i| {
            assert!(matches!(
                z.client().call(&push(i)).unwrap(),
                Response::Push(_)
            ))
        });
        let r = take(&mut z.client());
        (z, r)
    };
    let (z, lost) = first_life(&[1, 2]);
    z.kill();
    empty();
    let (z, again) = first_life(&[1, 2]);
    println!(
        "6. empty directory in place of the lost one, same jobs sent again: {lost:?} / {again:?}; identical: {}; old reservation: {:?}",
        lost == again,
        z.client().call(&Request::AckJob(lost)).unwrap()
    );
    z.kill();
    empty();
    let (z, starts, taken) = start_above(&lost, &[1, 2]);
    let replaced = judge(z, "7. empty directory", starts, lost, taken);
    let _ = std::fs::remove_dir_all(&dir);
    !(restored && replaced) as i32
}

// ---- Power cut model, driven by tools/powercut.py ----

/// Position of the last record written in the journal of a shard. A segment has the position of its first record in its name and 8 bytes of
/// header; a record is length u32, 4 bytes, position u64, job u128, content, checksum u32.
fn last_position(shard: &Path) -> u64 {
    loop {
        let segments = std::fs::read_dir(shard).unwrap().filter_map(|e| {
            let path = e.unwrap().path();
            let name = path.file_name()?.to_str()?;
            let first = name.strip_prefix("wal-")?.strip_suffix(".log")?;
            Some((first.parse::<u64>().unwrap(), path))
        });
        let Some((first, path)) = segments.max() else {
            return 0;
        };
        // Removed in the meantime: there is a newer one.
        let Ok(bytes) = std::fs::read(path) else {
            continue;
        };
        let (mut at, mut last) = (8, first - 1);
        while let Some(head) = bytes.get(at..at + 16) {
            at += 36 + u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
            if at > bytes.len() {
                break;
            }
            last = u64::from_le_bytes(head[8..].try_into().unwrap());
        }
        return last;
    }
}

/// Kills the server run by `strace` (child of our child), then waits for `strace` itself.
fn kill_traced(mut s: Server) {
    let st = s.child.id();
    for k in std::fs::read_to_string(format!("/proc/{st}/task/{st}/children"))
        .unwrap()
        .split_whitespace()
    {
        assert!(Command::new("kill")
            .args(["-9", k])
            .status()
            .unwrap()
            .success());
    }
    s.child.wait().unwrap();
}

#[derive(Clone, Debug)]
struct Line {
    life: u64,
    /// Rank of the answer on the connection of that life.
    k: u64,
    op: Op,
    id: u128,
    /// Owner of the job during that life.
    shard: usize,
    max: u32,
    len: u32,
    token: u64,
    reservation: u64,
}

/// Job of the traced lives, as the client knows it.
struct Traced {
    state: JobState,
    attempts: u32,
    channel: u16,
    key: Vec<u8>,
    line: Line,
}

/// One sequential client against servers run under `strace`. Each answer with an effect gives one line of `history.txt` per job.
/// Each life ends with a SIGKILL; in `balanced` the last operations are then written but not synchronised (long sync interval). The kill waits
/// until they are written, however slow the disk is: the next life must find them.
fn trace_run(a: &Args) -> i32 {
    use std::fmt::Write;
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = config(&dir, a, 3_600_000, 1_000_000);
    let t = std::fs::read_to_string(&cfg).unwrap().replace(
        "sync_interval_ms = 5",
        &format!("sync_interval_ms = {}", a.num("sync-ms", 400)),
    );
    std::fs::write(&cfg, t).unwrap();
    let (shards, mut r) = (a.num("shards", 2) as usize, Rng(a.num("seed", 1)));
    let (data, traced) = (dir.join("data"), a.required("servers"));
    let mut out = String::new();
    let mut model: BTreeMap<u128, Traced> = BTreeMap::new();
    let mut held: Vec<Reservation> = vec![];
    let moves = a.get("moves");
    let divided = moves.is_some() || a.num("activated", 0) == 1;
    let interrupted = a.num("interrupted", 0) == 1;
    let mut life = 0;
    for turn in 0..a.num("lives", 3) {
        if divided && turn == 1 {
            let done = activate(traced, &cfg, &data, &mut 0);
            assert_eq!(done.is_err(), interrupted && moves.is_none(), "{done:?}");
            life += 1;
        }
        if let Some(program) = moves.filter(|_| turn > 1) {
            let mut migrate = Command::new(traced);
            migrate.env("SERVER", program).arg("--config").arg(&cfg);
            migrate.args(["--moves", "2", "--largest", "256"]);
            migrate.args(["--seed", &r.draw().to_string()]);
            if turn > 2 {
                migrate.env_remove("KILL_AT");
            }
            let done = migrate.output().unwrap();
            let killed = interrupted && turn == 2;
            assert_eq!(done.status.success(), !killed, "{done:?}");
            life += 1;
        }
        let s = Server::start(traced, &cfg).unwrap();
        let owners = is_divided(&data).then(|| table(&data, shards).owners().clone());
        let owner = |channel: u16, key: &[u8]| match &owners {
            Some(owners) => owners.of(owners.partitions().of(channel.into(), key)),
            None => shard_for(channel, key, shards),
        };
        for j in model.values_mut() {
            j.line.shard = owner(j.channel, &j.key);
            if j.state == JobState::Claimed {
                j.state = if j.attempts >= j.line.max {
                    JobState::Dead
                } else {
                    JobState::Ready
                };
            }
        }
        held.clear();
        let written = |shard: usize| last_position(&data.join(format!("shard-{shard}")));
        // One record for each effect.
        let mut expected: Vec<u64> = (0..shards).map(written).collect();
        let mut c = s.client();
        let mut k = 0;
        // The jobs of the first life have no partition, and their shard could not give anything.
        let empty = moves.is_some() && turn == 0;
        for _ in 0..if empty { 0 } else { a.num("ops", 220) } {
            let dice = r.below(100);
            let waiting: Vec<u128> = model
                .iter()
                .filter(|(_, j)| j.state == JobState::Ready)
                .map(|(i, _)| *i)
                .collect();
            let mut say = |l: &Line| {
                expected[l.shard] += 1;
                writeln!(
                    out,
                    "{}\t{}\t{:?}\t{:x}\t{}\t{}\t{}\t{}\t{}",
                    l.life, l.k, l.op, l.id, l.shard, l.max, l.len, l.token, l.reservation
                )
                .unwrap()
            };
            if dice < 45 {
                let v: Vec<PushRequest> = (0..if dice < 35 { 1 } else { 2 + r.below(4) })
                    .map(|_| PushRequest {
                        job_id: (r.draw() as u128) << 64 | r.draw() as u128 | 1,
                        channel_id: r.below(3) as u16,
                        priority: r.below(3) as u8,
                        max_attempts: 1 + r.below(3) as u32,
                        delay_ms: 0,
                        partition_key: vec![r.below(64) as u8],
                        payload: vec![r.draw() as u8; r.below(300) as usize],
                    })
                    .collect();
                k += 1;
                if v.len() == 1 {
                    assert!(
                        matches!(c.call(&Request::PushJob(v[0].clone())).unwrap(), Response::Push(o) if !o.duplicate)
                    );
                } else {
                    assert!(
                        matches!(c.call(&Request::PushBatch(v.clone())).unwrap(), Response::PushBatch(x) if x.iter().all(|o| o.is_ok()))
                    );
                }
                for q in v {
                    let l = Line {
                        life,
                        k,
                        op: Op::Push,
                        id: q.job_id,
                        shard: owner(q.channel_id, &q.partition_key),
                        max: q.max_attempts,
                        len: q.payload.len() as u32,
                        token: 0,
                        reservation: 0,
                    };
                    say(&l);
                    let job = Traced {
                        state: JobState::Ready,
                        attempts: 0,
                        channel: q.channel_id,
                        key: q.partition_key,
                        line: l,
                    };
                    model.insert(q.job_id, job);
                }
            } else if dice < 70 || held.is_empty() && dice < 90 {
                k += 1;
                if let Response::Claim(Some(j)) = c
                    .call(&Request::ClaimNextJob {
                        channel_id: r.below(3) as u16,
                        lease_ms: 3_600_000,
                        wait_ms: 0,
                    })
                    .unwrap()
                {
                    let m = model.get_mut(&j.job_id).unwrap();
                    m.state = JobState::Claimed;
                    m.attempts += 1;
                    say(&Line {
                        life,
                        k,
                        op: Op::Claim,
                        token: j.fencing_token,
                        reservation: j.reservation_id,
                        ..m.line.clone()
                    });
                    held.push(reservation(&j));
                }
            } else if dice >= 96 || held.is_empty() {
                let Some(id) =
                    (!waiting.is_empty()).then(|| waiting[r.below(waiting.len() as u64) as usize])
                else {
                    continue;
                };
                k += 1;
                assert_eq!(
                    c.call(&Request::CancelJob { job_id: id }).unwrap(),
                    Response::Cancel
                );
                let m = model.get_mut(&id).unwrap();
                m.state = JobState::Cancelled;
                say(&Line {
                    life,
                    k,
                    op: Op::Cancel,
                    ..m.line.clone()
                });
            } else {
                let i = r.below(held.len() as u64) as usize;
                let res = held[i];
                let (op, q) = match dice {
                    70..=84 => (Op::Ack, Request::AckJob(res)),
                    85..=90 => (
                        Op::Retry,
                        Request::NackJob {
                            reservation: res,
                            kind: NackKind::Retry { delay_ms: Some(0) },
                        },
                    ),
                    91..=92 => (
                        Op::Fail,
                        Request::NackJob {
                            reservation: res,
                            kind: NackKind::Fail,
                        },
                    ),
                    _ => (
                        Op::Extend,
                        Request::ExtendLease {
                            reservation: res,
                            lease_ms: 3_600_000,
                        },
                    ),
                };
                k += 1;
                assert!(!matches!(c.call(&q).unwrap(), Response::Error(_)));
                let m = model.get_mut(&res.job_id).unwrap();
                m.state = match op {
                    Op::Ack => JobState::Completed,
                    Op::Fail => JobState::Dead,
                    Op::Retry if m.attempts >= m.line.max => JobState::Dead,
                    Op::Retry => JobState::Ready,
                    _ => JobState::Claimed,
                };
                if op != Op::Extend {
                    held.swap_remove(i);
                }
                say(&Line {
                    life,
                    k,
                    op,
                    ..m.line.clone()
                });
            }
        }
        std::thread::sleep(Duration::from_millis(120));
        let start = Instant::now();
        while (0..shards).any(|shard| written(shard) < expected[shard]) {
            assert!(start.elapsed().as_secs() < 60, "a journal is stuck");
            std::thread::sleep(Duration::from_millis(5));
        }
        kill_traced(s);
        life += 1;
    }
    std::fs::write(dir.join("history.txt"), &out).unwrap();
    println!(
        "history: {} effects on {} jobs",
        out.lines().count(),
        model.len()
    );
    0
}

type View = BTreeMap<u128, (JobState, u32)>;

/// State of these jobs after their first `n` effects and a restart.
fn replayed(lines: &[&Line], n: usize) -> View {
    let mut v: BTreeMap<u128, (JobState, u32, u32)> = BTreeMap::new();
    let restart = |v: &mut BTreeMap<u128, (JobState, u32, u32)>| {
        for x in v.values_mut().filter(|x| x.0 == JobState::Claimed) {
            x.0 = if x.1 >= x.2 {
                JobState::Dead
            } else {
                JobState::Ready
            };
        }
    };
    for (i, l) in lines[..n].iter().enumerate() {
        if i > 0 && lines[i - 1].life != l.life {
            restart(&mut v);
        }
        if l.op == Op::Push {
            v.insert(l.id, (JobState::Ready, 0, l.max));
            continue;
        }
        let x = v.get_mut(&l.id).unwrap();
        (x.0, x.1) = match l.op {
            Op::Claim => (JobState::Claimed, x.1 + 1),
            Op::Ack => (JobState::Completed, x.1),
            Op::Fail => (JobState::Dead, x.1),
            Op::Cancel => (JobState::Cancelled, x.1),
            Op::Retry => (
                if x.1 >= x.2 {
                    JobState::Dead
                } else {
                    JobState::Ready
                },
                x.1,
            ),
            _ => (x.0, x.1),
        };
    }
    restart(&mut v);
    v.into_iter().map(|(i, x)| (i, (x.0, x.1))).collect()
}

/// Disk that a power cut may leave, built by powercut.py.
struct Survivor {
    dir: PathBuf,
    /// Life of the server during which this disk is the latest possible one, and answers that had begun to leave.
    life: u64,
    answers: u64,
    variants: String,
}

fn read_history(path: &str) -> Vec<Line> {
    let ops = [
        Op::Push,
        Op::Claim,
        Op::Ack,
        Op::Retry,
        Op::Fail,
        Op::Cancel,
        Op::Extend,
    ];
    let text = std::fs::read_to_string(path).unwrap();
    text.lines()
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            Line {
                life: f[0].parse().unwrap(),
                k: f[1].parse().unwrap(),
                op: ops.into_iter().find(|o| format!("{o:?}") == f[2]).unwrap(),
                id: u128::from_str_radix(f[3], 16).unwrap(),
                shard: f[4].parse().unwrap(),
                max: f[5].parse().unwrap(),
                len: f[6].parse().unwrap(),
                token: f[7].parse().unwrap(),
                reservation: f[8].parse().unwrap(),
            }
        })
        .collect()
}

fn read_survivors(path: &str) -> Vec<Survivor> {
    let text = std::fs::read_to_string(path).unwrap();
    text.lines()
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            Survivor {
                dir: f[0].into(),
                life: f[1].parse().unwrap(),
                answers: f[2].parse().unwrap(),
                variants: f[3].into(),
            }
        })
        .collect()
}

#[derive(Default)]
struct Judgement {
    violations: Vec<String>,
    /// Answered effects absent from the disk (possible in `balanced` only).
    lost: u64,
    checks: u64,
}

/// Number of answered effects that `view` does not have, if the life `last` is the only one that can be incomplete: every effect of the lives before
/// it is there, and the first ones that each shard has received during it. Otherwise, what does not fit.
fn missing(
    history: &[Line],
    state: &Survivor,
    last: u64,
    strict: bool,
    shards: usize,
    view: &View,
) -> std::result::Result<u64, String> {
    let touched = history.iter().filter(|l| l.life == last);
    let touched: BTreeMap<u128, usize> = touched.map(|l| (l.id, l.shard)).collect();
    let mut lost = 0;
    // The jobs of each shard that this life has touched, then all the others.
    for shard in (0..shards).map(Some).chain([None]) {
        let mine = |id: &u128| touched.get(id).copied() == shard;
        let mut found = view.clone();
        found.retain(|id, _| mine(id));
        let lines = history.iter().filter(|l| l.life <= last && mine(&l.id));
        let lines: Vec<&Line> = lines.collect();
        let count = |upto| lines.iter().filter(|l| (l.life, l.k) <= upto).count();
        // The request that follows the last answer may have been written too.
        let (acked, sent) = (
            count((state.life, state.answers)),
            count((state.life, state.answers + 1)),
        );
        // Strict: every answered effect. Balanced: up to the last answered claim.
        let claim = lines[..acked].iter().rposition(|l| l.op == Op::Claim);
        let inherited = lines.iter().filter(|l| l.life < last).count();
        let required = if strict {
            acked
        } else {
            claim.map_or(0, |i| i + 1).max(inherited)
        };
        let durable = |n: &usize| replayed(&lines, *n) == found;
        match (required..=sent).rev().find(durable) {
            Some(n) => lost += acked.saturating_sub(n) as u64,
            None => {
                let any = (0..=lines.len()).rev().find(durable);
                return Err(format!(
                    "shard {shard:?} after the life {last}: {} jobs; {acked} effects answered ({sent} sent, {required} required); \
                     durable state = first {any:?} effects",
                    found.len()
                ));
            }
        }
    }
    Ok(lost)
}

/// Compares every job of a server started on `state` with the history of the answers.
fn judge(
    c: &mut Client<TcpStream>,
    history: &[Line],
    state: &Survivor,
    strict: bool,
    shards: usize,
    divided: bool,
) -> Judgement {
    let mut j = Judgement::default();
    let mut view = View::new();
    for l in history.iter().filter(|l| l.op == Op::Push) {
        j.checks += 1;
        match call_retry(c, &Request::GetJob { job_id: l.id }) {
            Response::Job(v) => {
                if v.payload_length != l.len || v.max_attempts != l.max {
                    j.violations
                        .push(format!("job {:x}: attributes changed", l.id));
                }
                let seen = match v.state {
                    JobState::Scheduled => JobState::Ready,
                    other => other,
                };
                view.insert(l.id, (seen, v.attempts));
            }
            Response::Error(e) if e.code == ErrorCode::NotFound => {}
            x => j.violations.push(format!("get {:x}: {x:?}", l.id)),
        }
    }
    // Before it accepts a connection, a start has synchronized everything that the previous lives had written, in every shard. So only one life can
    // be incomplete: this one or, as long as it has not answered, the last one that wrote something.
    let earlier = history.iter().map(|l| l.life).filter(|l| *l < state.life);
    let before = earlier.max().filter(|_| state.answers == 0);
    let lives = [state.life].into_iter().chain(before);
    let fits: Vec<_> = lives
        .map(|last| missing(history, state, last, strict, shards, &view))
        .collect();
    match fits.iter().find_map(|fit| fit.as_ref().ok()) {
        Some(lost) => j.lost = *lost,
        None => j
            .violations
            .extend(fits.into_iter().filter_map(|f| f.err())),
    }
    let total = view.len() as u64;
    if let Response::Stats(q) = call_retry(c, &Request::GetQueueStats { channel_id: None }) {
        let n = q.ready + q.scheduled + q.claimed + q.completed + q.dead + q.cancelled;
        if n != total || q.claimed != 0 {
            j.violations
                .push(format!("the engine counts {n} jobs, {total} found: {q:?}"));
        }
    }
    // Reservations issued before the cut stay refused.
    let claims = history
        .iter()
        .filter(|l| l.op == Op::Claim && (l.life, l.k) <= (state.life, state.answers + 1));
    for l in claims.rev().take(6) {
        let old = Reservation {
            job_id: l.id,
            reservation_id: l.reservation,
            fencing_token: l.token,
        };
        if !matches!(call_retry(c, &Request::AckJob(old)), Response::Error(_)) {
            j.violations
                .push(format!("old reservation of {:x} accepted", l.id));
        }
    }
    // New tokens are greater than every token given to a client before the cut: by the shard of the job, or by any shard of a divided directory.
    for channel_id in 0..3 {
        let claim = Request::ClaimNextJob {
            channel_id,
            lease_ms: 60_000,
            wait_ms: 0,
        };
        if let Response::Claim(Some(job)) = call_retry(c, &claim) {
            let l = history.iter().find(|l| l.id == job.job_id).unwrap();
            let given = history.iter().filter(|x| {
                (x.life, x.k) <= (state.life, state.answers) && (divided || x.shard == l.shard)
            });
            let before = given.map(|x| x.token).max().unwrap_or(0);
            if job.fencing_token <= before {
                j.violations.push(format!(
                    "job {:x}: token {} issued again (previous maximum {before})",
                    l.id, job.fencing_token
                ));
            }
        }
    }
    j
}

/// Starts the engine on each survivor of `--list` and compares every job with the history.
fn check_states(a: &Args) -> i32 {
    let history = read_history(a.required("history"));
    let states = read_survivors(a.required("list"));
    let (strict, shards) = (a.required("mode") == "strict", a.num("shards", 2) as usize);
    let next = std::sync::atomic::AtomicUsize::new(0);
    let divided = std::sync::atomic::AtomicUsize::new(0);
    let refused = std::sync::Mutex::new(BTreeMap::<String, u64>::new());
    let unjudged = std::sync::Mutex::new(vec![]);
    let all = std::sync::Mutex::new(Judgement::default());
    std::thread::scope(|scope| {
        for _ in 0..a.num("jobs", 4) {
            scope.spawn(|| {
                while let Some(state) = states.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let config = config(&state.dir, a, 3_600_000, 1_000_000);
                    let data = state.dir.join("data");
                    let is_divided = is_divided(&data);
                    divided.fetch_add(is_divided as usize, Ordering::Relaxed);
                    match Server::start(a.required("servers"), &config) {
                        Err(e) => {
                            let Some((_, why)) = e.split_once("failed to start: ") else {
                                unjudged.lock().unwrap().push(e);
                                continue;
                            };
                            let why = why.replace(&*state.dir.to_string_lossy(), "");
                            let when = if state.answers == 0 { "no" } else { "one" };
                            let key = format!(
                                "life {}, {when} answer sent, variant {}: {}",
                                state.life,
                                state.variants,
                                why.chars().take(230).collect::<String>()
                            );
                            *refused.lock().unwrap().entry(key).or_default() += 1;
                        }
                        Ok(s) => {
                            let mut one =
                                judge(&mut s.client(), &history, state, strict, shards, is_divided);
                            s.kill();
                            if is_divided {
                                one.violations
                                    .extend(unequal_incarnations(&data, shards as u64));
                            }
                            let mut all = all.lock().unwrap();
                            all.checks += one.checks;
                            all.lost = all.lost.max(one.lost);
                            let name = state.dir.file_name().unwrap().to_string_lossy();
                            let place = format!(
                                "{} life {} after answer {} [{name}]",
                                state.variants, state.life, state.answers
                            );
                            all.violations
                                .extend(one.violations.iter().map(|v| format!("{place}: {v}")));
                        }
                    }
                    let _ = std::fs::remove_dir_all(&state.dir);
                }
            });
        }
    });
    let (all, refused) = (all.into_inner().unwrap(), refused.into_inner().unwrap());
    // Killed by something else, or no answer in time: the engine has not refused these files.
    let unjudged = unjudged.into_inner().unwrap();
    for e in unjudged.iter().take(3) {
        println!("NOT JUDGED: {e}");
    }
    println!(
        "states={} divided={divided:?} job_checks={} refused_starts={} max_answered_effects_lost={} violations={}",
        states.len(),
        all.checks,
        refused.values().sum::<u64>(),
        all.lost,
        all.violations.len()
    );
    for (why, n) in &refused {
        println!("  REFUSED x{n}: {why}");
    }
    for v in all.violations.iter().take(12) {
        println!("  VIOLATION {v}");
    }
    if unjudged.is_empty() {
        !all.violations.is_empty() as i32
    } else {
        2
    }
}

/// Batches of at most 250 pushes on a server already running, every answer checked.
fn push_all(a: &Args) -> i32 {
    let mut c = Client::connect_tcp(a.required("addr")).unwrap();
    let first = a.num("first", 1) as u128;
    let jobs: Vec<u128> = (first..first + a.num("count", 250) as u128).collect();
    for batch in jobs.chunks(250) {
        let v = batch
            .iter()
            .map(|&job_id| PushRequest {
                job_id,
                channel_id: 1,
                priority: 0,
                max_attempts: 3,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![7; 512],
            })
            .collect();
        let Response::PushBatch(r) = c.call(&Request::PushBatch(v)).unwrap() else {
            return 1;
        };
        if r.iter().any(|x| x.is_err()) {
            return 1;
        }
    }
    if a.num("hold", 0) > 0 {
        let claim = Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 3_600_000,
            max: a.num("hold", 0) as u32,
            wait_ms: 0,
        };
        return !matches!(c.call(&claim).unwrap(), Response::ClaimBatch(v) if !v.is_empty()) as i32;
    }
    0
}

/// Prints how many of these jobs the server knows, each lookup answered.
fn get_all(a: &Args) -> i32 {
    let mut c = Client::connect_tcp(a.required("addr")).unwrap();
    let first = a.num("first", 1) as u128;
    let known = (first..first + a.num("count", 250) as u128)
        .filter(
            |&job_id| match c.call(&Request::GetJob { job_id }).unwrap() {
                Response::Job(_) => true,
                Response::Error(e) if e.code == ErrorCode::NotFound => false,
                r => panic!("job {job_id}: {r:?}"),
            },
        )
        .count();
    println!("{known}");
    0
}

/// A small divided directory, with jobs from before and after the division.
fn divided(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let (cfg, bin) = (config(&dir, a, 3_600_000, 1_000_000), a.required("servers"));
    let (mut r, mut w) = (Rng(a.num("seed", 1)), Worker::default());
    for life in 0..2 {
        if life == 1 {
            activate(bin, &cfg, &dir.join("data"), &mut 0).unwrap();
        }
        let s = Server::start(bin, &cfg).unwrap();
        push_batches(&mut s.client(), &mut r, &mut w, 0..1);
        claim_rounds(&mut s.client(), &mut w, 1);
        std::thread::sleep(Duration::from_millis(100));
        s.kill();
    }
    0
}

/// The division has no way back: the earlier release refuses the directory and leaves it as it is, whatever has been written since. It opens
/// the copy made before, with all its jobs, and the new version can divide the copy again.
fn one_way(a: &Args) -> i32 {
    let dir = PathBuf::from(a.required("dir"));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = config(&dir, a, 3_600_000, 1_000_000);
    let (data, copy, last) = (dir.join("data"), dir.join("copy"), dir.join("last"));
    let (previous, new) = a.required("servers").split_once(',').unwrap();
    let mut r = Rng(a.num("seed", 1));
    let (mut w, mut t) = (Worker::default(), Tally::default());
    let mut wrong = vec![];
    let mut refusals = 0;
    let mut check = |what: &str, ok: bool| {
        if !ok {
            wrong.push(what.to_owned());
        }
    };

    let s = Server::start(previous, &cfg).unwrap();
    push_batches(&mut s.client(), &mut r, &mut w, 0..4);
    claim_rounds(&mut s.client(), &mut w, 2);
    std::thread::sleep(Duration::from_millis(100));
    s.kill();
    copy_tree(&data, &copy);
    let unknown = partitions(previous, &cfg, Some(&copy));
    check("the earlier release knows the command", unknown.is_err());
    let only_read = partitions(new, &cfg, None);
    check(
        "without a copy, the command does more than explain",
        only_read.is_err_and(|said| said.contains("Nothing has been changed")),
    );
    check(
        "the directory has changed",
        differences(&copy, &data).is_empty(),
    );
    partitions(new, &cfg, Some(&copy)).unwrap();
    let before = w.clone();
    mark_old(std::slice::from_mut(&mut w));

    // Refused as soon as it is divided, then with new jobs, then after two more lives, then once restored from a backup: what happened after the
    // backup is lost, and only that. Each life is judged with the contract of the mode.
    let judge = |bin: &str, w: &mut Worker, t: &mut Tally, life: u64| {
        let s = Server::start(bin, &cfg).unwrap();
        let strict = a.get("mode").unwrap_or("strict") == "strict";
        verify(&mut s.client(), std::slice::from_mut(w), strict, t, life);
        s
    };
    let mut backup = w.clone();
    for life in 0..4 {
        if life == 3 {
            std::fs::remove_dir_all(&data).unwrap();
            copy_tree(&last, &data);
            w = backup;
        }
        let _ = std::fs::remove_dir_all(&last);
        copy_tree(&data, &last);
        backup = w.clone();
        match Server::start(previous, &cfg) {
            Ok(s) => {
                s.kill();
                check("the earlier release opens a divided directory", false);
            }
            Err(e) => {
                let expected = e.contains("exit status: 2") && e.contains("META mismatch");
                check(&format!("another refusal: {e}"), expected);
                refusals += 1;
            }
        }
        check(
            "a refusal changes a file",
            differences(&last, &data).is_empty(),
        );
        let s = judge(new, &mut w, &mut t, life);
        push_batches(&mut s.client(), &mut r, &mut w, 0..2);
        claim_rounds(&mut s.client(), &mut w, 1);
        std::thread::sleep(Duration::from_millis(100));
        s.kill();
    }
    judge(new, &mut w, &mut t, 4).kill();
    check_old(std::slice::from_ref(&w), new, &cfg, &mut t.violations);

    // The way back: the copy takes the place of the directory. The jobs pushed since are lost, and only them.
    std::fs::remove_dir_all(&data).unwrap();
    copy_tree(&copy, &data);
    let mut w = before;
    for (life, bin) in (10..).zip([previous, new, previous]) {
        judge(bin, &mut w, &mut t, life).kill();
    }
    let _ = std::fs::remove_dir_all(&copy);
    activate(new, &cfg, &data, &mut 0).unwrap();
    judge(new, &mut w, &mut t, 20).kill();

    t.violations.extend(wrong);
    println!(
        "one-way mode={} shards={} refusals={refusals} job_checks={} old_reservations_refused={} violations={}",
        a.get("mode").unwrap_or("strict"),
        a.num("shards", 2),
        t.jobs,
        t.old_refused,
        t.violations.len()
    );
    t.violations
        .iter()
        .take(8)
        .for_each(|v| println!("  VIOLATION {v}"));
    if t.violations.is_empty() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    !t.violations.is_empty() as i32
}

fn main() {
    let (command, a) = Args::command();
    std::process::exit(match command.as_str() {
        "crash" => crash(&a),
        "recover-kill" => recover_kill(&a),
        "many-moves" => many_moves(&a),
        "activate-kill" => activate_kill(&a),
        "one-way" => one_way(&a),
        "trace-run" => trace_run(&a),
        "check-states" => check_states(&a),
        "divided" => divided(&a),
        "drain" => drain(&a),
        "purge" => purge(&a),
        "shared" => shared(&a),
        "push" => push_all(&a),
        "get" => get_all(&a),
        c => panic!("unknown command {c}"),
    });
}
