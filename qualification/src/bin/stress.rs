//! Stress harness over TCP with an exact account of every job. No fault is injected; the server is a released executable.
//!
//!   stress --server BIN --dir D --mode memory|balanced|strict [--shards 4] [--rounds 3] [--jobs 20000 per round] [--seed 1]
//!          [--producers 8] [--window 16] [--push-batch 8] [--consumers 8] [--claim-batch 16] [--subscribers 0] [--slow 0]
//!          [--mailbox 4096] [--max-jobs 1000000] [--snapshot-every 100000] [--payload 512] [--lease 2000] [--nack 3] [--hold 0]
//!          [--extend 0] [--keys 0] [--fault lost|again|order|owner|token|payload|extend]
//!   stop   --server BIN --dir D --mode balanced|strict [--signal TERM|KILL] [--ms 1500] ...      acknowledged pushes lost by one stop under load
//!
//! `--activated 1`: the data directory is first divided into partitions.
//!
//! Checked for every job: accepted once (a refused push leaves no trace), payload intact, never two valid reservations at the same time
//! (server clock), a new fencing token at each reservation, no valid reservation refused, acknowledged exactly once, nothing left at the end.
//!
//! `--extend P`: P % of the claims are extended by a heartbeat for each job, and kept beyond their first deadline before the acknowledgement.
//! `--keys N`: every job has one of N partition keys. A producer waits for the answer before the next job of the same key; the first
//! reservations of a key must then follow the order of its pushes.
//! `--fault NAME`: the client plays one defect of an engine. The checks must see it: these are their negative controls.
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_qualification::{activate, clock, reservation, usage, Args, Rng, Server, Usage};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

const ACCEPTED: u8 = 1;
const FAULTS: [&str; 7] = [
    "lost", "again", "order", "owner", "token", "payload", "extend",
];
/// A reservation and its deadline, on the server clock.
type Lease = (Reservation, u64);
/// A reservation received by a client.
#[derive(Clone, Copy, Default)]
struct Reserved {
    /// Shard in the 16 high bits, then the rank of the reservation in this shard. 0: none.
    id: u64,
    token: u64,
    /// Start and end on the server clock, in milliseconds.
    at: u64,
    deadline: u64,
    /// The client gave it back: acknowledged or refused.
    released: bool,
}
impl Reserved {
    fn before(&self, other: &Self) -> bool {
        if self.id >> 48 == other.id >> 48 {
            self.id < other.id
        } else {
            self.at < other.at
        }
    }
}
/// First and last reservations of a job.
#[derive(Default)]
struct Known {
    first: Reserved,
    last: Reserved,
}
struct Sh {
    seed: u64,
    keys: u64,
    fault: String,
    payload: u64,
    lease: u32,
    nack: u64,
    hold: u64,
    extend: u64,
    pushed: Vec<AtomicU8>,
    done: Vec<AtomicU8>,
    known: Vec<Mutex<Known>>,
    completed: AtomicU64,
    refused: AtomicU64,
    claims: AtomicU64,
    nacks: AtomicU64,
    held: AtomicU64,
    extended: AtomicU64,
    stale: AtomicU64,
    slow_answers: AtomicU64,
    stop: AtomicBool,
    bad: Mutex<Vec<String>>,
    lat: Mutex<Vec<u32>>,
}
impl Sh {
    fn violation(&self, m: String) {
        let mut b = self.bad.lock().unwrap();
        if b.len() < 50 {
            b.push(m);
        }
    }
    fn plays(&self, fault: &str) -> bool {
        self.fault == fault
    }
    fn id(&self, i: u64) -> u128 {
        ((Rng(i ^ self.seed << 40).draw() as u128) << 64) | (i as u128 + 1)
    }
    fn body(&self, i: u64) -> Vec<u8> {
        let mut r = Rng(i.wrapping_mul(31) ^ self.seed);
        let n = if self.payload == 0 {
            0
        } else {
            r.draw() % (self.payload + 1)
        };
        (0..n)
            .map(|k| (i as u8).wrapping_mul(17) ^ k as u8)
            .collect()
    }
    fn req(&self, i: u64) -> PushRequest {
        let mut r = Rng(i ^ 0xABCD ^ self.seed);
        let x = r.draw();
        if self.keys > 0 {
            return PushRequest {
                job_id: self.id(i),
                channel_id: 1,
                priority: 0,
                max_attempts: 1000,
                delay_ms: 0,
                partition_key: ((i % self.keys) as u32).to_le_bytes().to_vec(),
                payload: self.body(i),
            };
        }
        PushRequest {
            job_id: self.id(i),
            channel_id: 1,
            priority: (x % 3) as u8,
            max_attempts: 1000,
            delay_ms: if x.is_multiple_of(11) { x >> 8 & 63 } else { 0 },
            partition_key: if x.is_multiple_of(5) {
                vec![(x >> 16) as u8; 3]
            } else {
                vec![]
            },
            payload: self.body(i),
        }
    }
    /// Compares a reservation with the last one known for the job. Two clients can read their answers in the other order: when the disk is
    /// slow, a lease can be over before its answer leaves the server.
    fn reserved(&self, job: usize, j: &ClaimedJob) {
        let new = Reserved {
            id: j.reservation_id,
            token: j.fencing_token,
            at: j.lease_deadline - self.lease as u64,
            deadline: j.lease_deadline,
            released: false,
        };
        let mut known = self.known[job].lock().unwrap();
        let last = known.last;
        let late = new.before(&last);
        if !late && self.done[job].load(Acquire) != 0 {
            self.violation(format!("job {job} delivered after its acknowledgement"));
        }
        let (one, next) = if late { (new, last) } else { (last, new) };
        let left = one.deadline.saturating_sub(next.at);
        if !one.released && left > 0 && left > clock::back_ms() {
            self.violation(format!(
                "job {job} reserved {left} ms before the end of a valid reservation"
            ));
        }
        if one.id != 0 && next.token <= one.token {
            self.violation(format!(
                "job {job}: fencing token {} not greater than the previous one",
                next.token
            ));
        }
        if known.first.id == 0 || new.before(&known.first) {
            known.first = new;
        }
        if !late {
            known.last = new;
            known.last.token += (self.plays("token") as u64) << 40;
        }
    }
    fn release(&self, job: usize, reservation: u64) {
        let mut known = self.known[job].lock().unwrap();
        if known.last.id == reservation && !self.plays("owner") {
            known.last.released = true;
        }
    }
    /// Checks a delivery and says what the client does with it. `beat`: an acknowledgement comes after a heartbeat.
    fn received(&self, j: &ClaimedJob, r: &mut Rng, beat: bool) -> Action {
        let i = (j.job_id as u64).wrapping_sub(1);
        self.claims.fetch_add(1, Relaxed);
        if i as usize >= self.done.len() || j.job_id != self.id(i) {
            self.violation(format!("unknown job {:#x}", j.job_id));
            return Action::Hold;
        }
        let k = i as usize;
        if j.payload != self.body(i) {
            self.violation(format!("payload of job {i} altered"));
        }
        self.reserved(k, j);
        let x = r.draw() % 100;
        if x < self.hold {
            self.held.fetch_add(1, Relaxed);
            return Action::Hold;
        }
        if beat && x >= self.hold + self.nack {
            return Action::Extend;
        }
        // Released before sending: the server may apply the request before its answer is read.
        self.release(k, j.reservation_id);
        if x < self.hold + self.nack {
            Action::Nack
        } else {
            Action::Ack
        }
    }
    /// Notes the answer to a push; `false` when it was refused by back-pressure and must be sent again.
    fn accepted(&self, i: u64, o: std::result::Result<PushOutcome, EngineError>) -> bool {
        match o {
            Ok(o) => {
                if o.duplicate {
                    self.violation(format!(
                        "job {i} reported as a duplicate at its first acceptance"
                    ));
                }
                self.pushed[i as usize].store(ACCEPTED, Release);
            }
            Err(e) if e.code == ErrorCode::Overloaded => {
                self.refused.fetch_add(1, Relaxed);
                return false;
            }
            Err(e) => {
                if !self.stop.load(Relaxed) {
                    self.violation(format!("push of job {i}: {e:?}"));
                }
            }
        }
        true
    }
    /// The first reservations of each key follow the order of its pushes. Returns the number of pairs compared.
    fn check_order(&self) -> usize {
        if self.keys == 0 {
            return 0;
        }
        let keys = self.keys as usize;
        for i in keys..self.known.len() {
            let one = self.known[i - keys].lock().unwrap().first;
            let ordered = one.before(&self.known[i].lock().unwrap().first);
            if !ordered {
                self.violation(format!(
                    "job {i} reserved before job {}, pushed earlier with the same key",
                    i - keys
                ));
            }
        }
        self.known.len() - keys
    }
    /// A reservation was refused: its lease must have expired.
    fn refused_lease(&self, what: &str, (r, deadline): Lease) {
        self.stale.fetch_add(1, Relaxed);
        let left = deadline.saturating_sub(now_ms() + clock::back_ms());
        if left > 0 {
            self.violation(format!(
                "{what} of job {} refused {left} ms before the end of its reservation",
                r.job_id as u64 - 1
            ));
        }
    }
    /// Returns `true` when the acknowledgement was refused by back-pressure and must be sent again.
    fn acked(&self, lease: Lease, e: Option<EngineError>) -> bool {
        let i = lease.0.job_id as u64 as usize - 1;
        match e {
            Some(e) if e.code == ErrorCode::Overloaded => {
                self.refused.fetch_add(1, Relaxed);
                return true;
            }
            None => {
                if self.done[i].fetch_add(1, AcqRel) != 0 {
                    self.violation(format!("job {i} acknowledged twice"));
                }
                self.completed.fetch_add(1, AcqRel);
            }
            Some(e)
                if e.code == ErrorCode::StaleReservation
                    || e.code == ErrorCode::InvalidState
                    || e.code == ErrorCode::NotFound =>
            {
                self.refused_lease("ACK", lease);
            }
            Some(e) => self.violation(format!("ACK of job {i}: {e:?}")),
        }
        false
    }
}
enum Action {
    Ack,
    Nack,
    Hold,
    Extend,
}

/// Pushes the jobs of one producer key by key: the next job of a key leaves after the answer to the previous one. Each request has at most
/// one job of a key; a refused job is sent again before the following ones.
fn ordered_producer(
    mut c: Client<TcpStream>,
    sh: &Sh,
    range: std::ops::Range<u64>,
    producer: (u64, u64),
    batch: usize,
) {
    // The job on which a fault is played, and the next one of the same key.
    let (one, next) = (range.start, range.start + sh.keys);
    let (mut l, mut at) = (vec![], range.start);
    while at < range.end {
        // One job for each key, from the oldest.
        let end = (at + sh.keys).min(range.end);
        let mine = (at..end).filter(|i| i % sh.keys % producer.1 == producer.0);
        let wave: Vec<u64> = mine
            .map(|i| match i {
                i if sh.plays("order") && i == one => next,
                i if sh.plays("order") && i == next => one,
                i => i,
            })
            .collect();
        for part in wave.chunks(batch) {
            let mut left = part.to_vec();
            if sh.plays("lost") {
                left.retain(|i| *i != one);
                sh.pushed[one as usize].store(ACCEPTED, Release);
            }
            while !left.is_empty() {
                let mut jobs: Vec<_> = left.iter().map(|&i| sh.req(i)).collect();
                if sh.plays("payload") && left[0] == one {
                    jobs[0].payload.push(1);
                }
                let sent = Instant::now();
                let Ok(answer) = c.call(&Request::PushBatch(jobs)) else {
                    return;
                };
                l.push((sent.elapsed().as_nanos() / 10).min(u32::MAX as u128) as u32);
                let outs = match answer {
                    Response::PushBatch(o) => o,
                    Response::Error(e) => left.iter().map(|_| Err(e.clone())).collect(),
                    x => panic!("{x:?}"),
                };
                left = left
                    .into_iter()
                    .zip(outs)
                    .filter_map(|(i, o)| (!sh.accepted(i, o)).then_some(i))
                    .collect();
                if !left.is_empty() {
                    std::thread::sleep(Duration::from_micros(300));
                }
            }
        }
        at = end;
    }
    if sh.plays("again") && producer.0 == 0 {
        // Once its trace is gone, the engine takes the same job for a new one.
        while sh.done[one as usize].load(Acquire) == 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(1600));
        let _ = c.call(&Request::PushJob(sh.req(one)));
    }
    sh.lat.lock().unwrap().extend(l);
}

fn producer(
    mut c: Client<TcpStream>,
    sh: &Sh,
    range: std::ops::Range<u64>,
    batch: usize,
    window: usize,
) {
    let mut todo: std::collections::VecDeque<u64> = range.collect();
    let mut fly = std::collections::VecDeque::new();
    let mut l = vec![];
    while !todo.is_empty() || !fly.is_empty() {
        while fly.len() < window && !todo.is_empty() {
            let v: Vec<u64> = (0..batch.min(todo.len()))
                .map(|_| todo.pop_front().unwrap())
                .collect();
            let r = if v.len() == 1 {
                Request::PushJob(sh.req(v[0]))
            } else {
                Request::PushBatch(v.iter().map(|&i| sh.req(i)).collect())
            };
            let Ok(id) = c.send(&r) else { return };
            fly.push_back((id, v, Instant::now()));
        }
        let Ok((id, r)) = c.recv() else { return };
        // Pipelined answers can arrive in any order.
        let at = fly
            .iter()
            .position(|x| x.0 == id)
            .expect("answer to an unknown request");
        let (_, v, t) = fly.remove(at).unwrap();
        l.push((t.elapsed().as_nanos() / 10).min(u32::MAX as u128) as u32);
        let outs: Vec<std::result::Result<PushOutcome, EngineError>> = match r {
            Response::Push(o) => vec![Ok(o)],
            Response::PushBatch(o) => o,
            Response::Error(e) => v.iter().map(|_| Err(e.clone())).collect(),
            x => panic!("{x:?}"),
        };
        let mut refused = false;
        for (i, o) in v.into_iter().zip(outs) {
            if !sh.accepted(i, o) {
                refused = true;
                todo.push_back(i);
            }
        }
        if refused {
            std::thread::sleep(Duration::from_micros(300));
        }
    }
    sh.lat.lock().unwrap().extend(l);
}

/// Heartbeat of each job: a longer lease, kept beyond its first deadline. No other client may receive the job meanwhile.
fn extend(c: &mut Client<TcpStream>, sh: &Sh, jobs: &[&ClaimedJob]) -> Vec<Lease> {
    let lease_ms = 5 * sh.lease;
    let mut kept = vec![];
    for j in jobs {
        let reservation = reservation(j);
        let job = j.job_id as u64 as usize - 1;
        loop {
            let answer = if sh.plays("extend") {
                let lease_deadline = j.lease_deadline + lease_ms as u64;
                Response::ExtendLease { lease_deadline }
            } else {
                let request = Request::ExtendLease {
                    reservation,
                    lease_ms,
                };
                c.call(&request).unwrap()
            };
            match answer {
                Response::ExtendLease { lease_deadline } => {
                    sh.extended.fetch_add(1, Relaxed);
                    let mut known = sh.known[job].lock().unwrap();
                    if known.last.id == j.reservation_id {
                        known.last.deadline = lease_deadline;
                    } else {
                        sh.violation(format!("job {job}: old reservation extended"));
                    }
                    kept.push((reservation, lease_deadline));
                }
                Response::Error(e) if e.code == ErrorCode::Overloaded => {
                    sh.refused.fetch_add(1, Relaxed);
                    std::thread::sleep(Duration::from_micros(300));
                    continue;
                }
                Response::Error(e)
                    if e.code == ErrorCode::StaleReservation
                        || e.code == ErrorCode::InvalidState =>
                {
                    sh.refused_lease("heartbeat", (reservation, j.lease_deadline));
                }
                x => sh.violation(format!("heartbeat: {x:?}")),
            }
            break;
        }
    }
    let last = jobs.iter().map(|j| j.lease_deadline).max().unwrap_or(0);
    std::thread::sleep(Duration::from_millis((last + 100).saturating_sub(now_ms())));
    for (r, _) in &kept {
        sh.release(r.job_id as u64 as usize - 1, r.reservation_id);
    }
    kept
}

fn settle(c: &mut Client<TcpStream>, sh: &Sh, mut acks: Vec<Lease>, nacks: Vec<Lease>) {
    while !acks.is_empty() {
        let sent = acks.iter().map(|l| l.0).collect();
        acks = match c.call(&Request::AckBatch(sent)).unwrap() {
            Response::AckBatch(v) => acks
                .into_iter()
                .zip(v)
                .filter_map(|(l, e)| sh.acked(l, e).then_some(l))
                .collect(),
            // The whole batch is refused: nothing was executed (docs/PROTOCOL.md).
            Response::Error(e) if e.code == ErrorCode::Overloaded => {
                sh.refused.fetch_add(1, Relaxed);
                acks
            }
            x => panic!("{x:?}"),
        };
        if !acks.is_empty() {
            std::thread::sleep(Duration::from_micros(300));
        }
    }
    let mut nacks = std::collections::VecDeque::from(nacks);
    while let Some(l) = nacks.pop_front() {
        match c
            .call(&Request::NackJob {
                reservation: l.0,
                kind: NackKind::Retry { delay_ms: Some(0) },
            })
            .unwrap()
        {
            Response::Nack => {
                sh.nacks.fetch_add(1, Relaxed);
            }
            Response::Error(e) if e.code == ErrorCode::Overloaded => {
                sh.refused.fetch_add(1, Relaxed);
                nacks.push_back(l);
                std::thread::sleep(Duration::from_micros(300));
            }
            Response::Error(e)
                if e.code == ErrorCode::StaleReservation || e.code == ErrorCode::InvalidState =>
            {
                sh.refused_lease("NACK", l);
            }
            x => sh.violation(format!("NACK: {x:?}")),
        }
    }
}

fn consumer(mut c: Client<TcpStream>, sh: &Sh, batch: u32, seed: u64, pause_us: u64) {
    let mut r = Rng(seed);
    while !sh.stop.load(Relaxed) {
        let v = match c
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms: sh.lease,
                max: batch,
                wait_ms: 10,
            })
            .unwrap()
        {
            Response::ClaimBatch(v) => v,
            Response::Error(e) if e.code == ErrorCode::Overloaded => {
                sh.refused.fetch_add(1, Relaxed);
                std::thread::sleep(Duration::from_micros(300));
                continue;
            }
            x => panic!("{x:?}"),
        };
        let (mut acks, mut nacks, mut beating) = (vec![], vec![], vec![]);
        let beat = sh.extend > 0 && r.draw() % 100 < sh.extend;
        for j in &v {
            match sh.received(j, &mut r, beat) {
                Action::Ack => acks.push((reservation(j), j.lease_deadline)),
                Action::Nack => nacks.push((reservation(j), j.lease_deadline)),
                Action::Hold => {}
                Action::Extend => beating.push(j),
            }
        }
        settle(&mut c, sh, acks, nacks);
        if !beating.is_empty() {
            let kept = extend(&mut c, sh, &beating);
            settle(&mut c, sh, kept, vec![]);
        }
        if pause_us > 0 {
            std::thread::sleep(Duration::from_micros(pause_us));
        }
    }
}

/// Subscription: the server pushes the jobs; acknowledgements and credits are pipelined on the same connection.
fn subscriber(s: TcpStream, sh: &Sh, credits: u32, seed: u64) {
    let mut c = Client::new(s);
    let mut r = Rng(seed);
    c.send(&Request::Subscribe {
        channel_id: 1,
        lease_ms: sh.lease,
        credits,
    })
    .unwrap();
    let mut fly: Vec<(u64, Vec<Lease>)> = vec![];
    let mut nacking: Vec<(u64, Reservation)> = vec![];
    let send_acks = |c: &mut Client<TcpStream>, acks: &[Lease]| {
        c.send(&Request::AckBatch(acks.iter().map(|l| l.0).collect()))
    };
    // The main thread closes the socket at the end of the round.
    while let Ok((id, m)) = c.recv() {
        match m {
            Response::Subscribed => {}
            Response::Nack => nacking.retain(|x| x.0 != id),
            Response::Dispatch(v) => {
                let mut acks = vec![];
                for j in &v {
                    match sh.received(j, &mut r, false) {
                        Action::Ack => acks.push((reservation(j), j.lease_deadline)),
                        Action::Nack => {
                            sh.nacks.fetch_add(1, Relaxed);
                            let Ok(id) = c.send(&Request::NackJob {
                                reservation: reservation(j),
                                kind: NackKind::Retry { delay_ms: Some(0) },
                            }) else {
                                return;
                            };
                            nacking.push((id, reservation(j)));
                        }
                        Action::Hold | Action::Extend => {}
                    }
                }
                if !acks.is_empty() {
                    let Ok(id) = send_acks(&mut c, &acks) else {
                        return;
                    };
                    fly.push((id, acks));
                }
                if c.send(&Request::Credit {
                    credits: v.len() as u32,
                })
                .is_err()
                {
                    return;
                }
            }
            Response::AckBatch(v) => {
                let at = fly
                    .iter()
                    .position(|x| x.0 == id)
                    .expect("unknown acknowledgement");
                let again: Vec<_> = fly
                    .swap_remove(at)
                    .1
                    .into_iter()
                    .zip(v)
                    .filter_map(|(l, e)| sh.acked(l, e).then_some(l))
                    .collect();
                if !again.is_empty() {
                    std::thread::sleep(Duration::from_micros(300));
                    let Ok(id) = send_acks(&mut c, &again) else {
                        return;
                    };
                    fly.push((id, again));
                }
            }
            Response::Error(e) if e.code == ErrorCode::Overloaded => {
                let at = nacking
                    .iter()
                    .position(|x| x.0 == id)
                    .expect("refusal of an unknown request");
                let r = nacking.swap_remove(at).1;
                sh.refused.fetch_add(1, Relaxed);
                std::thread::sleep(Duration::from_micros(300));
                let Ok(id) = c.send(&Request::NackJob {
                    reservation: r,
                    kind: NackKind::Retry { delay_ms: Some(0) },
                }) else {
                    return;
                };
                nacking.push((id, r));
            }
            Response::Error(e)
                if e.code == ErrorCode::StaleReservation || e.code == ErrorCode::InvalidState =>
            {
                sh.stale.fetch_add(1, Relaxed);
            }
            x => sh.violation(format!("subscription: {x:?}")),
        }
    }
}

/// Slow reader: sends a pipeline of reads, waits without reading, then expects every answer with its own identifier.
fn slow_reader(mut c: Client<TcpStream>, sh: &Sh, n: u64, seed: u64) {
    let mut r = Rng(seed);
    while !sh.stop.load(Relaxed) {
        let mut fly = std::collections::BTreeMap::new();
        for _ in 0..256 {
            let i = r.draw() % n;
            fly.insert(
                c.send(&Request::GetJob { job_id: sh.id(i) }).unwrap(),
                sh.id(i),
            );
        }
        std::thread::sleep(Duration::from_millis(150));
        while !fly.is_empty() {
            let (id, m) = c.recv().unwrap();
            let Some(want) = fly.remove(&id) else {
                sh.violation("slow reader: answer without a request".into());
                return;
            };
            match m {
                Response::Job(j) if j.job_id == want => {}
                Response::Error(e)
                    if e.code == ErrorCode::NotFound || e.code == ErrorCode::Overloaded => {}
                x => sh.violation(format!("slow reader: {x:?}")),
            }
            sh.slow_answers.fetch_add(1, Relaxed);
        }
    }
}

/// Longest delay before a job whose reservation expired is available again. The default setting, one second doubled at each attempt, leaves
/// a job waiting for 32 s after its sixth reservation: longer than the silence that this tool reports as a stop.
const LONGEST_RETRY_MS: u64 = 1000;
/// Every job is due within `LONGEST_RETRY_MS`: a longer silence means that a job which is due is not delivered.
const LONGEST_SILENCE: Duration = Duration::from_secs(30);

fn now_ms() -> u64 {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    now.unwrap().as_millis() as u64
}

/// The first jobs that are not acknowledged, as the server sees them.
fn left(s: &Server, sh: &Sh, jobs: std::ops::Range<u64>) -> String {
    let mut c = s.client();
    let now = now_ms();
    let first = jobs
        .filter(|i| sh.done[*i as usize].load(Acquire) == 0)
        .take(3)
        .map(|i| format!("; {:?}", c.call(&Request::GetJob { job_id: sh.id(i) })))
        .collect::<String>();
    format!("; at {now} ms{first}")
}

fn config(a: &Args, dir: &Path, mode: &str) -> PathBuf {
    let cfg = dir.join("engine.toml");
    let data = if mode == "memory" {
        String::new()
    } else {
        format!("data_dir = \"{}\"\n", dir.join("data").display())
    };
    std::fs::write(
        &cfg,
        format!(
            "[engine]\n\
             shards = {}\n\
             mailbox_capacity = {}\n\
             [jobs]\n\
             completed_retention_ms = {}\n\
             [jobs.retry]\n\
             base_delay_ms = 20\n\
             max_delay_ms = {LONGEST_RETRY_MS}\n\
             [server]\n\
             tcp_addr = \"127.0.0.1:0\"\n\
             [storage]\n\
             durability = \"{mode}\"\n\
             {data}snapshot_every_records = {}\n\
             [limits]\n\
             max_jobs_per_shard = {}\n",
            a.num("shards", 4),
            a.num("mailbox", 4096),
            a.num("retention", 1000),
            a.num("snapshot-every", 100_000),
            a.num("max-jobs", 1_000_000)
        ),
    )
    .unwrap();
    cfg
}

fn stress(a: &Args) {
    clock::watch();
    let (dir, bin, mode) = (
        PathBuf::from(a.required("dir")),
        a.required("server").to_string(),
        a.get("mode").unwrap_or("memory").to_string(),
    );
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = config(a, &dir, &mode);
    let (rounds, jobs, seed) = (a.num("rounds", 3), a.num("jobs", 20_000), a.num("seed", 1));
    let n = (rounds * jobs) as usize;
    let (keys, fault) = (
        a.num("keys", 0),
        a.get("fault").unwrap_or_default().to_string(),
    );
    // The producers of `--keys` play a fault on the first two jobs of one key, at each round.
    assert!(fault.is_empty() || FAULTS.contains(&&*fault) && (1..=jobs / 2).contains(&keys));
    let sh = Arc::new(Sh {
        seed,
        keys,
        fault,
        payload: a.num("payload", 512),
        lease: a.num("lease", 2000) as u32,
        nack: a.num("nack", 3),
        hold: a.num("hold", 0),
        extend: a.num("extend", 0),
        pushed: (0..n).map(|_| 0.into()).collect(),
        done: (0..n).map(|_| 0.into()).collect(),
        known: (0..n).map(|_| Mutex::default()).collect(),
        completed: 0.into(),
        refused: 0.into(),
        claims: 0.into(),
        nacks: 0.into(),
        held: 0.into(),
        extended: 0.into(),
        stale: 0.into(),
        slow_answers: 0.into(),
        stop: false.into(),
        bad: Mutex::new(vec![]),
        lat: Mutex::new(vec![]),
    });
    if a.num("activated", 0) == 1 {
        Server::start(&bin, &cfg).unwrap().kill();
        activate(&bin, &cfg, &dir.join("data"), &mut 0).unwrap();
    }
    let s = Server::start(&bin, &cfg).unwrap();
    let pid = s.child.id();
    let idle = usage(pid);
    let (p, w, pb) = (
        a.num("producers", 8),
        a.num("window", 16) as usize,
        a.num("push-batch", 8) as usize,
    );
    let (nc, cb, ns, slow, pause) = (
        a.num("consumers", 8),
        a.num("claim-batch", 16) as u32,
        a.num("subscribers", 0),
        a.num("slow", 0),
        a.num("pause-us", 0),
    );
    let mut after: Vec<Usage> = vec![];
    let t0 = Instant::now();
    'rounds: for r in 0..rounds {
        sh.stop.store(false, Relaxed);
        let mut hs = vec![];
        let mut subs = vec![];
        for k in 0..nc {
            let (c, sh) = (s.client(), sh.clone());
            hs.push(std::thread::spawn(move || {
                consumer(c, &sh, cb, seed ^ (r << 8) ^ k << 16, pause)
            }));
        }
        for k in 0..ns {
            let (st, sh) = (s.stream(), sh.clone());
            subs.push(st.try_clone().unwrap());
            hs.push(std::thread::spawn(move || {
                subscriber(st, &sh, 256, seed ^ (r << 8) ^ k << 20)
            }));
        }
        for k in 0..slow {
            let (c, sh) = (s.client(), sh.clone());
            hs.push(std::thread::spawn(move || {
                slow_reader(c, &sh, n as u64, seed ^ k << 24)
            }));
        }
        let ps: Vec<_> = (0..p)
            .map(|k| {
                let (c, sh) = (s.client(), sh.clone());
                let whole = r * jobs..(r + 1) * jobs;
                let range = whole.start + k * jobs / p..whole.start + (k + 1) * jobs / p;
                std::thread::spawn(move || match sh.keys {
                    0 => producer(c, &sh, range, pb, w),
                    _ => ordered_producer(c, &sh, whole, (k, p), pb),
                })
            })
            .collect();
        let (mut last, mut since) = (0, Instant::now());
        while sh.completed.load(Acquire) < (r + 1) * jobs {
            std::thread::sleep(Duration::from_millis(2));
            let c = sh.completed.load(Acquire);
            if c != last {
                (last, since) = (c, Instant::now());
            } else if since.elapsed() > LONGEST_SILENCE || !sh.bad.lock().unwrap().is_empty() {
                sh.violation(format!(
                    "round {r}: stopped at {c} completed jobs of {}; {:?}{}",
                    (r + 1) * jobs,
                    s.stats(),
                    left(&s, &sh, r * jobs..(r + 1) * jobs)
                ));
                break 'rounds;
            }
        }
        ps.into_iter().for_each(|h| h.join().unwrap());
        sh.stop.store(true, Relaxed);
        subs.iter().for_each(|x| {
            let _ = x.shutdown(Shutdown::Both);
        });
        drop(subs);
        hs.into_iter().for_each(|h| h.join().unwrap());
        // Purge of the completed traces (retention 1 s), then resources of the idle server.
        std::thread::sleep(Duration::from_millis(1600));
        after.push(usage(pid));
    }
    let secs = t0.elapsed().as_secs_f64();
    let st = s.stats();
    let mut ordered = 0;
    if sh.bad.lock().unwrap().is_empty() {
        ordered = sh.check_order();
        for i in 0..n {
            if (sh.pushed[i].load(Relaxed), sh.done[i].load(Relaxed)) != (ACCEPTED, 1) {
                sh.violation(format!(
                    "job {i}: accepted {} acknowledged {}",
                    sh.pushed[i].load(Relaxed),
                    sh.done[i].load(Relaxed)
                ));
            }
        }
        if (
            st.ready,
            st.claimed,
            st.scheduled,
            st.dead,
            st.cancelled,
            st.completed,
        ) != (0, 0, 0, 0, 0, 0)
        {
            sh.violation(format!("jobs left at the end: {st:?}"));
        }
        if st.pushed != n as u64 || st.acks != n as u64 {
            sh.violation(format!("counters: {st:?}"));
        }
        // Descriptors and threads return to the idle level (the engine keeps no temporary thread for a closed connection).
        let end = *after.last().unwrap();
        if end.descriptors > idle.descriptors + 2 || end.threads > idle.threads + 2 {
            sh.violation(format!(
                "resources: idle {idle:?}, after the last round {end:?}"
            ));
        }
    }
    // Messages printed after the server started to listen.
    let log: Vec<String> = s.log.lock().unwrap().clone();
    if !log.is_empty() {
        sh.violation(format!("server messages: {:?}", &log[..log.len().min(3)]));
    }
    let mut restart = String::new();
    if mode != "memory" {
        // The last acknowledgements are on disk after a few synchronization intervals; a restart must then find nothing.
        std::thread::sleep(Duration::from_millis(300));
        s.kill();
        let s2 = Server::start(&bin, &cfg).unwrap();
        let x = s2.stats();
        if (x.ready, x.claimed, x.scheduled) != (0, 0, 0) {
            sh.violation(format!("jobs back after a restart: {x:?}"));
        }
        restart = format!(" after_restart_ready={}", x.ready);
        s2.kill();
    } else {
        s.kill();
    }
    let mut l = sh.lat.lock().unwrap();
    l.sort_unstable();
    let end = after.last().copied().unwrap_or_default();
    let q = |p: f64| {
        l.get(((l.len() as f64 * p) as usize).min(l.len().saturating_sub(1)))
            .map_or(0.0, |x| *x as f64 / 100.0)
    };
    let bad = sh.bad.lock().unwrap();
    println!(
        "mode={mode} shards={} seed={seed} jobs={n} secs={secs:.1} violations={} ordered_pairs={ordered} claims={} \
         nacks={} held={} extended={} stale={} overloaded={} slow_answers={} expirations={} \
         push_p50_us={:.0} push_p99_us={:.0} push_p999_us={:.0} push_max_us={:.0} \
         memory_mb_idle={:.1} memory_mb_after={} threads={}->{} descriptors={}->{} clock_back_ms={}{restart}",
        a.num("shards", 4),
        bad.len(),
        sh.claims.load(Relaxed),
        sh.nacks.load(Relaxed),
        sh.held.load(Relaxed),
        sh.extended.load(Relaxed),
        sh.stale.load(Relaxed),
        sh.refused.load(Relaxed),
        sh.slow_answers.load(Relaxed),
        st.lease_expirations,
        q(0.5),
        q(0.99),
        q(0.999),
        q(1.0),
        idle.memory as f64 / 1e6,
        after
            .iter()
            .map(|x| format!("{:.1}", x.memory as f64 / 1e6))
            .collect::<Vec<_>>()
            .join("/"),
        idle.threads,
        end.threads,
        idle.descriptors,
        end.descriptors,
        clock::back_ms()
    );
    bad.iter().take(5).for_each(|b| println!("  VIOLATION {b}"));
    let ok = bad.is_empty();
    drop((bad, l));
    let _ = std::fs::remove_dir_all(&dir);
    std::process::exit(!ok as i32);
}

/// One stop under a push load, then the acknowledged jobs are compared with those found after the restart.
fn stop(a: &Args) {
    let (dir, bin, mode, sig) = (
        PathBuf::from(a.required("dir")),
        a.required("server").to_string(),
        a.get("mode").unwrap_or("balanced").to_string(),
        a.get("signal").unwrap_or("TERM").to_string(),
    );
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = config(a, &dir, &mode);
    if a.num("activated", 0) == 1 {
        Server::start(&bin, &cfg).unwrap().kill();
        activate(&bin, &cfg, &dir.join("data"), &mut 0).unwrap();
    }
    let mut s = Server::start(&bin, &cfg).unwrap();
    let next = Arc::new(AtomicU64::new(0));
    let (batch, window) = (a.num("push-batch", 1), a.num("window", 64) as usize);
    let hs: Vec<_> = (0..a.num("producers", 8))
        .map(|_| {
            let (mut c, next) = (s.client(), next.clone());
            std::thread::spawn(move || {
                let (mut ok, mut fly) = (vec![], std::collections::BTreeMap::new());
                loop {
                    while fly.len() < window {
                        let f = next.fetch_add(batch, Relaxed);
                        let v = (f..f + batch)
                            .map(|i| PushRequest {
                                job_id: ((Rng(i).draw() as u128) << 64) | (i as u128 + 1),
                                channel_id: 1,
                                priority: 0,
                                max_attempts: 3,
                                delay_ms: 0,
                                partition_key: vec![],
                                payload: vec![7; 128],
                            })
                            .collect();
                        let Ok(id) = c.send(&Request::PushBatch(v)) else {
                            return ok;
                        };
                        fly.insert(id, f);
                    }
                    let Ok((id, Response::PushBatch(v))) = c.recv() else {
                        return ok;
                    };
                    let f = fly.remove(&id).unwrap();
                    ok.extend(
                        v.iter()
                            .enumerate()
                            .filter(|x| x.1.is_ok())
                            .map(|x| f + x.0 as u64),
                    );
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(a.num("ms", 1500)));
    let killed = std::process::Command::new("kill")
        .args([format!("-{sig}"), s.child.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let status = s.child.wait().unwrap();
    let acked: Vec<u64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let mut cut = 0;
    let s = Server::start_after_signal(&bin, &cfg, &dir.join("data"), &mut cut).unwrap();
    let mut found = vec![false; next.load(Relaxed) as usize];
    let mut c = s.client();
    loop {
        let Response::ClaimBatch(v) = c
            .call(&Request::ClaimBatch {
                channel_id: 1,
                lease_ms: 600_000,
                max: 256,
                wait_ms: 0,
            })
            .unwrap()
        else {
            panic!()
        };
        if v.is_empty() {
            break;
        }
        v.iter()
            .for_each(|j| found[j.job_id as u64 as usize - 1] = true);
    }
    let lost = acked.iter().filter(|i| !found[**i as usize]).count();
    println!(
        "signal={sig} mode={mode} shards={} exit={status} records_cut={cut} acknowledged={} \
         found={} lost_acknowledged={lost} ({:.2} %)",
        a.num("shards", 4),
        acked.len(),
        found.iter().filter(|x| **x).count(),
        100.0 * lost as f64 / acked.len().max(1) as f64
    );
    s.kill();
    let _ = std::fs::remove_dir_all(&dir);
    // Exit code 0: the server says that it stopped in order. Nothing is lost then, in any mode, and the journal is whole.
    let orderly = status.success();
    let broken = lost > 0 && (orderly || mode == "strict") || orderly && cut > 0;
    std::process::exit(broken as i32);
}

fn main() {
    let (command, a) = Args::command();
    match command.as_str() {
        "stress" => stress(&a),
        "stop" => stop(&a),
        x => panic!("unknown command {x}"),
    }
}
