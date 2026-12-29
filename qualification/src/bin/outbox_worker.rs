//! Workers of a source, for the measures of `outbox_perf.py`: each one takes the jobs of a channel, a batch at a time, and acknowledges them. The
//! payload of a job begins with the date of its row, in microseconds since 1970, on 8 bytes in the order of the network.
//!
//!   outbox_worker --addr HOST:PORT --channel N [--threads 4] [--batch 50] [--count N] [--secs S]
//!
//! It stops after `count` jobs, or after `secs`, and prints one line of `key=value`: jobs, duplicates, seconds between the first and the last job,
//! and the time between the date of the row and its reception by a worker.
use solid_engine_core::{EngineError, ErrorCode};
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_qualification::{reservation, Args};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct Received {
    at: Instant,
    id: u128,
    /// Microseconds since the date of the row.
    age: i64,
}

fn main() {
    let args = Args(std::env::args().skip(1).collect());
    let (addr, channel) = (args.required("addr"), args.num("channel", 0) as u16);
    let (threads, batch) = (args.num("threads", 4), args.num("batch", 50) as u32);
    let (count, secs) = (args.num("count", u64::MAX), args.num("secs", 600));
    let (end, done) = (
        Instant::now() + Duration::from_secs(secs),
        AtomicU64::new(0),
    );
    let mut all: Vec<Received> = std::thread::scope(|s| {
        let work = || work(addr, channel, batch, end, count, &done);
        let workers: Vec<_> = (0..threads).map(|_| s.spawn(work)).collect();
        let received = workers.into_iter().flat_map(|w| w.join().unwrap());
        received.collect()
    });
    all.sort_unstable_by_key(|r| r.at);
    let seconds = match (all.first(), all.last()) {
        (Some(first), Some(last)) => (last.at - first.at).as_secs_f64(),
        _ => 0.0,
    };
    let distinct: HashSet<u128> = all.iter().map(|r| r.id).collect();
    let mut ages: Vec<i64> = all.iter().map(|r| r.age).collect();
    ages.sort_unstable();
    let quantile = |p: f64| {
        let place = (ages.len() as f64 * p) as usize;
        ages.get(place.min(ages.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0) as f64
            / 1000.0
    };
    println!(
        "jobs={} duplicates={} seconds={seconds:.3} p50_ms={:.2} p95_ms={:.2} p99_ms={:.2} max_ms={:.2}",
        all.len(),
        all.len() - distinct.len(),
        quantile(0.5),
        quantile(0.95),
        quantile(0.99),
        quantile(1.0),
    );
}

fn work(
    addr: &str,
    channel: u16,
    batch: u32,
    end: Instant,
    count: u64,
    done: &AtomicU64,
) -> Vec<Received> {
    let mut client = Client::connect_tcp(addr).unwrap();
    let mut received = Vec::new();
    while Instant::now() < end && done.load(Relaxed) < count {
        let claim = Request::ClaimBatch {
            channel_id: channel,
            lease_ms: 60_000,
            max: batch,
            wait_ms: 50,
        };
        let jobs = match client.call(&claim).unwrap() {
            Response::ClaimBatch(jobs) => jobs,
            Response::Error(e) if e.code == ErrorCode::Overloaded => {
                std::thread::sleep(Duration::from_micros(300));
                continue;
            }
            other => panic!("{other:?}"),
        };
        let (at, now) = (
            Instant::now(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap(),
        );
        let mut acks: Vec<_> = jobs.iter().map(reservation).collect();
        done.fetch_add(jobs.len() as u64, Relaxed);
        received.extend(jobs.into_iter().map(|job| {
            let date = i64::from_be_bytes(job.payload[..8].try_into().unwrap());
            let age = now.as_micros() as i64 - date;
            let id = job.job_id;
            Received { at, id, age }
        }));
        // What is refused with this code was not executed.
        while !acks.is_empty() {
            let is_refused = |e: &EngineError| match e.code {
                ErrorCode::Overloaded => true,
                _ => panic!("{e}"),
            };
            match client.call(&Request::AckBatch(acks.clone())).unwrap() {
                Response::AckBatch(answers) => {
                    let mut answers = answers.iter();
                    acks.retain(|_| answers.next().unwrap().as_ref().is_some_and(is_refused));
                }
                Response::Error(e) if is_refused(&e) => {}
                other => panic!("{other:?}"),
            }
        }
    }
    received
}
