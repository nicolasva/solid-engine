//! `solid-mpsc` mailbox throughput: several producer threads, one consumer taking the items by batch.
//! `cargo bench -p solid-engine-benches --bench mpsc_handoff`; without `--bench` (`cargo test --benches`), a smoke run
//! on small sizes.

use solid_mpsc::channel;
use std::sync::mpsc::TrySendError;
use std::thread;
use std::time::Instant;

const CAPACITY: usize = 4096;

fn run(producers: u64, per_producer: u64) {
    let (sender, receiver) = channel::<u64>(CAPACITY);
    receiver.open();
    let start = Instant::now();
    let feeders: Vec<_> = (0..producers)
        .map(|p| {
            let sender = sender.clone();
            thread::spawn(move || {
                for i in 0..per_producer {
                    let mut item = p * per_producer + i;
                    while let Err(err) = sender.push(item) {
                        match err {
                            TrySendError::Full(back) => item = back,
                            TrySendError::Disconnected(_) => {
                                panic!("mailbox closed during the benchmark")
                            }
                        }
                        thread::yield_now();
                    }
                }
            })
        })
        .collect();
    drop(sender);
    let total = producers * per_producer;
    let (mut received, mut sum) = (0u64, 0u64);
    while received < total {
        let items = receiver.take().unwrap();
        if items.is_empty() {
            thread::yield_now();
        }
        received += items.len() as u64;
        sum = items.into_iter().fold(sum, u64::wrapping_add);
    }
    for feeder in feeders {
        feeder.join().unwrap();
    }
    let secs = start.elapsed().as_secs_f64();
    assert_eq!(
        sum,
        total * (total - 1) / 2,
        "every item is received exactly once"
    );
    println!(
        "mpsc_handoff producers={producers} items={total} capacity={CAPACITY}: {:.0} items/s",
        total as f64 / secs
    );
}

fn main() {
    let full = std::env::args().any(|a| a == "--bench");
    for producers in [1, 4] {
        run(producers, if full { 2_000_000 } else { 5_000 });
    }
}
