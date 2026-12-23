//! `solid-spsc` lane hand-off throughput between one producer thread and one consumer thread.
//! `cargo bench -p solid-engine-benches --bench spsc_handoff`; without `--bench` (`cargo test --benches`), a smoke run
//! on small sizes.

use solid_spsc::{channel, PushError};
use std::thread;
use std::time::Instant;

fn run(items: u64, slots: usize) {
    let (mut producer, mut consumer) = channel::<u64>(slots).unwrap();
    let start = Instant::now();
    let feeder = thread::spawn(move || {
        for i in 0..items {
            let mut item = i;
            while let Err(err) = producer.try_push(item) {
                match err {
                    PushError::Full(back) => item = back,
                    PushError::Closed(_) => panic!("lane closed during the benchmark"),
                }
                thread::yield_now();
            }
        }
    });
    let (mut received, mut sum) = (0u64, 0u64);
    while received < items {
        match consumer.try_pop() {
            Some(item) => {
                received += 1;
                sum = sum.wrapping_add(item);
            }
            None => thread::yield_now(),
        }
    }
    feeder.join().unwrap();
    let secs = start.elapsed().as_secs_f64();
    assert_eq!(
        sum,
        items * (items - 1) / 2,
        "every item is received exactly once"
    );
    println!(
        "spsc_handoff items={items} slots={slots}: {:.0} items/s",
        items as f64 / secs
    );
}

fn main() {
    let full = std::env::args().any(|a| a == "--bench");
    for slots in [64, 1024] {
        run(if full { 5_000_000 } else { 10_000 }, slots);
    }
}
