//! `loom` model of the SPSC lane (publication/consumption, seal) and of the `WakeGate` wake-up protocol.
//! Run: `RUSTFLAGS="--cfg loom" cargo test --release -p solid-spsc --test loom_spsc`.
//! Negative control: `--features mut_no_fence` must make loom find the lost wake-up.
#![cfg(loom)]

use loom::sync::atomic::{AtomicBool, Ordering};
use loom::sync::Arc;
use loom::thread;
use solid_spsc::{channel_with, PushError, WakeGate};

/// Two publications through a single-slot lane with 1 position bit: slot reuse and wraparound, FIFO order.
#[test]
fn each_published_value_is_consumed_once_in_order() {
    loom::model(|| {
        let (mut p, mut c) = channel_with::<u32>(1, 1).unwrap();
        let producer = thread::spawn(move || {
            for v in 1..=2 {
                let mut v = v;
                loop {
                    match p.try_push(v) {
                        Ok(()) => break,
                        Err(PushError::Full(back)) => {
                            v = back;
                            thread::yield_now();
                        }
                        Err(PushError::Closed(_)) => panic!("lane sealed without consumer seal"),
                    }
                }
            }
        });
        let mut seen = Vec::new();
        while seen.len() < 2 {
            match c.try_pop() {
                Some(v) => seen.push(v),
                None => thread::yield_now(),
            }
        }
        producer.join().unwrap();
        assert_eq!(seen, [1, 2]);
    });
}

/// Publication racing with the seal: the value is either drained or handed back as `Closed`, never both, never lost.
#[test]
fn seal_and_publication_are_linearized() {
    loom::model(|| {
        let (mut p, mut c) = channel_with::<u32>(1, 1).unwrap();
        let producer = thread::spawn(move || p.try_push(7));
        let mut drained = Vec::new();
        c.close_and_drain(|v| drained.push(v));
        match producer.join().unwrap() {
            Ok(()) => assert_eq!(drained, [7]),
            Err(PushError::Closed(v)) => {
                assert_eq!(v, 7);
                assert!(drained.is_empty());
            }
            Err(PushError::Full(_)) => panic!("empty lane reported full"),
        }
    });
}

fn sleeping_consumer_is_always_woken() {
    loom::model(|| {
        let (mut p, c) = channel_with::<u32>(1, 1).unwrap();
        let gate = Arc::new(WakeGate::default());
        let token = Arc::new(AtomicBool::new(false));
        let producer = {
            let (gate, token) = (gate.clone(), token.clone());
            thread::spawn(move || {
                p.try_push(1).unwrap();
                gate.after_publish(|| {
                    token.store(true, Ordering::Relaxed);
                    true
                });
            })
        };
        gate.prepare_sleep();
        let work_seen = c.has_work();
        if work_seen {
            gate.cancel_sleep();
        }
        producer.join().unwrap();
        assert!(
            work_seen || token.load(Ordering::Relaxed),
            "lost wake-up: consumer asleep, publication without token"
        );
    });
}

#[cfg(not(feature = "mut_no_fence"))]
#[test]
fn wake_gate_never_loses_a_wakeup() {
    sleeping_consumer_is_always_woken();
}

#[cfg(feature = "mut_no_fence")]
#[test]
fn wake_gate_without_fences_loses_a_wakeup() {
    let r = std::panic::catch_unwind(sleeping_consumer_is_always_woken);
    assert!(r.is_err(), "loom aurait dû trouver le réveil perdu");
}
