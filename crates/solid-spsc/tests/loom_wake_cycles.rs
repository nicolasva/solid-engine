//! `loom` model of the whole wake-up protocol over several sleep cycles, as the shard thread of `solid-engine-server` uses it: a
//! bounded mailbox shared by the wake-up tokens and the ordinary commands. A lost wake-up is a deadlock, which loom reports.
//! Run: `RUSTFLAGS="--cfg loom" cargo test --release -p solid-spsc --test loom_wake_cycles`.
//! Negative control: `--features mut_no_fence` must make loom find the lost wake-up.
#![cfg(loom)]
use loom::sync::{Arc, Condvar, Mutex};
use loom::thread;
use solid_spsc::{channel_with, PushError, WakeGate};

struct Mailbox {
    /// `true`: wake-up token, `false`: ordinary command.
    q: Mutex<Vec<bool>>,
    cv: Condvar,
    cap: usize,
}

impl Mailbox {
    fn try_send(&self, token: bool) -> bool {
        let mut q = self.q.lock().unwrap();
        if q.len() == self.cap {
            return false;
        }
        q.push(token);
        self.cv.notify_one();
        true
    }

    fn recv(&self) -> bool {
        let mut q = self.q.lock().unwrap();
        while q.is_empty() {
            q = self.cv.wait(q).unwrap();
        }
        q.remove(0)
    }

    fn try_recv(&self) -> Option<bool> {
        let mut q = self.q.lock().unwrap();
        (!q.is_empty()).then(|| q.remove(0))
    }
}

/// One producer of `publications` values on the lane, one sender of `commands` through the mailbox, one consumer that sleeps on it.
fn protocol(publications: u32, commands: u32, cap: usize) {
    let mut b = loom::model::Builder::new();
    b.preemption_bound = Some(3);
    b.check(move || {
        let (mut p, mut c) = channel_with::<u32>(2, 2).unwrap();
        let gate = Arc::new(WakeGate::default());
        let mb = Arc::new(Mailbox {
            q: Mutex::new(vec![]),
            cv: Condvar::new(),
            cap,
        });
        let producer = {
            let (gate, mb) = (gate.clone(), mb.clone());
            thread::spawn(move || {
                for v in 0..publications {
                    let mut v = v;
                    while let Err(PushError::Full(back)) = p.try_push(v) {
                        v = back;
                        thread::yield_now();
                    }
                    gate.after_publish(|| mb.try_send(true));
                }
                p
            })
        };
        let sender = (commands > 0).then(|| {
            let mb = mb.clone();
            thread::spawn(move || {
                for _ in 0..commands {
                    while !mb.try_send(false) {
                        thread::yield_now();
                    }
                }
            })
        });
        let (mut lane, mut cmds) = (0, 0);
        while lane < publications || cmds < commands {
            gate.prepare_sleep();
            let first = if c.has_work() {
                gate.cancel_sleep();
                None
            } else {
                Some(mb.recv())
            };
            gate.after_mailbox_read_of(first == Some(true));
            let mut next = first.or_else(|| mb.try_recv());
            while let Some(token) = next {
                cmds += !token as u32;
                next = mb.try_recv();
            }
            gate.after_mailbox_read_of(false);
            while c.try_pop().is_some() {
                lane += 1;
            }
        }
        let _p = producer.join().unwrap();
        if let Some(s) = sender {
            s.join().unwrap();
        }
    });
}

#[test]
fn two_sleep_cycles_without_commands() {
    protocol(2, 0, 2);
}

#[test]
fn token_read_after_an_ordinary_command() {
    protocol(2, 1, 2);
}

#[test]
fn full_mailbox_refuses_the_token() {
    protocol(2, 1, 1);
}
