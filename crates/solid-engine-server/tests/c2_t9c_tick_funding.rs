//! E9-H3 C2-T9-c: hybrid campaign. The real `Shard::tick` (explicit clock) produces the autonomous transitions;
//! their records (type, size, count) are replayed in the D7 funding model with free capacity = 0.
//! Engine unchanged: the cap is simulated by the model, it does not exist in the engine.
//! `cargo test --release -p solid-engine-server --test c2_t9c_tick_funding -- --nocapture --test-threads=1`
use solid_engine_core::config::Config;
use solid_engine_core::record::Record;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use std::collections::HashMap;
use std::sync::Arc;

type Rec = (u8, u128, u64);

const CREDIT: u64 = 52;
const RETRY: u8 = 5;
const DEAD: u8 = 6;

fn shard(id: usize) -> Shard {
    let mut cfg = Config::default();
    cfg.jobs.retry.jitter = 0.0;
    let mut s = Shard::new(id as u16, Arc::new(cfg));
    s.set_logging(true);
    s
}

fn preq(id: u128, max_attempts: u32) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![7; 32],
    }
}

fn rsv(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

fn drain(s: &mut Shard) -> Vec<(u8, u128, u64)> {
    s.take_log()
        .iter()
        .map(|r: &Record| (r.record_type(), r.job_id(), r.wire_len()))
        .collect()
}

/// D7 accounting fed by the records actually observed.
#[derive(Default)]
struct Led {
    l: u64,
    p: u64,
    o: u64,
    credits: HashMap<(usize, u128), u64>,
    released: u64,
    consumed: u64,
    violations: u64,
    unfunded: u64,
    double: u64,
    max_used: u64,
}

impl Led {
    fn used(&self) -> u64 {
        self.p + self.o
    }
    fn chk(&mut self) {
        self.max_used = self.max_used.max(self.used());
        if self.used() > self.l {
            self.violations += 1;
        }
    }
    fn write(&mut self, bytes: u64) {
        self.p += bytes;
        self.chk();
    }
    /// Observed claim: 60 written + 52 credit deposited.
    fn claim(&mut self, s: usize, job: u128, claim_bytes: u64) {
        self.p += claim_bytes;
        self.o += CREDIT;
        self.credits.insert((s, job), CREDIT);
        self.chk();
    }
    /// Autonomous or terminal record of a lease: consumes the credit exactly once.
    fn consume(&mut self, s: usize, job: u128, bytes: u64) {
        match self.credits.remove(&(s, job)) {
            Some(c) if bytes <= c => {
                self.o -= c;
                self.p += bytes;
                self.released += c - bytes;
                self.consumed += 1;
            }
            Some(_) => self.unfunded += 1,
            None => {
                // no credit (already consumed or never deposited): unfunded write
                self.double += 1;
                self.p += bytes;
            }
        }
        self.chk();
    }
}

/// Prepares shards with claimed jobs; free capacity is then zero (L = used).
fn setup(
    shards: usize,
    per: u128,
    maxes: &dyn Fn(usize, u128) -> u32,
    lease: u32,
) -> (Vec<Shard>, Led, Vec<(usize, ClaimedJob)>) {
    let mut ss: Vec<Shard> = (0..shards).map(shard).collect();
    let mut led = Led::default();
    let mut claimed = vec![];
    for (si, s) in ss.iter_mut().enumerate() {
        for i in 1..=per {
            s.push(preq(i, maxes(si, i)), 0).unwrap();
        }
        for (_, _, b) in drain(s) {
            led.write(b);
        }
        for _ in 0..per {
            let c = s.claim(1, lease, 0).unwrap().unwrap();
            for (t, j, b) in drain(s) {
                assert_eq!(t, 2);
                led.claim(si, j, b);
            }
            claimed.push((si, c));
        }
    }
    led.l = led.used(); // free capacity = 0
    led.violations = 0;
    led.max_used = led.used();
    (ss, led, claimed)
}

fn replay(si: usize, s: &mut Shard, led: &mut Led) -> Vec<(u8, u128, u64)> {
    let recs = drain(s);
    for &(_, j, b) in &recs {
        led.consume(si, j, b);
    }
    recs
}

fn summary(recs: &[(u8, u128, u64)]) -> String {
    let (mut r, mut d, mut o) = (0, 0, 0);
    for x in recs {
        match x.0 {
            RETRY => r += 1,
            DEAD => d += 1,
            _ => o += 1,
        }
    }
    format!("Retry={r} Dead={d} autres={o}")
}

#[test]
fn c2_t9c1_retry_at_zero_free() {
    let (mut ss, mut led, _) = setup(1, 10, &|_, _| 5, 300);
    let (u0, o0) = (led.used(), led.o);
    ss[0].tick(301);
    let recs = replay(0, &mut ss[0], &mut led);
    let jobs: std::collections::HashSet<_> = recs.iter().map(|r| r.1).collect();
    println!("C2T9c1 libre=0 (U=L={}, O={o0}) : tick -> {} records [{}], jobs distincts={}, octets={} ; après : P+O={} (≤ L), O={}, violations={}, non financés={}, doubles={}", led.l, recs.len(), summary(&recs), jobs.len(), recs.iter().map(|r| r.2).sum::<u64>(), led.used(), led.o, led.violations, led.unfunded, led.double);
    assert!(recs.len() == 10 && recs.iter().all(|r| r.0 == RETRY && r.2 == 52) && jobs.len() == 10);
    assert!(
        led.violations == 0
            && led.unfunded == 0
            && led.double == 0
            && led.used() == u0
            && led.o == 0
    );
}

#[test]
fn c2_t9c2_dead_at_zero_free() {
    let (mut ss, mut led, _) = setup(1, 10, &|_, _| 1, 300);
    let u0 = led.used();
    ss[0].tick(301);
    let recs = replay(0, &mut ss[0], &mut led);
    println!("C2T9c2 dernière tentative : {} records [{}], octets={}, crédit rendu={} o (attendu 10×8), U {} -> {}, violations={}", recs.len(), summary(&recs), recs.iter().map(|r| r.2).sum::<u64>(), led.released, u0, led.used(), led.violations);
    assert!(recs.len() == 10 && recs.iter().all(|r| r.0 == DEAD && r.2 == 44));
    assert!(led.released == 80 && led.used() == u0 - 80 && led.violations == 0);
}

#[test]
fn c2_t9c3_four_shards_mixed() {
    // max_attempts mixte : 1 (Dead), 2/3 (Retry)
    let (mut ss, mut led, claimed) = setup(4, 25, &|s, i| 1 + ((s as u128 + i) % 3) as u32, 300);
    let (u0, n) = (led.used(), claimed.len() as u64);
    let mut total = 0;
    // expiration is triggered by different paths depending on the shard (tick, get, stats, push)
    for (si, s) in ss.iter_mut().enumerate() {
        match si {
            0 => s.tick(301),
            1 => {
                let _ = s.get(1, 301);
            }
            2 => {
                let _ = s.stats(None, 301);
            }
            _ => {
                s.push(preq(1_000, 3), 301).unwrap();
            }
        }
    }
    for (si, s) in ss.iter_mut().enumerate() {
        let recs = replay(si, s, &mut led);
        // shard 3's push writes a Push (63+32=95), to be funded by admission, not by a credit
        let (own, extra): (Vec<&Rec>, Vec<&Rec>) =
            recs.iter().partition(|r| r.0 == RETRY || r.0 == DEAD);
        total += own.len();
        println!(
            "C2T9c3 shard {si} : {} transitions autonomes, autres records={}",
            own.len(),
            extra.len()
        );
        if si == 3 {
            // removes the Push from the model: written outside the credit
            led.double -= extra.len() as u64;
            led.p -= extra.iter().map(|r| r.2).sum::<u64>();
        }
    }
    println!("C2T9c3 4 shards, {n} leases : {total} transitions (1 par lease), crédits consommés={}, doubles={}, non financés={}, violations={}, U {} -> {} (L={})", led.consumed, led.double, led.unfunded, led.violations, u0, led.used(), led.l);
    assert!(
        total as u64 == n
            && led.consumed == n
            && led.double == 0
            && led.unfunded == 0
            && led.violations == 0
            && led.o == 0
    );
}

#[test]
fn c2_t9c4_second_tick_idempotent_and_late_client_ops() {
    let (mut ss, mut led, claimed) = setup(1, 6, &|_, i| if i <= 3 { 1 } else { 5 }, 300);
    ss[0].tick(301);
    let first = replay(0, &mut ss[0], &mut led);
    let (p1, o1, rel1) = (led.p, led.o, led.released);
    for t in [302, 400, 5_000] {
        ss[0].tick(t);
        let _ = ss[0].get(1, t);
        let _ = ss[0].stats(None, t);
    }
    // late client operations on the old reservations: refused, no record
    let mut refused = 0;
    for (_, c) in &claimed {
        refused += ss[0].ack(rsv(c), 6_000).is_err() as u32;
        refused += ss[0].nack(rsv(c), NackKind::Fail, 6_000).is_err() as u32;
        refused += ss[0].extend_lease(rsv(c), 300, 6_000).is_err() as u32;
    }
    let again = replay(0, &mut ss[0], &mut led);
    println!("C2T9c4 1er tick : {} records [{}] ; ticks/get/stats répétés + {} ops tardives (refusées {refused}) : {} records ; P {p1}->{}, O {o1}->{}, rendu {rel1}->{}, doubles={}", first.len(), summary(&first), claimed.len() * 3, again.len(), led.p, led.o, led.released, led.double);
    assert!(first.len() == 6 && again.is_empty() && refused as usize == 18);
    assert!((led.p, led.o, led.released, led.double, led.violations) == (p1, o1, rel1, 0, 0));
}

#[test]
fn c2_t9c5_client_terminal_ops_vs_credit() {
    // Observation for the Nack question: records produced by client operations on an active lease.
    let mut out = vec![];
    for (name, max) in [
        ("nack Retry", 5),
        ("nack Fail", 5),
        ("nack Retry, dernière tentative", 1),
        ("ack", 5),
        ("extend", 5),
        ("cancel Claimed", 5),
    ] {
        let (mut ss, mut led, claimed) = setup(1, 1, &|_, _| max, 300);
        let c = rsv(&claimed[0].1);
        let u0 = led.used();
        match name {
            "nack Retry" | "nack Retry, dernière tentative" => ss[0]
                .nack(c, NackKind::Retry { delay_ms: None }, 10)
                .unwrap(),
            "nack Fail" => ss[0].nack(c, NackKind::Fail, 10).unwrap(),
            "ack" => ss[0].ack(c, 10).unwrap(),
            "extend" => {
                ss[0].extend_lease(c, 300, 10).unwrap();
            }
            _ => {
                // the engine refuses to cancel a Claimed job: no record
                assert!(ss[0].cancel(c.job_id, 10).is_err());
                assert!(drain(&mut ss[0]).is_empty());
                out.push(format!("{name}: refusé (InvalidState), 0 record"));
                continue;
            }
        }
        if name == "extend" {
            // an extend writes 44 bytes without consuming the credit: new debit (D7), the 52 credit remains
            let recs = drain(&mut ss[0]);
            led.write(recs.iter().map(|r| r.2).sum());
            out.push(format!(
                "extend: {} rec, {} o = débit neuf, crédit conservé O={}",
                recs.len(),
                recs.iter().map(|r| r.2).sum::<u64>(),
                led.o
            ));
            assert!(recs.len() == 1 && recs[0].0 == 3 && recs[0].2 == 44 && led.o == 52);
            continue;
        }
        let recs = replay(0, &mut ss[0], &mut led);
        out.push(format!(
            "{name}: {} rec [{}], {} o, U {u0}->{}, violations={}, non financé={}",
            recs.len(),
            summary(&recs),
            recs.iter().map(|r| r.2).sum::<u64>(),
            led.used(),
            led.violations,
            led.unfunded + led.double
        ));
        assert!(
            recs.len() == 1
                && recs[0].2 <= 52
                && led.violations == 0
                && led.unfunded + led.double == 0
        );
    }
    for o in out {
        println!("C2T9c5 {o}");
    }
}

#[test]
fn c2_t9c6_scheduled_retry_activation_is_free() {
    // Retry with backoff: the Retry (52) is written at nack; activation of the scheduled job must write nothing.
    let (mut ss, mut led, claimed) = setup(1, 1, &|_, _| 5, 300);
    ss[0]
        .nack(
            rsv(&claimed[0].1),
            NackKind::Retry {
                delay_ms: Some(10_000),
            },
            10,
        )
        .unwrap();
    let a = replay(0, &mut ss[0], &mut led);
    ss[0].tick(20_000);
    let b = replay(0, &mut ss[0], &mut led);
    println!("C2T9c6 nack Retry avec délai 10 s : {} record ({} o) ; tick après activation : {} record ; violations={}", a.len(), a.iter().map(|r| r.2).sum::<u64>(), b.len(), led.violations);
    assert!(a.len() == 1 && b.is_empty() && led.violations == 0);
}

#[test]
fn c2_t9c7_negative_control_without_credit() {
    // Without the 52-byte credit: expirations are no longer funded, the check must see it.
    let (mut ss, mut led, _) = setup(1, 10, &|_, _| 5, 300);
    led.credits.clear(); // simulates the absence of a credit deposited at claim
    let o = led.o;
    led.o = 0;
    led.l -= o;
    ss[0].tick(301);
    let _ = replay(0, &mut ss[0], &mut led);
    println!("C2T9c7 contrôle négatif : écritures non financées={} violations={} (max used {} > L {}) : détecté", led.double, led.violations, led.max_used, led.l);
    assert!(led.double == 10 && led.violations > 0);
}
