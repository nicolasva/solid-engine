//! E9-H3 C2-T10-c: independent model of per-transition funding (D7). No engine code is used.
//! Measured sizes: push 63+len (95 for 32 B), claim 60, retry 52, dead/ack/extend/cancel 44.
//! Claim reserves 60 + 52 (lease credit, quantity O). Expiration / nack / ack consume this credit (O->W->P), surplus refunded.
//! Push, claim, extend and cancel of a Ready job are refused (Overloaded) before any mutation if capacity is lacking.
//! Negative control: `credit = false` (claim reserves only 60) must be detected as exceeding L.
//! `cargo test --release -p solid-engine-server --test c2_t10c_funding_model -- --nocapture --test-threads=1`
use std::sync::{Arc, Mutex};
use std::thread;

const PUSH: u64 = 95;
const CLAIM: u64 = 60;
const RETRY: u64 = 52;
const DEAD: u64 = 44;
const EXTEND: u64 = 44;
const CREDIT: u64 = 52;

#[derive(Clone, Copy, PartialEq, Debug)]
enum St {
    Ready,
    Claimed,
    Dead,
    Done,
    Cancelled,
}

#[derive(Clone, PartialEq, Debug)]
struct Job {
    st: St,
    attempts: u32,
    max: u32,
    fencing: u64,
    deadline: u64,
    credit: u64,
    shard: usize,
}

#[derive(Debug, PartialEq)]
struct Overloaded;

struct Model {
    l: u64,
    credit_on: bool,
    p: u64,
    w: u64,
    o: u64,
    r: u64,
    per_shard: Vec<u64>,
    jobs: Vec<Job>,
    log_bytes: u64,
    released_p: u64,
    surplus_released: u64,
    violations: u64,
    max_used: u64,
    refusals: u64,
}

impl Model {
    fn new(l: u64, shards: usize, credit_on: bool) -> Model {
        Model {
            l,
            credit_on,
            p: 0,
            w: 0,
            o: 0,
            r: 0,
            per_shard: vec![0; shards],
            jobs: vec![],
            log_bytes: 0,
            released_p: 0,
            surplus_released: 0,
            violations: 0,
            max_used: 0,
            refusals: 0,
        }
    }
    fn used(&self) -> u64 {
        self.p + self.w + self.o + self.r
    }
    fn check(&mut self) {
        let u = self.used();
        self.max_used = self.max_used.max(u);
        if u > self.l {
            self.violations += 1;
        }
        assert_eq!(
            self.per_shard.iter().fold(0u64, |a, b| a.wrapping_add(*b)),
            u,
            "ventilation par shard"
        );
    }
    fn snapshot(&self) -> (u64, u64, u64, u64, Vec<Job>) {
        (self.p, self.w, self.o, self.r, self.jobs.clone())
    }
    // Atomic reservation: nothing changes if it fails (I1).
    fn reserve(&mut self, n: u64, shard: usize) -> Result<(), Overloaded> {
        if self.used() + n > self.l {
            self.refusals += 1;
            return Err(Overloaded);
        }
        self.r += n;
        self.per_shard[shard] = self.per_shard[shard].wrapping_add(n);
        self.check();
        Ok(())
    }
    // R -> W: used unchanged.
    fn commit(&mut self, n: u64) {
        self.r -= n;
        self.w += n;
        let u = self.used();
        self.check();
        assert_eq!(u, self.used());
    }
    // R -> O: lease credit.
    fn deposit(&mut self, n: u64) {
        self.r -= n;
        self.o += n;
        self.check();
    }
    // O -> W: used unchanged.
    fn engage(&mut self, n: u64, shard: usize) {
        let before = self.used();
        self.w += n;
        self.o -= n;
        assert_eq!(before, self.used());
        let _ = shard;
        self.check();
    }
    // W -> P: surplus (reserved - actual) refunded; actual > reserved forbidden.
    fn written(&mut self, reserved: u64, real: u64, shard: usize) {
        assert!(real <= reserved, "réel > réservé");
        self.w -= reserved;
        self.p += real;
        self.log_bytes += real;
        // The breakdown is a modular counter: release_p from another shard may drain it before this surplus return.
        self.per_shard[shard] = self.per_shard[shard].wrapping_sub(reserved - real);
        self.surplus_released += reserved - real;
        self.check();
    }
    // Unfunded write (no-credit variant): cannot be refused, so it counts as an overrun.
    fn forced_write(&mut self, real: u64, shard: usize) {
        self.p += real;
        self.log_bytes += real;
        self.per_shard[shard] = self.per_shard[shard].wrapping_add(real);
        self.check();
    }
    fn release_p(&mut self, n: u64, shard_hint: usize) {
        let n = n.min(self.p);
        // withdraw from the breakdown of a shard that can absorb
        let mut left = n;
        let k = self.per_shard.len();
        for i in 0..k {
            let s = (shard_hint + i) % k;
            let t = left.min(self.per_shard[s]);
            self.per_shard[s] = self.per_shard[s].wrapping_sub(t);
            left -= t;
        }
        self.p -= n - left;
        self.released_p += n - left;
        self.check();
    }

    fn push(&mut self, shard: usize, max: u32) -> Result<usize, Overloaded> {
        self.reserve(PUSH, shard)?;
        self.commit(PUSH);
        self.written(PUSH, PUSH, shard);
        self.jobs.push(Job {
            st: St::Ready,
            attempts: 0,
            max,
            fencing: 0,
            deadline: 0,
            credit: 0,
            shard,
        });
        Ok(self.jobs.len() - 1)
    }
    fn claim(&mut self, id: usize) -> Result<(), Overloaded> {
        let sh = self.jobs[id].shard;
        assert_eq!(self.jobs[id].st, St::Ready);
        let need = if self.credit_on {
            CLAIM + CREDIT
        } else {
            CLAIM
        };
        self.reserve(need, sh)?; // before any mutation
        self.commit(CLAIM);
        self.written(CLAIM, CLAIM, sh);
        if self.credit_on {
            self.deposit(CREDIT);
        }
        let j = &mut self.jobs[id];
        j.st = St::Claimed;
        j.attempts += 1;
        j.fencing += 1;
        j.deadline = 100;
        j.credit = if self.credit_on { CREDIT } else { 0 };
        Ok(())
    }
    // Consumes a lease's credit to write `real` (expiration, nack, ack, cancel of a Claimed job).
    fn consume_credit(&mut self, id: usize, real: u64) {
        let sh = self.jobs[id].shard;
        let c = self.jobs[id].credit;
        if c == 0 {
            self.forced_write(real, sh); // no-credit variant
        } else {
            assert!(real <= c);
            self.engage(c, sh);
            self.written(c, real, sh);
            self.jobs[id].credit = 0; // single consumption
        }
    }
    // Autonomous expiration: never refused.
    fn expire(&mut self, id: usize) {
        if self.jobs[id].st != St::Claimed {
            return;
        }
        let dead = self.jobs[id].attempts >= self.jobs[id].max;
        self.consume_credit(id, if dead { DEAD } else { RETRY });
        self.jobs[id].st = if dead { St::Dead } else { St::Ready };
    }
    fn ack(&mut self, id: usize) -> bool {
        if self.jobs[id].st != St::Claimed {
            return false;
        }
        self.consume_credit(id, DEAD);
        self.jobs[id].st = St::Done;
        true
    }
    // Extend: new debit of 44, refused before mutation (lease and fencing unchanged).
    fn extend(&mut self, id: usize) -> Result<(), Overloaded> {
        let sh = self.jobs[id].shard;
        assert_eq!(self.jobs[id].st, St::Claimed);
        self.reserve(EXTEND, sh)?;
        self.commit(EXTEND);
        self.written(EXTEND, EXTEND, sh);
        self.jobs[id].deadline += 100;
        Ok(())
    }
    fn cancel_ready(&mut self, id: usize) -> Result<(), Overloaded> {
        let sh = self.jobs[id].shard;
        assert_eq!(self.jobs[id].st, St::Ready);
        self.reserve(DEAD, sh)?;
        self.commit(DEAD);
        self.written(DEAD, DEAD, sh);
        self.jobs[id].st = St::Cancelled;
        Ok(())
    }
    // Independent oracle at rest: P, O rebuilt from the jobs and the journal.
    fn oracle(&self) -> bool {
        let o: u64 = self
            .jobs
            .iter()
            .filter(|j| j.st == St::Claimed)
            .map(|j| j.credit)
            .sum();
        self.w == 0
            && self.r == 0
            && self.o == o
            && self.p == self.log_bytes - self.released_p
            && self.used() == self.p + o
    }
}

fn exp_ok(c: bool) -> &'static str {
    if c {
        "OK"
    } else {
        "ÉCHEC"
    }
}

#[test]
fn c2_t10c1_push_refused_no_mutation() {
    let mut m = Model::new(1000, 1, true);
    let mut ok = 0;
    loop {
        let s = m.snapshot();
        match m.push(0, 3) {
            Ok(_) => ok += 1,
            Err(Overloaded) => {
                assert_eq!(s, m.snapshot(), "I1 : état inchangé après refus");
                break;
            }
        }
    }
    assert_eq!(ok, 10);
    assert_eq!(m.used(), 950);
    assert!(m.oracle() && m.violations == 0);
    println!("C2T10c1 push : {ok} admis (⌊1000/95⌋), refus exact au 11e, état et compteurs inchangés : OK");
}

#[test]
fn c2_t10c2_c3_claim_threshold_112() {
    // L = 95 + 111: claim refused
    let mut m = Model::new(PUSH + 111, 1, true);
    let id = m.push(0, 3).unwrap();
    let s = m.snapshot();
    assert_eq!(m.claim(id), Err(Overloaded));
    assert_eq!(s, m.snapshot());
    assert_eq!(m.jobs[id].st, St::Ready);
    // L = 95 + 112: claim accepted, used = L exactly
    let mut m = Model::new(PUSH + 112, 1, true);
    let id = m.push(0, 3).unwrap();
    assert_eq!(m.claim(id), Ok(()));
    assert_eq!(m.used(), m.l);
    assert_eq!((m.o, m.jobs[id].credit), (52, 52));
    // T10-c4 simple: expiration at saturation, funded
    m.expire(id);
    assert_eq!(m.violations, 0);
    assert_eq!(
        (m.jobs[id].st, m.o, m.used()),
        (St::Ready, 0, PUSH + CLAIM + RETRY)
    );
    // the Ready job carries no credit: new claim refused (used = 207, need 112)
    assert_eq!(m.claim(id), Err(Overloaded));
    assert!(m.oracle());
    println!("C2T10c2/c3 : 111 o libres -> refus sans mutation ; 112 o -> admis (used = L) ; expiration à saturation financée (O 52->0, Retry 52), job Ready sans crédit, reclaim refusé : OK");
}

fn saturate(credit_on: bool, shards: usize) -> Model {
    let mut m = Model::new(10_000, shards, credit_on);
    for n in 0..60 {
        m.push(n % shards, 2).unwrap();
    }
    // claim until refusal; in the no-credit variant, capacity is not reserved
    for id in 0..m.jobs.len() {
        if m.claim(id).is_err() {
            break;
        }
    }
    m
}

#[test]
fn c2_t10c4_expiry_at_saturation_and_negative_control() {
    let mut m = saturate(true, 1);
    let claimed = m.jobs.iter().filter(|j| j.st == St::Claimed).count() as u64;
    let used_before = m.used();
    assert!(claimed > 0 && used_before <= m.l);
    for id in 0..m.jobs.len() {
        m.expire(id);
    }
    assert_eq!(m.violations, 0);
    assert!(m.oracle());
    println!("C2T10c4 avec crédit : {claimed} Claimed à used={used_before}/{} ; {claimed} expirations autonomes toutes écrites, max used={} ≤ L, violations 0 : OK", m.l, m.max_used);

    // negative control: without the 52 B reservation the same scenario exceeds L
    let mut n = saturate(false, 1);
    for id in 0..n.jobs.len() {
        n.expire(id);
    }
    println!("C2T10c4 contrôle négatif (sans crédit de 52) : violations={} max used={} > L={} -> le test détecte bien le dépassement", n.violations, n.max_used, n.l);
    assert!(n.violations > 0 && n.max_used > n.l);
}

#[test]
fn c2_t10c5_extend_until_cap() {
    let mut m = Model::new(2_000, 1, true);
    let id = m.push(0, 3).unwrap();
    m.claim(id).unwrap();
    let mut n = 0;
    loop {
        let s = m.snapshot();
        match m.extend(id) {
            Ok(()) => n += 1,
            Err(Overloaded) => {
                assert_eq!(
                    s,
                    m.snapshot(),
                    "I4 : échéance, fencing, compteurs inchangés"
                );
                break;
            }
        }
    }
    // the lease credit stays intact even at zero capacity
    assert_eq!(m.jobs[id].credit, 52);
    assert_eq!(m.o, 52);
    let free = m.l - m.used();
    assert!(free < EXTEND);
    m.expire(id); // expiration stays funded
    assert_eq!(m.violations, 0);
    assert!(m.oracle());
    println!("C2T10c5 : {n} extends admis (44 o chacun), refus suivant sans mutation (échéance {}, fencing {} inchangés), crédit 52 conservé, libre={free} < 44, expiration ensuite financée : OK", m.jobs[id].deadline, m.jobs[id].fencing);
}

#[test]
fn c2_t10c6_c7_cycles_and_dead() {
    let l = 10_000;
    let mut m = Model::new(l, 1, true);
    let id = m.push(0, u32::MAX).unwrap();
    let mut cycles = 0u64;
    while m.claim(id).is_ok() {
        m.expire(id);
        cycles += 1;
    }
    let expected = (l - PUSH) / (CLAIM + RETRY);
    assert_eq!(cycles, expected);
    assert_eq!(m.violations, 0);
    assert!(m.oracle());
    println!("C2T10c6 : {cycles} cycles claim->expire jusqu'au refus (attendu ⌊({l}-95)/112⌋ = {expected}), used={} ≤ L, 0 violation : OK", m.used());

    let mut d = Model::new(10_000, 1, true);
    let j = d.push(0, 1).unwrap();
    d.claim(j).unwrap();
    d.expire(j);
    d.expire(j); // second call: no effect, no double release
    assert_eq!(d.jobs[j].st, St::Dead);
    assert_eq!(d.surplus_released, 8);
    assert_eq!((d.o, d.used()), (0, PUSH + CLAIM + DEAD));
    assert!(d.oracle());
    println!("C2T10c7 : Dead = 44 o écrits, 8 o de crédit rendus une seule fois (2e expiration sans effet), O=0, used={} : OK", d.used());
}

fn rnd(s: &mut u64) -> u64 {
    *s ^= *s << 13;
    *s ^= *s >> 7;
    *s ^= *s << 17;
    *s
}

fn c8(credit_on: bool) -> (u64, u64, u64, bool) {
    const SHARDS: usize = 4;
    let m = Arc::new(Mutex::new(Model::new(200_000, SHARDS, credit_on)));
    let hs: Vec<_> = (0..SHARDS)
        .map(|s| {
            let m = m.clone();
            thread::spawn(move || {
                let mut seed = 0x9E3779B97F4A7C15u64 ^ (s as u64 + 1);
                let mut mine: Vec<usize> = vec![];
                for _ in 0..60_000 {
                    let mut g = m.lock().unwrap();
                    let r = rnd(&mut seed) % 100;
                    let pick = if mine.is_empty() {
                        None
                    } else {
                        Some(mine[(rnd(&mut seed) as usize) % mine.len()])
                    };
                    match (r, pick) {
                        (0..=24, _) => {
                            if let Ok(id) = g.push(s, 1 + (rnd(&mut seed) % 4) as u32) {
                                mine.push(id);
                            }
                        }
                        (25..=49, Some(id)) if g.jobs[id].st == St::Ready => {
                            let snap = g.snapshot();
                            if g.claim(id).is_err() {
                                assert_eq!(snap, g.snapshot());
                            }
                        }
                        (50..=64, Some(id)) if g.jobs[id].st == St::Claimed => g.expire(id),
                        (65..=74, Some(id)) if g.jobs[id].st == St::Claimed => {
                            g.ack(id);
                        }
                        (75..=84, Some(id)) if g.jobs[id].st == St::Claimed => {
                            let _ = g.extend(id);
                        }
                        (85..=89, Some(id)) if g.jobs[id].st == St::Ready => {
                            let _ = g.cancel_ready(id);
                        }
                        (90..=99, _) => {
                            // release of P (compaction/snapshot) in blocks
                            let n = rnd(&mut seed) % 400;
                            g.release_p(n, s);
                        }
                        _ => {}
                    }
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let g = m.lock().unwrap();
    // at rest: all writes finished
    let oracle = g.oracle();
    (g.violations, g.max_used, g.refusals, oracle)
}

#[test]
fn c2_t10c8_four_shards_concurrent() {
    let (v, mx, refusals, oracle) = c8(true);
    println!("C2T10c8 4 shards × 60 000 opérations (push/claim/expire/ack/extend/cancel/release) : violations={v}, max used={mx} ≤ L=200000, refus={refusals}, oracle (P,O,W=R=0)={} : {}", oracle, exp_ok(v == 0 && oracle && mx <= 200_000 && refusals > 0));
    assert!(v == 0 && oracle && mx <= 200_000 && refusals > 0);
    let (v2, mx2, _, _) = c8(false);
    println!(
        "C2T10c8 contrôle négatif (sans crédit) : violations={v2}, max used={mx2} > L : détecté"
    );
    assert!(v2 > 0);
}
