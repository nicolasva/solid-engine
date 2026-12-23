//! E9-H3 C2-T18: consolidated model D7 + T14 + T15 + T17 + D10 (standalone, engine unchanged).
//! Several shards, simulated writer (partial writes, sync failure), rotation, concurrent snapshot (begin / publish / unlink),
//! crash + recovery (torn truncation, finish_recovery), reduced ceiling, global maintenance reserve reserved atomically.
//! Conventions: each admitted record carries an 8 B margin (possible rotation); lease credit = 52 (Retry) + 8 (Retry margin) = 60.
//! A snapshot reserves S + 8 (new segment) in the global `pool` reserve until the old files are actually removed.
//! `cargo test --release -p solid-engine-server --test c2_t18_integrated_accounting -- --nocapture --test-threads=1`

const PUSH: u64 = 95;
const CLAIM: u64 = 60;
const ACK: u64 = 44;
const RETRY: u64 = 52;
const DEAD: u64 = 44;
const MARGIN: u64 = 8;
const HDR: u64 = 8;
const SNAPJ: u64 = 40;
const HARD: u64 = 600;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Bug {
    None,
    DoubleRelease,
    LeaseShort,
    NoMargin,
    NonAtomicPool,
    ReleaseOnPublish,
    ReleaseOnPartial,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum D {
    Push,
    Claim,
    Ack,
    Retry,
    Dead,
}

#[derive(Clone, PartialEq, Debug)]
struct Rec {
    len: u64,
    d: D,
}
#[derive(Clone, PartialEq, Debug)]
struct File {
    bytes: u64,
    covered: bool,
}
#[derive(Clone, PartialEq, Debug)]
struct Cycle {
    need: u64,
    s: u64,
    ncov: usize,
    last_bytes: u64,
    published: bool,
}

#[derive(Clone, PartialEq, Debug, Default)]
struct Sh {
    ready: u64,
    claimed: u64,
    dready: u64,
    dclaimed: u64,
    pend: Vec<Rec>,
    unk: Vec<D>,
    files: Vec<File>,
    snaps: Vec<File>,
    tmp: u64,
    torn: u64,
    p: u64,
    w: u64,
    o: u64,
    f: u64,
    held: u64,
    failed: bool,
    uncertain: bool,
    cyc: Option<Cycle>,
}

#[derive(Clone, PartialEq, Debug)]
struct Sys {
    sh: Vec<Sh>,
    l: u64,
    h: u64,
    pool_cap: u64,
    pool_free: i64,
    bug: Bug,
    force: u8, // 1 = next partial flush, 2 = sync failure
    fail_publish: bool,
    fail_unlink: bool,
    n_partial: u64,
    n_sync: u64,
    n_unlink_fail: u64,
    n_snap: u64,
    n_rec_rot: u64,
    n_restart: u64,
}

struct Rng(u64);
impl Rng {
    fn new(s: u64) -> Rng {
        Rng(s.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xDEAD_BEEF)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

fn apply_durable(s: &mut Sh, d: D) {
    match d {
        D::Push => s.dready += 1,
        D::Claim => {
            s.dready = s.dready.saturating_sub(1);
            s.dclaimed += 1;
        }
        D::Ack | D::Dead => s.dclaimed = s.dclaimed.saturating_sub(1),
        D::Retry => {
            s.dclaimed = s.dclaimed.saturating_sub(1);
            s.dready += 1;
        }
    }
}

fn unlink(s: &mut Sh, rng: &mut Rng, faults: bool, forced: bool, fails: &mut u64) {
    let mut i = 0;
    while i < s.files.len() {
        if s.files[i].covered {
            if forced || (faults && rng.below(3) == 0) {
                *fails += 1;
                i += 1;
                continue;
            }
            let b = s.files.remove(i).bytes;
            s.p = s.p.saturating_sub(b);
        } else {
            i += 1;
        }
    }
    let mut i = 0;
    while i < s.snaps.len() {
        if s.snaps[i].covered {
            if forced || (faults && rng.below(3) == 0) {
                *fails += 1;
                i += 1;
                continue;
            }
            let b = s.snaps.remove(i).bytes;
            s.p = s.p.saturating_sub(b);
        } else {
            i += 1;
        }
    }
}

impl Sys {
    fn new(shards: usize, l: u64, pool_cap: u64, bug: Bug) -> Sys {
        let sh = (0..shards)
            .map(|_| Sh {
                files: vec![File {
                    bytes: HDR,
                    covered: false,
                }],
                p: HDR,
                ..Default::default()
            })
            .collect();
        Sys {
            sh,
            l,
            h: l,
            pool_cap,
            pool_free: pool_cap as i64,
            bug,
            force: 0,
            fail_publish: false,
            fail_unlink: false,
            n_partial: 0,
            n_sync: 0,
            n_unlink_fail: 0,
            n_snap: 0,
            n_rec_rot: 0,
            n_restart: 0,
        }
    }
    fn lease(&self) -> u64 {
        if self.bug == Bug::LeaseShort {
            52
        } else {
            60
        }
    }
    fn m(&self) -> u64 {
        if self.bug == Bug::NoMargin {
            0
        } else {
            MARGIN
        }
    }
    fn held(&self) -> u64 {
        self.sh.iter().map(|s| s.held).sum()
    }
    fn u_ord(&self) -> u64 {
        self.sh.iter().map(|s| s.p + s.w + s.o + s.f).sum()
    }
    fn u_total(&self) -> u64 {
        self.u_ord() + self.held()
    }
    fn real_of(s: &Sh) -> u64 {
        s.files.iter().map(|f| f.bytes).sum::<u64>()
            + s.snaps.iter().map(|f| f.bytes).sum::<u64>()
            + s.tmp
    }
    fn real(&self) -> u64 {
        self.sh.iter().map(Sys::real_of).sum()
    }

    fn check(&self) -> Result<(), String> {
        for (i, s) in self.sh.iter().enumerate() {
            if s.o != self.lease() * s.claimed {
                return Err(format!(
                    "shard {i} : crédit de lease {} != {} x {} Claimed",
                    s.o,
                    self.lease(),
                    s.claimed
                ));
            }
            if s.failed && s.uncertain && s.f == 0 {
                return Err(format!("shard {i} : crédits incertains libérés après écriture partielle / échec de sync"));
            }
            if !s.failed {
                let need = s.cyc.as_ref().map_or(0, |c| c.need);
                let extra = s
                    .cyc
                    .as_ref()
                    .map_or(0, |c| if c.published { c.need } else { c.s });
                if Sys::real_of(s) != s.p + extra {
                    return Err(format!(
                        "shard {i} : physique réel {} != p {} + snapshot en cours {extra}",
                        Sys::real_of(s),
                        s.p
                    ));
                }
                if s.held != need {
                    return Err(format!(
                        "shard {i} : réserve de maintenance {} != besoin du cycle {need}",
                        s.held
                    ));
                }
            }
        }
        if self.u_ord() > self.l.max(self.h) {
            return Err(format!(
                "dépassement non autorisé : U ordinaire {} > max(L {}, hérité {})",
                self.u_ord(),
                self.l,
                self.h
            ));
        }
        if self.pool_free < 0 || self.held() as i64 != self.pool_cap as i64 - self.pool_free {
            return Err(format!(
                "réserve de maintenance : réservé {} pour une réserve de {} (libre {})",
                self.held(),
                self.pool_cap,
                self.pool_free
            ));
        }
        if self.u_total() < self.real() {
            return Err(format!(
                "octets physiques non couverts : U {} < réel {}",
                self.u_total(),
                self.real()
            ));
        }
        Ok(())
    }
    fn ratchet(&mut self) {
        self.h = self.l.max(self.h.min(self.u_ord()));
    }

    fn push(&mut self, i: usize) -> bool {
        let c = PUSH + self.m();
        if self.sh[i].failed || self.u_total() + c > self.l {
            return false;
        }
        let s = &mut self.sh[i];
        s.w += c;
        s.pend.push(Rec {
            len: PUSH,
            d: D::Push,
        });
        s.ready += 1;
        true
    }
    fn claim(&mut self, i: usize) -> bool {
        let (m, le) = (self.m(), self.lease());
        let c = CLAIM + m + le;
        if self.sh[i].failed || self.sh[i].ready == 0 || self.u_total() + c > self.l {
            return false;
        }
        let s = &mut self.sh[i];
        s.w += CLAIM + m;
        s.o += le;
        s.pend.push(Rec {
            len: CLAIM,
            d: D::Claim,
        });
        s.ready -= 1;
        s.claimed += 1;
        true
    }
    fn ack(&mut self, i: usize) -> Result<bool, String> {
        if self.sh[i].failed || self.sh[i].claimed == 0 {
            return Ok(false);
        }
        let (m, le, before) = (self.m(), self.lease(), self.u_total());
        let s = &mut self.sh[i];
        s.o = s.o.saturating_sub(le);
        s.w += ACK + m;
        s.pend.push(Rec {
            len: ACK,
            d: D::Ack,
        });
        s.claimed -= 1;
        if self.u_total() > before {
            return Err("Ack : transition autonome non financée par son crédit".into());
        }
        Ok(true)
    }
    fn expire(&mut self, i: usize, dead: bool) -> Result<bool, String> {
        if self.sh[i].failed || self.sh[i].claimed == 0 {
            return Ok(false);
        }
        let (m, le, before, bug) = (self.m(), self.lease(), self.u_total(), self.bug);
        let s = &mut self.sh[i];
        let rel = if bug == Bug::DoubleRelease {
            2 * le
        } else {
            le
        };
        s.o = s.o.saturating_sub(rel);
        let (len, d) = if dead {
            (DEAD, D::Dead)
        } else {
            (RETRY, D::Retry)
        };
        s.w += len + m;
        s.pend.push(Rec { len, d });
        s.claimed -= 1;
        if !dead {
            s.ready += 1;
        }
        if self.u_total() > before {
            return Err("Retry/Dead : transition autonome non financée par son crédit".into());
        }
        Ok(true)
    }

    fn flush(&mut self, i: usize, rng: &mut Rng, faults: bool) -> Result<bool, String> {
        if self.sh[i].failed || self.sh[i].pend.is_empty() {
            return Ok(false);
        }
        let m = self.m();
        let before = self.u_total();
        let fault = if self.force != 0 {
            std::mem::take(&mut self.force)
        } else if faults {
            match rng.below(100) {
                0..=3 => 1,
                4..=7 => 2,
                _ => 0,
            }
        } else {
            0
        };
        let bug = self.bug;
        let s = &mut self.sh[i];
        let recs = std::mem::take(&mut s.pend);
        let n: u64 = recs.iter().map(|r| r.len).sum();
        let wb = n + m * recs.len() as u64;
        let rot = s.files.last().unwrap().bytes + n > HARD;
        match fault {
            1 => {
                let k = (n / 2).max(1);
                s.files.last_mut().unwrap().bytes += k;
                s.torn = k;
                if bug == Bug::ReleaseOnPartial {
                    s.w -= wb;
                } else {
                    s.w -= wb;
                    s.f += wb;
                }
                s.failed = true;
                s.uncertain = true;
                self.n_partial += 1;
            }
            2 => {
                if rot {
                    s.files.push(File {
                        bytes: HDR + n,
                        covered: false,
                    });
                } else {
                    s.files.last_mut().unwrap().bytes += n;
                }
                s.unk = recs.iter().map(|r| r.d).collect();
                s.w -= wb;
                s.f += wb;
                s.failed = true;
                s.uncertain = true;
                self.n_sync += 1;
            }
            _ => {
                let hdr = if rot { HDR } else { 0 };
                if rot {
                    s.files.push(File {
                        bytes: HDR + n,
                        covered: false,
                    });
                } else {
                    s.files.last_mut().unwrap().bytes += n;
                }
                s.p += n + hdr;
                s.w -= wb;
                for r in &recs {
                    apply_durable(s, r.d);
                }
                if self.u_total() > before {
                    return Err(
                        "écriture réussie : U a augmenté (en-tête de rotation non financé)".into(),
                    );
                }
            }
        }
        Ok(true)
    }

    fn snap_step(&mut self, i: usize, rng: &mut Rng, faults: bool, seen: Option<i64>) {
        if self.sh[i].failed {
            return;
        }
        let (fp, fu, bug) = (self.fail_publish, self.fail_unlink, self.bug);
        match self.sh[i].cyc.clone() {
            None => {
                let s = &mut self.sh[i];
                if s.files.iter().any(|f| f.covered) || s.snaps.iter().any(|f| f.covered) {
                    unlink(s, rng, faults, fu, &mut self.n_unlink_fail);
                    return;
                }
                let live = (s.dready + s.dclaimed) * SNAPJ;
                let need = live + HDR;
                let n = s.files.len();
                let floor: u64 = s.files[..n - 1]
                    .iter()
                    .chain(s.snaps.iter())
                    .map(|f| f.bytes)
                    .sum();
                let avail = seen.unwrap_or(self.pool_free);
                if floor < need || avail < need as i64 {
                    return;
                }
                self.pool_free -= need as i64;
                s.held = need;
                s.tmp = live;
                s.cyc = Some(Cycle {
                    need,
                    s: live,
                    ncov: n,
                    last_bytes: s.files[n - 1].bytes,
                    published: false,
                });
            }
            Some(c) if !c.published => {
                let s = &mut self.sh[i];
                if fp || (faults && rng.below(4) == 0) {
                    s.tmp = 0;
                    s.held = 0;
                    self.pool_free += c.need as i64;
                    s.cyc = None;
                    return;
                }
                for (idx, f) in s.files.iter_mut().take(c.ncov).enumerate() {
                    f.covered = idx + 1 < c.ncov || f.bytes == c.last_bytes;
                }
                s.files.push(File {
                    bytes: HDR,
                    covered: false,
                });
                for f in s.snaps.iter_mut() {
                    f.covered = true;
                }
                s.snaps.push(File {
                    bytes: c.s,
                    covered: false,
                });
                s.tmp = 0;
                s.cyc.as_mut().unwrap().published = true;
                self.n_snap += 1;
                if bug == Bug::ReleaseOnPublish {
                    s.held = 0;
                    self.pool_free += c.need as i64;
                }
            }
            Some(c) => {
                let s = &mut self.sh[i];
                unlink(s, rng, faults, fu, &mut self.n_unlink_fail);
                if !s.files.iter().any(|f| f.covered) && !s.snaps.iter().any(|f| f.covered) {
                    s.p += c.need;
                    if bug != Bug::ReleaseOnPublish {
                        s.held -= c.need;
                        self.pool_free += c.need as i64;
                    }
                    s.cyc = None;
                }
            }
        }
    }
    fn burst(&mut self, rng: &mut Rng, faults: bool) {
        let seen = if self.bug == Bug::NonAtomicPool {
            Some(self.pool_free)
        } else {
            None
        };
        for i in 0..self.sh.len() {
            self.snap_step(i, rng, faults, seen);
        }
    }

    /// Restart: torn truncation, memory loss, `finish_recovery` funded by the lease credit.
    fn restart(&mut self, new_l: u64, rng: &mut Rng) -> Result<(), String> {
        self.l = new_l;
        self.pool_free = self.pool_cap as i64;
        self.n_restart += 1;
        let le = self.lease();
        let mut rot_count = 0;
        for (i, s) in self.sh.iter_mut().enumerate() {
            if s.torn > 0 {
                s.files.last_mut().unwrap().bytes -= s.torn;
                s.torn = 0;
            }
            s.tmp = 0;
            for d in std::mem::take(&mut s.unk) {
                apply_durable(s, d);
            }
            s.pend.clear();
            s.w = 0;
            s.f = 0;
            s.held = 0;
            s.cyc = None;
            s.failed = false;
            s.uncertain = false;
            s.ready = s.dready;
            s.claimed = s.dclaimed;
            s.p = s.files.iter().chain(s.snaps.iter()).map(|f| f.bytes).sum();
            s.o = le * s.claimed;
            let before = s.p + s.o;
            let c = s.claimed;
            let mut n = 0;
            for _ in 0..c {
                let dead = rng.below(4) == 0;
                n += if dead { DEAD } else { RETRY };
                apply_durable(s, if dead { D::Dead } else { D::Retry });
            }
            if c > 0 {
                let rot = s.files.last().unwrap().bytes + n > HARD;
                if rot {
                    s.files.push(File {
                        bytes: HDR + n,
                        covered: false,
                    });
                    rot_count += 1;
                } else {
                    s.files.last_mut().unwrap().bytes += n;
                }
                s.p += n + if rot { HDR } else { 0 };
                s.o = 0;
            }
            s.ready = s.dready;
            s.claimed = s.dclaimed;
            if s.p + s.o > before {
                return Err(format!("shard {i} : finish_recovery a écrit {} o au-delà du crédit reconstruit {before}", s.p + s.o - before));
            }
        }
        self.n_rec_rot += rot_count;
        self.h = self.l.max(self.u_ord());
        self.check()
    }

    fn flush_all(&mut self, rng: &mut Rng) -> Result<(), String> {
        for i in 0..self.sh.len() {
            self.flush(i, rng, false)?;
        }
        Ok(())
    }
    fn settle(&mut self, rng: &mut Rng) -> Result<(), String> {
        self.fail_publish = false;
        self.fail_unlink = false;
        for _ in 0..50 {
            self.flush_all(rng)?;
            for i in 0..self.sh.len() {
                self.snap_step(i, rng, false, None);
            }
            self.check()?;
        }
        Ok(())
    }
}

#[derive(Default, Debug)]
struct St {
    admitted: u64,
    refused: u64,
}

fn campaign(
    seed: u64,
    steps: usize,
    faults: bool,
    bug: Bug,
    shards: usize,
) -> Result<(St, Sys), String> {
    let mut r = Rng::new(seed);
    let mut s = Sys::new(shards, 6_000, 1_500, bug);
    let mut st = St::default();
    for _ in 0..steps {
        let i = r.below(shards as u64) as usize;
        let before = s.clone();
        let op = r.below(100);
        let (res, refusable) = match op {
            0..=21 => (Ok(s.push(i)), true),
            22..=39 => (Ok(s.claim(i)), true),
            40..=51 => (s.ack(i), true),
            52..=57 => {
                let d = r.below(4) == 0;
                (s.expire(i, d), true)
            }
            58..=77 => (s.flush(i, &mut r, faults), false),
            78..=83 => {
                s.snap_step(i, &mut r, faults, None);
                (Ok(true), false)
            }
            84..=86 => {
                s.burst(&mut r, faults);
                (Ok(true), false)
            }
            _ => (Ok(true), false),
        };
        let applied = res?;
        if refusable {
            if applied {
                st.admitted += 1;
            } else {
                if s != before {
                    return Err("opération refusée mais l'état a été modifié".into());
                }
                st.refused += 1;
            }
        }
        if faults && s.sh.iter().any(|x| x.failed) && r.below(10) == 0 {
            let l = s.l;
            s.restart(l, &mut r)?;
        }
        s.check()?;
        s.ratchet();
    }
    Ok((st, s))
}

fn quiesce(mut s: Sys, seed: u64) -> Result<Sys, String> {
    let mut r = Rng::new(seed ^ 0xABCD);
    if s.sh.iter().any(|x| x.failed) {
        let l = s.l;
        s.restart(l, &mut r)?;
    }
    s.settle(&mut r)?;
    for (i, x) in s.sh.iter().enumerate() {
        if x.w != 0 || x.f != 0 || x.held != 0 || x.cyc.is_some() {
            return Err(format!(
                "shard {i} non quiescent : w={} f={} held={}",
                x.w, x.f, x.held
            ));
        }
        if Sys::real_of(x) != x.p {
            return Err(format!("shard {i} : p {} != réel {}", x.p, Sys::real_of(x)));
        }
    }
    Ok(s)
}

// ---------- deterministic scenarios ----------

#[test]
fn t18_1_nominal_push_claim_ack() {
    let mut r = Rng::new(1);
    let mut s = Sys::new(1, 10_000, 1_000, Bug::None);
    let mut log = vec![];
    assert!(s.push(0));
    s.flush(0, &mut r, false).unwrap();
    s.check().unwrap();
    log.push(s.u_total());
    assert!(s.claim(0));
    let u_claim = s.u_total();
    s.flush(0, &mut r, false).unwrap();
    s.check().unwrap();
    assert_eq!(s.sh[0].o, 60);
    assert!(s.ack(0).unwrap());
    s.flush(0, &mut r, false).unwrap();
    s.check().unwrap();
    let x = &s.sh[0];
    println!("T18.1 U après push={} ; après claim (avant flush)={u_claim} ; final U={} p={} o={} réel={} (U = p = réel, plus aucun crédit)", log[0], s.u_total(), x.p, x.o, s.real());
    assert_eq!((x.p, x.o, x.w, x.f), (HDR + PUSH + CLAIM + ACK, 0, 0, 0));
    assert_eq!(s.u_total(), s.real());
}

#[test]
fn t18_2_expiry_consumes_lease_once() {
    for dead in [false, true] {
        let mut r = Rng::new(2);
        let mut s = Sys::new(1, 10_000, 1_000, Bug::None);
        s.push(0);
        s.claim(0);
        s.flush(0, &mut r, false).unwrap();
        let before = s.u_total();
        assert!(s.expire(0, dead).unwrap());
        assert!(!s.expire(0, dead).unwrap(), "pas de second relâchement");
        assert_eq!(s.sh[0].o, 0);
        s.flush(0, &mut r, false).unwrap();
        s.check().unwrap();
        println!("T18.2 {} : U {before} -> {} ; crédit 60 consommé une fois, 2e expiration refusée ; p={}", if dead { "Dead" } else { "Retry" }, s.u_total(), s.sh[0].p);
        assert!(s.u_total() <= before);
    }
}

#[test]
fn t18_3_partial_write_freezes_until_restart() {
    let mut r = Rng::new(3);
    let mut s = Sys::new(1, 10_000, 1_000, Bug::None);
    for _ in 0..3 {
        s.push(0);
    }
    s.force = 1;
    s.flush(0, &mut r, false).unwrap();
    s.check().unwrap();
    let x = &s.sh[0];
    println!(
        "T18.3 écriture partielle : failed={} f={} (gelés) réel={} U={} ; push refusé={}",
        x.failed,
        x.f,
        s.real(),
        s.u_total(),
        !s.clone().push(0)
    );
    assert!(x.failed && x.f == 3 * (PUSH + MARGIN) && s.real() > x.p);
    let snap = s.clone();
    assert!(!s.push(0) && !s.claim(0));
    assert_eq!(s, snap, "fail-stop : aucune mutation");
    s.restart(10_000, &mut r).unwrap();
    let x = &s.sh[0];
    println!(
        "T18.3 après redémarrage : torn tronqué, p={} réel={} f={} ready={}",
        x.p,
        s.real(),
        x.f,
        x.ready
    );
    assert_eq!((x.f, x.ready), (0, 0));
    assert_eq!(x.p, s.real());
}

#[test]
fn t18_4_rotation_in_append_and_in_recovery() {
    let mut r = Rng::new(4);
    let mut s = Sys::new(1, 100_000, 1_000, Bug::None);
    for _ in 0..8 {
        s.push(0);
        s.flush(0, &mut r, false).unwrap();
        s.check().unwrap();
    }
    println!("T18.4 append : {} segments après 8 push (rotation financée par la marge, U jamais augmenté)", s.sh[0].files.len());
    assert!(s.sh[0].files.len() >= 2);
    for _ in 0..3 {
        s.claim(0);
    }
    s.flush(0, &mut r, false).unwrap();
    let bump = HARD - 20 - s.sh[0].files.last().unwrap().bytes;
    s.sh[0].files.last_mut().unwrap().bytes += bump;
    s.sh[0].p += bump;
    let (seg, u) = (s.sh[0].files.len(), s.u_ord());
    s.restart(100_000, &mut r).unwrap();
    println!("T18.4 recovery : segments {seg} -> {}, U {u} -> {} (4 x Retry/Dead + en-tête 8 financés par 3 x 60)", s.sh[0].files.len(), s.u_ord());
    assert_eq!(s.sh[0].files.len(), seg + 1);
    assert!(s.u_ord() <= u);
}

#[test]
fn t18_5_snapshot_concurrent_with_writes_and_failing_unlink() {
    let mut r = Rng::new(5);
    let mut s = Sys::new(1, 20_000, 2_000, Bug::None);
    for _ in 0..20 {
        s.push(0);
        s.flush(0, &mut r, false).unwrap();
    }
    s.snap_step(0, &mut r, false, None);
    s.check().unwrap();
    let c = s.sh[0].cyc.clone().unwrap();
    println!(
        "T18.5 begin : réserve {} o (S={} + 8), U_total={} >= réel={}",
        s.sh[0].held,
        c.s,
        s.u_total(),
        s.real()
    );
    for _ in 0..5 {
        s.push(0);
        s.flush(0, &mut r, false).unwrap();
        s.check().unwrap();
    }
    s.snap_step(0, &mut r, false, None); // publish
    s.fail_unlink = true;
    for _ in 0..3 {
        s.snap_step(0, &mut r, false, None);
        s.check().unwrap();
    }
    let stuck = (
        s.sh[0].held,
        s.sh[0].files.iter().filter(|f| f.covered).count(),
        s.u_total(),
        s.real(),
    );
    println!("T18.5 unlink en échec : réserve toujours {} ; {} segments couverts conservés ; U_total={} >= réel={}", stuck.0, stuck.1, stuck.2, stuck.3);
    assert!(stuck.0 > 0 && stuck.1 > 0);
    s.fail_unlink = false;
    s.snap_step(0, &mut r, false, None);
    s.check().unwrap();
    println!(
        "T18.5 unlink réussi : réserve {} libérée, p={} = réel={}",
        s.sh[0].held,
        s.sh[0].p,
        s.real()
    );
    assert!(s.sh[0].cyc.is_none() && s.sh[0].p == s.real() && s.pool_free == 2_000);
    // the 5 pushes written during the snapshot remain replayable
    s.restart(20_000, &mut r).unwrap();
    assert_eq!(s.sh[0].ready, 25);
}

#[test]
fn t18_6_crash_with_inflight_operations_no_double_credit() {
    let mut r = Rng::new(6);
    let mut s = Sys::new(1, 10_000, 1_000, Bug::None);
    for _ in 0..4 {
        s.push(0);
    }
    s.flush(0, &mut r, false).unwrap();
    s.claim(0);
    s.claim(0);
    s.flush(0, &mut r, false).unwrap();
    s.claim(0); // in flight, never written
    s.push(0);
    let u = s.u_total();
    s.restart(10_000, &mut r).unwrap();
    s.check().unwrap();
    let x = &s.sh[0];
    println!("T18.6 crash : 2 Claim durables + 1 en vol + 1 push en vol ; après recovery claimed={} ready+dead={} ; U {u} -> {} (crédit de lease reconstruit pour 2 jobs seulement, aucun pour le Claim perdu)", x.claimed, x.ready, s.u_total());
    assert_eq!(x.claimed, 0);
    assert_eq!(s.sh[0].o, 0);
    assert!(s.u_total() < u);
}

#[test]
fn t18_7_reduced_cap_recovery_admission_and_maintenance() {
    let mut r = Rng::new(7);
    let mut s = Sys::new(2, 100_000, 3_000, Bug::None);
    for i in 0..2 {
        for _ in 0..15 {
            s.push(i);
            s.flush(i, &mut r, false).unwrap();
        }
    }
    s.claim(0);
    s.flush(0, &mut r, false).unwrap();
    let u0 = s.u_ord();
    s.restart(1_500, &mut r).unwrap();
    let (u1, h) = (s.u_ord(), s.h);
    let snap = s.clone();
    let refused = !s.push(0) && !s.claim(1);
    assert_eq!(s, snap);
    println!("T18.7 L 100000 -> 1500 : U={u0} -> {u1} (> L, hérité h={h}) ; push/claim refusés sans mutation={refused} ; données conservées ready={}", s.sh[0].ready + s.sh[1].ready);
    assert!(refused && u1 > 1_500 && h == u1.max(1_500));
    let mut steps = 0;
    while !s.push(0) && steps < 200 {
        s.burst(&mut r, false);
        s.check().unwrap();
        s.ratchet();
        steps += 1;
    }
    println!("T18.7 maintenance (snapshots) : après {steps} pas, U={} <= L={}, hérité h={} ; admission rétablie", s.u_ord(), s.l, s.h);
    assert!(s.u_ord() <= s.l && s.h == s.l);
}

#[test]
fn t18_8_four_shards_atomic_maintenance_reserve() {
    for (bug, label) in [
        (Bug::None, "atomique"),
        (Bug::NonAtomicPool, "NÉGATIF lecture périmée"),
    ] {
        let mut r = Rng::new(8);
        let mut s = Sys::new(4, 100_000, 1_000, bug);
        for i in 0..4 {
            for _ in 0..12 {
                s.push(i);
                s.flush(i, &mut r, false).unwrap();
            }
        }
        s.burst(&mut r, false);
        let begun = s.sh.iter().filter(|x| x.cyc.is_some()).count();
        let res = s.check();
        println!(
            "T18.8 {label} : {begun}/4 shards démarrent, réservé {} pour {} -> {}",
            s.held(),
            s.pool_cap,
            match &res {
                Ok(_) => "OK".to_string(),
                Err(e) => format!("VIOLATION détectée : {e}"),
            }
        );
        if bug == Bug::None {
            assert!(res.is_ok() && begun == 2);
        } else {
            assert!(res.is_err());
        }
    }
}

#[test]
fn t18_9_failed_publish_and_failed_unlink_keep_capacity() {
    let mut r = Rng::new(9);
    let mut s = Sys::new(1, 20_000, 2_000, Bug::None);
    for _ in 0..15 {
        s.push(0);
        s.flush(0, &mut r, false).unwrap();
    }
    let (u0, real0) = (s.u_total(), s.real());
    s.fail_publish = true;
    s.snap_step(0, &mut r, false, None);
    s.check().unwrap();
    let (held_mid, cyc) = (s.sh[0].held, s.sh[0].cyc.is_some());
    s.snap_step(0, &mut r, false, None);
    s.check().unwrap();
    println!("T18.9 publish échoué : cycle={cyc} réserve en cours={held_mid} ; après : réserve {} rendue, U {u0} -> {}, réel {real0} -> {} (rien ne subsiste)", s.sh[0].held, s.u_total(), s.real());
    assert!(s.sh[0].cyc.is_none() && s.sh[0].held == 0 && s.pool_free == 2_000);
    assert_eq!((s.u_total(), s.real()), (u0, real0));
    s.fail_publish = false;
    s.fail_unlink = true;
    for _ in 0..6 {
        s.snap_step(0, &mut r, false, None);
        s.check().unwrap();
    }
    println!("T18.9 unlink échoué en continu : cycle toujours ouvert, réserve {} conservée, p={} (anciens fichiers comptés), U={} >= réel={}", s.sh[0].held, s.sh[0].p, s.u_total(), s.real());
    assert!(s.sh[0].cyc.is_some() && s.sh[0].held > 0);
    s.fail_unlink = false;
    s.settle(&mut r).unwrap();
    println!(
        "T18.9 unlink rétabli : réserve libérée, p={} = réel={}",
        s.sh[0].p,
        s.real()
    );
    assert_eq!(s.sh[0].p, s.real());
}

/// After maintenance alone (no fault), can we get back under L with room for a claim? Always terminates (bounded).
fn resorbable(s: &Sys) -> (bool, usize) {
    let mut c = s.clone();
    c.bug = Bug::None;
    let mut r = Rng::new(0);
    let need_claim = CLAIM + MARGIN + 60;
    for it in 0..100 {
        let before = c.clone();
        c.burst(&mut r, false);
        c.flush_all(&mut r).unwrap();
        if c.u_total() + need_claim <= c.l {
            return (true, it);
        }
        if c == before {
            return (false, it);
        }
    }
    (false, 100)
}

#[test]
fn t18_10_administrative_saturation_detected_without_looping() {
    let mut r = Rng::new(10);
    let build = |l: u64, pool: u64| {
        let mut s = Sys::new(1, 100_000, pool, Bug::None);
        for _ in 0..30 {
            s.push(0);
            s.flush(0, &mut Rng::new(1), false).unwrap();
        }
        s.restart(l, &mut Rng::new(2)).unwrap();
        s
    };
    let a = build(1_700, 3_000);
    let b = build(1_000, 3_000);
    let c = build(1_700, 100);
    let (ra, ia) = resorbable(&a);
    let (rb, ib) = resorbable(&b);
    let (rc, ic) = resorbable(&c);
    println!("T18.10 L=1700 (état vivant 1200) : résorbable={ra} en {ia} pas ; L=1000 < état vivant : résorbable={rb} (administratif, arrêt en {ib} pas) ; réserve 100 < besoin : résorbable={rc} (arrêt en {ic} pas)");
    assert!(ra && !rb && !rc);
    assert!(ib < 100 && ic < 100);
    let _ = &mut r;
}

// ---------- random campaigns and negative controls ----------

#[test]
fn t18_campaign_nominal() {
    let (mut adm, mut refu, mut snaps) = (0, 0, 0);
    for seed in 0..20 {
        let (st, s) = campaign(seed, 20_000, false, Bug::None, 4)
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let s = quiesce(s, seed).unwrap_or_else(|e| panic!("seed {seed} quiescence: {e}"));
        let claimed: u64 = s.sh.iter().map(|x| x.claimed).sum();
        let u = s.u_total();
        let p: u64 = s.sh.iter().map(|x| x.p).sum();
        assert_eq!(u, p + s.sh.iter().map(|x| x.o).sum::<u64>());
        if claimed > 0 {
            assert!(u > p, "quiescence avec Claimed : U = P + O > P");
        }
        adm += st.admitted;
        refu += st.refused;
        snaps += s.n_snap;
    }
    println!("T18 nominal : 20 graines x 20000 pas, 4 shards : {adm} opérations admises, {refu} refus (sans mutation), {snaps} snapshots publiés, 0 violation ; quiescence U = P + O (U = P seulement sans Claimed)");
}

#[test]
fn t18_campaign_faults() {
    let (mut part, mut sync, mut ul, mut rs, mut rr, mut snaps) = (0, 0, 0, 0, 0, 0);
    for seed in 100..130 {
        let (_, s) = campaign(seed, 20_000, true, Bug::None, 4)
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        part += s.n_partial;
        sync += s.n_sync;
        ul += s.n_unlink_fail;
        rs += s.n_restart;
        rr += s.n_rec_rot;
        snaps += s.n_snap;
        quiesce(s, seed).unwrap_or_else(|e| panic!("seed {seed} quiescence: {e}"));
    }
    println!("T18 fautes : 30 graines x 20000 pas : {part} écritures partielles, {sync} échecs de sync, {ul} unlink en échec, {rs} redémarrages dont {rr} rotations de recovery, {snaps} snapshots, 0 violation");
    assert!(part > 0 && sync > 0 && ul > 0 && rs > 0 && rr > 0);
}

#[test]
fn t18_negative_controls() {
    for bug in [
        Bug::DoubleRelease,
        Bug::LeaseShort,
        Bug::NoMargin,
        Bug::ReleaseOnPublish,
        Bug::ReleaseOnPartial,
    ] {
        let mut found = None;
        for seed in 0..40 {
            if let Err(e) = campaign(seed, 5_000, true, bug, 4) {
                found = Some((seed, e));
                break;
            }
        }
        match &found {
            Some((seed, e)) => println!("T18 négatif {bug:?} : détecté (graine {seed}) : {e}"),
            None => println!("T18 négatif {bug:?} : NON détecté"),
        }
        assert!(found.is_some(), "{bug:?} doit être détecté");
    }
}
