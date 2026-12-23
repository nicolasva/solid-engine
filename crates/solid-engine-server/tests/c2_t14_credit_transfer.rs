//! E9-H3 C2-T14: independent model of WAL credit ownership transfer (no engine code used).
//! Each credit has ONE owner at a time: Admitted (R) -> InLog -> InFlight -> InWriter (W) -> Physical (P),
//! or Frozen (immobilized: unknown I/O result) until `reconcile`. Each credit carries an `allow` margin of 8 bytes (rotation
//! header): rotation consumes it (W -> P), the rest is returned to the writer; a permanent per-shard reserve is not enough.
//! Invariants checked at every step: U <= L and U >= actual physical file size (accounting dominates reality).
//! Negative controls: each `Bug` must be detected.
//! `cargo test --release -p solid-engine-server --test c2_t14_credit_transfer -- --nocapture --test-threads=1`

const HDR: u64 = 8;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Own {
    Admitted,
    InLog,
    InFlight,
    InWriter,
    Physical,
    Frozen,
    Released,
}

#[derive(Debug, PartialEq)]
enum Err {
    Overloaded,
    ShardFailed,
    BadTransfer(&'static str),
    Violation(String),
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Bug {
    None,
    ReleaseOnPartial,
    ReleaseOnSyncFail,
    NoRotationFunding,
    EarlySegmentRemoval,
}

#[derive(Clone, Debug)]
struct Res {
    shard: usize,
    bytes: u64,
    allow: u64,
    own: Own,
    seq: u64,
    seg: u64,
}

#[derive(Clone, Debug)]
struct Seg {
    first: u64,
    size: u64,
    acct: u64,
}

#[derive(Default)]
struct Sh {
    segs: Vec<Seg>,
    next_seq: u64,
    failed: bool,
    wfail: bool,
    snap: u64,
}

enum Write {
    Full,
    Partial { complete: usize, torn: u64 },
    Nothing,
}

struct M {
    l: u64,
    hard: u64,
    bug: Bug,
    res: Vec<Res>,
    sh: Vec<Sh>,
}

impl M {
    fn new(l: u64, shards: usize, hard: u64, bug: Bug) -> M {
        let mut m = M {
            l,
            hard,
            bug,
            res: vec![],
            sh: (0..shards)
                .map(|_| Sh {
                    next_seq: 1,
                    ..Sh::default()
                })
                .collect(),
        };
        for s in &mut m.sh {
            s.segs.push(Seg {
                first: 1,
                size: HDR,
                acct: HDR,
            });
        }
        m
    }

    fn used(&self) -> u64 {
        let w: u64 = self
            .res
            .iter()
            .filter(|r| !matches!(r.own, Own::Released | Own::Physical))
            .map(|r| r.bytes + r.allow)
            .sum();
        let p: u64 = self.sh.iter().flat_map(|s| &s.segs).map(|g| g.acct).sum();
        w + p
    }

    fn phys(&self) -> u64 {
        self.sh.iter().flat_map(|s| &s.segs).map(|g| g.size).sum()
    }

    fn check(&self) -> Result<(), Err> {
        let (u, p) = (self.used(), self.phys());
        if u > self.l {
            return Err(Err::Violation(format!("U={u} > L={}", self.l)));
        }
        if u < p {
            return Err(Err::Violation(format!("U={u} < physique={p}")));
        }
        Ok(())
    }

    fn admit(&mut self, shard: usize, bytes: u64) -> Result<usize, Err> {
        if self.sh[shard].failed {
            return Err(Err::ShardFailed);
        }
        let allow = if self.bug == Bug::NoRotationFunding {
            0
        } else {
            HDR
        };
        if self.used() + bytes + allow > self.l {
            return Err(Err::Overloaded);
        }
        self.res.push(Res {
            shard,
            bytes,
            allow,
            own: Own::Admitted,
            seq: 0,
            seg: 0,
        });
        Ok(self.res.len() - 1)
    }

    fn step(&mut self, id: usize, from: Own, to: Own) -> Result<(), Err> {
        if self.res[id].own != from {
            return Err(Err::BadTransfer(
                "propriétaire inattendu (double transfert ou crédit perdu)",
            ));
        }
        self.res[id].own = to;
        Ok(())
    }

    fn cancel(&mut self, id: usize) -> Result<(), Err> {
        self.step(id, Own::Admitted, Own::Released)
    }

    fn commit(&mut self, id: usize) -> Result<(), Err> {
        self.step(id, Own::Admitted, Own::InLog)
    }

    /// `take_log`: the records leave the shard. After fail-stop they are discarded: credits frozen, not released.
    fn take_log(&mut self, shard: usize) {
        let failed = self.sh[shard].failed;
        for i in 0..self.res.len() {
            if self.res[i].shard == shard && self.res[i].own == Own::InLog {
                self.res[i].seq = self.sh[shard].next_seq;
                self.sh[shard].next_seq += 1;
                self.res[i].own = if failed { Own::Frozen } else { Own::InFlight };
            }
        }
    }

    fn send(&mut self, shard: usize, ok: bool) {
        for i in 0..self.res.len() {
            if self.res[i].shard == shard && self.res[i].own == Own::InFlight {
                self.res[i].own = if ok { Own::InWriter } else { Own::Frozen };
            }
        }
        if !ok {
            self.sh[shard].failed = true;
        }
    }

    fn batch(&self, shard: usize) -> Vec<usize> {
        let mut b: Vec<usize> = (0..self.res.len())
            .filter(|&i| self.res[i].shard == shard && self.res[i].own == Own::InWriter)
            .collect();
        b.sort_by_key(|&i| self.res[i].seq);
        b
    }

    /// Writer thread: safety rotation (funded by the reserve), then write according to `outcome`.
    fn write(&mut self, shard: usize, outcome: Write) {
        let b = self.batch(shard);
        if b.is_empty() {
            return;
        }
        if self.sh[shard].wfail {
            for &i in &b {
                self.res[i].own = Own::Frozen;
            }
            return;
        }
        let len: u64 = b.iter().map(|&i| self.res[i].bytes).sum();
        let (last_size, first_seq) = (self.sh[shard].segs.last().unwrap().size, self.res[b[0]].seq);
        if last_size > HDR && last_size + len > self.hard {
            self.sh[shard].segs.push(Seg {
                first: first_seq,
                size: HDR,
                acct: 0,
            });
            let first = &mut self.res[b[0]];
            let funded = first.allow.min(HDR);
            first.allow -= funded;
            self.sh[shard].segs.last_mut().unwrap().acct = funded;
        }
        let seg = self.sh[shard].segs.last().unwrap().first;
        let g = self.sh[shard].segs.last_mut().unwrap();
        match outcome {
            Write::Full => {
                g.size += len;
                g.acct += len;
                for &i in &b {
                    self.res[i].own = Own::Physical;
                    self.res[i].allow = 0;
                    self.res[i].seg = seg;
                }
            }
            Write::Partial { complete, torn } => {
                let done: u64 = b.iter().take(complete).map(|&i| self.res[i].bytes).sum();
                g.size += done + torn;
                g.acct += done;
                for (k, &i) in b.iter().enumerate() {
                    if k < complete {
                        self.res[i].own = Own::Physical;
                        self.res[i].allow = 0;
                        self.res[i].seg = seg;
                    } else {
                        self.res[i].own = if self.bug == Bug::ReleaseOnPartial {
                            Own::Released
                        } else {
                            Own::Frozen
                        };
                    }
                }
                self.sh[shard].wfail = true;
            }
            Write::Nothing => {
                for &i in &b {
                    self.res[i].own = if self.bug == Bug::ReleaseOnPartial {
                        Own::Released
                    } else {
                        Own::Frozen
                    };
                }
                self.sh[shard].wfail = true;
            }
        }
    }

    /// `sync_data` failed: the bytes may be on disk. Physical credits are never released.
    fn sync_fail(&mut self, shard: usize) {
        if self.bug == Bug::ReleaseOnSyncFail {
            for i in 0..self.res.len() {
                if self.res[i].shard == shard && self.res[i].own == Own::Physical {
                    self.res[i].own = Own::Released;
                    let seg = self.res[i].seg;
                    if let Some(g) = self.sh[shard].segs.iter_mut().find(|g| g.first == seg) {
                        g.acct -= self.res[i].bytes;
                    }
                }
            }
        }
        self.sh[shard].wfail = true;
    }

    fn notice(&mut self, shard: usize) {
        if self.sh[shard].wfail {
            self.sh[shard].failed = true;
        }
    }

    /// Recovery: incomplete records are absent from the WAL; partial bytes remain counted (conservative).
    fn reconcile(&mut self, shard: usize) {
        for r in self.res.iter_mut().filter(|r| r.shard == shard) {
            if matches!(
                r.own,
                Own::Frozen | Own::Admitted | Own::InLog | Own::InFlight | Own::InWriter
            ) {
                r.own = Own::Released;
            }
        }
        let s = &mut self.sh[shard];
        for g in &mut s.segs {
            g.acct = g.size;
        }
        s.failed = false;
        s.wfail = false;
    }

    fn snapshot_durable(&mut self, shard: usize, seq: u64) {
        self.sh[shard].snap = seq;
    }

    /// Removes the oldest segment covered by the durable snapshot. `unlink_ok = false`: the failure releases nothing.
    fn remove_segment(&mut self, shard: usize, unlink_ok: bool) -> Result<bool, Err> {
        let s = &self.sh[shard];
        if s.segs.len() < 2 {
            return Ok(false);
        }
        let covered = s.segs[1].first <= s.snap + 1;
        if !covered && self.bug != Bug::EarlySegmentRemoval {
            return Ok(false);
        }
        if !unlink_ok {
            return Ok(false);
        }
        let g = self.sh[shard].segs.remove(0);
        for r in self
            .res
            .iter_mut()
            .filter(|r| r.shard == shard && r.own == Own::Physical && r.seg == g.first)
        {
            r.own = Own::Released;
        }
        // A segment removed before the snapshot makes the WAL unrecoverable: detected here.
        if g.first > self.sh[shard].snap + 1
            || self.sh[shard].segs[0].first > self.sh[shard].snap + 1
        {
            return Err(Err::Violation(format!(
                "segment {} retiré avant snapshot durable (snap={})",
                g.first, self.sh[shard].snap
            )));
        }
        Ok(true)
    }
}

struct Lcg(u64);
impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

const SIZES: [u64; 4] = [95, 60, 52, 44];

/// Random driver; `faults` enables partial writes, send/sync/unlink failures followed by a reconcile.
fn drive(bug: Bug, faults: bool, steps: usize, seed: u64) -> Result<M, Err> {
    let shards = 3;
    let mut m = M::new(6_000, shards, 700, bug);
    let mut rng = Lcg(seed);
    let mut open: Vec<usize> = vec![];
    for _ in 0..steps {
        let sh = rng.next(shards as u64) as usize;
        match rng.next(10) {
            0..=3 => match m.admit(sh, SIZES[rng.next(4) as usize]) {
                Ok(id) => open.push(id),
                Err(Err::Overloaded | Err::ShardFailed) => {}
                Err(e) => return Err(e),
            },
            4 => {
                if let Some(id) = open.pop() {
                    if m.res[id].own == Own::Admitted {
                        if rng.next(4) == 0 {
                            m.cancel(id)?;
                        } else {
                            m.commit(id)?;
                        }
                    }
                }
            }
            5 => {
                for id in std::mem::take(&mut open) {
                    if m.res[id].own == Own::Admitted {
                        m.commit(id)?;
                    }
                }
                m.take_log(sh);
                m.send(sh, !(faults && rng.next(40) == 0));
            }
            6 | 7 => {
                let n = m.batch(sh).len();
                let out = match (faults, rng.next(30)) {
                    (true, 0) if n > 0 => Write::Partial {
                        complete: rng.next(n as u64) as usize,
                        torn: 1 + rng.next(30),
                    },
                    (true, 1) => Write::Nothing,
                    _ => Write::Full,
                };
                m.write(sh, out);
                if faults && rng.next(40) == 0 {
                    m.sync_fail(sh);
                }
            }
            8 => {
                let top = m.sh[sh].next_seq.saturating_sub(1);
                m.snapshot_durable(sh, top.saturating_sub(rng.next(5)));
                m.remove_segment(sh, !(faults && rng.next(5) == 0))?;
            }
            _ => {
                m.notice(sh);
                if m.sh[sh].failed && rng.next(3) == 0 {
                    open.retain(|&i| m.res[i].shard != sh);
                    m.reconcile(sh);
                }
            }
        }
        m.check()?;
    }
    Ok(m)
}

#[test]
fn t14_1_nominal_lifecycle_unique_owner_and_dominance() {
    let mut worst = (0u64, 0u64);
    for seed in 1..=20 {
        let mut m =
            drive(Bug::None, false, 20_000, seed).unwrap_or_else(|e| panic!("seed {seed} : {e:?}"));
        // Quiescence: everything is written; U = P + reserves, and P = physical exactly.
        for sh in 0..3 {
            let open: Vec<usize> = (0..m.res.len())
                .filter(|&i| m.res[i].shard == sh && m.res[i].own == Own::Admitted)
                .collect();
            for id in open {
                m.commit(id).unwrap();
            }
            m.take_log(sh);
            m.send(sh, true);
            m.write(sh, Write::Full);
        }
        assert_eq!(
            m.used(),
            m.phys(),
            "seed {seed} : à la quiescence U doit valoir exactement la taille physique"
        );
        worst = (worst.0.max(m.used()), m.l);
    }
    println!("T14-1 20 graines x 20000 pas, 3 shards, rotation dure à 700 o : 0 violation ; à la quiescence U = physique exactement ; U max={} / L={}", worst.0, worst.1);
}

#[test]
fn t14_2_faults_keep_dominance_and_credits_frozen_until_reconcile() {
    for seed in 1..=30 {
        drive(Bug::None, true, 20_000, seed).unwrap_or_else(|e| panic!("seed {seed} : {e:?}"));
    }
    println!("T14-2 30 graines x 20000 pas avec écritures partielles, échecs d'envoi, sync, unlink : 0 violation");
}

#[test]
fn t14_3_partial_write_deterministic() {
    let mut m = M::new(1_000, 1, 10_000, Bug::None);
    let ids: Vec<usize> = (0..4).map(|_| m.admit(0, 95).unwrap()).collect();
    ids.iter().for_each(|&i| m.commit(i).unwrap());
    m.take_log(0);
    m.send(0, true);
    m.write(
        0,
        Write::Partial {
            complete: 1,
            torn: 40,
        },
    );
    let frozen = m.res.iter().filter(|r| r.own == Own::Frozen).count();
    println!("T14-3 écriture partielle : 1 record complet + 40 o torn ; gelés={frozen} ; U={} physique={}", m.used(), m.phys());
    assert_eq!(frozen, 3);
    assert!(m.used() >= m.phys());
    m.check().unwrap();
    // No new admission while the shard is failed; no release before reconcile.
    m.notice(0);
    assert_eq!(m.admit(0, 44), Err(Err::ShardFailed));
    let before = m.used();
    m.reconcile(0);
    println!(
        "T14-3 reconcile : U {before} -> {} (physique={})",
        m.used(),
        m.phys()
    );
    m.check().unwrap();
    assert_eq!(m.res.iter().filter(|r| r.own == Own::Frozen).count(), 0);
}

#[test]
fn t14_4_double_transfer_and_lost_credit_are_detected() {
    let mut m = M::new(1_000, 1, 10_000, Bug::None);
    let id = m.admit(0, 95).unwrap();
    m.commit(id).unwrap();
    assert!(
        matches!(m.commit(id), Err(Err::BadTransfer(_))),
        "double commit"
    );
    m.cancel(id).unwrap_err();
    let id2 = m.admit(0, 60).unwrap();
    m.cancel(id2).unwrap();
    assert!(
        matches!(m.cancel(id2), Err(Err::BadTransfer(_))),
        "double libération"
    );
    println!("T14-4 double commit, annulation après commit, double libération : tous refusés");
}

#[test]
fn t14_5_negative_controls_each_bug_is_detected() {
    let cases = [
        (
            Bug::ReleaseOnPartial,
            true,
            "libération sur écriture partielle",
        ),
        (
            Bug::ReleaseOnSyncFail,
            true,
            "libération des octets Physical sur échec de sync",
        ),
        (
            Bug::NoRotationFunding,
            false,
            "rotation sans financement de l'en-tête de 8 o",
        ),
        (
            Bug::EarlySegmentRemoval,
            false,
            "segment retiré avant snapshot durable",
        ),
    ];
    for (bug, faults, label) in cases {
        let found =
            (1..=40).find_map(|seed| drive(bug, faults, 20_000, seed).err().map(|e| (seed, e)));
        println!(
            "T14-5 {label} : {:?}",
            found
                .as_ref()
                .map(|(s, e)| format!("détecté (graine {s}) : {e:?}"))
        );
        assert!(found.is_some(), "{label} : non détecté par le modèle");
    }
}
