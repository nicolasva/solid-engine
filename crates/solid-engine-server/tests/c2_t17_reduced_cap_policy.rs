//! E9-H3 C2-T17: progression policies when the engine restarts with U = P + O > L (standalone model, engine unchanged).
//! Units: push 95 B in the WAL; live state of a job in a snapshot: 40 B; claim 60 + lease credit 52; ack 44 taken from the credit.
//! A snapshot writes the new state BEFORE deleting the old one (transient peak = P + S), then P = S.
//! `cargo test --release -p solid-engine-server --test c2_t17_reduced_cap_policy -- --nocapture --test-threads=1`

const SNAP_JOB: u64 = 40;
const CLAIM: u64 = 112; // 60 written + 52 credit
const SNAP_FAILS: u8 = 1;
const UNLINK_FAILS: u8 = 2;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Policy {
    Strict,              // no reserve: snapshot subject to U + S <= L
    StrictMaint(u64),    // maintenance reserve M: snapshot admitted if U + S <= L + M
    Emergency(u64, u64), // maintenance M + overrun budget B for claims (consumed, never refunded)
}

#[derive(Clone, Debug)]
struct Eng {
    l: u64,
    wal: u64,  // WAL bytes + old snapshots present
    snap: u64, // bytes of the last snapshot
    o: u64,
    ready: u64,
    claimed: u64,
    done: u64,
    budget_used: u64,
    pol: Policy,
}

impl Eng {
    fn p(&self) -> u64 {
        self.wal + self.snap
    }
    fn u(&self) -> u64 {
        self.p() + self.o
    }
    fn maint(&self) -> u64 {
        match self.pol {
            Policy::Strict => 0,
            Policy::StrictMaint(m) | Policy::Emergency(m, _) => m,
        }
    }
    fn claim(&mut self) -> bool {
        if self.ready == 0 {
            return false;
        }
        let over_ok = match self.pol {
            Policy::Emergency(_, b) => self.budget_used + CLAIM <= b,
            _ => false,
        };
        if self.u() + CLAIM > self.l {
            if !over_ok {
                return false;
            }
            self.budget_used += CLAIM;
        }
        self.ready -= 1;
        self.claimed += 1;
        self.wal += 60;
        self.o += 52;
        true
    }
    fn ack(&mut self) -> bool {
        if self.claimed == 0 {
            return false;
        }
        self.claimed -= 1;
        self.o -= 52;
        self.wal += 44;
        self.done += 1;
        true
    }
    fn snapshot(&mut self, faults: u8) -> bool {
        let s = (self.ready + self.claimed) * SNAP_JOB;
        if self.wal + self.snap <= s || self.u() + s > self.l + self.maint() {
            return false;
        }
        if faults & SNAP_FAILS != 0 {
            return false; // snapshot not published: nothing is released
        }
        if faults & UNLINK_FAILS != 0 {
            self.snap = s; // old WAL not deleted: still counted in P
            return false;
        }
        self.wal = 0;
        self.snap = s;
        true
    }
    fn run(&mut self, faults: u8) {
        loop {
            let a = self.snapshot(faults);
            let b = self.claim();
            let c = self.ack();
            if !(a | b | c) {
                return;
            }
        }
    }
}

fn start(l: u64, jobs: u64, pol: Policy) -> Eng {
    // WAL = pushes + 40 % obsolete history; U = P > L at startup.
    Eng {
        l,
        wal: jobs * 95 + jobs * 60,
        snap: 0,
        o: 0,
        ready: jobs,
        claimed: 0,
        done: 0,
        budget_used: 0,
        pol,
    }
}

#[test]
fn t17_policies_after_reduced_cap() {
    let jobs = 10u64;
    let live = jobs * SNAP_JOB; // 400: live state after snapshot
    let l = 800; // < starting P (1550), > live state
    println!(
        "T17 départ : P={} > L={l}, état vivant (snapshot)={live}",
        start(l, jobs, Policy::Strict).p()
    );

    let mut s = start(l, jobs, Policy::Strict);
    s.run(0);
    println!("T17-1 Strict sans réserve : {} jobs faits, {} Ready bloqués (snapshot refusé : U+S={} > L)", s.done, s.ready, 1550 + live);
    assert!(
        s.ready == jobs && s.done == 0,
        "interblocage résorbable seulement par l'administrateur"
    );

    let mut w = start(l, jobs, Policy::StrictMaint(live));
    w.run(0);
    println!("T17-2a réserve = taille du snapshot ({live}) : {} jobs faits : INSUFFISANTE, le pic transitoire est P+S-L = {}", w.done, 1550 + live - l);
    assert_eq!(
        w.done, 0,
        "la réserve doit couvrir le pic transitoire, pas seulement S"
    );

    let need = 1550 + live - l;
    let mut m = start(l, jobs, Policy::StrictMaint(need));
    m.run(0);
    println!("T17-2 Strict + réserve maintenance {need} : {} jobs faits, {} Ready, U final={} <= L, dépassement consommé 0", m.done, m.ready, m.u());
    assert!(m.ready == 0 && m.done == jobs);
    assert!(
        m.u() <= m.l,
        "le snapshot ramène U sous L : dépassement résorbable sans budget d'urgence"
    );

    let mut e = start(l, jobs, Policy::Emergency(0, 3 * CLAIM));
    e.run(0);
    println!("T17-3 Urgence B={} sans maintenance : {} jobs faits, {} Ready, budget consommé {}/{}, U={}", 3 * CLAIM, e.done, e.ready, e.budget_used, 3 * CLAIM, e.u());
    assert_eq!(
        e.done, 3,
        "le budget est borné : progression partielle, jamais illimitée"
    );
    assert!(e.u() > e.l);

    let mut r = start(l, jobs, Policy::Strict);
    r.run(0);
    r.l = 2_000;
    r.run(0);
    println!(
        "T17-4 Strict puis plafond relevé à 2000 : {} jobs faits, {} Ready",
        r.done, r.ready
    );
    assert_eq!(r.ready, 0);
}

#[test]
fn t17_faults_snapshot_and_unlink() {
    let jobs = 10;
    let mut f = start(800, jobs, Policy::StrictMaint(1150));
    f.run(SNAP_FAILS);
    println!("T17-5 snapshot échoue (réserve présente) : {} jobs faits, U={} > L=800 : réserve inutile, intervention nécessaire", f.done, f.u());
    assert_eq!(f.done, 0);
    f.run(0);
    assert_eq!(f.done, jobs, "reprise dès qu'un snapshot réussit");

    let mut g = start(800, jobs, Policy::StrictMaint(1150));
    g.run(UNLINK_FAILS);
    println!(
        "T17-6 unlink raté : P={} (ancien WAL toujours compté), {} jobs faits",
        g.p(),
        g.done
    );
    assert_eq!(g.done, 0);
    assert!(g.p() >= 1550, "les octets non supprimés restent comptés");
}

#[test]
fn t17_live_state_above_cap_is_administrative() {
    let jobs = 10;
    let mut a = start(300, jobs, Policy::StrictMaint(10_000));
    a.run(0);
    println!("T17-7 L=300 < état vivant 400 (réserve large) : {} jobs faits, {} Ready, U={} > L : non résorbable sans relever L", a.done, a.ready, a.u());
    assert_eq!(a.done, 0);
    assert!(a.u() > a.l);
}

/// Global maintenance reserve shared by N shards recovering in parallel.
struct Reserve {
    free: u64,
}
impl Reserve {
    fn take_atomic(&mut self, n: u64) -> bool {
        if self.free >= n {
            self.free -= n;
            true
        } else {
            false
        }
    }
}

#[test]
fn t17_shared_maintenance_reserve_multi_shard() {
    let (shards, need, total) = (4u64, 400u64, 1_000u64);
    // Atomic: each shard reserves before writing; 2 shards get the reserve, 2 wait.
    let mut r = Reserve { free: total };
    let granted = (0..shards).filter(|_| r.take_atomic(need)).count() as u64;
    println!("T17-8 réserve {total} partagée, besoin {need}/shard, {shards} shards : atomique -> {granted} servis, réservé {} <= {total}", granted * need);
    assert_eq!(granted, 2);
    assert!(granted * need <= total);

    // Negative control: each reads "free" before the others decrement.
    let seen = total;
    let naive = (0..shards).filter(|_| seen >= need).count() as u64;
    println!("T17-8 négatif (lecture non atomique) : {naive} shards servis, {} o engagés > {total} : détecté", naive * need);
    assert!(
        naive * need > total,
        "le contrôle négatif doit violer la réserve"
    );
}
