//! E9-H3 C2 T-conc: standalone prototype of the P/W/O accounting (no engine code used or modified).
//! Model: `total = P + W + O` (CAS at admission); transfers between components that never touch `total`;
//! destination incremented BEFORE the source is decremented; physical release only after successful deletion, exactly once.
//! `cargo test --release -p solid-engine-server --test c2_tconc_accounting -- --nocapture --test-threads=1`
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Class {
    Admission = 0,
    Progress = 1,
    Emergency = 2,
}

fn sub(a: &AtomicU64, n: u64, what: &str) {
    if let Err(v) = a.try_update(SeqCst, SeqCst, |v| v.checked_sub(n)) {
        panic!("sous-dépassement {what}: {v} - {n}");
    }
}

struct Budget {
    total: AtomicU64,
    p: AtomicU64,
    w: AtomicU64,
    o: AtomicU64,
    lim: [u64; 3],
    peak: [AtomicU64; 3],
    abandoned: AtomicU64,
    refused: AtomicU64,
    overruns: AtomicU64,
}

struct Segment {
    size: u64,
    removed: AtomicBool,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum St {
    Reserved,
    Committed,
    Written,
    Failed,
}

#[derive(Clone, Copy, PartialEq)]
enum Origin {
    Fresh,
    Obligation,
}

struct Token {
    b: Arc<Budget>,
    n: u64,
    st: St,
    origin: Origin,
    persisted: u64,
}

impl Budget {
    fn new(lim: [u64; 3]) -> Arc<Budget> {
        Arc::new(Budget {
            total: 0.into(),
            p: 0.into(),
            w: 0.into(),
            o: 0.into(),
            lim,
            peak: [0.into(), 0.into(), 0.into()],
            abandoned: 0.into(),
            refused: 0.into(),
            overruns: 0.into(),
        })
    }

    /// Admission linearization point: a CAS on `total`. A refusal modifies no byte counter.
    fn reserve_raw(&self, class: Class, n: u64) -> bool {
        let lim = self.lim[class as usize];
        let mut cur = self.total.load(SeqCst);
        loop {
            let new = cur + n;
            if new > lim {
                self.refused.fetch_add(1, SeqCst);
                return false;
            }
            match self.total.compare_exchange_weak(cur, new, SeqCst, SeqCst) {
                Ok(_) => {
                    self.peak[class as usize].fetch_max(new, SeqCst);
                    return true;
                }
                Err(x) => cur = x,
            }
        }
    }

    fn reserve(self: &Arc<Self>, class: Class, n: u64) -> Option<Token> {
        if !self.reserve_raw(class, n) {
            return None;
        }
        self.w.fetch_add(n, SeqCst);
        Some(Token {
            b: self.clone(),
            n,
            st: St::Reserved,
            origin: Origin::Fresh,
            persisted: 0,
        })
    }

    fn obligate(&self, class: Class, n: u64) -> bool {
        if !self.reserve_raw(class, n) {
            return false;
        }
        self.o.fetch_add(n, SeqCst);
        true
    }

    /// Demonstrated disappearance of the obligation (job finished).
    fn drop_obligation(&self, n: u64) {
        sub(&self.o, n, "O");
        sub(&self.total, n, "total");
    }

    /// O -> W: the total is unchanged (destination first).
    fn engage(self: &Arc<Self>, n: u64) -> Token {
        self.w.fetch_add(n, SeqCst);
        sub(&self.o, n, "O(engage)");
        Token {
            b: self.clone(),
            n,
            st: St::Reserved,
            origin: Origin::Obligation,
            persisted: 0,
        }
    }

    /// Reconstruction at restart: existing obligations are not subject to admission.
    fn force_obligation(&self, n: u64) {
        self.total.fetch_add(n, SeqCst);
        self.o.fetch_add(n, SeqCst);
    }

    fn delete(&self, seg: &Segment, fs_ok: bool) -> Result<bool, ()> {
        if !fs_ok {
            return Err(()); // remove_file error: no byte returned
        }
        if seg
            .removed
            .compare_exchange(false, true, SeqCst, SeqCst)
            .is_err()
        {
            return Ok(false); // already deleted: never two releases
        }
        sub(&self.p, seg.size, "P");
        sub(&self.total, seg.size, "total(delete)");
        Ok(true)
    }

    fn state(&self) -> &'static str {
        let t = self.total.load(SeqCst);
        if t > self.lim[2] {
            "InsufficientCapacity"
        } else if t > self.lim[1] {
            "Emergency"
        } else if t > self.lim[0] {
            "Hard"
        } else {
            "Normal"
        }
    }

    fn snap(&self) -> (u64, u64, u64, u64) {
        (
            self.total.load(SeqCst),
            self.p.load(SeqCst),
            self.w.load(SeqCst),
            self.o.load(SeqCst),
        )
    }
}

impl Token {
    fn commit(&mut self) {
        assert_eq!(self.st, St::Reserved);
        self.st = St::Committed;
    }

    /// W -> P: P first, then W; the reserved surplus is returned.
    fn written(&mut self, real: u64) -> Result<(), u64> {
        assert_eq!(self.st, St::Committed);
        if real > self.n {
            self.b.overruns.fetch_add(1, SeqCst);
            return Err(real - self.n);
        }
        self.b.p.fetch_add(real, SeqCst);
        sub(&self.b.w, self.n, "W(written)");
        if self.n > real {
            sub(&self.b.total, self.n - real, "total(surplus)");
        }
        self.st = St::Written;
        Ok(())
    }

    /// Partial write then failure: the persisted bytes move into P, the rest stays in W.
    fn fail_partial(&mut self, persisted: u64) {
        assert_eq!(self.st, St::Committed);
        assert!(persisted <= self.n);
        self.b.p.fetch_add(persisted, SeqCst);
        sub(&self.b.w, persisted, "W(partial)");
        self.persisted = persisted;
        self.st = St::Failed;
    }

    fn remaining(&self) -> u64 {
        if self.st == St::Failed {
            self.n - self.persisted
        } else {
            0
        }
    }

    /// Writer stopped (confirmed): only what was never written is returned.
    fn confirm_stopped(&mut self) {
        assert_eq!(self.st, St::Failed);
        let rem = self.n - self.persisted;
        sub(&self.b.w, rem, "W(confirm)");
        sub(&self.b.total, rem, "total(confirm)");
        self.st = St::Written;
    }
}

impl Drop for Token {
    fn drop(&mut self) {
        match self.st {
            St::Reserved => match self.origin {
                Origin::Fresh => {
                    sub(&self.b.w, self.n, "W(cancel)");
                    sub(&self.b.total, self.n, "total(cancel)");
                }
                Origin::Obligation => {
                    // back to credit: destination first, total unchanged
                    self.b.o.fetch_add(self.n, SeqCst);
                    sub(&self.b.w, self.n, "W(cancel->O)");
                }
            },
            St::Committed | St::Failed => {
                self.b.abandoned.fetch_add(1, SeqCst); // bug: nothing is returned
            }
            St::Written => {}
        }
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, m: u64) -> u64 {
        self.next() % m
    }
}

fn quiet(b: &Budget, total: u64, p: u64, w: u64, o: u64, what: &str) {
    assert_eq!(b.snap(), (total, p, w, o), "{what}");
}

// ---------- scenarios ----------

#[test]
fn tc1_reservations_concurrentes_sans_surallocation() {
    let l = 1_000_000u64;
    let mut max_granted = 0;
    for round in 0..300 {
        let b = Budget::new([l, l, l]);
        let bar = Arc::new(Barrier::new(16));
        let hs: Vec<_> = (0..16)
            .map(|t| {
                let (b, bar) = (b.clone(), bar.clone());
                thread::spawn(move || {
                    let mut r = Rng(0x9E37_79B9 + (round * 16 + t) as u64 * 7919);
                    bar.wait();
                    let (mut toks, mut fails, mut minfail) = (vec![], 0, u64::MAX);
                    while fails < 3 {
                        let n = 1 + r.below(5000);
                        match b.reserve(Class::Admission, n) {
                            Some(t) => toks.push(t),
                            None => {
                                fails += 1;
                                minfail = minfail.min(n);
                            }
                        }
                    }
                    (toks, minfail)
                })
            })
            .collect();
        let res: Vec<_> = hs.into_iter().map(|h| h.join().unwrap()).collect();
        let granted: u64 = res.iter().flat_map(|(t, _)| t.iter()).map(|t| t.n).sum();
        assert!(granted <= l, "surallocation {granted} > {l}");
        quiet(&b, granted, 0, granted, 0, "après réservations");
        assert!(
            l - granted < 5000,
            "sous-utilisation anormale : reste {}",
            l - granted
        );
        assert!(b.peak[0].load(SeqCst) <= l);
        max_granted = max_granted.max(granted);
        drop(res); // cancellation before mutation
        quiet(
            &b,
            0,
            0,
            0,
            0,
            "après annulation de toutes les réservations",
        );
    }
    println!("TCONC tc1 300 rondes × 16 threads : 0 surallocation (max accordé {max_granted} ≤ {l}), restitution exacte après annulation");
}

#[test]
fn tc2_refus_ne_modifie_aucun_compteur() {
    let l = 10_000u64;
    let b = Budget::new([l, l, l]);
    let hold = b.reserve(Class::Admission, l - 5).unwrap();
    let before = b.snap();
    let stop = Arc::new(AtomicBool::new(false));
    let obs = {
        let (b, stop) = (b.clone(), stop.clone());
        thread::spawn(move || {
            let (mut n, mut bad) = (0u64, 0u64);
            while !stop.load(SeqCst) {
                n += 1;
                if b.snap() != before {
                    bad += 1;
                }
            }
            (n, bad)
        })
    };
    let hs: Vec<_> = (0..16)
        .map(|_| {
            let b = b.clone();
            thread::spawn(move || {
                let mut refused = 0u64;
                for i in 0..200_000u64 {
                    if b.reserve(Class::Admission, 6 + i % 50).is_none() {
                        refused += 1;
                    }
                }
                refused
            })
        })
        .collect();
    let refused: u64 = hs.into_iter().map(|h| h.join().unwrap()).sum();
    stop.store(true, SeqCst);
    let (samples, bad) = obs.join().unwrap();
    assert_eq!(refused, 16 * 200_000);
    assert_eq!(bad, 0, "un refus a modifié un compteur");
    quiet(&b, l - 5, 0, l - 5, 0, "après refus");
    let last = b.reserve(Class::Admission, 5);
    assert!(
        last.is_some(),
        "la capacité restante exacte doit être accordée"
    );
    drop(last);
    drop(hold);
    quiet(&b, 0, 0, 0, 0, "fin");
    println!("TCONC tc2 {refused} refus concurrents : 0 modification de compteur sur {samples} échantillons de l'observateur ; capacité restante exacte accordée ensuite");
}

#[test]
fn tc3_annulation_avant_mutation_restitution_exacte() {
    let l = 4_000_000u64;
    let b = Budget::new([l, l, l]);
    let hold = b.reserve(Class::Admission, l / 2).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let obs = {
        let (b, stop) = (b.clone(), stop.clone());
        thread::spawn(move || {
            let mut maxt = 0;
            while !stop.load(SeqCst) {
                maxt = maxt.max(b.total.load(SeqCst));
            }
            maxt
        })
    };
    let hs: Vec<_> = (0..16)
        .map(|t| {
            let b = b.clone();
            thread::spawn(move || {
                let mut r = Rng(0xABCD + t * 31);
                for _ in 0..100_000 {
                    let n = 1 + r.below(200_000);
                    drop(b.reserve(Class::Admission, n));
                }
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    stop.store(true, SeqCst);
    let maxt = obs.join().unwrap();
    assert!(maxt <= l);
    quiet(
        &b,
        l / 2,
        0,
        l / 2,
        0,
        "après 1,6 M réservations/annulations",
    );
    drop(hold);
    quiet(&b, 0, 0, 0, 0, "fin");
    println!(
        "TCONC tc3 1,6 M réserver+annuler : restitution exacte, total max observé {maxt} ≤ {l}"
    );
}

#[test]
fn tc4_cycle_de_vie_des_etats() {
    let b = Budget::new([1000, 1000, 1000]);
    let mut t = b.reserve(Class::Admission, 100).unwrap();
    quiet(&b, 100, 0, 100, 0, "Reserved");
    t.commit();
    quiet(&b, 100, 0, 100, 0, "Committed");
    t.written(100).unwrap();
    quiet(&b, 100, 100, 0, 0, "Written (réel = réservé)");
    drop(t);
    quiet(&b, 100, 100, 0, 0, "Drop d'un Written ne libère rien");
    let mut t = b.reserve(Class::Admission, 100).unwrap();
    t.commit();
    t.written(60).unwrap();
    quiet(
        &b,
        160,
        160,
        0,
        0,
        "Written (réel < réservé : surplus restitué)",
    );
    // overrun: actual > reserved -> conversion refused, counters unchanged
    let mut t = b.reserve(Class::Admission, 50).unwrap();
    t.commit();
    assert_eq!(t.written(70), Err(20));
    quiet(&b, 210, 160, 50, 0, "dépassement : conversion refusée");
    assert_eq!(b.overruns.load(SeqCst), 1);
    t.written(50).unwrap();
    quiet(&b, 210, 210, 0, 0, "Written après régularisation");
    // abandonment of a Committed: detected, nothing is returned
    let mut t = b.reserve(Class::Admission, 30).unwrap();
    t.commit();
    drop(t);
    assert_eq!(b.abandoned.load(SeqCst), 1);
    quiet(
        &b,
        240,
        210,
        30,
        0,
        "Committed abandonné : rien rendu, bug signalé",
    );
    println!("TCONC tc4 Reserved→Committed→Written : comptes exacts à chaque étape ; Drop(Reserved) rend ; Drop(Committed) = bug détecté, rien rendu ; dépassement refusé sans modifier les compteurs");
}

#[test]
fn tc5_conversion_o_vers_w_total_inchange() {
    let b = Budget::new([u64::MAX / 4; 3]);
    let per = 1000u64;
    let n_tok = 16 * 2000u64;
    for _ in 0..n_tok {
        assert!(b.obligate(Class::Progress, per));
    }
    let total0 = b.total.load(SeqCst);
    assert_eq!(total0, n_tok * per);
    let stop = Arc::new(AtomicBool::new(false));
    let obs = {
        let (b, stop) = (b.clone(), stop.clone());
        thread::spawn(move || {
            let (mut n, mut bad) = (0u64, 0u64);
            while !stop.load(SeqCst) {
                n += 1;
                if b.total.load(SeqCst) != total0 {
                    bad += 1;
                }
            }
            (n, bad)
        })
    };
    let hs: Vec<_> = (0..16)
        .map(|t| {
            let b = b.clone();
            thread::spawn(move || {
                let mut r = Rng(77 + t);
                let mut kept = vec![];
                for _ in 0..2000 {
                    let mut tk = b.engage(per);
                    if r.below(3) == 0 {
                        drop(tk); // transition cancelled before mutation: back to O
                    } else {
                        tk.commit();
                        tk.written(per).unwrap(); // O -> W -> P, constant total
                        kept.push(tk);
                    }
                }
                kept
            })
        })
        .collect();
    let kept: Vec<_> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    stop.store(true, SeqCst);
    let (samples, bad) = obs.join().unwrap();
    assert_eq!(bad, 0, "le total a varié pendant des conversions O→W→P");
    let moved = kept.len() as u64 * per;
    quiet(&b, total0, moved, 0, total0 - moved, "après conversions");
    println!("TCONC tc5 {n_tok} obligations converties/annulées sur 16 threads : total constant sur {samples} échantillons ; P={moved} O={} ; aucun double usage", total0 - moved);
}

#[test]
fn tc6_suppression_une_seule_liberation_meme_sous_concurrence() {
    let b = Budget::new([u64::MAX / 4; 3]);
    let mut segs = vec![];
    for i in 0..2000u64 {
        let size = 100 + i % 977;
        let mut t = b.reserve(Class::Admission, size).unwrap();
        t.commit();
        t.written(size).unwrap();
        segs.push(Arc::new(Segment {
            size,
            removed: false.into(),
        }));
    }
    let sum: u64 = segs.iter().map(|s| s.size).sum();
    quiet(&b, sum, sum, 0, 0, "avant suppression");
    let segs = Arc::new(segs);
    let wins = Arc::new(AtomicU64::new(0));
    let errs = Arc::new(AtomicU64::new(0));
    let dups = Arc::new(AtomicU64::new(0));
    let hs: Vec<_> = (0..16)
        .map(|t| {
            let (b, segs, wins, errs, dups) = (
                b.clone(),
                segs.clone(),
                wins.clone(),
                errs.clone(),
                dups.clone(),
            );
            thread::spawn(move || {
                let mut r = Rng(5 + t * 13);
                // in parallel with reservations/cancellations
                for _ in 0..20_000 {
                    let s = &segs[r.below(2000) as usize];
                    match b.delete(s, r.below(10) >= 3) {
                        Ok(true) => {
                            wins.fetch_add(1, SeqCst);
                        }
                        Ok(false) => {
                            dups.fetch_add(1, SeqCst);
                        }
                        Err(()) => {
                            errs.fetch_add(1, SeqCst);
                        }
                    }
                    drop(b.reserve(Class::Admission, 1 + r.below(500)));
                }
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    // complete the failed deletions
    for s in segs.iter() {
        if !s.removed.load(SeqCst) {
            assert_eq!(b.delete(s, true), Ok(true));
        }
    }
    assert_eq!(b.delete(&segs[0], true), Ok(false));
    let released = b.total.load(SeqCst);
    assert_eq!(released, 0, "libération incomplète ou double");
    quiet(&b, 0, 0, 0, 0, "tout supprimé");
    println!(
        "TCONC tc6 2000 segments, 16 threads, 30 % d'échecs remove_file : libérations en concurrence={} (le reste complété ensuite, chaque segment une seule fois) ; doublons rejetés={} erreurs sans libération={} ; P final=0, 0 sous-dépassement",
        wins.load(SeqCst),
        dups.load(SeqCst),
        errs.load(SeqCst)
    );
}

#[test]
fn tc7_ecriture_partielle_et_failstop_sans_liberation_prematuree() {
    let l = 50_000_000u64;
    let b = Budget::new([l, l, l]);
    let persisted = Arc::new(AtomicU64::new(0));
    let pending = Arc::new(AtomicU64::new(0));
    let unconfirmed: Arc<Mutex<Vec<Token>>> = Arc::new(Mutex::new(vec![]));
    let stop = Arc::new(AtomicBool::new(false));
    let obs = {
        let (b, persisted, pending, stop) =
            (b.clone(), persisted.clone(), pending.clone(), stop.clone());
        thread::spawn(move || {
            let (mut n, mut bad) = (0u64, 0u64);
            while !stop.load(SeqCst) {
                n += 1;
                // W >= pending at every instant: a failing shard raises W first, and lowers it last.
                // `pending` rises while the shards fail and falls once they have all stopped, so
                // between two reads it is never below the smaller one: that one is comparable with
                // the W read in the middle. A single read before or after W is not: a shard which
                // fails, or is confirmed, between the two reads would look like an anomaly.
                let before = pending.load(SeqCst);
                let w = b.w.load(SeqCst);
                let pend = before.min(pending.load(SeqCst));
                // `persisted` only grows, so the older value is comparable with the total read after it
                let per = persisted.load(SeqCst);
                let t = b.total.load(SeqCst);
                if w < pend || t < per {
                    bad += 1;
                }
            }
            (n, bad)
        })
    };
    let hs: Vec<_> = (0..4)
        .map(|sh| {
            let (b, persisted, pending, unconfirmed) = (
                b.clone(),
                persisted.clone(),
                pending.clone(),
                unconfirmed.clone(),
            );
            thread::spawn(move || {
                let mut r = Rng(1234 + sh);
                let fail_at = 1000 + r.below(20_000);
                let mut written = 0u64;
                for i in 0..30_000u64 {
                    let n = 50 + r.below(4000);
                    let Some(mut t) = b.reserve(Class::Admission, n) else {
                        continue;
                    };
                    t.commit();
                    if i == fail_at {
                        let part = r.below(n + 1);
                        persisted.fetch_add(part, SeqCst);
                        pending.fetch_add(n - part, SeqCst);
                        t.fail_partial(part);
                        unconfirmed.lock().unwrap().push(t);
                        return (written, part); // the shard stops
                    }
                    persisted.fetch_add(n, SeqCst);
                    t.written(n).unwrap();
                    written += n;
                }
                (written, 0)
            })
        })
        .collect();
    let res: Vec<_> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    // writer stopped (confirmed), then release of the never-written remainder only
    thread::sleep(Duration::from_millis(50));
    let (w_before, p_before) = (b.w.load(SeqCst), b.p.load(SeqCst));
    let want_rem: u64 = unconfirmed
        .lock()
        .unwrap()
        .iter()
        .map(|t| t.remaining())
        .sum();
    assert_eq!(
        w_before, want_rem,
        "W avant confirmation = reste non écrit des shards en échec"
    );
    let phys: u64 = res.iter().map(|(w, p)| w + p).sum();
    assert_eq!(p_before, phys);
    let mut toks = unconfirmed.lock().unwrap();
    for t in toks.iter_mut() {
        pending.fetch_sub(t.remaining(), SeqCst);
        t.confirm_stopped();
    }
    drop(toks);
    stop.store(true, SeqCst);
    let (samples, bad) = obs.join().unwrap();
    assert_eq!(
        bad, 0,
        "libération prématurée ou octets persistants non comptés"
    );
    quiet(&b, phys, phys, 0, 0, "après confirmation du fail-stop");
    assert_eq!(b.abandoned.load(SeqCst), 0);
    println!("TCONC tc7 4 shards, 1 fail-stop chacun avec écriture partielle : P={phys} (octets persistants toujours comptés), reste {want_rem} o conservé dans W jusqu'à confirmation puis restitué ; 0 anomalie sur {samples} échantillons");
}

#[test]
fn tc8_stress_oracle_independant() {
    const THREADS: usize = 16;
    const EPOCHS: usize = 25;
    const OPS: usize = 20_000;
    let l = 8 << 20;
    let b = Budget::new([l * 9 / 10, l, l * 11 / 10]);
    let pool: Arc<Mutex<Vec<Arc<Segment>>>> = Arc::new(Mutex::new(vec![]));
    let unconfirmed: Arc<Mutex<Vec<Token>>> = Arc::new(Mutex::new(vec![]));
    let held_o: Arc<Vec<AtomicU64>> = Arc::new((0..THREADS).map(|_| 0.into()).collect());
    let bar = Arc::new(Barrier::new(THREADS + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let ops_done = Arc::new(AtomicU64::new(0));

    let sampler = {
        let (b, stop) = (b.clone(), stop.clone());
        thread::spawn(move || {
            let (mut n, mut bad) = (0u64, 0u64);
            while !stop.load(SeqCst) {
                n += 1;
                if b.total.load(SeqCst) > b.lim[2] {
                    bad += 1;
                }
            }
            (n, bad)
        })
    };
    let hs: Vec<_> = (0..THREADS)
        .map(|t| {
            let (b, pool, unconfirmed, held_o, bar, ops_done) = (
                b.clone(),
                pool.clone(),
                unconfirmed.clone(),
                held_o.clone(),
                bar.clone(),
                ops_done.clone(),
            );
            thread::spawn(move || {
                let mut r = Rng(0xC0FFEE + t as u64 * 7_777);
                for _ in 0..EPOCHS {
                    for _ in 0..OPS {
                        let n = 1 + r.below(64 * 1024);
                        match r.below(100) {
                            0..=29 => drop(b.reserve(Class::Admission, n)),
                            30..=59 => {
                                if let Some(mut tk) = b.reserve(Class::Admission, n) {
                                    tk.commit();
                                    let real = 1 + r.below(n);
                                    tk.written(real).unwrap();
                                    pool.lock().unwrap().push(Arc::new(Segment {
                                        size: real,
                                        removed: false.into(),
                                    }));
                                }
                            }
                            60..=64 => {
                                if let Some(mut tk) = b.reserve(Class::Admission, n) {
                                    tk.commit();
                                    let part = r.below(n + 1);
                                    tk.fail_partial(part);
                                    if part > 0 {
                                        pool.lock().unwrap().push(Arc::new(Segment {
                                            size: part,
                                            removed: false.into(),
                                        }));
                                    }
                                    unconfirmed.lock().unwrap().push(tk);
                                }
                            }
                            65..=69 => {
                                let tk = unconfirmed.lock().unwrap().pop();
                                if let Some(mut tk) = tk {
                                    tk.confirm_stopped();
                                }
                            }
                            70..=79 => {
                                if b.obligate(Class::Progress, n) {
                                    held_o[t].fetch_add(n, SeqCst);
                                }
                            }
                            80..=84 => {
                                let h = held_o[t].load(SeqCst);
                                if h >= n {
                                    let mut tk = b.engage(n);
                                    if r.below(2) == 0 {
                                        // cancelled: back to O, held_o unchanged
                                        drop(tk);
                                    } else {
                                        held_o[t].fetch_sub(n, SeqCst);
                                        tk.commit();
                                        tk.written(n).unwrap();
                                        pool.lock().unwrap().push(Arc::new(Segment {
                                            size: n,
                                            removed: false.into(),
                                        }));
                                    }
                                }
                            }
                            85..=89 => {
                                let h = held_o[t].load(SeqCst);
                                if h >= n {
                                    held_o[t].fetch_sub(n, SeqCst);
                                    b.drop_obligation(n);
                                }
                            }
                            _ => {
                                let seg = {
                                    let p = pool.lock().unwrap();
                                    if p.is_empty() {
                                        None
                                    } else {
                                        Some(p[r.below(p.len() as u64) as usize].clone())
                                    }
                                };
                                if let Some(s) = seg {
                                    let _ = b.delete(&s, r.below(10) != 0);
                                    if r.below(5) == 0 {
                                        let _ = b.delete(&s, true);
                                    }
                                }
                            }
                        }
                        ops_done.fetch_add(1, SeqCst);
                    }
                    bar.wait(); // quiescence: no token in flight
                    bar.wait();
                }
            })
        })
        .collect();

    let mut checks = 0;
    for ep in 0..EPOCHS {
        bar.wait();
        let (total, p, w, o) = b.snap();
        let mut pl = pool.lock().unwrap();
        let phys: u64 = pl
            .iter()
            .filter(|s| !s.removed.load(SeqCst))
            .map(|s| s.size)
            .sum();
        let want_o: u64 = held_o.iter().map(|x| x.load(SeqCst)).sum();
        let want_w: u64 = unconfirmed
            .lock()
            .unwrap()
            .iter()
            .map(|t| t.remaining())
            .sum();
        assert_eq!(
            p, phys,
            "époque {ep}: P != octets des segments non supprimés"
        );
        assert_eq!(o, want_o, "époque {ep}: O != obligations détenues");
        assert_eq!(w, want_w, "époque {ep}: W != restes non confirmés");
        assert_eq!(total, p + w + o, "époque {ep}: total != P+W+O");
        assert!(total <= b.lim[2]);
        pl.retain(|s| !s.removed.load(SeqCst));
        checks += 1;
        drop(pl);
        bar.wait();
    }
    hs.into_iter().for_each(|h| h.join().unwrap());
    stop.store(true, SeqCst);
    let (samples, bad) = sampler.join().unwrap();
    assert_eq!(bad, 0);
    assert_eq!(b.abandoned.load(SeqCst), 0);
    assert!(
        b.peak[0].load(SeqCst) <= b.lim[0]
            && b.peak[1].load(SeqCst) <= b.lim[1]
            && b.peak[2].load(SeqCst) <= b.lim[2]
    );
    assert!(
        b.refused.load(SeqCst) > 0,
        "la charge n'a jamais atteint la limite : test non probant"
    );
    println!(
        "TCONC tc8 stress {} opérations ({THREADS} threads, {checks} points de quiescence) : oracle indépendant (segments, obligations, restes) = compteurs à chaque point ; refus={} ; pics par classe {:?} ≤ limites {:?} ; échantillons du total ≤ L+E : {samples}, violations {bad}",
        ops_done.load(SeqCst),
        b.refused.load(SeqCst),
        b.peak.iter().map(|p| p.load(SeqCst)).collect::<Vec<_>>(),
        b.lim
    );
}

#[test]
fn tc9_ordre_des_transferts_et_fenetre_de_sous_comptage() {
    // Pure O -> W -> P transfers: the observed sum (reading O, W, P) must never be < K if the destination is
    // incremented before the source; the reverse order (source first) creates an undercounting window.
    fn run(correct: bool) -> (u64, u64) {
        const K: u64 = 2_000_000;
        let o = Arc::new(AtomicU64::new(K));
        let w = Arc::new(AtomicU64::new(0));
        let p = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let obs = {
            let (o, w, p, stop) = (o.clone(), w.clone(), p.clone(), stop.clone());
            thread::spawn(move || {
                let (mut n, mut under) = (0u64, 0u64);
                while !stop.load(SeqCst) {
                    let (a, b, c) = (o.load(SeqCst), w.load(SeqCst), p.load(SeqCst));
                    n += 1;
                    if a + b + c < K {
                        under += 1;
                    }
                }
                (n, under)
            })
        };
        let hs: Vec<_> = (0..8)
            .map(|_| {
                let (o, w, p) = (o.clone(), w.clone(), p.clone());
                thread::spawn(move || {
                    for _ in 0..K / 8 {
                        if correct {
                            w.fetch_add(1, SeqCst);
                            o.fetch_sub(1, SeqCst);
                            p.fetch_add(1, SeqCst);
                            w.fetch_sub(1, SeqCst);
                        } else {
                            o.fetch_sub(1, SeqCst);
                            w.fetch_add(1, SeqCst);
                            w.fetch_sub(1, SeqCst);
                            p.fetch_add(1, SeqCst);
                        }
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
        stop.store(true, SeqCst);
        let r = obs.join().unwrap();
        assert_eq!((o.load(SeqCst), w.load(SeqCst), p.load(SeqCst)), (0, 0, K));
        r
    }
    let (n1, u1) = run(true);
    let (n2, u2) = run(false);
    assert_eq!(u1, 0, "destination d'abord : aucun sous-comptage toléré");
    println!("TCONC tc9 destination d'abord : {u1} sous-comptages sur {n1} échantillons ; source d'abord (contrôle négatif) : {u2} sous-comptages sur {n2} (non déterministe, informatif)");
}

#[test]
fn tc10_redemarrage_au_dessus_du_plafond() {
    let l = 1_000_000u64;
    let lim = [l * 8 / 10, l, l * 12 / 10];
    for (name, p_disk, claimed, want) in [
        ("sous le soft", 500_000u64, 1000u64, "Normal"),
        ("au-dessus du hard", 900_000, 1000, "Hard"),
        ("au-dessus de L", 1_100_000, 1000, "Emergency"),
        ("au-dessus de L+E", 1_300_000, 1000, "InsufficientCapacity"),
        (
            "plafond réduit : obligations > capacité",
            900_000,
            10_000,
            "InsufficientCapacity",
        ),
    ] {
        let b = Budget::new(lim);
        b.total.fetch_add(p_disk, SeqCst);
        b.p.fetch_add(p_disk, SeqCst);
        b.force_obligation(52 * claimed); // pre-funding of one outcome per Claimed job
        let adm = b.reserve(Class::Admission, 1000).is_some();
        let prog = b.reserve(Class::Progress, 1000).is_some();
        let emg = b.reserve(Class::Emergency, 1000).is_some();
        let shortfall = b.total.load(SeqCst).saturating_sub(lim[1]);
        println!("TCONC tc10 {name:<42} P={p_disk} O={} état={} admission={adm} progression={prog} urgence={emg} dépassement de L={shortfall}", 52 * claimed, b.state());
        assert_eq!(b.state(), want, "{name}");
        if want != "Normal" {
            assert!(!adm, "{name}: aucune admission normale au-dessus du hard");
        }
        if want == "InsufficientCapacity" {
            assert!(!adm && !prog && !emg);
        }
        quiet_total(&b);
    }
    // Return to normal only through effective deletions.
    let b = Budget::new(lim);
    b.total.fetch_add(1_100_000, SeqCst);
    b.p.fetch_add(1_100_000, SeqCst);
    let seg = Segment {
        size: 250_000,
        removed: false.into(),
    };
    assert_eq!(b.state(), "Emergency");
    assert_eq!(b.delete(&seg, false), Err(()));
    assert_eq!(
        b.state(),
        "Emergency",
        "suppression échouée : l'état ne change pas"
    );
    assert_eq!(b.delete(&seg, true), Ok(true));
    assert_eq!(b.state(), "Hard");
}

fn quiet_total(b: &Budget) {
    let (t, p, w, o) = b.snap();
    assert_eq!(t, p + w + o);
}

#[test]
fn tc11_comparaison_atomique_contre_verrou() {
    struct Locked {
        m: Mutex<(u64, u64, u64, u64)>, // total, P, W, O
        lim: u64,
    }
    impl Locked {
        fn cycle(&self, n: u64, seg: &Segment) -> bool {
            {
                let mut g = self.m.lock().unwrap();
                if g.0 + n > self.lim {
                    return false;
                }
                g.0 += n;
                g.2 += n;
            }
            {
                let mut g = self.m.lock().unwrap();
                g.1 += n;
                g.2 -= n;
            }
            {
                let mut g = self.m.lock().unwrap();
                seg.removed.store(true, SeqCst);
                g.1 -= n;
                g.0 -= n;
            }
            true
        }
    }
    for threads in [1usize, 4, 16] {
        let per = 300_000u64 / threads as u64 * 4;
        let b = Budget::new([u64::MAX / 4; 3]);
        let t0 = Instant::now();
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                let b = b.clone();
                thread::spawn(move || {
                    for i in 0..per {
                        let n = 100 + i % 900;
                        let mut t = b.reserve(Class::Admission, n).unwrap();
                        t.commit();
                        t.written(n).unwrap();
                        let seg = Segment {
                            size: n,
                            removed: false.into(),
                        };
                        b.delete(&seg, true).unwrap();
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
        let ta = t0.elapsed();
        quiet(&b, 0, 0, 0, 0, "atomique");
        let l = Arc::new(Locked {
            m: Mutex::new((0, 0, 0, 0)),
            lim: u64::MAX / 4,
        });
        let t0 = Instant::now();
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                let l = l.clone();
                thread::spawn(move || {
                    for i in 0..per {
                        let n = 100 + i % 900;
                        let seg = Segment {
                            size: n,
                            removed: false.into(),
                        };
                        assert!(l.cycle(n, &seg));
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
        let tl = t0.elapsed();
        assert_eq!(*l.m.lock().unwrap(), (0, 0, 0, 0));
        let ops = per * threads as u64;
        println!(
            "TCONC tc11 {threads:>2} threads, {ops} cycles réserver→écrire→supprimer : atomique {:.1} Mcycles/s ({:?}) ; verrou {:.1} Mcycles/s ({:?})",
            ops as f64 / ta.as_secs_f64() / 1e6,
            ta,
            ops as f64 / tl.as_secs_f64() / 1e6,
            tl
        );
    }
}
