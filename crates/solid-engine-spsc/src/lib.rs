//! Primitive SPSC interne minimale (G3-b1, D1144–D1149). Aucune dépendance au moteur métier.
//!
//! Contrat (S1) :
//! - `tail = (pos << 1) | SEAL` ; le consommateur scelle par `fetch_or` ; le producteur publie par CAS sur `tail`.
//!   Publication et scellé sont donc linéarisés sur le même mot atomique : aucune publication après scellé.
//! - Le slot est initialisé AVANT le CAS ; sous garde RAII (`SlotGuard`). CAS réussi => responsabilité transférée.
//!   CAS refusé => le producteur reprend exactement son `T` (`Err(Closed(v))`). Panique => la garde détruit `T` une fois.
//! - Positions modulo `M = 2^pos_bits` (63 au maximum, 1 bit réservé au scellé). Distance `(tail-head) & (M-1)`.
//! - Endpoints non `Clone`, non `Sync` (`Send` si `T: Send`), usage par `&mut self`.
//!
//! Tous les blocs `unsafe` sont marqués `SAFETY:` avec leur précondition.

pub mod capacity;
pub mod sync;

use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr;
use sync::{fence, Arc, AtomicBool, AtomicU64, Cell, Ordering};

const SEAL: u64 = 1;

/// Taille de l'en-tête d'une lane (hors slots), en octets.
pub fn lane_header_bytes<T>() -> usize {
    std::mem::size_of::<Lane<T>>()
}

#[repr(align(128))]
struct Padded<T>(T);

struct Lane<T> {
    head: Padded<AtomicU64>,
    tail: Padded<AtomicU64>,
    producer_gone: Padded<AtomicBool>,
    slots: Box<[Cell<MaybeUninit<T>>]>,
    cap: u64,
    mask: u64, // M - 1
}

// SAFETY: l'accès aux slots est arbitré par head/tail (Release/Acquire) ; chaque slot a un unique propriétaire à tout instant.
unsafe impl<T: Send> Send for Lane<T> {}
unsafe impl<T: Send> Sync for Lane<T> {}

#[derive(Debug, PartialEq, Eq)]
pub enum ConfigError {
    CapacityNotPowerOfTwo,
    PosBits,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PushError<T> {
    /// Lane pleine : `T` restitué, non publié.
    Full(T),
    /// Lane scellée : `T` restitué, non publié, définitif.
    Closed(T),
}

pub struct Producer<T> {
    lane: Arc<Lane<T>>,
    published: u64,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

pub struct Consumer<T> {
    lane: Arc<Lane<T>>,
    popped: u64,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

/// Lane de production : 63 bits de position.
pub fn channel<T>(cap: usize) -> Result<(Producer<T>, Consumer<T>), ConfigError> {
    channel_with(cap, 63)
}

/// `pos_bits` réduit : exerce les frontières de wraparound (D1148). Exige `2^pos_bits >= 2*cap`.
pub fn channel_with<T>(cap: usize, pos_bits: u32) -> Result<(Producer<T>, Consumer<T>), ConfigError> {
    if cap == 0 || !cap.is_power_of_two() {
        return Err(ConfigError::CapacityNotPowerOfTwo);
    }
    if pos_bits == 0 || pos_bits > 63 || (1u128 << pos_bits) < 2 * cap as u128 {
        return Err(ConfigError::PosBits);
    }
    let slots: Vec<Cell<MaybeUninit<T>>> = (0..cap).map(|_| Cell::new(MaybeUninit::uninit())).collect();
    let lane = Arc::new(Lane {
        head: Padded(AtomicU64::new(0)),
        tail: Padded(AtomicU64::new(0)),
        producer_gone: Padded(AtomicBool::new(false)),
        slots: slots.into_boxed_slice(),
        cap: cap as u64,
        mask: ((1u128 << pos_bits) - 1) as u64,
    });
    Ok((
        Producer { lane: lane.clone(), published: 0, _not_sync: PhantomData },
        Consumer { lane, popped: 0, _not_sync: PhantomData },
    ))
}

/// Garde de slot : couvre l'intervalle « initialisé, non publié ». Si elle est détruite armée (panique ou retour anticipé),
/// elle reprend et détruit exactement le `T` du slot.
struct SlotGuard<'a, T> {
    lane: &'a Lane<T>,
    idx: usize,
    armed: bool,
}

impl<T> Drop for SlotGuard<'_, T> {
    fn drop(&mut self) {
        if self.armed && !cfg!(feature = "mut_no_guard") {
            // SAFETY: le slot a été initialisé par ce producteur et n'est pas publié (armed) ; le consommateur n'y touche jamais.
            let v = self.lane.slots[self.idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
            drop(v);
        }
    }
}

#[cfg(feature = "test-hooks")]
pub static PANIC_BEFORE_CAS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

impl<T> Producer<T> {
    pub fn try_push(&mut self, v: T) -> Result<(), PushError<T>> {
        let lane = &*self.lane;
        let mut t = lane.tail.0.load(Ordering::Acquire);
        if t & SEAL != 0 {
            return Err(PushError::Closed(v));
        }
        let pos = t >> 1;
        let h = lane.head.0.load(Ordering::Acquire);
        if pos.wrapping_sub(h) & lane.mask >= lane.cap {
            return Err(PushError::Full(v));
        }
        let idx = (pos & (lane.cap - 1)) as usize;
        // SAFETY: slot libre : (pos - head) mod M < cap, et head observé en Acquire => le consommateur a fini de lire ce slot.
        lane.slots[idx].with_mut(|p| unsafe { ptr::write(p, MaybeUninit::new(v)) });
        let mut guard = SlotGuard { lane, idx, armed: true };
        #[cfg(feature = "test-hooks")]
        if PANIC_BEFORE_CAS.load(std::sync::atomic::Ordering::SeqCst) {
            panic!("g3b1: panique injectée entre initialisation et publication");
        }
        // La boucle ne reboucle que sous la feature mutante `mut_publish_after_seal`.
        loop {
            let new = (((t >> 1) + 1) & lane.mask) << 1 | (t & SEAL);
            match lane.tail.0.compare_exchange(t, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    guard.armed = false;
                    self.published += 1;
                    return Ok(());
                }
                Err(cur) => {
                    if cfg!(feature = "mut_publish_after_seal") {
                        t = cur; // MUTANT : republie malgré le scellé
                        continue;
                    }
                    // Seul le scellé peut avoir changé `tail` (le producteur est l'unique écrivain de la position).
                    guard.armed = false;
                    // SAFETY: CAS refusé => slot jamais publié, toujours initialisé par nous ; on reprend `T` exactement une fois.
                    let v = lane.slots[idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
                    return Err(if cfg!(feature = "mut_wrong_error") { PushError::Full(v) } else { PushError::Closed(v) });
                }
            }
        }
    }

    /// Nombre de publications réussies (compteur local monotone, sert de frontière causale D2).
    pub fn published_total(&self) -> u64 {
        self.published
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        self.lane.producer_gone.0.store(true, Ordering::Release);
    }
}

impl<T> Consumer<T> {
    pub fn try_pop(&mut self) -> Option<T> {
        let lane = &*self.lane;
        let h = lane.head.0.load(Ordering::Relaxed);
        #[cfg(feature = "mut_read_before_publish")]
        let t = lane.tail.0.load(Ordering::Relaxed);
        #[cfg(not(feature = "mut_read_before_publish"))]
        let t = lane.tail.0.load(Ordering::Acquire);
        if (t >> 1) == h {
            return None;
        }
        let idx = (h & (lane.cap - 1)) as usize;
        let next = (h + 1) & lane.mask;
        #[cfg(feature = "mut_early_reuse")]
        lane.head.0.store(next, Ordering::Release);
        // SAFETY: (tail_pos != head) lu en Acquire => le slot est publié et exclusivement au consommateur jusqu'à head++.
        let v = lane.slots[idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
        #[cfg(not(feature = "mut_early_reuse"))]
        lane.head.0.store(next, Ordering::Release);
        self.popped += 1;
        Some(v)
    }

    /// Y a-t-il une commande publiée visible ? (sert à la revérification avant sommeil)
    pub fn has_work(&self) -> bool {
        let lane = &*self.lane;
        (lane.tail.0.load(Ordering::Acquire) >> 1) != lane.head.0.load(Ordering::Relaxed)
    }

    pub fn popped_total(&self) -> u64 {
        self.popped
    }

    pub fn producer_gone(&self) -> bool {
        self.lane.producer_gone.0.load(Ordering::Acquire)
    }

    /// Scelle définitivement, puis résout chaque commande publiée avant le scellé, dans l'ordre FIFO.
    /// Séparation physique / métier : `resolve` porte la résolution métier ; ce module ne fait que transférer la responsabilité.
    pub fn close_and_drain(&mut self, mut resolve: impl FnMut(T)) {
        let sealed = self.lane.tail.0.fetch_or(SEAL, Ordering::AcqRel) >> 1;
        while self.lane.head.0.load(Ordering::Relaxed) != sealed {
            match self.try_pop() {
                Some(v) => resolve(v),
                None => break,
            }
        }
    }

    /// Draine jusqu'à la frontière `frontier` (compteur de publications) : D2. Retourne le nombre de commandes résolues.
    pub fn drain_until(&mut self, frontier: u64, mut resolve: impl FnMut(T)) -> u64 {
        let mut n = 0;
        while self.popped < frontier {
            match self.try_pop() {
                Some(v) => {
                    resolve(v);
                    n += 1;
                }
                None => break,
            }
        }
        n
    }
}

impl<T> Drop for Consumer<T> {
    fn drop(&mut self) {
        // Destruction physique seule : les commandes restantes sont détruites ; le moteur doit utiliser `close_and_drain` avant.
        self.close_and_drain(drop);
    }
}

impl<T> Drop for Lane<T> {
    fn drop(&mut self) {
        let tail = self.tail.0.load(Ordering::Acquire) >> 1;
        let mut h = self.head.0.load(Ordering::Acquire);
        #[cfg(feature = "mut_double_drop")]
        if h > 0 {
            h -= 1; // MUTANT : détruit à nouveau le dernier slot déjà consommé
        }
        while h != tail {
            let idx = (h & (self.cap - 1)) as usize;
            // SAFETY: `&mut self` : plus aucun endpoint ; les slots [head, tail) sont publiés et non consommés.
            let v = self.slots[idx].with_mut(|p| unsafe { ptr::read(p).assume_init() });
            drop(v);
            h = (h + 1) & self.mask;
        }
    }
}

/// Passerelle de réveil (D1153). Le producteur ne rend JAMAIS `pending` ; le consommateur le rend après toute lecture de la mailbox.
pub struct WakeGate {
    sleeping: AtomicBool,
    pending: AtomicBool,
}

impl Default for WakeGate {
    fn default() -> Self {
        WakeGate { sleeping: AtomicBool::new(false), pending: AtomicBool::new(false) }
    }
}

impl WakeGate {
    /// Côté producteur, après une publication réussie. `send` tente d'émettre le jeton (mailbox bornée) ; son échec est ignoré.
    pub fn after_publish(&self, send: impl FnOnce() -> bool) {
        #[cfg(not(feature = "mut_no_fence"))]
        fence(Ordering::SeqCst);
        if self.sleeping.load(Ordering::Relaxed) && !self.pending.swap(true, Ordering::AcqRel) {
            let ok = send();
            #[cfg(feature = "mut_producer_returns_pending")]
            if !ok {
                self.pending.store(false, Ordering::Release);
            }
            let _ = ok;
        }
    }

    /// Côté consommateur : à appeler avant de revérifier les lanes puis de bloquer sur la mailbox.
    pub fn prepare_sleep(&self) {
        self.sleeping.store(true, Ordering::Relaxed);
        #[cfg(not(feature = "mut_no_fence"))]
        fence(Ordering::SeqCst);
    }

    /// Renoncement au sommeil (travail trouvé à la revérification).
    pub fn cancel_sleep(&self) {
        self.sleeping.store(false, Ordering::Relaxed);
    }

    /// Après toute lecture de la mailbox (jeton, ancien jeton ou commande ordinaire) : `pending` est TOUJOURS rendu.
    /// `wake_token` n'est consulté que par le mutant « design A » (rendre `pending` seulement sur jeton de réveil).
    pub fn after_mailbox_read_of(&self, wake_token: bool) {
        self.sleeping.store(false, Ordering::Relaxed);
        #[cfg(feature = "mut_producer_returns_pending")]
        if !wake_token {
            return;
        }
        let _ = wake_token;
        #[cfg(not(feature = "mut_consumer_keeps_pending"))]
        self.pending.store(false, Ordering::Release);
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug)]
    struct Tracked(Arc<AtomicUsize>);
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn invalid_configuration_is_rejected() {
        assert_eq!(channel::<u8>(0).err(), Some(ConfigError::CapacityNotPowerOfTwo));
        assert_eq!(channel::<u8>(3).err(), Some(ConfigError::CapacityNotPowerOfTwo));
        assert_eq!(channel_with::<u8>(4, 2).err(), Some(ConfigError::PosBits));
        assert_eq!(channel_with::<u8>(4, 64).err(), Some(ConfigError::PosBits));
    }

    #[test]
    fn fifo_and_full_return_the_value() {
        let (mut p, mut c) = channel::<u32>(2).unwrap();
        p.try_push(1).unwrap();
        p.try_push(2).unwrap();
        assert_eq!(p.try_push(3), Err(PushError::Full(3)));
        assert_eq!((c.try_pop(), c.try_pop(), c.try_pop()), (Some(1), Some(2), None));
        p.try_push(3).unwrap();
        assert_eq!(c.try_pop(), Some(3));
    }

    #[test]
    fn positions_wrap_around_with_small_pos_bits() {
        let (mut p, mut c) = channel_with::<u64>(2, 2).unwrap();
        for i in 0..100 {
            p.try_push(i).unwrap();
            assert!(c.has_work());
            assert_eq!(c.try_pop(), Some(i));
        }
        assert_eq!((p.published_total(), c.popped_total()), (100, 100));
    }

    #[test]
    fn close_and_drain_resolves_in_order_then_refuses_pushes() {
        let (mut p, mut c) = channel::<u32>(4).unwrap();
        for i in 0..3 {
            p.try_push(i).unwrap();
        }
        let mut seen = Vec::new();
        c.close_and_drain(|v| seen.push(v));
        assert_eq!(seen, [0, 1, 2]);
        assert_eq!(p.try_push(9), Err(PushError::Closed(9)));
    }

    #[test]
    fn drain_until_stops_at_the_frontier() {
        let (mut p, mut c) = channel::<u32>(4).unwrap();
        for i in 0..3 {
            p.try_push(i).unwrap();
        }
        let mut seen = Vec::new();
        assert_eq!(c.drain_until(2, |v| seen.push(v)), 2);
        assert_eq!(seen, [0, 1]);
        assert_eq!(c.try_pop(), Some(2));
    }

    #[test]
    fn dropping_the_endpoints_destroys_each_pending_value_once() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, mut c) = channel::<Tracked>(4).unwrap();
        for _ in 0..3 {
            p.try_push(Tracked(drops.clone())).unwrap();
        }
        drop(c.try_pop());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!c.producer_gone());
        drop(p);
        assert!(c.producer_gone());
        drop(c);
        assert_eq!(drops.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn rejected_push_after_seal_gives_the_value_back_without_dropping_it() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, mut c) = channel::<Tracked>(2).unwrap();
        c.close_and_drain(drop);
        let Err(PushError::Closed(v)) = p.try_push(Tracked(drops.clone())) else { panic!("attendu Closed") };
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(v);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn panic_between_init_and_publish_destroys_the_value_once() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, c) = channel::<Tracked>(2).unwrap();
        PANIC_BEFORE_CAS.store(true, Ordering::SeqCst);
        let d = drops.clone();
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = p.try_push(Tracked(d));
        }));
        PANIC_BEFORE_CAS.store(false, Ordering::SeqCst);
        assert!(r.is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!c.has_work());
    }
}
