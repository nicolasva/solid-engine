//! Intégration expérimentale des lanes SPSC (G3-b2, D1169–D1196). Désactivée par défaut : activée uniquement au démarrage
//! (`SOLID_ENGINE_SPSC=1`, Linux, réacteurs non directs) ou par `Engine::start_experimental_spsc`.
//!
//! Modèle : une lane par couple (réacteur producteur, shard Channel). Le thread du réacteur est l'unique producteur de ses
//! lanes ; le thread du shard est l'unique consommateur. Cinq commandes éligibles (Push, Ack, Nack, Extend, Claim) :
//! toute autre commande reste MPSC.
//!
//! Ordre inter-sources (D2, frontière locale à la lane, aucun séquenceur ni verrou global) :
//! - SPSC → MPSC : avant une commande MPSC du même réacteur vers le même shard (ou avant une requête multi-shard),
//!   le producteur dépose dans la mailbox un `Barrier{lane, epoch, frontier = publications}` s'il existe des publications
//!   non couvertes. Le shard applique (`apply_cmd`, synchrone) les commandes de la lane jusqu'à la frontière avant la
//!   commande suivante : la frontière atteste l'APPLICATION, pas la seule consommation de slot.
//! - MPSC → SPSC : à chaque tour, le shard extrait un instantané borné des lanes AVANT de lire la mailbox et ne l'applique
//!   qu'après avoir épuisé la mailbox (ou consommé au moins sa capacité, ce qui couvre tout ce qui était présent à
//!   l'instantané). Une commande MPSC envoyée avant la publication d'une commande SPSC du même producteur est donc appliquée
//!   avant elle.
//! Aucune relation d'ordre n'est inventée entre producteurs indépendants.

use super::{refuse_cmd, Cmd, EngineError};
use solid_engine_spsc::{Consumer, Producer, PushError, WakeGate};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::Arc;

/// Commandes extraites par lane et par tour (borne locale ; aucun drainage global).
pub(super) const B_LANE: usize = 64;

static NEXT_EPOCH: AtomicU64 = AtomicU64::new(1);

/// Compteurs de qualification (D1193) : présents seulement avec la feature `spsc-stats`.
#[cfg(feature = "spsc-stats")]
pub mod stats {
    use std::sync::atomic::{AtomicU64, Ordering};
    pub static SPSC_CMDS: AtomicU64 = AtomicU64::new(0);
    pub static MPSC_CMDS: AtomicU64 = AtomicU64::new(0);
    pub static FULL: AtomicU64 = AtomicU64::new(0);
    pub static WAKES: AtomicU64 = AtomicU64::new(0);
    pub static BARRIERS: AtomicU64 = AtomicU64::new(0);
    pub static CAUSAL_DRAINED: AtomicU64 = AtomicU64::new(0);
    pub static SNAPSHOT_APPLIED: AtomicU64 = AtomicU64::new(0);
    /// (spsc, mpsc, full, wakes, barriers, drainages causaux, appliquées via instantané)
    pub fn snapshot() -> [u64; 7] {
        [&SPSC_CMDS, &MPSC_CMDS, &FULL, &WAKES, &BARRIERS, &CAUSAL_DRAINED, &SNAPSHOT_APPLIED].map(|a| a.load(Ordering::Relaxed))
    }
}
#[cfg(feature = "spsc-stats")]
macro_rules! stat {
    ($n:ident, $v:expr) => {
        stats::$n.fetch_add($v as u64, Ordering::Relaxed)
    };
}
#[cfg(not(feature = "spsc-stats"))]
macro_rules! stat {
    ($n:ident, $v:expr) => {
        ()
    };
}

/// Options d'activation (explicites, fixées au démarrage).
#[derive(Clone, Copy, Debug)]
pub struct SpscOpts {
    /// Nombre de producteurs (réacteurs).
    pub producers: usize,
    /// 256, 512 ou 1024.
    pub slots: usize,
}

pub(super) fn eligible(cmd: &Cmd) -> bool {
    matches!(cmd, Cmd::Push(..) | Cmd::Ack(..) | Cmd::Nack(..) | Cmd::Extend(..) | Cmd::Claim { .. })
}

// ---------------------------------------------------------------- côté producteur

pub(super) struct LaneProd {
    p: Producer<Cmd>,
    gate: Arc<WakeGate>,
    tx: SyncSender<Cmd>,
    lane: u32,
    epoch: u64,
    /// Publications couvertes par un `Barrier` déjà déposé.
    barriered: u64,
}

impl LaneProd {
    /// Dépose un `Barrier` si des publications ne sont pas couvertes. Échec (mailbox pleine/fermée) : rien n'est publié de plus.
    fn fence(&mut self) -> Result<(), TrySendError<()>> {
        #[cfg(feature = "mut_spsc_no_barrier")]
        return Ok(());
        #[allow(unreachable_code)]
        let f = self.p.published_total();
        if f <= self.barriered {
            return Ok(());
        }
        match self.tx.try_send(Cmd::Barrier { lane: self.lane, epoch: self.epoch, frontier: f }) {
            Ok(()) => {
                self.barriered = f;
                stat!(BARRIERS, 1);
                Ok(())
            }
            Err(TrySendError::Full(_)) => Err(TrySendError::Full(())),
            Err(TrySendError::Disconnected(_)) => Err(TrySendError::Disconnected(())),
        }
    }
}

/// Lanes d'un réacteur, indexées par shard (`None` : shard sans lane).
pub(super) struct ProducerSide {
    pub(super) by_shard: Vec<Option<LaneProd>>,
}

thread_local! {
    static PROD: RefCell<Option<ProducerSide>> = const { RefCell::new(None) };
}

pub(super) fn install(side: ProducerSide) {
    PROD.with(|c| *c.borrow_mut() = Some(side));
}

pub(super) fn uninstall() {
    PROD.with(|c| *c.borrow_mut() = None);
}

/// Envoi vers la mailbox du shard `shard` (`tx`), via la lane du thread courant si elle existe et si la commande est éligible.
/// Aucun repli automatique : une lane pleine ou fermée refuse (commande rendue par valeur, non admise).
pub(super) fn send(shard: usize, tx: &SyncSender<Cmd>, cmd: Cmd) -> Result<(), TrySendError<Cmd>> {
    PROD.with(|c| {
        let mut b = c.borrow_mut();
        let lane = b.as_mut().and_then(|s| s.by_shard.get_mut(shard)).and_then(|l| l.as_mut());
        let Some(l) = lane else {
            #[cfg(feature = "spsc-test-hooks")]
            let tag = super::spsc_hooks::kind_of(&cmd);
            #[cfg(feature = "spsc-test-hooks")]
            let pre = super::spsc_hooks::tick();
            let r = tx.try_send(cmd);
            #[cfg(feature = "spsc-test-hooks")]
            if r.is_ok() {
                super::spsc_hooks::record_at(pre, super::spsc_hooks::STAGE_PUB_MAILBOX, 0, tag.0, tag.1);
            }
            return r;
        };
        #[cfg(feature = "spsc-test-hooks")]
        let tag = super::spsc_hooks::kind_of(&cmd);
        #[cfg(feature = "spsc-test-hooks")]
        let pre = super::spsc_hooks::tick();
        if eligible(&cmd) {
            match l.p.try_push(cmd) {
                Ok(()) => {
                    stat!(SPSC_CMDS, 1);
                    #[cfg(feature = "spsc-test-hooks")]
                    super::spsc_hooks::record_at(pre, super::spsc_hooks::STAGE_PUB_LANE, 0, tag.0, tag.1);
                    l.gate.after_publish(|| {
                        stat!(WAKES, 1);
                        tx.try_send(Cmd::LaneWake).is_ok()
                    });
                    Ok(())
                }
                Err(PushError::Full(c)) => {
                    stat!(FULL, 1);
                    #[cfg(feature = "spsc-test-hooks")]
                    super::spsc_hooks::record_at(pre, super::spsc_hooks::STAGE_FULL, 0, tag.0, tag.1);
                    Err(TrySendError::Full(c))
                }
                Err(PushError::Closed(c)) => Err(TrySendError::Disconnected(c)),
            }
        } else {
            stat!(MPSC_CMDS, 1);
            match l.fence() {
                Ok(()) => {
                    let r = tx.try_send(cmd);
                    #[cfg(feature = "spsc-test-hooks")]
                    if r.is_ok() {
                        super::spsc_hooks::record_at(pre, super::spsc_hooks::STAGE_PUB_MAILBOX, 0, tag.0, tag.1);
                    }
                    r
                }
                Err(TrySendError::Full(())) => Err(TrySendError::Full(cmd)),
                Err(TrySendError::Disconnected(())) => Err(TrySendError::Disconnected(cmd)),
            }
        }
    })
}

/// Couvre toutes les publications du thread courant par un `Barrier` par shard concerné : requêtes multi-shard,
/// continuations et threads temporaires (`gated_wait`), qui ne peuvent pas écrire dans une lane. Sans lane : sans effet.
/// Échec : non-admission de la requête appelante (rien d'autre n'est envoyé).
pub(super) fn fence_all() -> Result<(), TrySendError<()>> {
    PROD.with(|c| {
        let mut b = c.borrow_mut();
        let Some(side) = b.as_mut() else { return Ok(()) };
        for l in side.by_shard.iter_mut().flatten() {
            l.fence()?;
        }
        Ok(())
    })
}

// ---------------------------------------------------------------- côté consommateur

pub(super) struct LaneCons {
    c: Consumer<Cmd>,
    lane: u32,
    epoch: u64,
    /// Instantané : extrait de la lane, pas encore appliqué (FIFO de la lane).
    buf: VecDeque<Cmd>,
    /// Commandes de la lane déjà appliquées (position causale ; distincte de la consommation physique `popped`).
    applied: u64,
}

pub(super) struct LaneSet {
    pub(super) gate: Arc<WakeGate>,
    lanes: Vec<LaneCons>,
    consumed_since_snapshot: usize,
    hold_limit: usize,
}

impl LaneSet {
    pub(super) fn has_work(&self) -> bool {
        self.lanes.iter().any(|l| !l.buf.is_empty() || l.c.has_work())
    }

    fn has_buffered(&self) -> bool {
        self.lanes.iter().any(|l| !l.buf.is_empty())
    }

    /// Instantané borné des lanes, à prendre AVANT de lire la mailbox. Sans effet tant qu'un instantané reste à appliquer.
    pub(super) fn snapshot(&mut self) {
        if self.has_buffered() {
            return;
        }
        self.consumed_since_snapshot = 0;
        for l in &mut self.lanes {
            for _ in 0..B_LANE {
                match l.c.try_pop() {
                    Some(cmd) => {
                        #[cfg(feature = "spsc-test-hooks")]
                        {
                            let (k, id) = super::spsc_hooks::kind_of(&cmd);
                            super::spsc_hooks::record(super::spsc_hooks::STAGE_CONSUME, 1, k, id);
                        }
                        l.buf.push_back(cmd)
                    }
                    None => break,
                }
            }
        }
    }

    pub(super) fn note_mailbox(&mut self, n: usize) {
        self.consumed_since_snapshot += n;
    }

    /// L'instantané peut être appliqué : mailbox épuisée, ou assez lue pour avoir couvert tout ce qui précédait l'instantané.
    pub(super) fn release_due(&self, mailbox_exhausted: bool) -> bool {
        self.has_buffered() && (mailbox_exhausted || self.consumed_since_snapshot >= self.hold_limit)
    }

    /// Applique l'instantané, lane par lane, dans l'ordre FIFO. Rend vrai si une commande a demandé l'arrêt.
    pub(super) fn apply_buffered(&mut self, mut apply: impl FnMut(Cmd) -> bool) -> bool {
        let mut stop = false;
        for l in &mut self.lanes {
            while let Some(cmd) = l.buf.pop_front() {
                l.applied += 1;
                stop |= apply(cmd);
                stat!(SNAPSHOT_APPLIED, 1);
            }
        }
        stop
    }

    /// D2 : applique les commandes de la lane jusqu'à la frontière avant toute commande mailbox suivante.
    /// Époque différente (lane recréée) : la frontière n'est pas comparable, drainage conservateur borné d'une capacité.
    pub(super) fn barrier(&mut self, lane: u32, epoch: u64, frontier: u64, mut apply: impl FnMut(Cmd) -> bool) -> bool {
        let Some(l) = self.lanes.iter_mut().find(|l| l.lane == lane) else { return false };
        let mut stop = false;
        if l.epoch == epoch {
            // La frontière atteste l'APPLICATION : l'instantané (consommé physiquement, non appliqué) ne l'est que jusqu'à elle.
            while l.applied < frontier {
                let Some(cmd) = l.buf.pop_front() else { break };
                l.applied += 1;
                stop |= apply(cmd);
                stat!(CAUSAL_DRAINED, 1);
            }
            if l.applied < frontier {
                let n = l.c.drain_until(frontier, |cmd| stop |= apply(cmd));
                l.applied += n;
                stat!(CAUSAL_DRAINED, n);
            }
        } else {
            while let Some(cmd) = l.buf.pop_front() {
                l.applied += 1;
                stop |= apply(cmd);
                stat!(CAUSAL_DRAINED, 1);
            }
            let mut n = 0;
            while n < super::SPSC_STALE_EPOCH_BOUND {
                match l.c.try_pop() {
                    Some(cmd) => {
                        l.applied += 1;
                        stop |= apply(cmd);
                        n += 1;
                    }
                    None => break,
                }
            }
            stat!(CAUSAL_DRAINED, n);
        }
        stop
    }

    /// Extinction : scelle chaque lane puis refuse, par valeur et dans l'ordre, tout ce qui n'a pas été appliqué
    /// (instantané inclus). Non-exécution prouvée : rien de ces commandes n'a touché le shard.
    pub(super) fn close_and_refuse(&mut self, e: &EngineError) {
        for l in &mut self.lanes {
            let guard = |cmd: Cmd| {
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| refuse_cmd(cmd, e)));
                if let Err(p) = r {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(p)));
                }
            };
            while let Some(cmd) = l.buf.pop_front() {
                guard(cmd);
            }
            l.c.close_and_drain(guard);
        }
    }
}

/// Crée les lanes (réacteur × shard) : un `LaneSet` par shard et un `ProducerSide` par réacteur. `txs[s]` : mailbox du shard `s`.
pub(super) fn build(opts: SpscOpts, txs: &[SyncSender<Cmd>], mailbox_capacity: usize) -> Result<(Vec<LaneSet>, Vec<ProducerSide>), String> {
    if opts.producers == 0 || txs.is_empty() {
        return Err("SPSC: aucun producteur ou aucun shard".into());
    }
    solid_engine_spsc::capacity::plan::<Cmd>(opts.producers, txs.len(), opts.slots).map_err(|e| format!("SPSC: capacité refusée avant admission: {e:?}"))?;
    let mut sets: Vec<LaneSet> = Vec::new();
    let mut sides: Vec<ProducerSide> = (0..opts.producers).map(|_| ProducerSide { by_shard: Vec::new() }).collect();
    for (s, tx) in txs.iter().enumerate() {
        let gate = Arc::new(WakeGate::default());
        let mut lanes = Vec::new();
        for (p, side) in sides.iter_mut().enumerate() {
            let (prod, cons) = solid_engine_spsc::channel::<Cmd>(opts.slots).map_err(|e| format!("SPSC: {e:?}"))?;
            let lane = (p * txs.len() + s) as u32;
            let epoch = NEXT_EPOCH.fetch_add(1, Ordering::Relaxed);
            side.by_shard.push(Some(LaneProd { p: prod, gate: gate.clone(), tx: tx.clone(), lane, epoch, barriered: 0 }));
            lanes.push(LaneCons { c: cons, lane, epoch, buf: VecDeque::with_capacity(B_LANE), applied: 0 });
        }
        sets.push(LaneSet { gate, lanes, consumed_since_snapshot: 0, hold_limit: mailbox_capacity + super::MAX_BATCH });
    }
    Ok((sets, sides))
}
