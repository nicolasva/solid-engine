use crate::channel_ref::ChannelRef;
use crate::config::{BackoffStrategy, Config};
use crate::done_table::DoneTable;
use crate::record::{Rd, Record, Wr};
use crate::*;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::sync::Arc;

/// Marqueur du format de snapshot V3 (Exact) : octet de poids fort 0xFF, jamais produit par le format historique (next_reservation <= 2^48).
pub const SNAPSHOT_V3_SENTINEL: u64 = 0xFF00_0000_0000_0003;

const STATES: usize = 6;
const RETENTION_SLOT_SHIFT: u32 = 7;
use crate::incarnation::{next_fence, RESERVATION_MASK};

pub const AUTO_ID_ATTEMPTS: usize = 16;

/// Issue interne d'un push à identifiant automatique ; `Collision` prouve l'absence totale d'effet.
pub enum AutoPush {
    Done(PushOutcome),
    Collision(PushRequest),
}

struct Job {
    id: u128,
    channel: ChannelRef,
    state: JobState,
    priority: u8,
    attempts: u32,
    max_attempts: u32,
    fencing_token: u64,
    reservation_id: u64,
    lease_deadline: u64,
    scheduled_at: u64,
    created_at: u64,
    /// C2.3 (M1) : jeton de naissance local (>= 1), immuable pendant la vie du job, non persisté.
    birth: u64,
    /// Invalide les entrées périmées des files et des heaps (suppression paresseuse).
    seq: u64,
    /// Longueur d'origine, conservée après la libération du payload d'un job terminal.
    payload_len: u32,
    payload: Vec<u8>,
}

/// Trace d'un job terminal (dédoublonnage, `get`, fencing) : sans payload, bail ni réservation.
#[derive(Clone, Copy)]
pub(crate) struct Done {
    pub(crate) fencing_token: u64,
    pub(crate) purge_at: u64,
    /// `created_at` et `scheduled_at` stockés comme écart (ms) en dessous de `purge_at` ; `WIDE` renvoie à `Shard::wide`.
    pub(crate) created_off: u32,
    pub(crate) scheduled_off: u32,
    pub(crate) attempts: u32,
    pub(crate) max_attempts: u32,
    pub(crate) payload_len: u32,
    pub(crate) channel: ChannelRef,
    pub(crate) state: JobState,
    pub(crate) priority: u8,
}

const WIDE: u32 = u32::MAX;

impl Job {
    fn channel_id(&self) -> ChannelRef {
        self.channel
    }
}

impl Done {
    pub(crate) fn channel_id(&self) -> ChannelRef {
        self.channel
    }
}

impl Done {
    pub(crate) const EMPTY: Done = Done {
        fencing_token: 0,
        purge_at: 0,
        created_off: 0,
        scheduled_off: 0,
        attempts: 0,
        max_attempts: 0,
        payload_len: 0,
        channel: ChannelRef::legacy(0),
        state: JobState::Ready,
        priority: 0,
    };
}

/// Clé alignée sur 8 octets : un `u128` impose 16 et gonfle l'emplacement de la table `done` (56 o au lieu de 64).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "slot64", repr(align(16)))]
pub(crate) struct Id(pub(crate) [u64; 2]);

impl Id {
    fn new(v: u128) -> Self {
        Id([v as u64, (v >> 64) as u64])
    }
    fn get(self) -> u128 {
        self.0[0] as u128 | (self.0[1] as u128) << 64
    }
}

fn offset_below(purge_at: u64, t: u64) -> Option<u32> {
    purge_at.checked_sub(t).filter(|d| *d < WIDE as u64).map(|d| d as u32)
}

impl Done {
    /// Renvoie aussi les horodatages exacts quand l'un des deux ne tient pas dans un écart u32 (rare : > 49 jours ou après `purge_at`).
    fn from_job(j: &Job, purge_at: u64) -> (Self, Option<(u64, u64)>) {
        let offs = offset_below(purge_at, j.created_at).zip(offset_below(purge_at, j.scheduled_at));
        let (created_off, scheduled_off) = offs.unwrap_or((WIDE, WIDE));
        let d = Done {
            fencing_token: j.fencing_token,
            purge_at,
            created_off,
            scheduled_off,
            attempts: j.attempts,
            max_attempts: j.max_attempts,
            payload_len: j.payload_len,
            channel: j.channel,
            state: j.state,
            priority: j.priority,
        };
        (d, offs.is_none().then_some((j.created_at, j.scheduled_at)))
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct MemReport {
    pub active_jobs: usize,
    pub active_capacity: usize,
    pub done_entries: usize,
    pub done_capacity: usize,
    pub done_entry_size: usize,
    pub done_slot_size: usize,
    pub done_table_bytes: usize,
    pub retention_slices: usize,
    pub retention_entries: usize,
    pub retention_capacity: usize,
    pub retention_bytes: usize,
    pub done_rehashes: u64,
    pub done_rehash_max_us: u64,
    pub done_rehash_total_us: u64,
    pub done_max_probe: u32,
    pub done_shrinks: u64,
    pub done_shrink_max_us: u64,
}

#[derive(Default)]
struct Queue {
    ready: BTreeMap<u8, VecDeque<(u128, u64)>>,
}

const LEASES_COMPACT_MIN: usize = 4096;

type Deadline = Reverse<(u64, u128, u64)>;

/// État exclusif d'un shard. Un seul thread le modifie : aucun verrou interne.
/// Toutes les méthodes reçoivent `now` (ms UTC) pour rester déterministes.
pub struct Shard {
    id: u16,
    cfg: Arc<Config>,
    jobs: HashMap<u128, Job>,
    done: DoneTable,
    last_tick: u64,
    /// F-R2 : plus grande échéance `purge_at` d'une trace terminale purgée PAR CE PROCESSUS (la purge n'est pas journalisée). Un Push créé après
    /// une purge doit porter `created_at >= purge_hw`, sinon le rejeu (qui garde la trace jusqu'à ce Push) le refuserait. Mémoire locale au
    /// propriétaire du shard, jamais persistée : un processus neuf n'a purgé aucune trace, donc la valeur initiale 0 est exacte.
    purge_hw: u64,
    shrink_pending: bool,
    shrink_finished: bool,
    /// Horodatages exacts des rares jobs terminés dont l'écart à `purge_at` ne tient pas dans un u32.
    wide: HashMap<Id, (u64, u64)>,
    queues: HashMap<ChannelRef, Queue>,
    counts: HashMap<ChannelRef, [u64; STATES]>,
    scheduled: BinaryHeap<Deadline>,
    leases: BinaryHeap<Deadline>,
    /// Identifiants des jobs terminaux par tranche d'échéance (`purge_at >> RETENTION_SLOT_SHIFT`), dans l'ordre d'insertion.
    retention: BTreeMap<u64, VecDeque<u128>>,
    retention_len: usize,
    /// Taille du tas de leases au-delà de laquelle on le compacte (les ACK laissent des entrées périmées).
    leases_compact_at: usize,
    next_seq: u64,
    /// Prochain jeton de naissance (u64, jamais enroulé : épuisement = refus des créations).
    next_birth: u64,
    next_reservation: u64,
    /// AD-5 : incarnation du shard (0 = historique/tests ; le moteur n'ouvre un shard qu'avec une incarnation >= 1).
    incarnation: u32,
    /// C2.1 : faux pour un shard issu de `recover_shard` (état reconstruit, sans incarnation établie) : les opérations
    /// worker sont refusées avant tout effet jusqu'à `set_incarnation`.
    recovered_only: bool,
    /// G3-b2-R1 : vrai pour un shard configuré Balanced ou Strict tant qu'aucune incarnation n'est établie : les admissions
    /// (push) sont refusées. Distinct de `recovered_only` pour ne pas changer le comportement des shards « état reconstruit ».
    durable_unestablished: bool,
    /// G3-b2-R1 : identité de cet objet (jamais 0) et contexte de récupération (autorité, répertoire canonique) auquel il est lié.
    instance: u64,
    recovery_ctx: Option<Box<(u64, std::path::PathBuf)>>,
    /// Vrai dès qu'un jeton de fencing a été émis : l'incarnation ne peut plus être établie (G3-a2).
    fence_issued: bool,
    rng: u64,
    counters: Stats,
    became_ready: bool,
    logging: bool,
    log: Vec<Record>,
    /// C1 expérimental : contrôleur de capacité Push-only (None = comportement inchangé) et Push admis du lot en cours.
    capacity: Option<Arc<crate::capacity::CapacityController>>,
    pressure: Option<Arc<crate::capacity::ShardPressure>>,
    tickets: Tickets,
}

/// Push admis du lot en cours, pas encore transférés à un `Credit`. S'ils sont détruits avant `take_credit`, la marge
/// de rotation abandonnée est enregistrée comme gelée (diagnostic seulement : ni `used` ni aucune restitution).
struct Tickets {
    n: u64,
    bytes: u64,
    ctl: Option<Arc<crate::capacity::CapacityController>>,
}

impl Drop for Tickets {
    fn drop(&mut self) {
        if self.n > 0 {
            if let Some(c) = &self.ctl {
                c.note_abandoned_tickets(self.n);
            }
        }
    }
}

enum Popped {
    Id(u128),
    Empty,
    OverBudget,
}

/// Identités d'objets `Shard` : compteur de processus incrémenté à la construction (jamais sur le chemin des commandes).
static NEXT_SHARD_INSTANCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl Shard {
    pub fn id(&self) -> u16 {
        self.id
    }

    pub fn new(id: u16, cfg: Arc<Config>) -> Self {
        let durable_unestablished = cfg.storage.durability != crate::config::Durability::Memory;
        Self {
            id,
            cfg,
            jobs: HashMap::new(),
            done: DoneTable::default(),
            last_tick: 0,
            purge_hw: 0,
            shrink_pending: false,
            shrink_finished: false,
            wide: HashMap::new(),
            queues: HashMap::new(),
            counts: HashMap::new(),
            scheduled: BinaryHeap::new(),
            leases: BinaryHeap::new(),
            retention: BTreeMap::new(),
            retention_len: 0,
            leases_compact_at: LEASES_COMPACT_MIN,
            next_seq: 1,
            next_birth: 1,
            next_reservation: 1,
            incarnation: 0,
            recovered_only: false,
            durable_unestablished,
            instance: NEXT_SHARD_INSTANCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            recovery_ctx: None,
            fence_issued: false,
            rng: 0x9E37_79B9_7F4A_7C15 ^ ((id as u64 + 1) << 32) ^ now_ms(),
            counters: Stats::default(),
            became_ready: false,
            logging: false,
            log: Vec::new(),
            capacity: None,
            pressure: None,
            tickets: Tickets { n: 0, bytes: 0, ctl: None },
        }
    }

    pub(crate) fn instance(&self) -> u64 {
        self.instance
    }

    pub(crate) fn recovery_context(&self) -> Option<(u64, &std::path::Path)> {
        self.recovery_ctx.as_deref().map(|(a, p)| (*a, p.as_path()))
    }

    /// Liaison unique au contexte de récupération (voir `incarnation::file::bind_recovery`).
    pub(crate) fn bind_recovery_context(&mut self, authority: u64, canon: std::path::PathBuf) -> std::result::Result<(), crate::incarnation::file::EstablishError> {
        if self.recovery_ctx.is_some() {
            return Err(crate::incarnation::file::EstablishError::Corrupt(format!("shard {}: contexte de récupération déjà lié", self.id)));
        }
        self.recovery_ctx = Some(Box::new((authority, canon)));
        Ok(())
    }

    /// AD-5 (G3-a2) : établit l'incarnation en consommant un `IncarnationGrant` lié à ce shard. Transition unique 0 → n :
    /// refusée si le shard a déjà une incarnation ou si un jeton de fencing a déjà été émis (admissions ouvertes).
    pub fn establish_incarnation(&mut self, grant: crate::incarnation::IncarnationGrant) -> std::result::Result<(), crate::incarnation::GrantError> {
        use crate::incarnation::GrantError;
        if grant.shard() != self.id {
            return Err(GrantError::ShardMismatch);
        }
        if grant.incarnation() == 0 {
            return Err(GrantError::Zero);
        }
        // G3-b2-R1 : un grant durable n'est accepté que par l'objet Shard dont l'état a été observé et que par l'autorité
        // à laquelle il a été lié ; le grant de test (instance 0) n'existe que sous `test`/`test-support`.
        if grant.is_durable() && !(cfg!(any(test, feature = "test-support")) && grant.instance() == 0) {
            if grant.instance() != self.instance {
                return Err(GrantError::ForeignShardInstance);
            }
            if self.recovery_ctx.as_deref().map(|c| c.0) != Some(grant.authority()) {
                return Err(GrantError::ForeignAuthority);
            }
        }
        if !grant.is_durable() && self.cfg.storage.durability != crate::config::Durability::Memory {
            return Err(GrantError::NotDurable);
        }
        if self.incarnation != 0 {
            return Err(GrantError::AlreadyEstablished);
        }
        if self.fence_issued {
            return Err(GrantError::AdmissionsOpen);
        }
        if grant.incarnation() <= self.max_fence_incarnation() {
            return Err(GrantError::NotAboveState);
        }
        self.incarnation = grant.incarnation();
        self.recovered_only = false;
        self.durable_unestablished = false;
        Ok(())
    }

    /// Historique (tests uniquement, feature `test-support` absente des builds ordinaires) : fixe l'incarnation sans jeton.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_incarnation(&mut self, inc: u32) {
        assert!(inc >= 1, "incarnation 0 réservée aux tokens historiques");
        self.incarnation = inc;
        self.recovered_only = false;
        self.durable_unestablished = false;
    }

    /// C2.1 : marque le shard comme simple état reconstruit (non opérationnel) tant qu'aucune incarnation n'est fixée.
    pub fn mark_recovered_only(&mut self) {
        self.recovered_only = self.incarnation == 0;
    }

    fn require_operational(&self) -> Result<()> {
        if self.recovered_only {
            return Err(EngineError::not_executed(ErrorCode::Internal, "shard_not_operational"));
        }
        self.require_established()
    }

    /// G3-b2-R1 : refuse toute commande métier externe (push, claim, ack, nack, extend, cancel) sur un shard durable dont
    /// l'incarnation n'est pas établie. Ne couvre pas les opérations internes de récupération (`apply`, `finish_recovery`, `tick`),
    /// qui n'émettent ni jeton de fencing ni admission nouvelle.
    fn require_established(&self) -> Result<()> {
        if self.durable_unestablished {
            return Err(EngineError::not_executed(ErrorCode::Internal, "shard_not_established"));
        }
        Ok(())
    }

    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }

    /// Memory : base aléatoire du compteur de réservation, dans [1, 2^47). Refusée si le shard a déjà attribué ou
    /// récupéré une réservation.
    pub fn seed_reservation_counter(&mut self, base: u64) {
        assert!(self.next_reservation == 1 && (1..(1 << 47)).contains(&base));
        self.next_reservation = base;
    }

    /// Plus grande incarnation observée dans les tokens (jobs actifs et terminés) : sert à l'établissement durable.
    pub fn max_fence_incarnation(&self) -> u32 {
        let active = self.jobs.values().map(|j| crate::incarnation::token_incarnation(j.fencing_token)).max().unwrap_or(0);
        let done = self.done.iter().map(|(_, d)| crate::incarnation::token_incarnation(d.fencing_token)).max().unwrap_or(0);
        active.max(done)
    }

    /// Vrai si le shard ne contient aucun job (récupéré ou non).
    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty() && self.done.len() == 0
    }

    /// Active l'émission des enregistrements WAL (désactivée en mode mémoire et pendant le replay).
    pub fn set_logging(&mut self, on: bool) {
        self.logging = on;
    }

    /// Enregistrements produits depuis le dernier appel, dans l'ordre d'application.
    pub fn take_log(&mut self) -> Vec<Record> {
        std::mem::take(&mut self.log)
    }

    pub fn set_capacity(&mut self, c: Option<Arc<crate::capacity::CapacityController>>) {
        self.pressure = c.as_ref().filter(|c| c.pressure_enabled()).map(|c| c.pressure_handle(self.id));
        self.tickets.ctl = c.clone();
        self.capacity = c;
    }

    pub fn capacity_ctl(&self) -> Option<&Arc<crate::capacity::CapacityController>> {
        self.capacity.as_ref()
    }

    /// C1c : contrôleur et état de pression du shard, seulement si le snapshot sous pression est actif.
    pub fn pressure(&self) -> Option<(&Arc<crate::capacity::CapacityController>, &Arc<crate::capacity::ShardPressure>)> {
        self.capacity.as_ref().zip(self.pressure.as_ref())
    }

    /// Crédit des Push admis dans le lot retourné par `take_log` : à appeler juste après, sans mutation entre les deux.
    pub fn take_credit(&mut self) -> Option<crate::capacity::Credit> {
        let n = std::mem::take(&mut self.tickets.n);
        let bytes = std::mem::take(&mut self.tickets.bytes);
        self.capacity.as_ref().and_then(|c| crate::capacity::Credit::new(c.clone(), n, bytes))
    }

    /// Applique une mutation et la journalise : un seul chemin pour le live et le replay.
    fn commit(&mut self, rec: Record) {
        if !self.logging {
            // Rien à journaliser : le payload passe dans le job sans copie.
            if let Record::Push { job_id, channel_id, priority, max_attempts, created_at, scheduled_at, payload } = rec {
                self.insert_pushed(job_id, ChannelRef::legacy(channel_id), priority, max_attempts, created_at, scheduled_at, payload);
            } else if let Record::PushExact { job_id, channel, priority, max_attempts, created_at, scheduled_at, payload } = rec {
                self.insert_pushed(job_id, channel, priority, max_attempts, created_at, scheduled_at, payload);
            } else {
                self.apply_unchecked(&rec);
            }
            return;
        }
        self.apply_unchecked(&rec);
        self.log.push(rec);
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_pushed(&mut self, job_id: u128, channel: ChannelRef, priority: u8, max_attempts: u32, created_at: u64, scheduled_at: u64, payload: Vec<u8>) {
        let birth = self.alloc_birth().expect("birth_counter_exhausted : refusé en amont par admit_push");
        let job = Job {
            id: job_id,
            channel,
            state: JobState::Ready,
            priority,
            attempts: 0,
            max_attempts,
            fencing_token: 0,
            reservation_id: 0,
            lease_deadline: 0,
            scheduled_at,
            created_at,
            birth,
            seq: 0,
            payload_len: payload.len() as u32,
            payload,
        };
        self.bump(channel, JobState::Ready, 1);
        self.jobs.insert(job_id, job);
        if scheduled_at > created_at {
            self.schedule(job_id, scheduled_at);
        } else {
            self.make_ready(job_id);
        }
    }

    /// Attribue un jeton de naissance : arithmétique vérifiée, jamais d'enroulement ni de réutilisation.
    fn alloc_birth(&mut self) -> std::result::Result<u64, String> {
        let birth = self.next_birth;
        self.next_birth = birth.checked_add(1).ok_or_else(|| "birth_counter_exhausted".to_string())?;
        Ok(birth)
    }

    /// Prépare l'exhaustion : vrai si une création de plus est possible.
    fn can_alloc_birth(&self) -> bool {
        self.next_birth.checked_add(1).is_some()
    }

    #[cfg(any(test, feature = "test-state-hooks"))]
    #[doc(hidden)]
    pub fn force_next_birth(&mut self, v: u64) {
        self.next_birth = v;
    }

    #[doc(hidden)]
    pub fn size_of_job() -> usize {
        std::mem::size_of::<Job>()
    }

    fn drop_done(&mut self, id: u128) {
        if let Some(d) = self.done.remove(&Id::new(id)) {
            if d.created_off == WIDE {
                self.wide.remove(&Id::new(id));
            }
            let c = &mut self.counts.entry(d.channel_id()).or_insert([0; STATES])[d.state as usize];
            *c = c.wrapping_add_signed(-1);
        }
    }

    /// Rejoue un enregistrement (récupération). Un Push incompatible avec l'état déjà reconstruit est refusé sans
    /// aucune mutation (jamais d'écrasement silencieux) ; une réutilisation légitime après purge de la trace terminale
    /// et la répétition identique d'un Push restent acceptées.
    pub fn apply(&mut self, rec: &Record) -> std::result::Result<(), String> {
        let push = match rec {
            Record::Push { job_id, channel_id, created_at, payload, .. } => Some((*job_id, ChannelRef::legacy(*channel_id), *created_at, payload)),
            Record::PushExact { job_id, channel, created_at, payload, .. } => Some((*job_id, *channel, *created_at, payload)),
            _ => None,
        };
        if let Some((job_id, channel, created_at, payload)) = push {
            if let Some(j) = self.jobs.get(&job_id) {
                if j.channel_id() == channel && j.created_at == created_at && j.payload == *payload {
                    return Ok(());
                }
                return Err(format!(
                    "replay_conflict: Push job_id={job_id:#x} channel {:?} on an active job of channel {:?}",
                    channel.kind(),
                    j.channel_id().kind()
                ));
            }
            if let Some(d) = self.done.get(&Id::new(job_id)) {
                if d.purge_at > created_at {
                    return Err(format!(
                        "replay_conflict: Push job_id={job_id:#x} while its terminal trace (channel {:?}) is retained until {} > {created_at}",
                        d.channel_id().kind(), d.purge_at
                    ));
                }
                self.drop_done(job_id);
            }
            if !self.can_alloc_birth() {
                return Err("birth_counter_exhausted".into());
            }
        }
        self.apply_unchecked(rec);
        Ok(())
    }

    fn apply_unchecked(&mut self, rec: &Record) {
        match rec {
            Record::Push { job_id, channel_id, priority, max_attempts, created_at, scheduled_at, payload } => {
                self.insert_pushed(*job_id, ChannelRef::legacy(*channel_id), *priority, *max_attempts, *created_at, *scheduled_at, payload.clone());
            }
            Record::PushExact { job_id, channel, priority, max_attempts, created_at, scheduled_at, payload } => {
                self.insert_pushed(*job_id, *channel, *priority, *max_attempts, *created_at, *scheduled_at, payload.clone());
            }
            Record::Claim { job_id, reservation_id, fencing_token, lease_deadline } => {
                let Some(job) = self.jobs.get_mut(job_id) else { return };
                job.attempts += 1;
                job.fencing_token = *fencing_token;
                job.reservation_id = *reservation_id;
                job.lease_deadline = *lease_deadline;
                self.next_reservation = self.next_reservation.max((reservation_id & RESERVATION_MASK) + 1);
                self.set_state(*job_id, JobState::Claimed);
                self.leases.push(Reverse((*lease_deadline, *job_id, *fencing_token)));
            }
            Record::Extend { job_id, lease_deadline } => {
                let Some(job) = self.jobs.get_mut(job_id) else { return };
                job.lease_deadline = job.lease_deadline.max(*lease_deadline);
                let (deadline, fence) = (job.lease_deadline, job.fencing_token);
                self.leases.push(Reverse((deadline, *job_id, fence)));
            }
            Record::Ack { job_id, at } => {
                if self.jobs.contains_key(job_id) {
                    self.set_state(*job_id, JobState::Completed);
                    self.finish(*job_id, at + self.cfg.jobs.completed_retention_ms);
                }
            }
            Record::Retry { job_id, at, scheduled_at } => {
                let Some(job) = self.jobs.get_mut(job_id) else { return };
                job.lease_deadline = 0;
                job.scheduled_at = *scheduled_at;
                if scheduled_at <= at {
                    self.make_ready(*job_id);
                } else {
                    self.schedule(*job_id, *scheduled_at);
                }
            }
            Record::Dead { job_id, at } => {
                if let Some(job) = self.jobs.get_mut(job_id) {
                    job.lease_deadline = 0;
                    self.set_state(*job_id, JobState::Dead);
                    self.finish(*job_id, at + self.cfg.jobs.dead_retention_ms);
                }
            }
            Record::Cancel { job_id, at } => {
                if self.jobs.contains_key(job_id) {
                    self.set_state(*job_id, JobState::Cancelled);
                    self.finish(*job_id, at + self.cfg.jobs.completed_retention_ms);
                }
            }
        }
    }

    /// Fin de récupération : les réservations de l'ancienne incarnation sont invalidées
    /// (journalisées) avant toute nouvelle attribution, puis les jobs sont replanifiés.
    pub fn finish_recovery(&mut self, now: u64) {
        let claimed: Vec<u128> =
            self.jobs.values().filter(|j| j.state == JobState::Claimed).map(|j| j.id).collect();
        for id in claimed {
            self.retry_or_die(id, Some(0), now);
        }
        self.tick(now);
    }

    /// Prochaine échéance (ms UTC) à traiter, pour dormir sans polling.
    /// Tailles des structures internes, pour diagnostiquer la mémoire :
    /// (jobs, capacité de la table, rétention, leases, planifiés, entrées de file prêtes).
    pub fn sizes(&self) -> [usize; 6] {
        let ready = self.queues.values().map(|q| q.ready.values().map(|d| d.len()).sum::<usize>()).sum();
        [self.jobs.len() + self.done.len(), self.jobs.capacity() + self.done.capacity(), self.retention_len, self.leases.len(), self.scheduled.len(), ready]
    }

    /// Répartition estimée de la mémoire des jobs terminés et de la rétention (diagnostic).
    pub fn mem_report(&self) -> MemReport {
        let slot = std::mem::size_of::<(Id, Done)>();
        MemReport {
            active_jobs: self.jobs.len(),
            active_capacity: self.jobs.capacity(),
            done_entries: self.done.len(),
            done_capacity: self.done.capacity(),
            done_entry_size: std::mem::size_of::<Done>(),
            done_slot_size: slot,
            done_table_bytes: self.done.table_bytes(),
            done_rehashes: self.done.stats().rehashes,
            done_rehash_max_us: self.done.stats().rehash_max_us,
            done_rehash_total_us: self.done.stats().rehash_total_us,
            done_max_probe: self.done.stats().max_probe,
            done_shrinks: self.done.stats().shrinks,
            done_shrink_max_us: self.done.stats().shrink_max_us,
            retention_slices: self.retention.len(),
            retention_entries: self.retention_len,
            retention_capacity: self.retention.values().map(|q| q.capacity()).sum(),
            retention_bytes: self.retention.values().map(|q| q.capacity() * 16).sum::<usize>() + self.retention.len() * (std::mem::size_of::<VecDeque<u128>>() + 8),
        }
    }

    pub fn next_deadline(&self) -> Option<u64> {
        [
            self.scheduled.peek().map(|Reverse((t, _, _))| *t),
            self.leases.peek().map(|Reverse((t, _, _))| *t),
            self.retention
                .first_key_value()
                .and_then(|(_, q)| q.front())
                .and_then(|id| self.done.get(&Id::new(*id)))
                .map(|d| d.purge_at),
            // La réduction de la table `done` avance d'une sous-table par tick : il faut se réveiller pour la finir.
            self.shrink_pending.then_some(self.last_tick + 1),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Vrai (et réinitialisé) si au moins un job est devenu disponible depuis le dernier appel.
    pub fn take_ready_flag(&mut self) -> bool {
        std::mem::take(&mut self.became_ready)
    }

    pub fn tick(&mut self, now: u64) {
        self.last_tick = now;
        while let Some(&Reverse((t, id, seq))) = self.scheduled.peek() {
            if t > now {
                break;
            }
            self.scheduled.pop();
            if self.jobs.get(&id).is_some_and(|j| j.state == JobState::Scheduled && j.seq == seq) {
                self.make_ready(id);
            }
        }
        while let Some(&Reverse((t, id, fence))) = self.leases.peek() {
            if t > now {
                break;
            }
            self.leases.pop();
            let valid = self.jobs.get(&id).is_some_and(|j| {
                j.state == JobState::Claimed && j.lease_deadline == t && j.fencing_token == fence
            });
            if valid {
                self.counters.lease_expirations += 1;
                self.retry_or_die(id, None, now);
            }
        }
        // Les tranches suivent l'ordre d'insertion : une échéance hors ordre peut retarder une purge
        // (d'au plus une tranche), jamais l'avancer.
        while let Some(mut slot) = self.retention.first_entry() {
            let q = slot.get_mut();
            while let Some(&id) = q.front() {
                if self.done.get(&Id::new(id)).is_some_and(|d| d.purge_at > now) {
                    break;
                }
                q.pop_front();
                self.retention_len -= 1;
                if let Some(d) = self.done.remove(&Id::new(id)) {
                    self.purge_hw = self.purge_hw.max(d.purge_at);
                    if d.created_off == WIDE {
                        self.wide.remove(&Id::new(id));
                    }
                    let c = &mut self.counts.entry(d.channel_id()).or_insert([0; STATES])[d.state as usize];
                    *c = c.wrapping_add_signed(-1);
                }
            }
            if !q.is_empty() {
                break;
            }
            slot.remove();
        }
        if self.leases.len() > self.leases_compact_at {
            let jobs = &self.jobs;
            self.leases.retain(|Reverse((t, id, fence))| {
                jobs.get(id).is_some_and(|j| {
                    j.state == JobState::Claimed && j.lease_deadline == *t && j.fencing_token == *fence
                })
            });
            self.leases.shrink_to_fit();
            self.leases_compact_at = 2 * self.leases.len() + LEASES_COMPACT_MIN;
        }
        // La table ne rétrécit jamais seule : on la réduit quand l'écart de capacité devient grand
        // (rare, donc le coût du rehash est amorti).
        if self.jobs.capacity() > 4 * self.jobs.len() + 1024 {
            self.jobs.shrink_to(self.jobs.len() * 2 + 1024);
        }
        let was_pending = self.shrink_pending;
        self.shrink_pending = self.done.capacity() > 4 * self.done.len() + 1024 && self.done.shrink_to(self.done.len() * 2 + 1024);
        self.shrink_finished |= was_pending && !self.shrink_pending;
    }

    /// Vrai (et réinitialisé) quand la réduction de la table `done` vient de se terminer : bon moment pour rendre la mémoire libre à l'OS.
    pub fn take_shrink_finished(&mut self) -> bool {
        std::mem::take(&mut self.shrink_finished)
    }

    pub fn push(&mut self, req: PushRequest, now: u64) -> Result<PushOutcome> {
        self.push_ref(ChannelRef::legacy(req.channel_id), req, now)
    }

    /// Push vers une référence de channel quelconque (Legacy ou Exact). `req.channel_id` est ignoré : `channel` fait foi.
    /// Une référence Exact produit un record de type 8 ; l'appelant garantit qu'elle provient du registre CHANNELS durable.
    pub fn push_ref(&mut self, channel: ChannelRef, req: PushRequest, now: u64) -> Result<PushOutcome> {
        self.tick(now);
        if req.payload.len() > self.cfg.limits.max_payload_bytes {
            return Err(EngineError::new(ErrorCode::PayloadTooLarge, "payload exceeds max_payload_bytes"));
        }
        let id = if req.job_id == 0 { self.generate_id(now) } else { req.job_id };
        // C2.3 D2-locale : un id connu (actif ou trace retenue) n'est un doublon que dans le même channel ; sinon conflit, sans effet.
        let known = match self.jobs.get(&id) {
            Some(j) => Some(j.channel_id()),
            None => self.done.get(&Id::new(id)).map(|d| d.channel_id()),
        };
        if let Some(ch) = known {
            if ch != channel {
                return Err(id_conflict());
            }
            return Ok(PushOutcome { job_id: id, duplicate: true });
        }
        self.admit_push(channel, req, id, now)
    }

    /// Push marqué : pour un identifiant automatique (`auto`), un identifiant déjà connu n'est jamais un doublon : aucune
    /// insertion n'a lieu et la requête est rendue (`Collision`), détection et insertion dans le même tour du shard.
    pub fn push_marked(&mut self, req: PushRequest, auto: bool, now: u64) -> Result<AutoPush> {
        if !auto {
            return self.push(req, now).map(AutoPush::Done);
        }
        self.tick(now);
        if req.payload.len() > self.cfg.limits.max_payload_bytes {
            return Err(EngineError::new(ErrorCode::PayloadTooLarge, "payload exceeds max_payload_bytes"));
        }
        let id = req.job_id;
        if id == 0 || self.jobs.contains_key(&id) || self.done.contains_key(&Id::new(id)) {
            return Ok(AutoPush::Collision(req));
        }
        self.admit_push(ChannelRef::legacy(req.channel_id), req, id, now).map(AutoPush::Done)
    }

    /// C2.4-c3 : comme `push_marked`, pour une référence quelconque (`req.channel_id` ignoré). Un identifiant automatique déjà connu
    /// n'est jamais un doublon : aucune insertion, la requête est rendue (`Collision`).
    pub fn push_ref_marked(&mut self, channel: ChannelRef, req: PushRequest, auto: bool, now: u64) -> Result<AutoPush> {
        if !auto {
            return self.push_ref(channel, req, now).map(AutoPush::Done);
        }
        self.tick(now);
        if req.payload.len() > self.cfg.limits.max_payload_bytes {
            return Err(EngineError::new(ErrorCode::PayloadTooLarge, "payload exceeds max_payload_bytes"));
        }
        let id = req.job_id;
        if id == 0 || self.jobs.contains_key(&id) || self.done.contains_key(&Id::new(id)) {
            return Ok(AutoPush::Collision(req));
        }
        self.admit_push(channel, req, id, now).map(AutoPush::Done)
    }

    /// Push d'un job sans identifiant : `next` fournit les identifiants candidats (None = épuisé). Un candidat déjà connu
    /// (actif ou terminé) est écarté, jamais déclaré doublon ; au plus `AUTO_ID_ATTEMPTS` candidats sont essayés.
    pub fn push_auto(&mut self, req: PushRequest, now: u64, mut next: impl FnMut() -> Option<u128>) -> Result<PushOutcome> {
        self.tick(now);
        if req.payload.len() > self.cfg.limits.max_payload_bytes {
            return Err(EngineError::new(ErrorCode::PayloadTooLarge, "payload exceeds max_payload_bytes"));
        }
        for _ in 0..AUTO_ID_ATTEMPTS {
            let Some(id) = next() else {
                return Err(EngineError::new(ErrorCode::Internal, "auto_id_counter_exhausted"));
            };
            if id == 0 || self.jobs.contains_key(&id) || self.done.contains_key(&Id::new(id)) {
                continue;
            }
            return self.admit_push(ChannelRef::legacy(req.channel_id), req, id, now);
        }
        Err(EngineError::new(ErrorCode::Internal, "auto_id_collisions"))
    }

    fn admit_push(&mut self, channel: ChannelRef, req: PushRequest, id: u128, now: u64) -> Result<PushOutcome> {
        self.require_established()?;
        // Le record Exact (type 8) est plus long de 2 octets : la réservation de capacité reste exacte.
        let extra = if channel.is_exact() { 2 } else { 0 };
        if !self.can_alloc_birth() {
            return Err(EngineError::new(ErrorCode::Internal, "birth_counter_exhausted"));
        }
        if self.jobs.len() + self.done.len() >= self.cfg.limits.max_jobs_per_shard {
            return Err(EngineError::new(ErrorCode::Overloaded, "shard job limit reached"));
        }
        if self.logging {
            if let Some(c) = &self.capacity {
                // Réservation avant toute mutation ; `commit` est infaillible : pas d'annulation à prévoir.
                if !c.try_reserve(req.payload.len() + extra) {
                    c.on_refusal(self.id, req.payload.len() + extra);
                    return Err(EngineError::new(ErrorCode::Overloaded, "wal_capacity_exhausted"));
                }
                self.tickets.n += 1;
                self.tickets.bytes += crate::capacity::PUSH_FIXED + (req.payload.len() + extra) as u64;
            }
        }
        let max_attempts =
            if req.max_attempts == 0 { self.cfg.jobs.default_max_attempts } else { req.max_attempts };
        self.counters.pushed += 1;
        // F-R2 : seule la date de création est bornée (jamais l'horloge, ni les leases, retries ou rétentions). Sans recul d'horloge
        // (`created_at == now`) le record est identique à l'ancien. Sinon l'échéance voulue est conservée, sauf pour un délai > 0 qui doit
        // rester strictement postérieur à `created_at` : l'état Scheduled/Ready est dérivé de `scheduled_at > created_at` au rejeu.
        let created_at = now.max(self.purge_hw);
        let due = now.saturating_add(req.delay_ms);
        let scheduled_at = if created_at == now || req.delay_ms == 0 { due } else { due.max(created_at.saturating_add(1)) };
        let priority = req.priority;
        self.commit(match channel.legacy_id() {
            Some(channel_id) => Record::Push { job_id: id, channel_id, priority, max_attempts, created_at, scheduled_at, payload: req.payload },
            None => Record::PushExact { job_id: id, channel, priority, max_attempts, created_at, scheduled_at, payload: req.payload },
        });
        Ok(PushOutcome { job_id: id, duplicate: false })
    }

    /// Plafond (octets) du corps d'une réponse `ClaimBatch` ou d'une trame `Dispatch`.
    pub fn claim_response_max_bytes(&self) -> usize {
        self.cfg.limits.claim_response_max_bytes
    }

    pub fn claim(&mut self, channel_id: u16, lease_ms: u32, now: u64) -> Result<Option<ClaimedJob>> {
        self.claim_ref(ChannelRef::legacy(channel_id), lease_ms, now)
    }

    pub fn claim_ref(&mut self, channel: ChannelRef, lease_ms: u32, now: u64) -> Result<Option<ClaimedJob>> {
        self.claim_ref_with(channel, lease_ms, now, |c, payload| ClaimedJob {
            job_id: c.job_id,
            reservation_id: c.reservation_id,
            fencing_token: c.fencing_token,
            lease_deadline: c.lease_deadline,
            attempts: c.attempts,
            payload: payload.to_vec(),
        })
    }

    /// Comme `claim`, mais `f` lit le payload en place : aucune copie ni allocation pour l'appelant.
    pub fn claim_with<R>(
        &mut self,
        channel_id: u16,
        lease_ms: u32,
        now: u64,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<Option<R>> {
        self.claim_ref_with(ChannelRef::legacy(channel_id), lease_ms, now, f)
    }

    pub fn claim_ref_with<R>(
        &mut self,
        channel: ChannelRef,
        lease_ms: u32,
        now: u64,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<Option<R>> {
        // P4-c2 (D866/D867) : même plafond que ClaimBatch, vérifié avant toute mutation, dans le tour du propriétaire.
        // Un job qui ne peut pas être représenté reste intact (refus non exécuté), jamais un faux vide.
        let budget = self.cfg.limits.claim_response_max_bytes.saturating_sub(crate::CLAIM_BODY_HEADER_BYTES);
        match self.claim_ref_budgeted(channel, lease_ms, now, budget, f)? {
            ClaimStep::Claimed(r) => Ok(Some(r)),
            ClaimStep::Empty => Ok(None),
            ClaimStep::OverBudget => Err(EngineError::not_executed(ErrorCode::PayloadTooLarge, CLAIM_TOO_LARGE_MSG)),
        }
    }

    /// Comme `claim_with`, sous un budget d'octets encodés (`claimed_job_cost`). Sélection, contrôle du
    /// budget et réservation ont lieu dans le même tour ; un refus (`OverBudget`) n'a aucun effet de claim.
    pub fn claim_budgeted<R>(
        &mut self,
        channel_id: u16,
        lease_ms: u32,
        now: u64,
        budget: usize,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<ClaimStep<R>> {
        self.claim_ref_budgeted(ChannelRef::legacy(channel_id), lease_ms, now, budget, f)
    }

    pub fn claim_ref_budgeted<R>(
        &mut self,
        channel: ChannelRef,
        lease_ms: u32,
        now: u64,
        budget: usize,
        f: impl FnOnce(&ClaimMeta, &[u8]) -> R,
    ) -> Result<ClaimStep<R>> {
        self.require_operational()?;
        self.tick(now);
        let lease_ms = if lease_ms == 0 { self.cfg.jobs.default_lease_ms } else { lease_ms }
            .min(self.cfg.jobs.max_lease_ms);
        // Refus avant tout effet : le compteur de réservation ne wrappe jamais.
        if self.next_reservation > RESERVATION_MASK {
            return Err(EngineError::not_executed(ErrorCode::Internal, "reservation_counter_exhausted"));
        }
        let id = match self.pop_ready_within(channel, budget) {
            Popped::Id(id) => id,
            Popped::Empty => return Ok(ClaimStep::Empty),
            Popped::OverBudget => return Ok(ClaimStep::OverBudget),
        };

        let Ok(fencing_token) = next_fence(self.jobs[&id].fencing_token, self.incarnation) else {
            // Le job redevient prêt sans record ni changement d'état : aucune réservation n'est créée.
            self.make_ready(id);
            return Err(EngineError::not_executed(ErrorCode::Internal, "fencing_epoch_exhausted"));
        };
        self.fence_issued = true;
        let reservation_id = ((self.id as u64) << 48) | self.next_reservation;
        let lease_deadline = now + lease_ms as u64;
        self.commit(Record::Claim { job_id: id, reservation_id, fencing_token, lease_deadline });
        let job = &self.jobs[&id];
        let meta = ClaimMeta { job_id: id, reservation_id, fencing_token, lease_deadline, attempts: job.attempts };
        let out = f(&meta, &job.payload);
        self.counters.claims += 1;
        Ok(ClaimStep::Claimed(out))
    }

    pub fn ack(&mut self, r: Reservation, now: u64) -> Result<()> {
        self.require_operational()?;
        self.tick(now);
        self.validate(&r)?;
        self.commit(Record::Ack { job_id: r.job_id, at: now });
        self.counters.acks += 1;
        Ok(())
    }

    pub fn nack(&mut self, r: Reservation, kind: NackKind, now: u64) -> Result<()> {
        self.require_operational()?;
        self.tick(now);
        self.validate(&r)?;
        self.counters.nacks += 1;
        match kind {
            NackKind::Fail => self.kill(r.job_id, now),
            NackKind::Retry { delay_ms } => self.retry_or_die(r.job_id, delay_ms, now),
        }
        Ok(())
    }

    /// Renouvelle le bail ; retourne la nouvelle échéance. Ne raccourcit jamais un bail.
    pub fn extend_lease(&mut self, r: Reservation, lease_ms: u32, now: u64) -> Result<u64> {
        self.require_operational()?;
        self.tick(now);
        self.validate(&r)?;
        let lease_ms = if lease_ms == 0 { self.cfg.jobs.default_lease_ms } else { lease_ms }
            .min(self.cfg.jobs.max_lease_ms);
        let deadline = self.jobs[&r.job_id].lease_deadline.max(now + lease_ms as u64);
        self.commit(Record::Extend { job_id: r.job_id, lease_deadline: deadline });
        Ok(deadline)
    }

    /// Vue Legacy. Un job Exact n'est pas représentable (`channel_id` est un u16) : refus explicite, jamais de troncature.
    pub fn get(&mut self, job_id: u128, now: u64) -> Result<JobView> {
        let v = self.get_ref(job_id, now)?;
        let channel_id = v.channel.legacy_id().ok_or_else(|| {
            EngineError::new(ErrorCode::InvalidState, "exact channel job is not addressable through the legacy view")
        })?;
        Ok(JobView {
            job_id: v.job_id,
            channel_id,
            state: v.state,
            priority: v.priority,
            attempts: v.attempts,
            max_attempts: v.max_attempts,
            fencing_token: v.fencing_token,
            lease_deadline: v.lease_deadline,
            scheduled_at: v.scheduled_at,
            created_at: v.created_at,
            payload_length: v.payload_length,
        })
    }

    pub fn get_ref(&mut self, job_id: u128, now: u64) -> Result<JobViewRef> {
        self.tick(now);
        if let Some(d) = self.done.get(&Id::new(job_id)) {
            let (created_at, scheduled_at) = self.done_times(Id::new(job_id), d);
            return Ok(JobViewRef {
                job_id,
                channel: d.channel_id(),
                state: d.state,
                priority: d.priority,
                attempts: d.attempts,
                max_attempts: d.max_attempts,
                fencing_token: d.fencing_token,
                lease_deadline: 0,
                scheduled_at,
                created_at,
                payload_length: d.payload_len,
            });
        }
        let j = self.jobs.get(&job_id).ok_or_else(not_found)?;
        Ok(JobViewRef {
            job_id: j.id,
            channel: j.channel_id(),
            state: j.state,
            priority: j.priority,
            attempts: j.attempts,
            max_attempts: j.max_attempts,
            fencing_token: j.fencing_token,
            lease_deadline: j.lease_deadline,
            scheduled_at: j.scheduled_at,
            created_at: j.created_at,
            payload_length: j.payload_len,
        })
    }

    pub fn cancel(&mut self, job_id: u128, now: u64) -> Result<()> {
        self.require_established()?;
        self.tick(now);
        let state = match self.jobs.get(&job_id) {
            Some(j) => j.state,
            None => self.done.get(&Id::new(job_id)).ok_or_else(not_found)?.state,
        };
        if !matches!(state, JobState::Ready | JobState::Scheduled) {
            return Err(EngineError::new(ErrorCode::InvalidState, format!("cannot cancel a {state:?} job")));
        }
        self.commit(Record::Cancel { job_id, at: now });
        Ok(())
    }

    /// Lecture sans effet de bord qui rapporte aussi le jeton de naissance (0 pour une trace terminale).
    pub fn observe(&mut self, job_id: u128, now: u64) -> Result<Observation> {
        let view = self.get(job_id, now)?;
        let birth = if self.done.contains_key(&Id::new(job_id)) { 0 } else { self.jobs.get(&job_id).map_or(0, |j| j.birth) };
        Ok(Observation { view, incarnation: self.incarnation, birth })
    }

    /// Annulation conditionnée à l'identité observée : comparaison et mutation dans le même tour du shard. Un jeton
    /// obsolète (autre incarnation, autre naissance, autre channel, job disparu) ne mute jamais.
    pub fn cancel_if(&mut self, obs: &Observation, now: u64) -> Result<()> {
        self.cancel_if_inner(obs.view.job_id, obs.incarnation, obs.birth, ChannelRef::legacy(obs.view.channel_id), now)
    }

    /// Lecture du job dans le périmètre `(channel, job_id)` : un job d'un autre channel est traité comme absent de ce périmètre.
    pub fn observe_ref(&mut self, channel: ChannelRef, job_id: u128, now: u64) -> Result<ObservationRef> {
        let view = self.get_ref(job_id, now)?;
        if view.channel != channel {
            return Err(not_found());
        }
        let birth = if self.done.contains_key(&Id::new(job_id)) { 0 } else { self.jobs.get(&job_id).map_or(0, |j| j.birth) };
        Ok(ObservationRef { view, incarnation: self.incarnation, birth })
    }

    pub fn cancel_if_ref(&mut self, obs: &ObservationRef, now: u64) -> Result<()> {
        self.cancel_if_inner(obs.view.job_id, obs.incarnation, obs.birth, obs.view.channel, now)
    }

    fn cancel_if_inner(&mut self, job_id: u128, incarnation: u32, birth: u64, channel: ChannelRef, now: u64) -> Result<()> {
        self.require_established()?;
        self.tick(now);
        let changed = |why: &str| IdentityError::IdentityChanged.into_engine_error(why);
        if incarnation != self.incarnation {
            return Err(changed("shard incarnation differs from the observation"));
        }
        let state = match self.jobs.get(&job_id) {
            Some(j) => {
                if birth == 0 || j.birth != birth || j.channel_id() != channel {
                    return Err(changed("job was recreated or replaced since the observation"));
                }
                j.state
            }
            None => match self.done.get(&Id::new(job_id)) {
                Some(d) => d.state,
                None if birth == 0 => return Err(not_found()),
                None => return Err(changed("observed job no longer exists")),
            },
        };
        if !matches!(state, JobState::Ready | JobState::Scheduled) {
            return Err(EngineError::new(ErrorCode::InvalidState, format!("cannot cancel a {state:?} job")));
        }
        self.commit(Record::Cancel { job_id, at: now });
        Ok(())
    }

    pub fn stats(&mut self, channel_id: Option<u16>, now: u64) -> Stats {
        self.stats_ref(channel_id.map(ChannelRef::legacy), now)
    }

    /// `None` agrège tous les channels, Legacy et Exact.
    pub fn stats_ref(&mut self, channel_id: Option<ChannelRef>, now: u64) -> Stats {
        self.tick(now);
        let mut s = self.counters;
        let mut add = |c: &[u64; STATES]| {
            s.ready += c[JobState::Ready as usize];
            s.claimed += c[JobState::Claimed as usize];
            s.completed += c[JobState::Completed as usize];
            s.scheduled += c[JobState::Scheduled as usize];
            s.dead += c[JobState::Dead as usize];
            s.cancelled += c[JobState::Cancelled as usize];
        };
        match channel_id {
            Some(ch) => self.counts.get(&ch).into_iter().for_each(&mut add),
            None => self.counts.values().for_each(&mut add),
        }
        s
    }

    /// État complet du shard (jobs, réservations actives, fencing tokens, échéances).
    /// Les compteurs cumulatifs de `Stats` ne sont pas persistés.
    ///
    /// C2.4-c2 / D88 : un shard sans aucun job Exact produit exactement le format historique (octet pour octet). Dès qu'un job Exact existe
    /// (actif ou trace terminale), le blob est un format V3 distinct : il commence par `SNAPSHOT_V3_SENTINEL` (octet de poids fort 0xFF, impossible
    /// pour un `next_reservation` <= 2^48) et chaque référence de channel y est écrite en 4 octets (`ChannelRef::to_wire`).
    pub fn encode_snapshot(&self) -> Vec<u8> {
        let v3 = self.has_exact();
        // Taille exacte : 24 octets d'en-tête (+8 en V3), puis 92 octets fixes par job (+2 en V3) et les payloads.
        let payloads: usize = self.jobs.values().map(|j| j.payload.len()).sum();
        let expected = 24 + 8 * v3 as usize + (92 + 2 * v3 as usize) * (self.jobs.len() + self.done.len()) + payloads;
        let mut w = Wr(Vec::with_capacity(expected));
        if v3 {
            w.u64(SNAPSHOT_V3_SENTINEL);
        }
        let channel = |w: &mut Wr, c: ChannelRef| if v3 { w.u32(c.to_wire()) } else { w.u16(c.legacy_id().expect("non-V3 : aucune référence Exact")) };
        w.u64(self.next_reservation);
        w.u64(self.next_seq);
        w.u64((self.jobs.len() + self.done.len()) as u64);
        for (id, d) in self.done.iter() {
            let (created_at, scheduled_at) = self.done_times(id, d);
            w.u128(id.get());
            channel(&mut w, d.channel_id());
            w.u8(d.state as u8);
            w.u8(d.priority);
            w.u32(d.attempts);
            w.u32(d.max_attempts);
            w.u64(d.fencing_token);
            w.u64(0);
            w.u64(0);
            w.u64(scheduled_at);
            w.u64(created_at);
            w.u64(0);
            w.u64(d.purge_at);
            w.u32(d.payload_len);
            w.bytes(&[]);
        }
        for j in self.jobs.values() {
            w.u128(j.id);
            channel(&mut w, j.channel_id());
            w.u8(j.state as u8);
            w.u8(j.priority);
            w.u32(j.attempts);
            w.u32(j.max_attempts);
            w.u64(j.fencing_token);
            w.u64(j.reservation_id);
            w.u64(j.lease_deadline);
            w.u64(j.scheduled_at);
            w.u64(j.created_at);
            w.u64(j.seq);
            w.u64(0);
            w.u32(j.payload_len);
            w.bytes(&j.payload);
        }
        debug_assert_eq!(w.0.len(), expected);
        w.0
    }

    /// Vrai si le blob est au format V3 (références de channel sur 4 octets, Exact possible).
    pub fn snapshot_blob_is_v3(data: &[u8]) -> bool {
        data.len() >= 8 && u64::from_le_bytes(data[..8].try_into().unwrap()) == SNAPSHOT_V3_SENTINEL
    }

    /// Plus gros payload retenu par un job actif (Ready, Scheduled, Claimed) : `(job_id, octets)`.
    /// Sert à vérifier la compatibilité d'un état récupéré avec les limites courantes (aucun contenu exposé).
    pub fn largest_job_payload(&self) -> Option<(u128, usize)> {
        self.jobs.iter().map(|(id, j)| (*id, j.payload.len())).max_by_key(|(id, n)| (*n, std::cmp::Reverse(*id)))
    }

    /// Vrai si au moins un job (actif ou trace terminale) porte une référence Exact.
    pub fn has_exact(&self) -> bool {
        self.counts.iter().any(|(c, n)| c.is_exact() && n.iter().any(|&x| x != 0))
    }

    /// Références Exact portées par au moins un job, sans doublon, triées.
    pub fn exact_channels(&self) -> Vec<ChannelRef> {
        let mut v: Vec<_> = self.counts.iter().filter(|(c, n)| c.is_exact() && n.iter().any(|&x| x != 0)).map(|(c, _)| *c).collect();
        v.sort();
        v
    }

    pub fn from_snapshot(id: u16, cfg: Arc<Config>, data: &[u8]) -> std::result::Result<Self, String> {
        let mut shard = Self::new(id, cfg);
        let mut r = Rd(data);
        let v3 = Self::snapshot_blob_is_v3(data);
        if v3 {
            r.u64()?;
        }
        shard.next_reservation = r.u64()?;
        shard.next_seq = r.u64()?;
        let n = r.u64()?;
        let mut jobs = Vec::new();
        for _ in 0..n {
            let j = Job {
                id: r.u128()?,
                channel: if v3 {
                    ChannelRef::from_wire(r.u32()?).map_err(|e| format!("snapshot v3: {e}"))?
                } else {
                    ChannelRef::legacy(r.u16()?)
                },
                state: crate::record::state_from(r.u8()?)?,
                priority: r.u8()?,
                attempts: r.u32()?,
                max_attempts: r.u32()?,
                fencing_token: r.u64()?,
                reservation_id: r.u64()?,
                lease_deadline: r.u64()?,
                scheduled_at: r.u64()?,
                created_at: r.u64()?,
                birth: 0,
                seq: r.u64()?,
                payload_len: 0,
                payload: Vec::new(),
            };
            let purge_at = r.u64()?;
            let payload_len = r.u32()?;
            let payload = r.bytes()?;
            jobs.push((Job { payload_len, payload, ..j }, purge_at));
        }
        r.finish()?;
        // L'ordre FIFO est restauré grâce au numéro de séquence.
        jobs.sort_by_key(|(j, _)| j.seq);
        let mut expiring = Vec::new();
        for (j, purge_at) in jobs {
            let (id, seq, ch, prio) = (j.id, j.seq, j.channel_id(), j.priority);
            shard.bump(ch, j.state, 1);
            match j.state {
                JobState::Ready => {
                    shard.queues.entry(ch).or_default().ready.entry(prio).or_default().push_back((id, seq))
                }
                JobState::Scheduled => shard.scheduled.push(Reverse((j.scheduled_at, id, seq))),
                JobState::Claimed => shard.leases.push(Reverse((j.lease_deadline, id, j.fencing_token))),
                _ => {
                    shard.insert_done(id, &j, purge_at);
                    expiring.push((purge_at, id));
                    continue;
                }
            }
            let mut j = j;
            j.birth = shard.alloc_birth()?;
            shard.jobs.insert(id, j);
        }
        expiring.sort_unstable();
        for (purge_at, id) in expiring {
            shard.expire_at(id, purge_at);
        }
        Ok(shard)
    }

    fn validate(&self, r: &Reservation) -> Result<()> {
        let Some(j) = self.jobs.get(&r.job_id) else {
            return Err(if self.done.contains_key(&Id::new(r.job_id)) { stale() } else { not_found() });
        };
        if j.state != JobState::Claimed || j.reservation_id != r.reservation_id || j.fencing_token != r.fencing_token
        {
            return Err(stale());
        }
        Ok(())
    }

    fn retry_or_die(&mut self, id: u128, delay_ms: Option<u64>, now: u64) {
        let (attempts, max) = {
            let j = &self.jobs[&id];
            (j.attempts, j.max_attempts)
        };
        if attempts >= max {
            self.kill(id, now);
            return;
        }
        let delay = delay_ms.unwrap_or_else(|| self.backoff(attempts));
        self.commit(Record::Retry { job_id: id, at: now, scheduled_at: now.saturating_add(delay) });
    }

    fn kill(&mut self, id: u128, now: u64) {
        self.commit(Record::Dead { job_id: id, at: now });
    }

    fn insert_done(&mut self, id: u128, j: &Job, purge_at: u64) {
        let (d, wide) = Done::from_job(j, purge_at);
        if let Some(t) = wide {
            self.wide.insert(Id::new(id), t);
        }
        self.done.insert(Id::new(id), d);
    }

    fn done_times(&self, id: Id, d: &Done) -> (u64, u64) {
        if d.created_off == WIDE {
            return self.wide[&id];
        }
        (d.purge_at - d.created_off as u64, d.purge_at - d.scheduled_off as u64)
    }

    fn expire_at(&mut self, id: u128, purge_at: u64) {
        self.retention.entry(purge_at >> RETENTION_SLOT_SHIFT).or_default().push_back(id);
        self.retention_len += 1;
    }

    fn finish(&mut self, id: u128, purge_at: u64) {
        // Le job terminal quitte la table des jobs actifs : seule la trace (dédoublonnage, fencing) est conservée.
        let j = self.jobs.remove(&id).unwrap();
        self.insert_done(id, &j, purge_at);
        self.expire_at(id, purge_at);
    }

    /// `attempt` = nombre de tentatives déjà effectuées (>= 1).
    fn backoff(&mut self, attempt: u32) -> u64 {
        let r = &self.cfg.jobs.retry;
        let raw = match r.strategy {
            BackoffStrategy::Immediate => return 0,
            BackoffStrategy::Fixed => r.base_delay_ms,
            BackoffStrategy::Exponential => {
                r.base_delay_ms.saturating_mul(1u64 << (attempt.saturating_sub(1)).min(32))
            }
        };
        let delay = raw.min(r.max_delay_ms);
        let jitter = r.jitter;
        let frac = (self.next_rand() >> 11) as f64 / (1u64 << 53) as f64;
        (delay as f64 * (1.0 - jitter * frac)) as u64
    }

    fn schedule(&mut self, id: u128, at: u64) {
        let seq = self.bump_seq();
        self.set_state(id, JobState::Scheduled);
        self.jobs.get_mut(&id).unwrap().seq = seq;
        self.scheduled.push(Reverse((at, id, seq)));
    }

    fn make_ready(&mut self, id: u128) {
        let seq = self.bump_seq();
        self.set_state(id, JobState::Ready);
        let job = self.jobs.get_mut(&id).unwrap();
        job.seq = seq;
        let (ch, prio) = (job.channel_id(), job.priority);
        self.queues.entry(ch).or_default().ready.entry(prio).or_default().push_back((id, seq));
        self.became_ready = true;
    }

    /// Retire le prochain job prêt si son coût encodé tient dans `budget`. La tête n'est examinée qu'une
    /// fois : si elle ne tient pas (ou si son coût déborde), elle reste en place, sans effet.
    fn pop_ready_within(&mut self, channel: ChannelRef, budget: usize) -> Popped {
        let Some(queue) = self.queues.get_mut(&channel) else { return Popped::Empty };
        loop {
            let Some(mut entry) = queue.ready.last_entry() else { return Popped::Empty };
            let Some(&(id, seq)) = entry.get().front() else {
                entry.remove();
                continue;
            };
            match self.jobs.get(&id) {
                Some(j) if j.state == JobState::Ready && j.seq == seq => {
                    if budget != usize::MAX
                        && !claimed_job_cost(j.payload.len()).is_some_and(|c| c <= budget)
                    {
                        return Popped::OverBudget;
                    }
                }
                _ => {
                    entry.get_mut().pop_front();
                    if entry.get().is_empty() {
                        entry.remove();
                    }
                    continue;
                }
            }
            entry.get_mut().pop_front();
            if entry.get().is_empty() {
                entry.remove();
            }
            return Popped::Id(id);
        }
    }

    fn set_state(&mut self, id: u128, new: JobState) {
        let job = self.jobs.get_mut(&id).unwrap();
        let (ch, old) = (job.channel_id(), job.state);
        job.state = new;
        self.bump(ch, old, -1);
        self.bump(ch, new, 1);
    }

    fn bump(&mut self, ch: ChannelRef, state: JobState, delta: i64) {
        let c = &mut self.counts.entry(ch).or_insert([0; STATES])[state as usize];
        *c = c.wrapping_add_signed(delta);
    }

    fn bump_seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    fn next_rand(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    fn generate_id(&mut self, now: u64) -> u128 {
        loop {
            let id = ((self.next_rand() as u128) << 64) | (self.next_rand() ^ now) as u128;
            if id != 0 && !self.jobs.contains_key(&id) && !self.done.contains_key(&Id::new(id)) {
                return id;
            }
        }
    }
}

fn stale() -> EngineError {
    EngineError::new(ErrorCode::StaleReservation, "reservation is no longer active")
}

/// Encodage provisoire (arbitrage D7) : aucun nouveau code sur le fil ; `BadRequest` avec un préfixe de message stable.
pub const ID_CONFLICT_MSG: &str = "id_conflict: job_id already used in this shard by another channel";

fn id_conflict() -> EngineError {
    debug_assert!(ID_CONFLICT_MSG.starts_with(IdentityError::IdConflict.prefix()));
    EngineError::new(ErrorCode::BadRequest, ID_CONFLICT_MSG)
}

fn not_found() -> EngineError {
    EngineError::new(ErrorCode::NotFound, "job not found")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BackoffStrategy;

    /// C2.4-c1 / D67 : tailles des vrais types (`--nocapture`). Ce n'est pas une mesure de RSS.
    #[test]
    fn real_type_sizes_with_channel_ref() {
        use std::mem::{align_of, size_of};
        let slot = Shard::new(0, Arc::new(Config::default())).mem_report().done_slot_size;
        println!(
            "SIZES Job={} (align {}) Done={} (align {}) (Id,Done)={} done_slot_size={} ready_key(u128,u64)={} ChannelRef={} queues_key(u16)={}",
            size_of::<Job>(), align_of::<Job>(), size_of::<Done>(), align_of::<Done>(), size_of::<(Id, Done)>(), slot,
            size_of::<(u128, u64)>(), size_of::<ChannelRef>(), size_of::<u16>()
        );
        assert!(size_of::<Job>() <= 128 && size_of::<Done>() <= 48, "régression de taille par rapport aux références mesurées en R5");
    }

    fn shard_with(f: impl FnOnce(&mut Config)) -> Shard {
        let mut cfg = Config::default();
        cfg.jobs.retry.jitter = 0.0;
        f(&mut cfg);
        Shard::new(0, Arc::new(cfg))
    }

    fn push(id: u128, prio: u8, delay: u64) -> PushRequest {
        PushRequest {
            job_id: id,
            channel_id: 1,
            priority: prio,
            max_attempts: 0,
            delay_ms: delay,
            partition_key: vec![],
            payload: id.to_le_bytes().to_vec(),
        }
    }

    fn res(c: &ClaimedJob) -> Reservation {
        Reservation { job_id: c.job_id, reservation_id: c.reservation_id, fencing_token: c.fencing_token }
    }

    #[test]
    fn fifo_with_priorities() {
        let mut s = shard_with(|_| {});
        for (id, p) in [(1, 0), (2, 0), (3, 9)] {
            s.push(push(id, p, 0), 0).unwrap();
        }
        let order: Vec<u128> = (0..3).map(|_| s.claim(1, 0, 0).unwrap().unwrap().job_id).collect();
        assert_eq!(order, vec![3, 1, 2]);
        assert!(s.claim(1, 0, 0).unwrap().is_none());
    }

    #[test]
    fn push_is_idempotent() {
        let mut s = shard_with(|_| {});
        assert!(!s.push(push(7, 0, 0), 0).unwrap().duplicate);
        assert!(s.push(push(7, 0, 0), 0).unwrap().duplicate);
        assert_eq!(s.stats(Some(1), 0).ready, 1);
    }

    #[test]
    fn stale_fencing_token_is_rejected_after_expiry() {
        let mut s = shard_with(|c| c.jobs.retry.strategy = BackoffStrategy::Immediate);
        s.push(push(1, 0, 0), 0).unwrap();
        let old = s.claim(1, 1000, 0).unwrap().unwrap();
        // Le bail expire : le job est ré-attribué avec un token supérieur.
        let new = s.claim(1, 1000, 1000).unwrap().unwrap();
        assert!(new.fencing_token > old.fencing_token);
        assert_eq!(s.ack(res(&old), 1001).unwrap_err().code, ErrorCode::StaleReservation);
        s.ack(res(&new), 1001).unwrap();
        assert_eq!(s.get(1, 1001).unwrap().state, JobState::Completed);
        assert_eq!(s.stats(None, 1001).lease_expirations, 1);
    }

    #[test]
    fn extend_lease_prevents_expiry() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 1000, 0).unwrap().unwrap();
        assert_eq!(s.extend_lease(res(&c), 5000, 900).unwrap(), 5900);
        assert_eq!(s.get(1, 2000).unwrap().state, JobState::Claimed);
        s.ack(res(&c), 2000).unwrap();
    }

    #[test]
    fn scheduled_job_becomes_ready_at_deadline() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 500), 0).unwrap();
        assert_eq!(s.next_deadline(), Some(500));
        assert!(s.claim(1, 0, 499).unwrap().is_none());
        assert!(s.claim(1, 0, 500).unwrap().is_some());
    }

    #[test]
    fn nack_applies_exponential_backoff_then_dies() {
        let mut s = shard_with(|c| {
            c.jobs.retry.base_delay_ms = 100;
            c.jobs.default_max_attempts = 3;
        });
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        s.nack(res(&c), NackKind::Retry { delay_ms: None }, 0).unwrap();
        assert_eq!(s.get(1, 0).unwrap().scheduled_at, 100);
        assert!(s.claim(1, 0, 99).unwrap().is_none());
        let c = s.claim(1, 0, 100).unwrap().unwrap();
        s.nack(res(&c), NackKind::Retry { delay_ms: None }, 100).unwrap();
        assert_eq!(s.get(1, 100).unwrap().scheduled_at, 300);
        let c = s.claim(1, 0, 300).unwrap().unwrap();
        s.nack(res(&c), NackKind::Retry { delay_ms: None }, 300).unwrap();
        assert_eq!(s.get(1, 300).unwrap().state, JobState::Dead);
        assert_eq!(s.stats(None, 300).dead, 1);
    }

    #[test]
    fn cancel_only_before_claim() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        s.push(push(2, 0, 0), 0).unwrap();
        s.cancel(1, 0).unwrap();
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        assert_eq!(c.job_id, 2);
        assert_eq!(s.cancel(2, 0).unwrap_err().code, ErrorCode::InvalidState);
        assert!(s.claim(1, 0, 0).unwrap().is_none());
    }

    #[test]
    fn limits_and_retention() {
        let mut s = shard_with(|c| {
            c.limits.max_jobs_per_shard = 1;
            c.limits.max_payload_bytes = 4;
            c.jobs.completed_retention_ms = 10;
        });
        let mut big = push(1, 0, 0);
        big.payload = vec![0; 5];
        assert_eq!(s.push(big, 0).unwrap_err().code, ErrorCode::PayloadTooLarge);
        let mut small = push(1, 0, 0);
        small.payload = vec![];
        s.push(small, 0).unwrap();
        let mut second = push(2, 0, 0);
        second.payload = vec![];
        assert_eq!(s.push(second, 0).unwrap_err().code, ErrorCode::Overloaded);
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        s.ack(res(&c), 0).unwrap();
        assert_eq!(s.get(1, 9).unwrap().state, JobState::Completed);
        assert_eq!(s.get(1, 10).unwrap_err().code, ErrorCode::NotFound);
    }

    /// Après une grosse purge, la table `done` finit de rétrécir sans activité : `next_deadline` réveille le shard
    /// jusqu'à ce que `tick` n'ait plus rien à réduire.
    #[test]
    fn done_table_shrinks_completely_after_large_purge() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        for id in 1..=100_000u128 {
            s.push(push(id, 0, 0), 0).unwrap();
            let c = s.claim(1, 0, 0).unwrap().unwrap();
            s.ack(res(&c), 0).unwrap();
        }
        let full = s.done.capacity();
        assert!(full >= 100_000);
        let mut now = 1000;
        let mut wakes = 0;
        s.tick(now);
        while s.shrink_pending {
            assert_eq!(s.next_deadline(), Some(now + 1));
            now += 1;
            s.tick(now);
            wakes += 1;
            assert!(wakes < 1000, "la réduction ne converge pas");
        }
        assert!(s.take_shrink_finished());
        assert!(!s.take_shrink_finished());
        assert_eq!(s.done.len(), 0);
        assert!(s.done.capacity() <= 4 * 1024, "capacité résiduelle {} (avant : {full})", s.done.capacity());
    }

    #[test]
    fn restored_terminal_job_expires_at_its_exact_deadline() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        for id in 1..=3 {
            s.push(push(id, 0, 0), 100 * id as u64).unwrap();
            let c = s.claim(1, 0, 100 * id as u64).unwrap().unwrap();
            s.ack(res(&c), 100 * id as u64).unwrap();
        }
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        for id in 1..=3u128 {
            let due = 100 * id as u64 + 1000;
            assert_eq!(r.get(id, due - 1).unwrap().state, JobState::Completed, "job {id} purgé trop tôt");
            if id == 1 {
                assert_eq!(r.get(1, due).unwrap_err().code, ErrorCode::NotFound);
            }
        }
        assert_eq!(r.get(2, 1200).unwrap_err().code, ErrorCode::NotFound);
        assert_eq!(r.get(3, 1300).unwrap_err().code, ErrorCode::NotFound);
    }

    #[test]
    fn terminal_job_keeps_payload_length_but_not_payload() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        let len = s.get(1, 0).unwrap().payload_length;
        assert!(len > 0);
        let c = s.claim(1, 0, 0).unwrap().unwrap();
        s.ack(res(&c), 0).unwrap();
        assert_eq!(s.get(1, 1).unwrap().payload_length, len);
        assert!(s.jobs.get(&1).is_none());
        let restored = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        assert_eq!(restored.done.get(&Id::new(1)).unwrap().payload_len, len);
    }

    /// Garde de taille. Référence 56 octets jusqu'à C2.4-b ; 64 avec `ChannelRef` 32 bits (D60 : surcoût +8 o accepté, mesuré).
    #[test]
    fn done_slot_is_64_bytes_with_channel_ref() {
        assert_eq!(std::mem::size_of::<(Id, Done)>(), 64);
    }

    #[test]
    fn offsets_switch_to_wide_exactly_at_u32_max() {
        assert_eq!(offset_below(10_000_000_000, 10_000_000_000 - (WIDE as u64 - 1)), Some(WIDE - 1));
        assert_eq!(offset_below(10_000_000_000, 10_000_000_000 - WIDE as u64), None);
        assert_eq!(offset_below(5, 6), None);
        assert_eq!(offset_below(5, 5), Some(0));
    }

    #[test]
    fn schedule_after_purge_deadline_stays_exact_through_snapshot_and_purge() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        // Annulé avant son échéance, qui tombe après `purge_at`.
        s.push(push(2, 0, 10_000_000), 5).unwrap();
        s.cancel(2, 5).unwrap();
        assert_eq!(s.wide.len(), 1);
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        for sh in [&mut s, &mut r] {
            let v = sh.get(2, 6).unwrap();
            assert_eq!((v.created_at, v.scheduled_at), (5, 10_000_005));
        }
        assert_eq!(r.wide.len(), 1);
        assert_eq!(r.get(2, 1005).unwrap_err().code, ErrorCode::NotFound);
        assert!(r.wide.is_empty());
    }

    #[test]
    fn job_completed_more_than_u32_ms_after_creation_stays_exact() {
        let mut s = shard_with(|c| c.jobs.completed_retention_ms = 1000);
        let late = 60 * 24 * 3600 * 1000u64;
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 0, late).unwrap().unwrap();
        s.ack(res(&c), late).unwrap();
        assert_eq!(s.wide.len(), 1);
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        for sh in [&mut s, &mut r] {
            let v = sh.get(1, late + 1).unwrap();
            assert_eq!((v.created_at, v.scheduled_at), (0, 0));
        }
        assert_eq!(r.get(1, late + 1000).unwrap_err().code, ErrorCode::NotFound);
        assert!(r.wide.is_empty());
    }

    // ---- C2.1 : incarnation, compteurs, identifiants automatiques ----

    #[test]
    fn c21_old_reservation_rejected_across_incarnations_without_mutation() {
        // Deux « démarrages » sans record Claim : mêmes job, même compteur de réservation, incarnations différentes.
        for op in 0..4 {
            let mut old = shard_with(|_| {});
            old.set_incarnation(1);
            old.push(push(7, 0, 0), 0).unwrap();
            let t1 = old.claim(1, 60_000, 0).unwrap().unwrap();
            let mut new = shard_with(|_| {});
            new.set_incarnation(2);
            new.push(push(7, 0, 0), 0).unwrap();
            let t2 = new.claim(1, 60_000, 0).unwrap().unwrap();
            assert_eq!(t1.reservation_id, t2.reservation_id, "précondition : même réservation (compteur identique)");
            assert_ne!(t1.fencing_token, t2.fencing_token);
            assert_eq!(t2.fencing_token >> 32, 2);
            let before = new.get(7, 1).unwrap();
            let r = match op {
                0 => new.ack(res(&t1), 1),
                1 => new.nack(res(&t1), NackKind::Retry { delay_ms: Some(0) }, 1),
                2 => new.nack(res(&t1), NackKind::Fail, 1),
                _ => new.extend_lease(res(&t1), 120_000, 1).map(|_| ()),
            };
            assert_eq!(r.unwrap_err().code, ErrorCode::StaleReservation);
            let after = new.get(7, 1).unwrap();
            assert_eq!((before.state, before.attempts, before.fencing_token), (after.state, after.attempts, after.fencing_token));
            assert_eq!(before.state, JobState::Claimed);
            new.ack(res(&t2), 2).unwrap();
        }
    }

    #[test]
    fn c21_fence_and_reservation_exhaustion_refuse_before_effect() {
        let mut s = shard_with(|c| c.jobs.default_max_attempts = u32::MAX);
        s.set_incarnation(1);
        s.push(push(1, 0, 0), 0).unwrap();
        // dernier token de l'incarnation : utilisable ; le suivant est refusé avant tout effet
        s.jobs.get_mut(&1).unwrap().fencing_token = (1 << 32) + 0xFFFF_FFFE;
        let c = s.claim(1, 10, 0).unwrap().unwrap();
        assert_eq!(c.fencing_token, (1 << 32) + 0xFFFF_FFFF);
        s.nack(res(&c), NackKind::Retry { delay_ms: Some(0) }, 1).unwrap();
        s.set_logging(true);
        let _ = s.take_log();
        let attempts = s.get(1, 2).unwrap().attempts;
        let e = s.claim(1, 10, 2).unwrap_err();
        assert_eq!((e.code, e.message.as_str()), (ErrorCode::Internal, "fencing_epoch_exhausted"));
        assert!(s.take_log().is_empty(), "aucun record");
        let v = s.get(1, 2).unwrap();
        assert_eq!((v.state, v.attempts, v.fencing_token), (JobState::Ready, attempts, (1 << 32) + 0xFFFF_FFFF));
        // compteur de réservation : dernier utilisable, puis refus sans wrap
        let mut s = shard_with(|_| {});
        s.set_incarnation(1);
        s.push(push(1, 0, 0), 0).unwrap();
        s.push(push(2, 0, 0), 0).unwrap();
        s.next_reservation = RESERVATION_MASK;
        let c = s.claim(1, 10, 0).unwrap().unwrap();
        assert_eq!(c.reservation_id & RESERVATION_MASK, RESERVATION_MASK);
        let e = s.claim(1, 10, 0).unwrap_err();
        assert_eq!(e.message, "reservation_counter_exhausted");
        assert_eq!(s.get(2, 0).unwrap().state, JobState::Ready);
    }

    #[test]
    fn c21_auto_id_never_reported_as_duplicate() {
        let mut s = shard_with(|_| {});
        s.push(push(10, 0, 0), 0).unwrap();
        s.push(push(11, 0, 0), 0).unwrap();
        let c = s.claim(1, 10, 0).unwrap().unwrap();
        s.ack(res(&c), 0).unwrap(); // un id terminal reste connu (table done)
        let known = [10u128, 11];
        let mut n = 9u128;
        let out = s.push_auto(push(0, 0, 0), 0, || { n += 1; Some(n) }).unwrap();
        assert!(!out.duplicate && !known.contains(&out.job_id) && out.job_id == 12, "ids 10 et 11 écartés");
        // épuisement du générateur et bornes des tentatives
        let e = s.push_auto(push(0, 0, 0), 0, || None).unwrap_err();
        assert_eq!(e.message, "auto_id_counter_exhausted");
        let e = s.push_auto(push(0, 0, 0), 0, || Some(10)).unwrap_err();
        assert_eq!(e.message, "auto_id_collisions");
        assert_eq!(s.stats(Some(1), 0).pushed, 3);
        // un doublon explicite garde son comportement
        assert!(s.push(push(11, 0, 0), 0).unwrap().duplicate);
    }

    #[test]
    fn c21_historical_tokens_and_snapshot_roundtrip() {
        let mut s = shard_with(|_| {});
        s.push(push(1, 0, 0), 0).unwrap();
        let c = s.claim(1, 10, 0).unwrap().unwrap(); // incarnation 0 : token historique (< 2^32)
        assert!(c.fencing_token < 1 << 32);
        assert_eq!(s.max_fence_incarnation(), 0);
        let mut r = Shard::from_snapshot(0, s.cfg.clone(), &s.encode_snapshot()).unwrap();
        r.set_incarnation(3);
        r.finish_recovery(1_000_000);
        let c2 = r.claim(1, 10, 1_000_000).unwrap().unwrap();
        assert_eq!(c2.fencing_token, 3 << 32, "token historique dominé par la nouvelle incarnation");
        assert_eq!(r.max_fence_incarnation(), 3);
        assert_eq!(r.ack(res(&c), 1_000_001).unwrap_err().code, ErrorCode::StaleReservation);
    }
}
