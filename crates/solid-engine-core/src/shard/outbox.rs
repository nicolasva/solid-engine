//! Jobs of the sources (see `crate::outbox`) in one shard.

use super::*;
use crate::outbox::{
    is_marker, Admission, Intent, News, Refusal, Reports, Source, HELD, IN_DOUBT, NO_JOB, UNKNOWN,
};
use std::collections::BTreeSet;

/// Sources of a shard. It only exists in an engine that has some.
pub(super) struct Outbox {
    channels: HashMap<ChannelRef, Channel>,
    parts: Vec<Part>,
}

struct Channel {
    /// Position of its source in `Outbox::parts`.
    part: usize,
    held: u64,
}

/// Jobs of one source in this shard. Everything here comes from the jobs and the traces: the journal has nothing more.
struct Part {
    source: Arc<Source>,
    held: BTreeSet<u128>,
    /// Mark of each job that is released and has not ended.
    marks: HashMap<u128, u64>,
    /// Those whose mark is still to ask to the source, after a restart.
    unmarked: BTreeSet<u128>,
    dead: BTreeMap<u128, Dead>,
    /// Number of jobs of `marks` and of `dead` for each mark.
    unfinished: BTreeMap<u64, usize>,
    /// The relay does not know yet: something changed here, and a job was given to a worker or ended.
    changed: bool,
    active: bool,
}

/// Dead job whose row does not say it yet.
struct Dead {
    mark: u64,
    /// Its trace is only kept to be reported again after a restart.
    expired: bool,
}

impl Outbox {
    fn new(sources: &[Arc<Source>]) -> Self {
        let mut outbox = Self {
            channels: HashMap::new(),
            parts: Vec::with_capacity(sources.len()),
        };
        for (part, source) in sources.iter().enumerate() {
            for channel in source.channels() {
                outbox.channels.insert(*channel, Channel { part, held: 0 });
            }
            outbox.parts.push(Part {
                source: source.clone(),
                held: BTreeSet::new(),
                marks: HashMap::new(),
                unmarked: BTreeSet::new(),
                dead: BTreeMap::new(),
                unfinished: BTreeMap::new(),
                changed: true,
                active: true,
            });
        }
        outbox
    }

    pub(super) fn has(&self, channel: ChannelRef) -> bool {
        self.channels.contains_key(&channel)
    }

    fn of(&mut self, channel: ChannelRef) -> Option<&mut Part> {
        let channel = self.channels.get(&channel)?;
        Some(&mut self.parts[channel.part])
    }

    fn serving(&mut self, source: &Source) -> Option<&mut Part> {
        self.parts
            .iter_mut()
            .find(|p| std::ptr::eq(&*p.source, source))
    }

    /// False as long as the jobs of this channel wait for the opening of their source.
    pub(super) fn is_open(&self, channel: ChannelRef) -> bool {
        match self.channels.get(&channel) {
            Some(channel) => self.parts[channel.part].source.is_open(),
            None => true,
        }
    }

    /// Held jobs of a channel, or of all of them.
    pub(super) fn held_in(&self, channel: Option<ChannelRef>) -> u64 {
        match channel {
            Some(channel) => self.channels.get(&channel).map_or(0, |c| c.held),
            None => self.channels.values().map(|c| c.held).sum(),
        }
    }

    fn hold(&mut self, channel: ChannelRef, id: u128) {
        let Some(at) = self.channels.get_mut(&channel) else {
            return;
        };
        let part = &mut self.parts[at.part];
        if part.held.insert(id) {
            at.held += 1;
            part.forget(id);
        }
    }

    /// True if the job was held.
    fn unhold(&mut self, channel: ChannelRef, id: u128) -> bool {
        let Some(at) = self.channels.get_mut(&channel) else {
            return false;
        };
        let held = self.parts[at.part].held.remove(&id);
        at.held -= held as u64;
        held
    }

    /// A worker has received a job of this channel.
    pub(super) fn given(&mut self, channel: ChannelRef) {
        if let Some(part) = self.of(channel) {
            part.happened();
        }
    }

    /// A job has left the active ones, with its last state.
    pub(super) fn ended(&mut self, id: u128, channel: ChannelRef, state: JobState) {
        if self.unhold(channel, id) {
            return;
        }
        if let Some(part) = self.of(channel) {
            if state == JobState::Dead {
                part.died(id);
            } else {
                part.forget(id);
            }
            part.happened();
        }
    }

    /// The retention of a trace is over. True if the trace must stay: it belongs to a dead job whose row does not say it yet.
    pub(super) fn postpone(&mut self, id: u128) -> bool {
        let dead = self.parts.iter_mut().find_map(|p| p.dead.get_mut(&id));
        dead.map(|d| d.expired = true).is_some()
    }
}

impl Part {
    fn happened(&mut self) {
        self.changed = true;
        self.active = true;
    }

    fn released(&mut self, id: u128, mark: u64) {
        self.marks.insert(id, mark);
        *self.unfinished.entry(mark).or_default() += 1;
        self.changed = true;
    }

    /// The job stays unfinished until its row says that it is dead.
    fn died(&mut self, id: u128) {
        if let Some(mark) = self.marks.remove(&id) {
            self.unmarked.remove(&id);
            let dead = Dead {
                mark,
                expired: false,
            };
            self.dead.insert(id, dead);
        }
    }

    /// The job is not an unfinished one any more.
    fn forget(&mut self, id: u128) {
        let dead = self.dead.remove(&id).map(|d| d.mark);
        if let Some(mark) = self.marks.remove(&id).or(dead) {
            self.unmarked.remove(&id);
            self.close(mark);
        }
    }

    fn close(&mut self, mark: u64) {
        if let Some(n) = self.unfinished.get_mut(&mark) {
            *n -= 1;
            if *n == 0 {
                self.unfinished.remove(&mark);
            }
        }
        self.changed = true;
    }
}

/// For the relays only.
#[doc(hidden)]
impl Shard {
    /// Gives their sources to the shard, once: after the replay of its journal and before `finish_recovery`. A channel is in one source at most.
    pub fn set_sources(&mut self, sources: &[Arc<Source>]) {
        if sources.is_empty() {
            return;
        }
        let mut outbox = Outbox::new(sources);
        for j in self.jobs.values() {
            if is_marker(j.scheduled_at) {
                outbox.hold(j.channel, j.id);
            } else if let Some(part) = outbox.of(j.channel) {
                part.released(j.id, UNKNOWN);
                part.unmarked.insert(j.id);
            }
        }
        for (id, d) in self.done.iter().filter(|(_, d)| d.state == JobState::Dead) {
            if let Some(part) = outbox.of(d.channel) {
                part.released(id.get(), UNKNOWN);
                part.died(id.get());
            }
        }
        self.outbox = Some(Box::new(outbox));
    }

    /// True for a job that no client may see.
    pub(super) fn is_held(&self, j: &Job) -> bool {
        is_marker(j.scheduled_at) && self.outbox.as_ref().is_some_and(|o| o.has(j.channel))
    }

    /// Active job, for a client.
    pub(super) fn visible(&self, id: u128) -> Option<&Job> {
        self.jobs.get(&id).filter(|j| !self.is_held(j))
    }

    /// Writes the job of a row, held. The same row can be sent again as long as its job is held: its answer is the same.
    ///
    /// The answers to a relay come from the memory of the shard: like the one of a repeated push, they must leave after the records of the
    /// former turns are on the disk.
    pub fn admit_held(&mut self, intent: Intent, now: u64) -> Result<Admission> {
        self.require_established()?;
        self.tick(now);
        self.duplicate_answered = true;
        let Intent {
            job_id: id,
            channel,
            partition,
            priority,
            max_attempts,
            ..
        } = intent;
        let source = self.outbox.as_mut().and_then(|o| o.of(channel));
        let source = &source.ok_or_else(unknown_source)?.source;
        if !source.is_in_progress(intent.batch) {
            return Ok(Admission::Closed);
        }
        let refused = |why| Ok(Admission::Refused(why));
        if id == 0 {
            return refused(Refusal::InvalidId);
        }
        if intent.payload.len() > self.cfg.limits.max_payload_bytes {
            return refused(Refusal::PayloadTooLarge);
        }
        if let Some(j) = self.jobs.get(&id) {
            let same = j.partition == partition
                && j.priority == priority
                && (max_attempts == 0 || j.max_attempts == max_attempts)
                && j.payload == intent.payload;
            return match (j.channel == channel, is_marker(j.scheduled_at)) {
                (true, true) if same => Ok(Admission::Held),
                (true, false) if !intent.again => Ok(Admission::Diverged),
                _ => refused(Refusal::IdTaken),
            };
        }
        let trace = self.done.get(&Id::new(id)).map(|d| (d.channel, d.purge_at));
        match trace {
            Some((other, _)) if other != channel => return refused(Refusal::IdTaken),
            Some(_) if !intent.again => return Ok(Admission::Diverged),
            _ => {}
        }
        self.check_creation(partition)?;
        let known = self.jobs.len() + self.done.len() - trace.is_some() as usize;
        if known >= self.cfg.limits.max_jobs_per_shard {
            return Ok(Admission::Full);
        }
        let mut created_at = now.max(self.purge_hw);
        if let Some((_, purge_at)) = trace {
            // The servers up to 1.4.1 only replay a push over a trace that is over.
            created_at = created_at.max(purge_at);
            self.remove_traces(vec![id]);
        }
        let pushed = PushedJob {
            job_id: id,
            channel,
            partition,
            priority,
            max_attempts: self.attempts_or_default(max_attempts),
            created_at,
            scheduled_at: HELD,
            payload: intent.payload,
        };
        self.commit_in(partition, pushed.into_record());
        if let Some(outbox) = &mut self.outbox {
            outbox.hold(channel, id);
        }
        Ok(Admission::Held)
    }

    /// Makes an ordinary job of a held one, due at `run_at`. `mark` is the one of its row, 0 for a job without a row. False if no such job is held.
    pub fn release_held(&mut self, id: u128, run_at: u64, mark: u64, now: u64) -> Result<bool> {
        let Some(channel) = self.held_job(id, now)? else {
            return Ok(false);
        };
        self.commit(Record::Retry {
            job_id: id,
            at: now,
            scheduled_at: run_at.min(HELD - 1),
        });
        self.counters.pushed += 1;
        if let Some(outbox) = &mut self.outbox {
            outbox.unhold(channel, id);
            outbox
                .of(channel)
                .expect("channel of a held job")
                .released(id, mark);
        }
        Ok(true)
    }

    /// Cancels a held job, which nobody has seen. False if no such job is held.
    pub fn drop_held(&mut self, id: u128, now: u64) -> Result<bool> {
        let held = self.held_job(id, now)?.is_some();
        if held {
            self.commit(Record::Cancel {
                job_id: id,
                at: now,
            });
        }
        Ok(held)
    }

    /// Channel of a held job.
    fn held_job(&mut self, id: u128, now: u64) -> Result<Option<ChannelRef>> {
        self.require_established()?;
        self.tick(now);
        self.duplicate_answered = true;
        let job = self.jobs.get(&id).filter(|j| self.is_held(j));
        Ok(job.map(|j| j.channel))
    }

    /// Takes a job back from the workers, in doubt: after a restore, nobody can tell whether it has already run. A held job becomes in doubt too.
    /// False if there is no such job, or if a worker has it.
    pub fn hold_again(&mut self, id: u128, now: u64) -> Result<bool> {
        self.require_established()?;
        self.tick(now);
        self.duplicate_answered = true;
        let Some(j) = self.jobs.get(&id).filter(|j| j.state != JobState::Claimed) else {
            return Ok(false);
        };
        let (channel, date) = (j.channel, j.scheduled_at);
        let outbox = self.outbox.as_mut().filter(|o| o.has(channel));
        outbox.ok_or_else(unknown_source)?.hold(channel, id);
        if date != HELD | IN_DOUBT {
            self.commit(Record::Retry {
                job_id: id,
                at: now,
                scheduled_at: HELD | IN_DOUBT,
            });
        }
        Ok(true)
    }

    /// Held jobs of a source above `after`, `limit` at most, in the order of their identifiers. True for those in doubt.
    pub fn held_jobs(
        &mut self,
        source: &Source,
        after: u128,
        limit: usize,
    ) -> Result<Vec<(u128, bool)>> {
        let above = (std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded);
        let ids: Vec<u128> = self
            .part(source)?
            .held
            .range(above)
            .take(limit)
            .copied()
            .collect();
        let in_doubt = |id| self.jobs[&id].scheduled_at != HELD;
        Ok(ids.into_iter().map(|id| (id, in_doubt(id))).collect())
    }

    /// What the relay of a source has to do for its jobs, `limit` of each kind at most: ask the marks to the source and give them to `learn_marks`;
    /// write in the source that the others are dead, then call `told_dead`.
    ///
    /// To ask after the answers of the admissions in progress: a row that runs again is not dead any more.
    pub fn reports(&mut self, source: &Source, limit: usize) -> Result<Reports> {
        let part = self.part(source)?;
        Ok(Reports {
            unmarked: part.unmarked.iter().take(limit).copied().collect(),
            dead: part.dead.keys().take(limit).copied().collect(),
        })
    }

    /// Marks of the jobs of `Reports::unmarked`. 0 for a job that has no row: no number can say that it has ended.
    pub fn learn_marks(&mut self, source: &Source, marks: &[(u128, u64)]) -> Result<()> {
        let part = self.part(source)?;
        for &(id, mark) in marks {
            if part.unmarked.remove(&id) {
                part.close(UNKNOWN);
                part.released(id, mark);
            }
        }
        if part.unmarked.is_empty() {
            part.happened();
        }
        Ok(())
    }

    /// The rows of these jobs say that they are dead.
    pub fn told_dead(&mut self, source: &Source, ids: &[u128]) -> Result<()> {
        let part = self.part(source)?;
        let mut expired = Vec::new();
        for &id in ids {
            // Nothing else than a dead job: the same row may run again.
            if let Some(dead) = part.dead.remove(&id) {
                part.close(dead.mark);
                part.happened();
                expired.extend(dead.expired.then_some(id));
            }
        }
        for id in expired {
            self.purge(id);
        }
        Ok(())
    }

    fn part(&mut self, source: &Source) -> Result<&mut Part> {
        self.duplicate_answered = true;
        let part = self.outbox.as_mut().and_then(|o| o.serving(source));
        part.ok_or_else(unknown_source)
    }

    /// The shard has failed and does not answer any more: nothing can be told about its jobs before the next start.
    pub fn lose_sources(&self) {
        for part in self.outbox.iter().flat_map(|o| &o.parts) {
            part.source.lose(self.id as usize);
        }
    }

    /// What the relays do not know yet, if there is something. To tell once the disk has the records of this turn and of the former ones: every
    /// change comes with a record, or with `duplicate_answered`.
    pub fn take_news(&mut self) -> Option<News> {
        let parts = self.outbox.as_mut()?.parts.iter_mut();
        let sources: Vec<_> = parts
            .filter_map(|p| {
                std::mem::take(&mut p.changed).then(|| {
                    let least = p.unfinished.keys().next().copied().unwrap_or(NO_JOB);
                    (p.source.clone(), least, std::mem::take(&mut p.active))
                })
            })
            .collect();
        let shard = self.id as usize;
        (!sources.is_empty()).then_some(News { shard, sources })
    }
}

fn unknown_source() -> EngineError {
    EngineError::not_executed(
        ErrorCode::BadRequest,
        "this shard does not have this source",
    )
}
