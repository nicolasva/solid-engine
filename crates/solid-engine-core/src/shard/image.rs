//! Move of a group of partitions from one shard to another.
//!
//! The source gives the image of the group: its jobs and its traces, each of them written as in a snapshot V4. The target builds its state
//! by reading these bytes, when the migration runs and each time its journal is replayed: both cannot differ.

use super::*;
use crate::incarnation::token_incarnation;
use crate::partition::PartitionSet;
use std::collections::{BTreeSet, HashSet};

/// Largest image: number of jobs and traces, and bytes. A larger group moves in several times.
const MAX_ENTRIES: usize = 100_000;
const MAX_BYTES: usize = 64 << 20;

impl Shard {
    /// Jobs and traces of `group`, with their identifiers. The jobs are in the order of their queues. The shard does not change.
    pub fn image(&self, group: &[Partition]) -> std::result::Result<Vec<(u128, Vec<u8>)>, String> {
        let all = self.check_held(group)?;
        let form = Form::V4(all);
        let entry = |j: &Job, purge_at| {
            let mut w = Wr(Vec::with_capacity(form.entry_len() + j.payload.len()));
            form.write(&mut w, j, purge_at);
            (j.id, w.0)
        };
        let group = PartitionSet::new(all, group.iter().copied());
        let inside = |p: Option<Partition>| p.is_some_and(|p| group.contains(p));
        let jobs = self.jobs.values().filter(|j| inside(j.partition));
        let mut jobs: Vec<&Job> = jobs.collect();
        jobs.sort_unstable_by_key(|j| j.seq);
        let traces = || self.done.iter().filter(|(_, d)| inside(d.partition));
        let entries = traces().count() + jobs.len();
        let payloads: usize = jobs.iter().map(|j| j.payload.len()).sum();
        let bytes = entries * form.entry_len() + payloads;
        if entries > MAX_ENTRIES || bytes > MAX_BYTES {
            return Err(format!(
                "{entries} jobs and traces, {bytes} bytes: at most {MAX_ENTRIES} and {MAX_BYTES} bytes move at once"
            ));
        }
        let traces = traces().map(|(id, d)| entry(&self.trace(id, d), d.purge_at));
        Ok(traces
            .chain(jobs.into_iter().map(|j| entry(j, 0)))
            .collect())
    }

    fn check_held(&self, group: &[Partition]) -> std::result::Result<Partitions, String> {
        match group.iter().find(|p| !self.holds(**p)) {
            Some(p) => Err(format!("{p:?} does not belong to shard {}", self.id)),
            None => self
                .partitions()
                .ok_or("this directory has no partitions".into()),
        }
    }

    /// Date to write with an image that this shard receives: a trace whose `purge_at` is not later does not exist any more.
    ///
    /// It is never before the last purge of this shard, even if the clock has gone back: the replay of the servers up to 1.4.1 compares it with the
    /// traces that it finds.
    pub fn image_date(&self, now: u64) -> u64 {
        now.max(self.purge_hw)
    }

    /// Succeeds if the shard can take this image now: `receive` then accepts it, with the same date at once and with `u64::MAX` in a replay.
    pub fn check_image(
        &self,
        group: &[Partition],
        image: &[(u128, Vec<u8>)],
        date: u64,
    ) -> std::result::Result<(), String> {
        let entries = self.read_image(group, image, date)?;
        let known = self.jobs.len() + self.done.len();
        if known + entries.len() > self.cfg.limits.max_jobs_per_shard {
            return Err(format!(
                "shard {} has {known} jobs and traces: no room for {} more",
                self.id,
                entries.len()
            ));
        }
        // This shard would never give a higher token to such a job.
        match entries
            .iter()
            .find(|(j, _)| token_incarnation(j.fencing_token) > self.incarnation)
        {
            Some((j, _)) => Err(format!(
                "job {:#x}: its token is above the incarnation {} of shard {}",
                j.id, self.incarnation, self.id
            )),
            None => Ok(()),
        }
    }

    /// Takes `group`, given by `migration`, with the content of its image. A trace that is over at `date` gives its identifier back. A refused image
    /// changes nothing.
    pub fn receive(
        &mut self,
        migration: u64,
        group: &[Partition],
        image: &[(u128, Vec<u8>)],
        date: u64,
    ) -> std::result::Result<(), String> {
        let mut jobs = self.read_image(group, image, date)?;
        let known = |(j, _): &(Job, u64)| self.done.contains_key(&Id::new(j.id));
        let expired: Vec<u128> = jobs.iter().filter(|x| known(x)).map(|x| x.0.id).collect();
        self.remove_traces(expired);
        for (j, _) in &mut jobs {
            j.seq = self.bump_seq();
        }
        self.insert_entries(jobs)?;
        self.record_move(migration, group, true);
        Ok(())
    }

    /// Reads the image of `group` and checks that the shard can take it: the identifiers must be new here.
    fn read_image(
        &self,
        group: &[Partition],
        image: &[(u128, Vec<u8>)],
        date: u64,
    ) -> std::result::Result<Vec<(Job, u64)>, String> {
        let all = self
            .partitions()
            .ok_or("this directory has no partitions")?;
        if let Some(p) = group.iter().find(|p| self.holds(**p)) {
            return Err(format!("{p:?} already belongs to shard {}", self.id));
        }
        let group = PartitionSet::new(all, group.iter().copied());
        let mut read = HashSet::with_capacity(image.len());
        let mut jobs = Vec::with_capacity(image.len());
        for (id, entry) in image {
            let refused = |why: &str| Err(format!("image, job {id:#x}: {why}"));
            let mut r = Rd(entry);
            let (j, purge_at) = match Form::V4(all).read(&mut r) {
                Ok(read) => read,
                Err(e) => return refused(&e),
            };
            if r.finish().is_err() || j.id != *id {
                return refused("damaged entry");
            }
            if !j.partition.is_some_and(|p| group.contains(p)) {
                return refused("its partition does not move");
            }
            let trace = self.done.get(&Id::new(*id));
            if self.jobs.contains_key(id) || trace.is_some_and(|d| d.purge_at > date) {
                return refused(&format!("already known in shard {}", self.id));
            }
            if !read.insert(*id) {
                return refused("present twice");
            }
            jobs.push((j, purge_at));
        }
        Ok(jobs)
    }

    /// Gives `group` away by `migration`: its jobs and its traces leave the shard. A refused group changes nothing.
    pub fn release(
        &mut self,
        migration: u64,
        group: &[Partition],
    ) -> std::result::Result<(), String> {
        let gone = PartitionSet::new(self.check_held(group)?, group.iter().copied());
        let inside = |p: Option<Partition>| p.is_some_and(|p| gone.contains(p));
        let traces = self.done.iter().filter(|(_, d)| inside(d.partition));
        let traces: Vec<u128> = traces.map(|(id, _)| id.get()).collect();
        self.remove_traces(traces);
        let jobs = self.jobs.values().filter(|j| inside(j.partition));
        let jobs: Vec<u128> = jobs.map(|j| j.id).collect();
        self.remove_jobs(jobs);
        self.record_move(migration, group, false);
        Ok(())
    }

    /// True if the job of this reservation, unknown here, may be in the shard that received its partition. The partitions only move between two
    /// lives of the engine, and a reservation ends with the one that gave it: its answer does not depend on where the job is now.
    pub(super) fn may_have_left(&self, r: &Reservation) -> bool {
        let given = |all: &HeldPartitions| all.moved().any(|(_, held, _)| !held);
        token_incarnation(r.fencing_token) < self.incarnation
            && self.held.as_ref().is_some_and(given)
    }

    fn record_move(&mut self, migration: u64, group: &[Partition], held: bool) {
        if let Some(all) = &mut self.held {
            for p in group {
                all.record(migration, *p, held);
            }
        }
    }

    /// Removes traces before their date, with their entries in `retention`: moves back and forth would pile these up.
    pub(super) fn remove_traces(&mut self, ids: Vec<u128>) {
        let mut slices = BTreeSet::new();
        for id in ids {
            if let Some(d) = self.done.get(&Id::new(id)) {
                slices.insert(d.purge_at >> RETENTION_SLOT_SHIFT);
                self.drop_done(id);
            }
        }
        for slice in slices {
            if let Some(ids) = self.retention.get_mut(&slice) {
                let before = ids.len();
                ids.retain(|id| self.done.contains_key(&Id::new(*id)));
                self.retention_len -= before - ids.len();
                if ids.is_empty() {
                    self.retention.remove(&slice);
                }
            }
        }
    }

    /// Removes active jobs, with their entries in the queues: a job that comes back would find those of its first stay still valid.
    fn remove_jobs(&mut self, ids: Vec<u128>) {
        let mut channels = HashSet::new();
        for id in ids {
            if let Some(j) = self.jobs.remove(&id) {
                self.bump(j.channel, j.state, -1);
                channels.insert(j.channel);
            }
        }
        let jobs = &self.jobs;
        let valid = |id, seq, state| {
            let job = jobs.get(&id);
            job.is_some_and(|j| j.seq == seq && j.state == state)
        };
        for channel in channels {
            if let Some(queue) = self.queues.get_mut(&channel) {
                queue.ready.retain(|_, ids| {
                    ids.retain(|&(id, seq)| valid(id, seq, JobState::Ready));
                    !ids.is_empty()
                });
            }
        }
        self.scheduled
            .retain(|&Reverse((_, id, seq))| valid(id, seq, JobState::Scheduled));
        self.compact_leases();
    }
}
