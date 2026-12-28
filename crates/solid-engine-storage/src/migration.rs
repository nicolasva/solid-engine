//! Migration of partitions from one shard to another, in an activated directory.
//!
//! | Step | File | Owner of the partitions after a stop here |
//! |---|---|---|
//! | `INTENT` | `ROUTES` | source: the migration never takes place |
//! | image: the jobs and the traces | journal of the target | source: the image is ignored |
//! | **`COMMIT`** | `ROUTES` | **target** |
//! | `ACTIVATE`: the target takes the image | journal of the target | target |
//! | `RELEASE`: the source removes the partitions | journal of the source | target |
//! | `DONE` | `ROUTES` | target |
//!
//! Each step is on the disk before the next one begins, in every durability mode. A start never resumes a migration without its `COMMIT`:
//! nothing in the source has changed. It ends a migration without its `DONE`, in the same order: the source only removes the partitions when
//! the target has them.

use crate::recovery::add_missing_step;
use crate::routes::{Migration, Progress, Routes, Table};
use crate::testfault::fault;
use crate::{ExactValidator, StorageError, Wal};
use solid_engine_core::config::Config;
use solid_engine_core::partition::Partition;
use solid_engine_core::record::MigrationStep;
use solid_engine_core::shard::Shard;
use std::sync::Arc;
use std::{fmt, io, iter};

const ACTIVATE_POINTS: [&str; 2] = ["activate_write", "activate_sync"];
const RELEASE_POINTS: [&str; 2] = ["release_write", "release_sync"];

/// Jobs and traces of a group of partitions, for the shard that receives them.
struct Image {
    migration: u64,
    entries: Vec<(u128, Vec<u8>)>,
    /// Known once the image is complete.
    date: Option<u64>,
}

impl Image {
    /// The image in the journal of its target.
    fn steps(&self, source: u16, date: u64) -> impl Iterator<Item = MigrationStep<'_>> {
        let migration = self.migration;
        let begin = MigrationStep::ImageBegin { migration, source };
        let entries = self.entries.iter().map(|(job_id, entry)| {
            let job_id = *job_id;
            MigrationStep::ImageEntry { job_id, entry }
        });
        iter::once(begin).chain(entries).chain([self.end(date)])
    }

    fn end(&self, date: u64) -> MigrationStep<'static> {
        let mut checksum = crc32fast::Hasher::new();
        self.entries.iter().for_each(|(_, e)| checksum.update(e));
        MigrationStep::ImageEnd {
            migration: self.migration,
            entries: self.entries.len() as u64,
            checksum: checksum.finalize(),
            date,
        }
    }
}

/// Why a migration did not reach its end.
#[derive(Debug)]
pub enum MigrationError {
    /// Nothing has been written and nothing has changed.
    Refused(String),
    /// Neither shard can be used any more: only the next start knows which one owns the partitions.
    Interrupted(StorageError),
}

impl fmt::Display for MigrationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(why) => write!(f, "migration refused: {why}"),
            Self::Interrupted(e) => write!(f, "migration interrupted, start again: {e}"),
        }
    }
}

impl std::error::Error for MigrationError {}

impl<E: Into<StorageError>> From<E> for MigrationError {
    fn from(e: E) -> Self {
        Self::Interrupted(e.into())
    }
}

/// Moves `partitions` from the first shard to the second one, between their start and their first request: both have an incarnation, no job is
/// claimed, and their journals hold everything that they have done. Returns the number of the migration.
pub fn migrate(
    routes: &mut Routes,
    (source, source_wal): (&mut Shard, &mut Wal),
    (target, target_wal): (&mut Shard, &mut Wal),
    partitions: &[Partition],
    now: u64,
) -> Result<u64, MigrationError> {
    let (from, to) = (source.id(), target.id());
    let refused = MigrationError::Refused;
    routes
        .table()
        .check(from, to, partitions)
        .map_err(refused)?;
    let old = source.unpartitioned(now);
    if old.jobs + old.traces > 0 {
        return Err(refused(format!(
            "shard {from} has {} job(s) and {} trace(s) older than the activation, and nobody knows their partition",
            old.jobs, old.traces
        )));
    }
    let entries = source.image(partitions).map_err(refused)?;
    let date = target.image_date(now);
    target
        .check_image(partitions, &entries, date)
        .map_err(refused)?;

    let migration = routes.announce(from, to, partitions.to_vec())?;
    let image = Image {
        migration,
        entries,
        date: Some(date),
    };
    let steps = image.steps(from, date);
    record(target_wal, steps, ["image_write", "image_sync"])?;
    routes.commit()?;
    let step = MigrationStep::Activate { migration };
    record(target_wal, [step], ACTIVATE_POINTS)?;
    target
        .receive(migration, partitions, &image.entries, date)
        .map_err(StorageError::Corrupt)?;
    let step = MigrationStep::Release { migration };
    record(source_wal, [step], RELEASE_POINTS)?;
    source
        .release(migration, partitions)
        .map_err(StorageError::Corrupt)?;
    routes.done()?;
    Ok(migration)
}

/// Ends the last migration, if a stop has interrupted it after its `COMMIT`. The shards refuse to open before that. An error names the shard whose
/// journal must be examined, like the ones of the start of a shard.
pub fn finish(
    routes: &mut Routes,
    cfg: &Arc<Config>,
    validator: &ExactValidator,
) -> Result<(), String> {
    if let Some(m) = routes.table().unfinished() {
        for (shard, points) in [(m.target, ACTIVATE_POINTS), (m.source, RELEASE_POINTS)] {
            add_missing_step(routes, shard, cfg, validator, points)
                .map_err(|e| format!("shard {shard}: {e}"))?;
        }
        routes.done().map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub(crate) fn record<'a>(
    wal: &mut Wal,
    steps: impl IntoIterator<Item = MigrationStep<'a>>,
    points: [&str; 2],
) -> io::Result<()> {
    fault(points[0])?;
    wal.append_steps(steps)?;
    fault(points[1])?;
    wal.sync()
}

/// Migrations in the journal of one shard, read by its start.
pub(crate) struct Replay<'a> {
    /// `None` in a directory that is not activated: its journals have no migration.
    table: Option<&'a Table>,
    /// Last image, as long as it is not activated.
    image: Option<Image>,
}

impl<'a> Replay<'a> {
    pub(crate) fn new(table: Option<&'a Table>) -> Self {
        Self { table, image: None }
    }

    fn migration(&self, number: u64) -> Result<&'a Migration, String> {
        let found = self.table.and_then(|table| table.migration(number));
        found.ok_or_else(|| format!("migration {number} is unknown to ROUTES"))
    }

    fn committed(&self, number: u64) -> Result<&'a Migration, String> {
        let took_place = |m: &&Migration| m.progress != Progress::Announced;
        let committed = Some(self.migration(number)?).filter(took_place);
        committed.ok_or_else(|| format!("migration {number} never took place in ROUTES"))
    }

    pub(crate) fn apply(&mut self, shard: &mut Shard, step: MigrationStep) -> Result<(), String> {
        let id = shard.id();
        match step {
            MigrationStep::ImageBegin { migration, source } => {
                let m = self.migration(migration)?;
                if (m.source, m.target) != (source, id) {
                    return Err(format!(
                        "migration {migration} goes from shard {} to shard {} in ROUTES",
                        m.source, m.target
                    ));
                }
                self.image = Some(Image {
                    migration,
                    entries: Vec::new(),
                    date: None,
                });
            }
            MigrationStep::ImageEntry { job_id, entry } => {
                let image = self.image.as_mut().filter(|image| image.date.is_none());
                let image = image.ok_or("job outside of an image")?;
                image.entries.push((job_id, entry.to_vec()));
            }
            MigrationStep::ImageEnd {
                migration, date, ..
            } => {
                let image = self.image.as_mut().filter(|image| image.date.is_none());
                let image = image.filter(|image| image.end(date) == step);
                let image = image.ok_or_else(|| format!("wrong image of migration {migration}"))?;
                image.date = Some(date);
            }
            MigrationStep::Activate { migration } => {
                let m = self.committed(migration)?;
                let image = self.image.take().filter(|i| i.migration == migration);
                let image = image
                    .filter(|image| image.date.is_some())
                    .ok_or_else(|| format!("no complete image of migration {migration}"))?;
                // The shard had accepted this image: a trace found here was purged before, whatever its date is now, as for a push.
                shard.receive(migration, &m.partitions, &image.entries, u64::MAX)?;
            }
            MigrationStep::Release { migration } => {
                let m = self.committed(migration)?;
                if m.source != id {
                    return Err(format!("migration {migration} leaves shard {}", m.source));
                }
                shard.release(migration, &m.partitions)?;
            }
        }
        Ok(())
    }

    /// Once the journal is read, the shard must hold what `ROUTES` gives to it. Returns the step of an unfinished migration that the journal
    /// does not have yet: the shard has already taken it.
    pub(crate) fn finish(
        mut self,
        shard: &mut Shard,
    ) -> Result<Option<MigrationStep<'static>>, String> {
        let Some(table) = self.table else {
            return Ok(None);
        };
        let (last, id) = (table.last_committed(), shard.id());
        if shard.held_partitions() == Some(&table.held_after(last, id)) {
            return Ok(None);
        }
        let unfinished = table.unfinished();
        let before =
            unfinished.filter(|_| shard.held_partitions() == Some(&table.held_after(last - 1, id)));
        let m = before.ok_or_else(|| {
            format!("shard {id} does not hold the partitions that ROUTES gives to it: these files are not of the same age")
        })?;
        let step = if m.target == id {
            MigrationStep::Activate { migration: last }
        } else {
            MigrationStep::Release { migration: last }
        };
        self.apply(shard, step)?;
        Ok(Some(step))
    }
}

#[cfg(test)]
mod tests;
