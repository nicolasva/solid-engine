//! Data directory of the unit tests, and the engine that uses it. An injected error leaves the files of a process that ended at the same step:
//! nothing cleans them up.
use crate::channels::{self, ChannelRegistry};
use crate::migration::{finish, migrate, MigrationError};
use crate::outbox::{self, Sources};
use crate::routes::Routes;
use crate::{activation, engine_gen, recover_shard_with_sources, DataDirLock, ExactValidator, Wal};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::partition::Partition;
use solid_engine_core::shard::Shard;
use solid_engine_core::{ClaimedJob, JobState, PushRequest, Reservation};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

pub(crate) const SHARDS: usize = 3;

pub(crate) struct Dir(pub(crate) PathBuf);

impl Dir {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("se-activation-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        Self(path)
    }

    /// Directory used once by an engine without partitions: in each shard, a completed job (id 10 + shard), a ready one (20 + shard) and a
    /// scheduled one (30 + shard).
    pub(crate) fn used() -> Self {
        let dir = Self::new();
        let mut node = Node::start(&dir.0).unwrap();
        for shard in 0..SHARDS {
            let id = shard as u128;
            node.push(shard, None, 10 + id, 0);
            let job = node.claim(shard).unwrap();
            node.ack(shard, &job);
            node.push(shard, None, 20 + id, 0);
            node.push(shard, None, 30 + id, 3_600_000);
        }
        dir
    }

    /// Activated directory without any job.
    pub(crate) fn divided() -> Self {
        let dir = Self::new();
        drop(Node::start(&dir.0).unwrap());
        dir.activate(&dir.copy()).unwrap();
        dir
    }

    pub(crate) fn copy(&self) -> Self {
        let copy = Self::new();
        copy_tree(&self.0, &copy.0);
        copy
    }

    /// Every file with its content, `LOCK` excepted.
    pub(crate) fn content(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut found = BTreeMap::new();
        let mut pending = vec![self.0.clone()];
        while let Some(dir) = pending.pop() {
            for entry in fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let name = path.strip_prefix(&self.0).unwrap().to_path_buf();
                if path.is_dir() {
                    pending.push(path);
                } else if name != Path::new("LOCK") {
                    found.insert(name, fs::read(path).unwrap());
                }
            }
        }
        found
    }

    pub(crate) fn write(&self, name: &str, content: impl AsRef<[u8]>) {
        fs::write(self.0.join(name), content).unwrap();
    }

    /// Replaces the file or the directory `name` by the one of `other`.
    pub(crate) fn take(&self, name: &str, other: &Dir) {
        let (from, to) = (other.0.join(name), self.0.join(name));
        if from.is_dir() {
            fs::remove_dir_all(&to).unwrap();
            copy_tree(&from, &to);
        } else {
            fs::copy(from, to).unwrap();
        }
    }

    pub(crate) fn start_error(&self) -> String {
        Node::start(&self.0).err().unwrap()
    }

    pub(crate) fn check(&self) -> Result<activation::Report, String> {
        activation::check(&self.0, config(), None)
    }

    pub(crate) fn activate(&self, copy: &Dir) -> Result<activation::Report, String> {
        activation::activate(&self.0, config(), &copy.0)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

pub(crate) fn config() -> Arc<Config> {
    let mut c = Config::default();
    c.engine.shards = SHARDS;
    c.storage.durability = Durability::Strict;
    c.jobs.completed_retention_ms = 86_400_000;
    Arc::new(c)
}

/// Opens and closes the shards as the server does.
pub(crate) struct Node {
    _lock: DataDirLock,
    pub(crate) routes: Option<Routes>,
    pub(crate) sources: Option<Sources>,
    pub(crate) shards: Vec<(Shard, Wal)>,
}

impl Node {
    pub(crate) fn start(dir: &Path) -> Result<Self, String> {
        Self::start_with(dir, &config())
    }

    pub(crate) fn start_with(dir: &Path, cfg: &Arc<Config>) -> Result<Self, String> {
        Self::serve(dir, cfg, &[])
    }

    /// Engine that serves these sources.
    pub(crate) fn serve(dir: &Path, cfg: &Arc<Config>, served: &[u128]) -> Result<Self, String> {
        let text = |e: crate::StorageError| e.to_string();
        let (lock, mut routes, directory) = outbox::open(dir, SHARDS).map_err(text)?;
        let sources = directory.map(|d| d.serve(served)).transpose();
        let sources = sources.map_err(text)?;
        let first = engine_gen::precheck(dir, SHARDS).map_err(text)?;
        let registry = ChannelRegistry::open(&lock, dir, SHARDS, channels::DEFAULT_QUOTA)
            .map_err(|e| e.to_string())?;
        let validator: ExactValidator = Arc::new(move |c| registry.is_published(c));
        if let Some(routes) = &mut routes {
            finish(routes, cfg, &validator)?;
        }
        let auth = lock.authority();
        let mut shards = Vec::new();
        for i in 0..SHARDS {
            let validator = validator.clone();
            let dir = dir.join(format!("shard-{i}"));
            let opened = recover_shard_with_sources(
                &auth,
                routes.as_ref(),
                sources.as_ref(),
                &dir,
                i as u16,
                cfg.clone(),
                validator,
            );
            shards.push(opened.map_err(text)?);
        }
        if first {
            engine_gen::publish(dir, SHARDS).map_err(text)?;
        }
        Ok(Self {
            _lock: lock,
            routes,
            sources,
            shards,
        })
    }

    pub(crate) fn write(&mut self, shard: usize) {
        let (state, wal) = &mut self.shards[shard];
        wal.append_batch(&state.take_batch()).unwrap();
        wal.sync().unwrap();
    }

    pub(crate) fn push(&mut self, shard: usize, key: Option<&[u8]>, id: u128, delay_ms: u64) {
        let channel = ChannelRef::legacy(7);
        let partition = self.routes.as_ref().map(|r| match key {
            Some(key) => r.partitions.of(channel, key),
            None => r.partitions.get(shard as u32).unwrap(),
        });
        let req = PushRequest {
            job_id: id,
            channel_id: 7,
            priority: 0,
            max_attempts: 0,
            delay_ms,
            partition_key: vec![],
            payload: format!("job {id}").into_bytes(),
        };
        let now = solid_engine_core::now_ms();
        self.shards[shard]
            .0
            .push_in(partition, channel, req, false, now)
            .unwrap();
        self.write(shard);
    }

    /// Partition `number` of an activated directory.
    pub(crate) fn partition(&self, number: u32) -> Partition {
        let routes = self.routes.as_ref().unwrap();
        routes.partitions.get(number).unwrap()
    }

    pub(crate) fn owner(&self, number: u32) -> usize {
        let routes = self.routes.as_ref().unwrap();
        routes.table().owners().of(self.partition(number))
    }

    /// Moves the partitions `numbers`.
    pub(crate) fn migrate(
        &mut self,
        source: usize,
        target: usize,
        numbers: &[u32],
    ) -> Result<u64, MigrationError> {
        let partitions: Vec<_> = numbers.iter().map(|n| self.partition(*n)).collect();
        let [a, b] = self.shards.get_disjoint_mut([source, target]).unwrap();
        let (a, b) = ((&mut a.0, &mut a.1), (&mut b.0, &mut b.1));
        let now = solid_engine_core::now_ms();
        migrate(self.routes.as_mut().unwrap(), a, b, &partitions, now)
    }

    pub(crate) fn claim(&mut self, shard: usize) -> Option<ClaimedJob> {
        let now = solid_engine_core::now_ms();
        let job = self.shards[shard].0.claim(7, 60_000, now).unwrap();
        self.write(shard);
        job
    }

    pub(crate) fn ack(&mut self, shard: usize, job: &ClaimedJob) {
        let r = Reservation {
            job_id: job.job_id,
            reservation_id: job.reservation_id,
            fencing_token: job.fencing_token,
        };
        let now = solid_engine_core::now_ms();
        self.shards[shard].0.ack(r, now).unwrap();
        self.write(shard);
    }

    pub(crate) fn snapshot(&mut self) {
        for (state, wal) in &mut self.shards {
            wal.snapshot(&state.encode_snapshot()).unwrap();
        }
    }

    pub(crate) fn incarnations(&self) -> Vec<u32> {
        self.shards.iter().map(|(s, _)| s.incarnation()).collect()
    }

    pub(crate) fn state(&mut self, shard: usize, id: u128) -> JobState {
        let now = solid_engine_core::now_ms();
        self.shards[shard].0.get(id, now).unwrap().state
    }

    /// The jobs of `Dir::used` are all there, in their state.
    pub(crate) fn check_old_jobs(&mut self) {
        for shard in 0..SHARDS {
            let id = shard as u128;
            assert_eq!(self.state(shard, 10 + id), JobState::Completed);
            assert_eq!(self.state(shard, 20 + id), JobState::Ready);
            assert_eq!(self.state(shard, 30 + id), JobState::Scheduled);
        }
    }
}
