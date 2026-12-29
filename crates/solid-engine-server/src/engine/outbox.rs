//! What the relay of a source needs from a running engine (see `solid_engine_core::outbox`).
//!
//! Internal: these functions are not a public interface and can change at any version. `Engine::start` refuses a directory whose sources are not all
//! released: nobody would verify their jobs.

use super::*;
use solid_engine_core::outbox::Source;
use solid_engine_storage::outbox::{Attached, Directory, Sources};

/// Says which sources of the directory have a relay.
pub(super) type Serve<'a> =
    Box<dyn FnOnce(&Directory) -> std::result::Result<Vec<u128>, String> + 'a>;

/// Sources of an engine, and how far its disks are.
pub(super) struct Served {
    pub(super) sources: Sources,
    /// For each shard, the last sequence that its disk has.
    pub(super) synced: Vec<Arc<AtomicU64>>,
}

impl Served {
    pub(super) fn new(sources: Sources, shards: usize) -> Self {
        let synced = (0..shards).map(|_| Arc::default()).collect();
        Self { sources, synced }
    }
}

/// Runs the work of a relay on its shard, or tells it why it cannot run.
pub(crate) type Work = Box<dyn FnOnce(std::result::Result<Turn<'_>, EngineError>) + Send>;

pub(crate) struct Turn<'a> {
    pub(super) shard: &'a mut Shard,
    pub(super) pending: &'a mut Pending,
    pub(super) now: u64,
}

#[doc(hidden)]
impl Engine {
    /// Like `start`, for an engine that serves sources: `serve` chooses them among those of its directory. Their relays are the work of the caller.
    pub fn start_with_sources(
        cfg: Config,
        serve: impl FnOnce(&Directory) -> std::result::Result<Vec<u128>, String>,
    ) -> std::result::Result<Arc<Self>, String> {
        let serve: Option<Serve> = Some(Box::new(serve));
        Self::start_inner(cfg, capacity_from_env(), spsc_opts_from_env()?, serve)
    }

    /// Sources that this engine serves.
    pub fn sources(&self) -> &[Arc<Attached>] {
        self.served.as_ref().map_or(&[], |s| &s.sources.served)
    }

    /// For each shard, the last sequence that its disk has: what a relay writes in its file.
    pub fn synced(&self) -> Vec<u64> {
        let synced = self.served.iter().flat_map(|s| &s.synced);
        synced.map(|s| s.load(Ordering::Acquire)).collect()
    }

    /// Runs `work` on a shard. `done` receives its answer once the disk has everything that came before, like the answer to a push. It runs on a
    /// thread of the engine and must not block.
    pub fn on_shard<T: Send + 'static>(
        &self,
        shard: usize,
        work: impl FnOnce(&mut Shard, u64) -> Result<T> + Send + 'static,
        done: impl FnOnce(Result<T>) + Send + 'static,
    ) {
        let make = |reply: Reply<T>| {
            Cmd::Work(Box::new(move |turn| match turn {
                Ok(turn) => defer(turn.pending, reply, work(turn.shard, turn.now)),
                Err(e) => {
                    let _ = reply.send(Err(e));
                }
            }))
        };
        self.call_async(shard, make, done)
    }

    /// Lets the workers receive the jobs of a source, and wakes up those that wait.
    pub fn open_source(&self, source: &Source) {
        source.set_open(true);
        self.notifier.notify();
    }
}
