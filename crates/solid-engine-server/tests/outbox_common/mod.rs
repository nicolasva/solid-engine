//! Directory of an engine that serves one source, and the questions of its relay to the shards.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::Result;
use solid_engine_server::Engine;
use solid_engine_storage::outbox::{self, Phase, State};
use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::time::Duration;

pub const SHARDS: usize = 2;
pub const SOURCE: u128 = 0x50;
/// Channel of the source. Every other one is a direct channel.
pub const ORDERS: ChannelRef = ChannelRef::legacy(5);

/// Data directory of an engine, removed at the end of the test.
pub struct Site(pub PathBuf);

impl Site {
    pub fn new(tag: &str) -> Self {
        let name = format!("solid-engine-outbox-{tag}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }

    /// Directory whose source was attached while the engine was stopped.
    pub fn attached(tag: &str) -> Self {
        let site = Self::new(tag);
        Engine::start(site.config()).unwrap().shutdown();
        site.attach();
        site
    }

    pub fn attach(&self) {
        outbox::install(&self.0, SHARDS).unwrap();
        let (_lock, _, directory) = outbox::open(&self.0, SHARDS).unwrap();
        let mut directory = directory.unwrap();
        let state = State {
            source: SOURCE,
            engine: directory.engine(),
            phase: Phase::Attached,
            required: false,
            link: 1,
            marks: 0,
            next_mark: 0,
            next_opening: 0,
            command: 0,
            doubtful: (0, 0),
            synced: vec![0; SHARDS],
            channels: vec![ORDERS],
        };
        directory.create(state).unwrap();
    }

    pub fn config(&self) -> Config {
        let mut cfg = Config::default();
        cfg.engine.shards = SHARDS;
        cfg.storage.durability = Durability::Strict;
        cfg.storage.data_dir = Some(self.0.to_string_lossy().into());
        cfg
    }

    /// Engine that serves the source, with these settings.
    pub fn start(&self, settings: impl FnOnce(&mut Config)) -> Arc<Engine> {
        let mut cfg = self.config();
        settings(&mut cfg);
        Engine::start_with_sources(cfg, &[SOURCE]).unwrap()
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Question to a shard, with its durable answer.
pub fn ask<T: Send + 'static>(
    engine: &Engine,
    shard: usize,
    work: impl FnOnce(&mut Shard, u64) -> Result<T> + Send + 'static,
) -> Result<T> {
    let (tx, answer) = mpsc::channel();
    engine.on_shard(shard, work, move |a| tx.send(a).unwrap());
    let answer = answer.recv_timeout(Duration::from_secs(60));
    answer.expect("a shard that answers")
}
