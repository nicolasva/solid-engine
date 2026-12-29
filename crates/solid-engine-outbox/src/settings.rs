//! Section `[outbox]` of the configuration of the server.

use serde::Deserialize;
use solid_engine_core::channel_ref::ChannelRef;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

/// One source to serve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// For the messages and the commands. The source itself has an identity.
    pub name: String,
    /// Environment variable that has the address of the database.
    pub url_env: String,
    /// Schema of its tables.
    pub schema: String,
    /// Channels of the engine, by their name in the rows.
    pub channels: BTreeMap<String, ChannelRef>,
    /// Rows that a turn delivers at most.
    pub batch: usize,
    /// Pause when there is nothing to deliver.
    pub poll_ms: u64,
    /// Without any row, age of the last mark from which the source is told that jobs have started or ended.
    pub checkpoint_ms: u64,
    /// The rows with a later date wait in the source.
    pub look_ahead_ms: u64,
}

#[derive(Deserialize)]
struct File {
    outbox: Option<Section>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    #[serde(default = "checkpoint_ms")]
    checkpoint_ms: u64,
    #[serde(default = "look_ahead_ms")]
    look_ahead_ms: u64,
    sources: Vec<Source>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    name: String,
    kind: Kind,
    url_env: String,
    #[serde(default = "schema")]
    schema: String,
    channels: BTreeMap<String, u16>,
    #[serde(default = "batch")]
    batch: u64,
    #[serde(default = "poll_ms")]
    poll_ms: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    PostgreSql,
}

fn checkpoint_ms() -> u64 {
    10_000
}

fn look_ahead_ms() -> u64 {
    60_000
}

fn schema() -> String {
    "public".into()
}

fn batch() -> u64 {
    200
}

fn poll_ms() -> u64 {
    100
}

impl Settings {
    /// Its channels, in order: a source that is attached has them in its file.
    pub fn channels(&self) -> Vec<ChannelRef> {
        let mut channels: Vec<_> = self.channels.values().copied().collect();
        channels.sort_unstable();
        channels
    }

    /// Sources of a configuration file: none without the section.
    pub fn read(text: &str) -> Result<Vec<Self>, String> {
        let file: File = toml::from_str(text).map_err(|e| e.to_string())?;
        let Some(section) = file.outbox else {
            return Ok(Vec::new());
        };
        within("checkpoint_ms", section.checkpoint_ms, 100..=3_600_000)?;
        within("look_ahead_ms", section.look_ahead_ms, 0..=86_400_000)?;
        if section.sources.is_empty() {
            return Err("[outbox] has no source".into());
        }
        let (mut names, mut channels) = (BTreeSet::new(), BTreeSet::new());
        let mut all = Vec::new();
        for source in section.sources {
            let Kind::PostgreSql = source.kind;
            let refused = |e: String| format!("[[outbox.sources]] {:?}: {e}", source.name);
            // It is an argument of the commands.
            let simple = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
            let name = &source.name;
            if name.is_empty() || name.starts_with('-') || !name.chars().all(simple) {
                let why = "a name has letters, digits, - and _, and does not begin with -";
                return Err(refused(why.into()));
            }
            if !names.insert(source.name.clone()) {
                return Err(refused("two sources have this name".into()));
            }
            if source.channels.is_empty() {
                return Err(refused("no channel".into()));
            }
            for channel in source.channels.values() {
                if !channels.insert(*channel) {
                    return Err(refused(format!("the channel {channel} is given twice")));
                }
            }
            within("batch", source.batch, 1..=1000).map_err(refused)?;
            within("poll_ms", source.poll_ms, 1..=10_000).map_err(refused)?;
            let channel = |(name, id)| (name, ChannelRef::legacy(id));
            all.push(Self {
                name: source.name,
                url_env: source.url_env,
                schema: source.schema,
                channels: source.channels.into_iter().map(channel).collect(),
                batch: source.batch as usize,
                poll_ms: source.poll_ms,
                checkpoint_ms: section.checkpoint_ms,
                look_ahead_ms: section.look_ahead_ms,
            });
        }
        Ok(all)
    }
}

fn within(name: &str, value: u64, range: RangeInclusive<u64>) -> Result<(), String> {
    if range.contains(&value) {
        return Ok(());
    }
    let (first, last) = (range.start(), range.end());
    Err(format!("{name} must be in {first}..={last}"))
}
