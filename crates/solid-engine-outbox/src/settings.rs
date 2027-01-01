//! Section `[outbox]` of the configuration of the server.

use serde::Deserialize;
use solid_engine_core::channel_ref::ChannelRef;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::time::Duration;

/// One source to serve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// For the messages and the commands. The source itself has an identity.
    pub name: String,
    pub place: Place,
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
    /// A delivered row whose job has ended is deleted after this time. Without it, no row is ever deleted.
    pub keep_delivered: Option<Duration>,
}

/// Where the tables of a source are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// As for PostgreSQL. The address has the name of the database.
    MariaDb {
        url_env: String,
        tls_ca: Option<PathBuf>,
    },
    PostgreSql {
        /// Environment variable that has the address of the database.
        url_env: String,
        /// PEM file with the authority of its certificate, which a database on another machine needs.
        tls_ca: Option<PathBuf>,
        schema: String,
    },
    /// File of a database of this machine.
    Sqlite(PathBuf),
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
    url_env: Option<String>,
    tls_ca: Option<PathBuf>,
    schema: Option<String>,
    path: Option<PathBuf>,
    channels: BTreeMap<String, u16>,
    #[serde(default = "batch")]
    batch: u64,
    #[serde(default = "poll_ms")]
    poll_ms: u64,
    keep_delivered: Option<String>,
    restore_horizon: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    MariaDb,
    PostgreSql,
    Sqlite,
}

fn checkpoint_ms() -> u64 {
    10_000
}

fn look_ahead_ms() -> u64 {
    60_000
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
            let addresses = (source.url_env, source.tls_ca, source.schema, source.path);
            let place = place(source.kind, addresses).map_err(refused)?;
            within("batch", source.batch, 1..=1000).map_err(refused)?;
            within("poll_ms", source.poll_ms, 1..=10_000).map_err(refused)?;
            let (keep, horizon) = (source.keep_delivered, source.restore_horizon);
            let keep_delivered = retention(keep.as_deref(), horizon.as_deref()).map_err(refused)?;
            let channel = |(name, id)| (name, ChannelRef::legacy(id));
            all.push(Self {
                name: source.name,
                place,
                channels: source.channels.into_iter().map(channel).collect(),
                batch: source.batch as usize,
                poll_ms: source.poll_ms,
                checkpoint_ms: section.checkpoint_ms,
                look_ahead_ms: section.look_ahead_ms,
                keep_delivered,
            });
        }
        Ok(all)
    }
}

/// Each kind of database has its own settings, and refuses those of the others.
fn place(
    kind: Kind,
    addresses: (
        Option<String>,
        Option<PathBuf>,
        Option<String>,
        Option<PathBuf>,
    ),
) -> Result<Place, String> {
    let missing = |field| format!("missing field `{field}`");
    match (kind, addresses) {
        (Kind::PostgreSql, (url_env, tls_ca, schema, None)) => Ok(Place::PostgreSql {
            url_env: url_env.ok_or_else(|| missing("url_env"))?,
            tls_ca,
            schema: schema.unwrap_or_else(|| "public".into()),
        }),
        (Kind::MariaDb, (url_env, tls_ca, None, None)) => Ok(Place::MariaDb {
            url_env: url_env.ok_or_else(|| missing("url_env"))?,
            tls_ca,
        }),
        (Kind::MariaDb, (.., Some(_), _)) => Err("schema is only for postgresql".into()),
        (Kind::MariaDb | Kind::PostgreSql, _) => Err("path is only for sqlite".into()),
        (Kind::Sqlite, (None, None, None, path)) => {
            let path = path.ok_or_else(|| missing("path"))?;
            if !path.is_absolute() {
                return Err("path must be absolute".into());
            }
            Ok(Place::Sqlite(path))
        }
        (Kind::Sqlite, _) => Err("url_env, tls_ca and schema are not for sqlite".into()),
    }
}

/// How long the delivered rows stay. `horizon`: age of the oldest copy of the engine that can still be restored. Such a copy brings back jobs that
/// have ended since: their rows say so.
fn retention(keep: Option<&str>, horizon: Option<&str>) -> Result<Option<Duration>, String> {
    match (keep, horizon) {
        (None, None) => Ok(None),
        (Some(keep), Some(horizon)) => {
            let time = time("keep_delivered", keep)?;
            if time < self::time("restore_horizon", horizon)? {
                return Err(format!(
                    "keep_delivered = {keep:?} is shorter than restore_horizon = {horizon:?}"
                ));
            }
            Ok(Some(time))
        }
        _ => Err("keep_delivered and restore_horizon go together".into()),
    }
}

/// A number and its unit.
fn time(name: &str, text: &str) -> Result<Duration, String> {
    let units = [("s", 1), ("m", 60), ("h", 3600), ("d", 86_400)];
    let read = |(unit, seconds): (&str, u64)| {
        let number: u16 = text.strip_suffix(unit)?.parse().ok()?;
        Some(Duration::from_secs(number as u64 * seconds))
    };
    let time = units.into_iter().find_map(read);
    time.ok_or_else(|| {
        format!("{name} = {text:?}: a time is a number up to 65535 and its unit: s, m, h or d")
    })
}

fn within(name: &str, value: u64, range: RangeInclusive<u64>) -> Result<(), String> {
    if range.contains(&value) {
        return Ok(());
    }
    let (first, last) = (range.start(), range.end());
    Err(format!("{name} must be in {first}..={last}"))
}
