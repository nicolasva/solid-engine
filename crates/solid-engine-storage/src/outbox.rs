//! `outbox/`: files of an engine that reads sources (see `solid_engine_core::outbox`).
//!
//! Internal: these functions are not a public interface and can change at any version.
//!
//! | File | Content | Written |
//! |---|---|---|
//! | `ENGINE` | random identity of the engine: `magic "SEOBXID1"(8) \| version u32 = 1 (4) \| identity (16) \| crc32 of these bytes (4)` | once |
//! | `<source>` | what the relay of this source must remember ([`State`]); the name is the identity of the source | at each mark, by the commands |
//! | `COPY` | nothing: this directory is a copy | by the backup procedure |
//!
//! The line `requires=outbox-1` of `META` goes with this directory: an engine that does not know it refuses to start, instead of forgetting the
//! sources. None of these files says anything about a job, which is in the journal of its shard and nowhere else.
//!
//! The file of a source has two slots, written in turn. All numbers are little-endian, and the frame of a slot is the same in every version:
//! `magic "SEOBXSR1"(8) | version u32 (4) | length u32 (4) | content (length) | crc32 of the previous bytes (4)`, then zeros up to a multiple of
//! 4,096 bytes. The valid slot with the greatest counter is the state. Without any valid slot, the file is refused, and never taken for a new one.

use crate::recovery::{inspect_shard, recover_shard_with_sources};
use crate::routes::Routes;
use crate::testfault::fault;
use crate::{
    channels, corrupt, engine_gen, meta, read_data_dir, sync_dir, DataDirLock, ExactValidator,
    StorageError,
};
use solid_engine_core::channel_ref::{ChannelKind, ChannelRef};
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::outbox::{Reports, Source};
use solid_engine_core::shard::Shard;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

pub const DIR: &str = "outbox";
pub const ENGINE: &str = "ENGINE";
pub const COPY: &str = "COPY";

const ENGINE_MAGIC: &[u8; 8] = b"SEOBXID1";
const ENGINE_LEN: usize = 32;
const MAGIC: &[u8; 8] = b"SEOBXSR1";
const VERSION: u32 = 1;
const BLOCK: usize = 4096;
/// Magic, version and length, before the content of a slot.
const HEAD: usize = 16;
const CRC: usize = 4;
const REQUIRED: &str = "requires a reconciliation";
/// Changes of a command that go together in a journal.
const EDITS: usize = 1000;

/// What this engine does with a source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    /// The source may not belong to this engine yet.
    Attaching = 1,
    Attached = 2,
    /// The source may not belong to this engine any more.
    Releasing = 3,
    /// This engine gave the source back, without any job left.
    Released = 4,
    /// An order gave the source to another engine: this one may still have some of its jobs, and never opens the source again.
    GivenUp = 5,
}

impl Phase {
    fn read(code: u8) -> Option<Self> {
        use Phase::*;
        let all = [Attaching, Attached, Releasing, Released, GivenUp];
        all.into_iter().find(|p| *p as u8 == code)
    }
}

/// What a relay must remember. A link is a random number that a write of the relay leaves in the source; 0 means "none".
///
/// Content of a slot: `counter u64 | source u128 | engine u128 | phase u8 | required u8 | 0 u16 | link u128 | marks u64 | next_mark u128 |
/// next_opening u128 | command u128 | doubtful u64, u64 | shards u32 | synced u64 (each) | channels u32 | channel u32 (each)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct State {
    pub source: u128,
    pub engine: u128,
    pub phase: Phase,
    /// The source and the engine do not have the same history: only the command of an operator goes further.
    pub required: bool,
    /// Last link that the source is known to have, and the number of its last mark.
    pub link: u128,
    pub marks: u64,
    /// Links on their way to the source: the one of the next mark, of the next opening, of the command in progress.
    pub next_mark: u128,
    pub next_opening: u128,
    pub command: u128,
    /// First and last mark whose jobs may be missing or executed twice, since a restore; (0, 0) when there is none.
    pub doubtful: (u64, u64),
    /// For each shard, the last sequence that its disk had when this state was written.
    pub synced: Vec<u64>,
    /// Channels whose jobs all come from the source.
    pub channels: Vec<ChannelRef>,
}

impl State {
    fn encode(&self, counter: u64) -> Vec<u8> {
        let mut b = Vec::with_capacity(BLOCK);
        b.extend_from_slice(MAGIC);
        b.extend_from_slice(&VERSION.to_le_bytes());
        b.extend_from_slice(&[0; 4]);
        b.extend_from_slice(&counter.to_le_bytes());
        b.extend_from_slice(&self.source.to_le_bytes());
        b.extend_from_slice(&self.engine.to_le_bytes());
        b.extend_from_slice(&[self.phase as u8, self.required as u8, 0, 0]);
        b.extend_from_slice(&self.link.to_le_bytes());
        b.extend_from_slice(&self.marks.to_le_bytes());
        for link in [self.next_mark, self.next_opening, self.command] {
            b.extend_from_slice(&link.to_le_bytes());
        }
        b.extend_from_slice(&self.doubtful.0.to_le_bytes());
        b.extend_from_slice(&self.doubtful.1.to_le_bytes());
        b.extend_from_slice(&(self.synced.len() as u32).to_le_bytes());
        for seq in &self.synced {
            b.extend_from_slice(&seq.to_le_bytes());
        }
        b.extend_from_slice(&(self.channels.len() as u32).to_le_bytes());
        for channel in &self.channels {
            b.extend_from_slice(&channel.to_wire().to_le_bytes());
        }
        let length = (b.len() - HEAD) as u32;
        b[12..HEAD].copy_from_slice(&length.to_le_bytes());
        let crc = crc32fast::hash(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        b.resize(b.len().next_multiple_of(BLOCK), 0);
        b
    }

    /// Fails for a journal that ends before what this file knows of it. The file only has sequences that the disk had confirmed: such a journal is an
    /// older one, and jobs of the source are missing or come back.
    fn compare(&self, shard: usize, last_seq: u64) -> Result<(), String> {
        let known = self.synced[shard];
        if last_seq >= known {
            return Ok(());
        }
        Err(format!(
            "source {}: the journal of shard {shard} ends at {last_seq} and it had {known}: these files are not of the same age",
            name(self.source)
        ))
    }

    /// A journal is older than this file: all the marks that it knows of are doubtful, and a command that was not finished starts again, since what
    /// it had already changed in the journals is lost.
    pub fn suspect(&mut self) {
        let last = self.doubtful.1.max(self.marks);
        self.doubtful = (last.min(1), last);
        (self.required, self.command) = (true, 0);
    }

    /// Counter and state. Only an engine that has a fault, or another version, writes something else with a right checksum.
    fn decode(content: &[u8]) -> Result<(u64, Self), String> {
        let mut r = Reader(content);
        let (counter, source, engine) = (r.u64()?, r.u128()?, r.u128()?);
        let [phase, required, 0, 0] = r.take()? else {
            return Err("reserved bytes that are not zero".into());
        };
        let state = Self {
            source,
            engine,
            phase: Phase::read(phase).ok_or_else(|| format!("unknown phase {phase}"))?,
            required: match required {
                0 => false,
                1 => true,
                n => return Err(format!("reconciliation required: {n}")),
            },
            link: r.u128()?,
            marks: r.u64()?,
            next_mark: r.u128()?,
            next_opening: r.u128()?,
            command: r.u128()?,
            doubtful: (r.u64()?, r.u64()?),
            synced: r.list(Reader::u64)?,
            channels: r.list(|r| ChannelRef::from_wire(r.u32()?).map_err(|e| e.to_string()))?,
        };
        if !r.0.is_empty() {
            return Err(format!("{} bytes too many", r.0.len()));
        }
        Ok((counter, state))
    }
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], String> {
        let (taken, left) = self.0.split_first_chunk().ok_or("too short")?;
        self.0 = left;
        Ok(*taken)
    }

    fn u32(&mut self) -> Result<u32, String> {
        self.take().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, String> {
        self.take().map(u64::from_le_bytes)
    }

    fn u128(&mut self) -> Result<u128, String> {
        self.take().map(u128::from_le_bytes)
    }

    fn list<T>(&mut self, one: impl Fn(&mut Self) -> Result<T, String>) -> Result<Vec<T>, String> {
        (0..self.u32()?).map(|_| one(self)).collect()
    }
}

/// Counter and state of a slot. `None` if its last write did not reach its end: the other slot has the state.
fn read_slot(slot: &[u8]) -> Result<Option<(u64, State)>, String> {
    let number = |at: usize| u32::from_le_bytes(slot[at..at + 4].try_into().unwrap());
    let end = HEAD + number(12) as usize;
    if &slot[..8] != MAGIC || end > slot.len() - CRC || crc32fast::hash(&slot[..end]) != number(end)
    {
        return Ok(None);
    }
    match number(8) {
        VERSION => State::decode(&slot[HEAD..end]).map(Some),
        version => Err(format!("version {version} is unknown")),
    }
}

/// File of a source.
#[derive(Debug)]
pub struct SourceFile {
    file: File,
    /// Length of a slot.
    slot: usize,
    /// Slot that has `state`: the next one goes in the other.
    last: usize,
    counter: u64,
    state: State,
    /// False after an error: only a new start knows what the file has.
    usable: bool,
}

impl SourceFile {
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Changes nothing.
    fn open(path: &Path) -> Result<Self, StorageError> {
        let refused = |e: String| StorageError::Corrupt(format!("{}: {e}", path.display()));
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        if bytes.is_empty() || bytes.len() % (2 * BLOCK) != 0 {
            return Err(refused(format!("{} bytes", bytes.len())));
        }
        let slot = bytes.len() / 2;
        let mut valid = Vec::new();
        for (n, bytes) in bytes.chunks_exact(slot).enumerate() {
            valid.extend(read_slot(bytes).map_err(refused)?.map(|(c, s)| (c, n, s)));
        }
        let last = valid.into_iter().max_by_key(|(counter, ..)| *counter);
        let (counter, last, state) =
            last.ok_or_else(|| refused("neither slot is valid: this is not a new file".into()))?;
        Ok(Self {
            file,
            slot,
            last,
            counter,
            state,
            usable: true,
        })
    }

    /// Writes again what was read. It may only be in the memory of the system: the process that wrote it can have ended before it synchronized the
    /// file, and after a synchronization that failed, another one proves nothing.
    fn confirm(&mut self) -> Result<(), StorageError> {
        self.store(self.state.clone())
    }

    /// Replaces the state, durably. `synced`: for each shard, the last sequence that its disk has now.
    pub fn write(
        &mut self,
        synced: Vec<u64>,
        change: impl FnOnce(&mut State),
    ) -> Result<(), StorageError> {
        let mut state = self.state.clone();
        state.synced = synced;
        change(&mut state);
        self.store(state)
    }

    fn store(&mut self, state: State) -> Result<(), StorageError> {
        if !std::mem::take(&mut self.usable) {
            let e = "the file of a source takes no other state before the next start: a write has failed";
            return Err(io::Error::other(e).into());
        }
        let end = || io::Error::other("the file of a source has used its last number");
        let (slot, counter) = (1 - self.last, self.counter.checked_add(1).ok_or_else(end)?);
        let bytes = state.encode(counter);
        if bytes.len() > self.slot || state.synced.len() != self.state.synced.len() {
            let e = "the file of a source keeps its number of shards and its length";
            return Err(io::Error::other(e).into());
        }
        fault("slot_write")?;
        self.file.write_all_at(&bytes, (slot * self.slot) as u64)?;
        fault("slot_sync")?;
        self.file.sync_data()?;
        (self.last, self.counter, self.state) = (slot, counter, state);
        self.usable = true;
        Ok(())
    }

    /// Compares a journal with this file.
    fn compare(&mut self, shard: u16, last_seq: u64) -> Result<(), StorageError> {
        if let Err(e) = self.state.compare(shard as usize, last_seq) {
            eprintln!("{e}");
            self.require_reconciliation(State::suspect)?;
        }
        Ok(())
    }

    /// The source and the engine do not have the same history. This is written as soon as it is known, before anything else, and again if the file
    /// already says it: a former attempt can have stopped before the disk had it.
    fn require_reconciliation(
        &mut self,
        change: impl FnOnce(&mut State),
    ) -> Result<(), StorageError> {
        fault("required")?;
        let mut state = self.state.clone();
        change(&mut state);
        state.required = true;
        self.store(state)
    }
}

/// `outbox/` of a directory, locked by the caller.
#[derive(Debug)]
pub struct Directory {
    path: PathBuf,
    engine: u128,
    shards: usize,
    files: BTreeMap<u128, SourceFile>,
}

impl Directory {
    /// Reads and checks every file, changes nothing.
    fn read(data_dir: &Path, shards: usize) -> Result<Self, StorageError> {
        let path = data_dir.join(DIR);
        let engine = read_engine(&path)?.ok_or_else(|| {
            StorageError::Corrupt(format!(
                "{} is missing although META requires it: opening refused",
                path.join(ENGINE).display()
            ))
        })?;
        let mut directory = Self {
            engine,
            shards,
            files: BTreeMap::new(),
            path,
        };
        for entry in fs::read_dir(&directory.path)? {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            if [ENGINE, COPY].contains(&&*name) || name.starts_with('.') || name.ends_with(".tmp") {
                continue;
            }
            let path = directory.path.join(&*name);
            let Some(source) = identity(&name) else {
                return corrupt(format!("{}: unknown file", path.display()));
            };
            let file = SourceFile::open(&path)?;
            directory
                .check(source, file.state())
                .map_err(|e| StorageError::Corrupt(format!("{}: {e}", path.display())))?;
            directory.files.insert(source, file);
        }
        Ok(directory)
    }

    /// Fails for a state that cannot be the one of a file of this directory, or that has a channel of another source.
    pub fn check(&self, source: u128, state: &State) -> Result<(), String> {
        if state.source != source {
            return Err(format!("file of the source {}", name(state.source)));
        }
        if state.engine != self.engine {
            return Err(format!("file of the engine {}", name(state.engine)));
        }
        if state.synced.len() != self.shards {
            return Err(format!("{} shards", state.synced.len()));
        }
        let mut seen = state.channels.clone();
        let others = self.states().filter(|s| s.source != source);
        let in_use = others.filter(|s| s.phase != Phase::Released);
        if state.phase != Phase::Released {
            seen.extend(in_use.flat_map(|s| &s.channels));
        }
        seen.sort_unstable();
        match seen.windows(2).find(|w| w[0] == w[1]) {
            Some(twice) => Err(format!("the channel {:?} has two sources", twice[0])),
            None => Ok(()),
        }
    }

    /// Every source must be in `served` or be released: the jobs of any other one would run without the verification of its relay.
    fn check_served(&self, served: &[u128]) -> Result<(), String> {
        if let Some(source) = served.iter().find(|s| !self.files.contains_key(s)) {
            return Err(format!(
                "the source {} has no file in {}: it is never taken for a new one",
                name(*source),
                self.path.display()
            ));
        }
        for state in self.states() {
            let why = match (served.contains(&state.source), state.phase) {
                (false, Phase::Released) if state.required => REQUIRED,
                (false, Phase::Released) => continue,
                (false, _) => "is not released",
                (true, Phase::Released) => "is released: attach it first",
                (true, _) => continue,
            };
            return Err(format!("the source {} {why}", name(state.source)));
        }
        Ok(())
    }

    pub fn engine(&self) -> u128 {
        self.engine
    }

    /// States of the files, in the order of their sources.
    pub fn states(&self) -> impl Iterator<Item = &State> {
        self.files.values().map(SourceFile::state)
    }

    pub fn file(&mut self, source: u128) -> Option<&mut SourceFile> {
        self.files.get_mut(&source)
    }

    /// Creates the file of a new source.
    pub fn create(&mut self, state: State) -> Result<(), StorageError> {
        let (source, path) = (state.source, self.path.join(name(state.source)));
        let known = self.files.contains_key(&source) || path.exists();
        let refused = match known {
            true => Err("this source already has its file".into()),
            false => self.check(source, &state),
        };
        refused.map_err(|e| io::Error::other(format!("{}: {e}", path.display())))?;
        let bytes = [state.encode(1), state.encode(2)].concat();
        publish(&path, &bytes, SOURCE_POINTS)?;
        self.files.insert(source, SourceFile::open(&path)?);
        Ok(())
    }

    /// True if this directory is a copy, or if the backup of the original is not over.
    pub fn is_copy(&self) -> io::Result<bool> {
        self.path.join(COPY).try_exists()
    }

    /// The directory is a restored copy, and an operator takes it: every source needs a reconciliation, and only then is it an ordinary directory.
    /// A command that was not finished starts again: its jobs may have run since the copy, whatever the source says of its link. A released source
    /// has nothing to reconcile: this copy does not have any of its jobs either.
    pub fn take_copy(&mut self) -> Result<(), StorageError> {
        let files = self.files.values_mut();
        for file in files.filter(|f| f.state.phase != Phase::Released) {
            file.require_reconciliation(|s| s.command = 0)?;
        }
        fault("copy_remove")?;
        match fs::remove_file(self.path.join(COPY)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        fault("copy_remove_dirsync")?;
        sync_dir(&self.path)?;
        Ok(())
    }

    /// Gives the files to an engine that starts with the sources `served`.
    pub fn serve(self, served: &[u128]) -> Result<Sources, StorageError> {
        self.check_served(served)
            .map_err(StorageError::ConfigIncompatible)?;
        self.sources()
    }

    fn sources(self) -> Result<Sources, StorageError> {
        let mut sources = Sources {
            served: Vec::new(),
            released: Vec::new(),
        };
        for mut file in self.files.into_values() {
            file.confirm()?;
            if file.state.phase == Phase::Released {
                sources.released.push(Mutex::new(file));
                continue;
            }
            sources.served.push(Arc::new(Attached {
                source: Arc::new(Source::new(file.state.channels.clone(), self.shards)),
                file: Mutex::new(file),
                copy: self.path.join(COPY),
            }));
        }
        Ok(sources)
    }
}

/// Sources of an engine that starts.
pub struct Sources {
    pub served: Vec<Arc<Attached>>,
    /// Their channels are ordinary ones, but an older journal could bring their jobs back.
    released: Vec<Mutex<SourceFile>>,
}

impl Sources {
    /// What the shards share with the relays.
    pub(crate) fn shared(&self) -> Vec<Arc<Source>> {
        self.served.iter().map(|a| a.source.clone()).collect()
    }

    /// Compares the journal of a shard, as the start found it, with the files. The shard has not written anything yet: with the records of this
    /// start, an older journal could be long enough at the next one.
    pub(crate) fn compare(&self, shard: u16, last_seq: u64) -> Result<(), StorageError> {
        for attached in &self.served {
            attached.file().compare(shard, last_seq)?;
        }
        for file in &self.released {
            let mut file = file.lock().unwrap();
            file.compare(shard, last_seq)?;
            if file.state.required {
                return corrupt(format!("the source {} {REQUIRED}", name(file.state.source)));
            }
        }
        Ok(())
    }
}

/// Why the relay of a source must not open it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Obstacle {
    /// `outbox/COPY` is there: a backup of this directory is in progress or forgot to remove it, or this directory is a restored copy.
    Copy,
    Reconciliation,
    /// The source is not attached: only the command in progress goes on.
    Phase(Phase),
}

/// Source of a running engine: its relay writes the file, the shards and the relay share the rest.
pub struct Attached {
    pub source: Arc<Source>,
    file: Mutex<SourceFile>,
    copy: PathBuf,
}

impl Attached {
    pub fn file(&self) -> MutexGuard<'_, SourceFile> {
        self.file.lock().unwrap()
    }

    /// To ask before each opening: the marker of a copy can come and go while the engine runs.
    pub fn obstacle(&self) -> io::Result<Option<Obstacle>> {
        if self.copy.try_exists()? {
            return Ok(Some(Obstacle::Copy));
        }
        let file = self.file();
        Ok(match file.state.phase {
            _ if file.state.required => Some(Obstacle::Reconciliation),
            Phase::Attached => None,
            phase => Some(Obstacle::Phase(phase)),
        })
    }
}

/// Opens a directory like `open_data_dir`, with its sources if it has the marker.
pub fn open(
    dir: &Path,
    shard_count: usize,
) -> Result<(DataDirLock, Option<Routes>, Option<Directory>), StorageError> {
    let (lock, mut routes) = read_data_dir(dir, shard_count)?;
    let directory = lock.has_sources.then(|| Directory::read(dir, shard_count));
    let directory = directory.transpose()?;
    if let Some(routes) = &mut routes {
        // Its end would write in the journals before their comparison with the files of the sources.
        if directory.is_some() && routes.table().unfinished().is_some() {
            return corrupt("an unfinished migration in a directory that has sources");
        }
        routes.settle()?;
    }
    Ok((lock, routes, directory))
}

/// Directory of a stopped engine. It stays locked until the end of the command that reads it.
pub struct Stopped {
    dir: PathBuf,
    cfg: Arc<Config>,
    routes: Option<Routes>,
    directory: Option<Directory>,
    lock: DataDirLock,
}

/// What the journals have in some channels. The jobs that have not ended come with their shard.
#[derive(Clone, Debug, Default)]
pub struct Jobs {
    /// Held jobs. True for those in doubt.
    pub held: Vec<(usize, u128, bool)>,
    /// Those that are not held.
    pub released: Vec<(usize, u128)>,
    /// Dead jobs whose trace is still there.
    pub dead: Vec<u128>,
}

/// Sources whose file knows more than a journal, and the reason.
pub type Older = BTreeMap<u128, String>;

/// What a command does with a job that has not ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edit {
    /// It is held, in doubt.
    Hold,
    /// It disappears.
    Drop,
    /// It is an ordinary job, although it has no row.
    Release,
}

impl Edit {
    pub fn run(self, shard: &mut Shard, id: u128, now: u64) -> solid_engine_core::Result<()> {
        match self {
            Self::Hold => drop(shard.hold_again(id, now)?),
            // The start that comes before can have ended the job: its worker had the last attempt.
            Self::Drop if !shard.drop_held(id, now)? => drop(shard.cancel(id, now)),
            Self::Drop => {}
            Self::Release => drop(shard.release_held(id, now, 0, now)?),
        }
        Ok(())
    }
}

impl Stopped {
    /// Changes nothing.
    pub fn open(dir: &Path, cfg: &Arc<Config>) -> Result<Self, String> {
        let shards = cfg.engine.shards;
        if cfg.storage.durability == Durability::Memory {
            return Err("durability = memory: there is no directory".into());
        }
        if !dir.join(meta::FILE).exists() {
            return Err(format!("{}: no engine has used it", dir.display()));
        }
        let (lock, routes) = read_data_dir(dir, shards).map_err(|e| e.to_string())?;
        if routes
            .as_ref()
            .is_some_and(|r| r.table().unfinished().is_some())
        {
            return Err(
                "a migration is not finished: start the engine once, then try again".into(),
            );
        }
        let directory = lock.has_sources.then(|| Directory::read(dir, shards));
        Ok(Self {
            dir: dir.into(),
            cfg: cfg.clone(),
            routes,
            directory: directory.transpose().map_err(|e| e.to_string())?,
            lock,
        })
    }

    /// Directory of another engine, whatever its number of shards is.
    pub fn of_another(dir: &Path, cfg: &Config) -> Result<Self, String> {
        let mut cfg = cfg.clone();
        cfg.engine.shards = meta::shards(dir).map_err(|e| e.to_string())?;
        Self::open(dir, &Arc::new(cfg))
    }

    /// Files of the sources, if the directory has their marker.
    pub fn directory(&mut self) -> Option<&mut Directory> {
        self.directory.as_mut()
    }

    fn validator(&self) -> Result<ExactValidator, String> {
        let published = channels::published(&self.dir, self.cfg.engine.shards);
        let published = published.map_err(|e| e.to_string())?;
        let known =
            move |c: ChannelRef| matches!(c.kind(), ChannelKind::Exact(id) if id <= published);
        Ok(Arc::new(known))
    }

    /// Reads every journal, and gives the jobs of each of these lists of channels. A job that a worker had is not ended, even if the next start gives
    /// it up.
    pub fn jobs(&self, lists: &[Vec<ChannelRef>]) -> Result<(Vec<Jobs>, Older), String> {
        let shards = self.cfg.engine.shards;
        let validator = self.validator()?;
        let now = solid_engine_core::now_ms();
        let mut found: Vec<Jobs> = lists.iter().map(|_| Jobs::default()).collect();
        let mut older = Older::new();
        for i in 0..shards {
            let refused = |e: String| format!("shard {i}: {e}");
            let path = self.dir.join(format!("shard-{i}"));
            let (routes, cfg) = (self.routes.as_ref(), self.cfg.clone());
            let shard = inspect_shard(routes, &path, i as u16, cfg, now, validator.clone());
            let (mut shard, last_seq) = shard.map_err(|e| refused(e.to_string()))?;
            for state in self.directory.iter().flat_map(Directory::states) {
                if let Err(e) = state.compare(i, last_seq) {
                    older.insert(state.source, e);
                }
            }
            for (channels, found) in lists.iter().zip(&mut found) {
                let source = Arc::new(Source::new(channels.clone(), shards));
                shard.set_sources(std::slice::from_ref(&source));
                let all = shard
                    .held_jobs(&source, 0, usize::MAX)
                    .and_then(|held| Ok((held, shard.reports(&source, usize::MAX)?)));
                let (held, Reports { unmarked, dead }) = all.map_err(|e| refused(e.to_string()))?;
                found
                    .held
                    .extend(held.into_iter().map(|(id, d)| (i, id, d)));
                found
                    .released
                    .extend(unmarked.into_iter().map(|id| (i, id)));
                found.dead.extend(dead);
            }
        }
        Ok((found, older))
    }

    /// Changes jobs in the journals, durably. Every shard is opened like by a start: its journal is compared with the files of the sources, which say
    /// at once if it is an older one, and its former reservations end. Returns the last sequence of each journal.
    pub fn edit(&mut self, edits: &[(usize, u128, Edit)]) -> Result<Vec<u64>, StorageError> {
        let shards = self.cfg.engine.shards;
        let mut of_shard: Vec<Vec<(u128, Edit)>> = vec![Vec::new(); shards];
        for (shard, id, edit) in edits {
            of_shard[*shard].push((*id, *edit));
        }
        if let Some(routes) = &mut self.routes {
            routes.settle()?;
        }
        let first = engine_gen::precheck(&self.dir, shards)?;
        let validator = self.validator().map_err(io::Error::other)?;
        let directory = self.directory.take();
        let directory =
            directory.ok_or_else(|| io::Error::other("this directory has no source"))?;
        let sources = directory.sources()?;
        let (auth, mut ends) = (self.lock.authority(), Vec::with_capacity(shards));
        for (i, edits) in of_shard.iter().enumerate() {
            let (mut shard, mut wal) = recover_shard_with_sources(
                &auth,
                self.routes.as_ref(),
                Some(&sources),
                &self.dir.join(format!("shard-{i}")),
                i as u16,
                self.cfg.clone(),
                validator.clone(),
            )?;
            for some in edits.chunks(EDITS) {
                for (id, edit) in some {
                    let done = edit.run(&mut shard, *id, solid_engine_core::now_ms());
                    done.map_err(|e| io::Error::other(format!("shard {i}: {e}")))?;
                }
                fault("edit_append")?;
                wal.append_batch(&shard.take_batch())?;
            }
            fault("edit_sync")?;
            wal.sync()?;
            ends.push(wal.last_seq());
        }
        if first {
            engine_gen::publish(&self.dir, shards)?;
        }
        drop(sources);
        self.directory = Some(Directory::read(&self.dir, shards)?);
        Ok(ends)
    }

    /// Gives an identity to the engine, then the marker to its directory. Both stay if they are already there.
    pub fn install(&mut self) -> Result<&mut Directory, StorageError> {
        if self.directory.is_none() {
            self.directory = Some(install(&self.dir, self.cfg.engine.shards)?);
        }
        Ok(self.directory.as_mut().expect("read or installed"))
    }

    /// Fails unless nothing of a source is left. Returns the released ones.
    fn check_released(&self) -> Result<Vec<u128>, String> {
        let Some(directory) = &self.directory else {
            let dir = self.dir.display();
            return Err(format!("{dir}: META has no marker to remove"));
        };
        if directory.is_copy().map_err(|e| e.to_string())? {
            return Err(format!(
                "{} exists: this directory is a copy, or its backup is not over",
                directory.path.join(COPY).display()
            ));
        }
        directory.check_served(&[])?;
        let channels: Vec<_> = directory.states().map(|s| s.channels.clone()).collect();
        let (jobs, older) = self.jobs(&channels)?;
        if let Some(e) = older.into_values().next() {
            return Err(e);
        }
        for (source, jobs) in directory.files.keys().zip(jobs) {
            if let Some((shard, id, _)) = jobs.held.first() {
                let source = name(*source);
                return Err(format!(
                    "shard {shard}: the job {id:#x} of the source {source} is held"
                ));
            }
        }
        Ok(directory.files.keys().copied().collect())
    }
}

/// The caller has the lock of `dir`, which has no marker.
fn install(dir: &Path, shard_count: usize) -> Result<Directory, StorageError> {
    let path = dir.join(DIR);
    fault("outbox_mkdir")?;
    fs::create_dir_all(&path)?;
    if read_engine(&path)?.is_none() {
        let mut bytes = ENGINE_MAGIC.to_vec();
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&random()?.to_le_bytes());
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        publish(&path.join(ENGINE), &bytes, ENGINE_POINTS)?;
    }
    // A former attempt can have stopped before it synchronized these names.
    fault("outbox_dirsync")?;
    sync_dir(&path)?;
    sync_dir(dir)?;
    // The marker was removed by its command: every source was released before.
    let directory = Directory::read(dir, shard_count)?;
    directory.check_served(&[]).map_err(StorageError::Corrupt)?;
    meta::set_outbox_marker(dir, shard_count, true)?;
    Ok(directory)
}

/// Checks that the marker of `dir` can be removed. Changes nothing. Returns the released sources.
pub fn check_removal(dir: &Path, cfg: &Arc<Config>) -> Result<Vec<u128>, String> {
    Stopped::open(dir, cfg)?.check_released()
}

/// Removes the marker: the directory is an ordinary one again. The identity of the engine and the files of the sources stay. Returns the released
/// sources.
pub fn remove_marker(dir: &Path, cfg: &Arc<Config>) -> Result<Vec<u128>, String> {
    let mut stopped = Stopped::open(dir, cfg)?;
    let released = stopped.check_released()?;
    let text = |e: StorageError| e.to_string();
    // Without the marker, nothing reads these files any more: what they say must be on the disk first.
    let files = stopped.directory.iter_mut().flat_map(|d| &mut d.files);
    for (_, file) in files {
        file.confirm().map_err(text)?;
    }
    meta::set_outbox_marker(dir, cfg.engine.shards, false).map_err(text)?;
    Ok(released)
}

const ENGINE_POINTS: [&str; 4] = [
    "engine_write",
    "engine_sync",
    "engine_rename",
    "engine_dirsync",
];
const SOURCE_POINTS: [&str; 4] = [
    "source_write",
    "source_sync",
    "source_rename",
    "source_dirsync",
];

/// A new file, never visible before its content is on the disk.
fn publish(path: &Path, bytes: &[u8], points: [&str; 4]) -> Result<(), StorageError> {
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    fault(points[0])?;
    file.write_all(bytes)?;
    fault(points[1])?;
    file.sync_all()?;
    fault(points[2])?;
    fs::rename(&tmp, path)?;
    fault(points[3])?;
    sync_dir(path.parent().unwrap())?;
    Ok(())
}

/// Identity in `outbox/ENGINE`, `None` if there is no such file.
fn read_engine(directory: &Path) -> Result<Option<u128>, StorageError> {
    let path = directory.join(ENGINE);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let refused = |why| corrupt(format!("{}: {why}: opening refused", path.display()));
    let Ok(bytes) = <[u8; ENGINE_LEN]>::try_from(bytes) else {
        return refused("wrong length");
    };
    let number = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
    if &bytes[..8] != ENGINE_MAGIC || crc32fast::hash(&bytes[..28]) != number(28) {
        return refused("damaged");
    }
    if number(8) != VERSION {
        return refused("unknown version");
    }
    Ok(Some(u128::from_le_bytes(bytes[12..28].try_into().unwrap())))
}

/// Random identity or link: never 0.
pub fn random() -> io::Result<u128> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(u128::from_le_bytes(bytes).max(1))
}

/// An identity, as the databases write it: `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`.
pub fn name(identity: u128) -> String {
    let hex = format!("{identity:032x}");
    let parts = [
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..],
    ];
    parts.join("-")
}

fn identity(text: &str) -> Option<u128> {
    let identity = u128::from_str_radix(&text.replace('-', ""), 16).ok()?;
    (name(identity) == text).then_some(identity)
}

#[cfg(test)]
mod tests;
