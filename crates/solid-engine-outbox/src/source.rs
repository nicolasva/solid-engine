//! What a relay needs from the database of a source. Each kind of database has its own implementation; the rules are in `relay`, once for all of
//! them.
//!
//! The tables belong to the owner of the database (`sql/`): the server never creates nor changes them. Their control row holds a *link*, a random
//! number that every write of a relay compares and replaces. A *mark* is the transaction that says which rows are delivered; the control row counts
//! them.

use solid_engine_core::outbox;
use std::future::Future;
use std::time::Duration;

/// Date of a row, in microseconds since 1970.
pub type Date = i64;

/// Column `state` of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RowState {
    /// Committed, and never executed.
    Pending = 0,
    /// The engine has its job. It says nothing about the end of this job.
    Delivered = 1,
    /// Refused for good, see [`Refusal`].
    Blocked = 2,
    /// Nobody can tell whether its job was executed.
    Uncertain = 3,
    /// An operator does not want its job.
    Skipped = 4,
    /// An operator wants its job to run, whatever happened before.
    Again = 5,
    /// The engine gave its job up.
    Dead = 6,
}

impl RowState {
    pub fn read(number: i16) -> Option<Self> {
        use RowState::*;
        let all = [Pending, Delivered, Blocked, Uncertain, Skipped, Again, Dead];
        all.into_iter().find(|s| *s as i16 == number)
    }
}

/// Column `refusal` of a blocked row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Refusal {
    /// The identifier 0 is not one.
    InvalidId = 1,
    PayloadTooLarge = 2,
    /// Another job has this identifier.
    IdTaken = 3,
    /// The configuration of the source does not have this channel.
    UnknownChannel = 4,
    /// Priority or number of attempts.
    InvalidValue = 5,
}

impl From<outbox::Refusal> for Refusal {
    fn from(refusal: outbox::Refusal) -> Self {
        match refusal {
            outbox::Refusal::InvalidId => Self::InvalidId,
            outbox::Refusal::PayloadTooLarge => Self::PayloadTooLarge,
            outbox::Refusal::IdTaken => Self::IdTaken,
        }
    }
}

/// Column `state` of the control row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SourceState {
    New = 0,
    Attached = 1,
    Released = 2,
    /// An operator has declared that the source, or its engine, comes from a copy.
    Restored = 3,
}

impl SourceState {
    pub fn read(number: i16) -> Option<Self> {
        use SourceState::*;
        let all = [New, Attached, Released, Restored];
        all.into_iter().find(|s| *s as i16 == number)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Control {
    pub source: u128,
    pub state: SourceState,
    /// Engine that owns the source, 0 if there is none.
    pub engine: u128,
    pub link: u128,
    /// Number of the last mark.
    pub marks: u64,
    /// Last mark that had rows, and how many.
    pub last_mark: u64,
    pub last_count: u64,
    /// Every job delivered up to this mark has ended.
    pub finished: u64,
}

/// Row whose job the engine already has, or may have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Known {
    pub id: u128,
    pub state: RowState,
    /// Mark that delivered it, 0 if there is none.
    pub mark: u64,
    pub run_at: Date,
}

/// Row to deliver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub id: u128,
    pub channel: String,
    pub key: Vec<u8>,
    /// `None` if it is larger than `Next::payload`.
    pub payload: Option<Vec<u8>>,
    pub priority: i32,
    pub max_attempts: i32,
    pub run_at: Date,
    /// Its state is `Again`, and not `Pending`.
    pub again: bool,
}

/// What an opening finds.
#[derive(Clone, Debug)]
pub struct Found {
    pub control: Control,
    /// Number of rows of `Control::last_mark` that are still there.
    pub last_rows: u64,
    pub known: Vec<Known>,
}

/// Place of a row among the pending ones: its date, then its identifier.
pub type Place = (Date, u128);

/// What a read asks for.
#[derive(Clone, Debug)]
pub struct Next {
    /// Rows whose state the relay wants to know.
    pub known: Vec<u128>,
    /// The rows to deliver after this place, dated `until` at the latest, in order: `Pending` or `Again`.
    pub after: Place,
    pub until: Date,
    /// How many of them, and how many bytes of payloads, or one row.
    pub rows: usize,
    pub bytes: usize,
    /// Largest payload that is worth reading.
    pub payload: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Batch {
    /// Link of the source at this moment.
    pub link: u128,
    /// Without those that have no row any more.
    pub known: Vec<Known>,
    pub rows: Vec<Row>,
    /// Nothing else is to deliver after these rows, up to `Next::until`.
    pub end: bool,
}

/// One transaction of the relay.
#[derive(Clone, Debug)]
pub struct Mark<'a> {
    pub engine: u128,
    /// Link that the source must have, and the one that it gets.
    pub expected: u128,
    pub link: u128,
    pub finished: u64,
    /// Rows whose jobs are held: they become `Delivered`.
    pub held: &'a [u128],
    pub refused: &'a [(u128, Refusal)],
    pub dead: &'a [u128],
}

/// What this transaction has really done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Marked {
    /// Number of this mark.
    pub marks: u64,
    /// Rows that it has delivered, and their dates. The others were not to deliver any more, or another transaction has them.
    pub delivered: Vec<(u128, Date)>,
    /// Refused rows that have nothing more to learn. Another transaction has the others.
    pub blocked: Vec<u128>,
    /// The same for the dead jobs. A pending row has one only if somebody changed it: its admission must still find the job, and say so.
    pub told: Vec<u128>,
}

/// Rows to delete: they are `Delivered`, up to `Control::finished`, and no engine needs them any more. The last mark that had rows keeps its own
/// ones.
#[derive(Clone, Copy, Debug)]
pub struct Old {
    /// Link that the source must have.
    pub link: u128,
    /// Time since their delivery.
    pub keep: Duration,
    /// The marks before this one have no such row any more.
    pub from: u64,
    /// How many rows to look at.
    pub rows: usize,
}

/// Transaction of a command, whose engine is stopped: this engine gets the source, or keeps it after a restore. The rows whose job may have been
/// executed, or lost, become `Uncertain`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    /// Owner that the source has until now, 0 if there is none, and the next one.
    pub former: u128,
    pub engine: u128,
    /// Link that it gets, and the number of this mark, which was never used.
    pub link: u128,
    pub marks: u64,
    /// Rows whose job this engine has, or the trace of its death.
    pub jobs: Vec<u128>,
    /// Those that become `Uncertain`, and those that become `Delivered` by this mark: their job goes on.
    pub uncertain: Vec<u128>,
    pub delivered: Vec<u128>,
    /// The other ones that become `Uncertain`.
    pub lost: Lost,
    /// For the log of the source: what was done, and what the operator has said.
    pub action: &'static str,
    pub statement: Option<String>,
}

/// Rows without any job in an engine, which cannot say what this job has become.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lost {
    /// All those that are `Pending`, `Again` or `Blocked`.
    pub waiting: bool,
    /// The `Delivered` ones, by their mark: above the first number, or from the second one to the third one.
    pub above: u64,
    pub between: (u64, u64),
}

/// Session of a relay. It holds the lock of the source until its end: there is one relay at a time. After an error, nobody knows what the source has
/// done: the session is over. The errors have codes, never a value of a row nor anything of the address of the database.
///
/// Everything that a session returns is durable: the database cannot lose it any more. A row that disappears with a crash would leave its job alone
/// in the engine, and a decision that disappears would find its job already dropped: nothing would tell this from a restore.
pub trait Database {
    /// Locks the control row until `take`, and reads it with these rows. They are only durable after `take`.
    fn look(&mut self, ids: &[u128]) -> impl Future<Output = Result<Found, String>>;

    /// Replaces the link that `look` has found, and ends its transaction.
    fn take(&mut self, link: u128) -> impl Future<Output = Result<(), String>>;

    fn read(&mut self, next: &Next) -> impl Future<Output = Result<Batch, String>>;

    /// Marks the source durably, then reads what follows. `None`: the link was not the expected one, and nothing has changed.
    fn mark(
        &mut self,
        mark: &Mark<'_>,
        next: &Next,
    ) -> impl Future<Output = Result<Option<(Marked, Batch)>, String>>;

    /// Deletes some old rows, in the order of their marks. Returns the next value of `Old::from`, and whether more of them can go at once. An error
    /// only says that they may still be there: the session goes on.
    fn clean(&mut self, old: &Old) -> impl Future<Output = Result<(u64, bool), String>>;

    /// For the commands: one transaction of its own, which fails unless the source still has the link that `look` has found, and its former owner.
    fn change(&mut self, change: &Change) -> impl Future<Output = Result<(), String>>;
}
