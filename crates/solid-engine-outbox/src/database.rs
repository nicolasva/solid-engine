//! The database of a source, whatever its kind: each one is an option of the program.

#[cfg(feature = "mariadb")]
use crate::mariadb;
#[cfg(feature = "postgres")]
use crate::postgres;
use crate::settings::{Place, Settings};
use crate::source::{Batch, Change, Database, Found, Mark, Marked, Next, Old, RowState};
#[cfg(feature = "sqlite")]
use crate::sqlite;
use std::time::Duration;

/// Where the database of a source is. Nothing of it is ever a part of an error.
#[derive(Clone)]
pub enum Address {
    #[cfg(feature = "mariadb")]
    MariaDb(mariadb::Address),
    /// With the schema of the tables.
    #[cfg(feature = "postgres")]
    PostgreSql(Box<postgres::Address>, String),
    #[cfg(feature = "sqlite")]
    Sqlite(sqlite::Address),
}

/// Session with the database of a source, for a relay or a command. It has the lock of this source.
pub enum Session {
    #[cfg(feature = "mariadb")]
    MariaDb(Box<mariadb::Session>),
    #[cfg(feature = "postgres")]
    PostgreSql(Box<postgres::Session>),
    #[cfg(feature = "sqlite")]
    Sqlite(Box<sqlite::Session>),
}

/// The same request, for the session of each kind.
macro_rules! with {
    ($session:expr, $own:ident => $request:expr) => {
        match $session {
            #[cfg(feature = "mariadb")]
            Session::MariaDb($own) => $request,
            #[cfg(feature = "postgres")]
            Session::PostgreSql($own) => $request,
            #[cfg(feature = "sqlite")]
            Session::Sqlite($own) => $request,
        }
    };
}

impl Address {
    pub fn of(settings: &Settings) -> Result<Self, String> {
        match &settings.place {
            #[cfg(feature = "mariadb")]
            Place::MariaDb { url_env, tls_ca } => Ok(Self::MariaDb(mariadb::Address::of(
                url_env,
                tls_ca.as_deref(),
            )?)),
            #[cfg(not(feature = "mariadb"))]
            Place::MariaDb { .. } => Err(without(settings, "outbox-mariadb")),
            #[cfg(feature = "postgres")]
            Place::PostgreSql {
                url_env,
                tls_ca,
                schema,
            } => {
                let address = postgres::Address::of(url_env, tls_ca.as_deref())?;
                Ok(Self::PostgreSql(Box::new(address), schema.clone()))
            }
            #[cfg(not(feature = "postgres"))]
            Place::PostgreSql { .. } => Err(without(settings, "outbox-postgres")),
            #[cfg(feature = "sqlite")]
            Place::Sqlite(path) => Ok(Self::Sqlite(sqlite::Address::of(path))),
            #[cfg(not(feature = "sqlite"))]
            Place::Sqlite(_) => Err(without(settings, "outbox-sqlite")),
        }
    }

    /// What an operator runs in the source to declare that it, or its engine, comes from a copy.
    pub fn declaration(&self) -> &'static str {
        match self {
            #[cfg(feature = "mariadb")]
            Self::MariaDb(_) => mariadb::DECLARATION,
            #[cfg(feature = "postgres")]
            Self::PostgreSql(..) => postgres::DECLARATION,
            #[cfg(feature = "sqlite")]
            Self::Sqlite(_) => sqlite::DECLARATION,
        }
    }
}

#[cfg(not(all(feature = "mariadb", feature = "postgres", feature = "sqlite")))]
fn without(settings: &Settings, option: &str) -> String {
    format!(
        "the source {}: this server was compiled without the option {option}",
        settings.name
    )
}

impl Session {
    /// `patience`: how long another session can keep the lock of this source.
    pub async fn open(address: &Address, patience: Duration) -> Result<Self, String> {
        Ok(match address {
            #[cfg(feature = "mariadb")]
            Address::MariaDb(address) => {
                Self::MariaDb(Box::new(mariadb::Session::open(address, patience).await?))
            }
            #[cfg(feature = "postgres")]
            Address::PostgreSql(address, schema) => {
                let session = postgres::Session::open(address, schema, patience).await?;
                Self::PostgreSql(Box::new(session))
            }
            #[cfg(feature = "sqlite")]
            Address::Sqlite(address) => {
                Self::Sqlite(Box::new(sqlite::Session::open(address, patience).await?))
            }
        })
    }

    /// Identity of the source.
    pub fn source(&self) -> u128 {
        with!(self, s => s.source)
    }

    /// Something that the owner of the database should change, if there is anything.
    pub async fn warning(&mut self) -> Result<Option<String>, String> {
        with!(self, s => s.warning().await)
    }
}

/// For the commands only.
impl Session {
    /// `look`, without its transaction: a command can last. Its lock keeps every relay away.
    pub async fn examine(&mut self, ids: &[u128]) -> Result<Found, String> {
        with!(self, s => s.examine(ids).await)
    }

    /// Gives the lock of the source back for this time, then takes it again. Fails if another session has had it, or has changed the link: the
    /// former engine still runs. A success proves nothing: this engine may only be cut from the source for a while.
    pub async fn observe(&mut self, time: Duration) -> Result<(), String> {
        with!(self, s => s.observe(time).await)
    }

    /// Number of rows in each state, in the order of the states.
    pub async fn count(&mut self) -> Result<Vec<(RowState, u64)>, String> {
        with!(self, s => s.count().await)
    }

    /// Number of rows that `Change::lost` describes.
    pub async fn count_lost(&mut self, change: &Change) -> Result<u64, String> {
        with!(self, s => s.count_lost(change).await)
    }

    /// Takes the source from its engine, whose jobs have all ended. `dead`: those that are dead.
    pub async fn release(&mut self, engine: u128, link: u128, dead: &[u128]) -> Result<(), String> {
        with!(self, s => s.release(engine, link, dead).await)
    }
}

impl Database for Session {
    async fn look(&mut self, ids: &[u128]) -> Result<Found, String> {
        with!(self, s => s.look(ids).await)
    }

    async fn take(&mut self, link: u128) -> Result<(), String> {
        with!(self, s => s.take(link).await)
    }

    async fn read(&mut self, next: &Next) -> Result<Batch, String> {
        with!(self, s => s.read(next).await)
    }

    async fn mark(
        &mut self,
        mark: &Mark<'_>,
        next: &Next,
    ) -> Result<Option<(Marked, Batch)>, String> {
        with!(self, s => s.mark(mark, next).await)
    }

    async fn clean(&mut self, old: &Old) -> Result<(u64, bool), String> {
        with!(self, s => s.clean(old).await)
    }

    async fn change(&mut self, change: &Change) -> Result<(), String> {
        with!(self, s => s.change(change).await)
    }
}
