//! A real PostgreSQL does what the tables of the simulation do.
//!
//! `OUTBOX_POSTGRES_BIN=<directory of initdb> cargo test -p solid-engine-outbox --features postgres --test postgres -- --ignored`
#![cfg(feature = "postgres")]
mod cluster;
#[path = "../../solid-engine-core/tests/outbox_reference/random.rs"]
mod random;
mod tables;

use cluster::Cluster;
use futures_util::future::join;
use random::Random;
use solid_engine_outbox::postgres::{Address, Session};
use solid_engine_outbox::source::{
    Batch, Control, Database, Mark, Marked, Next, Refusal, Row, RowState, SourceState,
};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::Duration;
use tables::{Line, Tables};
use tokio::time::sleep;
use tokio_postgres::{Client, NoTls};

const ENGINE: u128 = 77;
/// 2026-01-01, in microseconds.
const DATE: i64 = 1_767_225_600_000_000;

fn run<T>(test: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    runtime.unwrap().block_on(test)
}

async fn session(cluster: &Cluster, user: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(&cluster.url(user), NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
}

/// A replica of this server, which follows it.
fn replica(cluster: &Cluster) -> Cluster {
    let replica = Cluster::empty("replica");
    let source = format!("-R -U admin -h {}", cluster.dir.display());
    replica.run("pg_basebackup", &source);
    replica.up("");
    replica
}

/// Opens a source whose last session may have just ended.
async fn open(url: &str, schema: &str) -> Session {
    let address = Address::read(url).unwrap();
    let session = Session::open(&address, schema, Duration::from_secs(10));
    session.await.unwrap()
}

/// Settings that would break the promises of a relay, if its session did not have its own ones.
const WEAK: &str = "ALTER ROLE relay SET synchronous_commit = off;
    ALTER ROLE relay SET default_transaction_isolation = serializable;
    ALTER ROLE relay SET search_path = nowhere; ALTER ROLE relay SET row_security = on;
    ALTER ROLE relay SET timezone = 'Asia/Kolkata'; ALTER ROLE relay SET bytea_output = escape";

fn uuid(id: u128) -> String {
    format!("'{}'", solid_engine_storage::outbox::name(id))
}

/// A source with an owner, in the database and in memory.
async fn attached(admin: &Client, schema: &str) -> Tables {
    let owner = uuid(ENGINE);
    let text =
        format!("UPDATE {schema}.solid_engine_outbox_source SET state = 1, engine_id = {owner}");
    admin.batch_execute(&text).await.unwrap();
    Tables {
        control: control(admin, schema).await,
        lines: BTreeMap::new(),
    }
}

async fn control(admin: &Client, schema: &str) -> Control {
    let text = format!(
        "SELECT source_id::text, state::integer, coalesce(engine_id::text, ''), link::text, marks, last_mark, last_count::bigint, finished
         FROM {schema}.solid_engine_outbox_source"
    );
    let row = admin.query_one(&text, &[]).await.unwrap();
    let id = |column| {
        let hex = row.get::<_, String>(column).replace('-', "");
        u128::from_str_radix(&hex, 16).unwrap_or(0)
    };
    let number = |column| row.get::<_, i64>(column) as u64;
    Control {
        source: id(0),
        state: SourceState::read(row.get::<_, i32>(1) as i16).unwrap(),
        engine: id(2),
        link: id(3),
        marks: number(4),
        last_mark: number(5),
        last_count: number(6),
        finished: number(7),
    }
}

fn hex(bytes: &[u8]) -> String {
    let digits: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("'\\x{digits}'::bytea")
}

/// Date of the database, from microseconds since 1970.
fn date(us: i64) -> String {
    format!("('epoch'::timestamptz + {us} * interval '1 microsecond')")
}

/// Another transaction, which has some rows for a while.
#[derive(Default)]
struct Transaction {
    open: bool,
    /// Rows that it changes: nobody sees it before its commit.
    skipped: Vec<u128>,
}

struct Comparison<'a> {
    cluster: &'a Cluster,
    schema: String,
    random: Random,
    admin: Client,
    application: Client,
    operator: Client,
    transaction: Transaction,
    session: Option<Session>,
    tables: Tables,
}

impl<'a> Comparison<'a> {
    async fn new(cluster: &'a Cluster, seed: u64) -> Self {
        let schema = format!("s{seed}");
        let admin = session(cluster, "admin").await;
        cluster.source(&schema);
        let tables = attached(&admin, &schema).await;
        let relay = open(&cluster.url("relay"), &schema).await;
        Self {
            random: Random(seed),
            application: session(cluster, "application").await,
            operator: session(cluster, "admin").await,
            transaction: Transaction::default(),
            session: Some(relay),
            tables,
            admin,
            schema,
            cluster,
        }
    }

    fn table(&self) -> String {
        format!("{}.solid_engine_outbox", self.schema)
    }

    /// Some identifiers: most of them are those of a row.
    fn some(&mut self, most: usize) -> Vec<u128> {
        let all: Vec<u128> = self.tables.lines.keys().copied().collect();
        let mut some = BTreeSet::new();
        for _ in 0..self.random.below(most + 1) {
            some.extend(self.random.pick(&all));
        }
        if self.random.one_in(4) {
            some.insert(self.random.next() as u128);
        }
        some.into_iter().collect()
    }

    fn next(&mut self) -> Next {
        let random = &mut self.random;
        let places: Vec<_> = self
            .tables
            .lines
            .values()
            .map(|l| (l.row.run_at, l.row.id))
            .collect();
        let place = random.pick(&places).filter(|_| random.one_in(2));
        let last = random.pick(&places).filter(|_| random.one_in(2));
        let (rows, bytes, payload) = (
            random.pick(&[0, 1, 2, 5, 1000]).unwrap(),
            random.pick(&[0, 1, 200, 6_000, 8 << 20]).unwrap(),
            random.pick(&[0, 10, 4_999, 1 << 20]).unwrap(),
        );
        Next {
            after: place.unwrap_or((i64::MIN, 0)),
            until: last.map_or(DATE + random.below(6_000_000) as i64, |place| place.0),
            rows,
            bytes,
            payload,
            known: self.some(6),
        }
    }

    async fn step(&mut self) {
        match self.random.below(20) {
            0..=4 => self.insert().await,
            5 | 6 => self.begin().await,
            7 => self.end().await,
            8 | 9 => self.touch().await,
            10..=12 => {
                let next = self.next();
                let batch = self.session().read(&next).await.unwrap();
                assert_eq!(sorted(batch), sorted(self.tables.read(&next)), "{next:?}");
            }
            13..=18 => self.mark().await,
            _ => self.open().await,
        }
        self.verify().await;
    }

    async fn insert(&mut self) {
        let mut values = Vec::new();
        for _ in 0..1 + self.random.below(5) {
            let random = &mut self.random;
            let id = ((random.next() as u128) << 64) | random.next() as u128;
            let mut bytes = |n: usize| (0..n).map(|_| random.next() as u8).collect::<Vec<u8>>();
            let (key, sizes) = (bytes(3), [0, 1, 100, 5_000]);
            let size = random.pick(&sizes).unwrap();
            let payload = (0..size).map(|_| random.next() as u8).collect();
            let row = Row {
                id,
                channel: random
                    .pick(&["mails", "bills", "", "é🎉\"'\\"])
                    .unwrap()
                    .into(),
                key: key[..random.below(4)].to_vec(),
                payload: Some(payload),
                priority: random.below(256) as i32,
                max_attempts: random.pick(&[0, 1, i32::MAX]).unwrap(),
                run_at: DATE + (random.below(5) * 1_000_000 + random.below(3)) as i64,
            };
            values.push(format!(
                "({}, '{}', {}, {}, {}, {}, {})",
                uuid(id),
                row.channel.replace('\'', "''"),
                hex(&row.key),
                hex(row.payload.as_ref().unwrap()),
                row.priority,
                row.max_attempts,
                date(row.run_at)
            ));
            let line = Line {
                row,
                state: RowState::Pending,
                mark: 0,
                refusal: None,
                locked: false,
            };
            self.tables.lines.insert(id, line);
        }
        let text = format!(
            "INSERT INTO {} (id, channel, partition_key, payload, priority, max_attempts, run_at) VALUES {}",
            self.table(),
            values.join(", ")
        );
        self.application.batch_execute(&text).await.unwrap();
    }

    /// Another transaction takes some rows, or only prevents their deletion: this one does not hinder a relay.
    async fn begin(&mut self) {
        let ids = self.some(4);
        let known = ids.iter().filter(|id| self.tables.lines.contains_key(id));
        let known: Vec<u128> = known.copied().collect();
        if self.transaction.open || known.is_empty() {
            return;
        }
        let list = known
            .iter()
            .map(|id| uuid(*id))
            .collect::<Vec<_>>()
            .join(", ");
        let table = self.table();
        let lock = |strength| format!("SELECT FROM {table} WHERE id IN ({list}) FOR {strength}");
        let (text, locks) = match self.random.below(6) {
            0 => (lock("UPDATE"), true),
            1 => (lock("NO KEY UPDATE"), true),
            2 => (lock("SHARE"), true),
            3 => (lock("KEY SHARE"), false),
            4 => (
                format!("DELETE FROM {table} WHERE id IN ({list}) AND false"),
                false,
            ),
            _ => {
                self.transaction.skipped = known.clone();
                (
                    format!("UPDATE {table} SET state = 4 WHERE id IN ({list})"),
                    true,
                )
            }
        };
        self.operator
            .batch_execute(&format!("BEGIN; {text}"))
            .await
            .unwrap();
        self.transaction.open = true;
        for id in known {
            self.tables.lines.get_mut(&id).unwrap().locked = locks;
        }
    }

    async fn end(&mut self) {
        let Transaction { open, skipped } = std::mem::take(&mut self.transaction);
        if !open {
            return;
        }
        let commit = self.random.one_in(2);
        let end = if commit { "COMMIT" } else { "ROLLBACK" };
        self.operator.batch_execute(end).await.unwrap();
        for (id, line) in &mut self.tables.lines {
            line.locked = false;
            if commit && skipped.contains(id) {
                line.state = RowState::Skipped;
            }
        }
    }

    /// An operator changes a row, or deletes it.
    async fn touch(&mut self) {
        let free = self.tables.lines.iter().filter(|(_, l)| !l.locked);
        let free: Vec<u128> = free.map(|(id, _)| *id).collect();
        let (Some(id), false) = (self.random.pick(&free), self.transaction.open) else {
            return;
        };
        let (table, row) = (self.table(), uuid(id));
        let state = self.random.below(8) as i16;
        let text = match RowState::read(state) {
            Some(read) => {
                self.tables.lines.get_mut(&id).unwrap().state = read;
                format!("UPDATE {table} SET state = {state} WHERE id = {row}")
            }
            None => {
                self.tables.lines.remove(&id);
                format!("DELETE FROM {table} WHERE id = {row}")
            }
        };
        self.admin.batch_execute(&text).await.unwrap();
    }

    async fn mark(&mut self) {
        let (mut held, mut refused, mut dead) = (vec![], vec![], vec![]);
        let reasons = [
            Refusal::InvalidId,
            Refusal::PayloadTooLarge,
            Refusal::IdTaken,
            Refusal::UnknownChannel,
            Refusal::InvalidValue,
        ];
        for id in self.some(12) {
            match self.random.below(4) {
                0 | 1 => held.push(id),
                2 => refused.push((id, self.random.pick(&reasons).unwrap())),
                _ => dead.push(id),
            }
        }
        let control = &self.tables.control;
        let mark = Mark {
            engine: ENGINE + self.random.one_in(20) as u128,
            expected: control.link + self.random.one_in(10) as u128,
            link: self.random.next() as u128 + 1,
            finished: self.random.below(control.marks as usize + 1) as u64,
            held: &held,
            refused: &refused,
            dead: &dead,
        };
        let next = self.next();
        // An operator changes the state of the source, and forgets its link.
        let taken = self.random.one_in(20);
        if taken {
            self.declare(SourceState::Restored).await;
        }
        let done = self.session().mark(&mark, &next).await.unwrap();
        let expected = self.tables.mark(&mark);
        let expected = expected.map(|marked| (marked, self.tables.read(&next)));
        let all = |(marked, batch)| (in_order(marked), sorted(batch));
        assert_eq!(done.map(all), expected.map(all), "{mark:?} {next:?}");
        if taken {
            self.declare(SourceState::Attached).await;
        }
    }

    async fn declare(&mut self, state: SourceState) {
        let (schema, number) = (&self.schema, state as i16);
        let text = format!("UPDATE {schema}.solid_engine_outbox_source SET state = {number}");
        self.admin.batch_execute(&text).await.unwrap();
        self.tables.control.state = state;
    }

    /// A relay opens the source, in the same session or in another one.
    async fn open(&mut self) {
        if self.random.one_in(2) {
            self.session = None;
            self.session = Some(open(&self.cluster.url("relay"), &self.schema).await);
        }
        let (ids, link) = (self.some(6), self.random.next() as u128 + 1);
        let mut found = self.session().look(&ids).await.unwrap();
        found.known.sort_by_key(|k| k.id);
        let expected = self.tables.look(&ids);
        assert_eq!(found.control, expected.control);
        assert_eq!(
            (found.last_rows, found.known),
            (expected.last_rows, expected.known)
        );
        self.session().take(link).await.unwrap();
        self.tables.control.link = link;
    }

    fn session(&mut self) -> &mut Session {
        self.session.as_mut().unwrap()
    }

    async fn verify(&self) {
        assert_eq!(
            control(&self.admin, &self.schema).await,
            self.tables.control
        );
        let text = format!(
            "SELECT id::text, state, coalesce(mark, 0), refusal FROM {} ORDER BY id",
            self.table()
        );
        let rows = self.admin.query(&text, &[]).await.unwrap();
        let found: Vec<(String, i16, i64, Option<i16>)> = rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
            .collect();
        let expected = self.tables.lines.iter().map(|(id, l)| {
            let refusal = l.refusal.map(|r| r as i16);
            let id = solid_engine_storage::outbox::name(*id);
            (id, l.state as i16, l.mark as i64, refusal)
        });
        assert_eq!(found, expected.collect::<Vec<_>>());
    }
}

/// The database gives sets in any order.
fn sorted(mut batch: Batch) -> Batch {
    batch.known.sort_by_key(|k| k.id);
    batch
}

fn in_order(mut marked: Marked) -> Marked {
    marked.delivered.sort();
    marked.blocked.sort();
    marked.told.sort();
    marked
}

/// `OUTBOX_SEEDS=<first>:<count>` runs other sequences of orders.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_answer_is_the_one_of_the_tables_in_memory() {
    let seeds = std::env::var("OUTBOX_SEEDS").unwrap_or("1:10".into());
    let (first, count) = seeds.split_once(':').unwrap();
    let (first, count): (u64, u64) = (first.parse().unwrap(), count.parse().unwrap());
    let cluster = Cluster::start("compare");
    run(async {
        for seed in first..first + count {
            let mut comparison = Comparison::new(&cluster, seed).await;
            for step in 0..300 {
                println!("OUTBOX_SEEDS={seed}:1, step {step}");
                comparison.step().await;
            }
            let control = comparison.tables.control;
            assert!(control.marks > 20 && control.last_mark > 0, "{control:?}");
        }
    });
}

/// What one row needs to be delivered, and what a relay asks after it.
fn first_mark<'a>(control: &Control, held: &'a [u128]) -> (Mark<'a>, Next) {
    let mark = Mark {
        engine: control.engine,
        expected: control.link,
        link: 1,
        finished: 0,
        held,
        refused: &[],
        dead: &[],
    };
    let next = Next {
        known: held.to_vec(),
        after: (i64::MIN, 0),
        until: DATE,
        rows: 10,
        bytes: 1 << 20,
        payload: 1 << 20,
    };
    (mark, next)
}

/// Opening of a source that must be refused. The reason never has anything of the address nor of the rows.
async fn refusal(url: &str, schema: &str) -> String {
    let why = match Address::read(url) {
        Err(why) => why,
        Ok(address) => {
            let opened = Session::open(&address, schema, Duration::ZERO).await;
            opened.err().expect("opened")
        }
    };
    assert!(!why.contains("secret") && !why.contains("relay"), "{why}");
    why
}

/// One row to deliver.
const ROW: &str = "INSERT INTO a.solid_engine_outbox (id, channel, payload, run_at)
    VALUES ('00000000-0000-0000-0000-000000000005', 'mails', 'secret', '2020-01-01')";

/// The server only says that a transaction is over after its commit, and a commit can fail.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_commit_that_fails_is_an_error() {
    let cluster = Cluster::start("commit");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        let tables = attached(&admin, "a").await;
        admin.batch_execute(ROW).await.unwrap();
        let late = "
            CREATE FUNCTION a.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'secret %', NEW.payload; END $$;
            CREATE CONSTRAINT TRIGGER late AFTER UPDATE ON a.solid_engine_outbox DEFERRABLE INITIALLY DEFERRED
              FOR EACH ROW EXECUTE FUNCTION a.refuse()";
        admin.batch_execute(late).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a").await;
        let (mark, next) = first_mark(&tables.control, &[5]);
        let why = session.mark(&mark, &next).await.unwrap_err();
        assert_eq!(why, "mark: refused (SQLSTATE P0001)");
        assert_eq!(control(&admin, "a").await, tables.control);
        let batch = session.read(&next).await.unwrap();
        assert_eq!(batch.known[0].state, RowState::Pending);
    });
}

/// Another transaction has the control row: a mark waits for its end, and sees what it has done, or gives up.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_mark_waits_for_the_control_row() {
    let cluster = Cluster::start("wait");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        let tables = attached(&admin, "a").await;
        admin.batch_execute(WEAK).await.unwrap();
        admin.batch_execute(ROW).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a").await;
        let (mark, next) = first_mark(&tables.control, &[5]);

        let restore =
            "BEGIN; UPDATE a.solid_engine_outbox_source SET link = gen_random_uuid(), state = 3";
        admin.batch_execute(restore).await.unwrap();
        let why = session.mark(&mark, &next).await.unwrap_err();
        assert_eq!(why, "mark: a lock was not free in time (SQLSTATE 55P03)");

        let end = async {
            sleep(Duration::from_millis(300)).await;
            admin.batch_execute("COMMIT").await.unwrap();
        };
        let (marked, ()) = join(session.mark(&mark, &next), end).await;
        assert_eq!(marked.unwrap(), None);
        let batch = session.read(&next).await.unwrap();
        assert_ne!(batch.link, tables.control.link);
        assert_eq!(batch.known[0].state, RowState::Pending);
    });
}

/// The last transaction of a former relay is not over: an opening waits for it, then sees everything that it has done.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_opening_waits_for_a_mark_in_progress() {
    let cluster = Cluster::start("opening");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        let mut control = attached(&admin, "a").await.control;
        admin.batch_execute(ROW).await.unwrap();
        let mark = "BEGIN; UPDATE a.solid_engine_outbox SET state = 1, mark = 1;
            UPDATE a.solid_engine_outbox_source SET link = '00000000-0000-0000-0000-000000000007', marks = 1, last_mark = 1, last_count = 1";
        admin.batch_execute(mark).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a").await;
        let end = async {
            sleep(Duration::from_millis(300)).await;
            admin.batch_execute("COMMIT").await.unwrap();
        };
        let (found, ()) = join(session.look(&[5]), end).await;
        let found = found.unwrap();
        (control.link, control.marks) = (7, 1);
        (control.last_mark, control.last_count) = (1, 1);
        assert_eq!((found.control, found.last_rows), (control, 1));
        assert_eq!(
            (found.known[0].state, found.known[0].mark),
            (RowState::Delivered, 1)
        );
    });
}

/// A policy that hides rows from the account of the relay is an error: a row that nobody sees would never be delivered.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn hidden_rows_are_an_error() {
    let cluster = Cluster::start("hidden");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        admin.batch_execute(WEAK).await.unwrap();
        admin.batch_execute(ROW).await.unwrap();
        let hide = "ALTER TABLE a.solid_engine_outbox ENABLE ROW LEVEL SECURITY";
        admin.batch_execute(hide).await.unwrap();
        let why = refusal(&cluster.url("relay"), "a").await;
        assert_eq!(why, "opening: missing right (SQLSTATE 42501)");
    });
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_source_has_one_session() {
    let cluster = Cluster::start("lock");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        cluster.source("b");
        let url = cluster.url("relay");
        let mut first = open(&url, "a").await;
        // Another source does not wait for it.
        drop(open(&url, "b").await);
        let why = refusal(&url, "a").await;
        assert_eq!(why, "opening: another session has the lock of this source");
        // The name of the owner says which server has it.
        attached(&admin, "a").await;
        let why = refusal(&url, "a").await;
        let owner = solid_engine_storage::outbox::name(ENGINE);
        assert!(
            why.ends_with(&format!("which belongs to the engine {owner}")),
            "{why}"
        );
        // The server ends the first one: its next request says so, and the lock is free.
        let end = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'solid-engine-outbox'";
        admin.execute(end, &[]).await.unwrap();
        let why = first.look(&[]).await.unwrap_err();
        assert!(why.starts_with("opening: "), "{why}");
        let mut second = open(&url, "a").await;
        // Nothing changes in a source before a look at it.
        let changed = "its link has changed";
        for refused in [
            second.attach(ENGINE, 8).await,
            second.release(ENGINE, 8, &[]).await,
            second.take(8).await,
        ] {
            let why = refused.unwrap_err();
            assert!(why.ends_with(changed), "{why}");
        }
        // The next session waits for the end of this one.
        let end = async {
            sleep(Duration::from_millis(300)).await;
            drop(second);
        };
        join(open(&url, "a"), end).await;
    });
}

/// A server that can lose what it has committed, or that cannot be written, is refused before anything else.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_server_that_cannot_keep_a_commit_is_refused() {
    let cluster = Cluster::start("refused");
    run(async {
        let url = cluster.url("relay");
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        drop(open(&url, "a").await);
        let why = refusal(&url, "b").await;
        assert!(why.contains("not in this schema"), "{why}");
        let changes = [
            (
                "ALTER ROLE relay SET default_transaction_read_only = on",
                "can only read",
            ),
            (
                "ALTER ROLE relay RESET ALL; ALTER TABLE a.solid_engine_outbox SET UNLOGGED",
                "ordinary permanent",
            ),
            (
                "ALTER TABLE a.solid_engine_outbox SET LOGGED; UPDATE a.solid_engine_outbox_source SET format = 2",
                "version 2, not 1",
            ),
            (
                "DELETE FROM a.solid_engine_outbox_source",
                "control row is missing",
            ),
            (
                "REVOKE ALL ON a.solid_engine_outbox_source FROM relay",
                "missing right (SQLSTATE 42501)",
            ),
        ];
        for (change, reason) in changes {
            admin.batch_execute(change).await.unwrap();
            let why = refusal(&url, "a").await;
            assert!(why.contains(reason), "{change}: {why}");
        }
        cluster.source("c");
        drop(open(&url, "c").await);
        let version = "SELECT current_setting('server_version_num')::integer / 10000";
        let version: i32 = admin.query_one(version, &[]).await.unwrap().get(0);
        if version >= 17 {
            // At the beginning of each session, after the settings of the client.
            let weaken = "CREATE FUNCTION weaken() RETURNS event_trigger LANGUAGE plpgsql AS
                    $$ BEGIN PERFORM set_config('synchronous_commit', 'off', false); END $$;
                CREATE EVENT TRIGGER weaken ON login EXECUTE FUNCTION weaken()";
            admin.batch_execute(weaken).await.unwrap();
            let why = refusal(&url, "c").await;
            assert!(why.contains("something changes the settings"), "{why}");
            let end = "DROP EVENT TRIGGER weaken";
            admin.batch_execute(end).await.unwrap();
        }
        let replica = replica(&cluster);
        let why = refusal(&replica.url("relay"), "c").await;
        assert!(why.contains("is a replica"), "{why}");
        for weak in ["-c fsync=off", "-c full_page_writes=off"] {
            cluster.crash();
            cluster.up(weak);
            let why = refusal(&url, "c").await;
            assert!(why.contains("without fsync"), "{weak}: {why}");
        }
        let why = refusal(&cluster.url("nobody"), "c").await;
        assert_eq!(why, "connection: account refused (SQLSTATE 28000)");
        cluster.crash();
        let why = refusal(&url, "c").await;
        assert!(why.starts_with("connection: error connecting"), "{why}");
    });
}

/// Without encryption, a password and the rows would cross the network in clear.
#[test]
fn only_a_database_of_this_machine_is_accepted() {
    let refused = [
        "postgres://relay:secret@db.example.com/app",
        "postgres://relay:secret@192.0.2.1/app",
        "postgres://relay:secret@localhost,db.example.com/app",
        "host=localhost hostaddr=192.0.2.1 user=relay password=secret",
        "host=127.0.0.1.example.com user=relay password=secret",
    ];
    for url in refused {
        let why = run(refusal(url, "a"));
        assert!(why.contains("on another machine"), "{why}");
    }
    let wrong = [
        "user=relay password=secret",
        "postgres://relay:secret@localhost:port/app",
        "secret",
        "",
    ];
    for url in wrong {
        let why = run(refusal(url, "a"));
        assert!(why.starts_with("its address "), "{why}");
    }
    // Nobody listens there: the address itself is accepted.
    for url in [
        "postgres://relay:secret@127.0.0.1:1/app",
        "host=::1 port=1 user=relay",
        "host=/nowhere user=relay",
    ] {
        let why = run(refusal(url, "a"));
        assert!(why.starts_with("connection: error connecting"), "{why}");
    }
}

/// The account of an application can often create functions. Those that have the name of a function of the server are never executed by a relay.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_functions_of_the_others_are_not_executed() {
    let cluster = Cluster::start("functions");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        let mut control = attached(&admin, "a").await.control;
        admin.batch_execute(ROW).await.unwrap();
        let other = "CREATE FUNCTION public.unnest(uuid[]) RETURNS SETOF uuid LANGUAGE sql AS 'SELECT NULL::uuid WHERE false';
            ALTER ROLE relay SET search_path = public";
        admin.batch_execute(other).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a").await;
        let (mark, next) = first_mark(&control, &[5]);
        session.mark(&mark, &next).await.unwrap().unwrap();
        control.link = 1;
        let (mark, next) = first_mark(&control, &[]);
        let dead = Mark {
            link: 2,
            dead: &[5],
            ..mark
        };
        let (marked, _) = session.mark(&dead, &next).await.unwrap().unwrap();
        assert_eq!(marked.told, [5]);
    });
}

/// A row says exactly what the application has written, whatever the settings of the server and of the account.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_value_arrives_as_it_is() {
    let cluster = Cluster::start("values");
    run(async {
        let admin = session(&cluster, "admin").await;
        let schema = "\"a \"\"@é\"";
        cluster.source(schema);
        admin.batch_execute(WEAK).await.unwrap();
        let all: Vec<u8> = (0..=255).collect();
        let text = format!(
            "INSERT INTO {schema}.solid_engine_outbox (id, channel, partition_key, payload, priority, max_attempts, run_at) VALUES
               ({}, 'a\nb', {}, {}, 255, 2147483647, '4713-01-01 00:00:00+00 BC'),
               ({}, '', '', '', 0, 0, '1969-12-31 23:59:59.999999+00'),
               ({}, 'é🎉', '', '', 0, 0, '199999-12-31 23:59:59.999999+00')",
            uuid(u128::MAX),
            hex(&all),
            hex(&all),
            uuid(1),
            uuid(2)
        );
        admin.batch_execute(&text).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a \"@é").await;
        let next = Next {
            known: vec![],
            after: (i64::MIN, 0),
            until: i64::MAX,
            rows: 10,
            bytes: 1 << 20,
            payload: 256,
        };
        let rows = session.read(&next).await.unwrap().rows;
        let row = |id, channel: &str, bytes: &[u8], priority, max_attempts, run_at| Row {
            id,
            channel: channel.into(),
            key: bytes.to_vec(),
            payload: Some(bytes.to_vec()),
            priority,
            max_attempts,
            run_at,
        };
        let expected = [
            row(
                u128::MAX,
                "a\nb",
                &all,
                255,
                i32::MAX,
                -210_863_520_000_000_000,
            ),
            row(1, "", &[], 0, 0, -1),
            row(2, "é🎉", &[], 0, 0, 6_249_223_180_799_999_999),
        ];
        assert_eq!(rows, expected);
        // Each place leads to the rows that follow it.
        for (n, row) in rows.iter().enumerate() {
            let next = Next {
                after: (row.run_at, row.id),
                ..next.clone()
            };
            assert_eq!(session.read(&next).await.unwrap().rows, expected[n + 1..]);
        }
    });
}

/// A relay reads the first pending rows by their index: neither the delivered ones nor the distant ones cost anything.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_large_table_is_never_read_whole() {
    let cluster = Cluster::start("large");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        let mut control = attached(&admin, "a").await.control;
        // The planner never has any statistics.
        let rows = "
            ALTER TABLE a.solid_engine_outbox SET (autovacuum_enabled = off);
            INSERT INTO a.solid_engine_outbox (id, channel, payload, run_at)
              SELECT gen_random_uuid(), 'mails', 'x', now() + interval '1 day' FROM generate_series(1, 40000);
            INSERT INTO a.solid_engine_outbox (id, channel, payload, run_at, state, mark)
              SELECT gen_random_uuid(), 'mails', 'x', '2020-01-01', 1, 1 + n / 100 FROM generate_series(1, 40000) n";
        admin.batch_execute(rows).await.unwrap();
        admin.batch_execute(ROW).await.unwrap();
        let read = async || {
            // The sessions give their numbers to the others from time to time, and when they end.
            sleep(Duration::from_secs(2)).await;
            let text = "SELECT seq_tup_read, idx_tup_fetch FROM pg_stat_user_tables WHERE relname = 'solid_engine_outbox'";
            let row = admin.query_one(text, &[]).await.unwrap();
            [0, 1].map(|column| row.get::<_, Option<i64>>(column).unwrap_or(0))
        };
        let before = read().await;
        let mut session = open(&cluster.url("relay"), "a").await;
        assert_eq!(session.look(&[5]).await.unwrap().known.len(), 1);
        session.take(9).await.unwrap();
        control.link = 9;
        let (mark, next) = first_mark(&control, &[5]);
        let (marked, batch) = session.mark(&mark, &next).await.unwrap().unwrap();
        let found = (marked.delivered.len(), batch.rows.len(), batch.end);
        assert_eq!(found, (1, 0, true));
        for _ in 0..20 {
            session.read(&next).await.unwrap();
        }
        drop(session);
        let after = read().await;
        assert_eq!(before[0], after[0], "rows read one after the other");
        assert!(after[1] - before[1] < 100, "{before:?} {after:?}");
    });
}

/// The answer to a mark comes after its disk, which then also has the transactions that the application did not wait for.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_mark_survives_a_crash_of_the_server() {
    let cluster = Cluster::start("crash");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a");
        admin.batch_execute(WEAK).await.unwrap();
        let mut expected = attached(&admin, "a").await.control;
        for n in 1..=2 {
            let application = session(&cluster, "application").await;
            let row = ROW.replace("000005", &format!("00000{n}"));
            let row = format!("SET synchronous_commit = off; {row}");
            application.batch_execute(&row).await.unwrap();
            let mut session = open(&cluster.url("relay"), "a").await;
            let ids = [n];
            let (mark, next) = first_mark(&expected, &ids);
            let link = n + 1;
            let mark = Mark { link, ..mark };
            let (marked, _) = session.mark(&mark, &next).await.unwrap().unwrap();
            assert_eq!(marked.delivered.len(), 1);
            cluster.crash();
            cluster.up("");
            let mark = n as u64;
            (expected.link, expected.marks) = (link, mark);
            (expected.last_mark, expected.last_count) = (mark, 1);
            let mut session = open(&cluster.url("relay"), "a").await;
            let found = session.look(&ids).await.unwrap();
            assert_eq!((found.control, found.last_rows), (expected.clone(), 1));
            assert_eq!(found.known[0].state, RowState::Delivered);
        }
    });
}
