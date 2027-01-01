//! A real PostgreSQL does what the tables of the simulation do.
//!
//! `OUTBOX_POSTGRES_BIN=<directory of initdb> cargo test -p solid-engine-outbox --features postgres --test postgres -- --ignored`
#![cfg(feature = "postgres")]
mod cluster;
mod comparison;
mod tls;

use cluster::Cluster;
use comparison::{compare, run, Source, Transaction, Written, DATE, ENGINE};
use futures_util::future::join;
use solid_engine_outbox::database;
use solid_engine_outbox::postgres::{Address, Session};
use solid_engine_outbox::source::{Control, Database, Mark, Next, Old, Row, RowState, SourceState};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tokio_postgres::{Client, NoTls};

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
    let address = Address::read(url, None).unwrap();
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

/// Gives the source to its owner.
async fn attached(admin: &Client, schema: &str) -> Control {
    let owner = uuid(ENGINE);
    let text =
        format!("UPDATE {schema}.solid_engine_outbox_source SET state = 1, engine_id = {owner}");
    admin.batch_execute(&text).await.unwrap();
    control(admin, schema).await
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

/// A source for the comparison, in a schema of its own.
struct Compared<'a> {
    cluster: &'a Cluster,
    schema: String,
    admin: Client,
    application: Client,
    operator: Client,
}

impl<'a> Compared<'a> {
    async fn new(cluster: &'a Cluster, seed: u64) -> Self {
        let schema = format!("s{seed}");
        let admin = session(cluster, "admin").await;
        cluster.source(&schema, seed.is_multiple_of(2));
        attached(&admin, &schema).await;
        Self {
            application: session(cluster, "application").await,
            operator: session(cluster, "admin").await,
            admin,
            schema,
            cluster,
        }
    }

    /// Runs this statement, where `@` is the schema.
    async fn write(&self, text: &str) {
        let text = text.replace('@', &format!("{}.", self.schema));
        self.admin.batch_execute(&text).await.unwrap();
    }
}

impl Source for Compared<'_> {
    const CHANNELS: [&'static str; 4] = ["mails", "bills", "", "é🎉\"'\\"];

    async fn open(&self) -> database::Session {
        let address = Address::read(&self.cluster.url("relay"), None).unwrap();
        let address = database::Address::PostgreSql(Box::new(address), self.schema.clone());
        let session = database::Session::open(&address, Duration::from_secs(10));
        session.await.unwrap()
    }

    async fn control(&self) -> Control {
        control(&self.admin, &self.schema).await
    }

    async fn rows(&self) -> Vec<Written> {
        let text = format!(
            "SELECT id::text, state, coalesce(mark, 0), refusal, coalesce(delivered_at > now() - interval '1 hour', false)
             FROM {}.solid_engine_outbox ORDER BY id",
            self.schema
        );
        let rows = self.admin.query(&text, &[]).await.unwrap();
        let read = |r: &tokio_postgres::Row| Written {
            id: number(Some(r.get(0))),
            state: r.get(1),
            mark: r.get::<_, i64>(2) as u64,
            refusal: r.get(3),
            is_recent: r.get(4),
        };
        rows.iter().map(read).collect()
    }

    async fn log(&self) -> (String, u128, u128, [Option<String>; 2]) {
        let text = format!(
            "SELECT action, engine_id::text, former_engine_id::text, operator, statement, details
             FROM {}.solid_engine_outbox_log ORDER BY at DESC LIMIT 1",
            self.schema
        );
        let row = self.admin.query_one(&text, &[]).await.unwrap();
        assert_eq!(row.get::<_, String>(3), "relay");
        let said = [row.get(4), row.get(5)];
        (row.get(0), number(row.get(1)), number(row.get(2)), said)
    }

    async fn insert(&self, rows: &[Row]) {
        let values = rows.iter().map(|row| {
            format!(
                "({}, '{}', {}, {}, {}, {}, {})",
                uuid(row.id),
                row.channel.replace('\'', "''"),
                hex(&row.key),
                hex(row.payload.as_ref().unwrap()),
                row.priority,
                row.max_attempts,
                date(row.run_at)
            )
        });
        let text = format!(
            "INSERT INTO {}.solid_engine_outbox (id, channel, partition_key, payload, priority, max_attempts, run_at) VALUES {}",
            self.schema,
            values.collect::<Vec<_>>().join(", ")
        );
        self.application.batch_execute(&text).await.unwrap();
    }

    async fn touch(&self, id: u128, state: Option<RowState>) {
        let id = uuid(id);
        let text = match state {
            Some(state) => format!(
                "UPDATE @solid_engine_outbox SET state = {}, mark = coalesce(mark, 0) WHERE id = {id}",
                state as i16
            ),
            None => format!("DELETE FROM @solid_engine_outbox WHERE id = {id}"),
        };
        self.write(&text).await;
    }

    async fn age(&self, id: u128) {
        let text =
            "UPDATE @solid_engine_outbox SET delivered_at = now() - interval '2 hours' WHERE id = ";
        self.write(&format!("{text}{}", uuid(id))).await;
    }

    async fn declare(&self, state: SourceState) {
        let text = "UPDATE @solid_engine_outbox_source SET state = ";
        self.write(&format!("{text}{}", state as i16)).await;
    }

    async fn link(&self, link: u128) {
        let text = "UPDATE @solid_engine_outbox_source SET link = ";
        self.write(&format!("{text}{}", uuid(link))).await;
    }

    async fn begin(&self, number: usize, ids: &[u128]) -> Option<Transaction> {
        let table = format!("{}.solid_engine_outbox", self.schema);
        let list: Vec<String> = ids.iter().map(|id| uuid(*id)).collect();
        let rows = format!("{table} WHERE id IN ({})", list.join(", "));
        let lock = |strength| format!("SELECT FROM {rows} FOR {strength}");
        let (text, locks, keeps) = match number {
            0 => (lock("UPDATE"), true, true),
            1 => (lock("NO KEY UPDATE"), true, true),
            2 => (lock("SHARE"), true, true),
            3 => (lock("KEY SHARE"), false, true),
            4 => (format!("DELETE FROM {rows} AND false"), false, false),
            _ => {
                let text = rows.replacen("WHERE", "SET state = 4 WHERE", 1);
                (format!("UPDATE {text}"), true, true)
            }
        };
        let text = format!("BEGIN; {text}");
        self.operator.batch_execute(&text).await.unwrap();
        let skipped = if number == 5 { ids.to_vec() } else { vec![] };
        Some(Transaction {
            locks,
            keeps,
            skipped,
        })
    }

    async fn end(&self, commit: bool) {
        let end = if commit { "COMMIT" } else { "ROLLBACK" };
        self.operator.batch_execute(end).await.unwrap();
    }
}

/// A UUID as a number, 0 if there is none.
fn number(uuid: Option<String>) -> u128 {
    let hex = uuid.unwrap_or_default().replace('-', "");
    u128::from_str_radix(&hex, 16).unwrap_or(0)
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_answer_is_the_one_of_the_tables_in_memory() {
    let cluster = Cluster::start("compare");
    run(compare(async |seed| Compared::new(&cluster, seed).await));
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
    let why = match Address::read(url, None) {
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
        cluster.source("a", false);
        let owned = attached(&admin, "a").await;
        admin.batch_execute(ROW).await.unwrap();
        let late = "
            CREATE FUNCTION a.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'secret %', NEW.payload; END $$;
            CREATE CONSTRAINT TRIGGER late AFTER UPDATE ON a.solid_engine_outbox DEFERRABLE INITIALLY DEFERRED
              FOR EACH ROW EXECUTE FUNCTION a.refuse()";
        admin.batch_execute(late).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a").await;
        let (mark, next) = first_mark(&owned, &[5]);
        let why = session.mark(&mark, &next).await.unwrap_err();
        assert_eq!(why, "mark: refused (SQLSTATE P0001)");
        assert_eq!(control(&admin, "a").await, owned);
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
        cluster.source("a", false);
        let owned = attached(&admin, "a").await;
        admin.batch_execute(WEAK).await.unwrap();
        admin.batch_execute(ROW).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a").await;
        let (mark, next) = first_mark(&owned, &[5]);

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
        assert_ne!(batch.link, owned.link);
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
        cluster.source("a", false);
        let mut control = attached(&admin, "a").await;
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

/// The mark 0 is the one of nobody: somebody has written it by hand, and the source has not delivered anything yet.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_mark_that_no_engine_has_made_does_not_count() {
    let cluster = Cluster::start("nobody");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", false);
        attached(&admin, "a").await;
        admin.batch_execute(ROW).await.unwrap();
        let by_hand = "UPDATE a.solid_engine_outbox SET state = 4, mark = 0";
        admin.batch_execute(by_hand).await.unwrap();
        let mut session = open(&cluster.url("relay"), "a").await;
        let found = session.look(&[]).await.unwrap();
        assert_eq!((found.last_rows, found.control.last_count), (0, 0));
    });
}

/// A policy that hides rows from the account of the relay is an error: a row that nobody sees would never be delivered.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn hidden_rows_are_an_error() {
    let cluster = Cluster::start("hidden");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", false);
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
        cluster.source("a", false);
        cluster.source("b", false);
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
        for refused in [second.release(ENGINE, 8, &[]).await, second.take(8).await] {
            let why = refused.unwrap_err();
            assert!(why.ends_with("its link has changed"), "{why}");
        }
        // The next session waits for the end of this one.
        let end = async {
            sleep(Duration::from_millis(300)).await;
            drop(second);
        };
        join(open(&url, "a"), end).await;
    });
}

/// A command looks for the former engine of a source: it gives the lock back for a while. Nobody must take it, nor change the link.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_engine_that_still_runs_is_seen() {
    let cluster = Cluster::start("observe");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", false);
        attached(&admin, "a").await;
        let (url, time) = (cluster.url("relay"), Duration::from_secs(1));
        let seen = "observation: the former engine still serves the source";
        let mut command = open(&url, "a").await;
        command.examine(&[]).await.unwrap();
        let start = Instant::now();
        command.observe(time).await.unwrap();
        assert!(start.elapsed() >= time);
        // The source is locked again.
        let why = refusal(&url, "a").await;
        assert!(why.contains("another session has the lock"), "{why}");

        let (observed, relay) = join(command.observe(time), open(&url, "a")).await;
        assert_eq!(observed.unwrap_err(), seen);
        drop((command, relay));

        // It only stays for a part of this time.
        let mut command = open(&url, "a").await;
        command.examine(&[]).await.unwrap();
        let visit = async {
            let relay = open(&url, "a").await;
            sleep(time).await;
            drop(relay);
        };
        let (observed, ()) = join(command.observe(2 * time), visit).await;
        assert_eq!(observed.unwrap_err(), seen);
        drop(command);

        // It comes after the last look: the server gives it the lock at once.
        let mut command = open(&url, "a").await;
        let source = command.examine(&[]).await.unwrap().control.source;
        let lock = format!("SELECT pg_advisory_lock({})", source as i64);
        let relay = session(&cluster, "relay").await;
        let relay = tokio::spawn(async move { relay.batch_execute(&lock).await.map(|()| relay) });
        let waits = "SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted";
        while admin.query(waits, &[]).await.unwrap().is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
        let observed = command.observe(Duration::ZERO).await;
        assert_eq!(observed.unwrap_err(), seen);
        drop((command, relay.await.unwrap().unwrap()));

        // It comes and goes between two looks.
        let mut command = open(&url, "a").await;
        command.examine(&[]).await.unwrap();
        let visit = async {
            let free = "SELECT NOT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory')";
            while !admin.query_one(free, &[]).await.unwrap().get::<_, bool>(0) {
                sleep(Duration::from_millis(5)).await;
            }
            let text = "UPDATE a.solid_engine_outbox_source SET link = gen_random_uuid()";
            admin.batch_execute(text).await.unwrap();
        };
        let (observed, ()) = join(command.observe(time), visit).await;
        assert_eq!(observed.unwrap_err(), seen);
    });
}

/// A deletion that fails does not concern the relay: its session goes on.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_old_rows_can_stay() {
    let cluster = Cluster::start("stay");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", false);
        let mut control = attached(&admin, "a").await;
        let rows = "INSERT INTO a.solid_engine_outbox (channel, payload, state, mark, delivered_at)
              SELECT 'mails', '', 1, 1, '2020-01-01' FROM generate_series(1, 3);
            UPDATE a.solid_engine_outbox_source SET (marks, last_mark, last_count, finished) = (9, 9, 1, 9)";
        admin.batch_execute(rows).await.unwrap();
        admin.batch_execute(ROW).await.unwrap();
        let mut relay = open(&cluster.url("relay"), "a").await;
        for (n, (obstacle, end, why)) in [
            (
                "REVOKE DELETE ON a.solid_engine_outbox FROM relay",
                "GRANT DELETE ON a.solid_engine_outbox TO relay",
                "missing right (SQLSTATE 42501)",
            ),
            (
                "BEGIN; LOCK TABLE a.solid_engine_outbox IN SHARE MODE",
                "COMMIT",
                "too long (SQLSTATE 57014)",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            admin.batch_execute(obstacle).await.unwrap();
            let old = Old {
                link: control.link,
                keep: Duration::ZERO,
                from: 0,
                rows: 2,
            };
            assert_eq!(relay.clean(&old).await.unwrap_err(), why);
            admin.batch_execute(end).await.unwrap();
            let link = 1 + n as u128;
            let (mark, next) = first_mark(&control, &[]);
            let mark = Mark { link, ..mark };
            relay.mark(&mark, &next).await.unwrap().unwrap();
            control.link = link;
        }
        let old = Old {
            link: control.link,
            keep: Duration::ZERO,
            from: 0,
            rows: 2,
        };
        assert_eq!(relay.clean(&old).await, Ok((1, true)));
        // Its third row has the same mark as the last one that was read.
        let next = Old { from: 1, ..old };
        assert_eq!(relay.clean(&next).await, Ok((1, false)));
        assert_eq!(
            cluster.sql("SELECT count(*) FROM a.solid_engine_outbox"),
            "1"
        );
    });
}

/// An operator gives a new decision for a row that a relay is about to delete.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_row_that_changes_meanwhile_is_not_deleted() {
    let cluster = Cluster::start("meanwhile");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", false);
        let control = attached(&admin, "a").await;
        let rows = "INSERT INTO a.solid_engine_outbox (channel, payload, state, mark, delivered_at)
              SELECT 'mails', '', 1, n, '2020-01-01' FROM generate_series(1, 2) n;
            UPDATE a.solid_engine_outbox_source SET (marks, last_mark, last_count, finished) = (9, 9, 1, 9)";
        admin.batch_execute(rows).await.unwrap();
        let mut relay = open(&cluster.url("relay"), "a").await;
        // The deletion reads the rows, then waits here before it takes them.
        let pause = "ALTER TABLE a.solid_engine_outbox_source RENAME TO source;
            CREATE VIEW a.solid_engine_outbox_source AS SELECT * FROM a.source WHERE pg_advisory_xact_lock_shared(1) IS NOT NULL;
            GRANT SELECT ON a.solid_engine_outbox_source TO relay";
        admin.batch_execute(pause).await.unwrap();
        let decision = "BEGIN; SELECT pg_advisory_xact_lock(1); UPDATE a.solid_engine_outbox SET state = 5 WHERE mark = 1";
        admin.batch_execute(decision).await.unwrap();
        let old = Old {
            link: control.link,
            keep: Duration::ZERO,
            from: 0,
            rows: 10,
        };
        let commit = async {
            let waits =
                "SELECT FROM pg_stat_activity WHERE usename = 'relay' AND wait_event_type = 'Lock'";
            while admin.query(waits, &[]).await.unwrap().is_empty() {
                sleep(Duration::from_millis(5)).await;
            }
            admin.batch_execute("COMMIT").await.unwrap();
        };
        let (cleaned, ()) = join(relay.clean(&old), commit).await;
        assert_eq!(cleaned, Ok((1, false)));
        let left = "SELECT string_agg(mark || ' ' || state, ', ') FROM a.solid_engine_outbox";
        assert_eq!(cluster.sql(left), "1 5");
    });
}

/// The rows of a day disappear with their partition, once nothing of them is needed any more.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_old_day_disappears_at_once() {
    let cluster = Cluster::start("days");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", true);
        attached(&admin, "a").await;
        let settings = "SET search_path = a; SET timezone = 'UTC'";
        admin.batch_execute(settings).await.unwrap();
        // An application does not have to choose an identity: this one is in the partition of its day.
        let application = session(&cluster, "application").await;
        let rows = "INSERT INTO a.solid_engine_outbox (channel, payload) SELECT 'mails', '' FROM generate_series(1, 1000)";
        application.batch_execute(rows).await.unwrap();
        let text = "SELECT count(DISTINCT id), bool_and(id::text ~ '^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab]'),
              bool_and(tableoid::regclass::text = 'solid_engine_outbox_' || to_char(created_at, 'YYYYMMDD')),
              max(abs(extract(epoch FROM created_at) * 1000 - ('x' || left(replace(id::text, '-', ''), 12))::bit(48)::bigint))::integer
            FROM solid_engine_outbox";
        let row = admin.query_one(text, &[]).await.unwrap();
        let found: (i64, bool, bool) = (row.get(0), row.get(1), row.get(2));
        assert_eq!(found, (1000, true, true));
        assert!(
            row.get::<_, i32>(3) < 10_000,
            "milliseconds from the date of the row"
        );

        let count =
            "SELECT count(*) FROM pg_inherits WHERE inhparent = 'solid_engine_outbox'::regclass";
        let days = async |change: &str| {
            admin.batch_execute(change).await.unwrap();
            admin.query_one(count, &[]).await.unwrap().get::<_, i64>(0)
        };
        let before = days("").await;
        let twice = "SELECT solid_engine_outbox_add_days(current_date, 2); SELECT solid_engine_outbox_add_days(current_date, 2)";
        assert_eq!(days(twice).await, before);
        assert_eq!(
            days("SELECT solid_engine_outbox_add_days('2040-02-28', 3)").await,
            before + 3
        );

        let text = "SELECT 'solid_engine_outbox_' || to_char(current_date - 1, 'YYYYMMDD'), solid_engine_outbox_first_id(current_date - 1)::text";
        let row = admin.query_one(text, &[]).await.unwrap();
        let (day, first): (String, String) = (row.get(0), row.get(1));
        let first = u128::from_str_radix(&first.replace('-', ""), 16).unwrap();
        let drop_day = async |table: &str| {
            let text = format!("SELECT solid_engine_outbox_drop_partition('{table}', '1 hour')");
            let done = admin.batch_execute(&text).await;
            done.map_err(|e| e.as_db_error().unwrap().message().to_string())
        };
        let over = format!(
            "({}, 'mails', '', 1, 6, '2020-01-01'::timestamptz)",
            uuid(first)
        );
        let fill = async |last: u64, rows: &str| {
            let text = format!(
                "UPDATE solid_engine_outbox_source SET (finished, last_mark) = (8, {last}); DELETE FROM {day};
                 INSERT INTO solid_engine_outbox (id, channel, payload, state, mark, delivered_at) VALUES {rows}"
            );
            admin.batch_execute(&text).await.unwrap();
        };
        for (state, mark, delivered) in [
            // A job that has not ended, the last mark, a recent delivery, one that has no date.
            (1, "9", "now() - interval '2 hours'"),
            (1, "10", "now() - interval '2 hours'"),
            (1, "8", "now() - interval '2 hours'"),
            (1, "7", "now() - interval '59 minutes'"),
            (1, "7", "NULL"),
            // All the other states.
            (0, "NULL", "NULL"),
            (2, "NULL", "NULL"),
            (3, "7", "now() - interval '2 hours'"),
            (4, "NULL", "NULL"),
            (5, "7", "now() - interval '2 hours'"),
            (6, "7", "now() - interval '2 hours'"),
        ] {
            let other = uuid(first + 1);
            let last = if mark == "8" { 8 } else { 10 };
            let rows = format!("{over}, ({other}, 'mails', '', {state}, {mark}, {delivered})");
            fill(last, &rows).await;
            let kept = Err(format!("{day} still has rows to keep"));
            assert_eq!(drop_day(&day).await, kept, "{state} {mark} {delivered}");
        }
        for table in [
            "solid_engine_outbox_log",
            "solid_engine_outbox_default",
            "solid_engine_outbox",
        ] {
            let refused = Err(format!("{table} is not a day of solid_engine_outbox"));
            assert_eq!(drop_day(table).await, refused);
        }
        fill(10, &over).await;
        // An insertion does not hinder the next days, and holds the end of an old one back for a while.
        let row =
            "BEGIN; INSERT INTO a.solid_engine_outbox (channel, payload) VALUES ('mails', '')";
        application.batch_execute(row).await.unwrap();
        let next = "SELECT solid_engine_outbox_add_days('2040-03-02', 1)";
        assert_eq!(days(next).await, before + 4);
        let start = Instant::now();
        let busy = Err("canceling statement due to lock timeout".to_string());
        assert_eq!(drop_day(&day).await, busy);
        // The insertions wait behind it.
        assert!(start.elapsed() < Duration::from_secs(1));
        application.batch_execute("ROLLBACK").await.unwrap();
        // A row that arrives in the day at the last moment is seen. A slow machine has the time to commit it.
        let patience = "ALTER FUNCTION solid_engine_outbox_drop_partition SET lock_timeout = '10s'";
        admin.batch_execute(patience).await.unwrap();
        let late = uuid(first + 2);
        let row = format!(
            "BEGIN; INSERT INTO a.solid_engine_outbox (id, channel, payload) VALUES ({late}, 'mails', '')"
        );
        application.batch_execute(&row).await.unwrap();
        let commit = async {
            let watch = session(&cluster, "admin").await;
            let waits = "SELECT FROM pg_locks WHERE NOT granted";
            while watch.query(waits, &[]).await.unwrap().is_empty() {
                sleep(Duration::from_millis(5)).await;
            }
            application.batch_execute("COMMIT").await.unwrap();
        };
        let (dropped, ()) = join(drop_day(&day), commit).await;
        assert_eq!(dropped, Err(format!("{day} still has rows to keep")));
        fill(10, &over).await;
        let rows = "SELECT count(*) FROM solid_engine_outbox";
        assert_eq!(
            admin.query_one(rows, &[]).await.unwrap().get::<_, i64>(0),
            1001
        );
        // The lock of an automatic VACUUM on another day, which can last, holds nothing back.
        let vacuum =
            "BEGIN; LOCK TABLE solid_engine_outbox_20400229 IN SHARE UPDATE EXCLUSIVE MODE";
        let other = session(&cluster, "admin").await;
        other.batch_execute("SET search_path = a").await.unwrap();
        other.batch_execute(vacuum).await.unwrap();
        admin
            .batch_execute(&patience.replace("10s", "200ms"))
            .await
            .unwrap();
        for table in [&day, "solid_engine_outbox_20400228"] {
            assert_eq!(drop_day(table).await, Ok(()));
        }
        other.batch_execute("ROLLBACK").await.unwrap();
        assert_eq!(days("").await, before + 2);
        assert_eq!(
            admin.query_one(rows, &[]).await.unwrap().get::<_, i64>(0),
            1000
        );

        // The script never replaces a table that has rows.
        cluster.source("b", false);
        let row = "INSERT INTO b.solid_engine_outbox (channel, payload) VALUES ('mails', '')";
        admin.batch_execute(row).await.unwrap();
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/sql/postgresql-partitions.sql");
        let path = "SET search_path = b";
        let done = cluster.psql(&["--single-transaction", "--command", path, "--file", script]);
        assert!(done
            .unwrap_err()
            .contains("solid_engine_outbox already has rows"));
        assert_eq!(
            cluster.sql("SELECT count(*) FROM b.solid_engine_outbox"),
            "1"
        );
    });
}

/// What nobody must write, not even the owner of the database by mistake.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_tables_refuse_impossible_values() {
    let cluster = Cluster::start("values");
    run(async {
        let admin = session(&cluster, "admin").await;
        for (schema, by_day) in [("a", false), ("b", true)] {
            cluster.source(schema, by_day);
            let path = format!("SET search_path = {schema}");
            admin.batch_execute(&path).await.unwrap();
            let refuses = async |text: &str, code: &str| {
                let error = admin.batch_execute(text).await.expect_err(text);
                let found = error.as_db_error().unwrap().code().code().to_string();
                assert_eq!(found, code, "{text}");
            };
            let row = async |column: &str, value: &str| {
                let row = format!("INSERT INTO solid_engine_outbox (channel, payload, {column}) VALUES ('mails', '', {value})");
                refuses(&row, "23514").await;
            };
            row("id", "'00000000-0000-0000-0000-000000000000'").await;
            row("partition_key", "convert_to(repeat('x', 1025), 'UTF8')").await;
            row("priority", "-1").await;
            row("priority", "256").await;
            row("max_attempts", "-1").await;
            row("run_at", "'infinity'").await;
            row("run_at", "'-infinity'").await;
            row("state", "-1").await;
            row("state", "7").await;
            // Delivered, without the transaction that did it.
            row("state", "1").await;
            let channel =
                "INSERT INTO solid_engine_outbox (channel, payload) VALUES (repeat('é', 128), '')";
            refuses(channel, "23514").await;
            for change in [
                "state = 4",
                "state = 1",
                "marks = -1",
                "last_mark = -1",
                "last_count = -1",
                "finished = -1",
            ] {
                let change = format!("UPDATE solid_engine_outbox_source SET {change}");
                refuses(&change, "23514").await;
            }
            // A schema has one source.
            let second = "INSERT INTO solid_engine_outbox_source DEFAULT VALUES";
            refuses(second, "23505").await;
            let last = "INSERT INTO solid_engine_outbox (id, channel, partition_key, payload, priority, max_attempts, run_at, state, mark)
                VALUES ('ffffffff-ffff-ffff-ffff-ffffffffffff', repeat('é', 127) || 'x', convert_to(repeat('x', 1024), 'UTF8'), '', 255, 2147483647, now(), 1, 0)";
            admin.batch_execute(last).await.unwrap();
        }
    });
}

/// The server needs no table of the application: an account that has one is worth a warning.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_rights_on_other_tables_are_told() {
    let cluster = Cluster::start("rights");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", true);
        let relay = open(&cluster.url("relay"), "a").await;
        let tables = "CREATE SCHEMA app; CREATE TABLE app.orders (id integer, amount integer);
            CREATE TABLE app.bills (id integer); GRANT USAGE ON SCHEMA app TO relay";
        admin.batch_execute(tables).await.unwrap();
        assert_eq!(relay.warning().await, Ok(None));
        let right = "GRANT SELECT (amount) ON app.orders TO relay";
        admin.batch_execute(right).await.unwrap();
        let one = relay.warning().await.unwrap().unwrap();
        let right = "GRANT DELETE ON app.bills TO relay";
        admin.batch_execute(right).await.unwrap();
        let two = relay.warning().await.unwrap().unwrap();
        assert!(one.contains("(1)") && two.contains("(2)"), "{one}, {two}");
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
        cluster.source("a", false);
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
                "ALTER TABLE a.solid_engine_outbox SET LOGGED; ALTER TABLE a.solid_engine_outbox RENAME TO real;
                 CREATE VIEW a.solid_engine_outbox AS SELECT * FROM a.real",
                "ordinary permanent",
            ),
            (
                "DROP VIEW a.solid_engine_outbox; ALTER TABLE a.real RENAME TO solid_engine_outbox; CREATE TABLE a.child () INHERITS (a.solid_engine_outbox)",
                "ordinary permanent",
            ),
            (
                "DROP TABLE a.child; UPDATE a.solid_engine_outbox_source SET format = 2",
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
        for (schema, change) in [
            ("d", "ALTER TABLE solid_engine_outbox_default SET UNLOGGED"),
            // PostgreSQL itself refuses it as long as there is a primary key.
            (
                "e",
                "DO $$ BEGIN EXECUTE (SELECT format('ALTER TABLE solid_engine_outbox DROP CONSTRAINT %I', conname) FROM pg_constraint
                   WHERE conrelid = 'solid_engine_outbox'::regclass AND contype = 'p'); END $$;
                 CREATE FOREIGN DATA WRAPPER far; CREATE SERVER far FOREIGN DATA WRAPPER far;
                 CREATE FOREIGN TABLE far PARTITION OF solid_engine_outbox FOR VALUES FROM ('ffffffff-ffff-ffff-ffff-000000000000')
                   TO ('ffffffff-ffff-ffff-ffff-ffffffffffff') SERVER far",
            ),
            (
                "f",
                "ALTER TABLE solid_engine_outbox_log RENAME TO log; CREATE TABLE solid_engine_outbox_log (LIKE log) PARTITION BY LIST (action)",
            ),
        ] {
            cluster.source(schema, true);
            drop(open(&url, schema).await);
            let change = format!("SET search_path = {schema}; {change}; RESET search_path");
            admin.batch_execute(&change).await.unwrap();
            let why = refusal(&url, schema).await;
            assert!(why.contains("or a partition, is not an ordinary"), "{why}");
        }
        cluster.source("c", false);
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
        "postgres://relay:secret@localhost/app?sslmode=require",
    ];
    for url in refused {
        let why = run(refusal(url, "a"));
        assert!(why.contains("has to be encrypted"), "{why}");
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
        cluster.source("a", false);
        let mut control = attached(&admin, "a").await;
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
    let cluster = Cluster::start("arrives");
    run(async {
        let admin = session(&cluster, "admin").await;
        let schema = "\"a \"\"@é\"";
        cluster.source(schema, false);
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
            again: false,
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

/// A relay finds the rows to deliver and the old ones by their indexes: the others cost nothing, whether the table has partitions or not.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_large_table_is_never_read_whole() {
    let cluster = Cluster::start("large");
    run(async {
        let admin = session(&cluster, "admin").await;
        for (schema, by_day, statistics) in [
            ("a", false, false),
            ("b", true, false),
            ("c", false, true),
            ("d", true, true),
        ] {
            cluster.source(schema, by_day);
            attached(&admin, schema).await;
            // The planner has no statistics, or those of a moment without any row to deliver.
            let analyze = if statistics { "ANALYZE" } else { "" };
            let rows = format!(
                "SET search_path = {schema};
                 DO $$ DECLARE t regclass; BEGIN
                   FOR t IN SELECT oid FROM pg_class WHERE relkind = 'r' AND relnamespace = '{schema}'::regnamespace LOOP
                     EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled = off)', t);
                   END LOOP;
                 END $$;
                 INSERT INTO solid_engine_outbox (id, channel, payload, run_at, state, mark, delivered_at)
                   SELECT overlay(gen_random_uuid()::text PLACING to_hex((extract(epoch FROM now() - n % 3 * interval '1 day') * 1000)::bigint >> 16)
                       FROM 1)::uuid, 'mails', 'x', '2020-01-01', 1, 1 + n / 100, '2020-01-01' FROM generate_series(1, 40000) n;
                 {analyze};
                 INSERT INTO solid_engine_outbox (channel, payload, run_at)
                   SELECT 'mails', 'x', now() + interval '1 day' FROM generate_series(1, 40000)"
            );
            admin.batch_execute(&rows).await.unwrap();
            let row = ROW.replace("a.solid", &format!("{schema}.solid"));
            admin.batch_execute(&row).await.unwrap();
            let marks = "UPDATE solid_engine_outbox_source SET (marks, last_mark, finished) = (500, 500, 300)";
            admin.batch_execute(marks).await.unwrap();
            let mut control = control(&admin, schema).await;
            let read = async || {
                // The sessions give their numbers to the others when they end.
                let left = "SELECT count(*) FROM pg_stat_activity WHERE usename = 'relay'";
                while admin.query_one(left, &[]).await.unwrap().get::<_, i64>(0) > 0 {
                    sleep(Duration::from_millis(5)).await;
                }
                let text = "SELECT coalesce(sum(seq_tup_read), 0)::bigint, coalesce(sum(idx_tup_fetch), 0)::bigint FROM pg_stat_user_tables
                    WHERE schemaname = $1 AND relname ~ '^solid_engine_outbox(_[0-9]+|_default)?$'";
                let row = admin.query_one(text, &[&schema]).await.unwrap();
                [0, 1].map(|column| row.get::<_, i64>(column))
            };
            // An engine can have many jobs of the source.
            let ids = format!(
                "SELECT id::text FROM {schema}.solid_engine_outbox WHERE state = 1 LIMIT 25000"
            );
            let ids = session(&cluster, "relay").await.query(&ids, &[]).await;
            let id = |row: &tokio_postgres::Row| {
                let hex = row.get::<_, String>(0).replace('-', "");
                u128::from_str_radix(&hex, 16).unwrap()
            };
            let ids: Vec<u128> = ids.unwrap().iter().map(id).collect();
            let found = open(&cluster.url("relay"), schema).await.look(&ids).await;
            let found: BTreeSet<u128> = found.unwrap().known.iter().map(|k| k.id).collect();
            assert_eq!(found.len(), 25_000);
            assert!(ids.iter().all(|id| found.contains(id)));

            let first = read().await;
            let mut relay = open(&cluster.url("relay"), schema).await;
            assert_eq!(relay.look(&[5]).await.unwrap().known.len(), 1);
            relay.take(9).await.unwrap();
            control.link = 9;
            let (mark, next) = first_mark(&control, &[5]);
            let (marked, batch) = relay.mark(&mark, &next).await.unwrap().unwrap();
            let found = (marked.delivered.len(), batch.rows.len(), batch.end);
            assert_eq!(found, (1, 0, true));
            // Most reads have nothing to ask about former rows.
            let mut next = next;
            for known in [vec![5], vec![]] {
                next.known = known;
                for _ in 0..10 {
                    relay.read(&next).await.unwrap();
                }
            }
            // A mark can only say that jobs have ended.
            for link in 2..12 {
                control.link = link - 1;
                let (mark, _) = first_mark(&control, &[]);
                let mark = Mark { link, ..mark };
                assert!(relay.mark(&mark, &next).await.unwrap().is_some());
            }
            drop(relay);
            let second = read().await;

            let mut relay = open(&cluster.url("relay"), schema).await;
            let mut old = Old {
                link: 11,
                keep: Duration::from_secs(3600),
                from: 0,
                rows: 100,
            };
            for _ in 0..10 {
                let (from, more) = relay.clean(&old).await.unwrap();
                assert!(from >= old.from && more, "{old:?}: {from}");
                old.from = from;
            }
            assert_eq!(old.from, 11);
            drop(relay);
            let third = read().await;

            // The engine, or its connection, was away for a long time.
            let late = format!(
                "INSERT INTO {schema}.solid_engine_outbox (channel, payload, run_at)
                 SELECT 'mails', 'x', '2020-01-01'::timestamptz + n * interval '1 second' FROM generate_series(1, 40000) n"
            );
            admin.batch_execute(&late).await.unwrap();
            let fourth = read().await;
            let mut relay = open(&cluster.url("relay"), schema).await;
            let mut next = Next { rows: 100, ..next };
            for _ in 0..20 {
                let rows = relay.read(&next).await.unwrap().rows;
                assert_eq!(rows.len(), 100);
                next.after = (rows[99].run_at, rows[99].id);
            }
            drop(relay);
            let last = read().await;

            for (what, before, after, most) in [
                ("one row", first, second, 100),
                ("the old rows", second, third, 5_000),
                ("many rows", fourth, last, 5_000),
            ] {
                let read = [0, 1].map(|n| after[n] - before[n]);
                println!("{schema}, {what}: {read:?}");
                assert_eq!(
                    read[0], 0,
                    "{schema}, {what}: rows read one after the other"
                );
                assert!(read[1] < most, "{schema}, {what}: {} rows read", read[1]);
            }
        }
    });
}

/// The answer to a mark comes after its disk, which then also has the transactions that the application did not wait for.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_mark_survives_a_crash_of_the_server() {
    let cluster = Cluster::start("crash");
    run(async {
        let admin = session(&cluster, "admin").await;
        cluster.source("a", false);
        admin.batch_execute(WEAK).await.unwrap();
        let mut expected = attached(&admin, "a").await;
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

/// A relay asks whether the disk has what it has read after its reading, and only waits for the disk if it does not.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_relay_waits_for_the_disk_only_if_it_must() {
    const SLOW: &str = "-c wal_writer_delay=10s";
    let cluster = Cluster::start("disk");
    run(async {
        let mut admin = session(&cluster, "admin").await;
        cluster.source("a", false);
        let owned = attached(&admin, "a").await;
        let other = "CREATE TABLE a.other (n integer)";
        admin.batch_execute(other).await.unwrap();
        cluster.crash();
        cluster.up(SLOW);
        admin = session(&cluster, "admin").await;
        let other = session(&cluster, "admin").await;
        let flush = "INSERT INTO a.other VALUES (1)";
        let mut relay = open(&cluster.url("relay"), "a").await;
        let (_, next) = first_mark(&owned, &[5]);

        // The disk has everything when the reading begins. The row arrives later.
        let lock = "BEGIN; LOCK TABLE a.solid_engine_outbox";
        admin.batch_execute(lock).await.unwrap();
        other.batch_execute(flush).await.unwrap();
        let insert = async {
            let waits =
                "SELECT FROM pg_stat_activity WHERE usename = 'relay' AND wait_event_type = 'Lock'";
            while other.query(waits, &[]).await.unwrap().is_empty() {
                sleep(Duration::from_millis(5)).await;
            }
            let commit = format!("SET LOCAL synchronous_commit = off; {ROW}; COMMIT");
            admin.batch_execute(&commit).await.unwrap();
        };
        let (batch, ()) = join(relay.read(&next), insert).await;
        assert_eq!(batch.unwrap().rows.len(), 1);
        cluster.crash();
        cluster.up(SLOW);
        admin = session(&cluster, "admin").await;
        let mut relay = open(&cluster.url("relay"), "a").await;
        assert_eq!(relay.read(&next).await.unwrap().rows.len(), 1);

        // A lock of the control row is what makes a relay wait for the disk. The server can also write something by itself.
        let last_lock = async || {
            let text = "SELECT xmax::text FROM a.solid_engine_outbox_source";
            let row = admin.query_one(text, &[]).await.unwrap();
            row.get::<_, String>(0)
        };
        let mut quiet = 0;
        for _ in 0..10 {
            admin.batch_execute(flush).await.unwrap();
            let before = last_lock().await;
            for _ in 0..5 {
                assert_eq!(relay.read(&next).await.unwrap().rows.len(), 1);
            }
            quiet += (last_lock().await == before) as usize;
        }
        assert!(quiet > 5, "{quiet} of 10");
    });
}

/// The application and the operators do not wait for the disk of the server, which loses their last commits in a crash. What a relay has read of
/// them is never lost, whether it was a part of a mark or not.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn what_a_relay_has_read_survives_a_crash_of_the_server() {
    const TABLE: &str = "a.solid_engine_outbox";
    let cluster = Cluster::start("durable");
    run(async {
        let mut admin = session(&cluster, "admin").await;
        cluster.source("a", false);
        attached(&admin, "a").await;
        let (mut lost, mut found) = (0, 0);
        for attempt in 1..=16u128 {
            cluster.crash();
            cluster.up("-c wal_writer_delay=10s");
            admin = session(&cluster, "admin").await;
            let mut relay = open(&cluster.url("relay"), "a").await;
            // Each row is inserted, and one in two is then withdrawn.
            let application = session(&cluster, "application").await;
            let operator = session(&cluster, "admin").await;
            for client in [&application, &operator] {
                let weak = "SET synchronous_commit = off";
                client.batch_execute(weak).await.unwrap();
            }
            let others = tokio::spawn(async move {
                for n in 1.. {
                    let id = uuid(attempt << 32 | n);
                    let row = format!("INSERT INTO {TABLE} (id, channel, payload, run_at) VALUES ({id}, 'mails', '', to_timestamp(1))");
                    let withdraw = format!("UPDATE {TABLE} SET state = 4 WHERE id = {id}");
                    if application.batch_execute(&row).await.is_err() {
                        return n - 1;
                    }
                    if n % 2 == 0 && operator.batch_execute(&withdraw).await.is_err() {
                        return n;
                    }
                }
                unreachable!()
            });
            let (mut seen, mut last) = (BTreeMap::new(), attempt << 32);
            for turn in 1..=4 {
                let (mark, next) = first_mark(&control(&admin, "a").await, &[]);
                let link = last | turn << 20;
                let mark = Mark { link, ..mark };
                let next = Next {
                    known: seen.keys().rev().take(20).copied().collect(),
                    after: (1_000_000, last),
                    rows: 1000,
                    ..next
                };
                let batch = match (attempt + turn) % 2 {
                    0 => relay.read(&next).await.unwrap(),
                    _ => relay.mark(&mark, &next).await.unwrap().unwrap().1,
                };
                seen.extend(batch.known.iter().map(|k| (k.id, k.state)));
                seen.extend(batch.rows.iter().map(|r| (r.id, RowState::Pending)));
                last = batch.rows.last().map_or(last, |r| r.id);
            }
            cluster.crash();
            let committed = others.await.unwrap();
            cluster.up("");
            admin = session(&cluster, "admin").await;
            let state = async |id| {
                let state = format!("SELECT state FROM {TABLE} WHERE id = {}", uuid(id));
                let row = admin.query_opt(&state, &[]).await.unwrap();
                row.map(|r| RowState::read(r.get(0)).unwrap())
            };
            for (id, read) in &seen {
                let left = state(*id).await;
                let kept = left == Some(*read) || left == Some(RowState::Skipped);
                assert!(kept, "{attempt}: {read:?} was read, {left:?} is left");
            }
            found += seen.len();
            lost += state(attempt << 32 | committed).await.is_none() as usize;
        }
        println!("{found} rows read, and {lost} crashes that lost commits");
        assert!(found > 100 && lost > 8);
    });
}
