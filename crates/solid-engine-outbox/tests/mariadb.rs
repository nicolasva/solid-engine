//! A real MariaDB does what the tables of the simulation do.
//!
//! `OUTBOX_MARIADB=/usr cargo test -p solid-engine-outbox --features mariadb --test mariadb -- --ignored`
#![cfg(feature = "mariadb")]
mod certificates;
mod comparison;
mod mariadb_server;

use comparison::{compare, run, Source, Transaction, Written, DATE, ENGINE};
use futures_util::future::join;
use mariadb_server::Server;
use mysql_async::prelude::{FromRow, Queryable};
use mysql_async::{Conn, Opts};
use solid_engine_outbox::database;
use solid_engine_outbox::mariadb::{Address, Session, DECLARATION};
use solid_engine_outbox::source::{
    Control, Database, Mark, Next, Old, Refusal, Row, RowState, SourceState,
};
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

/// A new server, without anything.
fn started(name: &str) -> Server {
    let server = Server::empty(name);
    server.install();
    server.up("");
    server
}

/// Its address, by its socket.
fn url(server: &Server, user: &str) -> String {
    let socket = server.socket().display().to_string().replace('/', "%2F");
    format!("mariadb://{user}:secret@localhost/app?socket={socket}")
}

/// A session of somebody else than the relay.
struct Client(Mutex<Conn>);

impl Client {
    async fn of(server: &Server, user: &str) -> Self {
        let url = url(server, user).replace("mariadb://", "mysql://");
        let url = url.replace("root:secret", "root");
        let connection = Conn::new(Opts::from_url(&url).unwrap()).await;
        Self(Mutex::new(connection.unwrap()))
    }

    async fn write(&self, text: &str) {
        let done = self.try_write(text).await;
        done.unwrap_or_else(|code| panic!("{text:.200}: {code}"));
    }

    /// The code of its error.
    async fn try_write(&self, text: &str) -> Result<(), u16> {
        let done = self.0.lock().await.query_drop(text).await;
        done.map_err(|e| match e {
            mysql_async::Error::Server(e) => e.code,
            e => panic!("{text}: {e}"),
        })
    }

    async fn rows<T: FromRow + Send + 'static>(&self, text: &str) -> Vec<T> {
        self.0.lock().await.query(text).await.unwrap()
    }

    async fn one<T: FromRow + Send + 'static>(&self, text: &str) -> T {
        self.rows(text).await.pop().unwrap()
    }
}

fn hex(bytes: &[u8]) -> String {
    let digits: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("X'{digits}'")
}

fn wire(id: u128) -> String {
    hex(&id.to_be_bytes())
}

fn list(ids: &[u128]) -> String {
    let ids: Vec<String> = ids.iter().map(|id| wire(*id)).collect();
    ids.join(", ")
}

/// An identity as a number, 0 if there is none.
fn number(id: Option<Vec<u8>>) -> u128 {
    id.map_or(0, |id| u128::from_be_bytes(id.try_into().unwrap()))
}

/// Date of the database, from microseconds since 1970.
fn date(us: i64) -> String {
    format!("TIMESTAMP'1970-01-01 00:00:00.000000' + INTERVAL {us} MICROSECOND")
}

async fn control(admin: &Client) -> Control {
    type Row = (Vec<u8>, i16, Option<Vec<u8>>, Vec<u8>, u64, u64, u64, u64);
    let text = "SELECT source_id, state, engine_id, link, marks, last_mark, last_count, finished FROM solid_engine_outbox_source";
    let row: Row = admin.one(text).await;
    Control {
        source: number(Some(row.0)),
        state: SourceState::read(row.1).unwrap(),
        engine: number(row.2),
        link: number(Some(row.3)),
        marks: row.4,
        last_mark: row.5,
        last_count: row.6,
        finished: row.7,
    }
}

/// New tables, which belong to an engine.
async fn attached(server: &Server) -> (Client, Control) {
    server.source();
    let admin = Client::of(server, "root").await;
    let owner = wire(ENGINE);
    let text = format!("UPDATE solid_engine_outbox_source SET state = 1, engine_id = {owner}");
    admin.write(&text).await;
    let control = control(&admin).await;
    (admin, control)
}

fn address(server: &Server) -> Address {
    Address::read(&url(server, "relay"), None).unwrap()
}

/// Opens a source whose last session may have just ended.
async fn open(server: &Server) -> Session {
    let address = address(server);
    let session = Session::open(&address, Duration::from_secs(10));
    session.await.unwrap()
}

async fn refusal(server: &Server) -> String {
    let address = address(server);
    let opened = Session::open(&address, Duration::ZERO).await;
    opened.err().expect("opened")
}

/// A source for the comparison.
struct Compared<'a> {
    server: &'a Server,
    admin: Client,
    application: Client,
    operator: Client,
}

impl Source for Compared<'_> {
    const CHANNELS: [&'static str; 4] = ["mails", "bills", "b", "é🎉\"'\\"];

    async fn open(&self) -> database::Session {
        let address = database::Address::MariaDb(address(self.server));
        let session = database::Session::open(&address, Duration::from_secs(10));
        session.await.unwrap()
    }

    async fn control(&self) -> Control {
        control(&self.admin).await
    }

    async fn rows(&self) -> Vec<Written> {
        type Row = (Vec<u8>, i16, u64, Option<i16>, bool);
        let text = "SELECT id, state, IFNULL(mark, 0), refusal, IFNULL(delivered_at > UTC_TIMESTAMP(6) - INTERVAL 1 HOUR, 0)
            FROM solid_engine_outbox ORDER BY id";
        let rows: Vec<Row> = self.admin.rows(text).await;
        let read = |(id, state, mark, refusal, is_recent)| Written {
            id: number(Some(id)),
            state,
            mark,
            refusal,
            is_recent,
        };
        rows.into_iter().map(read).collect()
    }

    async fn log(&self) -> (String, u128, u128, [Option<String>; 2]) {
        type Row = (
            String,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            String,
            Option<String>,
            Option<String>,
        );
        let text = "SELECT action, engine_id, former_engine_id, operator, statement, details
            FROM solid_engine_outbox_log ORDER BY entry DESC LIMIT 1";
        let (action, engine, former, operator, statement, details): Row =
            self.admin.one(text).await;
        assert!(operator.starts_with("relay@"), "{operator}");
        (action, number(engine), number(former), [statement, details])
    }

    async fn insert(&self, rows: &[Row]) {
        let values = rows.iter().map(|row| {
            format!(
                "({}, CONVERT({} USING utf8mb4), {}, {}, {}, {}, {})",
                wire(row.id),
                hex(row.channel.as_bytes()),
                hex(&row.key),
                hex(row.payload.as_ref().unwrap()),
                row.priority,
                row.max_attempts,
                date(row.run_at)
            )
        });
        let text = format!(
            "INSERT INTO solid_engine_outbox (id, channel, partition_key, payload, priority, max_attempts, run_at) VALUES {}",
            values.collect::<Vec<_>>().join(", ")
        );
        self.application.write(&text).await;
    }

    async fn touch(&self, id: u128, state: Option<RowState>) {
        let id = wire(id);
        let text = match state {
            Some(state) => format!(
                "UPDATE solid_engine_outbox SET state = {}, mark = IFNULL(mark, 0) WHERE id = {id}",
                state as i16
            ),
            None => format!("DELETE FROM solid_engine_outbox WHERE id = {id}"),
        };
        self.admin.write(&text).await;
    }

    async fn age(&self, id: u128) {
        let text =
            "UPDATE solid_engine_outbox SET delivered_at = UTC_TIMESTAMP(6) - INTERVAL 2 HOUR";
        self.admin
            .write(&format!("{text} WHERE id = {}", wire(id)))
            .await;
    }

    async fn declare(&self, state: SourceState) {
        let text = "UPDATE solid_engine_outbox_source SET state = ";
        self.admin.write(&format!("{text}{}", state as i16)).await;
    }

    async fn link(&self, link: u128) {
        let text = "UPDATE solid_engine_outbox_source SET link = ";
        self.admin.write(&format!("{text}{}", wire(link))).await;
    }

    async fn begin(&self, number: usize, ids: &[u128]) -> Option<Transaction> {
        // Otherwise MariaDB 10.11 can read, and lock, other rows than these ones.
        let rows = format!(
            "solid_engine_outbox FORCE INDEX (PRIMARY) WHERE id IN ({})",
            list(ids)
        );
        let (text, locks) = match number {
            0 | 1 => (format!("SELECT 1 FROM {rows} FOR UPDATE"), true),
            2 => (format!("SELECT 1 FROM {rows} LOCK IN SHARE MODE"), true),
            3 | 4 => (format!("SELECT * FROM {rows}"), false),
            _ => {
                let text = rows.replacen("WHERE", "SET state = 4 WHERE", 1);
                (format!("UPDATE {text}"), true)
            }
        };
        self.operator.write(&format!("BEGIN; {text}")).await;
        Some(Transaction {
            locks,
            keeps: locks,
            skipped: if number == 5 { ids.to_vec() } else { vec![] },
        })
    }

    async fn end(&self, commit: bool) {
        let end = if commit { "COMMIT" } else { "ROLLBACK" };
        self.operator.write(end).await;
    }
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn every_answer_is_the_one_of_the_tables_in_memory() {
    let server = started("compare");
    run(compare(async |_| {
        // The last sequence can leave a transaction open.
        server.crash();
        server.up("");
        let (admin, _) = attached(&server).await;
        // With the isolation by default, a row that is taken can hold the next insertions back.
        let operator = Client::of(&server, "root").await;
        let isolation = "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED";
        operator.write(isolation).await;
        Compared {
            application: Client::of(&server, "application").await,
            operator,
            server: &server,
            admin,
        }
    }));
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

fn old(link: u128, rows: usize) -> Old {
    Old {
        link,
        keep: Duration::ZERO,
        from: 0,
        rows,
    }
}

/// A row to deliver.
async fn insert(client: &Client, id: u128) {
    let text = "INSERT INTO solid_engine_outbox (id, channel, payload, run_at) VALUES";
    let id = wire(id);
    let text = format!("{text} ({id}, 'mails', 'secret', '2020-01-01')");
    client.write(&text).await;
}

async fn waits(admin: &Client) -> u64 {
    let text = "SELECT waits FROM solid_engine_outbox_source";
    admin.one(text).await
}

/// The statements of a mark leave together. Each of them can fail, and the relay must know it: the driver only says it at the end of the answers.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn an_error_anywhere_in_a_mark_is_an_error() {
    let server = started("errors");
    run(async {
        let (admin, owned) = attached(&server).await;
        insert(&admin, 5).await;
        let (mark, next) = first_mark(&owned, &[5]);
        for (table, condition) in [
            ("solid_engine_outbox", "NEW.state = 1"),
            ("solid_engine_outbox_source", "NEW.marks > OLD.marks"),
        ] {
            let refuse = format!(
                "CREATE TRIGGER refuse BEFORE UPDATE ON {table} FOR EACH ROW
                 IF {condition} THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'secret'; END IF"
            );
            admin.write(&refuse).await;
            let mut relay = open(&server).await;
            let why = relay.mark(&mark, &next).await.unwrap_err();
            assert_eq!(why, "mark: refused (MariaDB 1644)", "{table}");
            drop(relay);
            admin.write("DROP TRIGGER refuse").await;
            assert_eq!(control(&admin).await, owned);
        }
        // The last statements only read.
        admin
            .write("RENAME TABLE solid_engine_outbox TO hidden")
            .await;
        let empty = "CREATE TABLE solid_engine_outbox (id VARBINARY(17) PRIMARY KEY, state INT, mark BIGINT, run_at DATETIME(6)) ENGINE = InnoDB";
        admin.write(empty).await;
        let mut relay = open(&server).await;
        let why = relay.mark(&mark, &next).await.unwrap_err();
        assert!(why.starts_with("mark: refused (MariaDB 1"), "{why}");
        drop(relay);
        assert_eq!(control(&admin).await, owned);
    });
}

/// Another transaction has the control row: a mark waits for its end, and sees what it has done, or gives up.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_mark_waits_for_the_control_row() {
    let server = started("wait");
    run(async {
        let (admin, owned) = attached(&server).await;
        insert(&admin, 5).await;
        let mut relay = open(&server).await;
        let (mark, next) = first_mark(&owned, &[5]);
        admin.write(&format!("BEGIN; {DECLARATION}")).await;
        let why = relay.mark(&mark, &next).await.unwrap_err();
        assert_eq!(why, "mark: a lock was not free in time (MariaDB 1205)");
        drop(relay);
        let mut relay = open(&server).await;
        let end = async {
            sleep(Duration::from_millis(300)).await;
            admin.write("COMMIT").await;
        };
        let (marked, ()) = join(relay.mark(&mark, &next), end).await;
        assert_eq!(marked.unwrap(), None);
        let batch = relay.read(&next).await.unwrap();
        assert_ne!(batch.link, owned.link);
        assert_eq!(batch.known[0].state, RowState::Pending);
    });
}

/// The last transaction of a former relay is not over: an opening waits for it, then sees everything that it has done.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn an_opening_waits_for_a_mark_in_progress() {
    let server = started("opening");
    run(async {
        let (admin, mut control) = attached(&server).await;
        insert(&admin, 5).await;
        let link = wire(7);
        let mark = format!(
            "BEGIN; UPDATE solid_engine_outbox SET state = 1, mark = 1;
             UPDATE solid_engine_outbox_source SET link = {link}, marks = 1, last_mark = 1, last_count = 1"
        );
        admin.write(&mark).await;
        let mut relay = open(&server).await;
        let end = async {
            sleep(Duration::from_millis(300)).await;
            admin.write("COMMIT").await;
        };
        let (found, ()) = join(relay.look(&[5]), end).await;
        let found = found.unwrap();
        (control.link, control.marks) = (7, 1);
        (control.last_mark, control.last_count) = (1, 1);
        assert_eq!((found.control, found.last_rows), (control, 1));
        let row = &found.known[0];
        assert_eq!((row.state, row.mark), (RowState::Delivered, 1));
    });
}

/// On a small table, MariaDB prefers to read every row, and would wait for those that another transaction has.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn the_rows_of_another_transaction_hold_nothing_back() {
    let server = started("others");
    run(async {
        let (admin, mut owned) = attached(&server).await;
        for id in 1..=12 {
            insert(&admin, id).await;
        }
        let past = "UPDATE solid_engine_outbox SET state = 1, mark = 1, delivered_at = '2020-01-01' WHERE id <= X'00000000000000000000000000000003' OR id > X'00000000000000000000000000000009'";
        admin.write(past).await;
        let marks = "UPDATE solid_engine_outbox_source SET marks = 9, last_mark = 9";
        admin.write(marks).await;
        owned.marks = 9;
        admin
            .rows::<mysql_async::Row>("ANALYZE TABLE solid_engine_outbox")
            .await;
        let mut relay = open(&server).await;
        let isolation = "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED";
        admin.write(isolation).await;
        let take = format!(
            "SELECT 1 FROM solid_engine_outbox FORCE INDEX (PRIMARY) WHERE id IN ({}) FOR UPDATE",
            list(&[2, 5])
        );
        admin.write(&format!("BEGIN; {take}")).await;
        let began = Instant::now();
        let (mark, next) = first_mark(&owned, &[4, 5, 7, 8, 9]);
        let mark = Mark {
            refused: &[(6, Refusal::IdTaken)],
            dead: &[1, 2],
            ..mark
        };
        let (marked, _) = relay.mark(&mark, &next).await.unwrap().unwrap();
        let delivered: Vec<u128> = marked.delivered.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            (delivered, marked.blocked, marked.told),
            (vec![4, 7, 8, 9], vec![6], vec![1])
        );
        admin.write("COMMIT").await;
        admin
            .write("UPDATE solid_engine_outbox_source SET finished = 1")
            .await;
        admin.write(&format!("BEGIN; {take}")).await;
        // The first one is dead, another transaction has the second one.
        assert_eq!(relay.clean(&old(1, 10)).await, Ok((1, false)));
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "{:?}",
            began.elapsed()
        );
        let left: Vec<Vec<u8>> = admin
            .rows("SELECT id FROM solid_engine_outbox WHERE mark = 1 ORDER BY id")
            .await;
        let left: Vec<u128> = left.into_iter().map(|id| number(Some(id))).collect();
        assert_eq!(left, [1, 2]);
    });
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_source_has_one_session() {
    let server = started("lock");
    run(async {
        let (admin, _) = attached(&server).await;
        let mut first = open(&server).await;
        let owner = solid_engine_storage::outbox::name(ENGINE);
        let why = refusal(&server).await;
        let expected = format!("opening: another session has the lock of this source, which belongs to the engine {owner}");
        assert_eq!(why, expected);
        // The server ends the first one: its next request says so, and the lock is free.
        let number: u64 = admin
            .one("SELECT ID FROM information_schema.PROCESSLIST WHERE USER = 'relay'")
            .await;
        admin.write(&format!("KILL {number}")).await;
        let why = first.look(&[]).await.unwrap_err();
        assert!(why.starts_with("opening: "), "{why}");
        let mut second = open(&server).await;
        // Nothing changes in a source before a look at it.
        let why = second.take(8).await.unwrap_err();
        assert!(why.ends_with("its link has changed"), "{why}");
        drop(second);
        let mut second = open(&server).await;
        let why = second.release(ENGINE, 8, &[]).await.unwrap_err();
        assert!(why.ends_with("its link has changed"), "{why}");
        // The next session waits for the end of this one.
        let end = async {
            sleep(Duration::from_millis(300)).await;
            drop(second);
        };
        join(open(&server), end).await;
    });
}

/// A session that is dropped in the middle of an answer does not wait for its end: the server ends its transaction, and frees its locks.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_session_that_is_dropped_leaves_nothing() {
    let server = started("dropped");
    run(async {
        let (admin, owned) = attached(&server).await;
        insert(&admin, 5).await;
        let mut relay = open(&server).await;
        let (mark, next) = first_mark(&owned, &[5]);
        admin.write(&format!("BEGIN; {DECLARATION}")).await;
        let mark = tokio::time::timeout(Duration::from_millis(300), relay.mark(&mark, &next));
        assert!(mark.await.is_err());
        drop(relay);
        admin.write("ROLLBACK").await;
        let began = Instant::now();
        let mut relay = open(&server).await;
        assert_eq!(relay.look(&[5]).await.unwrap().control, owned);
        assert!(
            began.elapsed() < Duration::from_secs(2),
            "{:?}",
            began.elapsed()
        );
    });
}

/// A command looks for the former engine of a source: it gives the lock back for a while. Nobody must take it, nor change the link.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn an_engine_that_still_runs_is_seen() {
    let server = started("observe");
    run(async {
        let (admin, _) = attached(&server).await;
        let time = Duration::from_secs(1);
        let seen = "observation: the former engine still serves the source";
        let mut command = open(&server).await;
        command.examine(&[]).await.unwrap();
        let start = Instant::now();
        command.observe(time).await.unwrap();
        assert!(start.elapsed() >= time);
        // The source is locked again.
        let why = refusal(&server).await;
        assert!(why.contains("another session has the lock"), "{why}");

        let (observed, relay) = join(command.observe(time), open(&server)).await;
        assert_eq!(observed.unwrap_err(), seen);
        drop((command, relay));

        // It only stays for a part of this time.
        let mut command = open(&server).await;
        command.examine(&[]).await.unwrap();
        let visit = async {
            let relay = open(&server).await;
            sleep(time).await;
            drop(relay);
        };
        let (observed, ()) = join(command.observe(2 * time), visit).await;
        assert_eq!(observed.unwrap_err(), seen);
        drop(command);

        // It comes and goes between two looks.
        let mut command = open(&server).await;
        command.examine(&[]).await.unwrap();
        let visit = async {
            sleep(time / 2).await;
            let text = "UPDATE solid_engine_outbox_source SET link = RANDOM_BYTES(16)";
            admin.write(text).await;
        };
        let (observed, ()) = join(command.observe(time), visit).await;
        assert_eq!(observed.unwrap_err(), seen);
    });
}

/// A deletion that fails does not concern the relay: its session goes on.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn the_old_rows_can_stay() {
    let server = started("stay");
    run(async {
        let (admin, control) = attached(&server).await;
        let rows = "INSERT INTO solid_engine_outbox (channel, payload, state, mark, delivered_at)
              SELECT 'mails', '', 1, 1, '2020-01-01' FROM seq_1_to_3;
            UPDATE solid_engine_outbox_source SET marks = 9, last_mark = 9, last_count = 1, finished = 9";
        admin.write(rows).await;
        insert(&admin, 5).await;
        let mut relay = open(&server).await;
        admin
            .write("REVOKE DELETE ON solid_engine_outbox FROM relay")
            .await;
        let why = relay.clean(&old(control.link, 2)).await.unwrap_err();
        assert_eq!(why, "missing right (MariaDB 1142)");
        // It has given its rows back.
        admin
            .write("SELECT 1 FROM solid_engine_outbox FOR UPDATE NOWAIT")
            .await;
        admin
            .write("GRANT DELETE ON solid_engine_outbox TO relay")
            .await;
        let (mark, next) = first_mark(&control, &[]);
        relay.mark(&mark, &next).await.unwrap().unwrap();
        assert_eq!(relay.clean(&old(1, 2)).await, Ok((1, true)));
        // Its third row has the same mark as the last one that was read.
        let next = Old {
            from: 1,
            ..old(1, 2)
        };
        assert_eq!(relay.clean(&next).await, Ok((1, false)));
        let left: u64 = admin.one("SELECT COUNT(*) FROM solid_engine_outbox").await;
        assert_eq!(left, 1);
    });
}

/// The tables refuse what no engine could read, even in a session that is not strict: MariaDB would cut a long value in silence.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn the_tables_refuse_impossible_values() {
    let server = started("tables");
    run(async {
        let (admin, _) = attached(&server).await;
        let application = Client::of(&server, "application").await;
        for strict in [true, false] {
            if !strict {
                for client in [&admin, &application] {
                    client.write("SET SESSION sql_mode = ''").await;
                }
            }
            let mut values = vec![
                ("id", "''"),
                ("id", "REPEAT('a', 15)"),
                ("id", "REPEAT('a', 17)"),
                ("id", "REPEAT('a', 36)"),
                ("id", "X'00000000000000000000000000000000'"),
                ("channel", "''"),
                ("channel", "REPEAT('a', 256)"),
                ("channel", "REPEAT('a', 300)"),
                ("channel", "REPEAT('é', 128)"),
                ("partition_key", "REPEAT('a', 1025)"),
                ("partition_key", "REPEAT('a', 3000)"),
                ("priority", "-1"),
                ("priority", "256"),
                ("priority", "99999"),
                ("max_attempts", "-1"),
                ("run_at", "'1969-12-31 23:59:59'"),
                ("run_at", "'2027-02-31'"),
                ("run_at", "'0000-00-00'"),
            ];
            if strict {
                values.push(("max_attempts", "2147483648"));
            }
            for (column, value) in values {
                let (columns, channel) = match column {
                    "channel" => ("payload", "'x'"),
                    _ => ("channel, payload", "'mails', 'x'"),
                };
                let text = format!("INSERT INTO solid_engine_outbox ({columns}, {column}) VALUES ({channel}, {value})");
                let done = application.try_write(&text).await;
                assert!(done.is_err(), "strict: {strict}, {column} = {value}");
            }
            for text in [
                // No channel, and what only the engine says.
                "INSERT INTO solid_engine_outbox (payload) VALUES ('x')",
                "INSERT INTO solid_engine_outbox (channel, payload, state) VALUES ('mails', 'x', 1)",
                "UPDATE solid_engine_outbox SET state = 1",
                "DELETE FROM solid_engine_outbox",
                "SELECT COUNT(*) FROM solid_engine_outbox",
            ] {
                assert!(application.try_write(text).await.is_err(), "strict: {strict}, {text}");
            }
            for change in [
                "state = 4",
                "state = 1, engine_id = NULL",
                "marks = -1",
                "last_mark = -1",
                "finished = -1",
            ] {
                let text = format!("UPDATE solid_engine_outbox_source SET {change}");
                assert!(admin.try_write(&text).await.is_err(), "{change}");
            }
            for one in ["", "one", "1", "2"] {
                let columns = if one.is_empty() { "" } else { "one" };
                let value = if one == "one" { "DEFAULT" } else { one };
                let text =
                    format!("INSERT INTO solid_engine_outbox_source ({columns}) VALUES ({value})");
                assert!(admin.try_write(&text).await.is_err(), "{text}");
            }
        }
        let count: u64 = admin.one("SELECT COUNT(*) FROM solid_engine_outbox").await;
        assert_eq!(count, 0);
        let last = "INSERT INTO solid_engine_outbox (id, channel, partition_key, payload, priority, max_attempts, run_at)
            VALUES (X'ffffffffffffffffffffffffffffffff', CONCAT(REPEAT('é', 127), 'x'), REPEAT('x', 1024), '', 255, 2147483647, '9999-12-31 23:59:59.999999')";
        application.write(last).await;
    });
}

/// The server needs no table of the application: an account that has one is worth a warning.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn the_rights_on_other_tables_are_told() {
    let server = started("rights");
    run(async {
        let (admin, _) = attached(&server).await;
        let mut relay = open(&server).await;
        let tables = "CREATE TABLE orders (id INT, amount INT); CREATE DATABASE other; CREATE TABLE other.bills (id INT)";
        admin.write(tables).await;
        assert_eq!(relay.warning().await, Ok(None));
        for (right, count) in [
            ("GRANT SELECT (amount) ON orders TO relay", "(1)"),
            ("GRANT DELETE ON other.bills TO relay", "(2)"),
        ] {
            admin.write(right).await;
            let why = relay.warning().await.unwrap().unwrap();
            assert!(why.contains(count), "{why}");
        }
    });
}

/// A server that can lose what it has committed, or that cannot be written, is refused before anything else.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_server_that_cannot_keep_a_commit_is_refused() {
    let server = started("refused");
    run(async {
        for (options, reason) in [
            ("--read-only", Some("only accepts reads")),
            ("--skip-innodb-doublewrite", Some("can lose")),
            ("--innodb-flush-log-at-trx-commit=0", Some("can lose")),
            ("--innodb-flush-log-at-trx-commit=2", Some("can lose")),
            ("--innodb-flush-log-at-trx-commit=3", None),
            ("", None),
            // From here on, the binary log stays: after a crash, MariaDB needs it to start again.
            ("--log-bin=binlog", Some("sync_binlog = 1")),
            (
                "--log-bin=binlog --sync-binlog=100",
                Some("sync_binlog = 1"),
            ),
            (
                "--log-bin=binlog --sync-binlog=1 --binlog-format=STATEMENT",
                Some("ROW or MIXED"),
            ),
            ("--log-bin=binlog --sync-binlog=1", None),
        ] {
            server.crash();
            server.up(options);
            let _admin = attached(&server).await;
            let address = address(&server);
            let opened = Session::open(&address, Duration::ZERO).await;
            match (opened, reason) {
                (Ok(_), None) => {}
                (Err(why), Some(reason)) => assert!(why.contains(reason), "{options}: {why}"),
                (opened, _) => panic!("{options}: {:?}", opened.err()),
            }
        }
        let (admin, _) = attached(&server).await;
        for (change, reason) in [
            ("UPDATE solid_engine_outbox_source SET format = 2", "version 2, not 1"),
            ("DELETE FROM solid_engine_outbox_source", "control row is missing"),
            ("REVOKE SELECT ON solid_engine_outbox_source FROM relay", "missing right (MariaDB 1142)"),
            ("RENAME TABLE solid_engine_outbox TO hidden; CREATE VIEW solid_engine_outbox AS SELECT * FROM hidden", "ordinary InnoDB"),
            ("DROP VIEW solid_engine_outbox; RENAME TABLE hidden TO solid_engine_outbox; ALTER TABLE solid_engine_outbox_log ENGINE = Aria", "ordinary InnoDB"),
            ("ALTER TABLE solid_engine_outbox_log ENGINE = InnoDB; ALTER TABLE solid_engine_outbox PARTITION BY KEY () PARTITIONS 2", "ordinary InnoDB"),
            ("DROP TABLE solid_engine_outbox", "does not see the three tables"),
            ("DROP DATABASE app", "unknown database (MariaDB 1049)"),
        ] {
            admin.write(change).await;
            let why = refusal(&server).await;
            assert!(why.contains(reason), "{change}: {why}");
        }
        let url = url(&server, "nobody");
        let why = Session::open(&Address::read(&url, None).unwrap(), Duration::ZERO).await;
        assert_eq!(
            why.err().unwrap(),
            "connection: account refused (MariaDB 1045)"
        );
        server.crash();
        let why = refusal(&server).await;
        assert!(
            why.starts_with("connection: ") && !why.contains("secret"),
            "{why}"
        );
    });
}

/// The durability of a server can change while it runs: the relay does not use the next commit.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_server_that_becomes_weak_is_not_served_any_more() {
    let server = started("weak");
    server.crash();
    server.up("--log-bin=binlog --sync-binlog=1");
    run(async {
        for setting in ["innodb_flush_log_at_trx_commit", "sync_binlog"] {
            let (admin, owned) = attached(&server).await;
            insert(&admin, 5).await;
            let (mark, next) = first_mark(&owned, &[5]);
            let set = async |value| {
                admin
                    .write(&format!("SET GLOBAL {setting} = {value}"))
                    .await
            };
            let (mut reader, why) = (open(&server).await, "can lose what it has committed");
            set(0).await;
            let read = reader.read(&next).await.unwrap_err();
            assert!(read.contains(why), "{read}");
            set(1).await;
            drop(reader);
            let mut relay = open(&server).await;
            set(0).await;
            let marked = relay.mark(&mark, &next).await.unwrap_err();
            assert!(marked.contains(why), "{marked}");
            drop(relay);
            let refused = refusal(&server).await;
            assert!(refused.contains(why), "{refused}");
            set(1).await;
        }
    });
}

/// Without encryption, a password and the rows would cross the network in clear.
#[test]
fn only_a_database_of_this_machine_is_accepted() {
    let refusal = |url: &str| {
        let why = match Address::read(url, None) {
            Err(why) => why,
            Ok(address) => {
                let opened = run(Session::open(&address, Duration::ZERO));
                opened.err().expect("opened")
            }
        };
        assert!(!why.contains("secret") && !why.contains("relay"), "{why}");
        why
    };
    for url in [
        "mysql://relay:secret@db.example.com/app",
        "mariadb://relay:secret@192.0.2.1/app",
        "mariadb://relay:secret@127.0.0.1.example.com/app",
        "mariadb://relay:secret@localhost/app?require_ssl=true",
    ] {
        let why = refusal(url);
        assert!(why.contains("has to be encrypted"), "{url}: {why}");
    }
    for url in [
        "mariadb://relay:secret@localhost:port/app",
        "mariadb://relay:secret@localhost",
        "mariadb://relay:secret@localhost/",
        "mariadb://relay:secret@localhost/app?secret=1",
        "postgres://relay:secret@localhost/app",
        "secret",
        "",
    ] {
        let why = refusal(url);
        assert!(why.starts_with("its address "), "{url}: {why}");
    }
    // Nobody listens there: the address itself is accepted.
    for url in [
        "mysql://relay:secret@127.0.0.1:1/app",
        "mariadb://relay:secret@[::1]:1/app",
        "mariadb://relay:secret@localhost:1/app",
        "mariadb://relay:secret@localhost/app?socket=%2Fnowhere",
    ] {
        let why = refusal(url);
        assert!(why.starts_with("connection: "), "{url}: {why}");
    }
}

/// A row says exactly what the application has written, whatever the settings of the server and of the sessions.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn every_value_arrives_as_it_is() {
    let server = started("values");
    server.crash();
    let weak = "--character-set-server=latin1 --collation-server=latin1_bin --default-time-zone=+05:30 --transaction-isolation=SERIALIZABLE";
    server.up(&format!(
        "{weak} --sql-mode=ANSI_QUOTES,NO_BACKSLASH_ESCAPES,PAD_CHAR_TO_FULL_LENGTH"
    ));
    run(async {
        let (admin, _) = attached(&server).await;
        admin.write("SET GLOBAL sql_select_limit = 1").await;
        let all: Vec<u8> = (0..=255).collect();
        let text = format!(
            "INSERT INTO solid_engine_outbox (id, channel, partition_key, payload, priority, max_attempts, run_at) VALUES
               ({}, CONVERT({} USING utf8mb4), {bytes}, {bytes}, 255, 2147483647, '1970-01-01'),
               ({}, 'b ', '', '', 0, 0, '2024-02-29 23:59:59.999999'),
               ({}, CONVERT({} USING utf8mb4), '', '', 0, 0, '9999-12-31 23:59:59.999999')",
            wire(u128::MAX),
            hex("a\n\\'b".as_bytes()),
            wire(1),
            wire(2),
            hex("é🎉".as_bytes()),
            bytes = hex(&all),
        );
        admin.write(&text).await;
        let mut relay = open(&server).await;
        let next = Next {
            known: vec![],
            after: (i64::MIN, 0),
            until: 253_402_300_799_999_999,
            rows: 10,
            bytes: 1 << 20,
            payload: 256,
        };
        let rows = relay.read(&next).await.unwrap().rows;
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
            row(u128::MAX, "a\n\\'b", &all, 255, i32::MAX, 0),
            row(1, "b ", &[], 0, 0, 1_709_251_199_999_999),
            row(2, "é🎉", &[], 0, 0, 253_402_300_799_999_999),
        ];
        assert_eq!(rows, expected);
        // Each place leads to the rows that follow it.
        for (n, row) in rows.iter().enumerate() {
            let next = Next {
                after: (row.run_at, row.id),
                ..next.clone()
            };
            assert_eq!(relay.read(&next).await.unwrap().rows, expected[n + 1..]);
        }
        // The date by default is the one of UTC.
        let application = Client::of(&server, "application").await;
        application
            .write("INSERT INTO solid_engine_outbox (channel, payload) VALUES ('now', '')")
            .await;
        let gap: f64 = admin
            .one("SELECT ABS(UNIX_TIMESTAMP(CONVERT_TZ(run_at, '+00:00', @@time_zone)) - UNIX_TIMESTAMP(NOW(6))) + 0e0 FROM solid_engine_outbox WHERE channel = 'now'")
            .await;
        assert!(gap < 60.0, "{gap}");
    });
}

/// A relay finds the rows to deliver and the old ones by their indexes: the others cost nothing.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_large_table_is_never_read_whole() {
    let server = started("large");
    run(async {
        for statistics in [false, true] {
            let (admin, mut control) = attached(&server).await;
            let rows = "INSERT INTO solid_engine_outbox (channel, payload, run_at, state, mark, delivered_at)
                SELECT 'mails', 'x', '2020-01-01', 1, 1 + seq DIV 100, '2020-01-01' FROM seq_1_to_40000";
            admin.write(rows).await;
            if statistics {
                admin.write("ANALYZE TABLE solid_engine_outbox").await;
            }
            let later = "INSERT INTO solid_engine_outbox (channel, payload, run_at)
                SELECT 'mails', 'x', UTC_TIMESTAMP(6) + INTERVAL 1 DAY FROM seq_1_to_40000";
            admin.write(later).await;
            insert(&admin, 5).await;
            let marks = "UPDATE solid_engine_outbox_source SET marks = 500, last_mark = 500, finished = 300";
            admin.write(marks).await;
            let read = async || -> u64 {
                let text = "SELECT CAST(SUM(VARIABLE_VALUE) AS UNSIGNED) FROM information_schema.GLOBAL_STATUS
                    WHERE VARIABLE_NAME LIKE 'Handler_read%' AND VARIABLE_NAME <> 'Handler_read_rnd_deleted'";
                admin.one(text).await
            };
            // An engine can have many jobs of the source.
            let ids = "SELECT id FROM solid_engine_outbox WHERE state = 1 LIMIT 25000";
            let ids: Vec<Vec<u8>> = admin.rows(ids).await;
            let ids: Vec<u128> = ids.into_iter().map(|id| number(Some(id))).collect();
            let found = open(&server).await.look(&ids).await.unwrap().known;
            assert_eq!(found.len(), 25_000);

            // The same numbers of questions to the server itself, which also counts what it reads for them.
            let first = read().await;
            let mut relay = open(&server).await;
            assert_eq!(relay.look(&[5]).await.unwrap().known.len(), 1);
            relay.take(9).await.unwrap();
            control.link = 9;
            let (mark, next) = first_mark(&control, &[5]);
            let (marked, batch) = relay.mark(&mark, &next).await.unwrap().unwrap();
            let found = (marked.delivered.len(), batch.rows.len(), batch.end);
            assert_eq!(found, (1, 0, true));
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
            let second = read().await;
            let mut from = 0;
            for _ in 0..10 {
                let old = Old {
                    from,
                    ..old(11, 100)
                };
                let (next, more) = relay.clean(&old).await.unwrap();
                assert!(next >= from && more, "{old:?}: {next}");
                from = next;
            }
            let third = read().await;
            // The engine, or its connection, was away for a long time.
            let late = "INSERT INTO solid_engine_outbox (channel, payload, run_at)
                SELECT 'mails', 'x', '2020-01-01' + INTERVAL seq SECOND FROM seq_1_to_40000";
            admin.write(late).await;
            let fourth = read().await;
            let mut next = Next { rows: 100, ..next };
            for _ in 0..20 {
                let rows = relay.read(&next).await.unwrap().rows;
                assert_eq!(rows.len(), 100);
                next.after = (rows[99].run_at, rows[99].id);
            }
            let last = read().await;
            for (what, read, most) in [
                // The table has 80,000 rows, then 120,000. A page of 100 rows goes through some temporary tables of this size.
                ("one row", second - first, 2_000),
                ("the old rows", third - second, 10_000),
                ("many rows", last - fourth, 40_000),
            ] {
                println!("statistics: {statistics}, {what}: {read}");
                assert!(read < most, "{what}: {read}");
            }
        }
    });
}

/// The answer to a mark comes after its disk, with a binary log and without one.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_mark_survives_a_crash_of_the_server() {
    let server = started("crash");
    run(async {
        for options in ["", "--log-bin=binlog --sync-binlog=1"] {
            server.crash();
            server.up(options);
            let (_, mut expected) = attached(&server).await;
            for n in 1..=3 {
                insert(&Client::of(&server, "application").await, n).await;
                let mut relay = open(&server).await;
                let ids = [n];
                let (mark, next) = first_mark(&expected, &ids);
                let link = n + 1;
                let mark = Mark { link, ..mark };
                let (marked, _) = relay.mark(&mark, &next).await.unwrap().unwrap();
                assert_eq!(marked.delivered.len(), 1);
                server.crash();
                server.up(options);
                let mark = n as u64;
                (expected.link, expected.marks) = (link, mark);
                (expected.last_mark, expected.last_count) = (mark, 1);
                let found = open(&server).await.look(&ids).await.unwrap();
                assert_eq!((found.control, found.last_rows), (expected.clone(), 1));
                assert_eq!(found.known[0].state, RowState::Delivered);
            }
        }
    });
}

/// What everybody sees may not be on the disk yet: a relay that reads it makes it durable, and only then.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_relay_waits_for_the_disk_only_if_it_must() {
    let server = started("disk");
    run(async {
        for options in ["", "--log-bin=binlog --sync-binlog=1"] {
            let (mut lost, mut quiet) = (0, 0);
            for attempt in 1..=8u128 {
                server.crash();
                server.up(options);
                let (admin, owned) = attached(&server).await;
                let mut relay = open(&server).await;
                let (_, next) = first_mark(&owned, &[]);
                // The commits of a moment are not on the disk when the server becomes safe again.
                let weaken =
                    "SET GLOBAL innodb_flush_log_at_trx_commit = 0; SET GLOBAL sync_binlog = 0";
                admin.write(weaken).await;
                insert(&admin, attempt).await;
                let end =
                    "SET GLOBAL innodb_flush_log_at_trx_commit = 1; SET GLOBAL sync_binlog = 1";
                admin.write(end).await;
                let reads = attempt % 2 == 0;
                if reads {
                    let rows = relay.read(&next).await.unwrap().rows;
                    assert_eq!(rows.len(), 1);
                }
                server.crash();
                server.up(options);
                let admin = Client::of(&server, "root").await;
                let left: u64 = admin.one("SELECT COUNT(*) FROM solid_engine_outbox").await;
                assert!(
                    left == 1 || !reads,
                    "{options}: a row that was read is lost"
                );
                lost += 1 - left;
                // The server can also write something by itself.
                insert(&admin, attempt + 100).await;
                let mut relay = open(&server).await;
                sleep(Duration::from_millis(50)).await;
                let before = waits(&admin).await;
                for _ in 0..5 {
                    assert!(!relay.read(&next).await.unwrap().rows.is_empty());
                }
                quiet += (waits(&admin).await - before <= 1) as usize;
                let nothing = Next {
                    until: 0,
                    ..next.clone()
                };
                let before = waits(&admin).await;
                relay.read(&nothing).await.unwrap();
                assert_eq!(waits(&admin).await, before);
            }
            println!("{options}: {lost} of 4 lost without a relay, {quiet} of 8 quiet");
            assert!(lost > 0, "{options}");
            // With a binary log, the server says too late that its disk has a commit: the relay cannot know that it is already there.
            assert!(quiet > 4 || options.contains("--log-bin"), "{quiet}");
        }
    });
}

/// A row can come while a read waits: the disk is asked after what the read has seen.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_row_that_comes_during_a_read_is_on_the_disk() {
    let server = started("during");
    run(async {
        let (admin, owned) = attached(&server).await;
        let mut relay = open(&server).await;
        let (_, next) = first_mark(&owned, &[]);
        admin.write("LOCK TABLES solid_engine_outbox WRITE").await;
        let other = Client::of(&server, "root").await;
        let waiting = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE STATE = 'Waiting for table metadata lock'";
        let come = async {
            while other.one::<u64>(waiting).await == 0 {
                sleep(Duration::from_millis(5)).await;
            }
            other
                .write("SET GLOBAL innodb_flush_log_at_trx_commit = 0")
                .await;
            insert(&admin, 5).await;
            other
                .write("SET GLOBAL innodb_flush_log_at_trx_commit = 1")
                .await;
            admin.write("UNLOCK TABLES").await;
        };
        let (batch, ()) = join(relay.read(&next), come).await;
        assert_eq!(batch.unwrap().rows.len(), 1);
        server.crash();
        server.up("");
        let admin = Client::of(&server, "root").await;
        let left = "SELECT COUNT(*) FROM solid_engine_outbox";
        assert_eq!(admin.one::<u64>(left).await, 1);
    });
}

/// The certificate of a database on another machine is verified.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB, and openssl"]
fn the_certificate_of_a_server_on_another_machine_is_verified() {
    let server = started("tls");
    certificates::certificates(&server.dir);
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    let dir = server.dir.clone();
    let up = |certificate: Option<&str>, more: &str| {
        server.crash();
        let tls = certificate.map_or("--skip-ssl".into(), |name| {
            let dir = dir.display();
            format!("--ssl-cert={dir}/{name}.pem --ssl-key={dir}/server.key")
        });
        server.up(&format!(
            "--port={port} --bind-address=127.0.0.1 {tls} {more}"
        ));
    };
    let opening = |host: &str| {
        let url = format!("mariadb://relay:secret@{host}:{port}/app");
        let address = Address::read(&url, Some(&dir.join("ca.pem"))).unwrap();
        run(async {
            let mut session = Session::open(&address, Duration::from_secs(5)).await?;
            let next = Next {
                bytes: 8 << 20,
                payload: 8 << 20,
                ..first_mark(&session.look(&[5]).await?.control, &[]).1
            };
            session.take(9).await?;
            session.read(&next).await
        })
    };
    run(async {
        let (admin, _) = attached(&server).await;
        insert(&admin, 5).await;
        let large = "UPDATE solid_engine_outbox SET payload = REPEAT('x', 3000000)";
        admin.write(large).await;
        admin.write("ALTER USER relay REQUIRE SSL").await;
    });
    for more in ["", "--tls-version=TLSv1.2"] {
        up(Some("good"), more);
        let rows = opening("127.0.0.1").unwrap().rows;
        assert_eq!(rows[0].payload.as_deref(), Some(&[b'x'; 3_000_000][..]));
    }
    let another_name = "the certificate of the server is for another name";
    for (certificate, host, why) in [
        (Some("good"), "localhost", another_name),
        // Its common name is not one of its names.
        (Some("unnamed"), "127.0.0.1", another_name),
        (
            Some("expired"),
            "127.0.0.1",
            "the certificate of the server has expired",
        ),
        (
            Some("foreign"),
            "127.0.0.1",
            "the certificate of the server does not come from the authority of tls_ca",
        ),
        (
            None,
            "127.0.0.1",
            "the server does not encrypt its connections",
        ),
    ] {
        up(certificate, "");
        let refused = opening(host).unwrap_err();
        assert_eq!(
            refused,
            format!("connection: {why}"),
            "{certificate:?} {host}"
        );
    }
    let ca = dir.join("ca.pem");
    let refusal = |url: &str, authority: &Path| Address::read(url, Some(authority)).err().unwrap();
    let refused = refusal("mysql://relay@localhost/app?socket=%2Frun%2Fmysqld", &ca);
    assert!(refused.contains("with a name"), "{refused}");
    std::fs::write(dir.join("empty"), "").unwrap();
    for (file, why) in [
        ("empty", "it has no certificate"),
        ("ca.key", "it has no certificate"),
        ("missing", ""),
    ] {
        let refused = refusal("mysql://relay@db.example.com/app", &dir.join(file));
        let start = format!("tls_ca: {}: {why}", dir.join(file).display());
        assert!(refused.starts_with(&start), "{refused}");
    }
}
