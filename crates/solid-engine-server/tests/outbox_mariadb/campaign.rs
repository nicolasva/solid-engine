//! The server, MariaDB and the connection between them stop at any moment: see the campaigns of every database.
use crate::outbox_databases::campaign::Shop;
use crate::outbox_servers::lives;
use crate::program_common::alone;
use crate::site::*;
use solid_engine_outbox::mariadb::DECLARATION;
use std::thread::sleep;
use std::time::Duration;

const TABLES: [&str; 4] = [
    "orders",
    "solid_engine_outbox_source",
    "solid_engine_outbox",
    "solid_engine_outbox_log",
];

/// Takes these tables for itself: nobody else is in the middle of a transaction.
fn lock(app: &str, saved: &str) -> String {
    let locks = TABLES.map(|t| format!("app.{t} {app}, saved.{t} {saved}"));
    format!("SET autocommit = 0; LOCK TABLES {}", locks.join(", "))
}

/// Gives the content of the tables of a database to those of another one.
fn copied(from: &str, to: &str) -> String {
    let copy = |t| format!("DELETE FROM {to}.{t}; INSERT INTO {to}.{t} SELECT * FROM {from}.{t}");
    TABLES.map(copy).join("; ")
}

impl Shop for Site {
    const SHOP: &'static str = "app.orders";

    fn open_shop(&self) {
        let copies = TABLES.map(|t| format!("CREATE TABLE saved.{t} LIKE app.{t}"));
        self.sql(&format!(
            "CREATE TABLE orders (id BINARY(16) PRIMARY KEY, kind DOUBLE); CREATE DATABASE saved; {}",
            copies.join("; ")
        ));
    }

    fn attempt(&self, statements: &[&str]) -> Result<String, String> {
        self.try_sql(&statements.join("; "))
    }

    fn skip_some(&self) -> String {
        let table = Self::TABLE;
        format!("UPDATE {table} SET state = 4 WHERE state = 0 ORDER BY rand() LIMIT 2")
    }

    /// The database may be away, or refuse the transaction: its tables say what it has committed.
    fn transaction(&self, work: &str, pause: &str, end: &str) {
        let Ok(mut session) = self.administrator() else {
            return;
        };
        if session.run(&format!("BEGIN; {work}")).is_ok() {
            sleep(Duration::from_secs_f64(pause.parse().unwrap()));
            let _ = session.run(end);
        }
    }

    fn date(&self, ms: u64) -> String {
        format!("CAST('1970-01-01' AS DATETIME(6)) + INTERVAL {ms} * 1000 MICROSECOND")
    }

    fn back_up(&self) {
        let (lock, copied) = (lock("READ", "WRITE"), copied("app", "saved"));
        self.sql(&format!("{lock}; {copied}; COMMIT; UNLOCK TABLES"));
    }

    fn go_back(&self) -> Vec<u128> {
        let rows = |database| format!("SELECT id FROM {database}.solid_engine_outbox");
        let gone = format!("{} EXCEPT {}", rows("app"), rows("saved"));
        let (lock, copied) = (lock("WRITE", "READ"), copied("saved", "app"));
        let gone = self.sql(&format!(
            "{lock}; {gone}; {copied}; {DECLARATION}; COMMIT; UNLOCK TABLES"
        ));
        gone.lines().map(number).collect()
    }
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn every_row_is_accounted_for_whatever_stops() {
    let _alone = alone();
    lives::whatever_stops::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn every_row_is_accounted_for_whatever_comes_back() {
    let _alone = alone();
    lives::whatever_comes_back::<Site>();
}
