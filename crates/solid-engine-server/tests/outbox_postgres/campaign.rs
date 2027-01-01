//! The server, PostgreSQL and the connection between them stop at any moment: see the campaigns of every database.
use crate::outbox_databases::campaign::Shop;
use crate::outbox_servers::lives;
use crate::program_common::alone;
use crate::site::*;
use solid_engine_outbox::postgres::DECLARATION;

const TABLES: [&str; 4] = [
    "orders",
    "solid_engine_outbox_source",
    "solid_engine_outbox",
    "solid_engine_outbox_log",
];

impl Shop for Site {
    const SHOP: &'static str = "app.orders";

    fn open_shop(&self) {
        self.sql("CREATE TABLE app.orders (id uuid PRIMARY KEY, kind float8)");
    }

    fn attempt(&self, statements: &[&str]) -> Result<String, String> {
        let parts = statements.iter().flat_map(|s| ["-c", s]);
        self.0.psql(&parts.collect::<Vec<_>>())
    }

    /// The database does not count the seconds, since its clock can jump. It may be away: its tables say what it has committed.
    fn transaction(&self, work: &str, pause: &str, end: &str) {
        let (work, pause) = (format!("BEGIN; {work}"), format!("\\! sleep {pause}"));
        let _ = self.attempt(&[&work, &pause, end]);
    }

    fn date(&self, ms: u64) -> String {
        format!("to_timestamp({ms} / 1000.0)")
    }

    fn back_up(&self) {
        let save = TABLES.map(|t| format!("CREATE TABLE saved.{t} AS TABLE app.{t}"));
        self.sql(&format!(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; DROP SCHEMA IF EXISTS saved CASCADE; CREATE SCHEMA saved; {}; COMMIT",
            save.join("; ")
        ));
    }

    fn go_back(&self) -> Vec<u128> {
        let tables = TABLES.map(|t| format!("app.{t}")).join(", ");
        let rows = |schema| format!("SELECT id FROM {schema}.solid_engine_outbox");
        let gone = format!("{} EXCEPT {}", rows("app"), rows("saved"));
        let back = TABLES.map(|t| format!("INSERT INTO app.{t} SELECT * FROM saved.{t}"));
        let gone = self.sql(&format!(
            "BEGIN; LOCK TABLE {tables}; {gone}; TRUNCATE {tables}; {}; SET search_path = app; {DECLARATION}; COMMIT",
            back.join("; ")
        ));
        gone.lines().map(number).collect()
    }
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_row_is_accounted_for_whatever_stops() {
    let _alone = alone();
    lives::whatever_stops::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_row_is_accounted_for_whatever_comes_back() {
    let _alone = alone();
    lives::whatever_comes_back::<Site>();
}
