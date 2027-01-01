//! The program with a source in a SQLite file: its commands, its relays, and what stops them.
//!
//! `cargo test -p solid-engine-server --features outbox-sqlite --test outbox_sqlite`
//!
//! `OUTBOX_LIVES=<number>` and `OUTBOX_SEED=<number>` ask for a longer campaign.
mod campaign;
mod documentation;
#[path = "../full_disk/mod.rs"]
mod full_disk;
mod limits;
#[path = "../outbox_databases/mod.rs"]
mod outbox_databases;
#[path = "../program_common/mod.rs"]
mod program_common;
#[path = "../../../solid-engine-core/tests/outbox_reference/random.rs"]
mod random;
mod restores;
mod site;

use program_common::{alone, finish};
use site::*;
use solid_engine_core::config::Config;
use solid_engine_core::{now_ms, JobState};
use solid_engine_outbox::settings::Settings;
use solid_engine_protocol::{Request, Response};
use std::sync::Arc;
use std::time::{Duration, Instant};

const ROW: &str = "channel, payload";

/// The application commits this row.
fn insert(site: &Site, channel: &str, payload: &str) {
    site.insert(ROW, &format!("VALUES ('{channel}', {})", bytes(payload)));
}

#[test]
fn a_source_is_attached_served_and_released() {
    let _alone = alone();
    let site = Site::new("life");
    let source = site.control("source_id");
    let start_without = || site.start(&mut site.program(ENGINE, ""));

    // A direct client has a job in a channel of the source: it would look like one of its jobs.
    let server = start_without();
    push(&mut server.client(), MAILS, 1);
    server.stop();
    let why_not_idle = "its channels still have jobs in this engine, held: 0, not ended: 1";
    site.refused(ENGINE, &["--attach"], why_not_idle);
    let server = start_without();
    assert_eq!(run(&mut server.client(), MAILS), "direct");
    server.stop();

    // A command first says what it would do.
    let before = site.everything(ENGINE);
    let asked = site.says(&["--attach"]);
    for part in [
        "can be attached to this engine",
        "UPDATE solid_engine_outbox_source SET state = 3, link = randomblob(16)",
        "Nothing has been changed",
        &format!("add: --confirm {source}\n"),
    ] {
        assert!(asked.contains(part), "{asked}");
    }
    assert!(!asked.contains("Warning"), "{asked}");
    assert!(site.everything(ENGINE) == before);
    let other = format!("the identity of this source is {source}");
    site.refused(ENGINE, &["--attach", "--confirm", "x"], &other);
    site.refused(ENGINE, &["--release"], "this engine has never had it");
    let nothing = "no source is attached to this directory, see --outbox <name> --attach";
    site.does_not_start(ENGINE, ORDERS, nothing);
    site.confirmed("--attach");
    let already = "it is already attached to this engine";
    site.refused(ENGINE, &["--attach", "--confirm", &source], already);
    site.does_not_start(ENGINE, "", &format!("the source {source} is not released"));

    let server = site.serve();
    server.opens();
    let mut client = server.client();
    insert(&site, "mails", "confidential");
    insert(&site, "bills", "a bill");
    // An application gives a transaction up, and another one stops in the middle of its own one.
    let (works, connection) = site.connect();
    let row = "INSERT INTO solid_engine_outbox (channel, payload) VALUES ('mails', x'00')";
    let never = format!("BEGIN IMMEDIATE; {row}; ROLLBACK; BEGIN IMMEDIATE; {row}");
    connection.execute_batch(&never).unwrap();
    drop(connection);
    drop(works);
    assert_eq!(run(&mut client, MAILS), "confidential");
    assert_eq!(run(&mut client, BILLS), "a bill");
    // Its worker gives this one up: the row says so.
    insert(&site, "mails", "dead");
    let job = claim(&mut client, MAILS, 40_000).unwrap();
    give_up(&mut client, &job);
    settled(&site);
    assert_eq!(site.states(), "1 1 6");
    assert!(claim(&mut client, MAILS, 100).is_none());
    let refused = push(&mut client, BILLS, 2);
    assert!(matches!(refused, Response::Error(_)), "{refused:?}");
    let pushed = push(&mut client, DIRECT, 3);
    assert!(matches!(pushed, Response::Push(_)), "{pushed:?}");
    let (code, text) = site.command(ENGINE, &[]);
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("is locked by another process"), "{text}");
    let printed = server.stop();
    assert_eq!(printed.matches("source orders").count(), 1, "{printed}");

    let shown = site.says(&[]);
    for part in [
        &format!("attached to the engine {}", site.control("engine_id")),
        ", delivered: 2, dead: 1\n",
        "jobs held: 0, not ended: 0, dead: 1\n",
        "both sides have the same history",
    ] {
        assert!(shown.contains(part), "{part}: {shown}");
    }
    site.confirmed("--release");
    site.refused(ENGINE, &["--release"], "it is already released");
    let why = "the source orders is not attached to this engine, see --outbox orders --attach";
    site.does_not_start(ENGINE, ORDERS, why);

    // What the application commits meanwhile waits for the next engine.
    insert(&site, "bills", "later");
    let server = start_without();
    assert_eq!(run(&mut server.client(), DIRECT), "direct");
    server.stop();
    site.confirmed("--attach");
    let server = site.serve();
    assert_eq!(run(&mut server.client(), BILLS), "later");
    settled(&site);
    server.stop();
    site.confirmed("--release");
    let remove = ["--outbox", "--remove-marker", "--confirm"];
    let mut remover = site.program(ENGINE, "");
    let (code, text) = finish(remover.args(remove).arg(site.data(ENGINE)));
    assert_eq!(code, Some(0), "{text}");
    let server = start_without();
    let job = server.client().call(&Request::GetJob { job_id: 3 });
    assert!(matches!(job, Ok(Response::Job(v)) if v.state == JobState::Completed));
    server.stop();
    let log = "SELECT action FROM solid_engine_outbox_log ORDER BY rowid";
    assert_eq!(site.sql(log), "attach\nrelease\nattach\nrelease");
}

/// The rows that no job can carry are blocked with a reason, and the dates are those of the rows.
#[test]
fn a_row_is_blocked_for_a_reason_or_runs_at_its_date() {
    let _alone = alone();
    let site = Site::attached("rows");
    let limits = format!("[limits]\nmax_payload_bytes = 1000\n{ORDERS}");
    let server = site.start(&mut site.program(ENGINE, &limits));
    let mut client = server.client();
    push(&mut client, DIRECT, 0xF);
    let (f, now) = (now_ms() + 700, now_ms() * 1000);
    let id = |n: u32| format!("x'{n:032x}'");
    let rows = [
        (id(1), "mails", "a", i64::MIN),
        (id(0xF), "mails", "b", now as i64),
        (id(2), "letters", "c", now as i64),
        (id(3), "mails", &"d".repeat(1001), now as i64),
        (id(4), "mails", "e", now as i64 + 3_600_000_000),
        (id(5), "mails", "f", f as i64 * 1000),
    ];
    let rows = rows.map(|(id, channel, payload, date)| {
        format!("({id}, '{channel}', {}, {date})", bytes(payload))
    });
    site.insert(
        "id, channel, payload, run_at",
        &format!("VALUES {}", rows.join(", ")),
    );
    assert_eq!(run(&mut client, MAILS), "a");
    assert!(now_ms() < f);
    assert_eq!(run(&mut client, MAILS), "f");
    assert!(now_ms() >= f);
    // Refused: identifier already used, unknown channel, payload too large. The date of `e` is too far: it waits in its table.
    let states = "1 2:3 2:4 2:2 0 1";
    wait(states, || site.states() == states);
    assert_eq!(run(&mut client, DIRECT), "direct");
    server.stop();
}

#[test]
fn a_copy_of_the_directory_never_shares_the_source() {
    let _alone = alone();
    let site = Site::attached("copy");
    let original = site.serve();
    original.opens();
    site.copy(ENGINE, "copy");
    let second = site.start(&mut site.program("copy", ORDERS));
    let busy = "another session has the lock of this source";
    second.says(&format!("{busy}. Trying again"));
    insert(&site, "mails", "first");
    assert_eq!(run(&mut original.client(), MAILS), "first");
    push(&mut second.client(), DIRECT, 1);
    assert_eq!(run(&mut second.client(), DIRECT), "direct");
    settled(&site);
    // Even suspended, the process of the original keeps its lock.
    original.signal("-STOP");
    std::thread::sleep(Duration::from_secs(1));
    let printed = second.printed.lock().unwrap().clone();
    assert!(!printed.contains("open\n"), "{printed}");
    original.signal("-CONT");
    // It goes away, and the copy gets the lock.
    drop(original);
    let tables = site.tables();
    second.says("its link is not one of this engine, or not at its place");
    let closed = "It requires a reconciliation, and none of its jobs starts before";
    assert!(second.stop().contains(closed));
    assert_eq!(site.tables(), tables);
    let original = site.serve();
    insert(&site, "mails", "second");
    assert_eq!(run(&mut original.client(), MAILS), "second");
    settled(&site);
    site.refused("copy", &["--release"], busy);
    original.stop();

    // Nothing tells a copy of this very moment from the original. The first one that writes in the source has it, and the other one has lost it.
    site.copy(ENGINE, "twin");
    let twin = site.start(&mut site.program("twin", ORDERS));
    insert(&site, "mails", "third");
    assert_eq!(run(&mut twin.client(), MAILS), "third");
    settled(&site);
    twin.stop();
    let original = site.serve();
    original.says("its link is not one of this engine, or not at its place");
    assert!(claim(&mut original.client(), MAILS, 100).is_none());
    original.stop();
    for directory in [ENGINE, "copy"] {
        for action in ["--attach", "--release"] {
            site.refused(directory, &[action], "it requires a reconciliation");
        }
    }
}

/// Like a test environment that has the file of the real application.
#[test]
fn another_engine_changes_nothing_in_the_source() {
    let _alone = alone();
    let site = Site::attached("other");
    let engine = site.control("engine_id");
    site.start(&mut site.program("test", "")).stop();
    site.does_not_start("test", ORDERS, "no source is attached to this directory");
    let owner = format!("it belongs to the engine {engine}");
    let source = site.control("source_id");
    site.refused("test", &["--attach", "--confirm", &source], &owner);
    let release = ["--release", "--confirm", &source];
    site.refused("test", &release, "this engine has never had it");
    // The same file a second time, by another name, for the engine that has it.
    std::os::unix::fs::symlink(site.path(), site.data("alias.sqlite3")).unwrap();
    let again = ORDERS.split_once("[[").unwrap().1;
    let again = again
        .replace("orders", "again")
        .replace(FILE, "alias.sqlite3");
    let again = again.replace("mails = 5, bills = 6", "letters = 7");
    let twice = format!("{ORDERS}[[{again}");
    let why = "the source again is not attached to this engine";
    site.does_not_start(ENGINE, &twice, why);
    let mut attach = site.program(ENGINE, &twice);
    let (code, text) = finish(attach.args(["--outbox", "again", "--attach"]));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("it is already attached"), "{text}");
}

/// Its owner gives the source to a second engine, then back to the first one, whose file says less than the source now.
#[test]
fn a_source_goes_to_another_engine_and_comes_back() {
    let _alone = alone();
    let site = Site::attached("moves");
    let second = "second";
    site.start(&mut site.program(second, "")).stop();
    let source = site.control("source_id");
    let confirmed = |directory: &str, action: &str| {
        let (code, text) = site.command(directory, &[action, "--confirm", &source]);
        assert_eq!(code, Some(0), "{text}");
    };
    let moves = [(ENGINE, second), (second, ENGINE), (ENGINE, second)];
    for (round, (own, next)) in moves.into_iter().enumerate() {
        let (from, to) = (round * 20 + 1, round * 20 + 20);
        site.insert_numbers(from, to);
        let server = site.start(&mut site.program(own, ORDERS));
        assert_eq!(server.runs(&site), numbers(from, to));
        server.stop();
        let owner = format!("it belongs to the engine {}", site.control("engine_id"));
        site.refused(next, &["--attach"], &owner);
        confirmed(own, "--release");
        confirmed(next, "--attach");
    }
}

/// The source does not have the state that its engine knows. Neither a relay nor an ordinary command goes on.
#[test]
fn a_side_that_was_restored_is_refused() {
    let _alone = alone();
    let site = Site::attached("restored");
    let server = site.serve();
    site.insert_numbers(1, 1);
    assert_eq!(server.runs(&site), numbers(1, 1));
    server.stop();
    let control = "solid_engine_outbox_source";
    let columns = "state, engine_id, link, marks, last_mark, last_count, finished";
    let already = "it is already attached to this engine";
    let declared = "a restore was declared in the source";
    let link = "its link is not one of this engine, or not at its place";
    let elsewhere = "it belongs to the engine 00000000-0000-0000-0000-000000000001";
    for (change, attach, release) in [
        ("link = randomblob(16)", already, link),
        ("marks = marks + 1", already, link),
        (
            "last_count = 2",
            already,
            "its last mark had 2 rows, and 1 are left",
        ),
        ("state = 3", declared, declared),
        (
            "engine_id = x'00000000000000000000000000000001'",
            elsewhere,
            elsewhere,
        ),
        (
            "state = 2, engine_id = NULL",
            "the source was restored",
            "it is not attached to any engine",
        ),
    ] {
        site.sql(&format!(
            "CREATE TABLE saved AS SELECT * FROM {control}; UPDATE {control} SET {change}"
        ));
        site.refused(ENGINE, &["--attach"], attach);
        site.refused(ENGINE, &["--release"], release);
        assert!(site.says(&[]).contains(release), "{change}");
        let back = format!("UPDATE {control} SET ({columns}) = (SELECT {columns} FROM saved)");
        site.sql(&format!("{back}; DROP TABLE saved"));
    }
    site.confirmed("--release");
}

/// Its owner gives a source back once all its jobs have ended.
#[test]
fn a_release_waits_for_the_end_of_the_jobs() {
    let _alone = alone();
    let site = Site::attached("jobs");
    let server = site.serve_until_quiet(ORDERS);
    site.hold_the_next_row(server, 1, drop);
    let why = "its channels still have jobs in this engine, held: 1, not ended: 0";
    site.refused(ENGINE, &["--release"], why);
    // The next marks are far away: the row does not say that its worker gives the job up.
    let slow = ORDERS.replace("checkpoint_ms = 100", "checkpoint_ms = 60000");
    site.serve_until_quiet(&slow).stop();
    site.refused(ENGINE, &["--release"], "held: 0, not ended: 1");
    let server = site.serve_until_quiet(&slow);
    let mut client = server.client();
    let job = claim(&mut client, MAILS, 40_000).unwrap();
    give_up(&mut client, &job);
    server.stop();
    assert_eq!(site.states(), "1");
    site.confirmed("--release");
    assert_eq!(site.states(), "6");
    assert_eq!(site.control("finished = marks"), "1");
}

/// The file is not there yet, then another one takes its place while the relay works: it stops at once, and the new one is verified.
#[test]
fn the_file_can_be_away_or_replaced() {
    let _alone = alone();
    let site = Site::attached("away");
    let away = site.data("away.sqlite3");
    std::fs::rename(site.path(), &away).unwrap();
    let server = site.serve();
    server.says("its file: entity not found. Trying again");
    // The other channels do not wait for it, nor does the stop.
    let mut client = server.client();
    push(&mut client, DIRECT, 1);
    assert_eq!(run(&mut client, DIRECT), "direct");
    let began = Instant::now();
    server.stop();
    assert!(began.elapsed() < Duration::from_secs(5));
    assert!(!site.path().exists());
    let server = site.serve();
    server.says("its file: ");
    std::fs::rename(&away, site.path()).unwrap();
    site.insert_numbers(1, 3);
    assert_eq!(server.runs(&site), numbers(1, 3));
    // An older one takes its place.
    site.take(Backup::Vacuum);
    site.insert_numbers(4, 6);
    assert_eq!(server.runs(&site), numbers(4, 6));
    site.restore(Backup::Vacuum);
    site.insert_numbers(7, 7);
    server.says("its link is not one of this engine, or not at its place");
    assert!(claim(&mut server.client(), MAILS, 300).is_none());
    assert_eq!(site.states(), "1 1 1 0");
    server.stop();
}

/// Somebody has the file for longer than the relay waits. The other sources and the other channels go on, and the server stops at once.
#[test]
fn a_busy_file_holds_nothing_else_back() {
    let _alone = alone();
    let site = Site::attached("busy");
    create(
        &site.data("shop.sqlite3"),
        include_str!("../../../solid-engine-outbox/sql/sqlite.sql"),
    );
    let shop = connect(&site.data("shop.sqlite3"));
    let section = ORDERS.split_once("[[").unwrap().1.replace("orders", "shop");
    let section = section.replace(FILE, "shop.sqlite3");
    let section = section.replace("mails = 5, bills = 6", "parcels = 7");
    let both = format!("{ORDERS}[[{section}");
    let source = run_sql(&shop, "SELECT source_id FROM solid_engine_outbox_source").unwrap();
    let mut attach = site.program(ENGINE, &both);
    attach.args(["--outbox", "shop", "--attach", "--confirm", &source]);
    let (code, text) = finish(&mut attach);
    assert_eq!(code, Some(0), "{text}");

    let server = site.start(&mut site.program(ENGINE, &both));
    server.opens();
    let (works, connection) = site.connect();
    site.insert_numbers(1, 5);
    connection.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut client = server.client();
    let parcels = |from: usize, to: usize, client: &mut Worker| {
        for n in from..to {
            let parcel = format!("parcel {n}");
            let row = "INSERT INTO solid_engine_outbox (channel, payload) VALUES";
            let row = format!("{row} ('parcels', {})", bytes(&parcel));
            shop.execute_batch(&row).unwrap();
            assert_eq!(run(client, 7), parcel);
        }
    };
    parcels(0, 50, &mut client);
    push(&mut client, DIRECT, 1);
    assert_eq!(run(&mut client, DIRECT), "direct");
    // The first line that comes after ten seconds.
    wait("a line", || {
        let printed = server.printed.lock().unwrap();
        printed.contains("SQLite 5). Trying again")
    });
    parcels(50, 60, &mut client);
    let began = Instant::now();
    let printed = server.stop();
    assert!(began.elapsed() < Duration::from_secs(5));
    assert_eq!(printed.matches("source shop").count(), 1, "{printed}");
    connection.execute_batch("ROLLBACK").unwrap();
    drop(works);
    let server = site.start(&mut site.program(ENGINE, &both));
    let mut ran = server.runs(&site);
    ran.dedup();
    assert_eq!(ran, numbers(1, 5));
    // The tables of one of them go away.
    shop.execute_batch("ALTER TABLE solid_engine_outbox RENAME TO hidden")
        .unwrap();
    wait("a broken source", || {
        let printed = server.printed.lock().unwrap();
        printed
            .lines()
            .filter(|l| l.starts_with("source shop: "))
            .count()
            > 1
    });
    site.insert_numbers(6, 9);
    assert_eq!(run_all(&mut server.client(), MAILS, 4), numbers(6, 9));
    shop.execute_batch("ALTER TABLE hidden RENAME TO solid_engine_outbox")
        .unwrap();
    parcels(60, 62, &mut server.client());
    let printed = server.stop();
    assert_eq!(printed.matches("source orders").count(), 1, "{printed}");
}

/// The rows whose jobs have ended go away after their time. Nothing else does, and the server goes on.
#[test]
fn the_old_rows_go_away_while_the_server_works() {
    let _alone = alone();
    let site = Site::attached("old");
    let keep = "poll_ms = 10\nkeep_delivered = \"2s\"\nrestore_horizon = \"1s\"";
    let section = ORDERS.replace("poll_ms = 10", keep);
    let server = site.start(&mut site.program(ENGINE, &section));
    site.insert_numbers(1, 40);
    assert_eq!(server.runs(&site), numbers(1, 40));
    // This one has not ended.
    site.insert_numbers(41, 41);
    let job = claim(&mut server.client(), MAILS, 40_000).unwrap();
    let left = "SELECT CAST(payload AS TEXT) FROM solid_engine_outbox ORDER BY payload";
    wait("the end of the old rows", || site.sql(left) == "row 041");
    ack(&mut server.client(), &job);
    // The last mark that has rows always keeps them.
    settled(&site);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(site.sql(left), "row 041");
    site.insert_numbers(42, 60);
    assert_eq!(server.runs(&site), numbers(42, 60));
    server.stop();
    assert!(site.says(&[]).contains("both sides have the same history"));
}

/// The process of a server can go on after its stop: nobody uses its engine any more, and another server can have the source.
#[test]
fn a_relay_ends_with_its_server() {
    let _alone = alone();
    let site = Site::attached("process");
    site.program(ENGINE, ORDERS);
    let text = std::fs::read_to_string(site.data("engine.toml")).unwrap();
    for _ in 0..2 {
        let before = site.control("marks");
        let config = Config::from_toml_with_sources(&text).unwrap();
        let settings = Settings::read(&text).unwrap();
        let server = solid_engine_server::Server::start_with_sources(config, settings).unwrap();
        wait("the mark of an opening", || site.control("marks") != before);
        let engine = server.engine().clone();
        server.shutdown();
        assert_eq!(Arc::strong_count(&engine), 1);
    }
}

#[test]
fn what_is_wrong_is_said() {
    let _alone = alone();
    let site = Site::attached("wrong");
    let tables = "the three tables of the outbox are not in this file";
    create(&site.data("empty.sqlite3"), "CREATE TABLE other (x)");
    connect(&site.data("delete.sqlite3"))
        .execute_batch("CREATE TABLE other (x)")
        .unwrap();
    std::fs::write(site.data("text.sqlite3"), "not a database".repeat(100)).unwrap();
    std::fs::create_dir(site.data("directory.sqlite3")).unwrap();
    for (file, why) in [
        ("empty", tables),
        (
            "delete",
            "its journal mode is not WAL: PRAGMA journal_mode = WAL",
        ),
        ("text", "(SQLite 26)"),
        ("directory", "(SQLite "),
        ("nowhere", "its file: entity not found"),
    ] {
        let section = ORDERS.replace(FILE, &format!("{file}.sqlite3"));
        let server = site.start(&mut site.program(ENGINE, &section));
        wait(why, || server.printed.lock().unwrap().contains(why));
        server.stop();
        let mut command = site.program(ENGINE, &section);
        let (code, text) = finish(command.args(["--outbox", "orders"]));
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains(why), "{why}: {text}");
    }
    // The server never creates a file.
    assert!(!site.data("nowhere.sqlite3").exists());
    let file = format!("path = \"{}\"", site.path().display());
    let mut program = site.program(ENGINE, ORDERS);
    let toml = site.data("engine.toml");
    let text = std::fs::read_to_string(&toml).unwrap();
    std::fs::write(&toml, text.replace(&file, "path = \"app/app.sqlite3\"")).unwrap();
    let (code, text) = finish(&mut program);
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("path"), "{text}");
}

/// This server only has the connector of SQLite.
#[test]
#[cfg(not(feature = "outbox-postgres"))]
fn another_database_is_refused() {
    let _alone = alone();
    let site = Site::attached("option");
    let other = "kind = \"postgresql\"\nurl_env = \"ORDERS_URL\"\nschema = \"app\"";
    let own = "kind = \"sqlite\"\npath = \"app/app.sqlite3\"";
    let section = ORDERS.replace(own, other);
    let why = "this server was compiled without the option outbox-postgres";
    site.does_not_start(ENGINE, &section, why);
}
