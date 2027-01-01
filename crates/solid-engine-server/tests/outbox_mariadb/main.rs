//! The program with a source in a real MariaDB: its commands, its relays, and what stops them.
//!
//! `OUTBOX_MARIADB=<directory where it is installed> cargo test -p solid-engine-server --features outbox-mariadb --test outbox_mariadb -- --ignored`
//!
//! `OUTBOX_LIVES=<number>` and `OUTBOX_SEED=<number>` ask for a longer campaign, `OUTBOX_BINARY_LOG=1` for a server that has a binary log.
mod campaign;
#[path = "../../../solid-engine-outbox/tests/certificates/mod.rs"]
mod certificates;
mod documentation;
#[path = "../full_disk/mod.rs"]
mod full_disk;
mod limits;
#[path = "../../../solid-engine-outbox/tests/mariadb_server/mod.rs"]
mod mariadb_server;
#[path = "../outbox_databases/mod.rs"]
mod outbox_databases;
#[path = "../outbox_engines/mod.rs"]
mod outbox_engines;
#[path = "../outbox_servers/mod.rs"]
mod outbox_servers;
#[path = "../program_common/mod.rs"]
mod program_common;
#[path = "../../../solid-engine-core/tests/outbox_reference/random.rs"]
mod random;
mod restores;
mod site;

use outbox_databases::commands;
use outbox_servers::proxy::{interruptions, Fault};
use outbox_servers::Host;
use program_common::{alone, finish};
use site::*;
use solid_engine_core::config::Config;
use solid_engine_core::{now_ms, JobState};
use solid_engine_outbox::settings::Settings;
use solid_engine_protocol::{Request, Response};
use std::sync::Arc;
use std::time::{Duration, Instant};

const ROW: &str = "channel, payload";
/// A row of an application, whose session is in its own database.
const INSERT: &str = "INSERT INTO solid_engine_outbox (channel, payload) VALUES";

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_source_is_attached_served_and_released() {
    let _alone = alone();
    let site = Site::new("life");
    let source = site.control("source_id");
    let start_without = || site.start(&mut site.program(ENGINE, ""));

    // A direct client has a job in a channel of the source: it would look like one of its jobs.
    let server = start_without();
    let pushed = push(&mut server.client(), MAILS, 1);
    assert!(matches!(pushed, Response::Push(o) if !o.duplicate));
    server.stop();
    let why_not_idle = "its channels still have jobs in this engine, held: 0, not ended: 1";
    site.refused(ENGINE, &["--attach"], why_not_idle);
    let server = start_without();
    assert_eq!(run(&mut server.client(), MAILS), "direct");
    server.stop();

    // A command first says what it would do.
    let before = site.everything(ENGINE);
    let shown = site.says(&[]);
    let sides = "its database: new, last mark: 0, all jobs ended up to: 0\nthis engine: no file";
    assert!(shown.contains(sides), "{shown}");
    let asked = site.says(&["--attach"]);
    for part in [
        "can be attached to this engine",
        "If this database was restored from a backup",
        "Nothing has been changed",
        &format!("add: --confirm {source}\n"),
    ] {
        assert!(asked.contains(part), "{asked}");
    }
    assert!(!asked.contains("Warning"), "{asked}");
    assert!(site.everything(ENGINE) == before);
    let (code, text) = finish(site.program(ENGINE, ORDERS).args(["--outbox", "order"]));
    assert_eq!(code, Some(2), "{text}");
    let unknown = "--outbox order: the configuration has no source of this name";
    assert!(text.contains(unknown), "{text}");
    let other = format!("the identity of this source is {source}");
    site.refused(ENGINE, &["--attach", "--confirm", "x"], &other);
    site.refused(ENGINE, &["--release"], "this engine has never had it");
    let nothing = "no source is attached to this directory, see --outbox <name> --attach";
    site.does_not_start(ENGINE, ORDERS, nothing);

    let said = site.confirmed("--attach");
    assert!(said.contains("is attached to this engine"), "{said}");
    let already = "it is already attached to this engine";
    site.refused(ENGINE, &["--attach", "--confirm", &source], already);
    // From now on, the engine only starts with its source, as it was attached.
    site.does_not_start(ENGINE, "", &format!("the source {source} is not released"));
    for channels in ["bills = 7", "bills = 6, more = 7"] {
        let section = ORDERS.replace("bills = 6", channels);
        let why = "the source orders was attached with other channels";
        site.does_not_start(ENGINE, &section, why);
    }
    site.does_not_start(ENGINE, &ORDERS.replace("6 }", "x }"), "invalid config");

    let server = site.serve();
    server.opens();
    let mut client = server.client();
    site.insert(ROW, "VALUES ('mails', 'confidential'), ('bills', 'a bill')");
    let mut application = Session::open(&site, "application").unwrap();
    // It gives a transaction up. Then its machine stops right after a commit, and right before another one.
    let all = format!(
        "BEGIN; {INSERT} ('mails', 'never'); ROLLBACK; BEGIN; {INSERT} ('mails', 'committed'); COMMIT; BEGIN; {INSERT} ('mails', 'never')"
    );
    application.run(&all).unwrap();
    drop(application);
    assert_eq!(
        run_all(&mut client, MAILS, 2),
        ["committed", "confidential"]
    );
    assert_eq!(run(&mut client, BILLS), "a bill");
    // Its worker gives this one up: the row says so.
    site.insert(ROW, "VALUES ('mails', 'dead')");
    let job = claim(&mut client, MAILS, 40_000).unwrap();
    give_up(&mut client, &job);
    settled(&site);
    assert_eq!(site.states(), "1 1 1 6");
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
        ", delivered: 3, dead: 1\n",
        "jobs held: 0, not ended: 0, dead: 1\n",
        "both sides have the same history",
    ] {
        assert!(shown.contains(part), "{part}: {shown}");
    }
    let before = site.everything(ENGINE);
    let asked = site.says(&["--release"]);
    assert!(asked.contains(&format!("add: --confirm {source}\n")));
    assert!(site.everything(ENGINE) == before);
    let said = site.confirmed("--release");
    assert!(said.contains("is released"), "{said}");
    site.refused(ENGINE, &["--release"], "it is already released");
    let why = "the source orders is not attached to this engine, see --outbox orders --attach";
    site.does_not_start(ENGINE, ORDERS, why);

    // What the application commits meanwhile waits for the next engine. The channels can change now.
    site.insert(ROW, "VALUES ('bills', 'later')");
    let moved = ORDERS.replace("bills = 6", "bills = 7");
    let attach = |code: i32, why: &str| {
        let arguments = ["--outbox", "orders", "--attach", "--confirm", &source];
        let (found, text) = finish(site.program(ENGINE, &moved).args(arguments));
        assert_eq!(found, Some(code), "{text}");
        assert!(text.contains(why), "{text}");
    };
    let server = start_without();
    assert_eq!(run(&mut server.client(), DIRECT), "direct");
    let pushed = push(&mut server.client(), 7, 5);
    assert!(matches!(pushed, Response::Push(_)), "{pushed:?}");
    server.stop();
    attach(2, why_not_idle);
    let server = start_without();
    assert_eq!(run(&mut server.client(), 7), "direct");
    server.stop();
    attach(0, "is attached to this engine");
    attach(2, already);
    let server = site.start(&mut site.program(ENGINE, &moved));
    assert_eq!(run(&mut server.client(), 7), "later");
    let pushed = push(&mut server.client(), BILLS, 4);
    assert!(matches!(pushed, Response::Push(_)), "{pushed:?}");
    settled(&site);
    server.stop();
    site.confirmed("--release");
    let data = site.data(ENGINE);
    let remove = ["--outbox", "--remove-marker", "--confirm"];
    let (code, text) = finish(site.program(ENGINE, "").args(remove).arg(&data));
    assert_eq!(code, Some(0), "{text}");
    let server = start_without();
    let job = server.client().call(&Request::GetJob { job_id: 3 });
    assert!(matches!(job, Ok(Response::Job(v)) if v.state == JobState::Completed));
    server.stop();
    let log = "SELECT action FROM solid_engine_outbox_log ORDER BY entry";
    assert_eq!(site.sql(log), "attach\nrelease\nattach\nrelease");
}

/// The rows that no job can carry are blocked with a reason, and the dates are those of the rows.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_row_is_blocked_for_a_reason_or_runs_at_its_date() {
    let _alone = alone();
    let site = Site::attached("rows");
    let limits = format!("[limits]\nmax_payload_bytes = 1000\n{ORDERS}");
    let server = site.start(&mut site.program(ENGINE, &limits));
    let mut client = server.client();
    push(&mut client, DIRECT, 0xF);
    let taken = "(X'0000000000000000000000000000000f', 'mails', 'b')";
    site.insert("id, channel, payload", &format!("VALUES {taken}"));
    site.insert(
        "channel, payload, run_at",
        "VALUES ('mails', 'a', '1970-01-01'), ('letters', 'c', UTC_TIMESTAMP(6)), ('mails', repeat('d', 1001), UTC_TIMESTAMP(6)),
         ('mails', 'e', UTC_TIMESTAMP(6) + INTERVAL 1 HOUR), ('mails', 'f', UTC_TIMESTAMP(6) + INTERVAL 700000 MICROSECOND)",
    );
    assert_eq!(run(&mut client, MAILS), "a");
    let date = "ceil(TIMESTAMPDIFF(MICROSECOND, '1970-01-01', run_at) / 1000)";
    let date = format!("SELECT {date} FROM solid_engine_outbox WHERE payload = 'f'");
    let date: u64 = site.sql(&date).parse().unwrap();
    assert!(now_ms() < date);
    assert_eq!(run(&mut client, MAILS), "f");
    assert!(now_ms() >= date);
    // Refused: identifier already used, unknown channel, payload too large. The date of `e` is too far: it waits in its table.
    let states = "1 2:3 2:4 2:2 0 1";
    wait(states, || site.states() == states);
    assert_eq!(run(&mut client, DIRECT), "direct");
    server.stop();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_copy_of_the_directory_never_shares_the_source() {
    let _alone = alone();
    let site = Site::attached("copy");
    let original = site.serve();
    original.opens();
    let engine = site.control("engine_id");
    site.copy(ENGINE, "copy");
    let second = site.start(&mut site.program("copy", ORDERS));
    let busy = "opening: another session has the lock of this source, which belongs to the engine";
    second.says(&format!("{busy} {engine}. Trying again"));
    site.insert(ROW, "VALUES ('mails', 'first')");
    assert_eq!(run(&mut original.client(), MAILS), "first");
    push(&mut second.client(), DIRECT, 1);
    assert_eq!(run(&mut second.client(), DIRECT), "direct");
    settled(&site);

    // The original is suspended for longer than its session, and the copy gets the lock.
    let tables = site.tables();
    original.signal("-STOP");
    site.disconnect();
    second.says("its link is not one of this engine, or not at its place");
    let closed = "It requires a reconciliation, and none of its jobs starts before";
    let printed = second.stop();
    let mut lines = printed.lines().filter(|l| l.contains("not at its place"));
    // It does not try again.
    assert!(lines.next().unwrap().ends_with(closed), "{printed}");
    assert_eq!(site.tables(), tables);
    original.signal("-CONT");
    site.insert(ROW, "VALUES ('mails', 'second')");
    assert_eq!(run(&mut original.client(), MAILS), "second");
    settled(&site);
    // The copy says it for ever.
    let second = site.start(&mut site.program("copy", ORDERS));
    second.says(closed);
    assert!(claim(&mut second.client(), MAILS, 100).is_none());
    second.stop();
    site.refused("copy", &["--release"], &busy[9..]);

    // Nothing tells a copy of this very moment from the original. The first one that writes in the source has it, and the other one has lost it.
    site.copy(ENGINE, "twin");
    original.signal("-STOP");
    site.disconnect();
    let twin = site.start(&mut site.program("twin", ORDERS));
    twin.opens();
    original.signal("-CONT");
    original.says(busy);
    site.insert(ROW, "VALUES ('mails', 'third')");
    assert_eq!(run(&mut twin.client(), MAILS), "third");
    settled(&site);
    twin.stop();
    original.says("its link is not one of this engine, or not at its place");
    assert!(claim(&mut original.client(), MAILS, 100).is_none());
    assert!(original.stop().contains(closed));
    for directory in [ENGINE, "copy"] {
        for action in ["--attach", "--release"] {
            site.refused(directory, &[action], "it requires a reconciliation");
        }
    }
}

/// Like a test environment that has the address of the real database.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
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
    // The same database a second time, for the engine that has it.
    let again = ORDERS
        .split_once("[[")
        .unwrap()
        .1
        .replace("orders", "again");
    let again = again.replace("mails = 5, bills = 6", "letters = 7");
    let twice = format!("{ORDERS}[[{again}");
    let why = "the source again is not attached to this engine";
    site.does_not_start(ENGINE, &twice, why);
    let mut attach = site.program(ENGINE, &twice);
    let (code, text) = finish(attach.args(["--outbox", "again", "--attach"]));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("it is already attached"), "{text}");
    // A directory that no engine has used, and the other modes.
    let (code, text) = site.command("nowhere", &["--attach"]);
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("no engine has used it"), "{text}");
    assert!(!site.data("nowhere").exists());
    let mut program = site.program(ENGINE, ORDERS);
    let file = site.data("engine.toml");
    let toml = std::fs::read_to_string(&file).unwrap();
    std::fs::write(&file, toml.replace("\"strict\"", "\"balanced\"")).unwrap();
    let (code, text) = finish(program.args(["--outbox", "orders"]));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("durability must be strict"), "{text}");
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_source_goes_to_another_engine_and_comes_back() {
    let _alone = alone();
    outbox_engines::a_source_goes_to_another_engine_and_comes_back::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_side_that_was_restored_is_refused() {
    let _alone = alone();
    outbox_engines::a_side_that_was_restored_is_refused::<Site>("RANDOM_BYTES(16)");
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_release_waits_for_the_end_of_the_jobs() {
    let _alone = alone();
    outbox_engines::a_release_waits_for_the_end_of_the_jobs::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn the_database_can_be_away() {
    let _alone = alone();
    let site = Site::attached("away");
    site.crash();
    let server = site.serve();
    server.says("connection: ");
    // The other channels do not wait for it, nor does the stop.
    let mut client = server.client();
    push(&mut client, DIRECT, 1);
    assert_eq!(run(&mut client, DIRECT), "direct");
    let began = Instant::now();
    server.stop();
    assert!(began.elapsed() < Duration::from_secs(5));

    let server = site.serve();
    server.says("connection: ");
    site.up();
    server.opens();
    let mut client = server.client();
    // It crashes while the relay works.
    for round in 0..3 {
        site.insert_numbers(round * 40 + 1, round * 40 + 40);
        site.crash();
        site.up();
    }
    assert_eq!(run_all(&mut client, MAILS, 120), numbers(1, 120));
    settled(&site);
    // The connection breaks while there is nothing to do.
    site.disconnect();
    site.insert(ROW, "VALUES ('mails', 'after')");
    assert_eq!(run(&mut client, MAILS), "after");
    assert!(claim(&mut client, MAILS, 100).is_none());
    server.stop();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_long_absence_loses_nothing() {
    let _alone = alone();
    outbox_servers::a_long_absence_loses_nothing::<Site>();
}

/// Its connection is encrypted, and only goes to the server that has this name.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB, and openssl"]
fn a_database_on_another_machine_is_served() {
    let _alone = alone();
    let site = Site::new("tls");
    let port = site.open_to_the_network();
    site.sql("ALTER USER relay REQUIRE SSL");
    let source = site.control("source_id");
    let attach = ["--outbox", "orders", "--attach", "--confirm", &source];
    // Without the authority of its certificate, its address is refused.
    let mut clear = site.program(ENGINE, ORDERS);
    let url = format!("mariadb://relay:secret@127.0.0.1:{port}/app?require_ssl=true");
    let (code, text) = finish(clear.env("ORDERS_URL", url).args(attach));
    let why = "ORDERS_URL: the connection has to be encrypted, and tls_ca must be the file";
    assert!(code == Some(2) && text.contains(why), "{text}");
    let (code, text) = finish(site.far(port, ORDERS).args(attach));
    assert_eq!(code, Some(0), "{text}");
    let server = site.start(&mut site.far(port, ORDERS));
    site.insert_numbers(1, 50);
    assert_eq!(server.runs(&site), numbers(1, 50));
    server.stop();
    // The name of the same machine is not in its certificate.
    let mut named = site.far(port, ORDERS);
    let url = format!("mariadb://relay:secret@localhost:{port}/app");
    let server = site.start(named.env("ORDERS_URL", url));
    server.says("connection: the certificate of the server is for another name. Trying again");
    server.stop();
}

/// The rows whose jobs have ended go away after their time. Nothing else does, and the server goes on.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn the_old_rows_go_away_while_the_server_works() {
    let _alone = alone();
    let site = Site::attached("old");
    let keep = "poll_ms = 10\nkeep_delivered = \"2s\"\nrestore_horizon = \"1s\"";
    let section = ORDERS.replace("poll_ms = 10", keep);
    let table = "app.solid_engine_outbox";
    // The account of the server has this right only if the owner of the database wants it.
    site.sql(&format!("REVOKE DELETE ON {table} FROM relay"));
    let server = site.start(&mut site.program(ENGINE, &section));
    site.insert_numbers(1, 20);
    assert_eq!(server.runs(&site), numbers(1, 20));
    let refused = "its old rows stay for the moment: missing right (MariaDB 1142)";
    // The last mark that has rows keeps them: the other ones are old.
    site.insert_numbers(21, 40);
    assert_eq!(server.runs(&site), numbers(21, 40));
    server.says(refused);
    server.stop();
    site.sql(&format!("GRANT DELETE ON {table} TO relay"));

    let server = site.start(&mut site.program(ENGINE, &section));
    // This one has not ended.
    site.insert_numbers(41, 41);
    let job = claim(&mut server.client(), MAILS, 40_000).unwrap();
    let left = format!("SELECT payload FROM {table} ORDER BY payload");
    wait("the end of the old rows", || site.sql(&left) == "row 041");
    ack(&mut server.client(), &job);
    // The last mark that has rows always keeps them.
    settled(&site);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(site.sql(&left), "row 041");
    server.stop();

    let server = site.start(&mut site.program(ENGINE, &section));
    site.insert_numbers(43, 60);
    assert_eq!(server.runs(&site), numbers(43, 60));
    server.stop();
    assert!(site.says(&[]).contains("both sides have the same history"));
}

/// The process of a server can go on after its stop: nobody uses its engine any more, and another server can have the source.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_relay_ends_with_its_server() {
    let _alone = alone();
    let site = Site::attached("process");
    // Only this test uses this variable.
    std::env::set_var("PROCESS_URL", Site::url(&site.socket()));
    site.program(ENGINE, &ORDERS.replace("ORDERS_URL", "PROCESS_URL"));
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
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_frozen_database_holds_nothing_else_back() {
    let _alone = alone();
    let site = Site::attached("frozen");
    let server = site.serve();
    server.opens();
    settled(&site);
    signal(site.process(), "-STOP");
    let mut client = server.client();
    push(&mut client, DIRECT, 1);
    assert_eq!(run(&mut client, DIRECT), "direct");
    std::thread::sleep(Duration::from_millis(200));
    let began = Instant::now();
    server.stop();
    assert!(began.elapsed() < Duration::from_secs(5));
    let server = site.serve();
    server.says("connection: no answer. Trying again");
    signal(site.process(), "-CONT");
    site.insert_numbers(1, 5);
    assert_eq!(server.runs(&site), numbers(1, 5));
    server.stop();
}

/// Somebody changes the settings of the server while the relay works: what this server says is not on its disk any more.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_database_that_becomes_weak_is_not_served() {
    let _alone = alone();
    let site = Site::attached("weak");
    let server = site.serve();
    site.insert_numbers(1, 5);
    assert_eq!(server.runs(&site), numbers(1, 5));
    let set = |value| {
        let set = format!("SET GLOBAL innodb_flush_log_at_trx_commit = {value}");
        site.sql(&set)
    };
    set(2);
    // The read that sees the rows of this number also sees the setting.
    site.insert_numbers(6, 9);
    wait("a refusal", || {
        let printed = server.printed.lock().unwrap();
        printed.contains("this server can lose what it has committed")
    });
    assert!(claim(&mut server.client(), MAILS, 300).is_none());
    assert_eq!(site.states(), "1 1 1 1 1 0 0 0 0");
    set(1);
    assert_eq!(run_all(&mut server.client(), MAILS, 4), numbers(6, 9));
    settled(&site);
    server.stop();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn what_is_wrong_is_said_without_any_secret() {
    let _alone = alone();
    let site = Site::attached("secrets");
    let missing = "the environment variable ORDERS_URL has no address";
    let url = |user: &str, base: &str| {
        let url = Site::url(&site.socket()).replace("relay", user);
        url.replace("/app?", &format!("/{base}?"))
    };
    for (url, why) in [
        (
            "mariadb://relay:secret@localhost",
            "ORDERS_URL: its address has no database",
        ),
        (
            "mariadb://relay:secret@localhost:port/app",
            "ORDERS_URL: its address is not the one of a MariaDB database",
        ),
        (
            "mariadb://relay:secret@192.0.2.1/app",
            "ORDERS_URL: the connection has to be encrypted, and tls_ca must be the file",
        ),
    ] {
        for arguments in [&[][..], &["--outbox", "orders"]] {
            let mut program = site.program(ENGINE, ORDERS);
            let (code, text) = finish(program.env("ORDERS_URL", url).args(arguments));
            discreet(&text);
            assert_eq!(code, Some(2), "{text}");
            assert!(text.contains(why), "{why}: {text}");
        }
    }
    let mut program = site.program(ENGINE, ORDERS);
    let (code, text) = finish(program.env_remove("ORDERS_URL"));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains(missing), "{text}");
    // The server runs without them, and says why.
    site.sql("CREATE DATABASE empty; GRANT SELECT ON empty.* TO relay");
    for (user, base, why) in [
        (
            "nobody",
            "app",
            "connection: account refused (MariaDB 1045)",
        ),
        (
            "relay",
            "nowhere",
            "connection: missing right (MariaDB 1044)",
        ),
        (
            "application",
            "app",
            "opening: this account does not see the three tables of the outbox",
        ),
        (
            "relay",
            "empty",
            "opening: this account does not see the three tables of the outbox",
        ),
    ] {
        let mut program = site.program(ENGINE, ORDERS);
        let server = site.start(program.env("ORDERS_URL", url(user, base)));
        server.says(why);
        server.stop();
    }
    site.sql("REVOKE SELECT ON empty.* FROM relay");
    // An account that can use the tables of the others.
    let table = "CREATE TABLE customers (id INT); GRANT DELETE ON customers TO relay";
    site.sql(table);
    let warning = "Warning: its account can read or change other tables (1), and the server needs none of them";
    assert!(site.says(&[]).contains(warning));
    let server = site.serve();
    server.says(&format!("open. {warning}"));
    server.stop();
    site.confirmed("--release");
    assert!(site.says(&["--attach"]).contains(warning));
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_broken_source_leaves_the_others_alone() {
    let _alone = alone();
    let site = Site::attached("two");
    // The same script, in the database of another application.
    let script = include_str!("../../../solid-engine-outbox/sql/mariadb.sql");
    site.sql(&format!("CREATE DATABASE shop; USE shop; {script}"));
    site.sql("GRANT SELECT, UPDATE ON shop.solid_engine_outbox_source TO relay; GRANT INSERT ON shop.solid_engine_outbox_log TO relay");
    site.sql("GRANT SELECT, UPDATE ON shop.solid_engine_outbox TO relay");
    let shop = ORDERS.split_once("[[").unwrap().1.replace("orders", "shop");
    let shop = shop.replace("ORDERS_URL", "SHOP_URL");
    let shop = shop.replace("mails = 5, bills = 6", "parcels = 7");
    let both = format!("{ORDERS}[[{shop}");
    let url = Site::url(&site.socket()).replace("/app?", "/shop?");
    let source = site.sql("SELECT source_id FROM shop.solid_engine_outbox_source");
    let mut attach = site.program(ENGINE, &both);
    attach.env("SHOP_URL", &url);
    attach.args(["--outbox", "shop", "--attach", "--confirm", &source]);
    let (code, text) = finish(&mut attach);
    assert_eq!(code, Some(0), "{text}");

    let server = site.start(site.program(ENGINE, &both).env("SHOP_URL", &url));
    server.opens();
    let mut client = server.client();
    let parcel = |payload: &str| {
        let table = "shop.solid_engine_outbox (channel, payload)";
        let row = format!("INSERT INTO {table} VALUES ('parcels', '{payload}')");
        site.sql(&row);
    };
    parcel("a parcel");
    assert_eq!(run(&mut client, 7), "a parcel");
    site.sql("REVOKE SELECT ON shop.solid_engine_outbox FROM relay");
    parcel("another one");
    for n in 0..20 {
        let payload = format!("mail {n:02}");
        site.insert(ROW, &format!("VALUES ('mails', '{payload}')"));
        assert_eq!(run(&mut client, MAILS), payload);
    }
    assert!(claim(&mut client, 7, 0).is_none());
    site.sql("GRANT SELECT ON shop.solid_engine_outbox TO relay");
    assert_eq!(run(&mut client, 7), "another one");
    // Said by a read, or by a mark that comes first.
    let printed = server.stop();
    let lines = printed.lines().filter(|l| l.starts_with("source shop: "));
    let why = "missing right (MariaDB 1142). Trying again";
    assert!(lines.into_iter().any(|l| l.ends_with(why)), "{printed}");
    assert_eq!(printed.matches("source orders").count(), 1, "{printed}");
}

#[test]
#[cfg(all(feature = "outbox-sqlite", feature = "outbox-postgres"))]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn every_kind_of_source_is_served_by_one_server() {
    let _alone = alone();
    let site = Site::attached("kinds");
    let path = site.data("shop.sqlite3");
    let file = rusqlite::Connection::open(&path).unwrap();
    let tables = include_str!("../../../solid-engine-outbox/sql/sqlite.sql");
    file.execute_batch(&format!("PRAGMA journal_mode = WAL; {tables}"))
        .unwrap();
    let shop = format!(
        "[[outbox.sources]]\nname = \"shop\"\nkind = \"sqlite\"\npath = \"{}\"\nchannels = {{ parcels = 7 }}\n",
        path.display()
    );
    let both = format!("{ORDERS}{shop}");
    let source = "SELECT hex(source_id) FROM solid_engine_outbox_source";
    let source: String = file.query_row(source, [], |r| r.get(0)).unwrap();
    let source = solid_engine_storage::outbox::name(number(&source));
    let mut attach = site.program(ENGINE, &both);
    attach.args(["--outbox", "shop", "--attach", "--confirm", &source]);
    let (code, text) = finish(&mut attach);
    assert_eq!(code, Some(0), "{text}");
    let server = site.start(&mut site.program(ENGINE, &both));
    let mut client = server.client();
    let parcel = |client: &mut Worker, payload: &str| {
        let row = format!("{INSERT} ('parcels', CAST(?1 AS BLOB))");
        file.execute(&row, [payload]).unwrap();
        assert_eq!(run(client, 7), payload);
    };
    for n in 0..20 {
        let mail = format!("mail {n}");
        site.insert(ROW, &format!("VALUES ('mails', '{mail}')"));
        parcel(&mut client, &format!("parcel {n}"));
        assert_eq!(run(&mut client, MAILS), mail);
    }
    // One of them goes away.
    site.crash();
    parcel(&mut client, "the last one");
    server.stop();
}

/// Other transactions have some rows, or a whole table; a shard is full.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn what_cannot_be_delivered_leaves_the_other_rows_alone() {
    let _alone = alone();
    let site = Site::attached("locks");
    let limits = "[limits]\nmax_jobs_per_shard = 8\n[jobs]\ncompleted_retention_ms = 100\n";
    let limits = format!("{limits}{ORDERS}");
    let server = site.start(&mut site.program(ENGINE, &limits));
    server.opens();
    let mut operator = site.administrator().unwrap();
    let table = "app.solid_engine_outbox";
    // The operator has two rows before the relay sees them: one is not wanted any more.
    server.signal("-STOP");
    site.insert_numbers(1, 50);
    let row = format!("{table} WHERE payload = 'row 002'");
    operator.run(&format!(
        "SET SESSION tx_isolation = 'READ-COMMITTED'; BEGIN; UPDATE {table} SET state = 4 WHERE payload = 'row 001'; SELECT id FROM {row} FOR UPDATE"
    )).unwrap();
    server.signal("-CONT");
    let mut client = server.client();
    assert_eq!(run_all(&mut client, MAILS, 48), numbers(3, 50));
    assert!(claim(&mut client, MAILS, 200).is_none());
    operator.run("COMMIT").unwrap();
    assert_eq!(run(&mut client, MAILS), "row 002");
    settled(&site);
    assert!(claim(&mut client, MAILS, 0).is_none());
    assert!(site.states().starts_with("4 1 1 "));

    // A change of the table by its owner: the relay waits, and not for ever.
    operator.run(&format!("LOCK TABLES {table} WRITE")).unwrap();
    // It was reading, or marking what had happened.
    let line = "a lock was not free in time (MariaDB 1205). Trying again";
    wait(line, || server.printed.lock().unwrap().contains(line));
    operator.run("UNLOCK TABLES").unwrap();
    site.insert(ROW, "VALUES ('bills', 'after')");
    assert_eq!(run(&mut client, BILLS), "after");
    server.stop();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_killed_command_goes_on() {
    let _alone = alone();
    commands::go_on::<Site>("killed", |site| interruptions(site, Fault::Kill));
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_command_without_its_answer_goes_on() {
    let _alone = alone();
    commands::go_on::<Site>("cut", |site| interruptions(site, Fault::Cut));
}
