//! The program with a source in a real PostgreSQL: its commands, its relays, and what stops them.
//!
//! `OUTBOX_POSTGRES_BIN=<directory of initdb> cargo test -p solid-engine-server --features outbox-postgres --test outbox_postgres -- --ignored`
//!
//! `OUTBOX_LIVES=<number>` and `OUTBOX_SEED=<number>` ask for a longer campaign.
mod campaign;
#[path = "../../../solid-engine-outbox/tests/cluster/mod.rs"]
mod cluster;
mod documentation;
#[path = "../full_disk/mod.rs"]
mod full_disk;
mod limits;
#[path = "../program_common/mod.rs"]
mod program_common;
mod proxy;
#[path = "../../../solid-engine-core/tests/outbox_reference/random.rs"]
mod random;
mod restores;
mod site;

use program_common::{alone, finish};
use proxy::{Fault, Proxy, FAR};
use site::*;
use solid_engine_core::config::Config;
use solid_engine_core::{now_ms, JobState, NackKind};
use solid_engine_outbox::settings::Settings;
use solid_engine_protocol::{Request, Response};
use solid_engine_storage::outbox::{Phase, State};
use std::io::Read;
use std::os::unix::net::UnixListener;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

const ROW: &str = "channel, payload";

/// The application commits these rows together.
fn insert_numbers(site: &Site, from: usize, to: usize) {
    let payload = "convert_to('row ' || lpad(n::text, 3, '0'), 'UTF8')";
    let rows = format!("SELECT 'mails', {payload} FROM generate_series({from}, {to}) n");
    site.insert(ROW, &rows);
}

/// Payloads of these rows.
fn numbers(from: usize, to: usize) -> Vec<String> {
    (from..=to).map(|n| format!("row {n:03}")).collect()
}

/// The next payloads of a channel, whatever their order.
fn run_all(client: &mut Worker, channel: u16, number: usize) -> Vec<String> {
    let mut payloads: Vec<String> = (0..number).map(|_| run(client, channel)).collect();
    payloads.sort_unstable();
    payloads
}

fn settled(site: &Site) {
    wait("a source without anything to do", || site.is_settled());
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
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
    let row = "INSERT INTO app.solid_engine_outbox (channel, payload) VALUES";
    site.0
        .sql(&format!("BEGIN; {row} ('mails', 'never'); ROLLBACK"));
    // The machine of an application stops right after a commit, and right before another one.
    let mut application = Psql::open(&site);
    application.run(&format!(
        "BEGIN; {row} ('mails', 'committed'); COMMIT; BEGIN; {row} ('mails', 'never')"
    ));
    drop(application);
    assert_eq!(
        run_all(&mut client, MAILS, 2),
        ["committed", "confidential"]
    );
    assert_eq!(run(&mut client, BILLS), "a bill");
    // Its worker gives this one up: the row says so.
    site.insert(ROW, "VALUES ('mails', 'dead')");
    let job = claim(&mut client, MAILS, 40_000).unwrap();
    let fail = Request::NackJob {
        reservation: reservation(&job),
        kind: NackKind::Fail,
    };
    assert!(matches!(client.call(&fail), Ok(Response::Nack)));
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
    let log = "SELECT string_agg(action, ' ' ORDER BY at) FROM app.solid_engine_outbox_log";
    assert_eq!(site.0.sql(log), "attach release attach release");
}

/// The rows that no job can carry are blocked with a reason, and the dates are those of the rows.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_row_is_blocked_for_a_reason_or_runs_at_its_date() {
    let _alone = alone();
    let site = Site::attached("rows");
    let limits = format!("[limits]\nmax_payload_bytes = 1000\n{ORDERS}");
    let server = site.start(&mut site.program(ENGINE, &limits));
    let mut client = server.client();
    push(&mut client, DIRECT, 0xF);
    let taken = "('00000000-0000-0000-0000-00000000000f', 'mails', 'b')";
    site.insert("id, channel, payload", &format!("VALUES {taken}"));
    site.insert(
        "channel, payload, run_at",
        "VALUES ('mails', 'a', '0044-03-15 BC'), ('letters', 'c', now()), ('mails', convert_to(repeat('d', 1001), 'UTF8'), now()),
         ('mails', 'e', now() + interval '1 hour'), ('mails', 'f', now() + interval '700 ms')",
    );
    assert_eq!(run(&mut client, MAILS), "a");
    let date = "extract(epoch FROM run_at) * 1000";
    let date = format!("SELECT ceil({date}) FROM app.solid_engine_outbox WHERE payload = 'f'");
    let date: u64 = site.0.sql(&date).parse().unwrap();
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
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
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
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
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

/// Its owner gives the source to a second engine, then back to the first one, whose file says less than the source now.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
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
        insert_numbers(&site, from, to);
        let server = site.start(&mut site.program(own, ORDERS));
        let mut client = server.client();
        assert_eq!(run_all(&mut client, MAILS, 20), numbers(from, to));
        settled(&site);
        assert!(claim(&mut client, MAILS, 0).is_none());
        server.stop();
        let owner = format!("it belongs to the engine {}", site.control("engine_id"));
        site.refused(next, &["--attach"], &owner);
        confirmed(own, "--release");
        confirmed(next, "--attach");
    }
}

/// The source, or the engine, does not have the state that its other side knows. Neither a relay nor an ordinary command goes on.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_side_that_was_restored_is_refused() {
    let _alone = alone();
    const CONTROL: &str = "app.solid_engine_outbox_source";
    let site = Site::attached("restored");
    let with = |change: &str, work: &dyn Fn()| {
        let save = format!("CREATE TABLE app.saved AS SELECT * FROM {CONTROL}");
        site.0
            .sql(&format!("{save}; UPDATE {CONTROL} SET {change}"));
        work();
        let back = format!("DELETE FROM {CONTROL}; INSERT INTO {CONTROL} SELECT * FROM app.saved");
        site.0.sql(&format!("{back}; DROP TABLE app.saved"));
    };
    let refuses = |attach: &str, release: &str| {
        site.refused(ENGINE, &["--attach"], attach);
        site.refused(ENGINE, &["--release"], release);
        // What prevents a relay from serving the source, or an engine from attaching it.
        let shown = site.says(&[]);
        let attached = site.file().phase == Phase::Attached;
        let why = if attached { release } else { attach };
        assert!(shown.contains(why), "{why}: {shown}");
    };
    let refused = |change: &str, attach: &str, release: &str| {
        with(change, &|| refuses(attach, release));
    };
    let server = site.serve();
    site.insert(ROW, "VALUES ('mails', 'a row')");
    assert_eq!(run(&mut server.client(), MAILS), "a row");
    settled(&site);
    server.stop();

    let already = "it is already attached to this engine";
    let declared = "a restore was declared in the source";
    let link = "its link is not one of this engine, or not at its place";
    refused("link = gen_random_uuid()", already, link);
    refused("marks = marks + 1", already, link);
    refused(
        "last_count = 2",
        already,
        "its last mark had 2 rows, and 1 are left",
    );
    refused("state = 3", declared, declared);
    let elsewhere = "it belongs to the engine 00000000-0000-0000-0000-000000000001";
    refused(
        "engine_id = '00000000-0000-0000-0000-000000000001'",
        elsewhere,
        elsewhere,
    );
    let nobody = "it is not attached to any engine";
    refused(
        "state = 2, engine_id = NULL",
        "the source was restored",
        nobody,
    );
    let copy = site.data(ENGINE).join("outbox/COPY");
    std::fs::write(&copy, "").unwrap();
    let is_copy = "outbox/COPY is in its directory";
    site.refused(ENGINE, &["--attach"], is_copy);
    site.refused(ENGINE, &["--release"], is_copy);
    assert!(site.says(&[]).contains(is_copy));
    std::fs::remove_file(copy).unwrap();
    let engine = site.control("engine_id");
    site.confirmed("--release");

    let released = "it is already released";
    let ours = format!("state = 1, engine_id = '{engine}'");
    refused(
        &ours,
        "its file does not say so: an older copy of the directory was restored",
        released,
    );
    // It belongs to nobody. Its rows may have run since the backup of a restored source, in this engine or in another one.
    site.insert(ROW, "VALUES ('mails', 'another row')");
    let in_doubt = "\nrows that wait for a decision: 1\n";
    let asked = || site.says(&["--attach"]);
    assert!(!asked().contains(in_doubt));
    for change in ["marks = marks - 1", "state = 3"] {
        with(change, &|| assert!(asked().contains(in_doubt), "{change}"));
    }
    // The channels of another source.
    site.0.source("shop", false);
    site.confirmed("--attach");
    let shop = ORDERS
        .replace("orders", "shop")
        .replace("\"app\"", "\"shop\"");
    let mut attach = site.program(ENGINE, &shop);
    let (code, text) = finish(attach.args(["--outbox", "shop", "--attach"]));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("has two sources"), "{text}");

    // An order has given the source to another engine.
    let source = site.control("source_id");
    let write = |change: &dyn Fn(&mut State)| {
        let mut stopped = site.stopped(ENGINE);
        let file = stopped.directory().unwrap().file(number(&source)).unwrap();
        let synced = file.state().synced.clone();
        file.write(synced, change).unwrap();
    };
    write(&|s| s.phase = Phase::GivenUp);
    for action in ["--attach", "--release"] {
        let why = "an order has given it to another engine: this directory must stay aside";
        site.refused(ENGINE, &[action], why);
    }
    write(&|s| s.phase = Phase::Attached);

    // This engine has begun to give the source back: it does so, and the declared restore stays.
    let attached = site.file();
    write(&|s| s.phase = Phase::Releasing);
    site.0.sql(&format!("UPDATE {CONTROL} SET state = 3"));
    site.confirmed("--release");
    assert_eq!(site.file().phase, Phase::Released);
    assert_eq!(site.control("state"), "3");
    site.refused(ENGINE, &["--attach"], "It requires a reconciliation");
    assert!(site.says(&["--reconcile", "both"]).contains(in_doubt));
    site.0.sql(&format!("UPDATE {CONTROL} SET state = 1"));
    write(&|s| s.clone_from(&attached));

    // A release that finds two histories says it in the file, and nothing that comes later changes it.
    let link = site.control("link");
    site.0
        .sql(&format!("UPDATE {CONTROL} SET link = gen_random_uuid()"));
    let (code, text) = site.command(ENGINE, &["--release", "--confirm", &source]);
    assert_eq!(code, Some(2), "{text}");
    assert!(site.file().required);
    site.0.sql(&format!("UPDATE {CONTROL} SET link = '{link}'"));
    let closed = "it requires a reconciliation";
    site.refused(ENGINE, &["--attach"], closed);
    site.refused(ENGINE, &["--release"], closed);
    assert!(site.says(&[]).contains(closed));
}

/// Its owner gives a source back once all its jobs have ended, whatever the configuration says of its channels.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_release_waits_for_the_end_of_the_jobs() {
    let _alone = alone();
    let site = Site::attached("jobs");
    // The commits of the relay wait for this lock, once their transaction has written everything.
    let function = "app.wait() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_advisory_xact_lock_shared(1); RETURN NULL; END'";
    let trigger = "wait AFTER UPDATE ON app.solid_engine_outbox_source DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.wait()";
    site.0.sql(&format!(
        "CREATE FUNCTION {function}; CREATE CONSTRAINT TRIGGER {trigger}"
    ));
    // The server dies during its last commit, and the database ends this commit without it.
    let die = |row: &str, states: &str| {
        let server = site.serve_until_quiet(ORDERS);
        let mut other = Psql::open(&site);
        other.run("SELECT pg_advisory_lock(1)");
        site.insert(ROW, &format!("VALUES {row}"));
        site.waits_in("COMMIT");
        drop(server);
        drop(other);
        wait("a late commit", || site.states() == states);
        assert!(!site.file_is_final());
    };
    die("('letters', 'nobody has this channel')", "2:4");
    site.confirmed("--release");
    assert!(site.file_is_final());
    site.confirmed("--attach");
    die("('bills', 'a bill')", "1 2:4");
    let why = "its channels still have jobs in this engine, held: 1, not ended: 0";
    site.refused(ENGINE, &["--release"], why);
    assert!(site.says(&[]).contains("both sides have the same history"));

    // The next marks are far away: the row does not say that its worker gives the job up.
    let slow = ORDERS.replace("checkpoint_ms = 100", "checkpoint_ms = 60000");
    site.serve_until_quiet(&slow).stop();
    let release = ["--outbox", "orders", "--release"];
    for section in [ORDERS, &ORDERS.replace(", bills = 6", "")] {
        let (code, text) = finish(site.program(ENGINE, section).args(release));
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains("held: 0, not ended: 1"), "{text}");
    }
    let server = site.serve_until_quiet(&slow);
    let mut client = server.client();
    let job = claim(&mut client, BILLS, 40_000).unwrap();
    let fail = Request::NackJob {
        reservation: reservation(&job),
        kind: NackKind::Fail,
    };
    assert!(matches!(client.call(&fail), Ok(Response::Nack)));
    server.stop();
    assert_eq!(site.states(), "1 2:4");
    assert!(site.says(&[]).contains("not ended: 0, dead: 1"));
    site.confirmed("--release");
    assert_eq!(site.states(), "6 2:4");
    assert_eq!(site.control("finished = marks"), "t");
}

/// Its operator can go back after an interrupted attachment, whether its transaction was committed or not.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_interrupted_attachment_can_be_given_back() {
    let _alone = alone();
    let site = Site::new("back");
    let proxy = Proxy::start(&site);
    let source = site.control("source_id");
    let log = "SELECT count(*) FROM app.solid_engine_outbox_log";
    let mut found = [false; 2];
    let mut message = 0;
    // Several messages can arrive together: the same one is not always at the same place.
    for _ in 0..400 {
        message += 1;
        let mut program = site.program(ENGINE, ORDERS);
        program.args(["--outbox", "orders", "--attach", "--confirm", &source]);
        proxy.between(&mut program, Fault::Cut, message);
        let (code, text) = finish(&mut program);
        if code == Some(0) {
            if found == [true; 2] {
                return;
            }
            site.confirmed("--release");
            message = 0;
            continue;
        }
        discreet(&text);
        let shown = site.says(&[]);
        if !shown.contains("attachment not finished") {
            continue;
        }
        let committed = shown.contains("its database: attached");
        found[usize::from(committed)] = true;
        if committed {
            // Another copy of this directory has already opened the source.
            let link = site.control("link");
            let change = "UPDATE app.solid_engine_outbox_source SET link =";
            site.0.sql(&format!("{change} gen_random_uuid()"));
            site.refused(ENGINE, &["--attach"], "its file does not say so");
            site.0.sql(&format!("{change} '{link}'"));
        }
        let before = site.0.sql(log);
        site.confirmed("--release");
        let released: usize = site.0.sql(log).parse().unwrap();
        assert_eq!(
            released,
            before.parse::<usize>().unwrap() + usize::from(committed)
        );
        assert!(site.says(&[]).contains("it can be attached to this engine"));
    }
    panic!("both cases have not been seen: {found:?}");
}

/// A backup of the directory begins or ends while the server runs, or before its start.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_marker_of_a_copy_closes_the_source_until_it_goes_away() {
    let _alone = alone();
    let site = Site::attached("backup");
    let copy = site.data(ENGINE).join("outbox/COPY");
    std::fs::write(&copy, "").unwrap();
    let server = site.serve();
    server.says(
        "outbox/COPY is there: the directory is a copy, or its backup is not over. Trying again",
    );
    site.insert(ROW, "VALUES ('mails', 'a row')");
    assert!(claim(&mut server.client(), MAILS, 300).is_none());
    std::fs::remove_file(&copy).unwrap();
    assert_eq!(run(&mut server.client(), MAILS), "a row");
    // The session goes on, until its end.
    std::fs::write(&copy, "").unwrap();
    site.insert(ROW, "VALUES ('mails', 'another one')");
    assert_eq!(run(&mut server.client(), MAILS), "another one");
    server.stop();
}

/// Nothing works, and nobody hears about it all the time: the pauses grow, and a line is printed once.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_attempts_are_spaced_out() {
    let _alone = alone();
    let site = Site::attached("attempts");
    let dir = site.data("nobody");
    std::fs::create_dir(&dir).unwrap();
    let nobody = UnixListener::bind(dir.join(".s.PGSQL.5432")).unwrap();
    nobody.set_nonblocking(true).unwrap();
    let mut program = site.program(ENGINE, ORDERS);
    let url = format!("host={} user=relay password=secret", dir.display());
    let server = site.start(program.env("ORDERS_URL", url));
    let (began, mut attempts) = (Instant::now(), Vec::new());
    while began.elapsed() < Duration::from_secs(4) {
        match nobody.accept() {
            // Each session ends in the same way, once its first message has been read.
            Ok((mut relay, _)) => {
                attempts.push(began.elapsed());
                relay.set_nonblocking(false).unwrap();
                assert!(relay.read(&mut [0; 4096]).unwrap() > 0);
            }
            Err(_) => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    // After 0, 100, 300, 700, 1500 and 3100 milliseconds, or a little more.
    assert!((4..=6).contains(&attempts.len()), "{attempts:?}");
    let printed = server.stop();
    assert_eq!(printed.matches("source orders").count(), 1, "{printed}");
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_database_can_be_away() {
    let _alone = alone();
    let site = Site::attached("away");
    site.0.crash();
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
    site.0.up("");
    server.opens();
    let mut client = server.client();
    // It crashes while the relay works.
    for round in 0..3 {
        insert_numbers(&site, round * 40 + 1, round * 40 + 40);
        site.0.crash();
        site.0.up("");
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

/// The network between the engine and the database is cut for a long time, while both go on: the jobs that were released run, the others wait, and
/// the server itself can be replaced meanwhile. Nothing is lost, and each row runs once.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_long_absence_loses_nothing() {
    let _alone = alone();
    let site = Site::attached("absence");
    let proxy = Proxy::start(&site);
    // No trace of a job stays in the engine when the database comes back.
    let section =
        format!("[jobs]\ncompleted_retention_ms = 100\ndead_retention_ms = 100\n{ORDERS}");
    let start = || {
        let mut program = site.program(ENGINE, &section);
        proxy.between(&mut program, Fault::Cut, FAR);
        site.start(&mut program)
    };
    let server = start();
    insert_numbers(&site, 1, 200);
    let pending = "SELECT count(*) FROM app.solid_engine_outbox WHERE state = 0";
    wait("the delivery of the rows", || site.0.sql(pending) == "0");
    proxy.away(true);
    let mut client = server.client();
    let mut ran: Vec<String> = (0..100).map(|_| run(&mut client, MAILS)).collect();
    let direct = |server: &Server, id| {
        let mut client = server.client();
        push(&mut client, DIRECT, id);
        assert_eq!(run(&mut client, DIRECT), "direct");
    };
    direct(&server, 1);
    for batch in 1..4 {
        insert_numbers(&site, batch * 200 + 1, batch * 200 + 200);
        std::thread::sleep(Duration::from_millis(500));
    }
    ran.extend((0..50).map(|_| run(&mut client, MAILS)));
    let printed = server.printed.lock().unwrap().clone();
    assert!(printed.matches("source orders").count() <= 3, "{printed}");
    drop(server);

    // Another process does not know whether the source still agrees with it: none of its jobs starts.
    let server = start();
    server.says("connection: ");
    direct(&server, 2);
    assert!(claim(&mut server.client(), MAILS, 1000).is_none());
    proxy.away(false);
    ran.extend(server.runs(&site));
    ran.sort_unstable();
    assert_eq!(ran, numbers(1, 800));
    server.stop();
    assert!(site
        .says(&[])
        .contains("jobs held: 0, not ended: 0, dead: 0"));
}

/// Its connection is encrypted, and only goes to the server that has this name.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN, and openssl"]
fn a_database_on_another_machine_is_served() {
    let _alone = alone();
    let site = Site::new("tls");
    let port = site.0.certificates();
    site.0.up_on(port, Some("good"), "");
    let ca = site.0.dir.join("ca.pem");
    let program = |host: &str, section: &str| {
        let mut program = site.program(ENGINE, section);
        let address = format!("host={host} hostaddr=127.0.0.1 port={port}");
        let url = format!("{address} user=relay dbname=postgres password=secret");
        program.env("ORDERS_URL", url);
        program
    };
    let encrypted = format!("schema = \"app\"\ntls_ca = \"{}\"", ca.display());
    let section = ORDERS.replace("schema = \"app\"", &encrypted);
    let name = "db.example.com";
    let clear = "ORDERS_URL: the connection has to be encrypted, and tls_ca must be the file";
    let source = site.control("source_id");
    let attach = ["--outbox", "orders", "--attach", "--confirm", &source];
    let (code, text) = finish(program(name, ORDERS).args(attach));
    assert!(code == Some(2) && text.contains(clear), "{text}");
    let (code, text) = finish(program(name, &section).args(attach));
    assert_eq!(code, Some(0), "{text}");

    let server = site.start(&mut program(name, &section));
    insert_numbers(&site, 1, 50);
    assert_eq!(server.runs(&site), numbers(1, 50));
    let encrypted = "SELECT bool_and(ssl) FROM pg_stat_ssl JOIN pg_stat_activity USING (pid) WHERE usename = 'relay'";
    assert_eq!(site.0.sql(encrypted), "t");
    server.stop();
    let server = site.start(&mut program("db.example.org", &section));
    server.says("connection: the certificate of the server is for another name. Trying again");
    server.stop();
}

/// The rows whose jobs have ended go away after their time, one by one or a whole day at once. Nothing else does, and the server goes on.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_old_rows_go_away_while_the_server_works() {
    let _alone = alone();
    let site = Site(cluster::Cluster::start("old"));
    site.0.source("app", true);
    site.start(&mut site.program(ENGINE, "")).stop();
    site.confirmed("--attach");
    let keep = "poll_ms = 10\nkeep_delivered = \"2s\"\nrestore_horizon = \"1s\"";
    let section = ORDERS.replace("poll_ms = 10", keep);
    let table = "app.solid_engine_outbox";
    site.0.sql(&format!("REVOKE DELETE ON {table} FROM relay"));
    let server = site.start(&mut site.program(ENGINE, &section));
    insert_numbers(&site, 1, 20);
    assert_eq!(server.runs(&site), numbers(1, 20));
    let refused = "its old rows stay for the moment: missing right (SQLSTATE 42501)";
    server.says(refused);
    insert_numbers(&site, 21, 40);
    assert_eq!(server.runs(&site), numbers(21, 40));
    server.stop();
    site.0.sql(&format!("GRANT DELETE ON {table} TO relay"));

    let server = site.start(&mut site.program(ENGINE, &section));
    // This one has not ended.
    insert_numbers(&site, 41, 41);
    let job = claim(&mut server.client(), MAILS, 40_000).unwrap();
    let left = "SELECT string_agg(convert_from(payload, 'UTF8'), ' ' ORDER BY payload)";
    let left = format!("{left} FROM {table}");
    wait("the end of the old rows", || site.0.sql(&left) == "row 041");
    ack(&mut server.client(), &job);
    // The last mark that has rows always keeps them.
    settled(&site);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(site.0.sql(&left), "row 041");
    server.stop();

    // The jobs of a former day have just ended. Without `keep_delivered`, their rows stay.
    let server = site.serve();
    let day = "(current_date - 1)";
    let id =
        format!("app.solid_engine_outbox_first_id({day})::text, 24) || lpad(n::text, 12, '0')");
    let rows = format!("SELECT (left({id})::uuid, 'mails', 'old' FROM generate_series(1, 20) n");
    site.insert("id, channel, payload", &rows);
    assert_eq!(server.runs(&site).len(), 20);
    insert_numbers(&site, 42, 42);
    assert_eq!(server.runs(&site), numbers(42, 42));
    let name = format!("'app.solid_engine_outbox_' || to_char({day}, 'YYYYMMDD')");
    let drop = |keep: &str| {
        let day =
            format!("SELECT app.solid_engine_outbox_drop_partition(({name})::regclass, '{keep}')");
        site.0.psql(&["-c", &day])
    };
    let refused = drop("1 hour").unwrap_err();
    assert!(refused.contains("still has rows to keep"), "{refused}");
    assert_eq!(
        site.0.sql(&format!("SELECT to_regclass({name}) IS NULL")),
        "f"
    );
    drop("0").unwrap();
    assert_eq!(
        site.0.sql(&format!("SELECT to_regclass({name}) IS NULL")),
        "t"
    );
    insert_numbers(&site, 43, 60);
    assert_eq!(server.runs(&site), numbers(43, 60));
    server.stop();
    assert!(site.says(&[]).contains("both sides have the same history"));
}

/// The process of a server can go on after its stop: nobody uses its engine any more, and another server can have the source.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_relay_ends_with_its_server() {
    let _alone = alone();
    let site = Site::attached("process");
    // Only this test uses this variable.
    std::env::set_var("PROCESS_URL", site.0.url("relay"));
    site.program(ENGINE, &ORDERS.replace("ORDERS_URL", "PROCESS_URL"));
    let text = std::fs::read_to_string(site.0.dir.join("engine.toml")).unwrap();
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
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_frozen_database_holds_nothing_else_back() {
    let _alone = alone();
    let site = Site::attached("frozen");
    // Its session has nothing to do when it stops: it does not have a lock that every session needs.
    let slow = ORDERS.replace("poll_ms = 10", "poll_ms = 10000");
    let server = site.start(&mut site.program(ENGINE, &slow));
    server.opens();
    settled(&site);
    std::thread::sleep(Duration::from_millis(200));
    let session = site.backend();
    signal(session, "-STOP");
    let mut client = server.client();
    push(&mut client, DIRECT, 1);
    assert_eq!(run(&mut client, DIRECT), "direct");
    let began = Instant::now();
    server.stop();
    assert!(began.elapsed() < Duration::from_secs(5));
    // The former session still has the lock.
    let server = site.serve();
    server.says("opening: another session has the lock of this source");
    signal(session, "-CONT");
    server.opens();
    // A command waits a little for the end of the last session.
    let session = site.backend();
    signal(session, "-STOP");
    server.stop();
    std::thread::scope(|s| {
        let shown = s.spawn(|| site.says(&[]));
        let waits = "SELECT count(*) FROM pg_stat_activity WHERE usename = 'relay' AND query LIKE '%pg_try_advisory_lock%'";
        wait("the command", || site.0.sql(waits) == "1");
        signal(session, "-CONT");
        let shown = shown.join().unwrap();
        assert!(
            shown.contains("both sides have the same history"),
            "{shown}"
        );
    });
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn what_is_wrong_is_said_without_any_secret() {
    let _alone = alone();
    let site = Site::attached("secrets");
    let missing = "the environment variable ORDERS_URL has no address";
    let here = site.0.dir.display();
    for (url, why) in [
        ("", "ORDERS_URL: its address has no host"),
        (
            "postgresql://relay:secret@localhost:port/app",
            "ORDERS_URL: its address is not the one of a PostgreSQL database",
        ),
        (
            "host=192.0.2.1 user=relay password=secret",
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
    let nowhere = ORDERS.replace("\"app\"", "\"nowhere\"");
    for (user, base, section, why) in [
        (
            "nobody",
            "postgres",
            ORDERS,
            "connection: account refused (SQLSTATE 28000)",
        ),
        (
            "relay",
            "nowhere",
            ORDERS,
            "connection: unknown database (SQLSTATE 3D000)",
        ),
        (
            "application",
            "postgres",
            ORDERS,
            "opening: missing right (SQLSTATE 42501)",
        ),
        (
            "relay",
            "postgres",
            &nowhere,
            "opening: the three tables of the outbox are not in this schema",
        ),
    ] {
        let mut program = site.program(ENGINE, section);
        let url = format!("host={here} user={user} dbname={base} password=secret");
        let server = site.start(program.env("ORDERS_URL", url));
        server.says(why);
        server.stop();
    }
    // An account that can use the tables of the others.
    let table = "CREATE TABLE app.customers (); GRANT DELETE ON app.customers TO relay";
    site.0.sql(table);
    let warning = "Warning: its account can read or change other tables (1), and the server needs none of them";
    assert!(site.says(&[]).contains(warning));
    let server = site.serve();
    server.says(&format!("open. {warning}"));
    server.stop();
    site.confirmed("--release");
    assert!(site.says(&["--attach"]).contains(warning));
}

/// An application accepts to lose its last commits, and the database loses one of them although the relay has already read its row. Its job was not
/// admitted: the relay first waits for the disk of the database.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_commit_that_the_database_loses_is_never_admitted() {
    let _alone = alone();
    let site = Site::attached("lost");
    let slow_disk = "-c wal_writer_delay=10s";
    site.0.crash();
    site.0.up(slow_disk);
    let server = site.serve_until_quiet(ORDERS);
    let mut client = server.client();
    for attempt in 1.. {
        assert!(attempt < 20, "the database never loses a commit");
        let mut other = Psql::open(&site);
        other.run("BEGIN; SELECT FROM app.solid_engine_outbox_source FOR UPDATE");
        let table = "app.solid_engine_outbox";
        let row = format!("{table} (channel, payload) VALUES ('mails', 'last {attempt}')");
        site.0
            .sql(&format!("SET synchronous_commit = off; INSERT INTO {row}"));
        // It has read the row, and its own commit would come after the one of the application.
        site.waits_in("SELECT FROM");
        site.0.crash();
        drop(other);
        site.0.up(slow_disk);
        let row = format!("SELECT count(*) FROM {table} WHERE payload = 'last {attempt}'");
        let is_lost = site.0.sql(&row) == "0";
        if !is_lost {
            // The database has written it in time.
            assert_eq!(run(&mut client, MAILS), format!("last {attempt}"));
        }
        site.insert(ROW, "VALUES ('mails', 'after')");
        assert_eq!(run(&mut client, MAILS), "after");
        settled(&site);
        if is_lost {
            break;
        }
    }
    assert!(claim(&mut client, MAILS, 0).is_none());
    server.stop();
    assert!(site.says(&[]).contains("both sides have the same history"));
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_broken_source_leaves_the_others_alone() {
    let _alone = alone();
    let site = Site::attached("two");
    site.0.source("shop", false);
    let shop = ORDERS.split_once("[[").unwrap().1.replace("orders", "shop");
    let shop = shop.replace("\"app\"", "\"shop\"");
    let shop = shop.replace("mails = 5, bills = 6", "parcels = 7");
    let both = format!("{ORDERS}[[{shop}");
    let source = site
        .0
        .sql("SELECT source_id FROM shop.solid_engine_outbox_source");
    let mut attach = site.program(ENGINE, &both);
    attach.args(["--outbox", "shop", "--attach", "--confirm", &source]);
    let (code, text) = finish(&mut attach);
    assert_eq!(code, Some(0), "{text}");

    let server = site.start(&mut site.program(ENGINE, &both));
    server.opens();
    let mut client = server.client();
    let parcel = |payload: &str| {
        let table = "shop.solid_engine_outbox (channel, payload)";
        let row = format!("INSERT INTO {table} VALUES ('parcels', '{payload}')");
        site.0.sql(&row);
    };
    parcel("a parcel");
    assert_eq!(run(&mut client, 7), "a parcel");
    site.0
        .sql("REVOKE SELECT ON shop.solid_engine_outbox FROM relay");
    parcel("another one");
    for n in 0..20 {
        let payload = format!("mail {n:02}");
        site.insert(ROW, &format!("VALUES ('mails', '{payload}')"));
        assert_eq!(run(&mut client, MAILS), payload);
    }
    assert!(claim(&mut client, 7, 0).is_none());
    site.0
        .sql("GRANT SELECT ON shop.solid_engine_outbox TO relay");
    assert_eq!(run(&mut client, 7), "another one");
    // Said by a read, or by a mark that comes first.
    let printed = server.stop();
    let lines = printed.lines().filter(|l| l.starts_with("source shop: "));
    let why = "missing right (SQLSTATE 42501). Trying again";
    assert!(lines.into_iter().any(|l| l.ends_with(why)), "{printed}");
    assert_eq!(printed.matches("source orders").count(), 1, "{printed}");
}

/// Other transactions have some rows, or a whole table; a shard is full.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn what_cannot_be_delivered_leaves_the_other_rows_alone() {
    let _alone = alone();
    let site = Site::attached("locks");
    let limits = "[limits]\nmax_jobs_per_shard = 8\n[jobs]\ncompleted_retention_ms = 100\n";
    let limits = format!("{limits}{ORDERS}");
    let server = site.start(&mut site.program(ENGINE, &limits));
    server.opens();
    let mut operator = Psql::open(&site);
    let table = "app.solid_engine_outbox";
    // The operator has two rows before the relay sees them: one is not wanted any more.
    server.signal("-STOP");
    insert_numbers(&site, 1, 50);
    let row = format!("{table} WHERE payload = 'row 002'");
    operator.run(&format!(
        "BEGIN; UPDATE {table} SET state = 4 WHERE payload = 'row 001'; SELECT FROM {row} FOR UPDATE"
    ));
    server.signal("-CONT");
    let mut client = server.client();
    assert_eq!(run_all(&mut client, MAILS, 48), numbers(3, 50));
    assert!(claim(&mut client, MAILS, 200).is_none());
    operator.run("COMMIT");
    assert_eq!(run(&mut client, MAILS), "row 002");
    settled(&site);
    assert!(claim(&mut client, MAILS, 0).is_none());
    assert!(site.states().starts_with("4 1 1 "));

    // A change of the table by its owner: the relay waits, and not for ever.
    operator.run(&format!("BEGIN; LOCK {table}"));
    // It was reading, or marking what had happened.
    let line = "a lock was not free in time (SQLSTATE 55P03). Trying again";
    wait(line, || server.printed.lock().unwrap().contains(line));
    operator.run("ROLLBACK");
    site.insert(ROW, "VALUES ('bills', 'after')");
    assert_eq!(run(&mut client, BILLS), "after");
    server.stop();
}

/// A command loses one of the messages that it exchanges with the database, or is killed between two changes of its files, each one in turn. It is
/// then given again.
fn a_command_goes_on(name: &str, fault: Fault) {
    let site = Site::new(name);
    site.copy(ENGINE, "new");
    let proxy = Proxy::start(&site);
    let source = site.control("source_id");
    let log = "SELECT count(*) FILTER (WHERE action = 'attach') - count(*) FILTER (WHERE action = 'release') FROM app.solid_engine_outbox_log";
    let mut interrupted = 0;
    let mut message = 0;
    loop {
        message += 1;
        let mut struck = false;
        if fault == Fault::Change {
            // The first attachment of a directory also writes its identity and its marker.
            std::fs::remove_dir_all(site.data(ENGINE)).unwrap();
            site.copy("new", ENGINE);
        }
        for (action, after, done, balance) in [
            (
                "--attach",
                "both sides have the same history",
                "it is already attached",
                "1",
            ),
            (
                "--release",
                "it can be attached to this engine",
                "it is already released",
                "0",
            ),
        ] {
            let confirmed = [action, "--confirm", &source];
            let mut program = site.program(ENGINE, ORDERS);
            program.args(["--outbox", "orders"]).args(confirmed);
            if proxy.interrupt(&mut program, fault, message) {
                struck = true;
                let shown = site.says(&[]);
                if shown.contains("not finished") {
                    interrupted += 1;
                    // No job of the source starts, and the command is the only way out.
                    let server = site.serve();
                    server.says("a command was interrupted: stop the server and give it again");
                    server.stop();
                    if action == "--release" {
                        let why = "its release is not finished: --release goes on";
                        site.refused(ENGINE, &["--attach"], why);
                    }
                }
                let (code, text) = site.command(ENGINE, &confirmed);
                assert!(code == Some(0) || text.contains(done), "{message}: {text}");
            }
            let shown = site.says(&[]);
            assert!(shown.contains(after), "{message}: {shown}");
            assert_eq!(site.0.sql(log), balance, "{message}");
            assert!(site.file_is_final(), "{message}");
        }
        if !struck {
            break;
        }
    }
    println!(
        "{fault:?}: {} moments, {interrupted} interrupted commands",
        message - 1
    );
    assert!(interrupted > 0);
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_killed_command_goes_on() {
    let _alone = alone();
    a_command_goes_on("killed", Fault::Kill);
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_command_without_its_answer_goes_on() {
    let _alone = alone();
    a_command_goes_on("cut", Fault::Cut);
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN, and strace"]
fn a_command_killed_between_two_changes_goes_on() {
    let _alone = alone();
    a_command_goes_on("changes", Fault::Change);
}

#[test]
fn the_other_command_lines_are_refused() {
    let _alone = alone();
    let run = |arguments: &[&str]| {
        let mut program = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        finish(program.args(arguments))
    };
    let form = "for one source:\n       solid-engine-server --config solid-engine.toml --outbox <name of a source>\n";
    let one = "one action at a time";
    for (arguments, why) in [
        ("--attach", form),
        ("--jobs-without-row keep", form),
        ("--outbox --release", form),
        ("--outbox orders --remove-marker", form),
        ("--outbox orders --attach --activate-partitions", form),
        ("--outbox orders --copy x", form),
        ("--outbox orders --release --confirm-irreversible x", form),
        (
            "--outbox orders --confirm x",
            "--confirm requires an action",
        ),
        ("--outbox orders --attach --release", one),
        (
            "--outbox orders --reconcile all",
            "--reconcile all: unknown value",
        ),
        (
            "--outbox orders --attach --replace",
            "--replace requires a value",
        ),
        ("--outbox orders --anything", "unknown argument: --anything"),
    ] {
        let words: Vec<&str> = arguments.split(' ').collect();
        let (code, text) = run(&words);
        assert_eq!(code, Some(2), "{arguments}: {text}");
        assert!(text.contains(why), "{arguments}: {text}");
    }
    let (code, text) = run(&["--outbox", "orders"]);
    assert_eq!(code, Some(2), "{text}");
    let unknown = "--outbox orders: the configuration has no source of this name";
    assert!(text.contains(unknown), "{text}");
    let (code, text) = run(&["--help"]);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("--outbox <name of a source>"), "{text}");
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_row_is_accounted_for_whatever_stops() {
    let _alone = alone();
    campaign::run();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn every_row_is_accounted_for_whatever_comes_back() {
    let _alone = alone();
    campaign::run_with_restores();
}
