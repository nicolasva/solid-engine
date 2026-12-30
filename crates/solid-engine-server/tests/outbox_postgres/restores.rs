//! Backups of the database and of the directory of an engine, as an operator makes them, and what their restores become. An engine that goes away for
//! good, and one that comes back. A job that may have been executed or lost waits for a decision: without it, nothing runs again.
use crate::program_common::{alone, finish};
use crate::proxy::{Fault, Proxy, FAR};
use crate::site::*;
use crate::{insert_numbers, numbers, ROW};
use solid_engine_core::NackKind;
use solid_engine_outbox::reconcile::{DECLARATION, REQUIRED};
use solid_engine_protocol::{Request, Response};
use solid_engine_storage::outbox::{name, Phase};
use std::fs;
use std::io::Write;
use std::process::Command;
use std::time::{Duration, Instant};

const SECOND: &str = "second";
const NOTHING: [&str; 0] = [];
const NOT_ITS_LINK: &str = "its link is not one of this engine, or not at its place";
/// States that an operator gives to a row that waits for a decision.
const NEVER: u8 = 4;
const AGAIN: u8 = 5;

/// How the database is saved.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Backup {
    /// All its files, while it works.
    Files,
    /// The same, then its journal up to a moment.
    Journal,
    /// The tables, as statements.
    Statements,
}

impl Backup {
    fn run(site: &Site, program: &str, arguments: &[&str]) {
        let done = Command::new(site.0.bin.join(program))
            .env_clear()
            .args(["-U", "admin", "-h"])
            .arg(&site.0.dir)
            .args(arguments)
            .status();
        assert!(done.unwrap().success(), "{program}");
    }

    /// What has to be there long before the moment to come back to.
    fn prepare(self, site: &Site) {
        if self == Self::Journal {
            let archive = site.data("archive");
            fs::create_dir(&archive).unwrap();
            let command = format!("cp %p {}/%f", archive.display());
            site.0.sql("ALTER SYSTEM SET archive_mode = on");
            site.0
                .sql(&format!("ALTER SYSTEM SET archive_command = '{command}'"));
            site.0.crash();
            site.0.up("");
            Self::Files.take(site);
        }
    }

    fn take(self, site: &Site) {
        let backup = site.data("backup");
        let backup = backup.to_str().unwrap();
        match self {
            Self::Files => {
                let arguments = ["-D", backup, "-c", "fast", "--no-sync"];
                Self::run(site, "pg_basebackup", &arguments);
            }
            Self::Journal => {
                let last = "SELECT pg_walfile_name(pg_create_restore_point('here'))";
                let last = site.0.sql(last);
                site.0.sql("SELECT pg_switch_wal()");
                let archived =
                    format!("SELECT last_archived_wal >= '{last}' FROM pg_stat_archiver");
                wait("the archive", || site.0.sql(&archived) == "t");
            }
            Self::Statements => {
                Self::run(site, "pg_dump", &["-n", "app", "-f", backup, "postgres"])
            }
        }
    }

    fn restore(self, site: &Site) {
        let (data, backup) = (site.data("data"), site.data("backup"));
        if self == Self::Statements {
            site.0.sql("DROP SCHEMA app CASCADE");
            site.0.psql(&["-f", backup.to_str().unwrap()]).unwrap();
            return;
        }
        site.0.crash();
        fs::remove_dir_all(&data).unwrap();
        fs::rename(backup, &data).unwrap();
        if self == Self::Journal {
            let archive = site.data("archive");
            let settings = data.join("postgresql.auto.conf");
            let mut settings = fs::OpenOptions::new().append(true).open(settings).unwrap();
            let command = format!("restore_command = 'cp {}/%f %p'", archive.display());
            let target = "recovery_target_name = 'here'\nrecovery_target_action = 'promote'";
            writeln!(settings, "{command}\n{target}").unwrap();
            fs::write(data.join("recovery.signal"), "").unwrap();
        }
        site.0.up("");
        let over = || site.0.sql("SELECT pg_is_in_recovery()") == "f";
        wait("the end of the recovery", over);
    }
}

/// The copy takes the place of the directory of the engine.
fn restore_engine(site: &Site, copy: &str) {
    fs::remove_dir_all(site.data(ENGINE)).unwrap();
    fs::rename(site.data(copy), site.data(ENGINE)).unwrap();
}

/// What no command can know: that this source comes from a copy, or that another engine still runs its jobs.
const MAYBE_A_COPY: &str = "If this database was restored from a backup, some of these rows may already have been executed. Declare it first: ";
const MAYBE_ANOTHER: &str =
    "If another engine has had this source since the backup, stop it first: ";
const NO_DOUBT: &str = "";

/// What a command says that it would do, and the doubt that it leaves to the operator.
fn asked(site: &Site, directory: &str, order: &[&str], parts: &[&str], doubt: &str) {
    let (code, text) = site.command(directory, order);
    assert_eq!(code, Some(0), "{text}");
    for part in parts {
        assert!(text.contains(&format!("\n{part}")), "{part}: {text}");
    }
    for other in [MAYBE_A_COPY, MAYBE_ANOTHER] {
        let is_said = text.contains(&format!("\n{other}"));
        assert_eq!(is_said, other == doubt, "{other}: {text}");
    }
}

/// The same order, for good.
fn order<'a>(order: &[&'a str], source: &'a str) -> Vec<&'a str> {
    [order, &["--confirm", source]].concat()
}

fn confirmed(site: &Site, directory: &str, arguments: &[&str]) {
    let source = site.control("source_id");
    let (code, text) = site.command(directory, &order(arguments, &source));
    assert_eq!(code, Some(0), "{text}");
}

/// The operator decides for a row.
fn decide(site: &Site, row: usize, state: u8) {
    let row = format!("state = 3 AND payload = 'row {row:03}'");
    let update = format!("UPDATE app.solid_engine_outbox SET state = {state} WHERE {row}");
    assert_eq!(site.0.sql(&format!("{update} RETURNING 1")), "1", "{row}");
}

/// What the server says of the source in the end, once it does not try again.
fn last_word(server: &Server) -> String {
    let last = || {
        let printed = server.printed.lock().unwrap();
        let mut lines = printed
            .lines()
            .filter_map(|l| l.strip_prefix("source orders: "));
        lines
            .find(|l| !l.ends_with("Trying again"))
            .map(String::from)
    };
    wait("the last word", || last().is_some());
    last().unwrap()
}

/// The server says why the source is closed, and no job of it starts.
fn stays_closed(site: &Site, directory: &str, why: &str) {
    let server = site.start(&mut site.program(directory, ORDERS));
    server.says(why);
    assert!(claim(&mut server.client(), MAILS, 100).is_none());
    server.stop();
}

fn has_states(site: &Site, states: &str) {
    wait(states, || site.states() == states);
}

/// The engine still knows the jobs of the rows that have come since the backup, and those that have run.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_restored_database_runs_nothing_again() {
    let _alone = alone();
    for kind in [Backup::Files, Backup::Journal, Backup::Statements] {
        let site = Site::attached("database");
        kind.prepare(&site);
        let server = site.serve();
        insert_numbers(&site, 1, 3);
        assert_eq!(server.runs(&site), numbers(1, 3));
        server.stop();
        insert_numbers(&site, 4, 6);
        kind.take(&site);
        let server = site.serve();
        assert_eq!(server.runs(&site), numbers(4, 6));
        insert_numbers(&site, 7, 8);
        let ran = run(&mut server.client(), MAILS);
        server.stop();
        kind.restore(&site);
        assert_eq!(site.states(), "1 1 1 0 0 0", "{kind:?}");

        stays_closed(&site, ENGINE, NOT_ITS_LINK);
        let engine = ["--reconcile", "engine"];
        site.refused(ENGINE, &engine, "the source comes from a copy");
        let source = ["--reconcile", "source"];
        let parts = [
            "rows that wait for a decision: 3\n",
            "jobs without a row: 1, the first ones: ",
        ];
        asked(&site, ENGINE, &source, &parts, MAYBE_ANOTHER);
        let identity = site.control("source_id");
        let undecided = order(&source, &identity);
        let why = "1 jobs have no row. Say what becomes of them";
        site.refused(ENGINE, &undecided, why);
        let keep = [&source[..], &["--jobs-without-row", "keep"]].concat();
        confirmed(&site, ENGINE, &keep);

        let server = site.serve();
        let left: Vec<_> = numbers(7, 8).into_iter().filter(|r| *r != ran).collect();
        assert_eq!(server.runs(&site), left, "{kind:?}");
        assert_eq!(site.states(), "1 1 1 3 3 3");
        decide(&site, 4, AGAIN);
        decide(&site, 5, NEVER);
        insert_numbers(&site, 9, 9);
        assert_eq!(server.runs(&site), ["row 004", "row 009"]);
        assert_eq!(site.states(), "1 1 1 1 4 3 1");
        server.stop();
        assert!(site.says(&[]).contains("both sides have the same history"));
    }
}

/// The rows say what has ended since the copy. The jobs that had not ended may have run.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_engine_that_comes_back_from_a_copy_runs_nothing_again() {
    let _alone = alone();
    for is_marked in [true, false] {
        let site = Site::attached("engine-copy");
        let server = site.serve();
        insert_numbers(&site, 1, 2);
        assert_eq!(server.runs(&site), numbers(1, 2));
        insert_numbers(&site, 3, 3);
        has_states(&site, "1 1 1");
        // Its files are those of one moment.
        server.signal("-STOP");
        site.copy(ENGINE, "copy");
        server.signal("-CONT");
        if is_marked {
            fs::write(site.data("copy").join("outbox/COPY"), "").unwrap();
        }
        assert_eq!(server.runs(&site), numbers(3, 3));
        insert_numbers(&site, 4, 4);
        assert_eq!(server.runs(&site), numbers(4, 4));
        insert_numbers(&site, 5, 5);
        has_states(&site, "1 1 1 1 1");
        drop(server);
        insert_numbers(&site, 6, 6);
        restore_engine(&site, "copy");

        let (closed, not_the_source) = match is_marked {
            true => ("outbox/COPY is there", "outbox/COPY is in its directory"),
            false => (NOT_ITS_LINK, "the engine comes from a copy"),
        };
        stays_closed(&site, ENGINE, closed);
        site.refused(ENGINE, &["--reconcile", "source"], not_the_source);
        let engine = ["--reconcile", "engine"];
        let parts = [
            "rows that wait for a decision: 1\n",
            "jobs that disappear: 1\n",
        ];
        asked(&site, ENGINE, &engine, &parts, NO_DOUBT);
        confirmed(&site, ENGINE, &engine);
        assert!(!site.data(ENGINE).join("outbox/COPY").exists());

        let server = site.serve();
        assert_eq!(server.runs(&site), numbers(6, 6));
        assert_eq!(site.states(), "1 1 1 1 3 1");
        decide(&site, 5, AGAIN);
        assert_eq!(server.runs(&site), numbers(5, 5));
        server.stop();
    }
}

/// Only a whole copy of the directory is a backup. Without `outbox/`, the journals are older than the file of the source, which says so: the first
/// program that reads them sees it, server or command.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn journals_that_come_back_alone_are_seen() {
    let _alone = alone();
    for server_first in [true, false] {
        let site = Site::attached("journals");
        let serve = |from, to| {
            let server = site.serve();
            insert_numbers(&site, from, to);
            assert_eq!(server.runs(&site), numbers(from, to));
            server.stop();
        };
        serve(1, 3);
        site.copy(ENGINE, "copy");
        serve(4, 6);
        // The job of this row is only in the last journals.
        let server = site.serve();
        insert_numbers(&site, 7, 7);
        has_states(&site, "1 1 1 1 1 1 1");
        server.stop();
        let [engine, copy] = [ENGINE, "copy"].map(|d| site.data(d).join("outbox"));
        fs::remove_dir_all(&copy).unwrap();
        fs::rename(engine, copy).unwrap();
        restore_engine(&site, "copy");

        if server_first {
            stays_closed(&site, ENGINE, "It requires a reconciliation");
        } else {
            let age = "these files are not of the same age";
            site.refused(ENGINE, &["--reconcile", "source"], age);
        }
        let engine = ["--reconcile", "engine"];
        let parts = ["rows that wait for a decision: 1\n"];
        asked(&site, ENGINE, &engine, &parts, NO_DOUBT);
        confirmed(&site, ENGINE, &engine);
        serve(8, 9);
        assert_eq!(site.states(), "1 1 1 1 1 1 3 1 1");
    }
}

/// An engine that has given the source up can take it again, but not with journals older than what it has said.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn older_journals_are_refused() {
    let _alone = alone();
    let site = Site::attached("older");
    for (from, to) in [(1, 3), (4, 6)] {
        site.copy(ENGINE, &format!("before {from}"));
        let server = site.serve();
        insert_numbers(&site, from, to);
        assert_eq!(server.runs(&site), numbers(from, to));
        server.stop();
    }
    let age = "these files are not of the same age";
    let journals_come_back = || {
        site.copy("before 4", "mixed");
        fs::remove_dir_all(site.data("mixed").join("outbox")).unwrap();
        copy(
            &site.data(ENGINE).join("outbox"),
            &site.data("mixed").join("outbox"),
        );
    };
    journals_come_back();
    site.refused("mixed", &["--release"], age);
    let (code, shown) = site.command("mixed", &[]);
    assert_eq!(code, Some(0), "{shown}");
    assert!(shown.contains(age) && shown.contains(REQUIRED), "{shown}");
    site.confirmed("--release");
    fs::remove_dir_all(site.data("mixed")).unwrap();
    journals_come_back();
    site.refused("mixed", &["--attach"], age);
}

/// Neither side knows what has happened since. The copy of the engine has its marker, or the operator declares the restore in the source.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn both_sides_that_come_back_from_copies_run_nothing_again() {
    let _alone = alone();
    for is_marked in [true, false] {
        let site = Site::attached("both");
        let server = site.serve();
        insert_numbers(&site, 1, 2);
        assert_eq!(server.runs(&site), numbers(1, 2));
        insert_numbers(&site, 3, 3);
        has_states(&site, "1 1 1");
        server.stop();
        insert_numbers(&site, 4, 4);
        Backup::Files.take(&site);
        site.copy(ENGINE, "copy");
        if is_marked {
            fs::write(site.data("copy").join("outbox/COPY"), "").unwrap();
        }
        let server = site.serve();
        assert_eq!(server.runs(&site), numbers(3, 4));
        server.stop();
        Backup::Files.restore(&site);
        restore_engine(&site, "copy");
        if !is_marked {
            let declaration = format!("SET search_path = app; {DECLARATION}");
            site.0.sql(&declaration);
        }

        let closed = match is_marked {
            true => "outbox/COPY is there",
            false => "a restore was declared in the source",
        };
        stays_closed(&site, ENGINE, closed);
        let both = ["--reconcile", "both"];
        let parts = ["rows that wait for a decision: 2\n", "jobs held again: 1\n"];
        asked(&site, ENGINE, &both, &parts, MAYBE_ANOTHER);
        confirmed(&site, ENGINE, &both);
        let server = site.serve();
        assert_eq!(server.runs(&site), NOTHING);
        assert_eq!(site.states(), "1 1 3 3");
        decide(&site, 3, AGAIN);
        decide(&site, 4, NEVER);
        assert_eq!(server.runs(&site), numbers(3, 3));
        assert_eq!(site.states(), "1 1 1 4");
        server.stop();
    }
}

/// The limits of the documentation, with copies that have no marker and that nobody declares. More than one mark after a copy, the restore is seen.
/// Without any, nothing shows it: a job runs again in silence. This is not wanted, only true: the documentation has to say it.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_restore_that_nobody_declares_is_seen_after_two_marks() {
    let _alone = alone();
    for (engine, source, marks_between) in [
        (true, true, false),
        (true, true, true),
        (true, false, false),
        (true, false, true),
        (false, true, false),
        (false, true, true),
    ] {
        let case = format!("engine {engine}, source {source}, marks {marks_between}");
        let site = Site::attached("undeclared");
        let works = || {
            let server = site.serve();
            insert_numbers(&site, 2, 3);
            assert_eq!(server.runs(&site), numbers(1, 3));
            server.stop();
        };
        let server = site.serve();
        insert_numbers(&site, 1, 1);
        has_states(&site, "1");
        server.stop();
        // The job of the first row has not run yet.
        let marks = || site.control("marks").parse::<usize>().unwrap();
        let before = marks();
        if engine {
            site.copy(ENGINE, "copy");
        }
        if marks_between && engine && source {
            works();
            assert!(marks() > before + 1);
        }
        if source {
            Backup::Files.take(&site);
        }
        if marks_between && !(engine && source) {
            works();
            assert!(marks() > before + 1);
        }
        if engine && source && !marks_between {
            // Both copies are of the same history, and this one goes on.
            let server = site.serve();
            assert_eq!(server.runs(&site), numbers(1, 1), "{case}");
            server.stop();
        }
        if source {
            Backup::Files.restore(&site);
        }
        if engine {
            restore_engine(&site, "copy");
        }
        if marks_between {
            stays_closed(&site, ENGINE, NOT_ITS_LINK);
        } else {
            let server = site.serve();
            assert_eq!(server.runs(&site), numbers(1, 1), "{case}");
            server.stop();
        }
    }
}

/// The source goes to another engine. The directory of the former one proves that it has stopped, and says from then on that it has nothing to serve.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_engine_that_goes_away_for_good_is_replaced() {
    let _alone = alone();
    let site = Site::attached("replaced");
    site.start(&mut site.program(SECOND, "")).stop();
    let first = site.control("engine_id");
    let [first_data, second_data] = [ENGINE, SECOND].map(|d| site.data(d).display().to_string());
    let server = site.serve();
    insert_numbers(&site, 1, 1);
    assert_eq!(server.runs(&site), numbers(1, 1));
    insert_numbers(&site, 2, 2);
    has_states(&site, "1 1");
    server.stop();
    insert_numbers(&site, 3, 3);

    let owner = format!("it belongs to the engine {first}");
    site.refused(SECOND, &["--attach"], &owner);
    let replace = |engine| ["--attach", "--replace", engine, "--former-directory"];
    let first_out = [&replace(&first)[..], &[&first_data]].concat();
    let wrong = [&replace("another one")[..], &[&first_data]].concat();
    site.refused(SECOND, &wrong, &owner);
    // It still runs, even without its database.
    let mut program = site.program(ENGINE, ORDERS);
    let server = site.start(program.env("ORDERS_URL", "host=/nowhere user=relay"));
    site.refused(SECOND, &first_out, "is locked by another process");
    server.stop();
    let marker = site.data(ENGINE).join("outbox/COPY");
    fs::write(&marker, "").unwrap();
    site.refused(SECOND, &first_out, "a copy says nothing of its original");
    fs::remove_file(&marker).unwrap();
    asked(
        &site,
        SECOND,
        &first_out,
        &["rows that wait for a decision: 1\n"],
        NO_DOUBT,
    );
    confirmed(&site, SECOND, &first_out);

    let server = site.start(&mut site.program(SECOND, ORDERS));
    assert_eq!(server.runs(&site), numbers(3, 3));
    assert_eq!(site.states(), "1 3 1");
    decide(&site, 2, AGAIN);
    assert_eq!(server.runs(&site), numbers(2, 2));
    server.stop();
    let aside = "an order has given it to another engine: this directory must stay aside";
    stays_closed(&site, ENGINE, aside);
    let second = site.control("engine_id");
    let second_out = [&replace(&second)[..], &[&second_data]].concat();
    for order in [
        &["--attach"][..],
        &["--release"],
        &["--reconcile", "both"],
        &second_out,
    ] {
        site.refused(ENGINE, order, aside);
    }
}

/// Nobody has the directory of the former engine: an operator says that it is out.
#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_engine_that_was_said_to_be_isolated_delivers_nothing_more() {
    let _alone = alone();
    let site = Site::attached("isolated");
    site.start(&mut site.program(SECOND, "")).stop();
    let (source, first) = (site.control("source_id"), site.control("engine_id"));
    let server = site.serve();
    insert_numbers(&site, 1, 1);
    assert_eq!(server.runs(&site), numbers(1, 1));
    insert_numbers(&site, 2, 2);
    has_states(&site, "1 1");

    let isolated = [
        "--attach",
        "--replace",
        &first,
        "--isolated",
        "its machine is off",
    ];
    let busy = "another session has the lock of this source, which belongs to the engine";
    site.refused(SECOND, &isolated, busy);
    // It has only lost its connection: the command sees it come back.
    server.signal("-STOP");
    site.disconnect();
    std::thread::scope(|s| {
        let command = s.spawn(|| site.command(SECOND, &order(&isolated, &source)));
        let observes = "SELECT count(*) FROM pg_stat_activity WHERE usename = 'relay' AND query LIKE '%pg_locks%'";
        wait("the observation", || site.0.sql(observes) == "1");
        server.signal("-CONT");
        let (code, text) = command.join().unwrap();
        assert_eq!(code, Some(2), "{text}");
        let runs = "the former engine still serves the source";
        assert!(text.contains(runs), "{text}");
    });
    assert_eq!(site.control("engine_id"), first);
    insert_numbers(&site, 3, 3);
    has_states(&site, "1 1 1");

    // It is away for longer than the observation.
    server.signal("-STOP");
    site.disconnect();
    insert_numbers(&site, 4, 4);
    let parts = ["rows that wait for a decision: 2\n"];
    asked(&site, SECOND, &isolated, &parts, MAYBE_A_COPY);
    let start = Instant::now();
    confirmed(&site, SECOND, &isolated);
    let looked = start.elapsed();
    assert!(looked >= Duration::from_secs(30), "{looked:?}");
    let second = site.start(&mut site.program(SECOND, ORDERS));
    assert_eq!(second.runs(&site), numbers(4, 4));
    assert_eq!(site.states(), "1 3 3 1");
    // What the operator has said was false. This engine has nothing more from the source, and still has the jobs that it had released.
    server.signal("-CONT");
    server.says(&format!("opening: {busy}"));
    let mut client = server.client();
    let mut late = [(); 2].map(|()| run(&mut client, MAILS));
    late.sort_unstable();
    assert_eq!(late, numbers(2, 3)[..]);
    insert_numbers(&site, 5, 5);
    assert_eq!(second.runs(&site), numbers(5, 5));
    assert!(claim(&mut client, MAILS, 100).is_none());
    second.stop();
    server.says(&format!(
        "it belongs to the engine {}",
        site.control("engine_id")
    ));
    server.stop();

    // It only comes back by an order. The rows that wait may have run since its last mark.
    insert_numbers(&site, 6, 6);
    let (second, data) = (site.control("engine_id"), site.data(SECOND));
    let data = data.to_str().unwrap();
    let back = ["--attach", "--replace", &second, "--former-directory", data];
    confirmed(&site, ENGINE, &back);
    let server = site.serve();
    assert_eq!(server.runs(&site), NOTHING);
    assert_eq!(site.states(), "1 3 3 1 1 3");
    decide(&site, 6, AGAIN);
    assert_eq!(server.runs(&site), numbers(6, 6));
    server.stop();
}

/// Each command that changes the history of a source loses one of its messages with the database, or is killed between two changes of its files, each
/// one in turn. It is given again, and the end is the same as without any interruption.
fn the_end_is_the_same(name: &str, fault: Fault) {
    const TABLES: [&str; 3] = ["_source", "", "_log"];
    let site = Site::attached(name);
    site.start(&mut site.program(SECOND, "")).stop();
    let (source, first) = (site.control("source_id"), site.control("engine_id"));
    // One job of each kind: over, dead, dead without its row saying so, to run, to run without its row, held. Two rows wait, one of them in vain.
    let server = site.serve();
    insert_numbers(&site, 1, 5);
    site.insert(ROW, "VALUES ('letters', 'nobody has this channel')");
    has_states(&site, "2:4 1 1 1 1 1");
    let mut client = server.client();
    run(&mut client, MAILS);
    let kill = |client: &mut Worker| {
        let job = claim(client, MAILS, 40_000).unwrap();
        let fail = Request::NackJob {
            reservation: reservation(&job),
            kind: NackKind::Fail,
        };
        assert!(matches!(client.call(&fail), Ok(Response::Nack)));
    };
    kill(&mut client);
    server.stop();
    let server = site.serve_until_quiet(ORDERS);
    let mut other = Psql::open(&site);
    other.run("BEGIN; SELECT FROM app.solid_engine_outbox_source FOR UPDATE");
    insert_numbers(&site, 6, 6);
    // Its job is held, and its mark waits.
    site.waits_in("\nWITH s AS MATERIALIZED (");
    kill(&mut server.client());
    drop(server);
    drop(other);
    let (_, id) = site.jobs(ENGINE).released[0];
    let table = "app.solid_engine_outbox";
    site.0.sql(&format!(
        "DELETE FROM {table} WHERE id = '{}'",
        self::name(id)
    ));
    insert_numbers(&site, 7, 7);
    let jobs = site.jobs(ENGINE);
    let kinds = [jobs.held.len(), jobs.released.len(), jobs.dead.len()];
    assert_eq!(kinds, [1, 2, 2], "{jobs:?}");

    for directory in [ENGINE, SECOND] {
        site.copy(directory, &format!("{directory} before"));
    }
    let save = TABLES.map(|t| format!("CREATE TABLE before.t{t} AS TABLE {table}{t}"));
    site.0
        .sql(&format!("CREATE SCHEMA before; {}", save.join("; ")));
    let begin = |is_restored: bool| {
        for directory in [ENGINE, SECOND] {
            fs::remove_dir_all(site.data(directory)).unwrap();
            site.copy(&format!("{directory} before"), directory);
        }
        let back = TABLES.map(|t| {
            format!("DELETE FROM {table}{t}; INSERT INTO {table}{t} SELECT * FROM before.t{t}")
        });
        site.0.sql(&back.join("; "));
        if is_restored {
            site.0.sql(&format!("SET search_path = app; {DECLARATION}"));
        }
    };
    // The numbers of the marks are dates, and the second engine gets its identity from a command.
    let end = || {
        let rows = format!(
            "SELECT payload, r.state, r.mark = c.marks, r.mark <= finished FROM {table} r, {table}_source c ORDER BY 1"
        );
        let control = format!(
            "SELECT state, engine_id = '{first}', last_mark = marks, last_count, finished FROM {table}_source"
        );
        // Only the reconciliation of both sides does everything again after its transaction, and says it again.
        let log = format!(
            "SELECT action, statement, count(*) = 1 OR statement LIKE 'restored: both%' FROM {table}_log GROUP BY 1, 2 ORDER BY min(at)"
        );
        let tables = [rows, control, log].map(|t| site.0.sql(&t));
        let jobs = [ENGINE, SECOND].map(|directory| {
            let mut jobs = site.jobs(directory);
            jobs.held.sort_unstable();
            jobs.released.sort_unstable();
            jobs.dead.sort_unstable();
            format!("{jobs:?}")
        });
        (tables, jobs)
    };

    let proxy = Proxy::start(&site);
    let data = site.data(ENGINE);
    let replace = [
        "--attach",
        "--replace",
        &first,
        "--former-directory",
        data.to_str().unwrap(),
    ];
    for (directory, action) in [
        (SECOND, &replace[..]),
        (ENGINE, &["--reconcile", "engine"]),
        (
            ENGINE,
            &["--reconcile", "source", "--jobs-without-row", "keep"],
        ),
        (
            ENGINE,
            &["--reconcile", "both", "--jobs-without-row", "drop"],
        ),
    ] {
        let is_restored = directory == ENGINE;
        let action = order(action, &source);
        begin(is_restored);
        let mut whole = site.program(directory, ORDERS);
        proxy.between(&mut whole, fault, FAR);
        let (code, text) = finish(whole.args(["--outbox", "orders"]).args(&action));
        assert_eq!(code, Some(0), "{text}");
        let (expected, messages) = (end(), proxy.count(FAR));
        // Rows: held, not read yet, refused, over, dead, dead without its row saying so, to run. The last mark that is finished does not have those
        // of the first one: only an engine that has them says what is over. A source that was restored may have rows that were delivered since.
        // Jobs of the first engine: held, and ready to run. The one without its row disappears, unless it must be kept.
        let (states, kinds) = match action[1] {
            "engine" => ("0 0 1 2 3 3 6", [2, 0]),
            "source" => ("0 1 1 3 3 3 6", [1, 2]),
            "both" => ("3 3 3 3 3 3 6", [2, 0]),
            _ => ("0 0 2 3 3 3 6", [1, 2]),
        };
        let jobs = site.jobs(ENGINE);
        assert_eq!([jobs.held.len(), jobs.released.len()], kinds, "{action:?}");
        let states_now = format!("SELECT string_agg(state::text, ' ' ORDER BY state) FROM {table}");
        assert_eq!(site.0.sql(&states_now), states, "{action:?}");
        let date = "SELECT marks > extract(epoch FROM now() - interval '1 hour') * 1000000";
        assert_eq!(site.0.sql(&format!("{date} FROM {table}_source")), "t");
        // The first messages are those of an opening, which changes nothing: some of them are enough.
        let some = |m: &usize| m.is_multiple_of(9) || m + 25 > messages;
        let is_chosen = |m: &usize| fault == Fault::Change || some(m);
        for message in (1..).filter(is_chosen) {
            begin(is_restored);
            let mut program = site.program(directory, ORDERS);
            program.args(["--outbox", "orders"]).args(&action);
            if !proxy.interrupt(&mut program, fault, message) {
                assert_eq!(end(), expected, "{action:?}");
                let moments = message - 1;
                println!("{fault:?}, {}: {moments} moments", action[..2].join(" "));
                break;
            }
            // No job of the source starts in between. Until its directory says that it is out, the former engine still has the source.
            let is_over = site.command(directory, &[]).1.contains("the same history");
            let is_closed = is_restored || site.file().phase == Phase::GivenUp;
            if message % 4 == 0 && is_closed && !is_over {
                let server = site.start(&mut site.program(ENGINE, ORDERS));
                let said = last_word(&server);
                assert!(!said.starts_with("open"), "{message}: {said}");
                server.stop();
            }
            let (code, text) = site.command(directory, &action);
            let is_done = [
                "both sides have the same history",
                "it already belongs to this engine",
            ];
            let is_done = is_done.iter().any(|done| text.contains(done));
            assert_eq!(code == Some(0), !is_over, "{message}: {text}");
            assert_eq!(is_done, is_over, "{message}: {text}");
            assert_eq!(end(), expected, "{action:?}, {message}");
        }
    }
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_killed_reconciliation_goes_on() {
    let _alone = alone();
    the_end_is_the_same("reconciled-killed", Fault::Kill);
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_reconciliation_without_its_answer_goes_on() {
    let _alone = alone();
    the_end_is_the_same("reconciled-cut", Fault::Cut);
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN, and strace"]
fn a_reconciliation_killed_between_two_changes_goes_on() {
    let _alone = alone();
    the_end_is_the_same("reconciled-changes", Fault::Change);
}
