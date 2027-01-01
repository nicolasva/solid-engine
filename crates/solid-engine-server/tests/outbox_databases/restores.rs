//! Backups of the database and of the directory of an engine, as an operator makes them, and what their restores become. An engine that goes away for
//! good, and one that comes back. A job that may have been executed or lost waits for a decision: without it, nothing runs again.
use super::commands::Interruptions;
use super::*;
use solid_engine_core::now_ms;
use solid_engine_outbox::reconcile::REQUIRED;
use solid_engine_storage::outbox::{name, Phase};
use std::fs;

/// The engine that takes the place of the first one.
pub const SECOND: &str = "second";
pub const NOTHING: [&str; 0] = [];
const ROW: &str = "channel, payload";
pub const NOT_ITS_LINK: &str = "its link is not one of this engine, or not at its place";
/// States that an operator gives to a row that waits for a decision.
pub const NEVER: u8 = 4;
pub const AGAIN: u8 = 5;

/// The copy takes the place of the directory of the engine.
fn restore_engine(site: &impl Source, copy: &str) {
    fs::remove_dir_all(site.data(ENGINE)).unwrap();
    fs::rename(site.data(copy), site.data(ENGINE)).unwrap();
}

/// What no command can know: that this source comes from a copy, or that another engine still runs its jobs.
pub const MAYBE_A_COPY: &str = "If this database was restored from a backup, some of these rows may already have been executed. Declare it first: ";
const MAYBE_ANOTHER: &str =
    "If another engine has had this source since the backup, stop it first: ";
pub const NO_DOUBT: &str = "";

/// What a command says that it would do, and the doubt that it leaves to the operator.
pub fn asked(site: &impl Source, directory: &str, order: &[&str], parts: &[&str], doubt: &str) {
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
pub fn order<'a>(order: &[&'a str], source: &'a str) -> Vec<&'a str> {
    [order, &["--confirm", source]].concat()
}

pub fn confirmed(site: &impl Source, directory: &str, arguments: &[&str]) {
    let source = site.control("source_id");
    let (code, text) = site.command(directory, &order(arguments, &source));
    assert_eq!(code, Some(0), "{text}");
}

/// The operator decides for a row.
pub fn decide<S: Source>(site: &S, row: usize, state: u8) {
    let payload = site.payload(&format!("row {row:03}"));
    let table = S::TABLE;
    let waits = format!("SELECT count(*) FROM {table} WHERE state = 3 AND payload = {payload}");
    assert_eq!(site.sql(&waits), "1", "{row}");
    site.sql(&format!(
        "UPDATE {table} SET state = {state} WHERE payload = {payload}"
    ));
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
fn stays_closed<S: Source>(site: &S, directory: &str, why: &str) {
    let server = site.start(&mut site.program(directory, S::ORDERS));
    server.says(why);
    assert!(claim(&mut server.client(), MAILS, 100).is_none());
    server.stop();
}

pub fn has_states(site: &impl Source, states: &str) {
    wait(states, || site.states() == states);
}

/// The engine still knows the jobs of the rows that have come since the backup, and those that have run.
pub fn a_restored_database_runs_nothing_again<S: Source>() {
    for &kind in S::BACKUPS {
        let site = S::attached("database");
        site.prepare(kind);
        let server = site.serve();
        site.insert_numbers(1, 3);
        assert_eq!(server.runs(&site), numbers(1, 3));
        server.stop();
        site.insert_numbers(4, 6);
        site.take(kind);
        let server = site.serve();
        assert_eq!(server.runs(&site), numbers(4, 6));
        site.insert_numbers(7, 8);
        let ran = run(&mut server.client(), MAILS);
        server.stop();
        site.restore(kind);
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
        site.insert_numbers(9, 9);
        assert_eq!(server.runs(&site), ["row 004", "row 009"]);
        assert_eq!(site.states(), "1 1 1 1 4 3 1");
        server.stop();
        assert!(site.says(&[]).contains("both sides have the same history"));
    }
}

/// The rows say what has ended since the copy. The jobs that had not ended may have run.
pub fn an_engine_that_comes_back_from_a_copy_runs_nothing_again<S: Source>() {
    for is_marked in [true, false] {
        let site = S::attached("engine-copy");
        let server = site.serve();
        site.insert_numbers(1, 2);
        assert_eq!(server.runs(&site), numbers(1, 2));
        site.insert_numbers(3, 3);
        has_states(&site, "1 1 1");
        // Its files are those of one moment.
        server.signal("-STOP");
        site.copy(ENGINE, "copy");
        server.signal("-CONT");
        if is_marked {
            fs::write(site.data("copy").join("outbox/COPY"), "").unwrap();
        }
        assert_eq!(server.runs(&site), numbers(3, 3));
        site.insert_numbers(4, 4);
        assert_eq!(server.runs(&site), numbers(4, 4));
        site.insert_numbers(5, 5);
        has_states(&site, "1 1 1 1 1");
        drop(server);
        site.insert_numbers(6, 6);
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
pub fn journals_that_come_back_alone_are_seen<S: Source>() {
    for server_first in [true, false] {
        let site = S::attached("journals");
        let serve = |from, to| {
            let server = site.serve();
            site.insert_numbers(from, to);
            assert_eq!(server.runs(&site), numbers(from, to));
            server.stop();
        };
        serve(1, 3);
        site.copy(ENGINE, "copy");
        serve(4, 6);
        // The job of this row is only in the last journals.
        let server = site.serve();
        site.insert_numbers(7, 7);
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
pub fn older_journals_are_refused<S: Source>() {
    let site = S::attached("older");
    for (from, to) in [(1, 3), (4, 6)] {
        site.copy(ENGINE, &format!("before {from}"));
        let server = site.serve();
        site.insert_numbers(from, to);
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
pub fn both_sides_that_come_back_from_copies_run_nothing_again<S: Source>() {
    for is_marked in [true, false] {
        let site = S::attached("both");
        let server = site.serve();
        site.insert_numbers(1, 2);
        assert_eq!(server.runs(&site), numbers(1, 2));
        site.insert_numbers(3, 3);
        has_states(&site, "1 1 1");
        server.stop();
        site.insert_numbers(4, 4);
        site.take(S::BACKUPS[0]);
        site.copy(ENGINE, "copy");
        if is_marked {
            fs::write(site.data("copy").join("outbox/COPY"), "").unwrap();
        }
        let server = site.serve();
        assert_eq!(server.runs(&site), numbers(3, 4));
        server.stop();
        site.restore(S::BACKUPS[0]);
        restore_engine(&site, "copy");
        if !is_marked {
            site.declare();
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
pub fn a_restore_that_nobody_declares_is_seen_after_two_marks<S: Source>() {
    for (engine, source, marks_between) in [
        (true, true, false),
        (true, true, true),
        (true, false, false),
        (true, false, true),
        (false, true, false),
        (false, true, true),
    ] {
        let case = format!("engine {engine}, source {source}, marks {marks_between}");
        let site = S::attached("undeclared");
        let works = || {
            let server = site.serve();
            site.insert_numbers(2, 3);
            assert_eq!(server.runs(&site), numbers(1, 3));
            server.stop();
        };
        let server = site.serve();
        site.insert_numbers(1, 1);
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
            site.take(S::BACKUPS[0]);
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
            site.restore(S::BACKUPS[0]);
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
pub fn an_engine_that_goes_away_for_good_is_replaced<S: Source>() {
    let site = S::attached("replaced");
    site.start(&mut site.program(SECOND, "")).stop();
    let first = site.control("engine_id");
    let [first_data, second_data] = [ENGINE, SECOND].map(|d| site.data(d).display().to_string());
    let server = site.serve();
    site.insert_numbers(1, 1);
    assert_eq!(server.runs(&site), numbers(1, 1));
    site.insert_numbers(2, 2);
    has_states(&site, "1 1");
    server.stop();
    site.insert_numbers(3, 3);

    let owner = format!("it belongs to the engine {first}");
    site.refused(SECOND, &["--attach"], &owner);
    let replace = |engine| ["--attach", "--replace", engine, "--former-directory"];
    let first_out = [&replace(&first)[..], &[&first_data]].concat();
    let wrong = [&replace("another one")[..], &[&first_data]].concat();
    site.refused(SECOND, &wrong, &owner);
    // It still runs, even without its database.
    let server = site.start(&mut site.without_its_database());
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

    let server = site.start(&mut site.program(SECOND, S::ORDERS));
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

/// Each command that changes the history of a source loses one of its messages with the database, or is killed between two changes of its files, each
/// one in turn. It is given again, and the end is the same as without any interruption.
pub fn the_end_is_the_same<S: Source>(name: &str, interruptions: impl FnOnce(&S) -> Interruptions) {
    const TABLES: [&str; 3] = ["_source", "", "_log"];
    let site = S::attached(name);
    site.start(&mut site.program(SECOND, "")).stop();
    let (source, first) = (site.control("source_id"), site.control("engine_id"));
    // One job of each kind: over, dead, dead without its row saying so, to run, to run without its row, held. Two rows wait, one of them in vain.
    let server = site.serve();
    site.insert_numbers(1, 5);
    site.insert(
        ROW,
        &format!(
            "VALUES ('letters', {})",
            site.payload("nobody has this channel")
        ),
    );
    has_states(&site, "2:4 1 1 1 1 1");
    let mut client = server.client();
    run(&mut client, MAILS);
    let kill = |client: &mut Worker| {
        let job = claim(client, MAILS, 40_000).unwrap();
        give_up(client, &job);
    };
    kill(&mut client);
    server.stop();
    let server = site.serve_until_quiet(S::ORDERS);
    site.hold_the_next_row(server, 6, |server| {
        kill(&mut server.client());
        drop(server);
    });
    let (_, id) = site.jobs(ENGINE).released[0];
    let (table, id) = (S::TABLE, site.identity(&self::name(id)));
    site.sql(&format!("DELETE FROM {table} WHERE id = {id}"));
    site.insert_numbers(7, 7);
    let jobs = site.jobs(ENGINE);
    let kinds = [jobs.held.len(), jobs.released.len(), jobs.dead.len()];
    assert_eq!(kinds, [1, 2, 2], "{jobs:?}");

    for directory in [ENGINE, SECOND] {
        site.copy(directory, &format!("{directory} before"));
    }
    let save =
        TABLES.map(|t| format!("CREATE TABLE {table}{t}_before AS SELECT * FROM {table}{t}"));
    site.sql(&save.join("; "));
    let begin = |is_restored: bool| {
        for directory in [ENGINE, SECOND] {
            fs::remove_dir_all(site.data(directory)).unwrap();
            site.copy(&format!("{directory} before"), directory);
        }
        let back = TABLES.map(|t| {
            format!(
                "DELETE FROM {table}{t}; INSERT INTO {table}{t} SELECT * FROM {table}{t}_before"
            )
        });
        site.sql(&back.join("; "));
        if is_restored {
            site.declare();
        }
    };
    // The numbers of the marks are dates, and the second engine gets its identity from a command.
    let end = || {
        let first = site.identity(&first);
        let rows = format!(
            "SELECT payload, r.state, r.mark = c.marks, r.mark <= finished FROM {table} r, {table}_source c ORDER BY 1"
        );
        let control = format!(
            "SELECT state, engine_id = {first}, last_mark = marks, last_count, finished FROM {table}_source"
        );
        // Only the reconciliation of both sides does everything again after its transaction, and says it again.
        let log = format!(
            "SELECT action, statement, count(*) = 1 OR statement LIKE 'restored: both%' FROM {table}_log GROUP BY 1, 2 ORDER BY min(at)"
        );
        let tables = [rows, control, log].map(|t| site.sql(&t));
        let jobs = [ENGINE, SECOND].map(|directory| {
            let mut jobs = site.jobs(directory);
            jobs.held.sort_unstable();
            jobs.released.sort_unstable();
            jobs.dead.sort_unstable();
            format!("{jobs:?}")
        });
        (tables, jobs)
    };

    let interruptions = interruptions(&site);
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
        let mut whole = site.program(directory, S::ORDERS);
        whole.args(["--outbox", "orders"]).args(&action);
        let moments = (interruptions.count)(&mut whole);
        let expected = end();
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
        let states_now = format!("SELECT state FROM {table} ORDER BY state");
        assert_eq!(
            site.sql(&states_now).replace('\n', " "),
            states,
            "{action:?}"
        );
        let (marks, hour) = (site.control("marks"), 3_600_000);
        assert!(marks.parse::<u64>().unwrap() > (now_ms() - hour) * 1000);
        // The first moments can be those of an opening, which changes nothing: some of them are enough.
        let is_chosen = |m: &usize| moments.is_none_or(|all| m.is_multiple_of(9) || m + 25 > all);
        for moment in (1..).filter(is_chosen) {
            begin(is_restored);
            let mut program = site.program(directory, S::ORDERS);
            program.args(["--outbox", "orders"]).args(&action);
            if !(interruptions.interrupt)(&mut program, moment) {
                assert_eq!(end(), expected, "{action:?}");
                println!("{name}, {}: {} moments", action[..2].join(" "), moment - 1);
                break;
            }
            // No job of the source starts in between. Until its directory says that it is out, the former engine still has the source.
            let is_over = site.command(directory, &[]).1.contains("the same history");
            let is_closed = is_restored || site.file().phase == Phase::GivenUp;
            if moment % 4 == 0 && is_closed && !is_over {
                let server = site.start(&mut site.program(ENGINE, S::ORDERS));
                let said = last_word(&server);
                assert!(!said.starts_with("open"), "{moment}: {said}");
                server.stop();
            }
            let (code, text) = site.command(directory, &action);
            let is_done = [
                "both sides have the same history",
                "it already belongs to this engine",
            ];
            let is_done = is_done.iter().any(|done| text.contains(done));
            assert_eq!(code == Some(0), !is_over, "{moment}: {text}");
            assert_eq!(is_done, is_over, "{moment}: {text}");
            assert_eq!(end(), expected, "{action:?}, {moment}");
        }
    }
}
