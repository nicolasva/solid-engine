//! Backups of the file, as an operator makes them, and what their restores become.
use crate::outbox_databases::commands::{self, Interruptions};
use crate::outbox_databases::restores::{self, *};
use crate::program_common::{alone, finish};
use crate::site::*;
use std::process::Stdio;
use std::time::{Duration, Instant};

#[test]
fn a_restored_database_runs_nothing_again() {
    let _alone = alone();
    restores::a_restored_database_runs_nothing_again::<Site>();
}

#[test]
fn an_engine_that_comes_back_from_a_copy_runs_nothing_again() {
    let _alone = alone();
    restores::an_engine_that_comes_back_from_a_copy_runs_nothing_again::<Site>();
}

#[test]
fn journals_that_come_back_alone_are_seen() {
    let _alone = alone();
    restores::journals_that_come_back_alone_are_seen::<Site>();
}

#[test]
fn older_journals_are_refused() {
    let _alone = alone();
    restores::older_journals_are_refused::<Site>();
}

#[test]
fn both_sides_that_come_back_from_copies_run_nothing_again() {
    let _alone = alone();
    restores::both_sides_that_come_back_from_copies_run_nothing_again::<Site>();
}

#[test]
fn a_restore_that_nobody_declares_is_seen_after_two_marks() {
    let _alone = alone();
    restores::a_restore_that_nobody_declares_is_seen_after_two_marks::<Site>();
}

#[test]
fn an_engine_that_goes_away_for_good_is_replaced() {
    let _alone = alone();
    restores::an_engine_that_goes_away_for_good_is_replaced::<Site>();
}

/// Nobody has the directory of the former engine: an operator says that it is out. Its process would keep the lock of the source, even suspended.
#[test]
fn an_engine_that_was_said_to_be_isolated_delivers_nothing_more() {
    let _alone = alone();
    let site = Site::attached("isolated");
    site.start(&mut site.program(SECOND, "")).stop();
    let first = site.control("engine_id");
    let server = site.serve();
    site.insert_numbers(1, 1);
    assert_eq!(server.runs(&site), numbers(1, 1));
    site.insert_numbers(2, 2);
    has_states(&site, "1 1");
    let isolated = [
        "--attach",
        "--replace",
        &first,
        "--isolated",
        "its machine is off",
    ];
    server.signal("-STOP");
    let busy = "another session has the lock of this source";
    site.refused(SECOND, &isolated, busy);
    drop(server);

    site.insert_numbers(3, 3);
    let parts = ["rows that wait for a decision: 1\n"];
    asked(&site, SECOND, &isolated, &parts, MAYBE_A_COPY);
    // It comes back during the observation.
    let source = site.control("source_id");
    let command = order(&isolated, &source);
    std::thread::scope(|s| {
        let site = &site;
        let command = s.spawn(move || site.command(SECOND, &command));
        std::thread::sleep(Duration::from_secs(1));
        let server = site.serve();
        let (code, text) = command.join().unwrap();
        assert_eq!(code, Some(2), "{text}");
        let runs = "the former engine still serves the source";
        assert!(text.contains(runs), "{text}");
        assert_eq!(server.runs(site), numbers(2, 3));
        server.stop();
    });
    site.insert_numbers(4, 4);
    let start = Instant::now();
    confirmed(&site, SECOND, &isolated);
    assert!(start.elapsed() >= Duration::from_secs(30));
    let second = site.start(&mut site.program(SECOND, ORDERS));
    assert_eq!(second.runs(&site), numbers(4, 4));
    second.stop();
    let server = site.serve();
    server.says(&format!(
        "it belongs to the engine {}",
        site.control("engine_id")
    ));
    server.stop();
}

/// The program is killed after one millisecond, then two.
fn kill_at_any_time() -> Interruptions {
    Interruptions {
        interrupt: Box::new(|program, number| {
            let program = program.stdout(Stdio::null()).stderr(Stdio::null());
            let mut program = program.spawn().unwrap();
            std::thread::sleep(Duration::from_millis(number as u64));
            // It may have ended by itself.
            let _ = program.kill();
            !program.wait().unwrap().success()
        }),
        count: Box::new(|program| {
            let (code, text) = finish(program);
            assert_eq!(code, Some(0), "{text}");
            None
        }),
        are_changes: false,
        are_exact: false,
    }
}

#[test]
fn a_command_killed_at_any_time_goes_on() {
    let _alone = alone();
    commands::go_on::<Site>("time", |_| kill_at_any_time());
}

#[test]
fn a_reconciliation_killed_at_any_time_goes_on() {
    let _alone = alone();
    restores::the_end_is_the_same::<Site>("reconciled-time", |_| kill_at_any_time());
}

/// A command stops at each call that it makes to the system for its files, those of SQLite included.
#[cfg(target_os = "linux")]
mod changes {
    use super::*;
    use crate::outbox_databases::strace::{changes, Strike};

    /// Some systems do not have the last ones.
    const CHANGES: &str = "pwrite64,fsync,fdatasync,ftruncate,mkdirat,renameat,renameat2,unlinkat,?mkdir,?rename,?unlink";

    #[test]
    #[ignore = "needs strace"]
    fn a_command_killed_between_two_changes_goes_on() {
        let _alone = alone();
        commands::go_on::<Site>("killed", |_| changes(CHANGES, Strike::Kill));
    }

    #[test]
    #[ignore = "needs strace"]
    fn a_command_whose_disk_fails_goes_on() {
        let _alone = alone();
        commands::go_on::<Site>("failed", |_| changes(CHANGES, Strike::Fail));
    }

    #[test]
    #[ignore = "needs strace"]
    fn a_reconciliation_killed_between_two_changes_goes_on() {
        let _alone = alone();
        let kill = |_: &Site| changes(CHANGES, Strike::Kill);
        restores::the_end_is_the_same("reconciled-killed", kill);
    }

    #[test]
    #[ignore = "needs strace"]
    fn a_reconciliation_whose_disk_fails_goes_on() {
        let _alone = alone();
        let fail = |_: &Site| changes(CHANGES, Strike::Fail);
        restores::the_end_is_the_same("reconciled-failed", fail);
    }
}
