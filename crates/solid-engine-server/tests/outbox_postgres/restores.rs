//! Backups of the database, as an operator makes them, and what their restores become.
use crate::outbox_databases::restores;
use crate::outbox_databases::restores::*;
use crate::outbox_servers::proxy::{interruptions, Fault};
use crate::outbox_servers::ready;
use crate::program_common::alone;
use crate::site::*;
use std::fs;
use std::io::Write;
use std::process::Command;
use std::time::{Duration, Instant};

/// How the database is saved.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Backup {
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
    pub fn prepare(self, site: &Site) {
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

    pub fn take(self, site: &Site) {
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

    pub fn restore(self, site: &Site) {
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

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_restored_database_runs_nothing_again() {
    let _alone = alone();
    restores::a_restored_database_runs_nothing_again::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_engine_that_comes_back_from_a_copy_runs_nothing_again() {
    let _alone = alone();
    restores::an_engine_that_comes_back_from_a_copy_runs_nothing_again::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn journals_that_come_back_alone_are_seen() {
    let _alone = alone();
    restores::journals_that_come_back_alone_are_seen::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn older_journals_are_refused() {
    let _alone = alone();
    restores::older_journals_are_refused::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn both_sides_that_come_back_from_copies_run_nothing_again() {
    let _alone = alone();
    restores::both_sides_that_come_back_from_copies_run_nothing_again::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_restore_that_nobody_declares_is_seen_after_two_marks() {
    let _alone = alone();
    restores::a_restore_that_nobody_declares_is_seen_after_two_marks::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn an_engine_that_goes_away_for_good_is_replaced() {
    let _alone = alone();
    restores::an_engine_that_goes_away_for_good_is_replaced::<Site>();
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_killed_reconciliation_goes_on() {
    let _alone = alone();
    restores::the_end_is_the_same::<Site>("reconciled-killed", |site| {
        interruptions(site, Fault::Kill)
    });
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn a_reconciliation_without_its_answer_goes_on() {
    let _alone = alone();
    restores::the_end_is_the_same::<Site>("reconciled-cut", |site| interruptions(site, Fault::Cut));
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
    site.insert_numbers(3, 3);
    has_states(&site, "1 1 1");
    ready(&mut server.client(), MAILS, 2);

    // It is away for longer than the observation.
    server.signal("-STOP");
    site.disconnect();
    site.insert_numbers(4, 4);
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
    site.insert_numbers(5, 5);
    assert_eq!(second.runs(&site), numbers(5, 5));
    assert!(claim(&mut client, MAILS, 100).is_none());
    second.stop();
    server.says(&format!(
        "it belongs to the engine {}",
        site.control("engine_id")
    ));
    server.stop();

    // It only comes back by an order. The rows that wait may have run since its last mark.
    site.insert_numbers(6, 6);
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

#[cfg(target_os = "linux")]
mod changes {
    //! A command is killed when it asks the system for a change in its directory, or for the disk to have the former ones.
    use super::*;
    use crate::outbox_databases::commands;
    use crate::outbox_databases::strace::{changes, Strike};

    /// Some systems do not have the last ones.
    const CHANGES: &str =
        "fsync,fdatasync,ftruncate,mkdirat,renameat,renameat2,unlinkat,?mkdir,?rename,?unlink";

    #[test]
    #[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN, and strace"]
    fn a_command_killed_between_two_changes_goes_on() {
        let _alone = alone();
        commands::go_on::<Site>("changes", |_| changes(CHANGES, Strike::Kill));
    }

    #[test]
    #[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN, and strace"]
    fn a_reconciliation_killed_between_two_changes_goes_on() {
        let _alone = alone();
        restores::the_end_is_the_same::<Site>("reconciled-changes", |_| {
            changes(CHANGES, Strike::Kill)
        });
    }
}
