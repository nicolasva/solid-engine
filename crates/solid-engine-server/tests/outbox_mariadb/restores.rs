//! Backups of the database, as an operator makes them, and what their restores become.
use crate::outbox_databases::restores;
use crate::outbox_databases::restores::*;
use crate::outbox_servers::proxy::{interruptions, Fault};
use crate::outbox_servers::{ready, Host, DATA};
use crate::program_common::alone;
use crate::site::*;
use std::fs::{self, File};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// How the database is saved.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Backup {
    /// All its files, while it works.
    Files,
    /// The same, then its binary log up to a moment.
    Journal,
    /// The tables, as statements.
    Statements,
}

/// One of the programs of MariaDB, for the administrator.
fn tool(site: &Site, name: &str) -> Command {
    let mut tool = site.server.program(name);
    let socket = format!("--socket={}", site.socket().display());
    tool.args([&socket, "--user=root"]);
    tool
}

fn run_tool(tool: &mut Command) {
    let done = tool.stderr(Stdio::piped()).output().unwrap();
    let said = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "{tool:?}: {said}");
}

impl Backup {
    /// What has to be there long before the moment to come back to.
    pub fn prepare(self, site: &Site) {
        if self == Self::Journal {
            site.crash();
            site.with(BINARY_LOG);
            site.up();
            fs::create_dir(site.data("archive")).unwrap();
            Self::Files.take(site);
        }
    }

    pub fn take(self, site: &Site) {
        let backup = site.data("backup");
        match self {
            Self::Files => {
                let target = format!("--target-dir={}", backup.display());
                run_tool(tool(site, "mariadb-backup").args(["--backup", &target]));
                let mut prepare = site.server.program("mariadb-backup");
                run_tool(prepare.args(["--prepare", &target]));
            }
            Self::Journal => {
                let last = || site.sql("SHOW MASTER STATUS");
                let last = last().split('|').next().unwrap().to_owned();
                site.sql("FLUSH BINARY LOGS");
                let mut log: Vec<PathBuf> = logs(site.data(DATA));
                log.retain(|file| *file.file_name().unwrap() <= *last);
                for file in log {
                    copy(&file, &site.data("archive"));
                }
            }
            Self::Statements => {
                let mut dump = tool(site, "mariadb-dump");
                dump.args(["--single-transaction", "app"]);
                run_tool(dump.stdout(File::create(backup).unwrap()));
            }
        }
    }

    pub fn restore(self, site: &Site) {
        let backup = site.data("backup");
        if self == Self::Statements {
            site.server.sql("DROP DATABASE app; CREATE DATABASE app");
            let statements = File::open(backup).unwrap();
            run_tool(tool(site, "mariadb").arg("app").stdin(statements));
            return;
        }
        site.crash();
        fs::remove_dir_all(site.data(DATA)).unwrap();
        fs::rename(backup, site.data(DATA)).unwrap();
        site.up();
        if self == Self::Journal {
            // The place where the backup begins to lack something.
            let names = ["mariadb_backup_binlog_info", "xtrabackup_binlog_info"];
            let place = names
                .iter()
                .find_map(|name| fs::read_to_string(site.data(DATA).join(name)).ok());
            let place = place.unwrap();
            let [first, position, ..] = place.split_whitespace().collect::<Vec<_>>()[..] else {
                panic!("{place}");
            };
            let mut log = logs(site.data("archive"));
            log.retain(|file| *file.file_name().unwrap() >= *first);
            let mut read = site.server.program("mariadb-binlog");
            read.arg(format!("--start-position={position}")).args(log);
            let mut read = read.stdout(Stdio::piped()).spawn().unwrap();
            run_tool(tool(site, "mariadb").stdin(read.stdout.take().unwrap()));
            assert!(read.wait().unwrap().success());
        }
    }
}

/// The files of the binary log in this directory, in their order.
fn logs(directory: PathBuf) -> Vec<PathBuf> {
    let files = fs::read_dir(directory).unwrap().map(|f| f.unwrap().path());
    let is_log = |f: &PathBuf| {
        let (stem, end) = (f.file_stem().unwrap(), f.extension());
        stem == "binlog" && end.is_some_and(|e| e.to_str().unwrap().parse::<u32>().is_ok())
    };
    let mut logs: Vec<PathBuf> = files.filter(is_log).collect();
    logs.sort();
    logs
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_restored_database_runs_nothing_again() {
    let _alone = alone();
    restores::a_restored_database_runs_nothing_again::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn an_engine_that_comes_back_from_a_copy_runs_nothing_again() {
    let _alone = alone();
    restores::an_engine_that_comes_back_from_a_copy_runs_nothing_again::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn journals_that_come_back_alone_are_seen() {
    let _alone = alone();
    restores::journals_that_come_back_alone_are_seen::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn older_journals_are_refused() {
    let _alone = alone();
    restores::older_journals_are_refused::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn both_sides_that_come_back_from_copies_run_nothing_again() {
    let _alone = alone();
    restores::both_sides_that_come_back_from_copies_run_nothing_again::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_restore_that_nobody_declares_is_seen_after_two_marks() {
    let _alone = alone();
    restores::a_restore_that_nobody_declares_is_seen_after_two_marks::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn an_engine_that_goes_away_for_good_is_replaced() {
    let _alone = alone();
    restores::an_engine_that_goes_away_for_good_is_replaced::<Site>();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_killed_reconciliation_goes_on() {
    let _alone = alone();
    restores::the_end_is_the_same::<Site>("reconciled-killed", |site| {
        interruptions(site, Fault::Kill)
    });
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_reconciliation_without_its_answer_goes_on() {
    let _alone = alone();
    restores::the_end_is_the_same::<Site>("reconciled-cut", |site| interruptions(site, Fault::Cut));
}

/// Nobody has the directory of the former engine: an operator says that it is out.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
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
    let lock = format!("solid_engine_outbox_{}", source.replace('-', ""));
    let busy = "another session has the lock of this source, which belongs to the engine";
    site.refused(SECOND, &isolated, busy);
    // It has only lost its connection: the command sees it come back.
    server.signal("-STOP");
    site.disconnect();
    std::thread::scope(|s| {
        let command = s.spawn(|| site.command(SECOND, &order(&isolated, &source)));
        // It has given the lock back, and looks at it from time to time.
        let observes = "SELECT count(*) FROM information_schema.PROCESSLIST WHERE USER = 'relay'";
        let used = format!("SELECT IS_USED_LOCK('{lock}') IS NULL");
        let begins = || site.sql(observes) == "1" && site.sql(&used) == "1";
        wait("the observation", begins);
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
    #[ignore = "needs MariaDB: OUTBOX_MARIADB, and strace"]
    fn a_command_killed_between_two_changes_goes_on() {
        let _alone = alone();
        commands::go_on::<Site>("changes", |_| changes(CHANGES, Strike::Kill));
    }

    #[test]
    #[ignore = "needs MariaDB: OUTBOX_MARIADB, and strace"]
    fn a_reconciliation_killed_between_two_changes_goes_on() {
        let _alone = alone();
        restores::the_end_is_the_same::<Site>("reconciled-changes", |_| {
            changes(CHANGES, Strike::Kill)
        });
    }
}
