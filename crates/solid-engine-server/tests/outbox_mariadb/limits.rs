//! A journal that cannot grow, a disk without any room left, and a table that is much larger than the memory of the engine.
use crate::full_disk::start_after_full_disk;
use crate::outbox_databases::memory::{self, ROWS};
use crate::outbox_servers::Host;
use crate::program_common::{alone, end, try_serve};
use crate::site::*;
use solid_engine_core::shard_for;
use solid_engine_protocol::{Request, Response};
use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

const ROW: &str = "channel, payload";

/// Inserts many rows at once: only the administrator has the right to read these numbers.
fn fill(site: &Site, columns: &str, rows: &str) {
    site.sql(&format!("INSERT INTO {} ({columns}) {rows}", Site::TABLE));
}

/// Rows of 3 kB. Without a key, both shards have some.
fn insert_large(site: &Site, name: &str, key: &str, number: usize) {
    let payload = format!("rpad(concat('{name} ', seq), 3000, ' ')");
    let rows = format!("SELECT 'mails', '{key}', {payload} FROM seq_1_to_{number}");
    fill(site, "channel, partition_key, payload", &rows);
}

/// Runs forty jobs, which must be those of these rows.
fn run_large(server: &Server, name: &str) {
    let mut client = server.client();
    let run = |_| run(&mut client, MAILS).trim_end().to_owned();
    let payloads: BTreeSet<String> = (0..40).map(run).collect();
    let expected = (1..=40).map(|n| format!("{name} {n}"));
    assert_eq!(payloads, expected.collect());
}

/// Number of rows in each state.
fn count(site: &Site) -> String {
    let states = "SELECT state, count(*) FROM app.solid_engine_outbox GROUP BY 1 ORDER BY 1";
    site.sql(states)
}

fn settled(site: &Site) {
    wait("a source without anything to do", || site.is_settled());
}

/// Starts the program after the failure of a shard whose journal could not grow. Its last line says why it refuses.
fn restart(site: &Site) -> Server {
    let last = |printed: String| printed.lines().last().unwrap().to_owned();
    let start = || try_serve(&mut site.program(ENGINE, ORDERS)).map_err(last);
    Server::from(start_after_full_disk(&site.data(ENGINE), 2, start))
}

/// It is said once, the rows of the failed shard wait for the next start, and those of the other one run.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_failed_shard_leaves_the_other_one_alone() {
    let _alone = alone();
    let site = Site::attached("failed");
    let key = |shard| {
        let mut keys = (0..1000).map(|n: u32| n.to_string());
        let key = keys.find(|k| shard_for(MAILS, k.as_bytes(), 2) == shard);
        key.unwrap()
    };
    // None of its files can be larger than 100 or 50 kB: the unit is not the same in every shell.
    let mut program = Command::new("sh");
    let limit = "trap '' XFSZ && ulimit -f 100 && exec \"$0\" \"$@\"";
    let own = site.program(ENGINE, ORDERS);
    program.args(["-c", limit]).arg(own.get_program());
    program.args(own.get_args());
    program.envs(own.get_envs().filter_map(|(k, v)| Some((k, v?))));
    let mut server = site.start(&mut program);
    insert_large(&site, "first", &key(0), 40);
    let why = "shard 0: Internal: WAL failure: WAL write failed: File too large (os error 27)";
    let line = format!("{why}. Its rows wait until the server restarts\n");
    server.says(&line);
    insert_large(&site, "second", &key(1), 10);
    let mut client = server.client();
    let claim_one = Request::ClaimNextJob {
        channel_id: MAILS,
        lease_ms: 60_000,
        wait_ms: 0,
    };
    let mut runs = 0;
    wait("the jobs of the other shard", || {
        // Without any job there, it is refused: the failed shard could have some.
        if let Response::Claim(Some(job)) = client.call(&claim_one).unwrap() {
            assert!(job.payload.starts_with(b"second "));
            ack(&mut client, &job);
            runs += 1;
        }
        runs == 10
    });
    let printed = |line: &str| server.printed.lock().unwrap().matches(line).count();
    let sessions = printed("open\n");
    site.disconnect();
    // The connection can break between a mark and its answer. Beside a failed shard, only the next start can verify this mark.
    let refused = "a shard has failed, and the last mark is to verify: restart the server";
    let next = || printed("open\n") > sessions || printed(refused) > 0;
    wait("another session", next);
    assert_eq!(count(&site), "0|40\n1|10");
    assert_eq!(printed("Its rows wait"), 1);
    server.signal("-TERM");
    assert_eq!(end(&mut server.running.0).code(), Some(1));

    let server = restart(&site);
    run_large(&server, "first");
    settled(&site);
    assert!(claim(&mut server.client(), MAILS, 0).is_none());
    assert_eq!(count(&site), "1|50");
    server.stop();
}

/// The rows wait in the database, and each one runs once there is room again.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB, and OUTBOX_SMALL_DISK: a directory on a file system of a few dozen megabytes"]
fn a_full_disk_loses_nothing() {
    let _alone = alone();
    let small = std::env::var_os("OUTBOX_SMALL_DISK").expect("OUTBOX_SMALL_DISK");
    let small = PathBuf::from(small);
    let site = Site::empty("disk");
    let (data, filler) = (small.join(ENGINE), small.join("filler"));
    fs::create_dir(&data).unwrap();
    std::os::unix::fs::symlink(&data, site.data(ENGINE)).unwrap();
    site.start(&mut site.program(ENGINE, "")).stop();
    site.confirmed("--attach");

    let mut server = site.serve();
    insert_large(&site, "before", "", 40);
    run_large(&server, "before");
    settled(&site);

    let mut file = fs::File::create(&filler).unwrap();
    while file.write_all(&[7; 4096]).is_ok() {}
    drop(file);
    insert_large(&site, "after", "", 40);
    let mut client = server.client();
    let refused = |answer| matches!(answer, Response::Error(_));
    wait("a shard that says that it has failed", || {
        (0..20).any(|n| refused(push(&mut client, DIRECT, 1 + n)))
    });
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(count(&site), "0|40\n1|40");
    // Whether the relay or the direct client has met the failure first.
    let why =
        "shard 0: Internal: WAL failure: WAL write failed: No space left on device (os error 28)";
    server.says(&format!("{why}. Its rows wait until the server restarts\n"));
    server.signal("-TERM");
    assert_eq!(end(&mut server.running.0).code(), Some(1));

    fs::remove_file(&filler).unwrap();
    let server = restart(&site);
    run_large(&server, "after");
    settled(&site);
    assert!(claim(&mut server.client(), MAILS, 0).is_none());
    assert_eq!(count(&site), "1|80");
    server.stop();
    fs::remove_dir_all(&data).unwrap();
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn a_large_table_takes_little_memory() {
    let _alone = alone();
    let site = Site::attached("large");
    site.insert(ROW, "VALUES ('mails', repeat('x', 16000000))");
    let payload = "rpad(concat('row ', seq), 4000, ' ')";
    let rows = format!("SELECT 'mails', {payload} FROM seq_1_to_{ROWS}");
    fill(&site, ROW, &rows);
    memory::a_large_table_takes_little(&site, 0);
}

/// MariaDB refuses every commit until there is room again. Nothing is lost, and nothing runs twice.
#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB, and OUTBOX_SMALL_DISK: a directory on a file system of a few dozen megabytes"]
fn a_full_disk_for_the_binary_log_loses_nothing() {
    let _alone = alone();
    let small = std::env::var_os("OUTBOX_SMALL_DISK").expect("OUTBOX_SMALL_DISK");
    let logs = PathBuf::from(small).join("logs");
    fs::create_dir(&logs).unwrap();
    let site = Site::attached("full-log");
    site.crash();
    let directory = logs.display();
    site.with(&format!("--log-bin={directory}/binlog --sync-binlog=1 "));
    site.up();
    let server = site.serve();
    site.insert_numbers(1, 40);
    assert_eq!(server.runs(&site), numbers(1, 40));

    // The rows are committed before the relay sees them, and there is no room for its marks.
    server.signal("-STOP");
    site.insert_numbers(41, 80);
    let filler = logs.join("filler");
    let mut file = fs::File::create(&filler).unwrap();
    while file.write_all(&[7; 64]).is_ok() {}
    drop(file);
    server.signal("-CONT");
    server.says("mark: its disk could not be written (MariaDB 3). Trying again");
    let mut client = server.client();
    assert!(claim(&mut client, MAILS, 100).is_none());
    fs::remove_file(&filler).unwrap();
    assert_eq!(run_all(&mut client, MAILS, 40), numbers(41, 80));
    settled(&site);
    assert!(claim(&mut client, MAILS, 0).is_none());
    server.stop();
    assert!(site.says(&[]).contains("both sides have the same history"));
    drop(site);
    fs::remove_dir_all(&logs).unwrap();
}
