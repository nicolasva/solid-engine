//! Disks without any room left, a reader that stays, and a table that is much larger than the memory of the engine.
use crate::full_disk::start_after_full_disk;
use crate::outbox_databases::memory::{self, ROWS};
use crate::program_common::{alone, end, try_serve};
use crate::site::*;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

const ROW: &str = "channel, payload";

/// Waits for the jobs of these rows, each one once.
fn runs(site: &Site, from: usize, to: usize) {
    let server = Server::from(start_after_full_disk(&site.data(ENGINE), 2, || {
        let last = |printed: String| printed.lines().last().unwrap().to_owned();
        try_serve(&mut site.program(ENGINE, ORDERS)).map_err(last)
    }));
    assert_eq!(server.runs(site), numbers(from, to));
    server.stop();
}

/// The file of the application cannot grow any more, then the directory of the engine cannot either. Nothing is lost, and nothing runs twice.
#[test]
#[ignore = "needs OUTBOX_SMALL_DISK: a directory on a file system of a few dozen megabytes"]
fn a_full_disk_loses_nothing() {
    let _alone = alone();
    let small = std::env::var_os("OUTBOX_SMALL_DISK").expect("OUTBOX_SMALL_DISK");
    let small = PathBuf::from(small);
    for engine_too in [false, true] {
        let site = Site::empty("disk");
        let on_the_small_disk = |name: &str| small.join(format!("{engine_too}-{name}"));
        // The name of the file is the one of the small disk: SQLite puts its journal beside it.
        let (file, filler) = (
            on_the_small_disk("app.sqlite3"),
            on_the_small_disk("filler"),
        );
        copy(&site.path(), &file);
        fs::remove_file(site.path()).unwrap();
        std::os::unix::fs::symlink(&file, site.path()).unwrap();
        if engine_too {
            fs::create_dir(on_the_small_disk(ENGINE)).unwrap();
            std::os::unix::fs::symlink(on_the_small_disk(ENGINE), site.data(ENGINE)).unwrap();
        }
        site.start(&mut site.program(ENGINE, "")).stop();
        site.confirmed("--attach");
        let mut server = site.serve();
        site.insert_numbers(1, 40);
        assert_eq!(server.runs(&site), numbers(1, 40));

        // It sees the rows once there is no room left.
        server.signal("-STOP");
        site.insert_numbers(41, 80);
        let mut full = fs::File::create(&filler).unwrap();
        while full.write_all(&[7; 4096]).is_ok() {}
        drop(full);
        let large = format!("('mails', zeroblob({}))", 1 << 20);
        let refused = site.try_sql(&format!(
            "INSERT INTO solid_engine_outbox ({ROW}) VALUES {large}"
        ));
        let refused = refused.unwrap_err();
        assert!(refused.contains("full"), "{refused}");
        server.signal("-CONT");
        wait("a full disk", || {
            let printed = server.printed.lock().unwrap();
            printed.contains("(SQLite 13)") || printed.contains("No space left on device")
        });
        std::thread::sleep(Duration::from_millis(500));
        fs::remove_file(&filler).unwrap();
        if engine_too {
            // One of its shards may have failed: only another start brings it back.
            server.signal("-TERM");
            end(&mut server.running.0);
            runs(&site, 41, 80);
        } else {
            wait("the end of the rows", || {
                site.states().matches('1').count() == 80
            });
            let mut client = server.client();
            assert_eq!(run_all(&mut client, MAILS, 40), numbers(41, 80));
            settled(&site);
            assert!(claim(&mut client, MAILS, 0).is_none());
            server.stop();
        }
        assert!(site.says(&[]).contains("both sides have the same history"));
        for name in ["app.sqlite3", "app.sqlite3-wal", "app.sqlite3-shm"] {
            let _ = fs::remove_file(on_the_small_disk(name));
        }
        let _ = fs::remove_dir_all(on_the_small_disk(ENGINE));
    }
}

/// A report or a backup reads for a long time: the journal of SQLite grows, and the relay goes on. It goes back to its size afterwards.
#[test]
fn a_reader_that_stays_holds_nothing_back() {
    let _alone = alone();
    let site = Site::attached("reader");
    let server = site.serve();
    site.insert_numbers(1, 1);
    assert_eq!(server.runs(&site), numbers(1, 1));
    let (works, reader) = site.connect();
    let count = "SELECT count(*) FROM solid_engine_outbox";
    site.sql("CREATE TABLE files (content BLOB)");
    run_sql(&reader, &format!("BEGIN; {count}")).unwrap();
    for round in 0..10 {
        let (from, to) = (round * 50 + 2, round * 50 + 51);
        site.insert_numbers(from, to);
        site.sql("INSERT INTO files VALUES (zeroblob(1000000))");
        assert_eq!(server.runs(&site), numbers(from, to));
    }
    assert_eq!(run_sql(&reader, count).unwrap(), "1");
    let journal = || site.data("app/app.sqlite3-wal").metadata().unwrap().len();
    // Without this reader, it goes back in the file from 4 MB on.
    assert!(journal() > 10_000_000, "{}", journal());
    reader.execute_batch("COMMIT").unwrap();
    // As one of its writers does by itself, without waiting for anybody.
    let end = "PRAGMA wal_checkpoint(TRUNCATE)";
    wait("the end of the journal", || {
        run_sql(&reader, end).unwrap().starts_with("0|") && journal() < 100_000
    });
    site.insert_numbers(502, 502);
    assert_eq!(server.runs(&site), numbers(502, 502));
    server.stop();
    drop((works, reader));
}

#[test]
fn a_large_table_takes_little_memory() {
    let _alone = alone();
    let site = Site::attached("large");
    site.insert(ROW, "VALUES ('mails', zeroblob(16777216))");
    let rows = format!(
        "WITH RECURSIVE n(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM n WHERE n < {ROWS})"
    );
    let payload = "CAST(format('%-4000s', 'row ' || n) AS BLOB)";
    site.sql(&format!(
        "INSERT INTO solid_engine_outbox ({ROW}) {rows} SELECT 'mails', {payload} FROM n"
    ));
    // SQLite has the former row and the new one at the same time.
    memory::a_large_table_takes_little(&site, 2 * 16);
}
