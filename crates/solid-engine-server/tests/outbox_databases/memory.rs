//! A table that is much larger than the memory of the engine.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

/// Rows of 4,000 bytes that wait, besides one that is much larger than what the engine accepts.
pub const ROWS: usize = 40_000;
const MEGABYTES: usize = 160;

/// The engine was away for a long time, and one row is enormous: it is refused, and the relay never has more than what its limits
/// allow. `more`: megabytes that this database needs besides, to refuse the large one.
pub fn a_large_table_takes_little<S: Source>(site: &S, more: usize) {
    let limits = "[limits]\nmax_jobs_per_shard = 1000\n[jobs]\ncompleted_retention_ms = 100\n";
    let limits = format!("{limits}{}", S::ORDERS);
    let server = site.start(&mut site.program(ENGINE, &limits));
    let memory = || {
        let process = server.running.0.id().to_string();
        let said = Command::new("ps")
            .args(["-o", "rss=", "-p", &process])
            .output();
        let kilobytes = String::from_utf8(said.unwrap().stdout).unwrap();
        kilobytes.trim().parse::<usize>().unwrap() / 1024
    };
    let (first, mut most) = (memory(), 0);
    let (runs, over) = (AtomicUsize::new(0), AtomicBool::new(false));
    /// The workers stop, whatever happens to the one who waits for them.
    struct Over<'a>(&'a AtomicBool);
    impl Drop for Over<'_> {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    std::thread::scope(|s| {
        let _over = Over(&over);
        for _ in 0..64 {
            s.spawn(|| {
                let mut client = server.client();
                while !over.load(SeqCst) {
                    if let Some(job) = claim(&mut client, MAILS, 100) {
                        assert_eq!(job.payload.len(), 4000);
                        ack(&mut client, &job);
                        runs.fetch_add(1, SeqCst);
                    }
                }
            });
        }
        let done = || runs.load(SeqCst);
        wait_for_all("the end of every job", done, || {
            most = most.max(memory());
            std::thread::sleep(Duration::from_millis(50));
            done() >= ROWS
        });
    });
    settled(site);
    assert_eq!(runs.load(SeqCst), ROWS);
    let refused = format!(
        "SELECT count(*) FROM {} WHERE state = 2 AND refusal = 2",
        S::TABLE
    );
    assert_eq!(site.sql(&refused), "1");
    println!("{MEGABYTES} MB of payloads, memory of the server: {first} MB at its start, {most} MB at most");
    assert!(most < MEGABYTES / 2 + more, "{most} MB");
    server.stop();
}
