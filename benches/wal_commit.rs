//! `solid-wal` append throughput: batches of records committed to one segment, then with an `fsync` per batch (group
//! commit). `cargo bench -p solid-engine-benches --bench wal_commit`; without `--bench` (`cargo test --benches`), a
//! smoke run on small sizes.

use solid_wal::{segment, Writer};
use std::fs;
use std::path::Path;
use std::time::Instant;

const RECORDS_PER_BATCH: u64 = 16;
const PAYLOAD: [u8; 128] = [7; 128];

fn run(dir: &Path, batches: u64, sync: bool) {
    fs::create_dir_all(dir).unwrap();
    let file = segment::create(dir, 1, None).unwrap();
    let mut writer = Writer::new(dir, 0, file, 1, segment::MAGIC.len() as u64, 1);
    let start = Instant::now();
    for b in 0..batches {
        let mut batch = writer.batch().unwrap();
        for i in 0..RECORDS_PER_BATCH {
            batch.push(1, 1, u128::from(b * RECORDS_PER_BATCH + i), &PAYLOAD);
        }
        batch.commit().unwrap();
        if sync {
            writer.sync().unwrap();
        }
    }
    let secs = start.elapsed().as_secs_f64();
    assert_eq!(writer.last_seq(), batches * RECORDS_PER_BATCH);
    drop(writer);
    fs::remove_dir_all(dir).unwrap();
    println!(
        "wal_commit sync={sync} batches={batches} records/batch={RECORDS_PER_BATCH} payload={}B: {:.0} batches/s, {:.0} records/s",
        PAYLOAD.len(),
        batches as f64 / secs,
        (batches * RECORDS_PER_BATCH) as f64 / secs
    );
}

fn main() {
    let full = std::env::args().any(|a| a == "--bench");
    let root = std::env::temp_dir().join(format!("solid-engine-bench-wal-{}", std::process::id()));
    run(&root.join("nosync"), if full { 50_000 } else { 100 }, false);
    run(&root.join("sync"), if full { 1_000 } else { 10 }, true);
    let _ = fs::remove_dir(&root);
}
