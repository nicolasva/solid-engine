//! AN-C-WAL-02 : targeted rotation microbenchmark (public API only: compiles before and after the fix).
//! Each record = push + append + sync (one durability per record). A "rotation" is detected
//! when the size of the active segment decreases after the call. Run: `W2B_ROT=<n> cargo test --release --test w2_rotation_bench -- --nocapture`.
use solid_engine_core::config::Config;
use solid_engine_core::*;
use solid_engine_storage::recover_shard;
use std::sync::Arc;
use std::time::Instant;

fn pct(v: &mut [u128], p: f64) -> u128 {
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

#[test]
fn w2_rotation_microbench() {
    let want: usize = std::env::var("W2B_ROT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if want == 0 {
        return;
    }
    let dir = std::env::temp_dir().join(format!("se-w2b-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut c = Config::default();
    c.jobs.retry.jitter = 0.0;
    let (mut shard, mut wal) = recover_shard(&dir, 0, Arc::new(c)).unwrap();
    wal.set_rotation(2000, 4000);
    let (mut rot, mut plain): (Vec<u128>, Vec<u128>) = (vec![], vec![]);
    let mut id = 0u128;
    let t_all = Instant::now();
    let mut prev = wal.active_segment_bytes();
    while rot.len() < want {
        id += 1;
        shard
            .push(
                PushRequest {
                    job_id: id,
                    channel_id: 1,
                    priority: 0,
                    max_attempts: 0,
                    delay_ms: 0,
                    partition_key: vec![],
                    payload: vec![7; 32],
                },
                now_ms(),
            )
            .unwrap();
        let log = shard.take_log();
        let t = Instant::now();
        wal.append(&log).unwrap();
        wal.sync().unwrap();
        let ns = t.elapsed().as_nanos();
        let cur = wal.active_segment_bytes();
        if cur < prev {
            rot.push(ns);
        } else {
            plain.push(ns);
        }
        prev = cur;
    }
    let total = t_all.elapsed().as_nanos();
    let mut all_rot = rot.clone();
    let mut all_plain = plain.clone();
    println!(
        "W2B rotations={} enregistrements={} rot_p50_us={:.1} rot_p99_us={:.1} rot_moy_us={:.1} plain_p50_us={:.1} plain_p99_us={:.1} total_ms={:.1}",
        rot.len(),
        id,
        pct(&mut all_rot, 0.5) as f64 / 1e3,
        pct(&mut all_rot, 0.99) as f64 / 1e3,
        rot.iter().sum::<u128>() as f64 / rot.len() as f64 / 1e3,
        pct(&mut all_plain, 0.5) as f64 / 1e3,
        pct(&mut all_plain, 0.99) as f64 / 1e3,
        total as f64 / 1e6
    );
    let _ = std::fs::remove_dir_all(&dir);
}
