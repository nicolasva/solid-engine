//! C2.3 D9: cost of GetJob and Cancel (in-process engine calls, 1 caller, memory mode) for 1, 2, 4, 8 shards.
//! Same source for e5f5ad5 (sequential first_found) and the C2.3 HEAD (parallel exhaustive search).
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_server::Server;
use std::time::Instant;

fn pct(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
}

#[test]
fn c23_getcancel() {
    let n: u128 = std::env::var("GC_JOBS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20_000);
    for shards in [1usize, 2, 4, 8] {
        let mut c = Config::default();
        c.engine.shards = shards;
        c.server.tcp_addr = Some("127.0.0.1:0".into());
        c.storage.durability = Durability::Memory;
        let s = Server::start(c).unwrap();
        let e = s.engine();
        for i in 1..=n {
            e.push(PushRequest {
                job_id: i,
                channel_id: 1,
                priority: 0,
                max_attempts: 3,
                delay_ms: 0,
                partition_key: vec![],
                payload: vec![1; 32],
            })
            .unwrap();
        }
        for (op, cancel) in [("get", false), ("cancel", true)] {
            let mut lat = Vec::with_capacity(n as usize);
            let t = Instant::now();
            for i in 1..=n {
                let t0 = Instant::now();
                if cancel {
                    e.cancel(i).unwrap();
                } else {
                    e.get(i).unwrap();
                }
                lat.push(t0.elapsed().as_nanos() as u64);
            }
            let el = t.elapsed().as_secs_f64();
            let (p50, p99) = (pct(&mut lat, 0.5), pct(&mut lat, 0.99));
            println!(
                "GC shards={shards} op={op} n={n} ops_s={:.0} p50_us={:.1} p99_us={:.1}",
                n as f64 / el,
                p50 as f64 / 1000.0,
                p99 as f64 / 1000.0
            );
        }
        s.shutdown();
    }
}
