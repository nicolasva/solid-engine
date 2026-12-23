//! E2 (OLD/NEW snapshot worker bench, `--ignored`): like camp35_writer, with p50/p99/p99.9 PushJob latencies.
//! Variables : C35_SNAP, C35_SINGLE, C35_SECS, C35_CLIENTS, C35_LABEL, C35_OUT ; SOLID_ENGINE_SNAPSHOT_WORKER=0|1.
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn envn(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

/// CPU time from `ps -o time=`: `M:SS.cc` (macOS), `HH:MM:SS` or `D-HH:MM:SS` (Linux).
fn cpu_secs(t: &str) -> f64 {
    let t = t.trim().replace(',', ".");
    let (days, rest) = t
        .split_once('-')
        .map_or((0.0, t.as_str()), |(d, r)| (d.parse().unwrap_or(0.0), r));
    days * 86400.0
        + rest
            .split(':')
            .fold(0.0, |acc, p| acc * 60.0 + p.parse().unwrap_or(0.0))
}

fn push(id: u128) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: id.to_le_bytes().to_vec(),
    })
}

#[test]
#[ignore]
fn e2_bench() {
    let (snap, single) = (envn("C35_SNAP", 0), envn("C35_SINGLE", 0));
    let (secs, clients) = (envn("C35_SECS", 6), envn("C35_CLIENTS", 4));
    let label = std::env::var("C35_LABEL").unwrap_or_else(|_| "x".into());
    // E11-C : C35_SHARDS (default 2) and C35_DUR=memory|balanced|strict (default balanced).
    let shards = envn("C35_SHARDS", 2) as usize;
    let dur = std::env::var("C35_DUR").unwrap_or_else(|_| "balanced".into());
    let dir = std::env::temp_dir().join(format!("se-c35-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("e.sock");
    let cfg = dir.join("engine.toml");
    std::fs::write(
        &cfg,
        format!(
            "[engine]\nshards = {shards}\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n[storage]\ndurability = \"{dur}\"\ndata_dir = \"{}\"\nsnapshot_every_records = {snap}\nsnapshot_single_flight = {}\n",
            sock.display(),
            dir.join("data").display(),
            single == 1
        ),
    )
    .unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
    cmd.arg("--config").arg(&cfg).stderr(Stdio::piped());
    // C35_NODIAG=1 : instrumentation disabled, to measure its cost on throughput.
    if std::env::var("C35_NODIAG").is_err() {
        cmd.env("SOLID_ENGINE_WAL_LAG", "1");
    }
    let mut child = cmd.spawn().unwrap();
    let err = child.stderr.take().unwrap();
    let out_path =
        std::env::var("C35_OUT").unwrap_or_else(|_| dir.join("raw.log").display().to_string());
    let ops_path = format!("{out_path}.ops");
    let ops_on = std::env::var_os("C35_OPS").is_some();
    let reader = std::thread::spawn(move || {
        let mut f = std::fs::File::create(&out_path).unwrap();
        let (mut max_pend, mut max_pb) = (0u64, 0u64);
        let mut snapc = String::new();
        for line in BufReader::new(err).lines().map_while(|l| l.ok()) {
            if let Some(rest) = line.strip_prefix("wal_lag ") {
                let mut pend = 0;
                for tok in rest.split(' ').skip(1) {
                    if let Some((_, v)) = tok.split_once(':') {
                        let v: Vec<u64> = v.split(',').filter_map(|x| x.parse().ok()).collect();
                        if v.len() == 4 {
                            pend += v[0].saturating_sub(v[1]);
                        }
                    }
                }
                max_pend = max_pend.max(pend);
                if let Some(t) = rest.split(' ').find_map(|t| t.strip_prefix("pbmax=")) {
                    max_pb = max_pb.max(t.parse().unwrap_or(0));
                }
            }
            if let Some(t) = line.split(' ').find_map(|t| t.strip_prefix("snapc=")) {
                snapc = t.to_string();
            }
            let _ = writeln!(f, "{line}");
        }
        (max_pend, max_pb, snapc)
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    while Client::connect_unix(&sock).is_err() {
        assert!(Instant::now() < deadline, "server did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let t0 = Instant::now();
    let hs: Vec<_> = (0..clients as u128)
        .map(|t| {
            let mut c = Client::connect_unix(&sock).unwrap();
            let stop = stop.clone();
            std::thread::spawn(move || {
                let (mut n, mut k) = (0u64, 0u128);
                let mut lat: Vec<u32> = Vec::with_capacity(1 << 20);
                let mut ops: Vec<(u64, u32)> = Vec::new();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let ts = if ops_on { wall_ns() } else { 0 };
                    let t1 = Instant::now();
                    if let Ok(Response::Push(_)) = c.call(&push(t * 1_000_000_000 + k)) {
                        n += 1;
                        let us = t1.elapsed().as_micros().min(u32::MAX as u128) as u32;
                        lat.push(us);
                        if ops_on {
                            ops.push((ts, us));
                        }
                    }
                    k += 1;
                }
                (n, lat, ops)
            })
        })
        .collect();
    let pid = child.id();
    // E8-C2 : /proc sampler of the server threads (C35_PROC=Hz). Each line:
    // ts_ns tid comm run_ns wait_ns slices vol invol utime stime ; "#pass" = average duration of a pass.
    let proc_hz = envn("C35_PROC", 0);
    let proc_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let proc_flag = proc_stop.clone();
    let proc_thread = (proc_hz > 0).then(|| {
        std::thread::spawn(move || {
            let mut lines: Vec<String> = Vec::new();
            let (mut passes, mut pass_ns) = (0u64, 0u128);
            let period = Duration::from_micros(1_000_000 / proc_hz);
            let mut next = Instant::now();
            let mut comms: std::collections::HashMap<String, String> =
                std::collections::HashMap::new();
            while !proc_flag.load(std::sync::atomic::Ordering::Relaxed) {
                let t = Instant::now();
                let ts = wall_ns();
                if let Ok(rd) = std::fs::read_dir(format!("/proc/{pid}/task")) {
                    for e in rd.flatten() {
                        let tid = e.file_name().to_string_lossy().to_string();
                        let comm = comms
                            .entry(tid.clone())
                            .or_insert_with(|| {
                                std::fs::read_to_string(e.path().join("comm"))
                                    .unwrap_or_default()
                                    .trim()
                                    .to_string()
                            })
                            .clone();
                        if !(comm.starts_with("shard-")
                            || comm.starts_with("solid-engine-")
                            || comm.starts_with("se-"))
                        {
                            continue;
                        }
                        let ss =
                            std::fs::read_to_string(e.path().join("schedstat")).unwrap_or_default();
                        let stt =
                            std::fs::read_to_string(e.path().join("status")).unwrap_or_default();
                        let ctx = |k: &str| {
                            stt.lines()
                                .find_map(|l| l.strip_prefix(k))
                                .map(|v| v.trim().to_string())
                                .unwrap_or_default()
                        };
                        let stat =
                            std::fs::read_to_string(e.path().join("stat")).unwrap_or_default();
                        let f: Vec<&str> = stat
                            .rsplit_once(')')
                            .map_or("", |x| x.1)
                            .split_whitespace()
                            .collect();
                        lines.push(format!(
                            "{ts} {tid} {comm} {} {} {} {} {}",
                            ss.trim(),
                            ctx("voluntary_ctxt_switches:"),
                            ctx("nonvoluntary_ctxt_switches:"),
                            f.get(11).copied().unwrap_or("0"),
                            f.get(12).copied().unwrap_or("0")
                        ));
                    }
                }
                passes += 1;
                pass_ns += t.elapsed().as_nanos();
                next += period;
                if let Some(d) = next.checked_duration_since(Instant::now()) {
                    std::thread::sleep(d);
                }
            }
            lines.push(format!(
                "#pass n={passes} avg_us={:.1}",
                pass_ns as f64 / passes.max(1) as f64 / 1000.0
            ));
            lines
        })
    });
    let rss_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rss_flag = rss_stop.clone();
    let rss_thread = std::thread::spawn(move || {
        let mut max_kb = 0u64;
        while !rss_flag.load(std::sync::atomic::Ordering::Relaxed) {
            if let Ok(o) = Command::new("ps")
                .args(["-o", "rss=", "-p", &pid.to_string()])
                .output()
            {
                max_kb = max_kb.max(
                    String::from_utf8_lossy(&o.stdout)
                        .trim()
                        .parse()
                        .unwrap_or(0),
                );
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        max_kb
    });
    std::thread::sleep(Duration::from_secs(secs));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut lat: Vec<u32> = Vec::new();
    let mut pushed = 0u64;
    let mut all_ops: Vec<(u64, u32)> = Vec::new();
    for h in hs {
        let (n, l, o) = h.join().unwrap();
        pushed += n;
        lat.extend(l);
        all_ops.extend(o);
    }
    proc_stop.store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(h) = proc_thread {
        let lines = h.join().unwrap();
        std::fs::write(format!("{ops_path}.proc"), lines.join("\n")).unwrap();
    }
    if ops_on {
        let mut f = std::io::BufWriter::new(std::fs::File::create(&ops_path).unwrap());
        for (ts, us) in &all_ops {
            let _ = writeln!(f, "{ts} {us}");
        }
    }
    lat.sort_unstable();
    let pct = |p: f64| {
        lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0)
    };
    let el = t0.elapsed().as_secs_f64();
    std::thread::sleep(Duration::from_millis(300));
    let cpu = Command::new("ps")
        .args(["-o", "time=", "-p", &child.id().to_string()])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let cpu_s = cpu_secs(&cpu);
    child.kill().unwrap();
    child.wait().unwrap();
    rss_stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let rss_kb = rss_thread.join().unwrap();
    let (max_pend, max_pb, snapc) = reader.join().unwrap();
    let t_rec = Instant::now();
    let mut rcfg = solid_engine_core::config::Config::default();
    rcfg.engine.shards = shards;
    rcfg.server.tcp_addr = Some("127.0.0.1:0".into());
    rcfg.storage.durability = match dur.as_str() {
        "memory" => solid_engine_core::config::Durability::Memory,
        "strict" => solid_engine_core::config::Durability::Strict,
        _ => solid_engine_core::config::Durability::Balanced,
    };
    rcfg.storage.data_dir = Some(dir.join("data").display().to_string());
    rcfg.storage.snapshot_every_records = snap;
    let mut rec_ms = 0.0;
    if dur != "memory" {
        let recovered = solid_engine_server::Server::start(rcfg).unwrap();
        rec_ms = t_rec.elapsed().as_secs_f64() * 1000.0;
        recovered.shutdown();
    }
    let mut snap_bytes = 0u64;
    for sh in 0..shards {
        if let Ok(rd) = std::fs::read_dir(dir.join("data").join(format!("shard-{sh}"))) {
            for e in rd.flatten() {
                if e.file_name().to_string_lossy().ends_with(".snap") {
                    snap_bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
                }
            }
        }
    }
    println!(
        "C35 {label} snap={snap} single={single} clients={clients} pushed={pushed} rate={:.0}/s p50_us={} p99_us={} p999_us={} max_us={} max_pend_records={max_pend} max_pend_bytes={max_pb} rss_kb={rss_kb} recover_ms={rec_ms:.1} snapc={snapc} cpu_s={cpu_s:.2} snap_bytes={snap_bytes}",
        pushed as f64 / el,
        pct(0.5),
        pct(0.99),
        pct(0.999),
        lat.last().copied().unwrap_or(0)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// E8-B : wall clock shared with the server (`wal_epoch` = UNIX ns of the diagnostic epoch).
fn wall_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}
