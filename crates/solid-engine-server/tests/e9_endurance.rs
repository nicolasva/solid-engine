//! E9-A (experimental bench, `#[ignore]`): constant-load endurance, then SIGKILL crash and verification.
//! Load: E9_RATE pushes/s (channel 1, consumed by 2 ClaimBatch/AckBatch workers); 1 push in 50 goes to channel 2
//! ("sentinels", never consumed): these are what verify recovery.
//! Variables: E9_DUR (memory|balanced|strict), E9_SNAP, E9_SECS, E9_RATE, E9_PAYLOAD, E9_OUT (directory),
//! E9_DATA (data directory), SOLID_ENGINE_SNAPSHOT_WORKER, SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT.
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type SlowLog = Arc<Mutex<Vec<(u64, u32, u8)>>>;

fn envn(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn payload(id: u128, len: usize) -> Vec<u8> {
    let mut p = id.to_le_bytes().to_vec();
    let s = (id as u8) ^ 0x5A;
    p.extend((16..len.max(16)).map(|i| s.wrapping_add(i as u8)));
    p
}

fn payload_ok(id: u128, p: &[u8]) -> bool {
    p.len() >= 16 && p == payload(id, p.len()).as_slice()
}

fn push_req(id: u128, ch: u16, len: usize) -> Request {
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: payload(id, len),
    })
}

struct Daemon {
    child: Child,
    sock: PathBuf,
    err: PathBuf,
    pos: u64,
    last: std::collections::HashMap<String, String>,
}

impl Daemon {
    fn start(out: &Path, data: &Path, dur: &str, snap: u64, gen: u32) -> (Self, Duration) {
        let sock = out.join("e.sock");
        let _ = std::fs::remove_file(&sock);
        let cfg = out.join("engine.toml");
        std::fs::write(
            &cfg,
            format!(
                "[engine]\nshards = 4\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n[storage]\ndurability = \"{dur}\"\ndata_dir = \"{}\"\nsnapshot_every_records = {snap}\nsnapshot_single_flight = true\n{}",
                sock.display(),
                data.display(),
                match envn("E9_RET", 0) { 0 => String::new(), r => format!("\n[jobs]\ncompleted_retention_ms = {r}\n") }
            ),
        )
        .unwrap();
        let err = out.join(format!("stderr-{gen}.log"));
        let t0 = Instant::now();
        let child = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"))
            .arg("--config")
            .arg(&cfg)
            .env("SOLID_ENGINE_WAL_LAG", "1")
            .env("SOLID_ENGINE_MEM_STATS", "1")
            .env("SOLID_ENGINE_MEM_STATS_MS", "10000")
            .envs(
                std::env::var("E9_TRACE")
                    .ok()
                    .filter(|v| v == "1")
                    .map(|_| ("SOLID_ENGINE_DISPATCH_TRACE", "/dev/null")),
            )
            .stderr(Stdio::from(std::fs::File::create(&err).unwrap()))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(300);
        while Client::connect_unix(&sock).is_err() {
            assert!(
                Instant::now() < deadline,
                "server did not start (voir {})",
                err.display()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        (
            Self {
                child,
                sock,
                err,
                pos: 0,
                last: Default::default(),
            },
            t0.elapsed(),
        )
    }
    fn client(&self) -> Client<UnixStream> {
        Client::connect_unix(&self.sock).unwrap()
    }
    fn sigkill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
    /// Incremental read of all stderr (no more end-of-file window): keeps the last line of each prefix.
    fn tail_line(&mut self, prefix: &str) -> Option<String> {
        if let Ok(mut f) = std::fs::File::open(&self.err) {
            if f.seek(SeekFrom::Start(self.pos)).is_ok() {
                let mut b = Vec::new();
                let _ = f.read_to_end(&mut b);
                if let Some(end) = b.iter().rposition(|c| *c == b'\n') {
                    self.pos += end as u64 + 1;
                    for l in String::from_utf8_lossy(&b[..end]).lines() {
                        for p in ["mem_process", "wal_lag"] {
                            if l.starts_with(p) {
                                self.last.insert(p.to_string(), l.to_string());
                            }
                        }
                    }
                }
            }
        }
        self.last.get(prefix).cloned()
    }
}

fn kv(line: &str, key: &str) -> u64 {
    line.split(' ')
        .find_map(|t| t.strip_prefix(key)?.strip_prefix('='))
        .and_then(|v| v.split(',').next()?.parse().ok())
        .unwrap_or(0)
}

fn kv_sum(line: &str, key: &str) -> u64 {
    line.split(' ')
        .find_map(|t| t.strip_prefix(key)?.strip_prefix('='))
        .map(|v| v.split('/').filter_map(|x| x.parse::<u64>().ok()).sum())
        .unwrap_or(0)
}

fn proc_ctx(pid: u32) -> (u64, u64) {
    let st = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let g = |k: &str| {
        st.lines()
            .find_map(|l| l.strip_prefix(k))
            .and_then(|v| v.split_whitespace().next()?.parse().ok())
            .unwrap_or(0u64)
    };
    (
        g("voluntary_ctxt_switches:"),
        g("nonvoluntary_ctxt_switches:"),
    )
}

fn proc_utime_stime(pid: u32) -> (u64, u64) {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let f: Vec<&str> = stat
        .rsplit_once(')')
        .map(|x| x.1)
        .unwrap_or("")
        .split_whitespace()
        .collect();
    (
        f.get(11).and_then(|x| x.parse().ok()).unwrap_or(0),
        f.get(12).and_then(|x| x.parse().ok()).unwrap_or(0),
    )
}

fn proc_status(pid: u32) -> (u64, u64, u64) {
    let st = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let g = |k: &str| {
        st.lines()
            .find_map(|l| l.strip_prefix(k))
            .and_then(|v| v.split_whitespace().next()?.parse().ok())
            .unwrap_or(0u64)
    };
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let after = stat.rsplit_once(')').map(|x| x.1).unwrap_or("");
    let f: Vec<&str> = after.split_whitespace().collect();
    let ticks = f.get(11).and_then(|x| x.parse::<u64>().ok()).unwrap_or(0)
        + f.get(12).and_then(|x| x.parse::<u64>().ok()).unwrap_or(0);
    (g("VmRSS:"), g("Threads:"), ticks)
}

/// (WAL bytes, snapshot bytes, number of .snap)
fn disk(data: &Path) -> (u64, u64, u64) {
    let (mut w, mut s, mut n) = (0, 0, 0);
    if let Ok(rd) = std::fs::read_dir(data) {
        for sh in rd.flatten() {
            if let Ok(fs) = std::fs::read_dir(sh.path()) {
                for e in fs.flatten() {
                    let name = e.file_name().to_string_lossy().to_string();
                    let len = e.metadata().map(|m| m.len()).unwrap_or(0);
                    if name.ends_with(".log") {
                        w += len;
                    } else if name.ends_with(".snap") {
                        s += len;
                        n += 1;
                    }
                }
            }
        }
    }
    (w, s, n)
}

fn pct(v: &[u32], p: f64) -> u32 {
    if v.is_empty() {
        return 0;
    }
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
}

#[derive(Default)]
struct Ctr {
    push_ok: AtomicU64,
    push_err: AtomicU64,
    claimed: AtomicU64,
    acked: AtomicU64,
    ack_err: AtomicU64,
    claim_err: AtomicU64,
    bad_payload: AtomicU64,
}

fn stats_of(c: &mut Client<UnixStream>, ch: u16) -> Stats {
    match c.call(&Request::GetQueueStats {
        channel_id: Some(ch),
    }) {
        Ok(Response::Stats(s)) => s,
        _ => Stats::default(),
    }
}

#[derive(Default, Debug)]
struct Verify {
    missing: usize,
    wrong_state: usize,
    wrong_len: usize,
}

fn verify_get(c: &mut Client<UnixStream>, ids: &[u128], len: usize) -> Verify {
    let mut v = Verify::default();
    for id in ids {
        match c.call(&Request::GetJob { job_id: *id }) {
            Ok(Response::Job(j)) => {
                if j.state != JobState::Ready {
                    v.wrong_state += 1;
                }
                if j.payload_length as usize != len {
                    v.wrong_len += 1;
                }
            }
            _ => v.missing += 1,
        }
    }
    v
}

/// Consumes channel 2: (jobs read, duplicates, corrupted payloads, ids absent from `acked`, acknowledged ids not found).
fn drain_ch2(
    c: &mut Client<UnixStream>,
    acked: &HashSet<u128>,
) -> (usize, usize, usize, usize, usize) {
    let (mut seen, mut dups, mut bad) = (HashSet::new(), 0, 0);
    let mut empties = 0;
    while empties < 3 {
        match c.call(&Request::ClaimBatch {
            channel_id: 2,
            lease_ms: 600_000,
            max: 500,
            wait_ms: 0,
        }) {
            Ok(Response::ClaimBatch(js)) if !js.is_empty() => {
                empties = 0;
                for j in js {
                    if !payload_ok(j.job_id, &j.payload) {
                        bad += 1;
                    }
                    if !seen.insert(j.job_id) {
                        dups += 1;
                    }
                }
            }
            _ => empties += 1,
        }
    }
    let extra = seen.iter().filter(|i| !acked.contains(i)).count();
    let lost = acked.iter().filter(|i| !seen.contains(i)).count();
    (seen.len(), dups, bad, extra, lost)
}

#[test]
#[ignore]
fn e9_endurance() {
    let dur = std::env::var("E9_DUR").unwrap_or_else(|_| "balanced".into());
    let (snap, secs, rate, plen) = (
        envn("E9_SNAP", 0),
        envn("E9_SECS", 1800),
        envn("E9_RATE", 2000),
        envn("E9_PAYLOAD", 256) as usize,
    );
    let bounded = std::env::var("E9_SENT")
        .map(|v| v == "bounded")
        .unwrap_or(false);
    let sent_pop = envn("E9_SENT_POP", 2000);
    let out = PathBuf::from(std::env::var("E9_OUT").expect("E9_OUT"));
    std::fs::create_dir_all(&out).unwrap();
    let data = PathBuf::from(
        std::env::var("E9_DATA").unwrap_or_else(|_| out.join("data").display().to_string()),
    );
    let _ = std::fs::remove_dir_all(&data);
    let mut res = std::fs::File::create(out.join("result.txt")).unwrap();
    let mut csv = std::fs::File::create(out.join("windows.csv")).unwrap();
    let mut mplog = std::fs::File::create(out.join("mem_process.log")).unwrap();
    writeln!(csv, "t_s,push_per_s,ack_per_s,p50_us,p99_us,p999_us,rss_mb,threads,cpu_pct,wal_mb,snap_mb,snap_files,ready_c1,claimed_c1,completed_c1,ready_c2,snap_started,snap_done,gate_deferred,inflight_max,bp_ms_cum,pbmax,writer_lag_rec,sync_lag_rec,push_err,ack_err,claim_err,bad_payload,offered_per_s,live_total,snap_len_max,malloc_in_use_mb,snap_backlog_now,rot_ops,snap_def_by_shard,utime_ticks,stime_ticks,vol_ctx,nonvol_ctx").unwrap();

    let (mut d, ready0) = Daemon::start(&out, &data, &dur, snap, 0);
    let pid = d.child.id();
    let ctr = Arc::new(Ctr::default());
    let stop = Arc::new(AtomicBool::new(false));
    let wstop = Arc::new(AtomicBool::new(false));
    let aborted = Arc::new(AtomicBool::new(false));
    const PUSHERS: u64 = 4;
    let lats: Vec<Arc<Mutex<Vec<u32>>>> = (0..PUSHERS)
        .map(|_| Arc::new(Mutex::new(Vec::new())))
        .collect();
    // E9-B6B: slow pushes (start in µs of wall clock, duration, channel); disabled if E9_SLOW_US is not defined.
    let slow_us: u64 = std::env::var("E9_SLOW_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let slows: Vec<SlowLog> = (0..PUSHERS)
        .map(|_| Arc::new(Mutex::new(Vec::new())))
        .collect();
    let mut slow_log = (slow_us > 0).then(|| {
        let mut f = std::fs::File::create(out.join("slow_acks.csv")).unwrap();
        writeln!(f, "start_wall_us,lat_us,channel,pusher,shard").unwrap();
        f
    });
    let t0 = Instant::now();
    let period = Duration::from_nanos(1_000_000_000 * PUSHERS / rate.max(1));
    let pushers: Vec<_> = (0..PUSHERS)
        .map(|t| {
            let mut c = d.client();
            let (ctr, stop, aborted, lat) = (
                ctr.clone(),
                stop.clone(),
                aborted.clone(),
                lats[t as usize].clone(),
            );
            let slow = slows[t as usize].clone();
            std::thread::spawn(move || {
                let mut sentinels: Vec<u128> = Vec::new();
                let (mut k, mut consec_err) = (0u128, 0u32);
                let start = Instant::now();
                while !stop.load(Relaxed) {
                    let due = start + period * (k as u32);
                    if let Some(w) = due.checked_duration_since(Instant::now()) {
                        std::thread::sleep(w);
                    }
                    let id = (t as u128 + 1) * 1_000_000_000_000 + k;
                    let ch = if k % 50 == 0 { 2 } else { 1 };
                    let t1 = Instant::now();
                    match c.call(&push_req(id, ch, plen)) {
                        Ok(Response::Push(_)) => {
                            consec_err = 0;
                            ctr.push_ok.fetch_add(1, Relaxed);
                            let l_us = t1.elapsed().as_micros().min(u32::MAX as u128) as u32;
                            lat.lock().unwrap().push(l_us);
                            if slow_us > 0 && l_us as u64 >= slow_us {
                                let end = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map_or(0, |d| d.as_micros() as u64);
                                let mut sv = slow.lock().unwrap();
                                if sv.len() < 500_000 {
                                    sv.push((end.saturating_sub(l_us as u64), l_us, ch as u8));
                                }
                            }
                            if ch == 2 {
                                sentinels.push(id);
                            }
                        }
                        _ => {
                            ctr.push_err.fetch_add(1, Relaxed);
                            consec_err += 1;
                            if consec_err > 50 {
                                aborted.store(true, SeqCst);
                                stop.store(true, SeqCst);
                            }
                        }
                    }
                    k += 1;
                }
                sentinels
            })
        })
        .collect();
    let rotated: Arc<Mutex<HashSet<u128>>> = Arc::new(Mutex::new(HashSet::new()));
    let rot_ops = Arc::new(AtomicU64::new(0));
    let rotator = bounded.then(|| {
        let (mut c, stop, rotated, rot_ops) =
            (d.client(), stop.clone(), rotated.clone(), rot_ops.clone());
        std::thread::spawn(move || {
            while !stop.load(Relaxed) {
                std::thread::sleep(Duration::from_millis(500));
                let ready = stats_of(&mut c, 2).ready;
                if ready <= sent_pop {
                    continue;
                }
                let n = (ready - sent_pop).min(500) as u32;
                if let Ok(Response::ClaimBatch(js)) = c.call(&Request::ClaimBatch {
                    channel_id: 2,
                    lease_ms: 30_000,
                    max: n,
                    wait_ms: 0,
                }) {
                    if js.is_empty() {
                        continue;
                    }
                    let rs: Vec<_> = js
                        .iter()
                        .map(|j| Reservation {
                            job_id: j.job_id,
                            reservation_id: j.reservation_id,
                            fencing_token: j.fencing_token,
                        })
                        .collect();
                    if let Ok(Response::AckBatch(r)) = c.call(&Request::AckBatch(rs)) {
                        let mut g = rotated.lock().unwrap();
                        for (j, x) in js.iter().zip(r.iter()) {
                            if x.is_none() {
                                g.insert(j.job_id);
                            }
                        }
                        rot_ops.fetch_add(js.len() as u64 * 2, Relaxed);
                    }
                }
            }
        })
    });
    let workers: Vec<_> = (0..envn("E9_WORKERS", 2))
        .map(|_| {
            let mut c = d.client();
            let (ctr, stop) = (ctr.clone(), wstop.clone());
            std::thread::spawn(move || {
                while !stop.load(Relaxed) {
                    match c.call(&Request::ClaimBatch {
                        channel_id: 1,
                        lease_ms: 30_000,
                        max: 100,
                        wait_ms: 20,
                    }) {
                        Ok(Response::ClaimBatch(js)) if !js.is_empty() => {
                            ctr.claimed.fetch_add(js.len() as u64, Relaxed);
                            let mut rs = Vec::with_capacity(js.len());
                            for j in &js {
                                if !payload_ok(j.job_id, &j.payload) {
                                    ctr.bad_payload.fetch_add(1, Relaxed);
                                }
                                rs.push(Reservation {
                                    job_id: j.job_id,
                                    reservation_id: j.reservation_id,
                                    fencing_token: j.fencing_token,
                                });
                            }
                            match c.call(&Request::AckBatch(rs)) {
                                Ok(Response::AckBatch(r)) => {
                                    let bad = r.iter().filter(|x| x.is_some()).count() as u64;
                                    ctr.ack_err.fetch_add(bad, Relaxed);
                                    ctr.acked.fetch_add(r.len() as u64 - bad, Relaxed);
                                }
                                _ => {
                                    ctr.ack_err.fetch_add(js.len() as u64, Relaxed);
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(_) => {
                            ctr.claim_err.fetch_add(1, Relaxed);
                            std::thread::sleep(Duration::from_millis(50));
                        }
                    }
                }
            })
        })
        .collect();

    // Sampling: t=10 s ("initial"), then every 60 s.
    let mut mon = d.client();
    let (mut last_push, mut last_ack, mut last_t, mut last_ticks) =
        (0u64, 0u64, Instant::now(), proc_status(pid).2);
    let step = envn("E9_STEP", 60);
    let mut next_sample = 10u64;
    let (mut rss_first, mut rss_max, mut rss_last) = (0u64, 0u64, 0u64);
    let (mut p99_first, mut p99_last, mut rate_first, mut rate_last) = (0u32, 0u32, 0.0f64, 0.0f64);
    let mut zero_windows = 0;
    let mut abort_reason = String::new();
    let mut all_p99 = Vec::new();
    while t0.elapsed().as_secs() < secs && !stop.load(Relaxed) {
        std::thread::sleep(Duration::from_millis(200));
        let el = t0.elapsed().as_secs();
        if el < next_sample {
            continue;
        }
        next_sample = if next_sample == 10 {
            step
        } else {
            next_sample + step
        };
        let now = Instant::now();
        let dt = now.duration_since(last_t).as_secs_f64();
        let (pk, ak) = (ctr.push_ok.load(Relaxed), ctr.acked.load(Relaxed));
        let mut v: Vec<u32> = Vec::new();
        for l in &lats {
            v.append(&mut l.lock().unwrap());
        }
        if let Some(f) = slow_log.as_mut() {
            for (i, sv) in slows.iter().enumerate() {
                for (st, l, ch) in sv.lock().unwrap().drain(..) {
                    let _ = writeln!(f, "{st},{l},{ch},{i},{}", shard_for(ch as u16, &[], 4));
                }
            }
        }
        v.sort_unstable();
        let (rss, thr, ticks) = proc_status(pid);
        let cpu = (ticks - last_ticks) as f64 / 100.0 / dt * 100.0;
        let (w, s, n) = disk(&data);
        let (s1, s2) = (stats_of(&mut mon, 1), stats_of(&mut mon, 2));
        let mp = d.tail_line("mem_process").unwrap_or_default();
        let wl = d.tail_line("wal_lag").unwrap_or_default();
        let _ = writeln!(mplog, "t={el} {mp}");
        let (mut wlag, mut slag) = (0u64, 0u64);
        for tok in wl.split(' ').skip(5) {
            if let Some((_, x)) = tok.split_once(':') {
                let x: Vec<u64> = x.split(',').filter_map(|y| y.parse().ok()).collect();
                if x.len() == 4 {
                    wlag += x[0].saturating_sub(x[1]);
                    slag += x[1].saturating_sub(x[2]);
                }
            }
        }
        let (pr, ar) = ((pk - last_push) as f64 / dt, (ak - last_ack) as f64 / dt);
        writeln!(
            csv,
            "{el},{pr:.0},{ar:.0},{},{},{},{},{thr},{cpu:.0},{},{},{n},{},{},{},{},{},{},{},{},{},{},{wlag},{slag},{},{},{},{},{rate},{},{},{},{},{},{},{},{},{},{}",
            pct(&v, 0.5),
            pct(&v, 0.99),
            pct(&v, 0.999),
            rss / 1024,
            w >> 20,
            s >> 20,
            s1.ready,
            s1.claimed,
            s1.completed,
            s2.ready,
            kv(&mp, "snap_n"),
            kv_sum(&mp, "snap_done_by_shard"),
            kv(&mp, "snap_gate_deferred"),
            kv(&mp, "snap_inflight_max"),
            kv(&wl, "bp") / 1000,
            kv(&wl, "pbmax"),
            ctr.push_err.load(Relaxed),
            ctr.ack_err.load(Relaxed),
            ctr.claim_err.load(Relaxed),
            ctr.bad_payload.load(Relaxed),
            (s1.ready + s1.claimed + s1.completed + s2.ready + s2.claimed + s2.completed),
            kv(&mp, "snap_len_max"),
            kv(&mp, "malloc_in_use") >> 20,
            kv_sum(&mp, "snap_backlog_now"),
            rot_ops.load(Relaxed),
            mp.split(' ').find_map(|t| t.strip_prefix("snap_def_by_shard=")).unwrap_or("").replace('/', "|"),
            proc_utime_stime(pid).0,
            proc_utime_stime(pid).1,
            proc_ctx(pid).0,
            proc_ctx(pid).1
        )
        .unwrap();
        let _ = csv.flush();
        if rss_first == 0 {
            (rss_first, p99_first, rate_first) = (rss, pct(&v, 0.99), pr);
        }
        if el >= step {
            all_p99.push(pct(&v, 0.99));
        }
        (rss_max, rss_last, p99_last, rate_last) = (rss_max.max(rss), rss, pct(&v, 0.99), pr);
        (last_push, last_ack, last_t, last_ticks) = (pk, ak, now, ticks);
        if pr == 0.0 {
            zero_windows += 1;
        } else {
            zero_windows = 0;
        }
        if let Ok(Some(st)) = d.child.try_wait() {
            abort_reason = format!("serveur terminé: {st}");
        } else if zero_windows >= 3 {
            abort_reason = "aucun push acquitté pendant 3 échantillons".into();
        } else if rss > 3 * 1024 * 1024 {
            abort_reason = format!("RSS {} Mio", rss / 1024);
        } else if aborted.load(SeqCst) {
            abort_reason = "erreurs de push consécutives".into();
        }
        if !abort_reason.is_empty() {
            break;
        }
    }
    stop.store(true, SeqCst);
    let load_secs = t0.elapsed().as_secs_f64();
    let mut s1_ids: Vec<u128> = Vec::new();
    for h in pushers {
        s1_ids.extend(h.join().unwrap());
    }
    if let Some(h) = rotator {
        h.join().unwrap();
    }
    // Drain: workers continue until ready == 0 and claimed == 0 (or timeout, never masked).
    let drain_max = Duration::from_secs(envn("E9_DRAIN_S", 30));
    let drain_t0 = Instant::now();
    let (drain_ok, drain_diag) = if aborted.load(Relaxed) {
        (true, "skipped_aborted".to_string())
    } else {
        loop {
            let s = stats_of(&mut mon, 1);
            if s.ready == 0 && s.claimed == 0 {
                break (
                    true,
                    format!("ready=0 claimed=0 in {} ms", drain_t0.elapsed().as_millis()),
                );
            }
            if drain_t0.elapsed() >= drain_max {
                break (
                    false,
                    format!(
                        "TIMEOUT after {} s ready={} claimed={}",
                        drain_max.as_secs(),
                        s.ready,
                        s.claimed
                    ),
                );
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    wstop.store(true, SeqCst);
    for h in workers {
        h.join().unwrap();
    }
    let rot: HashSet<u128> = rotated.lock().unwrap().clone();
    s1_ids.retain(|i| !rot.contains(i));
    let final_s1 = stats_of(&mut mon, 1);
    let final_s2 = stats_of(&mut mon, 2);
    let mp = d.tail_line("mem_process").unwrap_or_default();
    let (w_end, s_end, n_end) = disk(&data);
    let total_push = ctr.push_ok.load(Relaxed);
    let mut o = String::new();
    let mut put = |k: &str, v: String| o += &format!("{k}={v}\n");
    put("mode", dur.clone());
    put("snap_every", snap.to_string());
    put(
        "worker",
        std::env::var("SOLID_ENGINE_SNAPSHOT_WORKER").unwrap_or_default(),
    );
    put(
        "max_concurrent",
        std::env::var("SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT").unwrap_or_default(),
    );
    put("retention_ms", envn("E9_RET", 0).to_string());
    put("secs_target", secs.to_string());
    put("secs_actual", format!("{load_secs:.0}"));
    put("rate_target", rate.to_string());
    put("abort_reason", abort_reason.clone());
    put(
        "start_ready_ms",
        format!("{:.0}", ready0.as_secs_f64() * 1000.0),
    );
    put("pushed_acked", total_push.to_string());
    put("push_err", ctr.push_err.load(Relaxed).to_string());
    put("claimed", ctr.claimed.load(Relaxed).to_string());
    put("acked_by_workers", ctr.acked.load(Relaxed).to_string());
    put("ack_err", ctr.ack_err.load(Relaxed).to_string());
    put("claim_err", ctr.claim_err.load(Relaxed).to_string());
    put(
        "bad_payload_live",
        ctr.bad_payload.load(Relaxed).to_string(),
    );
    put("rate_first_window", format!("{rate_first:.0}"));
    put("rate_last_window", format!("{rate_last:.0}"));
    put("p99_first_us", p99_first.to_string());
    put("p99_last_us", p99_last.to_string());
    all_p99.sort_unstable();
    put(
        "p99_max_window_us",
        all_p99.last().copied().unwrap_or(0).to_string(),
    );
    put("rss_first_mb", (rss_first / 1024).to_string());
    put("rss_max_mb", (rss_max / 1024).to_string());
    put("rss_last_mb", (rss_last / 1024).to_string());
    put("wal_mb_end", (w_end >> 20).to_string());
    put("snap_mb_end", (s_end >> 20).to_string());
    put("snap_files_end", n_end.to_string());
    put("final_trace_line", mp.clone());
    put("snap_started", kv(&mp, "snap_n").to_string());
    put("snap_done", kv_sum(&mp, "snap_done_by_shard").to_string());
    put(
        "snap_gate_deferred",
        kv(&mp, "snap_gate_deferred").to_string(),
    );
    put(
        "snap_inflight_max",
        kv(&mp, "snap_inflight_max").to_string(),
    );
    put("drain", drain_diag.clone());
    put(
        "pending_c1_end",
        format!(
            "ready={} claimed={} completed={}",
            final_s1.ready, final_s1.claimed, final_s1.completed
        ),
    );
    put(
        "sentinel_mode",
        if bounded {
            format!("bounded pop={sent_pop}")
        } else {
            "growing".into()
        },
    );
    put("rotation_ops", rot_ops.load(Relaxed).to_string());
    put("sentinels_rotated", rot.len().to_string());
    put("sentinels_acked_phase1", s1_ids.len().to_string());
    put("sentinels_ready_c2_end", final_s2.ready.to_string());

    if dur == "memory" {
        let t = Instant::now();
        let _ = Command::new("kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .status();
        let _ = d.child.wait();
        put(
            "sigterm_exit_ms",
            format!("{:.0}", t.elapsed().as_secs_f64() * 1000.0),
        );
        put(
            "recovery",
            "sans objet (mode memory : rien n'est persisté)".into(),
        );
        res.write_all(o.as_bytes()).unwrap();
        println!("E9DONE {dur} {abort_reason}");
        return;
    }

    // E9-H2: diagnostic run (durability not guaranteed): no crash or recovery, WAL inventory.
    if std::env::var("E9_DIAG").is_ok_and(|v| v == "1") {
        let _ = Command::new("kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .status();
        let _ = d.child.wait();
        put(
            "diag_marker_present",
            data.join("DIAG_NO_DURABILITY").exists().to_string(),
        );
        for sh in 0..4 {
            let dir = data.join(format!("shard-{sh}"));
            let mut wal: Vec<String> = Vec::new();
            let (mut snaps, mut tmps) = (0, 0);
            for e in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                let n = e.file_name().to_string_lossy().to_string();
                if n.starts_with("wal-") {
                    wal.push(n);
                } else if n.ends_with(".tmp") {
                    tmps += 1;
                } else if n.starts_with("snap-") {
                    snaps += 1;
                }
            }
            wal.sort();
            put(
                &format!("diag_shard{sh}"),
                format!(
                    "wal_segments={} first={} snaps={snaps} tmps={tmps}",
                    wal.len(),
                    wal.first().cloned().unwrap_or_default()
                ),
            );
        }
        res.write_all(o.as_bytes()).unwrap();
        println!("E9DONE {dur} {abort_reason} diag");
        return;
    }

    // Phase 2: crash after a pause (> sync_interval_ms); everything that was acknowledged must be found.
    std::thread::sleep(Duration::from_secs(3));
    d.sigkill();
    let (mut d2, ready1) = Daemon::start(&out, &data, &dur, snap, 1);
    put(
        "recovery1_ready_ms",
        format!("{:.0}", ready1.as_secs_f64() * 1000.0),
    );
    let mut c = d2.client();
    let r1 = stats_of(&mut c, 1);
    let tmp_list = |data: &Path| -> String {
        let mut v = Vec::new();
        if let Ok(rd) = std::fs::read_dir(data) {
            for sh in rd.flatten() {
                if let Ok(fs) = std::fs::read_dir(sh.path()) {
                    for e in fs.flatten() {
                        let n = e.file_name().to_string_lossy().to_string();
                        if n.ends_with(".tmp") {
                            let m = e.metadata().ok();
                            let age = m
                                .as_ref()
                                .and_then(|m| m.modified().ok())
                                .and_then(|t| t.elapsed().ok())
                                .map(|d| d.as_millis())
                                .unwrap_or(0);
                            v.push(format!(
                                "{}/{n}:{}B:age_ms={age}",
                                sh.file_name().to_string_lossy(),
                                m.map(|m| m.len()).unwrap_or(0)
                            ));
                        }
                    }
                }
            }
        }
        if v.is_empty() {
            "none".into()
        } else {
            v.join(";")
        }
    };
    let tmp_n = |data: &Path| {
        std::fs::read_dir(data)
            .map(|rd| {
                rd.flatten()
                    .filter_map(|sh| std::fs::read_dir(sh.path()).ok())
                    .flatten()
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
                    .count()
            })
            .unwrap_or(0)
    };
    put("tmp_after_open1", tmp_list(&data));
    put("tmp_files_after_recovery1", tmp_n(&data).to_string());
    put(
        "c1_after_recovery1",
        format!(
            "ready={} claimed={} completed={}",
            r1.ready, r1.claimed, r1.completed
        ),
    );
    let v1 = verify_get(&mut c, &s1_ids, plen);
    put("crash1_idle_verify", format!("{v1:?}"));

    // Phase 3: immediate crash after the last ACK of a burst of sentinels.
    let burst: Vec<_> = (0..4u128)
        .map(|t| {
            let mut c = d2.client();
            std::thread::spawn(move || {
                let mut ok = Vec::new();
                let mut errs = 0;
                for k in 0..500u128 {
                    let id = (t + 100) * 1_000_000_000_000 + k;
                    match c.call(&push_req(id, 2, plen)) {
                        Ok(Response::Push(_)) => ok.push(id),
                        _ => errs += 1,
                    }
                }
                (ok, errs)
            })
        })
        .collect();
    let mut s2_ids: Vec<u128> = Vec::new();
    let mut burst_err = 0;
    for h in burst {
        let (ok, e) = h.join().unwrap();
        s2_ids.extend(ok);
        burst_err += e;
    }
    d2.sigkill();
    let (mut d3, ready2) = Daemon::start(&out, &data, &dur, snap, 2);
    put(
        "recovery2_ready_ms",
        format!("{:.0}", ready2.as_secs_f64() * 1000.0),
    );
    put("tmp_after_open2", tmp_list(&data));
    let mut c = d3.client();
    let mut all: Vec<u128> = s1_ids.clone();
    all.extend(&s2_ids);
    put("burst_acked", s2_ids.len().to_string());
    put("burst_err", burst_err.to_string());
    put(
        "crash2_phase1_ids_verify",
        format!("{:?}", verify_get(&mut c, &s1_ids, plen)),
    );
    put(
        "crash2_burst_ids_verify",
        format!("{:?}", verify_get(&mut c, &s2_ids, plen)),
    );
    let acked: HashSet<u128> = all.iter().copied().collect();
    let (seen, dups, bad, extra, lost) = drain_ch2(&mut c, &acked);
    put("tmp_files_after_recovery2", tmp_n(&data).to_string());
    put("tmp_after_verify2", tmp_list(&data));
    put("drain_c2_read", seen.to_string());
    put("drain_duplicates", dups.to_string());
    put("drain_bad_payload", bad.to_string());
    put("drain_extra_unacked_present", extra.to_string());
    put("drain_acked_missing", lost.to_string());
    put("tmp_after_drain2", tmp_list(&data));
    // 50 samples at 20 ms: a .tmp that changes name/sequence is a publication in progress, not a leftover.
    let mut samples_with_tmp = 0;
    let mut names = std::collections::BTreeSet::new();
    for _ in 0..50 {
        let l = tmp_list(&data);
        if l != "none" {
            samples_with_tmp += 1;
            for part in l.split(';') {
                names.insert(part.split(':').next().unwrap_or("").to_string());
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    put("tmp_samples_with_tmp_of_50", samples_with_tmp.to_string());
    put("tmp_distinct_names_seen", names.len().to_string());
    let t = Instant::now();
    let _ = Command::new("kill")
        .arg("-TERM")
        .arg(d3.child.id().to_string())
        .status();
    let _ = d3.child.wait();
    put(
        "sigterm_exit_ms",
        format!("{:.0}", t.elapsed().as_secs_f64() * 1000.0),
    );
    put("tmp_after_sigterm", tmp_list(&data));
    res.write_all(o.as_bytes()).unwrap();
    println!("E9DONE {dur} {abort_reason}");
    assert!(drain_ok, "drainage non abouti : {drain_diag}");
}
