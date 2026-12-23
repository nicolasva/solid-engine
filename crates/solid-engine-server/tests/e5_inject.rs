//! E5 (experimental bench, `#[ignore]`): server abort (`SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT=n`, first occurrence of
//! boundary n) on both snapshot paths. Worker ON (`SOLID_ENGINE_SNAPSHOT_WORKER=1`, experimental): `publish` boundaries
//! 1 before the .tmp, 2 after the write, 3 after `sync_all`, 4 after the rename, 9 before the directory sync, then
//! `snapshot_finish` boundaries 5 (start) and 6 (after rotation, before removal of the covered segments). Worker OFF
//! (default, synchronous `snapshot`): 2 after the write, 9 after the rename (before the directory sync), 10 after
//! rotation (before removal). The `segment::create` boundaries numbered 5 to 8 as well (WAL-02, covered by
//! `w2_sigkill_rotation`) are made unreachable here. Independent disk oracle, invariants I1 to I4, sequence continuity
//! on disk, then activity resumption, second SIGKILL and second recovery. Variables: E5_OUT, E5_KEEP, E5_SEEDS
//! (repetitions per case), E5_ONLY (boundaries).
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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

struct Daemon {
    child: Child,
    sock: PathBuf,
}

impl Daemon {
    fn start(dir: &Path, durability: &str, worker: bool, gen: u32, crash: Option<u8>) -> Self {
        let sock = dir.join("e.sock");
        let cfg_path = dir.join("engine.toml");
        let toml = format!(
            "[engine]\nshards = 2\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n\
             [storage]\ndurability = \"{durability}\"\ndata_dir = \"{}\"\nsnapshot_every_records = 20\nsnapshot_single_flight = true\n",
            sock.display(),
            dir.join("data").display()
        );
        std::fs::write(&cfg_path, toml).unwrap();
        let err = std::fs::File::create(dir.join(format!("stderr-{gen}.log"))).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        cmd.arg("--config")
            .arg(&cfg_path)
            .env(
                "SOLID_ENGINE_SNAPSHOT_WORKER",
                if worker { "1" } else { "0" },
            )
            .stderr(Stdio::from(err));
        if let Some(n) = crash {
            // `segment::create` reads the same variable for its boundaries 5 to 8 (startup, rotations): without an
            // unreachable occurrence, the server would abort while creating its first segment.
            cmd.env("SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT", n.to_string())
                .env("SOLID_ENGINE_TEST_ROTATION_CRASH_NTH", u32::MAX.to_string());
        }
        let child = cmd.spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while Client::connect_unix(&sock).is_err() {
            assert!(
                Instant::now() < deadline,
                "server did not start (voir stderr-{gen}.log)"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        Self { child, sock }
    }
    fn client(&self) -> Client<std::os::unix::net::UnixStream> {
        Client::connect_unix(&self.sock).unwrap()
    }
    fn sigkill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
    /// Waits for the process to die (injection); `None` if it does not happen within the delay (the process is then killed).
    fn wait_crash(mut self, secs: u64) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + Duration::from_secs(secs);
        while Instant::now() < deadline {
            if let Ok(Some(st)) = self.child.try_wait() {
                return Some(st);
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        None
    }
}

const ORACLE_SHARDS: usize = 2;
const ORACLE_WORDS: usize = 1 << 20;
const ID_LIMIT: u128 = 1 << 26;

fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    for (i, t) in table.iter_mut().enumerate() {
        let mut c = i as u32;
        for _ in 0..8 {
            c = if c & 1 == 1 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
        }
        *t = c;
    }
    table
}
fn crc32(table: &[u32; 256], data: &[u8]) -> u32 {
    !data.iter().fold(!0u32, |c, &x| {
        table[((c ^ x as u32) & 0xff) as usize] ^ (c >> 8)
    })
}
fn bit_set(bits: &mut [u64], id: u128) {
    bits[(id >> 6) as usize] |= 1 << (id & 63);
}
fn bit_get(bits: &[u64], id: u128) -> bool {
    bits[(id >> 6) as usize] >> (id & 63) & 1 == 1
}

struct Recoverable {
    ids: Vec<u64>,
    unexpected: u64,
    bad_records: u64,
}

/// Recoverable set according to the disk (independent reimplementation of `recover_shard`): last valid snapshot,
/// then WAL records of consecutive seq up to the first invalid or truncated record or sequence break.
fn recoverable_from_disk(data: &Path) -> Recoverable {
    let table = crc_table();
    let mut r = Recoverable {
        ids: vec![0; ORACLE_WORDS],
        unexpected: 0,
        bad_records: 0,
    };
    for sh in 0..ORACLE_SHARDS {
        let Ok(rd) = std::fs::read_dir(data.join(format!("shard-{sh}"))) else {
            continue;
        };
        let (mut snaps, mut logs) = (Vec::new(), Vec::new());
        for p in rd.flatten().map(|e| e.path()) {
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            if name.starts_with("snap-") && name.ends_with(".snap") {
                snaps.push(p);
            } else if name.starts_with("wal-") && name.ends_with(".log") {
                logs.push(p);
            }
        }
        snaps.sort();
        logs.sort();
        let mut snap_seq = 0u64;
        for p in snaps.iter().rev() {
            let Ok(b) = std::fs::read(p) else { continue };
            if b.len() < 30 + 4 {
                continue;
            }
            let (body, crc) = b.split_at(b.len() - 4);
            if crc32(&table, body) != u32::from_le_bytes(crc.try_into().unwrap()) {
                r.bad_records += 1;
                continue;
            }
            snap_seq = u64::from_le_bytes(body[10..18].try_into().unwrap());
            let st = &body[26..];
            let n = u64::from_le_bytes(st[16..24].try_into().unwrap()) as usize;
            let mut off = 24;
            for _ in 0..n {
                let id = u128::from_le_bytes(st[off..off + 16].try_into().unwrap());
                let channel = u16::from_le_bytes(st[off + 16..off + 18].try_into().unwrap());
                let state = st[off + 18];
                let plen = u32::from_le_bytes(st[off + 88..off + 92].try_into().unwrap()) as usize;
                if id < ID_LIMIT && channel == 1 && state == JobState::Ready as u8 && plen == 16 {
                    bit_set(&mut r.ids, id);
                } else {
                    r.unexpected += 1;
                }
                off += 92 + plen;
            }
            break;
        }
        let mut expected = snap_seq + 1;
        'segs: for p in &logs {
            let Ok(b) = std::fs::read(p) else { continue };
            let mut off = 8;
            while off + 36 <= b.len() {
                let total =
                    32 + u32::from_le_bytes(b[off..off + 4].try_into().unwrap()) as usize + 4;
                if off + total > b.len() {
                    break;
                }
                let crc = u32::from_le_bytes(b[off + total - 4..off + total].try_into().unwrap());
                if crc32(&table, &b[off..off + total - 4]) != crc {
                    r.bad_records += 1;
                    break 'segs;
                }
                let seq = u64::from_le_bytes(b[off + 8..off + 16].try_into().unwrap());
                if seq >= expected {
                    if seq != expected {
                        break 'segs;
                    }
                    expected += 1;
                    let id = u128::from_le_bytes(b[off + 16..off + 32].try_into().unwrap());
                    if b[off + 5] == 1 && id < ID_LIMIT {
                        bit_set(&mut r.ids, id);
                    } else {
                        r.unexpected += 1;
                    }
                }
                off += total;
            }
        }
    }
    r
}

/// Per shard: (seq of the last named snapshot, number of jobs it contains, segments (first named seq, last valid seq read)).
struct ShardDisk {
    snap_seq: u64,
    snap_jobs: Option<u64>,
    segs: Vec<(u64, Option<u64>)>,
}

fn shard_disk(data: &Path) -> Vec<ShardDisk> {
    let table = crc_table();
    (0..ORACLE_SHARDS)
        .map(|sh| {
            let dir = data.join(format!("shard-{sh}"));
            let (mut snaps, mut logs) = (Vec::new(), Vec::new());
            if let Ok(rd) = std::fs::read_dir(&dir) {
                for p in rd.flatten().map(|e| e.path()) {
                    let n = p.file_name().unwrap().to_string_lossy().into_owned();
                    if let Some(s) = n
                        .strip_prefix("snap-")
                        .and_then(|s| s.strip_suffix(".snap"))
                    {
                        snaps.push((s.parse::<u64>().unwrap_or(0), p.clone()));
                    } else if let Some(s) =
                        n.strip_prefix("wal-").and_then(|s| s.strip_suffix(".log"))
                    {
                        logs.push((s.parse::<u64>().unwrap_or(0), p.clone()));
                    }
                }
            }
            snaps.sort();
            logs.sort();
            let (snap_seq, snap_jobs) = snaps
                .last()
                .map(|(s, p)| {
                    let jobs = std::fs::read(p)
                        .ok()
                        .filter(|b| b.len() >= 34 + 24)
                        .map(|b| u64::from_le_bytes(b[26 + 16..26 + 24].try_into().unwrap()));
                    (*s, jobs)
                })
                .unwrap_or((0, None));
            let segs = logs
                .iter()
                .map(|(first, p)| {
                    let b = std::fs::read(p).unwrap_or_default();
                    let (mut off, mut last) = (8usize, None);
                    while off + 36 <= b.len() {
                        let total = 32
                            + u32::from_le_bytes(b[off..off + 4].try_into().unwrap()) as usize
                            + 4;
                        if off + total > b.len()
                            || crc32(&table, &b[off..off + total - 4])
                                != u32::from_le_bytes(
                                    b[off + total - 4..off + total].try_into().unwrap(),
                                )
                        {
                            break;
                        }
                        last = Some(u64::from_le_bytes(b[off + 8..off + 16].try_into().unwrap()));
                        off += total;
                    }
                    (*first, last)
                })
                .collect();
            ShardDisk {
                snap_seq,
                snap_jobs,
                segs,
            }
        })
        .collect()
}

/// Boundary invariants read from the disk (independent of `recover_shard`):
///  - no needed segment deleted: the first segment starts at `snap_seq + 1` at the latest;
///  - contiguous segments, with no overlap or gap;
///  - a snapshot of seq S contains exactly S jobs (this scenario only does Push, one record = one job);
///  - the number of recoverable jobs is the sum, per shard, of the last valid seq.
fn disk_violations(disk: &[ShardDisk], durable: u64) -> Vec<String> {
    let mut v = Vec::new();
    let mut end_sum = 0u64;
    for (sh, d) in disk.iter().enumerate() {
        if let Some(n) = d.snap_jobs {
            if n != d.snap_seq {
                v.push(format!("s{sh}:snapshot_{}_contient_{n}_jobs", d.snap_seq));
            }
        }
        match d.segs.first() {
            Some((f0, _)) if *f0 > d.snap_seq + 1 => v.push(format!(
                "s{sh}:trou_avant_premier_segment(first={f0},snap={})",
                d.snap_seq
            )),
            None if d.snap_seq == 0 => {}
            None => v.push(format!("s{sh}:aucun_segment")),
            _ => {}
        }
        for w in d.segs.windows(2) {
            match w[0].1 {
                Some(last) if last + 1 == w[1].0 => {}
                other => v.push(format!(
                    "s{sh}:discontinuite(seg {}..{other:?} -> seg {})",
                    w[0].0, w[1].0
                )),
            }
        }
        let end = d
            .segs
            .iter()
            .filter_map(|s| s.1)
            .max()
            .unwrap_or(0)
            .max(d.snap_seq);
        end_sum += end;
    }
    if end_sum != durable {
        v.push(format!("somme_des_seq={end_sum}_!=_durables={durable}"));
    }
    v
}

fn describe(disk: &[ShardDisk]) -> String {
    disk.iter()
        .enumerate()
        .map(|(sh, d)| {
            format!(
                "s{sh}[snap={}({:?}j) wal={:?}]",
                d.snap_seq, d.snap_jobs, d.segs
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Default)]
struct Verdict {
    i1: u64,
    i2: u64,
    i3: u64,
    i4: u64,
    lost: u64,
    dup: u64,
    unacked: u64,
    recovered_acked: u64,
    total: u64,
    kept: Vec<u128>,
}

fn verify(
    c: &mut Client<std::os::unix::net::UnixStream>,
    confirmed: &[u128],
    oracle: &Recoverable,
    durable: u64,
) -> Verdict {
    let mut r = Verdict::default();
    let mut conf_bits = vec![0u64; ORACLE_WORDS];
    for id in confirmed {
        if bit_get(&conf_bits, *id) {
            r.dup += 1;
        }
        bit_set(&mut conf_bits, *id);
        let on_disk = bit_get(&oracle.ids, *id);
        match c.call(&Request::GetJob { job_id: *id }).unwrap() {
            Response::Job(v) => {
                r.recovered_acked += 1;
                r.kept.push(*id);
                let exact = v.job_id == *id
                    && v.channel_id == 1
                    && v.state == JobState::Ready
                    && v.attempts == 0
                    && v.payload_length == 16;
                if !on_disk {
                    r.i3 += 1;
                } else if !exact {
                    r.i1 += 1;
                }
            }
            _ => {
                r.lost += 1;
                if on_disk {
                    r.i1 += 1;
                } else {
                    r.i2 += 1;
                }
            }
        }
    }
    for (w, word) in oracle.ids.iter().enumerate() {
        let mut rest = word & !conf_bits[w];
        while rest != 0 {
            let id = (w as u128) * 64 + rest.trailing_zeros() as u128;
            rest &= rest - 1;
            match c.call(&Request::GetJob { job_id: id }).unwrap() {
                Response::Job(_) => r.unacked += 1,
                _ => r.i4 += 1,
            }
        }
    }
    let Response::Stats(s) = c
        .call(&Request::GetQueueStats {
            channel_id: Some(1),
        })
        .unwrap()
    else {
        panic!()
    };
    r.total = s.ready + s.claimed + s.completed;
    r.i4 += r.total.abs_diff(durable);
    r
}

fn run_one(mode: &str, worker: bool, boundary: u8, seed: u64, keep: &Path) -> (String, bool) {
    let w = u8::from(worker);
    let label = format!("e5_{mode}_w{w}_b{boundary}_s{seed}");
    let dir = std::env::temp_dir().join(format!(
        "se-e5-{}-{mode}-w{w}b{boundary}s{seed}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let data = dir.join("data");
    let daemon = Daemon::start(&dir, mode, worker, 0, Some(boundary));
    let handles: Vec<_> = (0..4u128)
        .map(|t| {
            let mut c = daemon.client();
            let base = 1 + t * 100_000;
            std::thread::spawn(move || {
                let mut acked = Vec::new();
                for k in 0..100_000u128 {
                    match c.call(&push(base + k)) {
                        Ok(Response::Push(_)) => acked.push(base + k),
                        _ => return acked,
                    }
                }
                acked
            })
        })
        .collect();
    let status = daemon.wait_crash(30);
    let crashed = status.is_some_and(|s| s.signal() == Some(6));
    let mut confirmed = Vec::new();
    for h in handles {
        confirmed.extend(h.join().unwrap());
    }
    // Crash artifacts, before any recovery.
    let dst = keep.join(&label);
    let _ = std::fs::remove_dir_all(&dst);
    let _ = Command::new("cp").arg("-R").arg(&dir).arg(&dst).status();
    let disk = shard_disk(&data);
    let oracle = recoverable_from_disk(&data);
    let durable: u64 = oracle.ids.iter().map(|w| w.count_ones() as u64).sum();
    let mut dv = disk_violations(&disk, durable);
    let pre = describe(&disk);

    // Recovery 1.
    let t_rec = Instant::now();
    let d1 = Daemon::start(&dir, mode, worker, 1, None);
    let rec_ms = t_rec.elapsed().as_secs_f64() * 1000.0;
    let mut c = d1.client();
    let v1 = verify(&mut c, &confirmed, &oracle, durable);
    // Activity resumption (with snapshots), then second SIGKILL and second recovery.
    let mut confirmed2 = v1.kept.clone();
    for k in 0..300u128 {
        if let Ok(Response::Push(_)) = c.call(&push(900_000 + k)) {
            confirmed2.push(900_000 + k);
        }
    }
    drop(c);
    d1.sigkill();
    let disk2 = shard_disk(&data);
    let oracle2 = recoverable_from_disk(&data);
    let durable2: u64 = oracle2.ids.iter().map(|w| w.count_ones() as u64).sum();
    dv.extend(
        disk_violations(&disk2, durable2)
            .into_iter()
            .map(|s| format!("apres_reprise:{s}")),
    );
    let d2 = Daemon::start(&dir, mode, worker, 2, None);
    let mut c = d2.client();
    let v2 = verify(&mut c, &confirmed2, &oracle2, durable2);
    drop(c);
    d2.sigkill();
    let stderr_issues: usize = (0..3)
        .map(|g| {
            std::fs::read_to_string(dir.join(format!("stderr-{g}.log")))
                .unwrap_or_default()
                .lines()
                .filter(|l| {
                    let l = l.to_lowercase();
                    l.contains("error")
                        || l.contains("corrupt")
                        || l.contains("panic")
                        || l.contains("invalid")
                })
                .count()
        })
        .sum();
    // Contract: strict = every ACK survives; balanced = loss allowed only if the record is missing on disk (I2).
    let strict_viol = u64::from(mode == "strict" && (v1.lost > 0 || v2.lost > 0));
    let bad = |v: &Verdict| {
        v.i1 + v.i3 + v.i4 + v.dup + u64::from(v.lost != v.i2) + u64::from(v.unacked > 4)
    };
    let ok = crashed
        && bad(&v1) == 0
        && bad(&v2) == 0
        && strict_viol == 0
        && dv.is_empty()
        && oracle.unexpected + oracle.bad_records + oracle2.unexpected + oracle2.bad_records == 0
        && stderr_issues == 0;
    let line = format!(
        "{label} crashed_by_abort={crashed} acked={} durable={durable} rec1[acked_recovered={} lost={} I1={} I2={} I3={} I4={} unacked={} total={} dup={} ms={rec_ms:.1}] \
         rec2[acked={} recovered={} lost={} I1={} I2={} I3={} I4={} unacked={} total={}] strict_viol={strict_viol} bad_crc={} unexpected={} stderr_issues={stderr_issues} \
         disk_viol={dv:?} pre={pre} OK={ok}",
        confirmed.len(),
        v1.recovered_acked,
        v1.lost,
        v1.i1,
        v1.i2,
        v1.i3,
        v1.i4,
        v1.unacked,
        v1.total,
        v1.dup,
        confirmed2.len(),
        v2.recovered_acked,
        v2.lost,
        v2.i1,
        v2.i2,
        v2.i3,
        v2.i4,
        v2.unacked,
        v2.total,
        oracle.bad_records + oracle2.bad_records,
        oracle.unexpected + oracle2.unexpected
    );
    let _ = std::fs::write(dst.join("result.txt"), &line);
    let _ = std::fs::remove_dir_all(&dir);
    (line, ok)
}

#[test]
#[ignore]
fn e5_matrix() {
    let out = std::env::var("E5_OUT").unwrap_or_else(|_| "/tmp/e5.out".into());
    let keep = PathBuf::from(std::env::var("E5_KEEP").unwrap_or_else(|_| "/tmp/e5_keep".into()));
    std::fs::create_dir_all(&keep).unwrap();
    let seeds: u64 = std::env::var("E5_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let only: Option<Vec<u8>> = std::env::var("E5_ONLY")
        .ok()
        .map(|v| v.split(',').filter_map(|x| x.parse().ok()).collect());
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&out)
        .unwrap();
    // (worker, boundary): worker path (publication then finalization), then synchronous path.
    let cases = [
        (true, 1u8),
        (true, 2),
        (true, 3),
        (true, 4),
        (true, 9),
        (true, 5),
        (true, 6),
        (false, 2),
        (false, 9),
        (false, 10),
    ];
    for (worker, boundary) in cases {
        if only.as_ref().is_some_and(|o| !o.contains(&boundary)) {
            continue;
        }
        for mode in ["strict", "balanced"] {
            for seed in 1..=seeds {
                let (line, ok) = run_one(mode, worker, boundary, seed, &keep);
                writeln!(f, "{line}").unwrap();
                f.flush().unwrap();
                assert!(ok, "violation E5, arrêt de la campagne : {line}");
            }
        }
    }
    writeln!(f, "DONE").unwrap();
}
