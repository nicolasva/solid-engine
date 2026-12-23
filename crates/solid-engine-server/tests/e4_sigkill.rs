//! E4 (experimental bench, `#[ignore]`): paired SIGKILL snapshot worker OFF/ON.
//! Matrix: mode (strict, balanced) x scenario (A after ACK without snapshot, B `.tmp` visible, C new `.snap` visible)
//! x worker (0/1) x seeds. Independent disk oracle (copy of `durability.rs`). Variables: E4_OUT, E4_KEEP, E4_SEEDS, E4_ONLY.
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Payload size (E4_PAYLOAD, at least 16 bytes): allows crossing the WAL byte budget.
fn pl() -> usize {
    static PL: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *PL.get_or_init(|| {
        std::env::var("E4_PAYLOAD")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(16)
            .max(16)
    })
}

fn push(id: u128) -> Request {
    let mut payload = id.to_le_bytes().to_vec();
    payload.resize(pl(), 0xA5);
    Request::PushJob(PushRequest {
        job_id: id,
        channel_id: 1,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload,
    })
}

struct Daemon {
    child: Child,
    sock: PathBuf,
}

impl Daemon {
    fn start(dir: &Path, snap_every: u64, durability: &str, worker: &str, gen: u32) -> Self {
        let sock = dir.join("e.sock");
        let cfg_path = dir.join("engine.toml");
        let toml = format!(
            "[engine]\nshards = 2\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n\
             [storage]\ndurability = \"{durability}\"\ndata_dir = \"{}\"\nsnapshot_every_records = {snap_every}\nsnapshot_single_flight = true\n",
            sock.display(),
            dir.join("data").display()
        );
        std::fs::write(&cfg_path, toml).unwrap();
        let err = std::fs::File::create(dir.join(format!("stderr-{gen}.log"))).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"))
            .arg("--config")
            .arg(&cfg_path)
            .env("SOLID_ENGINE_SNAPSHOT_WORKER", worker)
            .stderr(Stdio::from(err))
            .spawn()
            .unwrap();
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
/// then WAL records of consecutive seq up to the first invalid, truncated or sequence-break record.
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
                if id < ID_LIMIT && channel == 1 && state == JobState::Ready as u8 && plen == pl() {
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

/// Files present per shard: (number of .tmp, seq of the last snapshot, first seqs of the WAL segments, number of snapshots).
fn scan(data: &Path) -> Vec<(usize, u64, Vec<u64>, usize)> {
    (0..ORACLE_SHARDS)
        .map(|sh| {
            let (mut tmp, mut snaps, mut segs) = (0usize, Vec::new(), Vec::new());
            if let Ok(rd) = std::fs::read_dir(data.join(format!("shard-{sh}"))) {
                for e in rd.flatten() {
                    let n = e.file_name().to_string_lossy().into_owned();
                    if n.ends_with(".tmp") {
                        tmp += 1;
                    } else if let Some(s) = n
                        .strip_prefix("snap-")
                        .and_then(|s| s.strip_suffix(".snap"))
                    {
                        snaps.push(s.parse::<u64>().unwrap_or(0));
                    } else if let Some(s) =
                        n.strip_prefix("wal-").and_then(|s| s.strip_suffix(".log"))
                    {
                        segs.push(s.parse::<u64>().unwrap_or(0));
                    }
                }
            }
            segs.sort();
            (
                tmp,
                snaps.iter().copied().max().unwrap_or(0),
                segs,
                snaps.len(),
            )
        })
        .collect()
}

fn snap_names(data: &Path) -> std::collections::HashSet<String> {
    let mut s = std::collections::HashSet::new();
    for sh in 0..ORACLE_SHARDS {
        if let Ok(rd) = std::fs::read_dir(data.join(format!("shard-{sh}"))) {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().into_owned();
                if n.ends_with(".snap") {
                    s.insert(format!("{sh}/{n}"));
                }
            }
        }
    }
    s
}

fn has_tmp(data: &Path) -> bool {
    scan(data).iter().any(|s| s.0 > 0)
}

/// Classifies the disk state after the kill. `B_tmp`: snapshot being written (a .tmp remains).
/// `C_in_window`: snapshot published AND fully covered WAL segment still present (`snapshot_finish` cleanup not finished);
/// this is the only disk proof of a kill between publication and end of finish. `C_published_indet`: snapshot published, exact instant indeterminate.
fn classify(post: &[(usize, u64, Vec<u64>, usize)]) -> &'static str {
    if post.iter().any(|s| s.0 > 0) {
        return "B_tmp";
    }
    let in_window = post
        .iter()
        .any(|(_, snap, segs, _)| *snap > 0 && segs.windows(2).any(|w| w[1] <= snap + 1));
    if in_window {
        return "C_in_window";
    }
    if post.iter().any(|s| s.1 > 0) {
        return "C_published_indet";
    }
    "A_no_snapshot"
}

fn run_one(mode: &str, worker: &str, scen: char, seed: u64, keep: &Path) -> (String, bool) {
    let label = format!("e4_{mode}_{scen}_w{worker}_s{seed}");
    let dir = std::env::temp_dir().join(format!(
        "se-e4-{}-{mode}{scen}{worker}{seed}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let data = dir.join("data");
    let snap_every = if scen == 'A' { 1_000_000 } else { 20 };
    let warm = 40 + (seed * 53) % 260;
    let daemon = Daemon::start(&dir, snap_every, mode, worker, 0);
    let handles: Vec<_> = (0..4u128)
        .map(|t| {
            let mut c = daemon.client();
            let base = 1 + t * 100_000;
            std::thread::spawn(move || {
                let mut acked = Vec::new();
                for k in 0..100_000u128 {
                    match c.call(&push(base + k)) {
                        Ok(Response::Push(_)) => acked.push(base + k),
                        _ => return (acked, base + k),
                    }
                }
                (acked, base + 100_000)
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(warm));
    let mut trigger = "delay";
    let baseline = snap_names(&data);
    if scen != 'A' {
        let deadline = Instant::now() + Duration::from_secs(5);
        trigger = "timeout";
        while Instant::now() < deadline {
            let hit = if scen == 'B' {
                has_tmp(&data)
            } else {
                !snap_names(&data).is_subset(&baseline)
            };
            if hit {
                trigger = if scen == 'B' { "tmp_seen" } else { "snap_seen" };
                break;
            }
            std::thread::sleep(Duration::from_micros(30));
        }
    }
    daemon.sigkill();
    let post = scan(&data);
    let class = classify(&post);
    let (mut confirmed, mut sent_max) = (Vec::new(), 0u128);
    for h in handles {
        let (acked, last) = h.join().unwrap();
        confirmed.extend(acked);
        sent_max = sent_max.max(last);
    }
    let oracle = recoverable_from_disk(&data);
    let durable: u64 = oracle.ids.iter().map(|w| w.count_ones() as u64).sum();
    let t_rec = Instant::now();
    let daemon = Daemon::start(&dir, snap_every, mode, worker, 1);
    let rec_ms = t_rec.elapsed().as_secs_f64() * 1000.0;
    let mut c = daemon.client();
    let (mut i1, mut i2, mut i3, mut i4, mut lost, mut recovered_acked) =
        (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    let mut conf_bits = vec![0u64; ORACLE_WORDS];
    let mut dup = 0u64;
    for id in &confirmed {
        if bit_get(&conf_bits, *id) {
            dup += 1;
        }
        bit_set(&mut conf_bits, *id);
        let on_disk = bit_get(&oracle.ids, *id);
        match c.call(&Request::GetJob { job_id: *id }).unwrap() {
            Response::Job(v) => {
                recovered_acked += 1;
                let exact = v.job_id == *id
                    && v.channel_id == 1
                    && v.state == JobState::Ready
                    && v.attempts == 0
                    && v.payload_length as usize == pl();
                if !on_disk {
                    i3 += 1;
                } else if !exact {
                    i1 += 1;
                }
            }
            _ => {
                lost += 1;
                if on_disk {
                    i1 += 1;
                } else {
                    i2 += 1;
                }
            }
        }
    }
    let mut unacked = 0u64;
    for (w, word) in oracle.ids.iter().enumerate() {
        let mut rest = word & !conf_bits[w];
        while rest != 0 {
            let id = (w as u128) * 64 + rest.trailing_zeros() as u128;
            rest &= rest - 1;
            match c.call(&Request::GetJob { job_id: id }).unwrap() {
                Response::Job(_) => unacked += 1,
                _ => i4 += 1,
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
    let total = s.ready + s.claimed + s.completed;
    i4 += total.abs_diff(durable);
    let above_sent = u64::from(total as u128 > sent_max);
    daemon.sigkill();
    let stderr_issues: usize = (0..2)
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
    // Contract: strict = every ACK must survive (lost == 0); balanced = loss allowed only if the record is missing on disk (I2).
    let strict_viol = u64::from(mode == "strict" && lost > 0);
    let ok = i1 == 0
        && i3 == 0
        && i4 == 0
        && (lost == i2)
        && strict_viol == 0
        && oracle.unexpected == 0
        && oracle.bad_records == 0
        && dup == 0
        && above_sent == 0
        && unacked <= 4
        && stderr_issues == 0;
    let line = format!(
        "{label} class={class} trigger={trigger} warm_ms={warm} acked={} durable_oracle={durable} recovered_acked={recovered_acked} lost_acked={lost} unacked_on_disk={unacked} \
         I1={i1} I2={i2} I3={i3} I4={i4} dup={dup} strict_viol={strict_viol} bad_crc={} unexpected={} stderr_issues={stderr_issues} total_recovered={total} rec_ms={rec_ms:.1} \
         post={post:?} OK={ok}",
        confirmed.len(),
        oracle.bad_records,
        oracle.unexpected
    );
    let _ = std::fs::copy(
        dir.join("stderr-0.log"),
        keep.join(format!("{label}.stderr0")),
    );
    if ok {
        let _ = std::fs::remove_dir_all(&dir);
    } else {
        let dst = keep.join(&label);
        let _ = std::fs::remove_dir_all(&dst);
        let _ = Command::new("cp").arg("-R").arg(&dir).arg(&dst).status();
        let _ = std::fs::remove_dir_all(&dir);
    }
    (line, ok)
}

#[test]
#[ignore]
fn e4_matrix() {
    let out = std::env::var("E4_OUT").unwrap_or_else(|_| "/tmp/e4.out".into());
    let keep = PathBuf::from(std::env::var("E4_KEEP").unwrap_or_else(|_| "/tmp/e4_keep".into()));
    std::fs::create_dir_all(&keep).unwrap();
    let seeds: u64 = std::env::var("E4_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let only = std::env::var("E4_ONLY").ok();
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&out)
        .unwrap();
    for scen in ['A', 'B', 'C'] {
        for mode in ["strict", "balanced"] {
            for seed in 1..=seeds {
                let order: [&str; 2] = if seed % 2 == 1 {
                    ["0", "1"]
                } else {
                    ["1", "0"]
                };
                for w in order {
                    if only
                        .as_ref()
                        .is_some_and(|o| !format!("{mode}{scen}").contains(o.as_str()))
                    {
                        continue;
                    }
                    let (line, ok) = run_one(mode, w, scen, seed, &keep);
                    writeln!(f, "{line}").unwrap();
                    f.flush().unwrap();
                    assert!(ok, "violation E4, arrêt de la campagne : {line}");
                }
            }
        }
    }
    writeln!(f, "DONE").unwrap();
}
