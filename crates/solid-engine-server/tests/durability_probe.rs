//! camp34 phase 3D (investigation, `--ignored`): instrumented copy of
//! `sigkill_during_continuous_snapshots_balanced_single_flight_recovers_consistently` (durability.rs).
//! Same loop and same durations; it adds, per iteration, the classification of losses based on the WALs and snapshots
//! actually present on disk after the SIGKILL and the writer lag sampled by the server (SOLID_ENGINE_WAL_LAG, can be
//! disabled with PROBE_LAG=0). The share of lost jobs is printed, never checked: `balanced` does not bound it.
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SHARDS: usize = 2;
const WORDS: usize = 1 << 20;

fn temp_dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("se-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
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

type Lag = Arc<Mutex<Vec<[u64; 4]>>>;
type PrevIteration = (u64, u128, Vec<[u64; 4]>, usize, [u128; 4]);

struct Daemon {
    child: Child,
    sock: PathBuf,
    lag: Lag,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl Daemon {
    fn start(dir: &Path, lag_on: bool) -> Self {
        let sock = dir.join("e.sock");
        let cfg_path = dir.join("engine.toml");
        let toml = format!(
            "[engine]\nshards = 2\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n\
             [storage]\ndurability = \"balanced\"\ndata_dir = \"{}\"\nsnapshot_every_records = 20\nsnapshot_single_flight = true\n",
            sock.display(),
            dir.join("data").display(),
        );
        std::fs::write(&cfg_path, toml).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        cmd.arg("--config").arg(&cfg_path);
        if lag_on {
            cmd.env("SOLID_ENGINE_WAL_LAG", "1").stderr(Stdio::piped());
        } else {
            cmd.stderr(Stdio::null());
        }
        let mut child = cmd.spawn().unwrap();
        let lag: Lag = Arc::new(Mutex::new(Vec::new()));
        let reader = child.stderr.take().map(|err| {
            let l2 = lag.clone();
            std::thread::spawn(move || {
                for line in BufReader::new(err).lines().map_while(|l| l.ok()) {
                    let Some(rest) = line.strip_prefix("wal_lag ") else {
                        continue;
                    };
                    let mut last = Vec::new();
                    for tok in rest.split(' ').skip(1) {
                        let Some((_, v)) = tok.split_once(':') else {
                            continue;
                        };
                        let v: Vec<u64> = v.split(',').filter_map(|x| x.parse().ok()).collect();
                        if v.len() == 4 {
                            last.push([v[0], v[1], v[2], v[3]]);
                        }
                    }
                    *l2.lock().unwrap() = last;
                }
            })
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        while Client::connect_unix(&sock).is_err() {
            assert!(Instant::now() < deadline, "server did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        Self {
            child,
            sock,
            lag,
            reader,
        }
    }
    fn client(&self) -> Client<std::os::unix::net::UnixStream> {
        Client::connect_unix(&self.sock).unwrap()
    }
    fn sigkill(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        if let Some(r) = self.reader.take() {
            let _ = r.join();
        }
    }
}

fn crc32(table: &[u32; 256], data: &[u8]) -> u32 {
    let mut c = !0u32;
    for &x in data {
        c = table[((c ^ x as u32) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}
fn mark(bits: &mut [u64], id: u32) {
    bits[(id >> 6) as usize] |= 1 << (id & 63);
}
fn has(bits: &[u64], id: u32) -> bool {
    bits[(id >> 6) as usize] >> (id & 63) & 1 == 1
}

struct Disk {
    push: Vec<u64>,
    snap_pattern: Vec<u64>,
    torn_bytes: u64,
    bad_records: u64,
}

/// Valid WAL records (CRC) up to the first invalid one, per shard, and identifier pattern in the snapshots.
fn read_disk(data: &Path) -> Disk {
    let mut d = Disk {
        push: vec![0; WORDS],
        snap_pattern: vec![0; WORDS],
        torn_bytes: 0,
        bad_records: 0,
    };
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
    for sh in 0..SHARDS {
        let Ok(rd) = std::fs::read_dir(data.join(format!("shard-{sh}"))) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            let Ok(b) = std::fs::read(&p) else { continue };
            if name.ends_with(".snap") {
                for i in 0..b.len().saturating_sub(16) {
                    if b[i + 4..i + 16].iter().all(|&x| x == 0) {
                        let id = u32::from_le_bytes(b[i..i + 4].try_into().unwrap());
                        // The 128-bit identifier also appears as the payload in the record: two nearby occurrences.
                        let end = (i + 100).min(b.len());
                        let twice =
                            end > i + 32 && b[i + 16..end].windows(16).any(|w| w == &b[i..i + 16]);
                        if twice && (1..(1 << 26)).contains(&id) {
                            mark(&mut d.snap_pattern, id);
                        }
                    }
                }
            } else if name.ends_with(".log") {
                let mut off = 8;
                while off + 36 <= b.len() {
                    let len = u32::from_le_bytes(b[off..off + 4].try_into().unwrap()) as usize;
                    let total = 32 + len + 4;
                    if off + total > b.len() {
                        break;
                    }
                    let crc =
                        u32::from_le_bytes(b[off + total - 4..off + total].try_into().unwrap());
                    if crc32(&table, &b[off..off + total - 4]) != crc {
                        d.bad_records += 1;
                        break;
                    }
                    let rtype = b[off + 5];
                    let id = u128::from_le_bytes(b[off + 16..off + 32].try_into().unwrap());
                    if id < (1 << 26) && rtype == 1 {
                        mark(&mut d.push, id as u32);
                    }
                    off += total;
                }
                d.torn_bytes += (b.len() - off.min(b.len())) as u64;
            }
        }
    }
    d
}

#[test]
#[ignore]
fn balanced_loss_probe() {
    let lag_on = std::env::var("PROBE_LAG").map(|v| v != "0").unwrap_or(true);
    let label = std::env::var("PROBE_LABEL").unwrap_or_else(|_| "x".into());
    let dir = temp_dir("pb");
    let confirmed: Arc<Mutex<Vec<u128>>> = Arc::new(Mutex::new(Vec::new()));
    let (mut next_id, mut sent_max) = (1u128, 0u128);
    let (mut lost_total, mut checked_total) = (0usize, 0usize);
    // Disk state right after the last SIGKILL, and description of the killed iteration.
    let mut disk: Option<Disk> = None;
    let mut prev: Option<PrevIteration> = None;
    let (mut lost_wal, mut lost_snap, mut lost_neither, mut lost_old) =
        (0usize, 0usize, 0usize, 0usize);
    let mut holes = 0usize;
    for iter in 0..12u64 {
        let mut daemon = Daemon::start(&dir, lag_on);
        let mut lost_iter = 0usize;
        {
            let mut c = daemon.client();
            let mut ids = confirmed.lock().unwrap();
            let mut kept = Vec::with_capacity(ids.len());
            let mut tail_max = 0u128;
            // Killed iteration, per connection and shard: last job found, first job lost.
            let mut tail = [[(0u128, u128::MAX); SHARDS]; 4];
            let (mut l_wal, mut l_snap, mut l_neither, mut l_old) =
                (0usize, 0usize, 0usize, 0usize);
            let (base_prev, last_conf) = prev.as_ref().map(|p| (p.1, p.4)).unwrap_or((0, [0; 4]));
            for id in ids.iter() {
                let th = (id.saturating_sub(base_prev) / 100_000).min(3) as usize;
                let (found_max, lost_min) = &mut tail[th][shard_for(1, &id.to_le_bytes(), SHARDS)];
                match c.call(&Request::GetJob { job_id: *id }).unwrap() {
                    Response::Job(_) => {
                        kept.push(*id);
                        if *id >= base_prev {
                            *found_max = (*found_max).max(*id);
                        }
                    }
                    _ => {
                        lost_total += 1;
                        lost_iter += 1;
                        *lost_min = (*lost_min).min(*id);
                        if *id < base_prev {
                            l_old += 1;
                        }
                        tail_max = tail_max.max(last_conf[th].saturating_sub(*id));
                        let d = disk.as_ref().unwrap();
                        if has(&d.push, *id as u32) {
                            l_wal += 1;
                        } else if has(&d.snap_pattern, *id as u32) {
                            l_snap += 1;
                        } else {
                            l_neither += 1;
                        }
                    }
                }
            }
            holes += tail
                .iter()
                .flatten()
                .filter(|(found, lost)| lost < found)
                .count();
            checked_total += ids.len();
            *ids = kept;
            let Response::Stats(s) = c
                .call(&Request::GetQueueStats {
                    channel_id: Some(1),
                })
                .unwrap()
            else {
                panic!()
            };
            let total = (s.ready + s.claimed + s.completed) as u128;
            if let Some((it, _, lag, conf_iter, _)) = prev.take() {
                let d = disk.as_ref().unwrap();
                let fr: String = lag
                    .iter()
                    .enumerate()
                    .map(|(i, s)| {
                        format!(
                            " s{i}[sent={} written={} synced={} snap={} pend={}]",
                            s[0],
                            s[1],
                            s[2],
                            s[3],
                            s[0].saturating_sub(s[1])
                        )
                    })
                    .collect();
                let pend: u64 = lag.iter().map(|s| s[0].saturating_sub(s[1])).sum();
                println!(
                    "PB3D {label} iter={it} pend_total={pend} confirmés_iter={conf_iter} perdus={lost_iter} [wal_valide_sur_disque={l_wal} snapshot={l_snap} absent_du_disque={l_neither} itérations_précédentes={l_old}] queue_max_ids={tail_max} wal_invalides={} octets_torn={} récupérés={total} envoyés_max={sent_max} |{fr}",
                    d.bad_records, d.torn_bytes
                );
            }
            lost_wal += l_wal;
            lost_snap += l_snap;
            lost_neither += l_neither;
            lost_old += l_old;
            assert!(
                total <= sent_max,
                "iter {iter}: {total} jobs récupérés pour {sent_max} envoyés"
            );
        }
        let before = confirmed.lock().unwrap().len();
        let handles: Vec<_> = (0..4u128)
            .map(|t| {
                let (mut c, confirmed) = (daemon.client(), confirmed.clone());
                let base = next_id + t * 100_000;
                std::thread::spawn(move || {
                    for k in 0..100_000u128 {
                        match c.call(&push(base + k)) {
                            Ok(Response::Push(_)) => confirmed.lock().unwrap().push(base + k),
                            _ => return base + k,
                        }
                    }
                    base + 100_000
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(40 + (iter * 53) % 260));
        let lag_snapshot = daemon.lag.lock().unwrap().clone();
        daemon.sigkill();
        let mut last_conf = [0u128; 4];
        for (t, h) in handles.into_iter().enumerate() {
            let r = h.join().unwrap();
            sent_max = sent_max.max(r);
            last_conf[t] = r.saturating_sub(1);
        }
        disk = Some(read_disk(&dir.join("data")));
        let conf_iter = confirmed.lock().unwrap().len() - before;
        prev = Some((iter, next_id, lag_snapshot, conf_iter, last_conf));
        next_id += 4 * 100_000;
    }
    println!(
        "PB3D_SUM {label}: vérifiés={checked_total} perdus={lost_total} ({:.2} %) [wal_valide_sur_disque={lost_wal} snapshot={lost_snap} absent_du_disque={lost_neither} itérations_précédentes={lost_old}]",
        lost_total as f64 * 100.0 / checked_total.max(1) as f64
    );
    // What `balanced` guarantees: an acknowledged job can only disappear with the last records of its shard, never written, and a
    // job found after one restart is found after all the following ones.
    assert_eq!(
        (lost_wal, lost_snap, lost_old, holes),
        (0, 0, 0, 0),
        "perte d'un job présent sur le disque (WAL, snapshot), d'une itération précédente, ou avec un trou"
    );
}
