//! Parts shared by the campaigns: reproducible random numbers, command line, clock, server process and its resources.
use solid_engine_core::{ClaimedJob, ErrorCode, Reservation, Stats};
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Smallest page of the supported systems; the pages of macOS arm64 (16,384 bytes) are multiples of it.
const PAGE: usize = 4096;

/// splitmix64: a run is entirely determined by its seed.
pub struct Rng(pub u64);

impl Rng {
    pub fn draw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.draw() % n
    }
    pub fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.draw() as u8).collect()
    }
}

/// `--key value` options.
pub struct Args(pub Vec<String>);

impl Args {
    /// The command, then its options.
    pub fn command() -> (String, Self) {
        let mut all = std::env::args().skip(1);
        let command = all.next().unwrap_or_default();
        (command, Self(all.collect()))
    }
    pub fn get(&self, key: &str) -> Option<&str> {
        let key = format!("--{key}");
        let i = self.0.iter().position(|a| *a == key)?;
        self.0.get(i + 1).map(String::as_str)
    }
    pub fn required(&self, key: &str) -> &str {
        self.get(key)
            .unwrap_or_else(|| panic!("--{key} is required"))
    }
    pub fn num(&self, key: &str, default: u64) -> u64 {
        self.get(key).map_or(default, |v| v.parse().unwrap())
    }
}

/// The wall clock, compared with the monotonic one.
///
/// The server and the tools read the same wall clock, but the system can set it back: the host of a virtual machine corrects it by several
/// milliseconds at once. A deadline that the server has seen pass can then be in the future for the tool that reads the clock after it.
pub mod clock {
    use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
    use std::sync::OnceLock;
    use std::time::{Duration, Instant, SystemTime};

    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    /// Largest difference seen between the two clocks, then its largest decrease, in microseconds.
    static LARGEST: AtomicI64 = AtomicI64::new(i64::MIN);
    static BACK: AtomicI64 = AtomicI64::new(0);

    /// `false` when the thread has waited for a processor between the two clocks: this comparison says nothing.
    fn compare() -> bool {
        let origin = ORIGIN.get_or_init(Instant::now);
        let monotonic = origin.elapsed();
        let wall = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        let precise = origin.elapsed() - monotonic < Duration::from_micros(100);
        if precise {
            let difference = wall.unwrap().as_micros() as i64 - monotonic.as_micros() as i64;
            let largest = LARGEST.fetch_max(difference, Relaxed).max(difference);
            BACK.fetch_max(largest - difference, Relaxed);
        }
        precise
    }

    /// Compares the clocks every millisecond, until the end of the program.
    pub fn watch() {
        std::thread::spawn(|| loop {
            compare();
            std::thread::sleep(Duration::from_millis(1));
        });
    }

    /// How far the wall clock has been set back since `watch`, in milliseconds. 0 on a machine that does not do it.
    pub fn back_ms() -> u64 {
        while !compare() {}
        let back = BACK.load(Relaxed) as u64;
        // Up to 100 microseconds come from the comparison itself.
        if back < 200 {
            0
        } else {
            back.div_ceil(1000)
        }
    }
}

/// A released server executable, started as a child process on a configuration file.
pub struct Server {
    pub child: Child,
    pub addr: String,
    /// Messages printed after the server started to listen.
    pub log: Arc<Mutex<Vec<String>>>,
}

impl Server {
    /// Starts `bin` and waits for its TCP address. The error contains everything the server printed.
    pub fn start(bin: &str, config: &Path) -> Result<Self, String> {
        let mut child = Command::new(bin)
            .arg("--config")
            .arg(config)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("{bin}: {e}"))?;
        let stderr = child.stderr.take().unwrap();
        let log = Arc::new(Mutex::new(vec![]));
        let (listening, address) = channel();
        let lines = log.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                match line.strip_prefix("solid-engine listening on tcp://") {
                    Some(a) => {
                        lines.lock().unwrap().clear();
                        let _ = listening.send(a.to_string());
                    }
                    None => lines.lock().unwrap().push(line),
                }
            }
        });
        // The channel closes as soon as the server ends.
        match address.recv_timeout(Duration::from_secs(60)) {
            Ok(addr) => Ok(Self { child, addr, log }),
            Err(_) => {
                let _ = child.kill();
                let status = child.wait().unwrap();
                let said = log.lock().unwrap().join(" | ");
                Err(format!("no listening address ({status}): {said}"))
            }
        }
    }
    /// Start after a signal received under load: applies the operator's procedure to each journal that ends with an unfinished record, and
    /// counts them in `cut`.
    pub fn start_after_signal(
        bin: &str,
        config: &Path,
        data: &Path,
        cut: &mut u64,
    ) -> Result<Self, String> {
        loop {
            match Self::start(bin, config) {
                Err(refusal) if cut_unfinished_record(data, &refusal) => *cut += 1,
                result => return result,
            }
        }
    }
    /// SIGKILL.
    pub fn kill(mut self) {
        let _ = self.child.kill();
        self.child.wait().unwrap();
    }
    pub fn stream(&self) -> TcpStream {
        let s = TcpStream::connect(&self.addr).unwrap();
        s.set_nodelay(true).unwrap();
        s
    }
    pub fn client(&self) -> Client<TcpStream> {
        Client::new(self.stream())
    }
    pub fn stats(&self) -> Stats {
        let mut c = self.client();
        loop {
            match c
                .call(&Request::GetQueueStats { channel_id: None })
                .unwrap()
            {
                Response::Stats(s) => return s,
                Response::Error(e) if e.code == ErrorCode::Overloaded => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                x => panic!("{x:?}"),
            }
        }
    }
}

/// Procedure of `docs/DURABILITY.md` for a start refused because the last record of a journal is unfinished.
///
/// A fatal signal can end a `write` between two pages. The record then stays cut at the end of the journal, or, on macOS, the file goes on
/// after the last byte that was copied, with pages of zeros. The engine refuses to start (decision Q-C10). Only these two cases are accepted, in
/// the last segment of the shard. Every other refusal stays a failure of the campaign. Returns true if the segment has been cut at the offset
/// given by the message.
pub fn cut_unfinished_record(data: &Path, refusal: &str) -> bool {
    let place = || {
        let (_, failure) = refusal.split_once("failed to start: shard ")?;
        let (shard, damage) = failure.split_once(": storage corruption: ")?;
        let (segment, damage) = damage.split_once(": ")?;
        let (damage, offset) = damage.split_once(" at offset ")?;
        let digits = offset.find(|c: char| !c.is_ascii_digit());
        let offset: u64 = offset[..digits.unwrap_or(offset.len())].parse().ok()?;
        Some((data.join(format!("shard-{shard}")), segment, damage, offset))
    };
    let Some((shard, segment, damage, offset)) = place() else {
        return false;
    };
    let last = std::fs::read_dir(&shard)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("wal-"))
        .max();
    let path = shard.join(segment);
    if last.as_deref() != Some(segment) {
        return false;
    }
    let bytes = std::fs::read(&path).unwrap();
    let cut = damage.starts_with("incomplete record");
    let not_copied = || bytes[bytes.len() - PAGE..].iter().all(|b| *b == 0);
    let expected =
        bytes.len() as u64 > offset && bytes.len().is_multiple_of(PAGE) && (cut || not_copied());
    if expected {
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(offset).unwrap();
    }
    expected
}

/// `cp -R from to`; `to` must not exist.
pub fn copy_tree(from: &Path, to: &Path) {
    let copied = Command::new("cp").arg("-R").args([from, to]).status();
    assert!(copied.unwrap().success());
}

/// Divides the data directory of a stopped engine into partitions as an operator does: a copy beside it, then the command of the server. After a
/// signal received under load, a journal may first need the procedure of `cut_unfinished_record`.
pub fn activate(bin: &str, config: &Path, data: &Path, cut: &mut u64) -> Result<(), String> {
    let copy = data.with_file_name("copy");
    let divide = || {
        copy_tree(data, &copy);
        let divided = partitions(bin, config, Some(&copy));
        std::fs::remove_dir_all(&copy).unwrap();
        divided.map(|_| ())
    };
    match divide() {
        Err(refusal) if refusal.contains("storage corruption") => {
            Server::start_after_signal(bin, config, data, cut)?.kill();
            divide()
        }
        result => result,
    }
}

/// Command of the server that divides the directory `data`, beside its configuration. Without a copy, it only reads the directory.
pub fn division(bin: &str, config: &Path, copy: Option<&Path>) -> Command {
    let mut command = Command::new(bin);
    command.arg("--config").arg(config);
    command.arg("--activate-partitions");
    if let Some(copy) = copy {
        command.arg("--copy").arg(copy);
        let data = config.with_file_name("data");
        command.arg("--confirm-irreversible").arg(data);
    }
    command
}

/// Runs the command of `division`. Returns the number of jobs and traces that have no partition. An error if the directory is not divided in the
/// end.
pub fn partitions(bin: &str, config: &Path, copy: Option<&Path>) -> Result<u64, String> {
    let out = division(bin, config, copy).output();
    let out = out.map_err(|e| format!("{bin}: {e}"))?;
    let said = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
    let divided = said.contains("is now divided") || said.contains("is already divided");
    if !out.status.success() || !divided {
        return Err(said);
    }
    // "shard 2: 10 job(s) and 3 trace(s) have no partition; ..."
    let old = said.lines().filter(|l| l.contains("have no partition"));
    let number = |l: &str, i: usize| l.split(' ').nth(i).unwrap().parse::<u64>().unwrap();
    Ok(old.map(|l| number(l, 2) + number(l, 5)).sum())
}

pub fn is_divided(data: &Path) -> bool {
    std::fs::read_to_string(data.join("META")).is_ok_and(|m| m.contains("requires=routes-1"))
}

/// Every complete start of a divided directory gives the same incarnation to all the shards. Returns what is wrong.
pub fn unequal_incarnations(data: &Path, shards: u64) -> Option<String> {
    let read = |shard: u16| {
        let file = data.join(format!("shard-{shard}/INCARNATION"));
        solid_engine_storage::incarnation::decode(shard, &std::fs::read(file).unwrap()).unwrap()
    };
    let found: Vec<u32> = (0..shards as u16).map(read).collect();
    let equal = found.iter().all(|i| *i == found[0]);
    (!equal).then(|| format!("incarnations {found:?} in a divided directory"))
}

pub fn reservation(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

/// Resources of a process, read from the operating system. Counters unknown to the platform stay at 0.
#[derive(Clone, Copy, Default, Debug)]
pub struct Usage {
    pub cpu_ns: u64,
    pub system_ns: u64,
    pub instructions: u64,
    pub cycles: u64,
    /// Private memory (macOS: physical footprint; Linux: resident set).
    pub memory: u64,
    pub resident: u64,
    pub peak_memory: u64,
    pub written: u64,
    pub threads: u64,
    pub descriptors: u64,
}

#[cfg(target_os = "macos")]
pub fn usage(pid: u32) -> Usage {
    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buf: *mut u64) -> i32;
        fn proc_pidinfo(pid: i32, flavor: i32, arg: u64, buf: *mut u8, size: i32) -> i32;
        fn mach_timebase_info(info: *mut [u32; 2]) -> i32;
    }
    const RUSAGE_INFO_V4: i32 = 4;
    const PROC_PIDLISTFDS: i32 = 1;
    const PROC_PIDTASKINFO: i32 = 4;
    let (mut r, mut task, mut base) = ([0u64; 40], [0u32; 24], [0u32; 2]);
    let mut files = vec![0u8; 8 * 65536];
    // SAFETY: every buffer is at least as large as what its flavor writes (rusage_info_v4: 288 bytes; proc_taskinfo: 96
    // bytes; list of 8-byte descriptors limited by the size given); the timebase is two u32.
    let listed = unsafe {
        proc_pid_rusage(pid as i32, RUSAGE_INFO_V4, r.as_mut_ptr());
        mach_timebase_info(&mut base);
        let size = size_of_val(&task) as i32;
        proc_pidinfo(
            pid as i32,
            PROC_PIDTASKINFO,
            0,
            task.as_mut_ptr().cast(),
            size,
        );
        let size = files.len() as i32;
        proc_pidinfo(pid as i32, PROC_PIDLISTFDS, 0, files.as_mut_ptr(), size)
    };
    // rusage_info_v4: a 16-byte uuid, then 64-bit fields.
    let field = |i: usize| r[2 + i];
    let ns = |ticks: u64| ticks * base[0] as u64 / base[1].max(1) as u64;
    Usage {
        cpu_ns: ns(field(0) + field(1)),
        system_ns: ns(field(1)),
        resident: field(6),
        memory: field(7),
        written: field(17),
        peak_memory: field(28),
        instructions: field(29),
        cycles: field(30),
        threads: task[21] as u64,
        descriptors: listed.max(0) as u64 / 8,
    }
}

#[cfg(target_os = "linux")]
pub fn usage(pid: u32) -> Usage {
    let read = |f: &str| std::fs::read_to_string(format!("/proc/{pid}/{f}")).unwrap_or_default();
    let count = |d: &str| {
        std::fs::read_dir(format!("/proc/{pid}/{d}")).map_or(0, |entries| entries.count() as u64)
    };
    let stat = read("stat");
    // Fields after the name, which may contain spaces: utime and stime are numbers 11 and 12, in ticks of 10 ms.
    let fields: Vec<u64> = stat[stat.rfind(')').map_or(0, |i| i + 1)..]
        .split_whitespace()
        .map(|x| x.parse().unwrap_or(0))
        .collect();
    let ticks = |i: usize| fields.get(i).copied().unwrap_or(0) * 10_000_000;
    let (status, io) = (read("status"), read("io"));
    let value = |text: &str, key: &str| {
        text.lines()
            .find(|l| l.starts_with(key))
            .and_then(|l| l.split_whitespace().nth(1))
            .map_or(0, |x| x.parse::<u64>().unwrap())
    };
    Usage {
        cpu_ns: ticks(11) + ticks(12),
        system_ns: ticks(12),
        memory: value(&status, "VmRSS") * 1024,
        resident: value(&status, "VmRSS") * 1024,
        peak_memory: value(&status, "VmHWM") * 1024,
        written: value(&io, "write_bytes"),
        threads: count("task"),
        descriptors: count("fd"),
        ..Default::default()
    }
}
