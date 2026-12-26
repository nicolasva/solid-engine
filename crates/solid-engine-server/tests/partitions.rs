//! Data directory divided into partitions: the partition that each push carries to the journal, the refused modes, the command that activates a
//! directory, and the starts killed at any moment.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::SpscOpts;
use solid_engine_server::Engine;
use solid_engine_storage::routes::Routes;
use solid_engine_storage::{activation, incarnation, open_data_dir, recover_shard_durable_in};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SHARDS: usize = 4;
const THIRTY_DAYS_S: u64 = 30 * 86_400;

/// `data` is the directory of the engine, `copy` the one made before the activation.
struct Site(PathBuf);

impl Site {
    /// A directory that an engine has already used: the job 1 is ready, the job 2 is planned in thirty days.
    fn new(tag: &str) -> Self {
        let root = format!("solid-engine-partitions-{tag}-{}", std::process::id());
        let root = std::env::temp_dir().join(root);
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let site = Self(root);
        let toml = format!(
            "[engine]\nshards = {SHARDS}\n[server]\ntcp_addr = \"127.0.0.1:0\"\n\
             [storage]\ndurability = \"strict\"\ndata_dir = \"{}\"\n",
            site.data().display()
        );
        std::fs::write(site.0.join("engine.toml"), toml).unwrap();
        let engine = Engine::start(site.config(Durability::Strict)).unwrap();
        engine.push(request(1, b"")).unwrap();
        let mut late = request(2, b"");
        late.delay_ms = THIRTY_DAYS_S * 1000;
        engine.push(late).unwrap();
        engine.shutdown();
        site
    }

    fn activated(tag: &str) -> Self {
        let site = Self::new(tag);
        copy_tree(&site.data(), &site.copy());
        let cfg = Arc::new(site.config(Durability::Strict));
        activation::activate(&site.data(), cfg, &site.copy()).unwrap();
        site
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn copy(&self) -> PathBuf {
        self.0.join("copy")
    }

    fn config(&self, durability: Durability) -> Config {
        let mut c = Config::default();
        c.engine.shards = SHARDS;
        c.storage.durability = durability;
        c.storage.data_dir = Some(self.data().to_string_lossy().into());
        c
    }

    fn program(&self) -> Command {
        let mut program = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        program.arg("--config").arg(self.0.join("engine.toml"));
        program
    }

    /// Starts the program and waits until it accepts connections. Returns its address and what it printed before.
    fn serve(&self) -> (Child, String, Vec<String>) {
        let mut child = self.program().stderr(Stdio::piped()).spawn().unwrap();
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let mut lines = lines.map_while(std::io::Result::ok);
        let mut printed = Vec::new();
        let addr = lines.find_map(|line| {
            let addr = line.strip_prefix("solid-engine listening on tcp://");
            let addr = addr.map(String::from);
            printed.push(line);
            addr
        });
        let addr = addr.unwrap_or_else(|| panic!("start refused: {printed:?}"));
        // The pipe stays read: the server prints during its stop.
        std::thread::spawn(move || lines.for_each(drop));
        (child, addr, printed)
    }

    fn incarnations(&self) -> Vec<u32> {
        let read = |shard: usize| {
            let file = self.data().join(format!("shard-{shard}/INCARNATION"));
            incarnation::decode(shard as u16, &std::fs::read(file).unwrap()).unwrap()
        };
        (0..SHARDS).map(read).collect()
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Every file under `dir` with its content, `LOCK` excepted.
fn content(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(content(&path));
        } else if !path.ends_with("LOCK") {
            let bytes = std::fs::read(&path).unwrap();
            found.insert(path, bytes);
        }
    }
    found
}

fn request(id: u128, key: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: 7,
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: key.to_vec(),
        payload: vec![1; 16],
    }
}

fn kill(mut child: Child) {
    child.kill().unwrap();
    child.wait().unwrap();
}

/// Exit code and texts of a program that must end by itself. Without the refusal that a test expects, a server starts and never ends: it is
/// killed after a minute, and has no exit code.
fn finish(program: &mut Command) -> (Option<i32>, String) {
    let program = program.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = program.spawn().unwrap();
    let end = Instant::now() + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > end {
            child.kill().unwrap();
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    let Output {
        status,
        stdout,
        stderr,
    } = child.wait_with_output().unwrap();
    let text = String::from_utf8([stdout, stderr].concat()).unwrap();
    (status.code(), text)
}

fn stop(mut child: Child) {
    let pid = child.id().to_string();
    let signal = Command::new("kill").args(["-TERM", &pid]).status();
    assert!(signal.unwrap().success());
    assert!(child.wait().unwrap().success());
}

/// With and without a key, with an identifier given by the client or left to the engine.
fn mixed_requests() -> impl Iterator<Item = PushRequest> {
    (1000u128..).map(|n| {
        let given = if n & 1 == 0 { n } else { 0 };
        let key = n.to_le_bytes();
        request(given, if n & 2 == 0 { b"" } else { &key })
    })
}

/// Each way to push, with and without a key, with an identifier given by the client or by the engine, on both kinds of channels. The files
/// are then read again: every job is in the shard that it would have without partitions, with the partition of its key.
#[test]
fn every_push_reaches_the_journal_with_the_partition_of_its_key() {
    for mode in [Durability::Balanced, Durability::Strict] {
        let site = Site::activated("push");
        let engine = Engine::start(site.config(mode)).unwrap();
        let exact = engine.resolve_channel("exact", true).unwrap();
        let mut pushed: Vec<(u128, ChannelRef, Vec<u8>)> = Vec::new();
        let mut requests = mixed_requests();
        for channel in [ChannelRef::legacy(7), exact] {
            for _ in 0..20 {
                let batch: Vec<_> = requests.by_ref().take(16).collect();
                let answers = engine.push_many_ref(channel, batch.clone()).unwrap();
                for (r, answer) in batch.into_iter().zip(answers) {
                    pushed.push((answer.unwrap().job_id, channel, r.partition_key));
                }
                for r in requests.by_ref().take(8) {
                    let answer = engine.push_ref(channel, r.clone()).unwrap();
                    pushed.push((answer.job_id, channel, r.partition_key));
                }
            }
        }
        engine.shutdown();
        drop(engine);

        let lock = open_data_dir(&site.data(), SHARDS).unwrap();
        let routes: Arc<Routes> = lock.routes().unwrap();
        let shards = (0..SHARDS).map(|i| {
            let dir = site.data().join(format!("shard-{i}"));
            let cfg = Arc::new(site.config(mode));
            let all = Arc::new(|_: ChannelRef| true);
            let (auth, id) = (lock.authority(), i as u16);
            let opened = recover_shard_durable_in(&auth, Some(&*routes), &dir, id, cfg, all);
            opened.unwrap().0
        });
        let shards: Vec<Shard> = shards.collect();
        assert_eq!(pushed.len(), 2 * 20 * 24);
        for (id, channel, key) in pushed {
            let id_bytes = id.to_le_bytes();
            let key = if key.is_empty() { &id_bytes[..] } else { &key };
            let partition = routes.partitions.of(channel, key);
            let place = shard_for_ref(channel, key, SHARDS);
            assert_eq!(routes.partitions.initial_owner(partition), place);
            let found: Vec<_> = shards.iter().map(|s| s.partition_of(id)).collect();
            let mut expected = vec![None; SHARDS];
            expected[place] = Some(partition);
            assert_eq!(found, expected, "job {id} of {channel:?}");
        }
    }
}

#[test]
fn the_modes_that_a_transfer_would_not_cover_are_refused() {
    let site = Site::activated("modes");
    let before = content(&site.data());
    let cfg = || site.config(Durability::Strict);
    let lanes = SpscOpts {
        producers: 1,
        slots: 256,
    };
    let refused = [
        (
            "SOLID_ENGINE_WAL_CAPACITY_BYTES",
            Engine::start_with_capacity(cfg(), Some(1 << 30)),
        ),
        (
            "SOLID_ENGINE_SPSC",
            Engine::start_experimental_spsc(cfg(), lanes),
        ),
    ];
    for (name, start) in refused {
        let e = start.err().expect(name);
        assert!(e.contains(name) && e.contains("partitions"), "{e}");
    }
    // The reactors exist on Linux only; elsewhere, the variable has no effect.
    if cfg!(target_os = "linux") {
        let mut direct = site.program();
        let (code, text) = finish(direct.env("SOLID_ENGINE_REACTOR_DIRECT", "1"));
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains("SOLID_ENGINE_REACTOR_DIRECT is refused"));
    }
    assert_eq!(content(&site.data()), before, "a refusal changes nothing");
    let engine = Engine::start(cfg()).unwrap();
    assert_eq!(engine.get(1).unwrap().state, JobState::Ready);
    engine.shutdown();
}

#[test]
fn the_command_needs_a_copy_and_a_confirmation_and_the_copy_is_the_way_back() {
    let site = Site::new("command");
    let (data, copy) = (site.data(), site.copy());
    let run = |arguments: &[&str]| finish(site.program().args(arguments));
    let (d, c) = (data.to_str().unwrap(), copy.to_str().unwrap());
    let confirmed = [
        "--activate-partitions",
        "--copy",
        c,
        "--confirm-irreversible",
        d,
    ];
    let before = content(&data);

    let (code, text) = run(&confirmed[..1]);
    assert_eq!(code, Some(0), "{text}");
    for part in ["1024 partitions", "Nothing has been changed", "--copy"] {
        assert!(text.contains(part), "{part}: {text}");
    }
    let old = text.matches("job(s) and 0 trace(s) have no partition");
    assert!((1..=2).contains(&old.count()), "{text}");
    for (arguments, why) in [
        (&confirmed[..], "copy"),
        (&confirmed[1..], "only for --activate-partitions"),
        (&confirmed[3..], "only for --activate-partitions"),
        (&confirmed[..2], "--copy requires a directory"),
        (&confirmed[..4], "requires the value of storage.data_dir"),
        (&[confirmed[0], confirmed[3], d], "requires --copy"),
    ] {
        let (code, text) = run(arguments);
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains(why), "{text}");
    }
    assert_eq!(content(&data), before);

    // While the engine runs, neither the check nor the activation touches the directory.
    let (server, addr, _) = site.serve();
    copy_tree(&data, &copy);
    for arguments in [&confirmed[..1], &confirmed[..3], &confirmed[..]] {
        let (code, text) = run(arguments);
        assert_eq!(code, Some(2), "{text}");
        assert!(text.contains("locked"), "{text}");
    }
    let mut client = Client::new(TcpStream::connect(&addr).unwrap());
    let answer = client.call(&Request::PushJob(request(3, b"key"))).unwrap();
    assert!(matches!(answer, Response::Push(o) if !o.duplicate));
    stop(server);
    for arguments in [&confirmed[..3], &confirmed[..]] {
        let (code, text) = run(arguments);
        assert_eq!(code, Some(2), "copy made before the last push: {text}");
        assert!(text.contains("is not a copy"), "{text}");
    }

    std::fs::remove_dir_all(&copy).unwrap();
    copy_tree(&data, &copy);
    let before = content(&data);
    let (code, text) = run(&confirmed[..3]);
    assert_eq!(code, Some(0), "{text}");
    let what_is_missing = format!("--confirm-irreversible {d}\n");
    for part in [
        "complete copy",
        "Nothing has been changed",
        &what_is_missing,
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    let slash = format!("{d}/");
    for other in ["yes", "", c, &slash] {
        let (code, text) = run(&[&confirmed[..4], &[other]].concat());
        assert_eq!(code, Some(2), "{text}");
        let why = format!("the data directory of this configuration is {d}.");
        assert!(text.contains(&why), "{text}");
    }
    assert_eq!(content(&data), before);
    let (code, text) = run(&confirmed);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("is now divided into 1024 partitions"));
    let activated = content(&data);
    for arguments in [&confirmed[..1], &confirmed[..3], &confirmed[..]] {
        let (code, text) = run(arguments);
        assert_eq!(code, Some(0), "{text}");
        assert!(text.contains("already divided into 1024 partitions"));
    }
    assert_eq!(content(&data), activated);

    // The same configuration serves the directory with its partitions, then the copy without them.
    for divided in [true, false] {
        let (server, addr, printed) = site.serve();
        let printed = printed.join("\n");
        assert_eq!(printed.contains("1024 partitions"), divided, "{printed}");
        // The program says how long the old jobs will stay: here, until the end of the planned one.
        let left = printed.split("older than the activation, for ").skip(1);
        let left = left.map(|l| l.split(' ').next().unwrap().parse::<u64>().unwrap());
        let longest = left.max().unwrap_or(0);
        assert_eq!(longest > THIRTY_DAYS_S - 600, divided, "{printed}");
        let mut client = Client::new(TcpStream::connect(&addr).unwrap());
        for (job_id, state) in [
            (1, JobState::Ready),
            (2, JobState::Scheduled),
            (3, JobState::Ready),
        ] {
            let answer = client.call(&Request::GetJob { job_id }).unwrap();
            assert!(
                matches!(&answer, Response::Job(v) if v.state == state),
                "{answer:?}"
            );
        }
        let answer = client.call(&Request::PushJob(request(4, b"key"))).unwrap();
        assert!(matches!(answer, Response::Push(o) if !o.duplicate));
        stop(server);
        if divided {
            std::fs::remove_dir_all(&data).unwrap();
            copy_tree(&copy, &data);
        }
    }
}

/// Kills the program during its start, until only some of the shards have written their new incarnation. Then lets it start completely.
/// `delay` before the kill: longer after a kill that came too early, shorter after one that came too late, whatever the speed of the disk.
fn start_after_a_partial_one(site: &Site, delay: &mut Duration) -> Vec<u32> {
    for _ in 0..500 {
        let before = site.incarnations();
        let mut child = site.program().stderr(Stdio::null()).spawn().unwrap();
        std::thread::sleep(*delay);
        child.kill().unwrap();
        child.wait().unwrap();
        let after = site.incarnations();
        match (0..SHARDS).filter(|s| before[*s] != after[*s]).count() {
            0 => *delay = delay.mul_f64(1.5),
            SHARDS => *delay = delay.div_f64(1.3),
            _ => {
                let (server, ..) = site.serve();
                kill(server);
                return site.incarnations();
            }
        }
    }
    panic!("no start was killed between two shards, last delay {delay:?}");
}

#[test]
fn starts_killed_at_any_moment_leave_equal_incarnations_once_activated() {
    let site = Site::activated("starts");
    let (mut last, mut delay) = (0, Duration::from_millis(1));
    for _ in 0..4 {
        let found = start_after_a_partial_one(&site, &mut delay);
        assert!(found.iter().all(|i| *i == found[0]), "{found:?}");
        assert!(found[0] > last);
        last = found[0];
    }
    // Control: without partitions, the same kills leave the shards with different numbers for ever.
    let plain = Site::new("starts-control");
    let found = start_after_a_partial_one(&plain, &mut delay);
    assert!(found.iter().any(|i| *i != found[0]), "{found:?}");
}
