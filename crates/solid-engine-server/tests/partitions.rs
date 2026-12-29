//! Data directory divided into partitions: the partition that each push carries to the journal, the moves between two lives of the engine, the
//! refused modes, the command that activates a directory, and the starts killed at any moment.
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::partition::Partition;
use solid_engine_core::shard::Shard;
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::engine::SpscOpts;
use solid_engine_server::Engine;
use solid_engine_storage::routes::Routes;
use solid_engine_storage::{
    activation, incarnation, migration, open_data_dir, recover_shard_durable_in, DataDirLock, Wal,
};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

const SHARDS: usize = 4;
const THIRTY_DAYS_S: u64 = 30 * 86_400;

/// One test at a time, until this is dropped. A process that starts has a copy of every open file of this program until it runs its own one, the
/// locks of the directories included: beside a test that starts one, a directory that was just closed could not be opened again.
fn alone() -> MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    // A test that has failed lets the other ones run.
    ALONE.lock().unwrap_or_else(PoisonError::into_inner)
}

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
    fn serve(&self) -> (Running, String, Vec<String>) {
        let child = self.program().stderr(Stdio::piped()).spawn();
        let mut child = Running(child.unwrap());
        let lines = BufReader::new(child.0.stderr.take().unwrap()).lines();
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

    /// Opens the activated directory like a start of the engine.
    fn open(&self) -> (DataDirLock, Routes, Vec<(Shard, Wal)>) {
        let (lock, routes) = open_data_dir(&self.data(), SHARDS).unwrap();
        let (routes, cfg) = (routes.unwrap(), Arc::new(self.config(Durability::Strict)));
        let open = |id: usize| {
            let (auth, dir) = (lock.authority(), self.data().join(format!("shard-{id}")));
            let (cfg, all) = (cfg.clone(), Arc::new(|_: ChannelRef| true));
            recover_shard_durable_in(&auth, Some(&routes), &dir, id as u16, cfg, all).unwrap()
        };
        let shards = (0..SHARDS).map(open).collect();
        (lock, routes, shards)
    }

    /// Moves partitions between two lives of the engine.
    fn migrate(&self, source: usize, target: usize, partitions: &[Partition]) {
        let (_lock, mut routes, mut shards) = self.open();
        let [a, b] = shards.get_disjoint_mut([source, target]).unwrap();
        let (a, b) = ((&mut a.0, &mut a.1), (&mut b.0, &mut b.1));
        migration::migrate(&mut routes, a, b, partitions, now_ms()).unwrap();
    }

    fn incarnations(&self) -> Vec<u32> {
        let read = |shard: usize| {
            let file = self.data().join(format!("shard-{shard}/INCARNATION"));
            incarnation::decode(shard as u16, &std::fs::read(file).unwrap()).unwrap()
        };
        (0..SHARDS).map(read).collect()
    }
}

/// The program: a test that fails does not leave it behind.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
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

fn stop(mut child: Running) {
    let pid = child.0.id().to_string();
    let signal = Command::new("kill").args(["-TERM", &pid]).status();
    assert!(signal.unwrap().success());
    assert!(child.0.wait().unwrap().success());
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
/// are then read again: every job is in the shard that owns the partition of its key. It is the one that it would have without partitions, as
/// long as the partition has not moved.
#[test]
fn every_push_reaches_the_shard_that_owns_the_partition_of_its_key() {
    let _alone = alone();
    let (balanced, strict) = (Durability::Balanced, Durability::Strict);
    for (mode, moves) in [(balanced, false), (strict, false), (strict, true)] {
        let site = Site::activated("push");
        if moves {
            // Every other partition of each shard that has no job older than the activation.
            let (lock, routes, shards) = site.open();
            let old = shards.iter().map(|s| s.0.unpartitioned(now_ms()).jobs > 0);
            let old: Vec<bool> = old.collect();
            let all = routes.partitions;
            drop((lock, routes, shards));
            for source in (0..SHARDS).filter(|s| !old[*s]) {
                let half = (source as u32..all.count()).step_by(2 * SHARDS);
                let half: Vec<Partition> = half.filter_map(|n| all.get(n)).collect();
                site.migrate(source, (source + 1) % SHARDS, &half);
            }
        }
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

        let (_lock, routes, shards) = site.open();
        assert_eq!(pushed.len(), 2 * 20 * 24);
        let mut elsewhere = 0;
        for (id, channel, key) in pushed {
            let id_bytes = id.to_le_bytes();
            let key = if key.is_empty() { &id_bytes[..] } else { &key };
            let partition = routes.partitions.of(channel, key);
            let place = routes.table().owners().of(partition);
            elsewhere += (place != shard_for_ref(channel, key, SHARDS)) as usize;
            let found: Vec<_> = shards.iter().map(|s| s.0.partition_of(id)).collect();
            let mut expected = vec![None; SHARDS];
            expected[place] = Some(partition);
            assert_eq!(found, expected, "job {id} of {channel:?}");
        }
        // Two shards at least give half of their partitions.
        assert_eq!(elsewhere > 100, moves, "{elsewhere}");
    }
}

/// Channel of the jobs whose partition moves.
const MOVING: u16 = 9;

/// Key of a partition whose shard has no job older than the activation, the partition, its shard and another one.
fn moving_key() -> ([u8; 1], usize, usize) {
    let old = [1u128, 2].map(|id| shard_for(7, &id.to_le_bytes(), SHARDS));
    let place = |key: u8| shard_for(MOVING, &[key], SHARDS);
    let key = (0..=u8::MAX).find(|key| !old.contains(&place(*key)));
    let source = place(key.unwrap());
    ([key.unwrap()], source, (source + 1) % SHARDS)
}

fn moving_request(id: u128, key: &[u8]) -> PushRequest {
    PushRequest {
        channel_id: MOVING,
        ..request(id, key)
    }
}

/// Everything that a client receives after a restart during which the partition of its jobs has moved, or not. The jobs are numbered from 10:
/// completed, claimed, dead, ready, planned.
fn answers_after_a_restart(moves: bool) -> Vec<String> {
    let site = Site::activated(if moves { "moved" } else { "stays" });
    let (key, source, target) = moving_key();
    let engine = Engine::start(site.config(Durability::Strict)).unwrap();
    for id in 10..15 {
        let mut r = moving_request(id, &key);
        r.delay_ms = if id == 14 { THIRTY_DAYS_S * 1000 } else { 0 };
        engine.push(r).unwrap();
    }
    let claim = |engine: &Engine| engine.claim(MOVING, 60_000, 0).unwrap();
    let reservation = |c: &ClaimedJob| Reservation {
        job_id: c.job_id,
        reservation_id: c.reservation_id,
        fencing_token: c.fencing_token,
    };
    let old = [(); 3].map(|_| reservation(&claim(&engine).unwrap()));
    engine.ack(old[0]).unwrap();
    engine.nack(old[2], NackKind::Fail).unwrap();
    engine.shutdown();
    drop(engine);
    // One life in both cases: the incarnations stay equal.
    let partition = {
        let (_lock, routes, _shards) = site.open();
        routes.partitions.of(ChannelRef::legacy(MOVING), &key)
    };
    if moves {
        site.migrate(source, target, &[partition]);
    } else {
        drop(site.open());
    }

    let engine = Engine::start(site.config(Durability::Strict)).unwrap();
    let mut seen = Vec::new();
    let mut see = |what: &str, answer: String| seen.push(format!("{what}: {answer}"));
    let view = |id: u128| {
        let job = engine.get(id).map(|j| (j.state, j.attempts, j.priority));
        format!("{job:?}")
    };
    for id in 10..16 {
        see("job", view(id));
    }
    for r in old {
        see("ack", format!("{:?}", engine.ack(r)));
        see("nack", format!("{:?}", engine.nack(r, NackKind::Fail)));
        see("lease", format!("{:?}", engine.extend_lease(r, 1_000)));
    }
    see("acks", format!("{:?}", engine.ack_many(old.to_vec())));
    for id in 10..16 {
        let pushed = engine.push(moving_request(id, &key));
        see("push", format!("{pushed:?}"));
    }
    while let Some(c) = claim(&engine) {
        let done = engine.ack(reservation(&c));
        let token = c.fencing_token;
        see(
            "claim",
            format!("{:?}", (c.job_id, c.attempts, token, done)),
        );
    }
    for id in 10..16 {
        see("cancel", format!("{:?}", engine.cancel(id)));
        see("job", view(id));
    }
    engine.shutdown();
    drop(engine);
    let (_lock, _routes, shards) = site.open();
    let owner = if moves { target } else { source };
    for id in 10..16 {
        let place = shards.iter().position(|s| s.0.partition_of(id).is_some());
        assert_eq!(place, Some(owner), "job {id}");
    }
    seen
}

#[test]
fn a_client_sees_no_difference_after_a_move() {
    let _alone = alone();
    let seen = answers_after_a_restart(false);
    assert_eq!(answers_after_a_restart(true), seen);
    // What is compared is not empty: refused reservations and pushes, two jobs claimed again and one new.
    let count = |part: &str| seen.iter().filter(|s| s.contains(part)).count();
    assert_eq!(count("StaleReservation"), 10, "{seen:#?}");
    assert_eq!(count("duplicate: true"), 5, "{seen:#?}");
    assert_eq!(count("claim: "), 3, "{seen:#?}");
}

/// The program ends a migration that a stop has interrupted just after its `COMMIT`, before it opens its shards.
#[test]
fn the_server_ends_an_interrupted_migration() {
    let _alone = alone();
    let site = Site::activated("interrupted");
    let (key, source, target) = moving_key();
    let engine = Engine::start(site.config(Durability::Strict)).unwrap();
    for id in 10..15 {
        engine.push(moving_request(id, &key)).unwrap();
    }
    engine.shutdown();
    drop(engine);
    let partition = {
        let (_lock, routes, _shards) = site.open();
        routes.partitions.of(ChannelRef::legacy(MOVING), &key)
    };
    site.migrate(source, target, &[partition]);
    // The last record of each file: `DONE`, then the step of each shard.
    let cut = |file: PathBuf, length: u64| {
        let file = std::fs::OpenOptions::new().write(true).open(file).unwrap();
        file.set_len(file.metadata().unwrap().len() - length)
            .unwrap();
    };
    cut(site.data().join("ROUTES"), 21);
    for shard in [source, target] {
        let journal = format!("shard-{shard}/wal-{:020}.log", 1);
        cut(site.data().join(journal), 36);
    }

    // A damaged journal: the refusal names it, as in any start.
    let journal = format!("wal-{:020}.log", 1);
    let file = site.data().join(format!("shard-{target}/{journal}"));
    let good = std::fs::read(&file).unwrap();
    let mut damaged = good.clone();
    damaged[good.len() / 2] ^= 1;
    std::fs::write(&file, damaged).unwrap();
    let (code, text) = finish(&mut site.program());
    assert_ne!(code, Some(0), "{text}");
    let place = format!("shard {target}: storage corruption: {journal}: ");
    assert!(text.contains(&place), "{text}");
    std::fs::write(&file, good).unwrap();

    let (server, addr, printed) = site.serve();
    let added = printed.iter().filter(|line| line.contains("is added"));
    let added: Vec<&str> = added.map(|line| line.split(':').next().unwrap()).collect();
    assert_eq!(
        added,
        [format!("shard {target}"), format!("shard {source}")],
        "{printed:?}"
    );
    let mut client = Client::new(TcpStream::connect(&addr).unwrap());
    for id in 10..16 {
        let answer = client.call(&Request::PushJob(moving_request(id, &key)));
        let known = id < 15;
        assert!(
            matches!(&answer, Ok(Response::Push(o)) if o.duplicate == known),
            "{answer:?}"
        );
    }
    stop(server);
    let (_lock, routes, shards) = site.open();
    assert!(routes.table().unfinished().is_none());
    for id in 10..16 {
        assert_eq!(shards[target].0.partition_of(id), Some(partition));
        assert_eq!(shards[source].0.partition_of(id), None);
    }
}

#[test]
fn the_modes_that_a_transfer_would_not_cover_are_refused() {
    let _alone = alone();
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
    let _alone = alone();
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
                drop(site.serve());
                return site.incarnations();
            }
        }
    }
    panic!("no start was killed between two shards, last delay {delay:?}");
}

#[test]
fn starts_killed_at_any_moment_leave_equal_incarnations_once_activated() {
    let _alone = alone();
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
