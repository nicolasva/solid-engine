//! WI-P12 (D1300, D1315, D1316) at Engine level: the release of the storage lock never precedes the effective shutdown of the shard
//! threads. Oracle: process thread count (observed outside the engine) compared to the baseline, and lock acquisition.
//! A single `#[test]`: threads are counted for the whole process.
use solid_engine_core::config::{Config, Durability};
use solid_engine_server::Engine;
use solid_engine_storage::lock_data_dir;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

fn root(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("g3b2r1-p12-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(root: &Path, shards: usize) -> Config {
    let mut c = Config::default();
    c.engine.shards = shards;
    c.storage.durability = Durability::Strict;
    c.storage.data_dir = Some(root.to_string_lossy().into());
    c
}

/// Threads that can still run engine code. `join` returns as soon as the kernel clears the thread identifier, a little
/// before the thread leaves `/proc/self/task`. A thread that is only finishing its exit there carries PF_EXITING, set before
/// that clearing: it is not counted, so the count is exact immediately after a `join`.
#[cfg(target_os = "linux")]
fn threads() -> usize {
    const PF_EXITING: u64 = 0x4;
    let running = |stat: String| {
        // Fields are counted after the thread name, which ends with the last ')': state is the third one, flags the ninth.
        let flags = stat[stat.rfind(')').unwrap() + 2..].split(' ').nth(6);
        flags.unwrap().parse::<u64>().unwrap() & PF_EXITING == 0
    };
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter(|t| {
            std::fs::read_to_string(t.as_ref().unwrap().path().join("stat")).is_ok_and(running)
        })
        .count()
}
#[cfg(target_os = "macos")]
fn threads() -> usize {
    let out = std::process::Command::new("ps")
        .args(["-M", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .skip(1)
        .filter(|l| !l.trim().is_empty())
        .count()
}

fn lock_free(root: &Path, shards: usize) -> bool {
    lock_data_dir(root, shards).is_ok()
}

#[test]
fn wi_p12_engine_authority_outlives_every_shard_thread() {
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    let base = threads();
    println!("WI-P12 ligne de base threads={base}");

    // A. Partial failure: shard-1 corrupted while shard-0 and shard-2 have already started their threads.
    let r = root("partial");
    {
        let e = Engine::start(cfg(&r, 3)).expect("précondition : démarrage sain");
        e.shutdown();
    }
    let inc1 = r.join("shard-1").join("INCARNATION");
    assert!(inc1.exists(), "précondition : INCARNATION du shard 1");
    // Valid INCARNATION (correct CRC) at the maximum: the pre-check does not refuse it, establishment in the shard thread fails.
    let corrupt = solid_engine_storage::incarnation::encode(1, u32::MAX).to_vec();
    std::fs::write(&inc1, &corrupt).unwrap();
    let t0 = Instant::now();
    let err = Engine::start(cfg(&r, 3))
        .err()
        .expect("shard-1 corrompu : démarrage refusé");
    println!("WI-P12 A échec partiel après {:?} : {err}", t0.elapsed());
    let after = threads();
    let free_now = lock_free(&r, 3);
    println!("WI-P12 A threads après échec={after} (base {base}) ; verrou acquérable immédiatement={free_now}");
    if free_now && after > base {
        println!("WI-P12 A CLASSE=violation d'exclusivité : verrou acquis alors que {} thread(s) de shard vivent", after - base);
    }
    let _ = free_now;
    assert_eq!(
        after, base,
        "A : aucun thread de shard ne doit survivre à l'échec du démarrage (verrou libéré ?)"
    );
    assert!(
        lock_free(&r, 3),
        "A : le verrou doit être acquérable après l'échec"
    );
    assert_eq!(
        std::fs::read(&inc1).unwrap(),
        corrupt,
        "A : le fichier n'est ni réparé ni supprimé"
    );
    let _ = std::fs::remove_dir_all(&r);

    // B. Normal shutdown and exclusion: a concurrent second start is refused while the first is alive.
    let r = root("normal");
    let e = Engine::start(cfg(&r, 2)).expect("démarrage");
    let running = threads();
    assert!(
        running > base,
        "précondition : des threads de shard existent"
    );
    assert!(
        Engine::start(cfg(&r, 2)).is_err(),
        "B : démarrage concurrent refusé"
    );
    assert_eq!(
        threads(),
        running,
        "B : le démarrage refusé ne laisse aucun thread"
    );
    assert!(
        !lock_free(&r, 2),
        "B : verrou détenu pendant la vie de l'Engine"
    );
    e.shutdown();
    assert_eq!(threads(), base, "B : shutdown joint tous les threads");
    assert!(lock_free(&r, 2), "B : verrou libre après shutdown");
    let e2 = Engine::start(cfg(&r, 2)).expect("B : réouverture après extinction effective");
    e2.shutdown();
    let _ = std::fs::remove_dir_all(&r);

    // C. Abandon without shutdown: the lock must only be acquirable once the threads are stopped.
    let r = root("abandon");
    let e = Engine::start(cfg(&r, 2)).expect("démarrage");
    drop(e);
    let t0 = Instant::now();
    let mut first_free = None;
    while t0.elapsed() < Duration::from_secs(10) {
        if lock_free(&r, 2) {
            first_free = Some(t0.elapsed());
            // Lock obtained: no shard thread must exist anymore (otherwise exclusivity violation).
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let t = threads();
    println!("WI-P12 C abandon : verrou libre après {first_free:?} ; threads={t} (base {base})");
    match first_free {
        None => println!("WI-P12 C CLASSE=verrou conservé : jamais libéré en 10 s (thread non éteint ?) threads={t}"),
        Some(_) => assert_eq!(t, base, "C : VIOLATION D'EXCLUSIVITÉ : verrou acquis alors que des threads de shard vivent"),
    }
    let _ = std::fs::remove_dir_all(&r);
}

/// Shard thread shutdown is asynchronous: wait (up to 5 s) for the return to baseline.
fn wait_for_threads(base: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while threads() != base && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// D1336: establishment failure of shard `bad` among `n` shards (several threads already created); same oracles as A.
fn partial_failure(n: usize, bad: usize, base: usize) {
    let r = root(&format!("multi-{n}-{bad}"));
    Engine::start(cfg(&r, n))
        .expect("précondition : démarrage sain")
        .shutdown();
    let f = r.join(format!("shard-{bad}")).join("INCARNATION");
    let corrupt = solid_engine_storage::incarnation::encode(bad as u16, u32::MAX).to_vec();
    std::fs::write(&f, &corrupt).unwrap();
    let err = Engine::start(cfg(&r, n)).err().expect("démarrage refusé");
    wait_for_threads(base);
    let (after, free) = (threads(), lock_free(&r, n));
    println!("WI-P12 multi n={n} bad={bad} : {err} ; threads={after} (base {base}) ; verrou acquérable={free}");
    assert_eq!(
        after, base,
        "multi n={n} bad={bad} : aucun thread de shard ne doit survivre à l'échec"
    );
    assert!(
        free,
        "multi n={n} bad={bad} : verrou acquérable après l'échec"
    );
    assert_eq!(std::fs::read(&f).unwrap(), corrupt);
    let _ = std::fs::remove_dir_all(&r);
}

#[test]
fn wi_p12_engine_multi_thread_and_publication_failures() {
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    let base = threads();
    partial_failure(4, 0, base);
    partial_failure(4, 3, base);
    partial_failure(6, 2, base);
    // Second abort_start call: ENGINE_GEN publication failure while all shards are established (threads alive).
    let r = root("gen");
    std::fs::create_dir_all(r.join("ENGINE_GEN.tmp")).unwrap();
    let err = Engine::start(cfg(&r, 3))
        .err()
        .expect("publication d'ENGINE_GEN impossible : démarrage refusé");
    wait_for_threads(base);
    let (after, free) = (threads(), lock_free(&r, 3));
    println!(
        "WI-P12 publication : {err} ; threads={after} (base {base}) ; verrou acquérable={free}"
    );
    assert_eq!(
        after, base,
        "publication : aucun thread de shard ne doit survivre"
    );
    assert!(free);
    let _ = std::fs::remove_dir_all(&r);
}
