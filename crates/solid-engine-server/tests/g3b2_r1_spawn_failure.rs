//! D1354/D1355: `thread::spawn` failure during startup (deterministic injection, feature `spawn-fault-injection`).
//! Oracles observed outside the engine: live threads of the process (compared to the baseline), storage lock, reopenings.
//! A single `#[test]`: threads are counted for the whole process.
#![cfg(feature = "spawn-fault-injection")]
use solid_engine_core::config::{Config, Durability};
use solid_engine_server::engine::set_spawn_fail_at;
use solid_engine_server::Engine;
use solid_engine_storage::lock_data_dir;
use std::path::{Path, PathBuf};

fn root(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("g3b2r1-spawn-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(root: &Path, shards: usize, dur: Durability) -> Config {
    let mut c = Config::default();
    c.engine.shards = shards;
    c.storage.durability = dur;
    if dur != Durability::Memory {
        c.storage.data_dir = Some(root.to_string_lossy().into());
    }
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

#[test]
fn spawn_failure_stops_started_shards_before_releasing_the_lock() {
    std::env::remove_var("SOLID_ENGINE_REACTOR_DIRECT");
    std::env::remove_var("SOLID_ENGINE_INCARNATION_MIGRATE");
    let base = threads();
    println!("SPAWN ligne de base threads={base}");
    let mut violations: Vec<String> = Vec::new();
    for dur in [Durability::Strict, Durability::Balanced, Durability::Memory] {
        // "after 0 / 1 / 3 successful spawns": first, second and last of the 4 shards
        for fail_at in [0usize, 1, 3] {
            let r = root(&format!("{dur:?}-{fail_at}"));
            let w = format!("{dur:?} échec@{fail_at} ({fail_at} spawn(s) réussi(s))");
            if dur != Durability::Memory {
                // storage established (ENGINE_GEN published): a normal reopening must then be possible
                Engine::start(cfg(&r, 4, dur))
                    .expect("précondition : démarrage sain")
                    .shutdown();
            }
            let before = threads();
            set_spawn_fail_at(Some(fail_at));
            let res = Engine::start(cfg(&r, 4, dur));
            set_spawn_fail_at(None);
            let err = res.err();
            let after = threads();
            let free = dur == Durability::Memory || lock_data_dir(&r, 4).is_ok();
            println!("SPAWN {w} : erreur={:?} ; threads avant={before} après={after} (base {base}) ; verrou acquérable={free}", err.as_ref().map(|e| e.to_string()));
            match &err {
                None => violations.push(format!("{w} : démarrage accepté malgré l'échec injecté")),
                Some(e)
                    if !e
                        .to_string()
                        .contains("injected shard thread spawn failure") =>
                {
                    violations.push(format!("{w} : erreur inattendue {err:?}"));
                }
                Some(_) => {}
            }
            if after != base {
                violations.push(format!(
                    "{w} : {} thread(s) vivant(s) après l'échec",
                    after as i64 - base as i64
                ));
            }
            if free && after > base && dur != Durability::Memory {
                violations.push(format!("{w} : verrou acquérable alors que des threads de shard vivent (violation d'exclusivité)"));
            }
            // reopening after shutdown (hook removed)
            let again = Engine::start(cfg(&r, 4, dur));
            match &again {
                Ok(_) => println!("SPAWN {w} : réouverture après extinction OK"),
                Err(e) => println!("SPAWN {w} : réouverture refusée : {e}"),
            }
            if let Ok(e) = again {
                // concurrent reopening: refused while the instance is alive (durable storage)
                if dur != Durability::Memory && Engine::start(cfg(&r, 4, dur)).is_ok() {
                    violations.push(format!("{w} : réouverture concurrente acceptée"));
                }
                e.shutdown();
                if threads() != base {
                    violations.push(format!(
                        "{w} : threads résiduels après shutdown ({} vs {base})",
                        threads()
                    ));
                }
            } else if dur != Durability::Memory {
                violations.push(format!("{w} : réouverture après extinction refusée"));
            }
            let _ = std::fs::remove_dir_all(&r);
        }
    }
    println!("SPAWN VIOLATIONS : {violations:?}");
    assert!(violations.is_empty(), "{violations:?}");
}
