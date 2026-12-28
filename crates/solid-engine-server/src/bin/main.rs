use solid_engine_core::config::Config;
use solid_engine_server::Server;
use solid_engine_storage::{activation, outbox};
use std::path::Path;
use std::sync::Arc;

const USAGE: &str = "usage: solid-engine-server [--config solid-engine.toml]
       solid-engine-server --config solid-engine.toml --activate-partitions
         [--copy <directory> [--confirm-irreversible <storage.data_dir>]]
       solid-engine-server --config solid-engine.toml --outbox --remove-marker [--confirm <storage.data_dir>]";

fn main() {
    let mut args = std::env::args().skip(1);
    let mut cfg = Config::default();
    let (mut activate, mut copy, mut confirmation) = (false, None, None);
    let (mut sources, mut remove_marker, mut confirmed) = (false, false, None);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--config" => {
                let path = args
                    .next()
                    .unwrap_or_else(|| die("--config requires a path"));
                let text =
                    std::fs::read_to_string(&path).unwrap_or_else(|e| die(&format!("{path}: {e}")));
                cfg = Config::from_toml(&text)
                    .unwrap_or_else(|e| die(&format!("invalid config: {e}")));
            }
            "--activate-partitions" => activate = true,
            "--copy" => {
                let dir = args.next();
                copy = Some(dir.unwrap_or_else(|| die("--copy requires a directory")));
            }
            "--confirm-irreversible" => {
                let dir = args.next();
                confirmation = Some(dir.unwrap_or_else(|| {
                    die("--confirm-irreversible requires the value of storage.data_dir")
                }));
            }
            "--outbox" => sources = true,
            "--remove-marker" => remove_marker = true,
            "--confirm" => {
                let dir = args.next();
                confirmed =
                    Some(dir.unwrap_or_else(|| {
                        die("--confirm requires the value of storage.data_dir")
                    }));
            }
            "--help" | "-h" => {
                println!("{USAGE}");
                return;
            }
            other => die(&format!("unknown argument: {other}")),
        }
    }
    if sources != remove_marker || (confirmed.is_some() && !sources) || (sources && activate) {
        die("--outbox, --remove-marker and --confirm go together, without --activate-partitions");
    }
    if activate {
        return activate_partitions(cfg, copy.as_deref(), confirmation.as_deref());
    }
    if copy.is_some() || confirmation.is_some() {
        die("--copy and --confirm-irreversible are only for --activate-partitions");
    }
    if remove_marker {
        return remove_outbox_marker(cfg, confirmed.as_deref());
    }
    stop::watch();
    let server = Server::start(cfg).unwrap_or_else(|e| die(&format!("failed to start: {e}")));
    if let Some(addr) = server.tcp_addr() {
        eprintln!("solid-engine listening on tcp://{addr}");
    }
    if std::env::var("SOLID_ENGINE_SPIN_STATS").is_ok() {
        std::thread::spawn(|| loop {
            std::thread::sleep(std::time::Duration::from_millis(500));
            let (a, h, s) = solid_engine_server::engine::spin_stats();
            eprintln!("spin_stats attempts={a} hits={h} skipped={s}");
        });
    }
    if let Some(path) = std::env::var_os("SOLID_ENGINE_COUNTERS_FILE") {
        std::thread::spawn(move || {
            let tmp = std::path::PathBuf::from(&path).with_extension("tmp");
            loop {
                std::thread::sleep(std::time::Duration::from_millis(5));
                let body: String = solid_engine_server::stats::snapshot()
                    .iter()
                    .map(|(n, v)| format!("{n}={v}\n"))
                    .collect();
                if std::fs::write(&tmp, body).is_ok() {
                    let _ = std::fs::rename(&tmp, &path);
                }
            }
        });
    }
    stop::wait();
    eprintln!("stopping: the admitted requests are finished and every journal is synchronized");
    let engine = server.engine().clone();
    server.shutdown();
    let failed = engine.failed_journals();
    if !failed.is_empty() {
        eprintln!("stopped, but a journal failed: {}", failed.join("; "));
        std::process::exit(1);
    }
    eprintln!("stopped");
}

/// Divides the data directory into partitions, without starting the engine. Changes nothing without a copy of the directory and a confirmation
/// that repeats its name: until then, says what would change and what is missing.
fn activate_partitions(cfg: Config, copy: Option<&str>, confirmation: Option<&str>) {
    let Some(dir) = cfg.storage.data_dir.clone() else {
        die("--activate-partitions requires storage.data_dir")
    };
    if let Some(other) = confirmation.filter(|c| *c != dir) {
        die(&format!(
            "--confirm-irreversible {other}: the data directory of this configuration is {dir}. Nothing has been changed."
        ));
    }
    if confirmation.is_some() && copy.is_none() {
        die("--confirm-irreversible requires --copy. Nothing has been changed.");
    }
    let (path, cfg) = (Path::new(&dir), Arc::new(cfg));
    let report = match (copy, confirmation) {
        (Some(copy), Some(_)) => activation::activate(path, cfg, Path::new(copy)),
        _ => activation::check(path, cfg, copy.map(Path::new)),
    }
    .unwrap_or_else(|e| die(&format!("--activate-partitions: {e}")));
    let count = report.partitions.count();
    match copy {
        _ if report.activated => println!("{dir} is already divided into {count} partitions."),
        Some(copy) if confirmation.is_some() => println!(
            "{dir} is now divided into {count} partitions. Keep {copy}: solid-engine 1.3.0 and older can only read this copy."
        ),
        Some(copy) => println!(
            "{dir} can be divided into {count} partitions, and {copy} is a complete copy of it. Nothing has been changed.
This cannot be undone: solid-engine 1.3.0 and older will refuse the directory, and the only way back is this copy.
To divide the directory, add: --confirm-irreversible {dir}"
        ),
        None => println!(
            "{dir} can be divided into {count} partitions. Nothing has been changed.
This cannot be undone: solid-engine 1.3.0 and older will refuse the directory, and the only way back is a copy made before.
Leave the engine stopped, copy the whole directory, then add: --copy <directory of the copy>"
        ),
    }
    for (shard, old) in report.shards.iter().enumerate() {
        if old.jobs + old.traces > 0 {
            println!(
                "shard {shard}: {} job(s) and {} trace(s) have no partition; they stay in this shard until they end.",
                old.jobs, old.traces
            );
        }
    }
}

/// Makes an ordinary directory again of one that had sources, without starting the engine. Changes nothing without a confirmation that repeats its
/// name: until then, says what would change.
fn remove_outbox_marker(cfg: Config, confirmation: Option<&str>) {
    let Some(dir) = cfg.storage.data_dir.clone() else {
        die("--remove-marker requires storage.data_dir")
    };
    if let Some(other) = confirmation.filter(|c| *c != dir) {
        die(&format!(
            "--confirm {other}: the data directory of this configuration is {dir}. Nothing has been changed."
        ));
    }
    let (path, cfg) = (Path::new(&dir), Arc::new(cfg));
    let sources = match confirmation {
        Some(_) => outbox::remove_marker(path, &cfg),
        None => outbox::check_removal(path, &cfg),
    }
    .unwrap_or_else(|e| die(&format!("--remove-marker: {e}")));
    for source in sources {
        println!("source {}: released", outbox::name(source));
    }
    if confirmation.is_some() {
        println!("{dir} has no marker of a source any more: it is an ordinary directory again.");
    } else {
        println!(
            "The marker of the sources can be removed from {dir}. Nothing has been changed.
Without it, solid-engine 1.4.1 and older can use this directory again. To remove it, add: --confirm {dir}"
        );
    }
}

/// SIGTERM and SIGINT ask for an orderly stop; a second signal ends the process at once, like a crash.
mod stop {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    const SIGINT: i32 = 2;
    const SIGTERM: i32 = 15;
    const SIG_DFL: usize = 0;

    static REQUESTED: AtomicBool = AtomicBool::new(false);

    extern "C" {
        fn signal(signum: i32, handler: usize) -> usize;
    }

    extern "C" fn request(_signum: i32) {
        REQUESTED.store(true, Ordering::Relaxed);
        set(SIG_DFL);
    }

    fn set(handler: usize) {
        for signum in [SIGINT, SIGTERM] {
            // SAFETY: `handler` is SIG_DFL or `request`, whose signature is the one of a signal handler. `request` stores into an atomic and
            // calls `signal`: POSIX allows both in a handler.
            unsafe { signal(signum, handler) };
        }
    }

    /// Called before the start: a signal received during the start lets it finish, then stops the server.
    pub fn watch() {
        set(request as extern "C" fn(i32) as usize);
    }

    pub fn wait() {
        while !REQUESTED.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

fn die(msg: &str) -> ! {
    eprintln!("{msg}");
    std::process::exit(2);
}
