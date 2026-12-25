use solid_engine_core::config::Config;
use solid_engine_server::Server;

fn main() {
    let mut args = std::env::args().skip(1);
    let mut cfg = Config::default();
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
            "--help" | "-h" => {
                println!("usage: solid-engine-server [--config solid-engine.toml]");
                return;
            }
            other => die(&format!("unknown argument: {other}")),
        }
    }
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
    stop::wait_for_signal();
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
    }

    fn set(handler: usize) {
        for signum in [SIGINT, SIGTERM] {
            // SAFETY: `handler` is SIG_DFL or `request`, whose signature is the one of a signal handler; it only stores into an atomic, which is
            // allowed at any point of the program.
            unsafe { signal(signum, handler) };
        }
    }

    pub fn wait_for_signal() {
        set(request as extern "C" fn(i32) as usize);
        while !REQUESTED.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(50));
        }
        set(SIG_DFL);
    }
}

fn die(msg: &str) -> ! {
    eprintln!("{msg}");
    std::process::exit(2);
}
