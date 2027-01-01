//! Commands that are interrupted at each of their moments, and given again.
use super::*;

type Interrupt = dyn Fn(&mut Command, usize) -> bool;
type Count = dyn Fn(&mut Command) -> Option<usize>;

/// How a command is interrupted.
pub struct Interruptions {
    /// Runs this program, which is interrupted at one of its moments, counted from 1. False if it has ended before.
    pub interrupt: Box<Interrupt>,
    /// Runs this program to its end. Returns the number of its moments, if some of them are enough.
    pub count: Box<Count>,
    /// The moments are the changes of its files.
    pub are_changes: bool,
    /// Each moment is known: some of them are between two writes of a command.
    pub are_exact: bool,
}

/// A command loses one of the messages that it exchanges with the database, or is killed between two changes of its files, each one in turn. It is
/// then given again.
pub fn go_on<S: Source>(name: &str, interruptions: impl FnOnce(&S) -> Interruptions) {
    let site = S::new(name);
    site.copy(ENGINE, "new");
    let interruptions = interruptions(&site);
    let source = site.control("source_id");
    let log = "SELECT count(*) FILTER (WHERE action = 'attach') - count(*) FILTER (WHERE action = 'release')";
    let log = format!("{log} FROM {}_log", S::TABLE);
    let mut interrupted = 0;
    let mut message = 0;
    loop {
        message += 1;
        let mut struck = false;
        if interruptions.are_changes {
            // The first attachment of a directory also writes its identity and its marker.
            std::fs::remove_dir_all(site.data(ENGINE)).unwrap();
            site.copy("new", ENGINE);
        }
        for (action, after, done, balance) in [
            (
                "--attach",
                "both sides have the same history",
                "it is already attached",
                "1",
            ),
            (
                "--release",
                "it can be attached to this engine",
                "it is already released",
                "0",
            ),
        ] {
            let confirmed = [action, "--confirm", &source];
            let mut program = site.program(ENGINE, S::ORDERS);
            program.args(["--outbox", "orders"]).args(confirmed);
            if (interruptions.interrupt)(&mut program, message) {
                struck = true;
                let shown = site.says(&[]);
                if shown.contains("not finished") {
                    interrupted += 1;
                    // No job of the source starts, and the command is the only way out.
                    let server = site.serve();
                    server.says("a command was interrupted: stop the server and give it again");
                    server.stop();
                    if action == "--release" {
                        let why = "its release is not finished: --release goes on";
                        site.refused(ENGINE, &["--attach"], why);
                    }
                }
                let (code, text) = site.command(ENGINE, &confirmed);
                assert!(code == Some(0) || text.contains(done), "{message}: {text}");
            }
            let shown = site.says(&[]);
            assert!(shown.contains(after), "{message}: {shown}");
            assert_eq!(site.sql(&log), balance, "{message}");
            assert!(site.file_is_final(), "{message}");
        }
        if !struck {
            break;
        }
    }
    println!(
        "{name}: {} moments, {interrupted} interrupted commands",
        message - 1
    );
    assert!(interrupted > 0 || !interruptions.are_exact);
}
