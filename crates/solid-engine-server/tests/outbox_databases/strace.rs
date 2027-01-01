//! Commands that are struck at each change that they ask the system for.
use super::commands::Interruptions;
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};

#[derive(Clone, Copy, PartialEq)]
pub enum Strike {
    Kill,
    /// The change fails: the disk does not work any more.
    Fail,
}

pub fn changes(calls: &'static str, strike: Strike) -> Interruptions {
    Interruptions {
        interrupt: Box::new(move |program, number| interrupt(program, calls, strike, number)),
        count: Box::new(|program| {
            let ended = program.output().unwrap();
            assert!(ended.status.success(), "{ended:?}");
            None
        }),
        are_changes: true,
        are_exact: true,
    }
}

fn interrupt(program: &Command, calls: &str, strike: Strike, number: usize) -> bool {
    let what = match strike {
        Strike::Kill => "signal=KILL",
        Strike::Fail => "error=EIO",
    };
    let trace = std::env::temp_dir().join(format!("outbox-strace-{}", std::process::id()));
    let mut strace = Command::new("strace");
    strace.args(["-f", "-qq", "-o"]).arg(&trace);
    strace.args(["-e", &format!("trace={calls}")]);
    strace.args(["-e", &format!("inject={calls}:{what}:when={number}")]);
    strace.arg(program.get_program()).args(program.get_args());
    for (name, value) in program.get_envs() {
        strace.env(name, value.unwrap());
    }
    let ended = strace
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    let struck = match strike {
        Strike::Kill => ended.status.signal() == Some(9),
        Strike::Fail => std::fs::read_to_string(&trace)
            .unwrap()
            .contains("(INJECTED)"),
    };
    // A failure may concern a file that is not needed any more.
    assert!(ended.status.success() || struck, "{number}: {ended:?}");
    assert!(
        strike == Strike::Fail || struck != ended.status.success(),
        "{number}: {ended:?}"
    );
    struck
}
