//! What the tests of the databases that are servers have in common: these databases stop, and what is between them and the engine does too.
pub mod lives;
mod network;
pub mod proxy;

use crate::outbox_databases::*;
use proxy::{Fault, Proxy, FAR};
use solid_engine_protocol::{Request, Response};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

/// Directory of the files of the database, in the one of its site.
pub const DATA: &str = "data";

/// A database that is a server of its own.
pub trait Host: Source {
    /// Its socket on this machine.
    fn socket(&self) -> PathBuf;

    /// What the program needs to connect through a socket.
    fn url(socket: &Path) -> String;

    /// Stops it like a crash.
    fn crash(&self);

    /// Starts it again.
    fn up(&self);

    /// The network can reach it too. Returns its port, for `far` and `up_on`.
    fn open_to_the_network(&self) -> u16;
    fn up_on(&self, port: u16);

    /// The program of the engine on another machine.
    fn far(&self, port: u16, section: &str) -> Command;
}

/// Waits until workers can take this number of jobs. The row of a job says that it is delivered a little before, and an engine that loses its source
/// in between keeps the job for itself.
pub fn ready(client: &mut Worker, channel_id: u16, number: u64) {
    wait("released jobs", || {
        match client
            .call(&Request::GetQueueStats {
                channel_id: Some(channel_id),
            })
            .unwrap()
        {
            Response::Stats(stats) => stats.ready == number,
            other => panic!("{other:?}"),
        }
    });
}

/// The network between the engine and the database is cut for a long time, while both go on: the jobs that were released run, the others wait, and
/// the server itself can be replaced meanwhile. Nothing is lost, and each row runs once.
pub fn a_long_absence_loses_nothing<S: Host>() {
    let site = S::attached("absence");
    let proxy = Proxy::start(&site);
    // No trace of a job stays in the engine when the database comes back.
    let section = format!(
        "[jobs]\ncompleted_retention_ms = 100\ndead_retention_ms = 100\n{}",
        S::ORDERS
    );
    let start = || {
        let mut program = site.program(ENGINE, &section);
        proxy.between::<S>(&mut program, Fault::Cut, FAR);
        site.start(&mut program)
    };
    let server = start();
    site.insert_numbers(1, 200);
    let pending = format!("SELECT count(*) FROM {} WHERE state = 0", S::TABLE);
    wait("the delivery of the rows", || site.sql(&pending) == "0");
    // One mark has all of them: once one of their jobs runs, the engine has its answer.
    let mut client = server.client();
    let mut ran = vec![run(&mut client, MAILS)];
    proxy.away(true);
    ran.extend((0..99).map(|_| run(&mut client, MAILS)));
    let direct = |server: &Server, id| {
        let mut client = server.client();
        push(&mut client, DIRECT, id);
        assert_eq!(run(&mut client, DIRECT), "direct");
    };
    direct(&server, 1);
    for batch in 1..4 {
        site.insert_numbers(batch * 200 + 1, batch * 200 + 200);
        std::thread::sleep(Duration::from_millis(500));
    }
    ran.extend((0..50).map(|_| run(&mut client, MAILS)));
    let printed = server.printed.lock().unwrap().clone();
    assert!(printed.matches("source orders").count() <= 3, "{printed}");
    drop(server);

    // Another process does not know whether the source still agrees with it: none of its jobs starts.
    let server = start();
    server.says("connection: ");
    direct(&server, 2);
    assert!(claim(&mut server.client(), MAILS, 1000).is_none());
    proxy.away(false);
    ran.extend(server.runs(&site));
    ran.sort_unstable();
    assert_eq!(ran, numbers(1, 800));
    server.stop();
    assert!(site
        .says(&[])
        .contains("jobs held: 0, not ended: 0, dead: 0"));
}
