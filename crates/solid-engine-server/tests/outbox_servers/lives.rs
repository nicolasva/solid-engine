//! The campaigns of a database that is a server: it stops too, and so does the connection to it.
use super::network::Network;
use super::*;
use crate::outbox_databases::campaign::{self, milliseconds, Shop};
use crate::outbox_databases::machines::Repairs;
use std::process::Stdio;
use std::thread::sleep;

pub fn whatever_stops<S: Host + Shop>() {
    let site = S::attached("lives");
    let network = Network::install(&site);
    let up = || network.as_ref().map_or_else(|| site.up(), Network::up);
    let proxy = Proxy::start(&site);
    let mut repairs = Repairs::default();
    campaign::run(&site, |random, section| {
        let mut program = site.program(ENGINE, section);
        let message = 1 + random.below(100);
        let ends_alone = network.is_none() || random.one_in(2);
        match random.below(10) {
            _ if !ends_alone => network.as_ref().unwrap().end(random, section, &mut repairs),
            0 => {
                let mut child = program.stderr(Stdio::null()).spawn().unwrap();
                sleep(milliseconds(random, 80));
                child.kill().unwrap();
                child.wait().unwrap();
                "killed during its start"
            }
            1..=4 => {
                proxy.between::<S>(&mut program, Fault::Kill, message);
                let mut server = site.start(&mut program);
                proxy.watch(server.running.0.id());
                wait("the death of the server", || {
                    server.running.0.try_wait().unwrap().is_some()
                });
                "killed at a message"
            }
            5 | 6 => {
                proxy.between::<S>(&mut program, Fault::Cut, message);
                let server = site.start(&mut program);
                sleep(milliseconds(random, 600));
                drop(server);
                "killed after a cut"
            }
            7 => {
                let server = site.start(&mut program);
                sleep(milliseconds(random, 200));
                site.crash();
                let survives = random.one_in(2);
                let server = survives.then_some(server);
                up();
                sleep(milliseconds(random, 400));
                drop(server);
                "killed around a crash of the database"
            }
            8 => {
                let server = site.start(&mut program);
                sleep(milliseconds(random, 400));
                server.stop();
                "stopped"
            }
            _ => {
                let server = site.start(&mut program);
                sleep(milliseconds(random, 400));
                drop(server);
                "killed at a moment"
            }
        }
    });
    println!("ends of journals that were cut: {repairs:?}");
}

pub fn whatever_comes_back<S: Host + Shop>() {
    let site = S::attached("copies");
    let proxy = Proxy::start(&site);
    campaign::run_with_restores(&site, &|random, program| {
        let fault = random.pick(&[Fault::Kill, Fault::Cut]).unwrap();
        // The database can also refuse it, because another session changes the same rows.
        let ended = proxy.run::<S>(program, fault, 40 + random.below(40));
        ended.status.success()
    });
}
