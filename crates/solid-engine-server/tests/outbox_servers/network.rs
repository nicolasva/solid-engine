//! The database and the engine on machines of their own.
use super::*;
use crate::outbox_databases::campaign::milliseconds;
use crate::outbox_databases::machines::{Machines, Repairs};
use crate::random::Random;
use std::thread::sleep;

const DISKS: [&str; 2] = [DATA, ENGINE];

/// If there is a program for it: qualification/outbox_machines.sh.
pub struct Network<'a, S: Host> {
    site: &'a S,
    port: u16,
    /// Dropped last: nobody uses its disks any more.
    machines: Machines<'a, S>,
}

impl<'a, S: Host> Network<'a, S> {
    pub fn install(site: &'a S) -> Option<Self> {
        std::env::var_os("OUTBOX_MACHINES")?;
        let port = site.open_to_the_network();
        site.crash();
        let machines = Machines::install(site, &DISKS)?;
        site.up_on(port);
        Some(Self {
            site,
            port,
            machines,
        })
    }

    pub fn up(&self) {
        self.site.up_on(self.port);
    }

    /// What the network loses: `all`, `answers` of the database, `some`, `none`.
    fn lose(&self, what: &str) {
        self.machines
            .run("network", &self.port.to_string(), &[what]);
    }

    /// One of the ends that a machine can have.
    pub fn end(&self, random: &mut Random, section: &str, repairs: &mut Repairs) -> &'static str {
        let site = self.site;
        let server = site.start(&mut site.far(self.port, section));
        sleep(milliseconds(random, 600));
        match random.below(6) {
            0 => {
                site.crash();
                self.machines.cut(&[DATA]);
                let server = random.one_in(2).then_some(server);
                self.up();
                sleep(milliseconds(random, 400));
                drop(server);
                "killed around a power cut of the database"
            }
            1 => {
                drop(server);
                self.machines.cut(&[ENGINE]);
                self.machines.repair(random, repairs);
                "power cut of the engine"
            }
            2 => {
                drop(server);
                site.crash();
                self.machines.cut(&DISKS);
                self.machines.repair(random, repairs);
                self.up();
                "power cut of both"
            }
            _ => {
                let lost = random.pick(&["all", "answers", "some"]).unwrap();
                self.lose(lost);
                // Longer than the time that both sides wait for an answer, sometimes.
                let long = Duration::from_secs(if random.one_in(6) { 35 } else { 0 });
                sleep(long + milliseconds(random, 1500));
                let server = random.one_in(2).then_some(server);
                self.lose("none");
                sleep(milliseconds(random, 1500));
                drop(server);
                "killed around a silence of the network"
            }
        }
    }
}

impl<S: Host> Drop for Network<'_, S> {
    fn drop(&mut self) {
        self.lose("none");
        self.site.crash();
    }
}
