//! A PostgreSQL server that only accepts encrypted connections from the network.
use super::Cluster;
use std::net::TcpListener;
use std::os::unix::fs::symlink;

#[path = "../certificates/mod.rs"]
mod maker;

impl Cluster {
    /// Makes the certificates. Returns the port of the server.
    pub fn certificates(&self) -> u16 {
        maker::certificates(&self.dir);
        let hba = "local all all trust\nhostnossl all all all reject\nhost all all all trust\n";
        std::fs::write(self.dir.join("data/pg_hba.conf"), hba).unwrap();
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr();
        port.unwrap().port()
    }

    /// Options of a server that listens to this port, with one of the certificates or without any.
    pub fn listening(&self, port: u16, certificate: Option<&str>) -> String {
        let dir = self.dir.display();
        let tls = certificate.map(|name| {
            format!("-c ssl=on -c ssl_cert_file={dir}/{name}.pem -c ssl_key_file={dir}/server.key")
        });
        let address = format!("-c listen_addresses=127.0.0.1 -c port={port}");
        format!("{address} {}", tls.unwrap_or_default())
    }

    /// Restarts the server on this port.
    pub fn up_on(&self, port: u16, certificate: Option<&str>, more: &str) {
        self.crash();
        self.up(&format!("{} {more}", self.listening(port, certificate)));
        // The programs of the tests still find its socket.
        let socket = |port| self.dir.join(format!(".s.PGSQL.{port}"));
        let _ = std::fs::remove_file(socket(5432));
        symlink(socket(port), socket(5432)).unwrap();
    }
}
