//! A PostgreSQL server that only accepts encrypted connections from the network. The program `openssl` makes the certificates, and this machine plays
//! the part of another one, which has the name `db.example.com`.
use super::Cluster;
use std::net::TcpListener;
use std::os::unix::fs::symlink;
use std::process::Command;
use std::time::Duration;

impl Cluster {
    fn openssl(&self, arguments: &str) {
        let done = Command::new("openssl")
            .args(arguments.split_whitespace())
            .current_dir(&self.dir)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&done.stderr);
        assert!(done.status.success(), "openssl {arguments}: {said}");
    }

    /// Makes two authorities, `ca.pem` and `other.pem`, and certificates that have the same key. Returns the port of the server.
    pub fn certificates(&self) -> u16 {
        for (name, extensions) in [
            ("names", "subjectAltName = DNS:db.example.com, IP:127.0.0.1"),
            ("no-name", "basicConstraints = CA:false"),
        ] {
            std::fs::write(self.dir.join(name), extensions).unwrap();
        }
        for authority in ["ca", "other"] {
            self.openssl(&format!(
                "req -x509 -newkey rsa:2048 -nodes -keyout {authority}.key -out {authority}.pem -days 2 -subj /CN={authority}"
            ));
        }
        self.openssl("req -new -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj /CN=db.example.com");
        for (name, authority, names, days) in [
            ("good", "ca", "names", 2),
            ("unnamed", "ca", "no-name", 2),
            ("foreign", "other", "names", 2),
            ("expired", "ca", "names", 0),
        ] {
            self.openssl(&format!(
                "x509 -req -in server.csr -CA {authority}.pem -CAkey {authority}.key -CAcreateserial -days {days} -extfile {names} -out {name}.pem"
            ));
        }
        // One of them expires now.
        std::thread::sleep(Duration::from_millis(1100));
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
