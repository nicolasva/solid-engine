//! The certificates of a test, by the program `openssl`. The server plays the part of another machine, which has the name `db.example.com`.

use std::path::Path;
use std::process::Command;
use std::time::Duration;

fn openssl(dir: &Path, arguments: &str) {
    let done = Command::new("openssl")
        .args(arguments.split_whitespace())
        .current_dir(dir)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "openssl {arguments}: {said}");
}

/// Makes two authorities, `ca.pem` and `other.pem`, and certificates that have the same key, `server.key`: `good`, `unnamed`, `foreign`, `expired`.
pub fn certificates(dir: &Path) {
    for (name, extensions) in [
        ("names", "subjectAltName = DNS:db.example.com, IP:127.0.0.1"),
        ("no-name", "basicConstraints = CA:false"),
    ] {
        std::fs::write(dir.join(name), extensions).unwrap();
    }
    for authority in ["ca", "other"] {
        openssl(dir, &format!(
            "req -x509 -newkey rsa:2048 -nodes -keyout {authority}.key -out {authority}.pem -days 2 -subj /CN={authority}"
        ));
    }
    openssl(dir, "req -new -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj /CN=db.example.com");
    for (name, authority, names, days) in [
        ("good", "ca", "names", 2),
        ("unnamed", "ca", "no-name", 2),
        ("foreign", "other", "names", 2),
        ("expired", "ca", "names", 0),
    ] {
        openssl(dir, &format!(
            "x509 -req -in server.csr -CA {authority}.pem -CAkey {authority}.key -CAcreateserial -days {days} -extfile {names} -out {name}.pem"
        ));
    }
    // One of them expires now.
    std::thread::sleep(Duration::from_millis(1100));
}
