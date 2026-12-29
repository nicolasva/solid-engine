//! The certificate of a database on another machine is verified.
use super::*;
use std::path::Path;

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN, and openssl"]
fn the_certificate_of_a_server_on_another_machine_is_verified() {
    let cluster = Cluster::start("tls");
    cluster.source("a", false);
    cluster.sql(&ROW.replace("'secret'", "decode(repeat('5c', 3000000), 'hex')"));
    let (dir, port) = (&cluster.dir, cluster.certificates());
    // This machine plays the part of another one, which has these names.
    let opening = |host: &str| {
        let url = format!(
            "host={host} hostaddr=127.0.0.1 port={port} user=relay dbname=postgres password=secret"
        );
        let address = Address::read(&url, Some(&dir.join("ca.pem"))).unwrap();
        run(async {
            let mut session = Session::open(&address, "a", Duration::from_secs(5)).await?;
            let next = Next {
                bytes: 8 << 20,
                payload: 8 << 20,
                ..first_mark(&session.look(&[5]).await?.control, &[]).1
            };
            session.take(9).await?;
            session.read(&next).await
        })
    };
    let name = "db.example.com";
    for version in ["", "-c ssl_max_protocol_version=TLSv1.2"] {
        cluster.up_on(port, Some("good"), version);
        for host in [name, "127.0.0.1"] {
            let rows = opening(host).unwrap().rows;
            assert_eq!(rows[0].payload.as_deref(), Some(&[0x5c; 3_000_000][..]));
        }
    }
    let another_name = "the certificate of the server is for another name";
    for (certificate, host, why) in [
        (Some("good"), "db.example.org", another_name),
        (Some("good"), "localhost", another_name),
        // Its common name is not one of its names.
        (Some("unnamed"), name, another_name),
        (
            Some("expired"),
            name,
            "the certificate of the server has expired",
        ),
        (
            Some("foreign"),
            name,
            "the certificate of the server does not come from the authority of tls_ca",
        ),
        (None, name, "the server does not encrypt its connections"),
    ] {
        cluster.up_on(port, certificate, "");
        let refused = opening(host).unwrap_err();
        assert_eq!(
            refused,
            format!("connection: {why}"),
            "{certificate:?} {host}"
        );
    }

    let ca = dir.join("ca.pem");
    let refusal = |url: &str, authority: &Path| Address::read(url, Some(authority)).err().unwrap();
    for (url, why) in [
        ("host=/run/postgresql user=relay", "with a name"),
        ("hostaddr=127.0.0.1 user=relay", "with a name"),
        (
            "host=db.example.com,/run/postgresql user=relay",
            "with a name",
        ),
        (
            "postgres://relay@db.example.com/app?sslmode=disable",
            "refuses the encryption",
        ),
    ] {
        let refused = refusal(url, &ca);
        assert!(refused.contains(why), "{url}: {refused}");
    }
    let good = std::fs::read_to_string(&ca).unwrap();
    std::fs::write(dir.join("empty"), "").unwrap();
    std::fs::write(dir.join("broken"), good.replacen("MII", "AAA", 1)).unwrap();
    for (file, why) in [
        ("empty", "it has no certificate"),
        ("ca.key", "it has no certificate"),
        ("broken", ""),
        ("missing", ""),
    ] {
        let refused = refusal("host=db.example.com user=relay", &dir.join(file));
        let start = format!("tls_ca: {}: {why}", dir.join(file).display());
        assert!(refused.starts_with(&start), "{refused}");
    }
}
