//! What `MARIADB.md` of `solid-engine-outbox` gives to copy: its configuration and its statements, in their order.
use crate::program_common::{alone, finish};
use crate::site::*;
use solid_engine_outbox::settings::{Place, Settings};
use std::process::Command;

const PAGE: &str = include_str!("../../../solid-engine-outbox/MARIADB.md");
const URL: &str = "SOLID_OUTBOX_ORDERS_URL";

/// Its blocks in this language.
fn blocks<const N: usize>(language: &str) -> [&'static str; N] {
    let start = format!("```{language}\n");
    let blocks = PAGE.split(&start).skip(1);
    let blocks: Vec<&str> = blocks.map(|b| b.split_once("```").unwrap().0).collect();
    blocks.try_into().expect("the number of the blocks")
}

#[test]
#[ignore = "needs MariaDB: OUTBOX_MARIADB"]
fn the_documentation_is_exact() {
    let _alone = alone();
    let [commit, follow, restored] = blocks("sql");
    let [section] = blocks("toml");
    let settings = Settings::read(&format!("[outbox]\n{section}")).unwrap();
    let place = Place::MariaDb {
        url_env: URL.into(),
        tls_ca: None,
    };
    assert_eq!(settings[0].place, place);

    let site = Site::new("page");
    let quick = format!("[outbox]\ncheckpoint_ms = 100\n{section}");
    let socket = site.server.socket().display().to_string();
    let form = "mariadb://account:password@localhost/shop?socket=%2Frun%2Fmysqld%2Fmysqld.sock";
    assert!(PAGE.contains(form));
    let url = form
        .replace("account:password", "relay:secret")
        .replace("/shop", "/app")
        .replace("%2Frun%2Fmysqld%2Fmysqld.sock", &socket.replace('/', "%2F"));
    let program = || {
        let mut program = site.program(ENGINE, &quick);
        program.env(URL, &url);
        program
    };
    let source = site.control("source_id");
    let confirmed = |action: &[&str]| {
        let mut command: Command = program();
        command.args(["--outbox", "orders"]).args(action);
        let (code, text) = finish(command.args(["--confirm", &source]));
        assert_eq!(code, Some(0), "{text}");
    };
    confirmed(&["--attach"]);
    let server = site.start(&mut program());
    site.sql("CREATE TABLE orders (id INT PRIMARY KEY, total DECIMAL(10, 2))");
    site.sql(commit);
    assert_eq!(run(&mut server.client(), MAILS), "{\"order\": 42}");
    settled(&site);
    let tomorrow = "UTC_TIMESTAMP(6) + INTERVAL 1 DAY";
    assert!(PAGE.contains(tomorrow));
    let id = "UNHEX(REPLACE('<uuid>', '-', ''))";
    assert!(PAGE.contains(id));
    let uuid = "00112233-4455-6677-8899-aabbccddeeff";
    let later = format!(
        "VALUES ({}, 'mails', 'a', {tomorrow})",
        id.replace("<uuid>", uuid)
    );
    site.insert("id, channel, payload, run_at", &later);
    let row = "SELECT id FROM solid_engine_outbox WHERE state = 0";
    assert_eq!(site.sql(row), uuid);
    let found = site.sql(&follow.replace("<identity of the row>", &uuid.replace('-', "")));
    assert!(found.starts_with("0||1|"), "{found}");
    assert_eq!(site.states(), "4 1");
    server.stop();

    site.sql(restored);
    let server = site.start(&mut program());
    server.says("a restore was declared in the source");
    server.stop();
    confirmed(&["--reconcile", "source"]);
    let server = site.start(&mut program());
    server.opens();
    server.stop();
}
