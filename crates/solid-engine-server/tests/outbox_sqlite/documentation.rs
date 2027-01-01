//! What `SQLITE.md` of `solid-engine-outbox` gives to copy: its configuration and its statements, in their order.
use crate::program_common::alone;
use crate::site::*;
use solid_engine_outbox::settings::{Place, Settings};
use std::path::Path;

const PAGE: &str = include_str!("../../../solid-engine-outbox/SQLITE.md");

/// Its blocks in this language.
fn blocks<const N: usize>(language: &str) -> [&'static str; N] {
    let start = format!("```{language}\n");
    let blocks = PAGE.split(&start).skip(1);
    let blocks: Vec<&str> = blocks.map(|b| b.split_once("```").unwrap().0).collect();
    blocks.try_into().expect("the number of the blocks")
}

#[test]
fn the_documentation_is_exact() {
    let _alone = alone();
    let [journal, commit, follow, save, restored] = blocks("sql");
    let [section] = blocks("toml");
    let settings = Settings::read(&format!("[outbox]\n{section}")).unwrap();
    let path = "/srv/shop/storage/production.sqlite3";
    assert_eq!(settings[0].place, Place::Sqlite(Path::new(path).into()));

    let site = Site::attached("page");
    site.sql(journal);
    let section = section.replace(path, &site.path().display().to_string());
    // Its path is already the one of this file.
    let program = || {
        let mut program = site.program(ENGINE, ORDERS);
        let file = site.data("engine.toml");
        let text = std::fs::read_to_string(&file).unwrap();
        let (own, _) = text.split_once("[outbox]").unwrap();
        let text = format!("{own}[outbox]\ncheckpoint_ms = 100\n{section}");
        std::fs::write(&file, text).unwrap();
        site.start(&mut program)
    };
    let server = program();
    site.sql("CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)");
    site.sql(commit);
    assert_eq!(run(&mut server.client(), MAILS), "{\"order\": 42}");
    settled(&site);
    let tomorrow = "(unixepoch() + 86400) * 1000000";
    assert!(PAGE.contains(tomorrow));
    let later = format!("VALUES ('mails', x'01', {tomorrow})");
    site.insert("channel, payload, run_at", &later);
    let row = site.sql("SELECT hex(id) FROM solid_engine_outbox WHERE state = 0");
    let found = site.sql(&follow.replace("<identity of the row>", &row));
    assert!(found.starts_with("0||1|"), "{found}");
    assert_eq!(site.states(), "4 1");

    let backup = site.data("backup");
    let save = save.replace("/backups/production.sqlite3", backup.to_str().unwrap());
    site.sql(&save);
    server.stop();
    site.replace(&backup);
    assert_eq!(site.sql("PRAGMA journal_mode"), "delete");
    site.sql(restored);
    let server = program();
    server.says("a restore was declared in the source");
    server.stop();
    let source = site.control("source_id");
    site.says(&["--reconcile", "source", "--confirm", &source]);
    let server = program();
    server.opens();
    server.stop();
}
