//! What `README.md` of `solid-engine-outbox` gives to copy: its configuration, its commands and its statements, in their order.
use crate::program_common::{alone, finish};
use crate::site::*;

const README: &str = include_str!("../../../solid-engine-outbox/README.md");

/// Its blocks in this language.
fn blocks<const N: usize>(language: &str) -> [&'static str; N] {
    let start = format!("```{language}\n");
    let blocks = README.split(&start).skip(1);
    let blocks: Vec<&str> = blocks.map(|b| b.split_once("```").unwrap().0).collect();
    blocks.try_into().expect("the number of the blocks")
}

#[test]
#[ignore = "needs the programs of PostgreSQL: OUTBOX_POSTGRES_BIN"]
fn the_documentation_is_exact() {
    let _alone = alone();
    let [_build, attach, release, remove] = blocks("sh");
    let [section] = blocks("toml");
    let [commit, states, unfinished, withdraw, again, delete] = blocks("sql");
    let site = Site::new("readme");
    let (source, data) = (site.control("source_id"), site.data(ENGINE));
    let program = |more: &str| {
        let mut program = site.program(ENGINE, more);
        program.env("SOLID_OUTBOX_ORDERS_URL", site.0.url("relay"));
        program
    };
    let commands = |lines: &str, section: &str| {
        for line in lines.lines() {
            let start = "solid-engine-server --config solid-engine.toml ";
            let line = line.strip_prefix(start).unwrap();
            let line = line.replace("<identity>", &source);
            let line = line.replace("<storage.data_dir>", data.to_str().unwrap());
            let (code, text) = finish(program(section).args(line.split(' ')));
            assert_eq!(code, Some(0), "{line}: {text}");
        }
    };
    let row = |payload: &str| {
        let row = format!("SELECT id FROM app.solid_engine_outbox WHERE payload = '{payload}'");
        site.0.sql(&row)
    };
    let on = |statement: &str, payload: &str| {
        site.0
            .sql(&statement.replace("<identity of the row>", &row(payload)));
    };

    commands(attach, section);
    let quick = format!("[outbox]\ncheckpoint_ms = 100\n{section}[limits]\nmax_payload_bytes =");
    let server = site.start(&mut program(&format!("{quick} 20")));
    server.opens();
    let mut client = server.client();
    site.0
        .sql("CREATE TABLE app.orders (id integer, total numeric)");
    site.0.sql(commit);
    assert_eq!(run(&mut client, MAILS), "{\"order\": 42}");
    site.insert("channel, payload", "VALUES ('bills', 'a')");
    let job = claim(&mut client, BILLS, 40_000).unwrap();
    let left = site.0.sql(unfinished);
    assert!(
        left.starts_with(&row("a")) && left.lines().count() == 1,
        "{left}"
    );
    ack(&mut client, &job);
    let nothing_left = || wait("the end of the jobs", || site.0.sql(unfinished).is_empty());
    nothing_left();

    let later = "VALUES ('mails', 'b', now() + interval '1 day'), ('mails', 'a payload of 22 bytes.', now())";
    site.insert("channel, payload, run_at", later);
    wait("a refusal", || site.states().contains("2:2"));
    on(withdraw, "b");
    on(withdraw, "a");
    let found = site.0.sql(states);
    let found: Vec<&str> = found
        .lines()
        .map(|l| l.rsplit_once('|').unwrap().0)
        .collect();
    assert_eq!(found, ["1||2", "2|2|1", "4||1"]);
    server.stop();

    let server = site.start(&mut program(&format!("{quick} 30")));
    let mut client = server.client();
    on(again, "a payload of 22 bytes.");
    on(again, "a");
    assert_eq!(run(&mut client, MAILS), "a payload of 22 bytes.");
    nothing_left();
    let old = "UPDATE app.solid_engine_outbox SET delivered_at = delivered_at - interval '8 days'";
    site.0.sql(old);
    site.0.sql(delete);
    // The last mark, and the row that is skipped.
    assert_eq!(site.states(), "1 4");
    server.stop();
    let server = site.start(&mut program(section));
    server.opens();
    server.stop();

    commands(release, section);
    commands(remove, "");
    site.start(&mut program("")).stop();
}
