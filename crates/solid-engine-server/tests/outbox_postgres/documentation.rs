//! What `README.md` of `solid-engine-outbox` gives to copy: its configuration, its commands and its statements, in their order.
use crate::cluster::Cluster;
use crate::program_common::{alone, finish};
use crate::site::*;
use solid_engine_core::NackKind;
use solid_engine_outbox::settings::{Place, Settings};
use solid_engine_protocol::{Request, Response};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

const README: &str = include_str!("../../../solid-engine-outbox/README.md");
const START: &str = "solid-engine-server --config solid-engine.toml ";
const URL: &str = "SOLID_OUTBOX_ORDERS_URL";
/// The engine that takes the place of the first one.
const SECOND: &str = "second";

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
    let [_build, attach, release, remove, replace, reconcile] = blocks("sh");
    let [section, authority, retention] = blocks("toml");
    let [commit, together, states, unfinished, withdraw, unblock, again, days, declare] =
        blocks("sql");
    let site = Site(Cluster::start("readme"));
    site.0.source("app", true);
    for directory in [ENGINE, SECOND] {
        site.start(&mut site.program(directory, "")).stop();
    }
    let source = site.control("source_id");
    let start = |directory: &str, more: &str| {
        let mut program = site.program(directory, more);
        site.start(program.env(URL, site.0.url("relay")))
    };
    // A shell reads each line, as the one of an operator does.
    let commands = |directory: &str, lines: &str, section: &str| {
        let [data, former] = [directory, ENGINE].map(|d| site.data(d).display().to_string());
        let names = [
            ("<identity>", &source),
            ("<storage.data_dir>", &data),
            ("<former engine>", &site.control("engine_id")),
            ("<its directory>", &former),
        ];
        for line in lines.lines() {
            let line = line.strip_prefix(START).unwrap().to_owned();
            let line = names.iter().fold(line, |l, (from, to)| l.replace(from, to));
            let program = site.program(directory, section);
            let mut shell = Command::new("sh");
            shell.args(["-c", &format!("exec \"$@\" {line}"), "sh"]);
            shell.arg(program.get_program()).args(program.get_args());
            let (code, text) = finish(shell.env(URL, site.0.url("relay")));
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

    commands(ENGINE, attach, section);
    let quick = format!("[outbox]\ncheckpoint_ms = 100\n{section}");
    let limited = |bytes| format!("{quick}[limits]\nmax_payload_bytes = {bytes}");
    let server = start(ENGINE, &limited(20));
    server.opens();
    let mut client = server.client();
    site.0
        .sql("CREATE TABLE app.orders (id integer, total numeric)");
    site.0.sql(commit);
    assert_eq!(run(&mut client, MAILS), "{\"order\": 42}");
    site.0.sql(together);
    assert_eq!(run(&mut client, MAILS), "{\"order\" : 42}");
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
    assert_eq!(found, ["1||3", "2|2|1", "4||1"]);
    server.stop();

    let server = start(ENGINE, &limited(30));
    let mut client = server.client();
    on(unblock, "a payload of 22 bytes.");
    on(unblock, "a");
    assert_eq!(run(&mut client, MAILS), "a payload of 22 bytes.");
    site.insert("channel, payload", "VALUES ('mails', 'dead')");
    let job = claim(&mut client, MAILS, 40_000).unwrap();
    let fail = Request::NackJob {
        reservation: reservation(&job),
        kind: NackKind::Fail,
    };
    assert!(matches!(client.call(&fail), Ok(Response::Nack)));
    wait("a death", || site.states().contains('6'));
    on(again, "a");
    on(again, "dead");
    assert_eq!(run(&mut client, MAILS), "dead");
    nothing_left();
    server.stop();

    let all = format!("{section}{authority}{retention}");
    let described = Settings::read(&all).unwrap().remove(0);
    let day = Duration::from_secs(86_400);
    assert_eq!(described.keep_delivered, Some(30 * day));
    let file = Path::new("/etc/solid-engine/database-authority.pem");
    let Place::PostgreSql { tls_ca, .. } = &described.place else {
        panic!("{:?}", described.place);
    };
    assert_eq!(tls_ca.as_deref(), Some(file));
    let old = "UPDATE app.solid_engine_outbox SET delivered_at = delivered_at - interval '31 days'";
    site.0.sql(old);
    let server = start(ENGINE, &format!("{quick}{retention}"));
    // The last mark, and the row that is skipped.
    wait("the end of the old rows", || site.states() == "4 1");
    server.stop();
    let day = site.0.sql("SELECT to_char(current_date - 2, 'YYYYMMDD')");
    site.0.sql(&days.replace("20270115", &day));

    site.0.sql(declare);
    let server = start(ENGINE, section);
    server.says("a restore was declared in the source");
    server.stop();
    commands(ENGINE, reconcile, section);
    let server = start(ENGINE, section);
    server.opens();
    server.stop();

    commands(SECOND, replace, section);
    let (by_its_directory, _) = replace.split_once('\n').unwrap();
    let confirmed = format!("{by_its_directory} --confirm <identity>");
    commands(SECOND, &confirmed, section);
    let server = start(SECOND, section);
    server.opens();
    server.stop();
    let server = start(ENGINE, section);
    server.says("an order has given it to another engine");
    server.stop();

    commands(SECOND, release, section);
    commands(SECOND, remove, "");
    site.start(&mut site.program(SECOND, "")).stop();
}
