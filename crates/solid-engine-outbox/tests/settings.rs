//! Section `[outbox]` of the configuration.

use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_outbox::settings::{Place, Settings};
use std::collections::BTreeMap;
use std::time::Duration;

const ORDERS: &str = r#"
[[outbox.sources]]
name = "orders"
kind = "postgresql"
url_env = "ORDERS_URL"
channels = { mails = 7, bills = 8 }
"#;

#[test]
fn a_source_has_reasonable_values_unless_the_file_has_others() {
    let channels = |all: &[(&str, u16)]| -> BTreeMap<String, ChannelRef> {
        let channel = |(name, id): &(&str, u16)| (name.to_string(), ChannelRef::legacy(*id));
        all.iter().map(channel).collect()
    };
    let orders = Settings {
        name: "orders".into(),
        place: Place::PostgreSql {
            url_env: "ORDERS_URL".into(),
            tls_ca: None,
            schema: "public".into(),
        },
        channels: channels(&[("mails", 7), ("bills", 8)]),
        batch: 200,
        poll_ms: 100,
        checkpoint_ms: 10_000,
        look_ahead_ms: 60_000,
        keep_delivered: None,
    };
    assert_eq!(Settings::read(ORDERS), Ok(vec![orders.clone()]));
    // In the order of their numbers, not of their names.
    assert_eq!(orders.channels(), [7, 8].map(ChannelRef::legacy));

    let two = format!(
        r#"
        [engine]
        shards = 2
        [outbox]
        checkpoint_ms = 100
        look_ahead_ms = 0
        {ORDERS}
        [[outbox.sources]]
        name = "2_stock-FR"
        kind = "postgresql"
        url_env = "STOCK_URL"
        tls_ca = "/etc/ssl/stock.pem"
        schema = "Stock é"
        channels = {{ "" = 0 }}
        batch = 1000
        poll_ms = 1
        keep_delivered = "30d"
        restore_horizon = "720h"
        "#
    );
    let both = |settings| Settings {
        checkpoint_ms: 100,
        look_ahead_ms: 0,
        ..settings
    };
    let stock = Settings {
        name: "2_stock-FR".into(),
        place: Place::PostgreSql {
            url_env: "STOCK_URL".into(),
            tls_ca: Some("/etc/ssl/stock.pem".into()),
            schema: "Stock é".into(),
        },
        channels: channels(&[("", 0)]),
        batch: 1000,
        poll_ms: 1,
        keep_delivered: Some(Duration::from_secs(30 * 24 * 3600)),
        ..orders.clone()
    };
    assert_eq!(Settings::read(&two), Ok(vec![both(orders), both(stock)]));
}

#[test]
fn a_file_has_its_own_settings() {
    let shop = r#"
        [[outbox.sources]]
        name = "shop"
        kind = "sqlite"
        path = "/var/lib/shop/production.sqlite3"
        channels = { mails = 7 }
    "#;
    let read = Settings::read(shop).unwrap().remove(0);
    let path = "/var/lib/shop/production.sqlite3".into();
    assert_eq!((read.place, read.batch), (Place::Sqlite(path), 200));
    let with = |line: &str| format!("{shop}\n{line}");
    for (text, why) in [
        (shop.replace("path =", "#"), "missing field `path`"),
        (shop.replace("/var", "var"), "path must be absolute"),
        (with("url_env = \"A\""), "are not for sqlite"),
        (with("schema = \"a\""), "are not for sqlite"),
        (with("tls_ca = \"/a\""), "are not for sqlite"),
        (format!("{ORDERS}path = \"/a\""), "path is only for sqlite"),
    ] {
        let e = Settings::read(&text).expect_err(&text);
        assert!(e.contains(why), "{why}: {e}");
    }
}

#[test]
fn a_database_of_mariadb_has_no_schema() {
    let shop = ORDERS.replace("postgresql", "mariadb");
    let with = |line: &str| format!("{shop}{line}");
    for (text, tls_ca) in [
        (shop.clone(), None),
        (with("tls_ca = \"/a.pem\""), Some("/a.pem".into())),
    ] {
        let url_env = "ORDERS_URL".into();
        let read = Settings::read(&text).unwrap().remove(0);
        assert_eq!(read.place, Place::MariaDb { url_env, tls_ca });
    }
    for (text, why) in [
        (shop.replace("url_env", "#"), "missing field `url_env`"),
        (with("schema = \"a\""), "schema is only for postgresql"),
        (with("path = \"/a\""), "path is only for sqlite"),
    ] {
        let e = Settings::read(&text).expect_err(&text);
        assert!(e.contains(why), "{why}: {e}");
    }
}

#[test]
fn no_section_means_no_source() {
    assert_eq!(Settings::read(""), Ok(vec![]));
    assert_eq!(Settings::read("[engine]\nshards = 2"), Ok(vec![]));
}

/// A setting that nobody understands would otherwise be ignored in silence.
#[test]
fn what_is_not_understood_is_refused() {
    let with = |line: &str| format!("{ORDERS}{line}\n");
    let without = |line: &str| ORDERS.replace(line, "");
    let before = |lines: &str| format!("[outbox]\n{lines}\n{ORDERS}");
    let again = |change: &str, with: &str| format!("{ORDERS}{}", ORDERS.replace(change, with));
    let refused = [
        ("[outbox]".into(), "missing field `sources`"),
        ("[outbox]\nsources = []".into(), "no source"),
        ("[outbox".into(), "TOML parse error"),
        (
            before("checkpoint_ms = 99"),
            "checkpoint_ms must be in 100..=3600000",
        ),
        (
            before("checkpoint_ms = 3600001"),
            "checkpoint_ms must be in",
        ),
        (
            before("look_ahead_ms = 86400001"),
            "look_ahead_ms must be in 0..=86400000",
        ),
        (before("look_ahead = 5"), "unknown field `look_ahead`"),
        (with("batch = 0"), r#""orders": batch must be in 1..=1000"#),
        (with("batch = 1001"), "batch must be in"),
        (with("poll_ms = 0"), "poll_ms must be in 1..=10000"),
        (with("poll_ms = 10001"), "poll_ms must be in"),
        (with("poll_ms = -1"), "invalid value"),
        (with("url = \"postgres://secret\""), "unknown field `url`"),
        (with("keep_delivered = \"7d\""), "go together"),
        (with("restore_horizon = \"7d\""), "go together"),
        (
            with("keep_delivered = \"167h\"\nrestore_horizon = \"7d\""),
            r#"keep_delivered = "167h" is shorter than restore_horizon = "7d""#,
        ),
        (
            without("url_env = \"ORDERS_URL\""),
            "missing field `url_env`",
        ),
        (without("name = \"orders\""), "missing field `name`"),
        (without("kind = \"postgresql\""), "missing field `kind`"),
        (
            ORDERS.replace("postgresql", "mysql"),
            "unknown variant `mysql`",
        ),
        (ORDERS.replace("mails = 7, bills = 8", ""), "no channel"),
        (ORDERS.replace("= 8", "= 65536"), "invalid value"),
        (ORDERS.replace("= 8", "= 7"), "the channel 7 is given twice"),
        (again("orders", "stock"), "the channel 8 is given twice"),
        (again("= 7, bills = 8", "= 9"), "two sources have this name"),
    ];
    for (text, why) in refused {
        let e = Settings::read(&text).expect_err(&text);
        assert!(e.contains(why), "{why}: {e}");
    }
    let both = |keep: &str, horizon: &str| {
        let lines = format!("keep_delivered = {keep:?}\nrestore_horizon = {horizon:?}");
        Settings::read(&with(&lines)).map(|all| all[0].keep_delivered)
    };
    for (keep, horizon, seconds) in [
        ("90s", "1m", 90),
        ("2m", "120s", 120),
        ("2h", "120m", 7200),
        ("0s", "0d", 0),
        ("65535d", "1d", 65_535 * 86_400),
    ] {
        assert_eq!(both(keep, horizon), Ok(Some(Duration::from_secs(seconds))));
    }
    for time in ["7", "d", "", "-1d", "+1w", "1.5h", " 1d", "1 d", "65536s"] {
        for e in [both(time, "0s"), both("1d", time)] {
            let e = e.expect_err(time);
            let why =
                format!("{time:?}: a time is a number up to 65535 and its unit: s, m, h or d");
            assert!(e.contains(&why), "{e}");
        }
    }
    // The names are arguments of the commands.
    for name in ["", "a b", "--attach", "-", "é", "a/b", "a\\n"] {
        let e = Settings::read(&ORDERS.replace("\"orders\"", &format!("\"{name}\"")));
        let e = e.expect_err(name);
        assert!(e.contains("a name has letters, digits, - and _"), "{e}");
    }
}
