//! What happens to a source between two engines, or after a restore, for the databases without more details of their own.
use crate::outbox_databases::*;

/// Its owner gives the source to a second engine, then back to the first one, whose file says less than the source now.
pub fn a_source_goes_to_another_engine_and_comes_back<S: Source>() {
    let site = S::attached("moves");
    let second = "second";
    site.start(&mut site.program(second, "")).stop();
    let source = site.control("source_id");
    let confirmed = |directory: &str, action: &str| {
        let (code, text) = site.command(directory, &[action, "--confirm", &source]);
        assert_eq!(code, Some(0), "{text}");
    };
    let moves = [(ENGINE, second), (second, ENGINE), (ENGINE, second)];
    for (round, (own, next)) in moves.into_iter().enumerate() {
        let (from, to) = (round * 20 + 1, round * 20 + 20);
        site.insert_numbers(from, to);
        let server = site.start(&mut site.program(own, S::ORDERS));
        assert_eq!(server.runs(&site), numbers(from, to));
        server.stop();
        let owner = format!("it belongs to the engine {}", site.control("engine_id"));
        site.refused(next, &["--attach"], &owner);
        confirmed(own, "--release");
        confirmed(next, "--attach");
    }
}

/// The source does not have the state that its engine knows. Neither a relay nor an ordinary command goes on.
pub fn a_side_that_was_restored_is_refused<S: Source>(random: &str) {
    let site = S::attached("restored");
    let server = site.serve();
    site.insert_numbers(1, 1);
    assert_eq!(server.runs(&site), numbers(1, 1));
    server.stop();
    let control = format!("{}_source", S::TABLE);
    let already = "it is already attached to this engine";
    let declared = "a restore was declared in the source";
    let link = "its link is not one of this engine, or not at its place";
    let elsewhere = "it belongs to the engine 00000000-0000-0000-0000-000000000001";
    for (change, attach, release) in [
        (&format!("link = {random}")[..], already, link),
        ("marks = marks + 1", already, link),
        (
            "last_count = 2",
            already,
            "its last mark had 2 rows, and 1 are left",
        ),
        ("state = 3", declared, declared),
        (
            "engine_id = x'00000000000000000000000000000001'",
            elsewhere,
            elsewhere,
        ),
        (
            "state = 2, engine_id = NULL",
            "the source was restored",
            "it is not attached to any engine",
        ),
    ] {
        site.sql(&format!(
            "CREATE TABLE saved AS SELECT * FROM {control}; UPDATE {control} SET {change}"
        ));
        site.refused(ENGINE, &["--attach"], attach);
        site.refused(ENGINE, &["--release"], release);
        assert!(site.says(&[]).contains(release), "{change}");
        let back = format!("DELETE FROM {control}; INSERT INTO {control} SELECT * FROM saved");
        site.sql(&format!("{back}; DROP TABLE saved"));
    }
    site.confirmed("--release");
}

/// Its owner gives a source back once all its jobs have ended.
pub fn a_release_waits_for_the_end_of_the_jobs<S: Source>() {
    let site = S::attached("jobs");
    let server = site.serve_until_quiet(S::ORDERS);
    site.hold_the_next_row(server, 1, drop);
    let why = "its channels still have jobs in this engine, held: 1, not ended: 0";
    site.refused(ENGINE, &["--release"], why);
    // The next marks are far away: the row does not say that its worker gives the job up.
    let slow = S::ORDERS.replace("checkpoint_ms = 100", "checkpoint_ms = 60000");
    site.serve_until_quiet(&slow).stop();
    site.refused(ENGINE, &["--release"], "held: 0, not ended: 1");
    let server = site.serve_until_quiet(&slow);
    let mut client = server.client();
    let job = claim(&mut client, MAILS, 40_000).unwrap();
    give_up(&mut client, &job);
    server.stop();
    assert_eq!(site.states(), "1");
    site.confirmed("--release");
    assert_eq!(site.states(), "6");
    assert_eq!(site.control("finished = marks"), "1");
}
