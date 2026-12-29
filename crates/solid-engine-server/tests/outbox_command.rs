//! The program and a directory that has a source, or had one. It has no relay: it only starts once the source is released. `--outbox --remove-marker`
//! then makes an ordinary directory again. An engine also refuses some modes of its process, as long as it serves sources.
mod outbox_common;
mod program_common;

use outbox_common::{ask, Site, ORDERS, SHARDS, SOURCE};
use program_common::{alone, content, finish, serve, stop};
use solid_engine_core::outbox::{Admission, Intent};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Engine;
use solid_engine_storage::outbox::{self, Phase};
use std::process::Command;

/// The program with the configuration of this directory, and these lines more.
fn program(site: &Site, more: &str) -> Command {
    let file = site.0.with_extension("toml");
    let toml = format!(
        "[engine]\nshards = {SHARDS}\n[server]\ntcp_addr = \"127.0.0.1:0\"\n\
         [storage]\ndurability = \"strict\"\ndata_dir = \"{}\"\n{more}",
        site.0.display()
    );
    std::fs::write(&file, toml).unwrap();
    let mut program = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
    program.arg("--config").arg(file);
    program
}

fn push(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: ORDERS.legacy_id().unwrap(),
        priority: 0,
        max_attempts: 0,
        delay_ms: 0,
        partition_key: vec![],
        payload: vec![],
    }
}

/// An engine that serves the source writes its row in its shard, held, and does this with it. The source is then given back.
fn release_after(site: &Site, id: u128, end: impl FnOnce(&Engine, usize)) {
    let engine = site.start(|_| {});
    let attached = &engine.sources()[0];
    let intent = Intent {
        batch: attached.source.next_batch(),
        job_id: id,
        channel: ORDERS,
        partition: None,
        priority: 0,
        max_attempts: 0,
        payload: vec![],
        again: false,
    };
    let (shard, _) = engine.place(ORDERS, b"", id);
    let held = ask(&engine, shard, move |s, now| s.admit_held(intent, now));
    assert_eq!(held, Ok(Admission::Held));
    end(&engine, shard);
    let released = attached
        .file()
        .write(engine.synced(), |s| s.phase = Phase::Released);
    released.unwrap();
    engine.shutdown();
}

/// Runs the program with these arguments: it says why it refuses, and changes nothing.
fn refused(site: &Site, arguments: &[&str], more: &str, why: &str) {
    let before = content(&site.0);
    let (code, text) = finish(program(site, more).args(arguments));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains(why), "{why}: {text}");
    assert!(content(&site.0) == before, "{why}");
}

const REMOVE: [&str; 2] = ["--outbox", "--remove-marker"];

fn confirmed(dir: &str) -> [&str; 4] {
    [REMOVE[0], REMOVE[1], "--confirm", dir]
}

#[test]
fn an_attached_source_keeps_its_directory_closed_until_the_end_of_its_marker() {
    let _alone = alone();
    let site = Site::new("command");
    let engine = Engine::start(site.config()).unwrap();
    engine.push(push(1)).unwrap();
    engine.shutdown();
    let meta = site.0.join("META");
    let ordinary = std::fs::read(&meta).unwrap();
    site.attach();
    let dir = site.0.to_str().unwrap();
    let name = outbox::name(SOURCE);
    let attached = format!("the source {name} is not released");
    refused(&site, &[], "", &attached);
    refused(&site, &REMOVE, "", &attached);
    refused(&site, &confirmed(dir), "", &attached);

    release_after(&site, 2, |engine, shard| {
        let release = move |s: &mut shard::Shard, now| s.release_held(2, 0, 1, now);
        assert_eq!(ask(engine, shard, release), Ok(true));
    });
    let request = |addr: &str, request: Request| {
        let mut client = Client::connect_tcp(addr).unwrap();
        client.call(&request).unwrap()
    };
    let (server, addr, _) = serve(&mut program(&site, ""));
    let pushed = request(&addr, Request::PushJob(push(3)));
    assert!(matches!(pushed, Response::Push(_)), "{pushed:?}");
    let (code, text) = finish(program(&site, "").args(confirmed(dir)));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("is locked by another process"), "{text}");
    stop(server);

    let copy = site.0.join(outbox::DIR).join(outbox::COPY);
    std::fs::write(&copy, "").unwrap();
    refused(&site, &confirmed(dir), "", "this directory is a copy");
    std::fs::remove_file(copy).unwrap();
    let other = "the data directory of this configuration is";
    refused(&site, &confirmed("elsewhere"), "", other);

    let before = content(&site.0);
    let (code, text) = finish(program(&site, "").args(REMOVE));
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains(&format!("source {name}: released")), "{text}");
    assert!(text.contains("Nothing has been changed"), "{text}");
    assert!(content(&site.0) == before);
    assert_ne!(std::fs::read(&meta).unwrap(), ordinary);

    let (code, text) = finish(program(&site, "").args(confirmed(dir)));
    assert_eq!(code, Some(0), "{text}");
    assert_eq!(std::fs::read(&meta).unwrap(), ordinary);
    for file in [outbox::ENGINE, &name] {
        assert!(site.0.join(outbox::DIR).join(file).exists());
    }
    refused(&site, &confirmed(dir), "", "META has no marker to remove");
    let (server, addr, _) = serve(&mut program(&site, ""));
    for id in 1..=3 {
        let job = request(&addr, Request::GetJob { job_id: id });
        assert!(matches!(job, Response::Job(_)), "{id}: {job:?}");
    }
    stop(server);
    std::fs::remove_file(site.0.with_extension("toml")).unwrap();
}

/// No command leaves such a directory: without the marker, the job would be an ordinary one whose date never comes.
#[test]
fn a_held_job_keeps_the_marker() {
    let _alone = alone();
    let site = Site::attached("command-held");
    release_after(&site, 2, |_, _| {});
    let source = outbox::name(SOURCE);
    let why = format!("the job 0x2 of the source {source} is held");
    refused(&site, &confirmed(site.0.to_str().unwrap()), "", &why);
    std::fs::remove_file(site.0.with_extension("toml")).unwrap();
}

#[test]
fn the_other_command_lines_are_refused() {
    let _alone = alone();
    let site = Site::attached("command-line");
    let together = "--outbox, --remove-marker and --confirm go together";
    refused(&site, &["--outbox"], "", together);
    refused(&site, &["--remove-marker"], "", together);
    refused(&site, &["--confirm", "x"], "", together);
    refused(&site, &["--outbox", "--confirm", "x"], "", together);
    let both = [REMOVE[0], REMOVE[1], "--activate-partitions"];
    refused(&site, &both, "", together);
    let missing = "--confirm requires the value of storage.data_dir";
    refused(&site, &[REMOVE[0], REMOVE[1], "--confirm"], "", missing);
    let copy = [REMOVE[0], REMOVE[1], "--copy", "x"];
    refused(&site, &copy, "", "only for --activate-partitions");
    std::fs::remove_file(site.0.with_extension("toml")).unwrap();
}

/// The modes come from the environment, so this test starts its own program again with each of them.
#[test]
fn the_modes_that_an_admission_would_not_cover_are_refused() {
    let _alone = alone();
    const DIRECTORY: &str = "OUTBOX_MODES_DIRECTORY";
    if let Some(dir) = std::env::var_os(DIRECTORY) {
        let site = std::mem::ManuallyDrop::new(Site(dir.into()));
        let start = Engine::start_with_sources(site.config(), |_| Ok(vec![SOURCE]));
        println!("answer: {:?}", start.map(|e| e.shutdown()));
        return;
    }
    let site = Site::attached("modes");
    let answer = |mode: &[(&str, &str)]| {
        let mut again = Command::new(std::env::current_exe().unwrap());
        again.args(["--exact", "--nocapture"]);
        again.arg("the_modes_that_an_admission_would_not_cover_are_refused");
        again.env(DIRECTORY, &site.0).envs(mode.iter().copied());
        let text = String::from_utf8(again.output().unwrap().stdout).unwrap();
        let (_, answer) = text.split_once("answer: ").expect(&text);
        answer.lines().next().unwrap().to_string()
    };
    assert_eq!(answer(&[]), "Ok(())");
    let reactors = ("SOLID_ENGINE_REACTORS", "1");
    let mut modes = vec![vec![("SOLID_ENGINE_WAL_CAPACITY_BYTES", "1073741824")]];
    // The two others exist on Linux only, with reactors; elsewhere, the variables have no effect.
    if cfg!(target_os = "linux") {
        assert_eq!(answer(&[reactors]), "Ok(())");
        modes.extend([
            vec![("SOLID_ENGINE_SPSC", "1"), reactors],
            vec![("SOLID_ENGINE_REACTOR_DIRECT", "1"), reactors],
        ]);
    }
    for mode in modes {
        let refused = format!(
            "Err(\"{} is refused: the engine serves sources\")",
            mode[0].0
        );
        assert_eq!(answer(&mode), refused);
    }
}

/// Without any relay, the program does not start with a section that it would ignore.
#[cfg(not(feature = "outbox-postgres"))]
#[test]
fn a_section_that_needs_a_relay_is_refused() {
    let _alone = alone();
    let site = Site::attached("command-section");
    let section = "[outbox]\ncheckpoint_ms = 1000\n";
    refused(&site, &[], section, "this server cannot read any source");
    std::fs::remove_file(site.0.with_extension("toml")).unwrap();
}
