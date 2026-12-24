//! A data directory written by a released engine is opened by the present one, and every job is found in its exact state.
//!
//! `fixtures/v1.2.1` was written by the binary of the tag v1.2.1, driven by `write_fixture`, then killed: snapshots, journals that
//! continue after them, jobs in every state, and reservations still held.
use solid_engine_core::config::{Config, Durability};
use solid_engine_core::{ClaimedJob, ErrorCode, JobState, NackKind, PushRequest, Reservation};
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use solid_engine_server::Engine;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const SHARDS: usize = 2;
/// Scheduled jobs stay scheduled, and the traces of finished jobs stay present.
const CENTURY_MS: u64 = 100 * 365 * 24 * 3_600_000;

const ACKED: [u128; 4] = [1, 2, 3, 4];
const DEAD: u128 = 5;
const RETRIED: u128 = 6;
const HELD: [u128; 2] = [7, 8];
const CANCELLED: u128 = 9;
const SCHEDULED: u128 = 10;
const JOBS: u128 = 60;

/// Each of the first ten jobs has its own channel, so that a claim designates it.
fn job(id: u128) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: if id <= 10 { id as u16 } else { 100 },
        priority: (id % 4) as u8,
        max_attempts: 3,
        delay_ms: if id == SCHEDULED { CENTURY_MS } else { 0 },
        partition_key: if id.is_multiple_of(3) {
            vec![id as u8; 4]
        } else {
            vec![]
        },
        payload: vec![id as u8; (id * 7 % 100) as usize],
    }
}

/// State and attempts after the recovery: the reservations of the killed engine are void, their attempt is kept.
fn expected(id: u128) -> (JobState, u32) {
    match id {
        1..=4 => (JobState::Completed, 1),
        DEAD => (JobState::Dead, 1),
        RETRIED => (JobState::Scheduled, 1),
        7 | 8 => (JobState::Ready, 1),
        CANCELLED => (JobState::Cancelled, 0),
        SCHEDULED => (JobState::Scheduled, 0),
        _ => (JobState::Ready, 0),
    }
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("se-release-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn fixture(release: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(release)
}

fn assert_opened(release: &str) {
    let fixture = fixture(release);
    for shard in 0..SHARDS {
        let names: Vec<String> = fs::read_dir(fixture.join(format!("shard-{shard}")))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        for suffix in [".snap", ".log"] {
            assert!(names.iter().any(|n| n.ends_with(suffix)), "{names:?}");
        }
    }
    let dir = temp_dir(release);
    copy_dir(&fixture, &dir);
    let mut cfg = Config::default();
    cfg.engine.shards = SHARDS;
    cfg.storage.durability = Durability::Strict;
    cfg.storage.data_dir = Some(dir.to_string_lossy().into());
    cfg.jobs.completed_retention_ms = CENTURY_MS;
    cfg.jobs.dead_retention_ms = CENTURY_MS;

    // The second opening reads what the first one has written after the inherited files.
    for opening in 1..=2 {
        let engine = Engine::start(cfg.clone()).unwrap();
        for id in 1..=JOBS {
            let (job, found) = (job(id), engine.get(id).unwrap());
            assert_eq!(
                (found.state, found.attempts),
                expected(id),
                "job {id}, opening {opening}"
            );
            assert_eq!(
                (found.channel_id, found.priority, found.max_attempts),
                (job.channel_id, job.priority, job.max_attempts)
            );
            assert_eq!(found.payload_length as usize, job.payload.len());
        }
        assert_eq!(engine.get(JOBS + 1).unwrap_err().code, ErrorCode::NotFound);
        engine.shutdown();
    }

    let engine = Engine::start(cfg).unwrap();
    for line in fs::read_to_string(dir.join("reservations"))
        .unwrap()
        .lines()
    {
        let mut fields = line.split(' ');
        let mut field = || fields.next().unwrap();
        let held = Reservation {
            job_id: field().parse().unwrap(),
            reservation_id: field().parse().unwrap(),
            fencing_token: field().parse().unwrap(),
        };
        assert_eq!(
            engine.ack(held).unwrap_err().code,
            ErrorCode::StaleReservation
        );
        let again = engine
            .try_claim(held.job_id as u16, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(again.payload[..], job(held.job_id).payload[..]);
        assert_eq!(again.attempts, 2);
        assert!(again.fencing_token > held.fencing_token);
    }
    engine.shutdown();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn directory_of_v1_2_1_is_opened_with_every_job_in_its_exact_state() {
    assert_opened("v1.2.1");
}

/// Writes `fixtures/<FIXTURE>` with the released binary `SOLID_ENGINE_BIN`.
#[test]
#[ignore = "writes a reference directory with the binary of a release"]
fn write_fixture() {
    let binary = std::env::var("SOLID_ENGINE_BIN").expect("SOLID_ENGINE_BIN");
    let target = fixture(&std::env::var("FIXTURE").expect("FIXTURE"));
    let dir = temp_dir("write");
    let (socket, data) = (dir.join("e.sock"), dir.join("data"));
    fs::write(
        dir.join("engine.toml"),
        format!(
            "[engine]\nshards = {SHARDS}\n\n[server]\ntcp_addr = \"127.0.0.1:0\"\nunix_socket = \"{}\"\n\n\
             [storage]\ndurability = \"strict\"\ndata_dir = \"{}\"\nsnapshot_every_records = 20\n\n\
             [jobs]\ncompleted_retention_ms = {CENTURY_MS}\ndead_retention_ms = {CENTURY_MS}\n",
            socket.display(),
            data.display(),
        ),
    )
    .unwrap();
    let mut engine = Command::new(binary)
        .arg("--config")
        .arg(dir.join("engine.toml"))
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut client = loop {
        match Client::connect_unix(&socket) {
            Ok(client) => break client,
            Err(e) => assert!(Instant::now() < deadline, "{e}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut call = |request: Request| match client.call(&request).unwrap() {
        Response::Error(e) => panic!("{request:?}: {e:?}"),
        response => response,
    };
    let claim = |call: &mut dyn FnMut(Request) -> Response, id: u128| -> ClaimedJob {
        let Response::Claim(Some(claimed)) = call(Request::ClaimNextJob {
            channel_id: id as u16,
            lease_ms: 3_600_000,
            wait_ms: 0,
        }) else {
            panic!("job {id} not claimed")
        };
        assert_eq!(claimed.job_id, id);
        claimed
    };
    let reservation = |claimed: &ClaimedJob| Reservation {
        job_id: claimed.job_id,
        reservation_id: claimed.reservation_id,
        fencing_token: claimed.fencing_token,
    };

    for id in 1..=JOBS {
        call(Request::PushJob(job(id)));
    }
    for id in ACKED {
        let claimed = claim(&mut call, id);
        call(Request::AckJob(reservation(&claimed)));
    }
    let claimed = claim(&mut call, DEAD);
    call(Request::NackJob {
        reservation: reservation(&claimed),
        kind: NackKind::Fail,
    });
    let claimed = claim(&mut call, RETRIED);
    let delay_ms = Some(CENTURY_MS);
    call(Request::NackJob {
        reservation: reservation(&claimed),
        kind: NackKind::Retry { delay_ms },
    });
    let held: String = HELD
        .map(|id| {
            let r = reservation(&claim(&mut call, id));
            format!("{} {} {}\n", r.job_id, r.reservation_id, r.fencing_token)
        })
        .concat();
    call(Request::CancelJob { job_id: CANCELLED });
    engine.kill().unwrap();
    engine.wait().unwrap();

    let _ = fs::remove_dir_all(&target);
    copy_dir(&data, &target);
    let _ = fs::remove_file(target.join("LOCK"));
    fs::write(target.join("reservations"), held).unwrap();
    let _ = fs::remove_dir_all(&dir);
}
