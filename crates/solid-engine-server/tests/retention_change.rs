//! SE-REPLAY-01 with the real program: identifiers used again after the purge of their first job, then a `SIGKILL`, then starts with other
//! retentions. Every start must succeed, and every confirmed job must be given once.
use solid_engine_core::{JobState, NackKind, PushRequest, Reservation};
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{Request, Response};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CHANNEL: u16 = 7;
/// Identifiers of the jobs: a third of them completes, a third dies, the others are cancelled.
const IDS: std::ops::Range<u128> = 1..61;

/// The program, killed as soon as it is no longer used.
struct Server(Child, Client<TcpStream>);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Server {
    fn start(dir: &Path, retention_ms: u64) -> Self {
        let toml = format!(
            "[engine]\nshards = 2\n[server]\ntcp_addr = \"127.0.0.1:0\"\n\
             [storage]\ndurability = \"strict\"\ndata_dir = \"{}\"\n\
             [jobs]\ncompleted_retention_ms = {retention_ms}\ndead_retention_ms = {retention_ms}\n",
            dir.join("data").display()
        );
        let config = dir.join("engine.toml");
        std::fs::write(&config, toml).unwrap();
        let mut program = Command::new(env!("CARGO_BIN_EXE_solid-engine-server"));
        let program = program.arg("--config").arg(config).stderr(Stdio::piped());
        let mut child = program.spawn().unwrap();
        let mut printed = Vec::new();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let addr = lines.by_ref().map_while(Result::ok).find_map(|line| {
            let addr = line.strip_prefix("solid-engine listening on tcp://");
            let addr = addr.map(String::from);
            printed.push(line);
            addr
        });
        let addr = addr.unwrap_or_else(|| {
            panic!("retention of {retention_ms} ms, start refused: {printed:?}")
        });
        // The pipe stays read: the server prints during its life.
        std::thread::spawn(move || lines.map_while(Result::ok).for_each(drop));
        Self(child, Client::new(TcpStream::connect(addr).unwrap()))
    }

    fn call(&mut self, request: Request) -> Response {
        self.1.call(&request).unwrap()
    }

    fn push(&mut self, id: u128, payload: &[u8]) {
        let request = PushRequest {
            job_id: id,
            channel_id: CHANNEL,
            priority: 0,
            max_attempts: 5,
            delay_ms: 0,
            partition_key: vec![],
            payload: payload.to_vec(),
        };
        let answer = self.call(Request::PushJob(request));
        assert!(
            matches!(answer, Response::Push(o) if !o.duplicate),
            "job {id}: {answer:?}"
        );
    }

    /// Every job that waits, with its payload.
    fn claim_all(&mut self) -> Vec<(Reservation, Vec<u8>)> {
        let mut found = Vec::new();
        loop {
            let claim = Request::ClaimBatch {
                channel_id: CHANNEL,
                lease_ms: 600_000,
                max: 100,
                wait_ms: 0,
            };
            let answer = self.call(claim);
            let Response::ClaimBatch(jobs) = answer else {
                panic!("{answer:?}")
            };
            if jobs.is_empty() {
                return found;
            }
            found.extend(jobs.into_iter().map(|j| {
                let reservation = Reservation {
                    job_id: j.job_id,
                    reservation_id: j.reservation_id,
                    fencing_token: j.fencing_token,
                };
                (reservation, j.payload.to_vec())
            }));
        }
    }

    /// Ends the jobs, each in its own way.
    fn end(&mut self, jobs: Vec<(Reservation, Vec<u8>)>) {
        for (reservation, _) in jobs {
            let nack = |kind| Request::NackJob { reservation, kind };
            let job_id = reservation.job_id;
            let answer = match job_id % 3 {
                0 => self.call(Request::AckJob(reservation)),
                1 => self.call(nack(NackKind::Fail)),
                // A claimed job cannot be cancelled: it is given back first.
                _ => {
                    self.call(nack(NackKind::Retry { delay_ms: Some(0) }));
                    self.call(Request::CancelJob { job_id })
                }
            };
            assert!(
                matches!(answer, Response::Ack | Response::Nack | Response::Cancel),
                "{answer:?}"
            );
        }
    }

    /// Waits until the trace of every job is purged.
    fn wait_for_the_purges(&mut self) {
        let end = Instant::now() + Duration::from_secs(60);
        for job_id in IDS {
            while let Response::Job(job) = self.call(Request::GetJob { job_id }) {
                assert!(Instant::now() < end, "never purged: {job:?}");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_killed_server_starts_with_any_retention_after_identifiers_are_used_again() {
    let name = format!("se-retention-server-{}", std::process::id());
    let dir = Dir(std::env::temp_dir().join(name));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();

    let mut server = Server::start(&dir.0, 1);
    IDS.for_each(|id| server.push(id, b"first"));
    let first = server.claim_all();
    assert_eq!(first.len(), IDS.count());
    server.end(first);
    server.wait_for_the_purges();
    IDS.for_each(|id| server.push(id, b"second"));
    drop(server);

    // Longer, shorter, then the one that a server has by default for dead jobs.
    for retention_ms in [3_600_000, 0, 7 * 86_400_000] {
        let mut server = Server::start(&dir.0, retention_ms);
        for job_id in IDS {
            let answer = server.call(Request::GetJob { job_id });
            assert!(
                matches!(&answer, Response::Job(j) if j.state == JobState::Ready && j.payload_length == 6),
                "{answer:?}"
            );
        }
    }
    let mut server = Server::start(&dir.0, 3_600_000);
    let second = server.claim_all();
    assert!(second.iter().all(|(_, payload)| payload == b"second"));
    let given: BTreeSet<u128> = second.iter().map(|(r, _)| r.job_id).collect();
    assert_eq!((given.len(), second.len()), (IDS.count(), IDS.count()));
    server.end(second);
    drop(server);

    // They are finished for every later start too.
    for retention_ms in [7 * 86_400_000, 3_600_000] {
        let left = Server::start(&dir.0, retention_ms).claim_all();
        assert!(left.is_empty());
    }
}
