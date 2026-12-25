//! C1 complement: targeted witnesses (observation only; each fact is printed `C1C <witness> <key>=<value>`).
//! File added in isolated copies; no modification of `src/`.

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{read_frame, Request, Response};
use solid_engine_server::Server;
use std::net::{SocketAddr, TcpStream};
use std::os::unix::io::FromRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type C = Client<TcpStream>;

fn out(w: &str, k: &str, v: impl std::fmt::Debug) {
    println!("C1C {w} {k}={v:?}");
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("c1c-{tag}-{}-{}", std::process::id(), now_ms()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn cfg(d: &Path, mode: Durability, shards: usize) -> Config {
    let mut c = Config::default();
    c.server.tcp_addr = Some("127.0.0.1:0".into());
    c.engine.shards = shards;
    c.storage.durability = mode;
    if mode != Durability::Memory {
        c.storage.data_dir = Some(d.join("data").to_string_lossy().into());
    }
    c
}

fn conn(s: &Server) -> C {
    Client::connect_tcp(s.tcp_addr().unwrap()).unwrap()
}

fn conn_addr(a: SocketAddr) -> C {
    Client::connect_tcp(a).unwrap()
}

fn call(c: &mut C, r: Request) -> Response {
    c.call(&r).unwrap_or_else(|e| panic!("transport: {e:?}"))
}

fn pr(id: u128, ch: u16, part: &[u8], payload: &[u8]) -> PushRequest {
    PushRequest {
        job_id: id,
        channel_id: ch,
        priority: 0,
        max_attempts: 5,
        delay_ms: 0,
        partition_key: part.to_vec(),
        payload: payload.to_vec(),
    }
}

fn push(c: &mut C, p: PushRequest) -> String {
    match c.call(&Request::PushJob(p)) {
        Ok(Response::Push(o)) => format!("id={:#x} dup={}", o.job_id, o.duplicate),
        Ok(Response::Error(e)) => format!("ERR {:?} [{}]", e.code, e.message),
        Ok(r) => format!("?{r:?}"),
        Err(e) => format!("TRANSPORT {e:?}"),
    }
}

fn view(c: &mut C, id: u128) -> String {
    match c.call(&Request::GetJob { job_id: id }) {
        Ok(Response::Job(v)) => format!(
            "state={:?} ch={} att={} fence={}",
            v.state, v.channel_id, v.attempts, v.fencing_token
        ),
        Ok(Response::Error(e)) => format!("ERR {:?} [{}]", e.code, e.message),
        Ok(r) => format!("?{r:?}"),
        Err(e) => format!("TRANSPORT {e:?}"),
    }
}

fn stats(c: &mut C) -> String {
    match c.call(&Request::GetQueueStats { channel_id: None }) {
        Ok(Response::Stats(s)) => format!(
            "ready={} claimed={} completed={} dead={} cancelled={} pushed={} claims={} acks={} nacks={} lease_exp={}",
            s.ready, s.claimed, s.completed, s.dead, s.cancelled, s.pushed, s.claims, s.acks, s.nacks, s.lease_expirations
        ),
        Ok(Response::Error(e)) => format!("ERR {:?} [{}]", e.code, e.message),
        Ok(r) => format!("?{r:?}"),
        Err(e) => format!("TRANSPORT {e:?}"),
    }
}

fn claim(c: &mut C, ch: u16, lease: u32) -> Option<ClaimedJob> {
    match call(
        c,
        Request::ClaimNextJob {
            channel_id: ch,
            lease_ms: lease,
            wait_ms: 0,
        },
    ) {
        Response::Claim(j) => j,
        r => panic!("{r:?}"),
    }
}

fn res(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

fn show(r: std::result::Result<Response, solid_engine_protocol::ProtocolError>) -> String {
    match r {
        Ok(Response::Ack) => "OK(Ack)".into(),
        Ok(Response::ExtendLease { lease_deadline }) => {
            format!("OK(Extend deadline={lease_deadline})")
        }
        Ok(Response::Error(e)) => format!("ERR {:?}", e.code),
        Ok(r) => format!("OK?{r:?}"),
        Err(e) => format!("TRANSPORT {e:?}"),
    }
}

fn rss_kb() -> u64 {
    if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
        for l in s.lines() {
            if let Some(r) = l.strip_prefix("VmRSS:") {
                return r.trim().trim_end_matches("kB").trim().parse().unwrap_or(0);
            }
        }
    }
    0
}

fn env_tag() -> String {
    format!(
        "os={} direct={} reactors={}",
        std::env::consts::OS,
        std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok(),
        std::env::var("SOLID_ENGINE_REACTORS").unwrap_or_default()
    )
}

/// Kernel send/receive queue (tx:rx) of each end of a local connection, read from /proc/net/tcp.
fn queues(client_port: u16) -> String {
    let mut v = vec![];
    for f in ["/proc/net/tcp", "/proc/net/tcp6"] {
        if let Ok(s) = std::fs::read_to_string(f) {
            for l in s.lines().skip(1) {
                let t: Vec<&str> = l.split_whitespace().collect();
                if t.len() < 5 {
                    continue;
                }
                let lp =
                    u16::from_str_radix(t[1].rsplit(':').next().unwrap_or("0"), 16).unwrap_or(0);
                let rp =
                    u16::from_str_radix(t[2].rsplit(':').next().unwrap_or("0"), 16).unwrap_or(0);
                if lp == client_port || rp == client_port {
                    let (tx, rx) = t[4].split_once(':').unwrap_or(("0", "0"));
                    let side = if lp == client_port {
                        "client"
                    } else {
                        "server"
                    };
                    v.push(format!(
                        "{side}:tx={}:rx={}",
                        u64::from_str_radix(tx, 16).unwrap_or(0),
                        u64::from_str_radix(rx, 16).unwrap_or(0)
                    ));
                }
            }
        }
    }
    v.join(" ")
}

/// TCP connection whose receive buffer is reduced BEFORE connect (minimal advertised window).
fn slow_conn(addr: SocketAddr, rcvbuf: i32) -> (TcpStream, i32) {
    let SocketAddr::V4(a) = addr else {
        panic!("ipv4 attendu")
    };
    // SAFETY: every address and size given to the system describes a live local variable; `sockaddr_in` accepts zeroes; the
    // descriptor has no other owner than the returned stream.
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
        assert!(fd >= 0);
        let r = libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &rcvbuf as *const i32 as *const libc::c_void,
            4,
        );
        assert_eq!(r, 0);
        let mut sa: libc::sockaddr_in = std::mem::zeroed();
        sa.sin_family = libc::AF_INET as _;
        sa.sin_port = a.port().to_be();
        sa.sin_addr.s_addr = u32::from_ne_bytes(a.ip().octets());
        let r = libc::connect(
            fd,
            &sa as *const libc::sockaddr_in as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as u32,
        );
        assert_eq!(r, 0, "connect");
        let mut eff: i32 = 0;
        let mut len: libc::socklen_t = 4;
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &mut eff as *mut i32 as *mut libc::c_void,
            &mut len,
        );
        (TcpStream::from_raw_fd(fd), eff)
    }
}

// ---------------------------------------------------------------------------------------------------------
// T-RES1-NE: old tuple replayed as NACK and EXTEND on a new connection, after restart.
#[test]
fn c1c_res1_nack_extend() {
    let w = "RES1NE";
    out(w, "env", env_tag());
    for (name, mode) in [
        ("memory", Durability::Memory),
        ("strict", Durability::Strict),
        ("balanced", Durability::Balanced),
    ] {
        for op in ["ack", "nack_retry", "nack_fail", "extend"] {
            let d = dir("res1ne");
            let s = Server::start(cfg(&d, mode, 1)).unwrap();
            let mut c = conn(&s);
            out(
                w,
                &format!("{name}.{op}.push1"),
                push(&mut c, pr(7, 1, b"", b"gen1")),
            );
            let t1 = claim(&mut c, 1, 60_000).unwrap();
            out(
                w,
                &format!("{name}.{op}.T1"),
                (t1.reservation_id, t1.fencing_token, t1.attempts),
            );
            drop(c);
            s.shutdown();
            let s = Server::start(cfg(&d, mode, 1)).unwrap();
            let mut c = conn(&s);
            out(
                w,
                &format!("{name}.{op}.after_restart.get7"),
                view(&mut c, 7),
            );
            out(
                w,
                &format!("{name}.{op}.push2"),
                push(&mut c, pr(7, 1, b"", b"gen2")),
            );
            let t2 = claim(&mut c, 1, 60_000);
            out(
                w,
                &format!("{name}.{op}.T2"),
                t2.as_ref().map(|t| {
                    (
                        t.reservation_id,
                        t.fencing_token,
                        t.attempts,
                        String::from_utf8_lossy(&t.payload).to_string(),
                    )
                }),
            );
            out(
                w,
                &format!("{name}.{op}.T1_equals_T2"),
                t2.as_ref().map(|t| {
                    (t.reservation_id, t.fencing_token) == (t1.reservation_id, t1.fencing_token)
                }),
            );
            let mut c2 = conn(&s);
            let r = res(&t1);
            let old = match op {
                "ack" => show(c2.call(&Request::AckJob(r))),
                "nack_retry" => show(c2.call(&Request::NackJob {
                    reservation: r,
                    kind: NackKind::Retry { delay_ms: Some(0) },
                })),
                "nack_fail" => show(c2.call(&Request::NackJob {
                    reservation: r,
                    kind: NackKind::Fail,
                })),
                _ => show(c2.call(&Request::ExtendLease {
                    reservation: r,
                    lease_ms: 120_000,
                })),
            };
            out(w, &format!("{name}.{op}.old_T1_result"), old);
            out(w, &format!("{name}.{op}.get7_after_old"), view(&mut c2, 7));
            if let Some(t2) = &t2 {
                out(
                    w,
                    &format!("{name}.{op}.new_T2_ack_after"),
                    show(c2.call(&Request::AckJob(res(t2)))),
                );
            }
            out(w, &format!("{name}.{op}.get7_end"), view(&mut c2, 7));
            drop(c);
            drop(c2);
            s.shutdown();
        }
    }
}

// ---------------------------------------------------------------------------------------------------------
// T-RES1-K9: ungraceful stop (SIGKILL of the child process) right after a Claim response.
fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn spawn_server(d: &Path, mode: &str, sync_ms: u64, port: u16) -> std::process::Child {
    let toml = format!(
        "[server]\ntcp_addr = \"127.0.0.1:{port}\"\n[engine]\nshards = 1\n[storage]\ndurability = \"{mode}\"\ndata_dir = \"{}\"\nsync_interval_ms = {sync_ms}\n",
        d.join("data").display()
    );
    let f = d.join("cfg.toml");
    std::fs::write(&f, toml).unwrap();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_solid-engine-server"))
        .args(["--config", f.to_str().unwrap()])
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let t0 = Instant::now();
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        if t0.elapsed() >= Duration::from_secs(10) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("serveur non démarré");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child
}

#[test]
fn c1c_res1_kill9() {
    let w = "RES1K9";
    out(w, "env", env_tag());
    for (cfgname, mode, sync_ms) in [
        ("strict", "strict", 10u64),
        ("balanced10", "balanced", 10),
        ("balanced1000", "balanced", 1000),
    ] {
        for op in ["ack", "nack_retry", "extend"] {
            let k = format!("{cfgname}.{op}");
            let d = dir("res1k9");
            let port = free_port();
            let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
            let mut child = spawn_server(&d, mode, sync_ms, port);
            let mut c = conn_addr(addr);
            out(
                w,
                &format!("{k}.push1"),
                push(&mut c, pr(7, 1, b"", b"gen1")),
            );
            // let the sync window pass: the Push must be durable before the Claim (precondition, not a fault)
            std::thread::sleep(Duration::from_millis(sync_ms * 2 + 300));
            let t1 = claim(&mut c, 1, 600_000).unwrap();
            let t_claim = Instant::now();
            child.kill().unwrap();
            let _ = child.wait();
            out(
                w,
                &format!("{k}.kill_after_claim_response_us"),
                t_claim.elapsed().as_micros(),
            );
            out(
                w,
                &format!("{k}.T1"),
                (t1.reservation_id, t1.fencing_token, t1.attempts),
            );
            drop(c);
            let mut child = spawn_server(&d, mode, sync_ms, port);
            let mut c = conn_addr(addr);
            let st = view(&mut c, 7);
            out(w, &format!("{k}.after_kill.get7"), &st);
            out(
                w,
                &format!("{k}.precondition_claim_record_lost"),
                st.contains("att=0"),
            );
            out(
                w,
                &format!("{k}.push2"),
                push(&mut c, pr(7, 1, b"", b"gen2")),
            );
            let t2 = claim(&mut c, 1, 600_000);
            out(
                w,
                &format!("{k}.T2"),
                t2.as_ref().map(|t| {
                    (
                        t.reservation_id,
                        t.fencing_token,
                        t.attempts,
                        String::from_utf8_lossy(&t.payload).to_string(),
                    )
                }),
            );
            let same = t2.as_ref().map(|t| {
                (t.reservation_id, t.fencing_token) == (t1.reservation_id, t1.fencing_token)
            });
            out(w, &format!("{k}.T1_equals_T2"), same);
            let mut c2 = conn_addr(addr);
            let r = res(&t1);
            let old = match op {
                "ack" => show(c2.call(&Request::AckJob(r))),
                "nack_retry" => show(c2.call(&Request::NackJob {
                    reservation: r,
                    kind: NackKind::Retry { delay_ms: Some(0) },
                })),
                _ => show(c2.call(&Request::ExtendLease {
                    reservation: r,
                    lease_ms: 120_000,
                })),
            };
            out(w, &format!("{k}.old_T1_result"), old);
            out(w, &format!("{k}.get7_after_old"), view(&mut c2, 7));
            drop(c);
            drop(c2);
            child.kill().unwrap();
            let _ = child.wait();
        }
    }
}

// ---------------------------------------------------------------------------------------------------------
// T-W9: real pressure on Conn.out (client with minimal SO_RCVBUF that does not read).
#[test]
fn c1c_w9_pressure() {
    let w = "W9";
    out(w, "env", env_tag());
    const N: usize = 500; // cap: 500 requests
    const SZ: usize = 100 * 1024; // 500 × 100 KiB ≈ 48.8 MiB < 60 MiB
    let d = dir("w9");
    let s = Server::start(cfg(&d, Durability::Memory, 1)).unwrap();
    let mut ctl = conn(&s);
    let payload = vec![0x5a_u8; SZ];
    for i in 0..N {
        let m = push(&mut ctl, pr(0x1000 + i as u128, 1, b"", &payload));
        assert!(m.contains("dup=false"), "{m}");
    }
    let rss0 = rss_kb();
    out(w, "rss_kb_before", rss0);
    out(w, "stats_before", stats(&mut ctl));
    let (sc, eff) = slow_conn(s.tcp_addr().unwrap(), 4096);
    sc.set_nodelay(true).unwrap();
    let port = sc.local_addr().unwrap().port();
    out(w, "client_rcvbuf_effective", eff);
    let mut cl: C = Client::new(sc.try_clone().unwrap());
    for _ in 0..N {
        cl.send(&Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 600_000,
            wait_ms: 0,
        })
        .unwrap();
    }
    let t0 = Instant::now();
    for t in [500u64, 1000, 2000, 4000, 8000] {
        while t0.elapsed() < Duration::from_millis(t) {
            std::thread::sleep(Duration::from_millis(20));
        }
        let rss = rss_kb();
        out(w, &format!("t{t}ms.stats"), stats(&mut ctl));
        out(w, &format!("t{t}ms.rss_kb_delta"), rss as i64 - rss0 as i64);
        out(w, &format!("t{t}ms.kernel_queues"), queues(port));
        assert!(rss < 500 * 1024, "plafond RSS atteint : arrêt");
    }
    // full read, without client-side rate limit, bounded to 20 s in total
    sc.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut got = 0usize;
    let mut bytes = 0usize;
    let mut bad = 0usize;
    let mut sc2 = sc.try_clone().unwrap();
    while got < N && t0.elapsed() < Duration::from_secs(20) {
        match read_frame(&mut sc2, MAX_BODY) {
            Ok(f) => {
                got += 1;
                bytes += f.body.len();
                if !matches!(
                    Response::decode(f.msg_type, &f.body),
                    Ok(Response::Claim(Some(_)))
                ) {
                    bad += 1;
                }
            }
            Err(e) => {
                out(w, "read_error", format!("{e:?}"));
                break;
            }
        }
    }
    out(w, "frames_read", got);
    out(w, "bytes_read_bodies", bytes);
    out(w, "frames_not_claim_some", bad);
    out(w, "stats_after_read", stats(&mut ctl));
    out(w, "rss_kb_delta_end", rss_kb() as i64 - rss0 as i64);
    out(w, "elapsed_ms", t0.elapsed().as_millis());
    drop(cl);
    drop(sc);
    drop(sc2);
    drop(ctl);
    s.shutdown();
}

const MAX_BODY: usize = 128 * 1024 * 1024;

// ---------------------------------------------------------------------------------------------------------
// T-W5-PW: real partial write by the server (ClaimBatch response ≈ 8 MiB to a client with a minimal window).
#[test]
fn c1c_w5_partial() {
    let w = "W5PW";
    out(w, "env", env_tag());
    for case in ["a_prefix_then_close", "b_full_slow_read"] {
        let d = dir("w5pw");
        let s = Server::start(cfg(&d, Durability::Memory, 1)).unwrap();
        let mut ctl = conn(&s);
        let pay: Vec<u8> = (0..(1024 * 1024 - 1024)).map(|i| (i % 251) as u8).collect();
        for i in 0..8u128 {
            assert!(push(&mut ctl, pr(0x2000 + i, 1, b"", &pay)).contains("dup=false"));
        }
        let (mut sc, eff) = slow_conn(s.tcp_addr().unwrap(), 4096);
        let port = sc.local_addr().unwrap().port();
        out(w, &format!("{case}.client_rcvbuf_effective"), eff);
        let mut cl: C = Client::new(sc.try_clone().unwrap());
        cl.send(&Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 2500,
            max: 8,
            wait_ms: 0,
        })
        .unwrap();
        let expect = 8 * pay.len();
        std::thread::sleep(Duration::from_millis(1000));
        out(
            w,
            &format!("{case}.E6_E7_authorized_and_executed.stats_at_1s"),
            stats(&mut ctl),
        );
        out(
            w,
            &format!("{case}.E8_E9_partial_write_evidence.kernel_queues_at_1s"),
            queues(port),
        );
        out(w, &format!("{case}.client_bytes_received_at_1s"), 0);
        out(
            w,
            &format!("{case}.response_body_bytes_expected_approx"),
            expect,
        );
        if case.starts_with('a') {
            use std::io::Read;
            let mut buf = vec![0u8; 64 * 1024];
            sc.read_exact(&mut buf).unwrap();
            out(
                w,
                &format!("{case}.client_bytes_received_before_close"),
                buf.len(),
            );
            out(
                w,
                &format!("{case}.kernel_queues_before_close"),
                queues(port),
            );
            drop(cl);
            drop(sc);
            std::thread::sleep(Duration::from_millis(500));
            out(
                w,
                &format!("{case}.after_close_0.5s.stats"),
                stats(&mut ctl),
            );
            std::thread::sleep(Duration::from_millis(3200));
            out(w, &format!("{case}.after_lease.stats"), stats(&mut ctl));
            out(
                w,
                &format!("{case}.after_lease.get_2000"),
                view(&mut ctl, 0x2000),
            );
            let again = match call(
                &mut ctl,
                Request::ClaimBatch {
                    channel_id: 1,
                    lease_ms: 60_000,
                    max: 8,
                    wait_ms: 0,
                },
            ) {
                Response::ClaimBatch(v) => v.len(),
                r => panic!("{r:?}"),
            };
            out(w, &format!("{case}.reclaimed_after_lease"), again);
        } else {
            sc.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let t0 = Instant::now();
            let mut sc2 = sc.try_clone().unwrap();
            match read_frame(&mut sc2, MAX_BODY) {
                Ok(f) => match Response::decode(f.msg_type, &f.body) {
                    Ok(Response::ClaimBatch(v)) => {
                        let exact = v.iter().all(|j| j.payload == pay);
                        out(w, &format!("{case}.E10_full_reception.jobs"), v.len());
                        out(
                            w,
                            &format!("{case}.E10_full_reception.payloads_exact"),
                            exact,
                        );
                        out(
                            w,
                            &format!("{case}.E10_full_reception.body_bytes"),
                            f.body.len(),
                        );
                    }
                    other => out(w, &format!("{case}.decode"), format!("{other:?}")),
                },
                Err(e) => out(w, &format!("{case}.read_error"), format!("{e:?}")),
            }
            out(w, &format!("{case}.read_ms"), t0.elapsed().as_millis());
            out(w, &format!("{case}.stats_end"), stats(&mut ctl));
            drop(cl);
        }
        drop(ctl);
        s.shutdown();
    }
}

// ---------------------------------------------------------------------------------------------------------
// T-AS7: ShuttingDown returned although the command may have been executed.
#[test]
fn c1c_as7_shutdown_race() {
    let w = "AS7";
    out(w, "env", env_tag());
    for rep in 0..3 {
        let d = dir("as7");
        let s = Server::start(cfg(&d, Durability::Strict, 2)).unwrap();
        let addr = s.tcp_addr().unwrap();
        let log: Arc<Mutex<Vec<(u128, String)>>> = Arc::new(Mutex::new(vec![]));
        let mut hs = vec![];
        for t in 0..16u128 {
            let log = log.clone();
            hs.push(std::thread::spawn(move || {
                let Ok(mut c) = Client::connect_tcp(addr) else {
                    return;
                };
                for i in 0..200u128 {
                    let id = 0x1_0000 + t * 1000 + i;
                    let r = push(&mut c, pr(id, 1, format!("p{t}").as_bytes(), b"x"));
                    let stop = !r.starts_with("id=");
                    log.lock().unwrap().push((id, r));
                    if stop {
                        break;
                    }
                }
            }));
        }
        std::thread::sleep(Duration::from_millis(120));
        s.shutdown();
        for h in hs {
            let _ = h.join();
        }
        let log = log.lock().unwrap().clone();
        let s2 = Server::start(cfg(&d, Durability::Strict, 2)).unwrap();
        let mut c = conn(&s2);
        let (
            mut ok,
            mut ok_missing,
            mut sd,
            mut sd_exists,
            mut sd_msgs,
            mut tr,
            mut tr_exists,
            mut other,
        ) = (0, 0, 0, 0, vec![], 0, 0, 0);
        for (id, r) in &log {
            let exists = view(&mut c, *id).starts_with("state=");
            if r.starts_with("id=") {
                ok += 1;
                if !exists {
                    ok_missing += 1;
                }
            } else if r.contains("ShuttingDown") {
                sd += 1;
                if exists {
                    sd_exists += 1;
                }
                if !sd_msgs.contains(r) {
                    sd_msgs.push(r.clone());
                }
            } else if r.starts_with("TRANSPORT") {
                tr += 1;
                if exists {
                    tr_exists += 1;
                }
            } else {
                other += 1;
            }
        }
        out(w, &format!("rep{rep}.total_ops"), log.len());
        out(w, &format!("rep{rep}.ok_acknowledged"), ok);
        out(
            w,
            &format!("rep{rep}.ok_acknowledged_missing_after_recovery"),
            ok_missing,
        );
        out(w, &format!("rep{rep}.shutting_down"), sd);
        out(
            w,
            &format!("rep{rep}.shutting_down_but_exists_after_recovery"),
            sd_exists,
        );
        out(w, &format!("rep{rep}.shutting_down_messages"), sd_msgs);
        out(w, &format!("rep{rep}.transport_closed"), tr);
        out(
            w,
            &format!("rep{rep}.transport_closed_but_exists"),
            tr_exists,
        );
        out(w, &format!("rep{rep}.other"), other);
        drop(c);
        s2.shutdown();
    }
}

// ---------------------------------------------------------------------------------------------------------
// T-W3F: a shard becomes unavailable (selective WAL write failure via RLIMIT_FSIZE), Get/Cancel by id.
fn max_file_size(p: &std::path::Path) -> u64 {
    let mut m = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let md = e.metadata().unwrap();
            m = m.max(if md.is_dir() {
                max_file_size(&e.path())
            } else {
                md.len()
            });
        }
    }
    m
}

fn set_fsize(cur: u64) {
    // SAFETY: `rl` is a live local variable, and `rlimit` accepts zeroes.
    unsafe {
        let mut rl: libc::rlimit = std::mem::zeroed();
        libc::getrlimit(libc::RLIMIT_FSIZE, &mut rl);
        rl.rlim_cur = cur as libc::rlim_t;
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &rl), 0);
    }
}

#[test]
fn c1c_w3f_shard_unavailable() {
    let w = "W3F";
    out(w, "env", env_tag());
    // SAFETY: the signal is ignored, no handler is installed.
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
    }
    let d = dir("w3f");
    let s = Server::start(cfg(&d, Durability::Strict, 4)).unwrap();
    let mut c = conn(&s);
    let sh = |p: &[u8]| shard_for(1, p, 4);
    let pa = b"pa".to_vec();
    let mut pb = b"pb".to_vec();
    let mut n = 0;
    while sh(&pb) == sh(&pa) {
        n += 1;
        pb = format!("pb{n}").into_bytes();
    }
    out(w, "shard_of(pa,pb)", (sh(&pa), sh(&pb)));
    out(
        w,
        "X.push_on_healthy",
        push(&mut c, pr(0x77, 1, &pa, b"X-healthy")),
    );
    out(
        w,
        "X.push_on_other_shard",
        push(&mut c, pr(0x77, 1, &pb, b"X-other")),
    );
    out(
        w,
        "Y.push_on_other_shard_only",
        push(&mut c, pr(0x78, 1, &pb, b"Y-other")),
    );
    out(w, "stats_before_fault", stats(&mut c));
    let limit = max_file_size(&d.join("data"));
    out(w, "fsize_limit_bytes", limit);
    set_fsize(limit);
    let r1 = push(&mut c, pr(0x79, 1, &pb, &vec![1u8; 4096]));
    out(w, "fault.push_to_other_shard_1", &r1);
    out(
        w,
        "fault.push_to_other_shard_2",
        push(&mut c, pr(0x7a, 1, &pb, b"after")),
    );
    set_fsize(libc::RLIM_INFINITY);
    let failed = !r1.starts_with("id=");
    out(w, "precondition_other_shard_failed", failed);
    out(w, "Get.X", view(&mut c, 0x77));
    out(w, "Get.Y_only_on_failed_shard", view(&mut c, 0x78));
    out(w, "Get.Z_absent", view(&mut c, 0x7b));
    out(
        w,
        "Cancel.X_on_both",
        format!(
            "{:?}",
            c.call(&Request::CancelJob { job_id: 0x77 })
                .map(|r| format!("{r:?}"))
        ),
    );
    out(w, "Get.X_after_cancel", view(&mut c, 0x77));
    out(
        w,
        "Cancel.Y_only_on_failed_shard",
        format!(
            "{:?}",
            c.call(&Request::CancelJob { job_id: 0x78 })
                .map(|r| format!("{r:?}"))
        ),
    );
    out(
        w,
        "Cancel.Z_absent",
        format!(
            "{:?}",
            c.call(&Request::CancelJob { job_id: 0x7b })
                .map(|r| format!("{r:?}"))
        ),
    );
    out(w, "stats_after", stats(&mut c));
    drop(c);
    s.shutdown();
    let s = Server::start(cfg(&d, Durability::Strict, 4)).unwrap();
    let mut c = conn(&s);
    out(w, "after_restart.Get.X", view(&mut c, 0x77));
    out(w, "after_restart.Get.Y", view(&mut c, 0x78));
    out(w, "after_restart.stats", stats(&mut c));
    drop(c);
    s.shutdown();
}
