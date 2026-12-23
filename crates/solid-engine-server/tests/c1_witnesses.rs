//! C1: observation witnesses (no verdict assertion; each fact is printed `C1 <witness> <key>=<value>`).
//! File added in isolated copies; no modification of `src/`.

use solid_engine_core::config::{Config, Durability};
use solid_engine_core::*;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{read_frame, write_frame, Request, Response};
use solid_engine_server::Server;
use std::io::Read;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

type C = Client<TcpStream>;

fn out(w: &str, k: &str, v: impl std::fmt::Debug) {
    println!("C1 {w} {k}={v:?}");
}

fn dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("c1-{tag}-{}-{}", std::process::id(), now_ms()));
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

fn call(c: &mut C, r: Request) -> Response {
    match c.call(&r) {
        Ok(x) => x,
        Err(e) => panic!("transport: {e:?}"),
    }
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
    match call(c, Request::PushJob(p)) {
        Response::Push(o) => format!("id={:#x} dup={}", o.job_id, o.duplicate),
        Response::Error(e) => format!("ERR {:?} {}", e.code, e.message),
        r => format!("?{r:?}"),
    }
}

fn push_id(c: &mut C, p: PushRequest) -> Option<PushOutcome> {
    match call(c, Request::PushJob(p)) {
        Response::Push(o) => Some(o),
        _ => None,
    }
}

fn view(c: &mut C, id: u128) -> String {
    match call(c, Request::GetJob { job_id: id }) {
        Response::Job(v) => format!(
            "state={:?} ch={} att={} fence={}",
            v.state, v.channel_id, v.attempts, v.fencing_token
        ),
        Response::Error(e) => format!("ERR {:?}", e.code),
        r => format!("?{r:?}"),
    }
}

fn stats(c: &mut C, ch: Option<u16>) -> String {
    match call(c, Request::GetQueueStats { channel_id: ch }) {
        Response::Stats(s) => format!(
            "ready={} claimed={} completed={} cancelled={} pushed={} claims={} acks={} lease_exp={}",
            s.ready, s.claimed, s.completed, s.cancelled, s.pushed, s.claims, s.acks, s.lease_expirations
        ),
        r => format!("?{r:?}"),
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

fn claim_all(c: &mut C, ch: u16) -> Vec<ClaimedJob> {
    let mut v = vec![];
    while let Some(j) = claim(c, ch, 60_000) {
        v.push(j);
    }
    v
}

fn res(j: &ClaimedJob) -> Reservation {
    Reservation {
        job_id: j.job_id,
        reservation_id: j.reservation_id,
        fencing_token: j.fencing_token,
    }
}

fn ack(c: &mut C, r: Reservation) -> String {
    match call(c, Request::AckJob(r)) {
        Response::Ack => "OK".into(),
        Response::Error(e) => format!("ERR {:?}", e.code),
        r => format!("?{r:?}"),
    }
}

fn tree(d: &Path) -> String {
    let mut v = vec![];
    fn walk(p: &std::path::Path, root: &std::path::Path, v: &mut Vec<String>) {
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let m = e.metadata().unwrap();
                if m.is_dir() {
                    walk(&e.path(), root, v);
                } else {
                    v.push(format!(
                        "{}:{}",
                        e.path().strip_prefix(root).unwrap().display(),
                        m.len()
                    ));
                }
            }
        }
    }
    walk(d, d, &mut v);
    v.sort();
    v.join(",")
}

fn rss_kb() -> u64 {
    if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
        for l in s.lines() {
            if let Some(r) = l.strip_prefix("VmRSS:") {
                return r.trim().trim_end_matches("kB").trim().parse().unwrap_or(0);
            }
        }
    }
    let o = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output();
    o.ok()
        .and_then(|o| String::from_utf8_lossy(&o.stdout).trim().parse().ok())
        .unwrap_or(0)
}

fn env_tag() -> String {
    format!(
        "os={} direct={} reactors={}",
        std::env::consts::OS,
        std::env::var("SOLID_ENGINE_REACTOR_DIRECT").is_ok(),
        std::env::var("SOLID_ENGINE_REACTORS").unwrap_or_default()
    )
}

#[test]
fn w2_auto_id_restart() {
    let w = "W2";
    out(w, "env", env_tag());
    for batch in [false, true] {
        let d = dir("w2");
        let v = if batch { "batch" } else { "single" };
        let s = Server::start(cfg(&d, Durability::Strict, 1)).unwrap();
        let mut c = conn(&s);
        let a: Vec<PushOutcome> = if batch {
            match call(
                &mut c,
                Request::PushBatch(
                    (0..3)
                        .map(|i| pr(0, 1, b"", format!("A{i}").as_bytes()))
                        .collect(),
                ),
            ) {
                Response::PushBatch(r) => r.into_iter().map(|x| x.unwrap()).collect(),
                r => panic!("{r:?}"),
            }
        } else {
            vec![push_id(&mut c, pr(0, 1, b"", b"payload-A")).unwrap()]
        };
        for o in &a {
            out(
                w,
                &format!("{v}.A.assigned"),
                format!("{:#x} dup={}", o.job_id, o.duplicate),
            );
            out(
                w,
                &format!("{v}.A.get_before_restart"),
                view(&mut c, o.job_id),
            );
        }
        out(w, &format!("{v}.stats_before"), stats(&mut c, None));
        drop(c);
        s.shutdown();
        out(w, &format!("{v}.wal_after_first_run"), tree(&d));
        let s = Server::start(cfg(&d, Durability::Strict, 1)).unwrap();
        let mut c = conn(&s);
        for o in &a {
            out(
                w,
                &format!("{v}.A.get_after_recovery"),
                view(&mut c, o.job_id),
            );
        }
        out(w, &format!("{v}.stats_after_recovery"), stats(&mut c, None));
        let b: Vec<PushOutcome> = if batch {
            match call(
                &mut c,
                Request::PushBatch(
                    (0..3)
                        .map(|i| pr(0, 1, b"", format!("B{i}").as_bytes()))
                        .collect(),
                ),
            ) {
                Response::PushBatch(r) => r.into_iter().map(|x| x.unwrap()).collect(),
                r => panic!("{r:?}"),
            }
        } else {
            vec![push_id(&mut c, pr(0, 1, b"", b"payload-B")).unwrap()]
        };
        for o in &b {
            out(
                w,
                &format!("{v}.B.assigned"),
                format!("{:#x} dup={}", o.job_id, o.duplicate),
            );
        }
        out(w, &format!("{v}.stats_after_B"), stats(&mut c, None));
        let jobs = claim_all(&mut c, 1);
        out(
            w,
            &format!("{v}.claimed_payloads"),
            jobs.iter()
                .map(|j| format!("{:#x}:{}", j.job_id, String::from_utf8_lossy(&j.payload)))
                .collect::<Vec<_>>(),
        );
        let collision = a.iter().any(|x| b.iter().any(|y| x.job_id == y.job_id))
            && b.iter().any(|y| y.duplicate);
        out(w, &format!("{v}.collision_observed"), collision);
        out(w, &format!("{v}.wal_after_second_run"), tree(&d));
        drop(c);
        s.shutdown();
    }
}

#[test]
fn w1_reservation_reuse() {
    let w = "W1";
    out(w, "env", env_tag());
    for (name, mode) in [
        ("memory", Durability::Memory),
        ("strict", Durability::Strict),
        ("balanced", Durability::Balanced),
    ] {
        let d = dir("w1");
        let s = Server::start(cfg(&d, mode, 1)).unwrap();
        let mut c = conn(&s);
        out(
            w,
            &format!("{name}.push1"),
            push(&mut c, pr(7, 1, b"", b"gen1")),
        );
        let t1 = claim(&mut c, 1, 60_000).unwrap();
        out(
            w,
            &format!("{name}.T1"),
            (t1.reservation_id, t1.fencing_token, t1.attempts),
        );
        drop(c);
        s.shutdown();
        let s = Server::start(cfg(&d, mode, 1)).unwrap();
        let mut c = conn(&s);
        out(w, &format!("{name}.after_restart.get7"), view(&mut c, 7));
        out(
            w,
            &format!("{name}.push2"),
            push(&mut c, pr(7, 1, b"", b"gen2")),
        );
        let t2 = claim(&mut c, 1, 60_000);
        let t2s = t2.as_ref().map(|j| {
            (
                j.reservation_id,
                j.fencing_token,
                j.attempts,
                String::from_utf8_lossy(&j.payload).to_string(),
            )
        });
        out(w, &format!("{name}.T2"), t2s);
        let same = t2
            .as_ref()
            .map(|j| (j.reservation_id, j.fencing_token) == (t1.reservation_id, t1.fencing_token));
        out(w, &format!("{name}.T1_equals_T2"), same);
        // Real TCP reconnection then injection of the old identity
        let mut c2 = conn(&s);
        out(
            w,
            &format!("{name}.ack_with_T1_on_new_connection"),
            ack(&mut c2, res(&t1)),
        );
        out(w, &format!("{name}.get7_after_T1_ack"), view(&mut c2, 7));
        if let Some(j) = &t2 {
            out(
                w,
                &format!("{name}.ack_with_T2_after"),
                ack(&mut c2, res(j)),
            );
        }
        out(w, &format!("{name}.get7_end"), view(&mut c2, 7));
        drop(c);
        drop(c2);
        s.shutdown();
    }
}

#[test]
fn w3_d2_collisions() {
    let w = "W3";
    out(w, "env", env_tag());
    let d = dir("w3");
    let mut cf = cfg(&d, Durability::Memory, 4);
    cf.jobs.completed_retention_ms = 50;
    let s = Server::start(cf).unwrap();
    let mut c = conn(&s);
    let sh = |p: &[u8]| shard_for(1, p, 4);
    let pa: &[u8] = b"pa";
    let mut same: Vec<u8> = vec![];
    let mut other: Vec<u8> = vec![];
    for i in 0..200u32 {
        let k = format!("k{i}").into_bytes();
        if same.is_empty() && sh(&k) == sh(pa) {
            same = k.clone();
        }
        if other.is_empty() && sh(&k) != sh(pa) {
            other = k.clone();
        }
    }
    out(w, "shards(pa,same,other)", (sh(pa), sh(&same), sh(&other)));
    // a: same channel, same partition
    out(w, "a.first", push(&mut c, pr(0xa, 1, pa, b"a1")));
    out(w, "a.again", push(&mut c, pr(0xa, 1, pa, b"a2")));
    out(w, "a.get", view(&mut c, 0xa));
    // b: different channel
    out(w, "b.ch1", push(&mut c, pr(0xb, 1, pa, b"b1")));
    out(w, "b.ch2", push(&mut c, pr(0xb, 2, pa, b"b2")));
    out(w, "b.get", view(&mut c, 0xb));
    out(w, "b.stats_ch1", stats(&mut c, Some(1)));
    out(w, "b.stats_ch2", stats(&mut c, Some(2)));
    // c: different partition, same shard
    out(w, "c.first", push(&mut c, pr(0xc, 1, pa, b"c1")));
    out(
        w,
        "c.same_shard_other_partition",
        push(&mut c, pr(0xc, 1, &same, b"c2")),
    );
    // d: different partition, different shards
    out(w, "d.first", push(&mut c, pr(0xd, 1, pa, b"d1")));
    out(w, "d.other_shard", push(&mut c, pr(0xd, 1, &other, b"d2")));
    out(w, "d.get", view(&mut c, 0xd));
    out(
        w,
        "d.cancel",
        format!("{:?}", call(&mut c, Request::CancelJob { job_id: 0xd })),
    );
    out(w, "d.get_after_cancel", view(&mut c, 0xd));
    out(w, "d.stats_ch1", stats(&mut c, Some(1)));
    let all = claim_all(&mut c, 1);
    out(
        w,
        "claim_all_ch1",
        all.iter()
            .map(|j| format!("{:#x}:{}", j.job_id, String::from_utf8_lossy(&j.payload)))
            .collect::<Vec<_>>(),
    );
    // e: disappearance then recreation
    out(w, "e.first", push(&mut c, pr(0xe, 3, pa, b"e1")));
    let j = claim(&mut c, 3, 60_000).unwrap();
    out(w, "e.T1", (j.reservation_id, j.fencing_token));
    out(w, "e.ack", ack(&mut c, res(&j)));
    out(w, "e.get_done", view(&mut c, 0xe));
    std::thread::sleep(Duration::from_millis(1500));
    for _ in 0..3 {
        let _ = call(&mut c, Request::Ping);
    }
    out(w, "e.get_after_retention", view(&mut c, 0xe));
    out(w, "e.recreate", push(&mut c, pr(0xe, 3, pa, b"e2")));
    let j2 = claim(&mut c, 3, 60_000);
    out(
        w,
        "e.T2",
        j2.as_ref().map(|j| (j.reservation_id, j.fencing_token)),
    );
    out(w, "e.ack_old_T1", ack(&mut c, res(&j)));
    out(w, "e.stats", stats(&mut c, None));
    out(
        w,
        "f.shard_unavailable",
        "NOT_TESTED (aucun crochet sans modifier src)",
    );
    drop(c);
    s.shutdown();
}

#[test]
fn w5_lost_response() {
    let w = "W5";
    out(w, "env", env_tag());
    let d = dir("w5");
    let s = Server::start(cfg(&d, Durability::Memory, 1)).unwrap();
    let mut obs = conn(&s);
    out(w, "push", push(&mut obs, pr(5, 1, b"", b"x")));
    {
        let mut raw = TcpStream::connect(s.tcp_addr().unwrap()).unwrap();
        let f = Request::ClaimNextJob {
            channel_id: 1,
            lease_ms: 700,
            wait_ms: 0,
        }
        .to_frame(1);
        write_frame(&mut raw, &f).unwrap();
    } // close without reading
    std::thread::sleep(Duration::from_millis(300));
    out(w, "5a.after_close.get", view(&mut obs, 5));
    out(w, "5a.after_close.stats", stats(&mut obs, None));
    std::thread::sleep(Duration::from_millis(1500));
    out(w, "5a.after_lease.get", view(&mut obs, 5));
    out(w, "5a.after_lease.stats", stats(&mut obs, None));
    // 5b: large response cut off
    for i in 0..20u128 {
        let _ = push(&mut obs, pr(100 + i, 2, b"", &vec![b'z'; 512 * 1024]));
    }
    {
        let mut raw = TcpStream::connect(s.tcp_addr().unwrap()).unwrap();
        write_frame(
            &mut raw,
            &Request::ClaimBatch {
                channel_id: 2,
                lease_ms: 700,
                max: 20,
                wait_ms: 0,
            }
            .to_frame(1),
        )
        .unwrap();
        let mut buf = vec![0u8; 100 * 1024];
        raw.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let n = raw.read(&mut buf).unwrap_or(0);
        out(w, "5b.bytes_read_before_close", n);
    }
    std::thread::sleep(Duration::from_millis(400));
    out(w, "5b.after_close.stats_ch2", stats(&mut obs, Some(2)));
    std::thread::sleep(Duration::from_millis(1500));
    out(w, "5b.after_lease.stats_ch2", stats(&mut obs, Some(2)));
    out(w, "abandoned_counter_available_in_stats", false);
    drop(obs);
    s.shutdown();
}

#[test]
fn w6_claimbatch_size() {
    let w = "W6";
    out(w, "env", env_tag());
    let d = dir("w6");
    let s = Server::start(cfg(&d, Durability::Memory, 1)).unwrap();
    let mut c = conn(&s);
    let payload = vec![b'q'; (1 << 20) - 1024];
    let mut ok = 0;
    for i in 0..70u128 {
        if push_id(&mut c, pr(1000 + i, 1, b"", &payload)).is_some() {
            ok += 1;
        }
    }
    out(w, "pushed_ok", ok);
    out(w, "rss_kb_before", rss_kb());
    let r = c.call(&Request::ClaimBatch {
        channel_id: 1,
        lease_ms: 2000,
        max: 100,
        wait_ms: 0,
    });
    out(
        w,
        "client_result",
        match &r {
            Ok(Response::ClaimBatch(v)) => format!("ok n={}", v.len()),
            Ok(x) => format!("{x:?}"),
            Err(e) => format!("Err {e:?}"),
        },
    );
    out(w, "rss_kb_after", rss_kb());
    let mut o = conn(&s);
    out(w, "stats_after", stats(&mut o, Some(1)));
    out(
        w,
        "analytic_max_bytes_1024x(1MiB-1KiB)",
        1024u64 * ((1 << 20) - 1024),
    );
    out(w, "client_cap_bytes", 64u64 << 20);
    drop(c);
    drop(o);
    s.shutdown();
}

#[test]
fn w7_reads_strict() {
    let w = "W7";
    out(w, "env", env_tag());
    let d = dir("w7");
    let s = Server::start(cfg(&d, Durability::Strict, 2)).unwrap();
    let mut c = conn(&s);
    let mut bad = 0;
    for i in 1..=20u128 {
        let p = push(&mut c, pr(i, 1, b"", b"w7"));
        if !p.contains("dup=false") || !view(&mut c, i).contains("state=Ready") {
            bad += 1;
        }
    }
    out(w, "reads_reflect_acked_pushes_mismatches", bad);
    out(w, "stats", stats(&mut c, None));
    drop(c);
    s.shutdown();
    let s = Server::start(cfg(&d, Durability::Strict, 2)).unwrap();
    let mut c = conn(&s);
    out(w, "stats_after_restart", stats(&mut c, None));
    drop(c);
    s.shutdown();
}

#[test]
fn w9_out_saturation() {
    let w = "W9";
    out(w, "env", env_tag());
    let d = dir("w9");
    let s = Server::start(cfg(&d, Durability::Memory, 1)).unwrap();
    let mut obs = conn(&s);
    let payload = vec![b'o'; 100 * 1024];
    for i in 0..300u128 {
        let _ = push(&mut obs, pr(2000 + i, 1, b"", &payload));
    }
    out(w, "stats_before", stats(&mut obs, Some(1)));
    out(w, "rss_kb_before", rss_kb());
    let mut slow = TcpStream::connect(s.tcp_addr().unwrap()).unwrap();
    for i in 0..300u64 {
        write_frame(
            &mut slow,
            &Request::ClaimNextJob {
                channel_id: 1,
                lease_ms: 60_000,
                wait_ms: 0,
            }
            .to_frame(i + 1),
        )
        .unwrap();
    }
    for t in 0..4 {
        std::thread::sleep(Duration::from_millis(1000));
        out(w, &format!("t{}s.stats", t + 1), stats(&mut obs, Some(1)));
        out(w, &format!("t{}s.rss_kb", t + 1), rss_kb());
    }
    // the client read no bytes: bounded draining then close
    slow.set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    let mut frames = 0;
    while let Ok(f) = read_frame(&mut slow, 64 << 20) {
        let _ = f;
        frames += 1;
        if frames >= 300 {
            break;
        }
    }
    out(w, "frames_read_after", frames);
    drop(slow);
    std::thread::sleep(Duration::from_millis(500));
    out(w, "stats_after_close", stats(&mut obs, Some(1)));
    drop(obs);
    s.shutdown();
}

#[test]
fn w10_nil_uuid_engine() {
    let w = "W10";
    out(w, "env", env_tag());
    let d = dir("w10");
    let s = Server::start(cfg(&d, Durability::Memory, 2)).unwrap();
    let mut c = conn(&s);
    let o = push_id(&mut c, pr(0, 1, b"", b"nil")).unwrap();
    out(w, "provided", 0u128);
    out(w, "returned", format!("{:#x}", o.job_id));
    out(w, "get_provided_0", view(&mut c, 0));
    out(w, "get_returned", view(&mut c, o.job_id));
    out(
        w,
        "cancel_provided_0",
        format!("{:?}", call(&mut c, Request::CancelJob { job_id: 0 })),
    );
    out(
        w,
        "cancel_returned",
        format!(
            "{:?}",
            call(&mut c, Request::CancelJob { job_id: o.job_id })
        ),
    );
    let o2 = push_id(&mut c, pr(0, 1, b"", b"nil2")).unwrap();
    out(w, "second_nil_push_distinct_id", o2.job_id != o.job_id);
    drop(c);
    s.shutdown();
}
