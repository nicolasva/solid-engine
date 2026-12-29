#!/usr/bin/env python3
"""The tests that `cargo test` ignores: long ones, those that need an environment, those that need a small full disk.

  long_tests.py list        every ignored test of the repository and where it runs; fails when one is unknown here
  long_tests.py long        the long ones, each in its own process with its own environment
  long_tests.py full-disk   the full-disk ones, on small tmpfs file systems (Linux; mounts and tests run through sudo)

An ignored test that is neither in the tables below, nor in scripts/run_isolated_lib_tests.sh, nor in NOT_RUN is an error: no test
is left aside without a word. Those that need PostgreSQL say it in their attribute: the job "outbox" of the CI runs them all.
{work} is a directory of the test, emptied before it.
"""
import argparse
import dataclasses
import glob
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time

import common

STORAGE, CORE = "solid-engine-storage", "solid-engine-core"


@dataclasses.dataclass(frozen=True)
class Test:
    target: str
    name: str
    settings: str = ""  # environment
    package: str = ""  # only for a library: the package of an integration target is read in its manifest
    features: str = ""  # added to the `required-features` of the target
    limit: int = 900
    platforms: str = "linux darwin"
    killed: bool = False  # run_killed instead of run_once

    def label(self):
        return f"{self.target} {self.name} {self.settings}".strip()


LONG = [
    Test("lib", "insert_remove_latency_report", package=CORE),
    Test("lib", "s4b4_recovery_time_on_large_wal_skip_off_vs_on", package=STORAGE, features="snapshot-fault-injection"),
    Test("c1_multishard_recovery", "s4b5_multishard_recovery_skip_off_vs_on"),
    Test("c23_repro", "w_c5_unavailable_shard", "SOLID_ENGINE_REACTORS=1 SOLID_ENGINE_REACTOR_DIRECT=1",
         features="snapshot-fault-injection", platforms="linux"),
    Test("c23b_perf_light", "c23b_push_async_light"),
    Test("c24c2_exact_wal", "d89_generate_data_dir", "C2_D89_OUT={work}/data"),
    Test("c24c2_exact_wal", "d89_generate_data_dir", "C2_D89_OUT={work}/data C2_D89_MODE=snap"),
    Test("c2_b2_snapshot_failstop", "c2_b2_snapshot_after_wal_failure"),
    Test("c2_b2_snapshot_failstop", "c2_b2_snapshot_after_wal_failure", "SOLID_ENGINE_SNAPSHOT_WORKER=1"),
    Test("c2_t10_future_cost", "c2_t10_shard_level"),
    Test("c2_t10_future_cost", "c2_t10_four_shards"),
    Test("c2_t12a_recovery_cost", "c2_t12a_recovery_cost"),
    Test("c2_t12b_partial_recovery_append", "c2_t12b_partial_recovery_append"),
    Test("c2_t12c_lease_obligations", "c2_t12c_lease_obligations"),
    Test("c2_t20c1b_explicit_sync", "p99_paired_explicit_sync_vs_off", limit=1800),
    Test("c2_t20c1b_release", "v3_pending_sync_bytes_long_campaign"),
    Test("c2_t20c1c_v3b_kill", "v3bk_run", killed=True),
    Test("c2_t3_wal_growth", "c2_t3_wal_growth_under_delayed_snapshot"),
    Test("c2_t8_batch_bytes", "c2_t8_batch_bytes"),
    Test("c2_t9_autonomous_writes", "c2_t9_shard_level"),
    Test("c2_t9_autonomous_writes", "c2_t9_server_level"),
    Test("c2_wal_cost", "c2_t0_wal_cost_per_command"),
    Test("durability_probe", "balanced_loss_probe"),
    Test("e11_shards", "e11", "E11_SHARDS=8 E11_MODE=strict E11_DIR={work}/data"),
    Test("e11_shards", "e11", "E11_SHARDS=64 E11_MODE=memory"),
    Test("e2_bench", "e2_bench"),
    Test("e4_sigkill", "e4_matrix", "E4_OUT={work}/out E4_KEEP={work}/keep E4_SEEDS=5", limit=1800),
    Test("e5_inject", "e5_matrix", "E5_OUT={work}/out E5_KEEP={work}/keep E5_SEEDS=2", limit=1800),
    Test("e9_endurance", "e9_endurance", "E9_OUT={work} E9_DUR=strict E9_SECS=60 E9_SNAP=20000"),
    Test("e9_endurance", "e9_endurance", "E9_OUT={work} E9_DUR=balanced E9_SECS=60 E9_SNAP=20000"),
    Test("kill_audit", "kill_audit"),
    Test("kill_audit_load", "kill_audit_load", "AUDIT_REPS=1 AUDIT_RUN_MS=10000", limit=2400),
    Test("levelc_c22", "c22_perf"),
    Test("levelc_c22", "c23_writer_death"),
    Test("levelc_c2_perf", "c2_perf_study", "C2P_REPS=1 C2P_SECS=1", limit=1800),
    Test("mem_profile", "mem_profile", "MEM_SECS=15"),
    Test("slow_client", "stall_probe"),
]

FILE_SYSTEMS = {"t8": "8m", "t64": "64m", "keep": "64m", "small": "2m", "small2": "2m"}
ONE_FULL = "SE_T7_DIR={t64} SE_ISO_SMALL={small}"
TWO_FULL = ONE_FULL + " SE_ISO_SMALL2={small2}"
DIRECT = "SOLID_ENGINE_REACTOR_DIRECT=1"
FULL_DISK = [
    Test("c2_t7_enospc", "c2_t7_enospc", "SE_T7_DIR={t8}"),
    Test("c2_t7_enospc", "c2_t7h_snapshot_restart", "SE_T7_DIR={t64} SE_T7_KEEP={keep}"),
    Test("c2_t7_enospc", "c2_f8_failstop", "SE_T7_DIR={t64} SE_T7_KEEP={keep}"),
    Test("c2_t7_enospc", "c2_f8h_isolation", ONE_FULL),
    Test("c2_t7_enospc", "c2_f8h_successive_failures", TWO_FULL),
    Test("c2_t7_enospc", "c2_f8h_concurrent_cancel", ONE_FULL),
    Test("c2_t7_enospc", "c2_f8i_mutations_after_failstop", ONE_FULL),
    Test("c2_t7_enospc", "c2_r_claim_routing_with_failed_shard", ONE_FULL),
    Test("c2_t7_enospc", "c2_r_matrix_with_failed_shard", ONE_FULL),
    Test("c2_t7_enospc", "c2_r_all_shards_failed", TWO_FULL),
    Test("c2_t7_enospc", "c2_r_c8_internal", ONE_FULL),
    Test("c2_t7_enospc", "c2_ff_tick_after_failstop", ONE_FULL),
    Test("c2_t7_enospc", "c2_fg_after_failstop", ONE_FULL),
    Test("c2_t7_enospc", "c2_fg_after_failstop", f"{ONE_FULL} SE_FG_SHARDS=1"),
    Test("c2_t7_enospc", "c2_fg_after_failstop", f"{ONE_FULL} SOLID_ENGINE_REACTORS=2 {DIRECT}"),
    Test("c2_t7_enospc", "c2_fg_after_failstop", f"{ONE_FULL} SE_FG_SHARDS=1 SOLID_ENGINE_REACTORS=1 {DIRECT}"),
    Test("c2_b1_partial_wal", "c2_b1_partial_wal", ONE_FULL),
    Test("c2_t20b1_wal_observer", "b1_10_enospc_partial_write_within_uncertain_interval", "SE_ISO_SMALL={small}"),
    Test("c2_t20c1_push_capacity", "c1_11_enospc_partial_write_with_controller", "SE_ISO_SMALL={small}"),
]

HISTORICAL = "describes the behaviour before Q-START and fails by design; replaced by the active tests qs_*"
NOT_RUN = {
    "q_start_a_admitted_before_reactor_start_is_honoured_when_reactor_starts": HISTORICAL,
    "q_start_b_admitted_never_started_then_engine_destroyed_characterization": HISTORICAL,
    "q_oom_child": "child process of q_oom_fail_stop_in_supervised_subprocess",
    "write_fixture": "writes tests/fixtures with the executable of a release",
}


POSTGRESQL = "needs the programs of PostgreSQL"


def ignored():
    """Names of the ignored tests in the sources, with their reasons."""
    names, marks = [], 0
    for pattern in ("crates/*/src/**/*.rs", "crates/*/tests/**/*.rs", "tests/*.rs"):
        for path in glob.glob(f"{common.REPOSITORY}/{pattern}", recursive=True):
            text = open(path).read()
            marks += len(re.findall(r"^\s*#\[ignore", text, re.M))
            found = re.findall(r'#\[ignore(?: = "([^"]*)")?\]\s*(?:#\[[^\]]*\]\s*)*fn (\w+)', text)
            names += [(name, reason) for reason, name in found]
    if marks != len(names):
        sys.exit(f"{marks} #[ignore] attributes, but {len(names)} names")
    return names


def inventory():
    isolated = open(f"{common.REPOSITORY}/scripts/run_isolated_lib_tests.sh").read()
    places = {**{t.name: "long" for t in LONG}, **{t.name: "full-disk" for t in FULL_DISK}, **NOT_RUN}
    unknown, names = 0, ignored()
    for name, reason in sorted(names):
        place = places.pop(name, None) or (re.search(rf"\b{name}\b", isolated) and "scripts/run_isolated_lib_tests.sh")
        place = place or (reason.startswith(POSTGRESQL) and "job outbox of the CI")
        unknown += not place
        print(f"{name}: {place or 'UNKNOWN'}")
    for name in places:
        print(f"{name}: no longer in the sources")
    print(f"{len(names)} ignored tests, {unknown} unknown, {len(places)} obsolete entries")
    return 1 if unknown or places else 0


def groups(tests):
    """[(package, features, tests)]. A group is built, then run, before the next one: the tests start the server executable of the
    target directory, which each build replaces by the one with its own features."""
    metadata = subprocess.run(["cargo", "metadata", "--no-deps", "--locked", "--format-version", "1"], cwd=common.REPOSITORY,
                              capture_output=True, text=True, check=True).stdout
    declared = {t["name"]: (p["name"], t.get("required-features", []))
                for p in json.loads(metadata)["packages"] for t in p["targets"] if t["kind"] == ["test"]}
    found = {}
    for t in tests:
        package, required = declared.get(t.target, (t.package, []))
        features = ",".join(sorted({*required, *filter(None, t.features.split(","))}))
        found.setdefault((package, features), []).append(t)
    return [(package, features, members) for (package, features), members in found.items()]


def run_groups(name, tests, one, a):
    """`one(number, test, executable, directory)` returns (exit code, output, seconds)."""
    campaign, numbers = common.Campaign(name, a), {t: i for i, t in enumerate(tests)}
    for package, features, members in groups(tests):
        built = common.test_executables(package, features, sorted({t.target for t in members}))
        campaign.run(members, lambda t: (t.label(), *one(numbers[t], t, *built[t.target])))
    return campaign.verdict()


def command(executable, name):
    # The full path of a library test is not known here: `--exact` is replaced by the check of the number of tests that ran.
    return [executable, name, "--ignored", "--nocapture", "--test-threads=1"]


def verdict(code, output):
    """Exit code of the run: a test that did not run, or that needed more than one name, is a failure."""
    ran = re.findall(r"^test result: \w+\. (\d+) passed; (\d+) failed", output, re.M)
    message = " / ".join(" ".join(m.split()) for m in re.findall(r"panicked at [^\n]+\n[^\n]*", output))[:400]
    return code or (0 if ran == [("1", "0")] else 4), message or "; ".join(" ".join(r) for r in ran)


def run_once(test, executable, directory, extra, log, prefix=()):
    os.makedirs(os.path.dirname(log), exist_ok=True)
    start = time.time()
    settings = common.environment({**extra, "RUST_TEST_THREADS": "1"})
    with open(log, "w") as out:
        p = subprocess.Popen([*prefix, *command(executable, test.name)], cwd=directory, env=settings, stdin=subprocess.DEVNULL,
                             stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            code = p.wait(test.limit)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
            return None, f"stopped after {test.limit} s, log {log}", time.time() - start
    code, text = verdict(code, open(log, errors="replace").read())
    return code, text + (f", log {log}" if code else ""), time.time() - start


def run_killed(test, executable, directory, extra, log):
    """v3bk_run stops at a point of the capacity cycle and waits to be killed; the same test then recovers the directory."""
    start, work, bad = time.time(), os.path.dirname(log), []
    os.makedirs(work, exist_ok=True)
    for scenario in ("k1", "k2", "k3", "k4", "k5", "k6"):
        mark, data = f"{work}/{scenario}.mark", f"{work}/{scenario}"
        settings = common.environment({**extra, "V3BK_SCEN": scenario, "V3BK_DIR": data, "V3BK_MARK": mark})
        p = subprocess.Popen(command(executable, test.name), cwd=directory, env=settings, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        limit = time.time() + 60
        while p.poll() is None and time.time() < limit and not (os.path.exists(mark) and os.path.getsize(mark)):
            time.sleep(0.01)
        reached = p.poll() is None and os.path.exists(mark)
        p.kill()
        p.wait()
        if not reached:
            bad.append(f"{scenario}: stop point not reached")
            continue
        value = dict(re.findall(r"\b(cap|big)=(\d+)", open(mark).read()))
        settings.update(V3BK_SCEN="recover", V3BK_CAP=value["cap"], V3BK_BIG=value["big"])
        r = subprocess.run(command(executable, test.name), cwd=directory, env=settings, capture_output=True, text=True, timeout=120)
        recovered = re.search(r"V3BK RECOVERED jobs=(\d+).* anomalies=0", r.stdout)
        if r.returncode or not recovered or int(recovered[1]) < 30 or not re.search(r"V3BK AFTER .*big_ok=true", r.stdout):
            bad.append(f"{scenario}: {r.returncode} {r.stdout[-300:]}")
    return len(bad), "; ".join(bad) or "6 stop points killed and recovered", time.time() - start


def long_tests(a):
    def one(i, test, executable, directory):
        work = f"{a.work}/long/{i}"
        shutil.rmtree(work, ignore_errors=True)
        os.makedirs(f"{work}/tmp")
        extra = dict(s.split("=", 1) for s in test.settings.format(work=work).split())
        run = run_killed if test.killed else run_once
        result = run(test, executable, directory, {**extra, "TMPDIR": f"{work}/tmp"}, f"{work}/log/{test.name}.log")
        shutil.rmtree(f"{work}/tmp", ignore_errors=True)
        return result

    tests = [t for t in LONG if sys.platform in t.platforms.split() and re.search(a.only, t.label())]
    return run_groups("long tests", tests, one, a)


def full_disk(a):
    if not common.LINUX:
        sys.exit("the full-disk tests need Linux")
    a.jobs = 1  # the tests share the file systems
    root = [] if os.geteuid() == 0 else ["sudo", "-n"]
    mounts = {name: f"{a.work}/mounts/{name}" for name in FILE_SYSTEMS}

    def one(i, test, executable, directory):
        # sudo starts from a clean environment: the settings go through `env`.
        prefix = [*root, "env", "RUST_TEST_THREADS=1", *test.settings.format(**mounts).split()]
        return run_once(test, executable, directory, {}, f"{a.work}/full-disk/{i}-{test.name}.log", prefix)

    for name, path in mounts.items():
        os.makedirs(path, exist_ok=True)
        subprocess.run([*root, "mount", "-t", "tmpfs", "-o", f"size={FILE_SYSTEMS[name]}", "tmpfs", path], check=True)
    try:
        return run_groups("full disk", [t for t in FULL_DISK if re.search(a.only, t.label())], one, a)
    finally:
        for path in mounts.values():
            subprocess.run([*root, "umount", "-l", path], check=True)


def main():
    parser = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter), previous=False)
    parser.add_argument("what", choices=["list", "long", "full-disk"])
    parser.add_argument("--only", default="", help="regular expression on the target, the test or its environment")
    parser.set_defaults(jobs=2)
    a = parser.parse_args()
    return {"list": lambda _: inventory(), "long": long_tests, "full-disk": full_disk}[a.what](a)


if __name__ == "__main__":
    sys.exit(main())
