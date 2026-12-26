"""Shared by the campaign drivers: executables, server environments, bounded parallelism, verdict."""
import concurrent.futures as futures
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPOSITORY = os.path.dirname(HERE)
LINUX = sys.platform.startswith("linux")


def built(directory, name):
    """Release executable of a workspace; CARGO_TARGET_DIR, when set, must hold one directory per workspace."""
    base = os.environ.get("CARGO_TARGET_DIR")
    root = os.path.join(base, os.path.basename(directory)) if base else os.path.join(directory, "target")
    return os.path.join(root, "release", name)


def tool(name):
    return built(HERE, name)


def options(parser, previous=True):
    parser.add_argument("--new", default=built(REPOSITORY, "solid-engine-server"), help="server under test")
    if previous:
        parser.add_argument("--previous", help="earlier release built by build_previous.sh, for the mixed sequences")
    parser.add_argument("--activated", action="store_true", help="data directories divided into partitions")
    parser.add_argument("--work", default="/tmp/solid-engine-qualification", help="working directory")
    parser.add_argument("--out", help="complete results, one line per run")
    parser.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 4, help="runs at the same time")
    return parser


def environment(extra):
    """Environment of a run: nothing inherited that could configure the engine. No backtrace: it would hide the message of a failure."""
    kept = {k: v for k, v in os.environ.items() if not k.startswith(("SOLID_ENGINE_", "COMPAT_"))}
    return {**kept, "RUST_BACKTRACE": "0", **extra}


ROTATION = {"SOLID_ENGINE_WAL_ROTATE_BYTES": "16384", "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES": "65536"}
TWO_GENERATIONS = {"SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS": "2"}


# Refused by the engine in a directory divided into partitions.
WITHOUT_PARTITIONS = {"SOLID_ENGINE_SPSC", "SOLID_ENGINE_REACTOR_DIRECT"}


def server_options(shards, activated=False):
    """Every way to run the engine that the campaigns cover."""
    every = {
        "default": {},
        "two-generations": TWO_GENERATIONS,
        "single-flight": {"SOLID_ENGINE_SNAPSHOT_SINGLE_FLIGHT": "1"},
        "rotation": ROTATION,
        "rotation+generations+worker": {**ROTATION, **TWO_GENERATIONS, "SOLID_ENGINE_SNAPSHOT_WORKER": "1"},
    }
    if LINUX:
        spsc = {"SOLID_ENGINE_REACTORS": "2", "SOLID_ENGINE_SPSC": "1"}
        every.update({
            "reactors": {"SOLID_ENGINE_REACTORS": "2"},
            "direct": {"SOLID_ENGINE_REACTORS": str(shards), "SOLID_ENGINE_REACTOR_DIRECT": "1"},
            "spsc": spsc,
            "spsc+rotation+generations": {**spsc, **ROTATION, **TWO_GENERATIONS},
        })
    return {name: extra for name, extra in every.items() if not (activated and WITHOUT_PARTITIONS & extra.keys())}


def run(command, extra, timeout=600):
    """(exit code or None after the time limit, output on one line, seconds)."""
    start = time.time()
    try:
        p = subprocess.run(command, env=environment(extra), capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return None, "time limit", time.time() - start
    text = (p.stdout.strip() + " " + p.stderr.strip()[-800:]).strip()
    return p.returncode, " | ".join(text.splitlines()), time.time() - start


class Campaign:
    """Runs jobs in parallel, prints the failures, writes every result to --out."""

    def __init__(self, name, arguments):
        self.name, self.parallel, self.start = name, arguments.jobs, time.time()
        self.out = open(arguments.out, "w", buffering=1) if arguments.out else None
        self.runs = self.failed = 0

    def run(self, jobs, one):
        """`one(job)` returns (label, exit code, output, seconds)."""
        with futures.ThreadPoolExecutor(self.parallel) as pool:
            for label, code, text, seconds in pool.map(one, jobs):
                line = f"{'ok' if code == 0 else 'FAILED'}\t{label}\t{seconds:.0f}s\t{text}"
                if self.out:
                    self.out.write(line + "\n")
                self.runs += 1
                if code != 0:
                    self.failed += 1
                    print(line, flush=True)

    def verdict(self):
        """Exit code; a campaign that ran nothing is a failure."""
        print(f"{self.name}: {self.runs} runs, {self.failed} failed, {time.time() - self.start:.0f} s")
        return 1 if self.failed or not self.runs else 0


def campaign(name, jobs, one, arguments):
    c = Campaign(name, arguments)
    c.run(jobs, one)
    return c.verdict()


def test_executables(package, features, targets):
    """Builds test targets with exactly these features: {target: (executable, package directory)}; `lib` is the library."""
    command = ["cargo", "test", "--release", "--locked", "--no-run", "--message-format=json", "-p", package]
    command += ["--features", features] if features else []
    for t in targets:
        command += ["--lib"] if t == "lib" else ["--test", t]
    p = subprocess.run(command, cwd=REPOSITORY, stdout=subprocess.PIPE, text=True, check=True)
    found = {}
    for line in p.stdout.splitlines():
        m = json.loads(line) if line.startswith("{") else {}
        if m.get("executable") and m["profile"]["test"]:
            name = "lib" if "lib" in m["target"]["kind"] else m["target"]["name"]
            found[name] = (m["executable"], os.path.dirname(m["manifest_path"]))
    return found
