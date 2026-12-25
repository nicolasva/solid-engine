#!/usr/bin/env python3
"""A record written by a killed process, neither synchronized nor answered, is found again at the restart (Linux, strace).

1. The synchronizations of a running strict server are delayed; a client sends pushes; the server is killed: they are written,
   not synchronized, not answered.
2. The server restarts; the client sends the same pushes again and is answered "duplicate", which is a confirmation.
3. The WAL must have been synchronized successfully BEFORE the first answer: otherwise a power cut would lose confirmed pushes.

A second pass enables the rotation by size: the first record of the recovery then goes into a new segment, and the segment of the killed
process must still be synchronized.
"""
import argparse
import os
import re
import shutil
import signal
import subprocess
import sys
import time

import common

SEGMENT = "wal-00000000000000000001.log"
ROTATION = {"SOLID_ENGINE_WAL_ROTATE_BYTES": "4096", "SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES": "4096"}


def start(prefix, server, work, name, extra):
    log = f"{work}/{name}.log"
    p = subprocess.Popen([*prefix, server, "--config", f"{work}/engine.toml"], stderr=open(log, "w"), env=common.environment(extra))
    for _ in range(500):
        m = re.search(r"listening on tcp://(\S+)\n", open(log).read())  # the server writes this line in several times
        if m:
            return p, m[1]
        time.sleep(0.02)
    sys.exit("the server does not listen: " + open(log).read()[-400:])


def kill(p, traced):
    if traced:  # the server is the child of strace
        children = open(f"/proc/{p.pid}/task/{p.pid}/children").read().split()
        for c in children:
            os.kill(int(c), signal.SIGKILL)
    else:
        p.kill()
    p.wait()


def events(trace):
    """Order of the successful synchronizations of the inherited segment and of the starts of the answers."""
    begun = set()
    for line in open(trace):
        thread = line.split()[0]
        if re.search(rf"f(data)?sync\(\d+<[^>]*/{SEGMENT}>", line):
            if "<unfinished" in line:
                begun.add(thread)
            elif re.search(r"\)\s+= 0", line):
                yield "sync"
        elif re.search(r"<\.\.\. f(data)?sync resumed>.*= 0", line) and thread in begun:
            begun.discard(thread)
            yield "sync"
        elif re.search(r"(write|writev|sendto|sendmsg)\(\d+<TCP", line):
            yield "answer"


def check(a, name, extra):
    work = f"{a.work}/inherited-{name}"
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    with open(f"{work}/engine.toml", "w") as f:
        f.write(f'[engine]\nshards = 1\n[server]\ntcp_addr = "127.0.0.1:0"\n[storage]\ndurability = "strict"\ndata_dir = "{work}/data"\n')
    push = [common.tool("e2e"), "push", "--count", "250", "--addr"]

    server, address = start([], a.new, work, "life1", {})
    # One job stays claimed: the recovery has a reservation to end, therefore a record to write.
    subprocess.run([*push, address, "--first", "1001", "--hold", "1"], check=True)
    delay = subprocess.Popen(["strace", "-f", "-p", str(server.pid), "-o", f"{work}/trace1", "-e", "trace=fdatasync,fsync",
                              "-e", "inject=fdatasync,fsync:delay_enter=30000000"], stderr=subprocess.DEVNULL)
    time.sleep(1)
    before = os.stat(f"{work}/data/shard-0/{SEGMENT}").st_size
    client = subprocess.Popen([*push, address, "--first", "1"], stderr=subprocess.DEVNULL)
    time.sleep(1.5)
    waiting = client.poll() is None
    kill(server, traced=False)
    client.wait()
    delay.wait()
    size = os.stat(f"{work}/data/shard-0/{SEGMENT}").st_size - before

    calls = "trace=fsync,fdatasync,write,writev,sendto,sendmsg"
    server, address = start(["strace", "-f", "-yy", "-o", f"{work}/trace2", "-e", calls], a.new, work, "life2", extra)
    answered = subprocess.run([*push, address, "--first", "1"]).returncode == 0
    time.sleep(0.3)
    kill(server, traced=True)
    order = list(events(f"{work}/trace2"))
    synchronized = "sync" in order[:order.index("answer")] if "answer" in order else False
    ok = waiting and size > 100_000 and answered and synchronized
    print(f"{name}: client without answer at the kill: {waiting}; {size} bytes inherited, never synchronized; then every push "
          f"answered: {answered}; synchronized before the first answer: {synchronized}: {'ok' if ok else 'FAILED'}")
    return ok


def main():
    a = common.options(argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter), previous=False).parse_args()
    results = [check(a, "default", {}), check(a, "rotation", ROTATION)]
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
