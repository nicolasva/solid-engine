#!/usr/bin/env python3
"""What ext4 leaves, after a power cut, of bytes that nobody synchronized, when another file of the same disk was. Linux, `sudo`. No limit: it says
what the kernel of this machine does. Zeros at the end of a file are what the engine refuses as a doubtful end of a journal (docs/DURABILITY.md).

  ext4_unsynchronized.py [work directory]
"""
import os
import platform
import shutil
import subprocess
import sys


def main():
    work = sys.argv[1] if len(sys.argv) > 1 else "/tmp/solid-engine-qualification/ext4-unsynchronized"
    shutil.rmtree(work, ignore_errors=True)
    disk, after, place = (os.path.join(work, name) for name in ("disk", "after", "mounted"))
    os.makedirs(place)
    sudo = lambda *words: subprocess.run(["sudo", "-n", *words], check=True)
    print(f"Linux {platform.release()}")
    for first, more in ((1000, 200), (1000, 3000), (1000, 5000), (4096, 200), (1000, 20000)):
        with open(disk, "wb") as f:
            f.truncate(256 << 20)
        subprocess.run(["mkfs.ext4", "-q", "-F", "-E", f"root_owner={os.getuid()}:{os.getgid()}", disk], check=True)
        sudo("mount", "-o", "loop,commit=300", disk, place)
        journal, other = (os.open(os.path.join(place, name), os.O_CREAT | os.O_RDWR | os.O_APPEND, 0o600) for name in ("journal", "other"))
        for file, size in ((journal, first), (other, 1000)):
            os.write(file, b"1" * size)
            os.fsync(file)
        os.write(journal, b"2" * more)
        os.write(other, b"2" * 200)
        os.fdatasync(other)
        subprocess.run(["cp", "--sparse=always", disk, after], check=True)
        os.close(journal)
        os.close(other)
        sudo("umount", place)
        sudo("mount", "-o", "loop", after, place)
        with open(os.path.join(place, "journal"), "rb") as f:
            left = f.read()[first:]
        sudo("umount", place)
        print(f"{first} bytes synchronized, then {more} not: {len(left)} more bytes, of which {left.count(0)} zeros")


if __name__ == "__main__":
    main()
