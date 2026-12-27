#!/usr/bin/env bash
# straced.sh --config <dir>/engine.toml: runs $SERVER under strace, one trace per life of the process (see powercut.py). With
# KILLED=OPTION and KILL_AT=CALL:N, SIGKILL ends the command that has this third argument when it begins its system call CALL number N.
set -euo pipefail
dir=$(dirname "$2")
life=$(find "$dir" -maxdepth 1 -name 'trace.*' | wc -l | tr -d ' ')
# `?`: the call may not exist on this architecture (x86_64 has mkdir, rename and unlink; aarch64 only their forms in "at").
calls='openat,?open,?creat,?openat2,mkdirat,?mkdir,?renameat,renameat2,?rename,linkat,?link,unlinkat,?unlink,close,dup,fcntl'
calls+=',write,pwrite64,lseek,fsync,fdatasync,writev,sendto,sendmsg,accept,accept4'
# Not modelled: powercut.py stops if the server uses one of them on its data directory.
calls+=',?rmdir,symlinkat,?symlink,truncate,ftruncate,fallocate,sync_file_range,pwritev,?pwritev2,copy_file_range,sendfile,splice'
calls+=',?dup2,dup3,sync,syncfs,?io_uring_setup'
interrupt=()
if [ -n "${KILL_AT:-}" ] && [ "${3:-}" = "$KILLED" ]; then
  interrupt=(-e "inject=${KILL_AT%:*}:signal=SIGKILL:when=${KILL_AT#*:}")
fi
exec strace -f -ttt -xx -s 8388608 -o "$dir/trace.$life" -e "trace=$calls" "${interrupt[@]}" "$SERVER" "$@"
