#!/usr/bin/env bash
# straced.sh --config <dir>/engine.toml: runs $SERVER under strace, one trace per life of the process (see powercut.py)
set -euo pipefail
dir=$(dirname "$2")
life=$(find "$dir" -maxdepth 1 -name 'trace.*' | wc -l | tr -d ' ')
calls=openat,mkdirat,write,writev,pwrite64,sendto,sendmsg,lseek,ftruncate,fallocate,fsync,fdatasync,sync_file_range
calls=$calls,renameat,renameat2,linkat,unlinkat,close,dup,fcntl,accept4,accept
exec strace -f -ttt -xx -s 8388608 -o "$dir/trace.$life" -e "trace=$calls" "$SERVER" "$@"
