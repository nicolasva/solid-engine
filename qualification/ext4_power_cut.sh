#!/usr/bin/env bash
# ext4_power_cut.sh <server executable> <e2e executable> [work directory]
# A sudden power cut on a real ext4 (Linux; the mounts go through sudo): the server runs on a loop device, a client gets 1000
# strict pushes confirmed, the server is frozen and the image of the block device is copied: it holds what the disk had received.
# The copy is mounted (ext4 replays its journal) and the same server starts on it: it must open the directory and know every job.
set -euo pipefail

server=$(realpath "$1")
client=$(realpath "$2")
work=${3:-/tmp/solid-engine-qualification/ext4}
root=()
[ "$(id -u)" = 0 ] || root=(sudo -n)
rm -rf "$work"
mkdir -p "$work/before" "$work/after"
pid=""

cleanup() {
  [ -z "$pid" ] || kill -9 "$pid" 2> /dev/null || true
  sleep 0.2
  "${root[@]}" umount -l "$work/before" "$work/after" 2> /dev/null || true
}
trap cleanup EXIT

attach() { # <image> <directory>
  "${root[@]}" mount -o loop "$1" "$2"
  "${root[@]}" chown "$(id -u):$(id -g)" "$2"
}

complete_lines() { # <file>: without the line that the server is still writing (it writes a line in several times)
  local line
  while IFS= read -r line; do echo "$line"; done < "$1"
}

start() { # <directory>: sets pid and address
  printf '[engine]\nshards = 2\n[server]\ntcp_addr = "127.0.0.1:0"\n[storage]\ndurability = "strict"\ndata_dir = "%s/data"\n' \
    "$1" > "$1.toml"
  "$server" --config "$1.toml" 2> "$1.log" &
  pid=$!
  for _ in $(seq 200); do
    address=$(complete_lines "$1.log" | sed -n 's#.*listening on tcp://##p')
    [ -z "$address" ] || return 0
    kill -0 "$pid" 2> /dev/null || break
    sleep 0.05
  done
  echo "FAILED: the server does not start on $1:"
  cat "$1.log"
  exit 1
}

truncate -s 128M "$work/disk"
mkfs.ext4 -q "$work/disk"
attach "$work/disk" "$work/before"
start "$work/before"
"$client" push --addr "$address" --first 1 --count 1000
kill -STOP "$pid"
cp "$work/disk" "$work/copy"
kill -9 "$pid"
wait "$pid" 2> /dev/null || true

attach "$work/copy" "$work/after"
echo "META after the cut: $(tr '\n' ' ' < "$work/after/data/META")"
start "$work/after"
found=$("$client" get --addr "$address" --first 1 --count 1000)
echo "1000 pushes confirmed before the cut, $found jobs found after it"
if [ "$found" != 1000 ]; then
  echo FAILED
  exit 1
fi
echo ok
