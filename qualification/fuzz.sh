#!/usr/bin/env bash
# fuzz.sh <target> [seconds, default 1860] [work directory]
# One target of fuzz/ for more than 30 minutes, from valid files and frames written by the engine. Needs strace (Linux), a nightly toolchain
# and cargo-fuzz (address sanitizer, overflow checks and debug assertions on). The corpus stays in the work directory; an input that
# makes the target fail is written to <work directory>/artifacts/<target> and the script fails.
set -euo pipefail

target=$1
seconds=${2:-1860}
work=${3:-/tmp/solid-engine-qualification/fuzz}
cd "$(dirname "$0")"

case $target in # seeds, longest input, other options
  wal_segment | wal_replay) seeds=wal_segment length=16384 ;;
  snapshot_file | snapshot_crc) seeds=snapshot_file length=65536 ;;
  protocol_frame) seeds=protocol_frame length=16384 ;;
  routes_file) seeds=routes_file length=1024 ;;
  # No seeds: the target starts from a file that it asks the engine for.
  outbox_file) seeds=none length=512 ;;
  # Without the messages of the engine for each start; a failing input gives them again, with the reason.
  migration_start) seeds=migration_start length=32768 options=-close_fd_mask=2 ;;
  *) echo "unknown target: $target" >&2 && exit 1 ;;
esac

mkdir -p "$work/corpus/$target" "$work/artifacts/$target" "$work/tmp"
tool() { TMPDIR=$work/tmp cargo run --release --locked --quiet --bin "$@"; }
for exact in 0 1; do
  SOLID_ENGINE_WAL_ROTATE_BYTES=4096 SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES=8192 \
    tool compat -- gen "$work/fixture-$exact" --seed 11 --steps 40 --exact "$exact"
done
tool compat -- seeds "$work/seeds" --from "$work/fixture-0"
tool compat -- seeds "$work/seeds-exact" --from "$work/fixture-1"
# The files of a directory divided into partitions, written by the server: with snapshots, then with every record.
server=$(python3 -c 'import common; print(common.built(common.REPOSITORY, "solid-engine-server"))')
for every in 100 100000; do
  SOLID_ENGINE_WAL_ROTATE_BYTES=4096 SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES=8192 \
    tool e2e -- divided --servers "$server" --dir "$work/fixture-divided/$every" --mode strict --shards 2 --snapshot-every $every --seed 11
done
tool compat -- seeds "$work/seeds-divided" --from "$work/fixture-divided"
# The same after four migrations between two lives of the server: with snapshots, then with every record.
cargo build --release --locked --quiet --bin migrate
migrate=$(python3 -c 'import common; print(common.tool("migrate"))')
for every in 10 100000; do
  SERVER=$server tool e2e -- trace-run --servers "$PWD/straced.sh" --moves "$migrate" --dir "$work/fixture-moved/$every" \
    --mode strict --shards 2 --lives 4 --ops 15 --snapshot-every $every --seed 11
done
tool compat -- seeds "$work/seeds-moved" --from "$work/fixture-moved"
rm -rf "$work"/fixture-*

cd ..
echo "== $target: $(find "$work/corpus/$target" -type f | wc -l) inputs in the corpus, $seconds s"
mkdir -p "$work"/seeds{,-exact,-divided,-moved}/$seeds
cargo +"${NIGHTLY:-nightly}" fuzz build "$target"
# In memory: `migration_start` writes a small directory for each input.
TMPDIR=/dev/shm cargo +"${NIGHTLY:-nightly}" fuzz run "$target" "$work/corpus/$target" "$work"/seeds{,-exact,-divided,-moved}/$seeds -- \
  -max_total_time="$seconds" -max_len="$length" -rss_limit_mb=2048 -timeout=10 -use_value_profile=1 -print_final_stats=1 ${options:-} \
  -artifact_prefix="$work/artifacts/$target/" 2>&1 | tee "$work/$target.log" | grep -vE '^#[0-9]+\s+(NEW|REDUCE|RELOAD|pulse)'
