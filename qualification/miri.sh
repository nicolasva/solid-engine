#!/usr/bin/env bash
# Miri (undefined behaviour, data races, leaks) on the crates whose unsafe code does not need the operating system: the queues,
# and the per-shard table of the core. Several schedules for each concurrent test. Needs a nightly toolchain with miri.
set -euo pipefail
cd "$(dirname "$0")/.."

miri() { # <schedules> <cargo options>
  local schedules=$1 log
  shift
  log=$(mktemp)
  echo "== $* ($schedules schedules)"
  MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-many-seeds=0..$schedules" cargo +"${NIGHTLY:-nightly}" miri test --locked "$@" < /dev/null 2>&1 | tee "$log"
  # A renamed target must not turn into a pass without a test. The schedules run in parallel: their lines are mixed.
  grep -qE 'running [1-9][0-9]* tests?' "$log" || { echo "no test ran"; exit 1; }
  rm "$log"
}

miri 32 -p solid-spsc --lib
miri 4 -p solid-mpsc --lib
miri 16 -p solid-engine-core --test per_shard
