#!/usr/bin/env bash
# sanitizer.sh thread|address [cargo options]
# Tests of the queues, of the storage and of the server under a sanitizer (Linux). The standard library is instrumented too.
# Needs a nightly toolchain with rust-src, and llvm-symbolizer to read the reports.
set -euo pipefail
kind=$1
shift
cd "$(dirname "$0")/.."

target=$(rustc -vV | sed -n 's/^host: //p')
base=${CARGO_TARGET_DIR:-$PWD/target}
# Frame pointers: without them the call stacks stop inside the standard library on x86_64, and the names of leaks.txt are not found.
export CARGO_TARGET_DIR=$base/sanitizer-$kind RUSTFLAGS="-Zsanitizer=$kind -Cforce-frame-pointers=yes" RUSTDOCFLAGS="-Zsanitizer=$kind"
export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only
symbolizer=$(command -v llvm-symbolizer || ls /usr/lib/llvm-*/bin/llvm-symbolizer 2> /dev/null | tail -1 || true)
export ASAN_SYMBOLIZER_PATH=$symbolizer TSAN_OPTIONS="external_symbolizer_path=$symbolizer halt_on_error=0"
tests() { cargo +"${NIGHTLY:-nightly}" test --release --locked -Zbuild-std --target "$target" --no-fail-fast "$@" < /dev/null; }

LSAN_OPTIONS="suppressions=$PWD/qualification/leaks.txt" tests -p solid-spsc -p solid-mpsc -p solid-engine-server --lib "$@"
# The integration targets that need no feature, by name: `--test '*'` stops on the others.
targets=$(cargo metadata --no-deps --format-version 1 | jq -r '.packages[] | select(.name == "solid-engine-storage" or .name == "solid-engine-server")
  | .targets[] | select(.kind == ["test"] and (."required-features" // []) == []) | "--test=" + .name')
# shellcheck disable=SC2086
tests -p solid-engine-storage -p solid-engine-server $targets "$@"
