#!/usr/bin/env bash
# build_previous.sh <tag> <directory>: builds an earlier release and, against its crates, the three campaign tools that call them, for the
# comparisons with that release (option --previous <directory> of the drivers). The directory must not exist, or come from this script.
set -euo pipefail

tag=$1
mkdir -p "$2"
directory=$(cd "$2" && pwd)
cd "$(dirname "$0")/.."
commit=$(git rev-parse --verify "$tag^{commit}")
if [ -e "$directory/COMMIT" ]; then
  [ "$(cat "$directory/COMMIT")" = "$commit" ] || { echo "$directory holds another revision" >&2; exit 1; }
else
  [ -z "$(ls -A "$directory")" ] || { echo "$directory is not empty" >&2; exit 1; }
  git archive "$commit" | tar -x -C "$directory"
  echo "$commit" > "$directory/COMMIT"
fi
mkdir -p "$directory/qualification"
cp -R qualification/Cargo.toml qualification/Cargo.lock qualification/src "$directory/qualification/"

unset CARGO_TARGET_DIR
(cd "$directory" && cargo build --release --locked --workspace --bins --examples)
# The release has its own crates: the lock file is completed for them, the external versions stay those of the current one.
(cd "$directory/qualification" && cargo build --release --bin compat --bin micro --bin cost)
