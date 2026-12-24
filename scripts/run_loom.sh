#!/usr/bin/env bash
# Runs the Loom models: every interleaving within the bounds of each model. Without `--cfg loom` these files are empty and
# `cargo test` reports a success all the same, hence the exact number of tests required here.
# Usage: scripts/run_loom.sh     (dedicated CARGO_TARGET_DIR advised: RUSTFLAGS invalidates the usual build cache)
set -euo pipefail
cd "$(dirname "$0")/.."
export RUSTFLAGS="--cfg loom ${RUSTFLAGS:-}" CARGO_TERM_COLOR=never
failed=()
while read -r package model tests; do
  echo "== $package $model"
  out=$(cargo test --release --locked -p "$package" --test "$model" < /dev/null 2>&1) || true
  echo "$out"
  grep -q "^test result: ok. $tests passed; 0 failed; 0 ignored" <<< "$out" || failed+=("$package $model ($tests tests attendus)")
done << 'MODELS'
solid-spsc loom_spsc 3
solid-spsc loom_wake_cycles 3
solid-wal loom_dirsync 4
MODELS
if [ ${#failed[@]} -gt 0 ]; then
  printf 'ÉCHEC : %s\n' "${failed[@]}"
  exit 1
fi
echo "OK : tous les modèles Loom exécutés"
