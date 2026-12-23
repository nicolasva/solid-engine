#!/usr/bin/env bash
# Checks every workspace package with its default features, without them, and with each of its features enabled
# ALONE (validation features and mut_* negative-control mutants included), warnings denied: a feature must never
# compile only because another one happens to be enabled at the same time.
# Usage: scripts/check_each_feature.sh [additional cargo options]
# Locally, use a dedicated CARGO_TARGET_DIR: the RUSTFLAGS below invalidate the usual build cache.
set -euo pipefail
cd "$(dirname "$0")/.."
export RUSTFLAGS="-D warnings ${RUSTFLAGS:-}"
failed=()
while IFS=$'\t' read -r pkg has_default features; do
  combos=("")
  if [ "$has_default" = true ]; then combos+=("--no-default-features"); fi
  for f in $features; do combos+=("--features $f"); done
  for c in "${combos[@]}"; do
    read -ra args <<< "$c"
    echo "== $pkg ${c:-(features par défaut)}"
    if ! cargo check -p "$pkg" --all-targets ${args[@]+"${args[@]}"} "$@"; then failed+=("$pkg $c"); fi
  done
done < <(cargo metadata --no-deps --format-version 1 \
  | jq -r '.packages[] | [.name, (.features | has("default")), ([.features | keys[] | select(. != "default")] | join(" "))] | @tsv')
if [ ${#failed[@]} -gt 0 ]; then
  printf 'ÉCHEC : %s\n' "${failed[@]}"
  exit 1
fi
echo "OK : chaque feature compile seule"
