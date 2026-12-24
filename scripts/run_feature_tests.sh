#!/usr/bin/env bash
# Runs the tests that an ordinary `cargo test` leaves out without a word, because they need a feature:
#   targets  every integration target with exactly the features it declares (`required-features`), then once more with
#            the other features named in its source;
#   units    the unit tests of every library, with each of its features enabled ALONE.
# The mut_* mutants belong to run_negative_controls.sh. A target without a single test is a failure, unless its source is
# reserved for another platform.
# Usage: scripts/run_feature_tests.sh targets|units [share/total]     (shares: to spread the builds over parallel jobs)
set -euo pipefail
cd "$(dirname "$0")/.."
kind=${1:?targets or units}
IFS=/ read -r share total <<< "${2:-1/1}"
export CARGO_TERM_COLOR=never G3C_T4_BUDGET_SECS="${G3C_T4_BUDGET_SECS:-120}"
log=$(mktemp)
trap 'rm -f "$log"' EXIT

# One line per target and set of features: package, features, target.
targets() {
  cargo metadata --no-deps --format-version 1 \
    | jq -r '.packages[] | .name as $p | .targets[] | select(.kind == ["test"])
             | [$p, .name, .src_path, (."required-features" // [] | sort | join(","))] | @tsv' \
    | while IFS=$'\t' read -r package target source required; do
      [ -z "$required" ] || printf '%s\t%s\t--test=%s\n' "$package" "$required" "$target"
      named=$(grep -oE 'feature = "[a-z0-9-]+"' "$source" | cut -d'"' -f2 || true)
      all=$(printf '%s\n%s\n' "${required//,/$'\n'}" "$named" | sed '/^$/d' | sort -u | paste -sd, -)
      [ "$all" = "$required" ] || printf '%s\t%s\t--test=%s\n' "$package" "$all" "$target"
    done
}

units() {
  cargo metadata --no-deps --format-version 1 \
    | jq -r '.packages[] | select(any(.targets[]; .kind == ["lib"])) | .name as $p | .features | keys[]
             | select(. != "default" and (startswith("mut_") | not)) | [$p, ., "--lib"] | @tsv'
}

failed=()
builds=0
# One build per package and set of features.
while IFS=$'\t' read -r package features selection; do
  builds=$((builds + 1))
  [ $((builds % total)) -eq $((share % total)) ] || continue
  echo "== $package [$features]"
  read -ra args <<< "$selection"
  # Standard input is the list of builds: the tests must not read it.
  cargo test --release --locked --no-fail-fast -p "$package" --features "$features" "${args[@]}" < /dev/null 2>&1 \
    | tee "$log" || failed+=("$package [$features]")
  # cargo names each executable before its result.
  while read -r source passed ignored; do
    printf 'BILAN %s [%s] %s : %s réussis, %s ignorés\n' "$package" "$features" "$source" "$passed" "$ignored"
    if [ $((passed + ignored)) -eq 0 ] && [ "$kind" = targets ] \
      && ! grep -q '^#!\[cfg(target_os' "crates/$package/$source"; then
      failed+=("$package [$features] $source : aucun test")
    fi
  done < <(awk '/^ +Running /{ source = ($2 == "unittests") ? $3 : $2 } /^test result: /{ print source, $4, $8 }' "$log")
done < <("$kind" | sort | awk -F'\t' '
  $1 FS $2 != build { if (build) print build FS list; build = $1 FS $2; list = $3; next }
  { list = list " " $3 }
  END { if (build) print build FS list }')

if [ ${#failed[@]} -gt 0 ]; then
  printf 'ÉCHEC : %s\n' "${failed[@]}"
  exit 1
fi
echo "OK : part $share/$total de $builds compilations"
