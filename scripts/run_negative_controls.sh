#!/usr/bin/env bash
# Negative controls. Each mut_* feature plants one defect that the named test must detect; the same test must pass without
# it. A mutant that survives means that the test has lost its power, not that the code is right.
# Usage: scripts/run_negative_controls.sh spsc|server     (dedicated CARGO_TARGET_DIR advised; the server needs Linux)
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TERM_COLOR=never RUST_BACKTRACE=0

# mutant, build (loom or std), package, target, features of the test, test
spsc() {
  cat << 'CONTROLS'
mut_double_drop std solid-spsc --lib test-hooks tests::dropping_the_endpoints_destroys_each_pending_value_once
mut_no_guard std solid-spsc --lib test-hooks tests::panic_between_init_and_publish_destroys_the_value_once
mut_early_reuse loom solid-spsc --test=loom_spsc test-hooks each_published_value_is_consumed_once_in_order
mut_read_before_publish loom solid-spsc --test=loom_spsc test-hooks each_published_value_is_consumed_once_in_order
mut_publish_after_seal loom solid-spsc --test=loom_spsc test-hooks seal_and_publication_are_linearized
mut_wrong_error loom solid-spsc --test=loom_spsc test-hooks seal_and_publication_are_linearized
mut_no_fence loom solid-spsc --test=loom_wake_cycles test-hooks full_mailbox_refuses_the_token
mut_consumer_keeps_pending loom solid-spsc --test=loom_wake_cycles test-hooks full_mailbox_refuses_the_token
mut_producer_returns_pending loom solid-spsc --test=loom_wake_cycles test-hooks full_mailbox_refuses_the_token
CONTROLS
}
# mut_spsc_no_fence is absent: the window lasts a few nanoseconds and no server test shows it; Loom does (mut_no_fence).
server() {
  cat << 'CONTROLS'
mut_p4c_old_notify std solid-engine-server --lib p4c-wait-stats net::p4c_notify_witness::restitution_suffisante_reveille_sans_timeout
mut_spsc_late_snapshot std solid-engine-server --test=g3b2_r1_late_snapshot spsc-test-hooks w_late_snapshot_cancel_before_push_same_shard
mut_spsc_no_barrier std solid-engine-server --test=g3b2_r1_tcp_spsc spsc-test-hooks d1387_d1392_tcp_window_d2_witness
mut_spsc_producer_returns_pending std solid-engine-server --test=g3b2_r1_tcp_spsc spsc-test-hooks d1383_five_eligible_commands_take_the_expected_path
CONTROLS
}

control() { # <build> <package> <target> <features> <test>: prints the output of this test alone
  local flags=${RUSTFLAGS:-}
  [ "$1" = std ] || flags="--cfg loom $flags"
  RUSTFLAGS=$flags cargo test --release --locked -p "$2" "$3" --features "$4" -- --exact "$5" --test-threads=1 < /dev/null 2>&1
}

failed=()
while read -r mutant build package target features test; do
  echo "== $test sans mutant"
  out=$(control "$build" "$package" "$target" "$features" "$test") || true
  grep -q "^test result: ok. 1 passed; 0 failed" <<< "$out" || { echo "$out"; failed+=("$test échoue sans mutant"); }
  echo "== $test avec $mutant"
  if out=$(control "$build" "$package" "$target" "$features,$mutant" "$test"); then
    echo "$out"
    failed+=("$mutant non détecté par $test")
  # The test itself must have failed: a build error or a crash elsewhere proves nothing.
  elif ! grep -A1 "^thread '$test'.* panicked at " <<< "$out"; then
    echo "$out"
    failed+=("$mutant : $test n'a pas échoué de la façon attendue")
  fi
done < <("${1:?spsc or server}")
if [ ${#failed[@]} -gt 0 ]; then
  printf 'ÉCHEC : %s\n' "${failed[@]}"
  exit 1
fi
echo "OK : chaque mutant est détecté"
