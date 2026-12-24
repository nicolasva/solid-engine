#!/usr/bin/env bash
# G3-b2-R1 (D1209, D1244): runs each of the ignored library tests that depend on process-global state (environment, global
# ceilings, collector thread) in its OWN process, without a global lock in the engine. To be run after the usual lib suite.
# Usage: scripts/run_isolated_lib_tests.sh [additional cargo options]
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TERM_COLOR=never
lost=engine::c25c_lost_response_tests
# These three exist in the ordinary build; all the others need snapshot-fault-injection.
ordinary=(
  "net::c25_witness::c25_f1_wait_survives_connection_handler"
  "$lost::d416_lost_response_after_admission_effect_exists_and_non_admission_effect_absent"
  "$lost::hg1_dispatch_stream_never_reserves_after_stop"
)
with_faults=(
  "${ordinary[@]}"
  "$lost::c3_multishard_transferred_before_cancel_engaged_after_publication_is_refused"
  "$lost::hg1_dispatch_transferred_before_stop_refused_engaged_before_preserved"
  "$lost::hg3_remote_claim_transferred_before_close_is_refused"
  "$lost::p4c2_acquisition_precedes_spawn_and_spawn_failure_restores_both"
  "$lost::p4c2_join_blocked_collector_isolation"
  "$lost::p4c2_join_panic_owner_death_and_shutdown"
  "$lost::p4c2_join_termination_window_closure_hold"
  "$lost::p4c2_join_termination_window_tls_hold"
  "$lost::p4c2_local_quota_is_observed_directly"
  "$lost::tjfinal_transfer_failure_and_dead_collector_debt"
)

isolated() { # <test> [cargo options]
  local t=$1 out
  shift
  echo "== $t (processus isolé) $*"
  if ! out=$(env -u SOLID_ENGINE_REACTOR_DIRECT cargo test -p solid-engine-server "$@" --lib -- --ignored --exact "$t" --test-threads=1 2>&1); then
    echo "$out"; echo "ÉCHEC : $t"; exit 1
  fi
  echo "$out"
  # `--exact` on an absent name succeeds with "0 passed": a vanished test must fail the campaign (D1288).
  grep -q "test result: ok. 1 passed; 0 failed" <<< "$out" || { echo "ÉCHEC : $t non exécuté (0 passed)"; exit 1; }
}

for t in "${ordinary[@]}"; do isolated "$t" "$@"; done
for t in "${with_faults[@]}"; do isolated "$t" --features snapshot-fault-injection "$@"; done
echo "OK : ${#ordinary[@]} + ${#with_faults[@]} exécutions isolées"
