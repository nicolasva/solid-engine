#!/usr/bin/env bash
# G3-b2-R1 (D1209, D1244) : exécute chacun des deux tests dépendant d'un état global du processus dans son PROPRE processus,
# sans verrou global dans le moteur. À lancer après la suite lib habituelle (`--test-threads=1`).
# Usage : scripts/run_isolated_lib_tests.sh [options cargo supplémentaires]
set -euo pipefail
tests=(
  "net::c25_witness::c25_f1_wait_survives_connection_handler"
  "engine::c25c_lost_response_tests::d416_lost_response_after_admission_effect_exists_and_non_admission_effect_absent"
  "engine::c25c_lost_response_tests::c3_multishard_transferred_before_cancel_engaged_after_publication_is_refused"
  "engine::c25c_lost_response_tests::hg1_dispatch_stream_never_reserves_after_stop"
  "engine::c25c_lost_response_tests::hg1_dispatch_transferred_before_stop_refused_engaged_before_preserved"
  "engine::c25c_lost_response_tests::hg3_remote_claim_transferred_before_close_is_refused"
)
for t in "${tests[@]}"; do
  echo "== $t (processus isolé)"
  if ! out=$(env -u SOLID_ENGINE_REACTOR_DIRECT cargo test -p solid-engine-server "$@" --lib -- --ignored --exact "$t" --test-threads=1 2>&1); then
    echo "$out"; echo "ÉCHEC : $t"; exit 1
  fi
  echo "$out"
  # `--exact` sur un nom absent réussit avec « 0 passed » : un test disparu doit faire échouer la campagne (D1288).
  echo "$out" | grep -q "test result: ok. 1 passed; 0 failed" || { echo "ÉCHEC : $t non exécuté (0 passed)"; exit 1; }
done
