#!/usr/bin/env bash
# G3-b2-R1 (D1209, D1244) : exécute chacun des deux tests dépendant d'un état global du processus dans son PROPRE processus,
# sans verrou global dans le moteur. À lancer après la suite lib habituelle (`--test-threads=1`).
# Usage : scripts/run_isolated_lib_tests.sh [options cargo supplémentaires]
set -euo pipefail
tests=(
  "net::c25_witness::c25_f1_wait_survives_connection_handler"
  "engine::c25c_lost_response_tests::d416_lost_response_after_admission_effect_exists_and_non_admission_effect_absent"
)
for t in "${tests[@]}"; do
  echo "== $t (processus isolé)"
  env -u SOLID_ENGINE_REACTOR_DIRECT cargo test -p solid-engine-server "$@" --lib -- --ignored --exact "$t" --test-threads=1
done
