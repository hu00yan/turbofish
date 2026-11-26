#!/usr/bin/env bash
# Simulator & Store Conformance Gate
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/env.sh

echo "== [gate_sim_chaos] 1/2 moon check --target native"
moon check --target native

echo "== [gate_sim_chaos] 2/2 simstore + simcluster + store/conformance tests"
moon test --target native -p turbofish/simstore -p turbofish/simcluster -p turbofish/store/conformance

echo "GATE_SIM_CHAOS: PASS"
