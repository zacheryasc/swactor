#!/usr/bin/env bash
# Deterministic seeded case generation and replay.
#
# Environment:
#   PEERING_FUZZ_SEED    first seed (default 0)
#   PEERING_FUZZ_CASES   candidates per seed (default 32)
#   PEERING_FUZZ_STEPS   commands per candidate (default 24)
#   PEERING_FUZZ_ROUNDS  consecutive seeds (default 1; CI uses 4)
set -euo pipefail
cd "$(dirname "$0")"
seed=${PEERING_FUZZ_SEED:-0}
cases=${PEERING_FUZZ_CASES:-32}
steps=${PEERING_FUZZ_STEPS:-24}
rounds=${PEERING_FUZZ_ROUNDS:-1}
export LEAN_PATH=.
stale=$(find . -maxdepth 1 -name '*.lean' -newer Fuzz.olean -print -quit 2>/dev/null || true)
if [ ! -f Fuzz.olean ] || [ ! -f Replay.olean ] || [ ! -f Basic.olean ] || [ -n "$stale" ]; then
    # Rebuild every module when any model source is newer than the generated
    # olean, not merely when the olean is absent: a stale model silently emits
    # cases that no longer match the sources.
    ./check.sh >/dev/null
fi
model_corpus=cases/model-retained.cases
runtime_retained=cases/runtime-retained.cases
: >"$model_corpus"
: >"$runtime_retained"
for ((round = 0; round < rounds; round++)); do
    current=$((seed + round))
    : >cases/model.cases
    : >cases/generated.cases
    PEERING_FUZZ_SEED=$current PEERING_FUZZ_CASES=$cases PEERING_FUZZ_STEPS=$steps \
        LEAN_PATH=. lean --run FuzzMain.lean
    cat cases/model.cases >>"$model_corpus"
    cat cases/generated.cases >>"$runtime_retained"
done
model_cases=$(grep -c '^case ' "$model_corpus" || true)
if [ "$model_cases" -eq 0 ]; then
    echo "fuzz.sh: no model cases retained" >&2
    exit 1
fi
echo "fuzz.sh: replaying $model_cases model cases"
PEERING_CASES=$model_corpus PEERING_TRACE=cases/model-retained.trace \
    LEAN_PATH=. lean --run ReplayMain.lean
if [ -f cases/generated.cases ]; then
    PEERING_CASES=cases/generated.cases PEERING_TRACE=cases/generated.trace \
        LEAN_PATH=. lean --run ReplayMain.lean
fi
runtime_cases=$(grep -c '^case ' "$runtime_retained" || true)
if [ "$runtime_cases" -gt 0 ]; then
    echo "fuzz.sh: replaying $runtime_cases generated cases through Rust"
    runtime_trace="${runtime_retained%.cases}.trace"
    PEERING_CASES=$runtime_retained PEERING_TRACE=$runtime_trace LEAN_PATH=. \
        lean --run ReplayMain.lean
    root=$(cd ../../../.. && pwd)
    (cd "$root" &&
        SWITCHBOARD_PEERING_CORPUS="$root/apps/switchboard/verification/peering/$runtime_retained" \
        SWITCHBOARD_PEERING_TRACE="$root/apps/switchboard/verification/peering/$runtime_trace" \
        cargo test --locked -p switchboard --features fuzz --test peering_generated)
fi
